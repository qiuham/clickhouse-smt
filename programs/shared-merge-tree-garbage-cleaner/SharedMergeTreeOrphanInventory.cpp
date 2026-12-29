#include "config.h"

#include <iostream>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <algorithm>
#include <optional>
#include <vector>
#include <chrono>
#include <ctime>
#include <fcntl.h>
#include <unistd.h>

#include <base/types.h>
#include <base/scope_guard.h>
#include <Core/Defines.h>
#include <Core/Types.h>
#include <Common/Exception.h>
#include <Common/re2.h>
#include <Common/RemoteHostFilter.h>
#include <Common/HTTPConnectionPool.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/OrphanReclaim/KeeperBlobReferenceWalker.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/OrphanReclaim/OrphanReclaimPolicy.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <IO/S3/Client.h>
#include <IO/S3/URI.h>
#include <IO/S3/Credentials.h>
#include <IO/S3Settings.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPCommon.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>
#include <Poco/Util/XMLConfiguration.h>
#if USE_SSL
#include <Poco/Net/Context.h>
#include <Poco/Net/SSLManager.h>
#endif

#include "SharedMergeTreeOrphanInventory.h"

namespace DB
{
namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

String normalizeOrphanKeeperRoot(const String & raw)
{
    if (raw.empty() || raw == "/")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The --keeper-path must not be empty or the root '/'");
    if (raw.front() != '/' || raw.find("//") != String::npos || raw.back() == '/')
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The --keeper-path must be exactly '/prefix' or '/a/b' (one leading slash, no trailing slash, no empty components): '{}'", raw);
    return raw;
}

String normalizeOrphanObjectKeyPrefix(const String & raw, bool allow_trailing_slash)
{
    String result = raw;
    if (allow_trailing_slash && result.size() > 1 && result.back() == '/')
        result.pop_back();
    if (result.empty() || result.front() == '/' || result.back() == '/' || result.find("//") != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The object key prefix must be 'prefix' (no leading slash, no empty components, no trailing slash): '{}'", raw);
    return result;
}

namespace
{

template <typename Set, typename Name>
String join(const Set & set, Name name)
{
    String result;
    for (const auto & value : set)
    {
        if (!result.empty())
            result += ",";
        result += name(value);
    }
    return result;
}

String joinStrings(const std::set<String> & values, size_t limit)
{
    String result;
    size_t count = 0;
    for (const auto & value : values)
    {
        if (count >= limit)
        {
            result += ",...";
            break;
        }
        if (!result.empty())
            result += ",";
        result += value;
        ++count;
    }
    return result;
}

String formatTime(Int64 epoch_sec)
{
    std::time_t t = static_cast<std::time_t>(epoch_sec);
    std::tm tm{};
    gmtime_r(&t, &tm);
    char buf[32];
    std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tm);
    return String(buf);
}

String normalizeKeeperAddresses(const String & raw)
{
    Strings parts;
    size_t begin = 0;
    while (begin <= raw.size())
    {
        size_t end = raw.find(',', begin);
        if (end == String::npos)
            end = raw.size();
        String part = raw.substr(begin, end - begin);
        size_t first = part.find_first_not_of(" \t");
        size_t last = part.find_last_not_of(" \t");
        if (first != String::npos)
            parts.push_back(part.substr(first, last - first + 1));
        begin = end + 1;
    }
    if (parts.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--keeper-address is empty");
    std::sort(parts.begin(), parts.end());
    parts.erase(std::unique(parts.begin(), parts.end()), parts.end());
    String result;
    for (const String & part : parts)
    {
        if (!result.empty())
            result += ",";
        result += part;
    }
    return result;
}

String endpointIdentityFromURI(const Poco::URI & uri)
{
    String scheme = uri.getScheme();
    std::transform(scheme.begin(), scheme.end(), scheme.begin(), [](unsigned char c) { return std::tolower(c); });
    String host = uri.getHost();
    std::transform(host.begin(), host.end(), host.begin(), [](unsigned char c) { return std::tolower(c); });
    int port = uri.getPort();
    String result = scheme + "://" + host;
    if (!((scheme == "http" && port == 80) || (scheme == "https" && port == 443)))
        if (port > 0)
            result += ":" + std::to_string(port);
    return result;
}

/// The time of the object storage: the `Date` of its answer, whatever the answer is. The age of an object is told by its own clock (the
/// LastModified comes from there), not by the clock of this host. Empty if there is no such answer.
std::optional<Int64> readObjectStorageClock(const Poco::URI & uri)
{
    try
    {
        auto session = makeHTTPSession(HTTPConnectionGroupType::HTTP, uri, ConnectionTimeouts());
        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_HEAD, "/", Poco::Net::HTTPRequest::HTTP_1_1);
        request.setHost(uri.getHost(), uri.getPort());
        session->sendRequest(request);
        Poco::Net::HTTPResponse response;
        session->receiveResponse(response);
        if (!response.has("Date"))
            return {};
        return static_cast<Int64>(response.getDate().epochTime());
    }
    catch (...)
    {
        std::cerr << "Cannot read the clock of the object storage: " << getCurrentExceptionMessage(false) << std::endl;
        return {};
    }
}

using DirectoryInstance = KeeperBlobReferenceWalker::DirectoryInstance;

/// The disk must be as it was walked: any difference means that some server still works with it. `own_batches`: the number of batches that this
/// program has added to the dead queue. In Keeper `cversion` grows by one with every child that is created or removed.
void checkDirectoriesUnchanged(
    zkutil::ZooKeeper & zookeeper, const std::map<String, DirectoryInstance> & directories, const String & dead_path, size_t own_batches)
{
    /// A follower can be behind.
    zookeeper.sync(dead_path);
    Strings paths;
    size_t max_path_size = 0;
    for (const auto & [path, _] : directories)
    {
        paths.push_back(path);
        max_path_size = std::max(max_path_size, path.size());
    }
    const size_t page = std::min<size_t>(1000, multiReadBatch(zookeeper, std::max<size_t>(1, paths.size()), max_path_size));
    for (size_t begin = 0; begin < paths.size(); begin += page)
    {
        const Strings batch(paths.begin() + begin, paths.begin() + std::min(paths.size(), begin + page));
        const auto responses = zookeeper.exists(batch);
        for (size_t i = 0; i < batch.size(); ++i)
        {
            const auto & expected = directories.at(batch[i]);
            const auto & stat = responses[i].stat;
            bool same = responses[i].error == Coordination::Error::ZOK && stat.czxid == expected.czxid && stat.version == expected.version;
            if (same)
            {
                const auto added = static_cast<Int32>(batch[i] == dead_path ? own_batches : 0);
                same = stat.cversion == expected.cversion + added && stat.numChildren == expected.numChildren + added
                    && (added || stat.pzxid == expected.pzxid);
            }
            if (!same)
                throw Exception(ErrorCodes::ABORTED,
                    "Keeper node '{}' changed since it was walked: a server still uses the disk. Stop all of them and run the inventory again", batch[i]);
        }
    }
}

/// The same check in the multi that adds a batch, for the directories every publish goes through: the service ones and those near the
/// root (the tables, whose children are the parts). As many as fit into `max_bytes`; the others are checked before and after.
Coordination::Requests makeDirectoryChecks(
    const std::map<String, DirectoryInstance> & directories, const String & root, const String & dead_path, size_t own_batches, size_t max_bytes)
{
    static constexpr size_t MAX_CHECKS = 1000;
    static constexpr size_t CHECK_OVERHEAD = 128;
    static constexpr auto TABLE_DEPTH = 2;
    const auto root_depth = std::ranges::count(root, '/');
    std::vector<std::pair<Int64, String>> ordered;
    for (const auto & [path, _] : directories)
        if (const auto depth = std::ranges::count(path, '/') - root_depth; depth <= TABLE_DEPTH)
            ordered.emplace_back(depth, path);
    std::ranges::sort(ordered);

    Coordination::Requests checks;
    size_t bytes = 0;
    for (const auto & [_, path] : ordered)
    {
        bytes += path.size() + CHECK_OVERHEAD;
        if (checks.size() >= MAX_CHECKS || (max_bytes && bytes > max_bytes))
            break;
        const auto & instance = directories.at(path);
        const auto added = static_cast<Int32>(path == dead_path ? own_batches : 0);
        checks.push_back(KeeperBlobManager::makeCheckStat(
            path, instance.version, instance.czxid, /*ephemeral_owner=*/ -1, instance.cversion + added));
    }
    return checks;
}

struct InventoryRow
{
    String key;
    uint64_t size = 0;
    Int64 mtime_sec = 0;
    bool mtime_known = false;
    String etag;
    String classification;
    String form;
    String location;
    String life;
    String keeper_node;
};

/// Puts the objects that pass all the gates into the dead queue. All of them, or none: if something goes wrong on the way, or the disk
/// turns out to be in use, the batches added here are taken back (a server deletes the objects of a batch only after
/// `deleted_objects_delay_sec`). Returns the number of the objects.
size_t enqueueOrphans(
    zkutil::ZooKeeper & zookeeper,
    const KeeperBlobReferenceWalker::WalkResult & walk,
    const OrphanPriorReport & prior_report,
    const std::vector<OrphanCurrentObject> & current_objects,
    const std::map<String, UInt64> & size_by_key,
    const OrphanTargetIdentity & target,
    UInt64 min_age_sec,
    bool allow_short_min_age)
{
    OrphanReclaimGates gates;
    gates.current_target = target;
    gates.current_report_type = String(ORPHAN_REPORT_TYPE);
    gates.current_walk_complete = walk.status == KeeperBlobReferenceWalker::Status::Complete;
    gates.current_walk_degraded = walk.degraded;
    gates.current_unparseable_nodes = walk.unparseable_nodes.size();
    gates.current_layout_violations = walk.layout_violations.size();
    gates.orphan_min_age_sec = min_age_sec;
    gates.allow_short_min_age = allow_short_min_age;
    const std::vector<String> selected = selectOrphansForReclaim(prior_report, current_objects, gates);

    const String & keeper_path = target.keeper_path;
    const KeeperBlobManager blob_manager(keeper_path);
    const String & dead_path = blob_manager.deadRoot();
    if (!walk.directories.contains(keeper_path) || !walk.directories.contains(dead_path))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Internal error: the walk has no state of '{}' or '{}'", keeper_path, dead_path);

    const UInt64 max_request_size = zookeeper.getArgs().max_request_size;
    const UInt64 byte_budget = max_request_size ? std::max<UInt64>(1, max_request_size / 2) : 0;
    const UInt64 overhead = dead_path.size() + 128;

    checkDirectoriesUnchanged(zookeeper, walk.directories, dead_path, /*own_batches=*/ 0);

    Strings created;
    try
    {
        size_t position = 0;
        while (position < selected.size())
        {
            StoredObjects chunk;
            chunk.reserve(KeeperBlobManager::MAX_OBJECTS_IN_BATCH);
            while (position + chunk.size() < selected.size() && chunk.size() < KeeperBlobManager::MAX_OBJECTS_IN_BATCH)
            {
                const String & key = selected[position + chunk.size()];
                auto size_it = size_by_key.find(key);
                if (size_it == size_by_key.end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Internal error: selected key '{}' has no listed size", key);
                chunk.emplace_back(key, String(), size_it->second);
            }
            while (byte_budget)
            {
                const UInt64 payload = KeeperBlobManager::serializeBatch(chunk).size();
                if (payload + overhead <= byte_budget)
                    break;
                if (chunk.size() == 1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "A single dead-queue batch entry ({} bytes + {} overhead) exceeds the max_request_size/2 budget {}",
                        payload, overhead, byte_budget);
                /// Not one by one: every step serializes the chunk again.
                chunk.erase(chunk.begin() + chunk.size() / 2, chunk.end());
            }

            Coordination::Requests requests = makeDirectoryChecks(
                walk.directories, keeper_path, dead_path, /*own_batches=*/ created.size(), /*max_bytes=*/ max_request_size / 4);
            const size_t first_enqueue = requests.size();
            blob_manager.addEnqueueRequests(chunk, requests);
            const auto responses = zookeeper.multi(requests);
            for (size_t i = first_enqueue; i < responses.size(); ++i)
                created.push_back(dynamic_cast<const Coordination::CreateResponse &>(*responses[i]).path_created);
            position += chunk.size();
        }
        checkDirectoriesUnchanged(zookeeper, walk.directories, dead_path, /*own_batches=*/ created.size());
    }
    catch (...)
    {
        Strings left;
        for (const auto & path : created)
        {
            try
            {
                /// Version 0: as it was created. A batch some server has taken (it has a `lock` child then) stays.
                const auto code = zookeeper.tryRemove(path, 0);
                if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
                    left.push_back(path);
            }
            catch (...)
            {
                left.push_back(path);
            }
        }
        std::cerr << "The reclaim failed, " << created.size() << " batch(es) were added to the dead queue, " << created.size() - left.size()
                  << " of them were taken back" << std::endl;
        if (!left.empty())
            std::cerr << "Not taken back (remove these Keeper nodes before any server starts, unless their objects are known to be garbage):" << std::endl;
        for (const auto & path : left)
            std::cerr << path << std::endl;
        if (zookeeper.expired())
            std::cerr << "The session was lost: a batch whose answer was lost may be in " << dead_path << " as well" << std::endl;
        throw;
    }
    return selected.size();
}
}
}

namespace DB
{

int runOrphanMode(const OrphanModeOptions & options)
{
    const String address = options.keeper_address;
    const String keeper_path = options.keeper_path;
    const String object_key_prefix = options.object_key_prefix;
    const UInt64 min_age_sec = options.orphan_min_age_sec;
    const bool allow_short_min_age = options.allow_short_min_age;
    const String output = options.report_output;
    const String output_format = options.output_format;
    const bool include_referenced = options.include_referenced;
    const size_t batch_size_hint = options.batch_size_hint;
    const bool reclaim_mode = !options.reclaim_from.empty();
    if (reclaim_mode && !options.offline_reclaim)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Reclaim requires --offline-reclaim");
    if (!allow_short_min_age && min_age_sec < 3600)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "--orphan-min-age-sec {} is below the production lower bound of 3600 seconds; pass --allow-short-min-age only for tests",
            min_age_sec);

    /// Validate the report path up front: no trailing slash, not a directory, and a writable parent directory.
    if (output.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-report must not be empty");
    if (output.back() == '/')
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-report must be a file path, not a directory (no trailing slash): '{}'", output);
    {
        const std::filesystem::path output_path(output);
        if (std::filesystem::is_directory(output_path))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-report must not be an existing directory: '{}'", output);
        std::filesystem::path parent = output_path.parent_path();
        if (parent.empty())
            parent = ".";
        if (!std::filesystem::is_directory(parent))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The parent directory of --orphan-report does not exist: '{}'", parent.string());
        if (::access(parent.c_str(), W_OK) != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The parent directory of --orphan-report is not writable: '{}'", parent.string());
    }

    std::optional<OrphanPriorReport> prior_report;
    if (reclaim_mode)
    {
        if (options.reclaim_from.back() == '/' || std::filesystem::is_directory(options.reclaim_from))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-reclaim-from must be a report file: '{}'", options.reclaim_from);
        std::error_code ec;
        bool same = false;
        if (std::filesystem::exists(output, ec) && !ec)
            same = std::filesystem::equivalent(output, options.reclaim_from, ec);
        if (!same)
        {
            std::error_code ec2;
            same = std::filesystem::weakly_canonical(output, ec2) == std::filesystem::weakly_canonical(options.reclaim_from, ec2) && !ec2;
        }
        if (same)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "--orphan-report output and --orphan-reclaim-from input must be different files: '{}'", output);
        std::ifstream prior_in(options.reclaim_from, std::ios::binary);
        if (!prior_in)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read --orphan-reclaim-from report: '{}'", options.reclaim_from);
        /// Read in chunks and check the stream state explicitly: a short prefix must never be accepted as a complete report
        /// (extracting rdbuf() directly can hide a source read error on the target stream).
        String prior_text;
        std::vector<char> read_buffer(65536);
        while (prior_in.read(read_buffer.data(), read_buffer.size()))
            prior_text.append(read_buffer.data(), static_cast<size_t>(prior_in.gcount()));
        prior_text.append(read_buffer.data(), static_cast<size_t>(prior_in.gcount()));
        if (prior_in.bad() || !prior_in.eof())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read --orphan-reclaim-from report: '{}'", options.reclaim_from);
        prior_report = parseOrphanReportTsv(prior_text);
    }

    const String endpoint = options.endpoint;
    String bucket = options.bucket;

    /// S3 credentials come only from the environment (the same variables the server disk config reads); the command line never
    /// carries a plaintext key. One source is used: SMT_S3_* first, then the standard AWS_* variables, never a mix.
    auto get_env = [](const char * name) { const char * v = getenv(name); return v ? String(v) : String(); }; // NOLINT(concurrency-mt-unsafe)
    String access_key_id = get_env("SMT_S3_AK");
    String secret_access_key = get_env("SMT_S3_SK");
    String session_token = get_env("SMT_S3_SESSION_TOKEN");
    const bool any_smt = !access_key_id.empty() || !secret_access_key.empty() || !session_token.empty();
    if (any_smt)
    {
        if (access_key_id.empty() || secret_access_key.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Incomplete SMT_S3_* credentials: SMT_S3_AK and SMT_S3_SK must be set together (SMT_S3_SESSION_TOKEN alone is not enough)");
    }
    else
    {
        access_key_id = get_env("AWS_ACCESS_KEY_ID");
        secret_access_key = get_env("AWS_SECRET_ACCESS_KEY");
        session_token = get_env("AWS_SESSION_TOKEN");
    }
    if (access_key_id.empty() != secret_access_key.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "S3 credentials must provide the access key id and the secret access key together "
            "(SMT_S3_AK/SMT_S3_SK, or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY)");
    if (access_key_id.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "No S3 credentials found: set SMT_S3_AK and SMT_S3_SK (or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY). "
            "This tool never falls back to instance-profile or other implicit credential providers.");

    String ca_file = options.ca_file;
    if (ca_file.empty())
        ca_file = get_env("SMT_S3_CA");
    if (ca_file.empty())
        ca_file = get_env("AWS_CA_BUNDLE");

    /// A standalone program needs a minimal global Context for the S3 client factory (it reads the context's config for the proxy
    /// resolver and settings). It must outlive the S3 client and its async list iterator, so it is created first and destroyed last.
    SharedContextHolder shared_context = Context::createShared();
    ContextMutablePtr global_context = Context::createGlobal(shared_context.get());
    Poco::AutoPtr<Poco::Util::AbstractConfiguration> config(new Poco::Util::XMLConfiguration());
    global_context->setConfig(config);
    global_context->makeGlobalContext();
    global_context->setApplicationType(Context::ApplicationType::DISKS);

#if USE_AWS_S3 && USE_SSL
    /// The Poco HTTP stack behind the S3 client uses the default client SSL context: seed it with the operator's CA bundle
    /// before the first request. System CAs stay loaded alongside it.
    if (!ca_file.empty())
    {
        Poco::Net::Context::Ptr ssl_context = new Poco::Net::Context(
            Poco::Net::Context::CLIENT_USE, ca_file, Poco::Net::Context::VERIFY_RELAXED, /*depth*/ 9, /*loadDefaultCAs*/ true);
        Poco::Net::SSLManager::instance().initializeClient(nullptr, nullptr, ssl_context);
    }
#endif

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeGarbageCleaner");
    auto zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(address);

    /// Before the walk: what is uploaded after this moment is never older than it.
    const auto storage_clock = readObjectStorageClock(Poco::URI(options.endpoint));
    if (reclaim_mode && !storage_clock)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The object storage at '{}' does not tell its time (a Date header), so the age of its objects is not known: nothing is reclaimed",
            options.endpoint);

    KeeperBlobReferenceWalker walker(batch_size_hint);
    KeeperBlobReferenceWalkOptions walk_options;
    walk_options.sync_on_start = true;
    walk_options.reject_session_reconnect = reclaim_mode;
    KeeperBlobReferenceWalker::WalkResult walk = walker.walk(zookeeper, keeper_path, walk_options);
    const String keeper_addresses = normalizeKeeperAddresses(address);
    OrphanTargetIdentity current_target;
    current_target.keeper_addresses = keeper_addresses;
    current_target.keeper_path = keeper_path;
    current_target.keeper_root_instance = walk.keeper_root_instance;

    /// The S3 prefix is the object key prefix with a trailing slash (so a prefix that is also the prefix of another disk's is not
    /// swept in). The bucket is the first path segment of the endpoint; --bucket must not silently override it.
    RemoteHostFilter remote_host_filter; /// Must outlive the S3 client and the async list iterator (the client holds a reference).
    ObjectStoragePtr s3;
    String s3_endpoint_identity;
#if USE_AWS_S3
    {
        S3::URI uri(endpoint, false, true, S3UriStyle::AUTO);
        s3_endpoint_identity = endpointIdentityFromURI(Poco::URI(uri.endpoint.empty() ? endpoint : uri.endpoint));

        if (!bucket.empty() && !uri.bucket.empty() && bucket != uri.bucket)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "--bucket '{}' does not match the bucket '{}' in --endpoint; drop --bucket to use the endpoint's bucket",
                bucket, uri.bucket);
        if (bucket.empty())
            bucket = uri.bucket;
        if (bucket.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The S3 endpoint '{}' has no bucket and --bucket is not given", endpoint);
        uri.bucket = bucket;

        /// The key prefix of the endpoint URL and the object key prefix must be one and the same source.
        const String url_key_prefix = uri.key.empty() ? String() : normalizeOrphanObjectKeyPrefix(uri.key, /*allow_trailing_slash=*/ true);
        if (!url_key_prefix.empty() && url_key_prefix != object_key_prefix)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The object key prefix '{}' in --endpoint does not match --object-key-prefix '{}'",
                url_key_prefix, object_key_prefix);

        S3::PocoHTTPClientConfiguration::RetryStrategy retry_strategy;
        retry_strategy.max_retries = 3;
        auto client_configuration = S3::ClientFactory::instance().createClientConfiguration(
            /* force_region */ "",
            remote_host_filter,
            /* s3_max_redirects */ 10,
            retry_strategy,
            /* s3_slow_all_threads_after_network_error */ true,
            /* s3_slow_all_threads_after_retryable_error */ true,
            /* enable_s3_requests_logging */ false,
            /* for_disk_s3 */ true,
            /* opt_disk_name */ std::nullopt,
            /* request_throttler */ {},
            uri.uri.getScheme());
        client_configuration.endpointOverride = uri.endpoint;

        S3::ClientSettings client_settings{
            .use_virtual_addressing = uri.is_virtual_hosted_style,
            .disable_checksum = false,
            .gcs_issue_compose_request = false,
            .is_s3express_bucket = S3::isS3ExpressEndpoint(uri.endpoint),
        };

        auto client = S3::ClientFactory::instance().create(
            client_configuration,
            client_settings,
            access_key_id,
            secret_access_key,
            /* server_side_encryption_customer_key_base64 */ "",
            /* sse_kms_config */ {},
            /* headers */ {},
            /// Fail closed: no environment/IMDS/instance-profile fallback, only the credentials resolved above.
            S3::CredentialsConfiguration{.use_environment_credentials = false, .forbid_implicit_credentials = true},
            session_token);

        auto s3_settings = std::make_unique<S3Settings>();
        s3 = std::make_shared<S3ObjectStorage>(
            std::move(client), std::move(s3_settings), uri, S3Capabilities{},
            createObjectStorageKeyGeneratorByPrefix(uri.key), "shared-merge-tree-garbage-cleaner");
    }
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The S3 orphan inventory needs a build with S3 support");
#endif

    current_target.s3_endpoint_identity = s3_endpoint_identity;
    current_target.bucket = bucket;
    current_target.object_key_prefix = object_key_prefix;

    const String s3_prefix = object_key_prefix + "/";
    const String layout_regex = "^" + re2::RE2::QuoteMeta(object_key_prefix) + "/[a-z]{3}/[a-z]{29}$";
    re2::RE2 layout_pattern(layout_regex);

    const Int64 scan_start_sec = static_cast<Int64>(std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()));
    /// The clock of the storage. The one of this host only for a report, if there is no other.
    const Int64 keeper_start_sec = storage_clock.value_or(static_cast<Int64>(std::chrono::system_clock::to_time_t(walk.keeper_start)));

    std::vector<InventoryRow> rows;
    std::vector<OrphanCurrentObject> current_objects;
    std::map<String, UInt64> size_by_key;
    /// Every classification is emitted in the summary (0 when absent) so the report is stable for automation.
    const std::vector<String> all_classifications = {
        "referenced", "referenced_reserved", "link_without_path", "refcount_without_owner",
        "pending_removal", "pending_copy", "inconsistent", "orphan_candidate", "unknown", "foreign_or_unknown",
    };
    std::map<String, std::pair<size_t, uint64_t>> counts; /// classification -> (count, bytes)
    for (const String & classification : all_classifications)
        counts[classification] = {0, 0};
    size_t total_objects = 0;

    auto iterator = s3->iterate(s3_prefix, /*max_keys*/ 1000, /*with_tags*/ false, /*start_after*/ std::nullopt);
    while (iterator->isValid())
    {
        const auto & object = iterator->current();
        const String & key = object->relative_path;
        ++total_objects;

        ObjectMetadata metadata;
        metadata.is_last_modified_known = false;
        if (object->metadata)
            metadata = *object->metadata;

        InventoryRow row;
        row.key = key;
        row.size = metadata.size_bytes;
        row.mtime_known = metadata.is_last_modified_known && metadata.last_modified.epochTime() > 0;
        row.mtime_sec = metadata.is_last_modified_known ? metadata.last_modified.epochTime() : 0;
        row.etag = metadata.etag;

        if (!re2::RE2::FullMatch(key, layout_pattern))
        {
            row.classification = "foreign_or_unknown";
        }
        else if (auto it = walk.mentioned.find(key); it != walk.mentioned.end())
        {
            const auto & dims = it->second;
            const bool same_pass_inconsistent = walk.inconsistent.contains(key);
            row.classification = KeeperBlobReferenceWalker::classificationName(
                KeeperBlobReferenceWalker::classify(dims, same_pass_inconsistent));
            row.form = join(dims.form, KeeperBlobReferenceWalker::formName);
            row.location = join(dims.location, KeeperBlobReferenceWalker::locationName);
            row.life = join(dims.life, KeeperBlobReferenceWalker::lifeName);
            row.keeper_node = dims.keeper_nodes.empty() ? String() : *dims.keeper_nodes.begin();
        }
        else if (walk.degraded || walk.status != KeeperBlobReferenceWalker::Status::Complete)
        {
            row.classification = "unknown";
        }
        else if (!row.mtime_known)
        {
            row.classification = "unknown";
        }
        else if (row.mtime_sec >= keeper_start_sec)
        {
            /// Not older than the start of the Keeper walk, whatever the min-age is.
            row.classification = "unknown";
        }
        else if (static_cast<UInt64>(keeper_start_sec - row.mtime_sec) <= min_age_sec)
        {
            /// Too young: still inside the observation window. (The subtraction above is safe: mtime < keeper_start here.)
            row.classification = "unknown";
        }
        else
        {
            row.classification = "orphan_candidate";
        }

        OrphanCurrentObject current_object;
        current_object.key = row.key;
        current_object.size = row.size;
        current_object.last_modified = row.mtime_known ? formatTime(row.mtime_sec) : String();
        current_object.etag = row.etag;
        current_object.classification = row.classification;
        current_objects.push_back(std::move(current_object));
        size_by_key[row.key] = row.size;

        ++counts[row.classification].first;
        counts[row.classification].second += row.size;

        if (include_referenced || row.classification != "referenced")
            rows.push_back(std::move(row));

        iterator->next();
    }

    /// Drop the iterator and the S3 client before the RemoteHostFilter and the Context go away.
    iterator.reset();
    s3.reset();

    const Int64 scan_end_sec = static_cast<Int64>(std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()));

    /// The gates and the queue first: a report with mode=reclaim exists only if the reclaim it tells about was done.
    size_t enqueued = 0;
    if (reclaim_mode)
        enqueued = enqueueOrphans(*zookeeper, walk, *prior_report, current_objects, size_by_key, current_target, min_age_sec, allow_short_min_age);

    /// Write the report to a sibling temporary file, fsync it and atomically rename it: an interrupted run never leaves a half
    /// report, and a failed run removes the temporary file without throwing.
    const std::filesystem::path output_path(output);
    const String temp_output = output_path.string() + ".tmp." + std::to_string(::getpid());
    bool renamed = false;
    bool temp_created = false;
    SCOPE_EXIT({
        if (!renamed && temp_created)
        {
            std::error_code ec;
            std::filesystem::remove(temp_output, ec);
        }
    });
    const auto unparseable_list = joinStrings(walk.unparseable_nodes, 100);
    const auto refcount_mismatch_list = joinStrings(walk.refcount_mismatch, 100);
    const auto layout_violations_list = joinStrings(walk.layout_violations, 100);
    {
        WriteBufferFromFile out(temp_output, DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY | O_CREAT | O_EXCL);
        temp_created = true; /// Owned only after the exclusive create succeeded: a pre-existing file is never removed.

        const auto link_without_path_list = joinStrings(walk.link_without_path, 100);

        auto write_summary_pairs = [&](const auto & emit)
        {
            emit("report_type", String(ORPHAN_REPORT_TYPE));
            emit("mode", reclaim_mode ? "reclaim" : "inventory");
            emit("reclaim_from", reclaim_mode ? options.reclaim_from : String());
            emit("offline_reclaim", (reclaim_mode && options.offline_reclaim) ? "1" : "0");
            emit("enqueued_objects", toString(enqueued));
            emit("scan_start", formatTime(scan_start_sec));
            emit("scan_end", formatTime(scan_end_sec));
            emit("keeper_start", formatTime(keeper_start_sec));
            emit("keeper_start_clock", storage_clock ? "object_storage" : "local");
            emit("s3_endpoint_identity", current_target.s3_endpoint_identity);
            emit("bucket", bucket);
            emit("object_key_prefix", object_key_prefix);
            emit("keeper_addresses", keeper_addresses);
            emit("keeper_path", keeper_path);
            emit("keeper_root_instance", walk.keeper_root_instance);
            emit("min_age_sec", toString(min_age_sec));
            emit("allow_short_min_age", allow_short_min_age ? "1" : "0");
            emit("status", KeeperBlobReferenceWalker::statusName(walk.status));
            emit("degraded", walk.degraded ? "1" : "0");
            emit("unparseable_nodes", toString(walk.unparseable_nodes.size()));
            emit("unparseable_nodes_list", unparseable_list);
            emit("layout_violations", toString(walk.layout_violations.size()));
            emit("layout_violations_list", layout_violations_list);
            emit("empty_blobs_list_layouts", toString(walk.empty_blobs_list_layouts));
            emit("transactions_count", toString(walk.transactions_count));
            emit("link_without_path", toString(walk.link_without_path.size()));
            emit("link_without_path_list", link_without_path_list);
            emit("refcount_mismatch", toString(walk.refcount_mismatch.size()));
            emit("refcount_mismatch_list", refcount_mismatch_list);
            emit("inconsistent", toString(walk.inconsistent.size()));
            emit("changed", toString(walk.changed.size()));
            emit("total_objects", toString(total_objects));
            for (const auto & [classification, count_and_bytes] : counts)
            {
                emit("count_" + classification, toString(count_and_bytes.first));
                emit("bytes_" + classification, toString(count_and_bytes.second));
            }
            emit("only_currently_listable_objects", "versioned or in-progress multipart objects are not listed");
            emit("exclusive_prefix_assumption", "the caller must guarantee no other disk, backup or external writer shares this object key prefix");
            emit("default_key_layout_assumption", "object keys are assumed to follow the default <prefix>/[a-z]{3}/[a-z]{29} layout; foreign keys are reported as foreign_or_unknown");
            emit("no_delete_authorization",
                reclaim_mode
                    ? "this report itself authorizes nothing; offline reclaim only enqueues candidates that also match the prior inventory report and all gates"
                    : "this report is a candidate list, not a deletion authorization");
            emit("note", walk.note);
        };

        if (output_format == "tsv")
        {
            auto summary = [&](const String & key, const String & value)
            {
                writeString("# ", out);
                writeEscapedString(key, out);
                writeChar('\t', out);
                writeEscapedString(value, out);
                writeChar('\n', out);
            };
            write_summary_pairs(summary);

            writeString("s3_key\tsize\tlast_modified\tetag\tclassification\tform\tlocation\tlife\tkeeper_node\n", out);
            for (const InventoryRow & row : rows)
            {
                writeEscapedString(row.key, out);
                writeChar('\t', out);
                writeString(toString(row.size), out);
                writeChar('\t', out);
                writeEscapedString(row.mtime_known ? formatTime(row.mtime_sec) : "", out);
                writeChar('\t', out);
                writeEscapedString(row.etag, out);
                writeChar('\t', out);
                writeEscapedString(row.classification, out);
                writeChar('\t', out);
                writeEscapedString(row.form, out);
                writeChar('\t', out);
                writeEscapedString(row.location, out);
                writeChar('\t', out);
                writeEscapedString(row.life, out);
                writeChar('\t', out);
                writeEscapedString(row.keeper_node, out);
                writeChar('\n', out);
            }
        }
        else
        {
            writeString("{\"type\":\"summary\"", out);
            const FormatSettings format_settings;
            auto emit = [&](const String & key, const String & value)
            {
                writeChar(',', out);
                writeJSONString(key, out, format_settings);
                writeChar(':', out);
                writeJSONString(value, out, format_settings);
            };
            write_summary_pairs(emit);
            writeString("}\n", out);

            for (const InventoryRow & row : rows)
            {
                writeString("{\"type\":\"object\"", out);
                writeString(",\"s3_key\":", out);
                writeJSONString(row.key, out, format_settings);
                writeString(",\"size\":", out);
                writeString(toString(row.size), out);
                writeString(",\"last_modified\":", out);
                if (row.mtime_known)
                    writeJSONString(formatTime(row.mtime_sec), out, format_settings);
                else
                    writeString("null", out);
                writeString(",\"etag\":", out);
                writeJSONString(row.etag, out, format_settings);
                writeString(",\"classification\":", out);
                writeJSONString(row.classification, out, format_settings);
                writeString(",\"form\":", out);
                writeJSONString(row.form, out, format_settings);
                writeString(",\"location\":", out);
                writeJSONString(row.location, out, format_settings);
                writeString(",\"life\":", out);
                writeJSONString(row.life, out, format_settings);
                writeString(",\"keeper_node\":", out);
                writeJSONString(row.keeper_node, out, format_settings);
                writeString("}\n", out);
            }
        }

        out.sync();
        out.finalize();
        out.close();
    }

    std::filesystem::rename(temp_output, output_path);
    renamed = true;

    std::cerr << "Status " << KeeperBlobReferenceWalker::statusName(walk.status)
              << (walk.degraded ? " (degraded)" : "") << ": " << rows.size() << " object(s) reported ("
              << total_objects << " listed), " << counts["orphan_candidate"].first << " orphan candidate(s). Report: " << output << std::endl;
    if (reclaim_mode)
        std::cerr << "Offline reclaim enqueued " << enqueued << " object(s) into the dead queue (no direct S3 deletion)." << std::endl;
    if (!walk.unparseable_nodes.empty())
        std::cerr << "Unparseable Keeper nodes (" << walk.unparseable_nodes.size() << "): " << unparseable_list << std::endl;
    if (!walk.refcount_mismatch.empty())
        std::cerr << "Refcount mismatches (" << walk.refcount_mismatch.size() << "): " << refcount_mismatch_list << std::endl;
    if (!walk.layout_violations.empty())
        std::cerr << "Unknown-layout nodes (" << walk.layout_violations.size() << "): " << layout_violations_list << std::endl;
    return 0;
}

}
