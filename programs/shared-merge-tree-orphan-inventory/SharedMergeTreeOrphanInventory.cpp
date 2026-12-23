#include "config.h"

#include <iostream>
#include <filesystem>
#include <boost/program_options.hpp>

#include <base/types.h>
#include <base/scope_guard.h>
#include <Core/Defines.h>
#include <Core/Types.h>
#include <Common/Exception.h>
#include <Common/re2.h>
#include <Common/RemoteHostFilter.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobReferenceWalker.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <IO/S3/Client.h>
#include <IO/S3/URI.h>
#include <IO/S3/Credentials.h>
#include <IO/S3Settings.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context.h>
#include <Poco/Util/XMLConfiguration.h>
#if USE_SSL
#include <Poco/Net/Context.h>
#include <Poco/Net/SSLManager.h>
#endif

#include <chrono>
#include <ctime>
#include <fcntl.h>
#include <unistd.h>

/// `clickhouse shared-merge-tree-orphan-inventory`: a read-only inventory of the S3 objects under a disk's object key prefix.
///
/// It walks the disk's Keeper metadata tree (KeeperBlobReferenceWalker, which only reads Keeper) and lists the S3 objects of the
/// same prefix; every S3 object is classified against the referenced set. Nothing is deleted and nothing is written to Keeper or
/// S3: the only output is a local report (a TSV or JSONL file, written to a temporary file, fsynced and atomically renamed). An
/// object that no Keeper node mentions is only an `orphan_candidate` when the walk is complete and undegraded and the object is
/// older than `--min-age-sec` at the time the Keeper traversal started; even then it is a candidate, not a proof that it can be
/// deleted.
int mainEntryClickHouseSharedMergeTreeOrphanInventory(int argc, char ** argv);

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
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

/// The only accepted slash convention: a Keeper root is exactly `/prefix` (one leading slash, no trailing slash, no empty
/// components); an S3 key prefix is exactly `prefix` (no leading slash, at most one trailing slash). Anything else is refused
/// instead of being normalized: `prefix//` and `prefix/` are different S3 prefixes.
String normalizeKeeperRoot(const String & raw)
{
    if (raw.empty() || raw == "/")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The --keeper-path must not be empty or the root '/'");
    if (raw.front() != '/' || raw.find("//") != String::npos || raw.back() == '/')
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The --keeper-path must be exactly '/prefix' (one leading slash, no trailing slash, no empty components): '{}'", raw);
    return raw;
}

String normalizeObjectKeyPrefix(const String & raw, bool allow_trailing_slash)
{
    String result = raw;
    if (allow_trailing_slash && result.size() > 1 && result.back() == '/')
        result.pop_back();
    if (result.empty() || result.front() == '/' || result.back() == '/' || result.find("//") != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The object key prefix must be 'prefix' (no leading slash, no empty components, no trailing slash): '{}'", raw);
    return result;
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

}
}

int mainEntryClickHouseSharedMergeTreeOrphanInventory(int argc, char ** argv)
try
{
    namespace po = boost::program_options;
    using namespace DB;

    po::options_description desc("Allowed options");
    desc.add_options()
        ("help,h", "produce help message")
        ("keeper-address,a", po::value<std::string>()->required(),
            "addresses of ZooKeeper instances, comma separated. Example: example01e.clickhouse.com:2181")
        ("keeper-path,p", po::value<std::string>()->required(),
            "the Keeper prefix of the disk (equals the object key prefix under the default key generator), e.g. /clickhouse-smt-test/run123")
        ("endpoint", po::value<std::string>()->required(),
            "the S3 endpoint URL, e.g. https://s3.example.com:9000/bucket/prefix/ (the bucket is the first path segment, the rest is the key prefix)")
        ("bucket", po::value<std::string>(), "the S3 bucket; must match the bucket in --endpoint when both are given")
        ("object-key-prefix", po::value<std::string>(),
            "the S3 object key prefix (no leading slash); defaults to --keeper-path without its leading slash. It must match the Keeper root literally")
        ("min-age-sec", po::value<UInt64>()->default_value(3600),
            "an unmatched object is an orphan_candidate only when its mtime is at least this old at the start of the Keeper walk; minimum 3600")
        ("allow-short-min-age", "test-only: allow --min-age-sec below 3600; the report then does not claim the production lower bound")
        ("batch-size", po::value<UInt64>(), "Keeper multi-read page size hint (still capped by max_request_size)")
        ("output,o", po::value<std::string>()->required(), "report file (written via a temporary file and atomically renamed)")
        ("output-format", po::value<std::string>()->default_value("tsv"), "report format: tsv or jsonl")
        ("include-referenced", "also report fully referenced objects (default reports everything except `referenced`)")
        ("ca-file", po::value<std::string>(), "CA bundle for the S3 endpoint (optional; env SMT_S3_CA / AWS_CA_BUNDLE are used otherwise)");

    po::variables_map options;
    po::store(po::parse_command_line(argc, argv, desc), options);

    if (options.contains("help"))
    {
        std::cout << "Read-only inventory of the S3 objects under a Keeper-metadata disk prefix.\n"
                     "Nothing is deleted and nothing is written to Keeper or S3; the output is a local report.\n\n"
                     "Usage: " << argv[0] << " --keeper-address <host:port> --keeper-path <disk prefix> --endpoint <s3 url> --output <file>\n"
                  << desc << std::endl;
        return 0;
    }

    po::notify(options);

    const String address = options.at("keeper-address").as<std::string>();

    const String keeper_path = normalizeKeeperRoot(options.at("keeper-path").as<std::string>());

    String object_key_prefix;
    if (options.contains("object-key-prefix"))
        object_key_prefix = normalizeObjectKeyPrefix(options.at("object-key-prefix").as<std::string>(), /*allow_trailing_slash=*/ false);
    else
        object_key_prefix = normalizeObjectKeyPrefix(keeper_path.substr(1), /*allow_trailing_slash=*/ false);

    /// The caller pairs a Keeper root and an S3 prefix: they must correspond literally (only the leading/trailing slash
    /// convention differs).
    if (keeper_path != "/" + object_key_prefix)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The Keeper root '{}' and the object key prefix '{}' do not correspond: they must match literally",
            keeper_path, object_key_prefix);

    UInt64 min_age_sec = options.at("min-age-sec").as<UInt64>();
    const bool allow_short_min_age = options.contains("allow-short-min-age");
    if (!allow_short_min_age && min_age_sec < 3600)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "--min-age-sec {} is below the production lower bound of 3600 seconds; pass --allow-short-min-age only for tests",
            min_age_sec);

    const String output = options.at("output").as<std::string>();
    String output_format = options.at("output-format").as<std::string>();
    if (output_format != "tsv" && output_format != "jsonl")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--output-format must be tsv or jsonl, got '{}'", output_format);
    const bool include_referenced = options.contains("include-referenced");
    const size_t batch_size_hint = options.contains("batch-size") ? static_cast<size_t>(options.at("batch-size").as<UInt64>()) : 0;

    /// Validate the report path up front: no trailing slash, not a directory, and a writable parent directory.
    if (!output.empty() && output.back() == '/')
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--output must be a file path, not a directory (no trailing slash): '{}'", output);
    {
        const std::filesystem::path output_path(output);
        if (std::filesystem::is_directory(output_path))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "--output must not be an existing directory: '{}'", output);
        std::filesystem::path parent = output_path.parent_path();
        if (parent.empty())
            parent = ".";
        if (!std::filesystem::is_directory(parent))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The parent directory of --output does not exist: '{}'", parent.string());
        if (::access(parent.c_str(), W_OK) != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The parent directory of --output is not writable: '{}'", parent.string());
    }

    const String endpoint = options.at("endpoint").as<std::string>();
    String bucket;
    if (options.contains("bucket"))
        bucket = options.at("bucket").as<std::string>();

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

    String ca_file = options.contains("ca-file") ? options.at("ca-file").as<std::string>() : String();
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

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeOrphanInventory");
    auto zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(address);

    KeeperBlobReferenceWalker walker(batch_size_hint);
    KeeperBlobReferenceWalker::WalkResult walk = walker.walk(zookeeper, keeper_path);

    /// The S3 prefix is the object key prefix with a trailing slash (so a prefix that is also the prefix of another disk's is not
    /// swept in). The bucket is the first path segment of the endpoint; --bucket must not silently override it.
    RemoteHostFilter remote_host_filter; /// Must outlive the S3 client and the async list iterator (the client holds a reference).
    ObjectStoragePtr s3;
#if USE_AWS_S3
    {
        S3::URI uri(endpoint, false, true, S3UriStyle::AUTO);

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
        const String url_key_prefix = uri.key.empty() ? String() : normalizeObjectKeyPrefix(uri.key, /*allow_trailing_slash=*/ true);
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
            createObjectStorageKeyGeneratorByPrefix(uri.key), "shared-merge-tree-orphan-inventory");
    }
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The S3 orphan inventory needs a build with S3 support");
#endif

    const String s3_prefix = object_key_prefix + "/";
    const String layout_regex = "^" + re2::RE2::QuoteMeta(object_key_prefix) + "/[a-z]{3}/[a-z]{29}$";
    re2::RE2 layout_pattern(layout_regex);

    const Int64 scan_start_sec = static_cast<Int64>(std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()));
    const Int64 keeper_start_sec = static_cast<Int64>(std::chrono::system_clock::to_time_t(walk.keeper_start));

    std::vector<InventoryRow> rows;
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
        else if (!row.mtime_known || row.mtime_sec > scan_start_sec)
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
            emit("scan_start", formatTime(scan_start_sec));
            emit("scan_end", formatTime(scan_end_sec));
            emit("keeper_start", formatTime(keeper_start_sec));
            emit("bucket", bucket);
            emit("object_key_prefix", object_key_prefix);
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
            emit("no_delete_authorization", "this report is a candidate list, not a deletion authorization");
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
    if (!walk.unparseable_nodes.empty())
        std::cerr << "Unparseable Keeper nodes (" << walk.unparseable_nodes.size() << "): " << unparseable_list << std::endl;
    if (!walk.refcount_mismatch.empty())
        std::cerr << "Refcount mismatches (" << walk.refcount_mismatch.size() << "): " << refcount_mismatch_list << std::endl;
    if (!walk.layout_violations.empty())
        std::cerr << "Unknown-layout nodes (" << walk.layout_violations.size() << "): " << layout_violations_list << std::endl;
    return 0;
}
catch (...)
{
    std::cerr << DB::getCurrentExceptionMessage(false) << '\n';
    return 1;
}
