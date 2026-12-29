#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>

#include <Backups/SnapshotCommon.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/SharedCatalog/SharedCatalogHistory.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <limits>
#include <string_view>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int LIMIT_EXCEEDED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_FORMAT;
}

namespace
{

constexpr Int32 VERSION_TO_WARN = 1'000'000'000;
constexpr Int32 VERSIONS_RESERVED = 1000;

UUID parseFormatVersion(const CatalogPaths & paths, std::string_view data)
{
    const auto values = tryParseSnapshotMountRecord(data, {"catalog_uuid"});
    if (!values || !isCanonicalUUIDString((*values)[0]))
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Node {} is malformed or has an unknown version: "
            "this server cannot use the Shared Catalog at {}", paths.formatVersion(), paths.getRoot());
    return parseFromString<UUID>((*values)[0]);
}

std::optional<UUID> tryReadCatalogUUID(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths)
{
    String data;
    if (!zookeeper->tryGet(paths.formatVersion(), data))
        return std::nullopt;
    return parseFormatVersion(paths, data);
}

/// ClickHouse Keeper numbers a sequential node by how many children were ever created in the parent, Apache ZooKeeper counts the removals
/// too. The numbers of the history must have no holes, so creates a node, removes it and creates another one: its number must be 1.
/// It is one multi that also removes everything, so nothing is left whatever happens.
void verifySequentialNodes(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths)
{
    const String directory = paths.getRoot() + "_probe_" + toString(UUIDHelpers::generateV4());
    const String prefix = directory + "/n-";
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(directory, "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(prefix, "", zkutil::CreateMode::PersistentSequential));
    ops.emplace_back(zkutil::makeRemoveRequest(prefix + "0000000000", -1));
    ops.emplace_back(zkutil::makeCreateRequest(prefix, "", zkutil::CreateMode::PersistentSequential));
    ops.emplace_back(zkutil::makeRemoveRequest(prefix + "0000000001", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(directory, -1));
    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses);
    if (code == Coordination::Error::ZNONODE && zkutil::getFailedOpIndex(code, responses) > 0)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The Shared Catalog needs ClickHouse Keeper: this coordination service numbers sequential nodes in another way");
    zkutil::KeeperMultiException::check(code, ops, responses);
}

}

String CatalogPaths::object(const UUID & uuid) const
{
    return uuids() + "/" + toString(uuid);
}

String CatalogPaths::databaseName(const String & name) const
{
    return databaseNames() + "/" + escapeForFileName(name);
}

String CatalogPaths::tableNames(const UUID & database_uuid) const
{
    return tableNames() + "/" + toString(database_uuid);
}

String CatalogPaths::tableName(const UUID & database_uuid, const String & name) const
{
    return tableNames(database_uuid) + "/" + escapeForFileName(name);
}

String CatalogPaths::historyEntry(Int32 seq) const
{
    return history() + "/" + getCatalogHistoryNodeName(seq);
}

String CatalogPaths::newHistoryEntry() const
{
    return history() + "/" + String(CATALOG_HISTORY_NODE_PREFIX);
}

zkutil::ZooKeeperPtr CatalogSession::getAfterFence(const zkutil::ZooKeeperPtr & lost) const
{
    if (!lost->expired())
        lost->finalize("The outcome of a commit to the Shared Catalog is not known");
    auto zookeeper = getter();
    if (zookeeper == lost || zookeeper->expired())
        throw zkutil::KeeperException::fromMessage(Coordination::Error::ZSESSIONEXPIRED, "There is no new session with Keeper yet");
    /// The node of the session is changed by now, so a request of the old session has been applied before that, or it never will be.
    /// This server may be connected to a Keeper node that has not seen it yet.
    zookeeper->sync(paths.uuids());
    return zookeeper;
}

std::vector<size_t> planCatalogReadBatches(const std::vector<size_t> & sizes, const CatalogReadLimits & limits)
{
    std::vector<size_t> ends;
    size_t begin = 0;
    size_t bytes = 0;
    for (size_t i = 0; i < sizes.size(); ++i)
    {
        if (i > begin && (i - begin >= limits.max_entries || bytes + sizes[i] > limits.max_bytes))
        {
            ends.push_back(i);
            begin = i;
            bytes = 0;
        }
        bytes += sizes[i];
    }
    if (!sizes.empty())
        ends.push_back(sizes.size());
    return ends;
}

std::vector<Coordination::GetResponse> readCatalogNodes(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths, const CatalogReadLimits & limits, std::vector<size_t> sizes)
{
    auto check = [&](Coordination::Error error, size_t i)
    {
        if (error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(error, paths[i]);
    };

    if (sizes.empty() && paths.size() == 1)
        sizes.push_back(0);
    if (sizes.empty())
    {
        sizes.reserve(paths.size());
        for (size_t begin = 0; begin < paths.size(); begin += limits.max_entries)
        {
            const Strings page(paths.begin() + begin, paths.begin() + std::min(paths.size(), begin + limits.max_entries));
            auto stats = zookeeper->exists(page);
            for (size_t i = 0; i < page.size(); ++i)
            {
                check(stats[i].error, begin + i);
                sizes.push_back(static_cast<size_t>(std::max(0, stats[i].stat.dataLength)));
            }
        }
    }

    std::vector<Coordination::GetResponse> result;
    result.reserve(paths.size());
    size_t begin = 0;
    for (const size_t end : planCatalogReadBatches(sizes, limits))
    {
        const Strings page(paths.begin() + begin, paths.begin() + end);
        auto nodes = zookeeper->tryGet(page);
        for (size_t i = 0; i < page.size(); ++i)
        {
            check(nodes[i].error, begin + i);
            result.push_back(nodes[i]);
        }
        begin = end;
    }
    return result;
}

CatalogVersions readCatalogVersions(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths)
{
    const Coordination::Requests requests{zkutil::makeExistsRequest(paths.uuids()), zkutil::makeListRequest(paths.history())};
    const auto responses = zookeeper->multi(requests);
    const auto & names = dynamic_cast<const Coordination::ListResponse &>(*responses.at(1)).names;

    CatalogVersions versions;
    versions.version = dynamic_cast<const Coordination::ExistsResponse &>(*responses.at(0)).stat.version;
    if (names.empty())
    {
        if (versions.version != 0)
            throw Exception(ErrorCodes::UNKNOWN_FORMAT,
                "The history of the Shared Catalog is empty, but its version is {}: the entries were removed by hand", versions.version);
        return versions;
    }
    versions.first_seq = std::numeric_limits<Int32>::max();
    for (const auto & name : names)
    {
        const Int32 seq = parseCatalogHistoryNodeName(name);
        versions.first_seq = std::min(versions.first_seq, seq);
        versions.last_seq = std::max(versions.last_seq, seq);
    }
    return versions;
}

void checkCatalogKeeperFeatures(const zkutil::ZooKeeper & zookeeper)
{
    using enum KeeperFeatureFlag;
    for (const auto & [flag, name] : std::initializer_list<std::pair<KeeperFeatureFlag, std::string_view>>{
             {MULTI_READ, "MULTI_READ"},
             {CHECK_NOT_EXISTS, "CHECK_NOT_EXISTS"},
             {CHECK_STAT, "CHECK_STAT"},
             {FILTERED_LIST, "FILTERED_LIST"},
             {LIST_WITH_STAT_AND_DATA, "LIST_WITH_STAT_AND_DATA"},
             {CREATE_IF_NOT_EXISTS, "CREATE_IF_NOT_EXISTS"}})
        if (!zookeeper.isFeatureEnabled(flag))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The Shared Catalog needs the feature {} of ClickHouse Keeper, this coordination service does not have it", name);
}

UUID readCatalogUUID(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths)
{
    if (const auto uuid = tryReadCatalogUUID(zookeeper, paths))
        return *uuid;
    throw Exception(ErrorCodes::UNKNOWN_FORMAT, "There is no Shared Catalog at {}: no node `format_version`", paths.getRoot());
}

UUID initializeCatalogRoot(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths)
{
    if (const auto uuid = tryReadCatalogUUID(zookeeper, paths))
        return *uuid;

    zookeeper->createAncestors(paths.getRoot());
    verifySequentialNodes(zookeeper, paths);

    const UUID catalog_uuid = UUIDHelpers::generateV4();
    const String catalog_uuid_text = toString(catalog_uuid);
    Coordination::Requests ops;
    auto create = [&](const String & path, const String & data)
    {
        ops.emplace_back(zkutil::makeCreateRequest(path, data, zkutil::CreateMode::Persistent));
    };
    create(paths.getRoot(), "");
    create(paths.formatVersion(), serializeSnapshotMountRecord({{"catalog_uuid", catalog_uuid_text}}));
    create(paths.uuids(), "");
    create(paths.names(), "");
    create(paths.databaseNames(), "");
    create(paths.tableNames(), "");
    create(paths.replicas(), "");
    create(paths.history(), "");

    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses);
    if (code == Coordination::Error::ZNODEEXISTS)
        return readCatalogUUID(zookeeper, paths);   /// Another server was faster, or it is something else, and then this throws.
    zkutil::KeeperMultiException::check(code, ops, responses);
    LOG_INFO(getLogger("SharedCatalog"), "Created the Shared Catalog {} at {}", catalog_uuid_text, paths.getRoot());
    return catalog_uuid;
}

void checkCatalogVersionForNewDDL(Int32 version)
{
    if (version > std::numeric_limits<Int32>::max() - VERSIONS_RESERVED)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED,
            "The version {} of the Shared Catalog is close to its limit, no new DDL queries are possible. "
            "Stop the servers and create the catalog again", version);
    if (version > VERSION_TO_WARN)
        LOG_WARNING(getLogger("SharedCatalog"), "The version {} of the Shared Catalog approaches its limit {}",
            version, std::numeric_limits<Int32>::max());
}

}
