#include <Interpreters/SharedCatalogInspection.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <algorithm>
#include <utility>

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int HAVE_DEPENDENT_OBJECTS;
    extern const int UNKNOWN_FORMAT;
}

namespace
{

/// To read the contents while nobody changes them.
constexpr size_t MAX_STABLE_READS = 3;

/// The children, or nothing if there is no node.
Strings listChildren(const zkutil::ZooKeeperPtr & zookeeper, const String & path)
{
    Strings children;
    const auto code = zookeeper->tryGetChildren(path, children);
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(code, path);
    std::ranges::sort(children);
    return children;
}

/// The data of the children by their names.
std::map<String, String> readChildren(const zkutil::ZooKeeperPtr & zookeeper, const String & path, const CatalogReadLimits & limits)
{
    const auto children = listChildren(zookeeper, path);
    Strings paths;
    paths.reserve(children.size());
    for (const auto & child : children)
        paths.push_back(path + "/" + child);
    std::map<String, String> result;
    if (paths.empty())
        return result;
    const auto nodes = readCatalogNodes(zookeeper, paths, limits);
    for (size_t i = 0; i < nodes.size(); ++i)
        if (nodes[i].error == Coordination::Error::ZOK)
            result.emplace(children[i], nodes[i].data);
    return result;
}

/// The reasons are texts of exceptions.
std::map<UUID, String> readReasons(
    const zkutil::ZooKeeperPtr & zookeeper, const String & path, const CatalogReadLimits & limits, Strings & malformed_nodes)
{
    std::map<UUID, String> result;
    for (const auto & [name, reason] : readChildren(zookeeper, path, limits))
    {
        if (isCanonicalUUIDString(name))
            result.emplace(parseFromString<UUID>(name), hideSecretsInText(reason));
        else
            malformed_nodes.push_back(path + "/" + name);
    }
    return result;
}

void readObjects(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits, CatalogContents & contents)
{
    UUIDs uuids;
    Strings nodes;
    for (const auto & name : listChildren(zookeeper, paths.uuids()))
    {
        if (!isCanonicalUUIDString(name))
        {
            contents.state.malformed.emplace(UUIDHelpers::Nil, CatalogTargetState::Malformed{
                .identity = {}, .reason = fmt::format("'{}' is not a UUID", name)});
            continue;
        }
        uuids.push_back(parseFromString<UUID>(name));
        nodes.push_back(paths.uuids() + "/" + name);
    }
    if (nodes.empty())
        return;

    const auto records = readCatalogNodes(zookeeper, nodes, limits);
    for (size_t i = 0; i < records.size(); ++i)
    {
        if (records[i].error != Coordination::Error::ZOK)
            continue;
        const auto & stat = records[i].stat;
        try
        {
            auto object = parseCatalogObject(uuids[i], records[i].data, stat);
            if (object.record.stage == CatalogObjectStage::Intention)
                contents.intentions.emplace(uuids[i], CatalogContents::Intention{
                    .object = std::move(object), .is_locked = zookeeper->exists(paths.intentionLock(uuids[i]))});
            else
                contents.state.objects.emplace(uuids[i], std::make_shared<const CatalogObject>(std::move(object)));
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::UNKNOWN_FORMAT)
                throw;
            contents.state.malformed.emplace(uuids[i], CatalogTargetState::Malformed{
                .identity = {.uuid = uuids[i], .czxid = stat.czxid, .version = stat.version}, .reason = e.message()});
        }
    }
}

void readHistory(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits, CatalogContents & contents)
{
    for (const auto & [name, data] : readChildren(zookeeper, paths.history(), limits))
    {
        CatalogContents::HistoryEntry history_entry;
        try
        {
            history_entry.entry = CatalogHistoryEntry::parse(name, data);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::UNKNOWN_FORMAT)
                throw;
            history_entry.problem = e.message();
        }
        contents.history.emplace(parseCatalogHistoryNodeName(name), std::move(history_entry));
    }
}

void readNames(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits, CatalogContents & contents)
{
    auto read_directory = [&](const String & directory)
    {
        for (auto & [name, uuid] : readChildren(zookeeper, directory, limits))
            contents.names.emplace(directory + "/" + name, uuid);
    };
    read_directory(paths.databaseNames());
    for (const auto & database_uuid : listChildren(zookeeper, paths.tableNames()))
    {
        contents.table_name_directories.insert(database_uuid);
        read_directory(paths.tableNames() + "/" + database_uuid);
    }
}

void readReplicas(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits, CatalogContents & contents)
{
    for (const auto & [name, version_text] : readChildren(zookeeper, paths.replicas(), limits))
    {
        CatalogContents::Replica replica;
        Int32 version = 0;
        if (tryParse(version, version_text) && version >= 0)
            replica.version = version;
        String info;
        if (zookeeper->tryGet(paths.replicaInfo(name), info))
            replica.info = CatalogReplicaInfo::tryParse(info);
        replica.is_active = zookeeper->exists(paths.replicaActive(name));
        replica.failed = readReasons(zookeeper, paths.replicaFailed(name), limits, replica.malformed_nodes);
        replica.pending = readReasons(zookeeper, paths.replicaPending(name), limits, replica.malformed_nodes);
        contents.replicas.emplace(name, std::move(replica));
    }
}

CatalogContents readContentsOnce(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits)
{
    CatalogContents contents;
    contents.catalog_uuid = readCatalogUUID(zookeeper, paths);
    contents.state.versions = readCatalogVersions(zookeeper, paths);
    readObjects(zookeeper, paths, limits, contents);
    readNames(zookeeper, paths, limits, contents);
    readHistory(zookeeper, paths, limits, contents);
    readReplicas(zookeeper, paths, limits, contents);
    for (const auto & [uuid, object] : contents.state.objects)
        if (object->record.stage == CatalogObjectStage::DropInProgress && object->record.cleanup != CatalogCleanup::Done)
            if (auto problem = findCatalogInstanceProblem(zookeeper, contents.catalog_uuid, *object))
                contents.stopped_removals.emplace(uuid, std::move(*problem));
    contents.is_stable = readCatalogVersions(zookeeper, paths).version == contents.state.versions.version;
    return contents;
}

}

CatalogContents readCatalogContents(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits)
{
    zookeeper->sync(paths.uuids());
    auto contents = readContentsOnce(zookeeper, paths, limits);
    for (size_t attempt = 1; attempt < MAX_STABLE_READS && !contents.is_stable; ++attempt)
        contents = readContentsOnce(zookeeper, paths, limits);
    return contents;
}

std::vector<CatalogProblem> checkCatalogContents(
    const CatalogContents & contents, const CatalogPaths & paths, UInt64 intention_timeout_seconds, UInt64 now)
{
    std::vector<CatalogProblem> problems;
    auto add = [&](String object, String text) { problems.push_back({.object = std::move(object), .text = std::move(text)}); };
    const auto & versions = contents.state.versions;

    /// The version grows by one with every entry, and there is one more version than the number of the last entry.
    if (versions.version != versions.last_seq + 1)
        add(paths.uuids(), fmt::format("version {} does not match the last entry {} of the history", versions.version, versions.last_seq));
    if (!contents.history.empty())
    {
        const Int32 first = contents.history.begin()->first;
        const Int32 last = contents.history.rbegin()->first;
        if (contents.history.size() != static_cast<size_t>(last - first) + 1)
            add(paths.history(), fmt::format("there are {} entries from {} to {}: some of them are missing", contents.history.size(), first, last));
    }
    for (const auto & [seq, entry] : contents.history)
        if (!entry.entry)
            add(getCatalogHistoryNodeName(seq), entry.problem);

    for (const auto & [uuid, problem] : findCatalogStateProblems(contents.state))
        add(toString(uuid), problem);

    /// `names` must be exactly what the records say.
    std::map<String, UUID> expected_names;
    for (const auto & [uuid, object] : contents.state.objects)
    {
        const auto & record = object->record;
        if (record.isDatabase() && !contents.table_name_directories.contains(toString(uuid)))
            add(toString(uuid), fmt::format("there is no node {}", paths.tableNames(uuid)));
        if (record.hasNameNode())
            expected_names.emplace(record.isDatabase() ? paths.databaseName(record.name) : paths.tableName(record.parent_uuid, record.name), uuid);
    }
    for (const auto & [path, uuid] : expected_names)
    {
        const auto it = contents.names.find(path);
        if (it == contents.names.end())
            add(toString(uuid), fmt::format("the node of its name {} does not exist", path));
        else if (it->second != toString(uuid))
            add(toString(uuid), fmt::format("the node of its name {} is of object '{}'", path, it->second));
    }
    for (const auto & [path, uuid] : contents.names)
        if (!expected_names.contains(path))
            add(path, fmt::format("there is no visible object with this name, the node says '{}'", uuid));
    for (const auto & database_uuid : contents.table_name_directories)
    {
        const auto database = isCanonicalUUIDString(database_uuid) ? contents.state.tryGet(parseFromString<UUID>(database_uuid)) : nullptr;
        if (!database || !database->record.isDatabase())
            add(paths.tableNames() + "/" + database_uuid, "there is no such database");
    }

    for (const auto & [uuid, intention] : contents.intentions)
    {
        const auto & record = intention.object.record;
        if (!intention.is_locked && now > record.create_time && now - record.create_time > intention_timeout_seconds)
            add(toString(uuid), fmt::format("the creation of `{}` began {} seconds ago, and nobody continues it",
                record.name, now - record.create_time));
        if (!contents.state.tryGetParent(record))
            add(toString(uuid), fmt::format("table `{}` is being created in database {}, which does not exist",
                record.name, toString(record.parent_uuid)));
    }

    for (const auto & [uuid, problem] : contents.stopped_removals)
        add(toString(uuid), fmt::format("its removal has stopped, find out where its data is: {}", problem));

    for (const auto & [name, replica] : contents.replicas)
    {
        const String object = fmt::format("replica {}", name);
        if (!replica.version || !replica.info)
            add(object, "its nodes are malformed");
        for (const auto & node : replica.malformed_nodes)
            add(object, fmt::format("node '{}' has a malformed name: it is not a UUID", node));
        if (contents.is_stable && replica.version && *replica.version > versions.version)
            add(object, fmt::format("it has applied version {}, but the catalog has version {}", *replica.version, versions.version));
        for (const auto & [uuid, reason] : replica.failed)
            add(object, fmt::format("object {} is broken there: {}", toString(uuid), reason));
    }
    return problems;
}

std::optional<String> findCatalogInstanceProblem(
    const zkutil::ZooKeeperPtr & zookeeper, const UUID & catalog_uuid, const CatalogObject & object)
{
    const auto & record = object.record;
    if (!record.instance || record.cleanup == CatalogCleanup::Done)
        return std::nullopt;

    if (const auto * table = std::get_if<SharedMergeTreeInstance>(&*record.instance))
    {
        const auto nodes = readSharedMergeTreeRootNodes(zookeeper, table->zookeeper_path);
        const auto problem = findSharedMergeTreeInstanceProblem(nodes, *table, makeCatalogOwner(catalog_uuid, object.identity.uuid, *table));
        if (!problem)
            return std::nullopt;
        return fmt::format("table {} in Keeper with directory {} on the disk with the root {} in Keeper (objects in {}): {}",
            table->zookeeper_path, table->path_on_disk, table->disk.metadata_zookeeper_path, table->disk.objects_namespace, *problem);
    }

    Coordination::Stat stat;
    const String & path = *record.getInstancePath();
    if (!zookeeper->exists(path, &stat))
        return fmt::format("the coordination root {} does not exist", path);
    if (stat.czxid != record.getInstanceCzxid())
        return fmt::format("the coordination root {} was created again", path);
    return std::nullopt;
}

void addNoDropLockChecks(Coordination::Requests & requests, const CatalogPaths & paths, const CatalogObject & object)
{
    requests.emplace_back(zkutil::makeCheckRequest(paths.dropLock(object.identity.uuid), -1, /*not_exists=*/ true));
    if (object.record.main_uuid != UUIDHelpers::Nil)
        requests.emplace_back(zkutil::makeCheckRequest(paths.dropLock(object.record.main_uuid), -1, /*not_exists=*/ true));
}

void checkCatalogDatabaseIsEmpty(const CatalogTargetState & state, const UUID & database_uuid)
{
    size_t count = 0;
    String example;
    for (const auto & [uuid, object] : state.objects)
    {
        const auto & record = object->record;
        if (record.isDatabase() || record.parent_uuid != database_uuid || record.isDropped())
            continue;
        ++count;
        example = fmt::format("`{}` ({})", record.name, toString(uuid));
    }
    if (count)
        throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS,
            "Database {} of the Shared Catalog still has {} tables, e.g. {}: drop them before", database_uuid, count, example);
}

std::vector<CatalogPlan::Target> makeCatalogDropTargets(
    const CatalogTargetState & state, const UUID & uuid, UInt64 drop_delay_seconds, UInt64 now)
{
    const auto object = state.tryGet(uuid);
    if (!object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no object {} in the Shared Catalog, or its record is malformed", uuid);
    const auto & record = object->record;
    if (record.isDropped())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Object {} (`{}`) is dropped already, it is {}", uuid, record.name, toText(record.stage));
    /// If there is no main object, the group is broken, and this is the only way to get rid of the table.
    if (record.main_uuid != UUIDHelpers::Nil && state.tryGet(record.main_uuid))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table {} (`{}`) is an inner table of {}, drop that one", uuid, record.name, record.main_uuid);

    std::vector<CatalogPlan::Target> targets;
    auto add = [&](const CatalogObject & dropped, CatalogDropReason reason, UInt64 delay_seconds) -> CatalogRecord &
    {
        CatalogPlan::Target target;
        target.uuid = dropped.identity.uuid;
        target.before = dropped;
        target.after = dropped.record;
        target.after->stage = CatalogObjectStage::DropScheduled;
        target.after->drop_reason = reason;
        target.after->drop_time = now;
        target.after->drop_delay_seconds = delay_seconds;
        targets.push_back(std::move(target));
        return *targets.back().after;
    };

    add(*object, CatalogDropReason::Query, drop_delay_seconds);
    if (record.isDatabase())
        return targets;
    for (const auto & [inner_uuid, inner] : state.objects)
    {
        if (inner->record.main_uuid != uuid || inner->record.isDropped())
            continue;
        if (inner->record.inner_role == CatalogInnerRole::Target)
        {
            add(*inner, CatalogDropReason::Query, drop_delay_seconds);
            continue;
        }
        /// The temporary table of a refresh leaves the group, and nobody needs it any more (5.7).
        auto & after = add(*inner, CatalogDropReason::Refresh, /*delay_seconds=*/ 0);
        after.main_uuid = UUIDHelpers::Nil;
        after.inner_role = CatalogInnerRole::None;
    }
    return targets;
}

}
