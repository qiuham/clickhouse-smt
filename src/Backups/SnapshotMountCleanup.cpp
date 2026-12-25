#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/SnapshotMountCleanup.h>

#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Storages/SharedMergeTree/KeeperMultiRead.h>
#include <Storages/StorageSharedMergeTree.h>

#include <algorithm>
#include <filesystem>

namespace fs = std::filesystem;

namespace DB
{

namespace
{

std::optional<SnapshotMountTableState::Node> tryReadNode(const zkutil::ZooKeeperPtr & zookeeper, const String & path, String * data = nullptr)
{
    Coordination::Stat stat;
    String unused;
    if (!zookeeper->tryGet(path, data ? *data : unused, &stat))
        return std::nullopt;
    return SnapshotMountTableState::Node{stat.czxid, stat.version, stat.cversion};
}

SnapshotMountTableState readSnapshotMountTableState(const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, const String & mount_id)
{
    const fs::path table_path = zookeeper_path;
    const fs::path mount_path = table_path / SNAPSHOT_MOUNT_TABLE_NODE;
    SnapshotMountTableState state;

    state.table = tryReadNode(zookeeper, table_path);
    if (!state.table)
        return state;
    String mount_data;
    state.mount = tryReadNode(zookeeper, mount_path, &mount_data);
    if (!state.mount)
        return state;
    state.source_info = tryParseSnapshotMountSourceInfo(mount_data);
    if (!state.source_info || state.source_info->mount_id != mount_id)
        return state;

    state.dropped = tryReadNode(zookeeper, table_path / "dropped");
    state.drop_lock_exists = zookeeper->exists(table_path / "dropped" / "lock");
    state.creating_exists = zookeeper->exists(mount_path / SNAPSHOT_MOUNT_CREATING_NODE);
    state.ready_exists = zookeeper->exists(mount_path / SNAPSHOT_MOUNT_READY_NODE);
    tryReadNode(zookeeper, table_path / "path_on_disk", &state.path_on_disk);

    /// The names and the cversion come from one answer.
    Strings names;
    Coordination::Stat replicas_stat;
    const auto code = zookeeper->tryGetChildren(table_path / "replicas", names, &replicas_stat);
    if (code == Coordination::Error::ZNONODE)
        return state;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, table_path / "replicas");
    state.replicas_node = SnapshotMountTableState::Node{replicas_stat.czxid, replicas_stat.version, replicas_stat.cversion};

    for (const auto & name : names)
    {
        const fs::path replica_path = table_path / "replicas" / name;
        SnapshotMountTableState::Replica replica;
        replica.name = name;
        String host;
        replica.host = tryReadNode(zookeeper, replica_path / "host", &host);
        replica.never_activated = replica.host && host.empty() && !zookeeper->exists(replica_path / "is_active");
        zookeeper->tryGet(replica_path / "creator_info", replica.creator_info);
        state.replicas.push_back(std::move(replica));
    }
    return state;
}

bool isStale(SnapshotMountPinState pin_state)
{
    switch (pin_state)
    {
        case SnapshotMountPinState::TableRemoved:
        case SnapshotMountPinState::NotMountedTable:
        case SnapshotMountPinState::ReplacedByNewMount:
        case SnapshotMountPinState::DropInterrupted:
        case SnapshotMountPinState::NoReplicas:
        case SnapshotMountPinState::NeverActivated:
            return true;
        case SnapshotMountPinState::BeingDropped:
        case SnapshotMountPinState::Contradiction:
        case SnapshotMountPinState::Valid:
            return false;
    }
    UNREACHABLE();
}

std::string_view describe(SnapshotMountPinState pin_state)
{
    switch (pin_state)
    {
        case SnapshotMountPinState::TableRemoved: return "the table does not exist";
        case SnapshotMountPinState::NotMountedTable: return "the table at this path is not a mounted one";
        case SnapshotMountPinState::ReplacedByNewMount: return "another mounted table was created at this path";
        case SnapshotMountPinState::DropInterrupted: return "the DROP of the table was interrupted";
        case SnapshotMountPinState::NoReplicas: return "the table has no replicas";
        case SnapshotMountPinState::NeverActivated: return "the creation of the table was interrupted";
        case SnapshotMountPinState::BeingDropped: return "the table is being dropped";
        case SnapshotMountPinState::Contradiction: return "the pin and the table contradict each other";
        case SnapshotMountPinState::Valid: return "the table is mounted";
    }
    UNREACHABLE();
}

/// The table of 6c design 5.6.2: the pin is removed only together with everything its state was derived from.
Coordination::Requests makeRemoveStalePinRequests(
    const zkutil::ZooKeeperPtr & zookeeper, const String & pin_path, const Coordination::Stat & pin_stat,
    const String & zookeeper_path, SnapshotMountPinState pin_state, const SnapshotMountTableState & state)
{
    const fs::path table_path = zookeeper_path;
    const fs::path mount_path = table_path / SNAPSHOT_MOUNT_TABLE_NODE;
    /// `removePinIfStale` returns before this for the holder of a BACKUP FROM SNAPSHOT.
    chassert(!fs::path(pin_path).filename().string().starts_with(SNAPSHOT_BACKUP_HOLDER_PREFIX));

    Coordination::Requests ops;
    auto check_stat = [&](const String & path, int32_t version, int64_t czxid, int32_t cversion = -1)
    {
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(path, version, czxid, /*ephemeral_owner=*/ -1, cversion));
    };
    auto check_not_exists = [&](const String & path) { zkutil::addCheckNotExistsRequest(ops, *zookeeper, path); };
    auto check_table = [&] { check_stat(table_path, -1, state.table->czxid); };
    auto check_mount = [&] { check_stat(mount_path, state.mount->version, state.mount->czxid); };
    /// The same instance of `replicas` with the same set of children.
    auto check_replicas = [&] { check_stat(table_path / "replicas", -1, state.replicas_node->czxid, state.replicas_node->cversion); };

    check_stat(pin_path, pin_stat.version, pin_stat.czxid);
    switch (pin_state)
    {
        case SnapshotMountPinState::TableRemoved:
            check_not_exists(table_path);
            break;
        case SnapshotMountPinState::NotMountedTable:
            check_table();
            check_not_exists(mount_path);
            break;
        case SnapshotMountPinState::ReplacedByNewMount:
            check_table();
            check_mount();
            break;
        case SnapshotMountPinState::DropInterrupted:
            check_table();
            check_mount();
            check_not_exists(table_path / "replicas");
            check_stat(table_path / "dropped", -1, state.dropped->czxid);
            check_not_exists(table_path / "dropped" / "lock");
            break;
        case SnapshotMountPinState::NoReplicas:
            check_table();
            check_mount();
            check_replicas();
            check_not_exists(table_path / "dropped");
            check_not_exists(mount_path / SNAPSHOT_MOUNT_CREATING_NODE);
            break;
        case SnapshotMountPinState::NeverActivated:
            check_table();
            check_mount();
            check_replicas();
            check_not_exists(table_path / "dropped");
            check_not_exists(mount_path / SNAPSHOT_MOUNT_CREATING_NODE);
            check_not_exists(mount_path / SNAPSHOT_MOUNT_READY_NODE);
            for (const auto & replica : state.replicas)
            {
                const fs::path replica_path = table_path / "replicas" / replica.name;
                check_stat(replica_path / "host", replica.host->version, replica.host->czxid);
                check_not_exists(replica_path / "is_active");
            }
            break;
        case SnapshotMountPinState::BeingDropped:
        case SnapshotMountPinState::Contradiction:
        case SnapshotMountPinState::Valid:
            UNREACHABLE();
    }
    ops.emplace_back(zkutil::makeRemoveRequest(pin_path, pin_stat.version));
    return ops;
}

/// A table whose data was published is never given up automatically, even if all its replicas are only registered: whether they
/// will be activated cannot be told from Keeper (6c design 5.6.4). The user gets what is needed to decide.
String describeInactiveReplicas(const SnapshotMountTableState & state)
{
    if (!state.ready_exists || state.replicas.empty()
        || !std::all_of(state.replicas.begin(), state.replicas.end(), [](const auto & replica) { return replica.never_activated; }))
        return {};

    String res = "; its remaining replicas were registered but never activated:";
    for (const auto & replica : state.replicas)
    {
        /// `creator_info` is "{table uuid}|{server uuid}".
        const auto pos = replica.creator_info.find('|');
        res += fmt::format(" {} (server {})", replica.name, pos == String::npos ? "unknown" : replica.creator_info.substr(pos + 1));
    }
    return res + "; create the table with the same UUID on that server again and drop it there";
}

/// Returns nullopt when the pin does not exist any more.
std::optional<RemainingSnapshotMountPin> removePinIfStale(
    const zkutil::ZooKeeperPtr & zookeeper, const String & snapshot_id, const String & mount_id, const LoggerPtr & log)
{
    const String pin_path = snapshotMountPinPath(snapshot_id, mount_id);
    RemainingSnapshotMountPin remaining;
    remaining.mount_id = mount_id;

    constexpr size_t MAX_ATTEMPTS = 3;
    for (size_t attempt = 0; attempt < MAX_ATTEMPTS; ++attempt)
    {
        /// Every attempt starts from the pin itself.
        String pin_data;
        Coordination::Stat pin_stat;
        if (!zookeeper->tryGet(pin_path, pin_data, &pin_stat))
            return std::nullopt;

        if (const auto holder = tryParseSnapshotBackupHolder(mount_id, pin_data))
        {
            remaining.kind = SnapshotPinKind::Backup;
            remaining.description = fmt::format("BACKUP {} to {}", holder->operation_id, holder->destination);
            return remaining;
        }

        remaining.pin = isCanonicalUUIDString(mount_id) ? tryParseSnapshotMountPin(pin_data) : std::nullopt;
        if (!remaining.pin)
        {
            LOG_WARNING(log, "Unknown or malformed child '{}' of snapshot {}; leaving it alone", mount_id, snapshot_id);
            remaining.kind = SnapshotPinKind::Unknown;
            remaining.description = fmt::format("unknown child {}", pin_path);
            return remaining;
        }
        const String & zookeeper_path = remaining.pin->mounted_zookeeper_path;
        remaining.description = fmt::format("{} at {} in Keeper", remaining.pin->mounted_table_name, zookeeper_path);

        SnapshotMountTableState state;
        try
        {
            state = readSnapshotMountTableState(zookeeper, zookeeper_path, mount_id);
        }
        catch (const Coordination::Exception & e)
        {
            /// A lost connection stops the caller. An error of the nodes themselves only keeps this pin.
            if (Coordination::isHardwareError(e.code) && e.code != Coordination::Error::ZNOAUTH)
                throw;
            LOG_WARNING(log, "Cannot read the table at {} that mounts snapshot {}, it counts as mounted: {}", zookeeper_path, snapshot_id, e.message());
            return remaining;
        }

        const auto pin_state = computeSnapshotMountPinState(snapshot_id, mount_id, pin_stat.czxid, state);
        if (!isStale(pin_state))
        {
            if (pin_state == SnapshotMountPinState::Contradiction)
            {
                /// The nodes are read one by one: a table replaced meanwhile looks like this once, but not again.
                if (attempt + 1 < MAX_ATTEMPTS)
                    continue;
                LOG_ERROR(log, "Pin {} (czxid {}) and the table at {} (czxid {}, `snapshot_mount` czxid {} of mount {} of snapshot {}) "
                    "contradict each other; leaving the pin alone",
                    pin_path, pin_stat.czxid, zookeeper_path, state.table->czxid, state.mount->czxid,
                    state.source_info->mount_id, state.source_info->snapshot_id);
            }
            remaining.transient = pin_state == SnapshotMountPinState::BeingDropped;
            remaining.description += fmt::format(" ({}{})", describe(pin_state), describeInactiveReplicas(state));
            return remaining;
        }

        const auto ops = makeRemoveStalePinRequests(zookeeper, pin_path, pin_stat, zookeeper_path, pin_state, state);
        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            code = zookeeper->tryMulti(ops, responses);
        }
        catch (const Coordination::Exception & e)
        {
            /// The answer may be lost: whether the pin is still there is read again (this throws if the session is gone).
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_INFO(log, "The answer to the removal of pin {} was lost ({}), checking it again", pin_path, e.code);
            continue;
        }

        if (code == Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Removed pin {} of the table at {}: {}", pin_path, zookeeper_path, describe(pin_state));
            if (state.source_info && state.source_info->mount_id == mount_id)
                LOG_WARNING(log, "The nodes of the unusable table at {} in Keeper and its directory {} on disk are not removed automatically",
                    zookeeper_path, state.path_on_disk);
            return std::nullopt;
        }
        if (code == Coordination::Error::ZNOTEMPTY)
        {
            LOG_WARNING(log, "Pin {} has unknown children; leaving it alone", pin_path);
            return remaining;
        }
        /// ZBADVERSION, ZNONODE, ZNODEEXISTS: the state has changed, this decision is void.
    }

    remaining.transient = true;
    remaining.description += " (its state keeps changing)";
    return remaining;
}

}

SnapshotMountPinState computeSnapshotMountPinState(
    const String & snapshot_id, const String & mount_id, int64_t pin_czxid, const SnapshotMountTableState & state)
{
    if (!state.table)
        return SnapshotMountPinState::TableRemoved;
    if (!state.mount)
        return SnapshotMountPinState::NotMountedTable;
    if (!state.source_info)
        return SnapshotMountPinState::Valid;

    /// Only one table exists at a path at a time, so a later one proves that the table of the pin was removed.
    if (state.source_info->mount_id != mount_id)
        return state.table->czxid > pin_czxid ? SnapshotMountPinState::ReplacedByNewMount : SnapshotMountPinState::Contradiction;
    if (state.table->czxid != pin_czxid || state.mount->czxid != pin_czxid || state.source_info->snapshot_id != snapshot_id)
        return SnapshotMountPinState::Contradiction;

    if (state.dropped)
    {
        if (state.drop_lock_exists)
            return SnapshotMountPinState::BeingDropped;
        return state.replicas_node ? SnapshotMountPinState::Valid : SnapshotMountPinState::DropInterrupted;
    }
    /// `replicas` is replaced by `dropped` in one multi, which happened between the two reads.
    if (!state.replicas_node)
        return SnapshotMountPinState::BeingDropped;

    if (state.creating_exists)
        return SnapshotMountPinState::Valid;
    if (state.replicas.empty())
        return SnapshotMountPinState::NoReplicas;
    if (state.ready_exists)
        return SnapshotMountPinState::Valid;
    if (std::all_of(state.replicas.begin(), state.replicas.end(), [](const auto & replica) { return replica.never_activated; }))
        return SnapshotMountPinState::NeverActivated;
    return SnapshotMountPinState::Valid;
}

SnapshotMountPins removeStaleSnapshotMountPins(const zkutil::ZooKeeperPtr & zookeeper, const String & snapshot_id, const LoggerPtr & log)
{
    const String committed_path = snapshotCommittedPath(snapshot_id);
    for (;;)
    {
        SnapshotMountPins res;
        Strings children;
        Coordination::Stat stat;
        const auto code = zookeeper->tryGetChildren(committed_path, children, &stat);
        if (code == Coordination::Error::ZNONODE)
            return res;
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, committed_path);
        res.committed = true;
        res.version = stat.version;
        res.cversion = stat.cversion;
        res.czxid = stat.czxid;

        bool changed = false;
        for (const auto & child : children)
        {
            if (auto remaining = removePinIfStale(zookeeper, snapshot_id, child, log))
                res.remaining.push_back(std::move(*remaining));
            else
                changed = true;
        }
        /// After a removal `cversion` is another one, and the caller needs the one that belongs to `remaining`.
        if (!changed)
            return res;
    }
}

SnapshotMountHolderRemoval removeOrphanSnapshotMountHolder(
    const zkutil::ZooKeeperPtr & zookeeper, const String & holder_path, const SnapshotMountHolder & holder, int32_t holder_version,
    const Coordination::Requests & fence)
{
    const String pin_path = snapshotMountPinPath(holder.snapshot_id, holder.mount_id);
    const String guard_path = snapshotMountGuardPath(holder.mount_id);
    /// The usual case, without a write request. The multi below decides.
    if (zookeeper->exists(pin_path) || zookeeper->exists(guard_path))
        return SnapshotMountHolderRemoval::Kept;

    Coordination::Requests ops = fence;
    Coordination::Responses responses;
    zkutil::addCheckNotExistsRequest(ops, *zookeeper, pin_path);
    zkutil::addCheckNotExistsRequest(ops, *zookeeper, guard_path);
    ops.emplace_back(zkutil::makeRemoveRequest(holder_path, holder_version));
    const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ !fence.empty());
    if (code == Coordination::Error::ZOK)
        return SnapshotMountHolderRemoval::Removed;
    if (zkutil::getFailedOpIndex(code, responses) < fence.size())
        return SnapshotMountHolderRemoval::FenceFailed;
    return code == Coordination::Error::ZNONODE ? SnapshotMountHolderRemoval::Removed : SnapshotMountHolderRemoval::Kept;
}

size_t getSnapshotMountBatchBytes(const zkutil::ZooKeeper & zookeeper)
{
    const size_t max_request_size = zookeeper.getArgs().max_request_size;
    return max_request_size ? std::max<size_t>(1024, max_request_size / 2) : 512 * 1024;
}

bool removeSnapshotMountHolders(
    const zkutil::ZooKeeperPtr & zookeeper, const String & source_table_uuid, const SnapshotMountHolder & mount, const LoggerPtr & log,
    const Coordination::Requests & credentials)
{
    const String table_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + source_table_uuid;
    Strings parts;
    const auto list_code = zookeeper->tryGetChildren(table_root, parts);
    if (list_code == Coordination::Error::ZNONODE)
        return true;
    if (list_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(list_code, table_root);

    const String holder_name = snapshotMountHolderName(mount.mount_id);
    const String expected_data = serializeSnapshotMountHolder(mount);
    Strings paths;
    paths.reserve(parts.size());
    for (const auto & part : parts)
        paths.push_back(table_root + "/" + part + "/" + holder_name);
    const auto nodes = tryGetInBatches(zookeeper, paths);

    struct Held
    {
        size_t part_index;
        int32_t version;
    };
    std::vector<Held> held;
    for (size_t i = 0; i < parts.size(); ++i)
    {
        if (nodes[i].error == Coordination::Error::ZNONODE)
            continue;
        if (nodes[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(nodes[i].error, paths[i]);
        if (nodes[i].data == expected_data)
            held.push_back({i, nodes[i].stat.version});
        else
            LOG_WARNING(log, "Holder {} is malformed; leaving it alone", paths[i]);
    }

    const size_t max_batch_bytes = getSnapshotMountBatchBytes(*zookeeper);
    for (size_t begin = 0; begin < held.size();)
    {
        Coordination::Requests ops = credentials;
        Coordination::Responses responses;
        zkutil::addCheckNotExistsRequest(ops, *zookeeper, snapshotMountPinPath(mount.snapshot_id, mount.mount_id));
        zkutil::addCheckNotExistsRequest(ops, *zookeeper, snapshotMountGuardPath(mount.mount_id));
        const size_t fence_size = ops.size();
        size_t bytes = 0;
        size_t end = begin;
        for (; end < held.size() && bytes < max_batch_bytes; ++end)
        {
            const String & path = paths[held[end].part_index];
            ops.emplace_back(zkutil::makeRemoveRequest(path, held[end].version));
            bytes += estimateSnapshotMountRequestBytes(path.size());
        }

        const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ !credentials.empty());
        if (code != Coordination::Error::ZOK)
        {
            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            if (failed < credentials.size())
                return false;
            if (failed < fence_size)
            {
                LOG_INFO(log, "Mount {} of snapshot {} exists or is being created, its holders stay", mount.mount_id, mount.snapshot_id);
                return true;
            }
            /// Usually the reclaimer has just removed some of them.
            LOG_DEBUG(log, "Holders of mount {} are changed concurrently ({}), removing them one by one", mount.mount_id, code);
            for (size_t i = begin; i < end; ++i)
                if (removeOrphanSnapshotMountHolder(zookeeper, paths[held[i].part_index], mount, held[i].version, credentials)
                    == SnapshotMountHolderRemoval::FenceFailed)
                    return false;
        }
        begin = end;
    }

    /// Usually the lock of the snapshot is still there. Otherwise nobody else would remove the parent, and the source table could
    /// not be dropped.
    Strings parents;
    for (const auto & holder : held)
        parents.push_back(table_root + "/" + parts[holder.part_index]);
    const auto stats = existsInBatches(zookeeper, parents);
    for (size_t i = 0; i < parents.size(); ++i)
        if (stats[i].error == Coordination::Error::ZOK && stats[i].stat.numChildren == 0)
            removeEmptySnapshotLockParent(zookeeper, parents[i], table_root);
    return true;
}

std::optional<std::vector<SnapshotLockChild>> readSnapshotLockChildren(
    const zkutil::ZooKeeperPtr & zookeeper, const String & parent_path, const Strings & children)
{
    std::vector<SnapshotLockChild> res;
    res.reserve(children.size());
    for (const String & name : children)
    {
        const bool is_holder = tryGetMountIdFromHolderName(name).has_value();
        if (!is_holder && !isValidSnapshotId(name))
            return std::nullopt;

        String data;
        Coordination::Stat stat;
        if (!zookeeper->tryGet(parent_path + "/" + name, data, &stat))
            continue;   /// Removed concurrently.

        SnapshotLockChild child;
        child.name = name;
        child.version = stat.version;
        if (is_holder)
        {
            child.holder = tryParseSnapshotMountHolder(name, data);
            if (!child.holder)
                return std::nullopt;
        }
        else if (!tryParseSnapshotLockRecord(data))
            return std::nullopt;
        res.push_back(std::move(child));
    }
    return res;
}

void removeEmptySnapshotLockParent(const zkutil::ZooKeeperPtr & zookeeper, const String & parent_path, const String & table_root)
{
    Strings children;
    Coordination::Stat parent_stat;
    const auto children_code = zookeeper->tryGetChildren(parent_path, children, &parent_stat);
    if (children_code == Coordination::Error::ZNONODE)
        return;
    if (children_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(children_code, parent_path);
    if (!children.empty())
        return;

    Coordination::Requests ops;
    Coordination::Responses responses;
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(parent_path, parent_stat.version, parent_stat.czxid));
    ops.emplace_back(zkutil::makeRemoveRequest(parent_path, parent_stat.version));
    const auto parent_code = zookeeper->tryMulti(ops, responses);
    /// A child appeared, or the parent was removed meanwhile: tolerable.
    if (parent_code != Coordination::Error::ZOK && parent_code != Coordination::Error::ZNONODE
        && parent_code != Coordination::Error::ZNOTEMPTY && parent_code != Coordination::Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(parent_code, ops, responses);

    Strings table_children;
    if (zookeeper->tryGetChildren(table_root, table_children) == Coordination::Error::ZOK && table_children.empty())
    {
        const auto table_code = zookeeper->tryRemove(table_root);
        if (table_code != Coordination::Error::ZOK && table_code != Coordination::Error::ZNONODE
            && table_code != Coordination::Error::ZNOTEMPTY)
            throw zkutil::KeeperException::fromPath(table_code, table_root);
    }
}

}

#endif
