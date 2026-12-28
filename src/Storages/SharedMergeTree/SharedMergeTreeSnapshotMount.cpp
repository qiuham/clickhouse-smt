#include <Storages/StorageSharedMergeTree.h>

#include <Storages/SharedMergeTree/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/SharedMergeTreeTableRemoval.h>
#include <Storages/SharedMergeTree/SnapshotMountReplay.h>
#include <Backups/BackupsHelper.h>
#include <Backups/IBackup.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestoreSettings.h>
#include <Backups/RestorerFromBackup.h>
#include <Backups/SnapshotMountCleanup.h>
#include <Backups/SnapshotMountCreation.h>
#include <Core/Settings.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <algorithm>
#include <chrono>
#include <mutex>
#include <set>

#include <fmt/ranges.h>


/** A table that mounts the parts of a lightweight snapshot (RESTORE with `mount_readonly_parts_from_snapshot`), 6c design
  * (docs 2026-12-23). It is an ordinary SharedMergeTree table with its own set of parts in Keeper, but the directories of the parts are
  * those of the source table, and nothing in it can be changed.
  *
  *   {table}/snapshot_mount           SnapshotMountSourceInfo: where the parts are; created with the table and never changed
  *   {table}/snapshot_mount/creating  ephemeral, until the first activation
  *   {table}/snapshot_mount/ready     created together with the records of the last parts; the table can be read from then on
  *   {table}/manifests                makes the builds that do not know `snapshot_mount` refuse the table
  *
  * What protects the parts are the nodes in the lock tree of the snapshots (SnapshotCommon.h): a holder per part, which keeps the
  * directory of the part, and the pin of the table, which keeps the holders and forbids to unlock the snapshot. The holders are
  * created before the table, and the pin in the same multi as the table, so the table never exists without them.
  */

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms;
    extern const SettingsUInt64 shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms;
    extern const SettingsUInt64 shared_merge_tree_sequential_consistency_parts_update_max_retries;
}

namespace FailPoints
{
    extern const char smt_snapshot_mount_pause_before_create_multi[];
    extern const char smt_snapshot_mount_lose_create_answer[];
    extern const char smt_snapshot_mount_pause_after_create[];
    extern const char smt_snapshot_mount_pause_before_publish[];
    extern const char smt_snapshot_mount_fail_between_batches[];
    extern const char smt_snapshot_mount_drop_fail_after_pin[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int CORRUPTED_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int NOT_INITIALIZED;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

/// The attempts to create the table, each with a new `mount_id`; and to find out what became of a lost answer.
constexpr size_t MAX_CREATE_ATTEMPTS = 3;
constexpr size_t MAX_DECIDE_ATTEMPTS = 3;
constexpr size_t MAX_PUBLISH_ATTEMPTS = 100;
/// The part directories whose metadata is read from Keeper at a time.
constexpr size_t CHECKED_PARTS_BATCH = 100;

bool isLostSession(const Coordination::Exception & e)
{
    return Coordination::isHardwareError(e.code) && e.code != Coordination::Error::ZNOAUTH;
}

std::function<void()> makeCheckCancelled(QueryStatusPtr process_list_element)
{
    return [process_list_element]
    {
        if (process_list_element && !process_list_element->checkTimeLimit())
            throw Exception(ErrorCodes::ABORTED, "The time of the query is over");
    };
}

/// EphemeralNodeHolder has only a reference to the session: this one keeps the session alive.
zkutil::EphemeralNodeHolderPtr holdEphemeralNode(const String & path, const zkutil::ZooKeeperPtr & zookeeper)
{
    auto holder = zkutil::EphemeralNodeHolder::existing(path, *zookeeper);
    auto * node = holder.get();
    return zkutil::EphemeralNodeHolderPtr(node, [owned_holder = std::move(holder), session = zookeeper](zkutil::EphemeralNodeHolder *) mutable
    {
        owned_holder.reset();
        session.reset();
    });
}

}

String StorageSharedMergeTree::getPartsRootOnDisk() const
{
    if (isSnapshotMount())
        return fs::path(snapshot_mount_source->source_path_on_disk) / "";
    return relative_data_path;
}

String StorageSharedMergeTree::getSnapshotMountPinPath() const
{
    return snapshotMountPinPath(snapshot_mount_source->snapshot_id, snapshot_mount_source->mount_id);
}

Coordination::RequestPtr StorageSharedMergeTree::makeCheckSnapshotMountPinRequest() const
{
    /// The pin and the table are created by one multi, hence the same czxid (see computeSnapshotMountPinState).
    return makeCheckStatRequest(getSnapshotMountPinPath(), /*version=*/ -1, table_czxid);
}

void StorageSharedMergeTree::setSnapshotMountSource(const String & data)
{
    if (isSnapshotMount())
    {
        if (data != serializeSnapshotMountSourceInfo(*snapshot_mount_source))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Node {}/{} was changed, which never happens to a table that is not broken",
                zookeeper_path, SNAPSHOT_MOUNT_TABLE_NODE);
        return;
    }
    auto source = tryParseSnapshotMountSourceInfo(data);
    if (!source)
        throw SnapshotMountUnavailable(ErrorCodes::CORRUPTED_DATA, "Node {}/{} is malformed", zookeeper_path, SNAPSHOT_MOUNT_TABLE_NODE);
    snapshot_mount_source = std::make_shared<const SnapshotMountSourceInfo>(std::move(*source));
    is_snapshot_mount = true;
}

ReplayConstructionState StorageSharedMergeTree::degradeReplayedSnapshotMount(const SnapshotMountUnavailable & reason)
{
    /// This attempt did not register the replica, but an earlier one may have: the server stopped before the DDL entry was finished. Its
    /// node must stay known then, otherwise DROP would leave it, and no other replica could ever be the last one. An error of Keeper is
    /// thrown: the entry is tried again.
    std::optional<String> creator_info;
    if (String data; getZooKeeper()->tryGet(fs::path(replica_path) / "creator_info", data))
        creator_info = std::move(data);
    const auto state = computeReplayConstructionState(
        isSnapshotMount(), creator_info, toString(getStorageID().uuid) + "|" + toString(ServerUUID::get()));

    snapshot_mount_broken = true;
    std::string_view how_to_drop;
    switch (state)
    {
        case ReplayConstructionState::None:
            UNREACHABLE();
        case ReplayConstructionState::BrokenWithOwnReplica:
            how_to_drop = "DROP removes this replica from Keeper";
            break;
        case ReplayConstructionState::MalformedWithOwnReplica:
            how_to_drop = "DROP cannot finish until the node `snapshot_mount` is restored or this replica is removed from Keeper by hand";
            break;
        case ReplayConstructionState::BrokenWithoutReplica:
        case ReplayConstructionState::MalformedWithoutReplica:
            has_metadata_in_zookeeper = false;
            how_to_drop = "DROP removes only the local table, nothing in Keeper";
            break;
    }
    LOG_ERROR(log, "The table is created without access to its parts, because the snapshot cannot be mounted on this server: {}. {}. "
        "Table in Keeper: {}, replica: {}. If the nodes of the table are still there after it was dropped on all replicas, and no server "
        "uses or creates it, remove them: clickhouse keeper-client -q \"rmr '{}'\". Never remove a pin or a holder of a snapshot by hand",
        reason.message(), how_to_drop, zookeeper_path, replica_path, zookeeper_path);
    return state;
}

std::optional<String> StorageSharedMergeTree::findSnapshotMountProblem(const zkutil::ZooKeeperPtr & zookeeper) const
{
    const auto & source = *snapshot_mount_source;
    const String pin_path = getSnapshotMountPinPath();
    String pin_data;
    Coordination::Stat pin_stat;
    if (!zookeeper->tryGet(pin_path, pin_data, &pin_stat))
        return fmt::format(
            "The table at {} in Keeper mounts the parts of a lightweight snapshot, but its pin {} does not exist, so nothing protects "
            "these parts any more. If the table is attached somewhere, drop it. If it is what an interrupted RESTORE left, remove its "
            "nodes: clickhouse keeper-client -q \"rmr '{}'\"", zookeeper_path, pin_path, zookeeper_path);

    const auto pin = tryParseSnapshotMountPin(pin_data);
    if (!pin || pin->mounted_zookeeper_path != zookeeper_path || pin->source_table_uuid != source.source_table_uuid
        || pin_stat.czxid != table_czxid)
        return fmt::format(
            "The table at {} in Keeper mounts the parts of a lightweight snapshot, but its pin {} was not created together with it",
            zookeeper_path, pin_path);

    SnapshotMountSourceInfo disk;
    if (const auto reason = readSnapshotMountDisk(getSharedDisk(), disk))
        return fmt::format("The table at {} in Keeper mounts the parts of a lightweight snapshot, which is not possible here: {}",
            zookeeper_path, *reason);
    if (const auto difference = findSnapshotMountDiskDifference(source, disk); !difference.empty())
        return fmt::format(
            "The table at {} in Keeper mounts the parts of a lightweight snapshot from another disk than the disk {} of this table: "
            "the {} is different", zookeeper_path, getSharedDisk()->getName(), difference);
    return std::nullopt;
}

Strings StorageSharedMergeTree::findPartsWithoutSnapshotMountHolder(const zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names) const
{
    const auto & source = *snapshot_mount_source;
    const String holder_name = snapshotMountHolderName(source.mount_id);
    const String expected_data = serializeSnapshotMountHolder({source.snapshot_id, source.mount_id});

    Strings paths;
    paths.reserve(part_names.size());
    for (const auto & part_name : part_names)
        paths.push_back(snapshotLockParentPath(source.source_table_uuid, part_name) + "/" + holder_name);

    Strings res;
    const auto nodes = tryGetInBatches(zookeeper, paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (nodes[i].error != Coordination::Error::ZOK && nodes[i].error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(nodes[i].error, paths[i]);
        if (nodes[i].error == Coordination::Error::ZNONODE || nodes[i].data != expected_data)
            res.push_back(part_names[i]);
    }
    return res;
}

bool StorageSharedMergeTree::checkPublishedPartsAreHeld(const zkutil::ZooKeeperPtr & zookeeper)
{
    const fs::path parts_path = fs::path(zookeeper_path) / "parts";
    Strings part_names;
    for (const auto & partition_id : zookeeper->getChildren(parts_path))
    {
        const auto names = zookeeper->getChildren(parts_path / partition_id);
        part_names.insert(part_names.end(), names.begin(), names.end());
    }
    const auto without_holder = findPartsWithoutSnapshotMountHolder(zookeeper, part_names);
    if (without_holder.empty())
        return true;

    constexpr size_t max_shown = 10;
    snapshot_mount_broken = true;
    LOG_ERROR(log, "The table is not opened: {} of its {} parts, which belong to a lightweight snapshot, are not protected any more: {}{}",
        without_holder.size(), part_names.size(),
        fmt::join(without_holder.begin(), without_holder.begin() + std::min(max_shown, without_holder.size()), ", "),
        without_holder.size() > max_shown ? ", ..." : "");
    return false;
}

void StorageSharedMergeTree::assertSnapshotMountIsReadable(const ContextPtr & query_context) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::assertSnapshotMountIsReadable");
    auto check_not_broken = [&]
    {
        if (snapshot_mount_broken)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "Table {} mounts the parts of a lightweight snapshot, but they are not protected any more or are on another disk, see the log "
                "of the server. The table can only be dropped", getStorageID().getNameForLogs());
    };
    check_not_broken();
    if (snapshot_mount_ready)
        return;

    /// Until everything was seen once, a view that is behind would give an answer without some of the parts.
    const String ready_path = fs::path(zookeeper_path) / SNAPSHOT_MOUNT_TABLE_NODE / SNAPSHOT_MOUNT_READY_NODE;
    int64_t ready_zxid = 0;
    auto confirm = [&]
    {
        check_not_broken();
        if (is_readonly)
            throw Exception(ErrorCodes::ABORTED, "The replica of table {} is not active, and it has not loaded all the mounted parts yet. "
                "You can retry this error", getStorageID().getNameForLogs());
        Coordination::Stat ready_stat;
        if (!getZooKeeper()->exists(ready_path, &ready_stat))
            throw Exception(ErrorCodes::NOT_INITIALIZED,
                "Table {} does not have all the parts of the snapshot yet: its RESTORE is running or was interrupted. "
                "Run the same RESTORE again, or drop the table", getStorageID().getNameForLogs());
        /// `ready` is created together with the last change of `virtual_parts`: a view as new as this has all the parts.
        ready_zxid = ready_stat.czxid;
        if (parts_updater.getAppliedViewZxid() < ready_zxid)
            return false;
        snapshot_mount_ready = true;
        return true;
    };
    if (confirm())
        return;

    const auto process_list_element = query_context ? query_context->getProcessListElementSafe() : nullptr;
    auto check_interrupted = [&]
    {
        check_not_broken();
        if (shutdown_called || shutdown_prepared_called || partial_shutdown_event.tryWait(0))
            throw Exception(ErrorCodes::ABORTED, "Table {} is shutting down", getStorageID().getNameForLogs());
        if (process_list_element)
            SharedMergeTreePartsUpdater::checkQuery(*process_list_element);
    };

    std::unique_lock lock(snapshot_mount_ready_mutex, std::defer_lock);
    while (!lock.try_lock_for(std::chrono::milliseconds(100)))
        check_interrupted();
    check_not_broken();
    if (snapshot_mount_ready || confirm())
        return;

    /// As syncForSequentialConsistency.
    LOG_INFO(log, "Loading all the mounted parts before the first read");
    const auto & settings = query_context ? query_context->getSettingsRef() : getContext()->getSettingsRef();
    const SharedMergeTreePartsUpdater::SyncPolicy policy{
        .max_retries = settings[Setting::shared_merge_tree_sequential_consistency_parts_update_max_retries],
        .initial_backoff_ms = settings[Setting::shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms],
        .max_backoff_ms = settings[Setting::shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms]};
    parts_updater.updateUntil(policy,
        [&](const auto & result) { return result.complete && parts_updater.getAppliedViewZxid() >= ready_zxid; }, check_interrupted);
    check_not_broken();
    snapshot_mount_ready = true;
}

void StorageSharedMergeTree::requireFreePathForSnapshotMount(
    const zkutil::ZooKeeperPtr & zookeeper, const std::function<void()> & check_cancelled)
{
    for (size_t i = 0; i < 1000; ++i)
    {
        check_cancelled();
        switch (prepareTablePath(zookeeper))
        {
            case TablePathState::Free:
                return;
            case TablePathState::BeingRemoved:
                sleepForMilliseconds(100);
                continue;
            case TablePathState::Exists:
                break;
        }

        /// Never joined: this RESTORE did not create it, and it may even be the source table.
        String data;
        std::optional<SnapshotMountSourceInfo> existing;
        if (zookeeper->tryGet(fs::path(zookeeper_path) / SNAPSHOT_MOUNT_TABLE_NODE, data))
            existing = tryParseSnapshotMountSourceInfo(data);
        if (existing && !zookeeper->exists(snapshotMountPinPath(existing->snapshot_id, existing->mount_id)))
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                "Cannot mount the parts of a snapshot at {} in Keeper: there is a table that mounts a snapshot, but its pin does not exist. "
                "If it is what an interrupted RESTORE left, remove its nodes: clickhouse keeper-client -q \"rmr '{}'\"",
                zookeeper_path, zookeeper_path);
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
            "Cannot mount the parts of a snapshot at {} in Keeper: there is a table already", zookeeper_path);
    }
    throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
        "Cannot create table {}: it is created or removed concurrently every time", zookeeper_path);
}

String StorageSharedMergeTree::createSnapshotMountTable(const StorageMetadataPtr & metadata_snapshot, const SnapshotMountProvenance & provenance)
{
    if (!isSafeSnapshotMountKeeperPath(zookeeper_path))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path {} in Keeper is not canonical, a table that mounts a snapshot needs such a path", zookeeper_path);
    for (const auto feature : {KeeperFeatureFlag::CHECK_NOT_EXISTS, KeeperFeatureFlag::CHECK_STAT})
        if (!getZooKeeper()->isFeatureEnabled(feature))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Keeper does not support the requests CheckNotExists and CheckStat, "
                "which mount_readonly_parts_from_snapshot needs");

    SnapshotMountSourceInfo disk;
    if (const auto reason = readSnapshotMountDisk(getSharedDisk(), disk))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The parts of a snapshot cannot be mounted: {}", *reason);
    if (const auto difference = findSnapshotMountDiskDifference(provenance.source, disk); !difference.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Disk {} of the restored table is not the disk with the parts of the source table: the {} is different",
            getSharedDisk()->getName(), difference);

    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            process_list_element = query_context->getProcessListElementSafe();
    const auto check_cancelled = makeCheckCancelled(process_list_element);

    std::optional<String> mount_id;
    for (size_t attempt = 1; !mount_id; ++attempt)
    {
        try
        {
            if (attempt > 1)
                setZooKeeper();
            mount_id = tryCreateSnapshotMountTable(metadata_snapshot, provenance, check_cancelled);
        }
        catch (const Coordination::Exception & e)
        {
            /// Whatever this attempt has written has no owner any more, and nothing of it can come late: its guard was removed, or
            /// has gone with the session.
            if (!isLostSession(e) || attempt == MAX_CREATE_ATTEMPTS)
                throw;
            LOG_WARNING(log, "Lost the Keeper session while mounting the parts of snapshot {}, starting again: {}",
                provenance.source.snapshot_id, e.message());
        }
        if (!mount_id && attempt == MAX_CREATE_ATTEMPTS)
            throw Exception(ErrorCodes::ABORTED, "Lost the Keeper session {} times while mounting the parts of snapshot {}",
                MAX_CREATE_ATTEMPTS, provenance.source.snapshot_id);
    }

    /// The table exists. If anything fails from here on, its pin is removed as one of a table that was never activated.
    auto zookeeper = getZooKeeper();
    const String path_on_disk = readPathOnDisk(zookeeper);
    if (!isSnapshotMount() || snapshot_mount_source->mount_id != *mount_id)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Table {} was replaced by another one right after it was created", zookeeper_path);
    if (const auto problem = findSnapshotMountProblem(zookeeper))
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "{}", *problem);
    Coordination::Stat replica_stat;
    if (!zookeeper->exists(replica_path, &replica_stat))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Replica {} disappeared right after it was created", replica_path);
    replica_czxid = replica_stat.czxid;
    /// The structure in Keeper is the one written with the table.
    setInMemoryMetadata(metadata_snapshot->withMetadataVersion(0));
    setSharedPathOnDisk(path_on_disk);
    has_metadata_in_zookeeper = true;
    LOG_INFO(log, "Created table {} with data in {}, it mounts {} parts of snapshot {} from {}", zookeeper_path, path_on_disk,
        provenance.part_names.size(), snapshot_mount_source->snapshot_id, snapshot_mount_source->source_path_on_disk);
    FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_mount_pause_after_create);
    return path_on_disk;
}

std::optional<String> StorageSharedMergeTree::tryCreateSnapshotMountTable(
    const StorageMetadataPtr & metadata_snapshot, const SnapshotMountProvenance & provenance, const std::function<void()> & check_cancelled)
{
    const fs::path table_path = zookeeper_path;
    const fs::path mount_path = table_path / SNAPSHOT_MOUNT_TABLE_NODE;
    /// One session for the whole attempt: the guard belongs to it.
    auto zookeeper = getZooKeeper();
    zookeeper->createAncestors(zookeeper_path);
    requireFreePathForSnapshotMount(zookeeper, check_cancelled);

    SnapshotMountSourceInfo source = provenance.source;
    source.mount_id = toString(UUIDHelpers::generateV4());
    const String path_on_disk = fs::path("shared_merge_tree") / source.mount_id / "";
    const SnapshotMountPin pin{source.source_table_uuid, zookeeper_path, getStorageID().getNameForLogs()};

    SnapshotMountHolders holders(zookeeper, [this] { setZooKeeper(); return getZooKeeper(); },
        {source.snapshot_id, source.mount_id}, source.source_table_uuid, source.committed_czxid, log.load());
    holders.create(provenance.part_names, check_cancelled);
    FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_mount_pause_before_create_multi);

    for (size_t i = 0; i < 1000; ++i)
    {
        check_cancelled();

        Coordination::Requests ops;
        holders.addChecks(ops);
        addCreateTableRequests(ops, metadata_snapshot, path_on_disk);
        ops.emplace_back(zkutil::makeCreateRequest(table_path / LEGACY_MANIFESTS_TABLE_NODE,
            "This table mounts the parts of a lightweight snapshot, see `snapshot_mount`. This node makes the versions that do not "
            "support it refuse to open the table.", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(mount_path, serializeSnapshotMountSourceInfo(source), zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(mount_path / SNAPSHOT_MOUNT_CREATING_NODE, "", zkutil::CreateMode::Ephemeral));
        /// With the first replica: a table without replicas looks like one whose DROP was interrupted. The version of the structure
        /// that was just created is 0.
        const auto first_metadata = std::make_shared<const StorageInMemoryMetadata>(metadata_snapshot->withMetadataVersion(0));
        addCreateReplicaRequests(ops, first_metadata);
        ops.emplace_back(zkutil::makeCreateRequest(
            snapshotMountPinPath(source.snapshot_id, source.mount_id), serializeSnapshotMountPin(pin), zkutil::CreateMode::Persistent));
        holders.addRemoveGuardRequest(ops);

        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            code = zookeeper->tryMulti(ops, responses);
            if (code == Coordination::Error::ZOK)
            {
                fiu_do_on(FailPoints::smt_snapshot_mount_lose_create_answer,
                {
                    throw zkutil::KeeperException::fromMessage(Coordination::Error::ZCONNECTIONLOSS, "Injected: the answer is lost");
                });
            }
        }
        catch (const Coordination::Exception & e)
        {
            if (!isLostSession(e))
                throw;
            LOG_WARNING(log, "The answer to the creation of table {} was lost ({}), checking the result", zookeeper_path, e.code);
            if (!decideSnapshotMountCreated(holders, source.mount_id))
                return std::nullopt;
            holders.release();
            return source.mount_id;
        }

        if (code == Coordination::Error::ZOK)
        {
            holders.release();
            snapshot_mount_creating_node = holdEphemeralNode(mount_path / SNAPSHOT_MOUNT_CREATING_NODE, zookeeper);
            return source.mount_id;
        }
        const size_t failed = zkutil::getFailedOpIndex(code, responses);
        if (failed == SnapshotMountHolders::COMMITTED_CHECK_INDEX)
            holders.throwSnapshotIsGone();
        if (failed == SnapshotMountHolders::GUARD_CHECK_INDEX)
            holders.throwGuardIsLost();
        if (code != Coordination::Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);
        LOG_INFO(log, "Table {} was created by another server at the same moment, or its removal is not finished", zookeeper_path);
        sleepForMilliseconds(100);
        requireFreePathForSnapshotMount(zookeeper, check_cancelled);
    }
    throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
        "Cannot create table {}: it is created or removed concurrently every time", zookeeper_path);
}

bool StorageSharedMergeTree::decideSnapshotMountCreated(SnapshotMountHolders & holders, const String & mount_id)
{
    const fs::path mount_path = fs::path(zookeeper_path) / SNAPSHOT_MOUNT_TABLE_NODE;
    String error;
    for (size_t attempt = 0; attempt < MAX_DECIDE_ATTEMPTS; ++attempt)
    {
        try
        {
            setZooKeeper();
            auto zookeeper = getZooKeeper();

            /// The guard first, then the table. Without the guard the lost multi cannot be applied any more; the other way round it could
            /// be applied after the table was looked for.
            if (holders.removeGuard(zookeeper))
                return false;
            String data;
            if (!zookeeper->tryGet(mount_path, data))
                return false;
            const auto source = tryParseSnapshotMountSourceInfo(data);
            if (!source || source->mount_id != mount_id)
                return false;   /// Another table.

            Coordination::Stat table_stat;
            Coordination::Stat pin_stat;
            String pin_data;
            const String pin_path = snapshotMountPinPath(source->snapshot_id, mount_id);
            const bool consistent = zookeeper->exists(zookeeper_path, &table_stat) && zookeeper->tryGet(pin_path, pin_data, &pin_stat)
                && pin_stat.czxid == table_stat.czxid;
            const auto pin = consistent ? tryParseSnapshotMountPin(pin_data) : std::nullopt;
            if (!pin || pin->mounted_zookeeper_path != zookeeper_path)
            {
                error = "its pin was removed already";
                break;
            }

            /// `creating` of the old session goes away with it, and then the pin would look like a leftover until the table is activated.
            const String creating_path = mount_path / SNAPSHOT_MOUNT_CREATING_NODE;
            Coordination::Requests ops;
            Coordination::Responses responses;
            ops.emplace_back(makeCheckStatRequest(pin_path, -1, pin_stat.czxid));
            ops.emplace_back(makeCheckStatRequest(zookeeper_path, -1, table_stat.czxid));
            if (zookeeper->exists(creating_path))
                ops.emplace_back(zkutil::makeRemoveRequest(creating_path, -1));
            ops.emplace_back(zkutil::makeCreateRequest(creating_path, "", zkutil::CreateMode::Ephemeral));
            const SharedMergeTreeWriteBarrier barrier{
                .table_path = zookeeper_path, .table_czxid = table_stat.czxid, .table_name = getStorageID().getNameForLogs()};
            const auto code = tryFencedMulti(zookeeper, barrier, ops, responses);
            if (code == Coordination::Error::ZOK)
            {
                snapshot_mount_creating_node = holdEphemeralNode(creating_path, zookeeper);
                LOG_INFO(log, "Table {} was created, only the answer was lost", zookeeper_path);
                return true;
            }
            /// The node of the old session has just gone, or the pin was removed: look again.
            error = fmt::format("its nodes are being changed ({})", code);
        }
        catch (const Coordination::Exception & e)
        {
            if (!isLostSession(e))
            {
                holders.release();
                throw;
            }
            error = e.message();
        }
        catch (...)
        {
            /// The table is being dropped already: whoever drops it removes the holders.
            holders.release();
            throw;
        }
    }

    /// Not known, or created and given up by somebody. The holders must not be removed by a guess: the cleanup does it if there is no pin.
    holders.release();
    throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
        "The answer to the creation of table {} was lost, and it is not known whether the table can be used: {}. What is left of it does not "
        "prevent the snapshot from being unlocked", zookeeper_path, error);
}

void StorageSharedMergeTree::mountPartsFromBackup(
    RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::mountPartsFromBackup");
    const String table_name = getStorageID().getNameForLogs();
    const ContextPtr local_context = restorer.getContext();
    const auto backup = restorer.getBackup();

    /// With `create_table = 'must-exist'` nothing was checked before.
    checkSnapshotMountSettings(restorer.getRestoreSettings());
    if (snapshot_mount_broken || is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} is in readonly mode, the parts of a snapshot cannot be mounted to it now", table_name);
    if (!isSnapshotMount())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "Table {} exists and is not a table that mounts a snapshot: the parts of a snapshot cannot be mounted to it", table_name);
    if (partitions && !partitions->empty())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "mount_readonly_parts_from_snapshot does not support a PARTITIONS filter");

    const auto & source = *snapshot_mount_source;
    const auto from_backup = readSnapshotMountBackup(*backup, data_path_in_backup, local_context, table_name);
    if (from_backup.snapshot_id != source.snapshot_id || from_backup.committed_czxid != source.committed_czxid
        || from_backup.backup_uuid != source.backup_uuid)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "Table {} mounts the parts of another snapshot ({}, backup {})", table_name, source.snapshot_id, source.backup_uuid);
    if (restorer.getSourceTableUUIDInBackup(data_path_in_backup) != source.source_table_uuid)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "Table {} mounts the parts of the source table {}, but the backup has the parts of another table",
            table_name, source.source_table_uuid);
    (void)getSnapshotMountSourceTable(source.source_table_uuid, local_context);   /// The access to the source table.
    checkSnapshotMountDiskOfBackup(source, *backup);

    if (!restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable(zookeeper_path))
        return;

    const auto check_cancelled = makeCheckCancelled(local_context->getProcessListElementSafe());

    /// The holders were created before the table. A missing one is not created again: nobody knows whether the part was protected all the
    /// time. The locks of the snapshot do not matter any more.
    if (const auto without_holder = findPartsWithoutSnapshotMountHolder(getZooKeeper(), from_backup.part_names); !without_holder.empty())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "{} of the {} parts of the snapshot are not protected for table {}, for example {}. Drop the table and mount the snapshot again",
            without_holder.size(), from_backup.part_names.size(), table_name, without_holder.front());

    checkMountedFiles(*backup, data_path_in_backup, from_backup.part_names, check_cancelled);
    FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_mount_pause_before_publish);
    publishMountedParts(from_backup.part_names, check_cancelled);

    std::set<String> partition_ids;
    for (const auto & part_name : from_backup.part_names)
        partition_ids.insert(MergeTreePartInfo::fromPartName(part_name, format_version).getPartitionId());
    /// As attachRestoredParts.
    finishCommitted("RESTORE of table " + table_name, /*query_context=*/ nullptr, /*database_ddl_committed=*/ false, /*is_restore=*/ true,
        [&] { triggerAfterPartitionCommand(); },
        [&] { waitForPartitionCommand(/*cross_table_command=*/ false, partition_ids, /*query_context=*/ nullptr); });
}

void StorageSharedMergeTree::checkMountedFiles(
    const IBackup & backup, const String & data_path_in_backup, const Strings & part_names, const std::function<void()> & check_cancelled) const
{
    /// A copying RESTORE takes the data from where the backup says it is. Here the data are those of the source table whatever the backup
    /// says, so it must say the same.
    const auto disk = getSharedDisk();
    const fs::path parts_root = getPartsRootOnDisk();
    for (size_t begin = 0; begin < part_names.size(); begin += CHECKED_PARTS_BATCH)
    {
        check_cancelled();
        const size_t end = std::min(part_names.size(), begin + CHECKED_PARTS_BATCH);
        std::vector<std::string> directories;
        for (size_t i = begin; i < end; ++i)
            directories.push_back(parts_root / part_names[i]);
        disk->getMetadataStorage()->updateCache(directories, /*recursive=*/ true, /*enforce_fresh=*/ true, nullptr);

        for (size_t i = begin; i < end; ++i)
        {
            const fs::path part_in_backup = fs::path(data_path_in_backup) / part_names[i];
            for (const auto & file_name : backup.listFiles(part_in_backup, /*recursive=*/ true))
            {
                const String file_in_backup = part_in_backup / file_name;
                const String file_on_disk = parts_root / part_names[i] / file_name;
                if (!disk->existsFile(file_on_disk))
                    throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                        "File {} of the backup does not exist in the source table ({})", file_in_backup, file_on_disk);

                const UInt64 size_in_backup = backup.getFileSize(file_in_backup);
                const UInt64 size_on_disk = disk->getFileSize(file_on_disk);
                if (size_in_backup != size_on_disk)
                    throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                        "The size of file {} is {} in the backup and {} in the source table ({})",
                        file_in_backup, size_in_backup, size_on_disk, file_on_disk);

                const String object_key = backup.getObjectKey(file_in_backup);
                if (object_key.empty())
                    continue;
                const auto objects = disk->getStorageObjects(file_on_disk);
                if (objects.size() != 1 || objects.front().remote_path != object_key)
                    throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                        "File {} is object {} in the backup, but not in the source table ({})", file_in_backup, object_key, file_on_disk);
            }
        }
    }
}

void StorageSharedMergeTree::publishMountedParts(const Strings & part_names, const std::function<void()> & check_cancelled)
{
    /// Every attempt compares what is there with what must be there, so it does not matter whether an earlier attempt, or an earlier
    /// RESTORE, was applied.
    for (size_t attempt = 1; attempt <= MAX_PUBLISH_ATTEMPTS; ++attempt)
    {
        check_cancelled();
        try
        {
            if (tryPublishMountedParts(getZooKeeperAfterFence(), part_names, check_cancelled))
                return;
        }
        catch (const Coordination::Exception & e)
        {
            if (!isLostSession(e) || attempt == MAX_PUBLISH_ATTEMPTS)
                throw;
            LOG_WARNING(log, "Lost the Keeper session while publishing the mounted parts, looking at what was published: {}", e.message());
        }
        sleepForMilliseconds(100);
    }
    throw Exception(ErrorCodes::ABORTED, "The parts of table {} are changed concurrently every time", zookeeper_path);
}

bool StorageSharedMergeTree::tryPublishMountedParts(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names, const std::function<void()> & check_cancelled)
{
    const fs::path table_path = zookeeper_path;
    const String ready_path = table_path / SNAPSHOT_MOUNT_TABLE_NODE / SNAPSHOT_MOUNT_READY_NODE;

    /// The parts belong to the structure of the restored table, as after a copying RESTORE. It cannot be altered.
    Coordination::Stat metadata_stat;
    zookeeper->get(table_path / "metadata", &metadata_stat);
    PartRecord record;
    record.metadata_version = metadata_stat.version;
    const String record_data = record.toString(writesKeeperPartsExtraData());

    struct PartToPublish
    {
        String partition_id;
        String path;
    };
    std::vector<PartToPublish> to_publish;
    {
        std::vector<PartToPublish> all;
        Strings paths;
        for (const auto & part_name : part_names)
        {
            const String partition_id = MergeTreePartInfo::fromPartName(part_name, format_version).getPartitionId();
            paths.push_back(table_path / "parts" / partition_id / part_name);
            all.push_back({partition_id, paths.back()});
        }
        const auto nodes = tryGetInBatches(zookeeper, paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (nodes[i].error == Coordination::Error::ZNONODE)
                to_publish.push_back(std::move(all[i]));
            else if (nodes[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(nodes[i].error, paths[i]);
            else if (nodes[i].data != record_data)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Record {} in Keeper is not one of a mounted part", paths[i]);
        }
    }
    const bool is_ready = zookeeper->exists(ready_path);
    if (to_publish.empty() && is_ready)
        return true;

    {
        const auto keeper = ZooKeeperWithFaultInjection::createInstance(0, 0, zookeeper, "SharedMergeTreeSnapshotMount", log.load());
        std::set<String> partition_ids;
        for (const auto & part : to_publish)
            if (partition_ids.insert(part.partition_id).second)
                createPartitionIfNotExists(part.partition_id, keeper);
    }

    const size_t max_batch_bytes = getSnapshotMountBatchBytes(*zookeeper);
    size_t begin = 0;
    do
    {
        check_cancelled();
        Coordination::Requests ops;
        Coordination::Responses responses;
        constexpr size_t pin_check_index = 0;
        constexpr size_t table_check_index = 1;
        ops.emplace_back(makeCheckSnapshotMountPinRequest());
        ops.emplace_back(makeCheckStatRequest(zookeeper_path, -1, table_czxid));
        ops.emplace_back(zkutil::makeCheckRequest(table_path / "metadata", metadata_stat.version));

        std::set<String> partition_ids;
        size_t bytes = 0;
        size_t end = begin;
        for (; end < to_publish.size() && bytes < max_batch_bytes; ++end)
        {
            const auto & part = to_publish[end];
            ops.emplace_back(zkutil::makeCreateRequest(part.path, record_data, zkutil::CreateMode::Persistent));
            bytes += estimateSnapshotMountRequestBytes(part.path.size() + record_data.size());
            if (partition_ids.insert(part.partition_id).second)
                bytes += estimateSnapshotMountRequestBytes(part.path.size());
        }
        for (const auto & partition_id : partition_ids)
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / partition_id, "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
        const bool is_last = end == to_publish.size();
        if (is_last && !is_ready)
            ops.emplace_back(zkutil::makeCreateRequest(ready_path, "", zkutil::CreateMode::Persistent));

        const auto code = tryFencedMulti(zookeeper, getWriteBarrier(), ops, responses);
        if (code != Coordination::Error::ZOK)
        {
            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            if (failed == pin_check_index)
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                    "Pin {} of table {} was removed while its parts were being published", getSnapshotMountPinPath(), zookeeper_path);
            if (failed == table_check_index)
                throw Exception(ErrorCodes::ABORTED, "Table {} was removed while its parts were being published", zookeeper_path);
            /// The same RESTORE is running somewhere else.
            if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
                return false;
            zkutil::KeeperMultiException::check(code, ops, responses);
        }
        begin = end;
        if (!is_last)
        {
            fiu_do_on(FailPoints::smt_snapshot_mount_fail_between_batches,
            {
                throw Exception(ErrorCodes::ABORTED, "Injected failure between two batches of mounted parts");
            });
        }
    }
    while (begin < to_publish.size());
    LOG_INFO(log, "Published {} mounted parts", to_publish.size());
    return true;
}

bool removeSnapshotMountPinAndHolders(
    const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, const Coordination::Requests & checks, const LoggerPtr & log)
{
    /// From Keeper, not from the memory: a CREATE at the same path removes the remains of another table here.
    String data;
    if (!zookeeper->tryGet(fs::path(zookeeper_path) / SNAPSHOT_MOUNT_TABLE_NODE, data))
        return true;
    const auto source = tryParseSnapshotMountSourceInfo(data);
    if (!source)
        /// Nothing else says which pin and holders belong to the table. Without the node nobody would ever find them, so nothing is removed.
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Table {} is not removed: its node `{}` is malformed, so its pin and holders in the locks of the snapshots are not known. "
            "Restore the node", zookeeper_path, SNAPSHOT_MOUNT_TABLE_NODE);

    /// The pin first: while it exists, nobody removes a holder. The name of the pin is unique, so it is never one of another table.
    const String pin_path = snapshotMountPinPath(source->snapshot_id, source->mount_id);
    Coordination::Requests ops = checks;
    ops.emplace_back(zkutil::makeRemoveRequest(pin_path, -1));
    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    if (code != Coordination::Error::ZOK)
    {
        if (zkutil::getFailedOpIndex(code, responses) < checks.size())
        {
            LOG_WARNING(log, "This server has no right to remove table {} any more ({}), its pin {} stays", zookeeper_path, code, pin_path);
            return false;
        }
        /// ZNONODE: removed before the previous removal stopped.
        if (code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(code, pin_path);
    }
    fiu_do_on(FailPoints::smt_snapshot_mount_drop_fail_after_pin,
    {
        throw Exception(ErrorCodes::ABORTED, "Injected failure after the pin of the table was removed");
    });

    /// `snapshot_mount` is still there: what fails here is done by the next attempt.
    if (removeSnapshotMountHolders(zookeeper, source->source_table_uuid, {source->snapshot_id, source->mount_id}, log, checks))
        return true;
    LOG_WARNING(log, "This server has no right to remove table {} any more, the holders of its mount that are left stay", zookeeper_path);
    return false;
}

}
