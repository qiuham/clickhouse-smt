#include <Storages/SharedMergeTree/SharedMergeTreeRestartingThread.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerUUID.h>
#include <Common/CurrentMetrics.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Common/logger_useful.h>

#include <boost/algorithm/string/replace.hpp>


namespace CurrentMetrics
{
    extern const Metric ReadonlyReplica;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSeconds zookeeper_session_expiration_check_period;
}

namespace ErrorCodes
{
    extern const int REPLICA_IS_ALREADY_ACTIVE;
}

SharedMergeTreeRestartingThread::SharedMergeTreeRestartingThread(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (SharedMergeTreeRestartingThread)")
    , log(getLogger(log_name))
    , active_node_identifier(Field(ServerUUID::get()).dump())
{
    check_period_ms = (*storage.getSettings())[MergeTreeSetting::zookeeper_session_expiration_check_period].totalSeconds() * 1000;
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ run(); });
}

void SharedMergeTreeRestartingThread::start(bool schedule)
{
    if (need_stop)
        return;
    if (schedule)
        task->activateAndSchedule();
    else
        task->activate();
}

void SharedMergeTreeRestartingThread::wakeup()
{
    task->schedule();
}

void SharedMergeTreeRestartingThread::noteSessionLost()
{
    session_lost = true;
    /// Immediately make the table readonly (and count the readonly metric): no new lock / commit may start with the
    /// session whose generation changed; the restarting thread then runs partialShutdown -> setZooKeeper -> full update.
    setReadonly(false);
    task->schedule();
}

int64_t SharedMergeTreeRestartingThread::restart()
{
    /// The forced restart is serialized with the background activation (agy M3): set the replica readonly (so runImpl() does
    /// not bail out on !is_readonly), shut down the background tasks, then re-activate with a new is_active generation (agy M1).
    std::lock_guard lock(restart_mutex);
    if (need_stop)
        return 0;   /// A full shutdown won: never re-activate (agy L4).
    try
    {
        partialShutdown();
        if (!runImpl())
        {
            /// The background task retries (run() schedules after a failure backoff); the caller waits for the new generation.
            task->scheduleAfter(100);
            return 0;
        }
        return storage.replica_generation;
    }
    catch (...)
    {
        tryLogCurrentException(log, "SYSTEM RESTART REPLICA failed; the background task retries");
        task->scheduleAfter(100);
        return 0;
    }
}

void SharedMergeTreeRestartingThread::run()
{
    if (need_stop)
        return;

    /// Retry between 100 and 10000 ms after a failure, as ReplicatedMergeTreeRestartingThread does.
    const size_t backoff_ms = 100 * ((consecutive_check_failures + 1) * (consecutive_check_failures + 2)) / 2;
    const size_t next_failure_retry_ms = std::min(size_t{10000}, backoff_ms);

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeRestartingThread");
    std::lock_guard lock(restart_mutex);
    try
    {
        if (runImpl())
        {
            consecutive_check_failures = 0;
            task->scheduleAfter(check_period_ms);
        }
        else
        {
            ++consecutive_check_failures;
            task->scheduleAfter(next_failure_retry_ms);
        }
    }
    catch (...)
    {
        ++consecutive_check_failures;
        task->scheduleAfter(next_failure_retry_ms);
        partialShutdown();
        tryLogCurrentException(log, "Failed to restart the table. Will try again");
    }

    if (first_time)
    {
        if (storage.is_readonly && !std::exchange(storage.is_readonly_metric_set, true))
            CurrentMetrics::add(CurrentMetrics::ReadonlyReplica);
        storage.startup_event.set();
        first_time = false;
    }
}

bool SharedMergeTreeRestartingThread::runImpl()
{
    const bool forced = session_lost.exchange(false);
    /// Raw stored session check (not getZooKeeper(), which itself detects pooled generation changes).
    auto current_zookeeper = storage.tryGetZooKeeper();
    const bool expired = !current_zookeeper || current_zookeeper->expired();
    if (!storage.is_readonly && !forced && !expired)
        return true;

    if (first_time)
        LOG_DEBUG(log, "Activating replica.");
    else if (forced)
    {
        LOG_WARNING(log, "The table session was renewed; restarting the replica. Switching to the new session.");
        partialShutdown();
    }
    else if (storage.is_readonly)
        LOG_WARNING(log, "Table was in readonly mode. Will try to activate it.");
    else
    {
        LOG_WARNING(log, "ZooKeeper session has expired. Switching to a new session.");
        partialShutdown();
    }

    try
    {
        storage.setZooKeeper();
        storage.replica_set.invalidate();   /// The watches of the old session are gone.
        storage.mutations.invalidateSession();   /// The published structure version of the old session may not be written.
        storage.applied_alter_partition_version = 0;   /// The applied partition-command version is per session (design 5.9).
        /// Session fence for the metadata cache hints (step 11): entries of the old session must not come back from a stale
        /// hint until this replica loaded fresh metadata from Keeper.
        if (!first_time)
        {
            try
            {
                if (auto disk = storage.getSharedDisk())
                    disk->getMetadataStorage()->dropCache();
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot drop the metadata cache of the table on a new session");
            }
        }
    }
    catch (const Coordination::Exception &)
    {
        tryLogCurrentException(log, "Failed to establish a new ZK connection. Will try again");
        return false;
    }

    if (need_stop)
        return false;

    if (!tryStartup())
        return false;

    setNotReadonly();

    storage.parts_updater.start();
    storage.deduplication_hashes_cache.start();
    storage.background_operations_assignee.start();
    storage.merge_selecting_task.start();
    storage.merge_coordinator.start();
    storage.merge_worker.start();
    storage.reduce_blocking_parts_task.start();
    storage.outdated_parts_quorum_thread.start();

    LOG_DEBUG(log, "Table started successfully");
    return true;
}

bool SharedMergeTreeRestartingThread::tryStartup()
{
    LOG_DEBUG(log, "Trying to start replica up");
    try
    {
        /// Every activation checks that this replica and the table in Keeper are the ones this table works with (an
        /// ATTACH without Keeper learns its shared directory here, design 5.1).
        storage.initializeSharedDirectory(storage.loadReplicaFromKeeper(storage.getZooKeeper()), /*table_is_visible=*/ true);

        /// The structure is caught up before the parts are loaded (an ALTER happened while this replica was away, design 5.7),
        /// so the new parts are loaded with the new structure, not read briefly with the old one. On the first activation
        /// `parts_loaded_once` is not set yet and applyStructure() is a no-op: the database startup is still running and
        /// replacing the structure through it there would deadlock (DatabaseOrdinary::alterTable -> waitDatabaseStarted), so
        /// the parts updater catches up right after (agy S4). On a later activation applyStructure() applies here, and any
        /// failure aborts the activation: the replica stays readonly and the restarting thread retries, it never loads
        /// new-structure parts with the old structure and becomes readable (openai M1).
        storage.mutations.update(storage.getZooKeeper(), {});
        storage.mutations.applyStructure(storage.getZooKeeper());

        /// Before `is_active`: a replica that sees this one active may ask it about outdated parts at once.
        storage.registerOutdatedPartsEndpoint();
        storage.registerMergeCoordinatorEndpoint();
        storage.registerWaitForPartsEndpoint();
        storage.registerPartsUpdateLeaderEndpoint();
        storage.registerMetadataCacheHintEndpoint();
        storage.registerDataPartsFetchEndpoint();
        activateReplica();

        /// A new session first sees the whole current set of parts, then it accepts writes (design 5.11).
        storage.parts_updater.updateFromKeeper(/*force=*/ true);
        /// From now on reads are served from the local parts, even while the session is lost (design 5.11).
        storage.parts_loaded_once = true;
        /// The parts-update leader election and the replica set refresh task start after the first complete view (step 11).
        storage.parts_update_leader.start();
        storage.replica_set.start();
        /// A structure newer than the local one (an ALTER while this replica was away) is applied by the next round.
        storage.parts_updater.trigger();

        storage.partial_shutdown_event.reset();
        return true;
    }
    catch (...)
    {
        storage.replica_is_active_node = nullptr;

        try
        {
            throw;
        }
        catch (const Coordination::Exception & e)
        {
            LOG_ERROR(log, "Couldn't start the replica (table will be in readonly mode): {}", e.message());
            return false;
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::REPLICA_IS_ALREADY_ACTIVE)
                throw;
            LOG_ERROR(log, "Couldn't start the replica (table will be in readonly mode): {}", e.message());
            return false;
        }
    }
}

void SharedMergeTreeRestartingThread::activateReplica()
{
    auto zookeeper = storage.getZooKeeper();

    ReplicatedMergeTreeAddress address;
    {
        auto host_port = storage.getContext()->getInterserverIOAddress();
        auto table_id = storage.getStorageID();
        address.host = host_port.first;
        address.replication_port = host_port.second;
        address.queries_port = storage.getContext()->getTCPPort();
        address.database = table_id.database_name;
        address.table = table_id.table_name;
        address.scheme = storage.getContext()->getInterserverScheme();
    }

    String is_active_path = fs::path(storage.replica_path) / "is_active";
    zookeeper->deleteEphemeralNodeIfContentMatches(is_active_path, active_node_identifier);

    /// One multi: the replica is active, its address, and a new version of the replica set (`Set replicas`), which the
    /// readers of the replica set compare (gtest_coordination.cpp, "Set({table}/replicas, "") in activateReplica").
    Coordination::Requests ops;
    /// The instances of the table and of the replica that were just checked (loadReplicaFromKeeper).
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(storage.zookeeper_path, -1, storage.table_czxid));
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(storage.replica_path, -1, storage.replica_czxid));
    ops.emplace_back(zkutil::makeCreateRequest(is_active_path, active_node_identifier, zkutil::CreateMode::Ephemeral));
    ops.emplace_back(zkutil::makeSetRequest(fs::path(storage.replica_path) / "host", address.toString(), -1));
    ops.emplace_back(zkutil::makeSetRequest(fs::path(storage.zookeeper_path) / "replicas", "", -1));

    try
    {
        zookeeper->multi(ops);
    }
    catch (const Coordination::Exception & e)
    {
        String existing_replica_host;
        zookeeper->tryGet(fs::path(storage.replica_path) / "host", existing_replica_host);
        if (existing_replica_host.empty())
            existing_replica_host = "without host node";
        else
            boost::replace_all(existing_replica_host, "\n", ", ");

        if (e.code == Coordination::Error::ZNODEEXISTS)
            throw Exception(ErrorCodes::REPLICA_IS_ALREADY_ACTIVE,
                "Replica {} appears to be already active ({}). If you're sure it's not, "
                "try again in a minute or remove znode {}/is_active manually",
                storage.replica_path, existing_replica_host, storage.replica_path);

        throw;
    }

    storage.replica_is_active_node = zkutil::EphemeralNodeHolder::existing(is_active_path, *zookeeper);

    /// The replica generation is the czxid of `is_active`: intentions carry it, and takeover compares it (design 5.5).
    Coordination::Stat is_active_stat;
    if (!zookeeper->exists(is_active_path, &is_active_stat))
        throw Coordination::Exception::fromPath(Coordination::Error::ZNONODE, is_active_path);
    storage.replica_generation = is_active_stat.czxid;
}

void SharedMergeTreeRestartingThread::partialShutdown(bool part_of_full_shutdown)
{
    setReadonly(part_of_full_shutdown);
    storage.partialShutdown();
}

void SharedMergeTreeRestartingThread::shutdown(bool part_of_full_shutdown)
{
    need_stop = part_of_full_shutdown;
    task->deactivate();
    /// Drain an in-flight SYSTEM RESTART REPLICA BEFORE the replica goes readonly (agy L4, step-11 review): a restart() that
    /// already set need_stop returns without runImpl(), and nothing may re-activate after setReadonly below.
    std::lock_guard lock(restart_mutex);
    if (part_of_full_shutdown)
        storage.startup_event.set();
    setReadonly(part_of_full_shutdown);
}

void SharedMergeTreeRestartingThread::setReadonly(bool on_shutdown)
{
    bool old_val = false;
    bool became_readonly = storage.is_readonly.compare_exchange_strong(old_val, true);
    if (became_readonly)
        storage.readonly_start_time.store(static_cast<UInt32>(time(nullptr)), std::memory_order_relaxed);

    if (became_readonly && on_shutdown)
        return;

    if (became_readonly)
    {
        storage.is_readonly_metric_set = true;
        CurrentMetrics::add(CurrentMetrics::ReadonlyReplica);
        return;
    }

    if (on_shutdown && std::exchange(storage.is_readonly_metric_set, false))
        CurrentMetrics::sub(CurrentMetrics::ReadonlyReplica);
}

void SharedMergeTreeRestartingThread::setNotReadonly()
{
    bool old_val = true;
    if (storage.is_readonly.compare_exchange_strong(old_val, false) && std::exchange(storage.is_readonly_metric_set, false))
        CurrentMetrics::sub(CurrentMetrics::ReadonlyReplica);
    storage.readonly_start_time.store(0, std::memory_order_relaxed);
}

}
