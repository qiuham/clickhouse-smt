#include <Storages/SharedMergeTree/SharedMergeTreeRestartingThread.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerUUID.h>
#include <IO/SharedThreadPools.h>
#include <Common/CurrentMetrics.h>
#include <Common/AsyncLoader.h>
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

void SharedMergeTreeRestartingThread::stopNow()
{
    session_lost = true;
    setReadonly(false);
    /// An activation may be running: it is waited for, and what it has started is stopped again.
    std::lock_guard lock(restart_mutex);
    /// Before the first activation there is nothing to stop, and the task must not run before startup().
    if (need_stop || first_time)
        return;
    session_lost = true;
    partialShutdown();
    task->schedule();
}

void SharedMergeTreeRestartingThread::resume()
{
    std::lock_guard lock(restart_mutex);
    if (!need_stop && !first_time)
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
        auto result = runImpl(/*user_restart=*/ true);
        if (result != SharedMergeTreeStartupResult::Started)
        {
            /// The background task retries (100 ms for a database wait, otherwise the normal failure backoff).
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
        const auto result = runImpl();
        if (result == SharedMergeTreeStartupResult::Started)
        {
            consecutive_check_failures = 0;
            task->scheduleAfter(check_period_ms);
            /// Logs a storage policy that a reload of the config made unusable, also for a table nobody uses. Only a log: an
            /// exception of it must not restart the replica.
            try
            {
                storage.getStoragePolicy();
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot check the storage policy of the table");
            }
        }
        else if (result == SharedMergeTreeStartupResult::WaitDatabaseStartup)
        {
            /// No Keeper I/O and no failure backoff while the database startup is still pending.
            task->scheduleAfter(100);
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
        {
            std::lock_guard readonly_lock(readonly_state_mutex);
            setReadonlyMetric(storage.is_readonly);
        }
        storage.startup_event.set();
        first_time = false;
    }
}

SharedMergeTreeStartupResult SharedMergeTreeRestartingThread::runImpl(bool user_restart)
{
    if (waiting_for_database_startup)
    {
        /// Before any session work or Keeper read: the library wait is short and does not consume a schedule slot while blocking.
        auto database = storage.getDatabaseStartupState();
        if (database.status == LoadStatus::PENDING)
            return SharedMergeTreeStartupResult::WaitDatabaseStartup;
        waiting_for_database_startup = false;
        if (database.status != LoadStatus::OK)
        {
            LOG_WARNING(log, "Cannot restore the table structure: the database is missing, stopped, failed, canceled or unsupported");
            return SharedMergeTreeStartupResult::Failed;
        }
    }

    const bool forced = session_lost.exchange(false);
    /// Raw stored session check (not getZooKeeper(), which itself detects pooled generation changes).
    auto current_zookeeper = storage.tryGetZooKeeper();
    const bool expired = !current_zookeeper || current_zookeeper->expired();
    if (!storage.is_readonly && !forced && !expired)
    {
        if (!storage.isSnapshotMount() || !isSnapshotMountPinLost(current_zookeeper))
            return SharedMergeTreeStartupResult::Started;
        LOG_ERROR(log, "Pin {} was removed: the mounted parts of the snapshot are not protected any more, the table cannot be used. "
            "It can only be dropped", storage.getSnapshotMountPinPath());
        storage.snapshot_mount_broken = true;
        partialShutdown();
        return SharedMergeTreeStartupResult::Failed;
    }

    if (first_time)
        LOG_DEBUG(log, "Activating replica.");
    else if (forced)
    {
        LOG_WARNING(log, "The table session was renewed; restarting the replica. Switching to the new session.");
        partialShutdown();
    }
    else if (user_restart)
        LOG_DEBUG(log, "Activating replica (SYSTEM RESTART REPLICA).");   /// As the new instance of RMT (stateless fix plan item 9).
    else if (storage.is_readonly)
        LOG_WARNING(log, "Table was in readonly mode. Will try to activate it.");
    else
    {
        LOG_WARNING(log, "ZooKeeper session has expired. Switching to a new session.");
        partialShutdown();
    }

    {
        std::unique_lock lock(storage.activation_mutex);
        ++storage.activation;
    }

    try
    {
        storage.setZooKeeper();
        /// A loss noted since the exchange above was of the session replaced now: no second restart for it. A later expiry of
        /// the new session is still seen as `expired` by the next run.
        session_lost = false;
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
        return SharedMergeTreeStartupResult::Failed;
    }

    if (need_stop)
        return SharedMergeTreeStartupResult::Failed;

    const auto startup_result = tryStartup();
    if (startup_result != SharedMergeTreeStartupResult::Started)
        return startup_result;

    if (storage.isSnapshotMount())
    {
        /// The host of the replica is known now, so the pin is not taken for a leftover of an interrupted creation any more.
        storage.snapshot_mount_creating_node.reset();
        storage.snapshot_mount_broken = false;
    }
    /// The name of the replica may have been lost while the replica was being activated.
    if (storage.catalog_table && !storage.ownsCatalogReplicaName())
    {
        LOG_WARNING(log, "This server is not registered in the Shared Catalog any more, the replica is not activated");
        partialShutdown();
        return SharedMergeTreeStartupResult::Failed;
    }
    setNotReadonly();

    storage.parts_updater.start();
    storage.deduplication_hashes_cache.start();
    storage.background_operations_assignee.start();
    storage.merge_selecting_task.start();
    storage.merge_coordinator.start();
    storage.merge_worker.start();
    storage.reduce_blocking_parts_task.start();
    storage.outdated_parts_quorum_thread.start();
    storage.part_check_thread.start();
    /// G11: a fully successful activation re-opens the shutdown window (blocked = false) and resets the once-per-activation
    /// foreign-node warning; the periodic reconciliation of the replica flags advertisement then starts (a no-op with
    /// delay_ms = 0). The window is not re-opened by activateReplica() alone — a later step of tryStartup() may still fail.
    storage.flags_advertisement_blocked = false;
    storage.foreign_advertisement_warned = false;
    storage.startReplicaFlagsReconciliation();

    LOG_DEBUG(log, "Table started successfully");
    return SharedMergeTreeStartupResult::Started;
}

bool SharedMergeTreeRestartingThread::isSnapshotMountPinLost(const zkutil::ZooKeeperPtr & zookeeper)
{
    try
    {
        /// The watch works once, so every run sets it again (the same callback is registered only once). It only wakes this thread up.
        Coordination::Stat stat;
        return !zookeeper->existsWatch(storage.getSnapshotMountPinPath(), &stat, task->getWatchCallback()) || stat.czxid != storage.table_czxid;
    }
    catch (const Coordination::Exception & e)
    {
        /// Not an answer about the pin. A lost session is handled as always, and the next activation checks the pin.
        LOG_WARNING(log, "Cannot check pin {}: {}", storage.getSnapshotMountPinPath(), e.message());
        return false;
    }
}

SharedMergeTreeStartupResult SharedMergeTreeRestartingThread::tryStartup()
{
    LOG_DEBUG(log, "Trying to start replica up");
    try
    {
        /// Every activation checks that this replica and the table in Keeper are the ones this table works with (an
        /// ATTACH without Keeper learns its shared directory here, design 5.1).
        auto load_result = storage.loadReplicaFromKeeper(storage.getZooKeeper(), /*allow_structure_replace=*/ !first_time);
        if (!load_result)
        {
            waiting_for_database_startup = load_result.error() == SharedMergeTreeStartupResult::WaitDatabaseStartup;
            return load_result.error();
        }
        waiting_for_database_startup = false;
        auto path_on_disk = std::move(*load_result);
        storage.initializeSharedDirectory(path_on_disk, /*table_is_visible=*/ true);
        if (storage.isSnapshotMount())
        {
            auto zookeeper = storage.getZooKeeper();
            /// Sets the watch in the new session before the activation, which checks the pin in its multi: nothing is missed.
            if (isSnapshotMountPinLost(zookeeper))
            {
                LOG_ERROR(log, "Pin {} was removed: the mounted parts of the snapshot are not protected any more, the table cannot be used. "
                    "It can only be dropped", storage.getSnapshotMountPinPath());
                storage.snapshot_mount_broken = true;
                return SharedMergeTreeStartupResult::Failed;
            }
            if (!storage.checkPublishedPartsAreHeld(zookeeper))
                return SharedMergeTreeStartupResult::Failed;
        }

        /// The structure is caught up before the parts are loaded (an ALTER happened while this replica was away, design 5.7),
        /// so the new parts are loaded with the new structure, not read briefly with the old one. On the first activation
        /// `parts_loaded_once` is not set yet and applyStructure() is a no-op: the database startup is still running and
        /// replacing the structure through it there would deadlock (DatabaseOrdinary::alterTable -> waitDatabaseStarted), so
        /// the parts updater catches up right after (agy S4). On a later activation applyStructure() applies here, and any
        /// failure aborts the activation: the replica stays readonly and the restarting thread retries, it never loads
        /// new-structure parts with the old structure and becomes readable (openai M1).
        storage.mutations.update(storage.getZooKeeper(), {});
        if (!storage.mutations.applyStructure(storage.getZooKeeper()))
        {
            LOG_INFO(log, "The database cannot process metadata alters now, the replica is not activated with an old structure");
            return SharedMergeTreeStartupResult::Failed;
        }

        /// Before `is_active`: a replica that sees this one active may ask it about outdated parts at once.
        storage.registerOutdatedPartsEndpoint();
        storage.registerMergeCoordinatorEndpoint();
        storage.registerWaitForPartsEndpoint();
        storage.registerPartsUpdateLeaderEndpoint();
        storage.registerMetadataCacheHintEndpoint();
        storage.registerDataPartsFetchEndpoint();
        activateReplica();
        /// G04: re-enable the cache warmer before the parts of this round are loaded/switched, so their
        /// switch enqueues them (partialShutdown() of the previous session cancelled and drained it).
        storage.cache_warmer.start();

        /// A new session first sees the whole current set of parts, then it accepts writes (design 5.11).
        const bool first_load = !storage.parts_loaded_once;
        try
        {
            storage.parts_updater.updateFromKeeper(/*startup=*/ first_load);
        }
        catch (...)
        {
            /// A part that is damaged for good would keep the replica from ever becoming active, and the part check thread works only on
            /// an active one. The same check (with the same limits) is done here once; the next activation goes on without the parts it
            /// isolated.
            storage.part_check_thread.checkDuringActivation();
            throw;
        }
        /// From now on reads are served from the local parts, even while the session is lost (design 5.11).
        storage.parts_loaded_once = true;
        storage.mutations.noteRestored();
        /// As StorageReplicatedMergeTree after loadDataParts: the caches are prewarmed once, after the first load of the parts
        /// (not again on a new session).
        if (first_load)
            storage.prewarmCaches(getActivePartsLoadingThreadPool().get(), storage.getCachesToPrewarm(0));
        /// The parts-update leader election and the replica set refresh task start after the first complete view (step 11).
        storage.parts_update_leader.start();
        storage.replica_set.start();
        /// A structure newer than the local one (an ALTER while this replica was away) is applied by the next round.
        storage.parts_updater.trigger();

        storage.partial_shutdown_event.reset();
        return SharedMergeTreeStartupResult::Started;
    }
    catch (...)
    {
        /// G11: the activation multi already succeeded and declared the advertisement; a later startup step failed. Remove it
        /// now, while `is_active` (which the removal checks) is still here — then let `is_active` go. The next activation
        /// re-declares the advertisement.
        storage.clearReplicaFlagsAdvertisement();
        storage.replica_is_active_node = nullptr;
        /// The next attempt does not call partialShutdown() (the table is readonly already), so what this one started is stopped here. The
        /// generation was of the `is_active` node removed above: no request may be answered in its name.
        storage.replica_generation = 0;
        storage.parts_update_leader.stop();
        storage.replica_set.stop();
        storage.cache_warmer.partialShutdown();

        try
        {
            throw;
        }
        catch (const Coordination::Exception & e)
        {
            LOG_ERROR(log, "Couldn't start the replica (table will be in readonly mode): {}", e.message());
            return SharedMergeTreeStartupResult::Failed;
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::REPLICA_IS_ALREADY_ACTIVE)
                throw;
            LOG_ERROR(log, "Couldn't start the replica (table will be in readonly mode): {}", e.message());
            return SharedMergeTreeStartupResult::Failed;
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

    /// G11: a replica registered by an older version may have no `flags` node. Ensure it before anything is created under it
    /// (the advertisement in the multi below); it is also what the reconciliation and dropReplica list.
    const String flags_path = fs::path(storage.replica_path) / "flags";
    fencedCreateIfNotExists(zookeeper, storage.getWriteBarrier(), flags_path, "");

    /// G11: remove a leftover advertisement of this server before re-declaring it. Two cases are safe to remove:
    ///   * the same session (owner == our client id), whatever the value (a lost multi answer may have left a malformed one);
    ///   * a previous session of this server (owner != 0 — so not persistent — and value == our identifier, so not another
    ///     server): a fast restart leaves it behind until the old session times out, and it would block the Create below.
    /// A persistent node (owner 0) or a node of another server (a different value) is left alone — the Create below then fails
    /// with a clear error naming the path. The removal checks the instance actually read (version, czxid, owner).
    const String advertisement_path = fs::path(flags_path) / REPLICA_FLAG_SNAPSHOT_CLEANER;
    {
        String ad_value;
        Coordination::Stat ad_stat;
        const bool ad_exists = zookeeper->tryGet(advertisement_path, ad_value, &ad_stat);
        const bool same_session = ad_exists && ad_stat.ephemeralOwner == zookeeper->getClientID();
        const bool previous_session = ad_exists && !same_session && ad_stat.ephemeralOwner != 0 && ad_value == active_node_identifier;
        if (same_session || previous_session)
        {
            try
            {
                zookeeper->multi({
                    StorageSharedMergeTree::makeCheckStatRequest(advertisement_path, ad_stat.version, ad_stat.czxid, ad_stat.ephemeralOwner),
                    zkutil::makeRemoveRequest(advertisement_path, ad_stat.version)});
            }
            catch (const Coordination::Exception & e)
            {
                /// Gone, or a different instance now: nothing of ours is left; the Create below re-declares it.
                if (e.code != Coordination::Error::ZNONODE && e.code != Coordination::Error::ZBADVERSION)
                    throw;
            }
        }
    }

    /// One multi: the replica is active, its address, and a new version of the replica set (`Set replicas`), which the
    /// readers of the replica set compare (gtest_coordination.cpp, "Set({table}/replicas, "") in activateReplica").
    Coordination::Requests ops;
    /// The instances of the table and of the replica that were just checked (loadReplicaFromKeeper).
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(storage.zookeeper_path, -1, storage.table_czxid));
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(storage.replica_path, -1, storage.replica_czxid));
    /// Exactly one server may have the name of the replica, also if the previous one comes back at this very moment (G23 design 4.7).
    if (storage.catalog_table)
        storage.catalog_table->addRegistrationChecks(zookeeper, ops);
    /// Exactly one of the activation and the cleanup of a leftover pin succeeds (6c design 5.6).
    if (storage.isSnapshotMount())
        ops.emplace_back(storage.makeCheckSnapshotMountPinRequest());
    ops.emplace_back(zkutil::makeCreateRequest(is_active_path, active_node_identifier, zkutil::CreateMode::Ephemeral));
    /// The advertisement is only declared while the cleaner is enabled (the single source of truth, design 3.x); the periodic
    /// reconciliation converges a later change of the period.
    if (storage.snapshotCleanerEnabled())
        ops.emplace_back(zkutil::makeCreateRequest(advertisement_path, active_node_identifier, zkutil::CreateMode::Ephemeral));
    ops.emplace_back(zkutil::makeSetRequest(fs::path(storage.replica_path) / "host", address.toString(), -1));
    ops.emplace_back(zkutil::makeSetRequest(fs::path(storage.zookeeper_path) / "replicas", "", -1));

    try
    {
        fencedMulti(zookeeper, storage.getWriteBarrier(), ops);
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
        {
            /// The conflict is either `is_active` (another replica is active) or the flags advertisement (a foreign node that
            /// this session must not remove). The multi names the actual failed op, so no extra read is needed.
            String conflict_path = is_active_path;
            if (const auto * multi_e = dynamic_cast<const zkutil::KeeperMultiException *>(&e))
                conflict_path = multi_e->getPathForFirstFailedOp();
            throw Exception(ErrorCodes::REPLICA_IS_ALREADY_ACTIVE,
                "Replica {} appears to be already active ({}). If you're sure it's not, "
                "try again in a minute or remove znode {} manually",
                storage.replica_path, existing_replica_host, conflict_path);
        }

        throw;
    }

    storage.replica_is_active_node = zkutil::EphemeralNodeHolder::existing(is_active_path, *zookeeper);

    /// The replica generation is the czxid of `is_active`: intentions carry it, and takeover compares it (design 5.5). The node
    /// was created by the multi just above; a miss here (a session loss racing the multi) fails the activation, and the next
    /// activation reads the generation fresh — a stale replica_generation is never consumed for a new session.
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
    std::lock_guard lock(readonly_state_mutex);
    const bool became_readonly = !storage.is_readonly.exchange(true);
    if (became_readonly)
        storage.readonly_start_time.store(static_cast<UInt32>(time(nullptr)), std::memory_order_relaxed);
    if (on_shutdown)
    {
        readonly_metric_closed = true;
        setReadonlyMetric(false);
    }
    else if (became_readonly)
        setReadonlyMetric(true);
}

void SharedMergeTreeRestartingThread::setNotReadonly()
{
    std::lock_guard lock(readonly_state_mutex);
    storage.is_readonly = false;
    setReadonlyMetric(false);
    storage.readonly_start_time.store(0, std::memory_order_relaxed);
}

void SharedMergeTreeRestartingThread::setReadonlyMetric(bool is_counted)
{
    is_counted = is_counted && !readonly_metric_closed;
    if (storage.is_readonly_metric_set.exchange(is_counted) == is_counted)
        return;
    if (is_counted)
        CurrentMetrics::add(CurrentMetrics::ReadonlyReplica);
    else
        CurrentMetrics::sub(CurrentMetrics::ReadonlyReplica);
}

}
