#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <IO/S3Common.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/ThreadStatus.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Storages/MergeTree/BackgroundJobsAssignee.h>
#include <Storages/MergeTree/IExecutableTask.h>
#include <base/scope_guard.h>
#include <base/sleep.h>

#include <algorithm>
#include <string_view>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeVirtualPartsUpdates;
    extern const Event SharedMergeTreeVirtualPartsUpdateMicroseconds;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromZooKeeper;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromZooKeeperMicroseconds;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitionsFromCache;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitions;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromZooKeeperFullyCached;
    extern const Event SharedMergeTreeHandleFetchPartsMicroseconds;
    extern const Event SharedMergeTreeHandleOutdatedParts;
    extern const Event SharedMergeTreeHandleOutdatedPartsMicroseconds;
    extern const Event SharedMergeTreeSelectPartsForFullFetchMicroseconds;
    extern const Event SharedMergeTreeSelectPartsForFullFetchParts;
    extern const Event SharedMergeTreeSelectPartsForRendezvousFetchMicroseconds;
    extern const Event SharedMergeTreeSelectPartsForRendezvousFetchParts;
    extern const Event SharedMergeTreeSelectPartsForCoordinatedFetchMicroseconds;
    extern const Event SharedMergeTreeSelectPartsForCoordinatedFetchParts;
    extern const Event SharedMergeTreeFetchDeduplicated;
    extern const Event SharedMergeTreeHandleBlockingParts;
    extern const Event SharedMergeTreeHandleBlockingPartsMicroseconds;
    extern const Event SharedMergeTreeVirtualPartsUpdatesByLeader;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromPeer;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromPeerMicroseconds;
    extern const Event SharedMergeTreeVirtualPartsUpdatesPeerNotFound;
    extern const Event SharedMergeTreeDataPartsFetchFromPeer;
    extern const Event SharedMergeTreeDataPartsFetchFromPeerMicroseconds;
    extern const Event SharedMergeTreeDataPartsFetchFromS3;
}

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeFetch;
}

namespace DB
{

namespace FailPoints
{
    extern const char smt_snapshot_mount_pause_part_load[];
    extern const char smt_virtual_parts_update_pause_after_absent_check[];
    extern const char smt_virtual_parts_update_fail_after_absent_check[];
}

namespace ErrorCodes
{
    extern const int UNFINISHED;
    extern const int ABORTED;
    extern const int FAULT_INJECTED;
    extern const int DIRECTORY_DOESNT_EXIST;
    extern const int FILE_DOESNT_EXIST;
    extern const int NO_FILE_IN_DATA_PART;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int UNEXPECTED_END_OF_FILE;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_idle_parts_update_seconds;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_initial_parts_update_backoff_ms;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_parts_update_backoff_ms;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_virtual_parts_discovery_batch;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_parts_load_batch_size;
    extern const MergeTreeSettingsBool shared_merge_tree_read_virtual_parts_from_leader;
}

namespace
{

constexpr size_t MAX_FORCED_ATTEMPTS = 10;
/// Instead of a backoff setting of 0, which would make a busy loop.
constexpr UInt64 MIN_BACKOFF_MS = 10;
/// A sleep of a query is checked for a cancellation this often.
constexpr UInt64 SLEEP_SLICE_MS = 100;
/// The backoff settings can be any number, the clock would overflow.
constexpr UInt64 MAX_LOAD_POSTPONE_MS = 24 * 3600 * 1000;

/// The next delay of every retry here: doubled without overflow, never above the maximum (the first one too).
UInt64 nextBackoff(UInt64 previous, UInt64 initial, UInt64 max)
{
    const UInt64 limit = max ? max : MIN_BACKOFF_MS;
    if (previous == 0)
        return std::min(initial ? initial : MIN_BACKOFF_MS, limit);
    return previous > limit / 2 ? limit : previous * 2;
}

void sleepInterruptibly(UInt64 milliseconds, const std::function<void()> & check_interrupted)
{
    while (milliseconds)
    {
        const UInt64 slice = std::min(milliseconds, SLEEP_SLICE_MS);
        sleepForMilliseconds(slice);
        milliseconds -= slice;
        check_interrupted();
    }
}

/// Reads the records of the partitions together: the stats before with the names, the records, the stats after. A partition is
/// taken only if its stat did not change meanwhile (design 5.4, first stage, item 3); each is decided on its own.
std::vector<std::optional<VirtualParts::Partition>> readPartitions(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & partition_paths)
{
    std::vector<std::optional<VirtualParts::Partition>> result(partition_paths.size());
    struct Record
    {
        size_t partition;
        String name;
    };
    std::vector<Record> records;
    Strings record_paths;
    auto lists = zookeeper->tryGetChildren(partition_paths);
    for (size_t i = 0; i < partition_paths.size(); ++i)
    {
        if (lists[i].error == Coordination::Error::ZNONODE)
            continue;
        if (lists[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(lists[i].error, partition_paths[i]);
        result[i].emplace();
        result[i]->stat = lists[i].stat;
        for (auto & name : lists[i].names)
        {
            record_paths.push_back(fs::path(partition_paths[i]) / name);
            records.push_back({i, std::move(name)});
        }
    }

    auto responses = tryGetInBatches(zookeeper, record_paths);
    for (size_t i = 0; i < records.size(); ++i)
    {
        auto & response = responses[i];
        auto & partition = result[records[i].partition];
        if (response.error == Coordination::Error::ZNONODE)
            partition.reset();
        else if (response.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(response.error, record_paths[i]);
        else if (partition)
            partition->records[records[i].name] = {std::move(response.data), response.stat};
    }

    auto stats_after = zookeeper->exists(partition_paths);
    for (size_t i = 0; i < partition_paths.size(); ++i)
    {
        if (stats_after[i].error != Coordination::Error::ZOK && stats_after[i].error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(stats_after[i].error, partition_paths[i]);
        if (!result[i])
            continue;
        const auto & before = result[i]->stat;
        const auto & after = stats_after[i].stat;
        if (stats_after[i].error == Coordination::Error::ZNONODE || after.czxid != before.czxid || after.version != before.version
            || after.cversion != before.cversion || after.pzxid != before.pzxid)
            result[i].reset();
    }
    return result;
}

}

/// Whether a failed load may succeed when it is repeated. A file that is not there is not a proof of a damaged part: the part was
/// removed after the view was read, or the object storage does not show a new object yet. Such an error can also mean a part
/// that is really damaged, so the number of the attempts is limited everywhere.
bool isRetryableLoadError(std::exception_ptr error)
{
    if (isRetryableException(error))
        return true;
    try
    {
        std::rethrow_exception(error);
    }
#if USE_AWS_S3
    catch (const S3Exception & e)
    {
        return e.getS3ErrorCode() == Aws::S3::S3Errors::NO_SUCH_KEY;
    }
#endif
    catch (const Exception & e)
    {
        return e.code() == ErrorCodes::FILE_DOESNT_EXIST
            || e.code() == ErrorCodes::DIRECTORY_DOESNT_EXIST
            || e.code() == ErrorCodes::NO_FILE_IN_DATA_PART;
    }
    catch (...)
    {
        return false;
    }
}

namespace
{
/// The code of a failed load (0: it could not be told). As `isRetryableLoadError`, the exception is rethrown to look at it.
int32_t loadErrorCode(std::exception_ptr error)
{
    try
    {
        std::rethrow_exception(error);
    }
#if USE_AWS_S3
    catch (const S3Exception & e)
    {
        return static_cast<const Exception &>(e).code();
    }
#endif
    catch (const Exception & e)
    {
        return e.code();
    }
    catch (...)
    {
        return 0;
    }
}
}

LoadFailure::Kind classifyLoadError(std::exception_ptr error)
{
    try
    {
        std::rethrow_exception(error);
    }
#if USE_AWS_S3
    catch (const S3Exception & e)
    {
        /// A part that is not in the object storage yet (or any more): a Missing part. The single-replica proof that it is
        /// gone forever does not exist, so a Missing part is never detached.
        return e.getS3ErrorCode() == Aws::S3::S3Errors::NO_SUCH_KEY ? LoadFailure::Kind::Missing : LoadFailure::Kind::Other;
    }
#endif
    catch (const Exception & e)
    {
        /// These two only *screen* the part as suspected: an HTTP interruption also throws UNEXPECTED_END_OF_FILE, and a
        /// missing checksum entry also throws CHECKSUM_DOESNT_MATCH. Neither authorizes a detach by itself.
        const int code = e.code();
        if (code == ErrorCodes::CHECKSUM_DOESNT_MATCH || code == ErrorCodes::UNEXPECTED_END_OF_FILE)
            return LoadFailure::Kind::SuspectedCorrupt;
        if (code == ErrorCodes::FILE_DOESNT_EXIST || code == ErrorCodes::DIRECTORY_DOESNT_EXIST || code == ErrorCodes::NO_FILE_IN_DATA_PART)
            return LoadFailure::Kind::Missing;
        return LoadFailure::Kind::Other;
    }
    catch (...)
    {
        return LoadFailure::Kind::Other;
    }
}

SharedMergeTreePartsUpdater::SharedMergeTreePartsUpdater(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (SharedMergeTreePartsUpdater)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ run(); });
    task->deactivate();
    load_retry_task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name + " (retry of loads)", [this]
    {
        {
            std::lock_guard lock(fetches_mutex);
            load_retry_deadline.reset();   /// The run of the assignee sets the next one.
        }
        storage.background_operations_assignee.trigger();
    });
    load_retry_task->deactivate();
}

void SharedMergeTreePartsUpdater::start()
{
    backoff_ms = 0;
    load_retry_task->activate();
    task->activateAndSchedule();
}

void SharedMergeTreePartsUpdater::stop()
{
    task->deactivate();
    load_retry_task->deactivate();
    /// Called after the background executor dropped the tasks of the table (partialShutdown).
    clearLoaded();
}

void SharedMergeTreePartsUpdater::trigger()
{
    task->schedule();
}

void SharedMergeTreePartsUpdater::noteLocalCommit(const String & part_name, const String & partition_id, int64_t partition_czxid)
{
    std::lock_guard lock(local_commits_mutex);
    local_commits[part_name] = {partition_id, partition_czxid, rounds_started.load()};
}

std::vector<std::tuple<String, String, Float64>> SharedMergeTreePartsUpdater::getFetches() const
{
    std::lock_guard lock(fetches_mutex);
    std::vector<std::tuple<String, String, Float64>> result;
    for (const auto & [name, fetch] : fetches)
        if (fetch.loading)
            result.emplace_back(name, fetch.source, fetch.watch.elapsedSeconds());
    return result;
}

void SharedMergeTreePartsUpdater::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreePartsUpdater");
    const auto settings = storage.getSettings();
    try
    {
        const bool locks_released = storage.retryPendingLockReleases();
        /// The mutations and the structure versions (design 5.7), also while SYSTEM STOP VIRTUAL PARTS UPDATE holds: a watch
        /// on `mutations` brings the next round.
        bool structure_updated = false;
        try
        {
            storage.mutations.update(storage.getZooKeeper(), task->getWatchCallback());
            structure_updated = true;
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to update the mutations from Keeper");
        }
        /// The structure is applied after update() (never inside it): a pure structure ALTER sets only `metadata`, whose watch
        /// brought this round, and the application is not done by update() in a thread that must not change the structure.
        try
        {
            /// False: the database cannot process it now. No watch tells when it can.
            if (!storage.mutations.applyStructure(storage.getZooKeeper()))
                structure_updated = false;
        }
        catch (...)
        {
            structure_updated = false;
            tryLogCurrentException(log, "Failed to apply the new structure of the table");
        }
        /// The first stage only; the second runs in scheduleDataProcessingJob of the table (design 5.4, ProfileEvents.cpp).
        bool complete = true;
        if (!update_blocker.isCancelled())
        {
            std::lock_guard lock(update_mutex);
            complete = updateVirtualParts();
        }
        storage.background_operations_assignee.trigger();
        backoff_ms = 0;
        /// Partitions left for later, locks still to release and a structure not applied are retried soon, not after the idle
        /// period.
        if (!complete)
            task->scheduleAfter((*settings)[MergeTreeSetting::shared_merge_tree_initial_parts_update_backoff_ms]);
        else if (!locks_released || !structure_updated)
            task->scheduleAfter((*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_backoff_ms]);
        else
            task->scheduleAfter((*settings)[MergeTreeSetting::shared_merge_tree_idle_parts_update_seconds] * 1000);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to update the parts from Keeper");
        backoff_ms = nextBackoff(backoff_ms, (*settings)[MergeTreeSetting::shared_merge_tree_initial_parts_update_backoff_ms],
            (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_backoff_ms]);
        task->scheduleAfter(backoff_ms);
    }
}

void SharedMergeTreePartsUpdater::pullVirtualParts(const std::function<void()> & check_interrupted)
{
    /// A complete view or an error (SYSTEM SYNC REPLICA ... PULL).
    const auto policy = getForcedPolicy();
    const auto check_here = makeCheckInterrupted();
    const auto check = [&]
    {
        check_here();
        if (check_interrupted)
            check_interrupted();
    };
    UInt64 backoff = 0;
    for (UInt64 retry = 0;; ++retry)
    {
        check();
        {
            std::lock_guard lock(update_mutex);
            if (updateVirtualParts(/*force_direct=*/ true))
                return;
        }
        if (retry >= policy.max_retries)
            throw Exception(ErrorCodes::UNFINISHED, "Some partitions of table {} kept changing while they were read",
                storage.getStorageID().getNameForLogs());
        /// Without `update_mutex`: the background may read the view meanwhile.
        backoff = nextBackoff(backoff, policy.initial_backoff_ms, policy.max_backoff_ms);
        sleepInterruptibly(backoff, check);
    }
}

bool SharedMergeTreePartsUpdater::pullVirtualPartsDirect()
{
    for (size_t attempt = 0; attempt < MAX_FORCED_ATTEMPTS; ++attempt)
    {
        std::lock_guard lock(update_mutex);
        if (updateVirtualParts(/*force_direct=*/ true))
            return true;
    }
    return false;
}

SharedMergeTreePartsUpdater::SyncPolicy SharedMergeTreePartsUpdater::getForcedPolicy() const
{
    const auto settings = storage.getSettings();
    return {
        .max_retries = MAX_FORCED_ATTEMPTS - 1,
        .initial_backoff_ms = (*settings)[MergeTreeSetting::shared_merge_tree_initial_parts_update_backoff_ms],
        .max_backoff_ms = (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_backoff_ms]};
}

std::function<void()> SharedMergeTreePartsUpdater::makeCheckInterrupted() const
{
    /// As RMT leaves its waits (StorageReplicatedMergeTree::waitForReplicaToProcessLogEntry: shutdown_called, checkTimeLimit).
    /// shutdown_prepared_called: the shutdown sets it before it waits for the restarting thread, which may be here (the
    /// activation). Not partial_shutdown_event: it is set during the whole activation.
    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            process_list_element = query_context->getProcessListElement();
    return [this, process_list_element]
    {
        if (storage.shutdown_called || storage.shutdown_prepared_called)
            throw Exception(ErrorCodes::ABORTED, "Table is shutting down");
        if (process_list_element)
            checkQuery(*process_list_element);
    };
}

void SharedMergeTreePartsUpdater::checkQuery(QueryStatus & query)
{
    if (!query.checkTimeLimit())
        throw Exception(ErrorCodes::ABORTED, "The time of the query is over while it waits for the parts of the table to be updated");
}

bool SharedMergeTreePartsUpdater::isStopping() const
{
    if (storage.shutdown_called || storage.shutdown_prepared_called)
        return true;
    const auto zookeeper = storage.tryGetZooKeeper();
    return !zookeeper || zookeeper->expired();
}

SharedMergeTreePartsUpdater::UpdateResult SharedMergeTreePartsUpdater::tryUpdate(
    const zkutil::ZooKeeperPtr & zookeeper, const std::function<void()> & check_interrupted, bool startup, const std::set<String> * filter)
{
    bool complete = false;
    CatchUpPlan plan;
    {
        std::lock_guard lock(update_mutex);
        /// SYSTEM SYNC REPLICA and the activation read Keeper directly (design 5.10 bypass list).
        complete = updateVirtualParts(/*force_direct=*/ true, zookeeper);
        /// Before another round begins: the plan is of the whole round just read.
        plan = makePlan();
    }
    auto result = catchUpLocally(plan, zookeeper, check_interrupted, startup, filter);
    if (!filter)
        result.complete = result.complete && complete;
    return result;
}

void SharedMergeTreePartsUpdater::updateUntil(const SyncPolicy & policy, const std::function<bool(const UpdateResult &)> & is_done,
    const std::function<void()> & check_interrupted, bool startup, const std::set<String> * filter)
{
    const auto check_here = makeCheckInterrupted();
    UInt64 backoff = 0;
    String earlier_error;
    for (UInt64 retry = 0;; ++retry)
    {
        /// The session of this attempt and of the wait after it. If it is lost, only the restarting thread replaces it, and that
        /// thread may be the one that is here (the activation): nothing to wait for.
        const auto zookeeper = storage.getZooKeeper();
        const auto check_session = [&zookeeper]
        {
            if (zookeeper->expired())
                throw zkutil::KeeperException::fromMessage(Coordination::Error::ZSESSIONEXPIRED,
                    "The session of the table was lost while its parts were updated");
        };
        const auto check = [&]
        {
            check_here();
            if (check_interrupted)
                check_interrupted();
            check_session();
        };

        check();
        const auto result = tryUpdate(zookeeper, check, startup, filter);
        if (is_done(result))
        {
            check_session();
            return;
        }
        if (result.permanent_error)
            std::rethrow_exception(result.permanent_error);
        if (retry >= policy.max_retries)
        {
            /// The reason of this attempt. An error of an earlier one was overcome, it is only mentioned.
            if (result.retryable_error)
                std::rethrow_exception(result.retryable_error);
            throw Exception(ErrorCodes::UNFINISHED, "The parts of table {} are not up to date on this replica after {} retries, "
                "they kept changing while they were updated{}", storage.getStorageID().getNameForLogs(), retry, earlier_error);
        }
        if (result.retryable_error)
            earlier_error = fmt::format(" (an earlier attempt failed: {})",
                getExceptionMessage(result.retryable_error, /*with_stacktrace=*/ false));
        /// For example, a part that a background fetch is loading now.
        backoff = nextBackoff(backoff, policy.initial_backoff_ms, policy.max_backoff_ms);
        sleepInterruptibly(backoff, check);
    }
}

void SharedMergeTreePartsUpdater::updateFromKeeper(bool startup, const std::function<void()> & check_interrupted)
{
    updateUntil(getForcedPolicy(), [](const UpdateResult & result) { return result.complete; }, check_interrupted, startup);
}

void SharedMergeTreePartsUpdater::updateUntilApplied(int64_t view_zxid, const std::map<String, int64_t> & targets)
{
    if (areApplied(view_zxid, targets))
        return;
    std::set<String> filter;
    for (const auto & [partition_id, _] : targets)
        filter.insert(partition_id);
    updateUntil(getForcedPolicy(), [&](const UpdateResult &) { return areApplied(view_zxid, targets); }, /*check_interrupted=*/ {},
        /*startup=*/ false, &filter);
}

bool SharedMergeTreePartsUpdater::areApplied(int64_t view_zxid, const std::map<String, int64_t> & targets) const
{
    /// Between two switches (as makePlan): the view, the local parts and what is applied are of one moment.
    std::lock_guard switch_lock(switch_mutex);
    const auto view = virtual_parts.getStats();
    for (const auto & [partition_id, _] : targets)
        if (!view.partitions.contains(partition_id) && storage.hasActivePartsInPartition(partition_id))
            return false;   /// Gone, but something of it is left here.
    std::lock_guard lock(applied_mutex);
    return isViewApplied(view, applied_partitions, view_zxid, targets);
}

bool SharedMergeTreePartsUpdater::isViewApplied(
    const VirtualParts::Stats & view, const AppliedPartitions & applied_by_id, int64_t view_zxid, const std::map<String, int64_t> & targets)
{
    for (const auto & [partition_id, _] : targets)
    {
        if (view.incomplete.contains(partition_id))
            return false;
        /// Gone only if a listing made after the change did not have it (one that has it leaves it known or incomplete).
        if (!view.partitions.contains(partition_id) && view.listing_zxid < view_zxid)
            return false;
    }

    /// The patch partitions by their original partition: the ones known in the view, the ones applied here, and the ones that were
    /// only listed (a new one whose records are not read yet is nowhere else).
    std::map<String, std::set<String>> patches;
    auto add_patch = [&](const String & partition_id)
    {
        if (isPatchPartitionId(partition_id))
            patches[getOriginalPartitionIdOfPatch(partition_id)].insert(partition_id);
    };
    for (const auto & [partition_id, _] : view.partitions)
        add_patch(partition_id);
    for (const auto & partition_id : view.incomplete)
        add_patch(partition_id);
    for (const auto & [partition_id, _] : applied_by_id)
        add_patch(partition_id);

    for (const auto & [partition_id, target_zxid] : targets)
    {
        const auto known = view.partitions.find(partition_id);
        const bool present = known != view.partitions.end();
        const auto applied = applied_by_id.find(partition_id);
        if (present != (applied != applied_by_id.end()))
            return false;   /// Also a partition that was listed, but whose parts are not loaded yet.
        /// The same instance as in the view: after FORGET and a new partition of the same name, what was applied of the old one says
        /// nothing.
        if (present && (applied->second.stat.czxid != known->second.czxid || applied->second.stat.mzxid < target_zxid))
            return false;

        const auto patch_ids = patches.find(partition_id);
        if (patch_ids == patches.end())
            continue;
        for (const auto & patch_id : patch_ids->second)
        {
            const auto patch = view.partitions.find(patch_id);
            const auto applied_patch = applied_by_id.find(patch_id);
            if (view.incomplete.contains(patch_id) || patch == view.partitions.end() || applied_patch == applied_by_id.end()
                || applied_patch->second.stat.czxid != patch->second.czxid)
                return false;
            const auto & boundary = applied_patch->second.boundary;
            if (present ? (!boundary || boundary->czxid != known->second.czxid || boundary->mzxid < target_zxid) : boundary.has_value())
                return false;   /// Not switched since its original partition changed.
        }
    }
    return true;
}

bool SharedMergeTreePartsUpdater::updateVirtualParts(bool force_direct, zkutil::ZooKeeperPtr zookeeper)
{
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdates);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::SharedMergeTreeVirtualPartsUpdateMicroseconds);
    const UInt64 round = ++rounds_started;
    /// The view of this round is published only for the leadership the round began with: one elected meanwhile needs a whole round of
    /// its own (its watches, its reads) before it answers.
    const auto leader_generation = storage.parts_update_leader.getGeneration();
    const int64_t leader_replica_generation = storage.replica_generation.load();
    const bool is_leader = leader_generation.valid();
    const auto settings_for_leader = storage.getSettings();
    const bool read_from_leader = !force_direct && !is_leader
        && (*settings_for_leader)[MergeTreeSetting::shared_merge_tree_read_virtual_parts_from_leader];

    if (!zookeeper)
        zookeeper = storage.getZooKeeper();
    if (read_from_leader)
    {
        /// Non-leaders watch only `virtual_parts` and `parts` (design 5.4 item 5): the trigger reads the table-level lower
        /// bound (the mzxid of `virtual_parts`) and asks the current leader for the view of a round covering it.
        Coordination::Stat notification_stat;
        zookeeper->getWatch(fs::path(storage.zookeeper_path) / "virtual_parts", &notification_stat, task->getWatchCallback());
        zookeeper->getChildrenWatch(fs::path(storage.zookeeper_path) / "parts", nullptr, task->getWatchCallback());

        try
        {
            if (auto leader = storage.parts_update_leader.findLeader(zookeeper))
            {
                auto replicas = storage.replica_set.get(zookeeper);
                const SharedMergeTreeReplicaSet::Replica * leader_replica = nullptr;
                for (const auto & replica : replicas->replicas)
                    if (replica.name == leader->replica)
                    {
                        leader_replica = &replica;
                        break;
                    }
                const String leader_replica_path = fs::path(storage.zookeeper_path) / "replicas" / leader->replica;
                if (leader_replica && leader_replica->active && leader_replica->has_host
                    && SharedMergeTreePartsUpdateLeader::verifyActiveGeneration(zookeeper, leader_replica_path, leader->replica_generation))
                {
                    ProfileEventTimeIncrement<Microseconds> peer_elapsed(
                        ProfileEvents::SharedMergeTreeVirtualPartsUpdatesFromPeerMicroseconds);
                    auto response = SharedMergeTreePartsUpdateLeaderEndpoint::ask(
                        storage,
                        leader_replica_path,
                        ReplicatedMergeTreeAddress(leader_replica->host),
                        storage.replica_name,
                        notification_stat.mzxid);
                    const SharedMergeTreePartsUpdateLeader::Generation response_generation{
                        response.leader_generation_czxid, response.leader_generation_version};
                    /// Only the leader that is still the elected generation and whose replica is_active generation matches
                    /// (checked again after the reply: a reconnect between the election read and the HTTP reply makes the
                    /// snapshot of the old generation unacceptable) may update this replica.
                    const bool current_generation = response.ok
                        && response_generation == leader->generation
                        && response.replica_generation == leader->replica_generation
                        && SharedMergeTreePartsUpdateLeader::verifyGeneration(zookeeper, leader->path, leader->generation)
                        && SharedMergeTreePartsUpdateLeader::verifyActiveGeneration(zookeeper, leader_replica_path, leader->replica_generation);
                    bool applied = false;
                    if (current_generation && response.complete
                        && response.view_zxid >= static_cast<int64_t>(notification_stat.mzxid)
                        && response.view_zxid >= static_cast<int64_t>(complete_view_zxid.load()))
                    {
                        VirtualParts::Partitions new_partitions;
                        Strings listed;
                        listed.reserve(response.partitions.size());
                        for (auto & partition : response.partitions)
                        {
                            VirtualParts::Partition state;
                            state.stat = partition.stat;
                            for (auto & [name, record] : partition.records)
                                state.records.emplace(std::move(name), VirtualParts::Record{std::move(record.first), std::move(record.second)});
                            listed.push_back(partition.partition_id);
                            new_partitions.emplace(std::move(partition.partition_id), std::move(state));
                        }
                        /// Absent partitions from the local view: only delete with a same-snapshot proof - the leader view
                        /// covers the partition creation (view_zxid >= partition czxid) and a light exists(parts/<p>)
                        /// returns ZNONODE; otherwise fall back to a direct Keeper read.
                        auto local_snapshot = virtual_parts.get();
                        Strings absent_candidates;
                        bool unproven_absent = false;
                        for (const auto & [partition_id, partition] : local_snapshot.partitions)
                        {
                            if (new_partitions.contains(partition_id))
                                continue;
                            if (response.view_zxid < partition.stat.czxid)
                            {
                                unproven_absent = true;
                                break;
                            }
                            absent_candidates.push_back(partition_id);
                        }
                        if (!unproven_absent)
                        {
                            Strings confirmed_absent;
                            bool missing_existing = false;
                            Strings paths;
                            for (const auto & partition_id : absent_candidates)
                                paths.push_back(fs::path(storage.zookeeper_path) / "parts" / partition_id);
                            auto stats = existsInBatches(zookeeper, paths);
                            for (size_t i = 0; i < paths.size(); ++i)
                            {
                                if (stats[i].error == Coordination::Error::ZNONODE)
                                    confirmed_absent.push_back(absent_candidates[i]);
                                else if (stats[i].error == Coordination::Error::ZOK)
                                    missing_existing = true;
                                else
                                    throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
                            }
                            if (!missing_existing
                                && virtual_parts.applyLeaderSnapshot(new_partitions, confirmed_absent, round,
                                    response.view_zxid, response.alter_partition_version))
                            {
                                int64_t known = complete_view_zxid.load();
                                while (known < response.view_zxid && !complete_view_zxid.compare_exchange_weak(known, response.view_zxid))
                                    ;
                                ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesFromPeer);
                                storage.reduce_blocking_parts_task.trigger();
                                applied = true;
                            }
                        }
                    }
                    if (applied)
                        return true;
                    /// Incomplete / behind / stale / unproven answer: never switch to it, fall through to a direct Keeper read.
                    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesPeerNotFound);
                }
                else
                    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesPeerNotFound);
            }
            else
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesPeerNotFound);
        }
        catch (...)
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesPeerNotFound);
            tryLogCurrentException(log, "Cannot read the virtual parts from the leader, falling back to Keeper");
        }
        /// No leader, a failed / incomplete / stale / unproven answer: read Keeper directly.
    }

    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesFromZooKeeper);
    if (is_leader)
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesByLeader);
    ProfileEventTimeIncrement<Microseconds> elapsed_zk(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesFromZooKeeperMicroseconds);
    const fs::path table_path = storage.zookeeper_path;
    const auto settings = storage.getSettings();
    const size_t discovery_batch = std::max<UInt64>(1, (*settings)[MergeTreeSetting::shared_merge_tree_virtual_parts_discovery_batch]);

    /// The partition-command version is read before the parts are listed (design 5.9): it travels with the snapshot (agy M8),
    /// so the switch of an old snapshot can never stamp a newer version.
    Int32 alter_version_before = 0;
    {
        Coordination::Stat alter_stat;
        zookeeper->get(table_path / "alter_partition_version", &alter_stat);
        alter_version_before = alter_stat.version;
    }

    /// The watches are set before the reads, so that a change made during the round triggers the next one.
    Coordination::Stat notification_stat;
    zookeeper->getWatch(table_path / "virtual_parts", &notification_stat, task->getWatchCallback());
    Strings partitions = zookeeper->getChildrenWatch(table_path / "parts", nullptr, task->getWatchCallback());
    Strings absent = virtual_parts.applyListing(partitions, round, notification_stat.mzxid);

    bool complete = true;
    /// The patch partitions that are gone. They stay incomplete (applyListing), so nothing of their groups is switched, until their
    /// original partitions are confirmed below; also over the rounds, if this one ends with an exception.
    Strings absent_patch_partitions;
    /// Known partitions not in the listing: forgotten only if their node is not there now (a removal does not change the
    /// pzxid of `parts` in Keeper, so the listing alone cannot be ordered against a newer instance of the partition).
    {
        Strings paths;
        for (const auto & partition_id : absent)
            paths.push_back(table_path / "parts" / partition_id);
        auto stats = existsInBatches(zookeeper, paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (stats[i].error == Coordination::Error::ZNONODE)
            {
                if (isPatchPartitionId(absent[i]))
                {
                    absent_patch_partitions.push_back(absent[i]);
                    continue;
                }
                /// Its drop ranges go with it: the patches they covered are not known to be gone until their partitions are looked at.
                for (const auto & partition_id : partitions)
                    if (isPatchPartitionId(partition_id) && getOriginalPartitionIdOfPatch(partition_id) == absent[i])
                        virtual_parts.setIncomplete(partition_id, true);
                virtual_parts.removeConfirmedAbsent(absent[i]);
            }
            else if (stats[i].error == Coordination::Error::ZOK)
                complete = false;   /// Created again after the listing: the next listing reads it.
            else
                throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
        }
    }
    if (!absent_patch_partitions.empty())
    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_virtual_parts_update_pause_after_absent_check);
        fiu_do_on(FailPoints::smt_virtual_parts_update_fail_after_absent_check,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the absent partitions were checked");
        });
    }

    Strings changed;
    size_t from_cache = 0;
    if (is_leader)
    {
        /// A leader watches the data of every partition (design 5.10): set the data watch together with the stat check.
        /// All sent at once, as the replica set does: one round trip, not one per partition.
        std::vector<std::future<Coordination::ExistsResponse>> futures;
        futures.reserve(partitions.size());
        for (const auto & partition_id : partitions)
            futures.push_back(zookeeper->asyncTryExistsNoThrow(table_path / "parts" / partition_id, task->getWatchCallback()));
        for (size_t i = 0; i < partitions.size(); ++i)
        {
            const auto & partition_id = partitions[i];
            const auto response = futures[i].get();
            if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(response.error, table_path / "parts" / partition_id);
            const auto & stat = response.stat;
            if (response.error == Coordination::Error::ZNONODE)
            {
                /// Removed after the listing: the next listing decides.
                virtual_parts.setIncomplete(partition_id, true);
                complete = false;
                continue;
            }
            if (virtual_parts.isUpToDate(partition_id, stat))
            {
                virtual_parts.markVerified(partition_id, round);
                ++from_cache;
                continue;
            }
            changed.push_back(partition_id);
        }
    }
    else
    {
        Strings paths;
        for (const auto & partition_id : partitions)
            paths.push_back(table_path / "parts" / partition_id);
        auto stats = existsInBatches(zookeeper, paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            const auto & partition_id = partitions[i];
            if (stats[i].error == Coordination::Error::ZNONODE)
            {
                /// Removed after the listing: the next listing decides.
                virtual_parts.setIncomplete(partition_id, true);
                complete = false;
                continue;
            }
            if (stats[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
            if (virtual_parts.isUpToDate(partition_id, stats[i].stat))
            {
                virtual_parts.markVerified(partition_id, round);
                ++from_cache;
                continue;
            }
            changed.push_back(partition_id);
        }
    }

    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitionsFromCache, from_cache);
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitions, changed.size());
    if (changed.empty() && complete)
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesFromZooKeeperFullyCached);

    /// The patches covered by a drop range of their original partition are removed before the range. So the patch partitions of a
    /// changed partition are read after it: no range any more means no covered patches in what is read then. Until that they are
    /// incomplete, no plan combines the new state of the one with the old state of the other.
    {
        const std::set<String> changed_set(changed.begin(), changed.end());
        for (const auto & partition_id : partitions)
            if (isPatchPartitionId(partition_id) && !changed_set.contains(partition_id)
                && changed_set.contains(getOriginalPartitionIdOfPatch(partition_id)))
            {
                virtual_parts.setIncomplete(partition_id, true);
                changed.push_back(partition_id);
            }
    }
    const size_t regular_count
        = std::ranges::stable_partition(changed, [](const String & partition_id) { return !isPatchPartitionId(partition_id); }).begin()
        - changed.begin();
    for (size_t i = regular_count; i < changed.size(); ++i)
        virtual_parts.setIncomplete(changed[i], true);

    /// `shared_merge_tree_virtual_parts_discovery_batch` partitions at a time. The listing and the final stat check of a batch
    /// are multi-reads of the same paths, so the batch is also bounded by what one request can hold (multiReadBatch, the same
    /// cap as the record reads); the original partitions always come before their patch partitions.
    Strings partition_paths;
    partition_paths.reserve(changed.size());
    for (const auto & partition_id : changed)
        partition_paths.push_back(table_path / "parts" / partition_id);
    const size_t batch_cap = std::min<size_t>(discovery_batch, multiReadBatch(*zookeeper, partition_paths));
    auto has_drop_range = [&](const VirtualParts::Partition & partition)
    {
        return std::ranges::any_of(partition.records, [&](const auto & entry)
        {
            auto info = MergeTreePartInfo::tryParsePartName(entry.first, storage.format_version);
            return info && info->isFakeDropRangePart();
        });
    };
    auto apply_partition = [&](const String & partition_id, VirtualParts::Partition && partition)
    {
        /// A drop range that appeared in a changed partition is reduced as soon as possible (design 5.6); only a partition
        /// that actually changed this round triggers the task, so an idle replica does not ping Keeper.
        const bool reduce = has_drop_range(partition);
        partition.verified_round = round;
        if (!virtual_parts.apply(partition_id, std::move(partition)))
        {
            /// An older state than the known one: the known one stays, and so does the incomplete mark if it has one.
            LOG_DEBUG(log, "Dropped an older state of partition {}", partition_id);
            complete = false;   /// The known one was not checked in this round.
        }
        if (reduce)
            storage.reduce_blocking_parts_task.trigger();
    };
    /// Invariant of the view: a complete original partition is never older than its complete patch partitions. A patch leaves Keeper
    /// only after the last base part that needs it was replaced (OutdatedPartsQuorumThread::cleanupUnusedPatches). So "the patch is
    /// gone" read after "the old base part is there" would make a view with the old base part and without its patch: an update that was
    /// visible would disappear. The opposite order is harmless: a patch that is materialized already is not applied again.
    /// Called when the patches are read, but not in the view yet. Returns the original partitions that could not be confirmed.
    auto confirm_original_partitions = [&](const std::set<String> & original_ids)
    {
        std::set<String> unconfirmed;
        const Strings ids(original_ids.begin(), original_ids.end());
        Strings paths;
        for (const auto & partition_id : ids)
            paths.push_back(table_path / "parts" / partition_id);
        const auto stats = existsInBatches(zookeeper, paths);
        Strings changed_ids;
        Strings changed_paths;
        for (size_t i = 0; i < ids.size(); ++i)
        {
            if (stats[i].error != Coordination::Error::ZOK && stats[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
            const bool exists = stats[i].error == Coordination::Error::ZOK;
            const bool known = virtual_parts.getPartitionStat(ids[i]).has_value();
            if (exists != known)
            {
                /// Created or removed after the listing: the next listing decides.
                if (known)
                    virtual_parts.setIncomplete(ids[i], true);
                unconfirmed.insert(ids[i]);
            }
            else if (exists && !virtual_parts.isUpToDate(ids[i], stats[i].stat))
            {
                changed_ids.push_back(ids[i]);
                changed_paths.push_back(paths[i]);
            }
        }
        if (changed_ids.empty())
            return unconfirmed;

        auto read = readPartitions(zookeeper, changed_paths);
        for (size_t i = 0; i < changed_ids.size(); ++i)
        {
            const auto & partition_id = changed_ids[i];
            if (!read[i])
            {
                virtual_parts.setIncomplete(partition_id, true);
                unconfirmed.insert(partition_id);
                continue;
            }
            /// A drop range that is gone took the patches under it away before it went: what was read of the patches before is too old.
            const auto known = virtual_parts.get(partition_id);
            if (known && has_drop_range(*known) && !has_drop_range(*read[i]))
            {
                for (const auto & patch_partition_id : partitions)
                    if (isPatchPartitionId(patch_partition_id) && getOriginalPartitionIdOfPatch(patch_partition_id) == partition_id)
                        virtual_parts.setIncomplete(patch_partition_id, true);
                unconfirmed.insert(partition_id);
                complete = false;
            }
            apply_partition(partition_id, std::move(*read[i]));
        }
        return unconfirmed;
    };
    for (size_t begin = 0; begin < changed.size();)
    {
        const size_t boundary = begin < regular_count ? regular_count : changed.size();
        const size_t end = begin + std::min(batch_cap, boundary - begin);
        auto read = readPartitions(zookeeper, Strings(partition_paths.begin() + begin, partition_paths.begin() + end));
        if (begin >= regular_count)
        {
            std::set<String> original_ids;
            for (size_t i = begin; i < end; ++i)
                original_ids.insert(getOriginalPartitionIdOfPatch(changed[i]));
            const auto unconfirmed = confirm_original_partitions(original_ids);
            for (size_t i = begin; i < end; ++i)
                if (unconfirmed.contains(getOriginalPartitionIdOfPatch(changed[i])))
                    read[i - begin].reset();
        }
        for (size_t i = begin; i < end; ++i)
        {
            auto & partition = read[i - begin];
            if (!partition)
            {
                /// Changed while it was read, or removed: no decision on it until it is read consistently.
                virtual_parts.setIncomplete(changed[i], true);
                complete = false;
                continue;
            }
            apply_partition(changed[i], std::move(*partition));
        }
        begin = end;
    }

    /// The same invariant for a patch partition that is gone as a whole (ReduceBlockingPartsTask removes the empty ones): it leaves the
    /// view only when its original partition is known not older than the check that did not find it.
    if (!absent_patch_partitions.empty())
    {
        std::set<String> original_ids;
        for (const auto & partition_id : absent_patch_partitions)
            original_ids.insert(getOriginalPartitionIdOfPatch(partition_id));
        const auto unconfirmed = confirm_original_partitions(original_ids);
        for (const auto & partition_id : absent_patch_partitions)
        {
            if (unconfirmed.contains(getOriginalPartitionIdOfPatch(partition_id)))
                complete = false;   /// Still incomplete, the next round decides.
            else
                virtual_parts.removeConfirmedAbsent(partition_id);
        }
    }

    if (complete)
    {
        /// The partition-command version is stamped only on a complete view, after every absent and changed partition was
        /// applied (agy M2): a concurrent catchUpLocally must never read a snapshot with the new version and old parts.
        virtual_parts.setAlterPartitionVersion(alter_version_before);
        int64_t known = complete_view_zxid.load();
        while (known < notification_stat.mzxid && !complete_view_zxid.compare_exchange_weak(known, notification_stat.mzxid))
            ;
    }
    if (is_leader)
    {
        auto snapshot = virtual_parts.get();
        /// The table-level lower bound is the mzxid of `virtual_parts` read BEFORE the partitions (O4-5), never a newer one.
        storage.parts_update_leader.onLeaderViewUpdated(leader_generation, leader_replica_generation,
            round, notification_stat.mzxid, alter_version_before,
            snapshot.listing_round, snapshot.partitions, snapshot.incomplete, complete && snapshot.incomplete.empty());
    }
    return complete;
}

bool SharedMergeTreePartsUpdater::waitForAppliedViewZxid(int64_t target_view_zxid, UInt64 timeout_ms) const
{
    std::unique_lock lock(applied_mutex);
    return applied_view_cv.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]{ return applied_view_zxid >= target_view_zxid; });
}

std::span<const SharedMergeTreePartsUpdater::CatchUpPlan::Partition> SharedMergeTreePartsUpdater::CatchUpPlan::getGroup(size_t begin) const
{
    size_t end = begin;
    while (end < partitions.size() && partitions[end].getGroupId() == partitions[begin].getGroupId())
        ++end;
    return std::span(partitions).subspan(begin, end - begin);
}

void SharedMergeTreePartsUpdater::noteApplied(const CatchUpPlan::Partition & partition)
{
    std::lock_guard lock(applied_mutex);
    if (!partition.state)
    {
        applied_partitions.erase(partition.partition_id);
        return;
    }
    auto & applied = applied_partitions[partition.partition_id];
    applied.stat = partition.state->stat;
    applied.boundary = partition.boundary_state ? std::optional(partition.boundary_state->stat) : std::nullopt;
}

SharedMergeTreePartsUpdater::AppliedState SharedMergeTreePartsUpdater::getAppliedState(const String & partition_id) const
{
    AppliedState res;
    {
        auto snapshot = virtual_parts.get();
        res.incomplete = snapshot.incomplete.contains(partition_id) || snapshot.listing_round == 0;
        if (auto it = snapshot.partitions.find(partition_id); it != snapshot.partitions.end())
            for (const auto & [name, _] : it->second.records)
                res.records_in_view.insert(name);
    }
    std::lock_guard lock(applied_mutex);
    if (auto it = applied_partitions.find(partition_id); it != applied_partitions.end())
        res.partition = it->second.stat;
    res.view_zxid = applied_view_zxid;
    return res;
}

bool SharedMergeTreePartsUpdater::isFetching(const String & part_name) const
{
    /// Loading, or loaded and waiting for the switch of its partition: in use here.
    std::lock_guard lock(fetches_mutex);
    return fetches.contains(part_name);
}

bool SharedMergeTreePartsUpdater::isLocalCommitProtected(const LocalCommit & commit, const VirtualParts::Snapshot & snapshot)
{
    auto it = snapshot.partitions.find(commit.partition_id);
    if (it == snapshot.partitions.end())
        /// The partition is not known: protected until a listing made after the commit shows it is gone.
        return snapshot.listing_round <= commit.round;
    const auto & known = it->second;
    if (known.stat.czxid > commit.partition_czxid)
        return false;   /// A newer instance of the partition: the commit was into an older one.
    if (known.stat.czxid < commit.partition_czxid)
        return true;    /// The known state is older than the instance of the commit.
    return known.verified_round <= commit.round;
}

SharedMergeTreePartsUpdater::CatchUpPlan SharedMergeTreePartsUpdater::makePlan() const
{
    /// The view and the local parts are taken together: a part installed in between (installPart) would be in neither.
    std::lock_guard switch_lock(switch_mutex);
    CatchUpPlan plan;
    {
        std::lock_guard lock(plan_mutex);
        plan.snapshot = virtual_parts.get();
        plan.id = ++last_plan_id;
    }
    const auto format_version = storage.format_version;
    const auto & all_partitions = plan.snapshot.partitions;

    /// The local active parts by partition.
    std::map<String, MergeTreeData::DataPartsVector> local_by_partition;
    for (const auto & part : storage.getDataPartsVectorForInternalUsage({MergeTreeDataPartState::Active}, {MergeTreeData::DataPartKind::Regular, MergeTreeData::DataPartKind::Patch}))
        local_by_partition[part->info.getPartitionId()].push_back(part);

    /// The partitions by their group: an original partition, then its patch partitions.
    auto get_group_id = [](const String & partition_id)
    {
        return isPatchPartitionId(partition_id) ? getOriginalPartitionIdOfPatch(partition_id) : partition_id;
    };
    std::set<std::tuple<String, bool, String>> partition_ids;
    auto add_partition = [&](const String & partition_id)
    {
        partition_ids.emplace(get_group_id(partition_id), isPatchPartitionId(partition_id), partition_id);
    };
    for (const auto & [partition_id, _] : all_partitions)
        add_partition(partition_id);
    for (const auto & [partition_id, _] : local_by_partition)
        add_partition(partition_id);
    {
        /// A partition that is gone and has no parts here either: only the note that it was applied is left to remove.
        std::lock_guard lock(applied_mutex);
        for (const auto & [partition_id, _] : applied_partitions)
            add_partition(partition_id);
    }

    /// The groups with a partition that is not decided now: nothing of them is switched (see switchPartitions).
    std::set<String> undecided_groups;
    for (const auto & partition_id : plan.snapshot.incomplete)
        undecided_groups.insert(get_group_id(partition_id));

    for (const auto & [group_id, _, partition_id] : partition_ids)
    {
        /// A partition not read consistently in its latest round, or never listed yet: no decision on its group.
        if (undecided_groups.contains(group_id) || plan.snapshot.listing_round == 0)
        {
            plan.complete = false;
            continue;
        }

        CatchUpPlan::Partition entry;
        entry.partition_id = partition_id;
        auto it = all_partitions.find(partition_id);
        if (it != all_partitions.end())
            entry.state = it->second;

        /// The drop ranges (blocking parts) that cover the records of this partition until the range is reduced. A patch
        /// partition has no drop range of its own: its visible boundary is the original partition's (design 5.9, agy M5).
        std::vector<MergeTreePartInfo> drop_ranges;
        const String boundary_partition_id = isPatchPartitionId(partition_id) ? getOriginalPartitionIdOfPatch(partition_id) : partition_id;
        const VirtualParts::Partition * boundary_state = nullptr;
        if (boundary_partition_id == partition_id)
            boundary_state = entry.state ? &*entry.state : nullptr;
        else if (auto bit = all_partitions.find(boundary_partition_id); bit != all_partitions.end())
            boundary_state = &bit->second;
        if (boundary_state)
        {
            for (const auto & [name, record] : boundary_state->records)
            {
                if (MergeMutateIntention::isIntention(name))
                    continue;
                auto info = MergeTreePartInfo::tryParsePartName(name, format_version);
                if (info && info->isFakeDropRangePart())
                    drop_ranges.push_back(*info);
            }
        }

        if (boundary_partition_id != partition_id)
        {
            entry.boundary_partition_id = boundary_partition_id;
            if (boundary_state)
                entry.boundary_state.emplace().stat = boundary_state->stat;
        }

        /// A patch part is covered by the original partition's drop range when its data version is inside it (its block
        /// range lives in the patch partition, a different namespace), design 5.9.
        auto covered_by_drop_range = [&](const MergeTreePartInfo & info)
        {
            return std::ranges::any_of(drop_ranges, [&](const auto & range)
            {
                return info.isPatch() ? info.getDataVersion() <= range.max_block : range.contains(info);
            });
        };

        /// The active parts of the partition in Keeper (intentions, drop ranges and the records they cover have other names).
        std::map<String, const VirtualParts::Record *> wanted;
        if (entry.state)
        {
            for (const auto & [name, record] : entry.state->records)
            {
                /// "intention-<part>" also parses as a part name (of partition "intention-...").
                if (MergeMutateIntention::isIntention(name))
                    continue;
                auto info = MergeTreePartInfo::tryParsePartName(name, format_version);
                if (info && !info->isFakeDropRangePart() && !covered_by_drop_range(*info))
                    wanted[name] = &record;
            }
        }

        /// The instance of the partition the local parts were taken from. If it was removed and created again meanwhile (this
        /// replica was away), its block numbers started again, so a part of the same name is another part: the names prove
        /// nothing, the local parts of another (or an unknown) instance go and the current ones are loaded.
        int64_t applied_czxid = 0;
        {
            std::lock_guard lock(applied_mutex);
            if (auto applied = applied_partitions.find(partition_id); applied != applied_partitions.end())
                applied_czxid = applied->second.stat.czxid;
        }
        std::set<MergeTreeData::DataPartPtr> stale_parts;

        /// Not in Keeper any more: unless the part was committed here after this state of its partition was read. A drop range
        /// of the view wins over the protection of a local commit: the part is covered and leaves the active set.
        {
            std::lock_guard lock(local_commits_mutex);
            for (const auto & part : local_by_partition[partition_id])
            {
                auto commit = local_commits.find(part->name);
                const int64_t part_czxid = commit != local_commits.end() ? commit->second.partition_czxid : applied_czxid;
                if (entry.state && part_czxid != entry.state->stat.czxid
                    && !(commit != local_commits.end() && isLocalCommitProtected(commit->second, plan.snapshot)))
                {
                    stale_parts.insert(part);
                    entry.to_replace.push_back(part);
                    continue;
                }
                if (wanted.contains(part->name))
                    continue;
                const bool covered_by_range = covered_by_drop_range(part->info);
                /// The range wins only within the same (or a newer) instance of the partition: a commit into a newer instance
                /// than the state read here is not covered by a range of the older one.
                const bool range_of_its_instance = covered_by_range
                    && (commit == local_commits.end() || (entry.state && commit->second.partition_czxid <= entry.state->stat.czxid));
                if (!range_of_its_instance && commit != local_commits.end() && isLocalCommitProtected(commit->second, plan.snapshot))
                    continue;
                entry.to_remove.push_back(part);
                if (covered_by_range)
                    ++entry.blocking_parts_removed;
            }
        }

        bool being_committed = false;
        for (const auto & [name, record] : wanted)
        {
            if (auto part = storage.getActiveContainingPart(MergeTreePartInfo::fromPartName(name, format_version)); part && !stale_parts.contains(part))
                continue;
            if (storage.getPartIfExists(name, {MergeTreeDataPartState::PreActive}))
            {
                /// Being committed by an insert of this replica: not loaded, but not readable yet either.
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeFetchDeduplicated);
                being_committed = true;
                continue;
            }
            entry.to_load.push_back({name, record->value, record->stat.czxid});
        }
        if (being_committed)
        {
            /// The insert finishes it (or gives it up) in a moment, the next round decides.
            plan.complete = false;
            undecided_groups.insert(group_id);
            continue;
        }
        plan.partitions.push_back(std::move(entry));
    }
    /// Also the partitions of a group that were planned before another one of the group turned out to be undecided.
    std::erase_if(plan.partitions, [&](const auto & partition) { return undecided_groups.contains(partition.getGroupId()); });
    return plan;
}

SharedMergeTreePartsUpdater::SwitchResult SharedMergeTreePartsUpdater::switchPartitions(
    std::span<const CatchUpPlan::Partition> group, MergeTreeData::MutableDataPartsVector & to_add)
{
    /// One switch at a time (the background and a synchronous update may try the same partitions): the check and the switch
    /// together.
    std::lock_guard lock(switch_mutex);
    /// The switch of the group, at once (design 5.4, second stage, item 5), only if the known state of every partition in it is
    /// still exactly the one this switch was computed from: an old load never brings back a part (item 7).
    /// So is the original partition of a patch partition: its drop ranges decide which patches are visible. Also if there is nothing
    /// to switch: an old plan must not mark the partitions as applied.
    for (const auto & partition : group)
    {
        if (!virtual_parts.isSame(partition.partition_id, partition.state ? &*partition.state : nullptr)
            || (!partition.boundary_partition_id.empty()
                && !virtual_parts.isSame(partition.boundary_partition_id, partition.boundary_state ? &*partition.boundary_state : nullptr)))
        {
            LOG_DEBUG(log, "Partition {} changed during the load, the switch of partition {} and its patches is postponed",
                partition.partition_id, partition.getGroupId());
            return SwitchResult::Postponed;
        }
    }

    MergeTreeData::DataPartsVector to_remove;
    MergeTreeData::DataPartsVector to_replace;
    size_t blocking_parts_removed = 0;
    for (const auto & partition : group)
    {
        to_remove.insert(to_remove.end(), partition.to_remove.begin(), partition.to_remove.end());
        to_replace.insert(to_replace.end(), partition.to_replace.begin(), partition.to_replace.end());
        blocking_parts_removed += partition.blocking_parts_removed;
    }
    auto note_group_applied = [&]
    {
        for (const auto & partition : group)
            noteApplied(partition);
    };
    if (to_add.empty() && to_remove.empty() && to_replace.empty())
    {
        note_group_applied();
        return SwitchResult::NothingToDo;
    }
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeHandleOutdatedParts, to_remove.size());
    {
        /// "How many blocking parts to handle in scheduleDataProcessingJob": the parts a drop range covers, moved out here
        /// (the time is the switch that moves them).
        std::optional<ProfileEventTimeIncrement<Microseconds>> blocking_elapsed;
        if (blocking_parts_removed)
        {
            blocking_elapsed.emplace(ProfileEvents::SharedMergeTreeHandleBlockingPartsMicroseconds);
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeHandleBlockingParts, blocking_parts_removed);
        }
        storage.switchSharedParts(to_add, to_remove, &to_replace);
        if (!to_replace.empty())
        {
            std::lock_guard commits_lock(local_commits_mutex);
            for (const auto & part : to_replace)
                local_commits.erase(part->name);
        }
    }
    note_group_applied();
    return SwitchResult::Switched;
}

bool SharedMergeTreePartsUpdater::finishCatchUp(const CatchUpPlan & plan, bool complete)
{
    /// Every partition of this view is applied here: the whole view, up to its zxid (design 6.2, unknown names).
    /// The listing of a round is known before its partitions are read, so a plan made in between has the number of the new round and
    /// partitions of the old one: only a view whose partitions were all checked in this round or later is applied up to it.
    const bool all_verified = std::ranges::all_of(plan.snapshot.partitions, [&](const auto & partition)
    {
        return partition.second.verified_round >= plan.snapshot.listing_round;
    });
    const bool applied = complete && all_verified && plan.snapshot.incomplete.empty() && plan.snapshot.listing_round != 0;
    if (applied)
    {
        storage.finishRestoring(plan.snapshot.listing_round);
        std::lock_guard lock(applied_mutex);
        applied_view_zxid = std::max(applied_view_zxid, plan.snapshot.listing_zxid);
        /// The whole view of the round is switched: the partition commands up to the version read before the listing are
        /// applied here (design 5.9). The version is the one of this very snapshot (agy M8).
        Int32 known = storage.applied_alter_partition_version.load();
        while (known < plan.snapshot.alter_partition_version
            && !storage.applied_alter_partition_version.compare_exchange_weak(known, plan.snapshot.alter_partition_version))
            ;
    }
    applied_view_cv.notify_all();

    /// Outdated parts are kept in memory for `old_parts_lifetime` (design 5.4, 02995); then only this replica forgets them.
    {
        ProfileEventTimeIncrement<Microseconds> outdated_elapsed(ProfileEvents::SharedMergeTreeHandleOutdatedPartsMicroseconds);
        storage.forgetOldOutdatedParts();
    }

    /// Loaded parts (merged away before their partition switched, for example) and failures of the parts that this plan does not
    /// want any more. What it wants is what it was made with, not what was tried: an update stops at the first part it cannot load,
    /// and a part can be loading for somebody else. Only those no plan as new as this one wanted: a newer plan (another record
    /// instance, for example) keeps its own. No decision on a partition the plan left out (its group is not read consistently, or an
    /// insert is being committed into it).
    {
        std::lock_guard lock(fetches_mutex);
        if (!fetches.empty() || !load_failures.empty())
        {
            std::map<std::string_view, int64_t> wanted;
            std::set<std::string_view> decided_partitions;
            for (const auto & partition : plan.partitions)
            {
                decided_partitions.insert(partition.partition_id);
                for (const auto & part : partition.to_load)
                    wanted.emplace(part.name, part.record_czxid);
            }
            auto is_dropped = [&](const String & name, const auto & entry)
            {
                if (entry.plan_id >= plan.id)
                    return false;
                if (auto it = wanted.find(name); it != wanted.end())
                    return entry.record_czxid < it->second;
                const auto info = MergeTreePartInfo::tryParsePartName(name, storage.format_version);
                if (!info)
                    return true;
                const String & partition_id = info->getPartitionId();
                const bool partition_is_gone = plan.snapshot.listing_round != 0 && !plan.snapshot.partitions.contains(partition_id)
                    && !plan.snapshot.incomplete.contains(partition_id);
                return partition_is_gone || decided_partitions.contains(partition_id);
            };
            std::erase_if(fetches, [&](const auto & entry) { return !entry.second.loading && is_dropped(entry.first, entry.second); });
            /// What is kept is marked with this plan: an older one that ends later does not drop it.
            for (auto it = load_failures.begin(); it != load_failures.end();)
            {
                if (is_dropped(it->first, it->second))
                {
                    it = load_failures.erase(it);
                    continue;
                }
                it->second.plan_id = std::max(it->second.plan_id, plan.id);
                ++it;
            }
        }
    }

    /// Protections that the known states made unnecessary (also of partitions that are gone).
    std::lock_guard lock(local_commits_mutex);
    std::erase_if(local_commits, [&](const auto & commit) { return !isLocalCommitProtected(commit.second, plan.snapshot); });
    return applied;
}

/// The registration of a load in `fetches`: whoever holds it loads the part. When it goes away without a result (the task was
/// cancelled and destroyed by the executor), the entry is removed and the waiters are woken up; a load that failed is noted by fail().
struct SharedMergeTreePartsUpdater::FetchGuard
{
    SharedMergeTreePartsUpdater & updater;
    String name;
    int64_t record_czxid = 0;

    FetchGuard(SharedMergeTreePartsUpdater & updater_, String name_, int64_t record_czxid_)
        : updater(updater_), name(std::move(name_)), record_czxid(record_czxid_) {}

    /// The part is loaded: visible in `fetches` as loaded before the guard goes (no window in which it is neither).
    void finish(MergeTreeData::MutableDataPartPtr part)
    {
        std::lock_guard lock(updater.fetches_mutex);
        if (auto it = updater.fetches.find(name); it != updater.fetches.end() && it->second.record_czxid == record_czxid)
        {
            it->second.part = std::move(part);
            it->second.loading = false;
        }
        if (auto it = updater.load_failures.find(name); it != updater.load_failures.end() && it->second.record_czxid == record_czxid)
            updater.load_failures.erase(it);
        done = true;
        updater.fetch_finished.notify_all();
    }

    /// The load failed. Under one lock the registration is removed, the failure noted and the waiters woken, so nobody sees the
    /// part without either. Nothing if the registration is not this one any more: then the failure is not news.
    /// `error` is the exception of the failed load: it decides the category of the failure (design phase 2 block 4). It is not
    /// read from the disk and its size is not computed here.
    std::optional<LoadFailure> fail(const SyncPolicy & policy, std::exception_ptr error)
    {
        std::lock_guard lock(updater.fetches_mutex);
        done = true;
        auto it = updater.fetches.find(name);
        if (it == updater.fetches.end() || !it->second.loading || it->second.record_czxid != record_czxid)
            return {};
        const UInt64 plan_id = it->second.plan_id;
        updater.fetches.erase(it);
        updater.fetch_finished.notify_all();

        auto & failure = updater.load_failures[name];
        if (failure.record_czxid != record_czxid)
        {
            failure = LoadFailure();
            failure.record_czxid = record_czxid;
            failure.first_error_code = loadErrorCode(error);
        }
        ++failure.attempts;
        updateLoadFailureKind(failure, classifyLoadError(error));
        failure.backoff_ms = std::min(
            nextBackoff(failure.backoff_ms, policy.initial_backoff_ms, policy.max_backoff_ms), MAX_LOAD_POSTPONE_MS);
        failure.next_attempt = std::chrono::steady_clock::now() + std::chrono::milliseconds(failure.backoff_ms);
        failure.plan_id = std::max(failure.plan_id, plan_id);
        return failure;
    }

    ~FetchGuard()
    {
        if (done)
            return;
        std::lock_guard lock(updater.fetches_mutex);
        if (auto it = updater.fetches.find(name); it != updater.fetches.end() && it->second.loading && it->second.record_czxid == record_czxid)
            updater.fetches.erase(it);
        updater.fetch_finished.notify_all();
    }

    bool done = false;
};

SharedMergeTreePartsUpdater::Acquired SharedMergeTreePartsUpdater::acquire(
    const CatchUpPlan::PartToLoad & part, UInt64 plan_id, bool take, bool respect_backoff)
{
    std::lock_guard lock(fetches_mutex);
    auto it = fetches.find(part.name);
    if (it != fetches.end() && it->second.record_czxid != part.record_czxid)
    {
        /// Another record of the same name (the partition was forgotten and written again). A newer one is not this plan's
        /// to touch (the plan is old); an older loaded object is stale; an older load in progress finishes first.
        if (it->second.record_czxid > part.record_czxid)
            return {.state = Acquired::State::Stale, .part = {}, .guard = {}, .retry_at = {}};
        if (it->second.loading)
            return {.state = Acquired::State::Busy, .part = {}, .guard = {}, .retry_at = {}};
        fetches.erase(it);
        it = fetches.end();
    }
    if (it != fetches.end())
    {
        it->second.plan_id = std::max(it->second.plan_id, plan_id);
        if (!it->second.loading)
            return {.state = Acquired::State::Loaded, .part = it->second.part, .guard = {}, .retry_at = {}};
        /// "already being fetched by another thread" (ProfileEvents.cpp, SharedMergeTreeFetchDeduplicated).
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeFetchDeduplicated);
        return {.state = Acquired::State::Busy, .part = {}, .guard = {}, .retry_at = {}};
    }
    if (auto failure = load_failures.find(part.name); failure != load_failures.end())
    {
        if (failure->second.record_czxid > part.record_czxid)
            return {.state = Acquired::State::Stale, .part = {}, .guard = {}, .retry_at = {}};
        if (failure->second.record_czxid < part.record_czxid)
            load_failures.erase(failure);   /// Another instance of the part starts anew.
        else
        {
            failure->second.plan_id = std::max(failure->second.plan_id, plan_id);
            if (respect_backoff && failure->second.next_attempt > std::chrono::steady_clock::now())
                return {.state = Acquired::State::Postponed, .part = {}, .guard = {}, .retry_at = failure->second.next_attempt};
        }
    }
    if (!take)
        return {.state = Acquired::State::NotLoaded, .part = {}, .guard = {}, .retry_at = {}};
    /// The guard first: a failed allocation leaves no registration that nobody removes. It has nothing to remove until then (its
    /// destructor would take the lock held here).
    auto guard = std::make_shared<FetchGuard>(*this, part.name, part.record_czxid);
    guard->done = true;
    fetches.emplace(part.name, Fetch{.record_czxid = part.record_czxid, .source = "", .loading = true, .part = {}, .watch = Stopwatch(), .plan_id = plan_id});
    guard->done = false;
    return {.state = Acquired::State::Owner, .part = {}, .guard = std::move(guard), .retry_at = {}};
}

SharedMergeTreePartsUpdater::FetchSelection::~FetchSelection()
{
    auto report = [](const Selected & selected, ProfileEvents::Event time_event, ProfileEvents::Event parts_event)
    {
        if (selected.nanoseconds)
            ProfileEvents::increment(time_event, (selected.nanoseconds + 999) / 1000);
        if (selected.parts)
            ProfileEvents::increment(parts_event, selected.parts);
    };
    report(full, ProfileEvents::SharedMergeTreeSelectPartsForFullFetchMicroseconds,
        ProfileEvents::SharedMergeTreeSelectPartsForFullFetchParts);
    report(rendezvous, ProfileEvents::SharedMergeTreeSelectPartsForRendezvousFetchMicroseconds,
        ProfileEvents::SharedMergeTreeSelectPartsForRendezvousFetchParts);
    report(coordinated, ProfileEvents::SharedMergeTreeSelectPartsForCoordinatedFetchMicroseconds,
        ProfileEvents::SharedMergeTreeSelectPartsForCoordinatedFetchParts);
}

SharedMergeTreePartsUpdater::FetchSelection::Selected & SharedMergeTreePartsUpdater::FetchSelection::get(SharedMergeTreeFetchStrategy strategy)
{
    switch (strategy)
    {
        case SharedMergeTreeFetchStrategy::Full: return full;
        case SharedMergeTreeFetchStrategy::Rendezvous: return rendezvous;
        case SharedMergeTreeFetchStrategy::Coordinated: return coordinated;
    }
}

SharedMergeTreeFetchStrategy SharedMergeTreePartsUpdater::FetchSelection::select(const String & record)
{
    Stopwatch watch;
    bool has_coordinated_merge = false;
    if (!startup && coordinated_merges_activated)
    {
        try
        {
            has_coordinated_merge = !StorageSharedMergeTree::PartRecord::parse(record).merged_by.empty();
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// The load of the part reports it.
        }
    }
    const auto strategy = selectFetchStrategyForPart(startup, coordinated_merges_activated, has_coordinated_merge);
    get(strategy).nanoseconds += watch.elapsedNanoseconds();
    return strategy;
}

void SharedMergeTreePartsUpdater::setFetchSource(const String & name, int64_t record_czxid, const char * source)
{
    std::lock_guard lock(fetches_mutex);
    if (auto it = fetches.find(name); it != fetches.end() && it->second.loading && it->second.record_czxid == record_czxid)
        it->second.source = source;
}

std::map<String, LoadFailure> SharedMergeTreePartsUpdater::snapshotLoadFailures() const
{
    std::lock_guard lock(fetches_mutex);
    return load_failures;
}

SharedMergeTreePartsUpdater::DanglingPartsMetrics SharedMergeTreePartsUpdater::computeDanglingPartsMetrics(
    const std::map<String, LoadFailure> & failures, MergeTreeDataFormatVersion format_version)
{
    DanglingPartsMetrics result;
    if (failures.empty())
        return result;
    std::set<String> partitions;
    for (const auto & [name, failure] : failures)
    {
        if (failure.kind != LoadFailure::Kind::Missing || !failure.missing_since)
            continue;
        ++result.parts;
        String partition_id;
        /// A patch partition is not a partition of its own for the user: it counts as the one it patches.
        if (auto info = MergeTreePartInfo::tryParsePartName(name, format_version))
            partition_id = info->isPatch() ? info->getOriginalPartitionId() : info->getPartitionId();
        partitions.insert(std::move(partition_id));
        result.max_age_seconds = std::max(result.max_age_seconds, static_cast<UInt64>(failure.missing_since->elapsedMilliseconds() / 1000));
    }
    result.partitions = partitions.size();
    return result;
}

SharedMergeTreePartsUpdater::DanglingPartsMetrics SharedMergeTreePartsUpdater::getDanglingPartsMetrics() const
{
    std::lock_guard lock(fetches_mutex);
    return computeDanglingPartsMetrics(load_failures, storage.format_version);
}

void SharedMergeTreePartsUpdater::clearLoadFailure(const String & part_name, int64_t record_czxid)
{
    std::lock_guard lock(fetches_mutex);
    if (auto it = load_failures.find(part_name); it != load_failures.end() && it->second.record_czxid == record_czxid)
        load_failures.erase(it);
}

void SharedMergeTreePartsUpdater::logLoadFailure(const String & part_name, const LoadFailure & failure) const
{
    const char * kind = failure.kind == LoadFailure::Kind::SuspectedCorrupt ? "suspected corrupt"
        : failure.kind == LoadFailure::Kind::Missing ? "missing" : "other error";
    LOG_WARNING(log, "Cannot load part {} (attempt {}, failing for {} s, {}), next attempt of the background in {} ms. Its partition is not "
        "updated on this replica until the part is loaded. {}",
        part_name, failure.attempts, static_cast<UInt64>(failure.since_first.elapsedSeconds()), kind, failure.backoff_ms,
        getCurrentExceptionMessage(/*with_stacktrace=*/ false));
}

void SharedMergeTreePartsUpdater::scheduleLoadRetry(std::chrono::steady_clock::time_point deadline)
{
    std::lock_guard lock(fetches_mutex);
    /// A deadline that is set already is only moved to an earlier one.
    if (load_retry_deadline && *load_retry_deadline <= deadline)
        return;
    const auto delay = std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
    /// Not scheduled: the task is about to run (it wakes the background up anyway), or the table is not active (its start does).
    if (load_retry_task->scheduleAfter(static_cast<size_t>(std::max<Int64>(delay.count(), 0))))
        load_retry_deadline = deadline;
}

void SharedMergeTreePartsUpdater::forgetLoaded(const std::vector<CatchUpPlan::PartToLoad> & parts)
{
    std::lock_guard lock(fetches_mutex);
    for (const auto & part : parts)
        if (auto it = fetches.find(part.name); it != fetches.end() && !it->second.loading && it->second.record_czxid == part.record_czxid)
            fetches.erase(it);
}

MergeTreeData::MutableDataPartPtr SharedMergeTreePartsUpdater::loadPart(
    const String & partition_id, const String & name, const String & record, int64_t record_czxid,
    SharedMergeTreeFetchStrategy fetch_strategy, bool startup, int64_t partition_czxid)
{
    CurrentMetrics::Increment fetch_metric(CurrentMetrics::SharedMergeTreeFetch);
    if (storage.isSnapshotMount())
        FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_mount_pause_part_load);
    /// Step 11 (design 5.4): try the peer fetch of the in-memory metadata / index files first (transient file contents only,
    /// never written into the disk metadata cache), then the metadata hint cache, then the normal shared disk load. The source
    /// of the fetch follows the path actually taken.
    if (storage.shouldTryFetchPartMetadataFromPeers(startup))
    {
        /// Before the request: the load is shown with this source while the peers are asked and the part is made of their answer.
        setFetchSource(name, record_czxid, "peer");
        PartFetchMetadataResult peer_result;
        Stopwatch peer_watch;
        if (storage.tryFetchPartMetadataFromPeers(
                partition_id, name, record, record_czxid, fetch_strategy, startup, peer_result))
        {
            try
            {
                auto part = storage.loadSharedPartObject(name, record, /*metadata_cache_updated=*/ false,
                    /*file_content_overrides=*/ nullptr, partition_czxid, record_czxid, &peer_result);
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeDataPartsFetchFromPeer);
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeDataPartsFetchFromPeerMicroseconds, peer_watch.elapsedMicroseconds());
                return part;
            }
            catch (...)
            {
                /// The peer response was complete but the part could not be loaded from it: the overrides are already
                /// unwound, the half-built part is discarded, and the same load falls back to the shared disk.
                tryLogCurrentException(log, "Cannot load part " + name + " from peer metadata, falling back to the shared disk");
            }
        }
    }
    setFetchSource(name, record_czxid, "disk");
    bool metadata_cache_updated = false;
    if (storage.tryLoadMetadataCacheHint(partition_id, name, record, record_czxid))
        metadata_cache_updated = true;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeDataPartsFetchFromS3);
    return storage.loadSharedPartObject(name, record, metadata_cache_updated, nullptr, partition_czxid, record_czxid);
}

bool SharedMergeTreePartsUpdater::installPart(
    const String & partition_id, const String & name, int64_t record_czxid, const MergeTreeData::MutableDataPartPtr & part)
{
    /// With the switches of the partitions: what is known of the partition now decides, not the record read before the load. A
    /// removal known here may be applied already (or never had anything to remove here), so nobody would remove the part again.
    std::lock_guard lock(switch_mutex);
    const auto & info = part->info;
    const bool is_patch = info.isPatch();
    const auto known = virtual_parts.findRecord(partition_id, name, is_patch ? info.getOriginalPartitionId() : partition_id,
        [&](const String & record_name) { return storage.isDropRangeOver(record_name, info); });
    if (known.covered)
        return false;
    /// A patch is visible by the states of two partitions: not while one of them is ahead of the other.
    if (is_patch && known.incomplete)
        return false;
    bool removed = false;
    if (!known.partition_known)
    {
        /// Not listed yet, or removed. This session has read everything that is known here, so its read of the record is not older.
        Coordination::Stat stat;
        removed = !storage.getZooKeeper()->exists(fs::path(storage.zookeeper_path) / "parts" / partition_id / name, &stat)
            || stat.czxid != record_czxid;
    }
    else if (known.partition_mzxid >= record_czxid)
        /// Every publish sets the node of the partition, so a state with a smaller mzxid was read before the part appeared: its
        /// removal, if any, comes with a later state and is applied then.
        removed = known.record_czxid != record_czxid;
    if (removed)
    {
        LOG_DEBUG(log, "Part {} was removed while it was loaded", name);
        return false;
    }
    MergeTreeData::MutableDataPartsVector to_add{part};
    storage.switchSharedParts(to_add, {});
    /// An earlier failure of the background to load it is over (system.tables counts these failures as dangling parts).
    clearLoadFailure(name, record_czxid);
    return true;
}

SharedMergeTreePartsUpdater::CatchUpResult SharedMergeTreePartsUpdater::scheduleCatchUp(BackgroundJobsAssignee & assignee)
{
    CatchUpResult result;
    /// SYSTEM STOP VIRTUAL PARTS UPDATE stops the update of the view and the local catch-up built on it: a PULL while
    /// stopped may refresh the virtual parts without immediately loading them; a forced SYNC REPLICA still catches up
    /// synchronously (updateFromKeeper calls catchUpLocally directly).
    if (update_blocker.isCancelled())
        return result;
    auto plan = makePlan();
    FetchSelection selection(/*startup_=*/ false, storage.isCoordinatedMergesTasksActivated());
    const auto settings = storage.getSettings();
    const size_t load_batch = std::max<UInt64>(1, (*settings)[MergeTreeSetting::shared_merge_tree_parts_load_batch_size]);
    bool complete = plan.complete;
    /// The fetches executor refused a task (it is full): no more are offered in this run; the partitions whose parts are all
    /// loaded still switch.
    bool executor_full = false;
    /// The earliest attempt of the parts whose loads failed.
    std::optional<std::chrono::steady_clock::time_point> nearest_retry;

    for (size_t begin = 0; begin < plan.partitions.size();)
    {
        const auto group = plan.getGroup(begin);
        begin += group.size();
        MergeTreeData::MutableDataPartsVector to_add;
        bool all_loaded = true;
        for (const auto & partition : group)
        {
            for (const auto & part : partition.to_load)
            {
                /// The metadata of a new part is loaded by the fetches executor, `shared_merge_tree_parts_load_batch_size` jobs at
                /// a time ("Amount of fetch parts metadata jobs to schedule at once"); the group switches when all are here.
                const bool take = !executor_full && result.scheduled_loads < load_batch;
                auto acquired = acquire(part, plan.id, take, /*respect_backoff=*/ true);
                if (acquired.state == Acquired::State::Loaded)
                {
                    to_add.push_back(acquired.part);
                    continue;
                }
                all_loaded = false;
                if (acquired.state == Acquired::State::Postponed)
                    nearest_retry = nearest_retry ? std::min(*nearest_retry, acquired.retry_at) : acquired.retry_at;
                if (acquired.state != Acquired::State::Owner)
                    continue;

                const String partition_id = partition.partition_id;
                const int64_t partition_czxid = partition.state ? partition.state->stat.czxid : 0;
                const auto fetch_strategy = selection.select(part.value);
                auto job = [this, part, partition_id, partition_czxid, fetch_strategy, guard = std::move(acquired.guard)]() -> bool
                {
                    /// The thread-local component does not follow the job into the fetches executor (as `local_component_guard`
                    /// of StorageReplicatedMergeTree).
                    auto local_component_guard = Coordination::setCurrentComponent("SharedMergeTreePartsUpdater::loadPart");
                    try
                    {
                        guard->finish(loadPart(partition_id, part.name, part.value, part.record_czxid, fetch_strategy, /*startup=*/ false, partition_czxid));
                        return true;
                    }
                    catch (...)
                    {
                        if (isStopping())
                        {
                            tryLogCurrentException(log, "Cannot load part " + part.name + ", the table stops or its session is lost");
                            return false;
                        }
                        const auto policy = getForcedPolicy();
                        if (isQueryCancellation(std::current_exception()))
                        {
                            /// Says nothing about the part: not counted, but the part is still wanted.
                            tryLogCurrentException(log, "The load of part " + part.name + " was cancelled, will retry");
                            scheduleLoadRetry(std::chrono::steady_clock::now() + std::chrono::milliseconds(std::min(
                                nextBackoff(0, policy.initial_backoff_ms, policy.max_backoff_ms), MAX_LOAD_POSTPONE_MS)));
                            return false;
                        }
                        if (const auto failure = guard->fail(policy, std::current_exception()))
                            logLoadFailure(part.name, *failure);
                        /// Not false: the assignee would sleep up to `task_sleep_seconds_when_no_work_max`. It runs now, finds the
                        /// part postponed and sets the timer.
                        return true;
                    }
                };
                /// Refused: the job (and the guard with it) goes, so the registration goes too; the next run offers it again.
                if (assignee.scheduleFetchTask(std::make_shared<ExecutableLambdaAdapter>(std::move(job), storage.common_assignee_trigger, storage.getStorageID())))
                {
                    ++result.scheduled_loads;
                    selection.notePart(fetch_strategy);
                }
                else
                    executor_full = true;
            }
        }

        if (!all_loaded)
        {
            complete = false;
            continue;
        }
        ProfileEventTimeIncrement<Microseconds> handle_elapsed(ProfileEvents::SharedMergeTreeHandleFetchPartsMicroseconds);
        const auto switched = switchPartitions(group, to_add);
        if (switched == SwitchResult::Switched)
        {
            result.switched = true;
            for (const auto & partition : group)
                forgetLoaded(partition.to_load);
        }
        else if (switched == SwitchResult::Postponed)
            complete = false;   /// Postponed (its partition changed): the loaded parts are kept for the next run.
    }

    if (nearest_retry)
        scheduleLoadRetry(*nearest_retry);

    finishCatchUp(plan, complete);
    return result;
}

SharedMergeTreePartsUpdater::UpdateResult SharedMergeTreePartsUpdater::catchUpLocally(
    const CatchUpPlan & plan, const zkutil::ZooKeeperPtr & zookeeper, const std::function<void()> & check_interrupted, bool startup,
    const std::set<String> * filter)
{
    /// Synchronous (activation, SYSTEM SYNC REPLICA): a complete view is needed before going on (design 5.11). The parts are
    /// shared with the background: a part loaded by it is taken, a part it is loading is waited for, the others are loaded
    /// here (with the same registration, so the background does not load them too).
    bool complete = filter || plan.complete;
    FetchSelection selection(startup, storage.isCoordinatedMergesTasksActivated());
    UpdateResult result;
    /// Set while the check runs: what it throws is not an error of a load.
    bool interrupted = false;
    auto check = [&]
    {
        interrupted = true;
        check_interrupted();
        interrupted = false;
    };

    for (size_t begin = 0; begin < plan.partitions.size();)
    {
        const auto group = plan.getGroup(begin);
        begin += group.size();
        if (filter && !filter->contains(group.front().getGroupId())
            && std::ranges::none_of(group, [&](const auto & partition) { return filter->contains(partition.partition_id); }))
            continue;
        MergeTreeData::MutableDataPartsVector to_add;
        bool stale = false;
        try
        {
            for (const auto & partition : group)
            {
                for (const auto & part : partition.to_load)
                {
                    if (stale)
                        break;
                    check();
                    for (;;)
                    {
                        auto acquired = acquire(part, plan.id, /*take=*/ true, /*respect_backoff=*/ false);
                        if (acquired.state == Acquired::State::Loaded)
                        {
                            to_add.push_back(acquired.part);
                            break;
                        }
                        if (acquired.state == Acquired::State::Owner)
                        {
                            const auto fetch_strategy = selection.select(part.value);
                            selection.notePart(fetch_strategy);
                            MergeTreeData::MutableDataPartPtr loaded;
                            try
                            {
                                loaded = loadPart(partition.partition_id, part.name, part.value, part.record_czxid,
                                    fetch_strategy, startup, partition.state ? partition.state->stat.czxid : 0);
                            }
                            catch (...)
                            {
                                if (!isQueryCancellation(std::current_exception()) && !isStopping() && !zookeeper->expired())
                                {
                                    if (const auto failure = acquired.guard->fail(getForcedPolicy(), std::current_exception()))
                                    {
                                        logLoadFailure(part.name, *failure);
                                        /// This update may give up, and the background may be asleep for long.
                                        scheduleLoadRetry(failure->next_attempt);
                                    }
                                }
                                throw;
                            }
                            acquired.guard->finish(loaded);
                            to_add.push_back(std::move(loaded));
                            break;
                        }
                        if (acquired.state == Acquired::State::Stale)
                        {
                            stale = true;   /// A newer state of the partition is known: this plan does not decide it.
                            break;
                        }
                        /// Being loaded by the background: wait until it is loaded or given up.
                        {
                            std::unique_lock lock(fetches_mutex);
                            fetch_finished.wait_for(lock, std::chrono::seconds(1), [&]
                            {
                                auto it = fetches.find(part.name);
                                return it == fetches.end() || !it->second.loading;
                            });
                        }
                        check();
                    }
                }
            }
        }
        catch (...)
        {
            /// isRetryableException() takes ABORTED for a retryable error, so the interruptions are told apart before it. A lost
            /// session: only the restarting thread replaces it.
            const auto error = std::current_exception();
            if (interrupted || isQueryCancellation(error) || zookeeper->expired())
                throw;
            auto & kept = isRetryableLoadError(error) ? result.retryable_error : result.permanent_error;
            if (!kept)
                kept = error;
            complete = false;
            continue;
        }
        if (stale)
        {
            complete = false;
            continue;
        }
        const auto switched = switchPartitions(group, to_add);
        if (switched == SwitchResult::Switched)
        {
            for (const auto & partition : group)
                forgetLoaded(partition.to_load);
        }
        else if (switched == SwitchResult::Postponed)
            complete = false;
    }
    if (filter)
    {
        /// Nothing of the whole table: not what is applied up to a zxid, the end of a restoring, or what the other partitions still
        /// need (loaded parts, failures, local commits). The next round of the background does it.
        applied_view_cv.notify_all();
        result.complete = complete;
        return result;
    }
    /// The whole view must be applied, up to its zxid.
    result.complete = finishCatchUp(plan, complete);
    return result;
}

void SharedMergeTreePartsUpdater::clearLoaded()
{
    /// After the executor dropped the tasks of the table (a lost session, a shutdown): nothing loaded is kept for the next session.
    std::lock_guard lock(fetches_mutex);
    std::erase_if(fetches, [](const auto & entry) { return !entry.second.loading; });
    load_failures.clear();
    load_retry_deadline.reset();
}

}
