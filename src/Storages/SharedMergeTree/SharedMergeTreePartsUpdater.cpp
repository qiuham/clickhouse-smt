#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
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
    extern const Event SharedMergeTreeSelectPartsForFullFetchParts;
    extern const Event SharedMergeTreeFetchDeduplicated;
    extern const Event SharedMergeTreeHandleBlockingParts;
    extern const Event SharedMergeTreeHandleBlockingPartsMicroseconds;
    extern const Event SharedMergeTreeVirtualPartsUpdatesByLeader;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromPeer;
    extern const Event SharedMergeTreeVirtualPartsUpdatesFromPeerMicroseconds;
    extern const Event SharedMergeTreeVirtualPartsUpdatesPeerNotFound;
    extern const Event SharedMergeTreeDataPartsFetchFromS3;
}

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeFetch;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNFINISHED;
    extern const int ABORTED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_idle_parts_update_seconds;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_initial_parts_update_backoff_ms;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_parts_update_backoff_ms;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_virtual_parts_discovery_batch;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_parts_load_batch_size;
    extern const MergeTreeSettingsBool shared_merge_tree_read_virtual_parts_from_leader;
    extern const MergeTreeSettingsBool shared_merge_tree_try_fetch_part_in_memory_data_from_replicas;
    extern const MergeTreeSettingsBool shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 keeper_multiread_batch_size;
}

namespace
{

constexpr size_t MAX_FORCED_ATTEMPTS = 10;

/// Reads the records of the partitions together: the stats before with the names, the records, the stats after. A partition is
/// taken only if its stat did not change meanwhile (design 5.4, first stage, item 3); each is decided on its own.
std::vector<std::optional<VirtualParts::Partition>> readPartitions(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & partition_paths, size_t batch_size)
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

    for (size_t begin = 0; begin < records.size(); begin += batch_size)
    {
        const size_t end = std::min(records.size(), begin + batch_size);
        auto responses = zookeeper->tryGet(Strings(record_paths.begin() + begin, record_paths.begin() + end));
        for (size_t i = begin; i < end; ++i)
        {
            auto & response = responses[i - begin];
            auto & partition = result[records[i].partition];
            if (response.error == Coordination::Error::ZNONODE)
                partition.reset();
            else if (response.error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(response.error, record_paths[i]);
            else if (partition)
                partition->records[records[i].name] = {std::move(response.data), response.stat};
        }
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

SharedMergeTreePartsUpdater::SharedMergeTreePartsUpdater(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (SharedMergeTreePartsUpdater)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ run(); });
    task->deactivate();
}

void SharedMergeTreePartsUpdater::start()
{
    backoff_ms = 0;
    task->activateAndSchedule();
}

void SharedMergeTreePartsUpdater::stop()
{
    task->deactivate();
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
        backoff_ms = backoff_ms
            ? std::min<UInt64>(backoff_ms * 2, (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_backoff_ms])
            : (*settings)[MergeTreeSetting::shared_merge_tree_initial_parts_update_backoff_ms];
        task->scheduleAfter(backoff_ms);
    }
}

void SharedMergeTreePartsUpdater::pullVirtualParts()
{
    /// A complete view or an error (SYSTEM SYNC REPLICA ... PULL).
    for (size_t attempt = 0;; ++attempt)
    {
        std::lock_guard lock(update_mutex);
        if (updateVirtualParts(/*force_direct=*/ true))
            return;
        if (attempt + 1 == MAX_FORCED_ATTEMPTS)
            throw Exception(ErrorCodes::UNFINISHED, "Some partitions of table {} kept changing while they were read",
                storage.getStorageID().getNameForLogs());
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

bool SharedMergeTreePartsUpdater::tryUpdateFromKeeper(bool startup)
{
    bool complete = false;
    CatchUpPlan plan;
    {
        std::lock_guard lock(update_mutex);
        /// SYSTEM SYNC REPLICA and the activation read Keeper directly (design 5.10 bypass list).
        complete = updateVirtualParts(/*force_direct=*/ true);
        /// Before another round begins: the plan is of the whole round just read.
        plan = makePlan();
    }
    return catchUpLocally(std::move(plan), /*force=*/ true, startup) && complete;
}

bool SharedMergeTreePartsUpdater::updateFromKeeper(bool force, bool startup)
{
    /// `force` (SYSTEM SYNC REPLICA, the activation of the replica): both stages must finish with a complete view, or throw.
    for (size_t attempt = 0;; ++attempt)
    {
        if (!force)
        {
            bool complete = true;
            if (!update_blocker.isCancelled())
            {
                std::lock_guard lock(update_mutex);
                complete = updateVirtualParts();
            }
            return catchUpLocally(makePlan(), /*force=*/ false) && complete;
        }
        if (tryUpdateFromKeeper(startup))
            return true;
        if (attempt + 1 == MAX_FORCED_ATTEMPTS)
            throw Exception(ErrorCodes::UNFINISHED, "The parts of table {} kept changing while they were updated",
                storage.getStorageID().getNameForLogs());
        /// For example, a part that a background fetch is loading now.
        sleepForMilliseconds(100 * (attempt + 1));
    }
}

bool SharedMergeTreePartsUpdater::updateVirtualParts(bool force_direct)
{
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdates);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::SharedMergeTreeVirtualPartsUpdateMicroseconds);
    const UInt64 round = ++rounds_started;
    const bool is_leader = storage.parts_update_leader.isLeader();
    const auto settings_for_leader = storage.getSettings();
    const bool read_from_leader = !force_direct && !is_leader
        && (*settings_for_leader)[MergeTreeSetting::shared_merge_tree_read_virtual_parts_from_leader];

    auto zookeeper = storage.getZooKeeper();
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
                            const size_t read_batch = std::max<UInt64>(1, storage.getContext()->getServerSettings()[ServerSetting::keeper_multiread_batch_size]);
                            for (size_t begin = 0; begin < absent_candidates.size(); begin += read_batch)
                            {
                                Strings paths;
                                for (size_t i = begin; i < std::min(absent_candidates.size(), begin + read_batch); ++i)
                                    paths.push_back(fs::path(storage.zookeeper_path) / "parts" / absent_candidates[i]);
                                auto stats = zookeeper->exists(paths);
                                for (size_t i = 0; i < paths.size(); ++i)
                                {
                                    if (stats[i].error == Coordination::Error::ZNONODE)
                                        confirmed_absent.push_back(absent_candidates[begin + i]);
                                    else if (stats[i].error == Coordination::Error::ZOK)
                                        missing_existing = true;
                                    else
                                        throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
                                }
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
    const size_t read_batch = std::max<UInt64>(1, storage.getContext()->getServerSettings()[ServerSetting::keeper_multiread_batch_size]);
    const size_t discovery_batch = std::clamp<UInt64>((*settings)[MergeTreeSetting::shared_merge_tree_virtual_parts_discovery_batch], 1, read_batch);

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
    /// Known partitions not in the listing: forgotten only if their node is not there now (a removal does not change the
    /// pzxid of `parts` in Keeper, so the listing alone cannot be ordered against a newer instance of the partition).
    for (size_t begin = 0; begin < absent.size(); begin += read_batch)
    {
        Strings paths;
        for (size_t i = begin; i < std::min(absent.size(), begin + read_batch); ++i)
            paths.push_back(table_path / "parts" / absent[i]);
        auto stats = zookeeper->exists(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (stats[i].error == Coordination::Error::ZNONODE)
            {
                /// Its drop ranges go with it: the patches they covered are not known to be gone until their partitions are looked at.
                for (const auto & partition_id : partitions)
                    if (isPatchPartitionId(partition_id) && getOriginalPartitionIdOfPatch(partition_id) == absent[begin + i])
                        virtual_parts.setIncomplete(partition_id, true);
                virtual_parts.removeConfirmedAbsent(absent[begin + i]);
            }
            else if (stats[i].error == Coordination::Error::ZOK)
                complete = false;   /// Created again after the listing: the next listing reads it.
            else
                throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
        }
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
        for (size_t begin = 0; begin < partitions.size(); begin += read_batch)
        {
            Strings paths;
            for (size_t i = begin; i < std::min(partitions.size(), begin + read_batch); ++i)
                paths.push_back(table_path / "parts" / partitions[i]);
            auto stats = zookeeper->exists(paths);
            for (size_t i = 0; i < paths.size(); ++i)
            {
                const auto & partition_id = partitions[begin + i];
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

    /// `shared_merge_tree_virtual_parts_discovery_batch` partitions at a time.
    for (size_t begin = 0, end = 0; begin < changed.size(); begin = end)
    {
        end = std::min(begin + discovery_batch, begin < regular_count ? regular_count : changed.size());
        Strings partition_paths;
        for (size_t i = begin; i < end; ++i)
            partition_paths.push_back(table_path / "parts" / changed[i]);
        auto read = readPartitions(zookeeper, partition_paths, read_batch);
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
            /// A drop range that appeared in a changed partition is reduced as soon as possible (design 5.6); only a partition
            /// that actually changed this round triggers the task, so an idle replica does not ping Keeper.
            const bool has_drop_range = std::ranges::any_of(partition->records, [&](const auto & entry)
            {
                auto info = MergeTreePartInfo::tryParsePartName(entry.first, storage.format_version);
                return info && info->isFakeDropRangePart();
            });
            partition->verified_round = round;
            if (!virtual_parts.apply(changed[i], std::move(*partition)))
            {
                /// An older state than the known one: the known one stays, and so does the incomplete mark if it has one.
                LOG_DEBUG(log, "Dropped an older state of partition {}", changed[i]);
                complete = false;   /// The known one was not checked in this round.
            }
            if (has_drop_range)
                storage.reduce_blocking_parts_task.trigger();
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
        storage.parts_update_leader.onLeaderViewUpdated(round, notification_stat.mzxid, alter_version_before,
            snapshot.listing_round, snapshot.partitions, snapshot.incomplete, complete && snapshot.incomplete.empty());
    }
    return complete;
}

bool SharedMergeTreePartsUpdater::waitForAppliedViewZxid(int64_t target_view_zxid, UInt64 timeout_ms) const
{
    std::unique_lock lock(applied_mutex);
    return applied_view_cv.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]{ return applied_view_zxid >= target_view_zxid; });
}

void SharedMergeTreePartsUpdater::noteApplied(const String & partition_id, const VirtualParts::Partition * partition)
{
    std::lock_guard lock(applied_mutex);
    if (partition)
    {
        auto & applied = applied_partitions[partition_id];
        if (!VirtualParts::isNewer(applied, partition->stat))
            applied = partition->stat;
    }
    else
        applied_partitions.erase(partition_id);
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
        res.partition = it->second;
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

    std::set<String> partition_ids;
    for (const auto & [partition_id, _] : all_partitions)
        partition_ids.insert(partition_id);
    for (const auto & [partition_id, _] : local_by_partition)
        partition_ids.insert(partition_id);

    for (const auto & partition_id : partition_ids)
    {
        /// A partition not read consistently in its latest round, or never listed yet: no decision on it.
        if (plan.snapshot.incomplete.contains(partition_id) || plan.snapshot.listing_round == 0)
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
                applied_czxid = applied->second.czxid;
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
            continue;
        }
        plan.partitions.push_back(std::move(entry));
    }
    return plan;
}

bool SharedMergeTreePartsUpdater::switchPartition(const CatchUpPlan::Partition & partition, MergeTreeData::MutableDataPartsVector & to_add)
{
    /// One switch at a time (the background and a synchronous update may try the same partition): the check and the switch
    /// together.
    std::lock_guard lock(switch_mutex);
    const VirtualParts::Partition * state = partition.state ? &*partition.state : nullptr;
    if (to_add.empty() && partition.to_remove.empty() && partition.to_replace.empty())
    {
        noteApplied(partition.partition_id, state);
        return false;
    }
    /// The switch of the partition, at once (design 5.4, second stage, item 5), only if the known state of the partition is
    /// still exactly the one this switch was computed from: an old load never brings back a part (item 7).
    /// So is the original partition of a patch partition: its drop ranges decide which patches are visible.
    if (!virtual_parts.isSame(partition.partition_id, state)
        || (!partition.boundary_partition_id.empty()
            && !virtual_parts.isSame(partition.boundary_partition_id, partition.boundary_state ? &*partition.boundary_state : nullptr)))
    {
        LOG_DEBUG(log, "Partition {} changed during the load, its switch is postponed", partition.partition_id);
        return false;
    }
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeHandleOutdatedParts, partition.to_remove.size());
    {
        /// "How many blocking parts to handle in scheduleDataProcessingJob": the parts a drop range covers, moved out here
        /// (the time is the switch that moves them).
        std::optional<ProfileEventTimeIncrement<Microseconds>> blocking_elapsed;
        if (partition.blocking_parts_removed)
        {
            blocking_elapsed.emplace(ProfileEvents::SharedMergeTreeHandleBlockingPartsMicroseconds);
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeHandleBlockingParts, partition.blocking_parts_removed);
        }
        storage.switchSharedParts(to_add, partition.to_remove, &partition.to_replace);
        if (!partition.to_replace.empty())
        {
            std::lock_guard commits_lock(local_commits_mutex);
            for (const auto & part : partition.to_replace)
                local_commits.erase(part->name);
        }
    }
    noteApplied(partition.partition_id, state);
    return true;
}

bool SharedMergeTreePartsUpdater::finishCatchUp(const CatchUpPlan & plan, bool complete)
{
    /// Every partition of this view is applied here: the whole view, up to its zxid (design 6.2, "不认识的名字").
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

    /// Loaded parts that no state wants any more (merged away before their partition switched, for example). Only those no
    /// plan as new as this one wanted: a newer plan (another record instance, for example) keeps its own; those of a
    /// partition not read consistently now are kept too (it is only undecided).
    {
        std::lock_guard lock(fetches_mutex);
        std::erase_if(fetches, [&](const auto & entry)
        {
            if (entry.second.loading || entry.second.plan_id >= plan.id)
                return false;
            auto info = MergeTreePartInfo::tryParsePartName(entry.first, storage.format_version);
            return !info || !plan.snapshot.incomplete.contains(info->getPartitionId());
        });
    }

    /// Protections that the known states made unnecessary (also of partitions that are gone).
    std::lock_guard lock(local_commits_mutex);
    std::erase_if(local_commits, [&](const auto & commit) { return !isLocalCommitProtected(commit.second, plan.snapshot); });
    return applied;
}

/// The registration of a load in `fetches`: whoever holds it loads the part. When it goes away without a result (the task was
/// cancelled and destroyed by the executor, or the load failed), the entry is removed and the waiters are woken up.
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
        done = true;
        updater.fetch_finished.notify_all();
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

SharedMergeTreePartsUpdater::Acquired SharedMergeTreePartsUpdater::acquire(const CatchUpPlan::PartToLoad & part, UInt64 plan_id, bool take, const String & source)
{
    std::lock_guard lock(fetches_mutex);
    auto it = fetches.find(part.name);
    if (it != fetches.end() && it->second.record_czxid != part.record_czxid)
    {
        /// Another record of the same name (the partition was forgotten and written again). A newer one is not this plan's
        /// to touch (the plan is old); an older loaded object is stale; an older load in progress finishes first.
        if (it->second.record_czxid > part.record_czxid)
            return {.state = Acquired::State::Stale, .part = {}, .guard = {}};
        if (it->second.loading)
            return {.state = Acquired::State::Busy, .part = {}, .guard = {}};
        fetches.erase(it);
        it = fetches.end();
    }
    if (it != fetches.end())
    {
        it->second.plan_id = std::max(it->second.plan_id, plan_id);
        if (!it->second.loading)
            return {.state = Acquired::State::Loaded, .part = it->second.part, .guard = {}};
        /// "already being fetched by another thread" (ProfileEvents.cpp, SharedMergeTreeFetchDeduplicated).
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeFetchDeduplicated);
        return {.state = Acquired::State::Busy, .part = {}, .guard = {}};
    }
    if (!take)
        return {.state = Acquired::State::NotLoaded, .part = {}, .guard = {}};
    fetches.emplace(part.name, Fetch{.record_czxid = part.record_czxid, .source = source, .loading = true, .part = {}, .watch = Stopwatch(), .plan_id = plan_id});
    return {.state = Acquired::State::Owner, .part = {}, .guard = std::make_shared<FetchGuard>(*this, part.name, part.record_czxid)};
}

void SharedMergeTreePartsUpdater::forgetLoaded(const std::vector<CatchUpPlan::PartToLoad> & parts)
{
    std::lock_guard lock(fetches_mutex);
    for (const auto & part : parts)
        if (auto it = fetches.find(part.name); it != fetches.end() && !it->second.loading && it->second.record_czxid == part.record_czxid)
            fetches.erase(it);
}

MergeTreeData::MutableDataPartPtr SharedMergeTreePartsUpdater::loadPart(
    const String & partition_id, const String & name, const String & record, int64_t record_czxid, bool startup)
{
    CurrentMetrics::Increment fetch_metric(CurrentMetrics::SharedMergeTreeFetch);
    /// Step 11 (design 5.4): try the peer fetch of the in-memory metadata / index files first (transient file contents only,
    /// never written into the disk metadata cache), then the metadata hint cache, then the normal shared disk load.
    std::map<String, String> file_overrides;
    if (storage.tryFetchPartMetadataFromPeers(partition_id, name, record, record_czxid, startup, file_overrides))
        return storage.loadSharedPartObject(name, record, /*metadata_cache_updated=*/ false, &file_overrides);
    bool metadata_cache_updated = false;
    if (storage.tryLoadMetadataCacheHint(partition_id, name, record, record_czxid))
        metadata_cache_updated = true;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeDataPartsFetchFromS3);
    return storage.loadSharedPartObject(name, record, metadata_cache_updated, nullptr);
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
    return true;
}

MergeTreeData::DataPartPtr SharedMergeTreePartsUpdater::loadPartForDistributedRead(
    const String & partition_id, const String & name, const String & record, int64_t record_czxid)
{
    const CatchUpPlan::PartToLoad part{name, record, record_czxid};
    /// A plan id for a load that does not belong to a catch-up plan: the next id, so it is never older than a plan of the
    /// background (only a plan at least as new may drop a fetch it wanted).
    UInt64 plan_id;
    {
        std::lock_guard lock(plan_mutex);
        plan_id = ++last_plan_id;
    }

    /// The loaded part goes into the working set at once; then the entry in `fetches` is forgotten (as after a catch-up
    /// switch), so no extra reference keeps the part alive once it is outdated (isSharedPtrUnique, the outdated parts quorum).
    auto switch_in = [&](const MergeTreeData::MutableDataPartPtr & loaded) -> MergeTreeData::DataPartPtr
    {
        const bool installed = installPart(partition_id, name, record_czxid, loaded);
        forgetLoaded({part});
        if (!installed)
            return nullptr;
        if (auto active = storage.getPartIfExists(name, {MergeTreeDataPartState::Active}))
            return active;
        return nullptr;   /// Not active (covered meanwhile): the coordinator's part is not readable here, retry.
    };

    /// A wait for a concurrent load is bounded: the query fails with a retryable error rather than hanging.
    constexpr auto max_wait = std::chrono::seconds(60);
    const auto deadline = std::chrono::steady_clock::now() + max_wait;
    for (;;)
    {
        if (storage.shutdown_called)
            return nullptr;
        auto acquired = acquire(part, plan_id, /*take=*/ true, "disk");
        switch (acquired.state)
        {
            case Acquired::State::Owner:
            {
                auto loaded = loadPart(partition_id, name, record, record_czxid, /*startup=*/ false);
                acquired.guard->finish(loaded);
                if (!loaded)
                    return nullptr;
                return switch_in(loaded);
            }
            case Acquired::State::Loaded:
            {
                if (!acquired.part)
                    return nullptr;
                return switch_in(acquired.part);
            }
            case Acquired::State::Busy:
            {
                /// The background (or another distributed read) is loading it: wait until it is loaded or given up, then
                /// take it again.
                if (std::chrono::steady_clock::now() >= deadline)
                    return nullptr;
                std::unique_lock lock(fetches_mutex);
                fetch_finished.wait_for(lock, std::chrono::seconds(1), [&]
                {
                    auto it = fetches.find(name);
                    return it == fetches.end() || !it->second.loading;
                });
                continue;
            }
            case Acquired::State::Stale:
            case Acquired::State::NotLoaded:
                return nullptr;
        }
    }
}

SharedMergeTreePartsUpdater::CatchUpResult SharedMergeTreePartsUpdater::scheduleCatchUp(BackgroundJobsAssignee & assignee)
{
    CatchUpResult result;
    /// SYSTEM STOP VIRTUAL PARTS UPDATE stops the update of the view and the local catch-up built on it: a PULL while
    /// stopped may refresh the virtual parts without immediately loading them; a forced SYNC REPLICA still catches up
    /// synchronously (updateFromKeeper(force) calls catchUpLocally directly).
    if (update_blocker.isCancelled())
        return result;
    auto plan = makePlan();
    const auto settings = storage.getSettings();
    const size_t load_batch = std::max<UInt64>(1, (*settings)[MergeTreeSetting::shared_merge_tree_parts_load_batch_size]);
    const String fetch_source = (*settings)[MergeTreeSetting::shared_merge_tree_try_fetch_part_in_memory_data_from_replicas] ? "peer" : "disk";
    bool complete = plan.complete;
    /// The fetches executor refused a task (it is full): no more are offered in this run; the partitions whose parts are all
    /// loaded still switch.
    bool executor_full = false;

    for (const auto & partition : plan.partitions)
    {
        MergeTreeData::MutableDataPartsVector to_add;
        bool all_loaded = true;
        for (const auto & part : partition.to_load)
        {
            /// The metadata of a new part is loaded by the fetches executor, `shared_merge_tree_parts_load_batch_size` jobs at
            /// a time ("Amount of fetch parts metadata jobs to schedule at once"); the partition switches when all are here.
            const bool take = !executor_full && result.scheduled_loads < load_batch;
            auto acquired = acquire(part, plan.id, take, fetch_source);
            if (acquired.state == Acquired::State::Loaded)
            {
                to_add.push_back(acquired.part);
                continue;
            }
            all_loaded = false;
            if (acquired.state != Acquired::State::Owner)
                continue;

            const String partition_id = partition.partition_id;
            auto job = [this, part, partition_id, guard = std::move(acquired.guard)]() -> bool
            {
                /// The thread-local component does not follow the job into the fetches executor (as `local_component_guard`
                /// of StorageReplicatedMergeTree).
                auto local_component_guard = Coordination::setCurrentComponent("SharedMergeTreePartsUpdater::loadPart");
                try
                {
                    guard->finish(loadPart(partition_id, part.name, part.value, part.record_czxid, /*startup=*/ false));
                    return true;
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Cannot load part " + part.name + ", will retry");
                    return false;
                }
            };
            /// Refused: the job (and the guard with it) goes, so the registration goes too; the next run offers it again.
            if (assignee.scheduleFetchTask(std::make_shared<ExecutableLambdaAdapter>(std::move(job), storage.common_assignee_trigger, storage.getStorageID())))
            {
                ++result.scheduled_loads;
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeSelectPartsForFullFetchParts);
            }
            else
                executor_full = true;
        }

        if (!all_loaded)
        {
            complete = false;
            continue;
        }
        ProfileEventTimeIncrement<Microseconds> handle_elapsed(ProfileEvents::SharedMergeTreeHandleFetchPartsMicroseconds);
        if (switchPartition(partition, to_add))
        {
            result.switched = true;
            forgetLoaded(partition.to_load);
        }
        else if (!to_add.empty() || !partition.to_remove.empty() || !partition.to_replace.empty())
            complete = false;   /// Postponed (its partition changed): the loaded parts are kept for the next run.
    }

    finishCatchUp(plan, complete);
    return result;
}

bool SharedMergeTreePartsUpdater::catchUpLocally(CatchUpPlan plan, bool force, bool startup)
{
    /// Synchronous (activation, SYSTEM SYNC REPLICA): a complete view is needed before going on (design 5.11). The parts are
    /// shared with the background: a part loaded by it is taken, a part it is loading is waited for, the others are loaded
    /// here (with the same registration, so the background does not load them too).
    bool complete = plan.complete;
    std::exception_ptr first_error;

    /// A wait for the background is left when the table shuts down or the query (SYSTEM SYNC REPLICA) is cancelled, as RMT
    /// leaves its waits (StorageReplicatedMergeTree::waitForReplicaToProcessLogEntry: shutdown_called, checkTimeLimit).
    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            process_list_element = query_context->getProcessListElement();
    bool interrupted = false;
    auto check_interrupted = [&]
    {
        interrupted = true;
        if (storage.shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Table is shutting down");
        if (process_list_element && !process_list_element->checkTimeLimit())
            throw Exception(ErrorCodes::ABORTED, "Query was cancelled");
        interrupted = false;
    };

    for (const auto & partition : plan.partitions)
    {
        MergeTreeData::MutableDataPartsVector to_add;
        bool stale = false;
        try
        {
            for (const auto & part : partition.to_load)
            {
                for (;;)
                {
                    const auto settings = storage.getSettings();
                    const bool peer_fetch = startup
                        ? (*settings)[MergeTreeSetting::shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup]
                        : (*settings)[MergeTreeSetting::shared_merge_tree_try_fetch_part_in_memory_data_from_replicas];
                    auto acquired = acquire(part, plan.id, /*take=*/ true, peer_fetch ? "peer" : "disk");
                    if (acquired.state == Acquired::State::Loaded)
                    {
                        to_add.push_back(acquired.part);
                        break;
                    }
                    if (acquired.state == Acquired::State::Owner)
                    {
                        auto loaded = loadPart(partition.partition_id, part.name, part.value, part.record_czxid, startup);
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
                    check_interrupted();
                }
                if (stale)
                    break;
            }
        }
        catch (...)
        {
            if (interrupted)
                throw;
            tryLogCurrentException(log, fmt::format("Cannot load the new parts of partition {}, will retry", partition.partition_id));
            if (!first_error)
                first_error = std::current_exception();
            complete = false;
            continue;
        }
        if (stale)
        {
            complete = false;
            continue;
        }
        if (switchPartition(partition, to_add))
            forgetLoaded(partition.to_load);
        else if (!to_add.empty() || !partition.to_remove.empty() || !partition.to_replace.empty())
            complete = false;
    }
    const bool applied = finishCatchUp(plan, complete);
    if (force && first_error)
        std::rethrow_exception(first_error);
    /// Forced: the whole view must be applied, up to its zxid.
    return force ? applied : complete;
}

void SharedMergeTreePartsUpdater::clearLoaded()
{
    /// After the executor dropped the tasks of the table (a lost session, a shutdown): nothing loaded is kept for the next session.
    std::lock_guard lock(fetches_mutex);
    std::erase_if(fetches, [](const auto & entry) { return !entry.second.loading; });
}

}
