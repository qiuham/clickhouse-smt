#include <Storages/StorageSharedMergeTree.h>

#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/SharedMergeTree/SharedMergeTreeReplicaSet.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Core/Settings.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/sleep.h>

#include <algorithm>

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeThreads;
    extern const Metric SharedMergeTreeThreadsActive;
    extern const Metric SharedMergeTreeThreadsScheduled;
}

namespace DB
{

namespace
{
/// The replicas asked at a time by one query that waits for the others; the threads only wait for the answers.
constexpr size_t MAX_WAIT_FOR_PARTS_THREADS = 64;
/// The partitions of one question: less than the endpoint accepts (MAX_ENDPOINT_ITEMS).
constexpr size_t MAX_WAIT_FOR_PARTS_QUESTIONS = 10000;
}

namespace Setting
{
    extern const SettingsUInt64 shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms;
    extern const SettingsUInt64 shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms;
    extern const SettingsUInt64 shared_merge_tree_sequential_consistency_parts_update_max_retries;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
    extern const SettingsBool select_sequential_consistency;
}

namespace FailPoints
{
    extern const char smt_select_sequential_consistency_before_keeper_fence[];
    extern const char smt_select_sequential_consistency_after_keeper_get[];
    extern const char storage_shared_merge_tree_mutate_pause_before_wait[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNFINISHED;
}

void StorageSharedMergeTree::syncForSequentialConsistency(ContextPtr query_context) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::syncForSequentialConsistency");
    /// Design 5.13: a readonly replica has no fresh view and must not silently fall back to the old one (design 5.11.3).
    if (is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "select_sequential_consistency is not supported on a readonly replica");

    auto zookeeper = getZooKeeper();
    FailPointInjection::pauseFailPoint(FailPoints::smt_select_sequential_consistency_before_keeper_fence);
    /// The Keeper sync fences the read: the stats read after it are not older than the moment of the sync.
    zookeeper->sync(fs::path(zookeeper_path) / "virtual_parts");
    Coordination::Stat virtual_parts_stat;
    zookeeper->get(fs::path(zookeeper_path) / "virtual_parts", &virtual_parts_stat);
    const int64_t target_view_zxid = virtual_parts_stat.mzxid;
    FailPointInjection::pauseFailPoint(FailPoints::smt_select_sequential_consistency_after_keeper_get);

    mutations.update(zookeeper, {});

    /// Only these settings decide the number of the attempts and the delays (max_retries == 0 still refreshes once).
    const auto & settings = query_context->getSettingsRef();
    const SharedMergeTreePartsUpdater::SyncPolicy policy{
        .max_retries = settings[Setting::shared_merge_tree_sequential_consistency_parts_update_max_retries],
        .initial_backoff_ms = settings[Setting::shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms],
        .max_backoff_ms = settings[Setting::shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms]};
    parts_updater.updateUntil(policy,
        [&](const auto & result) { return result.complete && parts_updater.getAppliedViewZxid() >= target_view_zxid; },
        [&]
        {
            if (shutdown_called || partial_shutdown_event.tryWait(0))
                throw Exception(ErrorCodes::ABORTED, "The table is shut down while waiting for sequential consistency");
            /// The context of the caller, which may not be the one of this thread.
            if (auto element = query_context->getProcessListElementSafe())
                SharedMergeTreePartsUpdater::checkQuery(*element);
        });
}

PartitionIdToMaxBlockPtr StorageSharedMergeTree::readMaxBlockNumbersFromKeeper() const
{
    /// The query boundary (openai M1): the max block number of every original partition as of the target view, so a part
    /// committed after the target (but loaded locally first) is not read. As RMT's getMaxAddedBlocks, but from the records of
    /// `parts/<p>` (the committed parts); patch partitions share the boundary of their original partition.
    auto zookeeper = getZooKeeper();
    auto max_added_blocks = std::make_shared<PartitionIdToMaxBlock>();
    Strings partitions = zookeeper->getChildren(fs::path(zookeeper_path) / "parts");
    for (const auto & partition_id : partitions)
    {
        if (isPatchPartitionId(partition_id))
            continue;
        Strings records;
        const auto error = zookeeper->tryGetChildren(fs::path(zookeeper_path) / "parts" / partition_id, records);
        if (error == Coordination::Error::ZNONODE)
            continue;
        if (error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(error, fs::path(zookeeper_path) / "parts" / partition_id);
        /// -1 = no part at all; a block number of 0 is a valid boundary (agy M1: all_0_0_0 must not be dropped).
        Int64 max_block = -1;
        for (const auto & name : records)
        {
            if (MergeMutateIntention::isIntention(name))
                continue;
            auto info = MergeTreePartInfo::tryParsePartName(name, format_version);
            if (info && !info->isFakeDropRangePart() && !info->isPatch())
                max_block = std::max(max_block, info->max_block);
        }
        if (max_block >= 0)
            (*max_added_blocks)[partition_id] = max_block;
    }
    return max_added_blocks;
}

namespace
{

/// The active parts for the whole-table counts, honoring `select_sequential_consistency` (as R:6410-6440): with the setting
/// the local view is first brought up to the shared water mark, then every local active part is counted.
template <typename Func>
void foreachActivePartsForCounts(const StorageSharedMergeTree & storage, ContextPtr query_context, Func && func)
{
    if (query_context->getSettingsRef()[Setting::select_sequential_consistency])
        storage.syncForSequentialConsistency(query_context);
    for (const auto & part : storage.getDataPartsVectorForInternalUsage({MergeTreeData::DataPartState::Active}, {MergeTreeData::DataPartKind::Regular}))
    {
        if (part->isEmpty())
            continue;
        func(part);
    }
}

}

std::optional<UInt64> StorageSharedMergeTree::totalRows(ContextPtr query_context) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::totalRows");
    UInt64 res = 0;
    foreachActivePartsForCounts(*this, query_context, [&](const auto & part) { res += part->rows_count; });
    return res;
}

std::optional<UInt64> StorageSharedMergeTree::totalBytes(ContextPtr query_context) const
{
    UInt64 res = 0;
    foreachActivePartsForCounts(*this, query_context, [&](const auto & part) { res += part->getBytesOnDisk(); });
    return res;
}

std::optional<UInt64> StorageSharedMergeTree::totalBytesUncompressed(const Settings & settings) const
{
    if (settings[Setting::select_sequential_consistency])
        syncForSequentialConsistency(getContext());
    UInt64 res = 0;
    for (const auto & part : getDataPartsVectorForInternalUsage({MergeTreeData::DataPartState::Active}, {MergeTreeData::DataPartKind::Regular}))
        if (!part->isEmpty())
            res += part->getBytesUncompressedOnDisk();
    return res;
}

std::optional<UInt64> StorageSharedMergeTree::totalRowsByPartitionPredicate(const ActionsDAG & filter, ContextPtr query_context) const
{
    DataPartsVector parts;
    foreachActivePartsForCounts(*this, query_context, [&](const auto & part) { parts.push_back(part); });
    return totalRowsByPartitionPredicateImpl(filter, query_context, RangesInDataParts(parts));
}

DataPartsVector StorageSharedMergeTree::getActivePartsForColumnDefaultnessStats(ContextPtr query_context) const
{
    DataPartsVector parts;
    foreachActivePartsForCounts(*this, query_context, [&](const auto & part) { parts.push_back(part); });
    return parts;
}

void StorageSharedMergeTree::waitForReplicasToSeeParts(
    const std::map<String, int64_t> & partition_targets, int64_t target_view_zxid, UInt64 sync_level, ContextPtr query_context) const
{
    /// Design 5.7: the caller already proved the shared state is done and read the targets. Here the target replicas are asked
    /// (over HTTP) whether their local readable set reached the targets. Inactive replicas: =3 skips them; =2 honours
    /// replication_wait_for_inactive_replica_timeout (0: UNFINISHED at once, <0: forever, >0: UNFINISHED after the timeout).
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::waitForReplicasToSeeParts");
    const bool only_active = sync_level == 3;
    const Int64 inactive_timeout = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    const time_t start = time(nullptr);

    /// Without partitions: one question about the whole view.
    std::vector<std::vector<WaitForPartsQuestion>> questions(1);
    for (const auto & [partition_id, mzxid] : partition_targets)
    {
        if (questions.back().size() == MAX_WAIT_FOR_PARTS_QUESTIONS)
            questions.emplace_back();
        questions.back().push_back({partition_id, mzxid});
    }

    /// The replicas that already answered READY, by (name, host mzxid): a host that changed (the replica restarted) is asked
    /// again (agy M3).
    std::map<String, int64_t> done;
    UInt64 backoff_ms = 50;
    std::unique_ptr<ThreadPool> pool;
    for (bool first = true;; first = false)
    {
        if (shutdown_called || partial_shutdown_event.tryWait(0))
            throw Exception(ErrorCodes::ABORTED, "The table is shut down while waiting");
        if (auto element = query_context->getProcessListElementSafe())
            element->checkTimeLimit();

        auto zookeeper = getZooKeeper();
        auto replicas = replica_set.get(zookeeper, /*fresh=*/ first);   /// Then the watches keep it.

        std::vector<const SharedMergeTreeReplicaSet::Replica *> targets;
        bool unfinished_inactive = false;
        for (const auto & replica : replicas->replicas)
        {
            if (replica.name == replica_name)
                continue;   /// The local wait already happened.
            if (replica.active)
            {
                if (replica.has_host)
                {
                    auto it = done.find(replica.name);
                    if (it == done.end() || it->second != replica.host_stat.mzxid)
                        targets.push_back(&replica);
                }
                else
                    unfinished_inactive = true;   /// Online but no host yet: not inactive.
                continue;
            }
            done.erase(replica.name);
            if (only_active)
                continue;
            if (inactive_timeout == 0)
                throw Exception(ErrorCodes::UNFINISHED, "Replica {} is inactive and replication_wait_for_inactive_replica_timeout is 0", replica.name);
            if (inactive_timeout < 0)
            {
                unfinished_inactive = true;   /// Wait forever.
                continue;
            }
            if (time(nullptr) - start >= inactive_timeout)
                throw Exception(ErrorCodes::UNFINISHED, "Timeout exceeded while waiting for inactive replica {}", replica.name);
            unfinished_inactive = true;
        }

        bool all_ready = !unfinished_inactive;
        /// All of them at once (design 5.7): each question waits on the other side until the replica is ready, or for some time.
        std::vector<UInt8> ready(targets.size(), 0);
        auto ask = [&](size_t i)
        {
            try
            {
                ready[i] = std::ranges::all_of(questions, [&](const auto & batch)
                {
                    return SharedMergeTreeWaitForPartsEndpoint::ask(
                        *this, fs::path(zookeeper_path) / "replicas" / targets[i]->name, ReplicatedMergeTreeAddress(targets[i]->host),
                        target_view_zxid, batch);
                });
            }
            catch (...)
            {
                /// Online but the HTTP request failed: not inactive, not success; exponential backoff (design 5.7).
                tryLogCurrentException(log, fmt::format("Cannot ask replica {} whether it sees the parts", targets[i]->name), LogsLevel::debug);
            }
        };
        if (targets.size() == 1)
            ask(0);
        else if (!targets.empty())
        {
            if (!pool)
                pool = std::make_unique<ThreadPool>(
                    CurrentMetrics::SharedMergeTreeThreads, CurrentMetrics::SharedMergeTreeThreadsActive,
                    CurrentMetrics::SharedMergeTreeThreadsScheduled, std::min(targets.size(), MAX_WAIT_FOR_PARTS_THREADS));
            ThreadPoolCallbackRunnerLocal<void> runner(*pool, ThreadName::MERGETREE_FETCH);
            for (size_t i = 0; i < targets.size(); ++i)
                runner.enqueueAndKeepTrack([&ask, i] { ask(i); });
            runner.waitForAllToFinishAndRethrowFirstError();
        }
        for (size_t i = 0; i < targets.size(); ++i)
        {
            if (ready[i])
                done[targets[i]->name] = targets[i]->host_stat.mzxid;
            else
                all_ready = false;
        }
        if (all_ready)
            return;
        sleepForMilliseconds(backoff_ms);
        backoff_ms = std::min(backoff_ms * 2, UInt64{1000});
    }
}

void StorageSharedMergeTree::restartReplica(ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::restartReplica");
    /// Design 5.11.8: SYSTEM RESTART REPLICA = partialShutdown + re-activate + a complete update, not detach + attach. The
    /// forced restart (setReadonly + shutdown + re-activation with a new is_active generation) runs synchronously (agy M1).
    if (auto element = query_context->getProcessListElementSafe())
        element->checkTimeLimit();
    if (restarting_thread.restart() != 0)
        return;   /// Re-activated synchronously.
    /// flushAndPrepareForShutdown() stops the restarting thread before shutdown_called is set.
    if (shutdown_called || shutdown_prepared_called)
        throw Exception(ErrorCodes::ABORTED, "The table is shut down while restarting the replica");
    /// As RMT (InterpreterSystemQuery::tryRestartReplica returns after startup() even if the activation failed): the restart
    /// attempt is done, not the activation. The table stays readonly (shown in system.replicas) and the restarting thread
    /// retries in the background.
    LOG_INFO(log, "The replica was restarted but not activated; it stays readonly and the restarting thread retries");
}

void StorageSharedMergeTree::waitLoadingParts(ContextPtr query_context)
{
    /// Design 7.1: the base async loader is not the SMT loader. Wait for the startup loading of the parts updater to finish
    /// once (parts_loaded_once and a complete view applied), on top of the base wait. Cancellable, and it does not busy-trigger
    /// the updater (agy M4).
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::waitLoadingParts");
    MergeTreeData::waitForOutdatedPartsToBeLoaded();
    parts_updater.trigger();
    while (true)
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shut down while waiting for loading parts");
        if (auto element = query_context->getProcessListElementSafe())
            element->checkTimeLimit();
        if (parts_loaded_once.load() && parts_updater.getAppliedViewZxid() > 0)
            return;
        sleepForMilliseconds(50);
    }
}

}
