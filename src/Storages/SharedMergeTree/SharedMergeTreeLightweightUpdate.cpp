#include <Storages/StorageSharedMergeTree.h>

#include <Storages/SharedMergeTree/DatabaseDDLOperations.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSinkPatch.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsLock.h>
#include <Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Core/Settings.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Common/Stopwatch.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <base/sleep.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool update_sequential_consistency;
    extern const SettingsSeconds receive_timeout;
}

namespace FailPoints
{
    extern const char smt_lightweight_update_sleep_after_block_allocation[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int NOT_IMPLEMENTED;
    extern const int TIMEOUT_EXCEEDED;
}

void StorageSharedMergeTree::LightweightUpdateHolder::reset()
{
    if (single)
    {
        single.reset();
    }
    if (all)
    {
        all.reset();
    }
    lock.reset();
    block_numbers.clear();
    instances.clear();
}

void StorageSharedMergeTree::markUpdateBlockNumbersUnlocked(LightweightUpdateHolder & holder) const
{
    if (holder.single)
        holder.single->assumeUnlocked();
    if (holder.all)
        holder.all->assumeUnlocked();
    holder.single.reset();
    holder.all.reset();
}

StorageSharedMergeTree::MutationBlockNumbers StorageSharedMergeTree::allocateUpdateBlockNumbers(
    const MutationCommands & commands, ContextPtr query_context, const zkutil::ZooKeeperPtr & zookeeper) const
{
    /// As allocateMutationBlockNumbers (design 5.7) with the Op::Update lock data (design 5.9).
    MutationBlockNumbers result;
    const std::set<String> affected = getPartitionIdsAffectedByCommands(commands, query_context);
    const String lock_data = serializeCommittingBlockOpToString(CommittingBlock::Op::Update);
    const fs::path block_numbers_path = fs::path(zookeeper_path) / "block_numbers";
    if (affected.size() == 1)
    {
        const auto & partition_id = *affected.begin();
        result.single = allocateBlockNumber(partition_id, ZooKeeperWithFaultInjection::createInstance(0, 0, zookeeper, "lightweight_update", log.load()), {}, lock_data);
        if (!result.single->isLocked())
            throw Exception(ErrorCodes::ABORTED, "Cannot allocate a block number in partition {}", partition_id);
        result.block_numbers[partition_id] = result.single->getNumber();
    }
    else
    {
        result.all.emplace(block_numbers_path, "block-", "", lock_data, *zookeeper);
        for (const auto & lock : result.all->getLocks())
        {
            if (lock.partition_id.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
                continue;
            if (affected.empty() || affected.contains(lock.partition_id))
                result.block_numbers[lock.partition_id] = lock.number;
        }
    }
    Strings partition_ids;
    Strings paths;
    for (const auto & [partition_id, _] : result.block_numbers)
    {
        partition_ids.push_back(partition_id);
        paths.push_back(block_numbers_path / partition_id);
    }
    auto stats = zookeeper->exists(paths);
    for (size_t i = 0; i < partition_ids.size(); ++i)
    {
        if (stats[i].error != Coordination::Error::ZOK)
            throw Exception(ErrorCodes::ABORTED, "Partition {} was removed while an update took its block number", partition_ids[i]);
        result.instances[partition_ids[i]] = stats[i].stat.czxid;
    }
    return result;
}

namespace
{

/// Waits until no committing block with a number below the update's block number is left in the affected partitions
/// (update_sequential_consistency, design 5.9; as R:8764-8800). Op::Update locks are never waited for: two concurrent
/// updates would otherwise wait for each other forever (auto/async).
void waitForCommittingOpsToFinish(
    StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper,
    const std::map<String, Int64> & block_numbers, ContextPtr context)
{
    std::optional<PartitionIdsHint> hint = PartitionIdsHint{};
    for (const auto & [partition_id, _] : block_numbers)
        hint->insert(partition_id);
    auto zookeeper_ptr = zookeeper;
    const UInt64 timeout_ms = static_cast<UInt64>(context->getSettingsRef()[Setting::receive_timeout].totalMilliseconds());
    Stopwatch watch;
    while (true)
    {
        if (storage.shutdown_called || storage.partial_shutdown_event.tryWait(0))
            throw Exception(ErrorCodes::ABORTED, "The table is shut down while a lightweight update waits");
        if (auto element = context->getProcessListElementSafe())
            element->checkTimeLimit();

        auto committing = getCommittingBlocks(zookeeper_ptr, storage.zookeeper_path, hint, /*with_data=*/ true);
        bool done = true;
        for (const auto & [partition_id, number] : block_numbers)
        {
            auto it = committing.find(partition_id);
            if (it == committing.end())
                continue;
            for (const auto & block : it->second)
                if (block.number < number && block.number >= 0 && block.op != CommittingBlock::Op::Update)
                {
                    done = false;
                    break;
                }
            if (!done)
                break;
        }
        if (done)
            break;
        if (watch.elapsedMilliseconds() > timeout_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timed out waiting for the earlier writes and mutations of a lightweight update");
        sleepForMilliseconds(50);
    }
}

}

QueryPipeline StorageSharedMergeTree::updateLightweight(const MutationCommands & commands, ContextPtr query_context)
{
    try
    {
        return updateLightweightInTask(commands, query_context);
    }
    catch (...)
    {
        leaveDatabaseTask(query_context, /*committed=*/ false);   /// The sink commits.
    }
}

QueryPipeline StorageSharedMergeTree::updateLightweightInTask(const MutationCommands & commands, const ContextPtr & query_context)
{
    /// As StorageReplicatedMergeTree::updateLightweight (R:8764-8800), with the shared Keeper publish of the patch parts
    /// (SharedMergeTreeSinkPatch).
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::updateLightweight");
    assertNotReadonly();

    auto zookeeper = getZooKeeper();
    auto context_copy = Context::createCopy(query_context);

    LightweightUpdateHolder holder;
    holder.zookeeper = zookeeper;
    holder.database_ddl = DatabaseDDLOperations::create(query_context, *this);
    holder.lock = getLockForLightweightUpdateInKeeper(commands, query_context, zookeeper, zookeeper_path);
    auto block_numbers = allocateUpdateBlockNumbers(commands, query_context, zookeeper);
    holder.block_numbers = block_numbers.block_numbers;
    holder.instances = block_numbers.instances;
    holder.single = std::move(block_numbers.single);
    holder.all = std::move(block_numbers.all);
    for (const auto & [partition_id, _] : holder.block_numbers)
    {
        Coordination::Stat parts_stat;
        if (zookeeper->exists(fs::path(zookeeper_path) / "parts" / partition_id, &parts_stat))
            holder.orig_parts_czxids[partition_id] = parts_stat.czxid;
    }

    fiu_do_on(FailPoints::smt_lightweight_update_sleep_after_block_allocation, { sleepForMilliseconds(3000); });

    if (query_context->getSettingsRef()[Setting::update_sequential_consistency])
        waitForCommittingOpsToFinish(*this, zookeeper, holder.block_numbers, query_context);

    /// The rows at block numbers above this update's block number are not updated (design 5.9, 03100_lwu_13): the update
    /// reads only up to its own block number in every affected partition (R:8773-8778).
    auto partitions = std::make_shared<PartitionIdToMaxBlock>(holder.block_numbers.begin(), holder.block_numbers.end());
    context_copy->setPartitionIdToMaxBlock(getStorageID().uuid, std::move(partitions));
    context_copy->setSetting("max_parallel_replicas", Field(1));
    context_copy->setSetting("ignore_cold_parts_seconds", Field(0));
    context_copy->setSetting("prefer_warmed_unmerged_parts_seconds", Field(0));

    /// The snapshot of the shared storage taken before the wait may predate the writes that arrived during it.
    discardSharedStorageSnapshot(context_copy);

    /// The target version is read first (agy M2): the version whose partition-command boundaries the view must have applied
    /// before the calculation reads the local parts.
    Coordination::Stat target_alter_stat;
    zookeeper->get(fs::path(zookeeper_path) / "alter_partition_version", &target_alter_stat);
    const Int32 target_version = target_alter_stat.version;

    /// Make the local view current (design 5.9). With update_sequential_consistency an earlier INSERT or mutation must be in
    /// the view, so this is unconditional (R:8753); otherwise loop until the view has applied the target version.
    if (query_context->getSettingsRef()[Setting::update_sequential_consistency])
    {
        parts_updater.updateFromKeeper();
    }
    else
    {
        while (applied_alter_partition_version.load() < target_version && !shutdown_called && !partial_shutdown_event.tryWait(0))
            parts_updater.updateFromKeeper();
    }
    mutations.update(zookeeper, {});

    /// The version checked at the publish is the one the local view has actually applied, never a version re-read after the
    /// sync (it could be newer than the view) (agy M2).
    holder.alter_partition_version = applied_alter_partition_version.load();

    auto [pipeline, patch_metadata] = updateLightweightImpl(commands, context_copy, &holder.metadata_version);
    /// holder.metadata_version is the exact base-table snapshot used above, not the newest Keeper structure or patch structure.

    auto sink = std::make_shared<SharedMergeTreeSinkPatch>(*this, std::move(patch_metadata), std::move(holder), commands, context_copy);
    pipeline.complete(std::move(sink));
    return std::move(pipeline);
}

bool StorageSharedMergeTree::retryLightweightUpdateOnce(
    const MutationCommands & commands, const ContextPtr & query_context, LightweightUpdateHolder & holder)
{
    /// The settings may have changed since the statement began.
    assertNotReadonly();
    auto zookeeper = holder.zookeeper;

    /// 1. New block numbers and the instances of the original partitions, in the same order as the first attempt (agy M2).
    auto block_numbers = allocateUpdateBlockNumbers(commands, query_context, zookeeper);
    holder.block_numbers = block_numbers.block_numbers;
    holder.instances = block_numbers.instances;
    holder.single = std::move(block_numbers.single);
    holder.all = std::move(block_numbers.all);
    holder.orig_parts_czxids.clear();
    for (const auto & [partition_id, _] : holder.block_numbers)
    {
        Coordination::Stat parts_stat;
        if (zookeeper->exists(fs::path(zookeeper_path) / "parts" / partition_id, &parts_stat))
            holder.orig_parts_czxids[partition_id] = parts_stat.czxid;
    }

    /// 2. The same wait as the first attempt.
    if (query_context->getSettingsRef()[Setting::update_sequential_consistency])
        waitForCommittingOpsToFinish(*this, zookeeper, holder.block_numbers, query_context);

    /// 3. Sync the local view to the target version, as updateLightweight does (agy M2).
    Coordination::Stat target_alter_stat;
    zookeeper->get(fs::path(zookeeper_path) / "alter_partition_version", &target_alter_stat);
    const Int32 target_version = target_alter_stat.version;
    if (query_context->getSettingsRef()[Setting::update_sequential_consistency])
    {
        parts_updater.updateFromKeeper();
    }
    else
    {
        while (applied_alter_partition_version.load() < target_version && !shutdown_called && !partial_shutdown_event.tryWait(0))
            parts_updater.updateFromKeeper();
    }
    mutations.update(zookeeper, {});

    /// 4. The versions checked at the publish are the ones the calculation actually used (agy M2).
    holder.alter_partition_version = applied_alter_partition_version.load();

    /// 5. After the sync, the source partitions must still have a base part the update would touch (agy M2): all gone -> abort.
    {
        std::set<String> updatable;
        for (const auto & part : getDataPartsVectorForInternalUsage({MergeTreeDataPartState::Active}, {MergeTreeData::DataPartKind::Regular}))
        {
            auto it = holder.block_numbers.find(part->info.getPartitionId());
            if (it != holder.block_numbers.end() && part->info.getDataVersion() < it->second)
                updatable.insert(part->info.getPartitionId());
        }
        if (updatable.empty())
            return false;
    }

    /// Its own query context without a cache (as MergeTreeCommitOrderSource): the current structure and parts, not those the query
    /// remembers. The cache is read from the query context, not from the copy.
    auto context_copy = Context::createCopy(query_context);
    context_copy->makeQueryContext();
    context_copy->setQueryMetadataCache(nullptr);
    auto partitions = std::make_shared<PartitionIdToMaxBlock>(holder.block_numbers.begin(), holder.block_numbers.end());
    context_copy->setPartitionIdToMaxBlock(getStorageID().uuid, std::move(partitions));
    context_copy->setSetting("max_parallel_replicas", Field(1));
    context_copy->setSetting("ignore_cold_parts_seconds", Field(0));
    context_copy->setSetting("prefer_warmed_unmerged_parts_seconds", Field(0));
    auto [pipeline, patch_metadata] = updateLightweightImpl(commands, context_copy, &holder.metadata_version);
    auto sink = std::make_shared<SharedMergeTreeSinkPatch>(*this, std::move(patch_metadata), std::move(holder), commands, context_copy, /*allow_retry=*/ true);
    pipeline.complete(std::move(sink));
    CompletedPipelineExecutor executor(pipeline);
    executor.execute();
    return true;
}

}
