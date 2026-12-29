#include <Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/ConstructFuturePart.h>
#include <Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/thread_local_rng.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeMergeMutationAssignmentAttempt;
    extern const Event SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo;
    extern const Event SharedMergeTreeMergeMutationAssignmentFailedWithConflict;
    extern const Event SharedMergeTreeMergeMutationAssignmentSuccessful;
    extern const Event SharedMergeTreeMergeSelectingTaskMicroseconds;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 merge_selecting_sleep_ms;
    extern const MergeTreeSettingsUInt64 number_of_partitions_to_consider_for_merge;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsBool shared_merge_tree_disable_merges_and_mutations_assignment;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_range_for_merge_window_size;
    extern const MergeTreeSettingsBool shared_merge_tree_enable_coordinated_merges;
    extern const MergeTreeSettingsFloat shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations;
}

namespace FailPoints
{
    extern const char smt_force_takeover_predicate_true[];
    extern const char smt_merge_selecting_task_max_part_size[];
    extern const char smt_merge_selecting_task_pause_when_scheduled[];
    extern const char smt_takeover_fake_hardware_error_after_set[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The parts of the virtual parts and the results of their intentions (the sources of an intention are covered by it).
ActiveDataPartSet buildVirtualParts(const VirtualParts::Partitions & partitions, MergeTreeDataFormatVersion format_version)
{
    ActiveDataPartSet set(format_version);
    for (const auto & [_, partition] : partitions)
    {
        for (const auto & [name, _] : partition.records)
        {
            String part_name = MergeMutateIntention::isIntention(name) ? name.substr(strlen(MergeMutateIntention::PREFIX)) : name;
            if (MergeTreePartInfo::tryParsePartName(part_name, format_version))
                set.tryAdd(part_name);
        }
    }
    return set;
}

/// The merge predicate of the design (5.5): the order of reads is the one of the proof in DistributedMergePredicate.
class SharedMergeTreeMergePredicate final : public DistributedMergePredicate<ActiveDataPartSet, SharedMergeTreeMutations::MergeState>
{
public:
    SharedMergeTreeMergePredicate(StorageSharedMergeTree & storage, zkutil::ZooKeeperPtr zookeeper, std::optional<PartitionIdsHint> hint)
        : DistributedMergePredicate(std::move(hint))
        , storage_mutations(storage.mutations)
    {
        for (const auto & patch : storage.getPatchPartsVectorForInternalUsage())
            patch_metadata_versions[patch->name] = patch->getMetadataVersion();
        /// 1. A copy of the current virtual parts.
        prev_virtual_parts = std::make_shared<ActiveDataPartSet>(buildVirtualParts(storage.parts_updater.getVirtualParts(), storage.format_version));
        /// 2. The committing block numbers (with the data: Op::Update locks must be told apart from NewPart / Mutation).
        committing_blocks = std::make_shared<CommittingBlocks>(getCommittingBlocks(zookeeper, storage.zookeeper_path, partition_ids_hint, /*with_data=*/ true));
        /// 3. Fresh virtual parts: the candidate partitions and their patch partitions are read from Keeper directly (design
        ///    5.5, O2-5; design 5.9, agy M1/M5). This replica's own view is not changed here (SYSTEM STOP VIRTUAL PARTS UPDATE
        ///    keeps it as it is).
        virtual_parts = std::make_shared<ActiveDataPartSet>(storage.format_version);
        Strings partitions(partition_ids_hint->begin(), partition_ids_hint->end());
        {
            /// Both directions (agy M4): the patch partitions of the candidate original partitions, and the original partition
            /// of a candidate patch partition (so data_versions_by_partition has the base parts' versions).
            Strings extra;
            std::set<String> orig;
            for (const auto & id : partitions)
            {
                if (isPatchPartitionId(id))
                    extra.push_back(getOriginalPartitionIdOfPatch(id));
                else
                    orig.insert(id);
            }
            for (const auto & child : zookeeper->getChildren(fs::path(storage.zookeeper_path) / "parts"))
                if (isPatchPartitionId(child) && orig.contains(getOriginalPartitionIdOfPatch(child)))
                    extra.push_back(child);
            partitions.insert(partitions.end(), extra.begin(), extra.end());
        }
        Strings paths;
        for (const auto & partition_id : partitions)
            paths.push_back(fs::path(storage.zookeeper_path) / "parts" / partition_id);
        auto children = zookeeper->tryGetChildren(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (children[i].error == Coordination::Error::ZNONODE)
                continue;
            if (children[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(children[i].error, paths[i]);
            for (const auto & name : children[i].names)
            {
                String part_name = MergeMutateIntention::isIntention(name) ? name.substr(strlen(MergeMutateIntention::PREFIX)) : name;
                if (MergeTreePartInfo::tryParsePartName(part_name, storage.format_version))
                    virtual_parts->tryAdd(part_name);
            }
        }
        /// 4. The mutation view (design 5.7): read after the committing blocks, in the same phase as the fresh virtual parts
        ///    (DistributedMergePredicate.h:58-75). The entries are refreshed from Keeper first (agy M1): update() only
        ///    refreshes the mutations, it does not apply the structure nor touch the parts updater cache, so a mutation whose
        ///    part is already loaded is not missed.
        storage.mutations.update(zookeeper, {});
        merge_state = storage.mutations.getMergeState();
        /// 5. The patches and the data versions of the original parts (design 5.9, DistributedMergePredicate.h:139-148,
        ///    170-178, 220-225).
        {
            /// The drop ranges of the original partitions (agy M4.2) are the fake MAX_LEVEL parts read together with the fresh
            /// virtual parts above. A patch whose data version is at or below a drop range's max_block is covered by it and
            /// must not be applied on merge; after removing every such patch no patch merge can span a drop range.
            std::vector<MergeTreePartInfo> regular_infos;
            for (const auto & info : virtual_parts->getPartInfos())
            {
                if (info.isFakeDropRangePart())
                    drop_ranges[info.getPartitionId()].push_back(info);
                else if (!info.isPatch())
                    regular_infos.push_back(info);
            }
            /// The patches applied on merge (patches_by_partition) are only filtered by the drop ranges: several regular merges
            /// may apply the same patch, so a patch referenced by one active merge is still applied by another (agy M3).
            auto patch_infos = virtual_parts->getPatchPartInfos();
            std::erase_if(patch_infos, [&](const MergeTreePartInfo & info)
            {
                auto it = drop_ranges.find(info.getOriginalPartitionId());
                return it != drop_ranges.end()
                    && std::ranges::any_of(it->second, [&](const auto & range) { return info.getDataVersion() <= range.max_block; });
            });
            if (!patch_infos.empty())
                data_versions_by_partition = getDataVersionsByPartition(regular_infos);
            patches_by_partition = getPatchPartsByPartition(patch_infos, *committing_blocks.get());
            /// A patch referenced by an active merge intention must not itself be merged away meanwhile (agy M3, canUsePart).
            referenced_patches = storage.patchesReferencedByActiveMerges();
        }

        prev_virtual_parts_ptr = prev_virtual_parts.get();
        virtual_parts_ptr = virtual_parts.get();
        committing_blocks_ptr = committing_blocks.get();
        mutations_state_ptr = merge_state.get();
    }

    std::expected<void, PreformattedMessage> canUsePart(const MergeTreeDataPartPtr & part) const
    {
        /// A patch part that is referenced by an active merge intention, or covered by a drop range of its original partition,
        /// must not itself be merged (agy M3): the reference protection and the drop-range filter act on the patch-patch merge
        /// through canUsePart, not only on patches_by_partition.
        if (part->info.isPatch())
        {
            if (referenced_patches.contains(part->name))
                return std::unexpected(PreformattedMessage::create("Patch part {} is referenced by an active merge intention", part->name));
            auto it = drop_ranges.find(part->info.getOriginalPartitionId());
            if (it != drop_ranges.end()
                && std::ranges::any_of(it->second, [&](const auto & range) { return part->info.getDataVersion() <= range.max_block; }))
                return std::unexpected(PreformattedMessage::create("Patch part {} is covered by a drop range of its original partition", part->name));
        }
        return canUsePartInMerges(part->name, part->info);
    }

    std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const override
    {
        /// The merged patch keeps the columns of the sources and one structure version: the same ALTERs must be ahead of both.
        if (left.info.isPatch())
        {
            auto left_version = patch_metadata_versions.find(left.name);
            auto right_version = patch_metadata_versions.find(right.name);
            if (left_version == patch_metadata_versions.end() || right_version == patch_metadata_versions.end())
                return std::unexpected(PreformattedMessage::create("The structure version of patch part {} or {} is not known", left.name, right.name));
            const auto [min, max] = std::minmax(left_version->second, right_version->second);
            if (min != max && storage_mutations.hasStructureCommandsBetween(min, max))
                return std::unexpected(PreformattedMessage::create("Patch parts {} and {} have different structures", left.name, right.name));
        }
        return DistributedMergePredicate::canMergeParts(left, right);
    }

private:
    const SharedMergeTreeMutations & storage_mutations;
    std::map<String, Int32> patch_metadata_versions;
    std::shared_ptr<ActiveDataPartSet> prev_virtual_parts;
    std::shared_ptr<ActiveDataPartSet> virtual_parts;
    std::shared_ptr<CommittingBlocks> committing_blocks;
    std::shared_ptr<const SharedMergeTreeMutations::MergeState> merge_state;
    std::set<String> referenced_patches;                          /// Patch parts referenced by active merge intentions.
    std::map<String, std::vector<MergeTreePartInfo>> drop_ranges; /// Drop ranges (fake MAX_LEVEL parts) by original partition.
};

using SharedMergeTreeMergePredicatePtr = std::shared_ptr<const SharedMergeTreeMergePredicate>;

/// Up to `count` partitions, picked at random with the number of local active parts as the weight (design 5.5, way A, 1;
/// the name of pickWeightedRandomPartitions; the weight follows the description of the setting: the parts that can be merged).
/// A partition with one part can only have a TTL merge: it is skipped unless the table has TTL.
PartitionIdsHint pickWeightedRandomPartitions(const MergeTreeData::DataPartsVector & parts, size_t count, bool has_ttl)
{
    std::map<String, size_t> parts_in_partition;
    for (const auto & part : parts)
        ++parts_in_partition[part->info.getPartitionId()];
    std::vector<std::pair<String, size_t>> candidates;
    for (const auto & [partition_id, number] : parts_in_partition)
        if (partitionCanBeMerged(number, has_ttl))
            candidates.emplace_back(partition_id, number);

    PartitionIdsHint picked;
    if (candidates.size() <= count)
    {
        for (auto & [partition_id, _] : candidates)
            picked.insert(std::move(partition_id));
        return picked;
    }
    /// Weighted sampling without replacement: the `count` largest keys u^(1/w) (Efraimidis-Spirakis).
    std::vector<std::pair<double, size_t>> keys;
    auto & rng = thread_local_rng;
    std::uniform_real_distribution<double> uniform(0.0, 1.0);
    for (size_t i = 0; i < candidates.size(); ++i)
        keys.emplace_back(std::pow(uniform(rng), 1.0 / static_cast<double>(candidates[i].second)), i);
    std::partial_sort(keys.begin(), keys.begin() + count, keys.end(), std::greater<>());
    for (size_t i = 0; i < count; ++i)
        picked.insert(candidates[keys[i].second].first);
    return picked;
}

/// The local active parts, split into ranges by the predicate (as ReplicatedMergeTreePartsCollector).
class SharedMergeTreePartsCollector final : public IPartsCollector
{
public:
    SharedMergeTreePartsCollector(const StorageSharedMergeTree & storage_, SharedMergeTreeMergePredicatePtr predicate_, bool postpone_locally_merged_)
        : storage(storage_), predicate(std::move(predicate_)), postpone_locally_merged(postpone_locally_merged_) {}

private:
    MergeTreeDataPartsVector collect() const
    {
        return storage.getDataPartsVectorForInternalUsage({MergeTreeData::DataPartState::Active}, {MergeTreeData::DataPartKind::Regular, MergeTreeData::DataPartKind::Patch});
    }

    auto check() const
    {
        return [this, merge_predicate = predicate](const MergeTreeDataPartPtr & part) -> std::expected<void, PreformattedMessage>
        {
            /// G09: the local way-A selection does not pick a part this replica merged recently (within its postpone window),
            /// so another replica may fetch it and run the next merge. OPTIMIZE and the coordinator filter are exempt.
            UInt64 remaining = 0;
            if (postpone_locally_merged && storage.remainingPostponeForLocallyMergedPart(part->info.getPartitionId(), part->name, remaining))
                return std::unexpected(PreformattedMessage::create("Part {} was just merged locally and is postponed", part->name));
            return merge_predicate->canUsePart(part);
        };
    }

public:

    CollectedPartsRanges grabAllPossibleRanges(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::optional<PartitionIdsHint> & partitions_hint,
        LogSeriesLimiter & series_log) const override
    {
        auto parts = filterByPartitions(collect(), partitions_hint);
        auto partitions_stats = calculateStatisticsForParts(parts, current_time);
        auto ranges = splitRangeByPredicate(std::move(parts), check(), series_log);
        return {constructPartsRanges(std::move(ranges), metadata_snapshot, storage_policy, current_time), std::move(partitions_stats)};
    }

    std::expected<PartsRange, PreformattedMessage> grabAllPartsInsidePartition(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::string & partition_id) const override
    {
        auto parts = filterByPartitions(collect(), PartitionIdsHint{partition_id});
        if (auto result = checkAllPartsSatisfyPredicate(parts, check()); !result)
            return std::unexpected(std::move(result.error()));
        auto ranges = constructPartsRanges({std::move(parts)}, metadata_snapshot, storage_policy, current_time);
        chassert(ranges.size() == 1);
        return std::move(ranges.front());
    }

private:
    const StorageSharedMergeTree & storage;
    SharedMergeTreeMergePredicatePtr predicate;
    /// G09: filter the parts this replica merged recently. Off for OPTIMIZE and for the coordinator (way B): the coordinator
    /// must not filter the whole table by the postpone state of one replica.
    bool postpone_locally_merged = false;
};

}

SharedMergeTreeMergeSelectingTask::SharedMergeTreeMergeSelectingTask(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (SharedMergeTreeMergeSelectingTask)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ run(); });
    task->deactivate();
}

void SharedMergeTreeMergeSelectingTask::start()
{
    task->activateAndSchedule();
}

void SharedMergeTreeMergeSelectingTask::stop()
{
    task->deactivate();
}

void SharedMergeTreeMergeSelectingTask::trigger()
{
    task->schedule();
}

void SharedMergeTreeMergeSelectingTask::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMergeSelectingTask");
    /// As rmt_merge_selecting_task_pause_when_scheduled in StorageReplicatedMergeTree::mergeSelectingTask.
    FailPointInjection::pauseFailPoint(FailPoints::smt_merge_selecting_task_pause_when_scheduled);
    const auto settings = storage.getSettings();
    try
    {
        storage.retryPendingIntentionReleases();
        if (!storage.is_readonly)
            releaseOwnLeftIntentions();
        /// SYSTEM STOP MERGES stops this replica only (02440); the setting stops assignments and takeovers (design 5.5).
        if (!storage.is_readonly && !storage.isReadonlyBySetting() && !storage.merger_mutator.merges_blocker.isCancelled()
            && !(*settings)[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment])
        {
            takeOverIntentions();
            /// Way B: the merges come from the coordinator (design 5.5; only the selection of way A stops).
            if (!(*settings)[MergeTreeSetting::shared_merge_tree_enable_coordinated_merges])
            {
                size_t claimed = selectAndClaim();
                /// Part mutations after merges (as RMT's merge selecting task); with way B the coordinator assigns them.
                claimed += selectAndClaimMutations();
                if (claimed)
                    storage.background_operations_assignee.trigger();
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to assign merges");
    }
    task->scheduleAfter((*settings)[MergeTreeSetting::merge_selecting_sleep_ms]);
}

std::expected<MergeSelectorChoices, SelectMergeFailure> SharedMergeTreeMergeSelectingTask::select(
    const std::optional<String> & partition_id, bool final, bool optimize_skip_merged_partitions, bool for_optimize,
    std::optional<IMergeSelector::RangeFilter> coordinator_filter, size_t requests, std::optional<UInt64> max_source_parts_bytes_override)
{
    auto zookeeper = storage.getZooKeeper();
    const auto settings = storage.getSettings();
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    PartitionIdsHint partitions_hint;
    if (partition_id)
        partitions_hint.insert(*partition_id);
    else
        partitions_hint = pickWeightedRandomPartitions(
            storage.getDataPartsVectorForInternalUsage({MergeTreeData::DataPartState::Active}, {MergeTreeData::DataPartKind::Regular, MergeTreeData::DataPartKind::Patch}),
            (*settings)[MergeTreeSetting::number_of_partitions_to_consider_for_merge], metadata_snapshot->hasAnyTTL());
    if (partitions_hint.empty())
        return std::unexpected(SelectMergeFailure{.reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create("No partition has parts to merge")});

    auto predicate = std::make_shared<const SharedMergeTreeMergePredicate>(storage, zookeeper, partitions_hint);
    auto collector = std::make_shared<const SharedMergeTreePartsCollector>(
        storage, predicate, /*postpone_locally_merged=*/ !for_optimize && !coordinator_filter.has_value());

    if (partition_id)
        return storage.merger_mutator.selectAllPartsToMergeWithinPartition(
            metadata_snapshot, collector, predicate, *partition_id, final, optimize_skip_merged_partitions);

    UInt64 max_source_parts_bytes = max_source_parts_bytes_override.value_or(CompactionStatistics::getMaxSourcePartsBytesForMerge(storage));
    UInt64 max_result_rows = CompactionStatistics::getMaxResultPartRowsCount(storage);
    if (max_source_parts_bytes == 0)
        return std::unexpected(SelectMergeFailure{.reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create("Current value of max_source_parts_bytes is zero")});

    /// A range is tried only by the replicas that the rendezvous hash picks for its window of block numbers (design 5.5).
    /// Not for OPTIMIZE: the query asks this replica for a merge (aggressive, as RMT's OPTIMIZE without FINAL).
    IMergeSelector::RangeFilter range_filter;
    const size_t replicas_per_range = (*settings)[MergeTreeSetting::shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range];
    const Int64 window_size = (*settings)[MergeTreeSetting::shared_merge_tree_range_for_merge_window_size];
    Strings active_replicas;
    if (coordinator_filter)
        range_filter = std::move(*coordinator_filter);
    else if (replicas_per_range && !for_optimize)
        active_replicas = storage.getActiveReplicas(zookeeper);
    if (!coordinator_filter && replicas_per_range && active_replicas.size() > replicas_per_range)
    {
        range_filter = [replicas = std::move(active_replicas), replicas_per_range, window_size, me = storage.replica_name](PartsRangeView range)
        {
            const auto & first = range.front().info;
            const String window = first.getPartitionId() + "_" + std::to_string(first.min_block / window_size);
            if (auto rank = SharedMergeTreeReplicaSet::getRendezvousRank(window, replicas, me); rank && *rank < replicas_per_range)
                return true;
            return false;
        };
    }

    bool merge_with_ttl_allowed = storage.getTotalMergesWithTTLInMergeList() < (*settings)[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool];
    return storage.merger_mutator.selectPartsToMerge(
        collector,
        predicate,
        MergeSelectorApplier(std::vector<MergeConstraint>(std::max<size_t>(1, requests), MergeConstraint{max_source_parts_bytes, max_result_rows}),
            merge_with_ttl_allowed, /*aggressive=*/ for_optimize, std::move(range_filter), storage.getStorageID()),
        partitions_hint);
}

size_t SharedMergeTreeMergeSelectingTask::selectAndClaim()
{
    std::lock_guard lock(select_mutex);
    if (!storage.canClaimMoreMerges())
        return 0;

    ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentAttempt);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::SharedMergeTreeMergeSelectingTaskMicroseconds);

    auto choices = select(std::nullopt, /*final=*/ false, /*optimize_skip_merged_partitions=*/ false, /*for_optimize=*/ false);
    if (!choices)
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo);
        LOG_TRACE(log, "Nothing to merge: {}", choices.error().explanation.text);
        return 0;
    }

    size_t claimed = 0;
    for (const auto & choice : *choices)
    {
        auto future_part = constructFuturePart(storage, choice, {MergeTreeDataPartState::Active});
        if (!future_part)
            continue;
        if (auto claimed_intention = claim(future_part, /*deduplicate=*/ false, {}, /*cleanup=*/ false))
        {
            storage.enqueueClaimedMerge(std::move(claimed_intention));
            ++claimed;
        }
    }
    return claimed;
}

std::expected<ClaimedIntentionPtr, SelectMergeFailure> SharedMergeTreeMergeSelectingTask::selectAndClaimForOptimize(
    const std::optional<String> & partition_id, bool final, bool optimize_skip_merged_partitions,
    bool deduplicate, const Names & deduplicate_by_columns, bool cleanup)
{
    std::lock_guard lock(select_mutex);
    auto choices = select(partition_id, final, optimize_skip_merged_partitions, /*for_optimize=*/ true);
    if (!choices)
        return std::unexpected(std::move(choices.error()));   /// NOTHING_TO_MERGE is kept: OPTIMIZE treats it as done.
    /// Without a partition the selector may offer several ranges: the first one that can be claimed is merged.
    for (const auto & choice : *choices)
    {
        auto future_part = constructFuturePart(storage, choice, {MergeTreeDataPartState::Active});
        if (!future_part)
            continue;
        future_part->final = final;
        if (auto claimed = claim(future_part, deduplicate, deduplicate_by_columns, cleanup))
            return claimed;
    }
    return std::unexpected(SelectMergeFailure{.reason = SelectMergeFailure::Reason::CANNOT_SELECT,
        .explanation = PreformattedMessage::create("Another merge of these parts was assigned at the same time")});
}

std::expected<MergeSelectorChoices, SelectMergeFailure> SharedMergeTreeMergeSelectingTask::selectForCoordinator(
    size_t count, IMergeSelector::RangeFilter range_filter, UInt64 max_source_parts_bytes)
{
    return select(std::nullopt, /*final=*/ false, /*optimize_skip_merged_partitions=*/ false, /*for_optimize=*/ false,
        std::move(range_filter), count, max_source_parts_bytes);
}

FutureMergedMutatedPartPtr SharedMergeTreeMergeSelectingTask::makeMutationFuturePart(
    const MergeAssignment & mutation, const MergeTreeData::DataPartPtr & part) const
{
    /// As StorageReplicatedMergeTree::createLogEntryToMutatePart: the same block range, the mutation version of the result.
    auto future_part = std::make_shared<FutureMergedMutatedPart>();
    future_part->parts.push_back(part);
    future_part->part_info = part->info;
    future_part->part_info.mutation = mutation.mutation_version;
    future_part->name = mutation.result_name;
    future_part->part_format = part->getFormat();
    return future_part;
}

std::vector<MergeAssignment> SharedMergeTreeMergeSelectingTask::selectMutations(size_t count, const std::set<String> & busy)
{
    std::vector<MergeAssignment> result;
    if (count == 0 || !storage.mutations.hasEntries())
        return result;
    UInt64 max_source_bytes = CompactionStatistics::getMaxSourcePartBytesForMutation(storage);
    if (max_source_bytes == 0)
        return result;
    /// As rmt_merge_selecting_task_max_part_size: every part is too big for a mutation.
    fiu_do_on(FailPoints::smt_merge_selecting_task_max_part_size, { max_source_bytes = 1; });
    auto metadata_handle = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    const Int32 local_metadata_version = metadata_handle->getMetadataVersion();
    auto get_parts = [&]
    {
        return storage.getDataPartsVectorForInternalUsage({MergeTreeDataPartState::Active}, {MergeTreeData::DataPartKind::Regular});
    };

    /// G10 (partial implementation, design 2.3): the virtual parts are taken once and the partitions with a covering intention
    /// or a drop range are precomputed. The per-part check below looks the state up in these maps instead of calling
    /// partIsAssignedToBackgroundOperation(), which deep-copies the virtual partition once per part. The parts here are Regular
    /// only, so a drop range always covers them by their own partition (no patch boundary). The deep copy is gone, but the
    /// `any_of` over the covering records still runs per part: the quadratic cost is reduced, not removed.
    const auto virtual_parts = storage.parts_updater.getVirtualParts();
    std::map<String, std::vector<MergeTreePartInfo>> covering_intentions;
    std::map<String, std::vector<MergeTreePartInfo>> drop_ranges;
    for (const auto & [partition_id, partition] : virtual_parts)
        for (const auto & [name, _] : partition.records)
        {
            if (MergeMutateIntention::isIntention(name))
            {
                auto parsed_part = MergeTreePartInfo::tryParsePartName(name.substr(std::string_view(MergeMutateIntention::PREFIX).size()), storage.format_version);
                if (parsed_part)
                    covering_intentions[partition_id].push_back(*parsed_part);
            }
            else if (auto info = MergeTreePartInfo::tryParsePartName(name, storage.format_version); info && info->isFakeDropRangePart())
                drop_ranges[partition_id].push_back(*info);
        }
    auto assigned = [&](const MergeTreeData::DataPartPtr & part)
    {
        const auto & pid = part->info.getPartitionId();
        auto i = covering_intentions.find(pid);
        if (i != covering_intentions.end() && std::ranges::any_of(i->second, [&](const auto & r) { return r.contains(part->info); }))
            return true;
        auto d = drop_ranges.find(pid);
        return d != drop_ranges.end() && std::ranges::any_of(d->second, [&](const auto & r) { return r.contains(part->info); });
    };

    /// In memory only: a part that needs a mutation now. The finished entries are kept for a while, so `hasEntries()` does not
    /// mean there is something to do; it is decided by the parts, not by `is_done` (an old part attached again still needs the
    /// finished mutations). Keeper is not read when nothing does. The expected version is looked up before the background
    /// operation state: that state is precomputed above, so nothing here copies the virtual records.
    auto get_expected = [&](const MergeTreeData::DataPartPtr & part) -> std::optional<SharedMergeTreeMutations::Expected>
    {
        if (busy.contains(part->name) || part->getBytesOnDisk() > max_source_bytes)
            return {};
        auto expected = storage.mutations.getExpectedMutationVersion(part);
        if (!expected)
            return {};
        /// Under an intention (merged or mutated already) or a drop range (being removed).
        if (assigned(part))
            return {};
        /// The data part of ALTER k runs with the structure of version k exactly (ReplicatedMergeTreeAltersSequence).
        if (expected->alter_version != -1 && expected->alter_version != local_metadata_version)
            return {};
        return expected;
    };
    /// One scan collects the candidate partitions and counts the active parts per partition. Within a partition the scan stops
    /// at the first part that needs a mutation (its other parts are not checked again); a partition without any such part is
    /// checked in full. Keeper is not read when no partition is a candidate.
    std::set<String> mutation_candidates;
    std::map<String, size_t> active_parts_in_partition;
    for (const auto & part : get_parts())
    {
        const auto & pid = part->info.getPartitionId();
        ++active_parts_in_partition[pid];
        if (!mutation_candidates.contains(pid) && get_expected(part).has_value())
            mutation_candidates.insert(pid);
    }
    if (mutation_candidates.empty())
        return result;

    /// G10 (partial implementation, design 2.3): reload the merge predicate (read only the committing blocks of the candidate
    /// partitions) when the ratio of candidate partitions that can only be mutated is strictly greater than the setting. The
    /// official low-ratio implementation is unknown, so below the threshold the hint stays empty and every partition is read
    /// (correct, just more reads). The "cannot be merged" rule is the coarse `partitionCanBeMerged`, not the full definition.
    const bool has_ttl = metadata_handle->hasAnyTTL();
    size_t mutation_only = 0;
    for (const auto & partition_id : mutation_candidates)
        if (!partitionCanBeMerged(active_parts_in_partition[partition_id], has_ttl))
            ++mutation_only;

    /// An in-flight Op::Update below a mutation must finish (and its patch be applied) before the mutation executes,
    /// otherwise the patch would be silently lost (design 5.9, agy M7).
    auto zookeeper = storage.getZooKeeper();
    auto hint = makeMutationCommittingBlocksHint(mutation_only, mutation_candidates.size(),
        static_cast<double>((*storage.getSettings())[MergeTreeSetting::shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations].value),
        mutation_candidates);
    /// After the read, `hint` is the set of partitions whose locks were actually read (a partition whose read failed is erased).
    /// Decided again, after the committing blocks were read: the parts are fetched again, so what was committed meanwhile is
    /// seen (the candidate collection above only decides whether to read Keeper). A partition not in the read hint (a new
    /// candidate, or one whose read failed) is skipped until the next round; a partition in the hint without a committing block
    /// is taken as usual.
    auto committing = getCommittingBlocks(zookeeper, storage.zookeeper_path, hint, /*with_data=*/ true);
    for (const auto & part : get_parts())
    {
        if (result.size() >= count)
            break;
        if (!mutationPartitionAdmittedByReadHint(hint, part->info.getPartitionId()))
            continue;
        auto expected = get_expected(part);
        if (!expected)
            continue;
        /// No in-flight Op::Update below the mutation version in this partition (agy M7). Without extra data the lock
        /// data is empty and parses as Op::Unknown, which may be an Update: skip conservatively as well.
        if (auto cit = committing.find(part->info.getPartitionId()); cit != committing.end())
        {
            bool update_in_flight = false;
            for (const auto & block : cit->second)
                if ((block.op == CommittingBlock::Op::Update || block.op == CommittingBlock::Op::Unknown)
                    && block.number < expected->mutation_version)
                {
                    update_in_flight = true;
                    break;
                }
            if (update_in_flight)
                continue;
        }
        auto new_info = part->info;
        new_info.mutation = expected->mutation_version;
        MergeAssignment mutation;
        mutation.result_name = part->getNewName(new_info);
        mutation.partition_id = part->info.getPartitionId();
        mutation.sources = {part->name};
        mutation.merge_type = static_cast<UInt8>(MergeType::Regular);
        mutation.mutation_version = expected->mutation_version;
        mutation.alter_version = expected->alter_version;
        result.push_back(std::move(mutation));
    }
    return result;
}

size_t SharedMergeTreeMergeSelectingTask::selectAndClaimMutations()
{
    std::lock_guard lock(select_mutex);
    if (!storage.canClaimMoreMerges())
        return 0;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentAttempt);
    const size_t room = storage.getMaxMergeTasks() - std::min(storage.getMaxMergeTasks(), storage.getClaimedAndRunningMerges());
    size_t claimed = 0;
    for (const auto & mutation : selectMutations(room))
    {
        auto part = storage.getPartIfExists(mutation.sources.front(), {MergeTreeDataPartState::Active});
        if (!part)
            continue;
        if (auto claimed_intention = claim(makeMutationFuturePart(mutation, part), /*deduplicate=*/ false, {}, /*cleanup=*/ false, mutation))
        {
            storage.enqueueClaimedMerge(std::move(claimed_intention));
            ++claimed;
        }
    }
    return claimed;
}

bool SharedMergeTreeMergeSelectingTask::remainingPostponeForAssignment(const MergeAssignment & assignment, UInt64 & out_remaining_ms) const
{
    if (assignment.isMutation())
        return false;
    UInt64 max_remaining = 0;
    for (const auto & source : assignment.sources)
    {
        UInt64 remaining = 0;
        if (storage.remainingPostponeForLocallyMergedPart(assignment.partition_id, source, remaining))
            max_remaining = std::max(max_remaining, remaining);
    }
    if (max_remaining == 0)
        return false;
    out_remaining_ms = max_remaining;
    return true;
}

bool SharedMergeTreeMergeSelectingTask::claimAssigned(const MergeAssignment & assignment)
{
    /// Under `select_mutex`, as every claim: the intention is registered as live before it is written (releaseOwnLeftIntentions).
    std::lock_guard lock(select_mutex);
    const auto settings = storage.getSettings();
    if (storage.is_readonly || storage.isReadonlyBySetting() || storage.merger_mutator.merges_blocker.isCancelled()
        || (*settings)[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment] || !storage.canClaimMoreMerges())
        return false;

    /// A merge whose result or sources are covered by a drop range (design 5.6) is not claimed: the parts are being removed.
    if (storage.partCoveredByDropRange(MergeTreePartInfo::fromPartName(assignment.result_name, storage.format_version)))
        return false;

    MergeTreeData::DataPartsVector parts;
    for (const auto & source : assignment.sources)
    {
        auto part = storage.getPartIfExists(source, {MergeTreeDataPartState::Active});
        if (!part)
        {
            /// Not loaded here yet (or gone): the coordinator assigns it again or another merge later.
            LOG_DEBUG(log, "Assigned merge {}: source {} is not an active part here", assignment.result_name, source);
            storage.parts_updater.trigger();
            return false;
        }
        if (storage.partCoveredByDropRange(part->info))
        {
            LOG_DEBUG(log, "Assigned merge {}: source {} is covered by a drop range", assignment.result_name, source);
            storage.parts_updater.trigger();
            return false;
        }
        parts.push_back(std::move(part));
    }
    if (assignment.isMutation())
    {
        /// The expected version must still be the assigned one here (a KILL or a newer entry changes it), and the alter version
        /// must be both the assigned one and the structure of this replica (the data part of ALTER k runs only at version k).
        auto expected = storage.mutations.getExpectedMutationVersion(parts.front());
        if (!expected || expected->mutation_version != assignment.mutation_version || expected->alter_version != assignment.alter_version)
            return false;
        if (assignment.alter_version != -1)
        {
            auto metadata_handle = storage.getInMemoryMetadataPtr(storage.getContext(), false);
            if (assignment.alter_version != metadata_handle->getMetadataVersion())
                return false;
        }
        auto claimed = claim(makeMutationFuturePart(assignment, parts.front()), /*deduplicate=*/ false, {}, /*cleanup=*/ false, assignment);
        if (!claimed)
            return false;
        storage.enqueueClaimedMerge(std::move(claimed));
        return true;
    }
    /// The patches the merge applies must all be active here; a missing one means the assignment is stale (agy M1).
    MergeTreeData::DataPartsVector patches;
    for (const auto & patch_name : assignment.patch_parts)
    {
        auto patch = storage.getPartIfExists(patch_name, {MergeTreeDataPartState::Active});
        if (!patch)
        {
            storage.parts_updater.trigger();
            return false;
        }
        patches.push_back(std::move(patch));
    }
    auto future_part = std::make_shared<FutureMergedMutatedPart>();
    future_part->assign(std::move(parts), std::move(patches), nullptr);
    future_part->merge_type = checkAndGetMergeType(assignment.merge_type);
    future_part->final = assignment.final;
    if (future_part->name != assignment.result_name)
        return false;
    auto claimed = claim(future_part, /*deduplicate=*/ false, {}, /*cleanup=*/ false);
    if (!claimed)
        return false;
    storage.enqueueClaimedMerge(std::move(claimed));
    return true;
}

ClaimedIntentionPtr SharedMergeTreeMergeSelectingTask::claim(
    const FutureMergedMutatedPartPtr & future_part, bool deduplicate, const Names & deduplicate_by_columns, bool cleanup,
    const std::optional<MergeAssignment> & mutation)
{
    auto zookeeper = storage.getZooKeeper();
    const String partition_id = future_part->part_info.getPartitionId();
    const fs::path partition_path = fs::path(storage.zookeeper_path) / "parts" / partition_id;

    auto claimed = std::make_shared<ClaimedIntention>(storage);
    claimed->future_part = future_part;
    claimed->finished = true;   /// Nothing to release until the claim is confirmed.
    auto & state = claimed->state;
    state.partition_id = partition_id;
    auto & intention = state.intention;
    intention.id = toString(UUIDHelpers::generateV4());
    intention.result_name = future_part->name;
    intention.replica = storage.replica_name;
    intention.replica_generation = storage.replica_generation;
    intention.deduplicate = deduplicate;
    intention.deduplicate_by_columns = deduplicate_by_columns;
    intention.cleanup = cleanup;
    intention.final = future_part->final;
    intention.merge_type = static_cast<UInt8>(future_part->merge_type);
    for (const auto & patch : future_part->patch_parts)
        intention.patch_parts.push_back(patch->name);
    int64_t partition_instance = 0;
    std::vector<std::pair<String, int32_t>> mutation_entries;
    if (mutation)
    {
        intention.type = MergeMutateIntention::TYPE_MUTATE;
        intention.mutation_version = mutation->mutation_version;
        intention.alter_version = mutation->alter_version;
        /// The entries the mutation applies (their versions are checked in the claim, and again at the commit: a KILL changes
        /// them) and the instance of the partition they were created in (design 5.7). A killed or truncated mutation, or a
        /// newer partition instance, makes the claim fail at once.
        auto commands = storage.mutations.getCommandsForPart(future_part->parts.front(), mutation->mutation_version);
        if (!commands || commands->commands.empty() || !commands->partition_instance)
            return nullptr;
        partition_instance = commands->partition_instance;
        mutation_entries = std::move(commands->entries);

        /// M7.1 (agy M7): every patch committed below the mutation version must already be loaded locally, otherwise it would
        /// be skipped forever once the mutation raises the part's data version. The in-flight Op::Update below the version is
        /// excluded by selectMutations; here the committed patch records themselves are checked. Shared by way A and way B
        /// (agy M6): the claim is the one choke point of both.
        const auto current_data_version = future_part->parts.front()->info.getDataVersion();
        Strings parts_children;
        const auto parts_error = zookeeper->tryGetChildren(fs::path(storage.zookeeper_path) / "parts", parts_children);
        if (parts_error != Coordination::Error::ZOK && parts_error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(parts_error, fs::path(storage.zookeeper_path) / "parts");
        for (const auto & child : parts_children)
        {
            if (!isPatchPartitionId(child) || getOriginalPartitionIdOfPatch(child) != partition_id)
                continue;
            Strings patch_names;
            const auto patch_error = zookeeper->tryGetChildren(fs::path(storage.zookeeper_path) / "parts" / child, patch_names);
            if (patch_error == Coordination::Error::ZNONODE)
                continue;
            if (patch_error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(patch_error, fs::path(storage.zookeeper_path) / "parts" / child);
            for (const auto & patch_name : patch_names)
            {
                if (MergeMutateIntention::isIntention(patch_name))
                    continue;
                auto info = MergeTreePartInfo::tryParsePartName(patch_name, storage.format_version);
                if (!info || !info->isPatch() || info->getDataVersion() >= mutation->mutation_version
                    || info->getDataVersion() <= current_data_version)
                    continue;
                if (!storage.getPartIfExists(patch_name, {MergeTreeDataPartState::Active}))
                {
                    LOG_DEBUG(log, "Mutation {}: patch {} is committed but not loaded yet", future_part->name, patch_name);
                    storage.parts_updater.trigger();
                    return nullptr;
                }
            }
        }
    }

    /// The sources as they are now; only sources that no intention locks can be taken.
    Strings paths{partition_path};
    for (const auto & part : future_part->parts)
        paths.push_back(partition_path / part->name);
    auto records = zookeeper->tryGet(paths);
    if (records[0].error != Coordination::Error::ZOK)
        return nullptr;
    state.partition_czxid = records[0].stat.czxid;

    Coordination::Requests ops;
    /// The instance of the partition the sources were read from.
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(partition_path, -1, state.partition_czxid));
    if (mutation)
    {
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
            fs::path(storage.zookeeper_path) / "block_numbers" / partition_id, -1, partition_instance));
        for (const auto & [entry_path, entry_version] : mutation_entries)
            ops.emplace_back(zkutil::makeCheckRequest(entry_path, entry_version));
    }
    const size_t intention_idx = ops.size();
    ops.emplace_back(nullptr);
    for (size_t i = 0; i < future_part->parts.size(); ++i)
    {
        const auto & response = records[i + 1];
        if (response.error != Coordination::Error::ZOK)
            return nullptr;
        auto record = StorageSharedMergeTree::PartRecord::parse(response.data);
        if (!record.locked_by.empty())
            return nullptr;
        record.locked_by = intention.id;
        intention.sources.push_back({future_part->parts[i]->name, response.stat.czxid});
        ops.emplace_back(zkutil::makeSetRequest(paths[i + 1], record.toString(/*with_extra_data=*/true), response.stat.version));
    }
    ops[intention_idx] = zkutil::makeCreateRequest(
        partition_path / MergeMutateIntention::nodeName(intention.result_name), intention.toString(), zkutil::CreateMode::Persistent);
    /// Notifications only, without versions (design 3.4).
    ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
    ops.emplace_back(zkutil::makeSetRequest(fs::path(storage.zookeeper_path) / "virtual_parts", "", -1));

    /// Live from now on: this replica does not release it as left behind (the destructor of `claimed` ends it).
    storage.registerLiveIntention(intention.id);
    claimed->registered_live = true;
    Coordination::Responses responses;
    auto code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
    if (code != Coordination::Error::ZOK && !Coordination::isHardwareError(code))
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithConflict);
        LOG_DEBUG(log, "Cannot claim merge {}: {}", intention.result_name, code);
        return nullptr;
    }

    /// Created (or an unknown outcome): ours only if it is our id, executor and generation, not taken over (version 0) and all
    /// sources are locked by it (design 5.5). The versions after the lock are read here.
    auto read = storage.readIntentionState(storage.getZooKeeperAfterFence(), partition_id, intention.result_name);
    if (!read || read->intention.id != intention.id || read->intention.replica != intention.replica
        || read->intention.replica_generation != intention.replica_generation || read->intention_version != 0
        || read->partition_czxid != state.partition_czxid
        || std::ranges::any_of(read->source_versions, [](int32_t version) { return version < 0; }))
    {
        LOG_INFO(log, "Claim of merge {} is not ours ({})", intention.result_name, code);
        return nullptr;
    }
    state = std::move(*read);

    claimed->finished = false;
    claimed->assigned_parts.add(claimed->state.intention.sources.size());
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentSuccessful);
    LOG_DEBUG(log, "Claimed merge of {} parts into {}", intention.sources.size(), intention.result_name);
    return claimed;
}

void SharedMergeTreeMergeSelectingTask::takeOverIntentions()
{
    std::lock_guard lock(select_mutex);
    auto zookeeper = storage.getZooKeeper();
    std::map<String, int64_t> active;   /// Replica -> the czxid of its `is_active`.
    /// A cached set only delays a takeover: an `is_active` that is gone never comes back as the same generation.
    for (const auto & replica : storage.replica_set.get(zookeeper)->replicas)
        if (replica.active)
            active[replica.name] = replica.active_czxid;

    auto metadata_handle = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    const Int32 local_metadata_version = metadata_handle->getMetadataVersion();
    for (const auto & [partition_id, partition] : storage.parts_updater.getVirtualParts())
    {
        for (const auto & [name, record] : partition.records)
        {
            if (!MergeMutateIntention::isIntention(name))
                continue;
            auto intention = MergeMutateIntention::parse(record.value);
            /// The intentions this replica left are released, not executed (releaseOwnLeftIntentions).
            if (intention.replica == storage.replica_name)
                continue;
            auto it = active.find(intention.replica);
            bool executor_gone = it == active.end() || it->second != intention.replica_generation;
            fiu_do_on(FailPoints::smt_force_takeover_predicate_true, { executor_gone = true; });
            if (!executor_gone)
                continue;
            /// A full replica leaves it to another one (or to a later round).
            if (!storage.canClaimMoreMerges())
                return;

            /// Take it over: this replica becomes the executor. The same instance and version, so a late commit of the
            /// previous executor fails (design 5.5); the notifications let the other replicas see the new executor.
            auto taken = intention;
            taken.replica = storage.replica_name;
            taken.replica_generation = storage.replica_generation;
            const fs::path partition_path = fs::path(storage.zookeeper_path) / "parts" / partition_id;
            const String path = partition_path / name;
            Coordination::Requests ops;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(path, record.stat.version, record.stat.czxid));
            ops.emplace_back(zkutil::makeSetRequest(path, taken.toString(), record.stat.version));
            ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
            ops.emplace_back(zkutil::makeSetRequest(fs::path(storage.zookeeper_path) / "virtual_parts", "", -1));

            auto claimed = std::make_shared<ClaimedIntention>(storage);
            claimed->finished = true;   /// Not ours until confirmed.
            claimed->state.intention.id = intention.id;
            storage.registerLiveIntention(intention.id);
            claimed->registered_live = true;

            Coordination::Responses responses;
            Coordination::Error code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
            fiu_do_on(FailPoints::smt_takeover_fake_hardware_error_after_set, { code = Coordination::Error::ZOPERATIONTIMEOUT; });
            if (code != Coordination::Error::ZOK && !Coordination::isHardwareError(code))
                continue;

            /// Ours only as the same instance, one version later, with this replica and generation.
            auto read = storage.readIntentionState(storage.getZooKeeperAfterFence(), partition_id, intention.result_name);
            if (!read || read->intention.id != intention.id || read->intention_czxid != record.stat.czxid
                || read->intention_version != record.stat.version + 1 || read->intention.replica != storage.replica_name
                || read->intention.replica_generation != storage.replica_generation)
                continue;

            LOG_INFO(log, "Took over intention {} of replica {}", intention.result_name, intention.replica);
            claimed->state = std::move(*read);
            claimed->finished = false;   /// From now on given up (released) unless executed.
            claimed->assigned_parts.add(claimed->state.intention.sources.size());

            /// Execute it if this replica has all the sources and they are all still locked by it; otherwise give it up:
            /// the destructor of `claimed` releases the intention and unlocks the sources (any replica can select them again).
            MergeTreeData::DataPartsVector parts;
            for (const auto & source : intention.sources)
                if (auto part = storage.getPartIfExists(source.name, {MergeTreeDataPartState::Active}))
                    parts.push_back(part);
            const bool all_locked = std::ranges::none_of(claimed->state.source_versions, [](int32_t version) { return version < 0; });
            if (all_locked && parts.size() == intention.sources.size())
            {
                FutureMergedMutatedPartPtr future_part;
                if (intention.isMutation())
                {
                    /// A taken-over mutation is executed (its result name carries the mutation version, design 5.7), only if it
                    /// is still the expected one and its alter version is the structure of this replica (as claimAssigned).
                    if (intention.alter_version == -1 || intention.alter_version == local_metadata_version)
                        if (auto expected = storage.mutations.getExpectedMutationVersion(parts.front());
                            expected && expected->mutation_version == intention.mutation_version)
                        {
                            MergeAssignment mutation;
                            mutation.result_name = intention.result_name;
                            mutation.partition_id = partition_id;
                            mutation.sources = {parts.front()->name};
                            mutation.mutation_version = intention.mutation_version;
                            mutation.alter_version = intention.alter_version;
                            future_part = makeMutationFuturePart(mutation, parts.front());
                        }
                }
                else
                {
                    MergeTreeData::DataPartsVector patches;
                    for (const auto & patch_name : intention.patch_parts)
                    {
                        auto patch = storage.getPartIfExists(patch_name, {MergeTreeDataPartState::Active});
                        if (!patch)
                        {
                            patches.clear();
                            storage.parts_updater.trigger();
                            break;
                        }
                        patches.push_back(std::move(patch));
                    }
                    if (patches.size() == intention.patch_parts.size())
                    {
                        future_part = std::make_shared<FutureMergedMutatedPart>();
                        future_part->assign(std::move(parts), std::move(patches), nullptr);
                        future_part->final = intention.final;
                        future_part->merge_type = checkAndGetMergeType(intention.merge_type);
                    }
                }
                if (future_part && future_part->name == intention.result_name)
                {
                    claimed->future_part = std::move(future_part);
                    storage.enqueueClaimedMerge(std::move(claimed));
                    storage.background_operations_assignee.trigger();
                    continue;
                }
            }
            LOG_INFO(log, "Giving up intention {}: its sources are not all here or not all locked by it", intention.result_name);
        }
    }
}

void SharedMergeTreeMergeSelectingTask::releaseOwnLeftIntentions()
{
    std::lock_guard lock(select_mutex);
    auto zookeeper = storage.getZooKeeper();
    const int64_t generation = storage.replica_generation;
    for (const auto & [partition_id, partition] : storage.parts_updater.getVirtualParts())
    {
        for (const auto & [name, record] : partition.records)
        {
            if (!MergeMutateIntention::isIntention(name))
                continue;
            auto intention = MergeMutateIntention::parse(record.value);
            if (intention.replica != storage.replica_name)
                continue;
            /// Claims and takeovers register their intention under `select_mutex` before they write it: not live here means
            /// that nothing of this process executes it.
            if (intention.replica_generation == generation && storage.isLiveIntention(intention.id))
                continue;
            auto read = storage.readIntentionState(zookeeper, partition_id, intention.result_name);
            if (!read || read->intention.replica != storage.replica_name
                || (read->intention.replica_generation == generation && storage.isLiveIntention(read->intention.id)))
                continue;
            LOG_INFO(log, "Releasing intention {} this replica left (generation {}, now {})",
                read->intention.result_name, read->intention.replica_generation, generation);
            storage.releaseIntention(*read);
        }
    }
}

}
