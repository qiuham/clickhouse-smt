#pragma once

#include <Storages/SharedMergeTree/MergeMutateIntention.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>

#include <expected>
#include <set>


namespace DB
{

class StorageSharedMergeTree;

/** Assignment of merges, design 5.5, way A: every replica selects merges itself and claims them in Keeper.
  *
  * A round: releases what is left to release, takes over the intentions of replicas that are gone or restarted (including
  * the intentions this replica left before a restart), then selects merges among the local active parts with the merge
  * predicate of the design (the order of DistributedMergePredicate: copy of the virtual parts, committing block numbers,
  * then fresh virtual parts read from Keeper) and claims them. A range is tried only by the
  * `shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range` replicas that the rendezvous hash picks for its
  * window of `shared_merge_tree_range_for_merge_window_size` block numbers. Claimed merges go to the background executor.
  *
  * Way B (MergeCoordinator, MergeWorker; `shared_merge_tree_enable_coordinated_merges`): this task stops selecting merges
  * itself; its other work (releases, takeovers) and OPTIMIZE stay. The coordinator selects with selectForCoordinator(), a
  * worker claims with claimAssigned().
  */
class SharedMergeTreeMergeSelectingTask
{
public:
    explicit SharedMergeTreeMergeSelectingTask(StorageSharedMergeTree & storage_);

    void start();
    void stop();
    void trigger();

    /// OPTIMIZE: selects a merge (in the partition if given, all its parts if `final`) and claims it.
    std::expected<ClaimedIntentionPtr, SelectMergeFailure> selectAndClaimForOptimize(
        const std::optional<String> & partition_id, bool final, bool optimize_skip_merged_partitions,
        bool deduplicate, const Names & deduplicate_by_columns, bool cleanup);

    /// Way B, the coordinator: up to `count` merges among the local active parts (one request of `count` constraints to the
    /// selector), only in ranges that `range_filter` accepts.
    /// `max_source_parts_bytes`: the limit of the coordinator (computed from the slots of the cluster).
    std::expected<MergeSelectorChoices, SelectMergeFailure> selectForCoordinator(
        size_t count, IMergeSelector::RangeFilter range_filter, UInt64 max_source_parts_bytes);
    /// Way B, a worker: claims a merge the coordinator assigned (as a merge selected here); false if it cannot be done here
    /// now (merges stopped, assignments disabled, no room, a source not loaded, a conflict in Keeper).
    bool claimAssigned(const MergeAssignment & assignment);

    /// The part mutations to do now (design 5.7), the same selection for way A and way B: up to `count` local active parts
    /// that are not under an intention or a drop range, with the expected mutation version of SharedMergeTreeMutations, whose
    /// ALTER part (if any) is at the structure version of this replica (ReplicatedMergeTreeAltersSequence).
    /// `busy`: the parts that are taken already but have no intention yet (prepared or assigned by the coordinator), skipped
    /// so a repeated call does not select the same parts again.
    std::vector<MergeAssignment> selectMutations(size_t count, const std::set<String> & busy = {});

private:
    void run();
    /// Returns the number of merges claimed.
    size_t selectAndClaim();
    void takeOverIntentions();

    /// Writes the intention and locks the sources; empty on a conflict. `mutation`: a part mutation (its intention type is
    /// `mutate`, and the multi also checks the instance of the partition the entries apply to).
    ClaimedIntentionPtr claim(const FutureMergedMutatedPartPtr & future_part, bool deduplicate, const Names & deduplicate_by_columns, bool cleanup,
        const std::optional<MergeAssignment> & mutation = {});
    /// Way A: claims up to the free room of part mutations.
    size_t selectAndClaimMutations();
    FutureMergedMutatedPartPtr makeMutationFuturePart(const MergeAssignment & mutation, const MergeTreeData::DataPartPtr & part) const;

    /// `coordinator_filter`: way B (no rendezvous of way A; `requests` constraints in one call of the selector).
    std::expected<MergeSelectorChoices, SelectMergeFailure> select(
        const std::optional<String> & partition_id, bool final, bool optimize_skip_merged_partitions, bool for_optimize,
        std::optional<IMergeSelector::RangeFilter> coordinator_filter = {}, size_t requests = 1,
        std::optional<UInt64> max_source_parts_bytes_override = {});

    /// Releases the intentions this replica left: of an older generation, or of this one that nothing here executes any more
    /// (design 5.5, "副本重启后先清理自己前世留下的意图"). Runs even when assignments are off.
    void releaseOwnLeftIntentions();

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;
    std::mutex select_mutex;
};

}
