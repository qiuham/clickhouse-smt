#pragma once

#include <Storages/SharedMergeTree/MergeMutateIntention.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>

#include <expected>
#include <optional>
#include <set>
#include <unordered_set>


namespace DB
{

class StorageSharedMergeTree;

/// G10 (partial implementation, design 2.3): the coarse "can be merged" rule shared by the merge selection
/// (`pickWeightedRandomPartitions`) and the mutation selection (`selectMutations`). It is NOT the full official definition of
/// "cannot be merged" (that one is unknown in this baseline): a partition with a single part can still be TTL-merged, so only
/// a partition with one part and no table TTL is "mutation-only".
inline bool partitionCanBeMerged(size_t active_regular_parts, bool has_ttl) { return active_regular_parts > 1 || has_ttl; }

/// G10 (partial implementation, design 2.3): whether to reload the merge predicate for the mutation candidates, that is,
/// whether the ratio of mutation-only candidate partitions is strictly greater than the setting. A zero numerator gives
/// 0 / denominator = 0, so `threshold = 0` triggers only when the numerator is non-zero; an empty candidate set never
/// triggers.
inline bool mutationOnlyRatioExceedsThreshold(size_t mutation_only_candidates, size_t total_candidates, double threshold)
{
    if (total_candidates == 0)
        return false;
    return static_cast<double>(mutation_only_candidates) / static_cast<double>(total_candidates) > threshold;
}

/// G10 (partial implementation, design 2.3): the read hint for getCommittingBlocks — std::nullopt below the threshold (read
/// every partition), otherwise the candidate partitions (getCommittingBlocks then narrows it to the partitions whose locks were
/// actually read).
inline std::optional<std::unordered_set<String>> makeMutationCommittingBlocksHint(
    size_t mutation_only_candidates, size_t total_candidates, double threshold, const std::set<String> & mutation_candidates)
{
    if (!mutationOnlyRatioExceedsThreshold(mutation_only_candidates, total_candidates, threshold))
        return std::nullopt;
    return std::unordered_set<String>(mutation_candidates.begin(), mutation_candidates.end());
}

/// G10 (partial implementation, design 2.3): whether a partition is admitted in the second pass after the committing blocks
/// were read. No hint (the ratio did not trigger) admits everything; a hint admits only the partitions whose locks were
/// actually read — a partition erased by a failed read, or a new candidate that appeared after the hint was built, is skipped
/// until the next round.
inline bool mutationPartitionAdmittedByReadHint(const std::optional<std::unordered_set<String>> & hint, const String & partition_id)
{
    return !hint || hint->contains(partition_id);
}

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
    /// G09 (design 5.x): whether this replica postpones the (non-mutation) assignment because one of its sources was merged
    /// here recently. `out_remaining_ms` gets the longest remaining window over the sources (they share one partition). The
    /// worker refuses the assignment and reports the remaining milliseconds to the coordinator.
    bool remainingPostponeForAssignment(const MergeAssignment & assignment, UInt64 & out_remaining_ms) const;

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
    /// (design 5.5, a restarted replica first removes the intentions of its previous life). Runs even when assignments are off.
    void releaseOwnLeftIntentions();

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;
    std::mutex select_mutex;
};

}
