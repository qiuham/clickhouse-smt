#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.h>

using namespace DB;

/// G10 (partial implementation, design 2.3): the pure decisions of the mutation candidate selection — the coarse "can be
/// merged" rule, the ratio that reloads the merge predicate for mutations, and the hint construction/admission. The wiring
/// around them (candidate collection, the two passes over the parts) is exercised by the integration script, not here.

TEST(SharedMergeTreeMutationCandidates, PartitionCanBeMerged)
{
    /// A partition with at most one part and no table TTL cannot be merged: it is mutation-only.
    EXPECT_FALSE(partitionCanBeMerged(0, false));
    EXPECT_FALSE(partitionCanBeMerged(1, false));
    /// More than one part, or a table with TTL (a single part can be TTL-merged).
    EXPECT_TRUE(partitionCanBeMerged(2, false));
    EXPECT_TRUE(partitionCanBeMerged(1, true));
}

TEST(SharedMergeTreeMutationCandidates, RatioThreshold)
{
    /// Strictly greater: equal to the setting does not reload.
    EXPECT_FALSE(mutationOnlyRatioExceedsThreshold(1, 2, 0.5));
    EXPECT_FALSE(mutationOnlyRatioExceedsThreshold(0, 1, 0.5));
    /// Slightly greater reloads.
    EXPECT_TRUE(mutationOnlyRatioExceedsThreshold(1, 1, 0.5));
    EXPECT_TRUE(mutationOnlyRatioExceedsThreshold(2, 3, 0.5));
    /// ratio 0: a zero numerator gives 0 / denominator = 0, so 0 > 0 is false; a non-zero numerator triggers.
    EXPECT_FALSE(mutationOnlyRatioExceedsThreshold(0, 4, 0.0));
    EXPECT_TRUE(mutationOnlyRatioExceedsThreshold(1, 4, 0.0));
    /// Above 1 never triggers; an empty candidate set never triggers (and cannot divide by zero).
    EXPECT_FALSE(mutationOnlyRatioExceedsThreshold(1, 1, 2.0));
    EXPECT_FALSE(mutationOnlyRatioExceedsThreshold(4, 4, 2.0));
    EXPECT_FALSE(mutationOnlyRatioExceedsThreshold(0, 0, 0.0));
}

TEST(SharedMergeTreeMutationCandidates, MakeHint)
{
    const std::set<String> candidates{"0", "1", "2", "3", "4", "5"};
    /// Below the threshold: nullopt (read every partition).
    EXPECT_FALSE(makeMutationCommittingBlocksHint(4, 6, 1.0, candidates).has_value());
    /// Above the threshold: the candidate set becomes the hint.
    auto hint = makeMutationCommittingBlocksHint(4, 6, 0.5, candidates);
    ASSERT_TRUE(hint.has_value());
    EXPECT_EQ(hint->size(), 6);
    EXPECT_TRUE(hint->contains("0"));
    EXPECT_TRUE(hint->contains("5"));
    /// An empty candidate set never produces an engaged hint.
    EXPECT_FALSE(makeMutationCommittingBlocksHint(0, 0, 0.0, {}).has_value());
}

TEST(SharedMergeTreeMutationCandidates, AdmissionByReadHint)
{
    using Hint = std::unordered_set<String>;
    /// nullopt (ratio did not trigger): every partition is admitted.
    EXPECT_TRUE(mutationPartitionAdmittedByReadHint(std::nullopt, "0"));
    /// Engaged but empty (every read failed): nothing is admitted.
    const std::optional<Hint> empty_hint{Hint{}};
    EXPECT_FALSE(mutationPartitionAdmittedByReadHint(empty_hint, "0"));
    /// Partial success: only the partitions whose locks were actually read are admitted; a new candidate that appeared after
    /// the hint was built is skipped.
    std::optional<Hint> hint{Hint{"0", "1"}};
    EXPECT_TRUE(mutationPartitionAdmittedByReadHint(hint, "0"));
    EXPECT_TRUE(mutationPartitionAdmittedByReadHint(hint, "1"));
    EXPECT_FALSE(mutationPartitionAdmittedByReadHint(hint, "2"));
    /// Read-after erase: getCommittingBlocks erases a failed read, so that partition is now skipped while the others stay.
    hint->erase("0");
    EXPECT_FALSE(mutationPartitionAdmittedByReadHint(hint, "0"));
    EXPECT_TRUE(mutationPartitionAdmittedByReadHint(hint, "1"));
}

#endif
