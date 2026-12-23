#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/SharedMergeTree/MergeCoordinator.h>

#include <chrono>
#include <limits>

using namespace DB;

/// G09 (design 5.x): the pure decisions of the local merge postponement — the postpone window of a locally merged part and
/// the per-worker refusal of the coordinator. The storage registry, the collector filter and the coordinator queues around
/// them are exercised by the integration script (test/phase2-scheduling/), not here.

using Clock = std::chrono::steady_clock;

TEST(SharedMergeTreePostpone, ZeroMsMeansDisabled)
{
    const auto now = Clock::now();
    EXPECT_FALSE(computeRemainingPostponeMs(0, 1000, 5000, 7, 7, now, now).has_value());
    EXPECT_FALSE(computeRemainingPostponeMs(0, 0, 0, 0, 0, now, now).has_value());
}

TEST(SharedMergeTreePostpone, RowsThreshold)
{
    const auto now = Clock::now();
    /// Below the threshold: not postponed, whatever the window.
    EXPECT_FALSE(computeRemainingPostponeMs(1000, 1000000, 999999, 1, 1, now, now).has_value());
    EXPECT_FALSE(computeRemainingPostponeMs(1000, 1000000, 0, 1, 1, now, now).has_value());
    /// At or above the threshold: postponed.
    EXPECT_TRUE(computeRemainingPostponeMs(1000, 1000000, 1000000, 1, 1, now, now).has_value());
    /// A zero threshold postpones any non-zero row count.
    EXPECT_TRUE(computeRemainingPostponeMs(1000, 0, 1, 1, 1, now, now).has_value());
}

TEST(SharedMergeTreePostpone, WindowAndRemaining)
{
    const auto now = Clock::now();
    /// Finished 10 ms ago, window 1000 ms: 990 ms left.
    auto remaining = computeRemainingPostponeMs(1000, 1, 10, 1, 1, now - std::chrono::milliseconds(10), now);
    ASSERT_TRUE(remaining.has_value());
    EXPECT_EQ(*remaining, 990);
    /// Finished exactly at the boundary: expired, not postponed.
    EXPECT_FALSE(computeRemainingPostponeMs(1000, 1, 10, 1, 1, now - std::chrono::milliseconds(1000), now).has_value());
    /// Finished long ago: expired.
    EXPECT_FALSE(computeRemainingPostponeMs(1000, 1, 10, 1, 1, now - std::chrono::milliseconds(1001), now).has_value());
    /// Finished just now: the full window is left.
    remaining = computeRemainingPostponeMs(1000, 1, 10, 1, 1, now, now);
    ASSERT_TRUE(remaining.has_value());
    EXPECT_EQ(*remaining, 1000);
}

TEST(SharedMergeTreePostpone, PartitionInstanceMismatch)
{
    const auto now = Clock::now();
    /// The partition was dropped and re-created (a different czxid): the record is not postponed.
    EXPECT_FALSE(computeRemainingPostponeMs(1000, 1, 10, 7, 8, now, now).has_value());
    EXPECT_TRUE(computeRemainingPostponeMs(1000, 1, 10, 7, 7, now, now).has_value());
}

TEST(SharedMergeTreePostpone, HugeMsDoesNotOverflow)
{
    const auto now = Clock::now();
    /// A huge window stays in UInt64 milliseconds (it is never turned into a chrono duration of the window): 1 ms elapsed
    /// out of the maximum window leaves max - 1.
    auto remaining = computeRemainingPostponeMs(
        std::numeric_limits<UInt64>::max(), 1, 10, 1, 1, now - std::chrono::milliseconds(1), now);
    ASSERT_TRUE(remaining.has_value());
    EXPECT_EQ(*remaining, std::numeric_limits<UInt64>::max() - 1);
}

TEST(SharedMergeTreePostpone, FinishedInTheFutureDoesNotWrapAround)
{
    const auto now = Clock::now();
    /// finished > now (a clock step backward, or a test-only future timestamp): the elapsed must be clamped to 0, not wrapped
    /// to a huge UInt64 (which would make the part look expired). The full window remains, so the guard's `: 0` branch is what
    /// decides.
    auto remaining = computeRemainingPostponeMs(1000, 1, 10, 1, 1, now + std::chrono::seconds(1), now);
    ASSERT_TRUE(remaining.has_value());
    EXPECT_EQ(*remaining, 1000);
}

TEST(SharedMergeTreePostpone, RefusalGenerationAndExpiry)
{
    const auto now = Clock::now();
    const auto later = now + std::chrono::seconds(1);
    /// A matching generation before the re-ready time: still refused.
    EXPECT_TRUE(refusalStillInEffect(5, 5, later, now));
    /// A restarted replica (generation mismatch): able to take the merge at once.
    EXPECT_FALSE(refusalStillInEffect(5, 6, later, now));
    /// The re-ready time arrived: no longer refused.
    EXPECT_FALSE(refusalStillInEffect(5, 5, now, later));
    EXPECT_FALSE(refusalStillInEffect(5, 5, now, now));
}

#endif
