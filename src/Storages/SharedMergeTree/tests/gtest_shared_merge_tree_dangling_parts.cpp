#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>

using namespace DB;

TEST(SharedMergeTreeDanglingParts, CountsOnlyContinuousMissingFailures)
{
    std::map<String, LoadFailure> failures;
    LoadFailure missing;
    missing.kind = LoadFailure::Kind::Missing;
    missing.missing_since.emplace();
    failures.emplace("20250101_1_1_0", missing);
    failures.emplace("20250101_2_2_0", missing); /// same partition 20250101
    failures.emplace("20250102_1_1_0", missing); /// partition 20250102
    LoadFailure corrupt;
    corrupt.kind = LoadFailure::Kind::SuspectedCorrupt;
    corrupt.missing_since.emplace();
    failures.emplace("20250103_1_1_0", corrupt);
    LoadFailure other = missing;
    other.kind = LoadFailure::Kind::Other;
    other.missing_since.reset();
    failures.emplace("20250104_1_1_0", other);
    LoadFailure missing_without_since;
    missing_without_since.kind = LoadFailure::Kind::Missing;
    failures.emplace("20250105_1_1_0", missing_without_since);
    failures.emplace("bad-part-name", missing);

    const auto metrics = SharedMergeTreePartsUpdater::computeDanglingPartsMetrics(failures, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    EXPECT_EQ(metrics.parts, 4u);
    EXPECT_EQ(metrics.partitions, 3u); /// two parsed partitions plus the fallback empty partition for bad-part-name
}

TEST(SharedMergeTreeDanglingParts, PatchPartitionIsNotAPartitionOfItsOwn)
{
    LoadFailure missing;
    missing.kind = LoadFailure::Kind::Missing;
    missing.missing_since.emplace();
    std::map<String, LoadFailure> failures;
    failures.emplace("20250101_1_1_0", missing);
    failures.emplace("patch-0123456789abcdef0123456789abcdef-20250101_1_1_0_5", missing);
    failures.emplace("patch-fedcba9876543210fedcba9876543210-20250101_1_1_0_7", missing);

    const auto metrics = SharedMergeTreePartsUpdater::computeDanglingPartsMetrics(failures, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    EXPECT_EQ(metrics.parts, 3u);
    EXPECT_EQ(metrics.partitions, 1u);
}

TEST(SharedMergeTreeDanglingParts, EmptyOrHealthyIsZero)
{
    const auto empty = SharedMergeTreePartsUpdater::computeDanglingPartsMetrics({}, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    EXPECT_EQ(empty.parts, 0u);
    EXPECT_EQ(empty.partitions, 0u);
    EXPECT_EQ(empty.max_age_seconds, 0u);
}

TEST(SharedMergeTreeDanglingParts, MaxAgeOnlyFromMissing)
{
    const UInt64 now = clock_gettime_ns();
    std::map<String, LoadFailure> failures;
    LoadFailure missing_short;
    missing_short.kind = LoadFailure::Kind::Missing;
    missing_short.missing_since.emplace(STOPWATCH_DEFAULT_CLOCK, now - 2'000'000'000ULL, true);
    failures.emplace("20250101_1_1_0", missing_short);
    LoadFailure missing_long;
    missing_long.kind = LoadFailure::Kind::Missing;
    missing_long.missing_since.emplace(STOPWATCH_DEFAULT_CLOCK, now - 7'500'000'000ULL, true);
    failures.emplace("20250101_2_2_0", missing_long);
    LoadFailure corrupt_old;
    corrupt_old.kind = LoadFailure::Kind::SuspectedCorrupt;
    corrupt_old.missing_since.emplace(STOPWATCH_DEFAULT_CLOCK, now - 60'000'000'000ULL, true);
    failures.emplace("20250102_1_1_0", corrupt_old);
    const auto metrics = SharedMergeTreePartsUpdater::computeDanglingPartsMetrics(failures, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    EXPECT_EQ(metrics.parts, 2u);
    EXPECT_EQ(metrics.partitions, 1u);
    EXPECT_GE(metrics.max_age_seconds, 7u);
    EXPECT_LT(metrics.max_age_seconds, 60u);
}

#endif
