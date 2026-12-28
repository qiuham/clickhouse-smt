#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/SharedMergeTree/SharedMergeTreeColdRead.h>
#include <Storages/StorageSharedMergeTree.h>

#include <limits>
#include <vector>

using namespace DB;

/// G05: the pure decisions of the cold/hot read settings. The read path, the source identities, the snapshot
/// fallback and the integration with mutations/patches are covered by test/phase2-cold-hot/.

namespace
{

MergeTreePartInfo partInfo(const String & partition_id, Int64 min_block, Int64 max_block, UInt32 level, Int64 mutation = 0)
{
    return MergeTreePartInfo(partition_id, min_block, max_block, level, mutation);
}

}

TEST(SharedMergeTreeColdRead, SettingEnabled)
{
    EXPECT_TRUE(isColdReadSettingEnabled(1));
    EXPECT_TRUE(isColdReadSettingEnabled(60));
    EXPECT_FALSE(isColdReadSettingEnabled(0));
    EXPECT_FALSE(isColdReadSettingEnabled(-1));
    EXPECT_FALSE(isColdReadSettingEnabled(std::numeric_limits<Int64>::min()));
}

TEST(SharedMergeTreeColdRead, PartCold)
{
    const time_t now = 1000000;
    /// prewarmed or a non-positive threshold: never cold.
    EXPECT_FALSE(isPartColdForColdRead(true, now, now, 10));
    EXPECT_FALSE(isPartColdForColdRead(false, now, now, 0));
    EXPECT_FALSE(isPartColdForColdRead(false, now, now, -10));
    /// Exactly at the threshold: not cold any more; one second younger: cold.
    EXPECT_FALSE(isPartColdForColdRead(false, now - 10, now, 10));
    EXPECT_TRUE(isPartColdForColdRead(false, now - 9, now, 10));
    EXPECT_TRUE(isPartColdForColdRead(false, now, now, 10));
    /// A modification time in the future is cold and does not overflow.
    EXPECT_TRUE(isPartColdForColdRead(false, std::numeric_limits<time_t>::max(), now, 10));
    /// An old part is never cold, even with a huge threshold.
    EXPECT_FALSE(isPartColdForColdRead(false, 0, now, 10));
}

TEST(SharedMergeTreeColdRead, PartRecordRoundTrip)
{
    StorageSharedMergeTree::PartRecord record;
    record.metadata_version = 42;
    record.locked_by = "lock-1";
    record.merged_by = "intention-1";
    record.attempt = "attempt-1";
    record.generation = "generation-1";
    record.merge_sources = {"all_1_2_1_0", "all_3_4_1_0"};
    record.merge_source_generations = {"generation-a", "generation-b"};
    record.merge_source_record_czxids = {"101", "102"};
    record.merge_sources_instance = 999;

    const auto parsed = StorageSharedMergeTree::PartRecord::parse(record.toString(true));
    EXPECT_EQ(parsed.metadata_version, 42);
    EXPECT_EQ(parsed.locked_by, "lock-1");
    EXPECT_EQ(parsed.merged_by, "intention-1");
    EXPECT_EQ(parsed.attempt, "attempt-1");
    EXPECT_EQ(parsed.generation, "generation-1");
    EXPECT_TRUE(parsed.merge_sources == record.merge_sources);
    EXPECT_TRUE(parsed.merge_source_generations == record.merge_source_generations);
    EXPECT_TRUE(parsed.merge_source_record_czxids == record.merge_source_record_czxids);
    EXPECT_EQ(parsed.merge_sources_instance, 999);

    /// A record written before the G05 fields existed parses with empty identities (never used for a fallback).
    const auto legacy = StorageSharedMergeTree::PartRecord::parse("format version: 1\nmetadata_version: 7\nlocked_by: x\n");
    EXPECT_EQ(legacy.metadata_version, 7);
    EXPECT_EQ(legacy.locked_by, "x");
    EXPECT_TRUE(legacy.generation.empty());
    EXPECT_TRUE(legacy.merge_sources.empty());
    EXPECT_TRUE(legacy.merge_source_generations.empty());
    EXPECT_TRUE(legacy.merge_source_record_czxids.empty());
    EXPECT_EQ(legacy.merge_sources_instance, 0);

    /// Old format without extra data keeps the required columns and omits the G05 identity/source columns.
    const auto minimal = record.toString(false);
    EXPECT_NE(minimal.find("metadata_version: 42\n"), String::npos);
    EXPECT_NE(minimal.find("locked_by: lock-1\n"), String::npos);
    EXPECT_NE(minimal.find("merged_by: intention-1\n"), String::npos);
    EXPECT_NE(minimal.find("attempt: attempt-1\n"), String::npos);
    EXPECT_EQ(minimal.find("generation:"), String::npos);
    EXPECT_EQ(minimal.find("merge_sources:"), String::npos);
    EXPECT_EQ(minimal.find("merge_source_generations:"), String::npos);
    EXPECT_EQ(minimal.find("merge_source_record_czxids:"), String::npos);
    EXPECT_EQ(minimal.find("merge_sources_instance:"), String::npos);
    const auto parsed_minimal = StorageSharedMergeTree::PartRecord::parse(minimal);
    EXPECT_EQ(parsed_minimal.metadata_version, 42);
    EXPECT_EQ(parsed_minimal.locked_by, "lock-1");
    EXPECT_EQ(parsed_minimal.merged_by, "intention-1");
    EXPECT_EQ(parsed_minimal.attempt, "attempt-1");
    EXPECT_TRUE(parsed_minimal.generation.empty());
    EXPECT_TRUE(parsed_minimal.merge_sources.empty());
    EXPECT_TRUE(parsed_minimal.merge_source_generations.empty());
    EXPECT_TRUE(parsed_minimal.merge_source_record_czxids.empty());
    EXPECT_EQ(parsed_minimal.merge_sources_instance, 0);
}

TEST(SharedMergeTreeColdRead, SourcesCoverMergedPart)
{
    const auto merged = partInfo("p", 1, 4, 1, 5);
    /// Two contiguous sources of the same mutation version and a smaller level.
    EXPECT_TRUE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 2, 0, 5), partInfo("p", 3, 4, 0, 5)}));
    /// Block-number gaps are allowed: the exact source list comes from the Keeper record of the merge result.
    EXPECT_TRUE(mergeSourcesCoverMergedPart(
        partInfo("p", 1, 4, 1, 0), {partInfo("p", 1, 1, 0, 0), partInfo("p", 4, 4, 0, 0)}));
    /// One source spanning the whole range of a lower level.
    EXPECT_TRUE(mergeSourcesCoverMergedPart(partInfo("p", 1, 2, 2, 0), {partInfo("p", 1, 2, 1, 0)}));

    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {}));
    /// Overlapping sources.
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 3, 0, 5), partInfo("p", 2, 4, 0, 5)}));
    /// The union does not reach the merged boundaries.
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 2, 0, 5), partInfo("p", 3, 3, 0, 5)}));
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 2, 4, 0, 5)}));
    /// Different partition.
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 2, 0, 5), partInfo("q", 3, 4, 0, 5)}));
    /// A source outside the merged range.
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 2, 0, 5), partInfo("p", 3, 5, 0, 5)}));
    /// Mutation: the source has the same level as the merged part (or a higher level).
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 4, 1, 5)}));
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 2, 1, 5), partInfo("p", 3, 4, 0, 5)}));
    /// A different mutation version (e.g. a merge that applied a patch, or a source below the merged version).
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 2, 0, 0), partInfo("p", 3, 4, 0, 5)}));
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("p", 1, 2, 0, 5), partInfo("p", 3, 4, 0, 6)}));
    /// Patches are never sources or a merged part.
    EXPECT_FALSE(mergeSourcesCoverMergedPart(partInfo("patch-p", 1, 4, 1, 5), {partInfo("patch-p", 1, 2, 0, 5)}));
    EXPECT_FALSE(mergeSourcesCoverMergedPart(merged, {partInfo("patch-p", 1, 2, 0, 5), partInfo("patch-p", 3, 4, 0, 5)}));
}

#endif
