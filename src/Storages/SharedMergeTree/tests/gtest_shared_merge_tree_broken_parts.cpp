#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/SharedMergeTree/SharedMergeTreePartCheckThread.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Common/Exception.h>

#include <exception>
#include <limits>


namespace DB::ErrorCodes
{
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int FILE_DOESNT_EXIST;
    extern const int DIRECTORY_DOESNT_EXIST;
    extern const int NO_FILE_IN_DATA_PART;
    extern const int CORRUPTED_DATA;
    extern const int BAD_SIZE_OF_FILE_IN_DATA_PART;
    extern const int UNKNOWN_FORMAT;
    extern const int CANNOT_PARSE_TEXT;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

LoadFailure::Kind classify(int code)
{
    return classifyLoadError(std::make_exception_ptr(Exception::createRuntime(static_cast<int>(code), "test")));
}

}

TEST(SharedMergeTreeBrokenParts, ClassifyLoadError)
{
    EXPECT_EQ(LoadFailure::Kind::SuspectedCorrupt, classify(ErrorCodes::CHECKSUM_DOESNT_MATCH));
    EXPECT_EQ(LoadFailure::Kind::SuspectedCorrupt, classify(ErrorCodes::UNEXPECTED_END_OF_FILE));
    EXPECT_EQ(LoadFailure::Kind::Missing, classify(ErrorCodes::FILE_DOESNT_EXIST));
    EXPECT_EQ(LoadFailure::Kind::Missing, classify(ErrorCodes::DIRECTORY_DOESNT_EXIST));
    EXPECT_EQ(LoadFailure::Kind::Missing, classify(ErrorCodes::NO_FILE_IN_DATA_PART));
    /// The generic codes never authorize anything by themselves.
    EXPECT_EQ(LoadFailure::Kind::Other, classify(ErrorCodes::CORRUPTED_DATA));
    EXPECT_EQ(LoadFailure::Kind::Other, classify(ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART));
    EXPECT_EQ(LoadFailure::Kind::Other, classify(ErrorCodes::UNKNOWN_FORMAT));
    EXPECT_EQ(LoadFailure::Kind::Other, classify(ErrorCodes::CANNOT_PARSE_TEXT));
    EXPECT_EQ(LoadFailure::Kind::Other, classify(ErrorCodes::MEMORY_LIMIT_EXCEEDED));
}

TEST(SharedMergeTreeBrokenParts, MissingWindow)
{
    LoadFailure failure;
    ASSERT_FALSE(failure.missing_since.has_value());

    updateLoadFailureKind(failure, LoadFailure::Kind::SuspectedCorrupt);
    EXPECT_EQ(LoadFailure::Kind::SuspectedCorrupt, failure.kind);
    EXPECT_FALSE(failure.missing_since.has_value());

    updateLoadFailureKind(failure, LoadFailure::Kind::Missing);
    EXPECT_EQ(LoadFailure::Kind::Missing, failure.kind);
    EXPECT_TRUE(failure.missing_since.has_value());

    /// A second Missing failure keeps the window.
    updateLoadFailureKind(failure, LoadFailure::Kind::Missing);
    EXPECT_TRUE(failure.missing_since.has_value());

    /// Any other kind ends the window.
    updateLoadFailureKind(failure, LoadFailure::Kind::Other);
    EXPECT_FALSE(failure.missing_since.has_value());
}

TEST(SharedMergeTreeBrokenParts, ThresholdsBothZeroAndLimits)
{
    const std::vector<std::optional<UInt64>> none;
    const std::vector<std::optional<UInt64>> one{{100}};

    /// Both thresholds zero: an empty isolated set and no batch is fine (nothing to detach); one candidate is refused.
    EXPECT_TRUE(brokenPartsWithinThresholds(0, 0, false, none, 0, 0));
    EXPECT_FALSE(brokenPartsWithinThresholds(0, 0, false, one, 0, 0));

    /// The count limit.
    EXPECT_TRUE(brokenPartsWithinThresholds(0, 0, false, one, 1, 1000));
    EXPECT_FALSE(brokenPartsWithinThresholds(1, 0, false, one, 1, 1000));
    EXPECT_FALSE(brokenPartsWithinThresholds(0, 0, false, {{1}, {2}}, 1, 1000));

    /// The bytes limit.
    EXPECT_TRUE(brokenPartsWithinThresholds(0, 100, false, one, 10, 200));
    EXPECT_FALSE(brokenPartsWithinThresholds(0, 100, false, one, 10, 100));
    EXPECT_FALSE(brokenPartsWithinThresholds(0, 101, false, one, 10, 200));
}

TEST(SharedMergeTreeBrokenParts, ThresholdsUnknownSizesAndOverflow)
{
    /// An unknown size in the isolated set denies the batch (the sum cannot be proven).
    EXPECT_FALSE(brokenPartsWithinThresholds(1, 0, true, {}, 100, 100));

    /// A candidate with an unknown size is never accepted here: the caller must have skipped it before judging the thresholds.
    EXPECT_FALSE(brokenPartsWithinThresholds(0, 0, false, {std::nullopt}, 1, 100));
    EXPECT_FALSE(brokenPartsWithinThresholds(0, 0, false, {std::nullopt, std::optional<UInt64>{10}}, 1, 100));

    /// Overflow-safe: the isolated bytes at the maximum cannot absorb any candidate.
    const UInt64 max = std::numeric_limits<UInt64>::max();
    EXPECT_FALSE(brokenPartsWithinThresholds(0, max - 5, false, {{10}}, 100, max));
    EXPECT_TRUE(brokenPartsWithinThresholds(0, max - 10, false, {{10}}, 100, max));
}

TEST(SharedMergeTreeBrokenParts, BrokenPartRecordRoundTrip)
{
    BrokenPartRecord record;
    record.partition_id = "all";
    record.partition_czxid = 42;
    record.record_czxid = 43;
    record.metadata_version = 2;
    record.bytes_on_disk = 123456;
    record.kind = "corrupt";
    record.reason = "checksum mismatch: a\nb\tc";
    record.part_record = "format version: 1\nmetadata_version: 2\n";

    const auto parsed = BrokenPartRecord::parse(record.toString());
    EXPECT_EQ(record.partition_id, parsed.partition_id);
    EXPECT_EQ(record.partition_czxid, parsed.partition_czxid);
    EXPECT_EQ(record.record_czxid, parsed.record_czxid);
    EXPECT_EQ(record.metadata_version, parsed.metadata_version);
    ASSERT_TRUE(parsed.bytes_on_disk.has_value());
    EXPECT_EQ(*record.bytes_on_disk, *parsed.bytes_on_disk);
    EXPECT_EQ(record.kind, parsed.kind);
    EXPECT_EQ(record.reason, parsed.reason);
    EXPECT_EQ(record.part_record, parsed.part_record);
}

TEST(SharedMergeTreeBrokenParts, BrokenPartRecordUnknownBytes)
{
    BrokenPartRecord record;
    record.partition_id = "all";
    record.kind = "corrupt";

    const auto parsed = BrokenPartRecord::parse(record.toString());
    EXPECT_FALSE(parsed.bytes_on_disk.has_value());
}

TEST(SharedMergeTreeBrokenParts, LostConfirmWindowIsShort)
{
    EXPECT_EQ(600ULL, LOST_CONFIRM_WINDOW_SECONDS);
}

TEST(SharedMergeTreeBrokenParts, PostponedChecks)
{
    using Clock = PostponedPartChecks::Clock;
    using std::chrono::milliseconds;
    const auto start = Clock::now();
    PostponedPartChecks checks;
    EXPECT_FALSE(checks.isPostponed("all_0_0_0", 10, start));

    checks.postpone("all_0_0_0", 10, /*min_ms=*/ 100, /*max_ms=*/ 300, start);
    EXPECT_TRUE(checks.isPostponed("all_0_0_0", 10, start + milliseconds(99)));
    EXPECT_FALSE(checks.isPostponed("all_0_0_0", 10, start + milliseconds(100)));
    /// Another instance of the part, and another part.
    EXPECT_FALSE(checks.isPostponed("all_0_0_0", 11, start));
    EXPECT_FALSE(checks.isPostponed("all_1_1_0", 10, start));

    checks.postpone("all_0_0_0", 10, 100, 300, start);
    EXPECT_TRUE(checks.isPostponed("all_0_0_0", 10, start + milliseconds(199)));
    EXPECT_FALSE(checks.isPostponed("all_0_0_0", 10, start + milliseconds(200)));
    checks.postpone("all_0_0_0", 10, 100, 300, start);
    EXPECT_TRUE(checks.isPostponed("all_0_0_0", 10, start + milliseconds(299)));
    EXPECT_FALSE(checks.isPostponed("all_0_0_0", 10, start + milliseconds(300)));

    /// The failures were cleared with the session, and the next one finds them again: the delay stays.
    checks.removeOver({}, start + milliseconds(299));
    EXPECT_EQ(checks.size(), 1u);
    LoadFailure failure;
    failure.record_czxid = 10;
    checks.removeOver({{"all_0_0_0", failure}}, start + milliseconds(300));
    EXPECT_EQ(checks.size(), 1u);
    failure.record_czxid = 11;
    checks.removeOver({{"all_0_0_0", failure}}, start + milliseconds(300));
    EXPECT_EQ(checks.size(), 0u);

    checks.postpone("all_0_0_0", 10, 100, 300, start);
    checks.forget("all_0_0_0", 11);
    EXPECT_TRUE(checks.isPostponed("all_0_0_0", 10, start));
    checks.forget("all_0_0_0", 10);
    EXPECT_FALSE(checks.isPostponed("all_0_0_0", 10, start));
}

#endif
