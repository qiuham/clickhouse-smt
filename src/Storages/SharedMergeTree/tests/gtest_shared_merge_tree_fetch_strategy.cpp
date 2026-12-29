#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityAdaptive.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityConstant.h>
#include <Storages/KeyDescription.h>
#include <Storages/StorageSharedMergeTree.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <limits>
#include <memory>
#include <vector>

using namespace DB;

/// G12: the pure choice of the fetch strategy (the updater counts Parts only when a part is actually selected for loading;
/// that timing is covered by test/phase2-fetch/).

TEST(SharedMergeTreeFetchStrategy, StartupIsFull)
{
    EXPECT_EQ(selectFetchStrategyForPart(true, false, false), SharedMergeTreeFetchStrategy::Full);
    EXPECT_EQ(selectFetchStrategyForPart(true, true, false), SharedMergeTreeFetchStrategy::Full);
    EXPECT_EQ(selectFetchStrategyForPart(true, true, true), SharedMergeTreeFetchStrategy::Full);
}

TEST(SharedMergeTreeFetchStrategy, NonStartupCoordinatedOrRendezvous)
{
    EXPECT_EQ(selectFetchStrategyForPart(false, true, true), SharedMergeTreeFetchStrategy::Coordinated);
    EXPECT_EQ(selectFetchStrategyForPart(false, true, false), SharedMergeTreeFetchStrategy::Rendezvous);
    EXPECT_EQ(selectFetchStrategyForPart(false, false, true), SharedMergeTreeFetchStrategy::Rendezvous);
    EXPECT_EQ(selectFetchStrategyForPart(false, false, false), SharedMergeTreeFetchStrategy::Rendezvous);
}

/// G13: granularity wire encoding (constant / adaptive) round trips and rejects malformed inputs.

namespace
{

void expectGranularityEqual(const MergeTreeIndexGranularity & expected, const MergeTreeIndexGranularity & actual)
{
    ASSERT_EQ(expected.getMarksCount(), actual.getMarksCount());
    EXPECT_EQ(expected.getTotalRows(), actual.getTotalRows());
    EXPECT_EQ(expected.hasFinalMark(), actual.hasFinalMark());
    for (size_t i = 0; i < expected.getMarksCount(); ++i)
        EXPECT_EQ(expected.getMarkRows(i), actual.getMarkRows(i));
}

void expectRoundTrip(const MergeTreeIndexGranularity & granularity)
{
    const String encoded = encodePartFetchIndexGranularity(granularity);
    ASSERT_FALSE(encoded.empty());
    const auto decoded = decodePartFetchIndexGranularity(encoded);
    ASSERT_TRUE(decoded);
    expectGranularityEqual(granularity, *decoded);
}

}

TEST(SharedMergeTreeFetchGranularity, AdaptiveRoundTrip)
{
    MergeTreeIndexGranularityAdaptive granularity;
    granularity.appendMark(4);
    granularity.appendMark(2);
    granularity.appendMark(0);
    expectRoundTrip(granularity);
    EXPECT_TRUE(granularity.hasFinalMark());
}

TEST(SharedMergeTreeFetchGranularity, EmptyAdaptiveRoundTrip)
{
    MergeTreeIndexGranularityAdaptive granularity;
    EXPECT_EQ(granularity.getMarksCount(), 0);
    const String encoded = encodePartFetchIndexGranularity(granularity);
    ASSERT_FALSE(encoded.empty());
    const auto decoded = decodePartFetchIndexGranularity(encoded);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(decoded->getMarksCount(), 0);
    EXPECT_EQ(decoded->getTotalRows(), 0);
    EXPECT_EQ(decoded->getConstantGranularity(), std::nullopt);
}

TEST(SharedMergeTreeFetchGranularity, ConstantRoundTrip)
{
    MergeTreeIndexGranularityConstant with_final(3, 1, 2, true);
    expectRoundTrip(with_final);
    EXPECT_EQ(with_final.getMarksCountWithoutFinal(), 2);
    EXPECT_TRUE(with_final.hasFinalMark());

    MergeTreeIndexGranularityConstant without_final(3, 2, 2, false);
    expectRoundTrip(without_final);
}

TEST(SharedMergeTreeFetchGranularity, LastMarkOfConstant)
{
    /// The writer adds a short rest of a block to the last granule: it can be bigger than the others, and the answer must be usable.
    MergeTreeIndexGranularityConstant bigger_last(8192, 11000, 3, true);
    expectRoundTrip(bigger_last);
    MergeTreeIndexGranularityConstant one_mark(8192, 8192, 1, false);
    expectRoundTrip(one_mark);

    /// A data mark without rows: neither sent nor accepted.
    MergeTreeIndexGranularityConstant empty_last(8192, 0, 2, true);
    EXPECT_TRUE(encodePartFetchIndexGranularity(empty_last).empty());
    WriteBufferFromOwnString out;
    writeBinaryLittleEndian(static_cast<UInt8>('C'), out);
    writeBinaryLittleEndian(static_cast<UInt64>(8192), out);
    writeBinaryLittleEndian(static_cast<UInt64>(2), out);
    writeBinaryLittleEndian(static_cast<UInt64>(1), out);
    writeBinaryLittleEndian(static_cast<UInt64>(0), out);
    EXPECT_FALSE(decodePartFetchIndexGranularity(out.str()));
}

TEST(SharedMergeTreeFetchGranularity, ZeroConstantIsRejected)
{
    /// A constant granularity of zero with data marks would divide by zero in fixFromRowsCount on the receiver.
    MergeTreeIndexGranularityConstant bad(0, 1, 1, false);
    EXPECT_TRUE(encodePartFetchIndexGranularity(bad).empty());
    /// Zero marks or only a final mark stay safe.
    MergeTreeIndexGranularityConstant only_final(0, 0, 0, true);
    expectRoundTrip(only_final);
    MergeTreeIndexGranularityConstant empty(0, 0, 0, false);
    const String encoded = encodePartFetchIndexGranularity(empty);
    ASSERT_FALSE(encoded.empty());
    const auto decoded = decodePartFetchIndexGranularity(encoded);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(decoded->getMarksCount(), 0);
}

TEST(SharedMergeTreeFetchGranularity, DecodeRejectsMalformed)
{
    EXPECT_FALSE(decodePartFetchIndexGranularity(String{}));
    EXPECT_FALSE(decodePartFetchIndexGranularity(String("X") + String(8, '\0')));
    /// Adaptive count=2 with only one row.
    {
        WriteBufferFromOwnString out;
        writeBinaryLittleEndian(static_cast<UInt8>('A'), out);
        writeBinaryLittleEndian(static_cast<UInt64>(2), out);
        writeBinaryLittleEndian(static_cast<UInt64>(5), out);
        EXPECT_FALSE(decodePartFetchIndexGranularity(out.str()));
    }
    /// Adaptive zero row before a non-final row.
    {
        MergeTreeIndexGranularityAdaptive granularity(std::vector<size_t>{0, 5});
        const String encoded = encodePartFetchIndexGranularity(granularity);
        ASSERT_FALSE(encoded.empty());
        EXPECT_FALSE(decodePartFetchIndexGranularity(encoded));
    }
    /// Adaptive trailing zero rows are valid (the final mark).
    {
        MergeTreeIndexGranularityAdaptive granularity(std::vector<size_t>{5, 5});
        expectRoundTrip(granularity);
    }
    /// Constant total rows overflowing UInt64.
    {
        WriteBufferFromOwnString out;
        writeBinaryLittleEndian(static_cast<UInt8>('C'), out);
        writeBinaryLittleEndian(std::numeric_limits<UInt64>::max(), out);
        writeBinaryLittleEndian(static_cast<UInt64>(3), out);
        writeBinaryLittleEndian(static_cast<UInt64>(0), out);
        writeBinaryLittleEndian(static_cast<UInt64>(1), out);
        EXPECT_FALSE(decodePartFetchIndexGranularity(out.str()));
    }
    /// Client-side encoder refuses a constant whose total rows would overflow.
    {
        MergeTreeIndexGranularityConstant huge(std::numeric_limits<size_t>::max() / 2 + 1, 0, 3, false);
        EXPECT_TRUE(encodePartFetchIndexGranularity(huge).empty());
    }
    /// Max marks limit in the decoder.
    {
        WriteBufferFromOwnString out;
        writeBinaryLittleEndian(static_cast<UInt8>('A'), out);
        writeBinaryLittleEndian(static_cast<UInt64>(MAX_PART_FETCH_MARKS + 1), out);
        EXPECT_FALSE(decodePartFetchIndexGranularity(out.str()));
    }
}

/// G13: the values of a primary index are sent in the serialization of the key of the sender.
TEST(SharedMergeTreeFetchPrimaryKey, DescriptionTellsKeysApart)
{
    KeyDescription key;
    EXPECT_EQ(describePrimaryKeyForPartFetch(key), "");
    key.column_names = {"a", "b"};
    key.data_types = {std::make_shared<DataTypeUInt64>(), std::make_shared<DataTypeString>()};
    const String description = describePrimaryKeyForPartFetch(key);
    EXPECT_EQ(describePrimaryKeyForPartFetch(key), description);

    auto other_type = key;
    other_type.data_types[0] = std::make_shared<DataTypeUInt32>();
    EXPECT_NE(describePrimaryKeyForPartFetch(other_type), description);
    auto other_order = key;
    std::swap(other_order.column_names[0], other_order.column_names[1]);
    EXPECT_NE(describePrimaryKeyForPartFetch(other_order), description);
    auto prefix = key;
    prefix.column_names.pop_back();
    prefix.data_types.pop_back();
    EXPECT_NE(describePrimaryKeyForPartFetch(prefix), description);
}

/// G12: the replica that made a merge is asked first by a Coordinated fetch; the name can have any characters.
TEST(SharedMergeTreeFetchStrategy, RecordNamesTheReplicaOfTheMerge)
{
    StorageSharedMergeTree::PartRecord record;
    record.metadata_version = 3;
    record.merged_by = "intention";
    record.merged_on = "replica 1\nx";
    const auto parsed = StorageSharedMergeTree::PartRecord::parse(record.toString(/*with_extra_data=*/ true));
    EXPECT_EQ(parsed.merged_on, record.merged_on);
    EXPECT_EQ(parsed.merged_by, record.merged_by);
    EXPECT_EQ(parsed.metadata_version, 3);
    EXPECT_TRUE(StorageSharedMergeTree::PartRecord::parse(record.toString(/*with_extra_data=*/ false)).merged_on.empty());
}

#endif
