#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/VirtualParts.h>

using namespace DB;

namespace
{

using Updater = SharedMergeTreePartsUpdater;

const String PATCH = "patch-0123456789abcdef0123456789abcdef-all";

Coordination::Stat makeStat(int64_t czxid, int64_t mzxid)
{
    Coordination::Stat stat;
    stat.czxid = czxid;
    stat.mzxid = mzxid;
    return stat;
}

VirtualParts::Partition makePartition(int64_t czxid, int64_t mzxid)
{
    VirtualParts::Partition partition;
    partition.stat = makeStat(czxid, mzxid);
    return partition;
}

}

TEST(SharedMergeTreeViewApplied, NewPatchPartitionThatIsOnlyListed)
{
    const std::map<String, int64_t> targets{{"all", 20}};
    VirtualParts view;
    view.applyListing({"all"}, /*round=*/ 1, /*view_zxid=*/ 10);
    ASSERT_TRUE(view.apply("all", makePartition(1, 10)));

    /// A new patch partition is listed. Its first read is not consistent, the one of its original partition is, and that one is
    /// switched here.
    view.applyListing({"all", PATCH}, /*round=*/ 2, /*view_zxid=*/ 20);
    ASSERT_TRUE(view.apply("all", makePartition(1, 20)));
    view.setIncomplete(PATCH, true);
    Updater::AppliedPartitions applied{{"all", {makeStat(1, 20), {}}}};
    ASSERT_FALSE(view.getStats().partitions.contains(PATCH));
    EXPECT_FALSE(Updater::isViewApplied(view.getStats(), applied, 20, targets));

    /// Read, but not switched yet; then switched.
    ASSERT_TRUE(view.apply(PATCH, makePartition(20, 20)));
    EXPECT_FALSE(Updater::isViewApplied(view.getStats(), applied, 20, targets));
    applied[PATCH] = {makeStat(20, 20), makeStat(1, 20)};
    EXPECT_TRUE(Updater::isViewApplied(view.getStats(), applied, 20, targets));

    /// Incomplete again: its drop ranges or its records changed.
    view.setIncomplete(PATCH, true);
    EXPECT_FALSE(Updater::isViewApplied(view.getStats(), applied, 20, targets));
}

TEST(SharedMergeTreeViewApplied, PatchPartitionOfAnotherPartitionDoesNotMatter)
{
    VirtualParts view;
    view.applyListing({"0", PATCH}, 1, 10);
    ASSERT_TRUE(view.apply("0", makePartition(1, 10)));
    EXPECT_TRUE(Updater::isViewApplied(view.getStats(), {{"0", {makeStat(1, 10), {}}}}, 10, {{"0", 10}}));
}

TEST(SharedMergeTreeViewApplied, BoundaryOfPatchPartition)
{
    VirtualParts view;
    view.applyListing({"all", PATCH}, 1, 30);
    ASSERT_TRUE(view.apply("all", makePartition(1, 30)));
    ASSERT_TRUE(view.apply(PATCH, makePartition(5, 25)));
    const std::map<String, int64_t> targets{{"all", 20}};
    auto check = [&](std::optional<Coordination::Stat> boundary)
    {
        return Updater::isViewApplied(view.getStats(), {{"all", {makeStat(1, 30), {}}}, {PATCH, {makeStat(5, 25), boundary}}}, 20, targets);
    };
    EXPECT_FALSE(check({}));
    EXPECT_FALSE(check(makeStat(1, 19)));   /// Switched before the change.
    EXPECT_FALSE(check(makeStat(2, 25)));   /// Another instance of the original partition.
    EXPECT_TRUE(check(makeStat(1, 20)));    /// Not older than the target is enough.
    EXPECT_TRUE(check(makeStat(1, 30)));
}

TEST(SharedMergeTreeViewApplied, PartitionThatIsGone)
{
    VirtualParts view;
    view.applyListing({"all"}, 1, 10);
    ASSERT_TRUE(view.apply("all", makePartition(1, 10)));
    Updater::AppliedPartitions applied{{"all", {makeStat(1, 10), {}}}};
    EXPECT_FALSE(Updater::isViewApplied(view.getStats(), applied, 20, {{"all", 20}}));

    view.applyListing({}, 2, 20);
    EXPECT_FALSE(Updater::isViewApplied(view.getStats(), applied, 20, {{"all", 20}}));   /// Its absence is not confirmed yet.
    view.removeConfirmedAbsent("all");
    EXPECT_FALSE(Updater::isViewApplied(view.getStats(), applied, 20, {{"all", 20}}));   /// Not applied here yet.
    applied.clear();
    EXPECT_TRUE(Updater::isViewApplied(view.getStats(), applied, 20, {{"all", 20}}));
    EXPECT_FALSE(Updater::isViewApplied(view.getStats(), applied, 21, {{"all", 21}}));   /// The listing is older than the change.
}

/// An empty patch partition was removed from Keeper, and the round ends before its original partition was read again: the patch must not leave the
/// view, or the old parts of the original partition would lose their updates.
TEST(SharedMergeTreeViewApplied, PatchPartitionThatIsGoneStaysUndecided)
{
    VirtualParts view;
    view.applyListing({"all", PATCH}, /*round=*/ 1, /*view_zxid=*/ 10);
    ASSERT_TRUE(view.apply("all", makePartition(1, 10)));
    ASSERT_TRUE(view.apply(PATCH, makePartition(5, 10)));
    const auto patch_state = view.get(PATCH);

    for (UInt64 round = 2; round < 4; ++round)
    {
        EXPECT_EQ(view.applyListing({"all"}, round, 20), Strings{PATCH});
        EXPECT_TRUE(view.get().incomplete.contains(PATCH));
        EXPECT_TRUE(view.get(PATCH).has_value());
        EXPECT_FALSE(view.isSame(PATCH, &*patch_state));   /// A plan that was made before is not switched.
        EXPECT_FALSE(view.isSame(PATCH, nullptr));
        view.markVerified("all", round);   /// Does not decide about the patch.
        EXPECT_TRUE(view.get().incomplete.contains(PATCH));
    }

    ASSERT_TRUE(view.apply("all", makePartition(1, 20)));
    view.removeConfirmedAbsent(PATCH);
    EXPECT_TRUE(view.get().incomplete.empty());
    EXPECT_TRUE(view.isSame(PATCH, nullptr));
}

#endif
