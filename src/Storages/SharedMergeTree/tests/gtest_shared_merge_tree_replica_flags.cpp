#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Storages/StorageSharedMergeTree.h>

using namespace DB;

/// G11 (design 3.x): the pure decisions of the replica flags advertisement — what the periodic reconciliation must do when the
/// source of truth (server-level snapshot_cleaner_period != 0) and the own `flags/snapshot_cleaner_enabled` node (its
/// existence, value and owner) disagree, and which `flags` children are unknown to `dropReplica`. The Keeper multi that acts on
/// the decision (and the is_active instance / owner checks inside it) is exercised by the integration script
/// (test/phase2-scheduling/), not here.

TEST(SharedMergeTreeReplicaFlags, AdvertisementAction)
{
    constexpr std::string_view identifier = "id-1";
    constexpr int64_t client = 7;
    constexpr int64_t foreign = 8;

    /// No node: create when expected, nothing when not.
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(true, false, "", 0, client, identifier), ReplicaFlagsAdvertisementAction::Create);
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(false, false, "", 0, client, identifier), ReplicaFlagsAdvertisementAction::None);

    /// Our own node with the right value: nothing when expected, remove when not.
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(true, true, identifier, client, client, identifier), ReplicaFlagsAdvertisementAction::None);
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(false, true, identifier, client, client, identifier), ReplicaFlagsAdvertisementAction::Remove);

    /// Our own node with a stale (malformed) value: replace when expected, remove when not.
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(true, true, "old", client, client, identifier), ReplicaFlagsAdvertisementAction::Replace);
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(false, true, "old", client, client, identifier), ReplicaFlagsAdvertisementAction::Remove);

    /// A foreign owner (another session, or a persistent node with owner 0): never touched, whatever the value or expectation.
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(true, true, identifier, foreign, client, identifier), ReplicaFlagsAdvertisementAction::Skip);
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(true, true, "old", foreign, client, identifier), ReplicaFlagsAdvertisementAction::Skip);
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(false, true, identifier, foreign, client, identifier), ReplicaFlagsAdvertisementAction::Skip);
    EXPECT_EQ(computeReplicaFlagsAdvertisementAction(false, true, identifier, 0, client, identifier), ReplicaFlagsAdvertisementAction::Skip);
}

TEST(SharedMergeTreeReplicaFlags, Advertised)
{
    EXPECT_TRUE(replicaFlagsAdvertisesSnapshotCleaner(Strings{String(REPLICA_FLAG_SNAPSHOT_CLEANER)}));
    EXPECT_FALSE(replicaFlagsAdvertisesSnapshotCleaner({}));
    EXPECT_FALSE(replicaFlagsAdvertisesSnapshotCleaner({"other"}));
    /// The advertisement is recognized only by its exact name, not a prefix.
    EXPECT_FALSE(replicaFlagsAdvertisesSnapshotCleaner({"snapshot_cleaner_enabled_"}));
}

TEST(SharedMergeTreeReplicaFlags, UnknownChild)
{
    /// Every child is the known advertisement: nothing unknown.
    EXPECT_FALSE(replicaFlagsUnknownChild({}).has_value());
    EXPECT_FALSE(replicaFlagsUnknownChild(Strings{String(REPLICA_FLAG_SNAPSHOT_CLEANER)}).has_value());
    /// One unknown child: it is named (dropReplica refuses with it).
    auto unknown = replicaFlagsUnknownChild({"some_other_flag"});
    ASSERT_TRUE(unknown.has_value());
    EXPECT_EQ(*unknown, "some_other_flag");
    /// A mix of known and unknown children: the unknown one is reported in either order.
    unknown = replicaFlagsUnknownChild(Strings{String(REPLICA_FLAG_SNAPSHOT_CLEANER), "bogus"});
    ASSERT_TRUE(unknown.has_value());
    EXPECT_EQ(*unknown, "bogus");
    unknown = replicaFlagsUnknownChild(Strings{"bogus", String(REPLICA_FLAG_SNAPSHOT_CLEANER)});
    ASSERT_TRUE(unknown.has_value());
    EXPECT_EQ(*unknown, "bogus");
    /// The first unknown child is reported.
    unknown = replicaFlagsUnknownChild({"a", "b"});
    ASSERT_TRUE(unknown.has_value());
    EXPECT_EQ(*unknown, "a");
}

#endif
