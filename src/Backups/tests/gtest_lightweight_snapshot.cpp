#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Backups/BackupEntryFromSnapshot.h>
#include <Backups/DDLAdjustingForBackupVisitor.h>
#include <Backups/SnapshotCommon.h>
#include <Backups/SnapshotMountCleanup.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/extractZooKeeperPathFromReplicatedTableDef.h>
#include <Storages/SharedMergeTree/SnapshotMountReplay.h>

using namespace DB;

/// 6a (design 9.2): the pure, Keeper-free decisions of the lightweight-snapshot loop — the record wire formats, the id /
/// UUID / service-node filters, the lock-tree paths, the dead-lock reclaimer's delete fence, and the nine-way revalidation
/// decision. The Keeper multis that act on these decisions (the atomic parent+child create, the commit multi, the rollback,
/// the drop gate) are exercised by the integration script test/phase2-snapshot/, not by fake-Keeper tests here.

TEST(LightweightSnapshot, LockRecordRoundTrip)
{
    const SnapshotLockRecord record{1234, 5678};
    const String data = serializeSnapshotLockRecord(record);
    ASSERT_EQ(data.size(), 24u);
    EXPECT_EQ(static_cast<UInt8>(data[0]), 1);

    const auto parsed = tryParseSnapshotLockRecord(data);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->data_compressed_bytes, 1234u);
    EXPECT_EQ(parsed->data_uncompressed_bytes, 5678u);

    /// Zero sizes round-trip too.
    const auto zero = tryParseSnapshotLockRecord(serializeSnapshotLockRecord(SnapshotLockRecord{}));
    ASSERT_TRUE(zero.has_value());
    EXPECT_EQ(zero->data_compressed_bytes, 0u);
    EXPECT_EQ(zero->data_uncompressed_bytes, 0u);
}

TEST(LightweightSnapshot, LockRecordParseFailures)
{
    /// Wrong length.
    EXPECT_FALSE(tryParseSnapshotLockRecord("").has_value());
    EXPECT_FALSE(tryParseSnapshotLockRecord(String(23, '\0')).has_value());
    EXPECT_FALSE(tryParseSnapshotLockRecord(String(25, '\0')).has_value());

    /// Wrong version.
    String wrong_version = serializeSnapshotLockRecord({1, 1});
    wrong_version[0] = 2;
    EXPECT_FALSE(tryParseSnapshotLockRecord(wrong_version).has_value());

    /// A non-zero reserved byte.
    String bad_reserved = serializeSnapshotLockRecord({1, 1});
    bad_reserved[3] = 7;
    EXPECT_FALSE(tryParseSnapshotLockRecord(bad_reserved).has_value());
}

TEST(LightweightSnapshot, CommitRecordRoundTrip)
{
    const String info = "S3('https://s3.example', 'snap-1')";
    const String data = serializeSnapshotCommitRecord(info);
    EXPECT_EQ(static_cast<UInt8>(data[0]), 1);

    const auto parsed = tryParseSnapshotCommitRecord(data);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->info, info);

    /// Empty info.
    const auto empty = tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord(""));
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->info.empty());

    /// A multi-byte UTF-8 info round-trips byte-for-byte.
    const String utf8 = "快照\xE4\xB8\xAD\xE6\x96\x87";
    const auto utf8_parsed = tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord(utf8));
    ASSERT_TRUE(utf8_parsed.has_value());
    EXPECT_EQ(utf8_parsed->info, utf8);
}

TEST(LightweightSnapshot, CommitRecordParseFailures)
{
    EXPECT_FALSE(tryParseSnapshotCommitRecord("").has_value());
    /// Wrong version.
    String wrong = serializeSnapshotCommitRecord("x");
    wrong[0] = 2;
    EXPECT_FALSE(tryParseSnapshotCommitRecord(wrong).has_value());
    /// Truncated length prefix (no info bytes follow the varint).
    String truncated(1, '\1');
    truncated.push_back(5);   /// claims 5 bytes of info, none present
    EXPECT_FALSE(tryParseSnapshotCommitRecord(truncated).has_value());
    /// A length prefix that is itself truncated (continuation bit with nothing after).
    String bad_varint(1, '\1');
    bad_varint.push_back(static_cast<char>(0x80));
    EXPECT_FALSE(tryParseSnapshotCommitRecord(bad_varint).has_value());
    /// A varint that overflows 64 bits.
    String overflow(1, '\1');
    for (size_t i = 0; i < 10; ++i)
        overflow.push_back(static_cast<char>(0xFF));
    EXPECT_FALSE(tryParseSnapshotCommitRecord(overflow).has_value());
    /// Trailing garbage after the declared info length is rejected.
    String trailing = serializeSnapshotCommitRecord("x");
    trailing.push_back('!');
    EXPECT_FALSE(tryParseSnapshotCommitRecord(trailing).has_value());
    /// A length that exceeds the remaining bytes is rejected.
    String too_long = serializeSnapshotCommitRecord("abc");
    too_long.resize(too_long.size() - 1);
    EXPECT_FALSE(tryParseSnapshotCommitRecord(too_long).has_value());
}

TEST(LightweightSnapshot, SnapshotIdValidation)
{
    EXPECT_TRUE(isValidSnapshotId("snapshot-1"));
    EXPECT_TRUE(isValidSnapshotId("a"));
    EXPECT_TRUE(isValidSnapshotId("a.b"));
    EXPECT_TRUE(isValidSnapshotId("f5728353-44bb-4575-85e8-28deb893657a"));   /// A UUID id.
    EXPECT_TRUE(isValidSnapshotId("_x-y_0"));
    EXPECT_FALSE(isValidSnapshotId(""));
    EXPECT_FALSE(isValidSnapshotId("."));
    EXPECT_FALSE(isValidSnapshotId(".."));
    EXPECT_FALSE(isValidSnapshotId(".hidden"));
    EXPECT_FALSE(isValidSnapshotId("a/b"));
    EXPECT_FALSE(isValidSnapshotId("/a"));
    EXPECT_FALSE(isValidSnapshotId("a/"));
    EXPECT_FALSE(isValidSnapshotId("not@valid"));
    EXPECT_FALSE(isValidSnapshotId("a b"));
    EXPECT_FALSE(isValidSnapshotId("a:b"));
}

TEST(LightweightSnapshot, TableUuidValidation)
{
    EXPECT_TRUE(isValidTableUUIDString("f5728353-44bb-4575-85e8-28deb893657a"));
    EXPECT_TRUE(isValidTableUUIDString("F5728353-44BB-4575-85E8-28DEB893657A"));   /// upper-case hex is accepted
    EXPECT_FALSE(isValidTableUUIDString(""));
    EXPECT_FALSE(isValidTableUUIDString("f5728353-44bb-4575-85e8-28deb893657"));
    EXPECT_FALSE(isValidTableUUIDString("f5728353-44bb-4575-85e8-28deb893657aa"));
    EXPECT_FALSE(isValidTableUUIDString("g5728353-44bb-4575-85e8-28deb893657a"));  /// non-hex
    EXPECT_FALSE(isValidTableUUIDString("f5728353_44bb-4575-85e8-28deb893657a"));  /// wrong separator
    EXPECT_FALSE(isValidTableUUIDString("in_progress"));
}

TEST(LightweightSnapshot, ServiceNodes)
{
    EXPECT_TRUE(isSnapshotServiceNode("in_progress"));
    EXPECT_TRUE(isSnapshotServiceNode("committed"));
    EXPECT_TRUE(isSnapshotServiceNode("commit_mutex"));
    EXPECT_TRUE(isSnapshotServiceNode("mount_creating"));
    EXPECT_FALSE(isSnapshotServiceNode("f5728353-44bb-4575-85e8-28deb893657a"));
    EXPECT_FALSE(isSnapshotServiceNode("in_progress_"));
}

TEST(LightweightSnapshot, LockTreePaths)
{
    EXPECT_EQ(snapshotLockChildPath("u", "p", "s"), "/clickhouse/snapshot/u/p/s");
    EXPECT_EQ(snapshotLockParentPath("u", "p"), "/clickhouse/snapshot/u/p");
}

TEST(LightweightSnapshot, ReclaimDecision)
{
    const std::vector<String> committed{"a", "b"};
    const std::vector<String> in_progress{"c"};

    EXPECT_EQ(computeReclaimLockChildDecision("x", committed, in_progress), ReclaimLockChildDecision::Reclaim);
    EXPECT_EQ(computeReclaimLockChildDecision("a", committed, in_progress), ReclaimLockChildDecision::SkipCommitted);
    EXPECT_EQ(computeReclaimLockChildDecision("c", committed, in_progress), ReclaimLockChildDecision::SkipInProgress);
    EXPECT_EQ(computeReclaimLockChildDecision("a/b", committed, in_progress), ReclaimLockChildDecision::SkipUnknownId);
    EXPECT_EQ(computeReclaimLockChildDecision("..", committed, in_progress), ReclaimLockChildDecision::SkipUnknownId);
    EXPECT_EQ(computeReclaimLockChildDecision("", committed, in_progress), ReclaimLockChildDecision::SkipUnknownId);
}

namespace
{
SnapshotWrittenLock makeLock()
{
    SnapshotWrittenLock lock;
    lock.table_uuid = "f5728353-44bb-4575-85e8-28deb893657a";
    lock.partition_id = "202401";
    lock.part_name = "0_1_1_0";
    lock.parent_path = snapshotLockParentPath(lock.table_uuid, lock.part_name);
    lock.parent_czxid = 11;
    lock.parent_version = 0;
    lock.child_path = snapshotLockChildPath(lock.table_uuid, lock.part_name, "s");
    lock.child_czxid = 12;
    lock.child_version = 0;
    lock.child_data = serializeSnapshotLockRecord({100, 200});
    lock.part_dir_keeper_path = "/keep/parts/0_1_1_0";
    lock.part_dir_czxid = 13;
    lock.parts_record_path = "/t/parts/202401/0_1_1_0";
    lock.parts_record_czxid = 14;
    lock.parts_record_version = 3;
    lock.parts_record_text = "record";
    lock.metadata_version = 7;
    lock.alter_partition_version = 5;
    return lock;
}

SnapshotRevalidationCurrent matchingCurrent(const SnapshotWrittenLock & lock)
{
    SnapshotRevalidationCurrent current;
    current.parent_exists = true;
    current.parent_czxid = lock.parent_czxid;
    current.child_exists = true;
    current.child_czxid = lock.child_czxid;
    current.child_version = lock.child_version;
    current.child_data = lock.child_data;
    current.part_dir_exists = true;
    current.part_dir_czxid = lock.part_dir_czxid;
    current.parts_record_exists = true;
    current.parts_record_czxid = lock.parts_record_czxid;
    current.parts_record_version = lock.parts_record_version;
    current.parts_record_text = lock.parts_record_text;
    current.metadata_exists = true;
    current.metadata_version = lock.metadata_version;
    current.apv_exists = true;
    current.alter_partition_version = lock.alter_partition_version;
    return current;
}
}

TEST(LightweightSnapshot, RevalidationPasses)
{
    const auto lock = makeLock();
    EXPECT_EQ(computeSnapshotRevalidationFailure(lock, matchingCurrent(lock)), SnapshotRevalidationFailure::None);
}

TEST(LightweightSnapshot, RevalidationFailures)
{
    const auto lock = makeLock();

    {   /// Parent instance.
        auto current = matchingCurrent(lock);
        current.parent_exists = false;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::ParentInstance);
        current = matchingCurrent(lock);
        current.parent_czxid = 999;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::ParentInstance);
    }
    {   /// Child: missing, new instance, new version or new data.
        auto current = matchingCurrent(lock);
        current.child_exists = false;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::Child);
        current = matchingCurrent(lock);
        current.child_czxid = 999;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::Child);
        current = matchingCurrent(lock);
        current.child_version = 1;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::Child);
        current = matchingCurrent(lock);
        current.child_data = "other";
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::Child);
    }
    {   /// Part directory.
        auto current = matchingCurrent(lock);
        current.part_dir_exists = false;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::PartDir);
        current = matchingCurrent(lock);
        current.part_dir_czxid = 999;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::PartDir);
    }
    {   /// Parts record.
        auto current = matchingCurrent(lock);
        current.parts_record_exists = false;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::PartsRecord);
        current = matchingCurrent(lock);
        current.parts_record_czxid = 999;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::PartsRecord);
        current = matchingCurrent(lock);
        current.parts_record_version = 4;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::PartsRecord);
        current = matchingCurrent(lock);
        current.parts_record_text = "other";
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::PartsRecord);
    }
    {   /// metadata / alter_partition_version, including the "node gone" case (version 0 must not falsely match).
        auto current = matchingCurrent(lock);
        current.metadata_version = 8;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::Metadata);
        current = matchingCurrent(lock);
        current.metadata_exists = false;
        current.metadata_version = 0;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::Metadata);
        current = matchingCurrent(lock);
        current.alter_partition_version = 6;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::AlterPartitionVersion);
        current = matchingCurrent(lock);
        current.apv_exists = false;
        current.alter_partition_version = 0;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::AlterPartitionVersion);
    }
    {   /// drop range / unapplied patch / dropped.
        auto current = matchingCurrent(lock);
        current.drop_range_covers = true;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::DropRange);
        current = matchingCurrent(lock);
        current.unapplied_patch = true;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::UnappliedPatch);
        current = matchingCurrent(lock);
        current.table_dropped = true;
        EXPECT_EQ(computeSnapshotRevalidationFailure(lock, current), SnapshotRevalidationFailure::TableDropped);
    }
}

namespace
{

/// An entry with the given size and immutability; its data is never read.
class FakeBackupEntry : public IBackupEntry
{
public:
    FakeBackupEntry(UInt64 size_, bool immutable_) : size(size_), immutable(immutable_) {}

    UInt64 getSize() const override { return size; }
    UInt128 getChecksum(const ReadSettings &) const override { return {}; }
    std::unique_ptr<SeekableReadBuffer> getReadBuffer(const ReadSettings &) const override { return nullptr; }
    bool isFromImmutableFile() const override { return immutable; }
    DataSourceDescription getDataSourceDescription() const override { return {}; }

private:
    UInt64 size;
    bool immutable;
};

}

TEST(LightweightSnapshot, RemoteCandidate)
{
    EXPECT_FALSE(isSnapshotRemoteCandidate(nullptr));
    EXPECT_FALSE(isSnapshotRemoteCandidate(std::make_shared<FakeBackupEntry>(0, true)));
    EXPECT_FALSE(isSnapshotRemoteCandidate(std::make_shared<FakeBackupEntry>(10, false)));
    EXPECT_TRUE(isSnapshotRemoteCandidate(std::make_shared<FakeBackupEntry>(10, true)));

    /// An entry that already references an object isn't replaced again.
    EXPECT_FALSE(isSnapshotRemoteCandidate(std::make_shared<BackupEntryFromSnapshot>("key", 10, "endpoint", "bucket", DataSourceDescription{})));
}

/// 6c (design 5): the records of the mounts and the judgement of a pin.

namespace
{

const String mount_a = "aaaaaaaa-0000-4000-8000-000000000001";
const String mount_b = "bbbbbbbb-0000-4000-8000-000000000002";
const String source_uuid = "f5728353-44bb-4575-85e8-28deb893657a";

SnapshotMountSourceInfo makeSourceInfo(const String & mount_id)
{
    SnapshotMountSourceInfo info;
    info.mount_id = mount_id;
    info.snapshot_id = "s1";
    info.committed_czxid = 42;
    info.backup_uuid = "cccccccc-0000-4000-8000-000000000003";
    info.source_table_uuid = source_uuid;
    info.source_path_on_disk = "shared_merge_tree/x";
    info.metadata_type = "Keeper";
    info.metadata_zookeeper_name = "default";
    info.metadata_zookeeper_path = "/clickhouse/disks/s3";
    info.object_storage_type = "S3";
    info.objects_namespace = "bucket";
    info.endpoint = "https://s3.example/data";
    return info;
}

}

TEST(LightweightSnapshot, MountHolderRecord)
{
    const String name = snapshotMountHolderName(mount_a);
    EXPECT_EQ(name, "@mount-" + mount_a);
    /// The builds before 6c rely on this to leave the parent of a holder alone.
    EXPECT_FALSE(isValidSnapshotId(name));
    EXPECT_EQ(tryGetMountIdFromHolderName(name), mount_a);
    EXPECT_FALSE(tryGetMountIdFromHolderName("@mount-"));
    EXPECT_FALSE(tryGetMountIdFromHolderName("@mount-x"));
    EXPECT_FALSE(tryGetMountIdFromHolderName("@mount-AAAAAAAA-0000-4000-8000-000000000001"));
    EXPECT_FALSE(tryGetMountIdFromHolderName(mount_a));

    const String data = serializeSnapshotMountHolder({"s1", mount_a});
    EXPECT_EQ(data, "format version: 1\nsnapshot_id: s1\nmount_id: " + mount_a + "\n");
    const auto parsed = tryParseSnapshotMountHolder(name, data);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->snapshot_id, "s1");
    EXPECT_EQ(parsed->mount_id, mount_a);

    /// The name and the data must name the same mount.
    EXPECT_FALSE(tryParseSnapshotMountHolder(snapshotMountHolderName(mount_b), data));
    EXPECT_FALSE(tryParseSnapshotMountHolder(name, ""));
    EXPECT_FALSE(tryParseSnapshotMountHolder(name, data + "x"));
    EXPECT_FALSE(tryParseSnapshotMountHolder(name, data.substr(0, data.size() - 1)));
    EXPECT_FALSE(tryParseSnapshotMountHolder(name, "format version: 2\nsnapshot_id: s1\nmount_id: " + mount_a + "\n"));
    EXPECT_FALSE(tryParseSnapshotMountHolder(name, "format version: 1\nmount_id: " + mount_a + "\nsnapshot_id: s1\n"));
    EXPECT_FALSE(tryParseSnapshotMountHolder(name, serializeSnapshotMountHolder({"a/b", mount_a})));
}

TEST(LightweightSnapshot, MountGuardAndPinRecords)
{
    const auto guard = tryParseSnapshotMountGuard(serializeSnapshotMountGuard({"s1"}));
    ASSERT_TRUE(guard.has_value());
    EXPECT_EQ(guard->snapshot_id, "s1");
    EXPECT_FALSE(tryParseSnapshotMountGuard(""));
    EXPECT_FALSE(tryParseSnapshotMountGuard(serializeSnapshotMountGuard({""})));

    /// A name may hold any characters.
    const SnapshotMountPin pin{source_uuid, "/clickhouse/tables/a\\b", "db.`x\ny`"};
    const auto parsed = tryParseSnapshotMountPin(serializeSnapshotMountPin(pin));
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->source_table_uuid, pin.source_table_uuid);
    EXPECT_EQ(parsed->mounted_zookeeper_path, pin.mounted_zookeeper_path);
    EXPECT_EQ(parsed->mounted_table_name, pin.mounted_table_name);
    EXPECT_FALSE(tryParseSnapshotMountPin(serializeSnapshotMountPin({"x", "/t", "n"})));
    for (const auto * path : {"", "/", "t", "/t/", "//t", "/a//b", "/a/../b", "/a/./b", "/..", "/."})
        EXPECT_FALSE(tryParseSnapshotMountPin(serializeSnapshotMountPin({source_uuid, path, "n"})));
    /// An unknown escape sequence.
    EXPECT_FALSE(tryParseSnapshotMountPin(
        "format version: 1\nsource_table_uuid: " + source_uuid + "\nmounted_zookeeper_path: /t\nmounted_table_name: a\\t\n"));
}

TEST(LightweightSnapshot, MountSourceInfoRecord)
{
    auto info = makeSourceInfo(mount_a);
    const String data = serializeSnapshotMountSourceInfo(info);
    const auto parsed = tryParseSnapshotMountSourceInfo(data);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->mount_id, mount_a);
    EXPECT_EQ(parsed->committed_czxid, 42);
    EXPECT_EQ(serializeSnapshotMountSourceInfo(*parsed), data);

    /// A snapshot whose files are all inline has no endpoint.
    info.endpoint = "";
    EXPECT_TRUE(tryParseSnapshotMountSourceInfo(serializeSnapshotMountSourceInfo(info)));

    info = makeSourceInfo(mount_a);
    info.committed_czxid = 0;
    EXPECT_FALSE(tryParseSnapshotMountSourceInfo(serializeSnapshotMountSourceInfo(info)));
    info = makeSourceInfo("not-a-uuid");
    EXPECT_FALSE(tryParseSnapshotMountSourceInfo(serializeSnapshotMountSourceInfo(info)));
    info = makeSourceInfo(mount_a);
    info.source_path_on_disk += "/";
    EXPECT_FALSE(tryParseSnapshotMountSourceInfo(serializeSnapshotMountSourceInfo(info)));
    for (const auto * bad : {"../x", "a/../b", "a//b", "a/./b", "/a", "a/"})
    {
        auto copy = makeSourceInfo(mount_a);
        copy.source_path_on_disk = bad;
        EXPECT_FALSE(tryParseSnapshotMountSourceInfo(serializeSnapshotMountSourceInfo(copy)).has_value());
    }
    for (const auto * bad : {"//x", "/a//b", "/a/../b", "/a/./b", "/a/"})
    {
        auto copy = makeSourceInfo(mount_a);
        copy.metadata_zookeeper_path = bad;
        EXPECT_FALSE(tryParseSnapshotMountSourceInfo(serializeSnapshotMountSourceInfo(copy)).has_value());
    }
}

TEST(LightweightSnapshot, MountPinState)
{
    using State = SnapshotMountPinState;
    using Node = SnapshotMountTableState::Node;
    constexpr int64_t pin_czxid = 100;
    const auto judge = [&](const SnapshotMountTableState & state) { return computeSnapshotMountPinState("s1", mount_a, pin_czxid, state); };

    SnapshotMountTableState state;
    EXPECT_EQ(judge(state), State::TableRemoved);

    state.table = Node{pin_czxid, 0, 0};
    EXPECT_EQ(judge(state), State::NotMountedTable);

    /// `snapshot_mount` that cannot be parsed is not understood, so nothing is removed.
    state.mount = Node{pin_czxid, 0, 0};
    EXPECT_EQ(judge(state), State::Valid);

    state.source_info = makeSourceInfo(mount_b);
    EXPECT_EQ(judge(state), State::Contradiction);
    state.table->czxid = state.mount->czxid = pin_czxid + 1;
    EXPECT_EQ(judge(state), State::ReplacedByNewMount);

    /// The same `mount_id`, but another czxid of any of the two nodes, or another snapshot.
    state.source_info = makeSourceInfo(mount_a);
    EXPECT_EQ(judge(state), State::Contradiction);
    state.table->czxid = pin_czxid;
    EXPECT_EQ(judge(state), State::Contradiction);
    state.mount->czxid = pin_czxid;
    state.source_info->snapshot_id = "s2";
    EXPECT_EQ(judge(state), State::Contradiction);
    state.source_info->snapshot_id = "s1";

    /// DROP.
    state.dropped = Node{200, 0, 0};
    EXPECT_EQ(judge(state), State::DropInterrupted);
    state.drop_lock_exists = true;
    EXPECT_EQ(judge(state), State::BeingDropped);
    state.drop_lock_exists = false;
    state.replicas_node = Node{pin_czxid, 0, 0};
    EXPECT_EQ(judge(state), State::Valid);
    state.dropped.reset();
    EXPECT_EQ(judge(state), State::NoReplicas);
    state.ready_exists = true;
    EXPECT_EQ(judge(state), State::NoReplicas);
    state.ready_exists = false;
    state.creating_exists = true;
    EXPECT_EQ(judge(state), State::Valid);
    state.creating_exists = false;
    state.replicas_node.reset();
    EXPECT_EQ(judge(state), State::BeingDropped);
    state.replicas_node = Node{pin_czxid, 0, 0};

    /// Replicas that were only registered.
    SnapshotMountTableState::Replica replica;
    replica.name = "r1";
    replica.host = Node{pin_czxid, 0, 0};
    replica.never_activated = true;
    state.replicas = {replica, replica};
    EXPECT_EQ(judge(state), State::NeverActivated);
    state.creating_exists = true;
    EXPECT_EQ(judge(state), State::Valid);
    state.creating_exists = false;
    /// The data was published: another replica may still be activated.
    state.ready_exists = true;
    EXPECT_EQ(judge(state), State::Valid);
    state.ready_exists = false;
    state.replicas[1].never_activated = false;
    EXPECT_EQ(judge(state), State::Valid);
}

TEST(LightweightSnapshot, MountDiskIdentity)
{
    const auto info = makeSourceInfo(mount_a);
    /// Only the disk is compared.
    auto other = makeSourceInfo(mount_b);
    other.snapshot_id = "s2";
    other.source_path_on_disk = "shared_merge_tree/y";
    EXPECT_EQ(findSnapshotMountDiskDifference(info, other), "");

    auto difference = [&](String SnapshotMountSourceInfo::* field)
    {
        auto copy = info;
        copy.*field += "x";
        return findSnapshotMountDiskDifference(info, copy);
    };
    EXPECT_EQ(difference(&SnapshotMountSourceInfo::metadata_type), "metadata type");
    EXPECT_EQ(difference(&SnapshotMountSourceInfo::metadata_zookeeper_name), "Keeper name");
    EXPECT_EQ(difference(&SnapshotMountSourceInfo::metadata_zookeeper_path), "metadata path in Keeper");
    EXPECT_EQ(difference(&SnapshotMountSourceInfo::object_storage_type), "object storage type");
    EXPECT_EQ(difference(&SnapshotMountSourceInfo::objects_namespace), "namespace");
    EXPECT_EQ(difference(&SnapshotMountSourceInfo::endpoint), "endpoint");
}

TEST(LightweightSnapshot, MountEngineDecision)
{
    using Decision = SnapshotMountEngineDecision;
    const auto decide = computeSnapshotMountEngineDecision;

    for (const bool as_shared : {false, true})
    {
        EXPECT_EQ(decide("SharedMergeTree", "", as_shared), Decision::Mount);
        EXPECT_EQ(decide("SharedReplacingMergeTree", "", as_shared), Decision::Mount);
        EXPECT_EQ(decide("MergeTree", "", as_shared), Decision::NotShared);
        EXPECT_EQ(decide("Log", "", as_shared), Decision::NotShared);
        /// A view with a target table, and a view with an inner table.
        EXPECT_EQ(decide("", "", as_shared), Decision::NotShared);
        EXPECT_EQ(decide("", "MergeTree", as_shared), Decision::NotShared);
        EXPECT_EQ(decide("", "SharedAggregatingMergeTree", as_shared), Decision::ViewWithSharedInnerTable);
    }
    EXPECT_EQ(decide("ReplicatedMergeTree", "", false), Decision::NotShared);
    EXPECT_EQ(decide("ReplicatedMergeTree", "", true), Decision::ReplicatedAsShared);
    EXPECT_EQ(decide("", "ReplicatedMergeTree", false), Decision::NotShared);
    EXPECT_EQ(decide("", "ReplicatedMergeTree", true), Decision::ReplicatedAsShared);
}

TEST(LightweightSnapshot, MountExpandedKeeperPathTemplate)
{
    const String def = "/clickhouse/tables/{uuid}/{shard}";
    EXPECT_TRUE(isExpandedKeeperPathTemplate("/clickhouse/tables/{uuid}/default", def));
    EXPECT_TRUE(isExpandedKeeperPathTemplate(def, def));
    /// The UUID of another table, no value of a macro, another path.
    EXPECT_FALSE(isExpandedKeeperPathTemplate("/clickhouse/tables/6c26c26c-0000-4000-8000-000000000001/default", def));
    EXPECT_FALSE(isExpandedKeeperPathTemplate("/clickhouse/tables/{uuid}/", def));
    EXPECT_FALSE(isExpandedKeeperPathTemplate("/my/{uuid}/default", def));
    EXPECT_FALSE(isExpandedKeeperPathTemplate("/x/clickhouse/tables/{uuid}/default", def));
    /// The value of a macro may contain '/'.
    EXPECT_TRUE(isExpandedKeeperPathTemplate("/clickhouse/tables/{uuid}/dc1/01", def));
    /// Everything except the macros is taken literally.
    EXPECT_TRUE(isExpandedKeeperPathTemplate("/a.b/s1-{uuid}/x", "/a.b/{shard}-{uuid}/x"));
    EXPECT_FALSE(isExpandedKeeperPathTemplate("/aXb/s1-{uuid}/x", "/a.b/{shard}-{uuid}/x"));
    EXPECT_TRUE(isExpandedKeeperPathTemplate("/fixed", "/fixed"));
}

TEST(LightweightSnapshot, MountCommonKeeperPathInTableDef)
{
    auto check = [](const String & engine)
    {
        ParserCreateQuery parser;
        const auto ast = parseQuery(parser, "CREATE TABLE d.t (k UInt64, v UInt64) ENGINE = " + engine + " ORDER BY k",
            /*max_query_size=*/ 0, /*max_parser_depth=*/ 1000, /*max_parser_backtracks=*/ 1000000);
        return hasCommonZooKeeperPathInSharedTableDef(ast->as<const ASTCreateQuery &>());
    };
    EXPECT_TRUE(check("SharedMergeTree('/clickhouse/tables/{uuid}/default', '{replica}')"));
    EXPECT_TRUE(check("SharedReplacingMergeTree('/clickhouse/tables/{uuid}/default', '{replica}', v)"));
    /// A default path without {uuid} is possible too.
    EXPECT_TRUE(check("SharedMergeTree('/my/default/t', '{replica}')"));
    EXPECT_FALSE(check("SharedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')"));
    EXPECT_FALSE(check("SharedMergeTree('/{layer}/{uuid}/x', '{replica}')"));
    EXPECT_FALSE(check("SharedMergeTree"));
    EXPECT_FALSE(check("SharedReplacingMergeTree(v)"));
    EXPECT_FALSE(check("SharedMergeTree(concat('/x/', '{uuid}'), '{replica}')"));
    EXPECT_FALSE(check("ReplicatedMergeTree('/clickhouse/tables/{uuid}/default', '{replica}')"));
    EXPECT_FALSE(check("MergeTree"));
}

TEST(LightweightSnapshot, MountReplayConstructionState)
{
    using State = ReplayConstructionState;
    const String own = "table-uuid|server-uuid";
    EXPECT_EQ(computeReplayConstructionState(true, own, own), State::BrokenWithOwnReplica);
    EXPECT_EQ(computeReplayConstructionState(false, own, own), State::MalformedWithOwnReplica);
    /// No replica, or one of another table or of another server: it is not ours, so DROP must not touch it.
    for (const std::optional<String> & creator_info :
        {std::optional<String>{}, std::optional<String>{""}, std::optional<String>{"other|server-uuid"}, std::optional<String>{"table-uuid|other"}})
    {
        EXPECT_EQ(computeReplayConstructionState(true, creator_info, own), State::BrokenWithoutReplica);
        EXPECT_EQ(computeReplayConstructionState(false, creator_info, own), State::MalformedWithoutReplica);
    }
}

TEST(LightweightSnapshot, MountUnavailableIsReportedAsAnyException)
{
    try
    {
        throw SnapshotMountUnavailable(42, "Pin {} is gone", "x");
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), 42);
        EXPECT_EQ(e.message(), "Pin x is gone");
    }
}

TEST(LightweightSnapshot, MountRequestEstimate)
{
    EXPECT_EQ(estimateSnapshotMountRequestBytes(0), 256u);
    EXPECT_EQ(estimateSnapshotMountRequestBytes(1000), 1064u);
}

#endif
