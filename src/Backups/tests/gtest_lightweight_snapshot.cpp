#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Backups/BackupEntryFromRemotePath.h>
#include <Backups/BackupEntryFromSnapshot.h>
#include <Backups/BackupFileInfo.h>
#include <Backups/BackupFromSnapshot.h>
#include <Backups/BackupIO_Memory.h>
#include <Backups/BackupImpl.h>
#include <Backups/BackupInMemory.h>
#include <Backups/BackupSettings.h>
#include <Backups/DDLAdjustingForBackupVisitor.h>
#include <Backups/SnapshotCommon.h>
#include <Backups/SnapshotCreationGuard.h>
#include <Backups/SnapshotMountCleanup.h>
#include <Common/CurrentMetrics.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/tests/gtest_global_context.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/extractZooKeeperPathFromReplicatedTableDef.h>
#include <Backups/SnapshotMountReplay.h>

#include <limits>

using namespace DB;

namespace CurrentMetrics
{
    extern const Metric BackupsThreads;
    extern const Metric BackupsThreadsActive;
    extern const Metric BackupsThreadsScheduled;
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int AZURE_OBJECT_CHANGED_DURING_READ;
    extern const int BACKUP_ALREADY_EXISTS;
    extern const int BACKUP_DAMAGED;
    extern const int BACKUP_ENTRY_NOT_FOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int S3_ERROR;
    extern const int S3_OBJECT_CHANGED_DURING_READ;
    extern const int TIMEOUT_EXCEEDED;
}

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
    constexpr int64_t czxid = 0x1122334455667788;
    const String data = serializeSnapshotCommitRecord(info, czxid);
    EXPECT_EQ(static_cast<UInt8>(data[0]), 2);
    EXPECT_EQ(static_cast<UInt8>(data[1]), 0x88);

    const auto parsed = tryParseSnapshotCommitRecord(data);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->info, info);
    EXPECT_EQ(parsed->creation_czxid, czxid);

    /// Two creations with the same id and info: the records differ.
    EXPECT_NE(data, serializeSnapshotCommitRecord(info, czxid + 1));

    /// Empty info.
    const auto empty = tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord("", 1));
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->info.empty());

    /// A multi-byte UTF-8 info round-trips byte-for-byte.
    const String utf8 = "快照\xE4\xB8\xAD\xE6\x96\x87";
    const auto utf8_parsed = tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord(utf8, 1));
    ASSERT_TRUE(utf8_parsed.has_value());
    EXPECT_EQ(utf8_parsed->info, utf8);
}

TEST(LightweightSnapshot, CommitRecordParseFailures)
{
    EXPECT_FALSE(tryParseSnapshotCommitRecord("").has_value());
    /// Wrong version, including the former version 1 without creation_czxid.
    String wrong = serializeSnapshotCommitRecord("x", 1);
    wrong[0] = 3;
    EXPECT_FALSE(tryParseSnapshotCommitRecord(wrong).has_value());
    EXPECT_FALSE(tryParseSnapshotCommitRecord(String("\1\3abc")).has_value());
    /// The identity of the creation is cut off, or is not a czxid.
    EXPECT_FALSE(tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord("", 1).substr(0, 8)).has_value());
    EXPECT_FALSE(tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord("", 1).substr(0, 9)).has_value());
    EXPECT_FALSE(tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord("x", 0)).has_value());
    EXPECT_FALSE(tryParseSnapshotCommitRecord(serializeSnapshotCommitRecord("x", -1)).has_value());
    /// Truncated length prefix (no info bytes follow the varint).
    const String valid_prefix = serializeSnapshotCommitRecord("x", 1).substr(0, 1 + sizeof(UInt64));
    String truncated = valid_prefix;
    truncated.push_back(5);   /// claims 5 bytes of info, none present
    EXPECT_FALSE(tryParseSnapshotCommitRecord(truncated).has_value());
    /// A length prefix that is itself truncated (continuation bit with nothing after).
    String bad_varint = valid_prefix;
    bad_varint.push_back(static_cast<char>(0x80));
    EXPECT_FALSE(tryParseSnapshotCommitRecord(bad_varint).has_value());
    /// A varint that overflows 64 bits.
    String overflow = valid_prefix;
    for (size_t i = 0; i < 10; ++i)
        overflow.push_back(static_cast<char>(0xFF));
    EXPECT_FALSE(tryParseSnapshotCommitRecord(overflow).has_value());
    /// Trailing garbage after the declared info length is rejected.
    String trailing = serializeSnapshotCommitRecord("x", 1);
    trailing.push_back('!');
    EXPECT_FALSE(tryParseSnapshotCommitRecord(trailing).has_value());
    /// A length that exceeds the remaining bytes is rejected.
    String too_long = serializeSnapshotCommitRecord("abc", 1);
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
    EXPECT_FALSE(isSnapshotRemoteCandidate(std::make_shared<BackupEntryFromRemotePath>("key", 10, "endpoint", "bucket", DataSourceDescription{})));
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

/// 6d (design 4): BACKUP FROM SNAPSHOT.

namespace
{

template <typename Func>
int getErrorCode(Func && func)
{
    try
    {
        func();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

}

TEST(LightweightSnapshot, BackupHolderRecord)
{
    const String path = snapshotBackupHolderPath("s1", mount_a);
    EXPECT_EQ(path, "/clickhouse/snapshot/committed/s1/@backup-" + mount_a);
    const String name = "@backup-" + mount_a;
    /// It is neither a snapshot id, nor a pin, nor a holder of a mount.
    EXPECT_FALSE(isValidSnapshotId(name));
    EXPECT_FALSE(isCanonicalUUIDString(name));
    EXPECT_FALSE(tryGetMountIdFromHolderName(name));

    const String data = serializeSnapshotBackupHolder({"op\n1", "backup-destination-v1:2:S3"});
    const auto parsed = tryParseSnapshotBackupHolder(name, data);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->operation_id, "op\n1");
    EXPECT_EQ(parsed->destination, "backup-destination-v1:2:S3");

    EXPECT_FALSE(tryParseSnapshotBackupHolder(mount_a, data));
    EXPECT_FALSE(tryParseSnapshotBackupHolder("@mount-" + mount_a, data));
    EXPECT_FALSE(tryParseSnapshotBackupHolder("@backup-x", data));
    EXPECT_FALSE(tryParseSnapshotBackupHolder(name, ""));
    EXPECT_FALSE(tryParseSnapshotBackupHolder(name, data + "x"));
    EXPECT_FALSE(tryParseSnapshotBackupHolder(name, serializeSnapshotBackupHolder({"", "S3"})));
    EXPECT_FALSE(tryParseSnapshotBackupHolder(name, serializeSnapshotBackupHolder({"op", ""})));
}

TEST(LightweightSnapshot, BackupChecksumFromRemotePath)
{
    /// The formula every BACKUP has used so far, written out: it must not change, otherwise incremental backups stop matching.
    const std::vector<std::pair<String, UInt64>> blobs = {{"abc/def", 100}, {"xyz", 7}};
    CityHash_v1_0_2::uint128 expected(0, 0);
    UInt128 actual = 0;
    for (const auto & [remote_path, bytes] : blobs)
    {
        expected = CityHash_v1_0_2::CityHash128WithSeed(remote_path.data(), remote_path.size(), expected);
        expected = CityHash_v1_0_2::CityHash128WithSeed(reinterpret_cast<const char *>(&bytes), sizeof(bytes), expected);
        actual = updateChecksumFromRemotePath(actual, remote_path, bytes);
        EXPECT_EQ(actual, UInt128(expected));
    }
}

TEST(LightweightSnapshot, BackupPartChecksums)
{
    MergeTreeDataPartChecksums checksums;
    checksums.files.emplace("a.bin", MergeTreeDataPartChecksum(10, {1, 2}, 100, {3, 4}));
    checksums.files.emplace("count.txt", MergeTreeDataPartChecksum(1, {5, 6}));
    const String data = checksums.getSerializedString();

    const auto parsed = parseSnapshotPartChecksums(data, "checksums.txt");
    ASSERT_EQ(parsed.files.size(), 2u);
    const auto & listed = parsed.files.at("a.bin");
    /// The hash of the file, not of the uncompressed data.
    EXPECT_EQ(getSnapshotFileChecksum(listed, 10, "a.bin"), UInt128(CityHash_v1_0_2::uint128(1, 2)));

    const auto parse_error = [](const String & bad) { return getErrorCode([&] { parseSnapshotPartChecksums(bad, "checksums.txt"); }); };
    EXPECT_EQ(parse_error(""), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error("something else"), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error("checksums format version: 1\n"), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error("checksums format version: 5\n"), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error(data.substr(0, data.size() - 1)), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error(data + "x"), ErrorCodes::BACKUP_DAMAGED);

    const String text = "checksums format version: 2\n1 files:\na\n\tsize: 3\n\thash: 1 2\n\tcompressed: 0\n";
    EXPECT_EQ(parseSnapshotPartChecksums(text, "checksums.txt").files.at("a").file_size, 3u);
    EXPECT_EQ(parse_error(text + "\n"), ErrorCodes::BACKUP_DAMAGED);
    const String text_entry = "a\n\tsize: 3\n\thash: 1 2\n\tcompressed: 0\n";
    EXPECT_EQ(parse_error("checksums format version: 2\n2 files:\n" + text_entry + text_entry), ErrorCodes::BACKUP_DAMAGED);

    /// The body of version 3, it is also what version 4 compresses.
    const auto make_body = [](const Strings & names)
    {
        WriteBufferFromOwnString out;
        writeVarUInt(names.size(), out);
        for (const auto & name : names)
        {
            writeStringBinary(name, out);
            writeVarUInt(UInt64(3), out);
            writeBinaryLittleEndian(CityHash_v1_0_2::uint128(1, 2), out);
            writeBinaryLittleEndian(false, out);
        }
        return out.str();
    };
    const auto make_v4 = [](const String & body)
    {
        WriteBufferFromOwnString out;
        writeString("checksums format version: 4\n", out);
        {
            CompressedWriteBuffer compressed(out);
            writeString(body, compressed);
            compressed.finalize();
        }
        return out.str();
    };
    const String body = make_body({"a", "b"});
    const String repeated = make_body({"a", "a"});

    const String v3 = "checksums format version: 3\n" + body;
    const auto parsed_v3 = parseSnapshotPartChecksums(v3, "checksums.txt");
    ASSERT_EQ(parsed_v3.files.size(), 2u);
    EXPECT_EQ(getSnapshotFileChecksum(parsed_v3.files.at("b"), 3, "b"), UInt128(CityHash_v1_0_2::uint128(1, 2)));
    EXPECT_EQ(parse_error(v3.substr(0, v3.size() - 1)), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error(v3 + "x"), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error("checksums format version: 3\n" + repeated), ErrorCodes::BACKUP_DAMAGED);

    EXPECT_EQ(parseSnapshotPartChecksums(make_v4(body), "checksums.txt").files.size(), 2u);
    /// The extra byte is inside the same compressed block.
    EXPECT_EQ(parse_error(make_v4(body + "x")), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error(make_v4(repeated)), ErrorCodes::BACKUP_DAMAGED);

    /// A VarUInt that never ends, or doesn't fit into 64 bits, must not be taken for a small number.
    const String header_v3 = "checksums format version: 3\n";
    for (const auto & number : {String(10, '\x80'), String(9, '\x80') + '\x02', String(9, '\xFF') + '\x7F', String(5, '\x80')})
    {
        EXPECT_EQ(parse_error(header_v3 + number), ErrorCodes::BACKUP_DAMAGED);
        EXPECT_EQ(parse_error(make_v4(number)), ErrorCodes::BACKUP_DAMAGED);
        /// As the length of a name, after the number of files.
        EXPECT_EQ(parse_error(header_v3 + '\x01' + number), ErrorCodes::BACKUP_DAMAGED);
    }
    EXPECT_TRUE(parseSnapshotPartChecksums(header_v3 + String(1, '\0'), "checksums.txt").files.empty());
    /// The flag of compression is neither 0 nor 1.
    String bad_flag = make_body({"a"});
    bad_flag.back() = 2;
    EXPECT_EQ(parse_error(header_v3 + bad_flag), ErrorCodes::BACKUP_DAMAGED);

    /// 2^64 + 2 and 2^64.
    EXPECT_EQ(parse_error("checksums format version: 18446744073709551618\n0 files:\n"), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error("checksums format version: 2\n18446744073709551616 files:\n"), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error("checksums format version: 2\n files:\n"), ErrorCodes::BACKUP_DAMAGED);
    const auto make_v2 = [](const String & size, const String & hash, const String & flag)
    {
        return "checksums format version: 2\n1 files:\na\n\tsize: " + size + "\n\thash: " + hash + " 2\n\tcompressed: " + flag + "\n";
    };
    EXPECT_EQ(parseSnapshotPartChecksums(make_v2("18446744073709551615", "1", "0"), "checksums.txt").files.at("a").file_size,
        std::numeric_limits<UInt64>::max());
    EXPECT_EQ(parse_error(make_v2("18446744073709551619", "1", "0")), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error(make_v2("3", "18446744073709551617", "0")), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error(make_v2("", "1", "0")), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(parse_error(make_v2("3", "1", "7")), ErrorCodes::BACKUP_DAMAGED);

    /// The other readers are as tolerant as before.
    EXPECT_EQ(MergeTreeDataPartChecksums::deserializeFrom(make_v4(repeated)).files.size(), 1u);
    EXPECT_EQ(MergeTreeDataPartChecksums::deserializeFrom(make_v4(body + "x")).files.size(), 2u);

    EXPECT_EQ(getErrorCode([&] { getSnapshotFileChecksum(listed, 11, "a.bin"); }), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(getErrorCode([&] { getSnapshotFileChecksum(MergeTreeDataPartChecksum(10, {0, 0}), 10, "a.bin"); }), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(getSnapshotFileChecksum(MergeTreeDataPartChecksum(0, {0, 0}), 0, "empty"), UInt128(0));
}

TEST(LightweightSnapshot, BackupObjectProblem)
{
    using Problem = SnapshotObjectProblem;
    ObjectMetadata same;
    same.size_bytes = 10;
    same.etag = "e1";
    const auto judge = [](int code, const std::optional<ObjectMetadata> & metadata) { return findSnapshotObjectProblem(code, metadata, 10, "e1"); };

    EXPECT_EQ(judge(ErrorCodes::S3_ERROR, same), Problem::None);
    EXPECT_EQ(judge(ErrorCodes::S3_ERROR, std::nullopt), Problem::Removed);
    auto other = same;
    other.etag = "e2";
    EXPECT_EQ(judge(ErrorCodes::S3_ERROR, other), Problem::Replaced);
    other = same;
    other.size_bytes = 11;
    EXPECT_EQ(judge(ErrorCodes::S3_ERROR, other), Problem::Replaced);

    other = same;
    other.is_size_known = false;
    EXPECT_EQ(judge(ErrorCodes::S3_ERROR, other), Problem::Replaced);

    /// Another object was read: it doesn't matter what is there now.
    for (int code : {ErrorCodes::S3_OBJECT_CHANGED_DURING_READ, ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ})
    {
        EXPECT_EQ(judge(code, same), Problem::Replaced);
        EXPECT_EQ(judge(code, std::nullopt), Problem::Replaced);
    }
}

TEST(LightweightSnapshot, BackupStoppedOperationIsNotExplained)
{
    /// There is no disk, so an attempt to look at the object would crash.
    SnapshotFile file;
    file.name = "a";
    file.object_key = "key";
    for (int code : {ErrorCodes::QUERY_WAS_CANCELLED, ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT, ErrorCodes::TIMEOUT_EXCEEDED, ErrorCodes::MEMORY_LIMIT_EXCEEDED})
    {
        const auto fail = [&]
        {
            try
            {
                throw Exception(code, "stopped");
            }
            catch (...)
            {
                throwIfSnapshotFileChanged(file);
                throw;
            }
        };
        EXPECT_EQ(getErrorCode(fail), code);
    }
}

namespace
{

/// A backup in memory opened for reading.
BackupPtr openBackupWithMetadata(
    int version, const String & header, const String & files, const std::vector<std::pair<String, String>> & data_files = {})
{
    auto in_memory = std::make_shared<BackupInMemory>("b", std::weak_ptr<BackupsInMemoryHolder>{});
    {
        auto out = in_memory->writeFile(".backup");
        writeString(fmt::format(
            "<config><version>{}</version><deduplicate_files>1</deduplicate_files><timestamp>2026-12-25 00:00:00</timestamp>"
            "<uuid>{}</uuid><backup_id>s1</backup_id>{}<original_endpoint>e</original_endpoint><original_namespace>n</original_namespace>"
            "<contents>{}</contents></config>", version, mount_a, header, files), *out);
        out->finalize();
    }
    for (const auto & [name, data] : data_files)
    {
        auto out = in_memory->writeFile(name);
        writeString(data, *out);
        out->finalize();
    }
    BackupFactory::CreateParams params;
    params.open_mode = IBackup::OpenMode::READ;
    params.backup_info = BackupInfo::fromString("Memory('b')");
    params.snapshot_from_current_service = true;
    return std::make_shared<BackupImpl>(
        params, BackupImpl::ArchiveParams{}, std::make_shared<BackupReaderMemory>(in_memory, ReadSettings{}, WriteSettings{}));
}

String makeFileMetadata(const String & name, UInt64 size, const String & object_key, bool encrypted, char checksum_digit = '0')
{
    String res = fmt::format("<file><name>{}</name><size>{}</size>", name, size);
    if (!object_key.empty())
        res += "<object_key>" + object_key + "</object_key>";
    if (size)
        res += "<checksum>" + String(32, checksum_digit) + "</checksum>";
    if (encrypted)
        res += "<encrypted_by_disk>true</encrypted_by_disk>";
    return res + "</file>";
}

std::vector<SnapshotFile> getSnapshotFiles(const BackupPtr & snapshot)
{
    std::vector<SnapshotFile> files;
    for (const auto & name : snapshot->listFiles("", /*recursive=*/ true))
    {
        SnapshotFile file;
        file.snapshot = snapshot;
        file.name = name;
        file.size = snapshot->getFileSize(name);
        file.object_key = snapshot->getObjectKey(name);
        files.push_back(std::move(file));
    }
    return files;
}

}

TEST(LightweightSnapshot, BackupIsSnapshot)
{
    const String file = makeFileMetadata("a", 10, "key", false);
    const auto snapshot = openBackupWithMetadata(2, "", file);
    EXPECT_TRUE(snapshot->isLightweightSnapshot());
    EXPECT_FALSE(snapshot->hasBaseBackup());
    EXPECT_NO_THROW(checkBackupIsSnapshot(*snapshot));

    /// An ordinary backup with the same id.
    const auto ordinary = openBackupWithMetadata(1, "", makeFileMetadata("a", 0, "", false));
    EXPECT_FALSE(ordinary->isLightweightSnapshot());
    EXPECT_EQ(getErrorCode([&] { checkBackupIsSnapshot(*ordinary); }), ErrorCodes::BAD_ARGUMENTS);

    const auto incremental = openBackupWithMetadata(2, "<base_backup_uuid>" + mount_b + "</base_backup_uuid>", file);
    EXPECT_TRUE(incremental->hasBaseBackup());
    EXPECT_EQ(getErrorCode([&] { checkBackupIsSnapshot(*incremental); }), ErrorCodes::BAD_ARGUMENTS);
}

TEST(LightweightSnapshot, BackupObjectReferences)
{
    const auto check = [](const String & files) { return findFirstFilesOfSnapshotObjects(getSnapshotFiles(openBackupWithMetadata(2, "", files))); };
    const auto error = [&](const String & files) { return getErrorCode([&] { check(files); }); };
    const String a = makeFileMetadata("a", 10, "key", false);

    EXPECT_EQ(check(a + makeFileMetadata("b", 10, "key", false) + makeFileMetadata("c", 10, "other", false)
        + makeFileMetadata("empty", 0, "", false)), (std::vector<size_t>{0, 0, 2, 3}));

    /// The mark of encryption counts on any of the files that refer to the object.
    EXPECT_EQ(error(a + makeFileMetadata("b", 10, "key", true)), ErrorCodes::NOT_IMPLEMENTED);
    EXPECT_EQ(error(makeFileMetadata("a", 10, "key", true) + makeFileMetadata("b", 10, "key", false)), ErrorCodes::NOT_IMPLEMENTED);
    EXPECT_EQ(error(a + makeFileMetadata("b", 11, "key", false)), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(error(a + makeFileMetadata("b", 0, "other", false)), ErrorCodes::BACKUP_DAMAGED);
}

TEST(LightweightSnapshot, BackupInlineFiles)
{
    ThreadPool thread_pool(
        CurrentMetrics::BackupsThreads, CurrentMetrics::BackupsThreadsActive, CurrentMetrics::BackupsThreadsScheduled, /*max_threads_=*/ 2);
    /// All the entries are made before the destination is opened, so an error here means that nothing is written, whatever it is.
    /// Without objects neither a disk nor a context is needed.
    const auto make_entries = [&](const String & files, const std::vector<std::pair<String, String>> & data_files)
    {
        return makeBackupEntriesFromSnapshot(
            openBackupWithMetadata(2, "", files, data_files), BackupSettings{}, ReadSettings{}, /*context=*/ nullptr, thread_pool, nullptr);
    };
    const auto error = [&](const String & files, const std::vector<std::pair<String, String>> & data_files)
    {
        return getErrorCode([&] { make_entries(files, data_files); });
    };
    const String a = makeFileMetadata("a", 4, "", false, '1');

    const auto entries = make_entries(
        a + makeFileMetadata("b", 4, "", false, '2') + makeFileMetadata("empty", 0, "", false), {{"a", "aaaa"}, {"b", "bbbb"}});
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_NE(entries[0].second->getChecksum({}), entries[1].second->getChecksum({}));
    EXPECT_EQ(entries[2].second->getSize(), 0u);

    /// Longer and shorter than the metadata says.
    EXPECT_EQ(error(a, {{"a", "aaaaa"}}), ErrorCodes::BACKUP_DAMAGED);
    EXPECT_EQ(error(a, {{"a", "aaa"}}), ErrorCodes::BACKUP_DAMAGED);

    /// Two different files without checksums would be stored as one.
    EXPECT_EQ(error(makeFileMetadata("a", 4, "", false) + makeFileMetadata("b", 4, "", false), {{"a", "aaaa"}, {"b", "bbbb"}}),
        ErrorCodes::BACKUP_DAMAGED);

    EXPECT_EQ(error(makeFileMetadata("a", 4, "", true, '1'), {{"a", "aaaa"}}), ErrorCodes::NOT_IMPLEMENTED);
}

TEST(LightweightSnapshot, BackupSourceDisk)
{
    const auto make_disk = [](const String & name, bool is_cached, const String & metadata_path)
    {
        SnapshotSourceDisk disk;
        disk.name = name;
        disk.is_cached = is_cached;
        disk.identity = makeSourceInfo(mount_a);
        disk.identity.metadata_zookeeper_path = metadata_path;
        return disk;
    };
    const auto choose = [](const std::vector<SnapshotSourceDisk> & disks) { return chooseSnapshotSourceDisk(disks, "endpoint", "bucket").name; };

    EXPECT_EQ(choose({make_disk("s3", false, "/a")}), "s3");
    /// A `cache` disk and the disk under it.
    EXPECT_EQ(choose({make_disk("cache", true, "/a"), make_disk("s3", false, "/a")}), "s3");
    EXPECT_EQ(choose({make_disk("s3", false, "/a"), make_disk("cache", true, "/a")}), "s3");
    EXPECT_EQ(choose({make_disk("cache", true, "/a")}), "cache");
    EXPECT_EQ(getErrorCode([&] { choose({}); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(getErrorCode([&] { choose({make_disk("cache", true, "/a"), make_disk("s3", false, "/b")}); }), ErrorCodes::BAD_ARGUMENTS);
}

TEST(LightweightSnapshot, BackupEntryKinds)
{
    SnapshotFile file;
    file.name = "data/d/t/all_1_1_0/a.bin";
    file.size = 10;
    file.object_key = "key";
    const BackupEntryFromSnapshot entry(file, UInt128(5));
    EXPECT_TRUE(entry.isFromSnapshot());
    /// Otherwise the entry would be written as a reference, or copied by its path on the disk.
    EXPECT_FALSE(entry.isFromRemoteFile());
    EXPECT_FALSE(entry.isFromImmutableFile());
    EXPECT_FALSE(entry.isNativeCopyAllowed());
    EXPECT_TRUE(entry.getFilePath().empty());
    EXPECT_EQ(entry.getRemotePath(), "key");
    EXPECT_EQ(entry.getSize(), 10u);
    EXPECT_EQ(entry.getChecksum({}), UInt128(5));

    /// The entry that makes a snapshot is the other kind.
    const BackupEntryFromRemotePath remote("key", 10, "endpoint", "bucket", DataSourceDescription{});
    EXPECT_TRUE(remote.isFromRemoteFile());
    EXPECT_FALSE(remote.isFromSnapshot());
}

namespace
{

ResumableBackupProgress makeResumableProgress()
{
    ResumableBackupProgress progress;
    progress.destination = "backup-destination-v1:2:S3";
    progress.fingerprint = "f1";
    progress.snapshot_id = "s1";
    progress.backup_uuid = mount_a;
    progress.timestamp = "2026-12-25 00:00:00";
    return progress;
}

/// A session with a coordination service that lives in this process.
zkutil::ZooKeeperPtr makeTestKeeper()
{
    getContext();
    /// It's a part of the path of the session node.
    ServerUUID::setRandomForUnitTests();
    zkutil::ZooKeeperArgs args;
    args.implementation = "testkeeper";
    auto zookeeper = zkutil::ZooKeeper::create(args, nullptr, nullptr);
    zookeeper->createAncestors("/backups/resumable/x");
    return zookeeper;
}

const String resumable_path = "/backups/resumable/x";

}

TEST(LightweightSnapshot, ResumableProgressRecord)
{
    auto progress = makeResumableProgress();
    progress.files_done = 12345;
    const String data = serializeResumableBackupProgress(progress);
    const auto parsed = tryParseResumableBackupProgress(data);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->files_done, 12345u);
    EXPECT_EQ(serializeResumableBackupProgress(*parsed), data);

    EXPECT_FALSE(tryParseResumableBackupProgress(""));
    EXPECT_FALSE(tryParseResumableBackupProgress(data + "x"));
    const auto is_rejected = [](auto change)
    {
        auto bad = makeResumableProgress();
        change(bad);
        return !tryParseResumableBackupProgress(serializeResumableBackupProgress(bad));
    };
    EXPECT_TRUE(is_rejected([](auto & bad) { bad.destination = ""; }));
    EXPECT_TRUE(is_rejected([](auto & bad) { bad.fingerprint = ""; }));
    EXPECT_TRUE(is_rejected([](auto & bad) { bad.snapshot_id = "a/b"; }));
    EXPECT_TRUE(is_rejected([](auto & bad) { bad.backup_uuid = "x"; }));
    for (const auto * timestamp : {"", "x", "2026-12-25", "2026-12-25T00:00:00", "2026-12-25 00:00:0x", "2026-13-01 00:00:00", "2026-02-30 00:00:00",
             "2026-12-25 24:00:00", "2026-12-25 00:60:00", "2026-12-25 00:00:00 ", "0000-00-00 00:00:00", "<000-01-01 00:00:00",
             ":000-01-01 00:00:00", "Q000-01-01 00:00:00"})
        EXPECT_TRUE(is_rejected([&](auto & bad) { bad.timestamp = timestamp; })) << timestamp;
    for (const auto * number : {"", "-1", "1x", "18446744073709551616"})
        EXPECT_FALSE(tryParseResumableBackupProgress(data.substr(0, data.rfind("12345")) + number + "\n"));
}

TEST(LightweightSnapshot, ResumableFingerprint)
{
    struct Input
    {
        UUID snapshot_uuid = UUIDHelpers::generateV4();
        BackupSettings settings;
        BackupFileInfo info;
        SnapshotFile file;
    };
    const auto fingerprint = [](const Input & input)
    {
        BackupEntries entries;
        entries.emplace_back(input.info.file_name, std::make_shared<BackupEntryFromSnapshot>(input.file, UInt128(1)));
        return getResumableBackupFingerprint(input.snapshot_uuid, input.settings, {input.info}, entries);
    };

    Input input;
    input.settings.data_file_name_prefix_length = 3;
    input.info.file_name = "a";
    input.info.size = 10;
    input.info.checksum = 1;
    input.info.data_file_name = "d";
    input.file.object_key = "key";
    input.file.etag = "e1";
    const String original = fingerprint(input);
    EXPECT_EQ(fingerprint(input), original);

    const auto is_sensitive = [&](auto change)
    {
        Input changed = input;
        change(changed);
        return fingerprint(changed) != original;
    };
    EXPECT_TRUE(is_sensitive([](Input & x) { x.snapshot_uuid = UUIDHelpers::generateV4(); }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.settings.deduplicate_files = false; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.settings.data_file_name_generator = BackupDataFileNameGeneratorType::Checksum; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.settings.data_file_name_prefix_length = 4; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.settings.s3_storage_class = "STANDARD_IA"; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.info.file_name = "b"; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.info.size = 11; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.info.checksum = 2; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.info.data_file_name = "e"; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.file.object_key = "key2"; }));
    EXPECT_TRUE(is_sensitive([](Input & x) { x.file.etag = "e2"; }));

    EXPECT_FALSE(is_sensitive([](Input & x) { x.settings.resumable_backup_batch_size = 1; }));
    EXPECT_FALSE(is_sensitive([](Input & x) { x.settings.resumable_backup_batch_size_bytes = 1; }));
    EXPECT_FALSE(is_sensitive([](Input & x) { x.settings.id = "x"; }));
}

TEST(LightweightSnapshot, ResumableBatches)
{
    /// {size, whether the file has its own data file}
    const auto split = [](const std::vector<std::pair<UInt64, bool>> & files, UInt64 max_files, UInt64 max_new_bytes)
    {
        BackupFileInfos infos(files.size());
        for (size_t i = 0; i != files.size(); ++i)
        {
            infos[i].size = files[i].first;
            infos[i].data_file_index = files[i].second ? i : 0;
        }
        std::vector<size_t> ends;
        for (size_t begin = 0; begin != infos.size(); begin = ends.back())
            ends.push_back(findResumableBackupBatchEnd(infos, begin, max_files, max_new_bytes));
        return ends;
    };
    using Ends = std::vector<size_t>;
    EXPECT_EQ(split({}, 2, 100), Ends{});
    EXPECT_EQ(split({{1, true}, {1, true}, {1, true}, {1, true}}, 2, 100), (Ends{2, 4}));
    EXPECT_EQ(split({{1, true}, {1, true}, {1, true}}, 2, 100), (Ends{2, 3}));
    EXPECT_EQ(split({{50, true}, {50, true}, {1, true}}, 10, 100), (Ends{2, 3}));
    /// Too big for any batch.
    EXPECT_EQ(split({{1, true}, {1000, true}, {1, true}}, 10, 100), (Ends{1, 2, 3}));
    /// Duplicates add no new bytes.
    EXPECT_EQ(split({{60, true}, {60, false}, {60, false}, {40, true}}, 10, 100), (Ends{4}));
}

TEST(LightweightSnapshot, ResumableOwner)
{
    auto zookeeper = makeTestKeeper();
    const auto claim = [&](const ResumableBackupProgress & progress)
    {
        return std::make_unique<ResumableBackupOwner>(zookeeper, resumable_path, progress);
    };
    const auto files_done_in_keeper = [&] { return tryParseResumableBackupProgress(zookeeper->get(resumable_path))->files_done; };
    const String owner_path = resumable_path + "/owner";

    auto owner = claim(makeResumableProgress());
    EXPECT_FALSE(owner->isContinuingExistingProgress());
    EXPECT_TRUE(owner->isLocallyOwned());
    EXPECT_NO_THROW(owner->checkOwner());
    owner->saveCheckpoint(5);
    owner->saveCheckpoint(7);
    EXPECT_EQ(files_done_in_keeper(), 7u);
    EXPECT_EQ(getErrorCode([&] { claim(makeResumableProgress()); }), ErrorCodes::ABORTED);

    /// The next attempt continues with the UUID of the first one.
    owner.reset();
    EXPECT_FALSE(zookeeper->exists(owner_path));
    auto next = makeResumableProgress();
    next.backup_uuid = mount_b;
    owner = claim(next);
    EXPECT_TRUE(owner->isContinuingExistingProgress());
    EXPECT_EQ(owner->getProgress().backup_uuid, mount_a);
    EXPECT_EQ(owner->getProgress().files_done, 7u);

    /// The node is removed, and another attempt takes the progress over: the old one notices that and can't change anything.
    zookeeper->remove(owner_path);
    EXPECT_FALSE(owner->isLocallyOwned());
    auto new_owner = claim(next);
    EXPECT_EQ(getErrorCode([&] { owner->checkOwner(); }), ErrorCodes::ABORTED);
    EXPECT_EQ(getErrorCode([&] { owner->saveCheckpoint(100); }), ErrorCodes::ABORTED);
    EXPECT_EQ(getErrorCode([&] { owner->removeWithProgress(); }), ErrorCodes::ABORTED);
    owner.reset();
    EXPECT_TRUE(zookeeper->exists(owner_path));
    EXPECT_EQ(files_done_in_keeper(), 7u);
    EXPECT_TRUE(new_owner->isLocallyOwned());

    /// Another input.
    new_owner.reset();
    next.fingerprint = "f2";
    EXPECT_EQ(getErrorCode([&] { claim(next); }), ErrorCodes::BACKUP_ALREADY_EXISTS);
    EXPECT_FALSE(zookeeper->exists(owner_path));

    claim(makeResumableProgress())->removeWithProgress();
    EXPECT_FALSE(zookeeper->exists(resumable_path));
}

TEST(LightweightSnapshot, ResumableOwnerFailsBeforeDestinationIsOpened)
{
    auto zookeeper = makeTestKeeper();
    const String owner_path = resumable_path + "/owner";
    const auto make_owner = [&] { return std::make_unique<ResumableBackupOwner>(zookeeper, resumable_path, makeResumableProgress()); };

    /// Nothing can be in the destination, so nobody needs the new progress.
    make_owner().reset();
    EXPECT_FALSE(zookeeper->exists(resumable_path));

#if USE_LIBFIU
    /// The claim is applied, then a request fails, but the session is alive.
    FailPointInjection::enableFailPoint("keeper_fault_on_watch_request");
    EXPECT_NE(getErrorCode([&] { make_owner(); }), 0);
    FailPointInjection::disableFailPoint("keeper_fault_on_watch_request");
    EXPECT_FALSE(zookeeper->expired());
    EXPECT_FALSE(zookeeper->exists(resumable_path));
#endif

    make_owner()->keepProgress();
    EXPECT_TRUE(zookeeper->exists(resumable_path));
    EXPECT_FALSE(zookeeper->exists(owner_path));

    /// The progress that was there before is never removed.
    EXPECT_TRUE(make_owner()->isContinuingExistingProgress());
    EXPECT_TRUE(zookeeper->exists(resumable_path));
#if USE_LIBFIU
    FailPointInjection::enableFailPoint("keeper_fault_on_watch_request");
    EXPECT_NE(getErrorCode([&] { make_owner(); }), 0);
    FailPointInjection::disableFailPoint("keeper_fault_on_watch_request");
    EXPECT_TRUE(zookeeper->exists(resumable_path));
#endif
    EXPECT_FALSE(zookeeper->exists(owner_path));
    zookeeper->remove(resumable_path);

    /// Somebody has changed the new progress: it stays, but doesn't block the next attempt.
    auto owner = make_owner();
    zookeeper->set(resumable_path, "x");
    owner.reset();
    EXPECT_EQ(zookeeper->get(resumable_path), "x");
    EXPECT_FALSE(zookeeper->exists(owner_path));
    zookeeper->remove(resumable_path);

    /// The ownership is lost.
    owner = make_owner();
    zookeeper->remove(owner_path);
    owner.reset();
    EXPECT_TRUE(zookeeper->exists(resumable_path));
}

namespace
{

/// `max_execution_time` is in seconds, and the query has been running since the start of the machine.
QueryStatusPtr makeBackupQueryStatus(UInt64 max_execution_time, const String & timeout_overflow_mode)
{
    Settings settings;
    settings.set("max_execution_time", max_execution_time);
    settings.set("timeout_overflow_mode", timeout_overflow_mode);
    return std::make_shared<QueryStatus>(
        getContext().context,
        "BACKUP",
        /*normalized_query_hash_*/ 0,
        ClientInfo{},
        /*priority_handle_*/ QueryPriorities::Handle{},
        /*query_slot_*/ nullptr,
        /*memory_reservation_*/ nullptr,
        /*thread_group_*/ nullptr,
        IAST::QueryKind::Backup,
        settings,
        /*watch_start_nanoseconds*/ 1,
        /*is_internal*/ false);
}

}

TEST(LightweightSnapshot, BackupStopsOnTimeout)
{
    EXPECT_NO_THROW(checkBackupIsNotStopped(nullptr));

    ThreadPool thread_pool(
        CurrentMetrics::BackupsThreads, CurrentMetrics::BackupsThreadsActive, CurrentMetrics::BackupsThreadsScheduled, /*max_threads_=*/ 2);
    const auto snapshot = openBackupWithMetadata(2, "", makeFileMetadata("a", 4, "", false, '1'), {{"a", "aaaa"}});
    for (const String mode : {"throw", "break"})
    {
        for (UInt64 max_execution_time : {0, 1})
        {
            const auto query_status = makeBackupQueryStatus(max_execution_time, mode);
            const int expected = max_execution_time ? ErrorCodes::TIMEOUT_EXCEEDED : 0;
            EXPECT_EQ(getErrorCode([&] { checkBackupIsNotStopped(query_status); }), expected);
            /// The checks of the source stop too, long before the destination is opened.
            EXPECT_EQ(getErrorCode([&]
            {
                makeBackupEntriesFromSnapshot(snapshot, BackupSettings{}, ReadSettings{}, /*context=*/ nullptr, thread_pool, query_status);
            }), expected);
        }
    }
}

TEST(LightweightSnapshot, ResumableOwnerRejectsMalformedProgress)
{
    auto zookeeper = makeTestKeeper();
    auto progress = makeResumableProgress();
    progress.timestamp = "yesterday";
    const String data = serializeResumableBackupProgress(progress);
    zookeeper->create(resumable_path, data, zkutil::CreateMode::Persistent);
    EXPECT_EQ(getErrorCode([&] { ResumableBackupOwner(zookeeper, resumable_path, makeResumableProgress()); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(zookeeper->get(resumable_path), data);
    EXPECT_FALSE(zookeeper->exists(resumable_path + "/owner"));
}

TEST(LightweightSnapshot, BackupHolderAndOwnerShareSession)
{
    auto zookeeper = makeTestKeeper();
    const String committed_path = snapshotCommittedPath("s1");
    EXPECT_EQ(getErrorCode([&] { SnapshotBackupHolderNode(zookeeper, "s1", {"op", "S3"}); }), ErrorCodes::BACKUP_ENTRY_NOT_FOUND);
    zookeeper->createAncestors(committed_path + "/x");
    {
        const SnapshotBackupHolderNode holder(zookeeper, "s1", {"op", "S3"});
        EXPECT_EQ(zookeeper->getChildren(committed_path).size(), 1u);
    }
    EXPECT_TRUE(zookeeper->getChildren(committed_path).empty());

    /// The session of the holder is lost before the claim: the attempt can't own anything.
    const SnapshotBackupHolderNode holder(zookeeper, "s1", {"op", "S3"});
    zookeeper->finalize("test");
    EXPECT_NE(getErrorCode([&] { ResumableBackupOwner(zookeeper, resumable_path, makeResumableProgress()); }), 0);
}

TEST(LightweightSnapshot, ResumableOwnerLosesSession)
{
    auto zookeeper = makeTestKeeper();
    ResumableBackupOwner owner(zookeeper, resumable_path, makeResumableProgress());
    EXPECT_TRUE(owner.isLocallyOwned());
    zookeeper->finalize("test");
    EXPECT_FALSE(owner.isLocallyOwned());
    EXPECT_EQ(getErrorCode([&] { owner.checkLocallyOwned(); }), ErrorCodes::ABORTED);
    EXPECT_NE(getErrorCode([&] { owner.checkOwner(); }), 0);
}

TEST(LightweightSnapshot, CommitProof)
{
    using Proof = SnapshotCommitProof;
    auto get = [](bool is_new_session, bool is_marker_ours, bool is_commit_point_ours)
    {
        return getSnapshotCommitProof(is_new_session, is_marker_ours, is_commit_point_ours);
    };
    for (bool is_new_session : {false, true})
    {
        EXPECT_EQ(get(is_new_session, false, true), Proof::Committed);
        /// Unlocked since then, or the session is over; the marker and the commit point can be of another creation with the same id.
        EXPECT_EQ(get(is_new_session, false, false), Proof::Unknown);
    }
    /// The session that sent the multi reads after it.
    EXPECT_EQ(get(false, true, false), Proof::NotApplied);
    /// Another session: the multi can be applied after this read.
    EXPECT_EQ(get(true, true, false), Proof::OldSessionIsAlive);
}

#endif
