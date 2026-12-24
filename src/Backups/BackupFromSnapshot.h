#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/BackupEntryFromSnapshot.h>
#include <Backups/IBackupEntry.h>
#include <Backups/SnapshotCommon.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>

#include <optional>
#include <vector>


namespace DB
{

class ASTBackupQuery;
struct BackupInfo;
struct BackupSettings;
struct ObjectMetadata;
struct ReadSettings;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/// BACKUP FROM SNAPSHOT copies a lightweight snapshot to an ordinary backup (6d design 4).

/// The checks of the query itself, before anything is opened.
void checkBackupFromSnapshotQuery(const ASTBackupQuery & query, const BackupSettings & backup_settings);

/// `backup_info` as it was written in the query, prepared to be used for the whole operation: its named collection is frozen, and
/// neither the name of the collection nor any credentials get to the logs and to system.backups.
BackupInfo prepareLocatorForBackupFromSnapshot(const BackupInfo & backup_info, const ContextPtr & context);

/// The opened backup is a lightweight snapshot, as far as its metadata tells.
void checkBackupIsSnapshot(const IBackup & backup);

/// The ephemeral node that doesn't let the snapshot be unlocked while it is copied (6d design 4.5). Removed by the destructor.
class SnapshotBackupHolderNode
{
public:
    /// Throws BACKUP_ENTRY_NOT_FOUND if the snapshot is not committed.
    SnapshotBackupHolderNode(const ContextPtr & context, const String & snapshot_id, const SnapshotBackupHolder & holder);

private:
    zkutil::ZooKeeperPtr zookeeper;
    zkutil::EphemeralNodeHolder::Ptr node;
};

/// The destination as it is written to the holder: without credentials. Its named collection must be frozen.
String getSnapshotBackupDestination(const BackupInfo & backup_info, const ContextPtr & context);

/// Makes an entry for every file of the snapshot, ordered by name. Checks that all the objects exist and have the expected sizes.
BackupEntries makeBackupEntriesFromSnapshot(
    const BackupPtr & snapshot,
    const BackupSettings & backup_settings,
    const ReadSettings & read_settings,
    const ContextPtr & context,
    ThreadPool & thread_pool,
    const QueryStatusPtr & process_list_element);

/// To be called while an exception is handled that was thrown when `file` was being copied or read. If the reason is that the
/// source object was removed or replaced, throws an exception that tells that. Otherwise returns, and the caller must rethrow.
/// A cancellation, a timeout and a lack of memory are never explained that way.
void throwIfSnapshotFileChanged(const SnapshotFile & file);

/// The decisions behind the functions above.

enum class SnapshotObjectProblem : UInt8
{
    None,
    Removed,
    Replaced,
};
/// `metadata` is what the object storage tells about the object after the exception, nullopt if the object doesn't exist.
SnapshotObjectProblem findSnapshotObjectProblem(
    int exception_code, const std::optional<ObjectMetadata> & metadata, UInt64 expected_size, const String & expected_etag);

/// For every file, the index of the first file that refers to the same object (or is the only one). A file with an object key is
/// checked against the metadata of the snapshot: it isn't empty, isn't encrypted and has the same size as the others.
std::vector<size_t> findFirstFilesOfSnapshotObjects(const std::vector<SnapshotFile> & files);

struct SnapshotSourceDisk
{
    String name;
    DiskPtr disk;
    bool is_cached = false;
    /// Only the six fields of the disk are set.
    SnapshotMountSourceInfo identity;
};
/// `candidates` are the disks with the endpoint and the namespace of the snapshot. Disks over the same storage count as one.
SnapshotSourceDisk chooseSnapshotSourceDisk(
    const std::vector<SnapshotSourceDisk> & candidates, const String & endpoint, const String & objects_namespace);

/// Parses `checksums.txt`. Throws BACKUP_DAMAGED if anything is wrong with it, including the versions without the hashes of files.
MergeTreeDataPartChecksums parseSnapshotPartChecksums(const String & data, const String & file_name);

/// The checksum of a file listed in `checksums.txt`: the same one an ordinary BACKUP takes. Throws BACKUP_DAMAGED if it can't be right.
UInt128 getSnapshotFileChecksum(const MergeTreeDataPartChecksum & listed, UInt64 size, const String & file_name);

}

#endif
