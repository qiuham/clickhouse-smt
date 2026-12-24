#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/BackupEntryFromSnapshot.h>
#include <Backups/IBackupEntry.h>
#include <Backups/SnapshotCommon.h>
#include <Common/Logger_fwd.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>

#include <atomic>
#include <memory>
#include <optional>
#include <vector>


namespace DB
{

class ASTBackupQuery;
struct BackupFileInfo;
using BackupFileInfos = std::vector<BackupFileInfo>;
struct BackupInfo;
struct BackupSettings;
struct ObjectMetadata;
struct ReadSettings;
class Exception;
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
    SnapshotBackupHolderNode(zkutil::ZooKeeperPtr zookeeper_, const String & snapshot_id, const SnapshotBackupHolder & holder);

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

/// Resumable BACKUP FROM SNAPSHOT (6d design 4.6 - 4.10): the files are copied in batches, and the progress is kept in Keeper:
///   {backups.zookeeper_path}/resumable/{hash of the destination}         persistent, data = ResumableBackupProgress
///   {backups.zookeeper_path}/resumable/{hash of the destination}/owner   ephemeral, data = a random token of the running attempt
struct ResumableBackupProgress
{
    String destination;     /// BackupFactory::getDestinationIdentity
    String fingerprint;     /// getResumableBackupFingerprint
    String snapshot_id;
    String backup_uuid;     /// All the attempts write the same lock file and the same metadata.
    String timestamp;       /// As it's written in the metadata.
    UInt64 files_done = 0;  /// The files are ordered by name, so one number is enough.
};
String serializeResumableBackupProgress(const ResumableBackupProgress & progress);
std::optional<ResumableBackupProgress> tryParseResumableBackupProgress(std::string_view data);

/// The settings that cannot be used. To be called before the settings of the query are parsed: any value of them is rejected.
void checkSettingsOfResumableBackupFromSnapshot(const ASTBackupQuery & query);
/// The check of the destination, before anything is opened. The named collection of `backup_info` must be frozen.
void checkDestinationOfResumableBackupFromSnapshot(const BackupInfo & backup_info, const ContextPtr & context);

/// Throws if the query is cancelled or its time is over, with `timeout_overflow_mode = 'break'` too: a part of a backup is of no use.
void checkBackupIsNotStopped(const QueryStatusPtr & process_list_element);

/// The Keeper path of the progress. The named collection of `backup_info` must be frozen.
String getResumableBackupProgressPath(const BackupInfo & backup_info, const ContextPtr & context);
void createAncestorsOfResumableBackupProgress(
    const String & progress_path, const ContextPtr & context, const QueryStatusPtr & process_list_element);

/// Everything the contents of the destination depend on: if it's the same, the N-th file is the same one with the same data.
/// `file_infos` are the final ones, for each of `entries`.
String getResumableBackupFingerprint(
    const UUID & snapshot_uuid, const BackupSettings & backup_settings, const BackupFileInfos & file_infos, const BackupEntries & entries);

/// The end of the batch that starts from the file `begin`.
size_t findResumableBackupBatchEnd(const BackupFileInfos & file_infos, size_t begin, UInt64 max_files, UInt64 max_new_bytes);

/// Tells in `e` how to give up the unfinished backup, if there is one at this destination and `e` means that it can't be continued.
void addHowToGiveUpResumableBackup(Exception & e, const BackupInfo & backup_info, const ContextPtr & context);

/// The right of an attempt to write to the destination. It belongs to the Keeper session it was claimed in, the session is never replaced.
/// It must be the session of SnapshotBackupHolderNode: when it ends, the snapshot can be unlocked, so the attempt must stop too.
/// It must outlive all the writes of the attempt: the destructor lets another attempt start.
/// The destructor also removes the progress if this attempt has created it and `keepProgress` was not called.
class ResumableBackupOwner
{
public:
    /// Creates the progress, or claims the one an interrupted attempt has left. Throws if another attempt is running, or if the progress
    /// was made from something else.
    ResumableBackupOwner(zkutil::ZooKeeperPtr zookeeper_, const String & progress_path_, const ResumableBackupProgress & new_progress);
    ~ResumableBackupOwner();

    ResumableBackupOwner(const ResumableBackupOwner &) = delete;
    ResumableBackupOwner & operator=(const ResumableBackupOwner &) = delete;

    const ResumableBackupProgress & getProgress() const { return progress; }
    bool isContinuingExistingProgress() const { return continuing_existing_progress; }

    /// Reads the node. Throws if it isn't ours anymore, or if it can't be read.
    void checkOwner() const;

    /// Without a request: becomes false when the node is removed or the session ends.
    bool isLocallyOwned() const;
    void checkLocallyOwned() const;

    /// To be called as soon as the destination may have something of this backup, the lock file first of all.
    void keepProgress() { keep_progress = true; }

    /// Implies `keepProgress`.
    void saveCheckpoint(UInt64 files_done);

    /// Removes the progress together with the ownership.
    void removeWithProgress();

private:
    void claim(const ResumableBackupProgress & new_progress);
    void installWatch();
    void release() noexcept;

    enum class MultiResult : UInt8
    {
        Applied,
        NotOwner,
        /// We are still the owner, but one of the requests has failed.
        RequestFailed,
    };
    MultiResult tryMultiAsOwner(const Coordination::Requests & requests);
    void multiAsOwner(const Coordination::Requests & requests);
    [[noreturn]] void throwNotOwner() const;

    const zkutil::ZooKeeperPtr zookeeper;
    const String progress_path;
    const String owner_path;
    const String token;
    ResumableBackupProgress progress;
    bool continuing_existing_progress = false;
    bool keep_progress = false;
    int64_t owner_czxid = 0;
    int64_t progress_czxid = 0;
    int32_t progress_version = 0;
    /// Set by the watch, which may outlive this object.
    const std::shared_ptr<std::atomic_bool> owner_lost = std::make_shared<std::atomic_bool>(false);
    bool released = false;
    const LoggerPtr log;
};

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
