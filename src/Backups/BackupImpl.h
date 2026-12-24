#pragma once

#include "config.h"
#include <Backups/BackupFactory.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/BackupInfo.h>
#include <Common/Logger_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>


namespace DB
{
class IBackupCoordination;
class IBackupReader;
class IBackupWriter;
class SeekableReadBuffer;
class WriteBufferFromFileBase;
class IArchiveReader;
class IArchiveWriter;
#if CLICKHOUSE_CLOUD && USE_SSL
class BackupEncryptionSidecar;
#endif

/// Implementation of IBackup.
/// Along with passed files it also stores backup metadata - a single file named ".backup" in XML format
/// which contains a list of all files in the backup with their sizes and checksums and information
/// whether the base backup should be used for each entry.
class BackupImpl : public IBackup
{
#if CLICKHOUSE_CLOUD
    /// Reopens a destination this backup already owns, which needs the writer, the lock file and the
    /// helpers below that claim and release it.
    friend class BackupResumer;
#endif
#if CLICKHOUSE_CLOUD && USE_SSL
    /// Owns `encryption_config.json` in the destination, which needs the writer, the reader and the
    /// archive name.
    friend class BackupEncryptionSidecar;
#endif

public:
    struct ArchiveParams
    {
        String archive_name;
        String password;
        String compression_method;
        int compression_level = 0;
        size_t max_volume_size = 0;
        size_t adaptive_buffer_max_size = 8 * DBMS_DEFAULT_BUFFER_SIZE;
    };

    using SnapshotReaderCreator = std::function<std::shared_ptr<IBackupReader>(const String &, const String &)>;

    /// RESTORE
    BackupImpl(
        BackupFactory::CreateParams params_,
        const ArchiveParams & archive_params_,
        std::shared_ptr<IBackupReader> reader_,
        SnapshotReaderCreator lightweight_snapshot_reader_creator_ = {});

    /// BACKUP
    BackupImpl(
        BackupFactory::CreateParams params_,
        const ArchiveParams & archive_params_,
        std::shared_ptr<IBackupWriter> writer_);

    /// UNLOCK
    BackupImpl(
        const BackupInfo & backup_info_,
        const ArchiveParams & archive_params_,
        std::shared_ptr<IBackupReader> reader_);

    ~BackupImpl() override;

    const String & getNameForLogging() const override { return backup_name_for_logging; }
    OpenMode getOpenMode() const override { return open_mode; }
    std::map<String, String> getEngineSettings() const override;
    time_t getTimestamp() const override { return timestamp; }
    UUID getUUID() const override { return *uuid; }
    const String & getBackupId() const override { return backup_id; }
    BackupPtr getBaseBackup() const override;
    size_t getNumFiles() const override;
    UInt64 getTotalSize() const override;
    size_t getNumEntries() const override;
    UInt64 getSizeOfEntries() const override;
    UInt64 getUncompressedSize() const override;
    UInt64 getCompressedSize() const override;
    size_t getNumReadFiles() const override;
    UInt64 getNumReadBytes() const override;
    bool directoryExists(const String & directory) const override;
    Strings listFiles(const String & directory, bool recursive) const override;
    bool hasFiles(const String & directory) const override;
    bool fileExists(const String & file_name) const override;
    bool fileExists(const SizeAndChecksum & size_and_checksum) const override;
    UInt64 getFileSize(const String & file_name) const override;
    UInt128 getFileChecksum(const String & file_name) const override;
    SizeAndChecksum getFileSizeAndChecksum(const String & file_name) const override;
    std::unique_ptr<ReadBufferFromFileBase> readFile(const String & file_name) const override;
    std::unique_ptr<ReadBufferFromFileBase> readFile(const String & file_name, const SizeAndChecksum & size_and_checksum) const override;
    size_t copyFileToDisk(const String & file_name, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const override;
    size_t copyFileToDisk(const SizeAndChecksum & size_and_checksum, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync) const override;
    void writeFile(const BackupFileInfo & info, BackupEntryPtr entry) override;
#if CLICKHOUSE_CLOUD && USE_SSL
    /// See `getBackupEncryptionKeyInfos`, which is how the rest of the code reaches it.
    BackupEncryptionSidecar & getEncryptionSidecar() const { return *encryption_sidecar; }
#endif
    bool supportsWritingInMultipleThreads() const override { return !use_archive; }
    void finalizeWriting() override;
    bool setIsCorrupted() noexcept override;
    bool tryRemoveAllFiles() noexcept override;
    void setOriginalEndpointAndNamespaceIfEmpty(const String & endpoint_, const String & namespace_) noexcept override;
#if CLICKHOUSE_CLOUD
    /// Removes the files of a backup that was finalized but whose lightweight-snapshot commit then provably failed (no
    /// committed marker): the readers key off the committed marker so the backup is invisible, but its `.backup` must not
    /// block a retry of the same destination. Unlike `tryRemoveAllFiles`, it does not require `setIsCorrupted` (which refuses
    /// a finalized backup), and it does not touch the lock file (already removed by `finalizeWriting`).
    bool removeBackupFilesAfterFailedSnapshotCommit() noexcept override;
#endif

private:
    void open();
    void close();

    void openArchive();
    void closeArchive(bool finalize);

    /// Writes the file ".backup" containing backup's metadata.
    void writeBackupMetadata() TSA_REQUIRES(mutex);
#if CLICKHOUSE_CLOUD
    /// Reached only while continuing an interrupted backup, whose manifest is already published.
    void recalculateMetadataCounters() TSA_REQUIRES(mutex);
#endif
    void readBackupMetadata() TSA_REQUIRES(mutex);

#if CLICKHOUSE_CLOUD
    size_t copyFileToDiskByObjectKey(const String & object_key, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode) const;
#endif

#if CLICKHOUSE_CLOUD
    String getObjectKey(const String & file_name) const override;
    String getOriginalNamespace() const override { return original_namespace; }
    String getOriginalEndpoint() const override { return original_endpoint; }
    bool isFileEncryptedByDisk(const String & object_key) const override;
    bool hasBaseBackup() const override;
    bool isLightweightSnapshot() const override;
#else
    String getObjectKey(const String & file_name) const;
#endif

    /// The helpers of the lightweight-snapshot (object-key) entries are defined in BackupImpl.cpp unconditionally, because
    /// copyObjectKeyEntryToDiskSynced() and readFileImpl() need them in every build.

    /// Returns the entry with this object key. Throws unless it can be restored: encrypted and zero-sized entries are rejected.
    BackupFileInfo getObjectKeyEntry(const String & object_key) const;
    void checkObjectKeyEntryIsSupported(const BackupFileInfo & info) const;

    /// The object storage of the destination disk, proven to hold the source object, and the ETag of that object.
    struct SameServiceSource
    {
        ObjectStoragePtr storage;
        String etag;
    };

    /// `snapshot_from_current_service`: checks that the destination disk writes to the same endpoint and namespace the snapshot
    /// was taken from, and that the source object exists there with the expected size.
    SameServiceSource validateSameServiceDestination(const DiskPtr & destination_disk, const BackupFileInfo & info) const;

    /// Reads the source object pinned to the ETag seen by validateSameServiceDestination().
    std::unique_ptr<ReadBufferFromFileBase> readSameServiceObject(const SameServiceSource & source, const BackupFileInfo & info) const;

    /// Returns the remote snapshot reader or throws if this backup has none.
    std::shared_ptr<IBackupReader> requireLightweightSnapshotReader() const;

    /// The same, and checks that the source object exists with the expected size.
    std::shared_ptr<IBackupReader> requireLightweightSnapshotReaderFor(const BackupFileInfo & info) const;

    /// Reads the source object with the remote snapshot reader, after all the checks above.
    std::unique_ptr<ReadBufferFromFileBase> readFileByObjectKey(const BackupFileInfo & info) const;

    /// Copies exactly `info.size` bytes, throws if the source is shorter or longer. Doesn't finalize the destination.
    void copyObjectKeyEntryData(ReadBufferFromFileBase & in, WriteBufferFromFileBase & out, const BackupFileInfo & info) const;

    /// Copies a lightweight-snapshot (object-key) entry to the destination through a live write buffer
    /// and fsyncs it (the optimized object-key copy exposes no buffer to fsync). Reached only in the
    /// cloud build, where object keys are present; defined unconditionally so it is type-checked everywhere.
    size_t copyObjectKeyEntryToDiskSynced(const String & object_key, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode) const;

    /// Returns the base backup or null if there is no base backup.
    std::shared_ptr<const IBackup> getBaseBackupUnlocked() const TSA_REQUIRES(mutex);

    /// Checks that a new backup doesn't exist yet.
    void checkBackupDoesntExist() const;

    /// Lock file named ".lock" and containing the UUID of a backup is used to own the place where we're writing the backup.
    /// Thus it will not be allowed to put any other backup to the same place (even if the BACKUP command is executed on a different node).
    void createLockFile();
    bool checkLockFile(bool throw_if_failed) const;
    /// Both return true only when the destination no longer holds this backup's lock file.
    bool removeLockFile();
    bool tryRemoveOwnLockFile() noexcept;

    /// The shared body of the file removal, without the `corrupted`/lock preconditions (the caller holds `mutex`).
    /// `check_and_remove_lock_file`: a pre-finalize cleanup also owns the destination lock and must fence and remove it; a
    /// post-finalize cleanup must not (the lock is already gone).
    bool removeAllFilesUnlocked(bool check_and_remove_lock_file) noexcept TSA_REQUIRES(mutex);

    /// Calculates and sets `compressed_size`.
    void setCompressedSize();

    std::unique_ptr<ReadBufferFromFileBase>
    readFileImpl(const String & file_name, const SizeAndChecksum & size_and_checksum, bool read_encrypted) const;

    const BackupFactory::CreateParams params;
    BackupInfo backup_info;
    const String backup_name_for_logging;
    const bool use_archive;
    const ArchiveParams archive_params;
    const OpenMode open_mode;
    /// Used to write data to destinated object storage.
    std::shared_ptr<IBackupWriter> writer;
    /// Used to read data from backup files.
    std::shared_ptr<IBackupReader> reader;
    /// Only used for lightweight backup, we read data from original object storage so the endpoint may be different from the backup files.
    std::shared_ptr<IBackupReader> lightweight_snapshot_reader;
    SnapshotReaderCreator lightweight_snapshot_reader_creator;
    String original_endpoint; /// endpoint of source disk, we need to write it to metafile to restore a snapshot.
    String original_namespace; /// namespace of source disk, we need to write it to metafile to restore a snapshot.

    BackupDataFileNameGeneratorType data_file_name_generator = BackupDataFileNameGeneratorType::FirstFileName;
    size_t data_file_name_prefix_length = 3;
    std::shared_ptr<IBackupCoordination> coordination;

    mutable std::mutex mutex;

    using SizeAndChecksum = std::pair<UInt64, UInt128>;
    std::map<String /* file_name */, SizeAndChecksum> file_names TSA_GUARDED_BY(mutex); /// Should be ordered alphabetically, see listFiles(). For empty files we assume checksum = 0.
    std::map<SizeAndChecksum, BackupFileInfo> file_infos TSA_GUARDED_BY(mutex); /// Information about files. Without empty files.
    /// Instead of `file_infos` when the backup is opened only for lookups (`CreateParams::for_file_lookups_only`): the sizes
    /// and checksums of its files, sorted and without duplicates. Without empty files.
    std::vector<SizeAndChecksum> sizes_and_checksums TSA_GUARDED_BY(mutex);
    /// object_key -> file name, only used by lightweight snapshot
    std::unordered_map<String, String> file_object_keys TSA_GUARDED_BY(mutex);
    std::unordered_map<String, BackupFileInfo> lightweight_snapshot_file_infos TSA_GUARDED_BY(mutex);

    std::optional<UUID> uuid;
    String backup_id; /// Set from params on write, from the manifest on read; empty for legacy backups without the field.
    time_t timestamp = 0;
    size_t num_files = 0;
    UInt64 total_size = 0;
    size_t num_entries = 0;
    UInt64 size_of_entries = 0;
    UInt64 uncompressed_size = 0;
    UInt64 compressed_size = 0;
    mutable size_t num_read_files = 0;
    mutable UInt64 num_read_bytes = 0;
    int version{};
    mutable std::optional<BackupInfo> base_backup_info;
    mutable std::shared_ptr<const IBackup> base_backup;
    mutable std::optional<UUID> base_backup_uuid;
    /// Whether metadata has a marker to copy `S3` credentials from this backup locator to the base backup locator.
    bool base_backup_copy_s3_credentials_from_backup = false;
    std::shared_ptr<IArchiveReader> archive_reader;
    std::shared_ptr<IArchiveWriter> archive_writer;
    String lock_file_name;
#if CLICKHOUSE_CLOUD && USE_SSL
    /// `encryption_config.json` next to the backup, if this one holds files of KMS-encrypted disks.
    /// It keeps the keys and its own size, which the sizes reported here include.
    std::unique_ptr<BackupEncryptionSidecar> encryption_sidecar;
#endif
    String lock_file_contents;
    std::atomic<bool> lock_file_before_first_file_checked = false;

    bool writing_finalized = false;
    bool corrupted = false;
    /// Outcome of the one own-lock cleanup a failed `open` performs; see `tryRemoveOwnLockFile`.
    std::optional<bool> own_lock_cleanup_result;
    /// Whether this `open` wrote the destination lock, which is what makes it ours to take back.
    bool created_own_lock_file = false;
    const LoggerPtr log;
};

}
