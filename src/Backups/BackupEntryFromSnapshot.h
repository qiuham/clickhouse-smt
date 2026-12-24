#pragma once

#include <Backups/IBackupEntry.h>
#include <Disks/DiskType.h>

namespace DB
{

/// A backup entry that references one object of a SharedMergeTree part instead of copying it (docs web/19, design 4.1).
/// `isFromRemoteFile()` is true, so `buildFileInfoForBackupEntry` records the object key and `writeBackupEntries` skips
/// copying it (BackupFileInfo.cpp:128-132, BackupsWorker.cpp:891-895). The manifest stores `{object_key}` and, once,
/// `{original_endpoint}`/`{original_namespace}` (BackupImpl.cpp:557-561).
///
/// The entry never reads the object: the read-buffer/checksum entry points throw (they are unreachable because a remote
/// entry is never read during BACKUP). Only the producer's single-object determination touches the object metadata.
class BackupEntryFromSnapshot : public IBackupEntry
{
public:
    BackupEntryFromSnapshot(
        const String & remote_path_,
        UInt64 size_,
        const String & endpoint_uri_,
        const String & namespace_str,
        const DataSourceDescription & data_source_description_);

    UInt64 getSize() const override { return size; }
    UInt128 getChecksum(const ReadSettings &) const override;
    std::unique_ptr<SeekableReadBuffer> getReadBuffer(const ReadSettings &) const override;

    bool isFromFile() const override { return false; }
    bool isFromImmutableFile() const override { return false; }
    bool isFromRemoteFile() const override { return true; }
    bool isFromSnapshot() const override { return true; }
    String getRemotePath() const override { return remote_path; }
    String getEndpointURI() const override { return endpoint_uri; }
    String getNamespace() const override { return namespace_; }

    DataSourceDescription getDataSourceDescription() const override { return data_source_description; }

private:
    String remote_path;
    UInt64 size = 0;
    String endpoint_uri;
    String namespace_;
    DataSourceDescription data_source_description;
};

/// Whether a backup entry of a part may be replaced with a reference to its object. An empty file is never referenced: it
/// stays an ordinary entry, and a restore rejects zero-sized object-key entries.
inline bool isSnapshotRemoteCandidate(const BackupEntryPtr & entry)
{
    return entry && entry->getSize() != 0 && entry->isFromImmutableFile();
}

}
