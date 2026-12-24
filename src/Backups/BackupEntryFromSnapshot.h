#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/BackupEntryWithChecksumCalculation.h>
#include <Backups/IBackup.h>


namespace DB
{

/// A file of a lightweight snapshot, as BACKUP FROM SNAPSHOT copies it (6d design 4.3): either an object of the disk the snapshot
/// was taken from, or a file stored in the snapshot itself.
struct SnapshotFile
{
    BackupPtr snapshot;
    String name;
    UInt64 size = 0;

    /// Only for a reference to an object.
    DiskPtr disk;
    String object_key;
    /// As it was when this BACKUP started. Every read is pinned to it.
    String etag;
};

/// The only way a file of the snapshot is read.
std::unique_ptr<ReadBufferFromFileBase> readSnapshotFile(const SnapshotFile & file, const ReadSettings & read_settings);

/// A backup entry made by BACKUP FROM SNAPSHOT. It is neither a remote nor an immutable file for the rest of the code: the data is
/// always copied, and only through `getReadBuffer`, because a native copy can't be conditional on the ETag.
class BackupEntryFromSnapshot : public BackupEntryWithChecksumCalculation
{
public:
    /// Without `checksum_` it is calculated from the data.
    BackupEntryFromSnapshot(SnapshotFile file_, const std::optional<UInt128> & checksum_);

    const SnapshotFile & getSnapshotFile() const { return file; }

    UInt64 getSize() const override { return file.size; }
    UInt128 getChecksum(const ReadSettings & read_settings) const override;
    std::optional<UInt128> getPartialChecksum(UInt64 limit, const ReadSettings & read_settings) const override;
    std::unique_ptr<SeekableReadBuffer> getReadBuffer(const ReadSettings & read_settings) const override;

    bool isFromSnapshot() const override { return true; }
    bool isNativeCopyAllowed() const override { return false; }
    String getRemotePath() const override { return file.object_key; }
    DiskPtr getDisk() const override { return file.disk; }

    DataSourceDescription getDataSourceDescription() const override;

protected:
    std::optional<UInt128> getPrecalculatedChecksum() const override { return checksum; }
    bool isPartialChecksumAllowed() const override { return false; }

private:
    const SnapshotFile file;
    const std::optional<UInt128> checksum;
};

}

#endif
