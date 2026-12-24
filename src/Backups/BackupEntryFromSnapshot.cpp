#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/BackupEntryFromSnapshot.h>

#include <Backups/BackupFromSnapshot.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/IDisk.h>
#include <IO/ReadBufferFromFileBase.h>


namespace DB
{

std::unique_ptr<ReadBufferFromFileBase> readSnapshotFile(const SnapshotFile & file, const ReadSettings & read_settings)
{
    if (file.object_key.empty())
        return file.snapshot->readFile(file.name);

    StoredObject object(file.object_key, /*local_path_=*/ "", file.size);
    object.etag = file.etag;
    return file.disk->getObjectStorage()->readObject(object, read_settings);
}

BackupEntryFromSnapshot::BackupEntryFromSnapshot(SnapshotFile file_, const std::optional<UInt128> & checksum_)
    : file(std::move(file_))
    , checksum(checksum_)
{
}

UInt128 BackupEntryFromSnapshot::getChecksum(const ReadSettings & read_settings) const
{
    try
    {
        return BackupEntryWithChecksumCalculation::getChecksum(read_settings);
    }
    catch (...)
    {
        throwIfSnapshotFileChanged(file);
        throw;
    }
}

std::optional<UInt128> BackupEntryFromSnapshot::getPartialChecksum(UInt64 limit, const ReadSettings & read_settings) const
{
    try
    {
        return BackupEntryWithChecksumCalculation::getPartialChecksum(limit, read_settings);
    }
    catch (...)
    {
        throwIfSnapshotFileChanged(file);
        throw;
    }
}

std::unique_ptr<SeekableReadBuffer> BackupEntryFromSnapshot::getReadBuffer(const ReadSettings & read_settings) const
{
    return readSnapshotFile(file, read_settings);
}

DataSourceDescription BackupEntryFromSnapshot::getDataSourceDescription() const
{
    return file.disk ? file.disk->getDataSourceDescription() : DataSourceDescription{};
}

}

#endif
