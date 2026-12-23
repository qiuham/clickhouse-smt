#include <Backups/BackupEntryFromSnapshot.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

BackupEntryFromSnapshot::BackupEntryFromSnapshot(
    const String & remote_path_,
    UInt64 size_,
    const String & endpoint_uri_,
    const String & namespace_str,
    const DataSourceDescription & data_source_description_)
    : remote_path(remote_path_)
    , size(size_)
    , endpoint_uri(endpoint_uri_)
    , namespace_(namespace_str)
    , data_source_description(data_source_description_)
{
}

UInt128 BackupEntryFromSnapshot::getChecksum(const ReadSettings &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "BackupEntryFromSnapshot does not read the object it references; its checksum is not computed during BACKUP");
}

std::unique_ptr<SeekableReadBuffer> BackupEntryFromSnapshot::getReadBuffer(const ReadSettings &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "BackupEntryFromSnapshot does not read the object it references; the object is copied on the destination side");
}

}
