#include "config.h"

#if CLICKHOUSE_CLOUD && USE_SSL

#include <Backups/BackupEncryptionSidecar.h>

#include <Backups/BackupIO.h>
#include <Backups/BackupImpl.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

BackupEncryptionSidecar::BackupEncryptionSidecar(BackupImpl & backup_)
    : backup(backup_)
{
}

void BackupEncryptionSidecar::read()
{
    if (backup.reader && backup.reader->fileExists(fileName()))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Backup {} has the file {}: it holds files of disks encrypted with the keys of a key management service, "
            "which this build does not support", backup.backup_name_for_logging, fileName());
}

bool BackupEncryptionSidecar::existsInDestination() const
{
    return backup.writer && backup.writer->fileExists(fileName());
}

}

#endif
