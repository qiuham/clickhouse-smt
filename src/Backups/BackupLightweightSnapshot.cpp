#include "config.h"

#if CLICKHOUSE_CLOUD

/// Lightweight snapshots (docs web/19): definitions of the members that official headers declare under
/// CLICKHOUSE_CLOUD (IBackup.h, BackupImpl.h, BackupsWorker.h) and of BackupsHelper.h.
/// This build does not support lightweight snapshots: a backup has no remote objects of a snapshot,
/// a table is never restored as a mount of a snapshot, and the operations on snapshots throw.

#include <Backups/BackupImpl.h>
#include <Backups/BackupsHelper.h>
#include <Backups/BackupsWorker.h>
#include <Backups/IBackup.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

const String & IBackup::getRemoteDiskName(const String &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight snapshots are not supported in this build");
}

String IBackup::getObjectKey(const String &) const
{
    /// Not part of a snapshot (see the comment in IBackup.h).
    return "";
}

std::unique_ptr<ReadBufferFromFileBase> IBackup::readRemoteFile(const String &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight snapshots are not supported in this build");
}

size_t BackupImpl::copyFileToDiskByObjectKey(const String &, DiskPtr, const String &, WriteMode) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight snapshots are not supported in this build");
}

void BackupsWorker::unlockSnapshot(ASTPtr, ContextPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight snapshots are not supported in this build");
}

BackupMutablePtr BackupsWorker::openBackupForUnlockSnapshot(const BackupInfo &, const ContextPtr &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight snapshots are not supported in this build");
}

SnapshotMountProvenancePtr computeSnapshotMountProvenance(
    const RestoreSettings &,
    const BackupPtr &,
    const BackupInfo &,
    const ContextPtr &,
    const ASTCreateQuery &,
    const String &,
    const String &)
{
    return nullptr;
}

}

#endif
