#include "config.h"

#if CLICKHOUSE_CLOUD

/// Lightweight snapshots (docs web/19): definitions of the members that official headers declare under
/// CLICKHOUSE_CLOUD (IBackup.h, BackupImpl.h, BackupsWorker.h) and of BackupsHelper.h.
///
/// 6a implements the producer loop elsewhere (SnapshotCreationGuard, BackupEntryFromSnapshot, StorageSharedMergeTree);
/// this file implements the unlock orchestration (design 4.5) and keeps the later milestones (6b copy-by-object-key,
/// 6c mount provenance) as throwing / nullptr stubs.

#include <Backups/BackupFactory.h>
#include <Backups/BackupImpl.h>
#include <Backups/BackupInfo.h>
#include <Backups/BackupsHelper.h>
#include <Backups/BackupsWorker.h>
#include <Backups/IBackup.h>
#include <Backups/SnapshotCommon.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTSystemQuery.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// A CheckStat request comparing only version and czxid (the shared fence of the unlock / reclaimer paths).
Coordination::RequestPtr makeCheckStatRequest(const String & path, int32_t version, int64_t czxid)
{
    Coordination::Stat stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
    stat.version = version;
    stat.czxid = czxid;
    return zkutil::makeCheckRequest(path, -1, /*not_exists=*/ false, stat);
}

/// Removes the lock children of `snapshot_id` under one `{table_uuid}` directory (design 4.5), cleaning up the empty parents
/// and the empty `{table_uuid}` it leaves behind.
///
/// The shared scan filter is enforced on every child of a parent before anything is removed: a parent with any unknown /
/// auxiliary child (not a legal snapshot id, or whose SnapshotLockRecord does not parse) is degraded as a whole and left alone
/// (a warning, nothing removed), as in the reclaimer and `system.snapshot_parts`.
void unlockSnapshotInTable(const zkutil::ZooKeeperPtr & zookeeper, const String & table_root, const String & snapshot_id, const LoggerPtr & log)
{
    Strings parts;
    const auto code = zookeeper->tryGetChildren(table_root, parts);
    if (code == Coordination::Error::ZNONODE)
        return;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, table_root);

    for (const String & part : parts)
    {
        const String parent_path = table_root + "/" + part;

        /// Every child of the parent must be a legal snapshot id with a parseable record, else the whole parent is degraded.
        Strings children;
        const auto children_code = zookeeper->tryGetChildren(parent_path, children);
        if (children_code == Coordination::Error::ZNONODE)
            continue;
        if (children_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(children_code, parent_path);

        bool degraded = false;
        for (const String & sid : children)
        {
            if (!isValidSnapshotId(sid))
            {
                degraded = true;
                break;
            }
            String data;
            Coordination::Stat stat;
            if (!zookeeper->tryGet(parent_path + "/" + sid, data, &stat))
                continue;   /// Removed concurrently.
            if (!tryParseSnapshotLockRecord(data))
            {
                degraded = true;
                break;
            }
        }
        if (degraded)
        {
            LOG_WARNING(log, "Unknown or malformed child under {}; leaving the whole part alone", parent_path);
            continue;
        }

        const String child_path = parent_path + "/" + snapshot_id;
        String data;
        Coordination::Stat child_stat;
        if (!zookeeper->tryGet(child_path, data, &child_stat))
            continue;   /// Not held by this snapshot (or removed meanwhile): idempotent.

        /// Only a removal (ZOK) or a concurrent removal (ZNONODE) is success; anything else fails the unlock.
        const auto remove_code = zookeeper->tryRemove(child_path, child_stat.version);
        if (remove_code != Coordination::Error::ZOK && remove_code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(remove_code, child_path);

        Strings remaining;
        const auto remaining_code = zookeeper->tryGetChildren(parent_path, remaining);
        if (remaining_code == Coordination::Error::ZNONODE)
            continue;
        if (remaining_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(remaining_code, parent_path);
        if (!remaining.empty())
            continue;

        Coordination::Stat parent_stat;
        if (zookeeper->exists(parent_path, &parent_stat))
        {
            Coordination::Requests ops;
            Coordination::Responses responses;
            ops.emplace_back(makeCheckStatRequest(parent_path, parent_stat.version, parent_stat.czxid));
            ops.emplace_back(zkutil::makeRemoveRequest(parent_path, parent_stat.version));
            const auto parent_code = zookeeper->tryMulti(ops, responses);
            /// ZNOTEMPTY (a child appeared), ZBADVERSION/ZNONODE (removed meanwhile) are tolerable; anything else throws.
            if (parent_code != Coordination::Error::ZOK && parent_code != Coordination::Error::ZNONODE
                && parent_code != Coordination::Error::ZNOTEMPTY && parent_code != Coordination::Error::ZBADVERSION)
                zkutil::KeeperMultiException::check(parent_code, ops, responses);
        }

        Strings table_children;
        if (zookeeper->tryGetChildren(table_root, table_children) == Coordination::Error::ZOK && table_children.empty())
        {
            const auto table_code = zookeeper->tryRemove(table_root);
            if (table_code != Coordination::Error::ZOK && table_code != Coordination::Error::ZNONODE
                && table_code != Coordination::Error::ZNOTEMPTY)
                throw zkutil::KeeperException::fromPath(table_code, table_root);
        }
    }
}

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

void BackupsWorker::unlockSnapshot(ASTPtr unlock_query, ContextPtr context, const std::optional<UUID> & table_uuid)
{
    String snapshot_id;
    std::optional<BackupInfo> backup_info;

    if (const auto * system_query = unlock_query->as<const ASTSystemQuery>())
    {
        snapshot_id = system_query->backup_name;
        if (system_query->backup_source)
            backup_info = BackupInfo::fromAST(*system_query->backup_source);
    }
    else if (const auto * alter_query = unlock_query->as<const ASTAlterQuery>())
    {
        const auto * command = alter_query->command_list && !alter_query->command_list->children.empty()
            ? alter_query->command_list->children[0]->as<const ASTAlterCommand>()
            : nullptr;
        if (!command)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ALTER TABLE ... UNLOCK SNAPSHOT has no command");
        snapshot_id = command->snapshot_name;
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected query kind for UNLOCK SNAPSHOT");
    }

    if (!isValidSnapshotId(snapshot_id))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid snapshot id '{}': it must be a non-empty path segment without '/'", snapshot_id);

    /// FROM (SYSTEM ... UNLOCK SNAPSHOT ... FROM ...): open the destination in UNLOCK mode. The manifest is read only to
    /// validate the destination; the lock-tree scan below stays authoritative and never touches `file_object_keys`
    /// (BackupImpl.cpp:853-865). Narrowing the scan to the tables of the manifest is an optional optimization left out.
    if (backup_info)
        (void)openBackupForUnlockSnapshot(*backup_info, context);

    auto zookeeper = context->getZooKeeper();
    const String root = std::string(SNAPSHOT_ROOT_PATH);

    /// Lazy initialization (design 3.3): the unlock is a write path and creates the service nodes on first touch.
    for (const String & path : {root,
                                root + "/" + std::string(SNAPSHOT_IN_PROGRESS_NAME),
                                root + "/" + std::string(SNAPSHOT_COMMITTED_NAME)})
    {
        const auto code = zookeeper->tryCreate(path, "", zkutil::CreateMode::Persistent);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException::fromPath(code, path);
    }

    if (table_uuid)
    {
        /// ALTER TABLE ... UNLOCK SNAPSHOT: only this table's locks; the committed marker is left alone (design 4.5).
        unlockSnapshotInTable(zookeeper, root + "/" + toString(*table_uuid), snapshot_id, log);
        return;
    }

    /// SYSTEM UNLOCK SNAPSHOT: a straight scan of the lock tree (design 4.5), with the shared node filter.
    Strings top;
    const auto top_code = zookeeper->tryGetChildren(root, top);
    if (top_code == Coordination::Error::ZNONODE)
        return;
    if (top_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(top_code, root);

    for (const String & table_uuid_str : top)
    {
        if (isSnapshotServiceNode(table_uuid_str))
            continue;
        if (!isValidTableUUIDString(table_uuid_str))
        {
            LOG_WARNING(log, "Unknown child '{}' under {} (not a table UUID); leaving it alone", table_uuid_str, root);
            continue;
        }
        unlockSnapshotInTable(zookeeper, root + "/" + table_uuid_str, snapshot_id, log);
    }

    const String committed_path = root + "/" + std::string(SNAPSHOT_COMMITTED_NAME) + "/" + snapshot_id;
    const auto committed_code = zookeeper->tryRemove(committed_path, -1);
    if (committed_code != Coordination::Error::ZOK && committed_code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(committed_code, committed_path);
}

BackupMutablePtr BackupsWorker::openBackupForUnlockSnapshot(const BackupInfo & backup_info, const ContextPtr & context) const
{
    /// UNLOCK opens the manifest only to validate the destination and (optionally) to narrow the scan to the tables it
    /// mentions; the object_key entries are never read (BackupImpl.cpp:853-865). The lock-tree scan is authoritative.
    BackupFactory::CreateParams params;
    params.open_mode = IBackup::OpenMode::UNLOCK;
    params.context = context;
    params.backup_info = backup_info;
    return BackupFactory::instance().createBackup(params);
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
