#include "config.h"

#if CLICKHOUSE_CLOUD

/// Lightweight snapshots (docs web/19): definitions of the members that official headers declare under
/// CLICKHOUSE_CLOUD (IBackup.h, BackupImpl.h, BackupsWorker.h) and of BackupsHelper.h.
///
/// 6a implements the producer loop elsewhere (SnapshotCreationGuard, BackupEntryFromRemotePath, StorageSharedMergeTree);
/// this file implements the unlock orchestration (6c design 6), the copy by object key of a RESTORE (6b), and the checks of a RESTORE
/// that mounts the parts of a snapshot (6c design 2).

#include <Access/Common/AccessType.h>
#include <Backups/BackupFactory.h>
#include <Backups/BackupFileInfo.h>
#include <Backups/BackupIO.h>
#include <Backups/BackupImpl.h>
#include <Backups/BackupInfo.h>
#include <Backups/BackupsHelper.h>
#include <Backups/BackupsWorker.h>
#include <Backups/IBackup.h>
#include <Backups/RestoreSettings.h>
#include <Backups/SnapshotCommon.h>
#include <Backups/SnapshotMountCleanup.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/IDatabase.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/getKeeperMetadataStorage.h>
#include <Disks/IDisk.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSystemQuery.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>
#include <base/scope_guard.h>
#include <base/sleep.h>

#include <functional>

#include <fmt/ranges.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool restore_replicated_merge_tree_to_shared_merge_tree;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BACKUP_DAMAGED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int PART_IS_TEMPORARILY_LOCKED;
}

namespace
{

constexpr size_t MAX_UNLOCK_ROUNDS = 10;

/// Removes the locks of `snapshot_id` under one `{table_uuid}` directory, and the holders of this snapshot whose mount does not
/// exist (6c design 6.1 and 6.2), cleaning up the empty parents and the empty `{table_uuid}` it leaves behind.
///
/// A parent with any unknown or malformed child is left alone as a whole (a warning, nothing removed), as in the reclaimer and
/// `system.snapshot_parts`. The holders of other snapshots are known children: they neither block the parent nor are touched.
///
/// `make_lock_fence` builds the checks that every removal of a lock is committed with: they prove that this unlock may still
/// remove the locks of this id. `make_holder_fence` does the same for the holders, in addition to the absence of the pin and the
/// guard. Returns false at once when a fence fails, with nothing removed by that request.
bool unlockSnapshotInTable(
    const zkutil::ZooKeeperPtr & zookeeper,
    const String & table_root,
    const String & snapshot_id,
    const std::function<Coordination::Requests()> & make_lock_fence,
    const std::function<Coordination::Requests()> & make_holder_fence,
    const LoggerPtr & log)
{
    Strings parts;
    const auto code = zookeeper->tryGetChildren(table_root, parts);
    if (code == Coordination::Error::ZNONODE)
        return true;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, table_root);

    for (const String & part : parts)
    {
        const String parent_path = table_root + "/" + part;
        Strings names;
        const auto children_code = zookeeper->tryGetChildren(parent_path, names);
        if (children_code == Coordination::Error::ZNONODE)
            continue;
        if (children_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(children_code, parent_path);

        const auto children = readSnapshotLockChildren(zookeeper, parent_path, names);
        if (!children)
        {
            LOG_WARNING(log, "Unknown or malformed child under {}; leaving the whole part alone", parent_path);
            continue;
        }

        bool removed = false;
        for (const auto & child : *children)
        {
            const String child_path = parent_path + "/" + child.name;
            if (child.holder)
            {
                if (child.holder->snapshot_id != snapshot_id)
                    continue;
                switch (removeOrphanSnapshotMountHolder(zookeeper, child_path, *child.holder, child.version, make_holder_fence()))
                {
                    case SnapshotMountHolderRemoval::Removed:
                        removed = true;
                        break;
                    case SnapshotMountHolderRemoval::Kept:
                        break;
                    case SnapshotMountHolderRemoval::FenceFailed:
                        return false;
                }
                continue;
            }

            if (child.name != snapshot_id)
                continue;
            auto ops = make_lock_fence();
            const size_t fence_size = ops.size();
            ops.emplace_back(zkutil::makeRemoveRequest(child_path, child.version));
            Coordination::Responses responses;
            const auto remove_code = zookeeper->tryMulti(ops, responses);
            if (remove_code != Coordination::Error::ZOK)
            {
                if (zkutil::getFailedOpIndex(remove_code, responses) < fence_size)
                    return false;
                /// Only a concurrent removal is success; anything else fails the unlock.
                if (remove_code != Coordination::Error::ZNONODE)
                    zkutil::KeeperMultiException::check(remove_code, ops, responses);
            }
            removed = true;
        }

        if (removed)
            removeEmptySnapshotLockParent(zookeeper, parent_path, table_root);
    }
    return true;
}

[[noreturn]] void throwSnapshotIsMounted(const String & snapshot_id, const std::vector<RemainingSnapshotMountPin> & pins)
{
    Strings mounts;
    Strings backups;
    Strings unknown;
    for (const auto & pin : pins)
    {
        switch (pin.kind)
        {
            case SnapshotPinKind::Mount: mounts.push_back(pin.description); break;
            case SnapshotPinKind::Backup: backups.push_back(pin.description); break;
            case SnapshotPinKind::Unknown: unknown.push_back(pin.description); break;
        }
    }

    Strings reasons;
    if (!mounts.empty())
        reasons.push_back(fmt::format("it is used by mounted tables: {}. Drop these tables first", fmt::join(mounts, "; ")));
    if (!backups.empty())
        reasons.push_back(fmt::format(
            "it is being copied by BACKUP FROM SNAPSHOT: {}. Wait until these backups finish, or cancel them", fmt::join(backups, "; ")));
    if (!unknown.empty())
        reasons.push_back(fmt::format("its commit point in Keeper has nodes that are not understood: {}", fmt::join(unknown, "; ")));
    throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Snapshot {} cannot be unlocked: {}", snapshot_id, fmt::join(reasons, ". Also, "));
}

[[noreturn]] void throwSnapshotIdIsBusy(const String & snapshot_id)
{
    throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED,
        "Snapshot {} is being created or unlocked by another query, retry later", snapshot_id);
}

/// The first step of SYSTEM UNLOCK SNAPSHOT (6c design 6.1, A): replaces the commit point with an ephemeral `in_progress` marker of
/// this session, in one multi. Keeper itself refuses to remove a commit point with pins, so a mount that appears after the pins were
/// listed is never missed; from then on no table can mount the snapshot, and nobody can create another one with the same id.
/// Returns the czxid of the marker. Nothing is unlocked if it throws.
int64_t closeSnapshotForUnlock(const zkutil::ZooKeeperPtr & zookeeper, const String & snapshot_id, const LoggerPtr & log)
{
    const String committed_path = snapshotCommittedPath(snapshot_id);
    const String in_progress_path = snapshotInProgressPath(snapshot_id);
    /// All queries of the server share the session, so its id alone does not tell whose marker it is when an answer is lost.
    const String token = toString(UUIDHelpers::generateV4());

    for (size_t round = 0; round < MAX_UNLOCK_ROUNDS; ++round)
    {
        const auto pins = removeStaleSnapshotMountPins(zookeeper, snapshot_id, log);
        if (!pins.remaining.empty())
        {
            bool all_transient = true;
            for (const auto & pin : pins.remaining)
                all_transient = all_transient && pin.transient;
            if (!all_transient || round + 1 == MAX_UNLOCK_ROUNDS)
                throwSnapshotIsMounted(snapshot_id, pins.remaining);
            sleepForMilliseconds(100);
            continue;
        }

        Coordination::Requests ops;
        if (pins.committed)
            ops.emplace_back(zkutil::makeRemoveRequest(committed_path, pins.version));
        else   /// Unlocked before, or that unlock was interrupted: the locks that are left are removed.
            zkutil::addCheckNotExistsRequest(ops, *zookeeper, committed_path);
        ops.emplace_back(zkutil::makeCreateRequest(in_progress_path, token, zkutil::CreateMode::Ephemeral));

        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        bool answer_lost = false;
        try
        {
            code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_INFO(log, "The answer to the unlock of snapshot {} was lost ({}), checking the result", snapshot_id, e.code);
            answer_lost = true;
        }

        if (answer_lost || code == Coordination::Error::ZOK)
        {
            /// Our marker exists only if the whole multi was applied. If the session is gone, this throws, the marker goes away
            /// with the session, and the query can be run again.
            String data;
            Coordination::Stat stat;
            if (zookeeper->tryGet(in_progress_path, data, &stat) && data == token && stat.ephemeralOwner == zookeeper->getClientID())
                return stat.czxid;
            if (!answer_lost)
                throw Exception(ErrorCodes::ABORTED, "The unlock of snapshot {} was interrupted, run it again", snapshot_id);
            continue;
        }

        if (zkutil::getFailedOpIndex(code, responses) + 1 == ops.size())
        {
            if (code == Coordination::Error::ZNODEEXISTS)
                throwSnapshotIdIsBusy(snapshot_id);
            zkutil::KeeperMultiException::check(code, ops, responses);
        }
        /// ZNOTEMPTY: a new pin. ZNONODE, ZBADVERSION, ZNODEEXISTS: the commit point was removed, changed or created. Look again.
    }
    throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "The state of snapshot {} keeps changing, retry later", snapshot_id);
}

void unlockSnapshotInAllTables(const zkutil::ZooKeeperPtr & zookeeper, const String & snapshot_id, const LoggerPtr & log)
{
    const String root = std::string(SNAPSHOT_ROOT_PATH);
    const String in_progress_path = snapshotInProgressPath(snapshot_id);
    const int64_t marker_czxid = closeSnapshotForUnlock(zookeeper, snapshot_id, log);

    /// Every removal below checks that the marker is still ours: when the session is lost, another query may take the id.
    auto make_fence = [&]
    {
        return Coordination::Requests{StorageSharedMergeTree::makeCheckStatRequest(
            in_progress_path, /*version=*/ -1, marker_czxid, zookeeper->getClientID())};
    };

    /// The marker goes away after a failure too, otherwise the id would stay occupied until the server closes its session. The
    /// locks that are left belong to no snapshot then: the reclaimer or another SYSTEM UNLOCK SNAPSHOT removes them.
    SCOPE_EXIT({
        try
        {
            auto ops = make_fence();
            ops.emplace_back(zkutil::makeRemoveRequest(in_progress_path, -1));
            Coordination::Responses responses;
            const auto code = zookeeper->tryMulti(ops, responses);
            if (code != Coordination::Error::ZOK)
                LOG_WARNING(log, "Cannot remove {}: {}", in_progress_path, code);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot remove " + in_progress_path);
        }
    });

    /// A straight scan of the lock tree (design 4.5), with the shared node filter.
    Strings top;
    const auto top_code = zookeeper->tryGetChildren(root, top);
    if (top_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(top_code, root);

    for (const String & table_uuid : top)
    {
        if (isSnapshotServiceNode(table_uuid))
            continue;
        if (!isValidTableUUIDString(table_uuid))
        {
            LOG_WARNING(log, "Unknown child '{}' under {} (not a table UUID); leaving it alone", table_uuid, root);
            continue;
        }
        if (!unlockSnapshotInTable(zookeeper, root + "/" + table_uuid, snapshot_id, make_fence, make_fence, log))
            throw Exception(ErrorCodes::ABORTED,
                "The unlock of snapshot {} was interrupted because the Keeper session was lost, run it again", snapshot_id);
    }
}

/// ALTER TABLE ... UNLOCK SNAPSHOT (6c design 6.2): only the locks of this table; the commit point is left alone.
void unlockSnapshotInOneTable(
    const zkutil::ZooKeeperPtr & zookeeper, const String & snapshot_id, const String & table_uuid, const LoggerPtr & log)
{
    const String committed_path = snapshotCommittedPath(snapshot_id);
    const String in_progress_path = snapshotInProgressPath(snapshot_id);

    for (size_t round = 0; round < MAX_UNLOCK_ROUNDS; ++round)
    {
        const auto pins = removeStaleSnapshotMountPins(zookeeper, snapshot_id, log);
        std::vector<RemainingSnapshotMountPin> used_by;
        for (const auto & pin : pins.remaining)
            /// A malformed pin may be a pin of this table, and a BACKUP FROM SNAPSHOT copies the parts of all tables.
            if (!pin.pin || pin.pin->source_table_uuid == table_uuid)
                used_by.push_back(pin);
        if (!used_by.empty())
            throwSnapshotIsMounted(snapshot_id, used_by);

        if (!pins.committed && zookeeper->exists(in_progress_path))
        {
            /// It may have been committed between the two reads: then the next round sees that.
            if (zookeeper->exists(committed_path))
                continue;
            throwSnapshotIdIsBusy(snapshot_id);
        }

        /// A new pin changes `cversion`, so no lock is removed after a mount of this table that was not seen above.
        auto make_lock_fence = [&]
        {
            Coordination::Requests fence;
            if (pins.committed)
                fence.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
                    committed_path, /*version=*/ -1, pins.czxid, /*ephemeral_owner=*/ -1, pins.cversion));
            else
            {
                zkutil::addCheckNotExistsRequest(fence, *zookeeper, committed_path);
                zkutil::addCheckNotExistsRequest(fence, *zookeeper, in_progress_path);
            }
            return fence;
        };
        auto make_holder_fence = [] { return Coordination::Requests{}; };
        const String table_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + table_uuid;
        if (unlockSnapshotInTable(zookeeper, table_root, snapshot_id, make_lock_fence, make_holder_fence, log))
            return;
    }
    throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "The state of snapshot {} keeps changing, retry later", snapshot_id);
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

size_t BackupImpl::copyFileToDiskByObjectKey(
    const String & object_key, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode) const
{
    const BackupFileInfo info = getObjectKeyEntry(object_key);

    if (write_mode != WriteMode::Rewrite)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Files of a lightweight snapshot can only be restored in the rewrite mode");

    if (params.snapshot_from_current_service)
    {
        const auto source = validateSameServiceDestination(destination_disk, info);
        const auto storage_type = source.storage->getType();
        const bool allow_native_copy = (storage_type == ObjectStorageType::S3 && params.allow_s3_native_copy)
            || (storage_type == ObjectStorageType::Azure && params.allow_azure_native_copy);

        if (allow_native_copy && !destination_disk->getDataSourceDescription().is_encrypted)
        {
            /// `source.storage` is the storage the disk transaction generates the destination key for, so this is a copy
            /// inside one storage. The other locations of the disk are filled by the transaction itself.
            String destination_key;
            auto write_blob_function = [&](const Strings & blob_path, WriteMode mode, const std::optional<ObjectAttributes> & object_attributes) -> size_t
            {
                if (blob_path.size() != 2 || blob_path[1] != original_namespace || mode != WriteMode::Rewrite)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Blob writing function called with unexpected blob_path.size={}, namespace={} or mode={}",
                        blob_path.size(), blob_path.size() > 1 ? blob_path[1] : "", mode);

                destination_key = blob_path[0];
                /// Pass the size and the ETag too, so the fallback read inside `copyObject` is pinned to the same generation.
                StoredObject source_object(object_key, /*local_path_=*/"", info.size);
                source_object.etag = source.etag;
                source.storage->copyObject(
                    source_object, StoredObject(destination_key), params.read_settings, params.write_settings, object_attributes);
                return info.size;
            };
            destination_disk->writeFileUsingBlobWritingFunction(destination_path, write_mode, write_blob_function);

            /// The native copy isn't conditional on the ETag, so a replacement of the source between the check above and the copy
            /// is detected only afterwards. The file is already committed to the temporary directory of the part: this exception
            /// fails the RESTORE before the part is attached, and the directory is removed with everything in it.
            const auto source_metadata = source.storage->tryGetObjectMetadata(object_key, /*with_tags=*/ false);
            if (!source_metadata || !source_metadata->is_size_known || source_metadata->size_bytes != info.size
                || (!source.etag.empty() && source_metadata->etag != source.etag))
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED,
                    "Backup {}: Object {} of file {} was removed or replaced while it was being copied",
                    backup_name_for_logging, object_key, quoteString(info.file_name));

            const auto destination_metadata = source.storage->tryGetObjectMetadata(destination_key, /*with_tags=*/ false);
            if (!destination_metadata || !destination_metadata->is_size_known || destination_metadata->size_bytes != info.size)
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED,
                    "Backup {}: The copy {} of object {} of file {} is missing or its size is not {}",
                    backup_name_for_logging, destination_key, object_key, quoteString(info.file_name), info.size);
        }
        else
        {
            /// An encrypted destination disk encrypts the data in writeFile() as usual: the source isn't encrypted.
            auto read_buffer = readSameServiceObject(source, info);
            auto write_buffer = destination_disk->writeFile(
                destination_path, std::min<size_t>(info.size, DBMS_DEFAULT_BUFFER_SIZE), write_mode, params.write_settings);
            copyObjectKeyEntryData(*read_buffer, *write_buffer, info);
            write_buffer->finalize();
        }
    }
    else
    {
        auto snapshot_reader = requireLightweightSnapshotReaderFor(info);
        snapshot_reader->copyFileToDisk(
            object_key, info.size, /*encrypted_in_backup=*/ false, destination_disk, destination_path, write_mode);

        /// The reader has no conditional copy, so only a replacement with an object of another size is detected here.
        const UInt64 size_after_copy = snapshot_reader->getFileSize(object_key);
        if (size_after_copy != info.size)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Backup {}: Object {} of file {} was replaced while it was being copied: its size is {}, must be {}",
                backup_name_for_logging, object_key, quoteString(info.file_name), size_after_copy, info.size);
    }

    {
        std::lock_guard lock{mutex};
        ++num_read_files;
        num_read_bytes += info.size;
    }
    return info.size;
}

void BackupsWorker::unlockSnapshot(ASTPtr unlock_query, ContextPtr context, const std::optional<UUID> & table_uuid)
{
    struct SnapshotToUnlock
    {
        String id;
        std::optional<BackupInfo> backup_info;
    };
    std::vector<SnapshotToUnlock> snapshots;

    if (const auto * system_query = unlock_query->as<const ASTSystemQuery>())
    {
        auto & snapshot = snapshots.emplace_back(SnapshotToUnlock{.id = system_query->backup_name, .backup_info = {}});
        if (system_query->backup_source)
            snapshot.backup_info = BackupInfo::fromAST(*system_query->backup_source);
    }
    else if (const auto * alter_query = unlock_query->as<const ASTAlterQuery>())
    {
        /// ALTER TABLE t UNLOCK SNAPSHOT 'a' [FROM ...], UNLOCK SNAPSHOT 'b' [FROM ...]: ASTAlterQuery::isUnlockSnapshot lets no other
        /// command through.
        if (alter_query->command_list)
            for (const auto & child : alter_query->command_list->children)
            {
                const auto * command = child->as<const ASTAlterCommand>();
                if (!command || command->type != ASTAlterCommand::UNLOCK_SNAPSHOT)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected command in ALTER TABLE ... UNLOCK SNAPSHOT");
                auto & snapshot = snapshots.emplace_back(SnapshotToUnlock{.id = command->snapshot_name, .backup_info = {}});
                if (command->snapshot_desc)
                    snapshot.backup_info = BackupInfo::fromAST(*command->snapshot_desc);
            }
        if (snapshots.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ALTER TABLE ... UNLOCK SNAPSHOT has no command");
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected query kind for UNLOCK SNAPSHOT");
    }

    /// Everything the query names is checked before anything is unlocked.
    for (const auto & snapshot : snapshots)
    {
        if (!isValidSnapshotId(snapshot.id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid snapshot id '{}': it must be a non-empty path segment without '/'", snapshot.id);

        /// FROM (SYSTEM ... UNLOCK SNAPSHOT ... FROM ...): open the destination in UNLOCK mode. The manifest is read only to
        /// validate the destination; the lock-tree scan below stays authoritative and never touches `file_object_keys`
        /// (BackupImpl.cpp:853-865). Narrowing the scan to the tables of the manifest is an optional optimization left out.
        if (snapshot.backup_info)
            (void)openBackupForUnlockSnapshot(*snapshot.backup_info, context);
    }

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

    for (const auto & snapshot : snapshots)
    {
        if (table_uuid)
            unlockSnapshotInOneTable(zookeeper, snapshot.id, toString(*table_uuid), log);
        else
            unlockSnapshotInAllTables(zookeeper, snapshot.id, log);
    }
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

namespace
{

String withoutTrailingSlashes(String str)
{
    while (str.size() > 1 && str.back() == '/')
        str.pop_back();
    return str;
}

}

void checkSnapshotMountSettings(const RestoreSettings & restore_settings)
{
    if (!restore_settings.snapshot_from_current_service)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting mount_readonly_parts_from_snapshot requires snapshot_from_current_service = 1");
    if (restore_settings.internal || !restore_settings.cluster_host_ids.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The setting mount_readonly_parts_from_snapshot is not supported with ON CLUSTER");
    if (restore_settings.base_backup_info)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting base_backup cannot be used with mount_readonly_parts_from_snapshot: a lightweight snapshot is never incremental");
}

SnapshotMountBackup readSnapshotMountBackup(
    const IBackup & backup, const String & data_path_in_backup, const ContextPtr & context, const String & table_name)
{
    /// An ordinary backup may have any id, including the id of a committed snapshot, so its format is checked first.
    if (!backup.isLightweightSnapshot())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The backup (id '{}') is not a lightweight snapshot: its parts cannot be mounted", backup.getBackupId());
    if (backup.hasBaseBackup())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The backup (id '{}') has a base backup: a lightweight snapshot is never incremental, its parts cannot be mounted",
            backup.getBackupId());

    SnapshotMountBackup res;

    /// As MergeTreeData::restorePartsFromBackup.
    res.part_names = backup.listFiles(data_path_in_backup, /*recursive=*/ false);
    std::erase(res.part_names, "mutations");
    if (res.part_names.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table {} has no parts in the backup, there is nothing to mount: restore it without mount_readonly_parts_from_snapshot, "
            "or exclude it with EXCEPT", table_name);
    for (const auto & part_name : res.part_names)
        if (!MergeTreePartInfo::tryParsePartName(part_name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING))
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File name {}/{} is not a part's name", data_path_in_backup, part_name);

    res.snapshot_id = backup.getBackupId();
    res.backup_uuid = toString(backup.getUUID());
    Coordination::Stat stat;
    if (!isValidSnapshotId(res.snapshot_id) || !context->getZooKeeper()->exists(snapshotCommittedPath(res.snapshot_id), &stat))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The backup (id '{}') is not a lightweight snapshot of this service, or the snapshot is unlocked already: "
            "its parts cannot be mounted", res.snapshot_id);
    res.committed_czxid = stat.czxid;
    return res;
}

std::shared_ptr<StorageSharedMergeTree> getSnapshotMountSourceTable(const String & source_table_uuid, const ContextPtr & context)
{
    StoragePtr storage;
    if (!source_table_uuid.empty())
        if (const auto uuid = parseFromString<UUID>(source_table_uuid); uuid != UUIDHelpers::Nil)
            storage = DatabaseCatalog::instance().tryGetByUUID(uuid).second;

    /// Before anything else is told about the table.
    if (storage)
        context->checkAccess(AccessType::SELECT, storage->getStorageID());

    auto table = castStorage<StorageSharedMergeTree>(storage, DeferredTable::Load);
    if (!table)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The source SharedMergeTree table (UUID '{}') is not attached on this server, its parts cannot be mounted. Run the RESTORE on a "
            "server where it is attached, after that an ordinary CREATE TABLE with the same UUID adds a replica of the mounted table here; "
            "or restore the table without mount_readonly_parts_from_snapshot", source_table_uuid);
    return table;
}

std::optional<String> readSnapshotMountDisk(const DiskPtr & disk, SnapshotMountSourceInfo & info)
{
    /// Sees through a `cache` disk.
    const auto * metadata_storage = getKeeperMetadataStorage(disk);
    if (!metadata_storage)
        return fmt::format("disk {} does not keep its metadata in Keeper", disk->getName());
    if (disk->getDataSourceDescription().is_encrypted)
        return fmt::format("disk {} is encrypted", disk->getName());

    const auto object_storage = disk->getObjectStorage();
    const auto object_storage_type = object_storage->getType();
    if (object_storage_type != ObjectStorageType::S3 && object_storage_type != ObjectStorageType::Azure)
        return fmt::format("disk {} is neither on S3 nor on Azure", disk->getName());
    info.object_storage_type = object_storage_type == ObjectStorageType::S3 ? "S3" : "Azure";
    info.metadata_type = "Keeper";
    info.metadata_zookeeper_name = metadata_storage->getZooKeeperName();
    info.metadata_zookeeper_path = withoutTrailingSlashes(metadata_storage->getZooKeeperPath());
    info.objects_namespace = object_storage->getObjectsNamespace();
    info.endpoint = withoutTrailingSlashes(object_storage->getDescription());
    return std::nullopt;
}

bool isSnapshotMountDiskOfBackup(const SnapshotMountSourceInfo & info, const IBackup & backup)
{
    /// A snapshot whose files are all inline does not name them.
    const String endpoint = withoutTrailingSlashes(backup.getOriginalEndpoint());
    const String objects_namespace = backup.getOriginalNamespace();
    return (endpoint.empty() || endpoint == info.endpoint) && (objects_namespace.empty() || objects_namespace == info.objects_namespace);
}

void checkSnapshotMountDiskOfBackup(const SnapshotMountSourceInfo & info, const IBackup & backup)
{
    if (!isSnapshotMountDiskOfBackup(info, backup))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The snapshot was taken from endpoint '{}' and namespace '{}', but the parts of the source table are in endpoint '{}' and "
            "namespace '{}'", backup.getOriginalEndpoint(), backup.getOriginalNamespace(), info.endpoint, info.objects_namespace);
}

SnapshotMountProvenancePtr computeSnapshotMountProvenance(
    const RestoreSettings & restore_settings,
    const BackupPtr & backup,
    const BackupInfo & /*backup_info*/,
    const ContextPtr & context,
    const ASTCreateQuery & create_query,
    const String & data_path_in_backup,
    const String & source_table_uuid)
{
    if (!restore_settings.mount_readonly_parts_from_snapshot || !restore_settings.shouldRestoreTableData())
        return nullptr;

    checkSnapshotMountSettings(restore_settings);

    const String table_name = StorageID(create_query).getNameForLogs();
    auto engine_of = [](const ASTStorage * storage) { return storage && storage->engine ? storage->engine->name : String(); };
    const bool has_inner_table = create_query.is_materialized_view_with_inner_table();
    String engine = engine_of(create_query.storage);
    String inner_engine;
    if (has_inner_table)
    {
        inner_engine = engine.empty() ? engine_of(create_query.getTargetInnerEngine(ViewTarget::To)) : engine;
        engine.clear();
    }
    switch (computeSnapshotMountEngineDecision(
        engine, inner_engine, context->getSettingsRef()[Setting::restore_replicated_merge_tree_to_shared_merge_tree]))
    {
        case SnapshotMountEngineDecision::NotShared:
            return nullptr;
        case SnapshotMountEngineDecision::ReplicatedAsShared:
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table {} is a Replicated table in the backup: its parts were copied to the snapshot and cannot be mounted. Restore it "
                "without mount_readonly_parts_from_snapshot, or without restore_replicated_merge_tree_to_shared_merge_tree", table_name);
        case SnapshotMountEngineDecision::ViewWithSharedInnerTable:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Materialized view {} has an inner SharedMergeTree table, mount_readonly_parts_from_snapshot does not support that: the inner "
                "table would be read-only, and every INSERT into the table the view reads from would fail. Exclude the view with EXCEPT, or "
                "restore it without mount_readonly_parts_from_snapshot", table_name);
        case SnapshotMountEngineDecision::Mount:
            break;
    }

    /// The initiator of a Replicated database creates the table in Keeper, the other replicas join it (DatabaseReplicatedTask).
    const auto database = DatabaseCatalog::instance().getDatabase(create_query.getDatabase());
    if (const auto * replicated = typeid_cast<const DatabaseReplicated *>(database.get()))
    {
        /// The shards of a database have different data, but there is one mounted table.
        if (const size_t num_shards = replicated->getNumberOfShardsInAllGroups(); num_shards > 1)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Table {} cannot be restored with mount_readonly_parts_from_snapshot: its Replicated database has {} shards, only one is supported",
                table_name, num_shards);
    }
    else if (database->getEngineName() != "Atomic")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Table {} cannot be restored with mount_readonly_parts_from_snapshot: the engine of its database is {}, only Atomic and Replicated "
            "are supported", table_name, database->getEngineName());

    auto from_backup = readSnapshotMountBackup(*backup, data_path_in_backup, context, table_name);
    const auto source_table = getSnapshotMountSourceTable(source_table_uuid, context);

    auto provenance = std::make_shared<SnapshotMountProvenance>();
    auto & source = provenance->source;
    source.snapshot_id = std::move(from_backup.snapshot_id);
    source.committed_czxid = from_backup.committed_czxid;
    source.backup_uuid = std::move(from_backup.backup_uuid);
    source.source_table_uuid = source_table_uuid;
    source.source_path_on_disk = source_table->getSharedPathOnDisk();
    provenance->part_names = std::move(from_backup.part_names);

    const String source_name = source_table->getStorageID().getNameForLogs();
    if (source.source_path_on_disk.empty())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The source table {} has not read its directory from Keeper yet, its parts cannot be mounted now", source_name);
    if (!isSafeSnapshotMountDiskPath(source.source_path_on_disk))
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The directory '{}' of the source table {} is not a canonical relative path", source.source_path_on_disk, source_name);
    if (source_table->isSnapshotMount())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The source table {} mounts the parts of a snapshot itself", source_name);
    if (const auto reason = readSnapshotMountDisk(source_table->getSharedDisk(), source))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The parts of the source table {} cannot be mounted: {}", source_name, *reason);
    checkSnapshotMountDiskOfBackup(source, *backup);

    /// Only to fail early: the parts are protected later, by the holders, each of which is created together with a check of the lock.
    Strings locks;
    locks.reserve(provenance->part_names.size());
    for (const auto & part_name : provenance->part_names)
        locks.push_back(snapshotLockChildPath(source_table_uuid, part_name, source.snapshot_id));
    const auto stats = existsInBatches(context->getZooKeeper(), locks);
    for (size_t i = 0; i < locks.size(); ++i)
    {
        if (stats[i].error == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "Part {} of the source table {} is not locked by snapshot {} any more, it cannot be mounted",
                provenance->part_names[i], source_name, source.snapshot_id);
        if (stats[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(stats[i].error, locks[i]);
    }
    return provenance;
}

}

#endif
