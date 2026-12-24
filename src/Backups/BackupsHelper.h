#pragma once

#include <Backups/SnapshotCommon.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <base/types.h>

#include <memory>
#include <optional>


namespace DB
{

class IBackup;
using BackupPtr = std::shared_ptr<const IBackup>;
struct BackupInfo;
struct RestoreSettings;
class ASTCreateQuery;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

/// Lightweight snapshots (backups that reference the objects of SharedMergeTree parts, docs web/19).
/// The interface is the one used by the `CLICKHOUSE_CLOUD` blocks of BackupsWorker.cpp and RestorerFromBackup.cpp.
/// The Keeper path/record layout and the lock-tree helpers live in SnapshotCommon.h (included above).

/// The Keeper path where a lightweight snapshot is committed (BackupsWorker.cpp):
/// "a Keeper node is created at `/clickhouse/snapshot/committed/{snapshot_id}`" (docs, web/19).
inline constexpr auto LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH = "/clickhouse/snapshot/committed";

/// What a table restored as a mount of a snapshot keeps to find its source (6c design 3.6), and what its creation needs.
struct SnapshotMountProvenance
{
    /// Written to `{table}/snapshot_mount`. `mount_id` is empty here: every attempt to create the table takes a new one.
    SnapshotMountSourceInfo source;
    /// The parts to protect before the table is created. Only in memory.
    Strings part_names;
};
using SnapshotMountProvenancePtr = std::shared_ptr<const SnapshotMountProvenance>;

/// The checks of a RESTORE with `mount_readonly_parts_from_snapshot`. They are made before the table is created and again before
/// its parts are published: with `create_table = 'must-exist'` only the latter happens (6c design 2.2 and 2.3).

/// The settings of the RESTORE.
void checkSnapshotMountSettings(const RestoreSettings & restore_settings);

struct SnapshotMountBackup
{
    String snapshot_id;
    int64_t committed_czxid = 0;
    String backup_uuid;
    Strings part_names;
};
/// The backup is a lightweight snapshot that is still committed, and it has parts of the table.
SnapshotMountBackup readSnapshotMountBackup(
    const IBackup & backup, const String & data_path_in_backup, const ContextPtr & context, const String & table_name);

/// The source table on this server. The user must be allowed to read it: a mount shows all its data and holds its parts.
std::shared_ptr<StorageSharedMergeTree> getSnapshotMountSourceTable(const String & source_table_uuid, const ContextPtr & context);

/// Fills the six fields of the disk (6c design 3.4). Returns why the parts of this disk cannot be mounted, if they cannot.
std::optional<String> readSnapshotMountDisk(const DiskPtr & disk, SnapshotMountSourceInfo & info);

/// The snapshot was taken from the disk described by `info`.
bool isSnapshotMountDiskOfBackup(const SnapshotMountSourceInfo & info, const IBackup & backup);
void checkSnapshotMountDiskOfBackup(const SnapshotMountSourceInfo & info, const IBackup & backup);

/// Returns the provenance to persist when the restored table mounts the parts of a snapshot, nullptr when it is restored as usual.
/// Throws if the user asked for a mount that is not possible, before anything is created.
SnapshotMountProvenancePtr computeSnapshotMountProvenance(
    const RestoreSettings & restore_settings,
    const BackupPtr & backup,
    const BackupInfo & backup_info,
    const ContextPtr & context,
    const ASTCreateQuery & create_query,
    const String & data_path_in_backup,
    const String & source_table_uuid);

}
