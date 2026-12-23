#pragma once

#include <Backups/SnapshotCommon.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <base/types.h>

#include <memory>


namespace DB
{

class IBackup;
using BackupPtr = std::shared_ptr<const IBackup>;
struct BackupInfo;
struct RestoreSettings;
class ASTCreateQuery;

/// Lightweight snapshots (backups that reference the objects of SharedMergeTree parts, docs web/19).
/// The interface is the one used by the `CLICKHOUSE_CLOUD` blocks of BackupsWorker.cpp and RestorerFromBackup.cpp.
/// The Keeper path/record layout and the lock-tree helpers live in SnapshotCommon.h (included above).

/// The Keeper path where a lightweight snapshot is committed (BackupsWorker.cpp):
/// "a Keeper node is created at `/clickhouse/snapshot/committed/{snapshot_id}`" (docs, web/19).
inline constexpr auto LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH = "/clickhouse/snapshot/committed";

/// What a table restored as a mount of a snapshot keeps to find its source. This build does not mount snapshots
/// (6c is a later milestone): the structure stays empty and the provenance is always nullptr.
struct SnapshotMountProvenance
{
};
using SnapshotMountProvenancePtr = std::shared_ptr<const SnapshotMountProvenance>;

/// Returns the provenance to persist when the restored table mounts the parts of a snapshot, nullptr otherwise.
/// This build does not mount snapshots: always nullptr.
SnapshotMountProvenancePtr computeSnapshotMountProvenance(
    const RestoreSettings & restore_settings,
    const BackupPtr & backup,
    const BackupInfo & backup_info,
    const ContextPtr & context,
    const ASTCreateQuery & create_query,
    const String & data_path_in_backup,
    const String & source_table_uuid);

}
