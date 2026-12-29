#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/StorageSharedMergeTree.h>

#include <utility>

#include <Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.h>
#include <Storages/SharedMergeTree/PartsKillerThread.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInstance.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsRemover.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/SharedMergeTree/SharedMergeTreeTableRemoval.h>
#include <Backups/SnapshotMountReplay.h>
#include <Storages/SharedMergeTree/SharedMergeTreeColdRead.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <DataTypes/IDataType.h>
#include <Formats/FormatSettings.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Parsers/ASTPartition.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/getKeeperMetadataStorage.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorPromoter.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/MergeSelectorAlgorithm.h>
#include <Core/ServerUUID.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/SingleDiskVolume.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/SharedThreadPools.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/AsyncLoader.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/setThreadName.h>
#include <Common/ZooKeeper/EphemeralNodeGuard.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/SettingsChanges.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <base/isSharedPtrUnique.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Stopwatch.h>
#include <Common/escapeForFileName.h>
#include <Common/scope_guard_safe.h>
#include <base/sleep.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromRemotePath.h>
#include <Backups/BackupsHelper.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/IBackupEntry.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>
#include <Backups/SnapshotCommitMutexGuard.h>
#include <Backups/SnapshotCommon.h>
#include <Backups/SnapshotCreationGuard.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/DatabaseAtomic.h>
#include <Databases/DatabaseReplicated.h>
#include <Interpreters/DatabaseCatalog.h>

#include <algorithm>
#include <chrono>
#include <ctime>
#include <limits>
#include <unordered_set>


namespace
{
/// G05: non-zero while StorageSharedMergeTree::getStorageSnapshot creates a snapshot for a query with the
/// cold-read settings; its getMutationsSnapshot() then freezes the mutation entries into that snapshot.
thread_local UInt64 cold_read_snapshot_freeze_depth = 0;
}

namespace ProfileEvents
{
    extern const Event SharedMergeTreeMetadataCacheHintLoadedFromCache;
    extern const Event SharedMergeTreeDataPartsFetchAttempt;
    extern const Event SharedMergeTreeDataPartsFetchFromPeer;
    extern const Event SharedMergeTreeDataPartsFetchFromPeerMicroseconds;
    extern const Event SharedMergeTreeDataPartsFetchFromS3;
    extern const Event SharedMergeTreeScheduleDataProcessingJob;
    extern const Event SharedMergeTreeScheduleDataProcessingJobNothingToScheduled;
    extern const Event SharedMergeTreeScheduleDataProcessingJobMicroseconds;
    extern const Event SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds;
    extern const Event SharedMergeTreeLoadChecksumAndIndexesMicroseconds;
    extern const Event SharedMergeTreeOptimizeAsync;
    extern const Event SharedMergeTreeOptimizeSync;
    extern const Event SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus;
    extern const Event IgnoredColdParts;
    extern const Event PreferredWarmedUnmergedParts;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 alter_sync;
    extern const SettingsBool optimize_throw_if_noop;
    extern const SettingsBool optimize_skip_merged_partitions;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsSeconds receive_timeout;
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsBool select_sequential_consistency;
    extern const SettingsBool cloud_mode;
    extern const SettingsInt64 ignore_cold_parts_seconds;
    extern const SettingsInt64 prefer_warmed_unmerged_parts_seconds;
    extern const SettingsUInt64 automatic_parallel_replicas_mode;
}

namespace FailPoints
{
    extern const char smt_check_part_pause_in_check_data[];
    extern const char smt_check_part_pause_after_check_data[];
    extern const char smt_merge_mutate_intention_freeze_in_destructor[];
    extern const char smt_get_status_pause_before_keeper_read[];
    extern const char smt_simulate_part_removed_during_load[];
    extern const char smt_sleep_in_schedule_data_processing_job[];
    extern const char smt_sleep_in_constructor[];
    extern const char smt_lightweight_snapshot_fail[];
    extern const char smt_lightweight_snapshot_table_path_session_expired[];
    extern const char smt_snapshot_mount_pause_after_create[];
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_zookeeper_pooled_connections;
    extern const ServerSettingsUInt64 snapshot_cleaner_period;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool shared_merge_tree_use_blobs_list_for_parts;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_blobs_list_inline_file_max_bytes;
    extern const MergeTreeSettingsBool shared_merge_tree_use_metadata_hints_cache;
    extern const MergeTreeSettingsBool shared_merge_tree_try_fetch_part_in_memory_data_from_replicas;
    extern const MergeTreeSettingsBool shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup;
    extern const MergeTreeSettingsBool shared_merge_tree_use_zookeeper_connection_pool;
    extern const MergeTreeSettingsSeconds old_parts_lifetime;
    extern const MergeTreeSettingsBool shared_merge_tree_enable_coordinated_merges;
    extern const MergeTreeSettingsBool shared_merge_tree_activate_coordinated_merges_tasks;
    extern const MergeTreeSettingsBool shared_merge_tree_use_too_many_parts_count_from_virtual_parts;
    extern const MergeTreeSettingsString disk;
    extern const MergeTreeSettingsString storage_policy;
    extern const MergeTreeSettingsBool shared_merge_tree_create_per_replica_metadata_nodes;
    extern const MergeTreeSettingsBool table_readonly;
    extern const MergeTreeSettingsBool use_minimalistic_part_header_in_zookeeper;
    extern const MergeTreeSettingsBool shared_merge_tree_enable_keeper_parts_extra_data;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsFloat primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns;
    extern const MergeTreeSettingsBool cache_populated_by_fetch;
    extern const MergeTreeSettingsString cache_populated_by_fetch_filename_regexp;
    extern const MergeTreeSettingsMergeSelectorAlgorithm merge_selector_algorithm;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_update_replica_flags_delay_ms;
}

namespace ActionLocks
{
    extern const StorageActionBlockType VirtualPartsUpdate;
    extern const StorageActionBlockType PartsMerge;
    extern const StorageActionBlockType PartsTTLMerge;
    extern const StorageActionBlockType ReduceBlockingParts;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int BAD_TTL_EXPRESSION;
    extern const int CANNOT_ASSIGN_OPTIMIZE;
    extern const int CORRUPTED_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_DATA_PART;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int NO_ZOOKEEPER;
    extern const int NOT_IMPLEMENTED;
    extern const int NOT_INITIALIZED;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNFINISHED;
}

bool isPartInMemoryDataFile(const String & relative_path)
{
    const fs::path path = relative_path;
    /// The part itself, or one of its projections, which has the same files.
    const fs::path directory = path.parent_path();
    if (!directory.empty() && (directory.has_parent_path() || directory.extension() != ".proj"))
        return false;
    const String name = path.filename();
    return std::ranges::contains(IMergeTreeDataPart::getCommonMetadataFiles(), name)
        || name == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME
        || name == PatchPartIndex::FILENAME
        || name == "primary" + getIndexExtension(false) || name == "primary" + getIndexExtension(true)
        || (name.starts_with("minmax_") && name.ends_with(".idx"));
}

namespace
{

/// The atomic establishment of one part lock (design 4.1, stage 2): parent + first child in one multi, or
/// check(parent instance) + create(child) when the parent exists. The `{table_uuid}` directory is created lazily (design 3.3).
/// Returns the instances the rollback and the revalidation need.
struct EstablishedSnapshotLock
{
    bool parent_owned = false;
    int64_t parent_czxid = 0;
    int32_t parent_version = 0;
    int64_t child_czxid = 0;
    int32_t child_version = 0;
};

EstablishedSnapshotLock establishSnapshotPartLock(
    const zkutil::ZooKeeperPtr & zookeeper, const String & table_uuid, const String & part_name, const String & snapshot_id, const String & child_data)
{
    const String parent = snapshotLockParentPath(table_uuid, part_name);
    const String child = snapshotLockChildPath(table_uuid, part_name, snapshot_id);
    const String table_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + table_uuid;

    /// Bounded retries against concurrent same-parent creators (agy P1.7); a lost reply or a transient ZNONODE/ZBADVERSION
    /// is the only thing retried — any other error (ZNOAUTH, ZBADARGUMENTS, ...) throws at once, and a dead session aborts.
    constexpr size_t MAX_RETRIES = 128;
    for (size_t attempt = 0; attempt < MAX_RETRIES; ++attempt)
    {
        if (zookeeper->expired())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The Keeper session expired while writing a snapshot lock");

        Coordination::Stat parent_stat;
        if (zookeeper->exists(parent, &parent_stat))
        {
            Coordination::Requests ops;
            Coordination::Responses responses;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(parent, parent_stat.version, parent_stat.czxid));
            ops.emplace_back(zkutil::makeCreateRequest(child, child_data, zkutil::CreateMode::Persistent));
            const auto code = zookeeper->tryMulti(ops, responses);
            if (code == Coordination::Error::ZOK)
            {
                Coordination::Stat child_stat;
                if (!zookeeper->exists(child, &child_stat))
                    continue;   /// Lost-reply re-read: retry the whole loop.
                EstablishedSnapshotLock res;
                res.parent_owned = false;
                res.parent_czxid = parent_stat.czxid;
                res.parent_version = parent_stat.version;
                res.child_czxid = child_stat.czxid;
                res.child_version = child_stat.version;
                return res;
            }
            if (code == Coordination::Error::ZNODEEXISTS)
            {
                /// The child already exists (an idempotent retry after a lost reply, or a conflicting same-id attempt).
                Coordination::Stat child_stat;
                String existing;
                if (zookeeper->tryGet(child, existing, &child_stat) && existing == child_data)
                {
                    EstablishedSnapshotLock res;
                    res.parent_owned = false;
                    res.parent_czxid = parent_stat.czxid;
                    res.parent_version = parent_stat.version;
                    res.child_czxid = child_stat.czxid;
                    res.child_version = child_stat.version;
                    return res;
                }
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Snapshot lock child {} exists with different data", child);
            }
            if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
                continue;   /// The parent vanished or changed concurrently; re-read and retry.
            zkutil::KeeperMultiException::check(code, ops, responses);
        }

        Coordination::Requests ops;
        Coordination::Responses responses;
        ops.emplace_back(zkutil::makeCreateRequest(parent, "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(child, child_data, zkutil::CreateMode::Persistent));
        const auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
        {
            Coordination::Stat p_stat;
            Coordination::Stat child_stat;
            if (!zookeeper->exists(parent, &p_stat) || !zookeeper->exists(child, &child_stat))
                continue;
            EstablishedSnapshotLock res;
            res.parent_owned = true;
            res.parent_czxid = p_stat.czxid;
            res.parent_version = p_stat.version;
            res.child_czxid = child_stat.czxid;
            res.child_version = child_stat.version;
            return res;
        }
        if (code == Coordination::Error::ZNODEEXISTS)
            continue;   /// The parent appeared concurrently: fall back to the "parent exists" path.
        if (code == Coordination::Error::ZNONODE)
        {
            /// `{table_uuid}` is missing (design 3.3): create it lazily and retry; only ZOK/ZNODEEXISTS are tolerable.
            const auto create_code = zookeeper->tryCreate(table_root, "", zkutil::CreateMode::Persistent);
            if (create_code != Coordination::Error::ZOK && create_code != Coordination::Error::ZNODEEXISTS)
                throw zkutil::KeeperException::fromPath(create_code, table_root);
            continue;
        }
        zkutil::KeeperMultiException::check(code, ops, responses);
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "Cannot establish the snapshot lock {}/{} after {} retries", table_uuid, part_name, MAX_RETRIES);
}

/// The single remote object key of a file, if it is exactly one non-inline object (design 4.1: single-object non-inline ->
/// a remote entry; inline / multi-object -> fall back to copying).
std::optional<String> singleObjectKey(const DiskPtr & disk, const String & file_path)
{
    const auto objects = disk->getStorageObjects(file_path);
    if (objects.size() != 1 || objects[0].remote_path.empty())
        return std::nullopt;
    return objects[0].remote_path;
}

/// The namespace of the source object storage (`{original_namespace}` of the manifest).
String objectStorageNamespace(const DiskPtr & disk)
{
    const auto storage = disk->getObjectStorage();
    return storage ? storage->getObjectsNamespace() : String();
}

/// The endpoint of the source object storage (`{original_endpoint}` of the manifest). Self-defined: `getDescription()` is the
/// endpoint for S3; the exact spelling only needs to identify the source for the later 6b restore.
String objectStorageEndpoint(const DiskPtr & disk)
{
    const auto storage = disk->getObjectStorage();
    return storage ? storage->getDescription() : String();
}

/// G09 (design 5.x): the soft limit of the registry of locally merged parts. Hitting it triggers one pass that removes only
/// the truly expired entries (elapsed >= ms); entries still inside their postpone window are kept even above the limit.
constexpr size_t LOCAL_MERGED_PARTS_SOFT_LIMIT = 1024;

/// A table without its own storage policy or disk lives on the disk of {shared_merge_tree}{disk} (design 5.1). Only for
/// complete settings: a default disk set earlier would hide a storage policy applied after it.
void setSharedMergeTreeDisk(MergeTreeSettings & settings, const ContextPtr & context)
{
    if (!settings[MergeTreeSetting::storage_policy].changed && !settings[MergeTreeSetting::disk].changed)
    {
        String disk_name = context->getConfigRef().getString("shared_merge_tree.disk", "");
        if (!disk_name.empty())
            settings[MergeTreeSetting::disk] = disk_name;
    }
}

/// For the initializer of the constructor: the settings it is given are complete.
std::unique_ptr<MergeTreeSettings> withSharedMergeTreeDisk(std::unique_ptr<MergeTreeSettings> settings, const ContextPtr & context)
{
    setSharedMergeTreeDisk(*settings, context);
    return settings;
}

/// As MergeTreeData::getStoragePolicy, for settings that are not (yet) those of the table.
StoragePolicyPtr getStoragePolicyOfSettings(const MergeTreeSettings & settings, const ContextPtr & context)
{
    if (settings[MergeTreeSetting::disk].changed)
        return context->getStoragePolicyFromDisk(settings[MergeTreeSetting::disk]);
    return context->getStoragePolicy(settings[MergeTreeSetting::storage_policy]);
}

/// One shared disk whose files are in the same Keeper as the table: the disk takes the table requests into its multi.
/// Returns the disk.
DiskPtr checkSharedStoragePolicy(const StoragePolicyPtr & policy, const String & zookeeper_name)
{
    auto disks = policy->getDisks();
    if (disks.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SharedMergeTree needs exactly one disk, the storage policy has {}", disks.size());
    const auto & disk = disks.front();
    if (disk->getDataSourceDescription().metadata_type != MetadataStorageType::Keeper)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "SharedMergeTree needs a disk with its metadata in Keeper (type 's3_with_keeper'), disk {} is not", disk->getName());
    if (disk->getMetadataStorage()->getZooKeeperName() != zookeeper_name)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Disk {} keeps its metadata in Keeper '{}', the table uses Keeper '{}'",
            disk->getName(), disk->getMetadataStorage()->getZooKeeperName(), zookeeper_name);
    return disk;
}

constexpr auto PART_RECORD_FORMAT = "format version: 1\n";

}

StorageSharedMergeTree::StorageSharedMergeTree(
    const TableZnodeInfo & zookeeper_info_,
    LoadingStrictnessLevel mode,
    const StorageID & table_id_,
    const String & /*relative_data_path_*/,
    const StorageInMemoryMetadata & metadata_,
    ContextMutablePtr context_,
    const String & date_column_name,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> settings_,
    const SnapshotMountProvenancePtr & snapshot_mount_provenance,
    bool is_ddl_replay,
    SharedCatalogTablePtr catalog_table_,
    SettingsChanges local_group_settings_overrides_)
    : MergeTreeData(
        table_id_,
        metadata_,
        context_,
        date_column_name,
        merging_params_,
        withSharedMergeTreeDisk(std::move(settings_), context_),
        /*require_part_metadata_=*/ true,
        mode)
    , zookeeper_path(zookeeper_info_.path)
    , replica_name(zookeeper_info_.replica_name)
    , replica_path(fs::path(zookeeper_path) / "replicas" / replica_name)
    , writer(*this)
    , replica_set(*this)
    , mutations(*this)
    , parts_updater(*this)
    , parts_update_leader(*this)
    , deduplication_hashes_cache(*this, "deduplication_hashes")
    , merger_mutator(*this)
    , merge_selecting_task(*this)
    , merge_coordinator(*this)
    , merge_worker(*this)
    , reduce_blocking_parts_task(*this)
    , outdated_parts_quorum_thread(*this)
    , part_check_thread(*this)
    , cache_warmer(*this)
    , zookeeper_info(zookeeper_info_)
    , catalog_table(std::move(catalog_table_))
    , local_group_settings_overrides(std::move(local_group_settings_overrides_))
    , restarting_thread(*this)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::StorageSharedMergeTree");
    date_column_name_for_initialization = date_column_name;

    /// G11: the periodic reconciliation of the replica flags advertisement. Deactivated until the first activation (and after
    /// every partialShutdown), as SharedMergeTreeReplicaSet's refresh task is.
    replica_flags_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (SharedMergeTreeReplicaFlags)",
        [this] { runReplicaFlagsReconciliation(); });
    replica_flags_task->deactivate();

    /// Only the default Keeper (02442, 02735), only Atomic-like databases with table UUIDs (01320).
    if (zookeeper_info.zookeeper_name != zkutil::DEFAULT_ZOOKEEPER_NAME)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SharedMergeTree works only with the default Keeper, not with '{}'", zookeeper_info.zookeeper_name);
    if (!table_id_.hasUUID())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SharedMergeTree is not supported in databases without table UUIDs (Ordinary)");

    {
        auto policy = MergeTreeData::getStoragePolicy();
        auto disk = checkSharedStoragePolicy(policy, zookeeper_info.zookeeper_name);
        std::lock_guard lock(storage_policy_mutex);
        valid_storage_policy = std::move(policy);
        shared_disk = std::move(disk);
    }

    /// G04: compile the filename regexp of the initial settings (throws on an invalid pattern, which
    /// fails CREATE), then compute the warmer state (no pool is created for the default off setting).
    setFilenameRegexpForCachePrewarming((*getSettings())[MergeTreeSetting::cache_populated_by_fetch_filename_regexp].toString());
    cache_warmer.start();

    const bool attach = LoadingStrictnessLevel::ATTACH <= mode;

    try
    {
        setZooKeeper();
    }
    catch (...)
    {
        if (!attach)
            throw;
        tryLogCurrentException(log, "Cannot connect to Keeper, the table will be readonly until it can");
    }

    /// The directory of the table on the shared disk is `path_on_disk` of the table in Keeper, the same for all replicas
    /// (design 5.1). Until it is read, the table touches no directory on the shared disk.
    auto zookeeper = tryGetZooKeeper();
    if (catalog_table && catalog_table->getInstance())
    {
        /// The table exists. Only looks whether it is the one of the record; the replica is registered or taken over by the activation, which
        /// may have to wait for the previous owner of the name.
        if (!zookeeper)
            throw Exception(ErrorCodes::NO_ZOOKEEPER, "Can't open a table of the Shared Catalog without Keeper");
        initializeSharedDirectory(readPathOnDisk(zookeeper), /*table_is_visible=*/ false);
    }
    else if (!attach)
    {
        if (!zookeeper)
            throw Exception(ErrorCodes::NO_ZOOKEEPER, "Can't create SharedMergeTree table without Keeper");
        auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        auto replay_state = ReplayConstructionState::None;
        String path_on_disk;
        try
        {
            path_on_disk = snapshot_mount_provenance
                ? createSnapshotMountTable(metadata_snapshot, *snapshot_mount_provenance)
                : createTableAndReplicaIfNotExist(metadata_snapshot);
        }
        catch (const SnapshotMountUnavailable & e)
        {
            if (!is_ddl_replay)
                throw;
            replay_state = degradeReplayedSnapshotMount(e);
        }
        if (replay_state == ReplayConstructionState::None)
            initializeSharedDirectory(path_on_disk, /*table_is_visible=*/ false);
    }
    else if (zookeeper)
    {
        try
        {
            /// Not in Keeper (or another replica / table): readonly, logged as a warning there (as RMT).
            if (auto path_on_disk = loadReplicaFromKeeper(zookeeper, /*allow_structure_replace=*/ false))
                initializeSharedDirectory(*path_on_disk, /*table_is_visible=*/ false);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot load the table from Keeper, the table will be readonly until it can");
        }
    }

    /// The table-level serialization hints start from the (possibly empty) set of parts, as MergeTreeData::loadDataParts
    /// does (stateless fix plan item 17, 03286); the parts updater only updates the hints of the columns it has.
    {
        auto parts_lock = lockParts();
        resetSerializationHints(parts_lock);
    }
}

StorageSharedMergeTree::~StorageSharedMergeTree()
{
    try
    {
        shutdown(false);
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
    unregisterBlobsListTable();
    table_barrier_registration.reset();

    /// As StorageReplicatedMergeTree: the assignee stops before the members are destroyed even if shutdown threw (finish is
    /// idempotent). The interserver endpoints must not stay registered pointing at this storage if shutdown threw before it
    /// removed them (idempotent: the second call sees them gone). Nothing may throw in a destructor.
    background_operations_assignee.finish();
    /// G11: the reconciliation task must be stopped explicitly (idempotent) before the members it touches are destroyed, even
    /// if shutdown() above threw before partialShutdown() ran: a late task must not run against a half-destroyed storage.
    if (replica_flags_task)
        replica_flags_task->deactivate();
    try
    {
        unregisterAllInterserverEndpoints();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

void StorageSharedMergeTree::setZooKeeper()
{
    /// With `shared_merge_tree_use_zookeeper_connection_pool` the whole table uses one of the server-level pooled sessions
    /// (official setting semantics, step 11): is_active, watches, temporary locks, intentions and the disk multi all
    /// belong to this one session. Otherwise the main session of the server is used.
    const auto settings = getSettings();
    UInt64 pooled_generation = 0;
    zkutil::ZooKeeperPtr new_keeper;
    if ((*settings)[MergeTreeSetting::shared_merge_tree_use_zookeeper_connection_pool]
        && getContext()->getServerSettings()[ServerSetting::max_zookeeper_pooled_connections] > 0)
    {
        auto pooled = getContext()->getPooledZooKeeper(zookeeper_path);
        new_keeper = pooled.zookeeper;
        pooled_generation = pooled.generation;
    }
    else
        new_keeper = getContext()->getZooKeeper();
    {
        std::lock_guard lock(current_zookeeper_mutex);
        current_zookeeper = new_keeper;
    }
    std::lock_guard pool_lock(pooled_session_mutex);
    pooled_zookeeper_generation = pooled_generation;
}

zkutil::ZooKeeperPtr StorageSharedMergeTree::tryGetZooKeeper() const
{
    std::lock_guard lock(current_zookeeper_mutex);
    return current_zookeeper;
}

zkutil::ZooKeeperPtr StorageSharedMergeTree::getZooKeeperIfTableShutDown() const
{
    /// As StorageReplicatedMergeTree::getZooKeeperIfTableShutDown: the session of the server, also when the table has none.
    return getContext()->getZooKeeper();
}

zkutil::ZooKeeperPtr StorageSharedMergeTree::getZooKeeperAfterFence() const
{
    const auto settings = getSettings();
    if ((*settings)[MergeTreeSetting::shared_merge_tree_use_zookeeper_connection_pool]
        && getContext()->getServerSettings()[ServerSetting::max_zookeeper_pooled_connections] > 0)
    {
        /// Fence the table's bound pooled session: an expired slot session is replaced by startNewSession() in the pool
        /// (generation grows). The returned new session is for the caller's fence read, and for the resend of a partition
        /// command after that read proved it was not committed (commitCommand: a compare-and-set multi, with the checks of its
        /// locks); `current_zookeeper` and `pooled_zookeeper_generation` are updated exclusively by
        /// RestartingThread::setZooKeeper() after partialShutdown -> readonly -> re-activate.
        auto pooled = getContext()->getPooledZooKeeper(zookeeper_path);
        if (!pooled.zookeeper)
            return getContext()->getZooKeeper();
        bool changed = false;
        {
            std::lock_guard pool_lock(pooled_session_mutex);
            changed = pooled.generation != pooled_zookeeper_generation;
        }
        if (changed)
            const_cast<StorageSharedMergeTree *>(this)->restarting_thread.noteSessionLost();
        return pooled.zookeeper;
    }
    /// The main session of the server: a lost session is replaced through initSession(), which is the fence of the commit
    /// multis (`check_session_valid`, design 4.3). A read made with it after an unknown outcome is ordered after any request
    /// of the old session.
    return getContext()->getZooKeeper();
}

zkutil::ZooKeeperPtr StorageSharedMergeTree::getZooKeeper() const
{
    auto res = tryGetZooKeeper();
    if (!res)
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "Cannot get ZooKeeper");
    /// Unified table-session entry invariant for the pooled setting: a generation change means the bound session was
    /// renewed elsewhere (expiry or another table sharing the slot). Make the table readonly immediately and schedule the
    /// RestartingThread recovery; never hand out the new session before partialShutdown/re-activation completed.
    const auto settings = getSettings();
    if ((*settings)[MergeTreeSetting::shared_merge_tree_use_zookeeper_connection_pool]
        && getContext()->getServerSettings()[ServerSetting::max_zookeeper_pooled_connections] > 0)
    {
        auto pooled = getContext()->getPooledZooKeeper(zookeeper_path);
        if (pooled.zookeeper && pooled.generation != 0)
        {
            bool changed = false;
            {
                std::lock_guard pool_lock(pooled_session_mutex);
                changed = pooled.generation != pooled_zookeeper_generation;
            }
            if (changed)
            {
                const_cast<StorageSharedMergeTree *>(this)->restarting_thread.noteSessionLost();
                /// Return the previous (fenced/expired) session: the caller fails its Keeper request instead of writing
                /// with a session whose `is_active`, watches and caches have not been restored yet.
                return res;
            }
        }
    }
    return res;
}

void StorageSharedMergeTree::initializeSharedDirectory(const String & path_on_disk, bool table_is_visible)
{
    std::lock_guard lock(shared_directory_mutex);
    /// A table that queries can see changes its directory only under its exclusive lock (readers hold the shared one).
    TableExclusiveLockHolder table_lock;
    if (table_is_visible && !shared_directory_initialized)
        table_lock = lockExclusively(RWLockImpl::NO_QUERY, getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
    if (shared_directory_initialized)
    {
        if (path_on_disk != relative_data_path)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} works in directory {}, but its directory in Keeper is {} now",
                getStorageID().getNameForLogs(), relative_data_path, path_on_disk);
        return;
    }
    /// Before the first write there: the creation of the directories must not bring back the directory of a removed table. Also for a
    /// table that mounts a snapshot, which has directories of its own.
    registerTableBarrier(path_on_disk);
    try
    {
        initializeDirectoriesAndFormatVersion(path_on_disk, /*attach=*/ true, date_column_name_for_initialization);
    }
    catch (...)
    {
        /// The table does not work with the directory: only its own registration goes, the next attempt makes a new one.
        table_barrier_registration.reset();
        throw;
    }
    shared_directory_initialized = true;
    /// The format of the new parts (design 4.7): the disk reads the settings when it creates a part directory of this table. A table
    /// that mounts a snapshot creates none, and must not take the place of the source table there.
    if (!isSnapshotMount())
        registerBlobsListTable();
}

void StorageSharedMergeTree::invalidateMetadataCache(const String & path, bool recursive) const
{
    try
    {
        auto disk = getSharedDisk();
        if (!disk)
            return;
        auto * metadata_storage = getKeeperMetadataStorage(disk);
        if (!metadata_storage)
        {
            disk->getMetadataStorage()->invalidateCache(path);
            return;
        }
        if (recursive)
            metadata_storage->invalidateCacheSubtree(path);
        else
            metadata_storage->invalidateCache(path);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot invalidate the metadata cache of " + path);
    }
}

void StorageSharedMergeTree::registerTableBarrier(const String & path_on_disk)
{
    /// The one of a previous attempt goes first: both have the same owner.
    table_barrier_registration.reset();
    auto disk = getSharedDisk();
    auto * metadata_storage = getKeeperMetadataStorage(disk);
    if (!metadata_storage)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The shared disk of a SharedMergeTree table is not a Keeper disk");
    /// A member, not only a call at shutdown: it also works for a constructor that throws, which has no destructor. Set first, so that
    /// nothing can fail between the registration and this; without a registration it does nothing.
    table_barrier_registration = [disk, metadata_storage, path_on_disk, owner = this] { metadata_storage->unregisterTableBarrier(path_on_disk, owner); };
    metadata_storage->registerTableBarrier(path_on_disk, zookeeper_path, table_czxid, this);
}

SharedMergeTreeWriteBarrier StorageSharedMergeTree::getWriteBarrier() const
{
    const int64_t czxid = table_czxid;
    if (!czxid)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} was not opened in Keeper yet", getStorageID().getNameForLogs());
    return {.table_path = zookeeper_path, .table_czxid = czxid, .table_name = getStorageID().getNameForLogs()};
}

void StorageSharedMergeTree::registerBlobsListTable()
{
    auto disk = getSharedDisk();
    auto * metadata_storage = getKeeperMetadataStorage(disk);
    if (!metadata_storage)
        return;
    /// The disk calls the getter under the lock that unregisterBlobsListTable() takes (shutdown, destructor).
    metadata_storage->registerBlobsListTable(relative_data_path, [this]
    {
        MetadataStorageFromKeeper::BlobsListTableSettings result;
        const auto settings = getSettings();
        result.use_blobs_list = (*settings)[MergeTreeSetting::shared_merge_tree_use_blobs_list_for_parts];
        result.inline_file_max_bytes = (*settings)[MergeTreeSetting::shared_merge_tree_blobs_list_inline_file_max_bytes];
        return result;
    }, disk->getObjectStorage());
    blobs_list_registered_path = relative_data_path;
}

void StorageSharedMergeTree::unregisterBlobsListTable()
{
    if (blobs_list_registered_path.empty())
        return;
    try
    {
        auto disk = getSharedDisk();
        if (auto * metadata_storage = getKeeperMetadataStorage(disk))
            metadata_storage->unregisterBlobsListTable(blobs_list_registered_path);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot unregister the table directory on its disk");
    }
    blobs_list_registered_path.clear();
}

DiskPtr StorageSharedMergeTree::getSharedDisk() const
{
    return shared_disk;
}

StoragePolicyPtr StorageSharedMergeTree::getStoragePolicy() const
{
    auto policy = MergeTreeData::getStoragePolicy();
    if (!shared_disk)
        return policy;   /// The constructor has not checked the disk yet.
    std::lock_guard lock(storage_policy_mutex);
    if (policy == valid_storage_policy)
        return policy;
    const auto disks = policy->getDisks();
    if (disks.size() == 1 && disks.front() == shared_disk)
    {
        valid_storage_policy = policy;
        refused_storage_policy.reset();
        return policy;
    }
    /// A reload of the config gave the policy another disk. The table goes on with the policy it had: the same disk and the
    /// same volume names (TTL ... TO VOLUME).
    if (policy != refused_storage_policy)
    {
        refused_storage_policy = policy;
        LOG_ERROR(log, "Storage policy {} has {} disks now, SharedMergeTree needs exactly one: the table stays on disk {}, "
            "and it will not load after a restart with this policy", policy->getName(), disks.size(), shared_disk->getName());
    }
    return valid_storage_policy;
}

void StorageSharedMergeTree::checkNewStoragePolicy(const StoragePolicyPtr & new_storage_policy) const
{
    auto disk = checkSharedStoragePolicy(new_storage_policy, zookeeper_info.zookeeper_name);
    if (disk != shared_disk)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The data of table {} is on disk {}, its settings cannot change the disk to {}",
            getStorageID().getNameForLogs(), shared_disk->getName(), disk->getName());
}

void StorageSharedMergeTree::checkStaysOnSharedDisk(const MergeTreeSettings & new_settings, const TTLDescriptions & move_ttls) const
{
    auto policy = getStoragePolicyOfSettings(new_settings, getContext());
    checkNewStoragePolicy(policy);

    /// The base checks the TTL with the policy before the ALTER. With a volume the new policy does not have, the table would
    /// not load after a restart (checkTTLExpressions in the constructor of MergeTreeData).
    for (const auto & ttl : move_ttls)
    {
        const bool is_volume = ttl.destination_type == DataDestinationType::VOLUME;
        const bool found = is_volume ? policy->tryGetVolumeByName(ttl.destination_name) != nullptr
                                     : policy->tryGetDiskByName(ttl.destination_name) != nullptr;
        if (!ttl.if_exists && !found)
            throw Exception(ErrorCodes::BAD_TTL_EXPRESSION, "No such {} {} for given storage policy",
                is_volume ? "volume" : "disk", backQuote(ttl.destination_name));
    }
}

void StorageSharedMergeTree::checkNewSettings(
    const MergeTreeSettings & new_settings, const MergeTreeSettings * old_settings,
    const SettingsChanges & stated, const ContextPtr & local_context)
{
    auto is_stated = [&](std::string_view name)
    {
        return std::ranges::any_of(stated, [&](const auto & change) { return MergeTreeSettings::resolveName(change.name) == name; });
    };

    /// By the value in effect (it may come from the config of the server). An ALTER is refused only if it makes the change,
    /// so a table that already has the value can still change its other settings.
    if (!new_settings[MergeTreeSetting::use_minimalistic_part_header_in_zookeeper]
        && (!old_settings || (*old_settings)[MergeTreeSetting::use_minimalistic_part_header_in_zookeeper]))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "SharedMergeTree does not support the setting `use_minimalistic_part_header_in_zookeeper = 0`");

    if (new_settings[MergeTreeSetting::merge_selector_algorithm] == MergeSelectorAlgorithm::MANUAL
        && (!old_settings || (*old_settings)[MergeTreeSetting::merge_selector_algorithm] != MergeSelectorAlgorithm::MANUAL))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "SharedMergeTree does not support the setting `merge_selector_algorithm = 'manual'`");

    /// The text of tests/clickhouse-test ("cloud_mode=1 restricts index_granularity=0"). A new definition is checked in
    /// InterpreterCreateQuery, which knows what the user wrote. Only a stated 0, there and here.
    if (old_settings && local_context->getSettingsRef()[Setting::cloud_mode]
        && is_stated("index_granularity_bytes") && new_settings[MergeTreeSetting::index_granularity_bytes] == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "SharedMergeTree table cannot have index granularity (bytes) equals zero");

    /// G04: an invalid regexp fails CREATE and ALTER before anything is committed. The same compilation is
    /// used to set the member, so the validation and the runtime behavior cannot disagree.
    if (is_stated("cache_populated_by_fetch_filename_regexp"))
        (void)MergeTreeData::compileFilenameRegexpForCachePrewarming(
            new_settings[MergeTreeSetting::cache_populated_by_fetch_filename_regexp].toString());

}

Coordination::RequestPtr StorageSharedMergeTree::makeCheckStatRequest(
    const String & path, int32_t version, int64_t czxid, int64_t ephemeral_owner, int32_t cversion)
{
    /// Only the given fields are compared; the others are -1 (checkNodeStat in KeeperStorageImpl.cpp).
    Coordination::Stat stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
    stat.version = version;
    stat.czxid = czxid;
    stat.ephemeralOwner = ephemeral_owner;
    stat.cversion = cversion;
    return zkutil::makeCheckRequest(path, -1, /*not_exists=*/ false, stat);
}

void StorageSharedMergeTree::throwStructureChangedDuringUpdate()
{
    throw Exception(ErrorCodes::ABORTED,
        "The structure of the table changed during the lightweight update; it was not committed. You can retry this error");
}

void StorageSharedMergeTree::throwStructureTooOld(Int32 metadata_version, const SharedMergeTreeAlterHistory & history)
{
    throw Exception(ErrorCodes::ABORTED,
        "The structure of the table changed during the insert, and the changes since its version {} are not kept any more (version {}); "
        "this part was not committed. You can retry this error", metadata_version, history.closed);
}

bool StorageSharedMergeTree::snapshotCleanerEnabled() const
{
    return getContext()->getServerSettings()[ServerSetting::snapshot_cleaner_period].value != 0;
}

void StorageSharedMergeTree::clearReplicaFlagsAdvertisement()
{
    /// Only this session's advertisement of this replica's current generation may be removed: an old session must not delete
    /// the advertisement of a newer generation, and a lost session has already lost its ephemeral node (no-op). Never takes a
    /// new session here — a removal must run with the session that owns the node, and a failure converges later (the idempotent
    /// delete of the next activateReplica, or the death of the session).
    auto zookeeper = tryGetZooKeeper();
    if (!zookeeper || zookeeper->expired())
        return;

    const String is_active_path = fs::path(replica_path) / "is_active";
    const String advertisement_path = fs::path(replica_path) / "flags" / REPLICA_FLAG_SNAPSHOT_CLEANER;

    try
    {
        String value;
        Coordination::Stat ad_stat;
        if (!zookeeper->tryGet(advertisement_path, value, &ad_stat))
            return;

        /// A node of another owner (an ephemeral of a still-live replica, or a persistent leftover) is left alone: removing it
        /// would race that session, and it is not ours to judge. Ownership is decided by the owner, not by the value: a node of
        /// ours with a different value (a malformed residue) is still removed, so a half-cleared residue never blocks a later
        /// re-activation (whose Create would fail with ZNODEEXISTS) forever.
        if (ad_stat.ephemeralOwner != zookeeper->getClientID())
            return;

        Coordination::Requests ops;
        ops.emplace_back(makeCheckStatRequest(is_active_path, -1, replica_generation, zookeeper->getClientID()));
        ops.emplace_back(makeCheckStatRequest(advertisement_path, ad_stat.version, ad_stat.czxid, zookeeper->getClientID()));
        ops.emplace_back(zkutil::makeRemoveRequest(advertisement_path, ad_stat.version));
        zookeeper->multi(ops);
    }
    catch (const Coordination::Exception & e)
    {
        /// Gone, or the instance / owner changed under us (a newer activation, a session fence): nothing of ours is left.
        if (e.code != Coordination::Error::ZNONODE && e.code != Coordination::Error::ZBADVERSION)
            tryLogCurrentException(log, "Cannot remove the replica flags advertisement");
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remove the replica flags advertisement");
    }
}

void StorageSharedMergeTree::startReplicaFlagsReconciliation()
{
    replica_flags_started = true;
    if ((*getSettings())[MergeTreeSetting::shared_merge_tree_update_replica_flags_delay_ms].totalMilliseconds() > 0)
        replica_flags_task->activateAndSchedule();
    else
        replica_flags_task->deactivate();
}

bool StorageSharedMergeTree::replicaFlagsReconciliationRunnable() const
{
    return replica_flags_started && !flags_advertisement_blocked && !is_readonly
        && !shutdown_prepared_called && !shutdown_called;
}

void StorageSharedMergeTree::wakeReplicaFlagsReconciliation()
{
    /// A wake from onSettingsChanged() only while the task is running and the table is fully up; it must not race
    /// partialShutdown()/shutdown() (which stop the task and block the advertisement) into creating one late.
    if (replicaFlagsReconciliationRunnable())
        replica_flags_task->activateAndSchedule();
}

void StorageSharedMergeTree::stopReplicaFlagsReconciliation()
{
    replica_flags_started = false;
    flags_advertisement_blocked = true;
    replica_flags_task->deactivate();
}

void StorageSharedMergeTree::scheduleReplicaFlagsReconciliation()
{
    const Int64 delay_ms = (*getSettings())[MergeTreeSetting::shared_merge_tree_update_replica_flags_delay_ms].totalMilliseconds();
    /// Only re-arm while the task is still supposed to run: a callback that was already in flight when
    /// partialShutdown()/shutdown() deactivated the task must not schedule itself again (it would run against a readonly or
    /// half-destroyed storage).
    if (delay_ms > 0 && replicaFlagsReconciliationRunnable())
        replica_flags_task->scheduleAfter(static_cast<UInt64>(delay_ms));
}

void StorageSharedMergeTree::runReplicaFlagsReconciliation()
{
    /// A queued callback may run after partialShutdown()/shutdown() stopped the task (deactivate() waits for it): check the
    /// whole lifecycle, not only is_readonly, so a stopped task does no work at all.
    if (!replicaFlagsReconciliationRunnable())
        return;
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeReplicaFlags");
    SCOPE_EXIT({ scheduleReplicaFlagsReconciliation(); });
    try
    {
        auto zookeeper = getZooKeeper();
        const String advertisement_path = fs::path(replica_path) / "flags" / REPLICA_FLAG_SNAPSHOT_CLEANER;

        /// One read of the advertisement gives its existence, value and owner. tryGet returns false only for ZNONODE (the node
        /// is not there); a transient error (connection / session / permission) throws and ends this round without claiming
        /// "not advertised" — a Create on that basis could make a second node.
        String value;
        Coordination::Stat ad_stat;
        const bool node_exists = zookeeper->tryGet(advertisement_path, value, &ad_stat);

        const bool expected = snapshotCleanerEnabled();
        const auto action = computeReplicaFlagsAdvertisementAction(
            expected, node_exists, value, ad_stat.ephemeralOwner,
            zookeeper->getClientID(), restarting_thread.getActiveNodeIdentifier());

        if (action == ReplicaFlagsAdvertisementAction::None)
            return;

        if (action == ReplicaFlagsAdvertisementAction::Skip)
        {
            /// A node of another owner is in the way: neither remove it nor Create over it (that would fail with ZNODEEXISTS).
            /// Only when this session actually wants the advertisement is the block worth reporting, and only once per
            /// activation, not every round. With the cleaner off, a foreign node is simply left alone, silently.
            if (expected && !foreign_advertisement_warned.exchange(true))
                LOG_WARNING(log, "The replica flags advertisement {} exists but is not owned by this session; leaving it alone", advertisement_path);
            return;
        }

        /// The shutdown window: partialShutdown() blocked the advertisement; a late wake must not create one (Create and
        /// Replace both create).
        if ((action == ReplicaFlagsAdvertisementAction::Create || action == ReplicaFlagsAdvertisementAction::Replace)
            && flags_advertisement_blocked)
            return;

        /// Every write is guarded by the current `is_active` instance and owner, so an old session or an old generation cannot
        /// late-create or late-remove the advertisement of the current one.
        Coordination::Requests ops;
        ops.emplace_back(makeCheckStatRequest(fs::path(replica_path) / "is_active", -1, replica_generation, zookeeper->getClientID()));
        if (action == ReplicaFlagsAdvertisementAction::Create)
        {
            ops.emplace_back(zkutil::makeCreateRequest(advertisement_path, restarting_thread.getActiveNodeIdentifier(), zkutil::CreateMode::Ephemeral));
        }
        else if (action == ReplicaFlagsAdvertisementAction::Remove)
        {
            ops.emplace_back(makeCheckStatRequest(advertisement_path, ad_stat.version, ad_stat.czxid, zookeeper->getClientID()));
            ops.emplace_back(zkutil::makeRemoveRequest(advertisement_path, ad_stat.version));
        }
        else   /// Replace: ours but with a stale value — remove and re-create atomically.
        {
            ops.emplace_back(makeCheckStatRequest(advertisement_path, ad_stat.version, ad_stat.czxid, zookeeper->getClientID()));
            ops.emplace_back(zkutil::makeRemoveRequest(advertisement_path, ad_stat.version));
            ops.emplace_back(zkutil::makeCreateRequest(advertisement_path, restarting_thread.getActiveNodeIdentifier(), zkutil::CreateMode::Ephemeral));
        }
        /// The lifecycle may have changed while the Keeper answers were awaited: never write after the task was stopped.
        if (!replicaFlagsReconciliationRunnable())
            return;
        fencedMulti(zookeeper, getWriteBarrier(), ops);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot reconcile the replica flags advertisement");
    }
}

StorageSharedMergeTree::TablePathState StorageSharedMergeTree::prepareTablePath(const zkutil::ZooKeeperPtr & zookeeper)
{
    const auto nodes = readSharedMergeTreeRootNodes(zookeeper, zookeeper_path);
    /// Never joined, and its remains are never removed: only its catalog may do that.
    if (nodes.catalog_owner)
        throwTableOfSharedCatalog(nodes.is_dropped);

    /// As StorageReplicatedMergeTree: `replicas` exists only while the table exists and is not being removed.
    if (nodes.has_replicas)
        return TablePathState::Exists;

    /// As StorageReplicatedMergeTree::createTableIfNotExistsAttempt: leftovers of an incompletely dropped table.
    if (nodes.root_czxid && nodes.is_dropped)
    {
        LOG_WARNING(log, "Removing leftovers from table {} (this might take several minutes)", zookeeper_path);
        logUncommittableSnapshotLocks(zookeeper);
        if (!removeLeftoversOfDroppedTable(zookeeper, zookeeper_path, *nodes.root_czxid, getSharedDisk(),
                [] { return DatabaseCatalog::instance().isShuttingDown(); }, log.load()))
        {
            /// Someone is recursively removing table right now, we cannot create new table until old one is removed
            return TablePathState::BeingRemoved;
        }
    }
    return TablePathState::Free;
}

void StorageSharedMergeTree::throwTableOfSharedCatalog(bool table_is_dropped) const
{
    if (table_is_dropped)
        throw Exception(ErrorCodes::ABORTED, "The table at {} in Keeper belongs to a Shared database and is being dropped by it", zookeeper_path);
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "The table at {} in Keeper belongs to a Shared database, it cannot be used in another database", zookeeper_path);
}

void StorageSharedMergeTree::addCreateTableRequests(
    Coordination::Requests & ops, const StorageMetadataPtr & metadata_snapshot, const String & path_on_disk) const
{
    /// Parents before children (design 5.1). Partitions (parts/{p}, block_numbers/{p}) come with their first block number.
    const fs::path table_path = zookeeper_path;
    /// Before the root, so that a table of a Shared database at this path refuses the multi by this request (G23 design 5.2).
    ops.emplace_back(zkutil::makeCheckRequest(table_path / CATALOG_OWNER_TABLE_NODE, -1, /*not_exists=*/ true));
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path, "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(table_path / "metadata",
        ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).toString(), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(table_path / "columns",
        metadata_snapshot->getColumns().toString(true), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(table_path / "path_on_disk", path_on_disk, zkutil::CreateMode::Persistent));
    for (const auto * node : {"replicas", "block_numbers", "mutations", "lightweight_updates", "lightweight_updates/in_progress",
            "parts", "virtual_parts", "deduplication_hashes", "memo_ids", "alter_partition_version", "outdated_parts",
            "condemned_parts", "snapshot_parts", "broken_parts", "parts_update_leaders", "merge_coordinator"})
        ops.emplace_back(zkutil::makeCreateRequest(table_path / node, "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(table_path / "alter_history", SharedMergeTreeAlterHistory{}.toString(), zkutil::CreateMode::Persistent));
}

String StorageSharedMergeTree::createCatalogTable(const StorageMetadataPtr & metadata_snapshot)
{
    SharedMergeTreeInstance instance;
    instance.zookeeper_path = zookeeper_path;
    instance.path_on_disk = fs::path("shared_merge_tree") / toString(UUIDHelpers::generateV4()) / "";
    if (const auto problem = readSnapshotMountDisk(getSharedDisk(), instance.disk))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Disk {} cannot be used in a Shared database: {}", getSharedDisk()->getName(), *problem);

    Coordination::Requests create_root;
    addCreateTableRequests(create_root, metadata_snapshot, instance.path_on_disk);
    create_root.emplace_back(zkutil::makeCreateRequest(
        fs::path(zookeeper_path) / CATALOG_OWNER_TABLE_NODE, serializeCatalogOwner(catalog_table->makeOwner(instance)),
        zkutil::CreateMode::Persistent));
    table_czxid = catalog_table->createRoot(instance, create_root);
    LOG_INFO(log, "Created table {} with data in {}", zookeeper_path, instance.path_on_disk);
    setSharedPathOnDisk(instance.path_on_disk);

    auto zookeeper = getZooKeeper();
    /// The root was created by the session of the catalog, which may be another one.
    zookeeper->sync(zookeeper_path);
    const Int32 metadata_version = checkTableStructure(zookeeper, metadata_snapshot, /*strict=*/ true);
    setInMemoryMetadata(metadata_snapshot->withMetadataVersion(metadata_version));
    auto new_metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
    createReplica(zookeeper, new_metadata_snapshot);
    has_metadata_in_zookeeper = true;
    return instance.path_on_disk;
}

bool StorageSharedMergeTree::prepareCatalogReplica(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// Verifies the instance of the table and sets `table_czxid`, which every write below checks.
    readPathOnDisk(zookeeper);

    const bool owns_replica_name = ownsCatalogReplicaName();
    const fs::path path = replica_path;
    Coordination::Stat replica_stat;
    Coordination::Stat creator_stat;
    std::optional<String> creator_info;
    if (zookeeper->exists(path, &replica_stat))
    {
        creator_info.emplace();
        /// It is created together with the replica. Without it nobody knows whose replica it is.
        if (!zookeeper->tryGet(path / "creator_info", *creator_info, &creator_stat))
        {
            LOG_ERROR(log, "Replica {} has no node `creator_info`: table will stay in readonly mode", replica_path);
            return false;
        }
    }

    switch (decideOnSharedCatalogReplica(
        owns_replica_name, creator_info, zookeeper->exists(path / "is_active"), toString(getStorageID().uuid), toString(ServerUUID::get())))
    {
        case SharedCatalogReplicaAction::Activate:
            return true;
        case SharedCatalogReplicaAction::Register:
            /// The replica of this table was removed by somebody while the table was working: it is not made again behind their back.
            if (!replica_czxid)
                registerCatalogReplica(zookeeper);
            return true;
        case SharedCatalogReplicaAction::TakeOver:
            takeOverCatalogReplica(zookeeper, replica_stat, creator_stat);
            return true;
        case SharedCatalogReplicaAction::WaitForPrevious:
            LOG_INFO(log, "Replica {} is still active on the server that had this replica name before ({}), waiting for its session to expire",
                replica_path, *creator_info);
            return false;
        case SharedCatalogReplicaAction::Refuse:
            if (owns_replica_name)
                LOG_ERROR(log, "Replica {} belongs to another table ({}): table will stay in readonly mode", replica_path, *creator_info);
            else
                LOG_WARNING(log, "This server is not registered in the Shared Catalog now, replica {} cannot be activated. If it lasts, "
                    "another server uses the same `replica_name`", replica_path);
            return false;
    }
}

void StorageSharedMergeTree::registerCatalogReplica(const zkutil::ZooKeeperPtr & zookeeper)
{
    const fs::path table_path = zookeeper_path;
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
    Coordination::Stat metadata_stat;
    const String metadata_str = zookeeper->get(table_path / "metadata", &metadata_stat);
    const String columns_str = zookeeper->get(table_path / "columns");

    /// The table was altered after the version of the catalog that this server has. The replica begins from the first structure version: the
    /// rest of the activation finds from it the version that the replica can have, and replaces the structure when the table is published,
    /// as after a restart (restoreMetadataVersionAfterRestart).
    if (metadata_stat.version > 0 && !tableStructureMatches(metadata_snapshot, metadata_str, columns_str))
    {
        LOG_INFO(log, "The structure of the table in Keeper (version {}) is newer than the definition in the Shared Catalog that this server has",
            metadata_stat.version);
        setInMemoryMetadata(metadata_snapshot->withMetadataVersion(0));
        auto old_metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
        createReplica(zookeeper, old_metadata_snapshot, /*is_structure_behind=*/ true);
        return;
    }

    /// If the structure is changed meanwhile, this fails, and the next activation comes here again.
    const Int32 metadata_version = checkTableStructure(zookeeper, metadata_snapshot, /*strict=*/ true);
    setInMemoryMetadata(metadata_snapshot->withMetadataVersion(metadata_version));
    auto new_metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
    createReplica(zookeeper, new_metadata_snapshot);
}

void StorageSharedMergeTree::onReplicaNameLost()
{
    is_replica_name_lost = true;
    restarting_thread.stopNow();
}

void StorageSharedMergeTree::onReplicaNameRestored()
{
    is_replica_name_lost = false;
    restarting_thread.resume();
}

void StorageSharedMergeTree::takeOverCatalogReplica(
    const zkutil::ZooKeeperPtr & zookeeper, const Coordination::Stat & replica_stat, const Coordination::Stat & creator_stat)
{
    const fs::path path = replica_path;
    Coordination::Requests ops;
    catalog_table->addRegistrationChecks(zookeeper, ops);
    ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / CATALOG_OWNER_TABLE_NODE, -1));
    ops.emplace_back(makeCheckStatRequest(path, -1, replica_stat.czxid));
    ops.emplace_back(zkutil::makeCheckRequest(path / "is_active", -1, /*not_exists=*/ true));
    ops.emplace_back(makeCheckStatRequest(path / "creator_info", creator_stat.version, creator_stat.czxid));
    ops.emplace_back(zkutil::makeSetRequest(
        path / "creator_info", toString(getStorageID().uuid) + "|" + toString(ServerUUID::get()), creator_stat.version));
    fencedMulti(zookeeper, getWriteBarrier(), ops);
    LOG_INFO(log, "Took over replica {} from the server that had this replica name before", replica_path);
}

String StorageSharedMergeTree::createTableAndReplicaIfNotExist(const StorageMetadataPtr & metadata_snapshot)
{
    if (catalog_table)
        return createCatalogTable(metadata_snapshot);

    auto zookeeper = getZooKeeper();
    const fs::path table_path = zookeeper_path;

    for (size_t i = 0; i < 1000; ++i)
    {
        if (auto process_list_element = getContext()->getProcessListElementSafe())
            process_list_element->checkTimeLimit();

        /// Every round: a concurrent DROP may remove the empty ancestors after it removes the table.
        zookeeper->createAncestors(zookeeper_path);
        const auto path_state = prepareTablePath(zookeeper);
        if (path_state == TablePathState::Exists)
            break;
        if (path_state == TablePathState::BeingRemoved)
            continue;

        /// The directory of the table on the shared disk does not depend on the local path of any replica: the local path
        /// of a dropped table is removed by DatabaseCatalog on every disk, which must not touch the shared data.
        const String path_on_disk = fs::path("shared_merge_tree") / toString(UUIDHelpers::generateV4()) / "";

        Coordination::Requests ops;
        addCreateTableRequests(ops, metadata_snapshot, path_on_disk);

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Created table {} with data in {}", zookeeper_path, path_on_disk);
            break;
        }
        if (code == Coordination::Error::ZNONODE)
        {
            /// The ancestors were removed again by a concurrent DROP between createAncestors and the multi.
            LOG_INFO(log, "Table {} ancestors were removed by a concurrent DROP, retrying", zookeeper_path);
            sleepForMilliseconds(100);
            continue;
        }
        if (code != Coordination::Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);
        LOG_INFO(log, "Table {} was created by another server at the same moment, or its removal is not finished", zookeeper_path);
        sleepForMilliseconds(100);
    }

    if (!zookeeper->exists(table_path / "replicas"))
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
            "Cannot create table {}: it is created or removed concurrently every time", zookeeper_path);

    /// The path, the structure and the registration below belong to one instance of the table (the czxid of its root): a
    /// table removed and created again meanwhile makes the registration fail.
    String path_on_disk = readPathOnDisk(zookeeper);
    /// Another replica of a table that mounts a snapshot is one too, whatever query creates it.
    if (isSnapshotMount())
        if (const auto problem = findSnapshotMountProblem(zookeeper))
            throw SnapshotMountUnavailable(ErrorCodes::BAD_ARGUMENTS, "Cannot create a replica of the table: {}", *problem);
    setSharedPathOnDisk(path_on_disk);
    Int32 metadata_version = checkTableStructure(zookeeper, metadata_snapshot, /*strict=*/ true);
    setInMemoryMetadata(metadata_snapshot->withMetadataVersion(metadata_version));
    auto new_metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
    createReplica(zookeeper, new_metadata_snapshot);
    has_metadata_in_zookeeper = true;
    if (isSnapshotMount())
        FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_mount_pause_after_create);
    return path_on_disk;
}

StorageSharedMergeTree::DatabaseStartupState StorageSharedMergeTree::getDatabaseStartupState() const
{
    auto database = DatabaseCatalog::instance().tryGetDatabase(getStorageID().database_name);
    /// The database of a table that is not published yet may not be there either.
    if (catalog_table)
        return {.database = std::move(database), .status = catalog_table->isPublished() ? LoadStatus::OK : LoadStatus::PENDING};
    if (!database)
        return {.database = nullptr, .status = std::nullopt};
    if (const auto * replicated = typeid_cast<const DatabaseReplicated *>(database.get()))
        return {.database = std::move(database), .status = replicated->getDatabaseStartupStatus()};
    if (const auto * atomic = typeid_cast<const DatabaseAtomic *>(database.get()))
        return {.database = std::move(database), .status = atomic->getDatabaseStartupStatus()};
    return {.database = std::move(database), .status = std::nullopt};
}

bool StorageSharedMergeTree::isCreatorOfReplica(const zkutil::ZooKeeperPtr & zookeeper, const String & creator_info) const
{
    const String prefix = toString(getStorageID().uuid) + "|";
    if (!creator_info.starts_with(prefix))
        return false;
    if (creator_info == prefix + toString(ServerUUID::get()))
        return true;
    /// An ordinary table may be moved to a new server.
    return !isSnapshotMount() && !zookeeper->exists(fs::path(zookeeper_path) / SNAPSHOT_MOUNT_TABLE_NODE);
}

std::expected<String, SharedMergeTreeStartupResult> StorageSharedMergeTree::loadReplicaFromKeeper(
    const zkutil::ZooKeeperPtr & zookeeper, bool allow_structure_replace)
{
    const fs::path table_path = zookeeper_path;

    if (catalog_table && !prepareCatalogReplica(zookeeper))
        return std::unexpected(SharedMergeTreeStartupResult::Failed);

    /// A replica that is not in Keeper stays readonly, it is not registered again (as ReplicatedMergeTreeAttachThread: a
    /// warning "No metadata in ZooKeeper for ...: table will stay in readonly mode", stateless fix plan item 18). Keeper
    /// errors are thrown.
    String creator_info;
    Coordination::Stat replica_stat;
    if (!zookeeper->exists(replica_path, &replica_stat) || !zookeeper->tryGet(fs::path(replica_path) / "creator_info", creator_info))
    {
        has_metadata_in_zookeeper = false;
        LOG_WARNING(log, "No metadata in ZooKeeper for {}: table will stay in readonly mode", replica_path);
        return std::unexpected(SharedMergeTreeStartupResult::Failed);
    }
    /// The replica was created for this table, not for another table at the same path.
    if (!isCreatorOfReplica(zookeeper, creator_info))
    {
        has_metadata_in_zookeeper = false;
        LOG_WARNING(log, "Replica {} belongs to another table or server ({}): table will stay in readonly mode", replica_path, creator_info);
        return std::unexpected(SharedMergeTreeStartupResult::Failed);
    }
    /// The instance of the replica this table works with; a new replica under the same name is another one.
    if (replica_czxid && replica_czxid != replica_stat.czxid)
    {
        has_metadata_in_zookeeper = false;
        LOG_WARNING(log, "Replica {} was removed and created again: table will stay in readonly mode", replica_path);
        return std::unexpected(SharedMergeTreeStartupResult::Failed);
    }

    String path_on_disk = readPathOnDisk(zookeeper);
    if (isSnapshotMount())
    {
        if (const auto problem = findSnapshotMountProblem(zookeeper))
        {
            /// Also when this replica has the parts loaded: nobody protects them any more.
            snapshot_mount_broken = true;
            LOG_ERROR(log, "The table is not opened: {}", *problem);
            return std::unexpected(SharedMergeTreeStartupResult::Failed);
        }
    }
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
    String replica_version_str;
    Coordination::Stat version_stat;
    Int32 replica_version = -1;
    if (zookeeper->tryGet(fs::path(replica_path) / "metadata_version", replica_version_str, &version_stat))
        replica_version = parse<Int32>(replica_version_str);

    if (replica_version >= 0)
    {
        /// This covers L < H and L == H. No guess is published or activated: an unrecorded intermediate structure is replaced
        /// with a proven reachable target, possibly after a short wait for the database startup.
        auto result = mutations.restoreMetadataVersionAfterRestart(
            zookeeper, metadata_snapshot, replica_version, replica_stat, version_stat, allow_structure_replace);
        if (result != SharedMergeTreeStartupResult::Started)
            return std::unexpected(result);
    }
    else
    {
        Int32 metadata_version = checkTableStructure(zookeeper, metadata_snapshot, /*strict=*/ true);
        setInMemoryMetadata(metadata_snapshot->withMetadataVersion(metadata_version));
    }
    if (!replica_czxid)   /// Checked above otherwise; other threads read it.
        replica_czxid = replica_stat.czxid;
    has_metadata_in_zookeeper = true;
    setSharedPathOnDisk(path_on_disk);
    return path_on_disk;
}

String StorageSharedMergeTree::readPathOnDisk(const zkutil::ZooKeeperPtr & zookeeper)
{
    if (catalog_table)
    {
        const auto instance = catalog_table->getInstance();
        if (!instance)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is opened before it is created", getStorageID().getNameForLogs());
        table_czxid = openExistingTable(zookeeper, *instance, catalog_table->makeOwner(*instance));
        return instance->path_on_disk;
    }

    const fs::path table_path = zookeeper_path;
    String path_on_disk;
    Coordination::Stat table_stat;
    /// A table that mounts a snapshot has `snapshot_mount`, and also `manifests` for the builds that do not know `snapshot_mount`
    /// (6c design 7.2). It must never be opened as an ordinary table: its parts are in the directory of the source table.
    String mount_data;
    const bool has_snapshot_mount = zookeeper->tryGet(table_path / SNAPSHOT_MOUNT_TABLE_NODE, mount_data);

    /// Tables of the first version of this engine are not migrated (design 15.1, item 3).
    if (!zookeeper->exists(zookeeper_path, &table_stat)
        || (!has_snapshot_mount && zookeeper->exists(table_path / LEGACY_MANIFESTS_TABLE_NODE))
        || !zookeeper->tryGet(table_path / "path_on_disk", path_on_disk) || path_on_disk.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The table at {} in Keeper is not a SharedMergeTree table of this version (no `path_on_disk`, or it has `manifests`)",
            zookeeper_path);

    if (zookeeper->exists(table_path / CATALOG_OWNER_TABLE_NODE))
        throwTableOfSharedCatalog(zookeeper->exists(table_path / "dropped"));

    /// The instance of the table this replica works with; a new instance under the same path is another table.
    if (table_czxid && table_czxid != table_stat.czxid)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Table {} in Keeper was removed and created again; attach the table again", zookeeper_path);
    if (has_snapshot_mount)
        setSnapshotMountSource(mount_data);
    else if (isSnapshotMount())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The table at {} in Keeper mounts the parts of a lightweight snapshot, but its node `{}` is gone",
            zookeeper_path, SNAPSHOT_MOUNT_TABLE_NODE);
    table_czxid = table_stat.czxid;
    return path_on_disk;
}

Int32 StorageSharedMergeTree::checkTableStructure(
    const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot, bool strict) const
{
    const fs::path table_path = zookeeper_path;
    ReplicatedMergeTreeTableMetadata local_metadata(*this, metadata_snapshot);

    Coordination::Stat metadata_stat;
    String metadata_str = zookeeper->get(table_path / "metadata", &metadata_stat);
    auto metadata_from_zk = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        metadata_str, metadata_snapshot->getColumns(),
        metadata_snapshot->add_minmax_index_for_numeric_columns,
        metadata_snapshot->add_minmax_index_for_string_columns,
        getContext());
    /// The index granularity is not compared (design 5.1): SharedMergeTree may change it.
    bool is_metadata_equal = local_metadata.checkEquals(
        metadata_from_zk, metadata_snapshot->columns, metadata_snapshot->virtuals, getStorageID().getNameForLogs(), getContext(),
        /*check_index_granularity=*/ false, strict, log.load());

    auto columns_from_zk = ColumnsDescription::parse(zookeeper->get(table_path / "columns"));
    if (columns_from_zk == metadata_snapshot->getColumns() && is_metadata_equal)
        return metadata_stat.version;

    if (!strict)
    {
        LOG_WARNING(log, "Table structure in Keeper is different from the local one (metadata version {})", metadata_stat.version);
        return metadata_stat.version;
    }

    throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
        "Table columns structure in ZooKeeper is different from local table structure. Local columns:\n"
        "{}\nZookeeper columns:\n{}", metadata_snapshot->getColumns().toString(true), columns_from_zk.toString(true));
}

bool StorageSharedMergeTree::tableStructureMatches(
    const StorageMetadataPtr & metadata_snapshot, const String & metadata_str, const String & columns_str) const
{
    const auto candidate_columns = ColumnsDescription::parse(columns_str);
    const auto candidate_metadata = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        metadata_str, candidate_columns,
        metadata_snapshot->add_minmax_index_for_numeric_columns,
        metadata_snapshot->add_minmax_index_for_string_columns,
        getContext());
    const ReplicatedMergeTreeTableMetadata local_metadata(*this, metadata_snapshot);
    return candidate_columns == metadata_snapshot->getColumns()
        && local_metadata.checkEquals(
            candidate_metadata, metadata_snapshot->columns, metadata_snapshot->virtuals, getStorageID().getNameForLogs(), getContext(),
            /*check_index_granularity=*/ false, /*strict_check=*/ false, /*logger=*/ nullptr);
}

void StorageSharedMergeTree::addCreateReplicaRequests(Coordination::Requests & ops, const StorageMetadataPtr & metadata_snapshot) const
{
    ops.emplace_back(zkutil::makeCreateRequest(replica_path, "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(fs::path(replica_path) / "host", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(fs::path(replica_path) / "flags", "", zkutil::CreateMode::Persistent));
    if ((*getSettings())[MergeTreeSetting::shared_merge_tree_create_per_replica_metadata_nodes])
    {
        ops.emplace_back(zkutil::makeCreateRequest(fs::path(replica_path) / "metadata",
            ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).toString(), zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(fs::path(replica_path) / "columns",
            metadata_snapshot->getColumns().toString(true), zkutil::CreateMode::Persistent));
    }
    ops.emplace_back(zkutil::makeCreateRequest(fs::path(replica_path) / "metadata_version",
        toString(metadata_snapshot->getMetadataVersion()), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(fs::path(replica_path) / "mutations_pointer", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(fs::path(replica_path) / "creator_info",
        toString(getStorageID().uuid) + "|" + toString(ServerUUID::get()), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeSetRequest(fs::path(zookeeper_path) / "replicas", "", -1));
}

void StorageSharedMergeTree::createReplica(
    const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot, bool is_structure_behind)
{
    const String creator_info = toString(getStorageID().uuid) + "|" + toString(ServerUUID::get());
    auto current_metadata = metadata_snapshot;
    auto record_replica_instance = [&]
    {
        Coordination::Stat replica_stat;
        if (!zookeeper->exists(replica_path, &replica_stat))
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Replica {} disappeared right after it was created", replica_path);
        replica_czxid = replica_stat.czxid;
    };

    constexpr size_t MAX_METADATA_RETRIES = 10;
    for (size_t attempt = 0; attempt < MAX_METADATA_RETRIES; ++attempt)
    {
        /// One multi: the nodes of the replica and `Set replicas` (as in the Keeper log of design 5.1, item 4), in the instance
        /// of the table and at the structure version validated immediately before this attempt.
        Coordination::Requests ops;
        const size_t table_check_idx = ops.size();
        ops.emplace_back(makeCheckStatRequest(zookeeper_path, -1, table_czxid));
        /// A lower bound of the version stays right whatever happens to the structure.
        const size_t metadata_check_idx = is_structure_behind ? std::numeric_limits<size_t>::max() : ops.size();
        if (!is_structure_behind)
            ops.emplace_back(zkutil::makeCheckRequest(
                fs::path(zookeeper_path) / "metadata", current_metadata->getMetadataVersion()));
        /// The pin of a table that mounts a snapshot: exactly one of this and the cleanup of a leftover pin succeeds.
        const size_t pin_check_idx = isSnapshotMount() ? ops.size() : std::numeric_limits<size_t>::max();
        if (isSnapshotMount())
            ops.emplace_back(makeCheckSnapshotMountPinRequest());
        /// A table of a Shared database is never joined (G23 design 5.2), except by the servers of its catalog.
        const size_t owner_check_idx = ops.size();
        ops.emplace_back(zkutil::makeCheckRequest(
            fs::path(zookeeper_path) / CATALOG_OWNER_TABLE_NODE, -1, /*not_exists=*/ catalog_table == nullptr));
        const size_t catalog_checks_idx = ops.size();
        if (catalog_table)
            catalog_table->addRegistrationChecks(zookeeper, ops);
        const size_t replica_create_idx = ops.size();
        addCreateReplicaRequests(ops, current_metadata);

        Coordination::Responses responses;
        fiu_do_on(FailPoints::smt_sleep_in_constructor, { sleepForSeconds(5); });
        auto code = tryFencedMulti(zookeeper, getWriteBarrier(), ops, responses);
        if (code == Coordination::Error::ZOK)
            return record_replica_instance();

        const size_t failed_idx = responses.empty() ? ops.size() : zkutil::getFailedOpIndex(code, responses);
        if (code == Coordination::Error::ZBADVERSION && failed_idx == metadata_check_idx)
        {
            if (attempt + 1 == MAX_METADATA_RETRIES)
                throw Exception(ErrorCodes::ABORTED, "The table structure kept changing while replica {} was registered", replica_path);
            /// Never register the version validated by an earlier attempt. An incompatible concurrent ALTER fails CREATE here.
            const Int32 new_version = checkTableStructure(zookeeper, current_metadata, /*strict=*/ true);
            setInMemoryMetadata(current_metadata->withMetadataVersion(new_version));
            auto current_handle = getInMemoryMetadataPtr(getContext(), true);
            current_metadata = current_handle;
            continue;
        }

        /// The record got a new version (something that depends on the table was created), or this server is not registered any more: the next
        /// attempt reads the record again and says which one it is.
        if (failed_idx >= catalog_checks_idx && failed_idx < replica_create_idx && attempt + 1 < MAX_METADATA_RETRIES)
            continue;

        if (code == Coordination::Error::ZNODEEXISTS && failed_idx == replica_create_idx)
        {
            /// The replica is there. It is ours only if this server registered it for this table (an earlier CREATE whose
            /// answer was lost or that failed later) and it was never activated (as StorageReplicatedMergeTree::createReplica).
            String existing_creator_info;
            String host;
            if (zookeeper->tryGet(fs::path(replica_path) / "creator_info", existing_creator_info)
                && existing_creator_info == creator_info
                && zookeeper->tryGet(fs::path(replica_path) / "host", host) && host.empty()
                && !zookeeper->exists(fs::path(replica_path) / "is_active"))
            {
                LOG_INFO(log, "Replica {} was registered by this server for this table before, using it", replica_path);
                return record_replica_instance();
            }
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} already exists", replica_path);
        }

        if (failed_idx == owner_check_idx && !catalog_table)
            throwTableOfSharedCatalog(/*table_is_dropped=*/ false);

        if (failed_idx == pin_check_idx)
            throw SnapshotMountUnavailable(ErrorCodes::TABLE_IS_READ_ONLY,
                "Pin {} of table {} was removed during CREATE", getSnapshotMountPinPath(), zookeeper_path);

        if ((code == Coordination::Error::ZBADVERSION && failed_idx == table_check_idx) || code == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} was removed or created again during CREATE, retry", zookeeper_path);

        zkutil::KeeperMultiException::check(code, ops, responses);
    }
    UNREACHABLE();
}

void StorageSharedMergeTree::dropReplica(
    const zkutil::ZooKeeperPtr & zookeeper, SnapshotCommitMutexGuard & drop_mutex, const String & expected_path_on_disk)
{
    const fs::path table_path = zookeeper_path;

    if (!zookeeper->exists(replica_path))
    {
        LOG_INFO(log, "Removing replica {} does not exist", replica_path);
        return;
    }

    /// The order of StorageReplicatedMergeTree::dropReplica (R:1588-1632): the nodes of the replica first (one multi here; the
    /// replica must not be active, design 7.1); while the replica node exists, no replica of the same name can be registered,
    /// so a retry of this step only removes what is left of this replica. The `flags` node is a directory of replica flags
    /// (design 3.x), not a leaf: its known advertisement is removed first (by the instance it actually reads), and an unknown
    /// child refuses the whole DROP before any replica metadata is removed — a half-removed replica would block the re-creation
    /// of the same name and the cleanup of the last replica. The listing and the multi are retried a bounded number of times
    /// because a concurrent removal (of a child, or of the `flags` parent) makes the multi fail with ZNONODE/ZBADVERSION; the
    /// fresh listing on the retry does not re-delete what is already gone, and the whole multi stays atomic (no half-removal).
    constexpr size_t MAX_DROP_MULTI_RETRIES = 3;
    for (size_t attempt = 0; attempt < MAX_DROP_MULTI_RETRIES; ++attempt)
    {
        Strings children;
        try
        {
            children = zookeeper->getChildren(replica_path);
        }
        catch (const Coordination::Exception & e)
        {
            if (e.code == Coordination::Error::ZNONODE)
                return;   /// The replica vanished concurrently: nothing is left to remove.
            throw;
        }

        /// The `flags` children decide what to refuse and what to remove; a read failure must abort before any removal op is
        /// built, and ZNONODE (the flags parent vanished concurrently) means "no flags": remove(flags) is then not added.
        String flags_path = fs::path(replica_path) / "flags";
        Strings flags_children;
        const auto flags_code = zookeeper->tryGetChildren(flags_path, flags_children);
        if (flags_code == Coordination::Error::ZNONODE)
            flags_children.clear();
        else if (flags_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(flags_code, flags_path);

        if (auto unknown = replicaFlagsUnknownChild(flags_children))
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Replica {} has an unrecognized child '{}/flags/{}'; refusing to drop the table",
                replica_path, replica_path, *unknown);

        Coordination::Requests replica_ops;
        replica_ops.emplace_back(zkutil::makeCheckRequest(fs::path(replica_path) / "is_active", -1, /*not_exists=*/ true));
        for (const auto & child : children)
        {
            if (child == "is_active")
                continue;
            if (child == "flags")
            {
                /// Only when `flags` actually exists (it was listed and read).
                if (flags_code == Coordination::Error::ZOK)
                {
                    /// Only when the advertisement is actually advertised now: an unconditional check+remove would fail a normal
                    /// DROP with ZNONODE (partialShutdown released the advertisement, leaving `flags` empty).
                    if (replicaFlagsAdvertisesSnapshotCleaner(flags_children))
                    {
                        Coordination::Stat ad_stat;
                        if (zookeeper->exists(fs::path(flags_path) / REPLICA_FLAG_SNAPSHOT_CLEANER, &ad_stat))
                        {
                            replica_ops.emplace_back(makeCheckStatRequest(
                                fs::path(flags_path) / REPLICA_FLAG_SNAPSHOT_CLEANER,
                                ad_stat.version, ad_stat.czxid, ad_stat.ephemeralOwner));
                            replica_ops.emplace_back(zkutil::makeRemoveRequest(
                                fs::path(flags_path) / REPLICA_FLAG_SNAPSHOT_CLEANER, ad_stat.version));
                        }
                    }
                    replica_ops.emplace_back(zkutil::makeRemoveRequest(flags_path, -1));
                }
                continue;
            }
            replica_ops.emplace_back(zkutil::makeRemoveRequest(fs::path(replica_path) / child, -1));
        }

        try
        {
            zookeeper->multi(replica_ops);
            break;
        }
        catch (const Coordination::Exception & e)
        {
            /// A concurrent change (a child or the flags parent removed, the advertisement replaced) invalidated the listing;
            /// re-read and rebuild once more, applying the unknown-child refusal and the is_active check to the fresh listing.
            if ((e.code == Coordination::Error::ZNONODE || e.code == Coordination::Error::ZBADVERSION)
                && attempt + 1 < MAX_DROP_MULTI_RETRIES)
                continue;
            throw;
        }
    }

    /// As R:1627-1628: no retries after this point, they could remove the metadata of a new replica or table.
    has_metadata_in_zookeeper = false;

    /// As R:1630-1631; `Set replicas` tells the other replicas that the replica set changed (design 3.1).
    if (zookeeper->tryRemove(replica_path) != Coordination::Error::ZOK)
        LOG_ERROR(log, "Replica was not completely removed from ZooKeeper, {} still exists and may contain some garbage.", replica_path);
    else
        zookeeper->trySet(table_path / "replicas", "", -1);
    LOG_INFO(log, "Removed replica {}", replica_path);

    dropTableWithoutReplicas(zookeeper, drop_mutex, expected_path_on_disk);
}

void StorageSharedMergeTree::dropTableWithoutReplicas(
    const zkutil::ZooKeeperPtr & zookeeper, SnapshotCommitMutexGuard & drop_mutex, const String & expected_path_on_disk)
{
    const fs::path table_path = zookeeper_path;

    /// As StorageReplicatedMergeTree::dropReplica.
    Strings replicas;
    if (Coordination::Error::ZOK != zookeeper->tryGetChildren(table_path / "replicas", replicas) || !replicas.empty())
        return;

    LOG_INFO(log, "{} is the last replica, will remove table", replica_path);

    /// Removing `replicas` makes this server the only one that removes the table; `dropped` with its ephemeral `lock` protects
    /// the removal against a concurrent creation of a new table at this path (see StorageReplicatedMergeTree::dropReplica).
    /// From here on nobody can write anything of the table (SharedMergeTreeWriteBarrier), and no snapshot of it can be committed.
    Coordination::Requests ops;
    Coordination::Responses responses;
    const String drop_lock_path = table_path / "dropped" / "lock";
    constexpr size_t table_check_idx = 0;
    constexpr size_t mutex_check_idx = 1;
    ops.emplace_back(makeCheckStatRequest(zookeeper_path, -1, table_czxid));
    ops.emplace_back(drop_mutex.makeCheckRequest());
    ops.emplace_back(zkutil::makeRemoveRequest(table_path / "replicas", -1));
    /// Its data says which disk has the directory, for whoever finishes the removal if this server does not
    /// (removeLeftoversOfDroppedTable).
    ops.emplace_back(zkutil::makeCreateRequest(
        table_path / "dropped", getSharedDisk()->getMetadataStorage()->getZooKeeperPath(), zkutil::CreateMode::Persistent));
    const size_t drop_lock_idx = ops.size();
    zkutil::EphemeralNodeGuard::addCreateRequests(ops, drop_lock_path);
    const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    if (code != Coordination::Error::ZOK)
    {
        const size_t failed_idx = zkutil::getFailedOpIndex(code, responses);
        if (failed_idx == mutex_check_idx)
            throw Exception(ErrorCodes::ABORTED, "The snapshot commit mutex was lost during the removal of table {}. You can retry this error", zookeeper_path);
        if (failed_idx == table_check_idx || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
        {
            LOG_WARNING(log, "Table {} is already started to be removing by another replica right now", replica_path);
            return;
        }
        if (code == Coordination::Error::ZNOTEMPTY)
        {
            LOG_WARNING(log, "Another replica was suddenly created, will keep the table {}", replica_path);
            return;
        }
        zkutil::KeeperMultiException::check(code, ops, responses);
    }

    /// Owned at once: nothing between the multi and this can lose the lock.
    zkutil::EphemeralNodeGuard drop_lock(
        zookeeper, drop_lock_path, zkutil::EphemeralNodeGuard::getCreatedCzxid(responses, drop_lock_idx));

    /// A snapshot that revalidates its locks after this sees `dropped`. The removal may take minutes: the snapshots and the removals of
    /// other tables do not wait for it.
    drop_mutex.release();

    LOG_INFO(log, "Removing table {} (this might take several minutes)", zookeeper_path);
    /// The directory this table worked with: removed only if `path_on_disk` still names it.
    /// As StorageReplicatedMergeTree::dropZookeeperReplica: the empty ancestors of the table path go after a complete removal,
    /// on the DROP path only (a CREATE that removes the remains of a dropped table keeps its own ancestors).
    if (removeDroppedTable(zookeeper, table_czxid, drop_lock, expected_path_on_disk))
    {
        try
        {
            zookeeper_info.dropAncestorZnodesIfNeeded(zookeeper);
        }
        catch (...)
        {
            LOG_WARNING(log, "Failed to drop ancestor znodes {} - {} after dropping table: {}", zookeeper_info.path_prefix_for_drop,
                zookeeper_info.path, getCurrentExceptionMessage(false));
        }
    }
}

void StorageSharedMergeTree::logUncommittableSnapshotLocks(const zkutil::ZooKeeperPtr & zookeeper) const
{
    /// Design 4.7: a diagnostic re-check. Any lock appearing here belongs to a snapshot that cannot commit (its revalidation sees
    /// `dropped`), so this only logs and continues: aborting here would leave the table half-removed.
    Strings locks;
    const String locks_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + toString(getStorageID().uuid);
    if (zookeeper->tryGetChildren(locks_root, locks) == Coordination::Error::ZOK && !locks.empty())
        LOG_ERROR(log, "Concurrent uncommittable snapshot locks appeared for table {} during DROP; deleting anyway", zookeeper_path);
}

bool StorageSharedMergeTree::removeDroppedTable(
    const zkutil::ZooKeeperPtr & zookeeper, int64_t root_czxid, zkutil::EphemeralNodeGuard & drop_lock, const String & expected_path_on_disk)
{
    logUncommittableSnapshotLocks(zookeeper);
    return removeSharedTableUnderDropLock(zookeeper, zookeeper_path, root_czxid, drop_lock, getSharedDisk(), expected_path_on_disk,
        [] { return DatabaseCatalog::instance().isShuttingDown(); }, log.load());
}

void StorageSharedMergeTree::releaseBlockNumberLock(const String & path, int64_t czxid, int64_t owner)
{
    if (path.empty())
        return;
    if (tryReleaseBlockNumberLock(path, czxid, owner))
        return;
    {
        std::lock_guard lock(pending_lock_releases_mutex);
        pending_lock_releases.push_back({path, czxid, owner});
    }
    parts_updater.trigger();
}

bool StorageSharedMergeTree::tryReleaseBlockNumberLock(const String & path, int64_t czxid, int64_t owner)
{
    /// Nothing identifies the instance: it is never removed by path alone (its session removes it).
    if (czxid == -1 && owner == -1)
        return true;
    try
    {
        Coordination::Responses responses;
        auto code = getZooKeeper()->tryMulti(
            {makeCheckStatRequest(path, -1, czxid, owner), zkutil::makeRemoveRequest(path, -1)}, responses);
        /// Removed now, or gone, or another instance: nothing of ours is left.
        if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
            return true;
        LOG_WARNING(log, "Cannot release block number lock {}: {}, will retry", path, code);
    }
    catch (...)
    {
        try
        {
            tryLogCurrentException(log, "Cannot release a block number lock, will retry");
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// The lock stays to be retried even if the diagnostics fail.
        }
    }
    return false;
}

bool StorageSharedMergeTree::retryPendingLockReleases()
{
    std::lock_guard lock(pending_lock_releases_mutex);
    for (auto it = pending_lock_releases.begin(); it != pending_lock_releases.end();)
    {
        if (tryReleaseBlockNumberLock(it->path, it->czxid, it->owner))
            it = pending_lock_releases.erase(it);
        else
            ++it;
    }
    return pending_lock_releases.empty();
}

void StorageSharedMergeTree::startup()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::startup");

    /// The server-wide threads are asked for before anything is started: after the server shutdown they throw ABORTED, and
    /// then no restarting thread or session callback is left running without an owner. They are held (shared ownership) over
    /// the wait below: the server shutdown may destroy its own references meanwhile.
    auto parts_killer_thread = getContext()->getPartsKillerThread();
    auto snapshot_cleaner_thread = getContext()->getSnapshotCleanerThread();
    /// The dead-lock reclaimer is server-wide and not per-table; asking for it here (once) starts its schedule task.
    auto snapshot_dead_lock_reclaimer = getContext()->getSnapshotDeadLockReclaimer();

    /// As StorageReplicatedMergeTree::startup / StorageMergeTree::startup (stateless fix plan item 17, 04518).
    startStatisticsCache();
    restarting_thread.start(true);
    /// Wait for the first attempt to activate the replica (it may leave the table readonly).
    while (!startup_event.tryWait(10 * 1000))
        LOG_TRACE(log, "Waiting for SharedMergeTreeRestartingThread to start the table");

    /// As StorageReplicatedMergeTree::startup: the handler is set under flush_and_shutdown_mutex, which
    /// flushAndPrepareForShutdown() holds to reset it. try_lock in a loop with the shutdown check: a shutdown that started
    /// while the first activation ran does not subscribe, and the table is not registered.
    {
        auto lock = std::unique_lock<std::mutex>(flush_and_shutdown_mutex, std::defer_lock);
        do
        {
            if (shutdown_prepared_called.load() || shutdown_called.load())
                return;
        }
        while (!lock.try_lock());
        /// A shutdown that took the lock and reset the handler between the check and try_lock: no late subscription.
        if (shutdown_prepared_called.load() || shutdown_called.load())
            return;

        session_expired_callback_handler = EventNotifier::instance().subscribe(Coordination::Error::ZSESSIONEXPIRED, [this]()
        {
            restarting_thread.start(true);
        });
    }

    /// The server-wide removal of parts (design 6.3, 6.4). A thread already shut down by the server ignores the registration.
    auto self = std::static_pointer_cast<StorageSharedMergeTree>(shared_from_this());
    parts_killer_thread->registerTable(self);
    snapshot_cleaner_thread->registerTable(self);
    registered_in_server_threads = true;
    /// A concurrent flushAndPrepareForShutdown() that ran before the flag was set skipped the unregistration: whichever side
    /// resets the flag first unregisters, so the table never stays registered after its shutdown.
    if (shutdown_prepared_called && registered_in_server_threads.exchange(false))
        getContext()->unregisterSharedMergeTreeTable(*this);
}

void StorageSharedMergeTree::flushAndPrepareForShutdown()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::flushAndPrepareForShutdown");
    std::lock_guard lock{flush_and_shutdown_mutex};
    if (shutdown_prepared_called.exchange(true))
        return;

    /// No session event may start the restarting thread again once it is stopped.
    session_expired_callback_handler.reset();
    /// The restarting thread goes first: its shutdown() waits for an in-flight run(), so nothing below can be re-started or
    /// registered late by a concurrent tryStartup() (which starts the coordinator and registers the endpoints).
    restarting_thread.shutdown(/*part_of_full_shutdown=*/ true);
    startup_event.set();
    /// Waits for the removal jobs of this table that are running. Never throws: the server-wide threads may already be
    /// stopped (a table shut down after them must still finish its own shutdown).
    if (registered_in_server_threads.exchange(false))
        getContext()->unregisterSharedMergeTreeTable(*this);
    merger_mutator.merges_blocker.cancelForever();
    merger_mutator.ttl_merges_blocker.cancelForever();
    /// As StorageReplicatedMergeTree stops being the leader in flushAndPrepareForShutdown: no new coordinated merges are
    /// assigned or prepared, and the interserver endpoints fail new questions (they are removed in shutdown()).
    merge_coordinator.stop();
    blockAllInterserverEndpoints();
    parts_updater.notifyAppliedView();
}

void StorageSharedMergeTree::partialShutdown()
{
    /// Locks of failed inserts are released before the table stops: the server session that owns them lives on. What still
    /// fails is logged; such a lock goes away with that session.
    if (!retryPendingLockReleases())
    {
        std::lock_guard lock(pending_lock_releases_mutex);
        for (const auto & lock_to_release : pending_lock_releases)
            LOG_ERROR(log, "Block number lock {} was not released; it is removed with its session", lock_to_release.path);
    }
    partial_shutdown_event.set();
    parts_updater.notifyAppliedView();
    /// G11: release the replica flags advertisement in this order — stop the reconciliation first (it also blocks creation, so
    /// no late wake re-creates it), remove the advertisement while `is_active` (which the check needs) is still here, and only
    /// then let `is_active` go. With the session already lost the removal is a no-op.
    stopReplicaFlagsReconciliation();
    clearReplicaFlagsAdvertisement();
    replica_is_active_node = nullptr;
    parts_update_leader.stop();
    replica_set.stop();
    merge_selecting_task.stop();
    merge_worker.stop();
    merge_coordinator.stop();
    reduce_blocking_parts_task.stop();
    outdated_parts_quorum_thread.stop();
    part_check_thread.stop();
    {
        /// Running merges are cancelled; claimed ones release their intentions (as RMT stops its queue).
        auto merge_lock = merger_mutator.merges_blocker.cancel();
        background_operations_assignee.finish();
    }
    {
        /// Released (Keeper requests) outside the lock, which system.replicas also takes.
        std::deque<ClaimedIntentionPtr> to_release;
        {
            std::lock_guard lock(claimed_merges_mutex);
            to_release.swap(claimed_merges);
        }
        to_release.clear();
    }
    parts_updater.stop();
    deduplication_hashes_cache.stop();
    cache_warmer.partialShutdown();
    clearWarmPartMaps();
}

void StorageSharedMergeTree::shutdown(bool)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::shutdown");
    if (shutdown_called.exchange(true))
        return;

    /// As StorageReplicatedMergeTree::shutdown: a running refreshStatistics returns between parts.
    if (refresh_stats_task)
    {
        refresh_stats_cancelled = true;
        refresh_stats_task->deactivate();
    }

    flushAndPrepareForShutdown();
    /// The interserver endpoints are removed and drained before the members they reference stop (as RMT removes its
    /// DataPartsExchange endpoint before finishing): a request in flight must not touch a stopped coordinator / updater.
    unregisterAllInterserverEndpoints();
    partialShutdown();
    /// After the background tasks are stopped: a merge or insert finishing in partialShutdown() still writes its part in the
    /// format of the table.
    unregisterBlobsListTable();
    /// Nothing of this table is written any more. DROP comes after this, it only removes.
    table_barrier_registration.reset();
    replica_set.unregisterMetrics();
    reported_outdated_parts.set(0);
    reported_condemned_parts.set(0);
    reported_broken_condemned_parts.set(0);
    condemned_leftovers.clear();
}

void StorageSharedMergeTree::registerInterserverEndpoint(const String & endpoint_id, InterserverIOEndpointPtr endpoint)
{
    std::lock_guard lock(interserver_endpoints_mutex);
    if (interserver_endpoints.contains(endpoint_id))
        return;
    getContext()->getInterserverIOHandler().addEndpoint(endpoint_id, endpoint);
    interserver_endpoints.emplace(endpoint_id, std::move(endpoint));
}

InterserverIOEndpointPtr StorageSharedMergeTree::removeInterserverEndpoint(const String & endpoint_id)
{
    InterserverIOEndpointPtr endpoint;
    {
        std::lock_guard lock(interserver_endpoints_mutex);
        auto it = interserver_endpoints.find(endpoint_id);
        if (it == interserver_endpoints.end())
            return {};
        endpoint = std::move(it->second);
        interserver_endpoints.erase(it);
    }
    /// As StorageReplicatedMergeTree with its DataPartsExchange endpoint: remove it first (no new questions reach it), then
    /// block the ones that already looked it up, and wait for the running ones to finish.
    getContext()->getInterserverIOHandler().removeEndpointIfExists(endpoint_id);
    endpoint->blocker.cancelForever();
    {
        std::unique_lock lock(endpoint->rwlock);
    }
    return endpoint;
}

void StorageSharedMergeTree::unregisterAllInterserverEndpoints()
{
    std::vector<String> ids;
    {
        std::lock_guard lock(interserver_endpoints_mutex);
        for (const auto & [id, _] : interserver_endpoints)
            ids.push_back(id);
    }
    for (const auto & id : ids)
        removeInterserverEndpoint(id);
}

void StorageSharedMergeTree::blockAllInterserverEndpoints()
{
    std::vector<InterserverIOEndpointPtr> endpoints;
    {
        std::lock_guard lock(interserver_endpoints_mutex);
        for (const auto & [_, endpoint] : interserver_endpoints)
            endpoints.push_back(endpoint);
    }
    for (const auto & endpoint : endpoints)
        endpoint->blocker.cancelForever();
}

void StorageSharedMergeTree::registerOutdatedPartsEndpoint()
{
    auto endpoint = std::make_shared<SharedMergeTreeOutdatedPartsEndpoint>(*this);
    registerInterserverEndpoint(endpoint->getId(replica_path), endpoint);
}

void StorageSharedMergeTree::unregisterOutdatedPartsEndpoint()
{
    removeInterserverEndpoint(SharedMergeTreeOutdatedPartsEndpoint::getEndpointId(replica_path));
}

void StorageSharedMergeTree::registerMergeCoordinatorEndpoint()
{
    auto endpoint = std::make_shared<SharedMergeTreeMergeCoordinatorEndpoint>(*this);
    registerInterserverEndpoint(endpoint->getId(replica_path), endpoint);
}

void StorageSharedMergeTree::unregisterMergeCoordinatorEndpoint()
{
    removeInterserverEndpoint(SharedMergeTreeMergeCoordinatorEndpoint::getEndpointId(replica_path));
}

void StorageSharedMergeTree::registerWaitForPartsEndpoint()
{
    auto endpoint = std::make_shared<SharedMergeTreeWaitForPartsEndpoint>(*this);
    registerInterserverEndpoint(endpoint->getId(replica_path), endpoint);
}

void StorageSharedMergeTree::unregisterWaitForPartsEndpoint()
{
    removeInterserverEndpoint(SharedMergeTreeWaitForPartsEndpoint::getEndpointId(replica_path));
}

void StorageSharedMergeTree::registerPartsUpdateLeaderEndpoint()
{
    auto endpoint = std::make_shared<SharedMergeTreePartsUpdateLeaderEndpoint>(*this);
    registerInterserverEndpoint(endpoint->getId(replica_path), endpoint);
}

void StorageSharedMergeTree::unregisterPartsUpdateLeaderEndpoint()
{
    removeInterserverEndpoint(SharedMergeTreePartsUpdateLeaderEndpoint::getEndpointId(replica_path));
}

void StorageSharedMergeTree::registerMetadataCacheHintEndpoint()
{
    auto endpoint = std::make_shared<SharedMergeTreeMetadataCacheHintEndpoint>(*this);
    registerInterserverEndpoint(endpoint->getId(replica_path), endpoint);
}

void StorageSharedMergeTree::unregisterMetadataCacheHintEndpoint()
{
    removeInterserverEndpoint(SharedMergeTreeMetadataCacheHintEndpoint::getEndpointId(replica_path));
}

void StorageSharedMergeTree::registerDataPartsFetchEndpoint()
{
    auto endpoint = std::make_shared<SharedMergeTreeDataPartsFetchEndpoint>(*this);
    registerInterserverEndpoint(endpoint->getId(replica_path), endpoint);
}

void StorageSharedMergeTree::unregisterDataPartsFetchEndpoint()
{
    removeInterserverEndpoint(SharedMergeTreeDataPartsFetchEndpoint::getEndpointId(replica_path));
}

String StorageSharedMergeTree::getSharedPathOnDisk() const
{
    std::lock_guard lock(shared_path_on_disk_mutex);
    return shared_path_on_disk;
}

void StorageSharedMergeTree::setSharedPathOnDisk(const String & path_on_disk)
{
    String path = path_on_disk;
    while (path.size() > 1 && path.back() == '/')
        path.pop_back();
    std::lock_guard lock(shared_path_on_disk_mutex);
    shared_path_on_disk = std::move(path);
}

String StorageSharedMergeTree::getTableSharedID() const
{
    /// As StorageReplicatedMergeTree returns the shared UUID it keeps in Keeper: here the UUID that names the shared directory.
    const String path = getSharedPathOnDisk();
    if (path.empty())
        return {};
    return fs::path(path).filename().string();
}

SharedMergeTreeServerThread::PartJobs StorageSharedMergeTree::collectCondemnedParts()
{
    return SharedMergeTreePartsRemover(*this).collectCondemnedParts();
}

SharedMergeTreeServerThread::PartJobs StorageSharedMergeTree::collectSnapshotParts()
{
    return SharedMergeTreePartsRemover(*this).collectSnapshotParts();
}

OutdatedPartAnswer StorageSharedMergeTree::answerOutdatedPart(const OutdatedPartQuestion & question)
{
    auto info = MergeTreePartInfo::tryParsePartName(question.name, format_version);
    if (!info)
        return OutdatedPartAnswer::Unknown;

    /// The answer of the updater (fetch, applied view) is taken first, the local parts are looked at second: the updater puts a
    /// fetched part into the local parts before it forgets the fetch (switchPartitions), so a part whose fetch the first step did
    /// not see is found by the second. The other order leaves a gap in which the part is in neither.
    const OutdatedPartAnswer view_answer = [&]
    {
        /// Not here: "not used" only if the view applied here is past the move (both reviews of the step 5 plan).
        if (!parts_loaded_once)
            return OutdatedPartAnswer::Unknown;
        if (parts_updater.isFetching(question.name))
            return OutdatedPartAnswer::InUse;
        auto applied = parts_updater.getAppliedState(question.partition_id);
        if (applied.incomplete)
            return OutdatedPartAnswer::Unknown;
        if (applied.records_in_view.contains(question.name))
            return OutdatedPartAnswer::InUse;
        if (applied.partition)
        {
            /// A newer instance of the partition than the one of the part, or this instance applied up to the move.
            if (applied.partition->czxid > question.record_czxid || applied.partition->mzxid >= question.moved_zxid)
                return OutdatedPartAnswer::NotUsed;
            return OutdatedPartAnswer::Unknown;
        }
        /// The partition is not applied here (gone): only a complete view past the move proves it.
        return applied.view_zxid >= question.moved_zxid ? OutdatedPartAnswer::NotUsed : OutdatedPartAnswer::Unknown;
    }();

    DataPartPtr to_forget;
    {
        auto parts_lock = lockParts();
        auto it = data_parts_by_info.find(*info);
        if (it != data_parts_by_info.end())
        {
            const auto & part = *it;
            const auto state = part->getState();
            if (state == DataPartState::Outdated)
            {
                /// As grabOldParts: nobody holds it (queries, backups, merges, fetches, parallel reads) and it is older than
                /// `old_parts_lifetime` (02995). Then it leaves the memory now, under the lock: no new query gets it.
                const time_t now = time(nullptr);
                const time_t remove_time = part->remove_time.load(std::memory_order_relaxed);
                if (!isSharedPtrUnique(part) || remove_time > now
                    || now - remove_time < (*getSettings())[MergeTreeSetting::old_parts_lifetime].totalSeconds())
                    return OutdatedPartAnswer::InUse;
                modifyPartState(part, DataPartState::Deleting, parts_lock);
                to_forget = part;
            }
            else if (state != DataPartState::Deleting)
                return OutdatedPartAnswer::InUse;   /// Active, pre-active or temporary here.
        }
    }
    if (to_forget)
    {
        /// Only the memory of this replica (see forgetOldOutdatedParts).
        removePartsFinally({to_forget});
        return OutdatedPartAnswer::NotUsed;
    }
    return view_answer;
}

StorageSnapshotPtr StorageSharedMergeTree::getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    if (isSnapshotMount())
        assertSnapshotMountIsReadable(query_context);
    /// Before the snapshot of the parts is taken: a replica that has never loaded the parts has no view to read (an empty or
    /// partial snapshot must not get into a query).
    if (!parts_loaded_once)
        throw Exception(ErrorCodes::NOT_INITIALIZED,
            "Table {} has not loaded its parts from Keeper yet (replica {})", getStorageID().getNameForLogs(), replica_path);
    /// The parts and the ALTER entries of the snapshot are taken one after the other: the restoring of the replica must not begin
    /// before the first or run between them.
    const UInt64 restorings = restorings_started;
    assertNotRestoring();
    auto snapshot = [&]() -> StorageSnapshotPtr
    {
        const bool cold_read = query_context
            && (isColdReadSettingEnabled(query_context->getSettingsRef()[Setting::ignore_cold_parts_seconds])
                || isColdReadSettingEnabled(query_context->getSettingsRef()[Setting::prefer_warmed_unmerged_parts_seconds]));
        if (!cold_read)
            return MergeTreeData::getStorageSnapshot(metadata_snapshot, query_context);

        /// G05: a pinned snapshot cannot be frozen into the effective parts; refuse instead of silently ignoring the setting.
        bool has_pinned_snapshot = query_context->getPinnedStorageSnapshot(getStorageID().uuid) != nullptr;
        if (!has_pinned_snapshot && query_context->hasQueryContext())
            has_pinned_snapshot = query_context->getQueryContext()->getPinnedStorageSnapshot(getStorageID().uuid) != nullptr;
        if (has_pinned_snapshot)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The settings `ignore_cold_parts_seconds` and `prefer_warmed_unmerged_parts_seconds` are not supported with a pinned storage snapshot in {}",
                getName());

        /// A cold-read query must not see an unfrozen StorageSnapshot from the query metadata cache, and its frozen
        /// snapshot must not be reused by other query nodes: bypass the shared snapshot cache entirely.
        auto bypass_context = Context::createCopy(query_context);
        bypass_context->setSetting("enable_shared_storage_snapshot_in_query", Field(false));
        ++cold_read_snapshot_freeze_depth;
        SCOPE_EXIT({ --cold_read_snapshot_freeze_depth; });
        return MergeTreeData::getStorageSnapshot(metadata_snapshot, bypass_context);
    }();
    if (restorings != restorings_started)
        throw Exception(ErrorCodes::ABORTED, "The replica of table {} was restored after a long absence during the query. You can retry this error",
            getStorageID().getNameForLogs());
    return snapshot;
}

StorageSnapshotPtr StorageSharedMergeTree::createStorageSnapshot(
    const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, bool without_data) const
{
    if (without_data)
        return MergeTreeData::createStorageSnapshot(metadata_snapshot, query_context, without_data);

    /// The base class takes the parts first and the patches second, each under its own lock. A switch in between can replace a base part
    /// by the one with its patches materialized and take the patches away: the old base part without its patches, an applied update
    /// would disappear. Only removals of patches matter: a patch that is newer than the parts taken is a newer state of the same rows.
    /// The counter changes under the same exclusive lock as the switch: if it is the same before the parts and after the patches, no
    /// such switch was between them.
    constexpr size_t max_attempts = 100;
    for (size_t attempt = 0; attempt < max_attempts; ++attempt)
    {
        const UInt64 removals_before = patch_removals.load();
        auto snapshot = MergeTreeData::createStorageSnapshot(metadata_snapshot, query_context, without_data);
        if (patch_removals.load() == removals_before)
            return snapshot;
        LOG_DEBUG(log, "Patches were removed while a snapshot of the parts was taken, taking it again");
    }
    throw Exception(ErrorCodes::ABORTED,
        "Patches of table {} were removed all the time while a snapshot of its parts was taken. You can retry this error",
        getStorageID().getNameForLogs());
}

MergeTreeData::DataPartsVector StorageSharedMergeTree::getPartsForCopy(const MatcherFn & matcher, const String & what) const
{
    if (!parts_loaded_once)
        throw Exception(ErrorCodes::NOT_INITIALIZED,
            "Table {} has not loaded its parts from Keeper yet (replica {}): cannot execute {}",
            getStorageID().getNameForLogs(), replica_path, what);
    /// As getStorageSnapshot: what a query must not read must not be copied either. The parts are held from here, so what happens to
    /// this replica later does not matter.
    const UInt64 restorings = restorings_started;
    assertNotRestoring();
    DataPartsVector parts;
    DataPartsVector patches;
    {
        /// Together: a part and its patches are one state (SharedMergeTreePartsUpdater::switchPartitions).
        auto parts_lock = readLockParts();
        parts = getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Regular}, parts_lock);
        patches = getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Patch}, parts_lock);
    }
    if (restorings != restorings_started)
        throw Exception(ErrorCodes::ABORTED,
            "The replica of table {} was restored after a long absence during {}. You can retry this error", getStorageID().getNameForLogs(), what);
    std::erase_if(parts, [&](const auto & part) { return !matcher(part->info.getPartitionId()); });

    /// The copy gets new block numbers when it is attached or restored, so a patch, which names the parts and the rows it changes by the
    /// old ones, cannot go with it. Without the patch the copy would silently have the rows from before an UPDATE (or DELETE).
    std::unordered_map<String, DataPartsVector> patches_by_partition;
    for (const auto & patch : patches)
        patches_by_partition[patch->info.getOriginalPartitionId()].push_back(patch);
    for (const auto & part : parts)
    {
        const auto in_partition = patches_by_partition.find(part->info.getPartitionId());
        if (in_partition == patches_by_partition.end())
            continue;
        for (const auto & patch : in_partition->second)
            if (!getPatchesForPart(part->info, patch).empty())
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "Cannot execute {}: patch part {} of a lightweight update is not applied to part {} of table {} yet, and the copy would not "
                    "have this update. Run ALTER TABLE ... APPLY PATCHES first",
                    what, patch->name, part->name, getStorageID().getNameForLogs());
    }
    return parts;
}

MergeTreeData::DataPartsVector StorageSharedMergeTree::getDataPartsToFreeze(const MatcherFn & matcher, ContextPtr /*local_context*/) const
{
    return getPartsForCopy(matcher, "FREEZE");
}

std::optional<std::pair<StorageSharedMergeTree::WarmUnmergedSourceInfo, StorageSharedMergeTree::LocalPartIdentity>>
StorageSharedMergeTree::findWarmUnmergedSourceInfo(const DataPartPtr & part) const
{
    std::lock_guard lock(warm_part_maps_mutex);
    auto it = warm_unmerged_sources.find(PartWeakPtr(part));
    if (it == warm_unmerged_sources.end())
        return std::nullopt;
    auto identity_it = part_local_identities.find(PartWeakPtr(part));
    if (identity_it == part_local_identities.end())
        return std::nullopt;
    return std::make_pair(it->second, identity_it->second);
}

std::optional<DataPartsVector> StorageSharedMergeTree::resolveWarmUnmergedSources(
    const DataPartPtr & merged_part,
    const WarmUnmergedSourceInfo & info,
    const LocalPartIdentity & merged_identity) const
{
    if (merged_part->info.isPatch() || info.source_names.empty()
        || info.source_names.size() != info.source_generations.size()
        || info.source_names.size() != info.source_record_czxids.size()
        || info.source_instance_czxid == 0
        || merged_identity.partition_instance_czxid != info.source_instance_czxid
        || merged_identity.generation.empty() || merged_identity.generation != info.result_generation)
        return std::nullopt;

    DataPartsVector sources;
    sources.reserve(info.source_names.size());
    {
        auto parts_lock = readLockParts();
        for (const auto & name : info.source_names)
        {
            if (name.empty())
                return std::nullopt;
            auto source = getPartIfExistsUnlocked(name, {DataPartState::Outdated}, parts_lock);
            if (!source || source->info.isPatch() || source->isProjectionPart())
                return std::nullopt;
            sources.push_back(std::move(source));
        }
    }

    {
        std::lock_guard lock(warm_part_maps_mutex);
        for (size_t i = 0; i < sources.size(); ++i)
        {
            const auto & source = sources[i];
            if (source->hasLightweightDelete() || source->getMetadataVersion() != merged_part->getMetadataVersion()
                || source->info.mutation != merged_part->info.mutation
                || source->info.getPartitionId() != merged_part->info.getPartitionId())
                return std::nullopt;
            auto it = part_local_identities.find(PartWeakPtr(source));
            if (it == part_local_identities.end())
                return std::nullopt;
            const auto & identity = it->second;
            if (identity.generation.empty() || identity.generation != info.source_generations[i]
                || identity.partition_instance_czxid != info.source_instance_czxid)
                return std::nullopt;
            const Int64 expected_record_czxid = info.source_record_czxids[i];
            if (expected_record_czxid <= 0 || (identity.record_czxid != 0 && identity.record_czxid != expected_record_czxid))
                return std::nullopt;
        }
    }

    std::vector<MergeTreePartInfo> source_infos;
    source_infos.reserve(sources.size());
    for (const auto & source : sources)
        source_infos.push_back(source->info);
    if (!mergeSourcesCoverMergedPart(merged_part->info, std::move(source_infos)))
        return std::nullopt;

    /// A cold source that is a merge result itself is replaced by its own sources (its level is smaller, so this ends). Every step
    /// proves that the sources read the same as the result, so the whole chain does. The sources are here only for `old_parts_lifetime`
    /// after the merge: with a longer `prefer_warmed_unmerged_parts_seconds` the merged part is read once they are gone.
    DataPartsVector warm_sources;
    warm_sources.reserve(sources.size());
    for (auto & source : sources)
    {
        if (source->is_prewarmed.load(std::memory_order_relaxed))
        {
            warm_sources.push_back(std::move(source));
            continue;
        }
        const auto source_info = findWarmUnmergedSourceInfo(source);
        if (!source_info)
            return std::nullopt;
        auto resolved = resolveWarmUnmergedSources(source, source_info->first, source_info->second);
        if (!resolved)
            return std::nullopt;
        warm_sources.insert(warm_sources.end(), resolved->begin(), resolved->end());
    }
    return warm_sources;
}

StorageSharedMergeTree::ColdReadSelection StorageSharedMergeTree::selectPartsForColdRead(
    const MergeTreeData::SnapshotData & snapshot_data,
    const StorageSnapshotPtr & storage_snapshot,
    Int64 ignore_cold_parts_seconds,
    Int64 prefer_warmed_unmerged_parts_seconds) const
{
    ColdReadSelection result{storage_snapshot, snapshot_data.parts, snapshot_data.mutations_snapshot};
    if (!result.parts || result.parts->empty() || !result.mutations_snapshot)
        return result;
    if (!isColdReadSettingEnabled(ignore_cold_parts_seconds) && !isColdReadSettingEnabled(prefer_warmed_unmerged_parts_seconds))
        return result;

    const time_t now = time(nullptr);
    enum class DecisionKind : uint8_t { Keep, Drop, Replace };
    struct Decision
    {
        DecisionKind kind = DecisionKind::Keep;
        DataPartsVector sources;
    };
    struct PreferCandidate
    {
        size_t index = 0;
        DataPartsVector sources;
    };
    std::vector<Decision> decisions(result.parts->size());
    std::vector<PreferCandidate> candidates;

    for (size_t i = 0; i < result.parts->size(); ++i)
    {
        const auto & part = (*result.parts)[i].data_part;
        if (part->info.isPatch())
            continue;
        const bool prefer_cold = isColdReadSettingEnabled(prefer_warmed_unmerged_parts_seconds)
            && isPartColdForColdRead(part->is_prewarmed.load(std::memory_order_relaxed), part->modification_time, now, prefer_warmed_unmerged_parts_seconds);
        /// A patch names the parts it was made from. One made after the merge names the merged part, and nothing would apply it to the
        /// sources: the update would disappear. So a part with patches that are not applied yet is read itself.
        if (prefer_cold && result.mutations_snapshot->getPatchesForPart(part).empty())
        {
            if (auto info = findWarmUnmergedSourceInfo(part))
            {
                if (auto sources = resolveWarmUnmergedSources(part, info->first, info->second))
                {
                    candidates.push_back(PreferCandidate{i, std::move(*sources)});
                    continue;
                }
            }
        }
        if (isColdReadSettingEnabled(ignore_cold_parts_seconds)
            && isPartColdForColdRead(part->is_prewarmed.load(std::memory_order_relaxed), part->modification_time, now, ignore_cold_parts_seconds))
            decisions[i].kind = DecisionKind::Drop;
    }

    /// The same source part must not be used for two merged parts in one read.
    std::unordered_map<const IMergeTreeDataPart *, size_t> owners;
    std::vector<bool> conflict(candidates.size(), false);
    for (size_t c = 0; c < candidates.size(); ++c)
        for (const auto & source : candidates[c].sources)
        {
            auto [it, inserted] = owners.emplace(source.get(), c);
            if (!inserted && it->second != c)
            {
                conflict[c] = true;
                conflict[it->second] = true;
            }
        }

    for (size_t c = 0; c < candidates.size(); ++c)
    {
        const size_t i = candidates[c].index;
        if (!conflict[c])
        {
            decisions[i].kind = DecisionKind::Replace;
            decisions[i].sources = std::move(candidates[c].sources);
        }
        else
        {
            const auto & part = (*result.parts)[i].data_part;
            if (isColdReadSettingEnabled(ignore_cold_parts_seconds)
                && isPartColdForColdRead(part->is_prewarmed.load(std::memory_order_relaxed), part->modification_time, now, ignore_cold_parts_seconds))
                decisions[i].kind = DecisionKind::Drop;
        }
    }

    size_t ignored_count = 0;
    size_t preferred_count = 0;
    DataPartsVector effective_parts;
    effective_parts.reserve(result.parts->size());
    for (size_t i = 0; i < result.parts->size(); ++i)
    {
        const auto & part = (*result.parts)[i].data_part;
        if (decisions[i].kind == DecisionKind::Keep)
            effective_parts.push_back(part);
        else if (decisions[i].kind == DecisionKind::Drop)
            ++ignored_count;
        else
        {
            effective_parts.insert(effective_parts.end(), decisions[i].sources.begin(), decisions[i].sources.end());
            ++preferred_count;
        }
    }
    if (ignored_count == 0 && preferred_count == 0)
        return result;

    std::sort(effective_parts.begin(), effective_parts.end(), [](const DataPartPtr & left, const DataPartPtr & right)
    {
        return left->info < right->info;
    });

    RangesInDataPartsPtr new_parts = std::make_shared<const RangesInDataParts>(effective_parts);
    const auto parts_info = effective_parts.empty() ? MergeTreeData::PartsSnapshotInfo{} : getPartsSnapshotInfo(effective_parts);
    auto rebuilt = mutations.getSnapshotForParts(result.mutations_snapshot, parts_info, effective_parts);
    if (!rebuilt)
        return result;   /// Whole fallback: original parts + original snapshot, no events.
    MergeTreeData::MutationsSnapshotPtr new_mutations = *rebuilt;

    if (preferred_count)
        ProfileEvents::increment(ProfileEvents::PreferredWarmedUnmergedParts, preferred_count);
    if (ignored_count)
        ProfileEvents::increment(ProfileEvents::IgnoredColdParts, ignored_count);

    auto new_snapshot_data = std::make_unique<MergeTreeData::SnapshotData>();
    new_snapshot_data->storage = snapshot_data.storage;
    new_snapshot_data->parts = new_parts;
    new_snapshot_data->mutations_snapshot = new_mutations;
    result.storage_snapshot = storage_snapshot->clone(std::move(new_snapshot_data));
    result.parts = new_parts;
    result.mutations_snapshot = new_mutations;
    return result;
}

void StorageSharedMergeTree::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    const size_t max_block_size,
    const size_t num_streams)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::read");
    const auto & settings = local_context->getSettingsRef();
    const Int64 ignore_cold_parts_seconds = settings[Setting::ignore_cold_parts_seconds];
    const Int64 prefer_warmed_unmerged_parts_seconds = settings[Setting::prefer_warmed_unmerged_parts_seconds];
    const bool cold_read_enabled = isColdReadSettingEnabled(ignore_cold_parts_seconds) || isColdReadSettingEnabled(prefer_warmed_unmerged_parts_seconds);

    /// G05: the cold-read settings change which parts are read. Refuse every combination whose semantics they would
    /// silently weaken, before any Keeper call or parallel-replica branch.
    if (cold_read_enabled)
    {
        auto throw_unsupported = [&](const char * what)
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Settings `ignore_cold_parts_seconds` and `prefer_warmed_unmerged_parts_seconds` are not supported with {} in {}",
                what, getName());
        };
        if (settings[Setting::select_sequential_consistency])
            throw_unsupported("select_sequential_consistency");
        if (query_info.isFinal())
            throw_unsupported("FINAL");
        if (query_info.isStream())
            throw_unsupported("STREAM");
        if (local_context->canUseParallelReplicasOnInitiator()
            || local_context->canUseParallelReplicasCustomKey()
            || local_context->canUseParallelReplicasOnFollower()
            || local_context->canUseOffsetParallelReplicas()
            || local_context->isSamplingKeyParallelReplicasFollower()
            || settings[Setting::automatic_parallel_replicas_mode] != 0)
            throw_unsupported("parallel replicas");
        if (local_context->getCanUseQueryResultCache())
            throw_unsupported("the query result cache of an outer query");
    }

    /// Reading does not depend on the session: a readonly replica reads its local parts (design 5.11, 15.2); a replica that
    /// never loaded them is refused earlier (getStorageSnapshot).
    if (settings[Setting::select_sequential_consistency])
    {
        /// Design 5.13: bring the local view up to the shared water mark, then read locally with enable_parallel_reading = false
        /// (as StorageReplicatedMergeTree:6269-6273, 6340: the sequential read must not be split over the parallel replicas). The
        /// query snapshot is taken after the sync (the Planner already took one, so it is discarded and re-taken).
        ///
        /// The snapshot is the boundary of the read: it has everything that was committed before the query, and every part in it is
        /// committed in Keeper (there is no quorum to wait for). No block-number boundary as in RMT (getMaxAddedBlocks): the maximum
        /// block of a partition is of another moment than the snapshot, and a merge in between can put rows from below and from above it
        /// into one part. Such a part would be left out as a whole, with rows that were committed before the query.
        syncForSequentialConsistency(local_context);
        discardSharedStorageSnapshot(local_context);
        /// Keep the structure the Planner already resolved: a structure ALTER applied in the middle of a read would make the
        /// produced block columns/types disagree with the Planner's header (agy L1). The parts of the snapshot are re-taken, the
        /// metadata stays the Planner's.
        auto snapshot = getStorageSnapshot(storage_snapshot->metadata, local_context);
        auto plan = MergeTreeDataSelectExecutor(*this).read(
            column_names,
            snapshot,
            query_info,
            local_context,
            max_block_size,
            num_streams,
            /// Of a lightweight UPDATE: it holds its block number, so no merge spans the boundary.
            local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
            /*enable_parallel_reading=*/ false);

        if (plan)
            query_plan = std::move(*plan);
        return;
    }

    /// As StorageReplicatedMergeTree::read (design 5.15).
    if (local_context->canUseParallelReplicasOnInitiator() && !settings[Setting::allow_experimental_analyzer])
    {
        ClusterProxy::executeQueryWithParallelReplicas(
            query_plan, getStorageID(), processed_stage, query_info.query, local_context, query_info.storage_limits);
        return;
    }

    if (local_context->canUseParallelReplicasCustomKey() && !settings[Setting::allow_experimental_analyzer]
        && local_context->getClientInfo().distributed_depth == 0)
    {
        auto cluster = local_context->getClusterForParallelReplicas();
        if (local_context->canUseParallelReplicasCustomKeyForCluster(*cluster))
        {
            auto modified_query_info = query_info;
            modified_query_info.cluster = std::move(cluster);
            auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
            ClusterProxy::executeQueryWithParallelReplicasCustomKey(
                query_plan,
                getStorageID(),
                std::move(modified_query_info),
                metadata_snapshot->getColumns(),
                storage_snapshot,
                processed_stage,
                query_info.query,
                local_context);
            return;
        }
        LOG_WARNING(
            log,
            "Parallel replicas with custom key will not be used because cluster defined by 'cluster_for_parallel_replicas' ('{}') has "
            "multiple shards",
            cluster->getName());
    }

    const bool enable_parallel_reading = local_context->canUseParallelReplicasOnFollower();

    if (cold_read_enabled)
    {
        const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);
        if (snapshot_data.parts && !snapshot_data.parts->empty())
        {
            auto selected = selectPartsForColdRead(
                snapshot_data, storage_snapshot, ignore_cold_parts_seconds, prefer_warmed_unmerged_parts_seconds);
            auto step = MergeTreeDataSelectExecutor(*this).readFromParts(
                selected.parts,
                selected.mutations_snapshot,
                column_names,
                selected.storage_snapshot,
                query_info,
                local_context,
                max_block_size,
                num_streams,
                local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
                /*merge_tree_select_result_ptr=*/ nullptr,
                enable_parallel_reading);
            QueryPlan plan;
            if (step)
                plan.addStep(std::move(step));
            query_plan = std::move(plan);
            return;
        }
    }

    auto plan = MergeTreeDataSelectExecutor(*this).read(
        column_names,
        storage_snapshot,
        query_info,
        local_context,
        max_block_size,
        num_streams,
        local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
        enable_parallel_reading);

    if (plan)
        query_plan = std::move(*plan);
}

bool StorageSharedMergeTree::supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    /// The cold-read settings filter the parts of the read: a count must go through the same read path.
    const auto & settings = query_context->getSettingsRef();
    if (isColdReadSettingEnabled(settings[Setting::ignore_cold_parts_seconds])
        || isColdReadSettingEnabled(settings[Setting::prefer_warmed_unmerged_parts_seconds]))
        return false;
    return MergeTreeData::supportsTrivialCountOptimization(storage_snapshot, query_context);
}

Int32 StorageSharedMergeTree::getMinMetadataVersionOfLocalParts() const
{
    Int32 version = std::numeric_limits<Int32>::max();
    for (const auto & part : getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Regular, DataPartKind::Patch}))
        version = std::min(version, part->getMetadataVersion());
    return version;
}

bool StorageSharedMergeTree::isReadonlyBySetting() const
{
    return isSnapshotMount() || (*getSettings())[MergeTreeSetting::table_readonly];
}

String StorageSharedMergeTree::getSchemaCacheNamespace() const
{
    /// The source table reads the same files, and its definition may be different.
    if (isSnapshotMount())
        return "mount:" + toString(getStorageID().uuid) + ":";
    return {};
}

void StorageSharedMergeTree::assertCanBeSourceOfPartitionCommands(const MergeTreeData & target) const
{
    /// SharedMergeTree links the files on the shared disk (replacePartitionFrom); the other engines would work with local copies of the
    /// parts, without the check of the pin.
    /// NOLINT(storage-cast): a reference to the table that executes the command, not a proxy.
    if (isSnapshotMount() && !dynamic_cast<const StorageSharedMergeTree *>(&target))
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table {} mounts the parts of a lightweight snapshot, they can only be attached to a SharedMergeTree table on the same shared disk",
            getStorageID().getNameForLogs());
}

void StorageSharedMergeTree::assertNotReadonly() const
{
    if (is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode: replica_path={}", replica_path);
    if (isSnapshotMount())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table is in readonly mode: it mounts the parts of a lightweight snapshot");
    if (isReadonlyBySetting())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode");
}

SinkToStoragePtr StorageSharedMergeTree::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool async_insert)
{
    if (local_context->getCurrentTransaction())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} (table {}) does not support transactions", getName(), getStorageID().getNameForLogs());

    /// A readonly replica refuses writes (design 5.11) before it uploads anything: without a session the parts could not be
    /// committed, and the disk would wait for Keeper while writing the files.
    assertNotReadonly();

    return std::make_shared<SharedMergeTreeSink>(
        async_insert, *this, metadata_snapshot, local_context->getSettingsRef()[Setting::max_partitions_per_insert_block], local_context);
}

void StorageSharedMergeTree::checkTableCanBeDropped(ContextPtr query_context) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::checkTableCanBeDropped");
    MergeTreeData::checkTableCanBeDropped(query_context);

    /// The early snapshot-lock gate (design 4.7, agy P0.3): refuse the DROP (and TRUNCATE, which also removes the parts the
    /// snapshots reference) while this table has live snapshot locks. Read without the commit mutex; the atomic gate in
    /// `drop()` re-checks under the mutex, so a snapshot appearing after this check is still caught there.
    ///
    /// Fail-closed like `drop()`: if Keeper is not reachable the table must not be detached on the assumption that there are
    /// no locks. TRUNCATE has no second mutex gate, but it is still safe: TRUNCATE publishes a drop range and bumps
    /// `alter_partition_version`, which any in-flight snapshot's revalidation rejects (so it rolls back and never commits);
    /// a snapshot that is already committed keeps the parts' snapshot locks, which is exactly what this check refuses and
    /// what stops the PartsKiller/cleaner from deleting the referenced objects.
    auto zookeeper = getZooKeeperIfTableShutDown();
    if (!zookeeper || zookeeper->expired())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Can't check SharedMergeTree table snapshot locks without Keeper");

    const String locks_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + toString(getStorageID().uuid);
    Strings locks;
    const auto code = zookeeper->tryGetChildren(locks_root, locks);
    if (code == Coordination::Error::ZOK && !locks.empty())
        throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED,
            "Table {} has live snapshot locks; unlock the snapshots before DROP", getStorageID().getNameForLogs());
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(code, locks_root);
}

void StorageSharedMergeTree::drop()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::drop");
    /// The replicas are not equal there: the catalog decides when the table is removed, and by whom.
    if (catalog_table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} belongs to the Shared Catalog, only the catalog can drop it",
            getStorageID().getNameForLogs());
    /// Known to have nothing in Keeper (the replica is not there): nothing to remove. Unknown (Keeper was not reachable so
    /// far) is not "nothing": the replica may be there. Also the case after a DROP that stopped behind the removal of the replica: what
    /// is left of the table is removed by the next CREATE at its path (prepareTablePath), not by a repeated DROP.
    if (has_metadata_in_zookeeper.has_value() && !*has_metadata_in_zookeeper)
        return;

    auto zookeeper = getZooKeeperIfTableShutDown();
    if (!zookeeper || zookeeper->expired())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Can't drop SharedMergeTree table without Keeper");

    /// The directory this table works with. A table that never connected since ATTACH only checks that the replica is
    /// this table's and reads `path_on_disk` (no directories are created, the structure is not compared: a readonly table
    /// must be droppable).
    String expected_path_on_disk;
    {
        std::lock_guard lock(shared_directory_mutex);
        if (shared_directory_initialized)
            expected_path_on_disk = relative_data_path;
    }
    if (expected_path_on_disk.empty())
    {
        String creator_info;
        if (!zookeeper->tryGet(fs::path(replica_path) / "creator_info", creator_info)
            || !isCreatorOfReplica(zookeeper, creator_info))
        {
            LOG_INFO(log, "No replica of this table at {}, nothing to remove in Keeper", replica_path);
            return;
        }
        expected_path_on_disk = readPathOnDisk(zookeeper);
    }

    /// The parts belong to all replicas; only the last one removes them, under the removal lock (dropReplica). The local
    /// objects of the parts do not touch the shared disk when they are destroyed.
    auto drop_mutex = lockSnapshotsForDrop(zookeeper);
    dropReplica(zookeeper, *drop_mutex, expected_path_on_disk);
}

std::unique_ptr<SnapshotCommitMutexGuard> StorageSharedMergeTree::lockSnapshotsForDrop(const zkutil::ZooKeeperPtr & zookeeper) const
{
    /// The DROP gate of design 4.7: acquire the commit mutex shared with the snapshot commit, then refuse the DROP when this
    /// table still has live snapshot locks (also in-progress ones: they are written under `{table_uuid}` before the commit).
    /// The mutex is held until `dropped` is created (dropTableWithoutReplicas checks it in the same multi), so a snapshot that starts
    /// meanwhile cannot pass its revalidation and commit between the lock check and the removal.
    /// The wait is cancellable only by the query itself (a cancelled DROP) and by the Keeper session: the table's own
    /// `shutdown_called`/`shutdown_prepared_called` flags are NOT a cancellation signal here — InterpreterDropQuery runs
    /// `flushAndShutdown` before `drop()`, so they are already set for every normal DROP.
    auto drop_mutex = SnapshotCommitMutexGuard::acquire(zookeeper, SnapshotCommitMutexGuard::MAX_WAIT_MS_OF_DROP, [this]()
    {
        if (const auto process_list_element = getContext()->getProcessListElementSafe())
            return !process_list_element->checkTimeLimitSoft();
        return DatabaseCatalog::instance().isShuttingDown();
    });
    const String locks_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + toString(getStorageID().uuid);
    Strings locks;
    const auto locks_code = zookeeper->tryGetChildren(locks_root, locks);
    if (locks_code == Coordination::Error::ZOK && !locks.empty())
        throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED,
            "Table {} has live snapshot locks; unlock the snapshots before DROP", getStorageID().getNameForLogs());
    if (locks_code != Coordination::Error::ZOK && locks_code != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(locks_code, locks_root);
    return drop_mutex;
}

MutationCounters StorageSharedMergeTree::getMutationCounters() const
{
    /// The oldest structure version of the active parts (regular and patch) of this replica, under the parts lock; the lock is
    /// released before the mutations are read (no parts lock inside the lock of the mutations).
    Int32 min_local_part_metadata_version = std::numeric_limits<Int32>::max();
    {
        auto parts_lock = readLockParts();
        for (const auto & part : getDataPartsStateRange(DataPartState::Active))
            min_local_part_metadata_version = std::min(min_local_part_metadata_version, part->getMetadataVersion());
    }
    return mutations.getCounters(min_local_part_metadata_version);
}

void StorageSharedMergeTree::checkTableCanBeRenamed(const StorageID & new_name) const
{
    /// As StorageReplicatedMergeTree::checkTableCanBeRenamed.
    if (zookeeper_info.renaming_restrictions == RenamingRestrictions::ALLOW_ANY)
        return;

    if (zookeeper_info.renaming_restrictions == RenamingRestrictions::DO_NOT_ALLOW)
    {
        auto old_name = getStorageID();
        bool is_server_startup = Context::getGlobalContextInstance()->getApplicationType() == Context::ApplicationType::SERVER
            && !Context::getGlobalContextInstance()->isServerCompletelyStarted();
        bool move_to_atomic = old_name.uuid == UUIDHelpers::Nil && new_name.uuid != UUIDHelpers::Nil;

        bool likely_converting_ordinary_to_atomic = is_server_startup && move_to_atomic;
        if (likely_converting_ordinary_to_atomic)
        {
            LOG_INFO(log, "Table {} should not be renamed, because zookeeper_path contains implicit 'database' or 'table' macro. "
                          "We cannot rename path in ZooKeeper, so path may become inconsistent with table name. "
                          "However, we allow renaming while converting Ordinary database to Atomic, because all tables will be renamed back",
                          old_name.getNameForLogs());
            return;
        }

        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot rename Replicated table, because zookeeper_path contains implicit 'database' "
                        "or 'table' macro. We cannot rename path "
                        "in ZooKeeper, so path may become inconsistent with table name. "
                        "If you really want to rename table, you should edit metadata file first and restart server or reattach the table.");
    }

    chassert(zookeeper_info.renaming_restrictions == RenamingRestrictions::ALLOW_PRESERVING_UUID);
    if (!new_name.hasUUID() && getStorageID().hasUUID())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot move Replicated table to Ordinary database, because zookeeper_path contains implicit "
                        "'uuid' macro. If you really want to rename table, you should edit metadata file first "
                        "and restart server or reattach the table.");
}

void StorageSharedMergeTree::rename(const String & /*new_path_to_table_data*/, const StorageID & new_table_id)
{
    checkTableCanBeRenamed(new_table_id);
    /// The data stays in `path_on_disk`: it does not follow the local path of the table.
    renameInMemory(new_table_id);
}

void StorageSharedMergeTree::getStatus(ReplicatedStatus & res, bool with_zk_fields)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::getStatus");
    auto zookeeper = tryGetZooKeeper();

    res.is_leader = false;
    res.can_become_leader = false;
    res.is_readonly = is_readonly;
    res.is_session_expired = !zookeeper || zookeeper->expired();
    res.zookeeper_info = zookeeper_info;
    res.replica_path = replica_path;
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    res.columns_version = metadata_snapshot->getMetadataVersion();
    res.total_replicas = 0;
    res.active_replicas = 0;
    res.readonly_start_time = readonly_start_time.load(std::memory_order_relaxed);
    {
        /// The merges of this replica: claimed and not started, and running (there is no replication queue).
        std::lock_guard lock(claimed_merges_mutex);
        res.queue.merges_in_queue = static_cast<UInt32>(claimed_merges.size() + running_merges);
        res.queue.queue_size = res.queue.merges_in_queue;
    }
    /// The operations in progress in the virtual parts (design 7.2: `future_parts` = the intentions).
    res.queue.future_parts = 0;
    for (const auto & [_, partition] : parts_updater.getVirtualParts())
        for (const auto & [name, _] : partition.records)
            res.queue.future_parts += MergeMutateIntention::isIntention(name);

    if (!with_zk_fields || res.is_session_expired)
        return;

    FailPointInjection::pauseFailPoint(FailPoints::smt_get_status_pause_before_keeper_read);
    try
    {
        auto replicas = replica_set.get(zookeeper);
        res.total_replicas = static_cast<UInt32>(replicas->replicas.size());
        for (const auto & replica : replicas->replicas)
        {
            res.active_replicas += static_cast<UInt8>(replica.active);
            res.replica_is_active.emplace(replica.name, replica.active);
        }
    }
    catch (const Coordination::Exception &)
    {
        res.zookeeper_exception = getCurrentExceptionMessage(false);
    }
}

void StorageSharedMergeTree::createPartitionIfNotExists(const String & partition_id, const ZooKeeperWithFaultInjectionPtr & zookeeper) const
{
    const fs::path table_path = zookeeper_path;
    const String partition_path = table_path / "block_numbers" / partition_id;

    if (!zookeeper->exists(partition_path))
    {
        /// As StorageReplicatedMergeTree::allocateBlockNumber (R:7697-7710): the version of `block_numbers` is the version of
        /// the set of partitions. The partition of the shared set of parts is created with it (design 5.1, 5.2).
        Coordination::Requests ops;
        ops.push_back(zkutil::makeCheckRequest(fs::path(replica_path) / "host", -1));
        ops.push_back(zkutil::makeCreateRequest(partition_path, "", zkutil::CreateMode::Persistent));
        ops.push_back(zkutil::makeSetRequest(table_path / "block_numbers", "", -1));
        ops.push_back(zkutil::makeCreateRequest(table_path / "parts" / partition_id, "", zkutil::CreateMode::Persistent));
        ops.push_back(zkutil::makeSetRequest(table_path / "parts", "", -1));

        Coordination::Responses responses;
        Coordination::Error code = tryFencedMulti(zookeeper, getWriteBarrier(), ops, responses);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }
    else if (!zookeeper->exists(table_path / "parts" / partition_id))
    {
        /// The partition of the shared set was removed while its block numbers stayed: a new instance of it.
        Coordination::Requests ops;
        ops.push_back(zkutil::makeCreateRequest(table_path / "parts" / partition_id, "", zkutil::CreateMode::Persistent));
        ops.push_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
        Coordination::Responses responses;
        Coordination::Error code = tryFencedMulti(zookeeper, getWriteBarrier(), ops, responses);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }
}

EphemeralLockInZooKeeper StorageSharedMergeTree::allocateBlockNumber(
    const String & partition_id,
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const std::vector<String> & deduplication_paths,
    const String & lock_data) const
{
    createPartitionIfNotExists(partition_id, zookeeper);
    const String partition_path = fs::path(zookeeper_path) / "block_numbers" / partition_id;
    return createEphemeralLockInZooKeeper(fs::path(partition_path) / "block-", /*temp_path=*/ "", zookeeper, deduplication_paths, lock_data);
}

EphemeralLockInZooKeeper StorageSharedMergeTree::allocatePatchBlockNumber(
    const String & patch_partition_id,
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const std::vector<String> & deduplication_paths,
    const String & lock_data) const
{
    const fs::path table_path = zookeeper_path;
    const String partition_path = table_path / "block_numbers" / patch_partition_id;

    if (!zookeeper->exists(partition_path))
    {
        /// Only the block numbers parent: the parts/patch-… directory is created by the publish multi (agy M3.3).
        Coordination::Requests ops;
        ops.push_back(zkutil::makeCheckRequest(fs::path(replica_path) / "host", -1));
        ops.push_back(zkutil::makeCreateRequest(partition_path, "", zkutil::CreateMode::Persistent));
        ops.push_back(zkutil::makeSetRequest(table_path / "block_numbers", "", -1));

        Coordination::Responses responses;
        Coordination::Error code = tryFencedMulti(zookeeper, getWriteBarrier(), ops, responses);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }

    return createEphemeralLockInZooKeeper(fs::path(partition_path) / "block-", /*temp_path=*/ "", zookeeper, deduplication_paths, lock_data);
}

namespace
{

String joinCommaSeparated(const Strings & values)
{
    String result;
    for (size_t i = 0; i < values.size(); ++i)
    {
        if (i)
            result.push_back(',');
        result += values[i];
    }
    return result;
}

Strings splitCommaSeparated(const String & value)
{
    Strings result;
    if (value.empty())
        return result;
    size_t begin = 0;
    while (true)
    {
        size_t end = value.find(',', begin);
        if (end == String::npos)
        {
            result.push_back(value.substr(begin));
            break;
        }
        result.push_back(value.substr(begin, end - begin));
        begin = end + 1;
    }
    return result;
}

}

String StorageSharedMergeTree::PartRecord::toString(bool with_extra_data) const
{
    /// Required columns: `metadata_version` (structure conversions, design 5.7), the source lock and the merge commit
    /// identity are always written. The G05 identity/source columns are written only with extra data.
    WriteBufferFromOwnString out;
    out << PART_RECORD_FORMAT << "metadata_version: " << metadata_version << "\n";
    if (!locked_by.empty())
        out << "locked_by: " << locked_by << "\n";
    if (!merged_by.empty())
        out << "merged_by: " << merged_by << "\n";
    if (!attempt.empty())
        out << "attempt: " << attempt << "\n";
    if (with_extra_data)
    {
        if (!merged_on.empty())
            out << "merged_on: " << escapeForFileName(merged_on) << "\n";
        if (!generation.empty())
            out << "generation: " << generation << "\n";
        if (!merge_sources.empty())
        {
            out << "merge_sources: " << joinCommaSeparated(merge_sources) << "\n";
            out << "merge_source_generations: " << joinCommaSeparated(merge_source_generations) << "\n";
            out << "merge_source_record_czxids: " << joinCommaSeparated(merge_source_record_czxids) << "\n";
            out << "merge_sources_instance: " << merge_sources_instance << "\n";
        }
    }
    return out.str();
}

bool StorageSharedMergeTree::writesKeeperPartsExtraData() const
{
    return (*getSettings())[MergeTreeSetting::shared_merge_tree_enable_keeper_parts_extra_data];
}

String StorageSharedMergeTree::makePartGeneration() const
{
    return writesKeeperPartsExtraData() ? toString(UUIDHelpers::generateV4()) : String{};
}

String StorageSharedMergeTree::committingBlockLockData(CommittingBlock::Op op) const
{
    return op == CommittingBlock::Op::Update || writesKeeperPartsExtraData() ? serializeCommittingBlockOpToString(op) : String{};
}

bool StorageSharedMergeTree::partObjectMatchesRecord(
    const DataPartPtr & part, const String & partition_id, const String & part_name,
    int64_t record_czxid, const PartRecord & record) const
{
    if (!part || part->name != part_name || part->getMetadataVersion() != record.metadata_version)
        return false;
    LocalPartIdentity identity;
    {
        std::lock_guard lock(warm_part_maps_mutex);
        auto it = part_local_identities.find(PartWeakPtr(part));
        if (it == part_local_identities.end())
            return false;
        identity = it->second;
    }
    if (identity.record_czxid != 0)
        return identity.record_czxid == record_czxid
            && (record.generation.empty() || identity.generation.empty() || identity.generation == record.generation);
    /// Locally written / merged object: the locally committed record has record_czxid == 0 (the czxid was not known there).
    /// Bind it through the generation of the record and the current instance of the partition. Without extra data both generations are
    /// empty, and the instance alone is the proof: the block numbers of an instance are never given out again, so a name is of one part
    /// in it (makePlan relies on the same). The record is of this instance too: one of an older instance was created before its node.
    if (identity.partition_instance_czxid == 0 || identity.generation != record.generation)
        return false;
    auto stat = parts_updater.getPartitionStat(partition_id);
    return stat && identity.partition_instance_czxid == stat->czxid && record_czxid >= stat->czxid;
}

StorageSharedMergeTree::PartRecord StorageSharedMergeTree::PartRecord::parse(const String & value)
{
    PartRecord record;
    ReadBufferFromString in(value);
    assertString(PART_RECORD_FORMAT, in);
    assertString("metadata_version: ", in);
    readIntText(record.metadata_version, in);
    assertChar('\n', in);
    while (!in.eof())
    {
        String key;
        String field;
        readStringUntilWhitespace(key, in);
        assertChar(' ', in);
        readString(field, in);
        assertChar('\n', in);
        if (key == "locked_by:")
            record.locked_by = field;
        else if (key == "merged_by:")
            record.merged_by = field;
        else if (key == "attempt:")
            record.attempt = field;
        else if (key == "merged_on:")
            record.merged_on = unescapeForFileName(field);
        else if (key == "generation:")
            record.generation = field;
        else if (key == "merge_sources:")
            record.merge_sources = splitCommaSeparated(field);
        else if (key == "merge_source_generations:")
            record.merge_source_generations = splitCommaSeparated(field);
        else if (key == "merge_source_record_czxids:")
            record.merge_source_record_czxids = splitCommaSeparated(field);
        else if (key == "merge_sources_instance:")
            record.merge_sources_instance = DB::parse<Int64>(field);
    }
    return record;
}

namespace
{
MetadataStorageFromKeeper * getKeeperMetadataForHints(const StorageSharedMergeTree & storage)
{
    return getKeeperMetadataStorage(storage.getSharedDisk());
}

bool localPartRecordMatches(
    const StorageSharedMergeTree & storage, const String & partition_id, const String & part_name,
    int64_t record_czxid, Int32 metadata_version)
{
    auto partition = storage.parts_updater.getVirtualPartition(partition_id);
    if (!partition)
        return false;
    auto it = partition->records.find(part_name);
    if (it == partition->records.end() || it->second.stat.czxid != record_czxid)
        return false;
    try
    {
        return StorageSharedMergeTree::PartRecord::parse(it->second.value).metadata_version == metadata_version;
    }
    catch (...)
    {
        return false;
    }
}

/// The active peers in the rendezvous order of the part: the requests about different parts begin with different peers, and all who load
/// one part begin with the same one. `preferred` (may be empty) goes first.
std::vector<const SharedMergeTreeReplicaSet::Replica *> orderPeerCandidates(
    const StorageSharedMergeTree & storage,
    const SharedMergeTreeReplicaSet::Snapshot & snapshot,
    const String & part_name,
    const String & preferred)
{
    std::vector<const SharedMergeTreeReplicaSet::Replica *> peers;
    Strings names;
    for (const auto & replica : snapshot.replicas)
    {
        if (!replica.active || !replica.has_host || replica.name == storage.getReplicaName())
            continue;
        peers.push_back(&replica);
        names.push_back(replica.name);
    }
    std::vector<const SharedMergeTreeReplicaSet::Replica *> result(peers.size());
    for (const auto * peer : peers)
        result[*SharedMergeTreeReplicaSet::getRendezvousRank(part_name, names, peer->name)] = peer;
    std::ranges::stable_partition(result, [&](const auto * peer) { return peer->name == preferred; });
    return result;
}
}

bool StorageSharedMergeTree::tryLoadMetadataCacheHint(
    const String & partition_id, const String & part_name, const String & record_value, int64_t record_czxid)
{
    const auto settings = getSettings();
    if (!(*settings)[MergeTreeSetting::shared_merge_tree_use_metadata_hints_cache])
        return false;
    auto * metadata_storage = getKeeperMetadataForHints(*this);
    if (!metadata_storage)
        return false;
    Int32 metadata_version = 0;
    try
    {
        metadata_version = PartRecord::parse(record_value).metadata_version;
    }
    catch (...)
    {
        return false;
    }
    auto zookeeper = getZooKeeper();
    auto snapshot = replica_set.get(zookeeper);
    auto candidates = orderPeerCandidates(*this, *snapshot, part_name, /*preferred=*/ {});
    if (candidates.empty())
    {
        snapshot = replica_set.get(zookeeper, /*fresh=*/ true);
        candidates = orderPeerCandidates(*this, *snapshot, part_name, /*preferred=*/ {});
    }
    const String part_path = fs::path(getPartsRootOnDisk()) / part_name;
    for (const auto * replica : candidates)
    {
        MetadataCacheHintRequest request{
            .requester_replica = replica_name,
            .partition_id = partition_id,
            .part_name = part_name,
            .record_czxid = record_czxid,
            .metadata_version = metadata_version,
            .expected_generation = replica->active_czxid,
        };
        try
        {
            auto serialized = SharedMergeTreeMetadataCacheHintEndpoint::ask(
                *this, fs::path(zookeeper_path) / "replicas" / replica->name, ReplicatedMergeTreeAddress(replica->host), request);
            if (!serialized)
                continue;
            /// The local record must still be the same instance before and after the hint.
            if (!localPartRecordMatches(*this, partition_id, part_name, record_czxid, metadata_version))
                return false;
            /// The multi that publishes a part creates its directory and its record: both have one czxid. So the hint is of the part of
            /// this record, not of another one that had the same name. A directory with another czxid is read from Keeper.
            if (metadata_storage->applyCacheHint(*serialized, part_path, record_czxid))
            {
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeMetadataCacheHintLoadedFromCache);
                return true;
            }
        }
        catch (...)
        {
            /// A failed hint falls back to Keeper.
        }
    }
    return false;
}

bool StorageSharedMergeTree::shouldTryFetchPartMetadataFromPeers(bool startup) const
{
    const auto settings = getSettings();
    const bool on_startup = (*settings)[MergeTreeSetting::shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup];
    const bool enabled = (*settings)[MergeTreeSetting::shared_merge_tree_try_fetch_part_in_memory_data_from_replicas];
    return startup ? on_startup : enabled;
}

bool StorageSharedMergeTree::tryFetchPartMetadataFromPeers(
    const String & partition_id, const String & part_name, const String & record_value, int64_t record_czxid,
    SharedMergeTreeFetchStrategy fetch_strategy, bool /*startup*/, PartFetchMetadataResult & result)
{
    result = {};
    if (!getKeeperMetadataForHints(*this))
        return false;
    PartRecord parsed_record;
    try
    {
        parsed_record = PartRecord::parse(record_value);
    }
    catch (...)
    {
        return false;
    }
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeDataPartsFetchAttempt);

    auto zookeeper = getZooKeeper();
    auto snapshot = replica_set.get(zookeeper);

    /// Only the names of the three strategies are official (ProfileEvents.cpp); this order is ours. The result of a merge is surely in
    /// the memory of the replica that made it, so a Coordinated fetch asks that one first. For the rest (also for Full, when many
    /// replicas may start at once) the parts are spread over the peers.
    const String preferred = fetch_strategy == SharedMergeTreeFetchStrategy::Coordinated ? parsed_record.merged_on : String{};
    auto candidates = orderPeerCandidates(*this, *snapshot, part_name, preferred);
    if (candidates.empty())
    {
        snapshot = replica_set.get(zookeeper, /*fresh=*/ true);
        candidates = orderPeerCandidates(*this, *snapshot, part_name, preferred);
    }
    if (candidates.empty())
        return false;

    for (const auto * replica : candidates)
    {
        PartFetchRequest request{
            .requester_replica = replica_name,
            .partition_id = partition_id,
            .part_name = part_name,
            .record_czxid = record_czxid,
            .metadata_version = parsed_record.metadata_version,
            .expected_generation = replica->active_czxid,
        };
        try
        {
            auto response = SharedMergeTreeDataPartsFetchEndpoint::ask(
                *this, fs::path(zookeeper_path) / "replicas" / replica->name, ReplicatedMergeTreeAddress(replica->host), request);
            if (!response.found || response.source_generation != replica->active_czxid || response.files.empty()
                || response.index_granularity.empty() || !response.primary_index_present)
                continue;
            /// G13 (agy #2): the storage type of the response is a required part of the protocol; Packed must carry the
            /// in-memory archive index and Full must not carry one.
            const auto response_storage_type = static_cast<MergeTreeDataPartStorageType::Value>(response.storage_type);
            if (response_storage_type != MergeTreeDataPartStorageType::Full
                && response_storage_type != MergeTreeDataPartStorageType::Packed)
                continue;
            if (response_storage_type == MergeTreeDataPartStorageType::Packed && response.auxiliary_info.empty())
                continue;
            if (response_storage_type == MergeTreeDataPartStorageType::Full && !response.auxiliary_info.empty())
                continue;
            /// Validate the granularity before counting the response as a candidate (a bad one is retried on the next peer).
            if (!decodePartFetchIndexGranularity(response.index_granularity))
                continue;
            /// The target record must still be the same (part_name, record_czxid, metadata_version): an old fetch must not
            /// supply the in-memory metadata of a part instance that changed meanwhile.
            if (!localPartRecordMatches(*this, partition_id, part_name, record_czxid, parsed_record.metadata_version))
                return false;

            PartFetchMetadataResult candidate_result;
            candidate_result.storage_type = response.storage_type;
            candidate_result.auxiliary_info = response.auxiliary_info;
            candidate_result.index_granularity = response.index_granularity;
            candidate_result.primary_key = response.primary_key;
            candidate_result.primary_index_columns = response.primary_index_columns;
            candidate_result.primary_index = response.primary_index;

            const String part_path = (fs::path(getPartsRootOnDisk()) / part_name).string();
            bool valid = true;
            for (const auto & file : response.files)
            {
                /// The path check is kept; then the same whitelist as the sender: an old or a hostile peer must not supply
                /// anything else (a file not known here is not an in-memory metadata file).
                if (file.relative_path.empty() || file.relative_path.contains("..")
                    || file.relative_path.contains('/') || file.relative_path.contains('\\')
                    || !isPartInMemoryDataFile(file.relative_path))
                {
                    valid = false;
                    break;
                }
                const String disk_path = part_path + "/" + file.relative_path;
                if (!candidate_result.file_overrides.emplace(disk_path, file.content).second)
                {
                    valid = false;
                    break;
                }
            }
            if (!valid)
                continue;

            /// The response must carry every in-memory metadata file that the real checksums list requires (G13: a partial
            /// in-memory response falls back to the shared disk as a whole; the primary index is the structured field).
            auto checksums_it = candidate_result.file_overrides.find(part_path + "/checksums.txt");
            if (checksums_it == candidate_result.file_overrides.end())
                continue;
            MergeTreeDataPartChecksums checksums;
            try
            {
                ReadBufferFromString checksums_in(checksums_it->second);
                if (!checksums.read(checksums_in))
                    continue;
                /// A peer checksums list must be exactly one valid checksums document: trailing bytes are rejected as well.
                assertEOF(checksums_in);
            }
            catch (...)
            {
                continue;
            }
            for (const auto & [file_name, _] : checksums.files)
            {
                /// Every checksum entry is used later by the loader/checkConsistency to build a path inside the part
                /// directory: reject traversal/absolute/empty names before touching the real checksums (openai #1).
                if (file_name.empty() || file_name.contains("..") || file_name.contains('/') || file_name.contains('\\'))
                {
                    valid = false;
                    break;
                }
                if (!isPartInMemoryDataFile(file_name))
                    continue;
                if (file_name == "primary.idx" || file_name == "primary.cidx")
                    continue;
                if (!candidate_result.file_overrides.contains(part_path + "/" + file_name))
                {
                    valid = false;
                    break;
                }
            }
            if (!valid)
                continue;
            for (const char * required : {"columns.txt", "count.txt", "default_compression_codec.txt"})
            {
                if (!candidate_result.file_overrides.contains(part_path + "/" + required))
                {
                    valid = false;
                    break;
                }
            }
            if (!valid)
                continue;
            result = std::move(candidate_result);
            return true;
        }
        catch (...)
        {
            /// Any peer failure falls back to S3 / the next peer.
        }
    }
    return false;
}

void StorageSharedMergeTree::noteMergeProducedPart(const DataPartPtr & part, const PartRecord & record) noexcept
{
    try
    {
        if (!part || part->info.isPatch())
            return;
        if (record.generation.empty() || record.merge_sources.empty()
            || record.merge_source_generations.size() != record.merge_sources.size()
            || record.merge_source_record_czxids.size() != record.merge_sources.size()
            || record.merge_sources_instance == 0)
            return;

        std::vector<Int64> source_record_czxids;
        source_record_czxids.reserve(record.merge_source_record_czxids.size());
        for (const auto & value : record.merge_source_record_czxids)
        {
            Int64 czxid = 0;
            try
            {
                czxid = DB::parse<Int64>(value);
            }
            catch (...)
            {
                return;
            }
            if (czxid <= 0)
                return;
            source_record_czxids.push_back(czxid);
        }

        WarmUnmergedSourceInfo info{
            .source_names = record.merge_sources,
            .source_generations = record.merge_source_generations,
            .source_record_czxids = std::move(source_record_czxids),
            .source_instance_czxid = record.merge_sources_instance,
            .result_generation = record.generation,
        };
        std::lock_guard lock(warm_part_maps_mutex);
        warm_unmerged_sources[PartWeakPtr(part)] = std::move(info);
        if (warm_unmerged_sources.size() > 4096)
        {
            auto it = warm_unmerged_sources.begin();
            while (it != warm_unmerged_sources.end())
            {
                if (it->first.expired())
                    it = warm_unmerged_sources.erase(it);
                else
                    ++it;
            }
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }
}

void StorageSharedMergeTree::notePartIdentity(const DataPartPtr & part, const LocalPartIdentity & identity) noexcept
{
    try
    {
        if (!part || (identity.partition_instance_czxid == 0 && identity.generation.empty() && identity.record_czxid == 0))
            return;
        std::lock_guard lock(warm_part_maps_mutex);
        part_local_identities[PartWeakPtr(part)] = identity;
        if (part_local_identities.size() > 4096)
        {
            auto it = part_local_identities.begin();
            while (it != part_local_identities.end())
            {
                if (it->first.expired())
                    it = part_local_identities.erase(it);
                else
                    ++it;
            }
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }
}

void StorageSharedMergeTree::forgetWarmUnmergedSources(const DataPartPtr & part) noexcept
{
    try
    {
        std::lock_guard lock(warm_part_maps_mutex);
        warm_unmerged_sources.erase(PartWeakPtr(part));
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }
}

void StorageSharedMergeTree::forgetPartLocalIdentity(const DataPartPtr & part) noexcept
{
    try
    {
        std::lock_guard lock(warm_part_maps_mutex);
        part_local_identities.erase(PartWeakPtr(part));
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }
}

void StorageSharedMergeTree::clearWarmPartMaps() noexcept
{
    try
    {
        std::lock_guard lock(warm_part_maps_mutex);
        warm_unmerged_sources.clear();
        part_local_identities.clear();
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }
}

MergeTreeData::MutableDataPartPtr StorageSharedMergeTree::loadSharedPartObject(const String & part_name, const String & record, bool metadata_cache_updated,
    const std::map<String, String> * file_content_overrides, int64_t partition_czxid, int64_t record_czxid,
    const PartFetchMetadataResult * peer_metadata)
{
    /// Official name only; what it does here is [inferred]. Every load of a part from the shared tree comes here.
    fiu_do_on(FailPoints::smt_simulate_part_removed_during_load,
    {
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Injected: part {} was removed while it was loaded", part_name);
    });

    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    auto disk = getSharedDisk();
    const String part_path = fs::path(getPartsRootOnDisk()) / part_name;

    /// Another server wrote the part: what this server's disk cache knows about its files may be stale (design 5.4).
    if (!metadata_cache_updated)
    {
        ProfileEventTimeIncrement<Microseconds> cache_elapsed(ProfileEvents::SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds);
        disk->getMetadataStorage()->updateCache({part_path}, /*recursive=*/ true, /*enforce_fresh=*/ false, nullptr);
    }

    /// Peer-fetched small metadata/index file contents are served from a transient per-thread override while this part is
    /// loaded; the disk metadata cache keeps only the real Keeper records (step 11 review M1).
    std::optional<MetadataStorageFromKeeper::ScopedFileContentOverrides> overrides_guard;
    const auto * effective_overrides = peer_metadata ? &peer_metadata->file_overrides : file_content_overrides;
    if (effective_overrides && !effective_overrides->empty())
    {
        if (auto * metadata_storage = getKeeperMetadataStorage(disk))
            overrides_guard.emplace(*metadata_storage, *effective_overrides);
    }

    auto volume = std::make_shared<SingleDiskVolume>("volume_" + part_name, disk, 0);
    /// As getDataPartBuilder(), which only knows the own directory of the table.
    MergeTreeDataPartBuilder builder(*this, part_name, volume, getPartsRootOnDisk(), part_name, getReadSettings(), PartDirIntent::OpenExisting);
    builder.withPartInfo(part_info);
    if (peer_metadata)
    {
        /// G13 (agy #2 / openai #4): the response is accepted only as a complete, self-consistent set; a failure here is
        /// thrown before any state is installed and the caller falls back to the shared disk.
        if (peer_metadata->file_overrides.empty() || peer_metadata->index_granularity.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Incomplete peer metadata for part {}", part_name);
        if (!peer_metadata->auxiliary_info.empty())
        {
#if CLICKHOUSE_CLOUD
            builder.withPackedAuxiliaryInfo(peer_metadata->auxiliary_info);
#else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Packed part fetch is not supported without CLICKHOUSE_CLOUD");
#endif
        }
    }
    auto part = builder.withPartFormatFromDisk().build();
    if (peer_metadata)
    {
        const auto actual_storage_type = static_cast<uint8_t>(part->getDataPartStorage().getType().getValue());
        if (actual_storage_type != peer_metadata->storage_type)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Storage type of part {} does not match the peer response ({} != {})",
                part_name, actual_storage_type, peer_metadata->storage_type);

        auto granularity = decodePartFetchIndexGranularity(peer_metadata->index_granularity);
        if (!granularity)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot decode the index granularity fetched from a peer for part {}", part_name);
        /// Cross-check the granularity with count.txt before installing it (openai #2): an empty granularity makes
        /// loadRowsCount() ignore a non-zero count.txt and set rows_count to zero, so mismatches must fall back to S3.
        UInt64 count_rows = 0;
        {
            const auto count_it = effective_overrides->find(part_path + "/count.txt");
            if (count_it == effective_overrides->end())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Missing count.txt in peer metadata for part {}", part_name);
            ReadBufferFromString count_in(count_it->second);
            readIntText(count_rows, count_in);
            assertEOF(count_in);
        }
        if (!std::in_range<size_t>(count_rows)
            || granularity->getTotalRows() != static_cast<size_t>(count_rows))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Index granularity rows {} do not match count.txt {} of peer part {}",
                granularity->getTotalRows(), count_rows, part_name);
        const size_t marks_count = granularity->getMarksCount();

        /// Patch parts are not served by the peer fetch (their metadata snapshot needs source_parts.dat loaded first);
        /// reject a forged/erroneous response before getMetadataSnapshot() would touch the uninitialized patch index (agy #1).
        if (part->info.isPatch())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Patch part {} cannot be loaded from a peer response", part_name);

        const auto metadata_snapshot = part->getMetadataSnapshot();
        const auto & primary_key = metadata_snapshot->getPrimaryKey();
        const size_t key_size = primary_key.column_names.size();
        /// The values are in the serialization of the key of the peer. The peer may be before or after an ALTER of the key.
        if (peer_metadata->primary_key != describePrimaryKeyForPartFetch(primary_key))
            throw Exception(ErrorCodes::INCORRECT_DATA, "The primary key of the peer is not the one of this replica for part {}", part_name);
        /// The index of a part without marks has all the columns, empty (as loadIndex() makes it).
        const size_t columns = marks_count ? peer_metadata->primary_index_columns : key_size;
        if (columns > key_size || (key_size == 0 && !peer_metadata->primary_index.empty()))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid primary index columns in peer metadata for part {}", part_name);
        if (key_size > 0)
        {
            if (columns == 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Missing primary index columns in peer metadata for part {}", part_name);
            MutableColumns loaded_index;
            {
                MemoryTrackerBlockerInThread temporarily_disable_memory_tracker;
                ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
                loaded_index.reserve(columns);
                for (size_t j = 0; j < columns; ++j)
                    loaded_index.push_back(primary_key.data_types[j]->createColumn());
                ReadBufferFromString index_in(peer_metadata->primary_index);
                FormatSettings format_settings;
                for (size_t i = 0; i < marks_count; ++i)
                {
                    for (size_t j = 0; j < columns; ++j)
                        primary_key.data_types[j]->getDefaultSerialization()->deserializeBinary(*loaded_index[j], index_in, format_settings);
                }
                if (!index_in.eof())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected trailing bytes in the primary index of peer part {}", part_name);
                for (auto & column : loaded_index)
                {
                    if (column->size() != marks_count)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Wrong row count in the primary index of peer part {}", part_name);
                    column->shrinkToFit();
                    column->protect();
                }
                /// The peer cut the suffix columns by its own settings, which can differ from the ones here (a replica group can have its
                /// own). Enough only if this replica would cut there too, by the condition of IMergeTreeDataPart::optimizeIndexColumns.
                if (columns < key_size)
                {
                    const double ratio = static_cast<double>(
                        (*getSettings())[MergeTreeSetting::primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns]);
                    const auto & last = *loaded_index.back();
                    size_t changes = 0;
                    for (size_t i = 1; i < marks_count; ++i)
                        if (0 != last.compareAt(i, i - 1, last, 0))
                            ++changes;
                    if (!(ratio > 0 && ratio < 1 && static_cast<double>(changes) / static_cast<double>(marks_count) >= ratio))
                        throw Exception(ErrorCodes::INCORRECT_DATA,
                            "The peer keeps only {} of {} columns of the primary index of part {}, this replica needs more", columns, key_size, part_name);
                }
                part->setPreloadedIndex(Columns(std::make_move_iterator(loaded_index.begin()), std::make_move_iterator(loaded_index.end())));
            }
        }
        part->setPreloadedIndexGranularity(std::move(granularity));
    }
    {
        ProfileEventTimeIncrement<Microseconds> load_elapsed(ProfileEvents::SharedMergeTreeLoadChecksumAndIndexesMicroseconds);
        part->loadColumnsChecksumsIndexes(require_part_metadata, /*check_consistency=*/ true);
    }
    /// The metadata version of the part is an attribute in Keeper, not a file (storesMetadataVersionInPartAttributes).
    const auto parsed_record = PartRecord::parse(record);
    part->setColumns(part->getColumns(), part->getSerializationInfos(), parsed_record.metadata_version);
    part->modification_time = disk->getLastModified(part_path).epochTime();
    part->version->loadAndUpdateMetadata();
    /// As a part written here (MergedBlockOutputStream): with the primary index cache the index lives there, within its budget, and not
    /// in the part. Without the cache it stays in the part whatever `primary_key_lazy_load` is: to have it without reading it is what
    /// `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas` is for ("part in memory data (like primary key)").
    if (peer_metadata)
        if (auto index_cache = getPrimaryIndexCache())
            part->moveIndexToCache(*index_cache);
    notePartIdentity(part, LocalPartIdentity{
        .partition_instance_czxid = partition_czxid,
        .generation = parsed_record.generation,
        .record_czxid = record_czxid,
    });
    noteMergeProducedPart(part, parsed_record);
    return part;
}

void StorageSharedMergeTree::forgetPartUnlocked(const DataPartPtr & part, DataPartsLock & parts_lock)
{
    /// An outdated part leaves the memory at once, to make room for another part of the same name. The function is made for the
    /// PreActive parts of a rollback, hence the state. The shared files are not touched.
    /// G09: a part that leaves the active set here is no longer a valid postpone record (best-effort hygiene).
    forgetLocallyMergedPart(part->info.getPartitionId(), part->name);
    forgetWarmUnmergedSources(part);
    forgetPartLocalIdentity(part);
    modifyPartState(part, DataPartState::PreActive, parts_lock);
    removePartsFromWorkingSetImmediatelyAndSetTemporaryState({part}, parts_lock);
}

void StorageSharedMergeTree::switchSharedParts(
    MutableDataPartsVector & to_add, const DataPartsVector & to_remove, const DataPartsVector * to_replace)
{
    /// All at once: a reader sees the partition either before or after the switch.
    MergeTreeData::Transaction transaction(*this, NO_TRANSACTION_RAW);
    {
    auto parts_lock = lockParts();
    /// First, so that it is counted whatever happens below (see createStorageSnapshot).
    const auto is_patch = [](const auto & part) { return part->info.isPatch(); };
    if (std::ranges::any_of(to_remove, is_patch) || (to_replace && std::ranges::any_of(*to_replace, is_patch)))
        ++patch_removals;
    /// The candidates are the objects of `to_add` themselves: on a failure, any of them that is PreActive (also one that
    /// addTempPart() put into the working set before it failed) leaves it again, without allocations and without the
    /// ordinary rollback of the transaction (these parts are published; the next round adds them).
    DataPartsVector single(1);
    try
    {
        /// In the same critical section as the new parts: no reader sees the partition without either.
        DataPartsVector old_parts;
        if (to_replace)
            for (const auto & part : *to_replace)
                if (part->getState() == DataPartState::Active)
                    old_parts.push_back(part);
        if (!old_parts.empty())
        {
            LOG_INFO(log, "A partition was removed and created again, replacing {} parts: {}", old_parts.size(), fmt::join(getPartsNames(old_parts), ", "));
            removePartsFromWorkingSet(nullptr, old_parts, /*clear_without_timeout=*/ true, parts_lock);
            for (const auto & part : old_parts)
            {
                forgetPartUnlocked(part, parts_lock);
                invalidateMetadataCache(fs::path(getPartsRootOnDisk()) / part->name, /*recursive=*/ true);
            }
        }
        for (auto & part : to_add)
        {
            if (getPartIfExistsUnlocked(part->info, {DataPartState::PreActive, DataPartState::Active}, parts_lock))
                continue;
            if (auto outdated = getPartIfExistsUnlocked(part->info, {DataPartState::Outdated}, parts_lock))
            {
                /// Covered here by a newer part: not wanted back. Otherwise it is a part of an older instance of the partition.
                if (!to_replace || getActiveContainingPart(part->info, DataPartState::Active, parts_lock))
                    continue;
                forgetPartUnlocked(outdated, parts_lock);
            }
            addTempPart(part, transaction, parts_lock, nullptr);
        }
        transaction.commit(parts_lock);
    }
    catch (...)
    {
        /// First the transaction gives up its ordinary rollback; then each candidate that is PreActive leaves the working
        /// set: through the index if the index has this very object, otherwise (its state changed before it was indexed)
        /// only its state goes back.
        transaction.clear();
        for (const auto & part : to_add)
        {
            if (part->getState() != DataPartState::PreActive)
                continue;
            auto it = data_parts_by_info.find(part->info);
            if (it != data_parts_by_info.end() && it->get() == part.get())
            {
                single[0] = part;
                removePartsFromWorkingSetImmediatelyAndSetTemporaryState(single, parts_lock);
            }
            else
                part->setState(DataPartState::Temporary);
        }
        throw;
    }

    DataPartsVector still_active;
    for (const auto & part : to_remove)
        if (part->getState() == DataPartState::Active)
            still_active.push_back(part);
    if (!still_active.empty())
    {
        /// Outdated in memory, with the usual `old_parts_lifetime`; the shared files are not touched (design 5.4, 6).
        removePartsFromWorkingSet(nullptr, still_active, /*clear_without_timeout=*/ false, parts_lock);
        LOG_DEBUG(log, "{} parts are not in the shared set of parts any more: {}", still_active.size(), fmt::join(getPartsNames(still_active), ", "));
        /// A part that left the active set must not be revived from the metadata cache by a stale hint (step 11).
        for (const auto & part : still_active)
        {
            invalidateMetadataCache(fs::path(getPartsRootOnDisk()) / part->name, /*recursive=*/ true);
            /// G09: a part that left the active set is no longer a valid postpone record (best-effort hygiene).
            forgetLocallyMergedPart(part->info.getPartitionId(), part->name);
            /// G05: a part that is Outdated is no longer a prefer candidate (its local identity stays for the sources).
            forgetWarmUnmergedSources(part);
        }
    }
    }   /// The parts lock is released before the warmer enqueue below.

    /// G04: enqueue the parts that just became Active for filesystem-cache prewarming, outside the parts
    /// lock. Non-blocking and never throwing (the switch already happened; the caller may still hold the
    /// switch mutex, so the enqueue must not wait on the shared pool). Local parts of an INSERT/merge have
    /// is_prewarmed set by their sink and are filtered inside enqueue().
    for (const auto & part : to_add)
        if (part->getState() == DataPartState::Active && !part->is_prewarmed.load(std::memory_order_relaxed))
            cache_warmer.enqueue(part);
}

void StorageSharedMergeTree::startRestoring()
{
    /// Only a round that starts now or later sees the parts that replaced the old ones. The round first, then the number of
    /// restorings: whoever sees the new number (getStorageSnapshot) sees the round too, or the end of the restoring.
    const UInt64 until = parts_updater.getLastRound() + 1;
    UInt64 known = restoring_until_round.load();
    while (known < until && !restoring_until_round.compare_exchange_weak(known, until))
        ;
    ++restorings_started;
}

void StorageSharedMergeTree::finishRestoring(UInt64 applied_round)
{
    UInt64 round = restoring_until_round.load();
    while (round && applied_round >= round && !restoring_until_round.compare_exchange_weak(round, 0))
        ;
}

void StorageSharedMergeTree::assertNotRestoring() const
{
    if (restoring_until_round)
        throw Exception(ErrorCodes::ABORTED,
            "The replica of table {} is being restored after a long absence, its parts are not up to date yet. You can retry this error",
            getStorageID().getNameForLogs());
}

void StorageSharedMergeTree::forgetOldOutdatedParts()
{
    /// As the cleanup threads of MergeTree and ReplicatedMergeTree: the primary keys and the caches of the outdated parts are
    /// dropped every round, not only when the parts leave after `old_parts_lifetime`.
    unloadPrimaryKeysAndClearCachesOfOutdatedParts();
    /// Only the memory of this replica: a part in Deleting state is not removed from the disk when its object is destroyed.
    auto parts = grabOldParts();
    removePartsFinally(parts);
}

bool StorageSharedMergeTree::loadSharedPart(const String & part_name, const String & record, int64_t record_czxid, int64_t partition_czxid)
{
    const auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    if (getActiveContainingPart(part_info))
        return true;
    return parts_updater.installPart(part_info.getPartitionId(), part_name, record_czxid,
        loadSharedPartObject(part_name, record, /*metadata_cache_updated=*/ false, /*file_content_overrides=*/ nullptr, partition_czxid, record_czxid));
}

bool StorageSharedMergeTree::addPartUnderFinalName(MutableDataPartPtr & part, Transaction & transaction)
{
    auto parts_lock = lockParts();
    return addTempPart(part, transaction, parts_lock, nullptr);
}

bool StorageSharedMergeTree::loadSharedPartFromKeeper(const String & part_name)
{
    const auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const String partition_id = part_info.getPartitionId();
    const fs::path partition_path = fs::path(zookeeper_path) / "parts" / partition_id;
    const fs::path part_path = partition_path / part_name;
    /// Part first, partition second: a partition re-created between the two reads gets a newer czxid than the part
    /// record, which the check below rejects (never labels a new part with an older partition instance).
    auto responses = getZooKeeper()->tryGet(Strings{part_path.string(), partition_path.string()});
    for (size_t i = 0; i < responses.size(); ++i)
        if (Coordination::isHardwareError(responses[i].error))
            throw zkutil::KeeperException::fromPath(responses[i].error, i == 0 ? part_path.string() : partition_path.string());
    if (responses[0].error == Coordination::Error::ZNONODE)
    {
        LOG_INFO(log, "Part {} is not active in Keeper any more", part_name);
        return false;
    }
    if (responses[0].error != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(responses[0].error, part_path.string());
    int64_t partition_czxid = 0;
    if (responses[1].error == Coordination::Error::ZOK && responses[0].stat.czxid > responses[1].stat.czxid)
        partition_czxid = responses[1].stat.czxid;
    if (!loadSharedPart(part_name, responses[0].data, responses[0].stat.czxid, partition_czxid))
        return false;   /// Removed meanwhile.
    /// The record is there: the part (or a part that covers it) must be active here now, or the caller must not report success.
    if (!getActiveContainingPart(part_info))
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} is in Keeper, but it is not active on this replica after loading", part_name);
    return true;
}

MergeTreeData::MutationsSnapshotPtr StorageSharedMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & params) const
{
    assertNotRestoring();
    return mutations.getSnapshot(params, cold_read_snapshot_freeze_depth > 0);
}

CursorPromotersMap StorageSharedMergeTree::buildPromoters()
{
    const auto data_parts = getDataPartsVectorForInternalUsage();
    std::map<String, PartBlockNumberRanges> partition_ranges;
    for (const auto & part : data_parts)
        partition_ranges[part->info.getPartitionId()].addPart(part->info.min_block, part->info.max_block);
    return constructPromoters(/*committing_block_numbers=*/{}, std::move(partition_ranges));
}

ActionLock StorageSharedMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::VirtualPartsUpdate)
        return parts_updater.getBlocker().cancel();
    /// Not ActionLocks::PartsFetch ("impossible to stop fetches", 01013) and not ActionLocks::Cleanup ("StorageSharedMergeTree
    /// does not implement ActionLocks::Cleanup", 02491).
    /// SYSTEM STOP MERGES stops the merges of this replica only (02440).
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();
    if (action_type == ActionLocks::PartsTTLMerge)
        return merger_mutator.ttl_merges_blocker.cancel();
    if (action_type == ActionLocks::ReduceBlockingParts)
        return reduce_blocking_parts_blocker.cancel();
    return {};
}

void StorageSharedMergeTree::onActionLockRemove(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::VirtualPartsUpdate)
        parts_updater.trigger();
    if (action_type == ActionLocks::PartsMerge || action_type == ActionLocks::PartsTTLMerge)
    {
        merge_selecting_task.trigger();
        merge_worker.triggerFast();
    }
    if (action_type == ActionLocks::ReduceBlockingParts)
        reduce_blocking_parts_task.trigger();
}

size_t StorageSharedMergeTree::getMaxMergeTasks() const
{
    /// Not `max_replicated_merges_in_queue`: it bounds the queue of ReplicatedMergeTree (01451: "depends on
    /// max_replicated_merges_in_queue" does not run with SharedMergeTree).
    return getContext()->getMergeMutateExecutor()->getMaxTasksCount();
}

size_t StorageSharedMergeTree::getClaimedAndRunningMerges() const
{
    std::lock_guard lock(claimed_merges_mutex);
    return claimed_merges.size() + running_merges;
}

bool StorageSharedMergeTree::canClaimMoreMerges() const
{
    return getClaimedAndRunningMerges() < getMaxMergeTasks();
}

bool StorageSharedMergeTree::remainingPostponeForLocallyMergedPart(const String & partition_id, const String & name, UInt64 & out_remaining_ms) const
{
    const UInt64 ms = (*getSettings())[MergeTreeSetting::shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms];
    if (ms == 0)
        return false;
    const UInt64 threshold = (*getSettings())[MergeTreeSetting::shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold];
    LocallyMergedPart entry;
    {
        std::lock_guard lock(locally_merged_parts_mutex);
        auto it = locally_merged_parts.find(LocallyMergedPartKey{partition_id, name});
        if (it == locally_merged_parts.end())
            return false;
        entry = it->second;
    }
    /// The narrow partition czxid query instead of a per-part deep copy of the virtual partition.
    auto stat = parts_updater.getPartitionStat(partition_id);
    if (!stat)
        return false;
    const auto remaining = computeRemainingPostponeMs(
        ms, threshold, entry.rows, entry.partition_czxid, stat->czxid, entry.finished, std::chrono::steady_clock::now());
    if (!remaining)
        return false;
    out_remaining_ms = *remaining;
    return true;
}

void StorageSharedMergeTree::noteLocallyMergedPart(const String & partition_id, const String & name, int64_t partition_czxid, size_t rows) noexcept
{
    try
    {
        const UInt64 ms = (*getSettings())[MergeTreeSetting::shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms];
        if (ms == 0)
            return;   /// Disabled: nothing to record.
        std::lock_guard lock(locally_merged_parts_mutex);
        locally_merged_parts[LocallyMergedPartKey{partition_id, name}] = LocallyMergedPart{partition_czxid, std::chrono::steady_clock::now(), rows};
        /// Soft limit: one pass that removes only the entries that are already expired. Entries still inside their window
        /// are kept even above the limit: they are valid postpone records, never dropped early for the cap.
        if (locally_merged_parts.size() > LOCAL_MERGED_PARTS_SOFT_LIMIT)
        {
            const auto now = std::chrono::steady_clock::now();
            std::erase_if(locally_merged_parts, [&](const auto & entry)
            {
                const UInt64 elapsed_ms = now > entry.second.finished
                    ? static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(now - entry.second.finished).count())
                    : 0;
                return elapsed_ms >= ms;
            });
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot note a locally merged part");
    }
}

void StorageSharedMergeTree::forgetLocallyMergedPart(const String & partition_id, const String & name)
{
    std::lock_guard lock(locally_merged_parts_mutex);
    locally_merged_parts.erase(LocallyMergedPartKey{partition_id, name});
}

bool StorageSharedMergeTree::isCoordinatedMergesTasksActivated() const
{
    const auto settings = getSettings();
    return (*settings)[MergeTreeSetting::shared_merge_tree_enable_coordinated_merges]
        || (*settings)[MergeTreeSetting::shared_merge_tree_activate_coordinated_merges_tasks];
}

void StorageSharedMergeTree::enqueueClaimedMerge(ClaimedIntentionPtr claimed, bool front)
{
    std::lock_guard lock(claimed_merges_mutex);
    if (front)
        claimed_merges.push_front(std::move(claimed));
    else
        claimed_merges.push_back(std::move(claimed));
}

bool StorageSharedMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::scheduleDataProcessingJob");
    /// The events of the whole call, for the loads and the merges (ProfileEvents.cpp: "How many times scheduleDataProcessingJob
    /// called", "... but nothing to do", "scheduleDataProcessingJob execute time").
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeScheduleDataProcessingJob);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::SharedMergeTreeScheduleDataProcessingJobMicroseconds);

    /// Official name only; its meaning here is [inferred]: a pause, and nothing is scheduled in this round (the claimed merges
    /// stay queued, still held by this replica).
    fiu_do_on(FailPoints::smt_sleep_in_schedule_data_processing_job, { sleepForMilliseconds(500); return false; });

    /// The second stage of the update of the parts: loads of new parts to the fetches executor, switches of partitions,
    /// outdated parts (ProfileEvents.cpp: these events are "in scheduleDataProcessingJob").
    SharedMergeTreePartsUpdater::CatchUpResult catch_up;
    try
    {
        catch_up = parts_updater.scheduleCatchUp(assignee);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to catch up with the parts in Keeper");
    }

    /// As BackgroundJobsAssignee::threadFunc expects: true only if a task went to an executor (which triggered the assignee);
    /// otherwise false, and the assignee comes back after its backoff (a load that ends triggers it at once).
    bool scheduled = catch_up.scheduled_loads > 0;
    ClaimedIntentionPtr claimed;
    /// Released (Keeper requests) outside the lock, as in partialShutdown().
    std::deque<ClaimedIntentionPtr> to_release;
    {
        std::lock_guard lock(claimed_merges_mutex);
        /// As StorageMergeTree::scheduleDataProcessingJob: no merge of a table with `table_readonly` is scheduled. The claimed
        /// ones are given back, another replica may be writable.
        if (isReadonlyBySetting())
            to_release.swap(claimed_merges);
        else if (!claimed_merges.empty() && !merger_mutator.merges_blocker.isCancelled())
        {
            claimed = std::move(claimed_merges.front());
            claimed_merges.pop_front();
        }
    }
    to_release.clear();
    if (claimed)
    {
        /// The task counts itself in `running_merges` while it exists: also when it fails or is cancelled (the executor then
        /// calls neither onCompleted nor anything else).
        auto task = std::make_shared<SharedMergeTreeMergeMutateTask>(*this, std::move(claimed), [this](bool)
        {
            merge_selecting_task.trigger();
            merge_worker.triggerFast();
            background_operations_assignee.trigger();
        });
        if (assignee.scheduleMergeMutateTask(task))
            scheduled = true;
        else
            enqueueClaimedMerge(task->takeClaimed(), /*front=*/ true);   /// The pool of the server is full: a later round.
    }

    if (!scheduled && !catch_up.switched)
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeScheduleDataProcessingJobNothingToScheduled);
    return scheduled;
}

std::set<String> StorageSharedMergeTree::patchesReferencedByActiveMerges() const
{
    std::set<String> referenced;
    for (const auto & [_, partition] : parts_updater.getVirtualParts())
        for (const auto & [name, record] : partition.records)
            if (MergeMutateIntention::isIntention(name))
            {
                auto intention = MergeMutateIntention::parse(record.value);
                referenced.insert(intention.patch_parts.begin(), intention.patch_parts.end());
            }
    return referenced;
}

Strings StorageSharedMergeTree::getActiveReplicas(const zkutil::ZooKeeperPtr & zookeeper) const
{
    return const_cast<SharedMergeTreeReplicaSet &>(replica_set).getActive(zookeeper);
}

std::optional<IntentionState> StorageSharedMergeTree::readIntentionState(
    const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, const String & result_name) const
{
    const fs::path partition_path = fs::path(zookeeper_path) / "parts" / partition_id;
    IntentionState state;
    state.partition_id = partition_id;
    Coordination::Stat partition_stat;
    if (!zookeeper->exists(partition_path, &partition_stat))
        return {};
    state.partition_czxid = partition_stat.czxid;

    String value;
    Coordination::Stat stat;
    if (!zookeeper->tryGet(partition_path / MergeMutateIntention::nodeName(result_name), value, &stat))
        return {};
    state.intention = MergeMutateIntention::parse(value);
    state.intention_czxid = stat.czxid;
    state.intention_version = stat.version;

    Strings paths;
    for (const auto & source : state.intention.sources)
        paths.push_back(partition_path / source.name);
    auto responses = zookeeper->tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        /// A source that is gone or not locked by this intention (any more) is not released by it.
        if (responses[i].error != Coordination::Error::ZOK || responses[i].stat.czxid != state.intention.sources[i].czxid
            || PartRecord::parse(responses[i].data).locked_by != state.intention.id)
        {
            state.source_versions.push_back(-1);
            state.source_records.emplace_back();
            continue;
        }
        state.source_versions.push_back(responses[i].stat.version);
        state.source_records.push_back(responses[i].data);
    }
    return state;
}

void StorageSharedMergeTree::releaseIntention(const IntentionState & state_to_release) noexcept
{
    /// Also called from the destructor of a claimed intention, in whatever thread drops it.
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::releaseIntention");
    IntentionState state = state_to_release;
    auto keep_for_retry = [&]
    {
        LOG_INFO(log, "Intention {} is not released yet, will retry", state.intention.result_name);
        try
        {
            std::lock_guard lock(pending_intention_releases_mutex);
            pending_intention_releases.push_back(std::move(state));
        }
        catch (...)
        {
            /// Out of memory: the merge selecting task finds it as left by this replica.
            tryLogCurrentException(log, "Cannot keep the intention to release");
        }
    };

    /// The release is left to the background retry, as when Keeper is unreachable (design 5.5; the meaning of "freeze" is [inferred]).
    fiu_do_on(FailPoints::smt_merge_mutate_intention_freeze_in_destructor, { keep_for_retry(); return; });

    try
    {
        const fs::path partition_path = fs::path(zookeeper_path) / "parts" / state.partition_id;
        const String intention_path = partition_path / MergeMutateIntention::nodeName(state.intention.result_name);

        for (size_t attempt = 0; attempt < 5; ++attempt)
        {
            auto zookeeper = getZooKeeper();
            Coordination::Requests ops;
            ops.emplace_back(makeCheckStatRequest(intention_path, state.intention_version, state.intention_czxid));
            ops.emplace_back(zkutil::makeRemoveRequest(intention_path, state.intention_version));
            for (size_t i = 0; i < state.intention.sources.size(); ++i)
            {
                if (state.source_versions[i] < 0)
                    continue;
                auto record = PartRecord::parse(state.source_records[i]);
                record.locked_by.clear();
                const String source_path = partition_path / state.intention.sources[i].name;
                ops.emplace_back(makeCheckStatRequest(source_path, state.source_versions[i], state.intention.sources[i].czxid));
                ops.emplace_back(zkutil::makeSetRequest(source_path, record.toString(/*with_extra_data=*/true), state.source_versions[i]));
            }
            ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
            ops.emplace_back(zkutil::makeSetRequest(fs::path(zookeeper_path) / "virtual_parts", "", -1));

            Coordination::Responses responses;
            const auto code = tryFencedMulti(zookeeper, getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
            if (code == Coordination::Error::ZOK)
            {
                LOG_DEBUG(log, "Released intention {}", state.intention.result_name);
                merge_selecting_task.trigger();
                return;
            }
            if (Coordination::isHardwareError(code))
                break;

            /// Changed meanwhile. Released again only if it is the same instance and version with the same executor (only
            /// its sources changed); a new version may be a takeover, even one back to this replica (design 5.5).
            auto read = readIntentionState(zookeeper, state.partition_id, state.intention.result_name);
            if (!read || read->intention_czxid != state.intention_czxid || read->intention_version != state.intention_version
                || read->intention.id != state.intention.id || read->intention.replica != state.intention.replica
                || read->intention.replica_generation != state.intention.replica_generation)
                return;
            state = std::move(*read);
        }
    }
    catch (...)
    {
        if (isTableDroppedException())
            return;   /// It goes with the table.
        tryLogCurrentException(log, "Cannot release intention " + state.intention.result_name);
    }
    keep_for_retry();
}

void StorageSharedMergeTree::retryPendingIntentionReleases()
{
    std::vector<IntentionState> states;
    {
        std::lock_guard lock(pending_intention_releases_mutex);
        states.swap(pending_intention_releases);
    }
    for (const auto & state : states)
        releaseIntention(state);
}

void StorageSharedMergeTree::registerLiveIntention(const String & id)
{
    std::lock_guard lock(live_intentions_mutex);
    ++live_intentions[id];
}

void StorageSharedMergeTree::unregisterLiveIntention(const String & id)
{
    std::lock_guard lock(live_intentions_mutex);
    auto it = live_intentions.find(id);
    if (it != live_intentions.end() && --it->second == 0)
        live_intentions.erase(it);
}

bool StorageSharedMergeTree::isLiveIntention(const String & id) const
{
    std::lock_guard lock(live_intentions_mutex);
    return live_intentions.contains(id);
}

bool StorageSharedMergeTree::optimize(
    const ASTPtr &,
    const StorageMetadataPtr &,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::optimize");
    assertNotReadonly();

    /// As StorageReplicatedMergeTree::optimize (stateless fix plan item 13c).
    const auto mode = (*getSettings())[MergeTreeSetting::deduplicate_merge_projection_mode];
    auto projections_metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    if (deduplicate && projections_metadata_snapshot->hasProjections()
        && (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::IGNORE))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "OPTIMIZE DEDUPLICATE query is not supported for table {} as it has projections. "
                    "Please drop all projections manually before running the query, "
                    "or set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
                    getStorageID().getTableName());

    /// OPTIMIZE without PARTITION and FINAL selects one merge; with them, every given partition is merged as a whole.
    const auto & settings = query_context->getSettingsRef();
    Strings partition_ids;
    /// The local view was refreshed and nothing ran since (the first selection need not refresh it again).
    bool view_refreshed = false;
    /// The selection uses the view of the parts updater and the local parts; RMT pulls its log before every merge predicate,
    /// whatever alter_sync is (ReplicatedMergeTreeZooKeeperMergePredicate -> pullLogsToQueue). The collector of the selection
    /// takes only local parts, so the view is refreshed and its parts loaded for every alter_sync (stateless fix plan section
    /// 22, agy M1); alter_sync = 0 still returns without waiting for the merge.
    auto refresh_view = [&]
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus);
        parts_updater.updateFromKeeper();
    };
    if (partition)
        partition_ids.push_back(getPartitionIDFromQuery(partition, query_context));
    else if (final)
    {
        /// OPTIMIZE FINAL first refreshes the view, so a partition written by another replica (and not yet seen here) is not
        /// missed (agy M6); the partitions are those of the view with a part (not patch partitions, not wholly dropped ones;
        /// stateless fix plan section 22).
        refresh_view();
        view_refreshed = true;
        for (const auto & [id, virtual_partition] : parts_updater.getVirtualParts())
            if (!isPatchPartitionId(id) && countVirtualPartRecords(virtual_partition) > 0)
                partition_ids.push_back(id);
    }

    if (cleanup && merging_params.mode != MergingParams::Mode::Replacing)
        throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE with CLEANUP table: only ReplacingMergeTree can be CLEANUP");
    const bool skip_merged = settings[Setting::optimize_skip_merged_partitions];
    const bool sync = settings[Setting::alter_sync] != 0;
    ProfileEvents::increment(sync ? ProfileEvents::SharedMergeTreeOptimizeSync : ProfileEvents::SharedMergeTreeOptimizeAsync);

    auto handle_failure = [&](const SelectMergeFailure & failure)
    {
        /// Nothing to merge counts as done (as StorageMergeTree::merge): e.g. a merged partition with optimize_skip_merged_partitions.
        if (failure.reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
            return true;
        if (settings[Setting::optimize_throw_if_noop])
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot select parts for optimization: {}", failure.explanation.text);
        LOG_INFO(log, "Cannot OPTIMIZE table: {}", failure.explanation.text);
        return false;
    };

    /// One merge (no PARTITION and no FINAL: `partition_id` is empty) or a whole partition (stateless fix plan items 2, 14).
    /// The selection uses the local view, so it is refreshed first (a part just inserted here is only noted, not in the view),
    /// and again before every retry, as RMT pulls the log before its merge predicate. A failed selection is retried as in
    /// StorageReplicatedMergeTree::optimize (10 tries; between them the intentions of any replica in the target partitions are
    /// waited for, up to receive_timeout / 10, and at least 200 ms); OPTIMIZE FINAL keeps waiting up to lock_acquire_timeout
    /// (as before). A synchronous merge that was surely not committed because its own intention was taken over or removed,
    /// its result was already published, or a source is newer than this replica's structure is selected again (fresh
    /// intention and sources, not counted) - with NOTHING_TO_MERGE then the OPTIMIZE is done. An unknown outcome
    /// and any other error are thrown. Every round checks the shutdown, the query limits and the total deadline
    /// (lock_acquire_timeout).
    constexpr size_t max_retries = 10;
    constexpr UInt64 poll_ms = 200;
    const UInt64 deadline_ms = settings[Setting::lock_acquire_timeout].totalMilliseconds();
    const UInt64 retry_wait_ms = settings[Setting::receive_timeout].totalMilliseconds() / max_retries;
    auto merge_one = [&](const std::optional<String> & partition_id, String & selected_partition_id) -> bool
    {
        Stopwatch watch;
        size_t selection_retries = 0;
        size_t aborted_merges = 0;
        String last_abort;
        while (true)
        {
            if (!view_refreshed)
                refresh_view();
            view_refreshed = false;
            /// As StorageReplicatedMergeTree::optimize: nothing to wait for. (A partition of the whole table that is dropped meanwhile
            /// is done.)
            if (partition_id && !getAnyPartInPartition(*partition_id, readLockParts()))
            {
                if (!partition)
                    return true;
                return handle_failure({SelectMergeFailure::Reason::CANNOT_SELECT,
                    PreformattedMessage::create("there are no parts in partition {}", *partition_id)});
            }
            {
                auto claimed = merge_selecting_task.selectAndClaimForOptimize(
                    partition_id, final, skip_merged, deduplicate, deduplicate_by_columns, cleanup);
                if (!claimed)
                {
                    auto failure = std::move(claimed.error());
                    if (failure.reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
                    {
                        if (aborted_merges)
                            LOG_INFO(log, "OPTIMIZE: nothing to merge after a merge was not committed ({})", last_abort);
                        return handle_failure(failure);
                    }
                    ++selection_retries;
                    const bool out_of_tries = final ? watch.elapsedMilliseconds() > deadline_ms : selection_retries >= max_retries;
                    if (out_of_tries || watch.elapsedMilliseconds() > deadline_ms)
                    {
                        if (partition_id)
                            failure.explanation.text += fmt::format(" (in partition {})", *partition_id);
                        return handle_failure(failure);
                    }
                }
                else if (selected_partition_id = (*claimed)->state.partition_id; !sync)
                {
                    enqueueClaimedMerge(std::move(*claimed));
                    background_operations_assignee.trigger();
                    return true;
                }
                else
                {
                    /// The task (and the claimed intention in it) ends with this scope: a merge that was not committed gives
                    /// its intention back before the next selection.
                    SharedMergeTreeMergeMutateTask task(*this, std::move(*claimed), [](bool) {});
                    try
                    {
                        while (task.executeStep())
                        {
                        }
                        return true;
                    }
                    catch (const Exception & e)
                    {
                        if (task.getNotCommittedReason() == SharedMergeTreeMergeMutateTask::NotCommittedReason::None)
                            throw;
                        last_abort = e.message();
                        ++aborted_merges;
                        LOG_INFO(log, "OPTIMIZE: {}; selecting again", last_abort);
                        /// Not counted (stateless fix plan section 22): in RMT the merge entry is written, and its wait has no
                        /// number of tries; bounded by lock_acquire_timeout, the query limits and the shutdown.
                        if (watch.elapsedMilliseconds() > deadline_ms)
                            throw Exception(ErrorCodes::ABORTED, "OPTIMIZE of table {} did not finish: {}",
                                getStorageID().getNameForLogs(), last_abort);
                        /// The structure is applied only by the updater's round (updateFromKeeper does not apply it).
                        if (task.getNotCommittedReason() == SharedMergeTreeMergeMutateTask::NotCommittedReason::StructureChanged)
                            parts_updater.trigger();
                    }
                }
            }
            /// Before the next round (as waitForProcessingQueue of RMT): any intention of any replica in the target partitions
            /// (all non-patch partitions without PARTITION) or a merge claimed here (stateless fix plan section 22, agy M2). The
            /// view is pulled at most once a second while waiting; the next round refreshes and loads it again.
            auto busy = [&]
            {
                if (getClaimedAndRunningMerges() > 0)
                    return true;
                for (const auto & [id, virtual_partition] : parts_updater.getVirtualParts())
                {
                    if (partition_id ? id != *partition_id : isPatchPartitionId(id))
                        continue;
                    for (const auto & [name, _] : virtual_partition.records)
                        if (MergeMutateIntention::isIntention(name))
                            return true;
                }
                return false;
            };
            Stopwatch wait_watch;
            Stopwatch pull_watch;
            do
            {
                if (shutdown_called || shutdown_prepared_called || partial_shutdown_event.tryWait(0))
                    throw Exception(ErrorCodes::ABORTED, "The table is shut down during OPTIMIZE");
                if (auto element = query_context->getProcessListElementSafe())
                    element->checkTimeLimit();
                sleepForMilliseconds(poll_ms);
                if (pull_watch.elapsedMilliseconds() >= 1000)
                {
                    ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus);
                    parts_updater.pullVirtualParts();
                    pull_watch.restart();
                }
            } while (busy() && wait_watch.elapsedMilliseconds() < retry_wait_ms && watch.elapsedMilliseconds() <= deadline_ms);
        }
    };

    if (partition_ids.empty() && !final)
    {
        /// The partition of the selected merge is the target of the remote wait below.
        String selected_partition_id;
        if (!merge_one(std::nullopt, selected_partition_id))
            return false;
        if (!selected_partition_id.empty())
            partition_ids.push_back(selected_partition_id);
        /// Fall through to the remote wait below (agy M6): an OPTIMIZE without PARTITION/FINAL also honours alter_sync 2/3.
    }
    else
    {
        for (const auto & partition_id : partition_ids)
        {
            String selected_partition_id;
            if (!merge_one(partition_id, selected_partition_id))
                return false;
        }
    }
    /// alter_sync 2/3: the results are committed locally (the sync execution above), and the shared state is proven; now read
    /// the targets and wait for the target replicas (design 5.7, openai M4). NOTHING_TO_MERGE also waits for the current water
    /// mark: the other replicas must see that there is nothing more to merge.
    if (sync && settings[Setting::alter_sync] >= 2)
    {
        auto zookeeper = getZooKeeper();
        Coordination::Stat virtual_parts_stat;
        zookeeper->get(fs::path(zookeeper_path) / "virtual_parts", &virtual_parts_stat);
        std::map<String, int64_t> targets;
        for (const auto & partition_id : partition_ids)
        {
            Coordination::Stat stat;
            if (zookeeper->exists(fs::path(zookeeper_path) / "parts" / partition_id, &stat))
                targets[partition_id] = stat.mzxid;
        }
        waitForReplicasToSeeParts(targets, virtual_parts_stat.mzxid, settings[Setting::alter_sync], query_context);
    }
    return true;
}

void StorageSharedMergeTree::syncReplica(SyncReplicaMode mode, const std::unordered_set<String> & source_replicas, UInt64 timeout_ms)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::syncReplica");
    /// SharedMergeTree has no replication log queue. DEFAULT and LIGHTWEIGHT (the SMT default, 02438) refresh the virtual
    /// parts and the local parts, and read the mutations; STRICT currently takes the same path (there is no SMT-private
    /// evidence of extra wait semantics beyond refreshing the parts and mutations); PULL only refreshes the virtual parts
    /// (and reads the mutations). FROM names a source replica of a replication log, which SMT does not have.
    if (!source_replicas.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SYSTEM SYNC REPLICA ... FROM is not supported for SharedMergeTree: there is no replication log queue");
    if (is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode: replica_path={}", replica_path);
    if (shutdown_called || shutdown_prepared_called)
        throw Exception(ErrorCodes::ABORTED, "The table is shut down");
    Stopwatch watch;
    const auto check_timeout = [&]
    {
        if (timeout_ms && watch.elapsedMilliseconds() > timeout_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "SYNC REPLICA {}: command timed out. See the 'receive_timeout' setting",
                getStorageID().getNameForLogs());
    };
    /// Every mode also reads the mutations (as RMT: waitForProcessingQueue -> pullLogsToQueue -> updateMutations; stateless fix
    /// plan item 12): after the parts, so that they are not older than the parts shown here.
    if (mode == SyncReplicaMode::PULL)
    {
        parts_updater.pullVirtualParts(check_timeout);
        mutations.update(getZooKeeper(), {});
        return;
    }
    /// The structure as well. Before the parts: the new ones are loaded with it. After them: an ALTER made meanwhile.
    const auto sync_structure = [&]
    {
        check_timeout();
        mutations.update(getZooKeeper(), {});
        if (!mutations.applyStructure(getZooKeeper()))
            throw Exception(ErrorCodes::UNFINISHED, "The structure of table {} is not up to date on this replica: "
                "its database cannot process it now, or it keeps changing", getStorageID().getNameForLogs());
    };
    sync_structure();
    parts_updater.updateFromKeeper(/*startup=*/ false, check_timeout);
    sync_structure();
}

IStorage::DataValidationTasksPtr StorageSharedMergeTree::getCheckTaskList(
    const std::variant<std::monostate, ASTPtr, String> & check_task_filter, ContextPtr local_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::getCheckTaskList");
    /// As StorageReplicatedMergeTree::getCheckTaskList, but the part check thread is not paused: the query only reads the parts and tells
    /// it about those it could not read (reportBrokenPart), the thread proves and isolates them. The parts of other replicas are loaded
    /// first (a part is loaded here in the background, stateless fix plan section 22); a readonly table checks its local parts, as RMT,
    /// without Keeper.
    if (!is_readonly)
        parts_updater.updateFromKeeper();
    DataPartsVector data_parts;
    if (const auto * partition_opt = std::get_if<ASTPtr>(&check_task_filter))
    {
        const auto & partition = *partition_opt;
        if (!partition->as<ASTPartition>())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected partition, got {}", partition->formatForErrorMessage());

        String partition_id = getPartitionIDFromQuery(partition, local_context);
        data_parts = getVisibleDataPartsVectorInPartition(local_context, partition_id);
    }
    else if (const auto * part_name = std::get_if<String>(&check_task_filter))
    {
        auto part = getPartIfExists(*part_name, {MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});
        if (!part)
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No such data part '{}' to check in table '{}'",
                            *part_name, getStorageID().getFullTableName());
        data_parts.emplace_back(std::move(part));
    }
    else
        data_parts = getVisibleDataPartsVector(local_context);

    return std::make_unique<DataValidationTasks>(std::move(data_parts));
}

std::optional<CheckResult> StorageSharedMergeTree::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    /// As StorageReplicatedMergeTree::checkDataNext: leave as soon as possible on a shutdown.
    if (shutdown_called || partial_shutdown_event.tryWait(0))
        throw Exception(ErrorCodes::ABORTED, "Table shutdown was called");

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::checkDataNext");
    if (auto part = assert_cast<DataValidationTasks *>(check_task_list.get())->next())
    {
        try
        {
            /// The positions of the two official pause points are inferred: around the check of the data.
            FailPointInjection::pauseFailPoint(FailPoints::smt_check_part_pause_in_check_data);
            bool is_broken_projection = false;
            checkDataPart(part, /*require_checksums=*/ true, is_broken_projection, /*is_cancelled=*/ []{ return false; },
                /*throw_on_broken_projection=*/ true);
            FailPointInjection::pauseFailPoint(FailPoints::smt_check_part_pause_after_check_data);
            return CheckResult(part->name, true, "");
        }
        catch (const Exception & ex)
        {
            /// A transient error does not prove the part is broken; rethrow so the CHECK query fails and can be retried.
            if (isRetryableException(std::current_exception()))
                throw;

            tryLogCurrentException(log, __PRETTY_FUNCTION__);
            reportBrokenPart(part);
            return CheckResult(part->name, false, "Check of part finished with error: '" + ex.message() + "'");
        }
    }

    return {};
}

void StorageSharedMergeTree::reportBrokenPart(DataPartPtr data_part) const
{
    try
    {
        if (data_part && data_part->isProjectionPart())
            data_part = getPartIfExists(data_part->getParentPartName(), {DataPartState::Active});
        if (!data_part || data_part->getState() != DataPartState::Active)
            return;   /// Not a part of the table any more.

        Int64 record_czxid = 0;
        {
            std::lock_guard lock(warm_part_maps_mutex);
            if (auto it = part_local_identities.find(PartWeakPtr(data_part)); it != part_local_identities.end())
                record_czxid = it->second.record_czxid;
        }
        if (record_czxid == 0)
        {
            /// Written here: its record is known from the view.
            const String & partition_id = data_part->info.getPartitionId();
            const auto partition = parts_updater.getVirtualPartition(partition_id);
            if (!partition)
                return;
            const auto it = partition->records.find(data_part->name);
            if (it == partition->records.end()
                || !partObjectMatchesRecord(data_part, partition_id, data_part->name, it->second.stat.czxid, PartRecord::parse(it->second.value)))
                return;
            record_czxid = it->second.stat.czxid;
        }
        part_check_thread.noteSuspectedPart(data_part->name, record_czxid);
    }
    catch (...)
    {
        /// Called while another exception is handled: that one must reach the query.
        tryLogCurrentException(log, "Cannot note a part that could not be read");
    }
}

std::unique_ptr<MergeTreeSettings> StorageSharedMergeTree::getDefaultSettings() const
{
    /// Without the shared disk: it is set last, by completeSettings().
    return std::make_unique<MergeTreeSettings>(getContext()->getReplicatedMergeTreeSettings());
}

void StorageSharedMergeTree::completeSettings(MergeTreeSettings & settings, bool check_storage_policy) const
{
    /// As the constructor: the table must stay on its shared disk after ALTER MODIFY SETTING.
    setSharedMergeTreeDisk(settings, getContext());
    /// The default disk is read from the config again here: it may be another one than when the ALTER was validated. A disk that
    /// is not in the list of changes (RESET SETTING) does not go through checkNewStoragePolicy() in changeSettings.
    if (check_storage_policy)
        checkNewStoragePolicy(getStoragePolicyOfSettings(settings, getContext()));
}

std::unique_ptr<MergeTreeSettings> StorageSharedMergeTree::makeCatalogTableSettings(const SettingsChanges & changes, const ContextPtr & query_context)
{
    /// getDefaultSettings, applyChanges and completeSettings, as in changeSettings, but also for a table that is not on this server.
    auto settings = std::make_unique<MergeTreeSettings>(query_context->getReplicatedMergeTreeSettings());
    settings->applyChanges(changes, query_context, /*is_loading_from_existing_metadata=*/ true);
    setSharedMergeTreeDisk(*settings, query_context);
    return settings;
}

void StorageSharedMergeTree::checkCatalogTableSettings(
    const SettingsChanges & definition_settings, const ReplicaGroupSettings & groups, const ContextPtr & query_context)
{
    if (!groups.empty())
        checkSettingsInReplicaGroups(*makeCatalogTableSettings(definition_settings, query_context), groups,
            query_context->getMergeMutateExecutor()->getMaxTasksCount(), query_context->wasBackgroundPoolAutoLowered());
}

std::pair<size_t, size_t> StorageSharedMergeTree::getMaxPartsCountAndSizeForPartition() const
{
    auto local = MergeTreeData::getMaxPartsCountAndSizeForPartition();
    if (!(*getSettings())[MergeTreeSetting::shared_merge_tree_use_too_many_parts_count_from_virtual_parts])
        return local;
    /// As the base class: the count and the size of one partition, the one with the most parts. The count is the records of
    /// active parts of the partition; its size is that of the local active parts of the same partition (a record has no size)
    /// [inferred]; a partition with no local parts has size 0, so the average part size never lifts the limit.
    size_t max_count = 0;
    String max_partition;
    for (const auto & [partition_id, partition] : parts_updater.getVirtualParts())
    {
        const size_t count = countVirtualPartRecords(partition);
        if (count > max_count)
        {
            max_count = count;
            max_partition = partition_id;
        }
    }
    size_t size = 0;
    for (const auto & part : getDataPartsVectorForInternalUsage({DataPartState::Active}))
        if (part->info.getPartitionId() == max_partition)
            size += part->getBytesOnDisk();
    return {max_count, size};
}

size_t StorageSharedMergeTree::countVirtualPartRecords(const VirtualParts::Partition & partition) const
{
    /// The records of parts: not intentions, not drop ranges, and not covered by a drop range that is not reduced yet.
    std::vector<MergeTreePartInfo> ranges;
    for (const auto & [name, _] : partition.records)
        if (auto info = MergeTreePartInfo::tryParsePartName(name, format_version); info && info->isFakeDropRangePart())
            ranges.push_back(*info);
    size_t count = 0;
    for (const auto & [name, _] : partition.records)
    {
        if (MergeMutateIntention::isIntention(name))
            continue;
        auto info = MergeTreePartInfo::tryParsePartName(name, format_version);
        if (info && !info->isFakeDropRangePart() && std::ranges::none_of(ranges, [&](const auto & range) { return range.contains(*info); }))
            ++count;
    }
    return count;
}

bool StorageSharedMergeTree::hasActivePartsInPartition(const String & partition_id) const
{
    return !getDataPartsVectorInPartitionForInternalUsage(DataPartState::Active, partition_id, readLockParts()).empty();
}

bool StorageSharedMergeTree::partCoveredByDropRange(const MergeTreePartInfo & part_info) const
{
    /// A drop range (blocking part) of the partition, if the virtual parts know one yet, covers every part in its block range.
    /// A patch part has no drop range of its own: its boundary is the drop range of its original partition, and it is covered
    /// when its data version is at or below the range's max block (design 5.9, agy L2).
    const String & partition_id = part_info.isPatch() ? part_info.getOriginalPartitionId() : part_info.getPartitionId();
    auto partition = parts_updater.getVirtualPartition(partition_id);
    if (!partition)
        return false;
    return std::ranges::any_of(partition->records, [&](const auto & record) { return isDropRangeOver(record.first, part_info); });
}

bool StorageSharedMergeTree::isDropRangeOver(const String & record_name, const MergeTreePartInfo & part_info) const
{
    auto info = MergeTreePartInfo::tryParsePartName(record_name, format_version);
    return info && info->isFakeDropRangePart()
        && (part_info.isPatch() ? part_info.getDataVersion() <= info->max_block : info->contains(part_info));
}

bool StorageSharedMergeTree::partIsAssignedToBackgroundOperation(const DataPartPtr & part) const
{
    /// As StorageReplicatedMergeTree (queue.isVirtualPart): the part is covered by an operation in progress in the virtual
    /// parts, that is, an intention (of any replica) covers it (design 5.5), or a drop range not reduced yet covers it
    /// (design 5.6).
    if (partCoveredByDropRange(part->info))
        return true;
    auto partition = parts_updater.getVirtualPartition(part->info.getPartitionId());
    if (!partition)
        return false;
    for (const auto & [name, _] : partition->records)
    {
        if (!MergeMutateIntention::isIntention(name))
            continue;
        auto result = MergeTreePartInfo::tryParsePartName(name.substr(strlen(MergeMutateIntention::PREFIX)), format_version);
        if (result && result->contains(part->info))
            return true;
    }
    return false;
}

void StorageSharedMergeTree::dropPartNoWaitNoThrow(const String & part_name)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPartNoWaitNoThrow");
    /// As StorageReplicatedMergeTree::dropPartNoWaitNoThrow: the same command, errors are logged.
    try
    {
        dropPart(part_name, /*detach=*/ false, getContext());
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot drop part {}", part_name));
    }
}

void StorageSharedMergeTree::applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::applyMetadataChangesToCreateQueryForBackup");
    try
    {
        /// As StorageReplicatedMergeTree (R:11857-11881): adjust the create query using the structure stored in Keeper, which
        /// may be newer than the one this replica has. SharedMergeTree keeps the same `metadata` and `columns` nodes (design 5.7).
        auto zookeeper = getZooKeeper();
        auto columns_from_entry = ColumnsDescription::parse(zookeeper->get(fs::path(zookeeper_path) / "columns"));
        auto current_metadata = getInMemoryMetadataPtr(getContext(), false);
        auto metadata_from_entry = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
            zookeeper->get(fs::path(zookeeper_path) / "metadata"), columns_from_entry,
            current_metadata->add_minmax_index_for_numeric_columns,
            current_metadata->add_minmax_index_for_string_columns,
            getContext());
        const auto table_metadata = ReplicatedMergeTreeTableMetadata(*this, current_metadata);
        auto metadata_diff = table_metadata.checkAndFindDiff(metadata_from_entry, current_metadata->columns, current_metadata->virtuals, getStorageID().getNameForLogs(), getContext());
        auto adjusted_metadata = metadata_diff.getNewMetadata(columns_from_entry, current_metadata->virtuals, getContext(), *current_metadata);
        applyMetadataChangesToCreateQuery(create_query, adjusted_metadata, getContext(), false);
    }
    catch (...)
    {
        /// We can continue making a backup with a non-adjusted query (as StorageReplicatedMergeTree).
        tryLogCurrentException(log, fmt::format("Failed to apply metadata changes to the create query of table {}", getStorageID().getNameForLogs()));
    }
}

void StorageSharedMergeTree::backupData(
    BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::backupData");
    /// As StorageReplicatedMergeTree::backupData (R:11883-11998): collect the parts, send the list (and the unfinished mutations)
    /// to the backup coordination, and add the final entries in the post-collecting task.

    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    auto local_context = backup_entries_collector.getContext();
    if (isSnapshotMount())
    {
        /// The parts are locked under the UUID of the source table, not of this one.
        if (backup_settings.experimental_lightweight_snapshot)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Table {} mounts the parts of a lightweight snapshot, it cannot take part in another one", getStorageID().getNameForLogs());
        assertSnapshotMountIsReadable(local_context);
    }
    auto zookeeper_retries_info = backup_entries_collector.getZooKeeperRetriesInfo();

    std::optional<std::unordered_set<String>> partition_ids;
    if (partitions)
        partition_ids = getPartitionIDsFromQuery(*partitions, local_context);
    /// Not only the regular parts as StorageReplicatedMergeTree does: with a patch that is not applied yet the backup would succeed
    /// with the rows from before the update.
    const DataPartsVector data_parts = getPartsForCopy(
        [&](const String & partition_id) { return !partition_ids || partition_ids->contains(partition_id); }, "BACKUP");

    auto parts_backup_entries = backupParts(data_parts, /* data_path_in_backup */ "", backup_settings, local_context);

    /// Lightweight snapshot: write the part locks and reference single-object files (design 4.1, stage 2). Only the SMT parts
    /// get locks; the other engines of a mixed BACKUP ALL are copied as usual.
    if (backup_settings.experimental_lightweight_snapshot)
    {
        auto * guard = backup_entries_collector.getSnapshotCreationGuard();
        if (!guard)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The snapshot creation guard is missing for a lightweight snapshot backup");
        const String snapshot_id = backup_entries_collector.getBackupId();

        auto disk = getSharedDisk();
        /// The encrypted-disk early rejection uses the disk's data-source description (no USE_SSL-only DiskEncrypted include;
        /// a `cache`-wrapped object-storage disk still reports `is_encrypted` through its underlying disk).
        if (disk->getDataSourceDescription().is_encrypted)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight snapshots do not support encrypted disks");
        const String endpoint = objectStorageEndpoint(disk);
        const String namespace_ = objectStorageNamespace(disk);

        /// The one session of the whole creation (design 4.1/4.3): the locks are written here and revalidated by the guard on
        /// this same session, so a reconnect cannot split the ephemeral markers from the locks.
        auto zookeeper = guard->getZooKeeper();
        const String table_uuid = toString(getStorageID().uuid);
        auto * keeper_metadata = getKeeperMetadataStorage(disk);
        if (!keeper_metadata)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The shared disk of a SharedMergeTree table is not a Keeper disk");

        /// Table-level revalidation state, read once per table and re-checked in `revalidateSnapshotLock`.
        const fs::path table_path = zookeeper_path;
        Coordination::Stat metadata_stat;
        zookeeper->get(table_path / "metadata", &metadata_stat);
        Coordination::Stat apv_stat;
        zookeeper->get(table_path / "alter_partition_version", &apv_stat);

        /// The table directory is created once before the parallel part loop: the per-part lock establishment would otherwise
        /// race to create the same `{table_uuid}` node on the first snapshot.
        if (!data_parts.empty())
        {
            const String table_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + table_uuid;
            const auto create_code = zookeeper->tryCreate(table_root, "", zkutil::CreateMode::Persistent);
            if (create_code != Coordination::Error::ZOK && create_code != Coordination::Error::ZNODEEXISTS)
                throw zkutil::KeeperException::fromPath(create_code, table_root);
        }

        /// Writes this part's lock and records it in the guard. Called in parallel from the snapshot commit thread pool; the
        /// guard serializes the records and rolls back every written lock when any task fails.
        auto write_part_lock = [&](size_t i)
        {
            auto worker_component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::backupData");
            const auto & part = data_parts[i];
            auto & part_backup_entries = parts_backup_entries[i];

            const String part_dir = fs::path(getRelativeDataPath()) / part->name;
            const String part_dir_node = keeper_metadata->keeperPath(part_dir);
            Coordination::Stat dir_stat;
            if (!zookeeper->exists(part_dir_node, &dir_stat))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The directory of part {} has no Keeper node; cannot take a snapshot", part->name);

            const String parts_record_path = table_path / "parts" / part->info.getPartitionId() / part->name;
            String record_text;
            Coordination::Stat record_stat;
            if (!zookeeper->tryGet(parts_record_path, record_text, &record_stat))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The parts record of part {} is gone; cannot take a snapshot", part->name);

            const SnapshotLockRecord sizes{part->getBytesOnDisk(), part->getBytesUncompressedOnDisk()};
            const String child_data = serializeSnapshotLockRecord(sizes);

            const auto established = establishSnapshotPartLock(zookeeper, table_uuid, part->name, snapshot_id, child_data);

            SnapshotWrittenLock written;
            written.table = std::static_pointer_cast<StorageSharedMergeTree>(shared_from_this());
            written.table_uuid = table_uuid;
            written.partition_id = part->info.getPartitionId();
            written.part_name = part->name;
            written.parent_path = snapshotLockParentPath(table_uuid, part->name);
            written.parent_czxid = established.parent_czxid;
            written.parent_version = established.parent_version;
            written.parent_owned = established.parent_owned;
            written.child_path = snapshotLockChildPath(table_uuid, part->name, snapshot_id);
            written.child_czxid = established.child_czxid;
            written.child_version = established.child_version;
            written.child_data = child_data;
            written.part_dir_keeper_path = part_dir_node;
            written.part_dir_czxid = dir_stat.czxid;
            written.parts_record_path = parts_record_path;
            written.parts_record_czxid = record_stat.czxid;
            written.parts_record_version = record_stat.version;
            written.parts_record_text = record_text;
            written.metadata_version = metadata_stat.version;
            written.alter_partition_version = apv_stat.version;
            guard->recordLock(std::move(written));

            /// S3 (a crash part-way through writing the locks, design S3): injected AFTER this part's lock was written and
            /// recorded, so the guard's rollback has at least one written lock to remove.
            fiu_do_on(FailPoints::smt_lightweight_snapshot_fail,
                { throw Exception(ErrorCodes::LOGICAL_ERROR, "Injected failure while writing a snapshot lock"); });

            /// Reference the single-object files; the inline and multi-object files keep their copying entry.
            for (auto & [relative_path, entry] : part_backup_entries.backup_entries)
            {
                if (!isSnapshotRemoteCandidate(entry))
                    continue;
                auto entry_disk = entry->getDisk();
                if (!entry_disk)
                    continue;
                auto object_key = singleObjectKey(entry_disk, entry->getFilePath());
                if (!object_key)
                    continue;
                entry = std::make_shared<BackupEntryFromRemotePath>(
                    *object_key, entry->getSize(), endpoint, namespace_, entry_disk->getDataSourceDescription());
            }
        };

        auto & commit_pool = getSnapshotCommitThreadPool();
        if (!commit_pool.isInitialized() || commit_pool.get().getMaxThreads() <= 1 || data_parts.size() <= 1)
        {
            for (size_t i = 0; i < data_parts.size(); ++i)
                write_part_lock(i);
        }
        else
        {
            ThreadPoolCallbackRunnerLocal<void> runner(commit_pool.get(), ThreadName::SNAPSHOT_ASYNC);
            for (size_t i = 0; i < data_parts.size(); ++i)
                runner.enqueueAndKeepTrack([&write_part_lock, i] { write_part_lock(i); });
            /// Wait for every in-flight task before rethrowing: each task records its lock before failing, so the guard can
            /// roll back all of them, and no worker still touches the local state after this returns.
            runner.waitForAllToFinishAndRethrowFirstError();
        }
    }

    auto coordination = backup_entries_collector.getBackupCoordination();
    coordination->addReplicatedDataPath(zookeeper_path, data_path_in_backup);

    using PartNameAndChecksum = IBackupCoordination::PartNameAndChecksum;
    std::vector<PartNameAndChecksum> part_names_with_hashes;
    part_names_with_hashes.reserve(parts_backup_entries.size());
    for (const auto & part_backup_entries : parts_backup_entries)
        part_names_with_hashes.emplace_back(PartNameAndChecksum{part_backup_entries.part_name, part_backup_entries.part_checksum});

    /// Send our list of part names to the coordination (to compare with other replicas).
    coordination->addReplicatedPartNames(zookeeper_path, getStorageID().getFullTableName(), getReplicaName(), part_names_with_hashes);

    /// Send the unfinished mutations too (excluding the killed ones; design 5.7: KILL leaves the entry with `is killed`).
    {
        const fs::path mutations_node_path = fs::path(zookeeper_path) / "mutations";
        zkutil::ZooKeeperPtr zookeeper;

        bool exists = false;
        Strings mutation_ids;
        {
            ZooKeeperRetriesControl retries_ctl("getMutations", log.load(), zookeeper_retries_info);
            retries_ctl.retryLoop([&]()
            {
                if (!zookeeper || zookeeper->expired())
                    zookeeper = local_context->getZooKeeper();
                exists = (zookeeper->tryGetChildren(mutations_node_path, mutation_ids) == Coordination::Error::ZOK);
            });
        }

        if (exists)
        {
            std::vector<IBackupCoordination::MutationInfo> mutation_infos;
            mutation_infos.reserve(mutation_ids.size());

            for (const auto & mutation_id : mutation_ids)
            {
                bool mutation_id_exists = false;
                String mutation;

                ZooKeeperRetriesControl retries_ctl("getMutation", log.load(), zookeeper_retries_info);
                retries_ctl.retryLoop([&]()
                {
                    if (!zookeeper || zookeeper->expired())
                        zookeeper = local_context->getZooKeeper();
                    mutation_id_exists = zookeeper->tryGet(mutations_node_path / mutation_id, mutation);
                });

                if (!mutation_id_exists)
                    continue;
                if (SharedMergeTreeMutationEntry::parse(mutation, mutation_id).is_killed)
                    continue;
                mutation_infos.emplace_back(IBackupCoordination::MutationInfo{mutation_id, mutation});
            }

            if (!mutation_infos.empty())
                coordination->addReplicatedMutations(zookeeper_path, getStorageID().getFullTableName(), getReplicaName(), mutation_infos);
        }
    }

    /// This task will be executed after all replicas have collected their parts and the coordination is ready to
    /// give us the final list of parts to add to the BackupEntriesCollector.
    auto post_collecting_task = [my_zookeeper_path = zookeeper_path,
                                 my_replica_name = getReplicaName(),
                                 coordination,
                                 my_parts_backup_entries = std::move(parts_backup_entries),
                                 &backup_entries_collector]()
    {
        auto local_component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::post_collecting_task");
        Strings data_paths = coordination->getReplicatedDataPaths(my_zookeeper_path);
        std::vector<fs::path> data_paths_fs;
        data_paths_fs.reserve(data_paths.size());
        for (const auto & data_path : data_paths)
            data_paths_fs.push_back(data_path);

        Strings part_names = coordination->getReplicatedPartNames(my_zookeeper_path, my_replica_name);
        std::unordered_set<std::string_view> part_names_set{part_names.begin(), part_names.end()};

        for (const auto & part_backup_entries : my_parts_backup_entries)
        {
            if (part_names_set.contains(part_backup_entries.part_name))
            {
                for (const auto & [relative_path, backup_entry] : part_backup_entries.backup_entries)
                    for (const auto & data_path : data_paths_fs)
                        backup_entries_collector.addBackupEntry(data_path / relative_path, backup_entry);
            }
        }

        auto mutation_infos = coordination->getReplicatedMutations(my_zookeeper_path, my_replica_name);
        for (const auto & mutation_info : mutation_infos)
        {
            auto backup_entry = SharedMergeTreeMutationEntry::parse(mutation_info.entry, mutation_info.id).backup();
            for (const auto & data_path : data_paths_fs)
                backup_entries_collector.addBackupEntry(data_path / "mutations" / (mutation_info.id + ".txt"), backup_entry);
        }
    };

    backup_entries_collector.addPostTask(post_collecting_task);
}

void StorageSharedMergeTree::revalidateSnapshotLock(const SnapshotWrittenLock & lock, const zkutil::ZooKeeperPtr & raw_zookeeper) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::revalidateSnapshotLock");
    /// The guard's session, wrapped only for the forced session-loss failpoint; the wrapper shares the same Keeper session.
    auto zookeeper = std::make_shared<ZooKeeperWithFaultInjection>(raw_zookeeper);
    const fs::path table_path = zookeeper_path;

    /// S4 (a session loss during the revalidation, design 4.3): the next operation fails with ZSESSIONEXPIRED.
    fiu_do_on(FailPoints::smt_lightweight_snapshot_table_path_session_expired, { zookeeper->forceFailureBeforeOperation(); });

    SnapshotRevalidationCurrent current;

    /// 1. The lock parent is still the instance stage 2 created (only its czxid: concurrent snapshots of the same part add
    /// and remove children, which changes version/cversion without invalidating the parent — agy memo).
    Coordination::Stat parent_stat;
    current.parent_exists = zookeeper->exists(lock.parent_path, &parent_stat);
    current.parent_czxid = parent_stat.czxid;

    /// 2. Our own child: instance, version and data.
    Coordination::Stat child_stat;
    current.child_exists = zookeeper->tryGet(lock.child_path, current.child_data, &child_stat);
    current.child_czxid = child_stat.czxid;
    current.child_version = child_stat.version;

    /// 3. The Keeper node of the part directory on the shared disk (a concurrent removal/rebuild is caught by its czxid).
    Coordination::Stat dir_stat;
    current.part_dir_exists = zookeeper->exists(lock.part_dir_keeper_path, &dir_stat);
    current.part_dir_czxid = dir_stat.czxid;

    /// 4. The table's parts record: instance, version and the exact record text (the directory alone cannot prove the record).
    Coordination::Stat record_stat;
    current.parts_record_exists = zookeeper->tryGet(lock.parts_record_path, current.parts_record_text, &record_stat);
    current.parts_record_czxid = record_stat.czxid;
    current.parts_record_version = record_stat.version;

    /// 5. The structure version of the table (`metadata` node version). A missing node is a failure, not a match of version 0.
    Coordination::Stat metadata_stat;
    current.metadata_exists = zookeeper->exists(table_path / "metadata", &metadata_stat);
    if (current.metadata_exists)
        current.metadata_version = metadata_stat.version;

    /// 6. `alter_partition_version`: a concurrent partition command invalidates the snapshot (a missing node is a failure).
    Coordination::Stat apv_stat;
    current.apv_exists = zookeeper->exists(table_path / "alter_partition_version", &apv_stat);
    if (current.apv_exists)
        current.alter_partition_version = apv_stat.version;

    /// 7. The part must neither be covered by a drop range nor have an unapplied patch above it (design 4.3). A lightweight
    /// UPDATE publishes patch parts whose data version is above the base part; a snapshot must not reference a part whose
    /// semantics a concurrent patch is about to change while metadata / alter_partition_version / the parts record stay put.
    if (const auto part_info = MergeTreePartInfo::tryParsePartName(lock.part_name, format_version))
    {
        current.drop_range_covers = ReduceBlockingPartsTask::coveredByDropRange(*this, zookeeper->getKeeper(), *part_info);
        current.unapplied_patch = hasUnappliedPatch(lock.partition_id, part_info->getDataVersion(), zookeeper->getKeeper());
    }

    /// 8. A concurrent DROP TABLE must not commit a snapshot of the table being removed.
    current.table_dropped = zookeeper->exists(table_path / "dropped");

    switch (computeSnapshotRevalidationFailure(lock, current))
    {
        case SnapshotRevalidationFailure::None:
            return;
        case SnapshotRevalidationFailure::ParentInstance:
            throw Exception(ErrorCodes::ABORTED,
                "The snapshot lock parent of part {} was removed and created again; not committing", lock.part_name);
        case SnapshotRevalidationFailure::Child:
            throw Exception(ErrorCodes::ABORTED,
                "The snapshot lock of part {} was changed concurrently; not committing", lock.part_name);
        case SnapshotRevalidationFailure::PartDir:
            throw Exception(ErrorCodes::ABORTED,
                "The directory of part {} was removed or replaced concurrently; not committing", lock.part_name);
        case SnapshotRevalidationFailure::PartsRecord:
            throw Exception(ErrorCodes::ABORTED,
                "The parts record of part {} was changed concurrently; not committing", lock.part_name);
        case SnapshotRevalidationFailure::Metadata:
            throw Exception(ErrorCodes::ABORTED,
                "The structure of table {} changed during the snapshot; not committing", getStorageID().getNameForLogs());
        case SnapshotRevalidationFailure::AlterPartitionVersion:
            throw Exception(ErrorCodes::ABORTED,
                "A partition command changed table {} during the snapshot; not committing", getStorageID().getNameForLogs());
        case SnapshotRevalidationFailure::DropRange:
            throw Exception(ErrorCodes::ABORTED,
                "Part {} is covered by a drop range now; not committing", lock.part_name);
        case SnapshotRevalidationFailure::UnappliedPatch:
            throw Exception(ErrorCodes::ABORTED,
                "Part {} has an unapplied patch now; not committing", lock.part_name);
        case SnapshotRevalidationFailure::TableDropped:
            throw Exception(ErrorCodes::ABORTED,
                "Table {} is being dropped concurrently; not committing", getStorageID().getNameForLogs());
    }
}

bool StorageSharedMergeTree::hasUnappliedPatch(const String & partition_id, Int64 data_version, const zkutil::ZooKeeperPtr & zookeeper) const
{
    /// The same Keeper judgment as SharedMergeTreePartCheckThread::countUnappliedPatches / assertNoPatchesForSources: a patch
    /// part above the base part (a patch partition of the same original partition, with a data version above the base part's).
    const fs::path parts_root = fs::path(zookeeper_path) / "parts";

    Strings parts_root_children;
    const auto root_code = zookeeper->tryGetChildren(parts_root, parts_root_children);
    if (root_code == Coordination::Error::ZNONODE)
        return false;
    if (root_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(root_code, parts_root);

    for (const String & patch_partition : parts_root_children)
    {
        if (!isPatchPartitionId(patch_partition) || getOriginalPartitionIdOfPatch(patch_partition) != partition_id)
            continue;
        Strings names;
        const auto code = zookeeper->tryGetChildren(parts_root / patch_partition, names);
        if (code == Coordination::Error::ZNONODE)
            continue;   /// The patch partition is gone.
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, parts_root / patch_partition);
        for (const String & name : names)
        {
            if (MergeMutateIntention::isIntention(name))
                continue;
            const auto patch_info = MergeTreePartInfo::tryParsePartName(name, format_version);
            if (patch_info && !patch_info->isFakeDropRangePart() && patch_info->getDataVersion() > data_version)
                return true;
        }
    }
    return false;
}

void StorageSharedMergeTree::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    if (restorer.getRestoreSettings().mount_readonly_parts_from_snapshot)
    {
        mountPartsFromBackup(restorer, data_path_in_backup, partitions);
        return;
    }
    /// In every mode of `create_table`: a RESTORE without the setting never creates such a table, but it can create another replica.
    if (isSnapshotMount())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table {} mounts the parts of a lightweight snapshot, no other data can be restored to it", getStorageID().getNameForLogs());
    /// As MergeTreeData::restoreDataFromBackup.
    if (isReadonlyBySetting() && restorer.getRestoreSettings().create_table != RestoreTableCreationMode::kCreate)
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table is in readonly mode: RESTORE adds data to a table with `table_readonly` only if it creates the table, "
            "with the setting `create_table = 'create'`");
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::restoreDataFromBackup");
    if (!restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable(zookeeper_path))
    {
        /// Another replica is already restoring the data of this table: this one gets it later through the shared tree.
        return;
    }

    if (!restorer.isNonEmptyTableAllowed())
    {
        bool empty = !getTotalActiveSizeInBytes();
        if (empty)
        {
            /// This replica may not have loaded the parts yet (or may lag): the emptiness of a shared table is decided by the
            /// shared set of parts in Keeper, not by the local active size. Fail closed: only "no node" means no parts; any
            /// other Keeper error (a lost connection, a timeout) fails the RESTORE instead of letting it write into a table
            /// that may not be empty.
            auto zookeeper = getZooKeeper();
            auto list = [&](const String & path, Strings & children)
            {
                const auto code = zookeeper->tryGetChildren(path, children);
                if (code == Coordination::Error::ZNONODE)
                    return false;
                if (code != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(code, path);
                return true;
            };
            Strings partitions_in_keeper;
            if (list(fs::path(zookeeper_path) / "parts", partitions_in_keeper))
            {
                for (const auto & partition_id : partitions_in_keeper)
                {
                    Strings names;
                    if (!list(fs::path(zookeeper_path) / "parts" / partition_id, names))
                        continue;   /// The partition went away meanwhile.
                    if (std::ranges::any_of(names, [&](const String & name)
                    {
                        if (MergeMutateIntention::isIntention(name))
                            return false;
                        auto info = MergeTreePartInfo::tryParsePartName(name, format_version);
                        return info && !info->isFakeDropRangePart();
                    }))
                    {
                        empty = false;
                        break;
                    }
                }
            }
        }
        auto backup = restorer.getBackup();
        if (!empty && backup->hasFiles(data_path_in_backup))
            RestorerFromBackup::throwTableIsNotEmpty(getStorageID());
    }

    restorePartsFromBackup(restorer, data_path_in_backup, partitions);
}

void StorageSharedMergeTree::attachRestoredParts(MutableDataPartsVector && parts, const std::optional<ZooKeeperRetriesInfo> &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::attachRestoredParts");
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    /// Each restored part is already a committed directory `tmp_restore_{name}-{rand}` (no active transaction, so it cannot go
    /// through SharedMergeTreeSink::commitPart / tryCommitTransaction): publish it through the shared ATTACH path - a new block
    /// number, the directory moved under it in one disk transaction, the record, the notifications and the lock removal in one
    /// Keeper multi. The publish stage is the same as ATTACH PART; only the inputs differ.
    std::set<String> partition_ids;
    for (auto & part : parts)
    {
        /// The path of the temporary directory as the shared disk's metadata storage names it (relative to the disk root,
        /// like the detached/ directories of ATTACH PART); the disk root prefix of getFullPath() is not part of the Keeper
        /// path.
        const String source_dir = part->getDataPartStorage().getRelativePath();
        auto published = attachSharedPart(
            "RESTORE PART " + part->name, source_dir, part->name, part->info.getPartitionId(), metadata_snapshot, /*query_context=*/ nullptr);
        partition_ids.insert(part->info.getPartitionId());
        /// The temporary directory has a random name only this RESTORE knows: nobody else may consume it. Gone means the
        /// restore cannot be completed, never "attached by someone else" as for a plain ATTACH.
        if (!published)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "Cannot restore part {} of table {}: its temporary directory {} is not there any more",
                part->name, getStorageID().getNameForLogs(), source_dir);
    }

    /// The restored parts are visible on this replica at once; the other replicas catch up in the background. A failure is an error
    /// of the RESTORE, also of one that runs in a DDL task: the data are there, but this replica does not show them.
    finishCommitted("RESTORE of table " + getStorageID().getNameForLogs(), /*query_context=*/ nullptr, /*database_ddl_committed=*/ false,
        /*is_restore=*/ true, [&] { triggerAfterPartitionCommand(); },
        [&] { waitForPartitionCommand(/*cross_table_command=*/ false, partition_ids, /*query_context=*/ nullptr); });
}

}

#endif
