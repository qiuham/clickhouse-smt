#pragma once

#include <Backups/SnapshotCommon.h>
#include <Common/AggregatedMetrics.h>
#include <Common/ActionBlocker.h>
#include <Interpreters/SharedCatalog/SharedCatalogReplicaGroupSettings.h>
#include <Storages/MergeTree/AsyncBlockIDsCache.h>
#include <Storages/MergeTree/EphemeralLockInZooKeeper.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/ReplicatedTableStatus.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/SharedMergeTree/MergeCoordinator.h>
#include <Storages/SharedMergeTree/MergeMutateIntention.h>
#include <Storages/SharedMergeTree/ReduceBlockingPartsTask.h>
#include <Storages/SharedMergeTree/MergeWorker.h>
#include <Interpreters/SharedCatalog/SharedCatalogTable.h>
#include <Storages/SharedMergeTree/OutdatedPartsQuorumThread.h>
#include <Storages/SharedMergeTree/PartsKillerThread.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartCheckThread.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsRemover.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.h>
#include <Storages/SharedMergeTree/SharedMergeTreeCacheWarmer.h>
#include <Storages/SharedMergeTree/SharedMergeTreeReplicaSet.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRestartingThread.h>
#include <Storages/SharedMergeTree/SharedMergeTreeWriteBarrier.h>
#include <Storages/TableZnodeInfo.h>
#include <Parsers/SyncReplicaMode.h>
#include <Common/CurrentMetrics.h>
#include <Common/EventNotifier.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <chrono>
#include <deque>
#include <expected>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <string_view>


namespace zkutil
{
    class EphemeralNodeGuard;
}

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeOutdatedPartsInKeeper;
    extern const Metric SharedMergeTreeCondemnedPartsInKeeper;
    extern const Metric SharedMergeTreeBrokenCondemnedPartsInKeeper;
}

namespace DB
{

class CommittedSteps;
class DatabaseDDLOperations;
class ASTCreateQuery;
class SnapshotCommitMutexGuard;
class SnapshotMountHolders;
struct SnapshotMountProvenance;
class SnapshotMountUnavailable;
enum class ReplayConstructionState : UInt8;
using SnapshotMountProvenancePtr = std::shared_ptr<const SnapshotMountProvenance>;
class IBackup;
class IDatabase;
enum class LoadStatus : uint8_t;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/// Whether `relative_path` (a file of a part, relative to its directory; of a projection: relative to the part with the
/// projection directory) is one of the in-memory metadata / index files that loadColumnsChecksumsIndexes() reads. These are
/// fetched from a peer (step 11); everything else (the column data, the marks, the skip indexes, the statistics, a file not
/// known here) is read from the shared disk. The sender and the receiver of the peer fetch both use it.
bool isPartInMemoryDataFile(const String & relative_path);

/// G09 (design 5.x): the pure decision of the postpone registry — whether a locally merged part is still postponed, and for
/// how long (in milliseconds), from the raw inputs. Extracted for the gtest; the storage method wraps it with the settings,
/// the registry and the partition czxid of the view. Time stays in UInt64 milliseconds: a huge `ms` is never turned into a
/// chrono duration (which could overflow).
inline std::optional<UInt64> computeRemainingPostponeMs(
    UInt64 ms, UInt64 rows_threshold, size_t rows, int64_t recorded_partition_czxid, int64_t current_partition_czxid,
    const std::chrono::steady_clock::time_point & finished, const std::chrono::steady_clock::time_point & now)
{
    if (ms == 0 || rows < rows_threshold || recorded_partition_czxid != current_partition_czxid)
        return std::nullopt;
    const UInt64 elapsed_ms = now > finished
        ? static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(now - finished).count())
        : 0;
    if (elapsed_ms >= ms)
        return std::nullopt;
    return ms - elapsed_ms;
}

/// G11 (design 3.x): the name of the replica flag a running snapshot cleaner advertises. Its existence as an ephemeral child
/// `replicas/{r}/flags/snapshot_cleaner_enabled` is the advertisement (the value is the replica's `active_node_identifier`,
/// the same value as `is_active`), mirroring ReplicatedMergeTree's `flags/force_restore_data` child-node layout. The `flags`
/// node itself is only ever created empty; its text value is never written.
constexpr std::string_view REPLICA_FLAG_SNAPSHOT_CLEANER = "snapshot_cleaner_enabled";

/// G11: what the periodic reconciliation of the `flags` subtree must do for this replica.
enum class ReplicaFlagsAdvertisementAction : uint8_t
{
    None,      /// The advertisement already matches the source of truth.
    Create,    /// The cleaner is enabled and there is no advertisement.
    Remove,    /// The cleaner is disabled (or the node is ours but stale) and the node is ours to remove.
    Replace,   /// The cleaner is enabled, the node is ours, but its value is not ours: remove and re-create it.
    Skip,      /// The node exists but is not owned by this session (another ephemeral, or a persistent leftover): leave it alone.
};

/// G11: the pure decision of the replica flags advertisement, extracted for the gtest. `expected` is the single source of
/// truth (the server-level `snapshot_cleaner_period != 0`); `node_exists`/`node_value`/`node_owner` are what the own
/// `flags/snapshot_cleaner_enabled` node actually is now; `client_id` is this session and `identifier` the value this session
/// writes. A node is only counted as a valid advertisement of ours when both its owner and its value are ours; a node of
/// another owner is never touched (neither removed nor created over).
inline ReplicaFlagsAdvertisementAction computeReplicaFlagsAdvertisementAction(
    bool expected, bool node_exists, std::string_view node_value, int64_t node_owner, int64_t client_id, std::string_view identifier)
{
    if (!node_exists)
        return expected ? ReplicaFlagsAdvertisementAction::Create : ReplicaFlagsAdvertisementAction::None;
    if (node_owner != client_id)
        return ReplicaFlagsAdvertisementAction::Skip;
    if (node_value != identifier)
        return expected ? ReplicaFlagsAdvertisementAction::Replace : ReplicaFlagsAdvertisementAction::Remove;
    return expected ? ReplicaFlagsAdvertisementAction::None : ReplicaFlagsAdvertisementAction::Remove;
}

/// G11: whether the own `flags` subtree advertises the snapshot cleaner now.
inline bool replicaFlagsAdvertisesSnapshotCleaner(const Strings & flags_children)
{
    return std::find(flags_children.begin(), flags_children.end(), String(REPLICA_FLAG_SNAPSHOT_CLEANER)) != flags_children.end();
}

/// G11: the first child of `flags` that is not a known replica flag; nullopt when every child is known. `dropReplica` refuses to
/// remove the replica (and thus the table) when this is engaged: removing only what it knows would leave a half-removed replica,
/// which would block the re-creation of the same name and the cleanup of the last replica.
inline std::optional<String> replicaFlagsUnknownChild(const Strings & flags_children)
{
    for (const auto & child : flags_children)
        if (child != REPLICA_FLAG_SNAPSHOT_CLEANER)
            return child;
    return std::nullopt;
}

/** SharedMergeTree: all replicas share one copy of the data on a disk of type `s3_with_keeper` (the files of the parts are
  * Keeper nodes of the disk, see MetadataStorageFromKeeper) and one set of parts in Keeper. It is ReplicatedMergeTree without
  * the replication log: a part is published by one Keeper multi that contains both the file nodes of the part (the disk
  * transaction) and the records of the table (the `additional_requests` of MetaInKeeperCommitOptions).
  *
  * Keeper layout of the table ({table} = zookeeper_path, by default /clickhouse/tables/{uuid}/{shard}):
  *   metadata, columns                 the structure of the table; the version of `metadata` is the metadata version
  *   path_on_disk                      the directory of the table on the shared disk
  *   replicas                          its version is increased every time a replica is activated
  *   replicas/{r}/{host, flags, metadata_version, mutations_pointer, creator_info}, replicas/{r}/is_active (ephemeral)
  *   block_numbers/{partition}/block-NNNNNNNNNN   block number locks (ephemeral, data: CommittingBlock)
  *   parts                             the partitions; parts/{partition}/<part name> is an active part with its attributes
  *   virtual_parts                     every multi that changes a part record sets it, to notify the other replicas
  *   deduplication_hashes              unified deduplication hashes of inserts (sync and async), value: the part name
  *   memo_ids/{bucket}/<memo id>       one per published insert or patch multi, value: the (first) part name; it decides an unknown outcome
  *   alter_history                     up to which structure version the entries of the ALTERs may be gone (SharedMergeTreeAlterHistory)
  *   snapshot_mount                    the table mounts the parts of a lightweight snapshot (SharedMergeTreeSnapshotMount.cpp)
  *   mutations, lightweight_updates, alter_partition_version, outdated_parts, condemned_parts, snapshot_parts,
  *   parts_update_leaders, merge_coordinator    used by merges, mutations, partition commands and part removal
  */
class StorageSharedMergeTree final : public MergeTreeData
{
public:
    using ReplicatedStatus = ReplicatedTableStatus;

    StorageSharedMergeTree(
        const TableZnodeInfo & zookeeper_info_,
        LoadingStrictnessLevel mode,
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata_,
        ContextMutablePtr context_,
        const String & date_column_name,
        const MergingParams & merging_params_,
        std::unique_ptr<MergeTreeSettings> settings_,
        const SnapshotMountProvenancePtr & snapshot_mount_provenance = nullptr,
        /// The CREATE was executed by another replica of the Replicated database before.
        bool is_ddl_replay = false,
        /// Only for a table of a Shared database.
        SharedCatalogTablePtr catalog_table_ = nullptr,
        /// The same: `settings_` have them already, as opposed to `metadata_`.
        SettingsChanges local_group_settings_overrides_ = {});

    ~StorageSharedMergeTree() override;

    std::string getName() const override { return "Shared" + merging_params.getModeName() + "MergeTree"; }

    /// The shared identifier of the table across replicas (MergeTreeData.h, as StorageReplicatedMergeTree): the UUID that
    /// names the shared directory (`path_on_disk` = `shared_merge_tree/{uuid}/`); empty until the shared directory is known.
    String getTableSharedID() const override;

    bool supportsParallelInsert() const override { return true; }
    bool supportsReplication() const override { return true; }
    bool supportsDeduplication() const override { return true; }
    bool isSharedStorage() const override { return true; }
    bool storesMetadataVersionInPartAttributes() const override { return true; }
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;

    /// The policy in the settings, but only while it has the one disk of this table; otherwise the last one that had.
    StoragePolicyPtr getStoragePolicy() const override;

    /// The settings a query gives to the table, checked for a new definition (CREATE, a full ATTACH) and by ALTER ... SETTING.
    /// Never for a stored definition. `old_settings`: null for a new definition. `stated`: the settings the query itself
    /// names, not the defaults of the server.
    static void checkNewSettings(
        const MergeTreeSettings & new_settings, const MergeTreeSettings * old_settings,
        const SettingsChanges & stated, const ContextPtr & local_context);

    void startup() override;
    void flushAndPrepareForShutdown() override;
    void shutdown(bool is_drop) override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    /// Whole-table column statistics consult the same active parts as totalRows, honoring `select_sequential_consistency`
    /// (as StorageReplicatedMergeTree).
    DataPartsVector getActivePartsForColumnDefaultnessStats(ContextPtr query_context) const override;

    void drop() override;
    /// The early, synchronous DROP/TRUNCATE gate (design 4.7, agy P0.3): InterpreterDropQuery calls this before
    /// flushAndShutdown()/detaching the table, so a live snapshot lock refuses the operation while the table is still intact
    /// and queryable. It reads the lock tree without the commit mutex; the atomic gate in `drop()` stays authoritative.
    void checkTableCanBeDropped(ContextPtr query_context) const override;
    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;
    /// As StorageReplicatedMergeTree: a Keeper path built from the `{database}` / `{table}` (or `{uuid}`) macros forbids the
    /// renames that would make the path inconsistent with the table name (the hook of DatabaseAtomic and of rename()).
    void checkTableCanBeRenamed(const StorageID & new_name) const override;

    /// CHECK TABLE (stateless fix plan item 3), as StorageReplicatedMergeTree: the list of parts (a partition, one part, or
    /// the whole table), then one part per call. Only reports; the background part check thread is a later line.
    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr context) override;
    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override;

    void getStatus(ReplicatedStatus & res, bool with_zk_fields = true);

    zkutil::ZooKeeperPtr getZooKeeper() const;
    zkutil::ZooKeeperPtr getZooKeeperIfTableShutDown() const;
    /// For the reads that decide an unknown outcome (after the session fence), and the resend of a partition command that
    /// they proved not committed.
    zkutil::ZooKeeperPtr getZooKeeperAfterFence() const;
    String getZooKeeperPath() const { return zookeeper_path; }
    String getReplicaName() const { return replica_name; }
    bool isTableReadOnly() const { return is_readonly; }
    /// The number of partitions the last listing (or leader snapshot) had, without the patch partitions; empty before the
    /// first listing (the async metrics do not count a table that knows nothing yet).
    std::optional<size_t> getNumberOfPartitionsInKeeper() const { return parts_updater.getNumberOfPartitionsInKeeper(); }
    SharedMergeTreePartsUpdater::DanglingPartsMetrics getDanglingPartsMetrics() const { return parts_updater.getDanglingPartsMetrics(); }
    /// The setting `table_readonly`: as StorageMergeTree, no foreground modifications and no merges or mutations. A table that mounts
    /// a snapshot is always like that.
    bool isReadonlyBySetting() const;
    Int32 getMinMetadataVersionOfLocalParts() const;
    /// Neither the replica nor the table (the setting) is readonly.
    void assertNotReadonly() const;
    /// The table in Keeper mounts the parts of a lightweight snapshot, which are in the directory of another table (6c). Known
    /// after `{table}/path_on_disk` was read, that is, before any part is loaded or written.
    bool isSnapshotMount() const { return is_snapshot_mount; }
    /// The directory with the parts, in the form of `relative_data_path`. For a table that mounts a snapshot it is the directory of the
    /// source table: only for reading, for the caches, and as the source of hard links (replacePartitionFrom). Everything the table writes or removes is in its own directory.
    String getPartsRootOnDisk() const;
    String getSchemaCacheNamespace() const override;
    void assertCanBeSourceOfPartitionCommands(const MergeTreeData & target) const override;
    bool arePartsLoadedOnce() const { return parts_loaded_once; }

    /// Creates block_numbers/{p} and parts/{p} if they are not there.
    void createPartitionIfNotExists(const String & partition_id, const ZooKeeperWithFaultInjectionPtr & zookeeper) const;
    /// Block number locks: `{table}/block_numbers/{partition_id}/block-`. Creates the partition (block_numbers/{p} and
    /// parts/{p}) on first use, as StorageReplicatedMergeTree::allocateBlockNumber does. Returns a lock without a number (with the
    /// conflict path) if one of `deduplication_paths` exists.
    EphemeralLockInZooKeeper allocateBlockNumber(
        const String & partition_id,
        const ZooKeeperWithFaultInjectionPtr & zookeeper,
        const std::vector<String> & deduplication_paths,
        const String & lock_data) const;

    /// The block number lock of a patch partition (design 5.9): creates only block_numbers/patch-…, never parts/patch-… — the
    /// parts directory of a patch partition is created by the publish multi together with Set parts/{orig}, so that a reader
    /// watching the original partition notices the new patch partition (agy M3.3).
    EphemeralLockInZooKeeper allocatePatchBlockNumber(
        const String & patch_partition_id,
        const ZooKeeperWithFaultInjectionPtr & zookeeper,
        const std::vector<String> & deduplication_paths,
        const String & lock_data) const;

    /// Loads the active part `part_name` from the shared tree and adds it to the working set, unless the part (or a part that
    /// covers it) is there already. `record` is the value of parts/{partition}/<part name>.
    /// Returns whether the part (or a part that covers it) is active now.
    bool loadSharedPart(const String & part_name, const String & record, int64_t record_czxid, int64_t partition_czxid = 0);
    /// Builds a part object of the shared tree and loads its metadata (not its data). `metadata_cache_updated`: a metadata
    /// hint or a peer fetch already installed the disk metadata cache of this part (step 11). `partition_czxid` is the
    /// czxid of the `parts/<partition>` node and `record_czxid` of the part record; both feed the G05 local part identity.
    MutableDataPartPtr loadSharedPartObject(const String & part_name, const String & record, bool metadata_cache_updated = false,
        const std::map<String, String> * file_content_overrides = nullptr, int64_t partition_czxid = 0, int64_t record_czxid = 0,
        const PartFetchMetadataResult * peer_metadata = nullptr);
    /// Adds `to_add` (loaded from the shared tree) and makes `to_remove` Outdated, under one lock.
    /// `to_replace` (only the parts updater, which has just checked the state of the partition): the parts of an older instance of
    /// the partition. The new parts can have their names, also the names of outdated ones.
    void switchSharedParts(MutableDataPartsVector & to_add, const DataPartsVector & to_remove, const DataPartsVector * to_replace = nullptr);
    void forgetPartUnlocked(const DataPartPtr & part, DataPartsLock & parts_lock);
    /// Forgets (in memory only) the Outdated parts older than `old_parts_lifetime`.
    void forgetOldOutdatedParts();

    /// The Shared Catalog has lost its session, and with it the right to the replica name: another server may take it at any moment. Whatever
    /// the session of the table itself is, the table is partially shut down when this returns, and stays so until the name is restored.
    void onReplicaNameLost();
    void onReplicaNameRestored();
    /// The definition in the Shared Catalog was changed, or the settings that the replica group of this server has instead of the ones in it:
    /// takes the settings and the comment from there, and what depends on the settings. The structure follows Keeper by itself (applyStructure).
    /// Returns false if the lock of ALTER is taken for longer than the timeout.
    bool tryApplyCatalogDefinition(
        const ASTCreateQuery & definition, const SettingsChanges & group_settings, const Poco::Timespan & lock_timeout);
    SettingsChanges getLocalGroupSettings() const override;
    /// All settings of a table in the Shared Catalog that has these ones, on a server with the configuration of this one.
    static std::unique_ptr<MergeTreeSettings> makeCatalogTableSettings(const SettingsChanges & changes, const ContextPtr & query_context);
    /// Throws if a table with these settings in its definition could not work in one of the replica groups.
    static void checkCatalogTableSettings(
        const SettingsChanges & definition_settings, const ReplicaGroupSettings & groups, const ContextPtr & query_context);

    ActionLock getActionLock(StorageActionBlockType action_type) override;
    void onActionLockRemove(StorageActionBlockType action_type) override;

    /// SYSTEM SYNC REPLICA (design 5.13). `timeout_ms`: of the whole command, 0 is no limit.
    void syncReplica(SyncReplicaMode mode, const std::unordered_set<String> & source_replicas, UInt64 timeout_ms);

    /// `select_sequential_consistency = 1` (design 5.13): Keeper sync, read the shared water mark, then bring the local view up
    /// to it (backoffs are the official settings). Throws UNFINISHED when the view cannot catch up; refuses on a readonly replica.
    void syncForSequentialConsistency(ContextPtr query_context) const;
    /// `query`: the query that waits, may be empty.
    void syncForSequentialConsistency(const Settings & settings, const QueryStatusPtr & query) const;
    /// Step 11 metadata hint (design 5.4): asks an active peer of this table for the serialized disk metadata cache of the
    /// part (no Keeper read on the peer), validates the part record instance and source generation, and installs it with the
    /// monotonic cache rules. Returns whether the hint was loaded (the caller then skips updateCache from Keeper).
    bool tryLoadMetadataCacheHint(
        const String & partition_id, const String & part_name, const String & record_value, int64_t record_czxid);
    /// Step 11 peer fetch (design 5.4), G13: fetches the in-memory metadata, index granularity and Packed archive info
    /// of a part from an active replica. `fetch_strategy` from the G12 selection layer picks the candidate order; the
    /// safety checks are the same (active source with the matching generation, the same local record instance).
    /// Returns whether a complete in-memory response was received (not yet counted as a peer load; loadPart counts it
    /// after the part is loaded successfully and falls back to the shared disk on any error).
    bool tryFetchPartMetadataFromPeers(
        const String & partition_id, const String & part_name, const String & record_value, int64_t record_czxid,
        SharedMergeTreeFetchStrategy fetch_strategy, bool startup, PartFetchMetadataResult & result);
    /// Whether the peer fetch is even attempted for a load: the settings `..._from_replicas` and `..._from_replicas_on_startup`.
    /// The one place that decides it, used by the updater to tell "peer" from "disk" in the fetch source.
    bool shouldTryFetchPartMetadataFromPeers(bool startup) const;
    /// The remote wait of design 5.7 (a data change, OPTIMIZE or a partition command with `= 2/3`): first the caller proves the
    /// shared state is done, then waits until the target replicas applied the given publish points (the zxids of `parts/{p}`
    /// and the `virtual_parts` mzxid read from Keeper).
    void waitForReplicasToSeeParts(
        const std::map<String, int64_t> & partition_targets, int64_t target_view_zxid, UInt64 sync_level, ContextPtr query_context) const;
    /// SYSTEM RESTART REPLICA (design 5.11.8): partialShutdown + re-activate + a complete update, not detach+attach.
    void restartReplica(ContextPtr query_context);
    /// SYSTEM WAIT LOADING PARTS (design 7.1): the base async loader is not the SMT loader; wait for the startup loading of the
    /// parts updater to finish once, on top of the base wait. Cancellable via `query_context`.
    void waitLoadingParts(ContextPtr query_context);

    /// Releases a block number lock as the instance (czxid, owner session); if Keeper cannot be asked now, keeps it and
    /// retries (a live session would keep the lock forever, and partition commands wait for it).
    void releaseBlockNumberLock(const String & path, int64_t czxid, int64_t owner);
    /// Returns whether no lock is left to release.
    bool retryPendingLockReleases();
    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;
    /// Adds a part of an insert that is already in its final directory (in the disk transaction) to the working set.
    bool addPartUnderFinalName(MutableDataPartPtr & part, Transaction & transaction);
    /// Loads the part as loadSharedPart() does, reading its record from Keeper; nothing if the part is not active in Keeper.
    bool loadSharedPartFromKeeper(const String & part_name);

    /// The only disk of the table: its files are Keeper nodes in the same Keeper as the table.
    DiskPtr getSharedDisk() const;
    /// Recursively invalidates the disk metadata cache under `path` (a deleted / replaced part, a new structure, a lost
    /// session; step 11 metadata hints).
    void invalidateMetadataCache(const String & path, bool recursive) const;
    /// A CheckStat request that compares only the given fields (-1: not compared).
    static Coordination::RequestPtr makeCheckStatRequest(
        const String & path, int32_t version, int64_t czxid, int64_t ephemeral_owner = -1, int32_t cversion = -1);

    /// The write barrier of the instance of the table this server works with: goes into every multi that writes under `{table}`.
    SharedMergeTreeWriteBarrier getWriteBarrier() const;

    /// Re-validates one part lock written for a lightweight snapshot, immediately before the commit (design 4.3). Runs on the
    /// guard's Keeper session (`zookeeper`, the same one that wrote the lock and holds the `commit_mutex`/`in_progress`
    /// markers). Throws on the first failed check; the guard then rolls the locks back and no committed marker is written.
    void revalidateSnapshotLock(const SnapshotWrittenLock & lock, const zkutil::ZooKeeperPtr & zookeeper) const;
    /// An INSERT or a patch of a lightweight update made with this structure version can not be published any more.
    [[noreturn]] static void throwStructureChangedDuringUpdate();
    [[noreturn]] static void throwStructureTooOld(Int32 metadata_version, const SharedMergeTreeAlterHistory & history);

    /// The value of parts/{partition}/<part name>: the attributes of the part (design 3.4; the text format is [inferred]).
    struct PartRecord
    {
        Int32 metadata_version = 0;
        /// The intention that locks the part as a source (design 5.5), or empty.
        String locked_by;
        /// For the result of a merge: the intention and the commit attempt that published it.
        String merged_by;
        String attempt;
        /// For the result of a merge: the replica that made it and has its metadata in memory (a hint for the peer fetch, extra data).
        String merged_on;
        /// G05: unique id of this record creation (written by inserts and merges), an immutable part-record identity.
        String generation;
        /// G05 (`prefer_warmed_unmerged_parts_seconds`): the exact sources of a pure merge result. The lists are parallel.
        Strings merge_sources;
        Strings merge_source_generations;
        Strings merge_source_record_czxids;
        /// The czxid of `parts/<partition>` when the merge result was published; not the `block_numbers` instance.
        Int64 merge_sources_instance = 0;

        /// `with_extra_data` false writes the old format: required columns only, no G05 identities/sources.
        String toString(bool with_extra_data) const;
        static PartRecord parse(const String & value);
    };

    /// A read (of a query or a merge) or CHECK TABLE could not read the files of a loaded part: SharedMergeTreePartCheckThread decides
    /// whether it is damaged. There is no other copy to take it from, as ReplicatedMergeTree does.
    void reportBrokenPart(DataPartPtr data_part) const override;

    /// G13: whether the loaded part object is proven to be the record instance `record_czxid` of `part_name`.
    bool partObjectMatchesRecord(
        const DataPartPtr & part, const String & partition_id, const String & part_name,
        int64_t record_czxid, const PartRecord & record) const;

    /// Whether new Keeper part records and committing block locks carry the optional extra data.
    bool writesKeeperPartsExtraData() const;
    /// A new PartRecord::generation; empty if the extra data are not written.
    String makePartGeneration() const;
    /// The data of a block number lock: the op under extra data, empty otherwise. The op of a lightweight update is always written: a
    /// concurrent update must tell it from the writes and mutations it waits for.
    String committingBlockLockData(CommittingBlock::Op op) const;

    /// The partition commands of one ALTER. An error after one of them was committed says so (CommittedStatement.cpp).
    Pipe alterPartition(const StorageMetadataPtr & metadata_snapshot, const PartitionCommands & commands, ContextPtr query_context) override;
    /// A task of a Replicated database is committed together with the statement, by one multi: such a statement can publish only
    /// once. Refused before anything is committed.
    void checkAlterPartitionIsPossible(const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot,
        const Settings & settings, ContextPtr local_context) const override;

    /// What follows a proven commit. `update_state`: the locks, the notes of this replica; its failure is an error always.
    /// `wait_until_visible` (may be empty): the data are committed, only this replica (or the others) may not show them yet; not an
    /// error of a task of a Replicated database that was committed with the statement. `is_restore`: an error always.
    void finishCommitted(const String & what, const ContextPtr & query_context, bool database_ddl_committed, bool is_restore,
        const std::function<void()> & update_state, const std::function<void()> & wait_until_visible) const;
    /// In a catch block, at the entry of a statement: rethrows the error. For a task of a Replicated database on another replica
    /// than the initial one, never with a code that makes DDLWorker execute the same task object again.
    [[noreturn]] static void leaveDatabaseTask(const ContextPtr & query_context, bool committed);
    /// The statement ends without a change of the table: its task is finished here, not by DDLWorker, which does not check that the
    /// operations are complete.
    void commitDatabaseDDLAlone(DatabaseDDLOperations & database_ddl);

    /// The nodes of the partitions as they are now, after a change of them: see SharedMergeTreePartsUpdater::areApplied.
    struct PartitionTargets
    {
        int64_t view_zxid = 0;
        std::map<String, int64_t> partitions;
    };
    PartitionTargets readPartitionTargets(const std::set<String> & partition_ids) const;
    bool hasActivePartsInPartition(const String & partition_id) const;

    /// The local active parts, as StorageMergeTree (server asynchronous metrics call these for every MergeTreeData); the counts
    /// honor `select_sequential_consistency` as StorageReplicatedMergeTree does (design 5.13, R:6410-6440).
    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override;
    std::optional<UInt64> totalRowsByPartitionPredicate(const ActionsDAG & filter, ContextPtr query_context) const override;

    /// The "too many parts" counter of inserts: with `shared_merge_tree_use_too_many_parts_count_from_virtual_parts` the count
    /// comes from the shared set of parts (the virtual parts), not from the local parts (setting text).
    std::pair<size_t, size_t> getMaxPartsCountAndSizeForPartition() const override;

    /// Merges (design 5.5, way A).
    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context) override;
    bool scheduleDataProcessingJob(BackgroundJobsAssignee & assignee) override;
    /// Whether another merge may be claimed: fewer than getMaxMergeTasks() claimed or executing.
    bool canClaimMoreMerges() const;
    /// The merges this replica may hold at once, the same bound for way A and for way B (what a worker reports, and the base of
    /// `merges_prepare_count = auto`): the size of the merge pool of the server.
    size_t getMaxMergeTasks() const;
    size_t getClaimedAndRunningMerges() const;
    /// G09 (design 5.x): whether the part `name` of `partition_id` (a result this replica merged recently) is still in its
    /// postpone window. The instance of the partition must match (its czxid in the current view), so a DROP and re-CREATE of
    /// the partition does not postpone the new part. Public, const, never throws: the collector and the worker call it (they
    /// are not friends of the storage). When it is in the window, `out_remaining_ms` gets the time left in milliseconds.
    bool remainingPostponeForLocallyMergedPart(const String & partition_id, const String & name, UInt64 & out_remaining_ms) const;
    /// Way B (design 5.5): the election, the coordinator and the worker run if `shared_merge_tree_enable_coordinated_merges`
    /// or `shared_merge_tree_activate_coordinated_merges_tasks` (the name is official, casa_del_dolor/dolor.py).
    bool isCoordinatedMergesTasksActivated() const;
    void enqueueClaimedMerge(ClaimedIntentionPtr claimed, bool front = false);
    /// Reads an intention of `{table}/parts/{partition}` and its sources (their versions where they are locked by it).
    std::optional<IntentionState> readIntentionState(const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, const String & result_name) const;
    /// Gives an intention up as the instance in `state` (design 5.5, the destructor of MergeMutateIntention): one multi that
    /// removes it and unlocks its sources; on a conflict it is read again and released only if it is still the same instance
    /// and version (only the sources changed); on an unknown outcome or a Keeper error it is kept to be released by the merge
    /// selecting task. Never throws.
    void releaseIntention(const IntentionState & state) noexcept;
    void retryPendingIntentionReleases();
    void registerLiveIntention(const String & id);
    void unregisterLiveIntention(const String & id);
    bool isLiveIntention(const String & id) const;
    Strings getActiveReplicas(const zkutil::ZooKeeperPtr & zookeeper) const;

    /// Removal of parts (design 6). The answer of this replica about a part of `outdated_parts` (design 6.2 item 3): in use
    /// (local active, pre-active, or outdated and still held or younger than `old_parts_lifetime`; being loaded), not used (the
    /// view applied here is past the move, and a local outdated object is forgotten now, before the answer), or unknown.
    OutdatedPartAnswer answerOutdatedPart(const OutdatedPartQuestion & question);
    /// The main thread of PartsKillerThread and SnapshotCleanerThread (server-wide) calls these for the table: a job per part.
    SharedMergeTreeServerThread::PartJobs collectCondemnedParts();
    SharedMergeTreeServerThread::PartJobs collectSnapshotParts();
    /// The `*InKeeper` metrics are shared by all tables: each table adds the difference to what it reported before.
    AggregatedMetrics::GlobalSum reported_outdated_parts{CurrentMetrics::SharedMergeTreeOutdatedPartsInKeeper};
    AggregatedMetrics::GlobalSum reported_condemned_parts{CurrentMetrics::SharedMergeTreeCondemnedPartsInKeeper};
    AggregatedMetrics::GlobalSum reported_broken_condemned_parts{CurrentMetrics::SharedMergeTreeBrokenCondemnedPartsInKeeper};
    /// The condemned records this replica tried and could not remove (M8): kept here, not on the short-lived remover.
    CondemnedLeftovers condemned_leftovers;
    /// The last record of `snapshot_parts` the snapshot cleaner looked at: the next round goes on from there. Used only by its main thread.
    String snapshot_parts_cursor;

    const String zookeeper_path;
    const String replica_name;
    const String replica_path;
    /// `path_on_disk` of the table (design 5.1): the directory of the shared tree (without the trailing slash), the same for
    /// all replicas; empty until read. Written by the activation, read by queries: under its mutex.
    String getSharedPathOnDisk() const;

    /// The disk of the table, checked in the constructor; it never changes while the table is loaded.
    DiskPtr shared_disk;
    /// The last storage policy of the table with only this disk, and the last one that was refused (logged once).
    mutable std::mutex storage_policy_mutex;
    mutable StoragePolicyPtr valid_storage_policy TSA_GUARDED_BY(storage_policy_mutex);
    mutable StoragePolicyPtr refused_storage_policy TSA_GUARDED_BY(storage_policy_mutex);

    MergeTreeDataWriter writer;
    /// The replicas of the table (design 5.11): every reader of `{table}/replicas` goes through it.
    mutable SharedMergeTreeReplicaSet replica_set;
    /// The mutations and the structure versions (design 5.7).
    mutable SharedMergeTreeMutations mutations;
    mutable SharedMergeTreePartsUpdater parts_updater;
    mutable SharedMergeTreePartsUpdateLeader parts_update_leader;
    AsyncBlockIDsCache<StorageSharedMergeTree> deduplication_hashes_cache;
    MergeTreeDataMergerMutator merger_mutator;
    SharedMergeTreeMergeSelectingTask merge_selecting_task;
    MergeCoordinator merge_coordinator;
    MergeWorker merge_worker;
    ReduceBlockingPartsTask reduce_blocking_parts_task;
    OutdatedPartsQuorumThread outdated_parts_quorum_thread;
    SharedMergeTreePartCheckThread part_check_thread;
    SharedMergeTreeCacheWarmer cache_warmer;
    /// The czxid of `is_active` of this replica: its generation, written into the intentions it claims (design 5.5).
    std::atomic<int64_t> replica_generation {0};

    /// Not readonly only while the replica is active (`is_active` of our session exists) and has loaded the parts once.
    std::atomic_bool is_readonly {true};
    std::atomic_uint32_t readonly_start_time {0};
    std::atomic<bool> shutdown_prepared_called {false};
    std::atomic<bool> shutdown_called {false};
    mutable Poco::Event partial_shutdown_event {false}; /// Poco::Event::EVENT_MANUALRESET

    /// Lightweight update (design 5.9): writes patch parts instead of a heavy mutation. The entry points (UPDATE, ALTER
    /// UPDATE with alter_update_mode = lightweight) are dispatched by the interpreter (InterpreterAlterQuery.cpp:342-389
    /// tryRewriteToLightweightUpdate), not by alter().
    QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr context) override;

    /// ALTER and mutations (design 5.7).
    void alter(const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder) override;
    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;
    void mutate(const MutationCommands & commands, ContextPtr context) override;
    CancellationCode killMutation(const String & mutation_id) override;
    MutationCounters getMutationCounters() const override;
    std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const override { return mutations.getUnfinishedCommands(); }
    std::vector<MergeTreeMutationStatus> getMutationsStatus() const override { return mutations.getStatus(); }
    MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const override;
    StorageSnapshotPtr
    createStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, bool without_data) const override;
    DataPartsVector getDataPartsToFreeze(const MatcherFn & matcher, ContextPtr local_context) const override;
    /// The active parts of the partitions that satisfy `matcher`, for a copy of the parts without their patches (BACKUP, FREEZE). Throws
    /// if the copy would not have what a query sees: a patch is not applied to a part yet, or this replica is being restored.
    DataPartsVector getPartsForCopy(const MatcherFn & matcher, const String & what) const;
    /// Whether the part is covered by a drop range (blocking part) of its partition in the current virtual parts (design 5.6):
    /// a part under a drop range that is not reduced yet must not be merged, claimed or counted as an active part.
    bool partCoveredByDropRange(const MergeTreePartInfo & part_info) const;
    /// Whether the record (of the partition of the part, or of the original partition of a patch) is a drop range over the part.
    bool isDropRangeOver(const String & record_name, const MergeTreePartInfo & part_info) const;
    /// The records of parts in a partition of the view (no intentions, no drop ranges, none covered by a drop range).
    size_t countVirtualPartRecords(const VirtualParts::Partition & partition) const;
    CursorPromotersMap buildPromoters() override;

private:
    /// G05: source names and identities of a merge result; the local identity of a part object.
    struct WarmUnmergedSourceInfo
    {
        Strings source_names;
        Strings source_generations;
        std::vector<Int64> source_record_czxids;
        Int64 source_instance_czxid = 0;
        String result_generation;
    };
    struct LocalPartIdentity
    {
        Int64 partition_instance_czxid = 0;
        String generation;
        Int64 record_czxid = 0;
    };
    using PartWeakPtr = std::weak_ptr<const IMergeTreeDataPart>;
    mutable std::mutex warm_part_maps_mutex;
    mutable std::map<PartWeakPtr, WarmUnmergedSourceInfo, std::owner_less<PartWeakPtr>> warm_unmerged_sources;
    mutable std::map<PartWeakPtr, LocalPartIdentity, std::owner_less<PartWeakPtr>> part_local_identities;
    void noteMergeProducedPart(const DataPartPtr & part, const PartRecord & record) noexcept;
    void notePartIdentity(const DataPartPtr & part, const LocalPartIdentity & identity) noexcept;
    void forgetWarmUnmergedSources(const DataPartPtr & part) noexcept;
    void forgetPartLocalIdentity(const DataPartPtr & part) noexcept;
    void clearWarmPartMaps() noexcept;

    /// The sources a merge result was made of, if both the result and its identity are known here.
    std::optional<std::pair<WarmUnmergedSourceInfo, LocalPartIdentity>> findWarmUnmergedSourceInfo(const DataPartPtr & part) const;

    struct ColdReadSelection
    {
        StorageSnapshotPtr storage_snapshot;
        RangesInDataPartsPtr parts;
        MutationsSnapshotPtr mutations_snapshot;
    };
    ColdReadSelection selectPartsForColdRead(
        const MergeTreeData::SnapshotData & snapshot_data,
        const StorageSnapshotPtr & storage_snapshot,
        Int64 ignore_cold_parts_seconds,
        Int64 prefer_warmed_unmerged_parts_seconds) const;
    std::optional<DataPartsVector> resolveWarmUnmergedSources(
        const DataPartPtr & merged_part,
        const WarmUnmergedSourceInfo & info,
        const LocalPartIdentity & merged_identity) const;

    struct DatabaseStartupState
    {
        std::shared_ptr<IDatabase> database;
        std::optional<LoadStatus> status;
    };
    /// A non-blocking, exact-type Atomic/Replicated database startup query for recovery before replacing the local .sql. A table of a
    /// Shared database waits until it is published.
    DatabaseStartupState getDatabaseStartupState() const;

    /// Whether a patch part above the part (`partition_id`, `data_version`) is still unapplied (design 4.3 check 7), judged
    /// from Keeper like SharedMergeTreePartCheckThread::countUnappliedPatches / SharedMergeTreePartitionCommands::
    /// assertNoPatchesForSources: a base part with a patch whose data version is above it must not be committed into a snapshot.
    bool hasUnappliedPatch(const String & partition_id, Int64 data_version, const zkutil::ZooKeeperPtr & zookeeper) const;

    friend class SharedMergeTreeRestartingThread;
    friend class SharedMergeTreePartsUpdater;
    friend class SharedMergeTreeMergeSelectingTask;
    friend class SharedMergeTreeMergeMutateTask;
    friend class MergeCoordinator;
    friend class MergeWorker;
    friend class ReduceBlockingPartsTask;
    friend class OutdatedPartsQuorumThread;
    friend class SharedMergeTreePartsRemover;
    friend class SharedMergeTreeMutations;
    friend class SharedMergeTreeSink;
    friend class SharedMergeTreeSinkPatch;

    void assertWritableForAlter() const;
    /// The background tasks follow a changed setting (`table_readonly`) at once.
    void onSettingsChanged();
    /// The statistics that `auto_statistics_types` adds to the columns, by the settings in `new_metadata`. For both who change the metadata in
    /// a Shared database: whoever follows the structure in Keeper, and whoever follows the definition in the catalog (G23 design 3.10).
    void recalculateImplicitStatistics(StorageInMemoryMetadata & new_metadata, const MergeTreeSettings & settings) const;
    /// The answer to a request was lost with `code`. After this, whatever getZooKeeperAfterFence() shows is final: the old session, which may
    /// still seem alive, can do nothing more. Throws if it was not lost but refused.
    static void fenceLostSession(const zkutil::ZooKeeperPtr & zookeeper, Coordination::Error code);
    /// ALTER in a Shared database (SharedMergeTreeCatalogAlter.cpp). nullptr for a table of another database.
    ISharedCatalogAlter * getCatalogAlter(const ContextPtr & query_context) const;
    /// Not only the settings and the comment of the table: these are not in the nodes of the table.
    static bool changesSharedStructure(const AlterCommands & commands);
    /// Writes a definition with the same structure, whose version must not change meanwhile.
    void commitCatalogDefinition(
        ISharedCatalogAlter & catalog_alter, const StorageInMemoryMetadata & new_metadata, Int32 metadata_version, const ContextPtr & query_context);
    /// Of a multi that ends with the requests of the catalog, which begin at `begin`.
    static bool isCatalogRefused(Coordination::Error code, const Coordination::Responses & responses, size_t begin);
    static Coordination::Responses getCatalogResponses(const Coordination::Responses & responses, size_t begin);
    /// The session of the table is gone, and the table gets another one only when it is activated again, so nothing is sent once more here.
    [[noreturn]] void throwCatalogAlterNotApplied(Coordination::Error code) const;
    /// Both parts of the multi were applied, or none.
    static void checkCatalogAgrees(ISharedCatalogAlter & catalog_alter, const zkutil::ZooKeeperPtr & zookeeper, bool is_table_committed);
    /// The storage policy of `new_settings` (complete, see completeSettings) keeps the table on its disk, and the
    /// destinations of the TTL moves exist in it.
    void checkStaysOnSharedDisk(const MergeTreeSettings & new_settings, const TTLDescriptions & move_ttls) const;
    /// As StorageReplicatedMergeTree::setTableStructure.
    void setTableStructure(const StorageID & table_id, const ContextPtr & local_context, ColumnsDescription new_columns,
        const ReplicatedMergeTreeTableMetadata::Diff & metadata_diff, int32_t new_metadata_version);
    /// The version of `{table}/mutations` and the largest and smallest sequence numbers of its entries (-1: none).
    int32_t readMutationsVersion(const zkutil::ZooKeeperPtr & zookeeper, Int64 & max_sequence, Int64 & min_sequence) const;
    struct MutationBlockNumbers
    {
        std::map<String, Int64> block_numbers;
        std::map<String, int64_t> instances;
        std::optional<EphemeralLockInZooKeeper> single;
        std::optional<EphemeralLocksInAllPartitions> all;
        void release();
    };
    MutationBlockNumbers allocateMutationBlockNumbers(const MutationCommands & commands, ContextPtr query_context, const zkutil::ZooKeeperPtr & zookeeper) const;
    /// The block numbers of a lightweight update (Op::Update) in every affected partition, plus the instances (design 5.9).
    MutationBlockNumbers allocateUpdateBlockNumbers(const MutationCommands & commands, ContextPtr query_context, const zkutil::ZooKeeperPtr & zookeeper) const;

public:
    /// The in-flight state of one lightweight update (design 5.9): the PatchPartsLock, the Op::Update block numbers of the
    /// affected partitions, and their instances. Held from the lock to the publish.
    struct LightweightUpdateHolder
    {
        zkutil::ZooKeeperPtr zookeeper;
        zkutil::EphemeralNodeHolderPtr lock;   /// PatchPartsLock (sync/auto), or null (async).
        std::map<String, Int64> block_numbers; /// Original partition id -> the Op::Update data version.
        std::map<String, int64_t> instances;   /// Original partition id -> the czxid of block_numbers/<p>.
        std::map<String, int64_t> orig_parts_czxids; /// Original partition id -> the czxid of parts/<p>.
        std::optional<EphemeralLockInZooKeeper> single;
        std::optional<EphemeralLocksInAllPartitions> all;
        /// alter_partition_version is the partition-command boundary used by the calculation. metadata_version is the actual
        /// base-table structure used by updateLightweightImpl; the publish additionally guards this replica's version node.
        int32_t alter_partition_version = 0;
        int32_t metadata_version = 0;
        /// Bounded re-computes after a version conflict at the publish (design 5.9).
        size_t version_retries = 0;
        /// The task of a Replicated database (empty: the statement is not one). Shared by all the computations of the statement.
        std::shared_ptr<DatabaseDDLOperations> database_ddl;
        void reset();
    };
    /// The block numbers taken by this update are moved into the publish multi; mark them released so the destructor does not
    /// delete them again.
    void markUpdateBlockNumbersUnlocked(LightweightUpdateHolder & holder) const;
    /// Re-runs one lightweight update after a version conflict at the publish (design 5.9): syncs the affected partitions,
    /// re-checks the sources, re-allocates the block numbers and re-computes + publishes. Returns false if a source is gone.
    bool retryLightweightUpdateOnce(
        const MutationCommands & commands, const ContextPtr & context, LightweightUpdateHolder & holder);
    /// The patch parts referenced by an active merge intention (design 5.9, as ReplicatedMergeTreeQueue::isDropOfPatchPartBlocked):
    /// a merge that applies them may still read them, so the patch-patch merge, the unused-patch cleanup and the drop-range
    /// reduction must not remove them.
    std::set<String> patchesReferencedByActiveMerges() const;
    /// The highest alter_partition_version this replica's local parts view is known to have applied (design 5.9): a lightweight
    /// update only takes its snapshot once its view contains this version; reset by the restarting thread on a new session.
    mutable std::atomic<Int32> applied_alter_partition_version {0};

private:
    struct EntryCreateOutcome
    {
        bool created = false;
        String znode_name;
    };
    struct EntryScan
    {
        std::optional<String> znode_name;
        /// An entry could not be read: not found proves nothing.
        bool unsure = false;
    };
    EntryScan scanForEntry(const zkutil::ZooKeeperPtr & zookeeper, const String & operation_id, Int64 max_sequence_before) const;
    /// The entry of a mutation that is proven to be created; nothing if it is finished and truncated already. Throws if its entries
    /// cannot be read.
    std::optional<String> findCommittedEntry(const String & operation_id, Int64 max_sequence_before) const;
    void alterImpl(const AlterCommands & commands, const ContextPtr & query_context, AlterLockHolder & table_lock_holder,
        std::shared_ptr<DatabaseDDLOperations> & database_ddl);
    void mutateImpl(const MutationCommands & commands, const ContextPtr & query_context, std::shared_ptr<DatabaseDDLOperations> & database_ddl);
    QueryPipeline updateLightweightInTask(const MutationCommands & commands, const ContextPtr & query_context);
    /// After an unknown outcome of the multi that creates a mutation entry; throws UNKNOWN_STATUS_OF_TRANSACTION if it
    /// cannot be decided.
    EntryCreateOutcome decideEntryCreated(const String & operation_id, int32_t mutations_version_before, Int64 max_sequence_before) const;
    void waitForReplicasMetadataVersion(Int32 version, bool only_active, ContextPtr query_context);

    /// All interserver endpoints of the table in one container (agy D1, step 11): register before the replica is activated,
    /// remove and drain on shutdown. The endpoints and their formats are [inferred].
    void registerOutdatedPartsEndpoint();
    void unregisterOutdatedPartsEndpoint();
    void registerMergeCoordinatorEndpoint();
    void unregisterMergeCoordinatorEndpoint();
    void registerWaitForPartsEndpoint();
    void unregisterWaitForPartsEndpoint();
    void registerPartsUpdateLeaderEndpoint();
    void unregisterPartsUpdateLeaderEndpoint();
    void registerMetadataCacheHintEndpoint();
    void unregisterMetadataCacheHintEndpoint();
    void registerDataPartsFetchEndpoint();
    void unregisterDataPartsFetchEndpoint();
    void registerInterserverEndpoint(const String & endpoint_id, InterserverIOEndpointPtr endpoint);
    InterserverIOEndpointPtr removeInterserverEndpoint(const String & endpoint_id);
    void unregisterAllInterserverEndpoints();
    void blockAllInterserverEndpoints();
    std::mutex interserver_endpoints_mutex;
    std::map<String, InterserverIOEndpointPtr> interserver_endpoints;
    std::atomic<bool> registered_in_server_threads {false};
    /// The table directory registered on the Keeper disk for the format of new parts (blobs.list, design 4.7).
    String blobs_list_registered_path;
    void registerBlobsListTable();
    void unregisterBlobsListTable();
    /// The write barrier of the table directory on the shared disk, from before the first write there until the table is closed.
    scope_guard table_barrier_registration;
    void registerTableBarrier(const String & path_on_disk);

    mutable std::mutex claimed_merges_mutex;
    std::deque<ClaimedIntentionPtr> claimed_merges;
    std::atomic<size_t> running_merges {0};
    std::mutex pending_intention_releases_mutex;
    std::vector<IntentionState> pending_intention_releases;
    /// The intentions that an object of this process holds (claimed, taken over, queued or executing).
    mutable std::mutex live_intentions_mutex;
    std::unordered_map<String, size_t> live_intentions;   /// Id -> number of holders.

    /// G09 (design 5.x): the results of the merges this replica finished, to postpone the next merge containing them. Keyed by
    /// (partition id, part name): a part name is unique only within its partition, so the name alone would cross partitions.
    struct LocallyMergedPartKey
    {
        String partition_id;
        String name;
        bool operator<(const LocallyMergedPartKey & other) const
        {
            return partition_id != other.partition_id ? partition_id < other.partition_id : name < other.name;
        }
    };
    struct LocallyMergedPart
    {
        int64_t partition_czxid = 0;
        std::chrono::steady_clock::time_point finished;
        size_t rows = 0;
    };
    mutable std::mutex locally_merged_parts_mutex;
    std::map<LocallyMergedPartKey, LocallyMergedPart> locally_merged_parts;
    /// Records a merge result (a friend call of the merge task, after a successful commit). Never throws: a failure to note
    /// must not change the outcome of the merge.
    void noteLocallyMergedPart(const String & partition_id, const String & name, int64_t partition_czxid, size_t rows) noexcept;
    /// Best-effort hygiene when a part leaves the active set (the czxid check of the query is the real correctness guard).
    void forgetLocallyMergedPart(const String & partition_id, const String & name);

    /// G11 (design 3.x): the single source of truth of the replica flags advertisement — the server-level snapshot cleaner
    /// period. The advertisement and the SnapshotCleanerThread read this same effective setting, so they cannot disagree.
    bool snapshotCleanerEnabled() const;
    /// The periodic reconciliation of the advertisement (every `shared_merge_tree_update_replica_flags_delay_ms`).
    BackgroundSchedulePoolTaskHolder replica_flags_task;
    /// Whether the reconciliation task is currently running (start() set it, stop() cleared it). `wake()` consults it so a
    /// late onSettingsChanged() cannot race partialShutdown()/shutdown() into re-arming a stopped task. No lock is taken by
    /// runReplicaFlagsReconciliation() (avoid lock-order inversion with the schedule pool).
    std::atomic<bool> replica_flags_started {false};
    /// Set by stopReplicaFlagsReconciliation() (partialShutdown) and cleared right before the task starts after a successful
    /// activation: within the shutdown window the task must not create an advertisement.
    std::atomic<bool> flags_advertisement_blocked {false};
    /// A foreign `flags/snapshot_cleaner_enabled` node was already reported for this activation (no per-round log storm).
    std::atomic<bool> foreign_advertisement_warned {false};
    /// activateAndSchedule() (delay_ms > 0) or deactivate() (delay_ms == 0); called after every successful activation.
    void startReplicaFlagsReconciliation();
    /// onSettingsChanged(): the delay was turned on (or off).
    void wakeReplicaFlagsReconciliation();
    void stopReplicaFlagsReconciliation();
    void scheduleReplicaFlagsReconciliation();
    void runReplicaFlagsReconciliation();
    /// The lifecycle guard shared by wake() and schedule(): the task may be (re-)armed only while it is started, the table is
    /// fully up and the shutdown window is not entered. schedule() also consults it, so a callback that was already running when
    /// partialShutdown()/shutdown() deactivated the task does not re-arm it (readonly / half-destroyed storage).
    bool replicaFlagsReconciliationRunnable() const;
    /// Removes the advertisement of this replica's own session, first checking the current `is_active` instance
    /// (czxid == replica_generation, owner == this session) and then the advertisement owner. Idempotent and best-effort: with
    /// the session already lost the ephemeral node is gone (no-op), a node of another owner is left alone, and it never takes
    /// a new session to remove an old advertisement.
    void clearReplicaFlagsAdvertisement();

    void setZooKeeper();
    zkutil::ZooKeeperPtr tryGetZooKeeper() const;

    /// CREATE: creates the table nodes (if they are not there) and this replica. Returns the directory of the table.
    String createTableAndReplicaIfNotExist(const StorageMetadataPtr & metadata_snapshot);
    /// Whether a table can be created at the path; removes the leftovers of an incompletely dropped one. Throws if the table there, or
    /// what is left of it, belongs to a Shared database.
    enum class TablePathState : uint8_t { Exists, Free, BeingRemoved };
    TablePathState prepareTablePath(const zkutil::ZooKeeperPtr & zookeeper);
    [[noreturn]] void throwTableOfSharedCatalog(bool table_is_dropped) const;
    void addCreateTableRequests(Coordination::Requests & ops, const StorageMetadataPtr & metadata_snapshot, const String & path_on_disk) const;
    void addCreateReplicaRequests(Coordination::Requests & ops, const StorageMetadataPtr & metadata_snapshot) const;
    /// Whether the replica with this `creator_info` was created for this table (its UUID). For a table that mounts a snapshot also by this
    /// server: a replica of another server must never be used or removed, it may be what keeps the mounted parts. `snapshot_mount` is
    /// looked for in Keeper, because a table that was not activated does not know what it is. Keeper errors are thrown.
    bool isCreatorOfReplica(const zkutil::ZooKeeperPtr & zookeeper, const String & creator_info) const;
    /// ATTACH and every activation: validates the replica and resolves its real local structure. The result carries
    /// `path_on_disk` on success, or distinguishes waiting for database startup from a real failure.
    std::expected<String, SharedMergeTreeStartupResult> loadReplicaFromKeeper(
        const zkutil::ZooKeeperPtr & zookeeper, bool allow_structure_replace);
    /// The shared directory of the table, once `path_on_disk` is known: the table touches no other directory of the disk.
    void initializeSharedDirectory(const String & path_on_disk, bool table_is_visible);
    /// Reads `path_on_disk` (and the instance of the table, and `snapshot_mount` if it is there) and refuses a layout that is not ours
    /// (the v1 layout has `manifests` without `snapshot_mount`, or no `path_on_disk`).
    String readPathOnDisk(const zkutil::ZooKeeperPtr & zookeeper);
    /// Compares the local structure with `{table}/metadata` and `{table}/columns`; returns the version of `metadata`.
    Int32 checkTableStructure(const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot, bool strict) const;
    /// CREATE in a Shared database: the root is created together with the record in the catalog. Never joins a table that is there already.
    String createCatalogTable(const StorageMetadataPtr & metadata_snapshot);
    /// Every activation in a Shared database: this server must own the replica name. Registers the replica if it is not there, takes it over
    /// from the previous server with this name. Returns false if the table must stay readonly for now.
    bool prepareCatalogReplica(const zkutil::ZooKeeperPtr & zookeeper);
    void registerCatalogReplica(const zkutil::ZooKeeperPtr & zookeeper);
    bool ownsCatalogReplicaName() const { return !is_replica_name_lost && catalog_table->ownsReplicaName(); }
    void takeOverCatalogReplica(
        const zkutil::ZooKeeperPtr & zookeeper, const Coordination::Stat & replica_stat, const Coordination::Stat & creator_stat);
    /// Compares the local CREATE-query structure with one exact metadata + columns pair (an ALTER entry or the latest pair).
    bool tableStructureMatches(
        const StorageMetadataPtr & metadata_snapshot, const String & metadata_str, const String & columns_str) const;
    /// `is_structure_behind`: the structure in Keeper is newer than the local one, whose version is only a lower bound then.
    void createReplica(
        const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot, bool is_structure_behind = false);
    bool tryReleaseBlockNumberLock(const String & path, int64_t czxid, int64_t owner);
    /// Takes the mutex shared with the snapshot commits and refuses the DROP of a table with snapshot locks.
    std::unique_ptr<SnapshotCommitMutexGuard> lockSnapshotsForDrop(const zkutil::ZooKeeperPtr & zookeeper) const;
    /// As StorageReplicatedMergeTree::dropReplica: removes this replica, and the table if it was the last one.
    void dropReplica(const zkutil::ZooKeeperPtr & zookeeper, SnapshotCommitMutexGuard & drop_mutex, const String & expected_path_on_disk);
    /// If there is no replica left: replaces `replicas` by `dropped` with its `lock`, releases `drop_mutex` and removes the table.
    void dropTableWithoutReplicas(
        const zkutil::ZooKeeperPtr & zookeeper, SnapshotCommitMutexGuard & drop_mutex, const String & expected_path_on_disk);
    /// Only a message in the log.
    void logUncommittableSnapshotLocks(const zkutil::ZooKeeperPtr & zookeeper) const;
    /// removeSharedTableUnderDropLock for this table.
    /// `path_on_disk` must be `expected_path_on_disk`. Returns whether the table was removed completely.
    bool removeDroppedTable(const zkutil::ZooKeeperPtr & zookeeper, int64_t root_czxid, zkutil::EphemeralNodeGuard & drop_lock,
        const String & expected_path_on_disk);

    /// A table that mounts the parts of a lightweight snapshot (SharedMergeTreeSnapshotMount.cpp).

    /// RESTORE with `mount_readonly_parts_from_snapshot`: protects the parts, then creates the table with this replica. Returns the
    /// directory of the table.
    String createSnapshotMountTable(const StorageMetadataPtr & metadata_snapshot, const SnapshotMountProvenance & provenance);
    /// One attempt, with a new `mount_id`. Returns it, or nothing if the session was lost and nothing was created.
    std::optional<String> tryCreateSnapshotMountTable(
        const StorageMetadataPtr & metadata_snapshot, const SnapshotMountProvenance & provenance, const std::function<void()> & check_cancelled);
    /// Throws if there is a table at the path already.
    void requireFreePathForSnapshotMount(const zkutil::ZooKeeperPtr & zookeeper, const std::function<void()> & check_cancelled);
    /// After a lost answer to the multi that creates the table.
    bool decideSnapshotMountCreated(SnapshotMountHolders & holders, const String & mount_id);
    /// The snapshot cannot be mounted here, and the CREATE is a replay: the table is left readonly instead of an error.
    ReplayConstructionState degradeReplayedSnapshotMount(const SnapshotMountUnavailable & reason);
    /// `snapshot_mount` was read for the first time or again: it never changes.
    void setSnapshotMountSource(const String & data);
    /// Why the parts of the table cannot be read: the pin is not there, or the disk is another one. Errors of Keeper are thrown.
    std::optional<String> findSnapshotMountProblem(const zkutil::ZooKeeperPtr & zookeeper) const;
    /// The parts without a holder of this mount.
    Strings findPartsWithoutSnapshotMountHolder(const zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names) const;
    /// Every activation: all the published parts are still protected. Logs an error if not.
    bool checkPublishedPartsAreHeld(const zkutil::ZooKeeperPtr & zookeeper);
    /// The pin of the table, as it was created together with the table.
    String getSnapshotMountPinPath() const;
    Coordination::RequestPtr makeCheckSnapshotMountPinRequest() const;
    /// SELECT and BACKUP: refuses them until all the parts are published and this replica has loaded them.
    void assertSnapshotMountIsReadable(const ContextPtr & query_context) const;

    /// The data stage of the RESTORE: publishes the parts of the source table as the parts of this one.
    void mountPartsFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions);
    void checkMountedFiles(const IBackup & backup, const String & data_path_in_backup, const Strings & part_names,
        const std::function<void()> & check_cancelled) const;
    void publishMountedParts(const Strings & part_names, const std::function<void()> & check_cancelled);
    /// Returns false if something changed meanwhile and it has to be repeated from the beginning.
    bool tryPublishMountedParts(const zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names, const std::function<void()> & check_cancelled);

    void partialShutdown();

    /// SYSTEM STOP/START REDUCE BLOCKING PARTS (ActionLocks::ReduceBlockingParts).
    ActionBlocker reduce_blocking_parts_blocker;

    void truncate(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, TableExclusiveLockHolder & table_holder) override;
    void dropPartNoWaitNoThrow(const String & part_name) override;
    void dropPart(const String & part_name, bool detach, ContextPtr context) override;
    void dropPartition(const ASTPtr & partition, bool detach, ContextPtr context) override;
    PartitionCommandsResultInfo attachPartition(const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) override;
    /// Publishes one part that is already in a committed directory `source_dir` of the shared tree (detached/{name} for
    /// ATTACH PART, tmp_restore_{name}-{rand} for RESTORE): a new block number, the directory moved under it in one disk
    /// transaction, the record, the notifications and the lock removal in one Keeper multi with the partition-command outcome
    /// check. The publish stage is shared by ATTACH and RESTORE (their inputs differ, the publish does not). Returns the
    /// published part, or nullopt when the source directory is gone (consumed by another ATTACH meanwhile).
    std::optional<PartitionCommandResultInfo> attachSharedPart(
        const String & what, const String & source_dir, const String & source_name, const String & partition_id,
        const StorageMetadataPtr & metadata_snapshot, const ContextPtr & query_context);
    void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr context) override;
    void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr context) override;
    void forgetPartition(const ASTPtr & partition, ContextPtr context) override;
    void truncateImpl(const ContextPtr & query_context, TableExclusiveLockHolder & table_holder, std::shared_ptr<DatabaseDDLOperations> & database_ddl);
    /// Both return whether something was committed. The caller waits until it is visible, once for all its partitions.
    bool dropPartitionById(const String & partition_id, bool detach, const ContextPtr & query_context);
    /// The structures of the two tables of a cross-table command, each read by a session of its own table (with
    /// `shared_merge_tree_use_zookeeper_connection_pool` two tables can have different sessions, and one may be behind the other).
    struct CrossTableStructures
    {
        /// The session of the source that read its structure version: everything else about the source is read by it.
        zkutil::ZooKeeperPtr source_zookeeper;
        StorageMetadataHandle source;
        StorageMetadataHandle target;
    };
    /// Both structures as they are in Keeper now, compatible with each other. A replica that has not applied the last ALTER yet
    /// is waited for: its snapshot says nothing about the parts written after it. `wait_left` is what the whole command may still
    /// wait, over all its partitions and attempts. The share locks held by the command do not stop the application of an ALTER
    /// (it takes the alter lock).
    static CrossTableStructures takeStructures(
        StorageSharedMergeTree & source, StorageSharedMergeTree & target, const ContextPtr & query_context,
        const std::function<void()> & check_interrupted, std::chrono::milliseconds & wait_left);
    bool replacePartitionFromById(
        StorageSharedMergeTree & source, const String & partition_id, bool replace, ContextPtr query_context,
        const std::function<void()> & check_interrupted, std::chrono::milliseconds & wait_left, DatabaseDDLOperations * database_ddl);

    enum class AfterCommitStep : uint8_t { Bookkeeping, Visibility };
    /// In a catch block. Returns only if the error does not matter to anybody.
    void handleErrorAfterCommit(const String & what, AfterCommitStep step, const ContextPtr & query_context,
        bool database_ddl_committed, bool is_restore) const;
    void triggerAfterPartitionCommand();
    /// Until this replica (and the others, by `alter_sync`) shows the partitions a command has changed, if the settings want it.
    void waitForPartitionCommand(bool cross_table_command, const std::set<String> & partition_ids, const ContextPtr & query_context,
        bool is_attach = false) const;

    /// The statement with this context, while alterPartition() runs it; one of its own for any other caller.
    std::shared_ptr<CommittedSteps> getCommittedSteps(const ContextPtr & query_context) const;
    mutable std::mutex committed_steps_mutex;
    std::map<const Context *, std::shared_ptr<CommittedSteps>> committed_steps TSA_GUARDED_BY(committed_steps_mutex);

    bool partIsAssignedToBackgroundOperation(const DataPartPtr & part) const override;
    void attachRestoredParts(MutableDataPartsVector && parts, const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info) override;

    /// Modify a CREATE TABLE query to make a variant which must be written to a backup (as StorageReplicatedMergeTree:
    /// both `metadata` and `columns` are read from Keeper and the differences are applied; a failure is logged and the
    /// non-adjusted query is used).
    void applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const override;
    /// Makes backup entries to backup the data of this storage (as StorageReplicatedMergeTree, plus the unfinished mutations
    /// filtered by `is_killed` and the `parts_loaded_once` guard).
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    /// Extract data from the backup and put it to the storage (the shared-view emptiness check, then the base restore).
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void startBackgroundMovesIfNeeded() override {}
    std::unique_ptr<MergeTreeSettings> getDefaultSettings() const override;
    void completeSettings(MergeTreeSettings & settings, bool check_storage_policy) const override;
    void checkNewStoragePolicy(const StoragePolicyPtr & new_storage_policy) const override;

    const TableZnodeInfo zookeeper_info;
    /// nullptr: not in a Shared database.
    const SharedCatalogTablePtr catalog_table;
    /// What the replica group of this server has in the record of the catalog. They are in the settings of the table, but not in its metadata:
    /// everything that is made from the metadata is common for all groups. Changed under the lock of ALTER.
    mutable std::mutex local_group_settings_mutex;
    SettingsChanges local_group_settings_overrides TSA_GUARDED_BY(local_group_settings_mutex);
    /// Between onReplicaNameLost and onReplicaNameRestored.
    std::atomic<bool> is_replica_name_lost {false};

    mutable std::mutex current_zookeeper_mutex;
    mutable zkutil::ZooKeeperPtr current_zookeeper TSA_GUARDED_BY(current_zookeeper_mutex);
    /// The generation of the pooled session this table is bound to (0 when the pool is not used).
    mutable std::mutex pooled_session_mutex;
    mutable UInt64 pooled_zookeeper_generation TSA_GUARDED_BY(pooled_session_mutex) = 0;

    /// `is_active` of this replica, owned by the session in `current_zookeeper`.
    zkutil::EphemeralNodeHolderPtr replica_is_active_node;
    /// Written by the restarting thread and by the threads that note a lost session.
    std::atomic<bool> is_readonly_metric_set {false};

    /// Whether this replica is in Keeper: unknown until Keeper answered (as StorageReplicatedMergeTree).
    std::optional<bool> has_metadata_in_zookeeper;
    /// The czxids of the root of the table and of this replica in Keeper: the instances this replica works with.
    std::atomic<int64_t> table_czxid {0};
    int64_t replica_czxid = 0;
    std::atomic<bool> is_snapshot_mount {false};
    /// `snapshot_mount` of the table. Set once, before `is_snapshot_mount`, and never changed after that.
    std::shared_ptr<const SnapshotMountSourceInfo> snapshot_mount_source;
    /// The parts are not protected any more (or it is another disk): nothing is read until an activation finds everything in order.
    std::atomic<bool> snapshot_mount_broken {false};
    /// `snapshot_mount/ready` was seen and this replica has loaded everything up to it. Never goes back.
    mutable std::atomic<bool> snapshot_mount_ready {false};
    /// The first queries wait for one update of the parts, not each for its own.
    mutable std::timed_mutex snapshot_mount_ready_mutex;
    /// `snapshot_mount/creating`: the table is created and not activated yet, its pin is not a leftover.
    zkutil::EphemeralNodeHolderPtr snapshot_mount_creating_node;
    /// The first full load of the parts finished: reads are allowed from then on.
    std::atomic<bool> parts_loaded_once {false};
    /// The replica was away for so long that ALTER entries its parts need are gone: no reads until a complete round of the parts
    /// updater that started after it was noticed is applied (0: not restoring).
    std::atomic<UInt64> restoring_until_round {0};
    std::atomic<UInt64> restorings_started {0};
    /// How many times active patches were taken away together with a change of the parts they were applied to. Changed under the
    /// exclusive lock of the parts (switchSharedParts), see createStorageSnapshot.
    std::atomic<UInt64> patch_removals {0};
    void startRestoring();
    void finishRestoring(UInt64 applied_round);
    void assertNotRestoring() const;
    /// Increased by every new activation, under the lock: a part published in an earlier one does not become active from the
    /// memory of its INSERT, the current state in Keeper decides.
    std::shared_mutex activation_mutex;
    UInt64 activation = 0;

    struct LockToRelease
    {
        String path;
        int64_t czxid;
        int64_t owner;
    };
    std::mutex pending_lock_releases_mutex;
    std::list<LockToRelease> pending_lock_releases;

    String date_column_name_for_initialization;
    std::mutex shared_directory_mutex;
    bool shared_directory_initialized = false;
    mutable std::mutex shared_path_on_disk_mutex;
    String shared_path_on_disk;
    void setSharedPathOnDisk(const String & path_on_disk);

    /// The parts of a CHECK TABLE (as StorageReplicatedMergeTree::DataValidationTasks, without the pause of the part check
    /// thread): holds them, so they are not removed during the check.
    struct DataValidationTasks : public IStorage::DataValidationTasksBase
    {
        explicit DataValidationTasks(DataPartsVector && parts_) : parts(std::move(parts_)), it(parts.begin()) {}

        DataPartPtr next()
        {
            std::lock_guard lock(mutex);
            if (it == parts.end())
                return nullptr;
            return *(it++);
        }

        size_t size() const override
        {
            std::lock_guard lock(mutex);
            return std::distance(it, parts.end());
        }

        mutable std::mutex mutex;
        DataPartsVector parts;
        DataPartsVector::const_iterator it;
    };

    SharedMergeTreeRestartingThread restarting_thread;
    Poco::Event startup_event;
    std::mutex flush_and_shutdown_mutex;
    EventNotifier::HandlerPtr session_expired_callback_handler;
};

}
