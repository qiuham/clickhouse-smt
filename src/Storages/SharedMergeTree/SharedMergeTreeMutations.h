#pragma once

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMutationEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRestartingThread.h>
#include <Interpreters/CancellationCode.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/IKeeper.h>

#include <atomic>
#include <map>
#include <mutex>
#include <optional>


namespace zkutil
{
class ZooKeeper;
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

class StorageSharedMergeTree;

/** The mutations and the structure versions of a SharedMergeTree table as this replica knows them (design 5.7): the entries of
  * `{table}/mutations`, by partition and mutation version (as the mutation part of ReplicatedMergeTreeQueue), the completion of
  * each entry, and the application of new structure versions in the order of ReplicatedMergeTreeAltersSequence.
  *
  * Official traces: `Mutations::applySharedData` (the name), the mutation entry of RMT, `finished_mutations_to_keep`,
  * `replicated_max_mutations_in_one_entry`; how the official class is cut is not known [inferred].
  *
  * A round (update()) runs in the first stage of the parts updater, also while SYSTEM STOP VIRTUAL PARTS UPDATE holds: it reads
 * `mutations` and `{table}/metadata` with a watch (a pure structure ALTER changes only `metadata` and `columns`, and the watch
 * is what wakes the other replicas), the entries that changed, the instances of the affected partitions, decides the completion
 * of the unfinished entries by reading Keeper directly (the four conditions of design 5.7), and cancels the local executions of
 * entries killed meanwhile. The structure is applied separately (applyStructure()), only by the paths that may advance it (the
 * parts updater after update(), the waits of ALTER, the startup): update() never replaces the
 * structure, so alter() may call it while it holds the alter lock (no self-deadlock).
 *
 * applyStructure() applies one structure version at a time, in the order of ReplicatedMergeTreeAltersSequence (metadata stage
 * -> data stage -> next metadata stage):
 *   - local version v; an ALTER entry of version v that is not done and not killed: its data stage is not done, stay;
 *   - otherwise the smallest ALTER entry above v whose data stage is not done is applied exactly (the structure stored in that
 *     entry), so nothing above it is applied while its data part is not done everywhere (the ALTER mutation k is executed only
 *     by replicas at version k);
 *   - otherwise the latest `metadata` and `columns` (read as one pair, re-checked for a change during the read) are applied,
 *     jumping over pure metadata versions.
 * The local structure is replaced first, `replicas/<r>/metadata_version` is set last; a failure keeps the version for the next
 * round (as executeMetadataAlter), and the published version is remembered so that a failed write of it is retried even when
 * the local version does not grow.
 */
class SharedMergeTreeMutations
{
public:
    struct Status
    {
        SharedMergeTreeMutationEntryPtr entry;
        int32_t node_version = 0;
        bool is_done = false;
        time_t finish_time = 0;
        String latest_failed_part;
        time_t latest_fail_time = 0;
        String latest_fail_reason;
        String latest_fail_error_code_name;
    };
    using StatusPtr = std::shared_ptr<Status>;
    using ByPartition = std::map<String, std::map<Int64, StatusPtr>>;
    explicit SharedMergeTreeMutations(StorageSharedMergeTree & storage_);

    void update(const zkutil::ZooKeeperPtr & zookeeper, Coordination::WatchCallbackPtr watch);
    /// Applies the next structure version(s) of the table (design 5.7, ReplicatedMergeTreeAltersSequence). Called only by the
    /// paths that may advance the structure: the parts updater after update(), the waits of ALTER and the startup. It is never
    /// called from update(), so alter() may update() while it holds the alter lock. Returns false if the database cannot process
    /// metadata alters now (IDatabase::canExecuteReplicatedMetadataAlter): the next round tries again.
    [[nodiscard]] bool applyStructure(const zkutil::ZooKeeperPtr & zookeeper);
    /// A new Keeper session: what this replica published about itself is gone with the old session.
    void invalidateSession();
    /// The replica is active in the new session and has the current parts.
    void noteRestored() { was_away = false; }
    /// During startup, proves the local .sql version or replaces it with a reachable target before activation. Waiting for the
    /// database and a real failure are distinct; no unproven local layout is marked with the old replica version.
    SharedMergeTreeStartupResult restoreMetadataVersionAfterRestart(
        const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot, Int32 replica_version,
        const Coordination::Stat & replica_stat, const Coordination::Stat & version_stat, bool allow_structure_replace);

    bool hasEntries() const;
    /// The counters of the unfinished entries, plus the finished ALTER entries newer than `min_local_part_metadata_version`
    /// (the oldest structure version of the active parts of this replica, taken by the caller outside the lock of this object).
    MutationCounters getCounters(Int32 min_local_part_metadata_version) const;
    std::map<String, MutationCommands> getUnfinishedCommands() const;
    /// The last entry that is not done and not killed (stateless fix plan item 21, as StorageMergeTree::alter): with
    /// `barrier_only`, the last such entry with a barrier command (RENAME); with `cutoff`, only entries not after it.
    std::optional<String> getLastUnfinished(bool barrier_only, const std::optional<String> & cutoff = std::nullopt) const;
    std::vector<MergeTreeMutationStatus> getStatus() const;
    /// When `freeze` is true (a query with the cold-read settings), the snapshot also keeps the exact mutation /
    /// ALTER entries and patch parts of this moment, so `getSnapshotForParts()` can narrow it to the effective
    /// parts without reading any later state.
    MergeTreeData::MutationsSnapshotPtr getSnapshot(const MergeTreeData::IMutationsSnapshot::Params & params, bool freeze = false) const;
    /// G05: a snapshot for the effective read parts of a cold-read query, rebuilt only from the state frozen in
    /// `original`. Returns nullopt if `original` was created without `freeze`.
    std::optional<MergeTreeData::MutationsSnapshotPtr> getSnapshotForParts(
        const MergeTreeData::MutationsSnapshotPtr & original,
        const MergeTreeData::PartsSnapshotInfo & parts_info,
        const MergeTreeData::DataPartsVector & effective_parts) const;

    /// The selection of the part mutations, the same for way A and way B (as ReplicatedMergeTreeMergePredicate::
    /// getExpectedMutationVersion): the version to mutate the part to and the alter version of the last ALTER entry included.
    struct Expected
    {
        Int64 mutation_version = 0;
        Int32 alter_version = -1;
    };
    std::optional<Expected> getExpectedMutationVersion(const MergeTreeData::DataPartPtr & part) const;

    /// The commands to apply to `part` to bring it to `desired_version`, and the entries (path, version of the node) the commit
    /// checks: a KILL changes the version of its entry, and the commit then fails.
    struct CommandsToApply
    {
        MutationCommands commands;
        std::vector<std::pair<String, int32_t>> entries;
        Strings ids;
        /// The instance of the partition (the czxid of `block_numbers/<p>`) the entries apply to.
        int64_t partition_instance = 0;
    };
    std::optional<CommandsToApply> getCommandsForPart(const MergeTreeData::DataPartPtr & part, Int64 desired_version) const;

    /// The instance of a partition as the last round read it (the czxid of `block_numbers/<p>`): 0 if it is not known.
    int64_t getPartitionInstance(const String & partition_id) const;
    bool hasUnfinishedEntriesForPartition(const String & partition_id) const;

    /// The part mutations executing on this replica (system.mutations parts_in_progress_names, as
    /// ReplicatedMergeTreeQueue::addPartInProgressToMutations): one registration per task, with the source part, its data
    /// version, the mutation version of the result and the instance of the partition. It counts for the unfinished entries of
    /// the same partition instance with source data version < block number <= result mutation version. Returns the id to remove it with.
    /// Throws ABORTED if one of `entry_ids` (the entries whose commands the task applies) is killed, finished or gone.
    UInt64 addPartInProgress(const String & partition_id, const String & source_part, Int64 source_data_version, Int64 result_mutation_version,
        int64_t partition_instance, const Strings & entry_ids);
    void removePartInProgress(UInt64 id) noexcept;

    /// The failures stay in the memory of this replica (design 5.7).
    void noteFailure(const Strings & ids, const String & part_name, int code, const String & reason);

    /// `mutations_sync` / `alter_sync` (design 5.7): the completion conditions hold and the result is in the local set; for
    /// `sync_level >= 2` it also waits until the target replicas applied it (the remote wait of design step 10).
    /// `wait_for_another_mutation` (an ALTER waits for an earlier mutation, as StorageMergeTree::waitForMutation
    /// from_another_mutation): no pause point of mutate(), and a killed entry counts as finished.
    void waitForMutation(const zkutil::ZooKeeperPtr & zookeeper, const String & znode_name, UInt64 sync_level, ContextPtr query_context,
        bool wait_for_another_mutation = false);
    /// The local structure is at least `version`.
    void waitForMetadataVersion(const zkutil::ZooKeeperPtr & zookeeper, Int32 version, ContextPtr query_context);
    /// KILL MUTATION: `is_killed = 1` with the version of the entry (idempotent).
    CancellationCode kill(const zkutil::ZooKeeperPtr & zookeeper, const String & mutation_id);

    /// Removes the finished entries but the last `finished_mutations_to_keep` (called by OutdatedPartsQuorumThread, which knows
    /// that no inactive replica within the cutoff blocks the removal): only a continuous prefix of finished entries; an ALTER
    /// entry stays while some part (active or outdated) is at an older structure version. SharedMergeTreeAlterHistory keeps
    /// new parts of such versions out.
    void truncate(const zkutil::ZooKeeperPtr & zookeeper);

    /// The instance of every partition known (also used by the reads of the table).
    std::map<String, int64_t> getPartitionInstances() const;

    /// Whether an ALTER with commands is between the two structure versions (left < right).
    bool hasStructureCommandsBetween(Int32 left, Int32 right) const;

    /// Whether a part of version `left` would be read differently once it is said to have version `right` (it is taken into
    /// another table): an ALTER between them has a command that the reads apply (DROP, RENAME, a new type), or dropped an index
    /// or a projection, whose files stay in the part and are found by name only. A change of a type without a mutation (a
    /// metadata-only or a lazy one) has no entry and is not seen here: the reads convert it by the columns of the part itself.
    bool hasReadConversionsBetween(Int32 left, Int32 right) const;

    /// A snapshot of the mutations to execute (not killed, in the current instance of their partitions) for the merge
    /// predicate (design 5.7): as ReplicatedMergeTreeQueue::getCurrentMutationVersion / getNextMutationVersion
    /// (ReplicatedMergeTreeQueue.cpp:2012-2039), two parts may merge only when their current mutation version is the same.
    struct MergeState
    {
        std::map<String, std::map<Int64, StatusPtr>> by_partition;
        Int64 getCurrentMutationVersion(const String & partition_id, Int64 data_version) const;
        Int64 getNextMutationVersion(const String & partition_id, Int64 data_version) const;
    };
    std::shared_ptr<const MergeState> getMergeState() const;

private:
    template <typename Predicate>
    bool anyStructureCommandBetween(Int32 left, Int32 right, const Predicate & predicate) const;

    class Snapshot;

    void updateImpl(const zkutil::ZooKeeperPtr & zookeeper, Coordination::WatchCallbackPtr watch);
    /// Design 5.7, the completion of `entry`: in every affected partition that is still the instance of the entry, (1) no
    /// committing block number below the version, then (2) read directly from Keeper: no part record (not covered by a drop
    /// range) and no intention result with a data version below it. Patch parts come with step 9.
    bool checkDone(const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeMutationEntry & entry) const;
    /// Returns false if the database cannot process metadata alters now; nothing was changed then.
    [[nodiscard]] bool applyStructureVersion(
        const zkutil::ZooKeeperPtr & zookeeper, Int32 version, const String & metadata_str, const String & columns_str,
        int64_t expected_replica_czxid, bool allow_equal_version = false,
        const Coordination::Stat * expected_version_stat = nullptr);
    /// Writes `replicas/<r>/metadata_version` (and the per-replica copies of `metadata` and `columns`, if they exist) and
    /// remembers the published version: a failed write is retried by the next applyStructure() even if the local version
    /// did not grow (design 5.7, as executeMetadataAlter). Always checks the replica instance: another replica may have been
    /// created under the same name meanwhile.
    void publishReplicaMetadataVersion(
        const zkutil::ZooKeeperPtr & zookeeper, Int32 version, const String & metadata_str, const String & columns_str,
        int64_t expected_replica_czxid, const Coordination::Stat * expected_version_stat = nullptr);
    /// Rebuilds the indices from `by_znode` and `partition_instances`.
    void rebuildLocked();
    void checkWaitInterrupted(const ContextPtr & query_context) const;

    StorageSharedMergeTree & storage;
    LoggerPtr log;

    /// One round at a time (the updater and a waiting query may run one).
    std::mutex update_mutex;
    /// One structure application at a time (several paths may call applyStructure() at once: the parts updater, the waits of
    /// ALTER and the startup). Kept apart from update_mutex so alter() may hold the alter lock and call update() without waiting
    /// for a structure application.
    std::mutex apply_structure_mutex;

    mutable std::mutex mutex;
    std::map<String, StatusPtr> by_znode;
    /// From a new session until the parts are loaded in it: ALTER entries may have come and gone unseen while this replica was away,
    /// and still do before it is active.
    std::atomic<bool> was_away {false};
    /// The entries to execute: not killed, in the current instance of the partition.
    ByPartition by_partition;
    /// The data entries for the reads (on-fly conversions), in their current partition instances.
    ByPartition by_partition_for_reads;
    bool has_clear_for_reads = false;   /// Some of them are the CLEAR commands of an ALTER.
    /// Table-wide ALTER entries for reads by structure version, independent of partitions and block numbers. Killed ALTERs
    /// remain because their structure is not rolled back.
    std::map<Int32, StatusPtr> alter_mutations_by_version;
    std::map<String, int64_t> partition_instances;
    struct PartInProgress
    {
        String partition_id;
        String source_part;
        Int64 source_data_version = 0;
        Int64 result_mutation_version = 0;
        int64_t partition_instance = 0;   /// The czxid of `block_numbers/<p>` the mutation task applies to.
    };
    std::map<UInt64, PartInProgress> parts_in_progress;
    /// Whether the part mutation in progress belongs to the entry (its partition instance and version range).
    static bool isPartInProgressOf(const PartInProgress & in_progress, const SharedMergeTreeMutationEntry & entry);
    /// Whether a part mutation of the entry runs on this replica. Under `mutex`.
    bool hasPartInProgressLocked(const SharedMergeTreeMutationEntry & entry) const;
    UInt64 next_part_in_progress_id = 0;
    MutationCounters counters;
    /// The finished, not killed ALTER entries of the current partition instances (rebuildLocked), for getCounters().
    std::vector<StatusPtr> finished_alters_for_counters;
    /// The last structure version written to `replicas/<r>/metadata_version` in this session; -1 until the first write. Reset
    /// by invalidateSession() (a new session).
    std::atomic<Int32> published_replica_metadata_version {-1};
};

}
