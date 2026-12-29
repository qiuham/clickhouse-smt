#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Storages/SharedMergeTree/ReduceBlockingPartsTask.h>
#include <Storages/SharedMergeTree/SharedMergeTreeReplicaSet.h>
#include <Core/Types.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/IKeeper.h>

#include <filesystem>

#include <map>
#include <memory>
#include <optional>
#include <set>
#include <vector>


namespace zkutil
{
class ZooKeeper;
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}


namespace DB
{

class StorageSharedMergeTree;

/// A node of `{table}/outdated_parts` (design 6.1): the sources of one commit, written by that commit. The text format is
/// [inferred]; the point at which the parts left the set of parts is the czxid of the node.
struct OutdatedPartsBatch
{
    struct Part
    {
        String name;
        /// The czxid of the record of the part in `parts/<partition>`.
        int64_t record_czxid = 0;
    };

    String partition_id;
    std::vector<Part> parts;
    /// The smallest structure version of the parts, when the writer knows it (design 5.7: an ALTER entry is not truncated
    /// while an outdated part that can still be read is older than it; a batch without it blocks the truncation).
    std::optional<Int32> min_metadata_version;

    String toString() const;
    static OutdatedPartsBatch parse(const String & value);

    /// The Creates that put the batch into `{table}/outdated_parts`. Setting `shared_merge_tree_use_outdated_parts_compact_format`
    /// (MergeTreeSettings.cpp:1609, default on since 25.9 "outdated parts v3"): on, one node `batch-N` for the whole batch; off,
    /// one node `part-N` per part, the same text with one part [inferred]. Readers take every child as a batch, so both coexist.
    void addCreateRequests(const std::filesystem::path & table_path, bool compact, Coordination::Requests & ops) const;
    static bool useCompactFormat(const StorageSharedMergeTree & storage);
};

/// A node of `{table}/condemned_parts/<part name>` and of `{table}/snapshot_parts/<part name>` (design 6.2, 6.4). [inferred]
struct CondemnedPartRecord
{
    String partition_id;
    int64_t record_czxid = 0;
    int64_t moved_zxid = 0;

    String toString() const;
    static CondemnedPartRecord parse(const String & value);
};

/** Confirms that no replica reads the outdated parts any more and moves them to `condemned_parts` (design 6.2; the name of the
  * thread is official: MergeTreeSettings.cpp, `shared_merge_tree_inactive_replica_cutoff_seconds`).
  *
  * A batch of `outdated_parts` is handled by the `shared_merge_tree_outdated_parts_group_size` active replicas that the
  * rendezvous hash of the batch name and the replica name picks. They ask every active replica (themselves directly) about at
  * most `shared_merge_tree_max_outdated_parts_to_process_at_once` parts at a time, and move the parts that every replica answered
  * "not used" for in one multi that also checks the version of `{table}/replicas` read before the questions. A replica that has
  * been inactive for less than `shared_merge_tree_inactive_replica_cutoff_seconds` (0: two session timeouts) blocks the move.
  */
class OutdatedPartsQuorumThread
{
public:
    explicit OutdatedPartsQuorumThread(StorageSharedMergeTree & storage_);

    void start();
    void stop();
    void trigger();

private:
    void run();
    void runImpl();
    /// Removes the patch parts that no active base part (or intention, or committing block) needs any more (design 5.9, as
    /// MergeTreeData::clearUnusedPatchParts, checked directly in Keeper): the record leaves as one batch of `outdated_parts`.
    /// Returns the number of patch parts that the virtual parts know but this replica has not loaded (they cannot be cleaned
    /// here); `missing_example` is one of them.
    size_t cleanupUnusedPatches(const zkutil::ZooKeeperPtr & zookeeper, String & missing_example);
    /// Returns the active replicas (name -> host value), or nothing if a replica that is inactive since less than the cutoff
    /// blocks the removal now.
    std::optional<std::map<String, String>> readReplicas(const zkutil::ZooKeeperPtr & zookeeper, int32_t & replicas_version);
    /// Remembers since when the inactive replicas are inactive. False if one of them blocks the removal now.
    bool updateInactiveReplicas(const SharedMergeTreeReplicaSet::Snapshot & snapshot, UInt64 session_timeout_ms);
    /// Records the outcome of one table-wide cleanup: the consecutive failed rounds are logged with a fixed text, so a cleaner
    /// that keeps failing is distinguishable from a transient one. A success (or losing the role) resets the counter.
    void noteCleanup(const String & work, bool ok, const String & detail = "");
    /// Moves the confirmed parts (name, record czxid) of a batch to `condemned_parts`.
    void moveToCondemned(const zkutil::ZooKeeperPtr & zookeeper, const String & batch_name, int64_t batch_czxid,
        int32_t replicas_version, const std::set<std::pair<String, int64_t>> & confirmed);

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;

    /// An inactive replica: since when it is inactive here, and the mzxid of its `host` then (design 6.2 item 4: an activation
    /// sets `host`, so another mzxid is another inactivity). Kept across failed reads and lost sessions.
    struct Inactivity
    {
        time_t since = 0;
        int64_t host_mzxid = 0;
    };
    std::map<String, Inactivity> inactive_replicas;
    /// The cache of the old-hash cleanup (ReduceBlockingPartsTask::clearOldDeduplicationHashes) for `deduplication_hashes`;
    /// used by the task only, cleared when this replica is not the table cleaner and after stop().
    DeduplicationHashesCache cached_stats_for_deduplication_hashes;
    /// The table-wide cleanups that failed: how many rounds in a row, since when. Used by the task only.
    struct CleanupFailure
    {
        size_t rounds = 0;
        time_t since = 0;
    };
    std::map<String, CleanupFailure> cleanup_failures;
};

}
