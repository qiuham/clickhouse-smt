#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>

#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <vector>


namespace DB
{

class StorageSharedMergeTree;

/// A drop range as it is in Keeper. It ends the deduplication hashes of the parts it covers that were created before it: every
/// writer below its block number has finished when it is committed, so a later hash with such a part name belongs to a new
/// instance of the partition.
struct KeeperDropRange
{
    MergeTreePartInfo info;
    int64_t czxid = 0;

    bool endsHash(const MergeTreePartInfo & part, int64_t hash_czxid) const { return hash_czxid < czxid && info.contains(part); }
};

/// A deduplication hash node, as cached by the old-hash cleanup (the instance it was judged by).
struct HashInstance
{
    int64_t ctime = 0;
    int64_t czxid = 0;
    int32_t version = 0;
};
using DeduplicationHashesCache = std::map<String, HashInstance>;

/// A deduplication hash to remove, by the exact instance it was judged by (version and czxid).
struct HashRemoval
{
    String path;
    int32_t version = 0;
    int64_t czxid = 0;
};

/** Reduces the blocking parts (drop ranges) of a SharedMergeTree table (design 5.6): the background task that removes the
  * records, intentions and deduplication hashes covered by a drop range from Keeper in batches, and then removes the range
  * record itself once nothing it covers is left. Controlled by `allow_reduce_blocking_parts_task` (setting text:
  * "Background task which reduces blocking parts for shared merge tree tables") and by
  * `SYSTEM STOP/START REDUCE BLOCKING PARTS` (ActionLocks::ReduceBlockingParts); after a round that did nothing it waits
  * `reduce_blocking_parts_sleep_ms`. The name is official (the setting); the algorithm is [inferred] (design step 7 report).
  */
class ReduceBlockingPartsTask
{
public:
    explicit ReduceBlockingPartsTask(StorageSharedMergeTree & storage_);

    void start();
    void stop();
    void trigger();

    /// Reduces the ranges of one partition synchronously (FORGET PARTITION, design 5.12).
    bool reducePartition(const String & partition_id);

    /// The patch partitions of `partition_id` (`parts/patch-*-<p>` and `block_numbers/patch-*-<p>`): returns the path of one that
    /// is not empty (a patch part, an intention or a block number lock), if any. `parts_root_stat` is the stat of `parts` read
    /// with its children, before the patch partitions: a multi that checks its version and cversion fails if a patch was
    /// published or a patch partition was created after the check (FORGET PARTITION and the automatic cleanup must not reset
    /// the block numbers of a partition whose old patches would then apply to the new parts).
    static std::optional<String> findNonEmptyPatchPartition(
        const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, const String & partition_id, Coordination::Stat & parts_root_stat);

    /// The drop ranges of the partition, read from Keeper now (the view of this replica may be older or newer).
    static std::vector<KeeperDropRange> readDropRanges(
        const ZooKeeperWithFaultInjectionPtr & zookeeper, const StorageSharedMergeTree & storage, const String & partition_id);

    /// Whether the node `hash_name` of `deduplication_hashes` is a hash of the partition: `<partition>_<number>_<number>`
    /// (DeduplicationHash::getBlockId), not only the same prefix.
    static bool isDeduplicationHashOf(const String & partition_id, const String & hash_name);

    /// The part in the value of a deduplication hash of `partition_id`; nothing if the value is not a part of that partition that
    /// an insert can write (the node is damaged: nobody can say whether the inserted data is there).
    static std::optional<MergeTreePartInfo> parseDeduplicationHash(
        const StorageSharedMergeTree & storage, const String & partition_id, const String & value);

    /// Removes the hashes ended by `ranges`. `zookeeper` is the session that read the ranges, so it sees every such hash.
    /// False: a hash that may belong to a range could not be read or understood. The range must stay then: without it the hash
    /// would be a duplicate for ever.
    [[nodiscard]] static bool clearDeduplicationHashes(
        const zkutil::ZooKeeperPtr & zookeeper, const StorageSharedMergeTree & storage, const std::vector<KeeperDropRange> & ranges);

    /// Removes exactly these instances of the deduplication hashes, in batches. `read_again` gives those of the paths that are
    /// still to be removed after a conflict: only the same instance (the same czxid) is retried, a newer one is left to the next
    /// round (it was not the one judged expired).
    static void removeDeduplicationHashes(
        const zkutil::ZooKeeperPtr & zookeeper, const std::vector<HashRemoval> & removals,
        const std::function<std::vector<HashRemoval>(const std::vector<String> & paths)> & read_again);

    /// Removes the hashes outside the deduplication window, by the rules of ReplicatedMergeTreeCleanupThread::clearOldBlocks.
    /// That one removes by the version only, with a cached ctime: here DROP PARTITION removes hashes too, and the same hash
    /// inserted again (version 0 as well) would be removed as the old one. Returns the number of the expired.
    static size_t clearOldDeduplicationHashes(
        const zkutil::ZooKeeperPtr & zookeeper, const StorageSharedMergeTree & storage, DeduplicationHashesCache & cache);

    /// Whether the part `info` is covered by a drop range (blocking part) of its partition in Keeper (design 5.6): such a part
    /// must not be removed by a command that removes one part.
    static bool coveredByDropRange(
        const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info);

    /// The deduplication hashes whose part (the value) is inside `info`, as CheckStat + Remove requests for a multi that
    /// removes `info` (DROP PART and the detach of a broken part). No range is written that would end a hash left behind, so
    /// every hash of the partition is read and understood, or the caller changes nothing.
    static void addHashRemovals(
        const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info,
        Coordination::Requests & ops);

private:
    void run();
    /// One pass over every range of the virtual parts; returns whether anything was removed.
    bool reduce();
    /// Removes the Keeper nodes of a partition that has had no record and no block number lock for
    /// `shared_merge_tree_empty_partition_lifetime` (by the Keeper mtime of `parts/<p>`), if
    /// `shared_merge_tree_enable_automatic_empty_partitions_cleanup` (official settings, design 5.12); never while an
    /// unfinished mutation applies to the partition. One multi checks both instances, as FORGET PARTITION.
    void cleanupEmptyPartitions();
    /// Removes the patch parts of the partition covered by `range` (their data version is inside it), so they do not come
    /// back after the range is removed (design 5.9). Returns whether anything was removed.
    bool clearCoveredPatches(const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, const MergeTreePartInfo & range);

    /// The loop of one range: batches of its covered records, then the range itself when nothing is left.
    bool reduceRange(
        const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, const String & range_name,
        const MergeTreePartInfo & range);

    static constexpr size_t HASHES_BATCH = 100;   /// Removals per request (the reads follow `keeper_multiread_batch_size`).
    static constexpr size_t MAX_PARTS_PER_BATCH = 100;
    static constexpr size_t MAX_ITERATIONS = 10000;

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;

    /// Since when this process first saw each partition empty (design 5.7, S5): the monotonic clock of this server, keyed by
    /// the Keeper stat of `parts/<p>` (a change of the partition restarts the time), not by the Keeper mtime compared with
    /// the local wall clock.
    struct EmptySince
    {
        int64_t czxid = 0;
        int32_t version = 0;
        int32_t cversion = 0;
        int64_t pzxid = 0;
        std::chrono::steady_clock::time_point first_seen;
    };
    std::map<String, EmptySince> empty_partitions;
};

}
