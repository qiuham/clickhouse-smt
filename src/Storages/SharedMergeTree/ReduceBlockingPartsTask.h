#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>

#include <chrono>
#include <mutex>


namespace DB
{

class StorageSharedMergeTree;

/** Reduces the blocking parts (drop ranges) of a SharedMergeTree table (design 5.6): the background task that removes the
  * records, intentions and deduplication hashes covered by a drop range from Keeper in batches, and then removes the range
  * record itself once nothing it covers is left. Controlled by `allow_reduce_blocking_parts_task` (setting text:
  * "Background task which reduces blocking parts for shared merge tree tables") and by
  * `SYSTEM STOP/START REDUCE BLOCKING PARTS` (ActionLocks::ReduceBlockingParts); after a round that did nothing it waits
  * `reduce_blocking_parts_sleep_ms`. The name is official (the setting); the algorithm is [推断] (design step 7 report).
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

    /// Removes the deduplication hashes of the partition whose part (the value) is inside `range`, in batches.
    static void clearDeduplicationHashes(const StorageSharedMergeTree & storage, const String & partition_id, const MergeTreePartInfo & range);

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

    static constexpr size_t HASHES_BATCH = 100;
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
