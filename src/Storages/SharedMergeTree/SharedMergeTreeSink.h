#pragma once

#include <Interpreters/InsertDeduplication.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <exception>
#include <optional>


namespace DB
{

class StorageSharedMergeTree;
struct SharedMergeTreeWriteBarrier;

/// The memo id M of one publish and its bucket `memo_ids/<B>` (design 5.3): created by the publish multi itself, it decides
/// whether a multi with an unknown outcome was applied, also after the published parts were merged away. Used by the inserts and
/// by the patch parts of lightweight updates.
struct SharedMergeTreePublishMemo
{
    /// Chosen once, kept through all the attempts of the publish.
    String id;
    /// Chosen before the first send; again only when the multi was refused because the bucket was closed.
    String bucket_path;
    Coordination::Stat bucket_stat;

    /// Opens the bucket of the current time. Returns false if it is closed already.
    bool chooseBucket(const ZooKeeperWithFaultInjectionPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier);
    /// Two requests: the check of the open bucket instance, then the creation of the memo node with `value`.
    void addRequests(Coordination::Requests & ops, const String & value) const;
    /// After the session fence: whether the multi was applied; nullopt if it cannot be decided. Throws on a hardware error.
    std::optional<bool> isCommitted(const zkutil::ZooKeeperPtr & fenced_zookeeper) const;
};

/** Writes inserts into a SharedMergeTree table. Every part is published by one Keeper multi (design 5.3): the disk transaction
  * of the part (its file nodes) and, as `additional_requests`, the record of the part, the deduplication hashes, the removal of
  * the block number lock, and the memo id of this publish.
  *
  * The memo id M is chosen once per part and kept through all its attempts, in a bucket `memo_ids/<B>` chosen before the first
  * attempt. When the outcome of an attempt is unknown (a hardware error), the next step of the retry loop reads M and then B
  * (with the main session, after the session fence of the commit): M is there -> committed; M is not there and B is still the
  * same open instance -> not committed, try again with a new block number; otherwise the outcome stays unknown and the objects
  * of the part are kept (UNKNOWN_STATUS_OF_INSERT).
  *
  * Deduplication is the unified one of ReplicatedMergeTree (`deduplication_hashes`, sync and async inserts alike).
  */
class SharedMergeTreeSink : public SinkToStorage
{
public:
    SharedMergeTreeSink(
        bool async_insert_,
        StorageSharedMergeTree & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        size_t max_parts_per_block_,
        ContextPtr context_);

    ~SharedMergeTreeSink() override;

    String getName() const override { return "SharedMergeTreeSink"; }

    void onStart() override;
    void consume(Chunk & chunk) override;
    void onFinish() override;

    /// Closes and removes the memo buckets older than `remove_timeout_seconds` (design 5.3, setting
    /// `shared_merge_tree_memo_ids_remove_timeout_seconds`), with Keeper time only. Returns the number of removed buckets.
    /// The memo protocol belongs to the writer, as ReplicatedMergeTreeCleanupThread::clearOldBlocks to the deduplication.
    static size_t clearOldMemoIds(
        const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, Int64 remove_timeout_seconds, LoggerPtr log);

private:
    struct PartToCommit
    {
        /// The input of the part, never given to the writer itself (see writePart()).
        BlockWithPartition block_with_partition;
        /// The structure the input and the part have.
        StorageMetadataPtr metadata;
        DeduplicationInfo::Ptr deduplication_info;
        MergeTreeTemporaryPartPtr temp_part;
        UInt64 elapsed_ns;
        ProfileEvents::Counters part_counters;
        /// The part went to commitPart(), which removes, keeps or publishes its objects; otherwise nothing refers to them.
        bool sent = false;
    };

    ZooKeeperWithFaultInjectionPtr createKeeper(const String & name) const;
    /// Writes a temporary part from a copy of `part_input` (the writer consumes its input).
    MergeTreeTemporaryPartPtr writePart(const BlockWithPartition & part_input, const StorageMetadataPtr & part_metadata) const;
    void commitParts(const ZooKeeperWithFaultInjectionPtr & zookeeper);

    enum class CommitOutcome : uint8_t
    {
        /// The part is published.
        Committed,
        /// Some hashes are in the table already; the part was not published and its objects are removed.
        Duplicate,
        /// The part needs another block number; it was not published, its objects are removed, it is written again.
        Rewrite,
    };

    struct CommitResult
    {
        CommitOutcome outcome;
        std::vector<DeduplicationHash> conflicts;
        /// The committed part is the local object (renamed and committed in the working set), not a part loaded again.
        bool local_part_committed = false;
    };

    /// Publishes the part (design 5.3).
    CommitResult commitPart(
        const ZooKeeperWithFaultInjectionPtr & zookeeper,
        MergeTreeData::MutableDataPartPtr & part,
        const std::vector<DeduplicationHash> & deduplication_hashes);

    /// Reads the parts that hold the conflicting hashes. A hash left by an older instance of the partition (created before
    /// the current `block_numbers/<partition>`) is removed and is not a conflict (design 5.3). Hits of the cache count only
    /// if the hash is in Keeper. A hash that is gone now, or whose part is under a drop range (both as read from Keeper), is not
    /// a conflict; a hash that does not hold a part of the partition is damaged metadata: CORRUPTED_DATA.
    std::vector<DeduplicationHash> resolveConflicts(
        const ZooKeeperWithFaultInjectionPtr & zookeeper,
        const String & partition_id,
        std::vector<DeduplicationHash> conflicts,
        bool from_cache) const;

    StorageSharedMergeTree & storage;
    StorageMetadataPtr metadata_snapshot;
    const size_t max_parts_per_block;
    ContextPtr context;
    const bool is_async_insert;
    const bool deduplicate;
    LoggerPtr log;

    std::vector<PartToCommit> parts_to_commit;
    UInt64 deduplication_cache_version = 0;
    std::exception_ptr too_many_parts_exception;
    UInt64 num_blocks_processed = 0;
};

}
