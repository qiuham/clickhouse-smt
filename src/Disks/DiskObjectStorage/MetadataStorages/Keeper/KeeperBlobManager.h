#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <base/defines.h>

#include <atomic>
#include <deque>
#include <functional>
#include <unordered_map>
#include <map>
#include <mutex>

namespace DB
{

/// A pending copy record: the pure disk-layer register of the object copies that a
/// MetadataStorageFromKeeperTransaction makes for a cross-format hard link (`copyObjects`, design 4.5).
/// The node lives at `_blob_manager/pending_copies/<ServerUUID>/<escaped disk name>/<record id>`; the value
/// carries the (key, size) list and the state machine:
///   prepared -> committed  by the commit multi (CheckStat + Remove, together with publishing the part);
///   prepared -> aborted   by the cancellation path (CheckStat + Set(aborted)); only then may the S3 copies go;
///   prepared/aborted -> dead   by a reclaimer (CheckStat + Remove + Create(dead/<n>)).
/// The three transitions are mutually exclusive on the same node instance (version, czxid).
struct PendingCopyRecord
{
    static constexpr std::string_view STATE_PREPARED = "prepared";
    static constexpr std::string_view STATE_ABORTED = "aborted";
    static constexpr std::string_view TYPE = "copy";

    String type = String(TYPE);
    String state = String(STATE_PREPARED);
    /// The record id, equal to the leaf of the node path.
    String record_id;
    StoredObjects objects;
};

/// The record value: version, type, state, record id, count, then one `size \t escaped-key` per object.
String serializePendingCopyRecord(const String & state, const String & record_id, const StoredObjects & objects);
/// Throws UNKNOWN_FORMAT on a foreign version or type.
PendingCopyRecord parsePendingCopyRecord(const String & data);

/// The subtree `<disk prefix>/_blob_manager` of a disk with metadata in Keeper. It is shared by all servers that mount the disk.
///
///   links/<id>        A hard-linked file. The first hard link of a file moves its record here, and every path of the file
///                     stores only the reference `link:<id>`. The value is a standard DiskObjectStorageMetadata record whose
///                     `ref_count` is the number of paths minus one, as for the local metadata.
///   refcount/<key>    The number of `blobs.list` parts that share the object `<key>`; created only for objects shared by two or more
///                     (CurrentMetrics::SharedMergeTreeBlobRefCounterNodes counts them; ProfileEvents::
///                     SharedMergeTreeBlobRefCounterSharedBlobs counts the increments). No node means one owner.
///   pending_copies/<ServerUUID>/<disk>/<id>   the pending copy records (see PendingCopyRecord).
///   dead/<n>          A batch of objects that nobody references any more, enqueued in the same multi that dropped the last reference.
///                     The enqueue time is the `ctime` of the node.
///   dead/<n>/lock     Ephemeral: the BlobKillerThread of one server is removing the batch.
///
/// Everything that writes `links` or `refcount` is a request of the commit multi (MetadataStorageFromKeeperTransaction).
/// This class owns the dead queue: getBlobsToRemove() leases batches and recordAsRemoved() finishes them.
class KeeperBlobManager
{
public:
    explicit KeeperBlobManager(const String & disk_root_path);

    String linkPath(const String & link_id) const;
    String refcountPath(const String & remote_path) const;
    const String & refcountRoot() const { return refcount_path; }
    /// The `pending_copies` directory (`_blob_manager/pending_copies`).
    const String & pendingCopiesRoot() const { return pending_copies_path; }
    /// The `dead` directory (`_blob_manager/dead`).
    const String & deadRoot() const { return dead_path; }

    /// Atomically consumes one pending copy record: CheckStat(record, version, czxid) + Remove(record) + Create(dead/<n>)
    /// with the real sizes. Returns whether the multi won; a lost race or a Keeper error returns false and leaves the record.
    /// Never throws.
    bool tryReclaimPendingCopyRecord(
        zkutil::ZooKeeper & zookeeper, const String & record_path, const Coordination::Stat & stat, const StoredObjects & objects) const;

    /// Reclaims the terminal pending copy records that are direct children of `namespace_path` (a directory of record nodes).
    /// `aborted` records are terminal; `prepared` records are terminal only when they are older than `min_age_seconds` (by
    /// Keeper mtime) and not reported in-flight by `in_flight_checker` (may be empty). Returns the number of records reclaimed.
    /// Never throws.
    size_t reclaimTerminalPendingCopyRecords(
        zkutil::ZooKeeper & zookeeper,
        const String & namespace_path,
        UInt64 min_age_seconds,
        const std::function<bool(const String &)> & in_flight_checker) const;

    /// Requests that put `objects` into the dead queue (one node per `MAX_OBJECTS_IN_BATCH` objects).
    void addEnqueueRequests(const StoredObjects & objects, Coordination::Requests & requests) const;

    /// The dead-queue batch node value. Exposed (with deserializeBatch) so the orphan reclaim can size batches against
    /// the Keeper request limit without duplicating the batch format.
    static String serializeBatch(const StoredObjects & objects);

    void createNodes(zkutil::ZooKeeper & zookeeper) const;

    /// The BlobKillerThread of the disk calls these two one after another, never concurrently.
    /// `max_count` limits the objects returned (0: no limit); a leased batch keeps the objects not returned.
    IMetadataStorage::BlobsToRemove getBlobsToRemove(
        zkutil::ZooKeeper & zookeeper, const LocationSet & locations, int64_t max_count, UInt64 delay_seconds);
    /// Returns the number of objects whose removal is recorded in Keeper.
    int64_t recordAsRemoved(zkutil::ZooKeeper & zookeeper, const StoredObjects & blobs);

    /// After a successful commit: remembers which batch node each enqueued object went to (the Create responses of the multi,
    /// starting at `first_enqueue_response`), so that hasPendingRemovalBlobs() reads only those batches. Bounded; never throws.
    void rememberEnqueued(const StoredObjects & objects, const Coordination::Responses & responses, size_t first_enqueue_response) noexcept;

    /// Whether some of `blobs` are in a batch that is mature (its delay passed, by Keeper time) and not removed yet: the next
    /// removal round removes them. A young batch is not pending: no round removes it before its time, waiting is useless.
    /// Reads only the batches remembered for these objects, never the whole queue.
    bool hasPendingRemovalBlobs(zkutil::ZooKeeper & zookeeper, const StoredObjects & blobs, UInt64 delay_seconds);

    /// Objects remembered by rememberEnqueued(); the oldest are forgotten above it (they are then not waited for).
    static constexpr size_t MAX_REMEMBERED_OBJECTS = 100'000;
    int64_t getDeadBlobsQueueEstimate(zkutil::ZooKeeper & zookeeper) const;

    /// A CheckStat request that compares only the given fields (the others are -1, see checkNodeStat in KeeperStorageImpl.cpp).
    static Coordination::RequestPtr makeCheckStat(const String & path, int32_t version, int64_t czxid, int64_t ephemeral_owner = -1);

    static constexpr size_t MAX_OBJECTS_IN_BATCH = 1000;
    /// Paths per multi-read: the server setting `keeper_multiread_batch_size` (0: no batches), and not more than half of the
    /// request size limit of this client (`max_request_size`), with `path_bytes` per path. At least 1.
    static size_t multiReadBatch(const zkutil::ZooKeeper & zookeeper, size_t total, size_t path_bytes);

    /// The object keys of a dead-queue batch node (the inverse of serializeBatch). Throws UNKNOWN_FORMAT on a foreign version.
    /// Narrow read-only helper: exposed for the read-only orphan inventory (KeeperBlobReferenceWalker), which must not
    /// re-implement the batch format.
    static StoredObjects deserializeBatch(const String & data);

private:
    struct LeasedBatch
    {
        /// The value of our lock node: tells our lock from any other, also one of another disk object on the same session.
        String token;
        /// The batch as read after the lock was taken; czxid -1 until then.
        Coordination::Stat batch_stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
        /// Our lock; czxid -1 if its creation is not confirmed yet.
        Coordination::Stat lock_stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
        StoredObjects objects;
    };

    /// Finishes every lease: rewrites or removes its batch (dropping `removed`) and removes our lock in one multi.
    /// If the batch changed, removes only our lock. A lease whose outcome is unknown (hardware error) is kept for the next round.
    /// Returns the number of objects of `removed` recorded.
    int64_t releaseLeases(zkutil::ZooKeeper & zookeeper, const StoredObjectSet & removed) TSA_REQUIRES(mutex);
    /// Removes our lock if it is still there (found by token, removed by its czxid and owner).
    /// Returns true if the lock is gone or not ours; false if that is not known (the lease is kept).
    bool releaseLock(zkutil::ZooKeeper & zookeeper, const String & batch_path, const LeasedBatch & lease) const;

    struct Batch
    {
        String path;
        String data;
        Coordination::Stat stat;
    };
    /// The batches of the queue are read in order, one multi-read page (multiReadBatch names) at a time.
    Strings listBatches(zkutil::ZooKeeper & zookeeper) const;
    std::vector<Batch> readBatchPage(zkutil::ZooKeeper & zookeeper, const Strings & names, size_t begin, size_t page_size) const;

    const String root;
    const String links_path;
    const String refcount_path;
    const String pending_copies_path;
    const String dead_path;

    mutable std::mutex mutex;
    /// Batches leased and not finished yet, by node path.
    std::map<String, LeasedBatch> leased TSA_GUARDED_BY(mutex);
    std::mutex remembered_mutex;
    /// Object key -> batch node, and the keys in the order they were remembered.
    std::unordered_map<String, String> remembered_batches TSA_GUARDED_BY(remembered_mutex);
    std::deque<String> remembered_order TSA_GUARDED_BY(remembered_mutex);

    /// Objects per batch seen by the last listing; the queue estimate is the number of batches times this.
    mutable std::atomic<double> objects_per_batch{1.0};

    LoggerPtr log;
};

}
