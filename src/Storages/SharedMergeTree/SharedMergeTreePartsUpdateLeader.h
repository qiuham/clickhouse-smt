#pragma once

#include <Storages/SharedMergeTree/VirtualParts.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Types.h>
#include <Common/Logger.h>

#include <atomic>
#include <filesystem>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace DB
{

class StorageSharedMergeTree;

/** The parts-update leader election and the view snapshot it serves (design 5.10, step 11).
  *
  * The official settings give the limits and the recheck period (30 + random 0..10 s); the node layout
  * `parts_update_leaders/<az>/leader-NNNNNN` and the protocol below are [inferred].
  *
  * A leader node is ephemeral and its value carries the replica name, the `is_active` generation of the replica and the
  * protocol version. Only a replica that sees a free slot creates a node; the deterministic global order (AZ name, then
  * sequence rank, up to the limits) decides who stays; the others remove their node and count
  * SharedMergeTreeVirtualPartsUpdatesLeaderFailedElection. The leader generation is the explicit pair
  * (czxid, version) of the election node (compared lexicographically, no packing into one integer). A receiver only accepts a
  * reply of the generation that is still elected and whose replica `is_active` generation still matches; a late reply of an
  * old leader is dropped.
  *
  * A leader watches the election directories, its own node and (through the parts updater) every partition. After a new
  * election / generation change it runs one complete direct read of Keeper before it serves. The snapshot is the complete
  * view of one direct round: the mzxid of `virtual_parts` read BEFORE the partitions and the alter_partition_version read
  * before the partitions, the round id and the five-tuple of every partition.
  */
class SharedMergeTreePartsUpdateLeader
{
public:
    struct Generation
    {
        int64_t czxid = 0;
        Int32 version = 0;

        bool valid() const { return czxid != 0; }
        bool operator==(const Generation & other) const { return czxid == other.czxid && version == other.version; }
        bool operator!=(const Generation & other) const { return !(*this == other); }
        bool operator<(const Generation & other) const
        {
            return czxid != other.czxid ? czxid < other.czxid : version < other.version;
        }
        static Generation fromStat(const Coordination::Stat & stat) { return {stat.czxid, stat.version}; }
    };

    struct Snapshot
    {
        bool valid = false;
        bool complete = false;
        Generation generation;
        int64_t replica_generation = 0;
        UInt64 round_id = 0;
        UInt64 listing_round = 0;
        int64_t view_zxid = 0;
        Int32 alter_partition_version = 0;
        VirtualParts::Partitions partitions;
        std::set<String> incomplete;

        Strings getPartitionNames() const;
    };
    using SnapshotPtr = std::shared_ptr<const Snapshot>;

    struct LeaderInfo
    {
        String replica;
        String path;
        Generation generation;
        int64_t replica_generation = 0;
        String availability_zone;
    };

    explicit SharedMergeTreePartsUpdateLeader(StorageSharedMergeTree & storage_);

    /// Lifecycle: called after the replica activation completed its first full read; stopped on partialShutdown / shutdown.
    void start();
    void stop();
    /// Schedules a re-election round (watches, a changed replica generation).
    void trigger();

    bool isLeader() const;
    /// The generation of this replica as a leader (invalid when it is not one).
    Generation getGeneration() const;
    bool isServing() const;
    const String & getAvailabilityZone() const { return availability_zone; }

    /// Called by the parts updater after a direct Keeper round of this leader. Marks the leader serving once a complete view
    /// was read. `round_generation`, `round_replica_generation`: of this replica when the round began; the view of a round that began
    /// under another leadership is dropped.
    void onLeaderViewUpdated(const Generation & round_generation, int64_t round_replica_generation,
        UInt64 round_id, int64_t view_zxid, Int32 alter_partition_version,
        UInt64 listing_round, const VirtualParts::Partitions & partitions, const std::set<String> & incomplete, bool complete);

    /// The snapshot to answer a request with the required lower bound: if the required zxid is ahead of this leader's view,
    /// waits a bounded window for the next complete round (coalescing all waiters) and triggers the updater once.
    SnapshotPtr getSnapshot(const zkutil::ZooKeeperPtr & zookeeper, int64_t required_view_zxid, UInt64 wait_ms);

    /// Finds the current leader of the table in Keeper: the fresh replica set must show the candidate replica active with
    /// exactly the generation stored in its election node value; prefers a leader of the same AZ.
    std::optional<LeaderInfo> findLeader(const zkutil::ZooKeeperPtr & zookeeper) const;
    /// Whether `path` is still the election node of `generation`.
    static bool verifyGeneration(const zkutil::ZooKeeperPtr & zookeeper, const String & path, const Generation & generation);
    /// Whether the replica at `replica_path` is active with exactly `replica_generation` (`is_active` czxid).
    static bool verifyActiveGeneration(const zkutil::ZooKeeperPtr & zookeeper, const String & replica_path, int64_t replica_generation);
    /// The answering replica verifies its own election node and its `is_active` generation before serving a snapshot.
    bool verifySelfActive(const zkutil::ZooKeeperPtr & zookeeper) const;

    /// The value of a leader node: replica name, the replica `is_active` generation and the protocol version.
    static String makeNodeValue(const String & replica_name, int64_t replica_generation);
    static bool parseNodeValue(const String & value, String & replica_name, int64_t & replica_generation, String & protocol_version);

private:
    struct Candidate
    {
        String availability_zone;
        String name;
        String path;
        String replica;
        int64_t replica_generation = 0;
        String protocol_version;
        Generation generation;
    };

    void run();
    bool update();
    void resetState(bool release_node);
    void scheduleNext(UInt64 milliseconds);
    /// Whether at least one parts-update leader is allowed: 0 means 0 (no leaders, every replica reads Keeper itself).
    bool leadersAllowed() const;
    void collectCandidates(const zkutil::ZooKeeperPtr & zookeeper, const std::filesystem::path & root, const Strings & zones,
        std::map<String, std::vector<Candidate>, std::less<>> & by_zone,
        const std::map<String, int64_t> * active_generations = nullptr) const;
    std::vector<Candidate> selectLeaders(const Strings & zones,
        const std::map<String, std::vector<Candidate>, std::less<>> & by_zone) const;

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    String availability_zone;
    BackgroundSchedulePoolTaskHolder task;

    mutable std::mutex mutex;
    String node_path;
    Generation generation;
    bool serving = false;
    std::atomic<bool> started {false};
    SnapshotPtr snapshot;
    std::condition_variable snapshot_cv;
};

}
