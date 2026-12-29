#pragma once

#include <Core/Types.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/AggregatedMetrics.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/IKeeper.h>

#include <atomic>
#include <chrono>
#include <ctime>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>


namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeMinActiveReplicas;
    extern const Metric SharedMergeTreeMinInactiveReplicas;
    extern const Metric SharedMergeTreeMinReplicas;
    extern const Metric SharedMergeTreeMaxActiveReplicas;
    extern const Metric SharedMergeTreeMaxInactiveReplicas;
    extern const Metric SharedMergeTreeMaxReplicas;
}

namespace zkutil
{
class ZooKeeper;
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

class StorageSharedMergeTree;

/** The replicas of a SharedMergeTree table as this server knows them: `{table}/replicas/<r>` with `is_active` and `host`
  * (design 5.11). One place reads them for every user of the table (the merge selection and takeover, the coordinator, the
  * confirmation of outdated parts, the parts removal, system.replicas, the waits of ALTER).
  *
  * The official names are the setting `shared_merge_tree_replica_set_max_lifetime_seconds` and the events
  * `SharedMergeTreeReplicaSetUpdatesFromZooKeeper*` (an "update replica set" task); how the official cache is kept is not
  * known [inferred]: here a snapshot is kept until a watch says it changed (the version of `replicas`, set by every activation, and
  * each `is_active`, which goes with the session) or until it is older than the lifetime. A user whose Keeper multi depends on
  * the read (it checks the version of `replicas`) asks for a fresh read.
  */
class SharedMergeTreeReplicaSet
{
public:
    struct Replica
    {
        String name;
        bool active = false;
        /// The czxid of its `is_active`: the generation of the active replica (design 5.5).
        int64_t active_czxid = 0;
        bool has_host = false;
        String host;
        Coordination::Stat host_stat;
    };

    struct Snapshot
    {
        int32_t replicas_version = 0;
        std::vector<Replica> replicas;
        time_t read_time = 0;

        std::vector<String> getActive() const;
    };
    using SnapshotPtr = std::shared_ptr<const Snapshot>;

    explicit SharedMergeTreeReplicaSet(StorageSharedMergeTree & storage_);
    ~SharedMergeTreeReplicaSet();

    /// The background refresh task (step 11, D2): the interval is uniform in [0, shared_merge_tree_replica_set_max_lifetime_seconds];
    /// for the official special value 0 it is uniform in [0, 200 ms]. Runs `SharedMergeTreeReplicaSetUpdateTaskRuns` and
    /// publishes the aggregated `SharedMergeTree{Min,Max}{Active,Inactive,}Replicas` metrics of all active tables.
    void start();
    void stop();
    void trigger();
    /// Removes this table from the aggregated replica metrics (full shutdown / drop).
    void unregisterMetrics();

    /// `fresh`: read Keeper now, whatever is cached. A non-fresh read is throttled to 200 ms when the watches marked the
    /// snapshot changed (lazy cache); the strongly consistent paths pass `fresh = true`.
    SnapshotPtr get(const zkutil::ZooKeeperPtr & zookeeper, bool fresh = false);
    /// The cached snapshot only (no Keeper read): used by the pure-memory interserver endpoints.
    SnapshotPtr getCached() const;
    std::vector<String> getActive(const zkutil::ZooKeeperPtr & zookeeper) { return get(zookeeper)->getActive(); }
    /// Forget the cached snapshot (a new session: the watches of the old one are gone).
    void invalidate();

    /// The place of `replica` in the rendezvous hash order of `key` over `replicas`: 0 is the first (the largest hash, then the
    /// largest name). Nothing if `replica` is not one of `replicas`. One implementation for the division of the batches
    /// (OutdatedPartsQuorumThread), the part removal (SharedMergeTreePartsRemover) and the table-wide cleanup.
    static std::optional<size_t> getRendezvousRank(const String & key, const Strings & replicas, const String & replica);

private:
    void run();
    void scheduleNext();

    struct RefreshTrigger
    {
        std::mutex mutex;
        std::function<void()> fn;
        void notify()
        {
            std::lock_guard lock(mutex);
            if (fn)
                fn();
        }
        void reset()
        {
            std::lock_guard lock(mutex);
            fn = nullptr;
        }
    };
    /// The watch of all the reads of one session. One callback object: the Keeper client keeps a callback until its node changes,
    /// and only the same object is not registered again by the next read. Its counter tells whether something changed since a
    /// read began; shared with the callback, so a late watch after the table is gone is harmless.
    struct Watch
    {
        std::shared_ptr<std::atomic<UInt64>> changes;
        Coordination::WatchCallbackPtr callback;
    };
    Watch makeWatch() const;

    /// Reads Keeper and, in one lock at the end, replaces `cached` and `cached_changes` together: a stale snapshot is never
    /// paired with a newer counter of changes. `generation_at_start` guards against invalidate() during the read (a new session).
    SnapshotPtr read(const zkutil::ZooKeeperPtr & zookeeper, uint64_t generation_at_start, Watch session_watch);

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;
    std::atomic<bool> started {false};
    std::shared_ptr<RefreshTrigger> refresh_trigger;
    /// The time of the last read in milliseconds (monotonic), for the 200 ms lazy-cache throttle.
    std::chrono::steady_clock::time_point last_read_time;
    bool has_read TSA_GUARDED_BY(mutex) = false;
    bool unregistered TSA_GUARDED_BY(mutex) = false;
    /// The counts of this table in the metrics over all the tables of the server.
    struct Metrics
    {
        AggregatedMetrics::GlobalQuantile min_active{CurrentMetrics::SharedMergeTreeMinActiveReplicas};
        AggregatedMetrics::GlobalQuantile max_active{CurrentMetrics::SharedMergeTreeMaxActiveReplicas};
        AggregatedMetrics::GlobalQuantile min_inactive{CurrentMetrics::SharedMergeTreeMinInactiveReplicas};
        AggregatedMetrics::GlobalQuantile max_inactive{CurrentMetrics::SharedMergeTreeMaxInactiveReplicas};
        AggregatedMetrics::GlobalQuantile min_total{CurrentMetrics::SharedMergeTreeMinReplicas};
        AggregatedMetrics::GlobalQuantile max_total{CurrentMetrics::SharedMergeTreeMaxReplicas};
    };
    std::optional<Metrics> metrics;
    mutable std::mutex mutex;
    SnapshotPtr cached;
    Watch watch;
    /// The counter of the watch when the read of `cached` began.
    UInt64 cached_changes = 0;
    /// Increased by invalidate(): a read started before it must not write its snapshot back (the watches of the old session
    /// are gone).
    uint64_t generation = 0;
};

}
