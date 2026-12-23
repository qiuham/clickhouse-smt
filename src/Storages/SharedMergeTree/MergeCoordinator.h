#pragma once

#include <Common/AggregatedMetrics.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>
#include <Common/SharedMutex.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <chrono>
#include <deque>
#include <map>
#include <optional>
#include <set>
#include <shared_mutex>


namespace CurrentMetrics
{
    extern const Metric CoordinatedMergesCoordinatorRunningMerges;
    extern const Metric CoordinatedMergesCoordinatorAssignedMerges;
}

namespace DB
{

class StorageSharedMergeTree;

/** Way B of the merges (design 5.5): one replica of the table, the merge coordinator, selects merges and distributes them
  * among the replicas (the workers); a worker asks for its merges and claims them in Keeper as way A does. An assignment is
  * not a right to write: the claim in Keeper decides (a late assignment of an old coordinator fails there).
  *
  * Election [推断] (as the old leader election of RMT, LeaderElection.h): an ephemeral sequential node
  * `{table}/merge_coordinator/leader-` per replica whose tasks are activated, valued with the replica name; the smallest is
  * the coordinator. The term of a coordinator is the czxid of its node.
  *
  * The coordinator keeps its state in memory only (a new coordinator starts from Keeper): merges prepared (selected, not
  * assigned), merges assigned to a worker (sent or not yet), and what the workers reported. Official: the settings
  * `shared_merge_tree_merge_coordinator_*`, the events `CoordinatedMergesMergeCoordinator*` and the metrics
  * `CoordinatedMergesCoordinator*`; the rest is [推断] (design step 6 report).
  */
class MergeCoordinator
{
public:
    explicit MergeCoordinator(StorageSharedMergeTree & storage_);

    void start();
    /// Leaves the election and forgets the state (session lost, table stopped).
    void stop();
    void triggerElection();

    /// The answer to a worker (by HTTP or directly).
    MergeAssignmentResponse handleRequest(const MergeAssignmentRequest & request);

    struct Leader
    {
        String replica;
        int64_t term = 0;
    };
    /// The current coordinator of the table according to Keeper.
    static std::optional<Leader> findLeader(const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path);

    int64_t getTerm() const { return term.load(); }

private:
    void runElection();
    void runCoordinator();
    /// Leaves the coordinator role (keeps the election node).
    void resign();

    using Clock = std::chrono::steady_clock;

    struct Prepared
    {
        MergeAssignment merge;
    };
    struct Assigned
    {
        MergeAssignment merge;
        String worker;
        bool sent = false;
        Clock::time_point since;
    };
    struct Worker
    {
        int64_t generation = 0;
        UInt64 capacity = 0;
        UInt64 running = 0;
        bool accepts = false;
        Clock::time_point last_seen;
    };

    /// A fetch of fresh metadata: started (replicas read, the mzxid of `virtual_parts` noted, the parts updater asked to run),
    /// finished once the parts updater completed a round at least that new. Returns whether the view is fresh.
    void startFetch(const zkutil::ZooKeeperPtr & zookeeper);
    bool finishFetch();
    /// Drops prepared merges that cannot be done any more and assignments that are given up.
    void filter();
    /// Selects merges up to `merges_prepare_count`; returns how many were added.
    size_t selectMerges();
    /// Selects merges up to `limit` (the shared slots this round gives to merges); returns how many were added.
    size_t prepareMerges(size_t limit, size_t request_size, size_t active_count);
    /// Assigns prepared merges to workers (under the exclusive lock); returns how many.
    size_t distribute();
    void updateMetrics();
    /// The sources of the prepared and the assigned merges (under a lock).
    std::set<String> busySources() const;

    /// The state lock, with the events of its waits.
    std::unique_lock<SharedMutex> lockExclusively() const;
    std::shared_lock<SharedMutex> lockForShare() const;

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder election_task;
    BackgroundSchedulePoolTaskHolder coordinator_task;

    /// The election node of this replica and the session that owns it (kept alive with it).
    std::mutex election_mutex;
    zkutil::ZooKeeperPtr election_zookeeper;
    zkutil::EphemeralNodeHolderPtr election_node;
    int64_t election_node_czxid = 0;

    std::atomic<int64_t> term {0};

    mutable SharedMutex state_mutex;
    std::deque<Prepared> prepared;
    std::map<String, Assigned> assigned;   /// By result name.
    std::map<String, Worker> workers;
    std::map<String, int64_t> active_replicas;   /// Replica -> generation (czxid of `is_active`).
    size_t intentions = 0;
    std::optional<Clock::time_point> last_fetch;
    struct PendingFetch
    {
        int64_t view_zxid = 0;
        Clock::time_point started;
        std::map<String, int64_t> active;
    };
    std::optional<PendingFetch> pending_fetch;
    bool waiting_for_view = false;   /// Only the coordinator task.
    /// When both merges and mutations wait, they take turns to choose first. Only the coordinator task.
    bool mutations_first = false;
    UInt64 period_ms = 0;

    AggregatedMetrics::GlobalSum reported_running{CurrentMetrics::CoordinatedMergesCoordinatorRunningMerges};
    AggregatedMetrics::GlobalSum reported_assigned{CurrentMetrics::CoordinatedMergesCoordinatorAssignedMerges};
};

}
