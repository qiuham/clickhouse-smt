#pragma once

#include <Storages/SharedMergeTree/VirtualParts.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/ActionBlocker.h>
#include <Common/Logger.h>
#include <Common/Stopwatch.h>
#include <base/types.h>

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <set>
#include <tuple>


namespace DB
{

class StorageSharedMergeTree;
class BackgroundJobsAssignee;

/** Keeps the local parts of a SharedMergeTree replica up to the shared set of parts in Keeper, in two stages (design 5.4):
  *
  * 1. Update the virtual parts: read `{table}/parts`, the stat of every partition, and the records of the partitions whose
  *    stat changed (the cache key is czxid, version, cversion, pzxid); a partition is taken only if its stat is the same
  *    before and after its records were read; results are monotonic (VirtualParts). Triggered by the data watch on
  *    `{table}/virtual_parts` (every multi that changes a record sets it, design 3.4) and the child watch on `{table}/parts`;
  *    every `shared_merge_tree_idle_parts_update_seconds` without them; retried with a backoff of
  *    `shared_merge_tree_initial_parts_update_backoff_ms` .. `shared_merge_tree_max_parts_update_backoff_ms`.
  *    SYSTEM STOP VIRTUAL PARTS UPDATE stops this stage (ActionLocks::VirtualPartsUpdate).
  * 2. Catch up locally (scheduleDataProcessingJob in the design): load the new parts (their checksums, index and columns,
  *    not the data), then switch every original partition at once under the parts lock: add the new parts, make the
  *    parts that are no longer in the virtual parts Outdated (kept in memory for `old_parts_lifetime`, never removed from
  *    the shared disk by this replica). A part loaded from an older state of its partition is not added.
  *
  * Every replica reads Keeper itself: leaders and asking them over HTTP are design step 11.
  */
class SharedMergeTreePartsUpdater
{
public:
    explicit SharedMergeTreePartsUpdater(StorageSharedMergeTree & storage_);

    void start();
    void stop();
    /// Schedules a round (for example, after an insert whose part may have become visible without a watch event here).
    void trigger();

    /// The second stage in the background: scheduleDataProcessingJob of the table calls this. Schedules the loads of new parts
    /// to the fetches executor (`shared_merge_tree_parts_load_batch_size` at a time) and switches the partitions whose parts are
    /// all loaded.
    struct CatchUpResult
    {
        size_t scheduled_loads = 0;   /// Tasks given to the executor (the assignee is triggered by it).
        bool switched = false;        /// A partition was switched here.
    };
    CatchUpResult scheduleCatchUp(BackgroundJobsAssignee & assignee);

    /// One full round of both stages, synchronously; throws on Keeper errors; returns whether nothing was left for later.
    /// `force` (SYSTEM SYNC REPLICA, activation) runs the first stage even if it is stopped and retries until the view is
    /// complete (or throws UNFINISHED).
    /// `startup`: the first load of the parts (the setting `..._from_replicas_on_startup` is for it).
    bool updateFromKeeper(bool force, bool startup = false);
    /// One attempt of the forced update, for a caller with its own retries. Returns whether the view is complete.
    bool tryUpdateFromKeeper(bool startup = false);
    /// Only the first stage (SYSTEM SYNC REPLICA ... PULL).
    void pullVirtualParts();
    /// A direct Keeper refresh of the first stage, ignoring the leader cache (design 5.5 merge predicate, 5.10 bypass list).
    /// Returns whether the view is complete.
    bool pullVirtualPartsDirect();

    /// An insert committed `part_name` into the instance `partition_czxid` of its partition (called before the part becomes
    /// active): a state of the partition read before this moment must not remove it.
    void noteLocalCommit(const String & part_name, const String & partition_id, int64_t partition_czxid);

    ActionBlocker & getBlocker() { return update_blocker; }
    /// The number of the last round of the first stage that has started.
    UInt64 getLastRound() const { return rounds_started.load(); }
    /// SYSTEM STOP FETCHES (ActionLocks::PartsFetch, design 2.5): only the loads of new parts stop - the background loads
    /// and the on-demand load of a distributed read. The view update, the removals, the switches of partitions whose parts
    /// are all loaded, sessions and cleanup go on. A synchronous catch-up asked for explicitly (activation, SYSTEM SYNC
    /// REPLICA, select_sequential_consistency) still loads.
    /// The completion signal of the first stage: the mzxid of `{table}/virtual_parts` read at the start of the latest round
    /// that read every partition consistently. A view is at least as new as a moment M once this is >= the mzxid read at M.
    int64_t getCompleteViewZxid() const { return complete_view_zxid.load(); }
    /// The zxid up to which a complete view (every partition) was applied here in the second stage (design 5.13: a read waits
    /// until this reaches the shared water mark).
    int64_t getAppliedViewZxid() const { std::lock_guard lock(applied_mutex); return applied_view_zxid; }
    /// Waits (bounded by `timeout_ms`) until a complete view at least as new as `target_view_zxid` was applied here (design
    /// 5.7 remote wait: the answering side long-polls for this). Returns whether it was reached.
    bool waitForAppliedViewZxid(int64_t target_view_zxid, UInt64 timeout_ms) const;
    /// Wakes every waiter of a complete view (design 5.7, 7.1): called on shutdown so the waits abort at once.
    void notifyAppliedView() const { applied_view_cv.notify_all(); }
    VirtualParts::Partitions getVirtualParts() const { return virtual_parts.get().partitions; }
    std::optional<VirtualParts::Partition> getVirtualPartition(const String & partition_id) const { return virtual_parts.get(partition_id); }

    /// The loads in progress (system.shared_merge_tree_fetches): part name, source ("peer" or "disk") and seconds since it
    /// started.
    std::vector<std::tuple<String, String, Float64>> getFetches() const;
    bool isFetching(const String & part_name) const;

    /// Loads one part on demand for a distributed read (make_distributed_plan missing-part load): the same acquire/FetchGuard
    /// registration as the background and the synchronous catch-up (one owner per part record), then the part is switched into
    /// the working set at once and returned. Returns nullptr when the part cannot be loaded (a stale/unknown record, or a
    /// concurrent load gave up, fetches are stopped, the table shuts down, or the wait for a concurrent load ran out) - the
    /// caller then reports NO_SUCH_DATA_PART so the query is retried. The loaded entry is forgotten right after the switch,
    /// as after a catch-up switch, so `fetches` keeps no extra reference to an active part.
    MergeTreeData::DataPartPtr loadPartForDistributedRead(
        const String & partition_id, const String & name, const String & record, int64_t record_czxid);

    /// What the second stage has applied here (design 6.2: the answer about a part this replica does not have).
    struct AppliedState
    {
        /// The stat of the partition whose records were applied here; empty if the partition is not applied (or is gone).
        std::optional<Coordination::Stat> partition;
        /// The zxid up to which a complete view (every partition) was applied here.
        int64_t view_zxid = 0;
        /// The partition is not read consistently in the latest round (or nothing was listed yet).
        bool incomplete = true;
        /// The records of the partition in the latest view (first stage).
        std::set<String> records_in_view;
    };
    AppliedState getAppliedState(const String & partition_id) const;

    /// Makes a part loaded outside of a catch-up plan active, unless the known state of its partition says it is gone.
    bool installPart(const String & partition_id, const String & name, int64_t record_czxid, const MergeTreeData::MutableDataPartPtr & part);

private:
    struct LocalCommit
    {
        String partition_id;
        int64_t partition_czxid = 0;
        /// The number of rounds started before the commit.
        UInt64 round = 0;
    };

    void run();
    /// Both return whether every partition was handled (none left for a later round). `force_direct` bypasses the leader
    /// snapshot (SYSTEM SYNC REPLICA, activation, sequential consistency, the merge predicate candidates, design 5.10).
    bool updateVirtualParts(bool force_direct = false);

    /// What the second stage has to do for the current view.
    struct CatchUpPlan
    {
        struct PartToLoad
        {
            String name;
            String value;   /// The record.
            int64_t record_czxid = 0;
        };
        struct Partition
        {
            String partition_id;
            std::optional<VirtualParts::Partition> state;   /// Empty: the partition is gone.
            /// Of a patch partition: its original partition and the state of it the plan was made with.
            String boundary_partition_id;
            std::optional<VirtualParts::Partition> boundary_state;
            std::vector<PartToLoad> to_load;
            MergeTreeData::DataPartsVector to_remove;
            /// Of `to_remove`: the parts covered by a drop range (blocking part) of the view, moved out of the active set here.
            size_t blocking_parts_removed = 0;
            /// The local parts of another instance of the partition: replaced by the parts of `state`, which can have their names.
            MergeTreeData::DataPartsVector to_replace;
        };
        VirtualParts::Snapshot snapshot;
        std::vector<Partition> partitions;
        bool complete = true;
        /// Plans are numbered in the order of their snapshots: a bigger id has a snapshot that is not older.
        UInt64 id = 0;
    };
    CatchUpPlan makePlan() const;
    bool catchUpLocally(CatchUpPlan plan, bool force, bool startup = false);
    bool switchPartition(const CatchUpPlan::Partition & partition, MergeTreeData::MutableDataPartsVector & to_add);
    /// Returns whether the whole view of the plan is applied now.
    bool finishCatchUp(const CatchUpPlan & plan, bool complete);
    MergeTreeData::MutableDataPartPtr loadPart(
        const String & partition_id, const String & name, const String & record, int64_t record_czxid, bool startup);

    /// The loads of new parts, shared by the background and the synchronous update (one owner per part, by its record).
    struct FetchGuard;
    struct Acquired
    {
        /// Owner: load the part and finish the guard. Loaded: the part. Busy: another thread is loading it. NotLoaded: nobody
        /// loads it (only when the caller does not take it). Stale: a newer record instance is registered (an old plan).
        enum class State : uint8_t { Owner, Loaded, Busy, NotLoaded, Stale };
        State state = State::Busy;
        MergeTreeData::MutableDataPartPtr part;   /// Loaded.
        std::shared_ptr<FetchGuard> guard;         /// Owner: load the part and finish the guard.
    };
    /// Registers the part for the plan (its entry is marked as wanted by plan `plan_id`); takes the load if `take` and nobody has it.
    Acquired acquire(const CatchUpPlan::PartToLoad & part, UInt64 plan_id, bool take, const String & source);
    /// After the switch of a partition: its loaded parts are not kept any more (the working set has them).
    void forgetLoaded(const std::vector<CatchUpPlan::PartToLoad> & parts);
    void clearLoaded();

    static bool isLocalCommitProtected(const LocalCommit & commit, const VirtualParts::Snapshot & snapshot);
    void noteApplied(const String & partition_id, const VirtualParts::Partition * partition);

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;
    UInt64 backoff_ms = 0;

    /// One first stage at a time; the second stage takes only short locks (the loads, one switch at a time).
    std::mutex update_mutex;
    mutable std::mutex switch_mutex;
    std::atomic<UInt64> rounds_started = 0;
    std::atomic<int64_t> complete_view_zxid = 0;

    VirtualParts virtual_parts;
    ActionBlocker update_blocker;

    /// Snapshot and plan id taken together (makePlan).
    mutable std::mutex plan_mutex;
    mutable UInt64 last_plan_id = 0;

    mutable std::mutex local_commits_mutex;
    std::map<String, LocalCommit> local_commits;

    /// A part being loaded, or loaded and waiting for the switch of its partition; by name, for one record instance.
    struct Fetch
    {
        int64_t record_czxid = 0;
        String source;   /// Where this load actually fetches from: "peer" or "disk".
        bool loading = true;
        MergeTreeData::MutableDataPartPtr part;
        Stopwatch watch;
        UInt64 plan_id = 0;   /// The newest plan that wanted it: only a plan at least as new may drop it.
    };
    mutable std::mutex fetches_mutex;
    std::condition_variable fetch_finished;
    std::map<String, Fetch> fetches;

    mutable std::mutex applied_mutex;
    std::map<String, Coordination::Stat> applied_partitions;
    int64_t applied_view_zxid = 0;
    /// Signalled when a complete view was applied (finishCatchUp advances applied_view_zxid): the remote wait endpoint and
    /// WAIT LOADING PARTS wait on it (design 5.7, 7.1).
    mutable std::condition_variable applied_view_cv;
};

}
