#pragma once

#include <Storages/SharedMergeTree/VirtualParts.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/ActionBlocker.h>
#include <Common/Logger.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/types.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <tuple>


namespace DB
{

class StorageSharedMergeTree;
class BackgroundJobsAssignee;
class QueryStatus;

/// G12: which selection path chose a part for loading (and which peer order its fetch uses).
enum class SharedMergeTreeFetchStrategy : uint8_t
{
    Full,
    Rendezvous,
    Coordinated,
};

/// G12: the pure strategy decision for a part selected by a catch-up plan.
inline SharedMergeTreeFetchStrategy selectFetchStrategyForPart(bool startup, bool coordinated_merges_activated, bool has_coordinated_merge)
{
    if (startup)
        return SharedMergeTreeFetchStrategy::Full;
    if (coordinated_merges_activated && has_coordinated_merge)
        return SharedMergeTreeFetchStrategy::Coordinated;
    return SharedMergeTreeFetchStrategy::Rendezvous;
}

/// Whether a failed load of a part may succeed when it is repeated. True also for ABORTED: an interruption is told apart before it.
bool isRetryableLoadError(std::exception_ptr error);

/// A part whose last load failed, by name, for one record instance. A load that is repeated is offered again only after a
/// delay; the category of the error decides what the part check thread may do with it (design phase 2 block 4): only a
/// SuspectedCorrupt part is ever considered for an automatic detach, and only after a full re-read that proves the bytes of
/// the shared object differ from the recorded checksums. A Missing part is never detached.
struct LoadFailure
{
    enum class Kind : uint8_t { Missing, SuspectedCorrupt, Other };

    int64_t record_czxid = 0;
    UInt64 attempts = 0;
    UInt64 backoff_ms = 0;
    std::chrono::steady_clock::time_point next_attempt;
    Stopwatch since_first;
    UInt64 plan_id = 0;   /// The newest plan known to want the part (or to leave its partition undecided): an older one does not drop it.
    /// The category of the most recent failure. `first_error_code` is the code of the first failure of this record instance
    /// (kept across the retries; 0 if it could not be told). `missing_since` starts at the first Missing failure and is reset by
    /// any other kind: only a continuous window of Missing failures counts.
    Kind kind = Kind::Other;
    int32_t first_error_code = 0;
    std::optional<Stopwatch> missing_since;
};

/// The category of a failed load of a part: the error codes that only *screen* a part as suspected (`CHECKSUM_DOESNT_MATCH`,
/// `UNEXPECTED_END_OF_FILE`), the codes that mean a file is not there (`NO_SUCH_KEY`, `FILE_DOESNT_EXIST`,
/// `DIRECTORY_DOESNT_EXIST`, `NO_FILE_IN_DATA_PART`) and everything else. The category does not authorize a detach by itself.
LoadFailure::Kind classifyLoadError(std::exception_ptr error);

/// Notes the category of the most recent failure of a part and updates the continuous-Missing window (design phase 2 block 4):
/// `missing_since` starts at the first Missing failure and is reset by any other kind. Exposed for the gtest.
inline void updateLoadFailureKind(LoadFailure & failure, LoadFailure::Kind kind)
{
    failure.kind = kind;
    if (kind == LoadFailure::Kind::Missing)
    {
        if (!failure.missing_since)
            failure.missing_since.emplace();
    }
    else
        failure.missing_since.reset();
}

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
  *    not the data), then switch every original partition with its patches at once under the parts lock: add the new parts, make the
  *    parts that are no longer in the virtual parts Outdated (kept in memory for `old_parts_lifetime`, never removed from
  *    the shared disk by this replica). A part loaded from an older state of its partition is not added. A part that cannot be
  *    loaded is tried again with its own backoff (the same two settings), it does not hold up the others.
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

    /// How a synchronous update is repeated.
    struct SyncPolicy
    {
        UInt64 max_retries = 0;   /// After the first attempt.
        UInt64 initial_backoff_ms = 0;
        UInt64 max_backoff_ms = 0;
    };
    /// What one attempt of a synchronous update left.
    struct UpdateResult
    {
        bool complete = false;   /// The whole view is read and applied.
        /// Of the loads of this attempt. A retryable one: the next attempt reads the view again and loads what it names then.
        std::exception_ptr retryable_error;
        std::exception_ptr permanent_error;
    };
    /// Both stages, synchronously, read directly from Keeper even if the update is stopped, until `is_done`. Throws at once: an
    /// error of the first stage, a load that cannot succeed when repeated, a cancelled query, a shutdown, a lost session. Throws
    /// when the retries are over: the error of the last attempt, or UNFINISHED. `check_interrupted` is called in addition to
    /// the checks made here, it may be empty.
    /// `filter`: only these partitions (and the patches over them) are caught up, the others are left to the background. Then
    /// `complete` is about them only, and nothing of the whole table is marked as applied.
    void updateUntil(const SyncPolicy & policy, const std::function<bool(const UpdateResult &)> & is_done,
        const std::function<void()> & check_interrupted, bool startup = false, const std::set<String> * filter = nullptr);
    /// updateUntil the whole view is applied (SYSTEM SYNC REPLICA, the activation of the replica, ...).
    /// `startup`: the first load of the parts (the setting `..._from_replicas_on_startup` is for it).
    void updateFromKeeper(bool startup = false, const std::function<void()> & check_interrupted = {});
    /// updateUntil the partitions are applied as of `targets` (see areApplied): a command that changed only them.
    void updateUntilApplied(int64_t view_zxid, const std::map<String, int64_t> & targets);
    /// Whether this replica shows the partitions as of the targets, with the patches over them. A target is the mzxid of the node
    /// of the partition; of a partition that is gone, `view_zxid`: the mzxid of `{table}/virtual_parts` read after the change.
    bool areApplied(int64_t view_zxid, const std::map<String, int64_t> & targets) const;
    struct AppliedPartition
    {
        Coordination::Stat stat;
        /// Of a patch partition: the state of its original partition it was switched with (empty: that one was gone). The drop
        /// ranges of the original partition decide which patches are visible, and do not change the node of the patch partition.
        std::optional<Coordination::Stat> boundary;
    };
    using AppliedPartitions = std::map<String, AppliedPartition>;
    /// The part of it that does not need the local parts.
    static bool isViewApplied(const VirtualParts::Stats & view, const AppliedPartitions & applied, int64_t view_zxid,
        const std::map<String, int64_t> & targets);
    /// Throws if the query is killed or its time is over, whatever `timeout_overflow_mode` is: an update that is not finished has
    /// no partial result ('break').
    static void checkQuery(QueryStatus & query);
    /// Only the first stage (SYSTEM SYNC REPLICA ... PULL), with the same retries and interruptions as updateFromKeeper.
    void pullVirtualParts(const std::function<void()> & check_interrupted = {});
    /// A direct Keeper refresh of the first stage, ignoring the leader cache (design 5.5 merge predicate, 5.10 bypass list).
    /// Returns whether the view is complete.
    bool pullVirtualPartsDirect();

    /// An insert committed `part_name` into the instance `partition_czxid` of its partition (called before the part becomes
    /// active): a state of the partition read before this moment must not remove it.
    void noteLocalCommit(const String & part_name, const String & partition_id, int64_t partition_czxid);

    ActionBlocker & getBlocker() { return update_blocker; }
    /// The number of the last round of the first stage that has started.
    UInt64 getLastRound() const { return rounds_started.load(); }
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
    /// G09: the stat of the partition node only (the instance check of a postpone record; the records are not copied).
    std::optional<Coordination::Stat> getPartitionStat(const String & partition_id) const { return virtual_parts.getPartitionStat(partition_id); }
    /// The number of partitions the last listing had, without the patches (empty before the first listing).
    std::optional<size_t> getNumberOfPartitionsInKeeper() const { return virtual_parts.getNumberOfPartitionsInKeeper(); }

    /// The loads in progress (system.shared_merge_tree_fetches): part name, the source actually used ("peer" or "disk", empty
    /// while it is only queued) and seconds since it started.
    std::vector<std::tuple<String, String, Float64>> getFetches() const;
    bool isFetching(const String & part_name) const;
    /// Where a load actually fetches from ("peer" or "disk"; empty while it is only queued). Only of the load of this record
    /// instance: a late load of an older one does not touch the entry of the newer.
    void setFetchSource(const String & name, int64_t record_czxid, const char * source);

    /// A copy of the load failures (design phase 2 block 4: the part check thread and the system table read it, the retries
    /// still belong to the updater). A synchronous update does not wait for the retry delays.
    std::map<String, LoadFailure> snapshotLoadFailures() const;

    struct DanglingPartsMetrics
    {
        UInt64 parts = 0;
        UInt64 partitions = 0;
        UInt64 max_age_seconds = 0;
    };
    /// Observed continuous-Missing failures of this replica: number of parts, distinct partitions and the longest
    /// continuous Missing age in seconds. Pure in-memory scan of load_failures under fetches_mutex; no I/O.
    DanglingPartsMetrics getDanglingPartsMetrics() const;
    /// Pure aggregation of load_failures used by getDanglingPartsMetrics and the gtest.
    static DanglingPartsMetrics computeDanglingPartsMetrics(const std::map<String, LoadFailure> & failures, MergeTreeDataFormatVersion format_version);
    /// Drops the failure of the record instance of `part_name` (the part left the active set: it was detached as broken, or a
    /// newer instance of the partition does not want it any more). Nothing if the entry is of another instance.
    void clearLoadFailure(const String & part_name, int64_t record_czxid);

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
    /// `zookeeper`: the session to read with, by default the current one of the table.
    bool updateVirtualParts(bool force_direct = false, zkutil::ZooKeeperPtr zookeeper = {});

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

            const String & getGroupId() const { return boundary_partition_id.empty() ? partition_id : boundary_partition_id; }
        };
        VirtualParts::Snapshot snapshot;
        /// The partitions of a group (an original partition and its patch partitions) are next to each other. All of a group are
        /// here, or none of them.
        std::vector<Partition> partitions;
        bool complete = true;
        /// Plans are numbered in the order of their snapshots: a bigger id has a snapshot that is not older.
        UInt64 id = 0;

        /// The group that begins at `begin`.
        std::span<const Partition> getGroup(size_t begin) const;
    };
    CatchUpPlan makePlan() const;
    /// `zookeeper`: the session of the table this attempt began with.
    UpdateResult tryUpdate(const zkutil::ZooKeeperPtr & zookeeper, const std::function<void()> & check_interrupted, bool startup,
        const std::set<String> * filter);
    UpdateResult catchUpLocally(
        const CatchUpPlan & plan, const zkutil::ZooKeeperPtr & zookeeper, const std::function<void()> & check_interrupted, bool startup,
        const std::set<String> * filter);
    /// The delays between the attempts to update the parts are settings of the table.
    SyncPolicy getForcedPolicy() const;
    /// Throws if the table shuts down or the query of this thread is cancelled.
    std::function<void()> makeCheckInterrupted() const;
    /// The table stops or its session is lost: a load that fails now says nothing about the part.
    bool isStopping() const;
    /// Postponed: a partition of the group changed since the plan was made, another plan decides it.
    enum class SwitchResult : uint8_t { Switched, NothingToDo, Postponed };
    /// An original partition and its patch partitions are one readable state, so they are switched together, when the new parts of all
    /// of them are loaded. A patch that Keeper does not have any more is still needed here as long as this replica reads the base part
    /// from before its materialization: if the patches were switched on their own, an applied update would disappear until the new base
    /// part is loaded.
    SwitchResult switchPartitions(std::span<const CatchUpPlan::Partition> group, MergeTreeData::MutableDataPartsVector & to_add);
    /// Returns whether the whole view of the plan is applied now.
    bool finishCatchUp(const CatchUpPlan & plan, bool complete);
    MergeTreeData::MutableDataPartPtr loadPart(
        const String & partition_id, const String & name, const String & record, int64_t record_czxid,
        SharedMergeTreeFetchStrategy fetch_strategy, bool startup, int64_t partition_czxid = 0);

    /// The loads of new parts, shared by the background and the synchronous update (one owner per part, by its record).
    struct FetchGuard;
    struct Acquired
    {
        /// Owner: load the part and finish the guard. Loaded: the part. Busy: another thread is loading it. NotLoaded: nobody
        /// loads it (only when the caller does not take it). Stale: a newer record instance is registered (an old plan).
        /// Postponed: its last load failed, the background waits until `retry_at`.
        enum class State : uint8_t { Owner, Loaded, Busy, NotLoaded, Stale, Postponed };
        State state = State::Busy;
        MergeTreeData::MutableDataPartPtr part;   /// Loaded.
        std::shared_ptr<FetchGuard> guard;         /// Owner: load the part and finish the guard.
        std::chrono::steady_clock::time_point retry_at;   /// Postponed.
    };
    /// Registers the part for the plan (its entry is marked as wanted by plan `plan_id`); takes the load if `take` and nobody has it.
    /// `respect_backoff`: a part whose last load failed is not taken before its delay is over.
    Acquired acquire(const CatchUpPlan::PartToLoad & part, UInt64 plan_id, bool take, bool respect_backoff);
    /// G12: chooses the fetch strategy of the parts one catch-up loads (Full on startup, Coordinated for the results of merges and
    /// mutations, Rendezvous for the rest). Asked only about a part whose load is taken here, not about the loaded, busy, stale or
    /// postponed parts of the plan. The time goes to the strategy that was chosen; the part is counted when its load really begins.
    /// The events are written once, at the end of the catch-up.
    class FetchSelection
    {
    public:
        FetchSelection(bool startup_, bool coordinated_merges_activated_)
            : startup(startup_), coordinated_merges_activated(coordinated_merges_activated_) {}
        ~FetchSelection();
        FetchSelection(const FetchSelection &) = delete;
        FetchSelection & operator=(const FetchSelection &) = delete;

        SharedMergeTreeFetchStrategy select(const String & record);
        void notePart(SharedMergeTreeFetchStrategy strategy) { ++get(strategy).parts; }

    private:
        struct Selected
        {
            UInt64 nanoseconds = 0;
            size_t parts = 0;
        };
        Selected & get(SharedMergeTreeFetchStrategy strategy);

        const bool startup;
        const bool coordinated_merges_activated;
        Selected full;
        Selected rendezvous;
        Selected coordinated;
    };
    /// After the switch of a partition: its loaded parts are not kept any more (the working set has them).
    void forgetLoaded(const std::vector<CatchUpPlan::PartToLoad> & parts);
    void clearLoaded();

    static bool isLocalCommitProtected(const LocalCommit & commit, const VirtualParts::Snapshot & snapshot);
    /// Under switch_mutex, and the plan is of the known state.
    void noteApplied(const CatchUpPlan::Partition & partition);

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

    void logLoadFailure(const String & part_name, const LoadFailure & failure) const;
    /// The background runs again not later than at `deadline`.
    void scheduleLoadRetry(std::chrono::steady_clock::time_point deadline);
    /// Under fetches_mutex, as is the deadline `load_retry_task` is scheduled for.
    std::map<String, LoadFailure> load_failures;
    std::optional<std::chrono::steady_clock::time_point> load_retry_deadline;
    /// Only wakes the background up when the first postponed part is due.
    BackgroundSchedulePoolTaskHolder load_retry_task;

    mutable std::mutex applied_mutex;
    AppliedPartitions applied_partitions;
    int64_t applied_view_zxid = 0;
    /// Signalled when a complete view was applied (finishCatchUp advances applied_view_zxid): the remote wait endpoint and
    /// WAIT LOADING PARTS wait on it (design 5.7, 7.1).
    mutable std::condition_variable applied_view_cv;
};

}
