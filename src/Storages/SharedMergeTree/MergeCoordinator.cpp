#include <Storages/SharedMergeTree/MergeCoordinator.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/ConstructFuturePart.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/MergeSelectorAlgorithm.h>
#include <Core/SettingsEnums.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/logger_useful.h>

#include <cmath>


namespace ProfileEvents
{
    extern const Event CoordinatedMergesMergeCoordinatorUpdateCount;
    extern const Event CoordinatedMergesMergeCoordinatorUpdateMicroseconds;
    extern const Event CoordinatedMergesMergeCoordinatorFetchMetadataMicroseconds;
    extern const Event CoordinatedMergesMergeCoordinatorFilterMicroseconds;
    extern const Event CoordinatedMergesMergeCoordinatorSelectMergesMicroseconds;
    extern const Event CoordinatedMergesMergeCoordinatorLockStateForShareCount;
    extern const Event CoordinatedMergesMergeCoordinatorLockStateExclusivelyCount;
    extern const Event CoordinatedMergesMergeCoordinatorLockStateForShareMicroseconds;
    extern const Event CoordinatedMergesMergeCoordinatorLockStateExclusivelyMicroseconds;
    extern const Event CoordinatedMergesMergeAssignmentResponse;
    extern const Event CoordinatedMergesMergeAssignmentResponseMicroseconds;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool shared_merge_tree_enable_coordinated_merges;
    extern const MergeTreeSettingsBool shared_merge_tree_disable_merges_and_mutations_assignment;
    extern const MergeTreeSettingsUInt64Auto shared_merge_tree_merge_coordinator_merges_prepare_count;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_merge_coordinator_max_merge_request_size;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_merge_coordinator_election_check_period_ms;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_merge_coordinator_min_period_ms;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_merge_coordinator_max_period_ms;
    extern const MergeTreeSettingsFloat shared_merge_tree_merge_coordinator_factor;
    extern const MergeTreeSettingsMergeCoordinatorDistributionAlgorithm shared_merge_tree_merge_coordinator_distribution_algorithm;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_merge_worker_regular_timeout_ms;
    extern const MergeTreeSettingsMergeSelectorAlgorithm merge_selector_algorithm;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr auto ELECTION_PREFIX = "leader-";

/// G09: the upper bound of a worker re-ready time the coordinator remembers (one day). The local registry of the worker uses
/// the full window; only this re-probe time is capped, so a restarted coordinator does not hold a merge back forever [inferred].
constexpr UInt64 POSTPONE_MS_CAP = 86400000;

/// How soon a coordinator that must not assign merges now looks at the setting again.
constexpr UInt64 READONLY_RECHECK_MS = 1000;

/// A worker that did not ask for twice its regular period, or an assignment sent and not answered for that long, is given up
/// [inferred].
std::chrono::milliseconds workerTimeout(const MergeTreeSettings & settings)
{
    return std::chrono::milliseconds(2 * settings[MergeTreeSetting::shared_merge_tree_merge_worker_regular_timeout_ms].totalMilliseconds());
}

}

MergeCoordinator::MergeCoordinator(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (MergeCoordinator)")
    , log(getLogger(log_name))
{
    election_task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name + " (election)", [this]{ runElection(); });
    election_task->deactivate();
    coordinator_task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ runCoordinator(); });
    coordinator_task->deactivate();
}

void MergeCoordinator::start()
{
    election_task->activateAndSchedule();
}

void MergeCoordinator::stop()
{
    election_task->deactivate();
    std::lock_guard lock(election_mutex);
    resign();
    election_node.reset();   /// Removed if its session is still alive.
    election_zookeeper.reset();
    election_node_czxid = 0;
}

void MergeCoordinator::triggerElection()
{
    election_task->schedule();
}

std::optional<MergeCoordinator::Leader> MergeCoordinator::findLeader(const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path)
{
    const fs::path dir = fs::path(zookeeper_path) / "merge_coordinator";
    Strings children;
    if (zookeeper->tryGetChildren(dir, children) != Coordination::Error::ZOK)
        return {};
    std::erase_if(children, [](const String & name) { return !name.starts_with(ELECTION_PREFIX); });
    std::sort(children.begin(), children.end());
    for (const auto & child : children)
    {
        Coordination::Stat stat;
        String value;
        if (zookeeper->tryGet(dir / child, value, &stat))
            return Leader{.replica = value, .term = stat.czxid};
    }
    return {};
}

void MergeCoordinator::runElection()
{
    auto component_guard = Coordination::setCurrentComponent("MergeCoordinator::runElection");
    const auto settings = storage.getSettings();
    try
    {
        std::lock_guard lock(election_mutex);
        if (!storage.isCoordinatedMergesTasksActivated() || storage.is_readonly || storage.isReadonlyBySetting())
        {
            /// The settings may change at any time (ALTER MODIFY SETTING): this task stays and follows them.
            resign();
            election_node.reset();
            election_zookeeper.reset();
            election_node_czxid = 0;
        }
        else
        {
            auto zookeeper = storage.getZooKeeper();
            if (election_node && (election_zookeeper != zookeeper || election_zookeeper->expired()))
            {
                resign();
                election_node.reset();
                election_zookeeper.reset();
            }
            const fs::path dir = fs::path(storage.zookeeper_path) / "merge_coordinator";
            if (!election_node)
            {
                /// The node counts only with its czxid (the term): if it cannot be read, the node is removed (by its holder)
                /// and the next run creates a new one, so that a node without a term never blocks the election.
                const String created = fencedCreate(
                    zookeeper, storage.getWriteBarrier(), dir / ELECTION_PREFIX, storage.replica_name, zkutil::CreateMode::EphemeralSequential);
                auto node = zkutil::EphemeralNodeHolder::existing(created, *zookeeper);
                Coordination::Stat stat;
                if (!zookeeper->exists(node->getPath(), &stat) || stat.czxid <= 0)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot read the merge coordinator election node {} just created", node->getPath());
                election_node = std::move(node);
                election_zookeeper = zookeeper;
                election_node_czxid = stat.czxid;
            }
            const String own = fs::path(election_node->getPath()).filename();
            Strings children = zookeeper->getChildrenWatch(dir, nullptr, election_task->getWatchCallback());
            std::erase_if(children, [](const String & name) { return !name.starts_with(ELECTION_PREFIX); });
            std::sort(children.begin(), children.end());
            if (std::find(children.begin(), children.end(), own) == children.end())
            {
                /// Removed by someone else: a new node in the next run.
                resign();
                election_node->setAlreadyRemoved();
                election_node.reset();
                election_task->schedule();
            }
            else if (children.front() == own)
            {
                if (term.load() != election_node_czxid)
                {
                    {
                        std::unique_lock state_lock(state_mutex);
                        prepared.clear();
                        assigned.clear();
                        deferred.clear();
                        refusals.clear();
                        workers.clear();
                        last_fetch.reset();
                        pending_fetch.reset();
                        period_ms = 0;
                        mutations_first = false;
                    }
                    term = election_node_czxid;
                    LOG_INFO(log, "This replica is the merge coordinator now (term {})", election_node_czxid);
                    coordinator_task->activateAndSchedule();
                }
            }
            else if (term.load() != 0)
            {
                LOG_INFO(log, "This replica is not the merge coordinator any more");
                resign();
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Merge coordinator election failed");
    }
    election_task->scheduleAfter((*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_election_check_period_ms].totalMilliseconds());
}

void MergeCoordinator::resign()
{
    term = 0;
    coordinator_task->deactivate();
    {
        std::unique_lock lock(state_mutex);
        prepared.clear();
        assigned.clear();
        deferred.clear();
        refusals.clear();
        workers.clear();
        active_replicas.clear();
        intentions = 0;
        last_fetch.reset();
        pending_fetch.reset();
        period_ms = 0;
    }
    updateMetrics();
}

void MergeCoordinator::updateMetrics()
{
    Int64 running = 0;
    Int64 assigned_count = 0;
    if (term.load() != 0)
    {
        std::shared_lock lock(state_mutex);
        running = static_cast<Int64>(intentions);
        assigned_count = static_cast<Int64>(assigned.size());
    }
    reported_running.set(running);
    reported_assigned.set(assigned_count);
}

std::unique_lock<SharedMutex> MergeCoordinator::lockExclusively() const
{
    Stopwatch watch;
    std::unique_lock lock(state_mutex);
    ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeCoordinatorLockStateExclusivelyCount);
    ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeCoordinatorLockStateExclusivelyMicroseconds, watch.elapsedMicroseconds());
    return lock;
}

std::shared_lock<SharedMutex> MergeCoordinator::lockForShare() const
{
    Stopwatch watch;
    std::shared_lock lock(state_mutex);
    ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeCoordinatorLockStateForShareCount);
    ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeCoordinatorLockStateForShareMicroseconds, watch.elapsedMicroseconds());
    return lock;
}

void MergeCoordinator::runCoordinator()
{
    const int64_t current_term = term.load();
    if (current_term == 0)
        return;
    /// `table_readonly` was set: the election task gives the coordinator up, until then nothing is prepared or assigned. The task stays
    /// scheduled, the setting may be changed back before that.
    if (storage.isReadonlyBySetting())
    {
        election_task->schedule();
        coordinator_task->scheduleAfter(READONLY_RECHECK_MS);
        return;
    }

    auto component_guard = Coordination::setCurrentComponent("MergeCoordinator::runCoordinator");
    ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeCoordinatorUpdateCount);
    const auto settings = storage.getSettings();
    bool progress = false;
    {
        ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::CoordinatedMergesMergeCoordinatorUpdateMicroseconds);
        try
        {
            auto zookeeper = storage.getZooKeeper();
            bool need_fetch = false;
            {
                auto lock = lockForShare();
                need_fetch = !pending_fetch
                    && (!last_fetch
                        || Clock::now() - *last_fetch >= std::chrono::milliseconds(
                               (*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms].totalMilliseconds()));
            }
            bool fresh = false;
            {
                ProfileEventTimeIncrement<Microseconds> fetch_elapsed(ProfileEvents::CoordinatedMergesMergeCoordinatorFetchMetadataMicroseconds);
                if (need_fetch)
                    startFetch(zookeeper);
                fresh = finishFetch();
            }
            if (!fresh)
            {
                /// The view of this round is older than the fetch: nothing is prepared on it (assignments of merges prepared
                /// on a fresh view go on, in handleRequest). Checked again soon.
                waiting_for_view = true;
            }
            else
            {
                {
                    ProfileEventTimeIncrement<Microseconds> filter_elapsed(ProfileEvents::CoordinatedMergesMergeCoordinatorFilterMicroseconds);
                    filter();
                }
            }
            if (fresh && !(*settings)[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment])
            {
                /// Only the strategy assigns; `activate` alone collects (setting text).
                if ((*settings)[MergeTreeSetting::shared_merge_tree_enable_coordinated_merges])
                {
                    /// G09: place the deferred merges before selecting new ones — selecting first would fill `prepared` up to
                    /// the target and leave no capacity for the deferred ones (with target = 1 they would starve). The
                    /// placement is bounded by `capacity = target - have`, so it never exceeds the target.
                    auto lock = lockExclusively();
                    progress = distribute(/*only_deferred=*/ true) > 0 || progress;
                }
                ProfileEventTimeIncrement<Microseconds> select_elapsed(ProfileEvents::CoordinatedMergesMergeCoordinatorSelectMergesMicroseconds);
                progress = selectMerges() > 0 || progress;
                if ((*settings)[MergeTreeSetting::shared_merge_tree_enable_coordinated_merges])
                {
                    auto lock = lockExclusively();
                    progress = distribute() > 0 || progress;
                }
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "Merge coordinator round failed");
        }
    }
    updateMetrics();

    /// From `min_period_ms` up to `max_period_ms`, multiplied by `factor` after a round without anything new [inferred].
    const UInt64 min_period = std::max<UInt64>(1, (*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_min_period_ms].totalMilliseconds());
    if (waiting_for_view)
    {
        /// A fetch is waiting for the first stage of the parts updater: checked again after the minimal period.
        waiting_for_view = false;
        if (term.load() == current_term)
            coordinator_task->scheduleAfter(std::max<UInt64>(min_period, 10));
        return;
    }
    const UInt64 max_period = std::max<UInt64>(min_period, (*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_max_period_ms].totalMilliseconds());
    const double factor = std::max<double>(1.0, static_cast<double>((*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_factor].value));
    UInt64 next;
    {
        auto lock = lockExclusively();
        if (progress || period_ms == 0)
            period_ms = min_period;
        else
            period_ms = std::min(max_period, std::max(period_ms + 1, static_cast<UInt64>(std::ceil(static_cast<double>(period_ms) * factor))));
        next = period_ms;
    }
    if (term.load() == current_term)
        coordinator_task->scheduleAfter(next);
}

void MergeCoordinator::startFetch(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// "sync with zookeeper to take fresh metadata" (setting text): the replicas and their generations are read here; the
    /// parts and intentions come from the virtual parts of this replica, which must be at least as new as this moment: the
    /// mzxid of `{table}/virtual_parts` now, waited for with the completion signal of the first stage of the parts updater.
    Coordination::Stat notification_stat;
    zookeeper->get(fs::path(storage.zookeeper_path) / "virtual_parts", &notification_stat);
    std::map<String, int64_t> active;
    for (const auto & replica : storage.replica_set.get(zookeeper, /*fresh=*/ true)->replicas)
        if (replica.active)
            active[replica.name] = replica.active_czxid;
    /// Direct Keeper read of the candidate partitions (design 5.5 step 3, 5.10 bypass list): the merge predicate must not
    /// use a leader snapshot older than the fresh metadata this round syncs to.
    storage.parts_updater.pullVirtualPartsDirect();
    storage.parts_updater.trigger();

    auto lock = lockExclusively();
    pending_fetch = PendingFetch{.view_zxid = notification_stat.mzxid, .started = Clock::now(), .active = std::move(active)};
}

bool MergeCoordinator::finishFetch()
{
    {
        auto lock = lockForShare();
        if (!pending_fetch)
            return last_fetch.has_value();
    }
    int64_t view_zxid = 0;
    {
        auto lock = lockForShare();
        view_zxid = pending_fetch->view_zxid;
    }
    if (storage.parts_updater.getCompleteViewZxid() < view_zxid)
        return false;

    size_t intention_count = 0;
    for (const auto & [_, partition] : storage.parts_updater.getVirtualParts())
        for (const auto & [name, _] : partition.records)
            if (MergeMutateIntention::isIntention(name))
                ++intention_count;

    auto lock = lockExclusively();
    if (!pending_fetch)
        return last_fetch.has_value();
    active_replicas = std::move(pending_fetch->active);
    last_fetch = pending_fetch->started;
    pending_fetch.reset();
    intentions = intention_count;
    /// A replica that is gone or restarted takes nothing more and its assignments go back.
    std::erase_if(workers, [&](const auto & worker)
    {
        auto it = active_replicas.find(worker.first);
        return it == active_replicas.end() || it->second != worker.second.generation;
    });
    std::erase_if(assigned, [&](const auto & entry)
    {
        if (!workers.contains(entry.second.worker))
        {
            /// G09: a merge whose worker is gone/restarted drops its refusal records too.
            refusals.erase(entry.first);
            return true;
        }
        return false;
    });
    return true;
}

void MergeCoordinator::filter()
{
    /// What the virtual parts say now: the results of the intentions (their sources are taken) and the drop ranges (blocking
    /// parts, design 5.6): a merge whose result or source is covered by either must not be prepared or sent.
    const auto format_version = storage.format_version;
    std::vector<MergeTreePartInfo> intention_results;
    std::set<String> intention_names;
    for (const auto & [_, partition] : storage.parts_updater.getVirtualParts())
    {
        for (const auto & [name, _] : partition.records)
        {
            if (MergeMutateIntention::isIntention(name))
            {
                String result = name.substr(strlen(MergeMutateIntention::PREFIX));
                if (auto info = MergeTreePartInfo::tryParsePartName(result, format_version))
                {
                    intention_results.push_back(*info);
                    intention_names.insert(result);
                }
            }
        }
    }
    /// A patch part has no drop range of its own: `partCoveredByDropRange` checks its original partition's range (agy L2).
    auto usable = [&](const MergeAssignment & merge)
    {
        if (intention_names.contains(merge.result_name))
            return false;
        for (const auto & source : merge.sources)
        {
            if (!storage.getPartIfExists(source, {MergeTreeDataPartState::Active}))
                return false;
            auto info = MergeTreePartInfo::fromPartName(source, format_version);
            if (storage.partCoveredByDropRange(info))
                return false;
            for (const auto & result : intention_results)
                if (result.contains(info))
                    return false;
        }
        /// The patches the merge applies (apply_patches_on_merge) must still be active and not covered by a drop range (agy L2).
        for (const auto & patch_name : merge.patch_parts)
        {
            if (!storage.getPartIfExists(patch_name, {MergeTreeDataPartState::Active}))
                return false;
            if (storage.partCoveredByDropRange(MergeTreePartInfo::fromPartName(patch_name, format_version)))
                return false;
        }
        if (merge.isMutation())
        {
            /// The expected mutation version must still be the one selected (a KILL, a newer entry or a newer partition
            /// instance changes it, design 5.7): the coordinator prepared it from an earlier read, and a DROP or KILL may have
            /// happened since. The worker claims with the same proof.
            auto part = storage.getPartIfExists(merge.sources.front(), {MergeTreeDataPartState::Active});
            if (!part)
                return false;
            auto expected = storage.mutations.getExpectedMutationVersion(part);
            if (!expected || expected->mutation_version != merge.mutation_version || expected->alter_version != merge.alter_version)
                return false;
        }
        return true;
    };

    const auto settings = storage.getSettings();
    const auto timeout = workerTimeout(*settings);
    const auto now = Clock::now();

    /// Checked outside the lock (it reads the parts of the table): the prepared merges, the deferred ones and the assignments
    /// not sent yet.
    std::vector<MergeAssignment> candidates;
    {
        auto lock = lockForShare();
        for (const auto & entry : prepared)
            candidates.push_back(entry.merge);
        for (const auto & entry : deferred)
            candidates.push_back(entry.merge);
        for (const auto & [_, entry] : assigned)
            if (!entry.sent)
                candidates.push_back(entry.merge);
    }
    std::set<String> unusable;
    for (const auto & merge : candidates)
        if (!usable(merge))
            unusable.insert(merge.result_name);

    auto lock = lockExclusively();
    std::erase_if(prepared, [&](const Prepared & entry)
    {
        if (!unusable.contains(entry.merge.result_name))
            return false;
        /// G09: a merge dropped here (impossible now) also drops its refusal records (defensive: a prepared merge has none in
        /// the normal flow, but the records must not outlive the merge).
        refusals.erase(entry.merge.result_name);
        return true;
    });
    std::erase_if(deferred, [&](const Deferred & entry)
    {
        if (!unusable.contains(entry.merge.result_name))
            return false;
        /// G09: a merge that cannot be done any more also drops its per-worker refusal records.
        refusals.erase(entry.merge.result_name);
        return true;
    });
    std::vector<String> dropped;
    for (const auto & [name, assignment] : assigned)
    {
        auto worker = workers.find(assignment.worker);
        if (worker == workers.end())
            dropped.push_back(name);
        /// Sent and not answered, or never asked for (design step 6 report: the life of an assignment).
        else if (assignment.sent ? now - assignment.since > timeout : now - worker->second.last_seen > timeout)
            dropped.push_back(name);
        /// Claimed (an intention now) or impossible: the worker reports it; until then it stays counted.
        else if (!assignment.sent && unusable.contains(assignment.merge.result_name))
            dropped.push_back(name);
    }
    for (const auto & name : dropped)
    {
        /// G09: an assignment given up here (worker gone, timed out, or impossible) also drops its refusal records.
        assigned.erase(name);
        refusals.erase(name);
    }
}

std::set<String> MergeCoordinator::busySources(bool include_deferred) const
{
    std::set<String> busy;
    for (const auto & entry : prepared)
        busy.insert(entry.merge.sources.begin(), entry.merge.sources.end());
    if (include_deferred)
        for (const auto & entry : deferred)
            busy.insert(entry.merge.sources.begin(), entry.merge.sources.end());
    for (const auto & [_, entry] : assigned)
        busy.insert(entry.merge.sources.begin(), entry.merge.sources.end());
    return busy;
}

size_t MergeCoordinator::selectMerges()
{
    const auto settings = storage.getSettings();
    size_t active_count = 1;
    {
        auto lock = lockForShare();
        active_count = std::max<size_t>(1, active_replicas.size());
    }
    /// "When set to 'auto', equals the max number of merge tasks allowed on a single replica multiplied by the number of active
    /// replicas" (setting text).
    const size_t target = (*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_merges_prepare_count].valueOr(
        storage.getMaxMergeTasks() * active_count);
    /// "Number of merges that coordinator can request from MergerMutator at once"; the Trivial selector of this version takes
    /// one request only (TrivialMergeSelector.cpp, chassert on the number of constraints).
    size_t request_size = std::max<UInt64>(1, (*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_max_merge_request_size]);
    if ((*settings)[MergeTreeSetting::merge_selector_algorithm] == MergeSelectorAlgorithm::TRIVIAL)
        request_size = 1;

    /// Merges and mutations share `merges_prepare_count` (the official setting is one number). Either may take all of it. If both
    /// wait, they take turns to choose first, and the first one takes at most half of the free slots [inferred].
    std::set<String> busy;
    size_t have = 0;
    {
        auto lock = lockForShare();
        have = prepared.size() + assigned.size();
        /// G09: mutations are not postponed, so the deferred merges do not make their sources busy for the mutation selection
        /// (a merge and a mutation over the same part must not wait for each other's postpone window).
        busy = busySources(/*include_deferred=*/ false);
    }
    if (have >= target)
        return 0;
    const size_t slots = target - have;
    const size_t half = slots - slots / 2;

    auto mutations = storage.merge_selecting_task.selectMutations(slots, busy);
    const bool mutations_choose = !mutations.empty() && mutations_first;

    size_t added_mutations = 0;
    auto next_mutation = mutations.begin();
    auto add_mutations = [&](size_t limit)
    {
        if (limit == 0 || next_mutation == mutations.end())
            return;
        auto lock = lockExclusively();
        /// G09: as in selectMerges, the deferred merges do not make their sources busy for the mutations.
        auto busy_now = busySources(/*include_deferred=*/ false);
        for (; next_mutation != mutations.end() && limit > 0; ++next_mutation)
        {
            if (assigned.contains(next_mutation->result_name)
                || std::ranges::any_of(next_mutation->sources, [&](const String & name) { return busy_now.contains(name); }))
                continue;
            busy_now.insert(next_mutation->sources.begin(), next_mutation->sources.end());
            prepared.push_back({std::move(*next_mutation)});
            /// G09: the mutation takes its source, so a deferred merge over the same source must not be sent while the mutation
            /// runs: drop it (and its refusal records). filter() is the later fallback for the remaining cases.
            std::erase_if(deferred, [&](const Deferred & d)
            {
                if (!std::ranges::any_of(d.merge.sources, [&](const String & name) { return busy_now.contains(name); }))
                    return false;
                refusals.erase(d.merge.result_name);
                return true;
            });
            ++added_mutations;
            --limit;
        }
    };

    if (mutations_choose)
        add_mutations(half);

    /// What the merges may take now: everything the mutations do not need, and at least half if it is their turn.
    const size_t merge_limit = mutations_choose
        ? slots - added_mutations
        : std::max(half, slots - std::min(slots, mutations.size()));
    const size_t added_merges = prepareMerges(merge_limit, request_size, active_count);

    chassert(added_mutations + added_merges <= slots);
    add_mutations(slots - added_mutations - added_merges);

    const size_t added = added_merges + added_mutations;
    if (added && !mutations.empty())
        mutations_first = !mutations_first;
    if (added)
        LOG_DEBUG(log, "Prepared {} merges and {} mutations ({} of {} slots were free)", added_merges, added_mutations, slots, target);
    return added;
}

size_t MergeCoordinator::prepareMerges(size_t limit, size_t request_size, size_t active_count)
{
    if (limit == 0)
        return 0;

    size_t added = 0;
    for (size_t round = 0; round < limit; ++round)
    {
        std::set<String> busy;
        {
            auto lock = lockForShare();
            busy = busySources();
        }
        if (added >= limit)
            break;

        /// Ranges with a source that is prepared or assigned already are not offered again; those of intentions are refused
        /// by the merge predicate.
        IMergeSelector::RangeFilter range_filter = [taken = std::move(busy)](PartsRangeView range)
        {
            return std::ranges::none_of(range, [&](const PartProperties & part) { return taken.contains(part.name); });
        };
        /// The limit of the source size by the slots of the whole cluster, not of this replica (as RMT computes it from its
        /// queue with the same function, CompactionStatistics::getMaxSourcePartsBytesForMerge(data, max_count, scheduled)).
        size_t total_slots = 0;
        size_t total_load = 0;
        {
            auto lock = lockForShare();
            for (const auto & [name, worker] : workers)
            {
                total_slots += worker.capacity;
                total_load += worker.running;
            }
            total_load += assigned.size();
        }
        if (total_slots == 0)
            total_slots = storage.getMaxMergeTasks() * active_count;
        const UInt64 max_source_bytes = CompactionStatistics::getMaxSourcePartsBytesForMerge(
            storage, total_slots, std::min(total_load, total_slots));
        auto choices = storage.merge_selecting_task.selectForCoordinator(
            std::min(request_size, limit - added), std::move(range_filter), max_source_bytes);
        if (!choices || choices->empty())
            break;

        size_t added_now = 0;
        auto lock = lockExclusively();
        auto busy_now = busySources();
        for (const auto & choice : *choices)
        {
            if (added + added_now >= limit)
                break;
            auto future_part = constructFuturePart(storage, choice, {MergeTreeDataPartState::Active});
            if (!future_part || assigned.contains(future_part->name))
                continue;
            MergeAssignment merge;
            merge.result_name = future_part->name;
            merge.partition_id = future_part->part_info.getPartitionId();
            merge.merge_type = static_cast<UInt8>(future_part->merge_type);
            merge.final = choice.final;
            for (const auto & part : future_part->parts)
                merge.sources.push_back(part->name);
            for (const auto & patch : future_part->patch_parts)
                merge.patch_parts.push_back(patch->name);
            if (std::ranges::any_of(merge.sources, [&](const String & name) { return busy_now.contains(name); }))
                continue;
            busy_now.insert(merge.sources.begin(), merge.sources.end());
            prepared.push_back({std::move(merge)});
            ++added_now;
        }
        added += added_now;
        if (added_now == 0)
            break;
    }
    return added;
}

size_t MergeCoordinator::distribute(bool only_deferred)
{
    const auto settings = storage.getSettings();
    const auto algorithm = (*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_distribution_algorithm].value;
    const auto timeout = workerTimeout(*settings);
    const auto now = Clock::now();

    /// The load of a worker: what it runs (reported) and what is assigned to it here.
    std::map<String, UInt64> loads;
    for (const auto & [name, worker] : workers)
        loads[name] = worker.running;
    for (const auto & [_, entry] : assigned)
        ++loads[entry.worker];

    /// Whether a per-worker refusal still binds the worker for this merge: the generation must match its current one (a
    /// restarted replica is another instance) and its re-ready time must not have arrived.
    auto refused_now = [&](const String & merge_name, const String & worker_name, int64_t worker_generation) -> bool
    {
        auto merge_it = refusals.find(merge_name);
        if (merge_it == refusals.end())
            return false;
        auto worker_it = merge_it->second.find(worker_name);
        if (worker_it == merge_it->second.end())
            return false;
        return refusalStillInEffect(worker_it->second.first, worker_generation, worker_it->second.second, now);
    };

    /// The best worker for one merge now, or nullptr: only workers that reported recently, accept merges, are active, have
    /// room, and (for the merge) are not still refusing it [inferred: the formulas below].
    auto best_worker = [&](const MergeAssignment & merge) -> const String *
    {
        const String * best = nullptr;
        double best_score = 0;
        for (const auto & [name, worker] : workers)
        {
            if (!worker.accepts || now - worker.last_seen > timeout || !active_replicas.contains(name))
                continue;
            const UInt64 load = loads[name];
            if (load >= worker.capacity)
                continue;
            if (refused_now(merge.result_name, name, worker.generation))
                continue;
            double score = 0;
            if (algorithm == MergeCoordinatorDistributionAlgorithm::SAINTE_LAGUE)
                score = static_cast<double>(worker.capacity) / static_cast<double>(2 * load + 1);
            else
                score = -static_cast<double>(load);   /// Water filling: the lowest load first.
            if (!best || score > best_score)
            {
                best = &name;
                best_score = score;
            }
        }
        return best;
    };

    size_t count = 0;

    /// G09: the deferred merges are placed before the prepared ones, but only within the free slots: a placement moves them
    /// back into `assigned` (which is counted in `have`), so it consumes `capacity = target - have` and never bypasses the
    /// `merges_prepare_count` budget (shared with M10).
    const size_t target = (*settings)[MergeTreeSetting::shared_merge_tree_merge_coordinator_merges_prepare_count].valueOr(
        storage.getMaxMergeTasks() * std::max<size_t>(1, active_replicas.size()));
    const size_t have = prepared.size() + assigned.size();
    size_t capacity = have >= target ? 0 : target - have;

    /// Pass 1: deferred. Bounded rotation: at most the original queue length, a merge no worker can take moves to the back
    /// (the relative order is kept) and is retried next round.
    const size_t pass1 = deferred.size();
    for (size_t step = 0; step < pass1 && !deferred.empty() && capacity > 0; ++step)
    {
        const String * best = best_worker(deferred.front().merge);
        if (!best)
        {
            deferred.push_back(std::move(deferred.front()));
            deferred.pop_front();
            continue;
        }
        MergeAssignment merge = std::move(deferred.front().merge);
        deferred.pop_front();
        String result_name = merge.result_name;
        assigned[result_name] = Assigned{.merge = std::move(merge), .worker = *best, .sent = false, .since = now};
        /// The refusal records are kept: several workers may have refused different sources of the result, and they must not
        /// be offered it again while their own windows are still in effect.
        ++loads[*best];
        ++count;
        --capacity;
    }

    if (only_deferred)
        return count;

    /// Pass 2: prepared (prepared -> assigned does not change `have`, so it does not consume the capacity). Same bounded
    /// rotation as pass 1.
    const size_t pass2 = prepared.size();
    for (size_t step = 0; step < pass2 && !prepared.empty(); ++step)
    {
        const String * best = best_worker(prepared.front().merge);
        if (!best)
        {
            prepared.push_back(std::move(prepared.front()));
            prepared.pop_front();
            continue;
        }
        MergeAssignment merge = std::move(prepared.front().merge);
        prepared.pop_front();
        String result_name = merge.result_name;
        assigned[result_name] = Assigned{.merge = std::move(merge), .worker = *best, .sent = false, .since = now};
        ++loads[*best];
        ++count;
    }
    return count;
}

MergeAssignmentResponse MergeCoordinator::handleRequest(const MergeAssignmentRequest & request)
{
    ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeAssignmentResponse);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::CoordinatedMergesMergeAssignmentResponseMicroseconds);

    MergeAssignmentResponse response;
    const int64_t current_term = term.load();
    response.term = current_term;
    /// Not the coordinator, or the worker means another term: it looks for the coordinator again at once.
    if (current_term == 0 || request.term != current_term)
        return response;
    /// This replica does not change the table any more, and it is about to give the coordinator up (runElection).
    if (storage.is_readonly || storage.isReadonlyBySetting())
        return response;

    const auto settings = storage.getSettings();
    bool wake_up = false;
    {
        auto lock = lockExclusively();
        if (term.load() != current_term)
            return response;

        /// The generation of the replica (czxid of its `is_active`): a late request of an older generation is ignored; a newer
        /// generation (the replica restarted) drops what was assigned to the older one.
        if (auto it = workers.find(request.replica); it != workers.end())
        {
            if (request.replica_generation < it->second.generation)
                return response;
            if (request.replica_generation > it->second.generation)
                std::erase_if(assigned, [&](const auto & entry)
                {
                    if (entry.second.worker != request.replica)
                        return false;
                    /// G09: a merge dropped on the generation change also drops its refusal records.
                    refusals.erase(entry.first);
                    return true;
                });
        }
        if (auto it = active_replicas.find(request.replica); it != active_replicas.end() && request.replica_generation < it->second)
            return response;

        auto & worker = workers[request.replica];
        worker.generation = request.replica_generation;
        worker.capacity = request.capacity;
        worker.running = request.running;
        worker.accepts = request.accepts;
        worker.last_seen = Clock::now();

        /// The outcomes of what it got last time: claimed ones are intentions now (counted as running by the worker). A
        /// claimed merge also drops its refusal records (G09): it is running now, nobody is still refusing it.
        for (const auto & name : request.claimed)
            if (auto it = assigned.find(name); it != assigned.end() && it->second.worker == request.replica)
            {
                refusals.erase(name);
                assigned.erase(it);
            }
        for (const auto & name : request.failed)
            if (auto it = assigned.find(name); it != assigned.end() && it->second.worker == request.replica)
            {
                /// G09: a merge given up by the worker no longer needs its refusal records either.
                refusals.erase(name);
                assigned.erase(it);
            }
        /// G09: what it refused because a source was merged here recently: out of the assigned set into deferred, with a
        /// per-worker refusal so that it is not sent back to this replica before its postpone window is over. The re-ready
        /// time is capped (the full window of the worker may be huge); the local registry of the worker decides the real one.
        for (const auto & [name, remaining_ms] : request.postponed)
            if (auto it = assigned.find(name); it != assigned.end() && it->second.worker == request.replica)
            {
                refusals[name][request.replica] = {request.replica_generation,
                    Clock::now() + std::chrono::milliseconds(std::min<UInt64>(remaining_ms, POSTPONE_MS_CAP))};
                deferred.push_back({std::move(it->second.merge)});
                assigned.erase(it);
            }

        const bool assigning = (*settings)[MergeTreeSetting::shared_merge_tree_enable_coordinated_merges]
            && !(*settings)[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment];
        if (!request.accepts || !assigning)
        {
            /// Not sent to a replica that does not take merges now: they go back to be assigned to another one.
            for (auto it = assigned.begin(); it != assigned.end();)
            {
                if (it->second.worker == request.replica && !it->second.sent)
                {
                    if (assigning)
                        prepared.push_front({std::move(it->second.merge)});
                    else
                        /// G09: with the assignment disabled the merge is dropped (not returned to prepared), so its refusal
                        /// records go too. A merge returned to prepared keeps them (another worker may still refuse it).
                        refusals.erase(it->first);
                    it = assigned.erase(it);
                }
                else
                    ++it;
            }
        }
        else
        {
            distribute();
            const auto now = Clock::now();
            for (auto & [_, entry] : assigned)
            {
                if (entry.worker != request.replica || entry.sent)
                    continue;
                entry.sent = true;
                entry.since = now;
                response.assignments.push_back(entry.merge);
            }
        }
        /// A worker with room and nothing to do: the coordinator looks for merges now.
        wake_up = assigning && request.accepts && active_replicas.contains(request.replica) && response.assignments.empty()
            && request.running < request.capacity;
        if (wake_up)
            period_ms = 0;
    }
    updateMetrics();
    if (wake_up)
        coordinator_task->schedule();
    response.is_coordinator = true;
    return response;
}

}
