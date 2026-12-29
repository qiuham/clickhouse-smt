#include <Storages/SharedMergeTree/SharedMergeTreeReplicaSet.h>

#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/SipHash.h>

#include <algorithm>
#include <filesystem>
#include <future>
#include <map>
#include <random>
#include <ranges>

namespace fs = std::filesystem;


namespace ProfileEvents
{
    extern const Event SharedMergeTreeReplicaSetUpdatesFromZooKeeper;
    extern const Event SharedMergeTreeReplicaSetUpdatesFromZooKeeperRequests;
    extern const Event SharedMergeTreeReplicaSetUpdatesFromZooKeeperMicroseconds;
    extern const Event SharedMergeTreeReplicaSetUpdateTaskRuns;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSeconds shared_merge_tree_replica_set_max_lifetime_seconds;
}

std::vector<String> SharedMergeTreeReplicaSet::Snapshot::getActive() const
{
    std::vector<String> res;
    for (const auto & replica : replicas)
        if (replica.active)
            res.push_back(replica.name);
    return res;
}

std::optional<size_t> SharedMergeTreeReplicaSet::getRendezvousRank(const String & key, const Strings & replicas, const String & replica)
{
    if (std::ranges::find(replicas, replica) == replicas.end())
        return {};
    /// The largest hash first; a tie is broken by the name, so the order is total and stable.
    auto score = [&](const String & name) { return std::pair<UInt64, String>{sipHash64(key + "/" + name), name}; };
    const auto own = score(replica);
    return std::ranges::count_if(replicas, [&](const String & other) { return score(other) > own; });
}

SharedMergeTreeReplicaSet::SharedMergeTreeReplicaSet(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (SharedMergeTreeReplicaSet)")
    , log(getLogger(log_name))
    , last_read_time(std::chrono::steady_clock::now())
{
    refresh_trigger = std::make_shared<RefreshTrigger>();
    refresh_trigger->fn = [this] { trigger(); };
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this] { run(); });
    task->deactivate();
    watch = makeWatch();
}

SharedMergeTreeReplicaSet::Watch SharedMergeTreeReplicaSet::makeWatch() const
{
    auto changes = std::make_shared<std::atomic<UInt64>>(0);
    auto callback = std::make_shared<Coordination::WatchCallback>([changes, trigger = refresh_trigger](const Coordination::WatchResponse &)
    {
        ++*changes;
        trigger->notify();   /// refresh task, itself throttled to 200 ms
    });
    return {std::move(changes), std::move(callback)};
}

SharedMergeTreeReplicaSet::~SharedMergeTreeReplicaSet()
{
    refresh_trigger->reset();
    stop();
}

void SharedMergeTreeReplicaSet::start()
{
    started = true;
    task->activateAndSchedule();
}

void SharedMergeTreeReplicaSet::stop()
{
    started = false;
    task->deactivate();
}

void SharedMergeTreeReplicaSet::trigger()
{
    if (started)
        task->schedule();
}

void SharedMergeTreeReplicaSet::unregisterMetrics()
{
    std::lock_guard lock(mutex);
    unregistered = true;
    metrics.reset();
}

SharedMergeTreeReplicaSet::SnapshotPtr SharedMergeTreeReplicaSet::getCached() const
{
    std::lock_guard lock(mutex);
    return cached;
}

void SharedMergeTreeReplicaSet::scheduleNext()
{
    if (!started)
        return;
    const auto lifetime = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_replica_set_max_lifetime_seconds].totalSeconds();
    UInt64 delay_ms = std::uniform_int_distribution<UInt64>(
        0, lifetime <= 0 ? UInt64{200} : static_cast<UInt64>(lifetime) * 1000)(thread_local_rng);
    task->scheduleAfter(delay_ms);
}

void SharedMergeTreeReplicaSet::run()
{
    if (!started)
        return;
    {
        /// At least 200 ms between two refreshes (the watch-triggered and the lifetime=0 refreshes both obey it).
        std::lock_guard lock(mutex);
        if (has_read)
        {
            const auto age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - last_read_time).count();
            if (age_ms < 200)
            {
                task->scheduleAfter(static_cast<UInt64>(200 - age_ms));
                return;
            }
        }
    }
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeReplicaSet");
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeReplicaSetUpdateTaskRuns);
    try
    {
        auto zookeeper = storage.getZooKeeper();
        get(zookeeper, /*fresh=*/ true);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to update the replica set");
    }
    scheduleNext();
}

void SharedMergeTreeReplicaSet::invalidate()
{
    std::lock_guard lock(mutex);
    cached.reset();
    watch = makeWatch();
    ++generation;
}


SharedMergeTreeReplicaSet::SnapshotPtr SharedMergeTreeReplicaSet::get(const zkutil::ZooKeeperPtr & zookeeper, bool fresh)
{
    uint64_t generation_at_start = 0;
    Watch session_watch;
    {
        std::lock_guard lock(mutex);
        const time_t lifetime = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_replica_set_max_lifetime_seconds].totalSeconds();
        const auto now = std::chrono::steady_clock::now();
        const UInt64 age_ms = static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(now - last_read_time).count());
        if (!fresh && cached)
        {
            const bool marked_changed = watch.changes->load() != cached_changes;
            /// Lazy cache with a 200 ms throttle for watch-triggered changes; for the official special value 0 the cache is
            /// only valid within that window.
            if (!marked_changed && lifetime > 0 && time(nullptr) - cached->read_time < lifetime)
                return cached;
            if (marked_changed && age_ms < 200)
                return cached;
            if (lifetime <= 0 && age_ms < 200)
                return cached;
        }
        generation_at_start = generation;
        session_watch = watch;
    }
    return read(zookeeper, generation_at_start, std::move(session_watch));
}

SharedMergeTreeReplicaSet::SnapshotPtr SharedMergeTreeReplicaSet::read(
    const zkutil::ZooKeeperPtr & zookeeper, uint64_t generation_at_start, Watch session_watch)
{
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeReplicaSetUpdatesFromZooKeeper);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::SharedMergeTreeReplicaSetUpdatesFromZooKeeperMicroseconds);

    /// The counter is taken before the reads: a change during the read marks the result as changed at once.
    const UInt64 changes_at_start = session_watch.changes->load();

    const fs::path replicas_path = fs::path(storage.zookeeper_path) / "replicas";
    auto result = std::make_shared<Snapshot>();
    result->read_time = time(nullptr);
    Coordination::Stat replicas_stat;
    Strings names = zookeeper->getChildrenWatch(replicas_path, &replicas_stat, session_watch.callback);
    result->replicas_version = replicas_stat.version;

    Strings active_paths;
    Strings host_paths;
    for (const auto & name : names)
    {
        active_paths.push_back(replicas_path / name / "is_active");
        host_paths.push_back(replicas_path / name / "host");
    }
    auto hosts = tryGetInBatches(zookeeper, host_paths);
    size_t requests = 1 + host_paths.size() + active_paths.size();
    /// The `is_active` checks are all issued at once (asynchronously), then collected: one round trip, not one per replica.
    std::vector<std::future<Coordination::ExistsResponse>> active_futures;
    active_futures.reserve(active_paths.size());
    for (const auto & active_path : active_paths)
        active_futures.push_back(zookeeper->asyncTryExistsNoThrow(active_path, session_watch.callback));
    for (size_t i = 0; i < names.size(); ++i)
    {
        Replica replica;
        replica.name = names[i];
        auto active_response = active_futures[i].get();
        if (active_response.error != Coordination::Error::ZOK && active_response.error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(active_response.error, active_paths[i]);
        replica.active = active_response.error == Coordination::Error::ZOK;
        if (replica.active)
            replica.active_czxid = active_response.stat.czxid;
        if (hosts[i].error == Coordination::Error::ZOK)
        {
            replica.has_host = true;
            replica.host = std::move(hosts[i].data);
            replica.host_stat = hosts[i].stat;
        }
        else if (hosts[i].error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(hosts[i].error, host_paths[i]);
        result->replicas.push_back(std::move(replica));
    }
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeReplicaSetUpdatesFromZooKeeperRequests, requests);

    /// One lock: `cached` and `cached_changes` are replaced together, and only if the session was not invalidated meanwhile.
    /// Publish the aggregated replica metrics for this table (active, inactive, total), unless the table was unregistered
    /// (full shutdown): an in-flight read must not put a shut-down table back into the global metrics.
    UInt64 active_count = 0;
    for (const auto & replica : result->replicas)
        if (replica.active)
            ++active_count;

    std::lock_guard lock(mutex);
    /// Not over a newer read (two reads can overlap) and not after the session was invalidated.
    if (generation == generation_at_start
        && (!cached || changes_at_start > cached_changes
            || (changes_at_start == cached_changes && result->replicas_version >= cached->replicas_version)))
    {
        last_read_time = std::chrono::steady_clock::now();
        has_read = true;
        cached = result;
        cached_changes = changes_at_start;
        if (!unregistered)
        {
            if (!metrics)
                metrics.emplace();   /// Not before the first read: a table that knows nothing yet is not a table without replicas.
            const Int64 total = result->replicas.size();
            const Int64 active = active_count;
            metrics->min_active.set(active);
            metrics->max_active.set(active);
            metrics->min_inactive.set(total - active);
            metrics->max_inactive.set(total - active);
            metrics->min_total.set(total);
            metrics->max_total.set(total);
        }
    }
    return result;
}

}
