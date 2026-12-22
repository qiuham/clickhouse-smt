#include <Storages/SharedMergeTree/SharedMergeTreeReplicaSet.h>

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

#include <filesystem>
#include <future>
#include <map>
#include <random>

namespace fs = std::filesystem;


namespace ProfileEvents
{
    extern const Event SharedMergeTreeReplicaSetUpdatesFromZooKeeper;
    extern const Event SharedMergeTreeReplicaSetUpdatesFromZooKeeperRequests;
    extern const Event SharedMergeTreeReplicaSetUpdatesFromZooKeeperMicroseconds;
    extern const Event SharedMergeTreeReplicaSetUpdateTaskRuns;
}

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeMinActiveReplicas;
    extern const Metric SharedMergeTreeMaxActiveReplicas;
    extern const Metric SharedMergeTreeMinInactiveReplicas;
    extern const Metric SharedMergeTreeMaxInactiveReplicas;
    extern const Metric SharedMergeTreeMinReplicas;
    extern const Metric SharedMergeTreeMaxReplicas;
}

namespace
{
/// The replica counts of every active SharedMergeTree table (the official metrics are across all tables, so a single table
/// must never set them directly, agy M4.2). Recalculated from the whole map on every update and on table removal.
struct ReplicaMetricsRegistry
{
    struct Counts
    {
        UInt64 active = 0;
        UInt64 inactive = 0;
        UInt64 total = 0;
    };
    std::mutex mutex;
    std::map<const void *, Counts> tables;

    void publishLocked()
    {
        UInt64 min_active = 0, max_active = 0, min_inactive = 0, max_inactive = 0, min_total = 0, max_total = 0;
        bool first = true;
        for (const auto & [_, counts] : tables)
        {
            if (first)
            {
                min_active = max_active = counts.active;
                min_inactive = max_inactive = counts.inactive;
                min_total = max_total = counts.total;
                first = false;
            }
            else
            {
                min_active = std::min(min_active, counts.active);
                max_active = std::max(max_active, counts.active);
                min_inactive = std::min(min_inactive, counts.inactive);
                max_inactive = std::max(max_inactive, counts.inactive);
                min_total = std::min(min_total, counts.total);
                max_total = std::max(max_total, counts.total);
            }
        }
        CurrentMetrics::set(CurrentMetrics::SharedMergeTreeMinActiveReplicas, static_cast<Int64>(min_active));
        CurrentMetrics::set(CurrentMetrics::SharedMergeTreeMaxActiveReplicas, static_cast<Int64>(max_active));
        CurrentMetrics::set(CurrentMetrics::SharedMergeTreeMinInactiveReplicas, static_cast<Int64>(min_inactive));
        CurrentMetrics::set(CurrentMetrics::SharedMergeTreeMaxInactiveReplicas, static_cast<Int64>(max_inactive));
        CurrentMetrics::set(CurrentMetrics::SharedMergeTreeMinReplicas, static_cast<Int64>(min_total));
        CurrentMetrics::set(CurrentMetrics::SharedMergeTreeMaxReplicas, static_cast<Int64>(max_total));
    }

    void report(const void * key, UInt64 active, UInt64 total)
    {
        std::lock_guard lock(mutex);
        tables[key] = Counts{active, total >= active ? total - active : 0, total};
        publishLocked();
    }

    void remove(const void * key)
    {
        std::lock_guard lock(mutex);
        tables.erase(key);
        publishLocked();
    }
};

ReplicaMetricsRegistry & replicaMetricsRegistry()
{
    static auto * registry = new ReplicaMetricsRegistry();
    return *registry;
}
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
    replicaMetricsRegistry().remove(this);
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
    {
        std::lock_guard lock(mutex);
        unregistered = true;
    }
    replicaMetricsRegistry().remove(this);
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
    auto hosts = zookeeper->tryGet(host_paths);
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
    last_read_time = std::chrono::steady_clock::now();
    has_read = true;
    if (generation == generation_at_start)
    {
        cached = result;
        cached_changes = changes_at_start;
    }
    if (!unregistered)
        replicaMetricsRegistry().report(this, active_count, result->replicas.size());
    return result;
}

}
