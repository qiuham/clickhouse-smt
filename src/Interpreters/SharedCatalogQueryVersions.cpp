#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Interpreters/SharedCatalogQueryVersions.h>

#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <algorithm>
#include <thread>

namespace DB
{

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr UInt64 POLL_MS = 50;

Strings uniqueSorted(Strings names)
{
    std::sort(names.begin(), names.end());
    names.erase(std::unique(names.begin(), names.end()), names.end());
    return names;
}

void sleepSliceOrInterrupt(const ContextPtr & context)
{
    for (UInt64 slept = 0; slept < POLL_MS; slept += 10)
    {
        checkCatalogWaitInterrupted(context);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    checkCatalogWaitInterrupted(context);
}

}

void SharedCatalogQueryWaitState::setCollected(std::optional<Int32> required_version_, std::vector<std::weak_ptr<const Cluster>> clusters_)
{
    std::lock_guard lock(mutex);
    if (collected)
        return;
    collected = true;
    if (required_version_)
    {
        if (!required_version || *required_version < *required_version_)
            required_version = required_version_;
    }
    for (auto & cluster : clusters_)
        cluster_all_replicas_clusters.push_back(std::move(cluster));
}

void SharedCatalogQueryWaitState::setRequiredVersion(Int32 version)
{
    std::lock_guard lock(mutex);
    if (!required_version || *required_version < version)
        required_version = version;
}

std::optional<Int32> SharedCatalogQueryWaitState::getRequiredVersion() const
{
    std::lock_guard lock(mutex);
    return required_version;
}

void SharedCatalogQueryWaitState::addClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster)
{
    std::lock_guard lock(mutex);
    for (const auto & existing : cluster_all_replicas_clusters)
        if (const auto locked = existing.lock(); locked.get() == cluster.get())
            return;
    cluster_all_replicas_clusters.push_back(cluster);
}

bool SharedCatalogQueryWaitState::isClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster) const
{
    std::lock_guard lock(mutex);
    for (const auto & existing : cluster_all_replicas_clusters)
        if (const auto locked = existing.lock(); locked.get() == cluster.get())
            return true;
    return false;
}

bool SharedCatalogQueryWaitState::beginWaitForTarget(
    const String & target_key, UInt64 timeout_ms, bool & has_deadline_, std::chrono::steady_clock::time_point & deadline_,
    std::vector<String> & cached_behind, UInt64 generation, int64_t session_id, std::map<String, bool> * active_out)
{
    std::lock_guard lock(mutex);
    if (const auto it = wait_results.find(target_key); it != wait_results.end()
        && it->second.generation == generation && it->second.session_id == session_id)
    {
        cached_behind = it->second.behind;
        if (active_out)
            *active_out = it->second.active;
        return false;
    }
    if (const auto it = wait_results.find(target_key); it != wait_results.end())
        wait_results.erase(it);
    if (!deadline_initialized)
    {
        deadline_initialized = true;
        has_deadline = timeout_ms != 0;
        deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    }
    has_deadline_ = has_deadline;
    deadline_ = deadline;
    return true;
}

void SharedCatalogQueryWaitState::finishWaitForTarget(const String & target_key, const std::vector<String> & behind, UInt64 generation, int64_t session_id,
    const std::map<String, bool> & active)
{
    std::lock_guard lock(mutex);
    wait_results[target_key] = WaitResult{.behind = behind, .active = active, .generation = generation, .session_id = session_id};
}

void CatalogReplicaVersionCache::setPaths(String root_, String replicas_root_)
{
    std::lock_guard lock(mutex);
    root = std::move(root_);
    replicas_root = std::move(replicas_root_);
}

void CatalogReplicaVersionCache::invalidateIfSession(int64_t captured_session)
{
    std::lock_guard lock(mutex);
    if (session_id != captured_session)
        return;
    armed = false;
    armed_replicas.clear();
    ++generation;
    versions.clear();
}

void CatalogReplicaVersionCache::invalidate()
{
    std::lock_guard lock(mutex);
    armed = false;
    armed_replicas.clear();
    ++generation;
    versions.clear();
}

CatalogReplicaVersionCache::Snapshot CatalogReplicaVersionCache::snapshot(const zkutil::ZooKeeperPtr & zookeeper) const
{
    std::lock_guard lock(mutex);
    const int64_t current_session = zookeeper ? zookeeper->getClientID() : 0;
    return Snapshot{.generation = generation, .armed = armed && session_id == current_session && current_session != 0, .session_id = session_id};
}

bool CatalogReplicaVersionCache::lookup(const Snapshot & snap, const String & replica, Int32 required) const
{
    if (!snap.armed)
        return false;
    std::lock_guard lock(mutex);
    if (!armed || generation != snap.generation)
        return false;
    const auto it = versions.find(replica);
    return it != versions.end() && it->second >= required;
}

void CatalogReplicaVersionCache::store(const Snapshot & snap, const std::map<String, Int32> & current)
{
    if (!snap.armed)
        return;
    std::lock_guard lock(mutex);
    if (!armed || generation != snap.generation)
        return;
    for (const auto & [name, version] : current)
    {
        auto & known = versions[name];
        known = std::max(known, version);
    }
}

bool CatalogReplicaVersionCache::arm(const zkutil::ZooKeeperPtr & zookeeper, const Strings & replica_names, const ContextPtr & context,
    bool has_deadline, std::chrono::steady_clock::time_point deadline)
{
    if (!zookeeper || !zookeeper->getClientID())
        return false;
    int64_t captured_session = zookeeper->getClientID();
    UInt64 captured_generation = 0;
    String root_copy;
    String replicas_root_copy;
    {
        std::lock_guard lock(mutex);
        bool all_armed = armed && session_id == captured_session;
        if (all_armed)
            for (const auto & name : replica_names)
                if (!armed_replicas.contains(name))
                    all_armed = false;
        if (all_armed)
            return true;
        captured_generation = ++generation;
        session_id = captured_session;
        armed = false;
        armed_replicas.clear();
        versions.clear();
        root_copy = root;
        replicas_root_copy = replicas_root;
    }
    if (replicas_root_copy.empty())
        return false;

    std::weak_ptr<CatalogReplicaVersionCache> weak_self = shared_from_this();
    auto make_callback = [weak_self, captured_session](const Coordination::WatchResponse &)
    {
        if (auto self = weak_self.lock())
            self->invalidateIfSession(captured_session);
    };

    const auto names = uniqueSorted(replica_names);
    std::vector<zkutil::ZooKeeper::FutureExists> exists_futures;
    exists_futures.reserve(names.size());
    for (const auto & name : names)
        exists_futures.push_back(zookeeper->asyncTryExistsNoThrow(replicas_root_copy + "/" + name + "/active", std::make_shared<Coordination::WatchCallback>(make_callback)));
    auto children_future = zookeeper->asyncTryGetChildrenNoThrow(replicas_root_copy, std::make_shared<Coordination::WatchCallback>(make_callback));

    auto wait_ready = [&](bool & timed_out) -> bool
    {
        while (true)
        {
            checkCatalogWaitInterrupted(context);
            bool all_ready = true;
            for (auto & future : exists_futures)
                if (future.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready)
                    all_ready = false;
            if (children_future.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready)
                all_ready = false;
            if (all_ready)
                return true;
            if (has_deadline && std::chrono::steady_clock::now() >= deadline)
            {
                timed_out = true;
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    };
    bool timed_out = false;
    if (!wait_ready(timed_out))
        return false;

    bool ok = true;
    for (auto & future : exists_futures)
    {
        const auto response = future.get();
        if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
            ok = false;
    }
    const auto children_response = children_future.get();
    if (children_response.error != Coordination::Error::ZOK)
        ok = false;

    std::lock_guard lock(mutex);
    if (!ok || generation != captured_generation || session_id != captured_session)
        return false;
    armed = true;
    armed_replicas.clear();
    armed_replicas.insert(names.begin(), names.end());
    return true;
}

Strings CatalogReplicaVersions::findBehind(Int32 required_version, const Strings & replicas) const
{
    std::lock_guard lock(mutex);
    Strings behind;
    for (const auto & replica : replicas)
        if (const auto it = versions.find(replica); it == versions.end() || it->second < required_version)
            behind.push_back(replica);
    return behind;
}

void CatalogReplicaVersions::update(const std::map<String, Int32> & current)
{
    std::lock_guard lock(mutex);
    for (const auto & [replica, version] : current)
    {
        auto & known = versions[replica];
        known = std::max(known, version);
    }
}

Strings CatalogReplicaVersions::wait(Int32 required_version, const Strings & replicas, UInt64 timeout_ms, const Read & read,
    const std::function<void()> & check_cancelled)
{
    const Stopwatch watch;
    while (true)
    {
        if (check_cancelled)
            check_cancelled();
        auto behind = findBehind(required_version, replicas);
        if (behind.empty())
            return {};
        if (timeout_ms != 0 && watch.elapsedMilliseconds() >= timeout_ms)
            return behind;
        update(read(behind));
        behind = findBehind(required_version, replicas);
        if (behind.empty() || (timeout_ms != 0 && watch.elapsedMilliseconds() >= timeout_ms))
            return behind;
        sleepForMilliseconds(POLL_MS);
    }
}

void checkCatalogWaitInterrupted(const ContextPtr & context)
{
    if (!context)
        return;
    if (auto element = context->getProcessListElementSafe())
    {
        element->throwIfKilled();
        if (!element->checkTimeLimit())
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Query time limit exceeded while waiting for Shared Catalog replicas");
    }
}

CatalogReplicaRead readCatalogReplicaVersionsLimited(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const Strings & replica_names,
    const ContextPtr & context, bool has_deadline, std::chrono::steady_clock::time_point deadline)
{
    CatalogReplicaRead result;
    if (!zookeeper || replica_names.empty())
    {
        result.complete = true;
        result.read_ok = zookeeper != nullptr;
        return result;
    }

    Coordination::Requests requests;
    requests.reserve(replica_names.size() * 2);
    for (const auto & name : replica_names)
    {
        requests.push_back(zkutil::makeGetRequest(paths.replicaActive(name)));
        requests.push_back(zkutil::makeGetRequest(paths.replica(name)));
    }
    auto future = zookeeper->asyncTryMultiNoThrow(requests);
    while (true)
    {
        checkCatalogWaitInterrupted(context);
        if (has_deadline)
        {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
                return result; /// complete = false
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
            const auto slice = std::min<std::chrono::milliseconds>(std::chrono::milliseconds(POLL_MS), remaining);
            if (future.wait_for(slice) == std::future_status::ready)
                break;
        }
        else
        {
            if (future.wait_for(std::chrono::milliseconds(POLL_MS)) == std::future_status::ready)
                break;
        }
    }
    result.complete = true;
    const auto response = future.get();
    if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
    {
        result.read_ok = false;
        return result;
    }
    if (response.responses.size() != requests.size())
    {
        result.read_ok = false;
        return result;
    }
    bool ok = true;
    for (size_t i = 0; i < replica_names.size(); ++i)
    {
        const auto & name = replica_names[i];
        const auto & active_response = response.responses[i * 2];
        const auto & version_response = response.responses[i * 2 + 1];
        if (active_response->error == Coordination::Error::ZOK)
            result.active[name] = true;
        else if (active_response->error == Coordination::Error::ZNONODE)
            result.active[name] = false;
        else
            ok = false;

        if (version_response->error == Coordination::Error::ZOK)
        {
            const auto * get_response = dynamic_cast<const Coordination::GetResponse *>(version_response.get());
            if (!get_response)
            {
                ok = false;
                continue;
            }
            Int32 version = 0;
            if (tryParse(version, get_response->data) && version >= 0)
                result.versions[name] = version;
            else
                result.versions[name] = 0;
        }
        else if (version_response->error == Coordination::Error::ZNONODE)
            result.versions[name] = 0;
        else
            ok = false;
    }
    result.read_ok = ok;
    return result;
}

std::vector<String> waitForCatalogReplicas(
    SharedCatalogQueryWaitState & state, CatalogReplicaVersionCache & cache, const std::shared_ptr<const CatalogSession> & session,
    const CatalogPaths & paths, const Strings & replica_names, Int32 required_version, UInt64 timeout_ms,
    const ContextPtr & context, const std::map<String, Int32> * initial_versions, std::map<String, bool> * active_out,
    bool skip_inactive)
{
    const Strings names = uniqueSorted(replica_names);
    const String target_key = String(skip_inactive ? "1|" : "0|") + (active_out ? "1|" : "0|") + makeCatalogWaitTargetKey(names, required_version);

    auto current_session = [&]() -> int64_t
    {
        try
        {
            if (auto zookeeper = session ? session->get() : zkutil::ZooKeeperPtr{})
                return zookeeper->getClientID();
        }
        catch (...)
        {
        }
        return 0;
    };

    /// The generation is checked per wait loop; before arming use the current value (not trusted for cache hits).
    uint64_t initial_generation = 0;
    try
    {
        if (auto zookeeper = session ? session->get() : zkutil::ZooKeeperPtr{})
            initial_generation = cache.snapshot(zookeeper).generation;
    }
    catch (...)
    {
    }
    bool has_deadline = false;
    std::chrono::steady_clock::time_point deadline;
    std::vector<String> cached_behind;
    const int64_t start_session = current_session();
    if (!state.beginWaitForTarget(target_key, timeout_ms, has_deadline, deadline, cached_behind, initial_generation, start_session, active_out))
        return cached_behind;

    std::map<String, Int32> known;
    std::map<String, bool> known_active;
    if (initial_versions)
    {
        for (const auto & [name, version] : *initial_versions)
        {
            auto & entry = known[name];
            entry = std::max(entry, version);
        }
    }

    auto all_reached_from_known = [&]()
    {
        if (known.empty())
            return false;
        for (const auto & name : names)
        {
            if (skip_inactive && known_active.contains(name) && !known_active.at(name))
                continue;
            const auto it = known.find(name);
            if (it == known.end() || it->second < required_version)
                return false;
        }
        return true;
    };

    if (all_reached_from_known())
    {
        if (active_out)
            *active_out = known_active;
        state.finishWaitForTarget(target_key, {}, initial_generation, start_session, known_active);
        return {};
    }

    zkutil::ZooKeeperPtr zookeeper;
    CatalogReplicaVersionCache::Snapshot cache_snapshot;
    UInt64 wait_generation = 0;
    int64_t wait_session = start_session;
    UInt64 prev_generation = 0;
    int64_t prev_session = 0;

    while (true)
    {
        checkCatalogWaitInterrupted(context);
        /// Refresh the session each round; a lost session must not spin on ZSESSSIONEXPIRED until the deadline.
        try
        {
            zookeeper = session ? session->get() : zkutil::ZooKeeperPtr{};
        }
        catch (...)
        {
            zookeeper.reset();
        }
        if (zookeeper)
        {
            bool arm_ok = false;
            try
            {
                /// Re-arm also when the target set includes replicas that were not armed before (e.g. all_groups).
                arm_ok = cache.arm(zookeeper, names, context, has_deadline, deadline);
            }
            catch (...)
            {
                arm_ok = false;
            }
            cache_snapshot = arm_ok ? cache.snapshot(zookeeper) : CatalogReplicaVersionCache::Snapshot{};
            wait_generation = cache.snapshot(zookeeper).generation;
            wait_session = zookeeper->getClientID();
            /// Compare with the previous round's generation/session (a watch can disarm and re-arm within one round).
            if (prev_generation != 0 && (wait_generation != prev_generation || wait_session != prev_session))
            {
                known.clear();
                known_active.clear();
            }
            prev_generation = wait_generation;
            prev_session = wait_session;
        }
        else
        {
            cache_snapshot = {};
            wait_generation = 0;
            wait_session = 0;
        }

        auto behind_names = [&]()
        {
            std::vector<String> behind;
            for (const auto & name : names)
            {
                if (active_out && !known_active.contains(name))
                {
                    behind.push_back(name); /// first read must cover active/version of every target for the liveness result
                    continue;
                }
                if (skip_inactive && known_active.contains(name) && !known_active.at(name))
                    continue;
                const auto it = known.find(name);
                const bool reached_in_known = it != known.end() && it->second >= required_version;
                const bool reached_in_cache = cache_snapshot.armed && cache.lookup(cache_snapshot, name, required_version);
                if (!reached_in_known && !reached_in_cache)
                    behind.push_back(name);
            }
            return behind;
        };

        auto behind = behind_names();
        if (behind.empty())
        {
            if (active_out)
                *active_out = known_active;
            state.finishWaitForTarget(target_key, {}, wait_generation, wait_session, known_active);
            return {};
        }
        if (has_deadline && std::chrono::steady_clock::now() >= deadline)
        {
            if (active_out)
                *active_out = known_active;
            state.finishWaitForTarget(target_key, behind, wait_generation, wait_session, known_active);
            return behind;
        }
        CatalogReplicaRead read;
        bool read_threw = false;
        if (zookeeper)
        {
            try
            {
                read = readCatalogReplicaVersionsLimited(zookeeper, paths, behind, context, has_deadline, deadline);
            }
            catch (...)
            {
                read_threw = true;
            }
        }
        else
            read_threw = true;
        if (!read_threw && read.complete)
        {
            if (read.read_ok)
            {
                for (const auto & [name, is_active] : read.active)
                    known_active[name] = is_active;
                if (active_out)
                    *active_out = known_active;
                for (const auto & [name, version] : read.versions)
                {
                    auto & entry = known[name];
                    entry = std::max(entry, version);
                }
                if (cache_snapshot.armed && cache_snapshot.generation == wait_generation && cache_snapshot.session_id == wait_session)
                    cache.store(cache_snapshot, read.versions);
            }
            behind = behind_names();
            if (behind.empty())
            {
                state.finishWaitForTarget(target_key, {}, wait_generation, wait_session, known_active);
                return {};
            }
        }
        if (has_deadline && std::chrono::steady_clock::now() >= deadline)
        {
            if (active_out)
                *active_out = known_active;
            state.finishWaitForTarget(target_key, behind, wait_generation, wait_session, known_active);
            return behind;
        }
        sleepSliceOrInterrupt(context);
    }
}

std::vector<String> waitForCatalogReplicasOnCluster(
    const std::shared_ptr<SharedCatalogQueryWaitState> & state, CatalogReplicaVersionCache & cache,
    const std::shared_ptr<const CatalogSession> & session, const CatalogPaths & paths, const Strings & replica_names,
    Int32 required_version, UInt64 timeout_ms, const ContextPtr & context,
    const std::map<String, Int32> * initial_versions, std::map<String, bool> * active_out, bool skip_inactive)
{
    if (!state)
        return {};
    return waitForCatalogReplicas(*state, cache, session, paths, replica_names, required_version, timeout_ms, context,
        initial_versions, active_out, skip_inactive);
}

String makeCatalogWaitTargetKey(const Strings & replica_names, Int32 required_version)
{
    const auto names = uniqueSorted(replica_names);
    String key = std::to_string(required_version);
    for (const auto & name : names)
    {
        key += "|";
        key += name;
    }
    return key;
}

}

#endif
