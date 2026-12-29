#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Server/CloudPlacementInfo.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/ProfileEvents.h>
#include <Common/thread_local_rng.h>
#include <Common/logger_useful.h>
#include <Common/ZooKeeper/KeeperException.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <limits>
#include <random>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event SharedMergeTreeVirtualPartsUpdatesLeaderFailedElection;
    extern const Event SharedMergeTreeVirtualPartsUpdatesLeaderSuccessfulElection;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_parts_update_leaders_in_total;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_parts_update_leaders_per_az;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_leader_update_period_seconds;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_leader_update_period_random_add_seconds;
}

namespace
{
constexpr auto LEADER_PROTOCOL_VERSION = "1";
constexpr auto LEADER_NODE_PREFIX = "leader-";
}

Strings SharedMergeTreePartsUpdateLeader::Snapshot::getPartitionNames() const
{
    Strings names;
    names.reserve(partitions.size());
    for (const auto & [name, _] : partitions)
        names.push_back(name);
    return names;
}

SharedMergeTreePartsUpdateLeader::SharedMergeTreePartsUpdateLeader(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (SharedMergeTreePartsUpdateLeader)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this] { run(); });
    task->deactivate();
}

String SharedMergeTreePartsUpdateLeader::makeNodeValue(const String & replica_name, int64_t replica_generation)
{
    return replica_name + "\t" + toString(replica_generation) + "\t" + LEADER_PROTOCOL_VERSION;
}

bool SharedMergeTreePartsUpdateLeader::parseNodeValue(const String & value, String & replica_name, int64_t & replica_generation, String & protocol_version)
{
    const auto first = value.find('\t');
    if (first == String::npos)
        return false;
    const auto second = value.find('\t', first + 1);
    if (second == String::npos)
        return false;
    replica_name = value.substr(0, first);
    try
    {
        replica_generation = std::stoll(value.substr(first + 1, second - first - 1));
    }
    catch (...)
    {
        return false;
    }
    protocol_version = value.substr(second + 1);
    return !replica_name.empty() && replica_generation != 0;
}

bool SharedMergeTreePartsUpdateLeader::isLeader() const
{
    std::lock_guard lock(mutex);
    return generation.valid();
}

SharedMergeTreePartsUpdateLeader::Generation SharedMergeTreePartsUpdateLeader::getGeneration() const
{
    std::lock_guard lock(mutex);
    return generation;
}

bool SharedMergeTreePartsUpdateLeader::isServing() const
{
    std::lock_guard lock(mutex);
    return started.load() && generation.valid() && serving;
}

void SharedMergeTreePartsUpdateLeader::start()
{
    {
        std::lock_guard lock(mutex);
        /// Read on the first start, not in the constructor: the constructor also runs where PlacementInfo is not loaded
        /// (clickhouse-local), and the table must fail there with NO_ZOOKEEPER, not with a LOGICAL_ERROR. Written once, before
        /// the task and the parts updater task start (the only readers: run() and findLeader() of non-forced rounds).
        if (availability_zone.empty())
        {
            availability_zone = PlacementInfo::PlacementInfo::instance().getAvailabilityZone();
            if (availability_zone.empty())
                availability_zone = "default";
        }
        started = true;
        serving = false;
        snapshot.reset();
    }
    task->activateAndSchedule();
}

void SharedMergeTreePartsUpdateLeader::stop()
{
    started = false;
    {
        std::lock_guard lock(mutex);
        serving = false;
        snapshot.reset();
    }
    /// Wake every waiter before the task goes away.
    snapshot_cv.notify_all();
    task->deactivate();
    resetState(/*release_node=*/ true);
}

void SharedMergeTreePartsUpdateLeader::trigger()
{
    if (started)
        task->schedule();
}

void SharedMergeTreePartsUpdateLeader::resetState(bool release_node)
{
    String path;
    {
        std::lock_guard lock(mutex);
        path = std::move(node_path);
        node_path.clear();
        generation = {};
        serving = false;
        snapshot.reset();
    }
    snapshot_cv.notify_all();
    if (!release_node || path.empty())
        return;
    try
    {
        auto zookeeper = storage.getZooKeeper();
        zookeeper->tryRemove(path);
    }
    catch (...)
    {
        /// A lost session drops the ephemeral node anyway.
    }
}

void SharedMergeTreePartsUpdateLeader::onLeaderViewUpdated(
    const Generation & round_generation, int64_t round_replica_generation,
    UInt64 round_id, int64_t view_zxid, Int32 alter_partition_version,
    UInt64 listing_round, const VirtualParts::Partitions & partitions, const std::set<String> & incomplete, bool complete)
{
    std::lock_guard lock(mutex);
    if (!started.load() || !generation.valid() || generation != round_generation
        || storage.replica_generation.load() != round_replica_generation)
        return;
    auto next = std::make_shared<Snapshot>();
    next->valid = true;
    next->complete = complete;
    next->generation = generation;
    next->replica_generation = round_replica_generation;
    next->round_id = round_id;
    next->listing_round = listing_round;
    next->view_zxid = view_zxid;
    next->alter_partition_version = alter_partition_version;
    next->partitions = partitions;
    next->incomplete = incomplete;
    /// A new leader serves only after its first complete direct read. After that a later incomplete round keeps the last
    /// complete snapshot: non-leaders must never switch to a partial view.
    if (complete)
    {
        snapshot = std::move(next);
        serving = true;
    }
    else if (!snapshot)
        snapshot = std::move(next);
    snapshot_cv.notify_all();
}

SharedMergeTreePartsUpdateLeader::SnapshotPtr SharedMergeTreePartsUpdateLeader::getSnapshot(
    const zkutil::ZooKeeperPtr & zookeeper, int64_t required_view_zxid, UInt64 wait_ms)
{
    (void)zookeeper;
    std::unique_lock lock(mutex);
    if (!started.load() || !generation.valid())
        return nullptr;
    auto caught_up = [&]
    {
        return snapshot && snapshot->complete && snapshot->generation == generation
            && snapshot->replica_generation == storage.replica_generation.load()
            && snapshot->view_zxid >= required_view_zxid;
    };
    if (!caught_up() && wait_ms > 0)
    {
        lock.unlock();
        storage.parts_updater.trigger();
        lock.lock();
        snapshot_cv.wait_for(lock, std::chrono::milliseconds(wait_ms), [&]
        {
            return !started.load() || !generation.valid()
                || (snapshot && snapshot->complete && snapshot->generation == generation
                    && snapshot->replica_generation == storage.replica_generation.load()
                    && snapshot->view_zxid >= required_view_zxid);
        });
    }
    if (snapshot && snapshot->complete && snapshot->generation == generation
        && snapshot->replica_generation == storage.replica_generation.load())
        return snapshot;
    return nullptr;
}

void SharedMergeTreePartsUpdateLeader::collectCandidates(
    const zkutil::ZooKeeperPtr & zookeeper, const fs::path & root, const Strings & zones,
    std::map<String, std::vector<Candidate>, std::less<>> & by_zone,
    const std::map<String, int64_t> * active_generations) const
{
    by_zone.clear();
    for (const auto & zone : zones)
    {
        const fs::path zone_path = root / zone;
        Strings zone_names;
        auto code = zookeeper->tryGetChildren(zone_path, zone_names);
        if (code == Coordination::Error::ZNONODE)
            continue;
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, zone_path);
        std::erase_if(zone_names, [](const String & name) { return !name.starts_with(LEADER_NODE_PREFIX); });
        std::sort(zone_names.begin(), zone_names.end());
        std::set<String> seen_replicas;
        for (const auto & node_name : zone_names)
        {
            const fs::path leader_node_path = zone_path / node_name;
            String value;
            Coordination::Stat stat;
            if (!zookeeper->tryGet(leader_node_path, value, &stat))
                continue;
            Candidate candidate;
            candidate.availability_zone = zone;
            candidate.name = node_name;
            candidate.path = leader_node_path.string();
            candidate.generation = Generation::fromStat(stat);
            if (!parseNodeValue(value, candidate.replica, candidate.replica_generation, candidate.protocol_version))
                continue;
            if (active_generations)
            {
                auto active = active_generations->find(candidate.replica);
                if (active == active_generations->end() || active->second != candidate.replica_generation)
                    continue;
            }
            if (!seen_replicas.insert(candidate.replica).second)
                continue;   /// A duplicate of one replica is not a second leader.
            by_zone[zone].push_back(std::move(candidate));
        }
    }
}

std::vector<SharedMergeTreePartsUpdateLeader::Candidate> SharedMergeTreePartsUpdateLeader::selectLeaders(
    const Strings & zones, const std::map<String, std::vector<Candidate>, std::less<>> & by_zone) const
{
    const auto settings = storage.getSettings();
    /// 0 is 0: no leaders are selected when either maximum is 0.
    const size_t per_az = (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_leaders_per_az];
    const size_t total = (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_leaders_in_total];
    std::vector<Candidate> selected;
    for (size_t rank = 0; rank < per_az && selected.size() < total; ++rank)
    {
        for (const auto & zone : zones)
        {
            auto it = by_zone.find(zone);
            if (it == by_zone.end() || rank >= it->second.size())
                continue;
            selected.push_back(it->second[rank]);
            if (selected.size() >= total)
                break;
        }
    }
    return selected;
}

bool SharedMergeTreePartsUpdateLeader::leadersAllowed() const
{
    const auto settings = storage.getSettings();
    return (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_leaders_per_az] != 0
        && (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_leaders_in_total] != 0;
}

std::optional<SharedMergeTreePartsUpdateLeader::LeaderInfo> SharedMergeTreePartsUpdateLeader::findLeader(const zkutil::ZooKeeperPtr & zookeeper) const
{
    /// Before any read: with the limit 0 there is no leader and every replica reads Keeper itself.
    if (!leadersAllowed())
        return {};
    const fs::path root = fs::path(storage.zookeeper_path) / "parts_update_leaders";
    Strings zones;
    auto code = zookeeper->tryGetChildren(root, zones);
    if (code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, root);
    std::sort(zones.begin(), zones.end());

    /// Only a replica that is active with exactly the generation written into its election node may be a leader, and a
    /// node with another generation must never be treated as one (old session / reconnected replica). Filtering happens
    /// before duplicate-replica deduplication, so a new node of a restarted replica is not hidden behind a stale one.
    /// The cached set, kept by its watches: this runs in every update of every replica, and a fresh read asks Keeper about all
    /// the replicas. The caller checks the generation of the chosen leader in Keeper and reads Keeper itself if it is gone.
    auto replicas = storage.replica_set.get(zookeeper);
    std::map<String, int64_t> active_generations;
    for (const auto & replica : replicas->replicas)
        if (replica.active && replica.active_czxid != 0)
            active_generations[replica.name] = replica.active_czxid;

    std::map<String, std::vector<Candidate>, std::less<>> filtered_by_zone;
    collectCandidates(zookeeper, root, zones, filtered_by_zone, &active_generations);
    const auto selected = selectLeaders(zones, filtered_by_zone);
    if (selected.empty())
        return {};

    std::vector<LeaderInfo> leaders;
    leaders.reserve(selected.size());
    for (const auto & candidate : selected)
        leaders.push_back({candidate.replica, candidate.path, candidate.generation, candidate.replica_generation, candidate.availability_zone});
    std::vector<LeaderInfo> same_zone;
    for (const auto & leader : leaders)
        if (leader.availability_zone == availability_zone)
            same_zone.push_back(leader);
    auto & pool = same_zone.empty() ? leaders : same_zone;
    size_t best = 0;
    UInt64 best_hash = 0;
    for (size_t i = 0; i < pool.size(); ++i)
    {
        UInt64 hash = 0;
        for (char c : storage.replica_name + "/" + pool[i].replica)
            hash = hash * 1099511628211ULL ^ static_cast<unsigned char>(c);
        if (i == 0 || hash > best_hash)
        {
            best = i;
            best_hash = hash;
        }
    }
    return pool[best];
}

bool SharedMergeTreePartsUpdateLeader::verifyGeneration(const zkutil::ZooKeeperPtr & zookeeper, const String & path, const Generation & generation)
{
    Coordination::Stat stat;
    if (!generation.valid() || !zookeeper->exists(path, &stat))
        return false;
    return Generation::fromStat(stat) == generation;
}

bool SharedMergeTreePartsUpdateLeader::verifyActiveGeneration(
    const zkutil::ZooKeeperPtr & zookeeper, const String & replica_path, int64_t replica_generation)
{
    if (replica_generation == 0)
        return false;
    Coordination::Stat active_stat;
    const String active_path = fs::path(replica_path) / "is_active";
    return zookeeper->exists(active_path, &active_stat) && active_stat.czxid == replica_generation;
}

bool SharedMergeTreePartsUpdateLeader::verifySelfActive(const zkutil::ZooKeeperPtr & zookeeper) const
{
    String path;
    Generation gen;
    {
        std::lock_guard lock(mutex);
        path = node_path;
        gen = generation;
    }
    if (path.empty() || !gen.valid())
        return false;
    const int64_t replica_generation = storage.replica_generation.load();
    if (replica_generation == 0)
        return false;
    const String active_path = fs::path(storage.replica_path) / "is_active";
    /// One batch read: the election node and the `is_active` node together.
    auto responses = zookeeper->tryGet(Strings{path, active_path});
    if (responses.size() != 2 || responses[0].error != Coordination::Error::ZOK
        || responses[1].error != Coordination::Error::ZOK)
        return false;
    if (Generation::fromStat(responses[0].stat) != gen || responses[1].stat.czxid != replica_generation)
        return false;
    String replica;
    int64_t value_generation = 0;
    String protocol;
    if (!parseNodeValue(responses[0].data, replica, value_generation, protocol))
        return false;
    return replica == storage.replica_name && value_generation == replica_generation;
}

void SharedMergeTreePartsUpdateLeader::scheduleNext(UInt64 milliseconds)
{
    if (!started.load())
        return;
    task->scheduleAfter(milliseconds);
}

void SharedMergeTreePartsUpdateLeader::run()
{
    if (!started.load())
        return;
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreePartsUpdateLeader");
    const auto settings = storage.getSettings();
    try
    {
        const bool is_leader_now = update();
        bool became_leader = false;
        {
            std::lock_guard lock(mutex);
            became_leader = is_leader_now && !serving;
        }
        if (became_leader)
        {
            /// A new leader must finish one complete direct read (stage 1 only, no part loading) before it answers.
            try
            {
                storage.parts_updater.pullVirtualPartsDirect();
            }
            catch (...)
            {
                tryLogCurrentException(log, "Initial direct update of the new parts-update leader failed");
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Parts-update leader election failed");
        /// A transient error must not forget our own election node (it would stay as a zombie slot). Only a lost session
        /// drops the ephemeral node; then the local state is cleared.
        bool expired = false;
        try
        {
            auto zookeeper = storage.getZooKeeper();
            expired = zookeeper->expired();
        }
        catch (...)
        {
            expired = true;
        }
        if (expired)
            resetState(/*release_node=*/ false);
    }
    /// The recheck period plus a jitter in [0, random_add] seconds, both inclusive (MergeTreeSettings.cpp:1577-1581), in
    /// milliseconds; at least 200 ms, so that a period and a jitter of 0 are not a busy loop [inferred: the minimum of
    /// shared_merge_tree_replica_set_max_lifetime_seconds]. Saturating arithmetic: the settings are plain numbers, so the
    /// * 1000 and the + jitter may overflow.
    const UInt64 period_seconds = (*settings)[MergeTreeSetting::shared_merge_tree_leader_update_period_seconds];
    UInt64 delay_ms = period_seconds > std::numeric_limits<UInt64>::max() / 1000
        ? std::numeric_limits<UInt64>::max()
        : period_seconds * 1000;
    if (UInt64 random_add = (*settings)[MergeTreeSetting::shared_merge_tree_leader_update_period_random_add_seconds])
    {
        const UInt64 jitter_max_ms = random_add > std::numeric_limits<UInt64>::max() / 1000
            ? std::numeric_limits<UInt64>::max()
            : random_add * 1000;
        const UInt64 jitter_ms = std::uniform_int_distribution<UInt64>(0, jitter_max_ms)(thread_local_rng);
        delay_ms = jitter_ms > std::numeric_limits<UInt64>::max() - delay_ms
            ? std::numeric_limits<UInt64>::max()
            : delay_ms + jitter_ms;
    }
    scheduleNext(std::max<UInt64>(delay_ms, 200));
}

bool SharedMergeTreePartsUpdateLeader::update()
{
    auto zookeeper = storage.getZooKeeper();
    const auto settings = storage.getSettings();
    const size_t per_az = (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_leaders_per_az];
    const size_t total = (*settings)[MergeTreeSetting::shared_merge_tree_max_parts_update_leaders_in_total];
    /// 0 is 0: no leader. Only our own node from before the setting was changed is removed, nothing is written for an election.
    if (per_az == 0 || total == 0)
    {
        resetState(/*release_node=*/ true);
        return false;
    }

    const fs::path root = fs::path(storage.zookeeper_path) / "parts_update_leaders";
    const fs::path az_path = root / availability_zone;
    const auto barrier = storage.getWriteBarrier();
    fencedCreateIfNotExists(zookeeper, barrier, root, "");
    fencedCreateIfNotExists(zookeeper, barrier, az_path, "");

    /// Watches are set before the listing: a change during this round schedules the next one at once.
    auto watch = task->getWatchCallback();
    String old_node;
    Generation old_generation;
    {
        std::lock_guard lock(mutex);
        old_node = node_path;
        old_generation = generation;
    }
    if (!old_node.empty())
    {
        try
        {
            zookeeper->getWatch(old_node, nullptr, watch);
        }
        catch (const Coordination::Exception & e)
        {
            if (e.code != Coordination::Error::ZNONODE)
                throw;
        }
    }

    Strings zones;
    auto root_code = zookeeper->tryGetChildrenWatch(root, zones, nullptr, watch);
    if (root_code == Coordination::Error::ZNONODE)
    {
        resetState(/*release_node=*/ false);
        return false;
    }
    if (root_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(root_code, root);
    std::sort(zones.begin(), zones.end());
    zookeeper->getChildrenWatch(az_path, nullptr, watch);

    std::map<String, std::vector<Candidate>, std::less<>> by_zone;
    collectCandidates(zookeeper, root, zones, by_zone);
    auto selected = selectLeaders(zones, by_zone);

    auto find_selected = [&](const String & path) -> const Candidate *
    {
        for (const auto & candidate : selected)
            if (candidate.path == path)
                return &candidate;
        return nullptr;
    };

    if (old_generation.valid())
    {
        const Candidate * own = find_selected(old_node);
        if (!own)
        {
            /// The node is gone (or lost the quota): forget it and compete again below.
            bool exists = zookeeper->exists(old_node);
            if (exists)
                zookeeper->tryRemove(old_node);
            {
                std::lock_guard lock(mutex);
                node_path.clear();
                generation = {};
                serving = false;
                snapshot.reset();
            }
            snapshot_cv.notify_all();
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesLeaderFailedElection);
            return false;
        }
        if (own->replica_generation != storage.replica_generation.load())
        {
            /// The `is_active` generation changed: update the value. The election node version changes, which is a new
            /// leader generation; reset serving/snapshot so the next run does the initial direct read and followers drop
            /// replies of the old generation.
            Coordination::Stat stat;
            const auto code = tryFencedSet(
                zookeeper, barrier, old_node, makeNodeValue(storage.replica_name, storage.replica_generation.load()), -1, &stat);
            if (code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(code, old_node);
            {
                std::lock_guard lock(mutex);
                generation = Generation::fromStat(stat);
                serving = false;
                snapshot.reset();
            }
            snapshot_cv.notify_all();
        }
        else if (own->generation != old_generation)
        {
            /// Our node was updated behind our back (version changed): adopt the new node generation and serve only after
            /// a fresh direct read.
            {
                std::lock_guard lock(mutex);
                generation = own->generation;
                serving = false;
                snapshot.reset();
            }
            snapshot_cv.notify_all();
        }
        return true;
    }

    /// No own node in our state: adopt an existing node of this replica (for example after a transient error), or remove
    /// a stale node whose replica generation is older than the current `is_active`.
    if (!old_generation.valid())
    {
        for (const auto & [zone, candidates] : by_zone)
        {
            for (const auto & candidate : candidates)
            {
                if (candidate.replica != storage.replica_name)
                    continue;
                if (candidate.replica_generation == storage.replica_generation.load()
                    && find_selected(candidate.path))
                {
                    {
                        std::lock_guard lock(mutex);
                        node_path = candidate.path;
                        generation = candidate.generation;
                        serving = false;
                        snapshot.reset();
                    }
                    snapshot_cv.notify_all();
                    return true;
                }
                /// A stale own node (old replica generation) or a duplicate beyond the quota.
                zookeeper->tryRemove(candidate.path);
            }
        }
        /// Re-read after a stale own node was removed.
        collectCandidates(zookeeper, root, zones, by_zone);
        selected = selectLeaders(zones, by_zone);

        size_t az_leaders = 0;
        for (const auto & candidate : selected)
            if (candidate.availability_zone == availability_zone)
                ++az_leaders;
        if (az_leaders >= per_az || selected.size() >= total)
            return false;

        const String created = fencedCreate(
            zookeeper, barrier, az_path / LEADER_NODE_PREFIX, makeNodeValue(storage.replica_name, storage.replica_generation.load()),
            zkutil::CreateMode::EphemeralSequential);
        Coordination::Stat stat;
        if (!zookeeper->exists(created, &stat))
            throw Coordination::Exception::fromPath(Coordination::Error::ZNONODE, created);
        const Generation created_generation = Generation::fromStat(stat);

        /// Re-list the root: zones added concurrently must be part of the global quota check.
        Strings zones_after;
        auto after_code = zookeeper->tryGetChildren(root, zones_after);
        if (after_code == Coordination::Error::ZOK)
        {
            std::sort(zones_after.begin(), zones_after.end());
            zones = std::move(zones_after);
        }
        collectCandidates(zookeeper, root, zones, by_zone);
        selected = selectLeaders(zones, by_zone);
        const Candidate * own = find_selected(created);
        if (!own)
        {
            zookeeper->tryRemove(created);
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesLeaderFailedElection);
            return false;
        }
        {
            std::lock_guard lock(mutex);
            node_path = created;
            generation = created_generation;
            serving = false;
            snapshot.reset();
        }
        snapshot_cv.notify_all();
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeVirtualPartsUpdatesLeaderSuccessfulElection);
        LOG_INFO(log, "This replica is a parts-update leader of zone {} (generation czxid {} version {})",
            availability_zone, created_generation.czxid, created_generation.version);
        return true;
    }
    return false;
}

}
