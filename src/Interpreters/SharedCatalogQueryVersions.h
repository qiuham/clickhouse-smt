#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalogKeeper.h>

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace DB
{

class Cluster;

/// Per-query shared state for the query-side Catalog version wait (G23 design 3.13, U8). Created in Context before the
/// query tree is built when the setting is on, copied by shared_ptr to child contexts/other plans, filled once after
/// analysis. A query-local cache of wait results shares one deadline and avoids waiting twice for the same target set.
struct SharedCatalogQueryWaitState
{
    mutable std::mutex mutex;
    bool collected = false;
    std::optional<Int32> required_version;
    /// The exact Cluster instances created by getClusterWithReplicasAsShards() for clusterAllReplicas over a Catalog table.
    std::vector<std::weak_ptr<const Cluster>> cluster_all_replicas_clusters;
    bool deadline_initialized = false;
    bool has_deadline = false;
    std::chrono::steady_clock::time_point deadline;
    struct WaitResult
    {
        std::vector<String> behind;
        std::map<String, bool> active;
        UInt64 generation = 0;
        int64_t session_id = 0;
    };
    /// target key -> replicas that were still behind when the target was waited for, bound to the cache generation/session.
    std::map<String, WaitResult> wait_results;

    void setCollected(std::optional<Int32> required_version_, std::vector<std::weak_ptr<const Cluster>> clusters_ = {});
    void setRequiredVersion(Int32 version);
    std::optional<Int32> getRequiredVersion() const;
    bool isCollected() const { std::lock_guard lock(mutex); return collected; }
    void addClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster);
    bool isClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster) const;

    /// Returns false if this query already waited for this target; `cached_behind` is then the cached result.
    bool beginWaitForTarget(const String & target_key, UInt64 timeout_ms, bool & has_deadline_, std::chrono::steady_clock::time_point & deadline_,
        std::vector<String> & cached_behind, UInt64 generation, int64_t session_id, std::map<String, bool> * active_out = nullptr);
    void finishWaitForTarget(const String & target_key, const std::vector<String> & behind, UInt64 generation, int64_t session_id,
        const std::map<String, bool> & active);
};

using SharedCatalogQueryWaitStatePtr = std::shared_ptr<SharedCatalogQueryWaitState>;

/// Cached replica versions for the whole Shared Catalog connection. The cache is trusted only while the one-shot Keeper
/// watches on `<replicas>` children and every `<replica>/active` node are armed; a watch, session change or reconnect
/// increments the generation, clears the cache and requires re-arming before any hit/store.
class CatalogReplicaVersionCache : public std::enable_shared_from_this<CatalogReplicaVersionCache>
{
public:
    struct Snapshot
    {
        UInt64 generation = 0;
        bool armed = false;
        int64_t session_id = 0;
    };

    void setPaths(String root_, String replicas_root_);
    /// Arms (or re-arms) exists watches on active nodes and a children watch on replicas, under the query deadline.
    /// Returns false if the watches could not be fully armed in time; the caller then must not trust the cache.
    bool arm(const zkutil::ZooKeeperPtr & zookeeper, const Strings & replica_names, const ContextPtr & context,
        bool has_deadline, std::chrono::steady_clock::time_point deadline);

    Snapshot snapshot(const zkutil::ZooKeeperPtr & zookeeper) const;
    bool lookup(const Snapshot & snapshot, const String & replica, Int32 required) const;
    void store(const Snapshot & snapshot, const std::map<String, Int32> & versions);
    void invalidate();

private:
    void invalidateIfSession(int64_t session_id);

    mutable std::mutex mutex;
    String root;
    String replicas_root;
    bool armed TSA_GUARDED_BY(mutex) = false;
    std::set<String> armed_replicas TSA_GUARDED_BY(mutex);
    int64_t session_id TSA_GUARDED_BY(mutex) = 0;
    UInt64 generation TSA_GUARDED_BY(mutex) = 1;
    std::map<String, Int32> versions TSA_GUARDED_BY(mutex);
};

/// Pure cache helper kept for unit tests and for the actual wait loop: a version never decreases while the cache entry is
/// valid; `wait` only calls `read` for replicas not known to have reached the version and at most until timeout.
class CatalogReplicaVersions
{
public:
    using Read = std::function<std::map<String, Int32>(const Strings & replicas)>;

    Strings findBehind(Int32 required_version, const Strings & replicas) const;
    void update(const std::map<String, Int32> & current);
    Strings wait(Int32 required_version, const Strings & replicas, UInt64 timeout_ms, const Read & read,
        const std::function<void()> & check_cancelled = {});

private:
    mutable std::mutex mutex;
    std::map<String, Int32> versions TSA_GUARDED_BY(mutex);
};

/// Checks the query cancellation/time limit once. Throws as the query would; in `timeout_overflow_mode = break` where
/// checkTimeLimit returns false, throws TIMEOUT_EXCEEDED.
void checkCatalogWaitInterrupted(const ContextPtr & context);

/// One limited async Keeper batch read of `<replicas>/<name>` version nodes, plus the corresponding active nodes, using
/// asyncTryMultiNoThrow and wait_for(min(50ms, remaining deadline)). Returns false in `complete` when the deadline passed
/// before the response arrived; `read_ok` is false on a Keeper error. Never blocks past the deadline.
struct CatalogReplicaRead
{
    bool complete = false;
    bool read_ok = false;
    std::map<String, Int32> versions;
    std::map<String, bool> active;
};

CatalogReplicaRead readCatalogReplicaVersionsLimited(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const Strings & replica_names,
    const ContextPtr & context, bool has_deadline, std::chrono::steady_clock::time_point deadline);

/// Reads versions (cache or limited Keeper batch read), waits at most the query deadline (or indefinitely when
/// timeout_ms == 0, checking cancellation every 50ms) until all replicas reach `required_version`. Returns the replicas
/// still behind. Stores the result in the query-local state so the same target is waited for once per query.
std::vector<String> waitForCatalogReplicas(
    SharedCatalogQueryWaitState & state, CatalogReplicaVersionCache & cache, const std::shared_ptr<const CatalogSession> & session,
    const CatalogPaths & paths, const Strings & replica_names, Int32 required_version, UInt64 timeout_ms,
    const ContextPtr & context, const std::map<String, Int32> * initial_versions = nullptr,
    std::map<String, bool> * active_out = nullptr, bool skip_inactive = false);

/// Arms watches on demand and reads versions in one batch; used by the two execution points. Returns replicas behind.
/// Re-arming is done under the same deadline and uses async watch calls; if not armed, no cache hit is trusted.
std::vector<String> waitForCatalogReplicasOnCluster(
    const std::shared_ptr<SharedCatalogQueryWaitState> & state, CatalogReplicaVersionCache & cache,
    const std::shared_ptr<const CatalogSession> & session, const CatalogPaths & paths, const Strings & replica_names,
    Int32 required_version, UInt64 timeout_ms, const ContextPtr & context,
    const std::map<String, Int32> * initial_versions = nullptr, std::map<String, bool> * active_out = nullptr,
    bool skip_inactive = false);

String makeCatalogWaitTargetKey(const Strings & replica_names, Int32 required_version);

}

#endif
