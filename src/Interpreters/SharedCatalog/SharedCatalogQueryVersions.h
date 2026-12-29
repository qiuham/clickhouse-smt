#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <base/defines.h>
#include <base/types.h>

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <vector>


/** The setting `shared_catalog_wait_for_replicas` (G23 design 3.13): before a query is sent to other servers of the catalog, they must have its
  * tables as this server has seen them.
  *
  *   what the query needs   its tables and the version of the last change of any of them (SharedCatalogQueryDependencies.h)
  *   what a server has      its version, and the objects that are not as in this version: broken, or not there yet
  *
  * Both parts of the second are written by one multi (CatalogReplica::writeProgress), and are read here by one multi together with `active`. So
  * an answer is about one registration of the server, at one moment. Nothing is kept from one answer to the next: a server that was restarted
  * begins from version 0, and whatever was known about it is wrong then. One small read per query is what the parallel replicas do without
  * the setting as well, to find out who is active.
  */
namespace DB
{

class Cluster;

/// What a query needs from the catalog.
struct CatalogWaitRequirement
{
    Int32 version = 0;
    /// These objects must be there and be right. A table whose UUID is not known is only in the version.
    std::set<UUID> uuids;

    void merge(const CatalogWaitRequirement & other);
};

/// nullopt: no limit.
using CatalogWaitTime = std::optional<std::chrono::steady_clock::time_point>;

struct CatalogWaitDeadline
{
    /// Of the whole query.
    CatalogWaitTime deadline;
    /// The servers are asked at least once also if the time was spent on another cluster of the query: until then nothing is known about them.
    CatalogWaitTime first_answer;
};

/// Of one query; the copies of its context share it. It is there only if the setting is on.
class SharedCatalogQueryWaitState
{
public:
    /// More tables of the query: the subqueries are analyzed one after another, and some of them are executed before the rest is known.
    void require(const CatalogWaitRequirement & more);
    /// nullopt: the query has no tables of the catalog so far.
    std::optional<CatalogWaitRequirement> getRequired() const;

    /// The very instance that getClusterWithReplicasAsShards() has made for `clusterAllReplicas` over something of the catalog.
    void addClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster);
    bool isClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster) const;

    /// The time of the query begins with the first call. 0: no limit.
    CatalogWaitDeadline beginWait(UInt64 timeout_ms);

private:
    mutable std::mutex mutex;
    std::optional<CatalogWaitRequirement> required TSA_GUARDED_BY(mutex);
    std::vector<std::weak_ptr<const Cluster>> cluster_all_replicas_clusters TSA_GUARDED_BY(mutex);
    std::optional<CatalogWaitTime> deadline TSA_GUARDED_BY(mutex);
};

/// A server at one moment.
struct CatalogReplicaState
{
    bool is_active = false;
    Int32 version = 0;
    /// Of the objects that were asked for.
    std::set<UUID> failed;
    std::set<UUID> pending;
};

enum class CatalogReplicaReadiness : UInt8
{
    Ready,
    Behind,     /// It has not applied the version yet, or an object is not there yet.
    Failed,     /// It has applied the version, but could not make an object.
    Inactive,   /// Stopped, forgotten, or without a session with Keeper. What it has written is not about the present.
};
CatalogReplicaReadiness getCatalogReplicaReadiness(const CatalogReplicaState & state, const CatalogWaitRequirement & required);

enum class CatalogWaitMode : UInt8
{
    /// The query can do without the servers that are not ready: waits only for the ones that are Behind.
    UseReady,
    /// Every active server is needed: does not wait any longer if one is Failed.
    NeedActive,
    /// The same, and the inactive ones are needed as well.
    NeedAll,
};

struct CatalogWaitResult
{
    std::set<String> ready;
    /// Also the ones nothing is known about, because Keeper has not answered.
    std::set<String> behind;
    std::set<String> inactive;
    std::map<String, UUID> failed;

    void merge(const CatalogWaitResult & other);
};

struct CatalogReplicaStates
{
    enum class Status : UInt8
    {
        Complete,
        TimedOut,   /// No answer in time.
        Lost,       /// The session or the connection is lost: another attempt may be successful.
    };

    Status status = Status::TimedOut;
    /// Of all servers that were asked for, only if Complete.
    std::map<String, CatalogReplicaState> replicas;
};

using ReadCatalogReplicaStates = std::function<CatalogReplicaStates(const Strings & names, const CatalogWaitTime & until)>;

/// Asks again and again until nobody has to be waited for (`mode`), or until the deadline. `check_interrupted` throws if the query must stop, it is
/// called at least every 50 ms. The exceptions of `read` are thrown further.
CatalogWaitResult waitForCatalogReplicas(
    const Strings & names, const CatalogWaitRequirement & required, const CatalogWaitDeadline & deadline, CatalogWaitMode mode,
    const ReadCatalogReplicaStates & read, const std::function<void()> & check_interrupted);

/// Every server by one MULTI_READ, not more than a part of them in each. Throws if Keeper has refused the request: it would do that again.
CatalogReplicaStates readCatalogReplicaStates(
    const CatalogSession & session, const Strings & names, const std::set<UUID> & uuids, const CatalogWaitTime & until,
    const std::function<void()> & check_interrupted);

/// The query is killed, or `max_execution_time` is over: throws also with `timeout_overflow_mode = 'break'`, because there is no result yet.
void throwIfCatalogWaitIsInterrupted(const ContextPtr & context);

}

#endif
