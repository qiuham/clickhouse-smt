#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Common/Logger_fwd.h>
#include <base/defines.h>

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <vector>


namespace DB
{

class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;
struct ReplicasInfo;

/// The replicas that make the cluster: of one group, or of all of them. Ordered by name.
std::vector<std::pair<String, CatalogReplicaInfo>> selectCatalogClusterReplicas(
    const std::map<String, CatalogReplicaInfo> & replicas, const String & replica_group, bool all_groups);

/// The servers of the catalog as a cluster with one shard (G23 design 6.4). The cluster is read again when a server is registered or
/// removed, and when the address of one is changed.
class SharedCatalogCluster
{
public:
    SharedCatalogCluster(ContextPtr global_context_, SharedCatalogConnectionPtr connection_);

    /// nullptr if it cannot be read and never was.
    ClusterPtr tryGet(bool all_groups) const;
    /// Aligned with the replicas of the cluster. Empty if it is not known.
    ReplicasInfo tryGetReplicasInfo(const ClusterPtr & cluster) const;

private:
    struct Clusters
    {
        ClusterPtr own_group;
        ClusterPtr all_groups;
        /// Set by the watches of Keeper, which may outlive this object.
        std::shared_ptr<std::atomic<bool>> is_outdated;
    };

    Clusters read() const;
    ClusterPtr makeCluster(const std::map<String, CatalogReplicaInfo> & replicas, bool all_groups) const;

    const ContextPtr global_context;
    const SharedCatalogConnectionPtr connection;
    const LoggerPtr log;

    mutable std::mutex mutex;
    mutable Clusters clusters TSA_GUARDED_BY(mutex);
};

}
