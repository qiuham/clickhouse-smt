#include <Interpreters/SharedCatalogCluster.h>

#include <Databases/DatabaseReplicated.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/SharedCatalogDDL.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#include <Common/Exception.h>
#include <Common/escapeForFileName.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

std::vector<std::pair<String, CatalogReplicaInfo>> selectCatalogClusterReplicas(
    const std::map<String, CatalogReplicaInfo> & replicas, const String & replica_group, bool all_groups)
{
    std::vector<std::pair<String, CatalogReplicaInfo>> result;
    for (const auto & [name, info] : replicas)
        if (all_groups || info.replica_group == replica_group)
            result.emplace_back(name, info);
    return result;
}

SharedCatalogCluster::SharedCatalogCluster(ContextPtr global_context_, SharedCatalogConnectionPtr connection_)
    : global_context(std::move(global_context_)), connection(std::move(connection_)), log(getLogger("SharedCatalogCluster"))
{
}

ClusterPtr SharedCatalogCluster::makeCluster(const std::map<String, CatalogReplicaInfo> & replicas, bool all_groups) const
{
    const auto & settings = connection->settings;
    std::vector<std::vector<DatabaseReplicaInfo>> shards(1);
    for (const auto & [name, info] : selectCatalogClusterReplicas(replicas, settings.replica_group, all_groups))
        shards.front().push_back({
            .hostname = unescapeForFileName(Cluster::Address::toString(info.host, info.port)), .shard_name = SHARED_CATALOG_SHARD_NAME, .replica_name = name,
            .is_local = std::nullopt});
    if (shards.front().empty())
        return nullptr;

    const String cluster_name = (all_groups ? SharedDatabaseCatalog::ALL_GROUPS_CLUSTER_PREFIX : String()) + settings.cluster_name;
    const ClusterConnectionParameters params{
        settings.cluster_username,
        settings.cluster_password,
        global_context->getTCPPort(),
        /* treat_local_as_remote= */ false,
        /* treat_local_port_as_remote= */ false,
        /* secure= */ false,
        /* bind_host= */ "",
        Priority{1},
        cluster_name,
        settings.cluster_secret};
    return std::make_shared<Cluster>(global_context->getSettingsRef(), shards, params, /*internal_replication=*/ true);
}

SharedCatalogCluster::Clusters SharedCatalogCluster::read() const
{
    const auto zookeeper = connection->session->get();
    const auto & paths = connection->session->getPaths();
    Clusters result;
    result.is_outdated = std::make_shared<std::atomic<bool>>(false);
    const auto watch = std::make_shared<Coordination::WatchCallback>(
        [is_outdated = result.is_outdated](const Coordination::WatchResponse &) { is_outdated->store(true); });

    std::map<String, CatalogReplicaInfo> replicas;
    for (const auto & name : zookeeper->getChildrenWatch(paths.replicas(), /*stat=*/ nullptr, watch))
    {
        String data;
        if (!zookeeper->tryGetWatch(paths.replicaInfo(name), data, /*stat=*/ nullptr, watch))
            continue;   /// Removed meanwhile; the watch of the list says so.
        if (auto info = CatalogReplicaInfo::tryParse(data))
            replicas.emplace(name, std::move(*info));
        else
            LOG_WARNING(log, "The address of replica {} of the Shared Catalog is malformed, the replica is not in the cluster", name);
    }
    result.own_group = makeCluster(replicas, /*all_groups=*/ false);
    result.all_groups = makeCluster(replicas, /*all_groups=*/ true);
    return result;
}

ClusterPtr SharedCatalogCluster::tryGet(bool all_groups) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogCluster::tryGet");
    std::lock_guard lock(mutex);
    if (!clusters.is_outdated || clusters.is_outdated->load())
    {
        try
        {
            clusters = read();
        }
        catch (...)
        {
            /// The servers that were known are better than nothing.
            tryLogCurrentException(log, "Cannot read the replicas of the Shared Catalog", LogsLevel::information);
        }
    }
    return all_groups ? clusters.all_groups : clusters.own_group;
}

ReplicasInfo SharedCatalogCluster::tryGetReplicasInfo(const ClusterPtr & cluster) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogCluster::tryGetReplicasInfo");
    const auto & paths = connection->session->getPaths();
    Strings nodes{paths.uuids()};
    for (const auto & shard : cluster->getShardsAddresses())
    {
        for (const auto & replica : shard)
        {
            nodes.push_back(paths.replicaActive(replica.database_replica_name));
            nodes.push_back(paths.replica(replica.database_replica_name));
        }
    }

    try
    {
        auto responses = connection->session->get()->tryGet(nodes);
        if (responses[0].error != Coordination::Error::ZOK)
            throw Coordination::Exception(responses[0].error);
        const Int32 version = responses[0].stat.version;

        ReplicasInfo result;
        result.replicas_belong_to_shared_catalog = true;
        for (size_t i = 1; i < nodes.size(); i += 2)
        {
            ReplicaInfo info;
            info.is_active = responses[i].error == Coordination::Error::ZOK;
            Int32 replica_version = 0;
            if (responses[i + 1].error == Coordination::Error::ZOK && tryParse(replica_version, responses[i + 1].data))
            {
                info.replication_lag = static_cast<UInt32>(std::max(0, version - replica_version));
                info.catalog_version = replica_version;
            }
            result.replicas.push_back(info);
        }
        return result;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot read the state of the replicas of the Shared Catalog", LogsLevel::information);
        return {};
    }
}

}
