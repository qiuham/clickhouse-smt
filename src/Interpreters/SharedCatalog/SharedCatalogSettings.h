#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogHistory.h>
#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <Core/Types.h>

#include <map>


namespace Poco::Util
{
class AbstractConfiguration;
}

namespace DB
{

class Macros;

/// `<shared_database_catalog>` in the configuration of the server; the catalog is enabled if the section exists (G23 design 6.7).
struct SharedCatalogSettings
{
    static constexpr auto CONFIG_SECTION = "shared_database_catalog";

    static bool isEnabled(const Poco::Util::AbstractConfiguration & config);
    /// Throws INVALID_CONFIG_PARAMETER.
    static SharedCatalogSettings load(const Poco::Util::AbstractConfiguration & config, const Macros & macros);
    /// Only what the tools need: does not need the macros of a server.
    static String loadZooKeeperPath(const Poco::Util::AbstractConfiguration & config);
    static CatalogReadLimits loadReadLimits(const Poco::Util::AbstractConfiguration & config);
    static UInt64 loadIntentionTimeout(const Poco::Util::AbstractConfiguration & config);

    /// For the logs: the values without secrets.
    std::map<String, String> getPrintable() const;

    /// The argument `replica_name` of a table engine that was given explicitly. For the functional tests, which create a table with the same
    /// arguments many times: as `_functional_tests_helper_database_replicated_replace_args_macros` does for Replicated databases.
    String getReplicaNameArgument(const String & explicit_replica_name) const;

    /// With the default Keeper: the catalog and the tables are changed by the same multis.
    String zookeeper_path;
    String cluster_name;
    /// Macros are expanded.
    String replica_name;
    String replica_group;
    String cluster_username;
    String cluster_password;
    String cluster_secret;
    size_t state_application_threads = 16;
    size_t drop_local_threads = 16;
    size_t drop_zookeeper_threads = 16;
    CatalogHistoryLimits history_limits;
    UInt64 intention_timeout_seconds = 3600;
    CatalogReadLimits read_limits;
    /// A cluster in the configuration with the name of the cluster of the catalog hides it. It is an error unless this is set.
    bool allow_static_cluster_with_same_name = false;
    bool replace_replica_name_arguments = false;
};

}
