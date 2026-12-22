#pragma once

#include <Core/Types.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <memory>
#include <utility>


namespace DB
{

struct BlockIO;
class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;
struct ReplicasInfo;
struct StorageID;
class IRestoreCoordination;

/// Shared Catalog: the catalog of `Shared` databases kept in Keeper (ClickHouse Cloud, docs web/05, web/06).
/// The interface is the one used by the `CLICKHOUSE_CLOUD` blocks; this build has no Shared Catalog:
/// initialized() is false, the predicates answer "not managed by the catalog", and instance() throws.
class SharedDatabaseCatalog
{
public:
    /// A database that the catalog creates internally to drop tables from it.
    /// Empty: no database has this name in this build.
    static inline const String INTERNAL_DATABASE_TO_DROP;
    /// The prefix of the cluster of all replica groups, e.g. `all_groups.default` (see ClusterProxy/executeQuery.cpp).
    static inline const String ALL_GROUPS_CLUSTER_PREFIX = "all_groups.";

    static bool initialized();
    static bool isDatabaseEngineSupported(const String & engine_name);
    static bool isInitialQuery(const ContextPtr & context);
    static bool shouldReplicateQuery(const ContextPtr & context, const ASTPtr & query);

    static SharedDatabaseCatalog & instance();

    BlockIO tryExecuteDDLQuery(const ASTPtr & query, ContextPtr context);
    void undropTable(const UUID & database_uuid, const String & table_name);
    UInt64 alterDatabase(const UUID & database_uuid, const ASTPtr & create_query);
    StoragePtr tryGetStorageFromIntentions(const StorageID & table_id, ContextPtr context) const;

    const String & getClusterName() const;
    ClusterPtr getCluster(const String & cluster_name) const;
    ReplicasInfo tryGetReplicasInfo(const ClusterPtr & cluster) const;
    std::pair<ClusterPtr, ReplicasInfo> getClusterWithReplicasInfo(const String & cluster_name) const;

    bool isTableInLocalDropOrDetachQueue(const UUID & table_uuid) const;

    bool shouldRestoreDatabase(const ASTPtr & create_database_query) const;
    void createDatabaseRestoredFromBackup(
        const String & database_name,
        const ASTPtr & create_database_query,
        ContextMutablePtr context,
        std::shared_ptr<IRestoreCoordination> restore_coordination,
        UInt64 timeout_ms);

private:
    SharedDatabaseCatalog() = default;
};

}
