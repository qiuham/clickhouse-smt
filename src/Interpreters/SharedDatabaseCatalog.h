#pragma once

#include <Core/Types.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/QueryFlags.h>
#include <Interpreters/SharedCatalogDDL.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Common/Logger_fwd.h>
#include <Common/ThreadPool.h>
#include <base/defines.h>

#include <Poco/Event.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>


namespace Poco::Util
{
class AbstractConfiguration;
}

namespace DB
{

struct BlockIO;
class ASTCreateQuery;
class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;
struct ReplicasInfo;
struct StorageID;
class IRestoreCoordination;
class TemporaryLockForUUIDDirectory;
class CatalogStateFetcher;
class SharedCatalogApplier;
class SharedCatalogCluster;

/** Shared Catalog: the databases and tables of `Shared` databases are kept in Keeper, and every server of the catalog has all of them
  * (ClickHouse Cloud, docs web/05, web/06; our design is G23). The interface is the one used by the `CLICKHOUSE_CLOUD` blocks.
  *
  * A query changes only the state in Keeper. SharedCatalogApplier brings every server, also this one, to the new state.
  *
  * It exists if `<shared_database_catalog>` is in the configuration; otherwise initialized() is false, and nothing belongs to the catalog.
  */
class SharedDatabaseCatalog
{
public:
    /// A database that the catalog creates internally to drop tables from it.
    /// Empty: no database has this name, the catalog does not need it.
    static inline const String INTERNAL_DATABASE_TO_DROP;
    /// The prefix of the cluster of all replica groups, e.g. `all_groups.default` (see ClusterProxy/executeQuery.cpp).
    static inline const String ALL_GROUPS_CLUSTER_PREFIX = "all_groups.";

    ~SharedDatabaseCatalog();

    static bool isEnabled(const Poco::Util::AbstractConfiguration & config);

    /// The start of the server (G23 design 4.8):
    ///   1. the system databases, loadMarkedAsDroppedTables                                  Server::main
    ///   2. the names and UUIDs in `metadata/*.sql`, without loading                         initialize
    ///   3. checks Keeper, creates the root, registers the replica, reads the state          initialize
    ///   4. stops if the databases of this server contradict the catalog                     initialize
    ///   5. decides where the default database is, creates it in the catalog if nowhere      initialize
    ///   6. loads the databases of this server                                               loadMetadata
    ///   7. applies and publishes the state of the catalog, as at any other time             loadTables
    ///      then DatabaseCatalog::assertDatabaseExists(default)                              Server::main
    ///   8. writes the version of this server                                                loadTables
    ///      then opens the ports                                                             Server::main
    /// loadMetadata needs no changes: it creates the default database only if it is given a name, and initialize() returns the name only if
    /// the default database is one of this server; otherwise it returns an empty one.
    static String initialize(const ContextMutablePtr & global_context, const String & default_database_name);
    void loadTables();
    /// Stops all threads. The tables stay as they are: they are shut down with their databases.
    static void shutdown();
    /// After the databases are shut down: releases the tables. The catalog is not initialized any more.
    static void destroy();

    static bool initialized() { return is_initialized.load(std::memory_order_acquire); }
    /// Whether the databases with this engine belong to the catalog. PostgreSQL, MySQL and DataLakeCatalog are not there yet (S6).
    static bool isDatabaseEngineSupported(const String & engine_name);
    /// False only for the servers that follow a query of another one.
    static bool isInitialQuery(const ContextPtr & context);
    /// Whether the query changes the catalog. The database is found by the query; for RENAME of a table, any of its databases.
    static bool shouldReplicateQuery(const ContextPtr & context, const ASTPtr & query);
    /// The same if it is known that the database belongs to the catalog.
    static bool shouldReplicateQueryOfManagedDatabase(const ContextPtr & context, const ASTPtr & query);
    /// Throws NOT_IMPLEMENTED for everything that the catalog cannot do yet, or will never do. tryExecuteDDLQuery begins with it.
    static void checkQueryIsImplemented(const ASTPtr & query, QueryFlags flags);
    /// Whether CREATE DATABASE must be executed by the catalog.
    static bool shouldCreateDatabase(const ContextPtr & context, const ASTCreateQuery & query);

    static SharedDatabaseCatalog & instance();

    /// The caller must not hold any DDL guard: the query waits until this server has applied it.
    BlockIO tryExecuteDDLQuery(const ASTPtr & query, ContextPtr context, QueryFlags flags = {});
    void undropTable(const UUID & database_uuid, const String & table_name);
    UInt64 alterDatabase(const UUID & database_uuid, const ASTPtr & create_query);

    /// Called for every table of a query of the catalog when its UUID is locked, and before anything of the table is created: verifies the
    /// engine, writes the INTENTION, and takes the lock.
    void beginObject(const ContextPtr & context, const ASTPtr & create_query, TemporaryLockForUUIDDirectory && uuid_lock);
    /// A table that the current query is creating; nullptr if there is no such table.
    StoragePtr tryGetStorageFromIntentions(const StorageID & table_id, ContextPtr context) const;

    const String & getClusterName() const;
    /// nullptr if it is not a cluster of the catalog, or if it cannot be read.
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
    explicit SharedDatabaseCatalog(const ContextMutablePtr & global_context_);

    /// Returns the name for loadMetadata, see initialize().
    String start(const String & default_database_name);
    void stop();

    void checkCanExecuteDDLQueries(const ContextPtr & context) const;
    /// Waits until this server shows everything that is committed now.
    void catchUp(const ContextPtr & context) const;

    BlockIO createDatabase(const ASTCreateQuery & query, const ContextPtr & context);
    /// Returns the UUID and the version of the commit, nullopt if there is a database with this name in the catalog.
    std::optional<std::pair<UUID, Int32>> commitDatabase(const ASTCreateQuery & query, CatalogPlan plan) const;

    BlockIO createTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    /// Returns the version of the commit, nullopt if the name is taken.
    std::optional<Int32> commitCreation(const CatalogPendingSet & pending, const ASTPtr & query, const ContextPtr & context) const;
    void setCommitted(const std::vector<UUID> & uuids, Int32 version);
    /// The creation has failed for sure. If this cannot be written into the catalog now, it is done later.
    void giveUp(const CatalogPendingSetPtr & pending) noexcept;
    void commitFailure(const CatalogPendingSet & pending) const;
    void closeLocally(const CatalogPendingSet & pending);

    /// A plan with what is common for all of them. `query` may be nullptr.
    CatalogPlan makePlan(const ASTPtr & query, const ContextPtr & context) const;

    /// Restores the lost session, finishes the creations with an unknown outcome, trims the history.
    void runMaintenance();
    void recoverSession();
    void resolveUnknownCreations();
    /// Returns false if it is still not known.
    bool tryResolveUnknownCreation(const CatalogPendingSet & pending);

    static std::unique_ptr<SharedDatabaseCatalog> catalog;
    static std::atomic<bool> is_initialized;

    ContextMutablePtr global_context;
    const LoggerPtr log;

    /// Everything below is made by start() and goes away in destroy(), in the reverse order.
    std::shared_ptr<SharedCatalogConnection> connection;
    CatalogCreations creations;
    std::unique_ptr<CatalogStateFetcher> fetcher;
    std::unique_ptr<SharedCatalogApplier> applier;
    std::unique_ptr<SharedCatalogCluster> cluster;

    std::mutex unknown_creations_mutex;
    std::vector<CatalogPendingSetPtr> unknown_creations TSA_GUARDED_BY(unknown_creations_mutex);

    Poco::Event stop_event{/*autoReset=*/ false};
    std::atomic<bool> is_stopping = false;
    std::unique_ptr<ThreadFromGlobalPool> maintenance_thread;
};

}
