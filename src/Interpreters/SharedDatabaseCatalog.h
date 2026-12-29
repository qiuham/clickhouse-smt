#pragma once

#include <Core/Types.h>
#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/QueryFlags.h>
#include <Interpreters/SharedCatalog/SharedCatalogDDL.h>
#include <Interpreters/SharedCatalog/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Common/Logger_fwd.h>
#include <Common/ThreadPool.h>
#include <base/defines.h>

#include <Poco/Event.h>

#include <atomic>
#include <functional>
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
class IDatabase;
using DatabasePtr = std::shared_ptr<IDatabase>;
class ASTCreateQuery;
class ASTRenameQuery;
class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;
struct ReplicasInfo;
struct StorageID;
class IRestoreCoordination;
class TemporaryLockForUUIDDirectory;
class CatalogStateFetcher;
class SharedCatalogApplier;
class SharedCatalogCleaner;
class SharedCatalogCluster;
struct CatalogWaitResult;
enum class CatalogWaitMode : UInt8;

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
    /// Whether new databases with this engine belong to the catalog. An existing one may be there since before the catalog was enabled: whose it
    /// is, is said only by DatabaseCatalog::isPublishedDatabase.
    static bool isDatabaseEngineSupported(const String & engine_name);
    /// Whether the tables of the database are in the catalog as well: only of a Shared one. MySQL and the others work with their tables as they do
    /// without the catalog.
    static bool hasTablesOf(const DatabasePtr & database);
    /// False only for the servers that follow a query of another one.
    static bool isInitialQuery(const ContextPtr & context);
    /// Whether the query changes the catalog. The database is found by the query; for RENAME of a table, any of its databases.
    static bool shouldReplicateQuery(const ContextPtr & context, const ASTPtr & query);
    /// The same if it is known that the database belongs to the catalog.
    static bool shouldReplicateQueryOfManagedDatabase(const ContextPtr & context, const ASTPtr & query);
    /// Throws NOT_IMPLEMENTED for everything that the catalog cannot do yet, or will never do. tryExecuteDDLQuery begins with it.
    static void checkQueryIsImplemented(const ASTPtr & query);
    /// Removes ON CLUSTER from a query that the catalog has to execute; returns false if the query has nothing to do with it. Throws if the
    /// query is only partly about the catalog, or names another cluster.
    static bool tryRemoveOnCluster(const ASTPtr & query, const ContextPtr & context);
    /// Of a query about a table of the catalog that has ON CLUSTER: whether every server has to do it by itself. `can_wait`: if the table is not
    /// here, wait for everything that is committed.
    bool isExecutedByEveryServer(const ContextPtr & context, const ASTPtr & query, bool can_wait) const;
    /// Whether CREATE DATABASE must be executed by the catalog.
    static bool shouldCreateDatabase(const ContextPtr & context, const ASTCreateQuery & query);

    static SharedDatabaseCatalog & instance();

    /// The caller must not hold any DDL guard: the query waits until this server has applied it.
    BlockIO tryExecuteDDLQuery(const ASTPtr & query, ContextPtr context, QueryFlags flags = {});
    /// CREATE OR REPLACE and REPLACE, which are several changes of the catalog (SharedDatabaseCatalogReplace.cpp). `query` has a UUID.
    BlockIO createOrReplaceTable(const ASTPtr & query, ContextPtr context, QueryFlags flags);
    /// Nil `table_uuid`: the table with the name that was dropped last. The caller must not hold any DDL guard either.
    BlockIO undropTable(const UUID & database_uuid, const String & table_name, const UUID & table_uuid, ContextPtr context);
    /// SYSTEM SYNC DATABASE REPLICA: waits until this server shows everything that is committed now. Returns false if it takes longer.
    bool sync(UInt64 timeout_ms, const ContextPtr & context) const;
    /// For DatabaseWithAltersOnDiskBase::alterDatabaseComment. ALTER DATABASE never gets there: tryExecuteDDLQuery changes the definition itself.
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

    /// Waits until the servers of a cluster of the catalog have what the query needs (SharedCatalogQueryVersions.h). Returns at once if it needs
    /// nothing of the catalog. Throws if the query is cancelled or has no time any more, and if Keeper refuses to answer.
    CatalogWaitResult waitForReplicas(
        const ContextPtr & context, const Cluster & catalog_cluster, UInt64 timeout_ms, CatalogWaitMode mode) const;
    std::pair<ClusterPtr, ReplicasInfo> getClusterWithReplicasInfo(const String & cluster_name) const;

    bool isTableInLocalDropOrDetachQueue(const UUID & table_uuid) const;

    /// A visible table of the catalog that is broken on this server, or is not there yet. It can be dropped and detached all the same.
    struct UnavailableTable
    {
        UUID uuid{};
        bool is_view = false;
        bool is_dictionary = false;
    };
    static std::optional<UnavailableTable> tryGetUnavailableTable(const StorageID & table_id);

    /// For `system.dropped_tables`.
    std::vector<CatalogDroppedTable> getDroppedTables() const;

    /// Where the replicas of a SharedMergeTree table are in Keeper, also if the table is not available on this server. The macros of this server
    /// may be other ones than those that the table was created with. nullopt for other tables.
    static std::optional<String> tryGetKeeperPathOfTable(const UUID & table_uuid);

    /// RESTORE (SharedDatabaseCatalogRestore.cpp). One of the servers that take part in it creates the object, the others wait for it.
    bool shouldRestoreDatabase(const ASTPtr & create_database_query) const;
    void createDatabaseRestoredFromBackup(
        const String & database_name,
        const ASTPtr & create_database_query,
        ContextMutablePtr context,
        std::shared_ptr<IRestoreCoordination> restore_coordination,
        UInt64 timeout_ms);
    void createTableRestoredFromBackup(
        const DatabasePtr & database,
        const ASTPtr & create_table_query,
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
    /// The version that is committed now. The thread that fetches the state is told that there may be something new.
    Int32 readCurrentVersion() const;

    /// What is published now. While it is held, nothing else is published: take what is needed for the plan, and never wait with it.
    struct Published;
    Published lockPublished() const;
    /// The database in the state, which must be Created. `name` is for the message.
    static CatalogObjectPtr getDatabase(const Published & published, const UUID & uuid, const String & name);
    /// The versions of the plan are of the published state.
    static void bindPlan(CatalogPlan & plan, const Published & published, const CatalogObjectPtr & database);
    /// What the targets depend on must not disappear at the same moment: it gets a new version. If it is in another database, that database
    /// as well.
    void addDependencies(CatalogPlan & plan, const Published & published) const;

    /// What a query has committed.
    struct CommittedChange
    {
        Int32 version = 0;
        std::vector<UUID> uuids;
    };

    /// The query is committed: waits until this server shows it, and the objects are available.
    void waitForThisServer(const CommittedChange & change, const ContextPtr & context) const;
    /// The same, then the answer waits for the other servers.
    BlockIO finishQuery(Int32 version, const std::vector<UUID> & uuids, const ContextPtr & context, QueryFlags flags) const;

    /// For the databases whose tables are in another system: everything that is checked for a query of a user, and that the other system answers.
    /// May replace the arguments of the engine with their values.
    static void checkExternalDatabase(ASTCreateQuery & query, const ContextPtr & context, bool internal);
    BlockIO createDatabase(const ASTCreateQuery & query, const ContextPtr & context, QueryFlags flags);
    /// Returns the UUID and the version of the commit, nullopt if there is a database with this name in the catalog.
    std::optional<std::pair<UUID, Int32>> commitDatabase(const ASTCreateQuery & query, CatalogPlan plan) const;

    BlockIO createTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    /// Creates the table with its inner tables, fills it, and commits everything at once. nullopt if there is a table with this name and the query
    /// has IF NOT EXISTS. `is_replace_temp`: see SharedCatalogDDL.
    std::optional<CommittedChange> createAndPublishTable(
        const ASTPtr & query, const ContextPtr & context, QueryFlags flags, bool is_replace_temp = false);
    /// Returns the version of the commit, nullopt if the name is taken.
    std::optional<Int32> commitCreation(const CatalogPendingSet & pending, const ASTPtr & query, const ContextPtr & context) const;

    /// A step of the refresh of a view, by the context of its task (Context::getParentTable); otherwise its temporary table is an inner one, which
    /// nobody can touch. Only while the task still has the right to refresh: it has given the checks for that (G23 design 5.7, 6.3).
    void addRefreshChecks(CatalogPlan & plan, const ContextPtr & context) const;
    /// The view must stay as it is until the commit, so that nobody drops it without the temporary table.
    static void bindRefreshedView(CatalogPlan & plan, const Published & published, const UUID & view_uuid);
    BlockIO exchangeRefreshTable(const ASTPtr & query, const ContextPtr & context, const UUID & view_uuid);
    BlockIO dropRefreshTable(const ASTPtr & query, const ContextPtr & context, const UUID & view_uuid);
    void commitRefreshDrop(
        CatalogPlan plan, const ContextPtr & context, const UUID & view_uuid, const std::vector<UUID> & uuids, UInt64 delay_seconds) const;

    /// Steps of createOrReplaceTable.
    /// The table that the query replaces, Nil if there is none, after the checks of its DROP (as InterpreterCreateQuery::doCreateOrReplaceTable).
    UUID checkReplacedTable(const StorageID & table_id, const ContextPtr & context) const;
    /// DROP of a table while it has the temporary name: nothing is checked any more. Does nothing if there is no such table.
    /// `delay_seconds`: how long it is kept, unless the settings of the query say that it must be removed at once.
    void dropTableOfReplace(
        const UUID & uuid, const String & temporary_name, const ASTPtr & query, const ContextPtr & context, UInt64 delay_seconds) const;
    /// Both change only the records. This server closes its objects as every other one, and the shared data is removed by the cleaner.
    BlockIO dropOrDetachTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    BlockIO dropDatabase(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    /// Throws PART_IS_TEMPORARILY_LOCKED.
    void checkNoSnapshotLocks(const std::vector<UUID> & uuids) const;
    /// SYNC: waits until this server has nothing of the objects that the commit `version` has taken away.
    void waitForRelease(Int32 version, const std::vector<UUID> & uuids, const ContextPtr & context) const;
    /// How long UNDROP is possible.
    static UInt64 getDropDelaySeconds(bool sync, const ContextPtr & context);
    /// The same for what no user has dropped: the table that a refresh has replaced, and what a failed CREATE OR REPLACE has left. UNDROP does
    /// not bring them back, so they are kept only as long as a dropped table of an Atomic database: a view that is refreshed every minute
    /// would have hundreds of copies of its data otherwise.
    UInt64 getTemporaryTableDropDelaySeconds() const;
    /// SYNC of DROP: waits until nothing of the object is left in the catalog, at most `distributed_ddl_task_timeout`: 0 means not to wait for
    /// the removal in the background either, a negative value to wait without a limit.
    void waitForRemoval(const RecordIdentity & object, const ContextPtr & context) const;

    /// The definition of a table is changed by the engine itself, by the usual interpreter; then all servers follow (SharedCatalogAlter.h).
    BlockIO alterTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    /// ALTER ... ON LOCAL GROUP: changes only the settings that the group of this server has in the record of the table.
    BlockIO alterTableReplicaGroupSettings(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    BlockIO alterDatabaseComment(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);

    BlockIO rename(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    /// Before the first element is committed. Throws NOT_IMPLEMENTED if one of them is about a database that is not in the catalog, or whose
    /// tables are not.
    static void checkRenameIsWithinCatalog(const ASTRenameQuery & query, const String & current_database);
    struct RenamedTables;
    /// One element of the query. Returns the version of the commit, nullopt if there was nothing to do.
    std::optional<Int32> renameTable(const ASTPtr & query, const ContextPtr & context, const RenamedTables & names, std::vector<UUID> & uuids);
    std::optional<std::pair<UUID, Int32>> renameDatabase(
        const ASTPtr & query, const ContextPtr & context, const String & old_name, const String & new_name, bool if_exists);

    BlockIO attachTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags);
    /// ATTACH and UNDROP: commits the plan, whose targets become Created, as soon as this server has nothing of the old objects.
    BlockIO restoreTables(CatalogPlan plan, const ContextPtr & context, QueryFlags flags);

    void setCommitted(const std::vector<UUID> & uuids, Int32 version);
    /// The creation has failed for sure. If this cannot be written into the catalog now, it is done later.
    void giveUp(const CatalogPendingSetPtr & pending) noexcept;
    void commitFailure(const CatalogPendingSet & pending) const;
    void closeLocally(const CatalogPendingSet & pending);

    /// Until this server shows the object that another server restores. `find` looks for it in the published state. Returns false if the name
    /// belongs to something else.
    enum class RestoredObjectState : UInt8;
    bool waitForRestoredObject(
        const std::function<RestoredObjectState()> & find, const UUID & uuid, const String & description, const ContextPtr & context,
        const IRestoreCoordination & restore_coordination, UInt64 timeout_ms) const;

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
    std::unique_ptr<SharedCatalogCleaner> cleaner;
    std::unique_ptr<SharedCatalogCluster> cluster;

    std::mutex unknown_creations_mutex;
    std::vector<CatalogPendingSetPtr> unknown_creations TSA_GUARDED_BY(unknown_creations_mutex);

    Poco::Event stop_event{/*autoReset=*/ false};
    std::atomic<bool> is_stopping = false;
    std::unique_ptr<ThreadFromGlobalPool> maintenance_thread;
};

}
