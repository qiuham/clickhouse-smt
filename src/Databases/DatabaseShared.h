#pragma once

#include <Databases/IDatabase.h>
#include <Common/AsyncLoader.h>
#include <Common/Logger_fwd.h>

#include <optional>


namespace DB
{

class DatabaseFactory;
struct SharedCatalogPublishedObject;

/** The `Shared` database engine. The database and its tables are in the Shared Catalog, nothing of them is on the disks of this server
  * (G23 design 6.1). The object keeps only its name: everything else it reads from the published snapshot of the catalog, so it always
  * agrees with DatabaseCatalog. Its tables are created and removed only by the catalog.
  */
class DatabaseShared final : public IDatabase
{
public:
    DatabaseShared(const String & name_, const UUID & uuid_);

    static constexpr auto ENGINE_NAME = "Shared";
    String getEngineName() const override { return ENGINE_NAME; }
    UUID getUUID() const override { return uuid; }
    bool isExternal() const override { return false; }

    bool isTableExist(const String & name, ContextPtr context) const override;
    StoragePtr tryGetTable(const String & name, ContextPtr context) const override;
    /// Says why a table that exists is not available.
    StoragePtr getTable(const String & name, ContextPtr context) const override;
    UUID tryGetTableUUID(const String & table_name) const override;
    /// Only the tables that are available.
    DatabaseTablesIteratorPtr getTablesIterator(ContextPtr context, const FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const override;
    /// All tables.
    std::vector<LightWeightTableDetails> getLightweightTablesIterator(
        ContextPtr context, const FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const override;
    VectorWithMemoryTracking<String> getAllTableNames(ContextPtr context) const override;
    bool empty() const override;

    time_t getObjectMetadataModificationTime(const String & table_name) const override;

    bool shouldReplicateQuery(const ContextPtr & query_context, const ASTPtr & query_ptr) const override;
    BlockIO tryEnqueueReplicatedDDL(const ASTPtr & query, ContextPtr query_context, QueryFlags flags, DDLGuardPtr && guard) override;

    /// Only inside of a query that the catalog executes: gives the table to it.
    void createTable(ContextPtr context, const String & table_name, const StoragePtr & table, const ASTPtr & query) override;
    /// Inside of ALTER that the catalog executes: commits the new definition. The table changes its memory only after that. Nothing if the table
    /// only follows a definition or a structure that is committed already.
    void alterTable(ContextPtr context, const StorageID & table_id, const StorageInMemoryMetadata & metadata, bool validate_new_create_query) override;

    /// These must never be called.
    void dropTable(ContextPtr context, const String & table_name, bool sync) override;
    void attachTable(ContextPtr context, const String & table_name, const StoragePtr & table, const String & relative_table_path) override;
    StoragePtr detachTable(ContextPtr context, const String & table_name) override;
    void detachTablePermanently(ContextPtr context, const String & table_name) override;
    void renameTable(
        ContextPtr context, const String & table_name, IDatabase & to_database, const String & to_table_name, bool exchange,
        bool dictionary) override;
    void renameDatabase(ContextPtr context, const String & new_name) override;
    void drop(ContextPtr context) override;

    /// All of one snapshot. The storage of a table that is not available on this server is nullptr.
    std::vector<std::pair<ASTPtr, StoragePtr>> getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & context) const override;
    void createTableRestoredFromBackup(
        const ASTPtr & create_table_query, ContextMutablePtr context, std::shared_ptr<IRestoreCoordination> restore_coordination,
        UInt64 timeout_ms) override;

    String getTableDataPath(const String & table_name) const override;
    String getTableDataPath(const ASTCreateQuery & query) const override { return getDataPathOfTable(query); }
    /// Only a SharedMergeTree table has one. Nothing is there: its directory is on the shared disk.
    static String getDataPathOfTable(const ASTCreateQuery & query);

    void shutdown() override;

    /// Whether the queries can find the database.
    LoadStatus getDatabaseStartupStatus() const;

    /// By the catalog.
    void renameInMemory(const String & new_name);

protected:
    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);
    ASTPtr getCreateTableQueryImpl(const String & table_name, ContextPtr context, bool throw_on_error) const override;

private:
    /// By the name that the table has for `context`, which may be nullptr (DatabaseCatalog::getSharedCatalogSnapshotAndNames).
    std::optional<SharedCatalogPublishedObject> tryGetPublished(const String & table_name, const ContextPtr & context) const;
    /// All tables, in every state.
    template <typename Function>
    void forEachPublished(const ContextPtr & context, Function && function) const;
    ASTPtr makeCreateTableQuery(const SharedCatalogPublishedObject & table) const;
    [[noreturn]] void throwOnlyByCatalog(std::string_view what) const;

    const UUID uuid;
    const LoggerPtr log;
};

void registerDatabaseShared(DatabaseFactory & factory);

}
