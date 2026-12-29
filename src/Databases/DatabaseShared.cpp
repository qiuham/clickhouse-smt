#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Databases/DatabaseShared.h>

#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseOnDisk.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLGuard.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalog/SharedCatalogDDL.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <QueryPipeline/BlockIO.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>


namespace DB
{

namespace
{
/// Like the iterator of Atomic databases: the UUID of a table is not in the metadata of this database.
class SharedDatabaseTablesSnapshotIterator final : public DatabaseTablesSnapshotIterator
{
public:
    explicit SharedDatabaseTablesSnapshotIterator(DatabaseTablesSnapshotIterator && base) noexcept
        : DatabaseTablesSnapshotIterator(std::move(base))
    {
    }
    UUID uuid() const override { return table()->getStorageID().uuid; }
};
}

namespace ErrorCodes
{
    extern const int CANNOT_GET_CREATE_TABLE_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

DatabaseShared::DatabaseShared(const String & name_, const UUID & uuid_)
    : IDatabase(name_), uuid(uuid_), log(getLogger("DatabaseShared (" + name_ + ")"))
{
    if (uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A Shared database has no UUID");
}

std::optional<SharedCatalogPublishedObject> DatabaseShared::tryGetPublished(const String & table_name, const ContextPtr & context) const
{
    const auto [snapshot, names] = DatabaseCatalog::instance().getSharedCatalogSnapshotAndNames(context);
    if (!snapshot)
        return std::nullopt;
    const auto table_uuid = names->tryGetTable(uuid, table_name);
    const auto * table = table_uuid ? snapshot->tryGet(*table_uuid) : nullptr;
    return table ? std::make_optional(*table) : std::nullopt;
}

template <typename Function>
void DatabaseShared::forEachPublished(const ContextPtr & context, Function && function) const
{
    const auto [snapshot, names] = DatabaseCatalog::instance().getSharedCatalogSnapshotAndNames(context);
    if (!snapshot)
        return;
    if (const auto tables = names->tables.find(uuid); tables != names->tables.end())
        for (const auto & [name, table_uuid] : tables->second)
            if (const auto * table = snapshot->tryGet(table_uuid))
                function(name, *table);
}

bool DatabaseShared::isTableExist(const String & name, ContextPtr context) const
{
    /// Also if it is broken: its name is taken.
    return tryGetPublished(name, context).has_value();
}

StoragePtr DatabaseShared::tryGetTable(const String & name, ContextPtr context) const
{
    const auto table = tryGetPublished(name, context);
    return table ? table->storage : nullptr;
}

StoragePtr DatabaseShared::getTable(const String & name, ContextPtr context) const
{
    if (const auto table = tryGetPublished(name, context))
    {
        if (!table->storage)
            throw makeUnavailableTableException(*table, getDatabaseName());
        return table->storage;
    }
    return IDatabase::getTable(name, context);
}

UUID DatabaseShared::tryGetTableUUID(const String & table_name) const
{
    const auto table = tryGetPublished(table_name, /*context=*/ nullptr);
    return table ? table->object->identity.uuid : UUIDHelpers::Nil;
}

DatabaseTablesIteratorPtr DatabaseShared::getTablesIterator(
    ContextPtr context, const FilterByNameFunction & filter_by_table_name, bool) const
{
    Tables tables;
    forEachPublished(context, [&](const String & name, const SharedCatalogPublishedObject & table)
    {
        if (table.storage && (!filter_by_table_name || filter_by_table_name(name)))
            tables.emplace(name, table.storage);
    });
    return std::make_unique<SharedDatabaseTablesSnapshotIterator>(DatabaseTablesSnapshotIterator(std::move(tables), getDatabaseName()));
}

std::vector<LightWeightTableDetails> DatabaseShared::getLightweightTablesIterator(
    ContextPtr context, const FilterByNameFunction & filter_by_table_name, bool) const
{
    std::vector<LightWeightTableDetails> result;
    for (const auto & name : getAllTableNames(context))
        if (!filter_by_table_name || filter_by_table_name(name))
            result.emplace_back(name);
    return result;
}

VectorWithMemoryTracking<String> DatabaseShared::getAllTableNames(ContextPtr context) const
{
    VectorWithMemoryTracking<String> result;
    forEachPublished(context, [&](const String & name, const SharedCatalogPublishedObject &) { result.emplace_back(name); });
    return result;
}

bool DatabaseShared::empty() const
{
    const auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
    if (!snapshot)
        return true;
    const auto tables = snapshot->names->tables.find(uuid);
    return tables == snapshot->names->tables.end() || tables->second.empty();
}

time_t DatabaseShared::getObjectMetadataModificationTime(const String & table_name) const
{
    const auto table = tryGetPublished(table_name, /*context=*/ nullptr);
    return table ? static_cast<time_t>(table->object->record.create_time) : 0;
}

bool DatabaseShared::shouldReplicateQuery(const ContextPtr & query_context, const ASTPtr & query_ptr) const
{
    return SharedDatabaseCatalog::shouldReplicateQueryOfManagedDatabase(query_context, query_ptr);
}

BlockIO DatabaseShared::tryEnqueueReplicatedDDL(const ASTPtr & query, ContextPtr query_context, QueryFlags flags, DDLGuardPtr && guard)
{
    /// Whoever applies the new state needs the locks that the guard holds, and the query waits for it.
    {
        const auto released_guard = std::move(guard);
    }
    return SharedDatabaseCatalog::instance().tryExecuteDDLQuery(query, query_context, flags);
}

void DatabaseShared::createTable(ContextPtr context, const String & table_name, const StoragePtr & table, const ASTPtr & query)
{
    const auto ddl = context->getSharedCatalogDDL();
    const auto pending = ddl && ddl->is_initial ? ddl->pending.lock() : nullptr;
    const auto object = pending ? pending->tryGet(table->getStorageID().uuid) : nullptr;
    if (!object)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {}.{} is created in a Shared database outside of the Shared Catalog",
            backQuote(getDatabaseName()), backQuote(table_name));
    ddl->connection->live_tables->add(table);
    object->setStorage(table, getObjectDefinitionFromCreateQuery(query));
}

void DatabaseShared::alterTable(ContextPtr context, const StorageID & table_id, const StorageInMemoryMetadata & metadata, bool)
{
    if (const auto ddl = context->getSharedCatalogDDL(); ddl && ddl->is_initial)
    {
        if (!ddl->table_alter || ddl->table_alter->getTableUUID() != table_id.uuid)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is altered outside of a query of the Shared Catalog", table_id.getNameForLogs());
        ddl->table_alter->commit(metadata, context);
        return;
    }
    LOG_TRACE(log, "Table {} was changed in memory, its definition is in the Shared Catalog", table_id.getNameForLogs());
}

void DatabaseShared::throwOnlyByCatalog(std::string_view what) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "{} of Shared database {} outside of the Shared Catalog", what, backQuote(getDatabaseName()));
}

void DatabaseShared::dropTable(ContextPtr, const String &, bool)
{
    throwOnlyByCatalog("DROP of a table");
}

void DatabaseShared::attachTable(ContextPtr, const String &, const StoragePtr &, const String &)
{
    throwOnlyByCatalog("ATTACH of a table");
}

StoragePtr DatabaseShared::detachTable(ContextPtr, const String &)
{
    /// Not only DETACH: SYSTEM RESTART REPLICA does it as well.
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "The tables of Shared database {} cannot be detached or replaced on one server", backQuote(getDatabaseName()));
}

void DatabaseShared::detachTablePermanently(ContextPtr, const String &)
{
    throwOnlyByCatalog("DETACH of a table");
}

void DatabaseShared::renameTable(ContextPtr, const String &, IDatabase &, const String &, bool, bool)
{
    throwOnlyByCatalog("RENAME of a table");
}

void DatabaseShared::renameDatabase(ContextPtr, const String &)
{
    throwOnlyByCatalog("RENAME");
}

void DatabaseShared::drop(ContextPtr)
{
    throwOnlyByCatalog("DROP");
}

std::vector<std::pair<ASTPtr, StoragePtr>> DatabaseShared::getTablesForBackup(
    const FilterByNameFunction & filter, const ContextPtr & context) const
{
    /// As DatabaseReplicated::getTablesForBackup: the definitions in the records have all changes of ALTER already.
    std::vector<std::pair<ASTPtr, StoragePtr>> result;
    forEachPublished(context, [&](const String & name, const SharedCatalogPublishedObject & table)
    {
        if (!filter || filter(name))
            result.emplace_back(makeCreateTableQuery(table), table.storage);
    });
    return result;
}

void DatabaseShared::createTableRestoredFromBackup(
    const ASTPtr & create_table_query, ContextMutablePtr context, std::shared_ptr<IRestoreCoordination> restore_coordination, UInt64 timeout_ms)
{
    SharedDatabaseCatalog::instance().createTableRestoredFromBackup(
        shared_from_this(), create_table_query, context, std::move(restore_coordination), timeout_ms);
}

String DatabaseShared::getDataPathOfTable(const ASTCreateQuery & query)
{
    if (!isSharedMergeTreeEngine(getTableEngineName(query)) || query.uuid == UUIDHelpers::Nil)
        return {};
    return DatabaseCatalog::getStoreDirPath(query.uuid) / "";
}

String DatabaseShared::getTableDataPath(const String & table_name) const
{
    const auto table = tryGetPublished(table_name, /*context=*/ nullptr);
    if (!table || !isSharedMergeTreeEngine(table->object->record.engine))
        return {};
    return DatabaseCatalog::getStoreDirPath(table->object->identity.uuid) / "";
}

void DatabaseShared::shutdown()
{
    /// The snapshot is released by the catalog, after all databases.
    std::vector<StoragePtr> tables;
    for (auto it = getTablesIterator({}, {}, false); it->isValid(); it->next())
        tables.push_back(it->table());

    std::exception_ptr first_error;
    auto for_each_table = [&](auto && action)
    {
        for (const auto & table : tables)
        {
            try
            {
                action(*table);
            }
            catch (...)
            {
                if (!first_error)
                    first_error = std::current_exception();
                tryLogCurrentException(log, "Failed to shut down table " + table->getStorageID().getNameForLogs());
            }
        }
    };
    for_each_table([](IStorage & table) { table.flushAndPrepareForShutdown(); });
    for_each_table([](IStorage & table) { table.flushAndShutdown(); });
    if (first_error)
        std::rethrow_exception(first_error);
}

LoadStatus DatabaseShared::getDatabaseStartupStatus() const
{
    const auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
    const auto * database = snapshot ? snapshot->tryGet(uuid) : nullptr;
    return database && database->state == SharedCatalogPublishedObject::State::Ready ? LoadStatus::OK : LoadStatus::PENDING;
}

void DatabaseShared::renameInMemory(const String & new_name)
{
    std::lock_guard lock(mutex);
    database_name = new_name;
}

ASTPtr DatabaseShared::getCreateDatabaseQueryImpl() const
{
    auto create = make_intrusive<ASTCreateQuery>();
    create->setDatabase(database_name);
    create->uuid = uuid;
    auto engine = make_intrusive<ASTFunction>();
    engine->name = ENGINE_NAME;
    engine->setNoEmptyArgs(true);
    auto storage = make_intrusive<ASTStorage>();
    storage->set(storage->engine, engine);
    create->set(create->storage, storage);
    if (!comment.empty())
        create->set(create->comment, make_intrusive<ASTLiteral>(Field(comment)));
    return create;
}

ASTPtr DatabaseShared::makeCreateTableQuery(const SharedCatalogPublishedObject & table) const
{
    auto ast = parseCatalogDefinition(table.object->record, getDatabaseName());
    ast->as<ASTCreateQuery &>().attach = false;
    return ast;
}

ASTPtr DatabaseShared::getCreateTableQueryImpl(const String & table_name, ContextPtr context, bool throw_on_error) const
{
    /// From the record, so it is there also for a table that is broken on this server.
    const auto table = tryGetPublished(table_name, context);
    if (!table)
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::CANNOT_GET_CREATE_TABLE_QUERY, "Table {}.{} doesn't exist", backQuote(getDatabaseName()), backQuote(table_name));
        return nullptr;
    }
    return makeCreateTableQuery(*table);
}

void registerDatabaseShared(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args) -> DatabasePtr
    {
        const auto ddl = args.context->getSharedCatalogDDL();
        if (!ddl || !ddl->replayed || ddl->replayed->identity.uuid != args.uuid)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "A database with the engine `Shared` can be created only by CREATE DATABASE on a server with the Shared Catalog "
                "(`{}` in the configuration). ATTACH DATABASE is not supported", SharedCatalogSettings::CONFIG_SECTION);
        return std::make_shared<DatabaseShared>(args.database_name, args.uuid);
    };
    factory.registerDatabase(DatabaseShared::ENGINE_NAME, create_fn, {}, Documentation{
        .description = R"DOCS_MD(
The tables of a `Shared` database are kept in the Shared Catalog: every server that uses the catalog has the same databases and tables, and
nothing of them is stored on its own disks.
)DOCS_MD",
        .syntax = "CREATE DATABASE name [ENGINE = Shared]"});
}

}

#endif
