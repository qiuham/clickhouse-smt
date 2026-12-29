#include <Interpreters/SharedDatabaseCatalog.h>

#include <Backups/IRestoreCoordination.h>
#include <Databases/IDatabase.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/SharedCatalog/SharedCatalogApplier.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalog/SharedCatalogQueryStatus.h>
#include <Interpreters/SharedCatalog/SharedDatabaseCatalogImpl.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <QueryPipeline/BlockIO.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/quoteString.h>
#include <base/sleep.h>


/** RESTORE into the catalog (G23 design 6.2). With ON CLUSTER every server executes it, and the objects are common for all of them: the one that
  * is the first in the coordination of the RESTORE creates an object as any other query does, the others wait until they see it. The new UUIDs
  * are given by the coordination, so everybody knows them. A table is visible before its data is restored, as in a Replicated database.
  */
namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int TABLE_ALREADY_EXISTS;
}

namespace
{

constexpr UInt64 RESTORE_POLL_MS = 100;
constexpr auto RESTORE_WAIT_HINT = "While waiting for an object that another server restores";

}

bool SharedDatabaseCatalog::shouldRestoreDatabase(const ASTPtr & create_database_query) const
{
    const auto & create = create_database_query->as<const ASTCreateQuery &>();
    return create.storage && create.storage->engine && isDatabaseEngineSupported(create.storage->engine->name);
}

bool SharedDatabaseCatalog::waitForRestoredObject(
    const std::function<RestoredObjectState()> & find, const UUID & uuid, const String & description, const ContextPtr & context,
    const IRestoreCoordination & restore_coordination, UInt64 timeout_ms) const
{
    /// Otherwise something that is dropped already could be taken for an object that is in the way.
    catchUp(context);
    const Stopwatch watch;
    while (true)
    {
        switch (find())
        {
            case RestoredObjectState::Restored:
                applier->waitForVersion(/*version=*/ 0, uuid, context, RESTORE_WAIT_HINT);
                return true;
            case RestoredObjectState::NameIsTaken:
                /// The server that creates the object finds the same.
                return false;
            case RestoredObjectState::Absent:
                break;
        }
        throwIfCatalogQueryIsCancelled(context, RESTORE_WAIT_HINT);
        if (restore_coordination.isErrorSet())
            throw Exception(ErrorCodes::ABORTED, "{} is not restored: RESTORE has failed on another server", description);
        if (watch.elapsedMilliseconds() >= timeout_ms)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "{} was not restored by another server in {:.3f} seconds",
                description, watch.elapsedSeconds());
        sleepForMilliseconds(RESTORE_POLL_MS);
    }
}

void SharedDatabaseCatalog::createDatabaseRestoredFromBackup(
    const String & database_name,
    const ASTPtr & create_database_query,
    ContextMutablePtr context,
    std::shared_ptr<IRestoreCoordination> restore_coordination,
    UInt64 timeout_ms)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::createDatabaseRestoredFromBackup");
    const auto & create = create_database_query->as<const ASTCreateQuery &>();
    const auto & database_catalog = DatabaseCatalog::instance();
    if (restore_coordination->acquireCreatingSharedDatabase(database_name))
    {
        /// Also a database that only this server has.
        if (!database_catalog.isDatabaseExist(database_name))
            tryExecuteDDLQuery(create_database_query, context, QueryFlags{.internal = true, .distributed_backup_restore = true});
        else if (!create.if_not_exists)
            throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists", backQuote(database_name));
        return;
    }

    auto find = [&]
    {
        /// Also if it is broken here: then it is said why.
        if (getPublishedSharedCatalogSnapshot()->tryGet(create.uuid))
            return RestoredObjectState::Restored;
        return database_catalog.isDatabaseExist(database_name) ? RestoredObjectState::NameIsTaken : RestoredObjectState::Absent;
    };
    if (!waitForRestoredObject(find, create.uuid, "Database " + backQuote(database_name), context, *restore_coordination, timeout_ms)
        && !create.if_not_exists)
        throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists", backQuote(database_name));
}

void SharedDatabaseCatalog::createTableRestoredFromBackup(
    const DatabasePtr & database,
    const ASTPtr & create_table_query,
    ContextMutablePtr context,
    std::shared_ptr<IRestoreCoordination> restore_coordination,
    UInt64 timeout_ms)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::createTableRestoredFromBackup");
    const auto & create = create_table_query->as<const ASTCreateQuery &>();
    const UUID table_uuid = create.uuid;
    const String table_name = create.getTable();
    const UUID database_uuid = database->getUUID();
    /// The database may be renamed meanwhile.
    const String coordination_key = connection->session->getPaths().getRoot() + "/" + toString(database_uuid);
    if (restore_coordination->acquireCreatingTableInReplicatedDatabase(coordination_key, table_name))
    {
        /// It gives the query to the catalog, as any CREATE, and says that it is a RESTORE.
        InterpreterCreateQuery interpreter(create_table_query, context);
        interpreter.setInternal(true);
        interpreter.setIsRestoreFromBackup(true);
        interpreter.execute();
        return;
    }

    auto find = [&]
    {
        const auto snapshot = getPublishedSharedCatalogSnapshot();
        if (snapshot->tryGet(table_uuid))
            return RestoredObjectState::Restored;
        return snapshot->tryGetTable(database_uuid, table_name) ? RestoredObjectState::NameIsTaken : RestoredObjectState::Absent;
    };
    const String full_name = backQuote(create.getDatabase()) + "." + backQuote(table_name);
    if (!waitForRestoredObject(find, table_uuid, "Table " + full_name, context, *restore_coordination, timeout_ms) && !create.if_not_exists)
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} already exists", full_name);
}

}
