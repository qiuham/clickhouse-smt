#include <Interpreters/SharedDatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedDatabaseCatalogImpl.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLGuard.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalog/SharedCatalogApplier.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Interpreters/SharedCatalog/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>
#include <Interpreters/TemporaryReplaceTableName.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTRenameQuery.h>
#include <QueryPipeline/BlockIO.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <ctime>
#include <utility>


/** The changes of the catalog that take several commits, or are a step of something bigger:
  *
  *   CREATE OR REPLACE, REPLACE   creates and fills the new table with a temporary name; exchanges it with the old one, or renames it if there is
  *                                none; drops the old one. A refreshable view does not refresh before it has got its name, on every server
  *                                (StorageMaterializedView::finishRenameInMemory). If the server dies after the first commit, a table
  *                                `_tmp_replace_*` stays, as in a Replicated database.
  *   the refresh of a view        its task uses the same queries as with the other databases: CREATE OR REPLACE of the temporary table,
  *                                EXCHANGE or RENAME, DROP. Its context says that they belong to a refresh.
  */
namespace DB
{

namespace FailPoints
{
    extern const char create_or_replace_before_rename[];
}

namespace Setting
{
    extern const SettingsBool database_atomic_wait_for_drop_and_detach_synchronously;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int UNKNOWN_TABLE;
}

namespace
{

constexpr size_t MAX_DROP_ATTEMPTS = 3;

/// As getDropAccessType in InterpreterCreateQuery.cpp, also for a table that is not available on this server.
AccessType getDropAccessType(const CatalogRecord & record)
{
    if (record.engine == "View" || record.engine == "MaterializedView")
        return AccessType::DROP_VIEW;
    return record.engine == "Dictionary" ? AccessType::DROP_DICTIONARY : AccessType::DROP_TABLE;
}

}

BlockIO SharedDatabaseCatalog::createOrReplaceTable(const ASTPtr & query, ContextPtr context, QueryFlags flags)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::createOrReplaceTable");
#if defined(DEBUG_OR_SANITIZER_BUILD)
    chassert(DDLGuard::getNumberHeldByThisThread() == 0);
#endif
    checkCanExecuteDDLQueries(context);
    const auto & create = query->as<const ASTCreateQuery &>();
    if (create.uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "CREATE OR REPLACE in a Shared database has no UUID");
    const bool must_exist = !create.create_or_replace && !create.replace_view;

    const auto new_query = query->clone();
    auto & new_create = new_query->as<ASTCreateQuery &>();
    new_create.create_or_replace = false;
    new_create.replace_table = false;
    new_create.replace_view = false;
    new_create.if_not_exists = false;

    if (const auto view_uuid = context->getParentTable())
    {
        /// Nobody needs what an interrupted refresh has left, so there is nothing to exchange.
        catchUp(context);
        auto plan = makePlan(query, context);
        std::vector<UUID> left_tables;
        {
            const auto published = lockPublished();
            left_tables = findCatalogRefreshTables(*published.state, *view_uuid);
            plan.history_seq = std::min(plan.history_seq, published.state->versions.last_seq);
        }
        if (!left_tables.empty())
            commitRefreshDrop(std::move(plan), context, *view_uuid, left_tables, /*delay_seconds=*/ 0);
        createAndPublishTable(new_query, context, flags);
        return {};
    }

    const StorageID table_id{create.getDatabase(), create.getTable()};
    const String temporary_name = TemporaryReplaceTableName{
        .name_hash = TemporaryReplaceTableName::calculateHash(table_id.database_name, table_id.table_name),
        .random_suffix = getRandomASCIIString(/*length=*/ 16)}.toString();
    new_create.setTable(temporary_name);
    /// As InterpreterCreateQuery::doCreateOrReplaceTable: the random name must not be in the query log.
    SCOPE_EXIT({
        if (context->hasQueryContext())
            context->getQueryContext()->removeQueryAccessInfoTable(StorageID{table_id.database_name, temporary_name}.getFullTableName());
    });

    Int32 version = 0;
    UUID replaced_uuid{};
    try
    {
        /// Internal: everything that is checked by the name was checked by the real one, and the user may have no rights for the other.
        createAndPublishTable(new_query, context, QueryFlags{.internal = true}, /*is_replace_temp=*/ true);
        FailPointInjection::pauseFailPoint(FailPoints::create_or_replace_before_rename);

        catchUp(context);
        replaced_uuid = checkReplacedTable(table_id, context);
        const RenamedTables names{
            .from = StorageID{table_id.database_name, temporary_name}, .to = table_id, .is_exchange = must_exist,
            .rename_if_cannot_exchange = !must_exist, .replaced_uuid = replaced_uuid};
        std::vector<UUID> uuids;
        version = renameTable(query, context, names, uuids).value();
    }
    catch (...)
    {
        /// The query may be cancelled, and the table must be removed all the same. If it has got its real name (the answer to the exchange was
        /// lost), it stays.
        try
        {
            auto cleanup_context = Context::createCopy(global_context);
            cleanup_context->makeQueryContext();
            cleanup_context->setCurrentQueryId("");
            dropTableOfReplace(create.uuid, temporary_name, query, cleanup_context, getTemporaryTableDropDelaySeconds());
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot drop the temporary table " + backQuote(temporary_name) + " of CREATE OR REPLACE");
        }
        throw;
    }

    /// The new table is there, so whatever happens to the old one, it is dropped only after this server shows the exchange.
    waitForThisServer({.version = version, .uuids = {create.uuid}}, context);
    if (replaced_uuid != UUIDHelpers::Nil)
        dropTableOfReplace(replaced_uuid, temporary_name, query, context, getDropDelaySeconds(/*sync=*/ false, context));
    return finishQuery(version, {create.uuid}, context, flags);
}

UUID SharedDatabaseCatalog::checkReplacedTable(const StorageID & table_id, const ContextPtr & context) const
{
    std::vector<UUID> uuids;
    {
        const auto snapshot = getPublishedSharedCatalogSnapshot();
        const auto database = snapshot->names->databases.find(table_id.database_name);
        const auto * table = database == snapshot->names->databases.end() ? nullptr : snapshot->tryGetTable(database->second, table_id.table_name);
        if (!table)
            return UUIDHelpers::Nil;

        /// It is dropped after the exchange, by a name that no grant can cover.
        const UUID uuid = table->object->identity.uuid;
        context->checkAccess(getDropAccessType(table->object->record), table_id);
        if (table->storage)
            table->storage->checkTableSizeBelowDropLimit(context);
        uuids.push_back(uuid);
        for (const auto & [inner_uuid, inner] : snapshot->objects)
            if (inner.object->record.main_uuid == uuid)
                uuids.push_back(inner_uuid);
    }
    checkNoSnapshotLocks(uuids);
    return uuids.front();
}

void SharedDatabaseCatalog::dropTableOfReplace(
    const UUID & uuid, const String & temporary_name, const ASTPtr & query, const ContextPtr & context, UInt64 delay_seconds) const
{
    const bool sync = context->getSettingsRef()[Setting::database_atomic_wait_for_drop_and_detach_synchronously];
    for (size_t attempt = 1;; ++attempt)
    {
        catchUp(context);
        auto plan = makePlan(query, context);
        {
            const auto published = lockPublished();
            const auto table = findCatalogTemporaryTable(*published.state, uuid, temporary_name);
            if (!table)
                return;
            plan.targets = makeCatalogDropTargets(*published.state, uuid, sync ? 0 : delay_seconds, static_cast<UInt64>(std::time(nullptr)));
            bindPlan(plan, published, getDatabase(published, table->record.parent_uuid, toString(table->record.parent_uuid)));
        }

        std::vector<UUID> uuids;
        for (const auto & target : plan.targets)
            uuids.push_back(target.uuid);
        const auto identity = plan.targets.front().before->identity;
        Int32 version = 0;
        try
        {
            version = connection->store->commit(std::move(plan)).version;
        }
        catch (const Exception & e)
        {
            /// Something that depends on the table was created, or a refresh of the old view has finished.
            if (e.code() != ErrorCodes::ABORTED || attempt == MAX_DROP_ATTEMPTS)
                throw;
            LOG_DEBUG(log, "Trying again to drop table {}: {}", uuid, e.message());
            continue;
        }
        if (sync)
        {
            waitForRelease(version, uuids, context);
            waitForRemoval(identity, context);
        }
        return;
    }
}

void SharedDatabaseCatalog::addRefreshChecks(CatalogPlan & plan, const ContextPtr & context) const
{
    const auto checks = context->getDDLAdditionalChecksOnEnqueue();
    if (checks.empty())
        return;
    const size_t begin = plan.extra.size();
    plan.extra.insert(plan.extra.end(), checks.begin(), checks.end());
    plan.on_extra_failed = [begin, on_others_failed = std::move(plan.on_extra_failed)](size_t index, Coordination::Error code)
    {
        if (index >= begin)
            throw Exception(ErrorCodes::ABORTED, "Another server has taken the refresh of the view over, or the view is dropped ({})", code);
        if (on_others_failed)
            on_others_failed(index, code);
    };
}

void SharedDatabaseCatalog::bindRefreshedView(CatalogPlan & plan, const Published & published, const UUID & view_uuid)
{
    const auto view = published.state->tryGet(view_uuid);
    const auto database = view ? published.state->tryGetParent(view->record) : nullptr;
    if (!database || !isCatalogObjectVisible(view->record, &database->record))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "View {} was dropped or detached during its refresh", view_uuid);
    /// They get new versions, so a DROP that was prepared before this commit fails: it did not know the temporary table. The database of the view
    /// only if the table is in another one, where DROP DATABASE must know about it as well.
    plan.blockers.push_back(*view);
    if (std::ranges::any_of(plan.targets, [&](const auto & target) { return target.after->parent_uuid != view->record.parent_uuid; }))
        plan.blockers.push_back(*database);
}

BlockIO SharedDatabaseCatalog::exchangeRefreshTable(const ASTPtr & query, const ContextPtr & context, const UUID & view_uuid)
{
    const auto & rename_query = query->as<const ASTRenameQuery &>();
    const auto & element = rename_query.getElements().front();
    const StorageID from{element.from.getDatabase(), element.from.getTable()};
    const StorageID to{element.to.getDatabase(), element.to.getTable()};
    if (rename_query.getElements().size() != 1 || rename_query.database || from.database_name != to.database_name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A refresh renames something else than its temporary table");
    catchUp(context);

    auto plan = makePlan(query, context);
    {
        const auto published = lockPublished();
        const auto & snapshot = *published.snapshot;
        const auto it = snapshot.names->databases.find(from.database_name);
        const auto database = getDatabase(published, it == snapshot.names->databases.end() ? UUIDHelpers::Nil : it->second, from.database_name);
        const auto * table = snapshot.tryGetTable(database->identity.uuid, from.table_name);
        if (!table)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", from.getNameForLogs());
        const auto * replaced = snapshot.tryGetTable(database->identity.uuid, to.table_name);
        if (rename_query.exchange != (replaced != nullptr))
            throw Exception(ErrorCodes::ABORTED, "Table {} was {} during the refresh", to.getNameForLogs(), replaced ? "created" : "dropped");

        /// As renameTable.
        if (rename_query.exchange)
            DatabaseCatalog::instance().checkTablesCanBeExchangedWithNoCyclicDependencies(from, to);
        else
            DatabaseCatalog::instance().checkTableCanBeRenamedWithNoCyclicDependencies(from, to);

        plan.targets = makeCatalogRefreshExchangeTargets(*published.state, view_uuid, table->object->identity.uuid, to.table_name);
        bindPlan(plan, published, database);
        bindRefreshedView(plan, published, view_uuid);
    }
    /// The first one is the new table.
    checkReplicaGroupSettingsOfRefreshedTable(*plan.targets.front().after, context);
    addRefreshChecks(plan, context);

    CommittedChange change;
    for (const auto & target : plan.targets)
        change.uuids.push_back(target.uuid);
    const auto result = connection->store->commit(std::move(plan));
    if (result.status == CatalogCommitResult::Status::NameExists)
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} already exists", to.getNameForLogs());
    if (context->hasQueryContext())
        for (const auto & id : {from, to})
            context->getQueryContext()->dropStorageCacheEntry(id);
    change.version = result.version;
    waitForThisServer(change, context);
    return {};
}

BlockIO SharedDatabaseCatalog::dropRefreshTable(const ASTPtr & query, const ContextPtr & context, const UUID & view_uuid)
{
    const auto & drop = query->as<const ASTDropQuery &>();
    if (drop.kind != ASTDropQuery::Kind::Drop)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A refresh does something else than DROP with its temporary table");
    catchUp(context);

    auto plan = makePlan(query, context);
    UUID uuid{};
    {
        const auto published = lockPublished();
        const auto & snapshot = *published.snapshot;
        const auto database = snapshot.names->databases.find(drop.getDatabase());
        const auto * table = database == snapshot.names->databases.end() ? nullptr : snapshot.tryGetTable(database->second, drop.getTable());
        if (!table)
        {
            if (drop.if_exists)
                return {};
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} does not exist", backQuote(drop.getDatabase()), backQuote(drop.getTable()));
        }
        uuid = table->object->identity.uuid;
        plan.history_seq = std::min(plan.history_seq, published.state->versions.last_seq);
    }
    commitRefreshDrop(std::move(plan), context, view_uuid, {uuid}, getTemporaryTableDropDelaySeconds());
    return {};
}

void SharedDatabaseCatalog::commitRefreshDrop(
    CatalogPlan plan, const ContextPtr & context, const UUID & view_uuid, const std::vector<UUID> & uuids, UInt64 delay_seconds) const
{
    {
        const auto published = lockPublished();
        for (const auto & uuid : uuids)
        {
            plan.targets.push_back(makeCatalogRefreshDropTarget(
                *published.state, view_uuid, uuid, delay_seconds, static_cast<UInt64>(std::time(nullptr))));
            const UUID database_uuid = plan.targets.back().after->parent_uuid;
            bindPlan(plan, published, getDatabase(published, database_uuid, toString(database_uuid)));
        }
    }
    addRefreshChecks(plan, context);
    const auto version = connection->store->commit(std::move(plan)).version;
    waitForThisServer({.version = version, .uuids = {}}, context);
}

}
