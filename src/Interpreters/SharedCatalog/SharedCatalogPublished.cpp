#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>

#include <Core/Defines.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/quoteString.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ASYNC_LOAD_FAILED;
    extern const int UNFINISHED;
}

namespace
{

using PublishedState = SharedCatalogPublishedObject::State;

PublishedState getPublishedState(const CatalogLocalSlot & slot)
{
    switch (slot.state)
    {
        case CatalogLocalSlot::State::Ready:
            return PublishedState::Ready;
        case CatalogLocalSlot::State::Failed:
            return PublishedState::Failed;
        case CatalogLocalSlot::State::Building:
        case CatalogLocalSlot::State::Releasing:
            return PublishedState::PendingRelease;
    }
}

}

const SharedCatalogPublishedObject * SharedCatalogSnapshot::tryGet(const UUID & uuid) const
{
    const auto it = objects.find(uuid);
    return it == objects.end() ? nullptr : &it->second;
}

const SharedCatalogPublishedObject * SharedCatalogSnapshot::tryGetTable(const UUID & database_uuid, const String & table_name) const
{
    const auto uuid = names->tryGetTable(database_uuid, table_name);
    return uuid ? tryGet(*uuid) : nullptr;
}

QualifiedTableName SharedCatalogSnapshot::getTableName(const CatalogRecord & record) const
{
    const auto * database = tryGet(record.parent_uuid);
    return database ? QualifiedTableName{database->object->record.name, record.name} : QualifiedTableName{};
}

Exception makeUnavailableTableException(const SharedCatalogPublishedObject & table, const String & database_name)
{
    const auto & identity = table.object->identity;
    const auto & record = table.object->record;
    if (table.state == PublishedState::Failed)
        return Exception(ErrorCodes::ASYNC_LOAD_FAILED, "Table {}.{} ({}) could not be loaded on this server: {}",
            backQuoteIfNeed(database_name), backQuoteIfNeed(record.name), identity.uuid, table.error);
    return Exception(ErrorCodes::UNFINISHED,
        "Table {}.{} ({}) is being attached on this server: the previous table with this UUID is still in use",
        backQuoteIfNeed(database_name), backQuoteIfNeed(record.name), identity.uuid);
}

ASTPtr parseCatalogDefinition(const CatalogRecord & record, const String & database_name)
{
    ParserCreateQuery parser;
    auto ast = parseQuery(
        parser, record.create_query, /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    auto & create = ast->as<ASTCreateQuery &>();
    create.setDatabase(database_name);
    if (!record.isDatabase())
        create.setTable(record.name);
    return ast;
}

std::unique_ptr<SharedCatalogSnapshot> makeSharedCatalogSnapshot(
    const CatalogLocalSlots & slots, const CatalogVersions & versions, UInt64 generation)
{
    auto snapshot = std::make_unique<SharedCatalogSnapshot>();
    snapshot->generation = generation;
    snapshot->versions = versions;
    auto names = std::make_shared<SharedCatalogNames>();

    for (const auto & [uuid, slot] : slots.getAll())
    {
        if (!slot.want)
            continue;
        const auto & record = slot.want->record;
        SharedCatalogPublishedObject object;
        object.reservation = slot.reservation;
        object.object = slot.want;
        object.state = getPublishedState(slot);
        object.error = slot.error;
        if (record.isDatabase())
        {
            object.database = slot.database;
            if (object.state == PublishedState::Ready)
            {
                names->databases.emplace(record.name, uuid);
                if (hasDatabaseTablesInSharedCatalog(record.engine))
                    names->tables.try_emplace(uuid);
            }
        }
        else
        {
            if (const auto * database = slots.tryGet(record.parent_uuid))
                object.database = database->database;
            object.storage = slot.storage;
            if (!object.database)
            {
                object.state = PublishedState::Failed;
                object.storage.reset();
                object.error = "its database is not available on this server";
            }
            names->tables[record.parent_uuid].emplace(record.name, uuid);
        }
        snapshot->objects.emplace(uuid, std::move(object));
    }
    snapshot->names = std::move(names);
    return snapshot;
}

SharedCatalogDiff makeSharedCatalogDiff(
    const SharedCatalogSnapshotPtr & old_snapshot, const SharedCatalogSnapshot & new_snapshot,
    const GetCatalogDependencies & get_dependencies)
{
    static const SharedCatalogSnapshot empty_snapshot{};
    const auto & before = old_snapshot ? *old_snapshot : empty_snapshot;

    SharedCatalogDiff diff;
    auto is_ready = [](const SharedCatalogPublishedObject * object) { return object && object->state == PublishedState::Ready; };
    auto lock_table = [&](const QualifiedTableName & table)
    {
        if (!table.database.empty())
            diff.locked_tables.emplace(table.database, table.table);
    };

    auto compare = [&](const UUID & uuid, const SharedCatalogPublishedObject * old_object, const SharedCatalogPublishedObject * new_object)
    {
        const auto & record = (new_object ? new_object : old_object)->object->record;
        if (record.isDatabase())
        {
            const String old_name = is_ready(old_object) ? old_object->object->record.name : String();
            const String new_name = is_ready(new_object) ? new_object->object->record.name : String();
            if (old_name == new_name)
                return;
            diff.databases.push_back({
                .uuid = uuid, .old_name = old_name, .new_name = new_name,
                .database = new_name.empty() ? old_object->database : new_object->database});
            for (const auto & name : {old_name, new_name})
                if (!name.empty())
                    diff.locked_databases.insert(name);
            return;
        }

        const auto old_name = old_object ? before.getTableName(old_object->object->record) : QualifiedTableName{};
        const auto new_name = new_object ? new_snapshot.getTableName(new_object->object->record) : QualifiedTableName{};
        /// Also if there is none, e.g. the table is still broken.
        const bool is_same_storage = old_object && new_object && old_object->storage == new_object->storage;
        const bool is_same_name = old_name == new_name;
        if (!is_same_name || !is_same_storage)
        {
            lock_table(old_name);
            lock_table(new_name);
        }
        if (is_same_storage && !is_same_name && new_object->storage)
        {
            diff.renames.push_back({
                .storage = new_object->storage, .old_id = StorageID(old_name.database, old_name.table, uuid),
                .new_id = StorageID(new_name.database, new_name.table, uuid)});

            const auto old_name_now = new_snapshot.names->databases.find(old_name.database);
            const auto new_name_before = before.names->databases.find(new_name.database);
            const bool is_exchange
                = (old_name_now != new_snapshot.names->databases.end() && new_snapshot.tryGetTable(old_name_now->second, old_name.table))
                && (new_name_before != before.names->databases.end() && before.tryGetTable(new_name_before->second, new_name.table));
            if (!is_exchange)
                diff.renamed_sources.emplace_back(old_name, new_name);
        }

        const bool is_same_definition = is_ready(old_object) == is_ready(new_object) && old_object && new_object
            && old_object->object->record.create_query == new_object->object->record.create_query;
        if (is_same_definition)
        {
            if (!is_same_name && is_ready(new_object))
                diff.renamed_dependents.emplace_back(old_name, new_name);
            return;
        }
        if (is_ready(old_object))
            diff.removed_dependencies.push_back(old_name);
        if (is_ready(new_object))
            diff.added_dependencies.push_back(get_dependencies(new_object->object->record, new_name));
    };

    for (const auto & [uuid, old_object] : before.objects)
        compare(uuid, &old_object, new_snapshot.tryGet(uuid));
    for (const auto & [uuid, new_object] : new_snapshot.objects)
        if (!before.objects.contains(uuid))
            compare(uuid, nullptr, &new_object);

    /// The exclusive lock of a database is not compatible with the locks of its tables, and it is enough.
    std::erase_if(diff.locked_tables, [&](const auto & table) { return diff.locked_databases.contains(table.first); });
    return diff;
}

}
