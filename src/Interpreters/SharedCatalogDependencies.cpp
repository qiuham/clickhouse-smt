#include <Interpreters/SharedCatalogDependencies.h>

#include <Core/Defines.h>
#include <Core/QualifiedTableName.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/SharedCatalogInspection.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

#include <algorithm>
#include <unordered_set>

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int HAVE_DEPENDENT_OBJECTS;
}

namespace
{

constexpr size_t MAX_SHOWN_DEPENDENTS = 10;

String getFullName(const QualifiedTableName & name)
{
    return backQuote(name.database) + "." + backQuote(name.table);
}

TableNamesSet getDependencies(const ContextPtr & global_context, const QualifiedTableName & table, const String & create_query)
{
    ParserCreateQuery parser;
    const auto ast = parseQuery(parser, create_query, /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    /// The definition has neither the database nor the name (getObjectDefinitionFromCreateQuery).
    auto & create = ast->as<ASTCreateQuery &>();
    create.setDatabase(table.database);
    create.setTable(table.table);

    /// The databases of the catalog may not exist in this process.
    auto dependencies = getDependenciesFromCreateQuery(
        global_context, table, ast, /*current_database=*/ table.database, /*can_throw=*/ true, /*validate_current_database=*/ false).dependencies;
    dependencies.merge(getLoadingDependenciesFromCreateQuery(global_context, table, ast, /*can_throw=*/ true));
    return dependencies;
}

}

std::vector<CatalogDependent> findCatalogDependents(const ContextPtr & context, const CatalogTargetState & state, const UUID & uuid)
{
    const auto object = state.tryGet(uuid);
    if (!object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no object {} in the Shared Catalog, or its record is malformed", uuid);
    const bool is_database = object->record.isDatabase();
    const auto database = is_database ? object : state.tryGetParent(object->record);
    if (!database)
        return {};   /// Its database does not exist: no query can name it.
    /// The tables of the other engines are not in the catalog, so any table of such a database counts.
    const bool are_tables_known = !is_database || database->record.engine == "Shared";

    std::unordered_set<UUID> dropped_together;
    TableNamesSet names;
    for (const auto & [other_uuid, other] : state.objects)
    {
        const auto & record = other->record;
        if (record.isDatabase() || record.isDropped())
            continue;
        if (is_database ? record.parent_uuid == uuid : (other_uuid == uuid || record.main_uuid == uuid))
        {
            dropped_together.insert(other_uuid);
            names.emplace(QualifiedTableName{database->record.name, record.name});
        }
    }

    std::vector<CatalogDependent> dependents;
    for (const auto & [other_uuid, other] : state.objects)
    {
        const auto & record = other->record;
        if (record.isDatabase() || record.isDropped() || dropped_together.contains(other_uuid))
            continue;
        const auto other_database = state.tryGetParent(record);
        if (!other_database || other_database->record.isDropped())
            continue;

        const QualifiedTableName other_name{other_database->record.name, record.name};
        try
        {
            for (const auto & dependency : getDependencies(context->getGlobalContext(), other_name, record.create_query))
            {
                if (dependency.database != database->record.name || (are_tables_known && !names.contains(dependency)))
                    continue;
                dependents.push_back({
                    .uuid = other_uuid, .name = getFullName(other_name), .reason = fmt::format("uses {}", getFullName(dependency))});
                break;
            }
        }
        catch (const Exception & e)
        {
            /// Not the message: it may quote the definition, which has credentials.
            dependents.push_back({
                .uuid = other_uuid, .name = getFullName(other_name),
                .reason = fmt::format("its definition cannot be analyzed ({})", ErrorCodes::getName(e.code()))});
        }
    }
    std::ranges::sort(dependents, {}, &CatalogDependent::name);
    return dependents;
}

void checkNoCatalogDependents(const ContextPtr & context, const CatalogTargetState & state, const UUID & uuid)
{
    const auto dependents = findCatalogDependents(context, state, uuid);
    if (dependents.empty())
        return;
    String list;
    for (size_t i = 0; i < std::min(dependents.size(), MAX_SHOWN_DEPENDENTS); ++i)
        list += fmt::format("{}{} ({}): {}", i ? "; " : "", dependents[i].name, toString(dependents[i].uuid), dependents[i].reason);
    if (dependents.size() > MAX_SHOWN_DEPENDENTS)
        list += "; ...";
    throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS,
        "Object {} (`{}`) of the Shared Catalog cannot be dropped, {} objects depend on it: {}",
        uuid, state.tryGet(uuid)->record.name, dependents.size(), list);
}

std::vector<CatalogPlan::Target> makeCatalogToolDropTargets(
    const ContextPtr & context, const CatalogTargetState & state, const UUID & uuid, UInt64 drop_delay_seconds, UInt64 now)
{
    /// First: it verifies that the object can be dropped at all.
    auto targets = makeCatalogDropTargets(state, uuid, drop_delay_seconds, now);
    checkNoCatalogDependents(context, state, uuid);
    if (state.tryGet(uuid)->record.isDatabase())
        checkCatalogDatabaseIsEmpty(state, uuid);
    return targets;
}

}
