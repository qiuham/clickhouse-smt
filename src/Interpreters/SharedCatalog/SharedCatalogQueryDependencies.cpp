#include <Interpreters/SharedCatalog/SharedCatalogQueryDependencies.h>

#if CLICKHOUSE_CLOUD

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Core/QualifiedTableName.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalog/SharedCatalogQueryVersions.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#include <Interpreters/StorageID.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageMerge.h>
#include <Storages/StorageView.h>
#include <TableFunctions/ITableFunction.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <optional>
#include <tuple>
#include <unordered_set>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsBool shared_catalog_wait_for_replicas;
}

namespace
{

class CatalogDependencyCollector
{
public:
    explicit CatalogDependencyCollector(const ContextPtr & context_) : context(context_)
    {
        std::tie(snapshot, names) = DatabaseCatalog::instance().getSharedCatalogSnapshotAndNames(context);
    }

    void addQueryTree(const QueryTreeNodePtr & root)
    {
        if (!snapshot)
            return;
        /// All children, not only the FROM of every subquery: there are tables in IN and in scalar subqueries as well.
        std::unordered_set<const IQueryTreeNode *> visited;
        QueryTreeNodes nodes{root};
        while (!nodes.empty())
        {
            const auto node = std::move(nodes.back());
            nodes.pop_back();
            if (!node || !visited.insert(node.get()).second)
                continue;
            if (const auto * table = node->as<TableNode>())
                addStorage(table->getStorage());
            else if (const auto * table_function = node->as<TableFunctionNode>())
            {
                addStorage(table_function->getStorage());
                if (table_function->getTableFunctionName() == "dictionary")
                    addNameArgument(table_function->getArguments().getNodes());
            }
            else if (const auto * function = node->as<FunctionNode>(); function && hasNameArgument(function->getFunctionName()))
                addNameArgument(function->getArguments().getNodes());
            else if (const auto * constant = node->as<ConstantNode>(); constant && constant->hasSourceExpression())
                nodes.push_back(constant->getSourceExpression());   /// Not a child. It may be sent to the other servers instead of the value.
            const auto & children = node->getChildren();
            nodes.insert(nodes.end(), children.begin(), children.end());
        }
    }

    void addQuery(const ASTPtr & query, const String & default_database)
    {
        if (!snapshot || !query)
            return;
        visit(*query, default_database, /*local_names=*/ {});
    }

    /// Returns whether there is such a table.
    bool addTable(StorageID table_id, const String & default_database)
    {
        if (!snapshot || table_id.table_name.empty())
            return false;
        if (table_id.database_name.empty())
            table_id.database_name = default_database;
        if (const auto uuid = tryGetUUID(table_id))
        {
            const auto * object = snapshot->tryGet(*uuid);
            if (object)
            {
                addObject(*object);
                addStorage(object->storage);
            }
            else
                requireVersion(snapshot->versions.version);
            return true;
        }
        /// Without a connection to the other system: only the database is in the catalog.
        if (addExternalDatabase(table_id.database_name))
            return true;
        /// A view of this server may read the tables of the catalog.
        const auto storage = DatabaseCatalog::instance().tryGetTable(table_id, context);
        addStorage(storage);
        return storage != nullptr;
    }

    const std::optional<CatalogWaitRequirement> & getResult() const { return result; }

private:
    static bool hasNameArgument(const String & function_name) { return functionIsDictGet(function_name) || functionIsJoinGet(function_name); }

    void requireVersion(Int32 version)
    {
        if (!result)
            result.emplace();
        result->version = std::max(result->version, version);
    }

    /// The version of the last change of the object, or of the database, which gives it its name.
    void addObject(const SharedCatalogPublishedObject & published)
    {
        const auto get_version = [&](const CatalogObject & object)
        {
            return object.commit_version ? object.commit_version : snapshot->versions.version;
        };
        const auto & object = *published.object;
        requireVersion(get_version(object));
        result->uuids.insert(object.identity.uuid);
        /// If a server could not make the database, or has not made it yet, it cannot use its tables. It reports only the database then.
        if (const auto * database = snapshot->tryGet(object.record.parent_uuid))
        {
            requireVersion(get_version(*database->object));
            result->uuids.insert(database->object->identity.uuid);
        }
    }

    /// A database of the catalog whose tables are not in it (MySQL and others). Returns false for the other databases.
    bool addExternalDatabase(const String & database_name)
    {
        const auto database = names->databases.find(database_name);
        if (database == names->databases.end() || names->tables.contains(database->second))
            return false;
        if (const auto * object = snapshot->tryGet(database->second))
            addObject(*object);
        else
            requireVersion(snapshot->versions.version);   /// The names of the query can be older than the snapshot.
        return true;
    }

    /// By the names that the query uses for all its tables.
    std::optional<UUID> tryGetUUID(const StorageID & table_id) const
    {
        if (table_id.hasUUID() && snapshot->tryGet(table_id.uuid))
            return table_id.uuid;
        const auto database = names->databases.find(table_id.database_name);
        return database == names->databases.end() ? std::nullopt : names->tryGetTable(database->second, table_id.table_name);
    }

    void addStorage(const StoragePtr & storage)
    {
        /// Two Merge tables may read each other.
        if (!storage || !storages.insert(storage).second)
            return;
        checkStackSize();

        const auto table_id = storage->getStorageID();
        if (const auto uuid = tryGetUUID(table_id))
        {
            if (const auto * object = snapshot->tryGet(*uuid))
                addObject(*object);
            else
                requireVersion(snapshot->versions.version);   /// Dropped since the query has found it.
            addColumnDefaults(*storage, table_id.database_name);
        }
        else if (addExternalDatabase(table_id.database_name))
            return;

        if (typeid_cast<const StorageView *>(storage.get()))
        {
            const auto metadata = storage->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
            const bool is_table_function = table_id.database_name == ITableFunction::getDatabaseName();
            addQuery(metadata->getSelectQuery().inner_query, is_table_function ? context->getCurrentDatabase() : table_id.database_name);
        }
        else if (const auto * view = typeid_cast<const StorageMaterializedView *>(storage.get()))
            addTable(view->getTargetTableId(), table_id.database_name);
        else if (const auto * alias = typeid_cast<const StorageAlias *>(storage.get()))
            addStorage(alias->tryGetTargetTable());
        else if (const auto * merge = typeid_cast<const StorageMerge *>(storage.get()))
            merge->hasChildTable([this](const StoragePtr & table)
            {
                addStorage(table);
                return false;   /// All of them.
            });
    }

    /// They are calculated where the table is read: ALIAS, and DEFAULT and MATERIALIZED for the parts without the column.
    void addColumnDefaults(const IStorage & storage, const String & database_name)
    {
        const auto metadata = storage.getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
        for (const auto & column : metadata->getColumns())
            if (const auto & expression = column.default_desc.expression)
                visit(*expression, database_name, /*local_names=*/ {});
    }

    /// Returns whether there is such a table.
    bool addName(const String & name, const String & default_database)
    {
        const auto table = QualifiedTableName::tryParseFromString(name);
        return table && addTable(StorageID{table->database, table->table}, default_database);
    }

    /// The name is calculated for every row, so it can be any object: the servers must have everything that this one has. Which of the objects
    /// must be usable there is not known.
    void addUnknownName() { requireVersion(snapshot->versions.version); }

    /// The first argument is the name of a dictionary or of a table.
    void addNameArgument(const QueryTreeNodes & arguments)
    {
        if (arguments.empty())
            return;
        const auto & argument = arguments.front();
        if (const auto * constant = argument->as<ConstantNode>())
        {
            if (const auto value = constant->getValue(); value.getType() == Field::Types::String)
            {
                if (!addName(value.safeGet<String>(), context->getCurrentDatabase()))
                    addUnknownName();
            }
        }
        else if (const auto * identifier = argument->as<IdentifierNode>())
        {
            if (!addName(identifier->getIdentifier().getFullName(), context->getCurrentDatabase()))
                addUnknownName();
        }
        else
            addUnknownName();
    }

    void addNameArgument(const ASTFunction & function, const String & default_database)
    {
        if (!function.arguments || function.arguments->children.empty())
            return;
        const auto & argument = function.arguments->children.front();
        if (const auto * table = argument->as<ASTTableIdentifier>())
            addTable(table->getTableId(), default_database);
        else if (const auto * identifier = argument->as<ASTIdentifier>())
        {
            /// Not a name of an object: a column or an alias.
            if (!addName(identifier->name(), default_database))
                addUnknownName();
        }
        else if (const auto * literal = argument->as<ASTLiteral>())
        {
            if (literal->value.getType() == Field::Types::String)
                addName(literal->value.safeGet<String>(), default_database);
        }
        else
            addUnknownName();
    }

    void addTableIdentifier(const IAST & ast, const String & default_database, const std::unordered_set<String> & local_names)
    {
        const auto * identifier = dynamic_cast<const ASTIdentifier *>(&ast);
        if (!identifier || identifier->isParam() || (identifier->isShort() && local_names.contains(identifier->name())))
            return;
        if (const auto * table = ast.as<ASTTableIdentifier>())
            addTable(table->getTableId(), default_database);
        else if (const auto created = identifier->createTable())
            addTable(created->getTableId(), default_database);
    }

    void visit(const IAST & ast, const String & default_database, const std::unordered_set<String> & local_names)
    {
        checkStackSize();
        if (const auto * select = ast.as<ASTSelectQuery>(); select && select->with())
        {
            visitSelectWithLocalNames(*select, default_database, local_names);
            return;
        }
        if (const auto * table = ast.as<ASTTableExpression>())
        {
            if (table->database_and_table_name)
                addTableIdentifier(*table->database_and_table_name, default_database, local_names);
        }
        else if (const auto * function = ast.as<ASTFunction>())
        {
            if (function->name == "merge")
                addMergeFunction(*function);
            else if (function->name == "dictionary" || hasNameArgument(function->name))
                addNameArgument(*function, default_database);
            else if (functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
                addTableIdentifier(*function->arguments->children.back(), default_database, local_names);
        }
        for (const auto & child : ast.children)
            visit(*child, default_database, local_names);
    }

    /// A name from WITH hides a table only in its own SELECT and inside of it, and only after its definition, as in ApplyWithSubqueryVisitor. For the
    /// other SELECTs of a UNION, ApplyWithGlobalVisitor has already copied what they see.
    void visitSelectWithLocalNames(const ASTSelectQuery & select, const String & default_database, const std::unordered_set<String> & outer_names)
    {
        std::unordered_set<String> local_names;
        if (context->getSettingsRef()[Setting::enable_global_with_statement])
            local_names = outer_names;
        const auto with = select.with();
        for (const auto & child : with->children)
        {
            visit(*child, default_database, local_names);
            if (const auto * element = child->as<ASTWithElement>())
                local_names.insert(element->name);
        }
        for (const auto & child : select.children)
            if (child != with)
                visit(*child, default_database, local_names);
    }

    void addMergeFunction(const ASTFunction & function)
    {
        try
        {
            if (context->hasQueryContext())
                addStorage(context->getQueryContext()->executeTableFunction(function.clone()));
        }
        catch (...)
        {
            /// The query says so itself if it is wrong; or it is in a view, whose definer may do more than the user.
            tryLogCurrentException(
                getLogger("SharedCatalogQueryDependencies"), "The tables of the function `merge` are not known", LogsLevel::debug);
            requireVersion(snapshot->versions.version);
        }
    }

    const ContextPtr context;
    boost::shared_ptr<const SharedCatalogSnapshot> snapshot;
    std::shared_ptr<const SharedCatalogNames> names;
    /// They stay alive, so that an address does not mean two of them.
    std::unordered_set<StoragePtr> storages;
    std::optional<CatalogWaitRequirement> result;
};

template <typename Collect>
bool requireCatalogObjects(const ContextPtr & context, const Collect & collect)
{
    const auto state = context->getSharedCatalogQueryWaitState();
    if (!state)
        return false;
    CatalogDependencyCollector collector(context);
    collect(collector);
    if (!collector.getResult())
        return false;
    state->require(*collector.getResult());
    return true;
}

}

void beginCatalogWaitOfQuery(const ContextMutablePtr & context)
{
    if (!context->getSettingsRef()[Setting::shared_catalog_wait_for_replicas] || !SharedDatabaseCatalog::initialized()
        || context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY || context->getSharedCatalogQueryWaitState())
        return;
    auto state = std::make_shared<SharedCatalogQueryWaitState>();
    /// One for the whole query: its interpreters share the time, and what gets only the context of the query finds the state as well.
    if (context->hasQueryContext())
        state = context->getQueryContext()->keepSharedCatalogQueryWaitState(std::move(state));
    context->setSharedCatalogQueryWaitState(std::move(state));
}

bool requireCatalogObjectsOfQuery(const ContextPtr & context, const QueryTreeNodePtr & query_tree)
{
    return requireCatalogObjects(context, [&](auto & collector) { collector.addQueryTree(query_tree); });
}

bool requireCatalogObjectsOfQuery(const ContextPtr & context, const ASTPtr & query)
{
    return requireCatalogObjects(context, [&](auto & collector) { collector.addQuery(query, context->getCurrentDatabase()); });
}

bool requireCatalogTable(const ContextPtr & context, const StorageID & table_id)
{
    return requireCatalogObjects(context, [&](auto & collector) { collector.addTable(table_id, context->getCurrentDatabase()); });
}

}

#endif
