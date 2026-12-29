#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>

#include <Databases/DatabaseShared.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>

#include <algorithm>
#include <array>

#include <fmt/ranges.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

constexpr std::array<std::string_view, 3> EXTERNAL_DATABASE_ENGINES{"PostgreSQL", "MySQL", "DataLakeCatalog"};

constexpr std::array<std::string_view, 8> SHARED_MERGE_TREE_KINDS{
    "", "Replacing", "Summing", "Aggregating", "Collapsing", "VersionedCollapsing", "Coalescing", "Graphite"};

constexpr std::array<std::string_view, 18> ALLOWED_ENGINES{
    "View", "MaterializedView", "TimeSeries", "Dictionary", "Null", "Merge", "Alias", "GenerateRandom", "Loop",
    "S3", "AzureBlobStorage", "URL", "MySQL", "PostgreSQL", "MongoDB", "Redis", "Memory", "Kafka"};

constexpr std::array<std::string_view, 7> ALLOWED_TABLE_FUNCTIONS{
    "s3", "azureBlobStorage", "url", "mysql", "postgresql", "mongodb", "redis"};

/// With these the offsets are in Keeper, and nobody removes them.
constexpr std::array<std::string_view, 2> KAFKA_KEEPER_SETTINGS{"kafka_keeper_path", "kafka_replica_name"};

bool hasKafkaKeeperSettings(const ASTStorage & storage)
{
    const auto is_keeper_setting = [](std::string_view name)
    {
        return std::ranges::find(KAFKA_KEEPER_SETTINGS, name) != KAFKA_KEEPER_SETTINGS.end();
    };
    if (storage.settings
        && std::ranges::any_of(storage.settings->changes, [&](const auto & change) { return is_keeper_setting(change.name); }))
        return true;

    if (!storage.engine->arguments)
        return false;
    const auto & arguments = storage.engine->arguments->children;
    /// `Kafka(collection, key = value)`.
    for (const auto & argument : arguments)
        if (const auto * function = argument->as<ASTFunction>(); function && function->name == "equals" && function->arguments
            && !function->arguments->children.empty())
            if (const auto * key = function->arguments->children.front()->as<ASTIdentifier>(); key && is_keeper_setting(key->name()))
                return true;
    if (const auto * collection_name = arguments.empty() ? nullptr : arguments.front()->as<ASTIdentifier>())
        if (const auto collection = NamedCollectionFactory::instance().tryGet(collection_name->name()))
            return std::ranges::any_of(KAFKA_KEEPER_SETTINGS, [&](std::string_view key) { return collection->has(String(key)); });
    return false;
}

}

bool hasDatabaseTablesInSharedCatalog(std::string_view engine)
{
    return engine == DatabaseShared::ENGINE_NAME;
}

bool isDatabaseEngineAllowedInSharedCatalog(std::string_view engine)
{
    return hasDatabaseTablesInSharedCatalog(engine)
        || std::ranges::find(EXTERNAL_DATABASE_ENGINES, engine) != EXTERNAL_DATABASE_ENGINES.end();
}

bool isSharedMergeTreeEngine(std::string_view engine)
{
    if (!engine.starts_with("Shared") || !engine.ends_with("MergeTree"))
        return false;
    engine.remove_prefix(std::string_view("Shared").size());
    engine.remove_suffix(std::string_view("MergeTree").size());
    return std::ranges::find(SHARED_MERGE_TREE_KINDS, engine) != SHARED_MERGE_TREE_KINDS.end();
}

bool isTableEngineAllowedInSharedDatabase(std::string_view engine)
{
    return isSharedMergeTreeEngine(engine) || std::ranges::find(ALLOWED_ENGINES, engine) != ALLOWED_ENGINES.end();
}

bool isTableFunctionAllowedInSharedDatabase(std::string_view table_function)
{
    /// Some of them are case-insensitive. A wrong name of the others is refused by the factory.
    return std::ranges::any_of(ALLOWED_TABLE_FUNCTIONS, [&](std::string_view allowed)
    {
        return equalsCaseInsensitive(allowed, table_function);
    });
}

String getTableEngineName(const ASTCreateQuery & create)
{
    if (create.is_dictionary)
        return "Dictionary";
    if (create.is_materialized_view)
        return "MaterializedView";
    if (create.is_window_view)
        return "WindowView";
    if (create.is_ordinary_view)
        return "View";
    if (create.as_table_function)
    {
        const auto * function = create.as_table_function->as<ASTFunction>();
        return function ? function->name : String();
    }
    return create.storage && create.storage->engine ? create.storage->engine->name : String();
}

std::optional<String> findReasonTableIsNotAllowedInSharedDatabase(const ASTCreateQuery & create)
{
    const String engine = getTableEngineName(create);
    if (create.as_table_function)
    {
        if (isTableFunctionAllowedInSharedDatabase(engine))
            return std::nullopt;
        return fmt::format("Table function `{}` cannot be used to create a table in a Shared database. Allowed table functions: {}",
            engine, fmt::join(ALLOWED_TABLE_FUNCTIONS, ", "));
    }

    if (!isTableEngineAllowedInSharedDatabase(engine))
        return fmt::format("Table engine `{}` is not supported in a Shared database. Allowed engines: Shared*MergeTree, {}. "
            "Use an Atomic or a Replicated database for other engines", engine, fmt::join(ALLOWED_ENGINES, ", "));

    /// Before anything is begun, although every inner table is checked by itself as well.
    if (create.targets)
        for (const auto * inner_storage : create.targets->getInnerEngines())
            if (inner_storage->engine && !isTableEngineAllowedInSharedDatabase(inner_storage->engine->name))
                return fmt::format("Table engine `{}` of an inner table is not supported in a Shared database. Allowed engines: Shared*MergeTree, {}",
                    inner_storage->engine->name, fmt::join(ALLOWED_ENGINES, ", "));

    if (engine == "Kafka" && hasKafkaKeeperSettings(*create.storage))
        return "Table engine `Kafka` that keeps its offsets in Keeper is not supported in a Shared database";
    return std::nullopt;
}

void checkTableIsAllowedInSharedDatabase(const ASTCreateQuery & create)
{
    if (getTableEngineName(create).empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The engine of the table is not specified");
    if (const auto reason = findReasonTableIsNotAllowedInSharedDatabase(create))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{}", *reason);
}

}
