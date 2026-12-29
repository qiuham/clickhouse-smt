#include <Interpreters/SharedCatalog/SharedCatalogAlter.h>

#include <Access/DefinerDependencies.h>
#include <Core/Settings.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseShared.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/Context.h>
#include <Interpreters/SharedCatalog/SharedCatalogDDL.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/MaterializedView/RefreshSettings.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>

#include <Poco/Timespan.h>

#include <algorithm>
#include <array>
#include <string_view>
#include <utility>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_query_size;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_IS_PROHIBITED;
    extern const int QUERY_IS_TOO_LARGE;
}

namespace
{

/// Their IStorage::alter changes nothing but the metadata.
constexpr std::array<std::string_view, 4> METADATA_ONLY_ENGINES{"View", "MaterializedView", "Null", "Merge"};

bool hasOnlyMetadata(const CatalogRecord & record)
{
    return std::ranges::find(METADATA_ONLY_ENGINES, record.engine) != METADATA_ONLY_ENGINES.end();
}

/// The names do not matter.
ASTPtr parseDefinition(const CatalogRecord & record, const String & definition)
{
    CatalogRecord other = record;
    other.create_query = definition;
    return parseCatalogDefinition(other, "_");
}

String getComment(const ASTCreateQuery & create)
{
    return create.comment ? create.comment->as<const ASTLiteral &>().value.safeGet<String>() : String();
}

SettingsChanges getSettings(const ASTCreateQuery & create)
{
    return create.storage && create.storage->settings ? create.storage->settings->changes : SettingsChanges{};
}

SettingsChanges getRefreshSettings(const StorageInMemoryMetadata & metadata)
{
    const auto * strategy = metadata.refresh ? metadata.refresh->as<ASTRefreshStrategy>() : nullptr;
    return strategy && strategy->settings ? strategy->settings->changes : SettingsChanges{};
}

String formatWithoutSettingsAndComment(const ASTPtr & definition)
{
    const auto ast = definition->clone();
    auto & create = ast->as<ASTCreateQuery &>();
    if (create.comment)
        create.reset(create.comment);
    if (create.storage && create.storage->settings)
        create.storage->reset(create.storage->settings);
    return ast->formatWithSecretsOneLine();
}

/// The settings and the comment apart, because the engines apply the settings only if there is nothing else in the ALTER. All settings
/// together: what is between two valid definitions may be not valid.
std::vector<AlterCommands> makeSettingsAndCommentAlters(const ASTCreateQuery & old_create, const ASTCreateQuery & new_create)
{
    std::vector<AlterCommands> alters;
    AlterCommands settings;
    const auto old_settings = getSettings(old_create);
    const auto new_settings = getSettings(new_create);

    AlterCommand modify;
    modify.type = AlterCommand::MODIFY_SETTING;
    for (const auto & change : new_settings)
        if (const auto * old_value = old_settings.tryGet(change.name); !old_value || *old_value != change.value)
            modify.settings_changes.push_back(change);
    if (!modify.settings_changes.empty())
        settings.push_back(std::move(modify));

    AlterCommand reset;
    reset.type = AlterCommand::RESET_SETTING;
    for (const auto & change : old_settings)
        if (!new_settings.tryGet(change.name))
            reset.settings_resets.insert(change.name);
    if (!reset.settings_resets.empty())
        settings.push_back(std::move(reset));
    if (!settings.empty())
        alters.push_back(std::move(settings));

    if (getComment(old_create) != getComment(new_create))
    {
        AlterCommand comment;
        comment.type = AlterCommand::COMMENT_TABLE;
        comment.comment = getComment(new_create);
        alters.emplace_back().push_back(std::move(comment));
    }
    return alters;
}

/// Under the lock of ALTER, as everybody who changes the metadata.
void takeMetadataOfNewObject(const StoragePtr & table, const ASTCreateQuery & create, const ContextMutablePtr & replay_context)
{
    auto ddl = std::make_shared<SharedCatalogDDL>(*replay_context->getSharedCatalogDDL());
    ddl->is_for_metadata_only = true;
    auto metadata_context = Context::createCopy(replay_context);
    metadata_context->setSharedCatalogDDL(std::move(ddl));
    /// Never started and never visible. Its constructor registers the definer by the UUID, which is right for the old object as well.
    const auto new_object = createTableFromAST(
        create, create.getDatabase(), DatabaseShared::getDataPathOfTable(create), metadata_context, LoadingStrictnessLevel::SECONDARY_CREATE).second;
    const auto metadata = new_object->getInMemoryMetadataPtr(replay_context, /*bypass_metadata_cache=*/ true);
    if (metadata->sql_security_type != SQLSecurityType::DEFINER)
        DefinerDependencies::instance().removeDependencies(table->getStorageID());
    if (auto * view = typeid_cast<StorageMaterializedView *>(table.get()))
        view->applyCatalogMetadata(*metadata);
    else
        table->setInMemoryMetadata(*metadata);
}

}

void checkCatalogAlterIsSupported(const ASTAlterQuery & alter)
{
    if (alter.on_local_group)
    {
        checkReplicaGroupSettingsAlterSyntax(alter);
        return;
    }
    const bool is_database = alter.alter_object == ASTAlterQuery::AlterObjectType::DATABASE;
    for (const auto & child : alter.command_list->children)
    {
        const auto command = AlterCommand::parse(child->as<ASTAlterCommand>());
        if (!command)
            throw Exception(ErrorCodes::QUERY_IS_PROHIBITED,
                "For Shared databases it's not allowed to execute ALTERs of different types in single query");
        if (is_database && command->type != AlterCommand::MODIFY_DATABASE_COMMENT)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only the comment of a database of the Shared Catalog can be changed");
    }
}

bool canUpdateCatalogObjectInPlace(const CatalogRecord & old_record, const CatalogRecord & new_record)
{
    if (old_record.kind != new_record.kind || old_record.engine != new_record.engine)
        return false;
    /// A database has only a name and a comment. The structure of a SharedMergeTree table follows Keeper by itself.
    if (old_record.isDatabase() || isSharedMergeTreeEngine(old_record.engine) || old_record.create_query == new_record.create_query)
        return true;

    const auto old_definition = parseDefinition(old_record, old_record.create_query);
    const auto new_definition = parseDefinition(new_record, new_record.create_query);
    if (hasOnlyMetadata(old_record))
    {
        /// A refresh task cannot appear, disappear, or begin to work in another way (RefreshTask::checkAlterIsPossible).
        const auto * old_strategy = old_definition->as<const ASTCreateQuery &>().refresh_strategy;
        const auto * new_strategy = new_definition->as<const ASTCreateQuery &>().refresh_strategy;
        return (!old_strategy && !new_strategy) || (old_strategy && new_strategy && old_strategy->append == new_strategy->append);
    }
    return formatWithoutSettingsAndComment(old_definition) == formatWithoutSettingsAndComment(new_definition);
}

bool alignCatalogTable(
    const StoragePtr & table, const CatalogRecord & record, const String & old_definition, const String & database_name,
    const ContextMutablePtr & replay_context, const Poco::Timespan & lock_timeout)
{
    const auto new_ast = parseCatalogDefinition(record, database_name);
    const auto & new_create = new_ast->as<const ASTCreateQuery &>();
    if (auto * shared_merge_tree = typeid_cast<StorageSharedMergeTree *>(table.get()))
        return shared_merge_tree->tryApplyCatalogDefinition(
            new_create, replay_context->getSharedCatalogDDL()->getReplicaGroupSettings(table->getStorageID().uuid), lock_timeout);

    auto alter_lock = table->tryLockForAlter(lock_timeout);
    if (!alter_lock)
        return false;
    const auto local_group_settings = replay_context->getSharedCatalogDDL()->getReplicaGroupSettings(table->getStorageID().uuid);
    if (auto * materialized_view = typeid_cast<StorageMaterializedView *>(table.get()); materialized_view && record.create_query == old_definition)
    {
        /// Only the overrides of this replica group changed: the view and its running refresh stay.
        materialized_view->applyCatalogLocalGroupSettings(local_group_settings, /*apply=*/ true);
        return true;
    }
    if (hasOnlyMetadata(record))
    {
        /// Before the definition: a new schedule is considered at once, and must not start a refresh that the group does not allow any more.
        auto * materialized_view = typeid_cast<StorageMaterializedView *>(table.get());
        if (materialized_view)
            materialized_view->applyCatalogLocalGroupSettings(local_group_settings, /*apply=*/ false);
        takeMetadataOfNewObject(table, new_create, replay_context);
        /// If the definition has the same schedule as before, nothing has applied them yet.
        if (materialized_view)
            materialized_view->applyCatalogLocalGroupSettings(local_group_settings, /*apply=*/ true);
        return true;
    }

    const auto old_ast = parseDefinition(record, old_definition);
    for (auto & commands : makeSettingsAndCommentAlters(old_ast->as<const ASTCreateQuery &>(), new_create))
    {
        const auto metadata = table->getInMemoryMetadataPtr(replay_context, /*bypass_metadata_cache=*/ true);
        commands.prepare(*metadata);
        /// It writes nothing: DatabaseShared::alterTable knows by the context that the definition is there already.
        table->alter(commands, replay_context, *alter_lock);
    }
    return true;
}

std::optional<CatalogRecord> alterReplicaGroupSettings(
    const CatalogRecord & record, const String & group, const ASTAlterQuery & alter, const ContextPtr & context)
{
    const bool is_merge_tree = isSharedMergeTreeEngine(record.engine);
    const bool is_refreshable_view = !is_merge_tree && isRefreshableMaterializedViewRecord(record);
    if (!is_merge_tree && !is_refreshable_view)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "ALTER ... ON LOCAL GROUP is supported only for SharedMergeTree tables and refreshable materialized views in Shared databases, "
            "but `{}` has engine {}", record.name, record.engine);

    const auto parsed = parseReplicaGroupSettingsAlter(
        alter, is_merge_tree ? ReplicaGroupSettingsKind::MergeTree : ReplicaGroupSettingsKind::Refresh);
    const auto old_settings = getSettingsOfReplicaGroup(record.group_settings, group);
    const auto new_settings = applyReplicaGroupSettingsAlter(old_settings, parsed);
    if (serializeSettingsOfReplicaGroup(old_settings) == serializeSettingsOfReplicaGroup(new_settings))
        return std::nullopt;

    if (is_merge_tree)
    {
        const auto definition = parseDefinition(record, record.create_query);
        const auto definition_settings = getSettings(definition->as<const ASTCreateQuery &>());
        /// As every ALTER of settings (MergeTreeData::checkAlterIsPossible).
        const auto old_table_settings
            = StorageSharedMergeTree::makeCatalogTableSettings(overrideByReplicaGroupSettings(definition_settings, old_settings), context);
        const auto new_table_settings
            = StorageSharedMergeTree::makeCatalogTableSettings(overrideByReplicaGroupSettings(definition_settings, new_settings), context);
        context->checkMergeTreeSettingsConstraints(*old_table_settings, new_table_settings->changesFrom(*old_table_settings));
        StorageSharedMergeTree::checkCatalogTableSettings(definition_settings, ReplicaGroupSettings{{group, new_settings}}, context);
    }
    else
    {
        /// Throws for an unknown setting or a value of a wrong type.
        RefreshSettings{}.applyChanges(new_settings);
    }

    CatalogRecord result = record;
    if (new_settings.empty())
        result.group_settings.erase(group);
    else
        result.group_settings[group] = new_settings;
    return result;
}

void checkReplicaGroupSettingsOfRefreshedTable(const CatalogRecord & record, const ContextPtr & context)
{
    if (!isSharedMergeTreeEngine(record.engine) || record.group_settings.empty())
        return;
    try
    {
        const auto definition = parseDefinition(record, record.create_query);
        StorageSharedMergeTree::checkCatalogTableSettings(getSettings(definition->as<const ASTCreateQuery &>()), record.group_settings, context);
    }
    catch (const Exception & e)
    {
        throw Exception(ErrorCodes::ABORTED,
            "The settings of the target table `{}` were changed during the refresh, the new table cannot replace it: {}", record.name, e.message());
    }
}

String getCatalogComment(const CatalogRecord & record)
{
    return getComment(parseDefinition(record, record.create_query)->as<const ASTCreateQuery &>());
}

String makeAlteredCatalogDefinition(
    const CatalogRecord & record, const String & database_name, const StorageInMemoryMetadata & new_metadata, const ContextPtr & context)
{
    /// As DatabaseOrdinary::alterTable.
    const auto ast = parseCatalogDefinition(record, database_name);
    applyMetadataChangesToCreateQuery(ast, new_metadata, context, /*validate_new_create_query=*/ true);
    String definition = getObjectDefinitionFromCreateQuery(ast);
    const size_t max_query_size = context->getSettingsRef()[Setting::max_query_size];
    if (max_query_size && definition.size() > max_query_size)
        throw Exception(ErrorCodes::QUERY_IS_TOO_LARGE,
            "The resulting metadata of table `{}` ({} bytes) would exceed max_query_size ({}), which would make the table unloadable. "
            "Reduce the number of columns or increase max_query_size", record.name, definition.size(), max_query_size);
    return definition;
}

CatalogRecord CatalogTableAlter::makeNewRecord(const StorageInMemoryMetadata & new_metadata, const ContextPtr & context) const
{
    CatalogRecord record = table.record;
    record.create_query = makeAlteredCatalogDefinition(record, database_name, new_metadata, context);
    /// The servers would have to drop the table and make it again, and could lose its data.
    if (!canUpdateCatalogObjectInPlace(table.record, record))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This ALTER of a table with engine {} is not supported in a Shared database", record.engine);
    /// Of all groups, also of the ones that this server is not in: their servers could not follow the definition. Nobody can change the settings
    /// of a group meanwhile: they are in the same record.
    if (isSharedMergeTreeEngine(record.engine))
        StorageSharedMergeTree::checkCatalogTableSettings(
            new_metadata.settings_changes ? new_metadata.settings_changes->as<const ASTSetQuery &>().changes : SettingsChanges{},
            record.group_settings, context);
    else if (!record.group_settings.empty())
        checkRefreshSettingsInReplicaGroups(getRefreshSettings(new_metadata), record.group_settings);
    return record;
}

void CatalogTableAlter::commit(const StorageInMemoryMetadata & new_metadata, const ContextPtr & context)
{
    if (committed_version)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is altered twice by the same query", getTableUUID());
    committed_version = store->commit(make_plan(makeNewRecord(new_metadata, context))).version;
}

Coordination::Requests CatalogTableAlter::makeRequests(const StorageInMemoryMetadata & new_metadata, const ContextPtr & context)
{
    if (committed_version)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is altered twice by the same query", getTableUUID());
    auto record = makeNewRecord(new_metadata, context);
    if (!plan)
        plan = make_plan(std::move(record));
    else
    {
        /// The references may have been read again. Another attempt is another operation.
        plan->operation_id = UUIDHelpers::generateV4();
        plan->targets.front().after = std::move(record);
    }
    sent = store->buildCommit(*plan);
    return sent->requests;
}

void CatalogTableAlter::onCommitted(const Coordination::Responses & responses)
{
    committed_version = CatalogStore::getCommittedVersion(sent.value(), responses);
}

void CatalogTableAlter::onRefused(Coordination::Error code, const Coordination::Responses & responses)
{
    store->handleRefusal(plan.value(), sent.value(), code, responses, retries++);
}

bool CatalogTableAlter::findOutcome(const zkutil::ZooKeeperPtr & zookeeper)
{
    zookeeper->sync(catalog_path);
    committed_version = store->findCommit(zookeeper, sent.value().operation_id, plan.value().history_seq);
    return committed_version.has_value();
}

}
