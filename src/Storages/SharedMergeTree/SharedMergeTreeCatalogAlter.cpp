#include <Storages/StorageSharedMergeTree.h>

#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalogDDL.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/SharedMergeTree/SharedCatalogTable.h>
#include <Storages/SharedMergeTree/SharedMergeTreeWriteBarrier.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <filesystem>

namespace fs = std::filesystem;


/** The part of ALTER that only a table of a Shared database has (G23 design 3.10). The query (alterImpl) writes the structure and the definition
  * by one multi and changes nothing in memory. Two writers do that afterwards on every server, each one its own fields, both under the lock of
  * ALTER and over the metadata that is there at that moment:
  *
  *   applyStructure              the columns, keys, indices, projections, TTL, constraints and their version, from the nodes of the table;
  *   tryApplyCatalogDefinition   the settings and the comment, from the definition in the catalog.
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

ASTPtr makeSettings(SettingsChanges changes)
{
    auto settings = make_intrusive<ASTSetQuery>();
    settings->is_standalone = false;
    settings->changes = std::move(changes);
    return settings;
}

}

ISharedCatalogAlter * StorageSharedMergeTree::getCatalogAlter(const ContextPtr & query_context) const
{
    if (!catalog_table)
        return nullptr;
    const auto ddl = query_context->getSharedCatalogDDL();
    if (!ddl || !ddl->table_alter || ddl->table_alter->getTableUUID() != getStorageID().uuid)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is altered outside of a query of the Shared Catalog", getStorageID().getNameForLogs());
    return ddl->table_alter.get();
}

bool StorageSharedMergeTree::changesSharedStructure(const AlterCommands & commands)
{
    /// The comment of a column is in the node `columns`, as opposed to the one of the table.
    return !std::ranges::all_of(
        commands, [](const AlterCommand & command) { return command.isSettingsAlter() || command.type == AlterCommand::COMMENT_TABLE; });
}

bool StorageSharedMergeTree::isCatalogRefused(Coordination::Error code, const Coordination::Responses & responses, size_t begin)
{
    return Coordination::isUserError(code) && !responses.empty() && zkutil::getFailedOpIndex(code, responses) >= begin;
}

Coordination::Responses StorageSharedMergeTree::getCatalogResponses(const Coordination::Responses & responses, size_t begin)
{
    return Coordination::Responses(responses.begin() + begin, responses.end());
}

void StorageSharedMergeTree::throwCatalogAlterNotApplied(Coordination::Error code) const
{
    throw Exception(ErrorCodes::ABORTED,
        "The connection to Keeper was lost during ALTER of table {} ({}). It was not applied. You can retry this error",
        getStorageID().getNameForLogs(), code);
}

void StorageSharedMergeTree::checkCatalogAgrees(
    ISharedCatalogAlter & catalog_alter, const zkutil::ZooKeeperPtr & zookeeper, bool is_table_committed)
{
    if (catalog_alter.findOutcome(zookeeper) != is_table_committed)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "ALTER was {} according to the nodes of the table, but not according to the Shared Catalog. Both are written by one multi",
            is_table_committed ? "committed" : "not committed");
}

void StorageSharedMergeTree::commitCatalogDefinition(
    ISharedCatalogAlter & catalog_alter, const StorageInMemoryMetadata & new_metadata, Int32 metadata_version, const ContextPtr & query_context)
{
    while (true)
    {
        if (shutdown_called || shutdown_prepared_called || partial_shutdown_event.tryWait(0))
            throw Exception(ErrorCodes::ABORTED, "Cannot assign alter because shutdown called");
        const auto zookeeper = getZooKeeper();
        /// The definition has the columns as well: they must be the current ones.
        Coordination::Requests ops{zkutil::makeCheckRequest(fs::path(zookeeper_path) / "metadata", metadata_version)};
        const size_t catalog_begin = ops.size();
        const auto definition = catalog_alter.makeRequests(new_metadata, query_context);
        ops.insert(ops.end(), definition.begin(), definition.end());

        Coordination::Responses responses;
        auto code = Coordination::Error::ZOK;
        try
        {
            code = tryFencedMulti(zookeeper, getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            code = e.code;
        }

        if (code == Coordination::Error::ZOK)
        {
            catalog_alter.onCommitted(getCatalogResponses(responses, catalog_begin));
            return;
        }
        if (Coordination::isHardwareError(code))
        {
            LOG_WARNING(log, "The answer to ALTER of the definition was lost ({})", code);
            fenceLostSession(zookeeper, code);
            bool is_committed = false;
            try
            {
                /// The table itself has nothing that could tell.
                is_committed = catalog_alter.findOutcome(getZooKeeperAfterFence());
            }
            catch (const Coordination::Exception & e)
            {
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                    "The answer of Keeper to ALTER was lost, and it is not possible to find out whether it was applied: {}", e.message());
            }
            if (!is_committed)
                throwCatalogAlterNotApplied(code);
            return;
        }
        if (isCatalogRefused(code, responses, catalog_begin))
        {
            catalog_alter.onRefused(code, getCatalogResponses(responses, catalog_begin));
            continue;
        }
        if (code == Coordination::Error::ZBADVERSION)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                "Metadata on replica is not up to date with common metadata in Zookeeper. "
                "It means that this replica still not applied some of previous alters. You can retry this error");
        zkutil::KeeperMultiException::check(code, ops, responses);
    }
}

bool StorageSharedMergeTree::tryApplyCatalogDefinition(const ASTCreateQuery & definition, const Poco::Timespan & lock_timeout)
{
    auto alter_lock = tryLockForAlter(lock_timeout);
    if (!alter_lock)
        return false;

    const ASTPtr settings
        = makeSettings(definition.storage && definition.storage->settings ? definition.storage->settings->changes : SettingsChanges{});
    const String comment = definition.comment ? definition.comment->as<const ASTLiteral &>().value.safeGet<String>() : String();

    /// Not what anybody has read before the lock.
    const auto old_metadata = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    const Int32 metadata_version = old_metadata->getMetadataVersion();
    /// No settings at all and an empty list are the same.
    const ASTPtr & old_settings = old_metadata->settings_changes;
    const bool are_settings_changed
        = (old_settings ? old_settings->formatWithSecretsOneLine() : String()) != settings->formatWithSecretsOneLine();
    if (!are_settings_changed)
    {
        if (old_metadata->comment != comment)
        {
            StorageInMemoryMetadata new_metadata = *old_metadata;
            new_metadata.setComment(comment);
            setInMemoryMetadata(new_metadata);
        }
        return true;
    }

    /// Whatever can fail goes first. The settings after the change, as in checkAlterIsPossible.
    auto future_settings = getDefaultSettings();
    future_settings->applyChanges(settings->as<const ASTSetQuery &>().changes, getContext(), /*is_loading_from_existing_metadata=*/ true);
    completeSettings(*future_settings, /*check_storage_policy=*/ false);
    StorageInMemoryMetadata future_metadata = *old_metadata;
    future_metadata.setSettingsChanges(settings);
    recalculateImplicitStatistics(future_metadata, *future_settings);

    const ASTPtr settings_to_restore = old_settings ? old_settings->clone() : makeSettings({});
    changeSettings(settings, *alter_lock);
    try
    {
        const auto current_metadata = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
        if (current_metadata->getMetadataVersion() != metadata_version)
            throw Exception(ErrorCodes::ABORTED, "The structure of table {} was changed without the lock of ALTER", getStorageID().getNameForLogs());
        /// changeSettings has changed also what the indices take from the settings.
        StorageInMemoryMetadata new_metadata = *current_metadata;
        new_metadata.columns = future_metadata.columns;
        new_metadata.setComment(comment);
        setInMemoryMetadata(new_metadata);
        onSettingsChanged();
    }
    catch (...)
    {
        /// Otherwise the next attempt would find nothing to change.
        try
        {
            changeSettings(settings_to_restore, *alter_lock, /*run_sanity_checks=*/ false);
            setInMemoryMetadata(*old_metadata);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot restore the settings");
        }
        throw;
    }
    LOG_DEBUG(log, "Applied the settings and the comment of the definition in the Shared Catalog");
    return true;
}

}
