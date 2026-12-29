#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Interpreters/SharedCatalog/SharedCatalogStore.h>
#include <Storages/IStorage_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogTable.h>

#include <functional>
#include <optional>

namespace Poco
{
class Timespan;
}

namespace DB
{

class ASTAlterQuery;

/** ALTER in a Shared database (G23 design 3.10).
  *
  * The definition is in the record, and a query changes only the record (and the structure of a SharedMergeTree table, by the same commit). Then
  * every server, also this one, makes its objects agree with the new definition: the table is not created again, because meanwhile the queries
  * and the inserts would not find it.
  *
  *   SharedMergeTree                 the columns, keys, indices, projections, TTL and constraints follow Keeper by themselves (applyStructure),
  *                                   and here only the settings, the comment and what depends on the settings are changed;
  *   View, MaterializedView, Null,   have nothing but the metadata in memory, which is taken from a new object that is made for that;
  *   Merge
  *   the others                      support only ALTER of the settings and the comment, which is repeated.
  */

/// Throws if the query is not one ALTER of definitions: other commands are not written into the catalog, and cannot be mixed with these.
void checkCatalogAlterIsSupported(const ASTAlterQuery & alter);

/// Whether an object made from `old_record` can be changed to agree with `new_record`. If not, it is closed and made again.
bool canUpdateCatalogObjectInPlace(const CatalogRecord & old_record, const CatalogRecord & new_record);

/// Changes a table that agrees with `old_definition`. Can be repeated, also if the ALTER was executed by this very table: the result is the
/// same. Returns false if it could not get the lock of ALTER in time. `replay_context` is as for the creation by the record.
bool alignCatalogTable(
    const StoragePtr & table, const CatalogRecord & record, const String & old_definition, const String & database_name,
    const ContextMutablePtr & replay_context, const Poco::Timespan & lock_timeout);

/// The record of a table after ALTER ... ON LOCAL GROUP by a user of `context`, nullopt if it stays as it is. Throws if the table is not a
/// SharedMergeTree table or a refreshable materialized view, or if the group could not work with the settings.
std::optional<CatalogRecord> alterReplicaGroupSettings(
    const CatalogRecord & record, const String & group, const ASTAlterQuery & alter, const ContextPtr & context);

/// The table that a refresh has made gets the settings of the replica groups from the table it replaces, but its definition may be older than they
/// are. Throws ABORTED if a group could not work with both: another attempt of the refresh takes the new definition.
void checkReplicaGroupSettingsOfRefreshedTable(const CatalogRecord & record, const ContextPtr & context);

/// The comment in the definition of a table or a database.
String getCatalogComment(const CatalogRecord & record);

/// The definition of a table with another structure, settings or comment. Throws if it could not be loaded.
String makeAlteredCatalogDefinition(
    const CatalogRecord & record, const String & database_name, const StorageInMemoryMetadata & new_metadata, const ContextPtr & context);

/// One ALTER of a table: writes its new definition. The table is known as it was before the query has read its metadata, so whoever has
/// changed it since makes the commit fail.
class CatalogTableAlter final : public ISharedCatalogAlter
{
public:
    /// Checks the new record against the published state, and makes a plan with it.
    using MakePlan = std::function<CatalogPlan(CatalogRecord new_record)>;

    CatalogTableAlter(std::shared_ptr<const CatalogStore> store_, String catalog_path_, CatalogObject table_, String database_name_, MakePlan make_plan_)
        : store(std::move(store_)), catalog_path(std::move(catalog_path_)), table(std::move(table_))
        , database_name(std::move(database_name_)), make_plan(std::move(make_plan_))
    {
    }

    const UUID & getTableUUID() const { return table.identity.uuid; }

    /// For a table that has no requests of its own: the whole commit.
    void commit(const StorageInMemoryMetadata & new_metadata, const ContextPtr & context);

    Coordination::Requests makeRequests(const StorageInMemoryMetadata & new_metadata, const ContextPtr & context) override;
    void onCommitted(const Coordination::Responses & responses) override;
    void onRefused(Coordination::Error code, const Coordination::Responses & responses) override;
    bool findOutcome(const zkutil::ZooKeeperPtr & zookeeper) override;

    /// The version of the catalog that has the change; nullopt if it is not committed.
    std::optional<Int32> getCommittedVersion() const { return committed_version; }

private:
    CatalogRecord makeNewRecord(const StorageInMemoryMetadata & new_metadata, const ContextPtr & context) const;

    const std::shared_ptr<const CatalogStore> store;
    /// To see everything with a new session.
    const String catalog_path;
    const CatalogObject table;
    const String database_name;
    const MakePlan make_plan;

    std::optional<CatalogPlan> plan;
    /// Of the last attempt.
    std::optional<CatalogCommit> sent;
    size_t retries = 0;
    std::optional<Int32> committed_version;
};

}
