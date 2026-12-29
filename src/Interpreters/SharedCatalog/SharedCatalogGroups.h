#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/SharedCatalog/SharedCatalogStore.h>

#include <ctime>
#include <optional>
#include <string_view>
#include <vector>


namespace DB
{

/// A main object and its inner tables with the role Target are a group: they are in the same stage, which is changed by one commit
/// (G23 design 5.7). The temporary table of a refresh exists only while the main object is Created, and leaves the group before anything
/// else happens to it. It is in the database of the target of the view, which may be another one than that of the view. Everything here is calculated from one state of the catalog, nothing is read or written.

/// Throws BAD_ARGUMENTS with the name of the main object if the table is an inner one: only the whole group can be dropped, detached or brought
/// back. Must come before the other checks of the query, otherwise they complain about something that the user cannot do anyway.
/// `main_object` is by `main_uuid` of the record. If it does not exist, the group is broken, and this is the only way to get rid of the table.
void checkIsNotCatalogInnerTable(const CatalogObject & object, const CatalogObjectPtr & main_object, std::string_view what);

/// The targets of DROP of a table with its whole group, or of a database (its tables follow it later). Throws if the object cannot be
/// dropped by itself. `drop_delay_seconds` is how long UNDROP is possible.
std::vector<CatalogPlan::Target> makeCatalogDropTargets(
    const CatalogTargetState & state, const UUID & uuid, UInt64 drop_delay_seconds, UInt64 now);

/// DETACH. The names stay taken.
std::vector<CatalogPlan::Target> makeCatalogDetachTargets(const CatalogTargetState & state, const UUID & uuid, UInt64 now);

/// The detached table with the name, an inner one as well. nullptr if there is none.
CatalogObjectPtr findDetachedCatalogTable(const CatalogTargetState & state, const UUID & database_uuid, const String & table_name);
/// ATTACH of a detached table with its whole group, which must be complete.
std::vector<CatalogPlan::Target> makeCatalogAttachTargets(const CatalogTargetState & state, const UUID & uuid);

/// What UNDROP can bring back without a UUID.
std::vector<CatalogObjectPtr> findCatalogUndropCandidates(
    const CatalogTargetState & state, const UUID & database_uuid, const String & table_name);
/// The candidate that was dropped last: `drop_time` is in seconds, so it is the one with the greatest `mzxid`. `stats` are of the records in
/// Keeper now, nullopt if there is none. A record that was changed since is not a candidate any more: the removal of an old table that has
/// just begun would make it the newest one. nullopt: nothing is left.
std::optional<UUID> chooseCatalogUndropCandidate(
    const std::vector<CatalogObjectPtr> & candidates, const std::vector<std::optional<Coordination::Stat>> & stats);
/// Throws UNKNOWN_TABLE if it cannot be brought back any more, or if it is not the table `table_name` of the database.
std::vector<CatalogPlan::Target> makeCatalogUndropTargets(
    const CatalogTargetState & state, const UUID & database_uuid, const String & table_name, const UUID & uuid);

/// RENAME of a table. To another database it goes together with its inner tables, whose names depend only on its UUID.
std::vector<CatalogPlan::Target> makeCatalogRenameTargets(
    const CatalogTargetState & state, const UUID & uuid, const UUID & new_database_uuid, const String & new_name);
/// EXCHANGE of two tables: the names, and the databases with the inner tables if they are different.
std::vector<CatalogPlan::Target> makeCatalogExchangeTargets(const CatalogTargetState & state, const UUID & first, const UUID & second);

/// The refresh task of `view_uuid` works with its temporary table, which the user cannot do. All of them throw ABORTED if the table is not the
/// temporary one of this view (any more).
/// The end of a refresh: the temporary table gets the name `new_name` in its database, and the table that has it now, if there is one, becomes the
/// temporary one. The new target of a view with TO is an ordinary table, otherwise it is the inner table of the view.
std::vector<CatalogPlan::Target> makeCatalogRefreshExchangeTargets(
    const CatalogTargetState & state, const UUID & view_uuid, const UUID & refresh_uuid, const String & new_name);
/// DROP of the temporary table.
CatalogPlan::Target makeCatalogRefreshDropTarget(
    const CatalogTargetState & state, const UUID & view_uuid, const UUID & refresh_uuid, UInt64 drop_delay_seconds, UInt64 now);
/// All temporary tables of the view. There may be some after a refresh that was interrupted.
std::vector<UUID> findCatalogRefreshTables(const CatalogTargetState & state, const UUID & view_uuid);

/// The table of CREATE OR REPLACE while it has its temporary name; nullptr if it is dropped, or has another name.
CatalogObjectPtr findCatalogTemporaryTable(const CatalogTargetState & state, const UUID & uuid, const String & temporary_name);

/// Somebody has verified by hand that the shared entity of the object is removed, or belongs to somebody else: its record may be removed (5.3).
/// Also for an object whose removal has stopped before the write barrier (DROP_SCHEDULED, or a table of a database that is being removed): it
/// goes on without the barrier, and cannot be brought back any more. Throws BAD_ARGUMENTS if it is not being removed.
CatalogPlan::Target makeCatalogDataVerifiedTarget(const CatalogTargetState & state, const CatalogObject & object, UInt64 now);

/// For `system.dropped_tables`.
struct CatalogDroppedTable
{
    UUID uuid{};
    String database;
    String name;
    String engine;
    /// When the removal may begin.
    time_t removal_time = 0;
};
/// Without the tables that were never visible, and without the ones that a refresh has replaced: they cannot be brought back.
std::vector<CatalogDroppedTable> listCatalogDroppedTables(const CatalogTargetState & state);

/// A failed creation was never visible, and its objects have no obligations to each other: every one is removed by itself.
bool isFailedCatalogCreation(const CatalogRecord & record);

}
