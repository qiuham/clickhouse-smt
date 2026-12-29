#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/SharedCatalog/SharedCatalogStore.h>

#include <vector>


namespace DB
{

/// An object that would be broken if another one was dropped.
struct CatalogDependent
{
    UUID uuid{};
    /// `database`.`table`
    String name;
    /// What it uses, or why it is not known what it uses.
    String reason;
};

/// Who depends on a table (with its inner tables), or on anything in a database (G23 design 3.9). The dependencies are extracted from the
/// definitions by the same visitors as for the other databases: referential and loading ones. The objects that are dropped together with
/// the given one, and the ones that are dropped already, do not count. If a definition cannot be analyzed, the object is returned as well.
///
/// Knows only what is in the catalog, not the databases that a server has by itself. A dependent that is being created at the same moment
/// is not seen here: it changes the version of what it depends on (CatalogPlan::blockers), so the commit of the DROP fails.
///
/// For the tool, which has no published tables. DROP in SQL asks DatabaseCatalog, which follows the settings of the query and knows the tables
/// of this server as well.
std::vector<CatalogDependent> findCatalogDependents(const ContextPtr & context, const CatalogTargetState & state, const UUID & uuid);

/// Throws HAVE_DEPENDENT_OBJECTS if there are any.
void checkNoCatalogDependents(const ContextPtr & context, const CatalogTargetState & state, const UUID & uuid);

/// What the tool drops: makeCatalogDropTargets after all checks of the dependencies, for a table as well as for a database. A database must
/// also be empty; that is only a rule of the tool. Throws HAVE_DEPENDENT_OBJECTS.
std::vector<CatalogPlan::Target> makeCatalogToolDropTargets(
    const ContextPtr & context, const CatalogTargetState & state, const UUID & uuid, UInt64 drop_delay_seconds, UInt64 now);

}
