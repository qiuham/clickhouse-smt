#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogReplica.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>
#include <Core/Types.h>
#include <Core/UUID.h>

#include <functional>
#include <memory>
#include <vector>


namespace DB
{

/// The third step of the start of a server (G23 design 4.8): checks Keeper, creates the root if it is not there, registers the replica and
/// reads the whole state. Nothing is published yet, so the conflicts below can still stop the server. Throws if the catalog is unavailable:
/// the server must not start then. Returns the UUID of the catalog.
UUID startSharedCatalog(
    const CatalogSession & session, CatalogReplica & replica, CatalogStateFetcher & fetcher, const std::function<bool()> & is_cancelled);

/// A database in `metadata/*.sql` of this server.
struct CatalogLocalDatabase
{
    String name;
    /// Nil if it has none.
    UUID uuid{};
};

/// All of them except the predefined ones, without loading anything.
std::vector<CatalogLocalDatabase> readCatalogLocalDatabases(const ContextPtr & context);

/// The databases of this server that have the same name or the same UUID as something in the catalog. If there are any, the server must
/// not start: neither of the two can be chosen.
std::vector<String> findCatalogLocalConflicts(const std::vector<CatalogLocalDatabase> & local_databases, const CatalogTargetState & state);

enum class CatalogDefaultDatabaseSource : UInt8
{
    Local,
    Catalog,
    /// There is none: create it in the catalog. If another server does it at the same time, the name is taken, and it is the one of the catalog.
    CreateInCatalog,
};

/// After findCatalogLocalConflicts, so it is not in both places.
CatalogDefaultDatabaseSource chooseCatalogDefaultDatabase(
    const String & default_database_name, const std::vector<CatalogLocalDatabase> & local_databases, const CatalogTargetState & state);

}
