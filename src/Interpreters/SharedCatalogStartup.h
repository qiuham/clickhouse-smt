#pragma once

#include <Interpreters/SharedCatalogReplica.h>
#include <Interpreters/SharedCatalogState.h>
#include <Interpreters/SharedCatalogStateFetcher.h>
#include <Core/Types.h>
#include <Core/UUID.h>

#include <functional>
#include <memory>
#include <vector>


namespace DB
{

/// S1 gives only these functions, nothing calls them yet. S2 calls them from the start of the server, between the scan of `metadata/*.sql` and
/// loadMetadata, and stops the fetcher at the shutdown; it also publishes the state and writes the version of this replica afterwards.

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
