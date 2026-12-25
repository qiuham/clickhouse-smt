#pragma once

#include <Parsers/IAST_fwd.h>
#include <base/types.h>

#include <vector>


namespace DB
{

/// ON CLUSTER for the databases of the Shared Catalog (G23 design 3.14). A query of the catalog is executed once and applied by all servers, so
/// the clause is redundant. It must not be sent to the servers: every one of them would commit the query once more.

/// Whose is a database that a query names.
enum class CatalogDatabaseOwner : UInt8
{
    Catalog,
    Other,
    Missing,   /// This server does not have it.
};

struct CatalogNamedDatabase
{
    String name;
    CatalogDatabaseOwner owner = CatalogDatabaseOwner::Missing;
};

/// The names of all databases that the query works with. Not the new name of RENAME DATABASE, which must not exist, and nothing for CREATE
/// DATABASE, which is decided by the engine. Empty for the queries that are not about a database, and for temporary tables.
std::vector<String> getDatabasesOfOnClusterQuery(const ASTPtr & query, const String & current_database);

/// Whether the clause must be removed and the query given to the catalog. If not, the query has nothing to do with the catalog. Throws
/// BAD_ARGUMENTS if it is partly about the catalog, or names another cluster.
bool shouldRemoveOnCluster(const String & cluster, const String & catalog_cluster, const std::vector<CatalogNamedDatabase> & databases);

/// The cluster of the catalog, or the one of all replica groups.
bool isClusterOfCatalog(const String & cluster, const String & catalog_cluster);

}
