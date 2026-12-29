#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

#include <memory>


/** What a query needs from the Shared Catalog, for `shared_catalog_wait_for_replicas` (SharedCatalogQueryVersions.h): the objects of the catalog that
  * it reads, wherever they are in it, also behind views, `Merge`, aliases, `merge()`, and the functions of dictionaries.
  *
  * Not found: a dictionary or a table whose name is calculated for every row, and what a DEFAULT expression of a table uses. The query works as
  * without the setting then.
  */
namespace DB
{

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;
struct StorageID;

/// If the setting is on, and the query is not a part of a query of another server. `context` is the one of the query itself.
void beginCatalogWaitOfQuery(const ContextMutablePtr & context);

/// Add what they need to the state of the query, if there is one. Return whether they need anything of the catalog.
bool requireCatalogObjectsOfQuery(const ContextPtr & context, const QueryTreeNodePtr & query_tree);
/// `query`: a SELECT that is not analyzed, or a table function.
bool requireCatalogObjectsOfQuery(const ContextPtr & context, const ASTPtr & query);
bool requireCatalogTable(const ContextPtr & context, const StorageID & table_id);

}

#endif
