#pragma once

#include <Core/Types.h>
#include <Core/UUID.h>
#include <base/defines.h>

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <vector>


namespace DB
{

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;
struct SharedCatalogSnapshot;

/** PURE LOGIC ONLY: it is not connected to the execution of any query, and there is no setting that turns it on. U8 of the G23 design is not
  * approved. Only the unit tests call it.
  *
  * The parts of "a query waits until the other servers have what it reads" (G23 design 3.13).
  *
  * What can never be known from the query tree: the tables of the table functions that are not resolved to a table before the execution, the
  * dictionaries that are found by a name that is calculated, and the tables that a view reads. A query does not wait for them.
  */

/// The tables of the catalog that the analyzed query names, also in its subqueries. Sorted, each one once.
std::vector<UUID> collectCatalogTablesOfQuery(const QueryTreeNodePtr & query_tree, const SharedCatalogSnapshot & snapshot);

/// What is known about the versions that the servers have reached. A version does not become smaller, except when a server is restarted: until
/// it is ready again it opens no ports.
class CatalogReplicaVersions
{
public:
    /// The versions of the servers by one request to Keeper. A server that is not registered is not in the answer. May throw, e.g. if the query
    /// is killed.
    using Read = std::function<std::map<String, Int32>(const Strings & replicas)>;

    /// Waits until all of them have reached `required_version`, at most `timeout_ms`. Returns the ones that have not. Does not call `read` if it
    /// is known already that they have.
    Strings wait(Int32 required_version, const Strings & replicas, UInt64 timeout_ms, const Read & read);

private:
    Strings findBehind(Int32 required_version, const Strings & replicas) const;

    mutable std::mutex mutex;
    std::map<String, Int32> versions TSA_GUARDED_BY(mutex);
};

}
