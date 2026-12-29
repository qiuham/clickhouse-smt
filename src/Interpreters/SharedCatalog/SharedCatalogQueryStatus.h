#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/DistributedQueryStatusSource.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <QueryPipeline/BlockIO.h>

#include <map>
#include <string_view>
#include <vector>


namespace DB
{

/// For the messages of a query that does not wait any longer.
inline constexpr std::string_view CATALOG_QUERY_IS_COMMITTED
    = "The query was committed to the Shared Catalog, all servers will apply it, and it does not have to be repeated";

/// Throws if the query is killed, is out of time, or if the refresh that has sent it is cancelled. `hint` is added to the message.
void throwIfCatalogQueryIsCancelled(const ContextPtr & context, std::string_view hint);

/// How far a server is with a query (G23 design 3.12).
enum class CatalogQueryState : UInt8 { Waiting, Finished, Failed };
/// The other objects of the server do not matter.
CatalogQueryState getCatalogQueryState(const CatalogReplicaStatus & status, Int32 version);

/** Waits until the other servers have applied a committed query, as ReplicatedDatabaseQueryStatusSource: the same columns, the same meaning
  * of `distributed_ddl_output_mode` and `distributed_ddl_task_timeout`. The status of a server that is not ready in time is NULL with
  * `null_status_on_timeout`, as for ON CLUSTER. It looks at the versions that the servers have reached instead of the
  * tasks of a queue.
  */
class SharedCatalogQueryStatusSource final : public DistributedQueryStatusSource
{
public:
    /// `uuids` are the objects that must be available after the query.
    SharedCatalogQueryStatusSource(
        SharedCatalogConnectionPtr connection_, Int32 version_, std::vector<UUID> uuids_, ContextPtr context_, const Strings & replicas);

    String getName() const override { return "SharedCatalogQueryStatus"; }

    Chunk generate() override;

protected:
    ExecutionStatus checkStatus(const String & host_id) override;
    Chunk generateChunkWithUnfinishedHosts() const override;
    Strings getNodesToWait() override { return {}; }
    Chunk handleTimeoutExceeded() override;
    Chunk stopWaitingOfflineHosts() override { return handleTimeoutExceeded(); }
    void handleNonZeroStatusCode(const ExecutionStatus & status, const String & host_id) override;
    void fillHostStatus(const String & host_id, const ExecutionStatus & status, MutableColumns & columns) override;

private:
    static Block getSampleBlock(const ContextPtr & query_context);
    void readStatuses();

    const SharedCatalogConnectionPtr connection;
    const Int32 version;
    const std::vector<UUID> uuids;
    std::map<String, CatalogReplicaStatus> statuses;
};

/// The answer to a query that was committed as `version` and is applied on this server. Nothing if it must not wait for the others.
BlockIO getSharedCatalogQueryStatus(
    const SharedCatalogConnectionPtr & connection, Int32 version, const std::vector<UUID> & uuids, const ContextPtr & context);

}
