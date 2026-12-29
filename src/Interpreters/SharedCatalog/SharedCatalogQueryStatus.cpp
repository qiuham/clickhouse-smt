#include <Interpreters/SharedCatalog/SharedCatalogQueryStatus.h>

#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/SharedCatalog/SharedCatalogDDL.h>
#include <Processors/Sinks/EmptySink.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <algorithm>
#include <utility>


namespace DB
{

namespace Setting
{
    extern const SettingsDistributedDDLOutputMode distributed_ddl_output_mode;
    extern const SettingsInt64 distributed_ddl_task_timeout;
}

namespace ErrorCodes
{
    extern const int ASYNC_LOAD_FAILED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

bool isUnfinishedStatusNull(const ContextPtr & context)
{
    const auto output_mode = context->getSettingsRef()[Setting::distributed_ddl_output_mode];
    return output_mode == DistributedDDLOutputMode::NULL_STATUS_ON_TIMEOUT
        || output_mode == DistributedDDLOutputMode::NULL_STATUS_ON_TIMEOUT_ONLY_ACTIVE;
}

}

void throwIfCatalogQueryIsCancelled(const ContextPtr & context, std::string_view hint)
{
    try
    {
        if (const auto query_status = context->getProcessListElementSafe())
            query_status->throwIfKilled();
        if (context->getDDLQueryCancellation().stop_requested())
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The query was cancelled");
    }
    catch (Exception & e)
    {
        if (!hint.empty())
            e.addMessage(String(hint));
        throw;
    }
}

CatalogQueryState getCatalogQueryState(const CatalogReplicaStatus & status, Int32 version)
{
    if (status.version < version)
        return CatalogQueryState::Waiting;
    if (status.error)
        return CatalogQueryState::Failed;
    return status.is_pending ? CatalogQueryState::Waiting : CatalogQueryState::Finished;
}

SharedCatalogQueryStatusSource::SharedCatalogQueryStatusSource(
    SharedCatalogConnectionPtr connection_, Int32 version_, std::vector<UUID> uuids_, ContextPtr context_, const Strings & replicas)
    : DistributedQueryStatusSource(
        /*zookeeper_name_=*/ String(zkutil::DEFAULT_ZOOKEEPER_NAME),
        /*zk_node_path=*/ connection_->session->getPaths().uuids(),
        /*zk_replicas_path=*/ connection_->session->getPaths().replicas(),
        std::make_shared<const Block>(getSampleBlock(context_)),
        context_,
        replicas,
        "SharedCatalogQueryStatusSource")
    , connection(std::move(connection_))
    , version(version_)
    , uuids(std::move(uuids_))
{
}

Block SharedCatalogQueryStatusSource::getSampleBlock(const ContextPtr & query_context)
{
    DataTypePtr status_type = getStatusEnum();
    if (isUnfinishedStatusNull(query_context))
        status_type = std::make_shared<DataTypeNullable>(status_type);
    /// As ReplicatedDatabaseQueryStatusSource::getSampleBlock.
    return Block{
        {std::make_shared<DataTypeString>(), "shard"},
        {std::make_shared<DataTypeString>(), "replica"},
        {status_type, "status"},
        {std::make_shared<DataTypeUInt64>(), "num_hosts_remaining"},
        {std::make_shared<DataTypeUInt64>(), "num_hosts_active"},
    };
}

void SharedCatalogQueryStatusSource::readStatuses()
{
    auto retries_ctl = ZooKeeperRetriesControl("SharedCatalogQueryStatusSource", log, getRetriesInfo());
    retries_ctl.retryLoop([&] { statuses = readCatalogReplicaStatuses(connection->session->get(), connection->session->getPaths(), uuids); });

    current_active_hosts.clear();
    NameSet offline;
    for (const auto & host : waiting_hosts)
    {
        const auto it = statuses.find(host);
        if (it == statuses.end() || !it->second.is_active)
            offline.insert(host);
        else if (!finished_hosts.contains(host))
            current_active_hosts.push_back(host);
    }
    /// This server is one of them, so it is not possible that nobody is active, except for a moment when its own session is lost.
    if (only_running_hosts)
        offline_hosts = offline.size() == waiting_hosts.size() ? NameSet{} : std::move(offline);
}

Chunk SharedCatalogQueryStatusSource::generate()
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogQueryStatusSource::generate");
    if (num_hosts_finished >= waiting_hosts.size() || timeout_exceeded)
        return {};

    for (size_t try_number = 0;; ++try_number)
    {
        /// KILL QUERY and the refresh say what has become of the query. The pipeline may also be cancelled without either of them.
        throwIfCatalogQueryIsCancelled(context, CATALOG_QUERY_IS_COMMITTED);
        if (isCancelled())
            return {};
        if (stop_waiting_offline_hosts)
            return stopWaitingOfflineHosts();
        if (timeout_seconds >= 0 && watch.elapsedSeconds() > static_cast<double>(timeout_seconds))
            return handleTimeoutExceeded();
        sleepForMilliseconds(std::min<size_t>(1000, 50 * try_number));

        readStatuses();
        Strings finished_now;
        for (const auto & [host, status] : statuses)
            if (getCatalogQueryState(status, version) != CatalogQueryState::Waiting)
                finished_now.push_back(host);
        /// A server that was forgotten by `remove-replica` meanwhile will never apply anything.
        for (const auto & host : waiting_hosts)
            if (!statuses.contains(host))
                finished_now.push_back(host);
        /// The ones that have joined after the query was committed are not waited for.
        std::erase_if(finished_now, [&](const auto & host) { return !waiting_hosts.contains(host); });
        const auto new_hosts = getNewAndUpdate(finished_now);

        if (only_running_hosts)
            stop_waiting_offline_hosts = std::ranges::all_of(
                waiting_hosts, [&](const auto & host) { return finished_hosts.contains(host) || offline_hosts.contains(host); });
        if (new_hosts.empty())
            continue;

        std::erase_if(current_active_hosts, [&](const auto & host) { return finished_hosts.contains(host); });
        MutableColumns columns = output.getHeader().cloneEmptyColumns();
        for (const auto & host : new_hosts)
        {
            const auto status = checkStatus(host);
            if (status.code != 0)
                handleNonZeroStatusCode(status, host);
            ++num_hosts_finished;
            fillHostStatus(host, status, columns);
        }
        return Chunk(std::move(columns), new_hosts.size());
    }
}

ExecutionStatus SharedCatalogQueryStatusSource::checkStatus(const String & host_id)
{
    const auto it = statuses.find(host_id);
    if (it == statuses.end() || !it->second.error)
        return ExecutionStatus{0};
    return ExecutionStatus{ErrorCodes::ASYNC_LOAD_FAILED, *it->second.error};
}

void SharedCatalogQueryStatusSource::handleNonZeroStatusCode(const ExecutionStatus & status, const String & host_id)
{
    if (!first_exception && context->getSettingsRef()[Setting::distributed_ddl_output_mode] != DistributedDDLOutputMode::NEVER_THROW)
        first_exception = std::make_unique<Exception>(Exception(
            status.code, "{}. But there was an error on server {}, which will try again: {}", CATALOG_QUERY_IS_COMMITTED, host_id, status.message));
}

void SharedCatalogQueryStatusSource::fillHostStatus(const String & host_id, const ExecutionStatus & status, MutableColumns & columns)
{
    size_t num = 0;
    columns[num++]->insert(String(SHARED_CATALOG_SHARD_NAME));
    columns[num++]->insert(host_id);
    columns[num++]->insert(status.code == 0 ? QueryStatus::OK : QueryStatus::UNFINISHED);
    columns[num++]->insert(waiting_hosts.size() - num_hosts_finished);
    columns[num++]->insert(current_active_hosts.size());
}

Chunk SharedCatalogQueryStatusSource::generateChunkWithUnfinishedHosts() const
{
    const bool is_null = isUnfinishedStatusNull(context);
    MutableColumns columns = output.getHeader().cloneEmptyColumns();
    size_t rows = 0;
    for (const auto & host_id : waiting_hosts)
    {
        if (finished_hosts.contains(host_id) || (only_running_hosts && offline_hosts.contains(host_id)))
            continue;
        const auto it = statuses.find(host_id);
        size_t num = 0;
        columns[num++]->insert(String(SHARED_CATALOG_SHARD_NAME));
        columns[num++]->insert(host_id);
        const auto status = it != statuses.end() && it->second.is_active ? QueryStatus::IN_PROGRESS : QueryStatus::QUEUED;
        columns[num++]->insert(is_null ? Field{} : Field{status});
        columns[num++]->insert(waiting_hosts.size() - num_hosts_finished);
        columns[num++]->insert(current_active_hosts.size());
        ++rows;
    }
    return Chunk(std::move(columns), rows);
}

Chunk SharedCatalogQueryStatusSource::handleTimeoutExceeded()
{
    timeout_exceeded = true;

    constexpr auto msg_format = "{}. Version {} is not applied yet on {} of {} servers ({} of them are inactive). "
                                "Was waiting for {:.3f} seconds{}";
    const size_t num_unfinished = waiting_hosts.size() - num_hosts_finished;
    const size_t num_inactive = num_unfinished - std::min(num_unfinished, current_active_hosts.size());
    const auto * reason = stop_waiting_offline_hosts ? "" : ", which is longer than distributed_ddl_task_timeout";

    /// The rows are returned before the exception (DistributedQueryStatusSource::prepare).
    if (throw_on_timeout || (throw_on_timeout_only_active && !stop_waiting_offline_hosts))
    {
        if (!first_exception)
            first_exception = std::make_unique<Exception>(Exception(
                ErrorCodes::TIMEOUT_EXCEEDED, msg_format, CATALOG_QUERY_IS_COMMITTED, version, num_unfinished, waiting_hosts.size(),
                num_inactive, watch.elapsedSeconds(), reason));
    }
    else
        LOG_INFO(log, msg_format, CATALOG_QUERY_IS_COMMITTED, version, num_unfinished, waiting_hosts.size(), num_inactive,
            watch.elapsedSeconds(), reason);
    return generateChunkWithUnfinishedHosts();
}

BlockIO getSharedCatalogQueryStatus(
    const SharedCatalogConnectionPtr & connection, Int32 version, const std::vector<UUID> & uuids, const ContextPtr & context)
{
    BlockIO io;
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::distributed_ddl_task_timeout] == 0)
        return io;

    Strings replicas;
    try
    {
        replicas = connection->session->get()->getChildren(connection->session->getPaths().replicas());
    }
    catch (Exception & e)
    {
        e.addMessage(String(CATALOG_QUERY_IS_COMMITTED));
        throw;
    }
    io.pipeline = QueryPipeline(std::make_shared<SharedCatalogQueryStatusSource>(connection, version, uuids, context, replicas));

    /// As getDDLOnClusterStatus.
    const auto output_mode = settings[Setting::distributed_ddl_output_mode];
    if (output_mode == DistributedDDLOutputMode::NONE || output_mode == DistributedDDLOutputMode::NONE_ONLY_ACTIVE)
        io.pipeline.complete(std::make_shared<EmptySink>(io.pipeline.getSharedHeader()));
    return io;
}

}
