#pragma once

#include <Server/StatelessWorker/StatelessWorkerAllocation_fwd.h>

#include <cstddef>


namespace DB
{

/// Leases stateless workers from the discovery service (`stateless_worker_client.discovery_service`,
/// DistributedPlanExecutor.cpp). Not available in this build: Context::getStatelessWorkersProvider() throws.
class StatelessWorkersProvider
{
public:
    virtual ~StatelessWorkersProvider() = default;

    virtual StatelessWorkerAllocationPtr allocate(size_t workers_num) = 0;
};

}
