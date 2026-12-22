#pragma once

#include <Server/StatelessWorker/StatelessWorkerAllocation_fwd.h>
#include <base/types.h>

#include <vector>


namespace DB
{

/// Stateless workers leased from the discovery service for one query (DistributedPlanExecutor.cpp).
/// Never created in this build: StatelessWorkersProvider is not available.
class StatelessWorkerAllocation
{
public:
    struct Endpoint
    {
        String host;
        UInt16 port = 0;
    };

    virtual ~StatelessWorkerAllocation() = default;

    virtual std::vector<Endpoint> getEndpoints() const = 0;
};

}
