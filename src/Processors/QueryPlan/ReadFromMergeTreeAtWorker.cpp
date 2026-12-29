#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Processors/QueryPlan/ReadFromMergeTreeAtWorker.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

bool ReadFromMergeTreeAtWorker::canCreateFrom(const ReadFromMergeTree &)
{
    return false;
}

std::unique_ptr<ReadFromMergeTreeAtWorker> ReadFromMergeTreeAtWorker::createFrom(ReadFromMergeTree &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Reading MergeTree tables at stateless workers is not supported in this build");
}

Strings ReadFromMergeTreeAtWorker::getShardsForDistributedRead() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Reading MergeTree tables at stateless workers is not supported in this build");
}

}

#endif
