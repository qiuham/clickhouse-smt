#pragma once

#include <Processors/QueryPlan/ISourceStep.h>

#include <memory>


namespace DB
{

class ReadFromMergeTree;

/// Reading of a MergeTree table by a stateless worker from the parts shipped to it (makeDistributed.cpp).
/// Not supported in this build: canCreateFrom() is false, so a distributed plan reads such tables at full replicas,
/// as the build without `CLICKHOUSE_CLOUD` does.
class ReadFromMergeTreeAtWorker : public ISourceStep
{
public:
    static bool canCreateFrom(const ReadFromMergeTree & read_from_merge_tree);
    static std::unique_ptr<ReadFromMergeTreeAtWorker> createFrom(ReadFromMergeTree & read_from_merge_tree);

    Strings getShardsForDistributedRead() const;

private:
    ReadFromMergeTreeAtWorker() = delete;
};

}
