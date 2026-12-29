#pragma once

#include <Common/AggregatedMetrics.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Types.h>
#include <Common/Logger.h>

#include <atomic>
#include <mutex>
#include <vector>


namespace CurrentMetrics
{
    extern const Metric CoordinatedMergesWorkerAssignedMerges;
}

namespace DB
{

class StorageSharedMergeTree;

/** Way B of the merges (design 5.5), the worker side: asks the merge coordinator for merges every
  * `shared_merge_tree_merge_worker_regular_timeout_ms`, or after `..._fast_timeout_ms` when something just happened (it got
  * merges, a merge ended, the coordinator changed), and claims them in Keeper as way A does (the claim decides). It reports
  * the outcome of every assignment in its next request. Events `CoordinatedMergesMergeWorker*`,
  * `CoordinatedMergesMergeAssignmentRequest*`; metric `CoordinatedMergesWorkerAssignedMerges` (the assignments of the last
  * answer, [inferred]).
  */
class MergeWorker
{
public:
    explicit MergeWorker(StorageSharedMergeTree & storage_);

    void start();
    void stop();
    /// Asks again soon (`fast_timeout_ms`).
    void triggerFast();

private:
    void run();

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;

    /// Outcomes for the coordinator of `outcomes_term`, sent with the next request.
    std::mutex outcomes_mutex;
    int64_t outcomes_term = 0;
    Strings claimed;
    Strings failed;
    /// G09: the assignments refused because a source was merged here recently, with the remaining postpone window.
    std::vector<MergeAssignmentRequest::PostponedAssignment> postponed;

    AggregatedMetrics::GlobalSum reported_assigned{CurrentMetrics::CoordinatedMergesWorkerAssignedMerges};
};

}
