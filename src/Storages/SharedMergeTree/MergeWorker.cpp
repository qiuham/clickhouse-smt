#include <Storages/SharedMergeTree/MergeWorker.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>


namespace ProfileEvents
{
    extern const Event CoordinatedMergesMergeWorkerUpdateCount;
    extern const Event CoordinatedMergesMergeWorkerUpdateMicroseconds;
    extern const Event CoordinatedMergesMergeAssignmentRequest;
    extern const Event CoordinatedMergesMergeAssignmentRequestMicroseconds;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool shared_merge_tree_enable_coordinated_merges;
    extern const MergeTreeSettingsBool shared_merge_tree_disable_merges_and_mutations_assignment;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_merge_worker_fast_timeout_ms;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_merge_worker_regular_timeout_ms;
}

MergeWorker::MergeWorker(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (MergeWorker)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ run(); });
    task->deactivate();
}

void MergeWorker::start()
{
    task->activateAndSchedule();
}

void MergeWorker::stop()
{
    task->deactivate();
    {
        std::lock_guard lock(outcomes_mutex);
        outcomes_term = 0;
        claimed.clear();
        failed.clear();
        postponed.clear();
    }
    reported_assigned.set(0);
}

void MergeWorker::triggerFast()
{
    task->scheduleAfter(storage.getSettings()->operator[](MergeTreeSetting::shared_merge_tree_merge_worker_fast_timeout_ms).totalMilliseconds());
}

void MergeWorker::run()
{
    auto component_guard = Coordination::setCurrentComponent("MergeWorker");
    const auto settings = storage.getSettings();
    const UInt64 regular_ms = (*settings)[MergeTreeSetting::shared_merge_tree_merge_worker_regular_timeout_ms].totalMilliseconds();
    const UInt64 fast_ms = (*settings)[MergeTreeSetting::shared_merge_tree_merge_worker_fast_timeout_ms].totalMilliseconds();
    bool fast = false;
    if (!storage.isCoordinatedMergesTasksActivated() || storage.is_readonly)
    {
        /// The settings may change at any time: the task stays and follows them.
        reported_assigned.set(0);
        task->scheduleAfter(regular_ms);
        return;
    }

    ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeWorkerUpdateCount);
    try
    {
        ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::CoordinatedMergesMergeWorkerUpdateMicroseconds);
        auto zookeeper = storage.getZooKeeper();
        auto leader = MergeCoordinator::findLeader(zookeeper, storage.zookeeper_path);
        if (leader)
        {
            MergeAssignmentRequest request;
            request.term = leader->term;
            request.replica = storage.replica_name;
            request.replica_generation = storage.replica_generation;
            request.capacity = storage.getMaxMergeTasks();
            request.running = storage.getClaimedAndRunningMerges();
            request.accepts = !storage.merger_mutator.merges_blocker.isCancelled() && !storage.isReadonlyBySetting()
                && !(*settings)[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment];
            {
                /// Outcomes are for the coordinator that assigned them; another one never knew them. They are copied: cleared
                /// only once the coordinator answered (a failed request sends them again).
                std::lock_guard lock(outcomes_mutex);
                if (outcomes_term != leader->term)
                {
                    claimed.clear();
                    failed.clear();
                    postponed.clear();
                    outcomes_term = leader->term;
                }
                request.claimed = claimed;
                request.failed = failed;
                request.postponed = postponed;
            }

            MergeAssignmentResponse response;
            {
                ProfileEvents::increment(ProfileEvents::CoordinatedMergesMergeAssignmentRequest);
                ProfileEventTimeIncrement<Microseconds> request_elapsed(ProfileEvents::CoordinatedMergesMergeAssignmentRequestMicroseconds);
                if (leader->replica == storage.replica_name)
                    response = storage.merge_coordinator.handleRequest(request);   /// No loopback HTTP.
                else
                {
                    const fs::path coordinator_path = fs::path(storage.zookeeper_path) / "replicas" / leader->replica;
                    ReplicatedMergeTreeAddress address(zookeeper->get(coordinator_path / "host"));
                    response = SharedMergeTreeMergeCoordinatorEndpoint::ask(storage, coordinator_path, address, request);
                }
            }

            if (!response.is_coordinator || response.term != leader->term)
            {
                LOG_DEBUG(log, "Replica {} is not the merge coordinator of term {} (it answered term {})",
                    leader->replica, leader->term, response.term);
                fast = true;
            }
            else
            {
                {
                    /// Answered: what was sent is known there now.
                    std::lock_guard lock(outcomes_mutex);
                    if (outcomes_term == leader->term)
                    {
                        std::erase_if(claimed, [&](const String & name) { return std::ranges::find(request.claimed, name) != request.claimed.end(); });
                        std::erase_if(failed, [&](const String & name) { return std::ranges::find(request.failed, name) != request.failed.end(); });
                        std::erase_if(postponed, [&](const auto & p)
                        {
                            return std::ranges::any_of(request.postponed, [&](const auto & q) { return q.result_name == p.result_name; });
                        });
                    }
                }
                /// The coordinator may have changed while it answered: assignments of another term are dropped, not claimed.
                /// A late claim would not be wrong (the claim in Keeper checks the sources as for way A, design step 6 report),
                /// only not counted by the new coordinator until it reads the intention.
                bool same_term = false;
                try
                {
                    auto current = MergeCoordinator::findLeader(zookeeper, storage.zookeeper_path);
                    same_term = current && current->term == leader->term;
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Cannot check the term of the merge coordinator");
                }
                Strings now_claimed;
                Strings now_failed;
                std::vector<MergeAssignmentRequest::PostponedAssignment> now_postponed;
                for (const auto & assignment : response.assignments)
                {
                    bool ok = false;
                    if (same_term)
                    {
                        UInt64 remaining_ms = 0;
                        /// G09: an assignment with a source this replica merged recently is refused and reported as postponed
                        /// (mutations are never postponed). Otherwise it is claimed as usual.
                        if (!assignment.isMutation() && storage.merge_selecting_task.remainingPostponeForAssignment(assignment, remaining_ms))
                            now_postponed.push_back({assignment.result_name, remaining_ms});
                        else
                        {
                            try
                            {
                                ok = storage.merge_selecting_task.claimAssigned(assignment);
                            }
                            catch (...)
                            {
                                tryLogCurrentException(log, "Cannot claim assigned merge " + assignment.result_name);
                            }
                        }
                    }
                    if (ok)
                        now_claimed.push_back(assignment.result_name);
                    else if (std::ranges::none_of(now_postponed, [&](const auto & p) { return p.result_name == assignment.result_name; }))
                        now_failed.push_back(assignment.result_name);
                }
                if (!same_term && !response.assignments.empty())
                {
                    LOG_INFO(log, "Dropped {} merges assigned in term {}: the coordinator changed", response.assignments.size(), leader->term);
                    fast = true;
                }
                if (!now_claimed.empty())
                    storage.background_operations_assignee.trigger();
                {
                    std::lock_guard lock(outcomes_mutex);
                    if (outcomes_term == leader->term)
                    {
                        claimed.insert(claimed.end(), now_claimed.begin(), now_claimed.end());
                        failed.insert(failed.end(), now_failed.begin(), now_failed.end());
                        postponed.insert(postponed.end(), now_postponed.begin(), now_postponed.end());
                    }
                }
                reported_assigned.set(static_cast<Int64>(response.assignments.size()));
                fast = fast || !response.assignments.empty();
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to get merges from the merge coordinator");
    }
    task->scheduleAfter(fast ? fast_ms : regular_ms);
}

}
