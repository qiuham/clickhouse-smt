#pragma once

#include <Storages/SharedMergeTree/MergeMutateIntention.h>
#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/MutateTask.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/TableLockHolder.h>
#include <Common/ProfileEvents.h>

#include <map>
#include <optional>


namespace DB
{

class StorageSharedMergeTree;

/** Executes a claimed merge and publishes its result (design 5.5): the merged part is written as a temporary part, renamed
  * once to the result name (never over an existing directory), and published by one multi together with its file nodes:
  * the removal of the intention and of the source records (as the instances and versions after the lock), the result record
  * (with `merged_by = <intention id>` and `attempt = <id of this attempt>`), a batch of `outdated_parts` with the sources,
  * the check of the metadata version the merge used, and the notifications. When the outcome is unknown, the result record
  * with this attempt id decides; the intention still being the same instance means "not committed, send again".
  */
/// For a part mutation (intention type `mutate`) the same steps with MutateTask, and the commit also checks the versions of the
/// mutation entries it applies (a KILL changes them) and the instance of the partition (design 5.7).
class SharedMergeTreeMergeMutateTask : public IExecutableTask
{
public:
    SharedMergeTreeMergeMutateTask(StorageSharedMergeTree & storage_, ClaimedIntentionPtr claimed_, IExecutableTask::TaskResultCallback task_result_callback_);
    ~SharedMergeTreeMergeMutateTask() override;

    /// Gives the claimed merge back (before the task is scheduled).
    ClaimedIntentionPtr takeClaimed();

    bool executeStep() override;
    void onCompleted() override;
    StorageID getStorageID() const override;
    Priority getPriority() const override { return priority; }
    String getQueryId() const override;
    void cancel() noexcept override;

    /// Why the last exception of this task left the result surely not committed, for the synchronous OPTIMIZE (stateless fix
    /// plan item 14): set only right before the throws below, never from an error code or a message. `None` for any other
    /// exception (an unknown outcome included).
    enum class NotCommittedReason : uint8_t
    {
        None,
        IntentionLost,      /// The commit multi failed on the check of this task's own intention (taken over or removed).
        AlreadyCovered,     /// The result directory exists or the result is covered by an active part (published by another executor).
        StructureChanged,   /// A source part is newer than the structure of this replica (prepare(), as MergeFromLogEntryTask).
    };
    NotCommittedReason getNotCommittedReason() const { return not_committed_reason; }

private:
    void prepare();
    void commit();
    void writePartLog(const ExecutionStatus & status, const MergeTreeData::DataPartPtr & part);

    enum class State : uint8_t
    {
        NEED_PREPARE,
        NEED_EXECUTE,
        NEED_COMMIT,
        SUCCESS,
    };

    StorageSharedMergeTree & storage;
    ClaimedIntentionPtr claimed;
    IExecutableTask::TaskResultCallback task_result_callback;
    State state = State::NEED_PREPARE;
    Priority priority;
    String query_id;

    StorageMetadataPtr metadata_snapshot;
    TableLockHolder table_lock_holder;
    ContextMutablePtr task_context;
    std::unique_ptr<MergeListEntry> merge_list_entry;
    MergeTaskPtr merge_task;
    /// A part mutation (design 5.7): the task, the entries the commit checks (path, version), and the instance of the
    /// partition they apply to.
    MutateTaskPtr mutate_task;
    std::vector<std::pair<String, int32_t>> mutation_entries;
    Strings mutation_ids;
    int64_t mutation_partition_instance = 0;
    std::unique_ptr<Stopwatch> stopwatch;
    /// As MergePlainMergeTreeTask / ReplicatedMergeMutateTaskBase: the counters of this task (ProfileEventsScope in
    /// executeStep) and the projection merge times, written to `part_log`; one `part_log` record per task.
    ProfileEvents::Counters profile_counters;
    std::map<String, UInt64> projections_merge_time;
    bool part_log_written = false;
    NotCommittedReason not_committed_reason = NotCommittedReason::None;
    /// A part mutation in progress here (system.mutations parts_in_progress_names, plan item 19): registered when prepare()
    /// succeeds, unregistered once on any exit (the commit unregisters it after the result is in the local set).
    std::optional<UInt64> part_in_progress;
    void unregisterPartInProgress() noexcept;
};

}
