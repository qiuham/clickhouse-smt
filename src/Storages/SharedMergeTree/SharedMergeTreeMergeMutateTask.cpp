#include <Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ProfileEventsScope.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeMergePartsMovedToOudated;
}

namespace DB
{

namespace FailPoints
{
    extern const char smt_merge_task_sleep_in_prepare[];
    extern const char smt_mutate_task_pause_in_prepare[];
    extern const char smt_commit_merge_mutate_zk_fail_before_op[];
    extern const char smt_commit_merge_mutate_zk_fail_after_op[];
    extern const char smt_commit_merge_change_version_before_op[];
}

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace
{
constexpr size_t MAX_COMMIT_ATTEMPTS = 20;
}

SharedMergeTreeMergeMutateTask::SharedMergeTreeMergeMutateTask(
    StorageSharedMergeTree & storage_, ClaimedIntentionPtr claimed_, IExecutableTask::TaskResultCallback task_result_callback_)
    : storage(storage_)
    , claimed(std::move(claimed_))
    , task_result_callback(std::move(task_result_callback_))
{
    for (const auto & part : claimed->future_part->parts)
        priority.value += part->getBytesOnDisk();
    query_id = storage.getStorageID().getShortName() + "::" + claimed->future_part->name;
    /// Counted while the task exists, however it ends (the executor does not call onCompleted for a failed or cancelled task).
    ++storage.running_merges;
}

SharedMergeTreeMergeMutateTask::~SharedMergeTreeMergeMutateTask()
{
    /// The claimed intention may be released here (Keeper), as in ~MergeFromLogEntryTask.
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMergeMutateTask::~SharedMergeTreeMergeMutateTask");
    unregisterPartInProgress();
    --storage.running_merges;
}

ClaimedIntentionPtr SharedMergeTreeMergeMutateTask::takeClaimed()
{
    return std::move(claimed);
}

StorageID SharedMergeTreeMergeMutateTask::getStorageID() const
{
    return storage.getStorageID();
}

String SharedMergeTreeMergeMutateTask::getQueryId() const
{
    /// Also called by the executor after cancel() and after takeClaimed().
    return query_id;
}

void SharedMergeTreeMergeMutateTask::onCompleted()
{
    task_result_callback(state == State::SUCCESS);
}

void SharedMergeTreeMergeMutateTask::cancel() noexcept
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMergeMutateTask::cancel");
    if (merge_task)
        merge_task->cancel();
    merge_task.reset();
    if (mutate_task)
        mutate_task->cancel();
    mutate_task.reset();
    unregisterPartInProgress();
    /// The intention is released by its holder.
    claimed.reset();
}

void SharedMergeTreeMergeMutateTask::unregisterPartInProgress() noexcept
{
    if (!part_in_progress)
        return;
    storage.mutations.removePartInProgress(*part_in_progress);
    part_in_progress.reset();
    /// A killed entry is finished once no part mutation of it runs here (SharedMergeTreeMutations::updateImpl): the next
    /// round of the updater sees it now, not after its idle period (also after a cancel).
    try
    {
        storage.parts_updater.trigger();
    }
    catch (...)
    {
        tryLogCurrentException(storage.log.load(), "Cannot trigger the parts updater after a part mutation ended");
    }
}

void SharedMergeTreeMergeMutateTask::writePartLog(const ExecutionStatus & status, const MergeTreeData::DataPartPtr & part)
{
    /// One record per task (the failure paths of the commit write it themselves; executeStep writes it for the others).
    part_log_written = true;
    auto profile_counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(profile_counters.getPartiallyAtomicSnapshot());
    storage.writePartLog(claimed->state.intention.isMutation() ? PartLogElement::MUTATE_PART : PartLogElement::MERGE_PARTS, status,
        stopwatch->elapsed(), claimed->future_part->name, part, claimed->future_part->parts, merge_list_entry.get(),
        std::move(profile_counters_snapshot), mutation_ids, projections_merge_time);
}

bool SharedMergeTreeMergeMutateTask::executeStep()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMergeMutateTask::executeStep");
    /// The metrics of this task go to profile_counters (as MergePlainMergeTreeTask, ReplicatedMergeMutateTaskBase).
    ProfileEventsScope profile_events_scope(&profile_counters);
    std::optional<ThreadGroupSwitcher> switcher;
    if (merge_list_entry)
        switcher.emplace((*merge_list_entry)->thread_group, ThreadName::MERGE_MUTATE, /*allow_existing_group*/ true);

    try
    {
        switch (state)
        {
            case State::NEED_PREPARE:
                prepare();
                state = State::NEED_EXECUTE;
                return true;
            case State::NEED_EXECUTE:
                if (mutate_task ? mutate_task->execute() : merge_task->execute())
                    return true;
                state = State::NEED_COMMIT;
                return true;
            case State::NEED_COMMIT:
                commit();
                state = State::SUCCESS;
                return false;
            case State::SUCCESS:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Task with state SUCCESS mustn't be executed again");
        }
    }
    catch (const Exception & e)
    {
        /// A failure after prepare() is written to `part_log` before it reaches the caller (as ReplicatedMergeMutateTaskBase;
        /// 04341 needs the failed MutatePart record queued before the error reaches the client), once per task.
        if (claimed && stopwatch && state != State::NEED_PREPARE && !part_log_written)
        {
            try
            {
                writePartLog(ExecutionStatus::fromCurrentException("", true), nullptr);
            }
            catch (...)
            {
                tryLogCurrentException(storage.log.load(), "Cannot write the part_log record of a failed merge or mutation");
            }
        }
        /// The failure of a part mutation stays in the memory of this replica (system.mutations, design 5.7); a mutation that
        /// was given up (killed, changed, cancelled) is not a failure.
        if (claimed && claimed->state.intention.isMutation() && e.code() != ErrorCodes::ABORTED)
            storage.mutations.noteFailure(mutation_ids, claimed->future_part->name, e.code(), e.message());
        throw;
    }
}

void SharedMergeTreeMergeMutateTask::prepare()
{
    stopwatch = std::make_unique<Stopwatch>();
    const auto & future_part = claimed->future_part;
    const auto & intention = claimed->state.intention;

    /// As rmt_merge_task_sleep_in_prepare in MergeFromLogEntryTask.
    fiu_do_on(FailPoints::smt_merge_task_sleep_in_prepare, { sleepForMilliseconds(3000); });
    /// As rmt_mutate_task_pause_in_prepare in MutateFromLogEntryTask.
    if (intention.isMutation())
        FailPointInjection::pauseFailPoint(FailPoints::smt_mutate_task_pause_in_prepare);

    /// `table_readonly` may have been set since the merge was taken from the queue. Not checked at the commit: a running merge
    /// is finished, as in StorageMergeTree.
    if (storage.merger_mutator.merges_blocker.isCancelled() || storage.isReadonlyBySetting())
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

    auto metadata_handle = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    metadata_snapshot = metadata_handle;

    /// As MergeFromLogEntryTask::prepare and ReplicatedMergeTreeQueue::shouldExecuteLogEntry (MUTATE_PART): a source part made
    /// with a newer structure than this replica has is not merged or mutated here until this replica applies that structure.
    /// The versions are the ones of the source records read with the intention (the commit checks the same records), or of
    /// the local part if a record was not read. The commit does not check `metadata` (design 5.7 item 6): with this rule the
    /// result version (this snapshot) is not lower than any source version.
    {
        const Int32 table_metadata_version = metadata_snapshot->getMetadataVersion();
        for (size_t i = 0; i < intention.sources.size(); ++i)
        {
            std::optional<Int32> part_metadata_version;
            if (i < claimed->state.source_records.size() && !claimed->state.source_records[i].empty())
                part_metadata_version = StorageSharedMergeTree::PartRecord::parse(claimed->state.source_records[i]).metadata_version;
            else
                for (const auto & part : future_part->parts)
                    if (part->name == intention.sources[i].name)
                        part_metadata_version = part->getMetadataVersion();
            if (part_metadata_version && *part_metadata_version > table_metadata_version)
            {
                LOG_DEBUG(storage.log.load(), "Source part metadata version {} is newer then the table metadata version {}. ALTER_METADATA is still in progress.",
                    *part_metadata_version, table_metadata_version);
                not_committed_reason = NotCommittedReason::StructureChanged;
                throw Exception(ErrorCodes::ABORTED, "Not executing {}: source part {} metadata version {} is newer than the table metadata version {}",
                    future_part->name, intention.sources[i].name, *part_metadata_version, table_metadata_version);
            }
        }
    }

    if (intention.isMutation())
    {
        /// The data part of ALTER k runs with the structure of version k exactly (ReplicatedMergeTreeAltersSequence).
        if (intention.alter_version != -1 && intention.alter_version != metadata_snapshot->getMetadataVersion())
            throw Exception(ErrorCodes::ABORTED, "Mutation {} needs the structure of version {}, this replica has {}",
                future_part->name, intention.alter_version, metadata_snapshot->getMetadataVersion());
        auto commands = storage.mutations.getCommandsForPart(future_part->parts.front(), intention.mutation_version);
        if (!commands || commands->commands.empty() || !commands->partition_instance)
            throw Exception(ErrorCodes::ABORTED, "Mutation {} is not needed any more (killed, truncated or another partition instance)",
                future_part->name);
        mutation_entries = std::move(commands->entries);
        mutation_ids = std::move(commands->ids);
        mutation_partition_instance = commands->partition_instance;
        table_lock_holder = storage.lockForShare(RWLockImpl::NO_QUERY, storage.getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
        task_context = Context::createCopy(storage.getContext()->getBackgroundContext());
        task_context->makeQueryContextForMutate(*storage.getSettings());
        task_context->setSetting("ignore_cold_parts_seconds", Field(0));
        task_context->setSetting("prefer_warmed_unmerged_parts_seconds", Field(0));
        task_context->setCurrentQueryId(getQueryId());
        merge_list_entry = storage.getContext()->getMergeList().insert(storage.getStorageID(), future_part, task_context);
        auto reservation = storage.reserveSpace(CompactionStatistics::estimateNeededDiskSpace(future_part->parts, false));
        mutate_task = storage.merger_mutator.mutatePartToTemporaryPart(
            future_part, metadata_snapshot, std::make_shared<MutationCommands>(std::move(commands->commands)), merge_list_entry.get(),
            time(nullptr), task_context, NO_TRANSACTION_PTR, std::move(reservation), table_lock_holder);
        /// Executing from here (plan item 19): the source part and the version it is mutated to (RMT: source_parts.at(0)).
        const auto & source_info = future_part->parts.front()->info;
        part_in_progress = storage.mutations.addPartInProgress(
            source_info.getPartitionId(), future_part->parts.front()->name, source_info.getDataVersion(), intention.mutation_version,
            mutation_partition_instance, mutation_ids);
        return;
    }
    table_lock_holder = storage.lockForShare(RWLockImpl::NO_QUERY, storage.getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);

    task_context = Context::createCopy(storage.getContext()->getBackgroundContext());
    task_context->makeQueryContextForMerge(*storage.getSettings());
    task_context->setSetting("ignore_cold_parts_seconds", Field(0));
    task_context->setSetting("prefer_warmed_unmerged_parts_seconds", Field(0));
    task_context->setCurrentQueryId(getQueryId());

    /// Account a TTL merge right before its entry: the merge list counts it down when the entry goes (as MergeFromLogEntryTask).
    if (isTTLMergeType(future_part->merge_type))
        storage.getContext()->getMergeList().bookMergeWithTTL();
    merge_list_entry = storage.getContext()->getMergeList().insert(storage.getStorageID(), future_part, task_context);
    auto reservation = storage.reserveSpace(CompactionStatistics::estimateNeededDiskSpace(future_part->parts, true));

    merge_task = storage.merger_mutator.mergePartsToTemporaryPart(
        future_part,
        metadata_snapshot,
        merge_list_entry.get(),
        {} /* projection_merge_list_element */,
        table_lock_holder,
        time(nullptr),
        task_context,
        std::move(reservation),
        intention.deduplicate,
        intention.deduplicate_by_columns,
        intention.cleanup,
        storage.merging_params,
        NO_TRANSACTION_PTR);
}

void SharedMergeTreeMergeMutateTask::commit()
{
    auto & intention_state = claimed->state;
    const auto & intention = intention_state.intention;
    const bool is_mutation = intention.isMutation();
    MergeTreeData::MutableDataPartPtr part = is_mutation ? mutate_task->getFuture().get() : merge_task->getFuture().get();
    /// As MergeFromLogEntryTask::finalize: the marks the merge kept in memory go into the caches, here only once the local part
    /// is the published result under its final name (see the end of this function).
    PlainMarksByName cached_marks;
    PlainMarksByName cached_index_marks;
    if (merge_task)
    {
        projections_merge_time = merge_task->grabProjectionsMergeTime();
        cached_marks = merge_task->releaseCachedMarks();
        cached_index_marks = merge_task->releaseCachedIndexMarks();
    }
    part->is_prewarmed = true;
    /// As MutateFromLogEntryTask::finalize (the merge task and the writer do it themselves).
    if (is_mutation)
        part->getDataPartStorage().setPreferredFileOrder(part->getPreferredFileOrder());
    merge_task.reset();
    mutate_task.reset();

    auto write_part_log = [&](const ExecutionStatus & status) { writePartLog(status, part); };

    /// Never over an existing directory (a directory of an older part with this name can still be in the shared tree, or the
    /// executor that took this merge over has already published it). Nothing was sent before the commit below, so on any
    /// failure up to it these objects are surely not committed and are removed. The cache entry is dropped first, as in
    /// the sink.
    auto fail_before_send = [&](int code, const String & reason)
    {
        part->getDataPartStorage().undoTransaction();
        write_part_log(ExecutionStatus(code, reason));
    };
    try
    {
        storage.getSharedDisk()->getMetadataStorage()->invalidateCache(fs::path(storage.getRelativeDataPath()) / part->name);
        part->renameTo(part->name, /*remove_new_dir_if_exists=*/ false);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::DIRECTORY_ALREADY_EXISTS)
        {
            /// Taken over and published by another executor (or an old directory): this merge is not needed (design 5.5).
            fail_before_send(ErrorCodes::ABORTED, "the result directory already exists");
            not_committed_reason = NotCommittedReason::AlreadyCovered;
            throw Exception(ErrorCodes::ABORTED, "Merge {} was not committed: the result directory already exists ({})",
                part->name, e.message());
        }
        fail_before_send(e.code(), e.message());
        throw;
    }

    MergeTreeData::Transaction transaction(storage, NO_TRANSACTION_RAW);
    auto unregister = [&] { if (!transaction.isEmpty()) transaction.rollbackPartsToTemporaryState(); };
    /// The result (or a part covering it) is already here: another executor committed it after a takeover.
    bool added = false;
    try
    {
        added = storage.addPartUnderFinalName(part, transaction);
    }
    catch (const Exception & e)
    {
        unregister();
        fail_before_send(e.code(), e.message());
        throw;
    }
    if (!added)
    {
        fail_before_send(ErrorCodes::ABORTED, "the result is already covered by an active part");
        not_committed_reason = NotCommittedReason::AlreadyCovered;
        throw Exception(ErrorCodes::ABORTED, "Merge {} was not committed: the result is already covered by an active part", part->name);
    }

    const fs::path table_path = storage.zookeeper_path;
    const fs::path partition_path = table_path / "parts" / intention_state.partition_id;
    const String intention_path = partition_path / MergeMutateIntention::nodeName(intention.result_name);
    const String attempt = toString(UUIDHelpers::generateV4());

    /// Per source a CheckStat (the czxid of the instance) and a Remove (the version after the lock): Remove cannot check a
    /// czxid, and a record removed and created again under the same name may have the same version (design 5.5).
    Coordination::Requests ops;
    const size_t intention_check_idx = ops.size();
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(intention_path, intention_state.intention_version, intention_state.intention_czxid));
    ops.emplace_back(zkutil::makeRemoveRequest(intention_path, intention_state.intention_version));
    for (size_t i = 0; i < intention.sources.size(); ++i)
    {
        const String source_path = partition_path / intention.sources[i].name;
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(source_path, intention_state.source_versions[i], intention.sources[i].czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(source_path, intention_state.source_versions[i]));
    }
    StorageSharedMergeTree::PartRecord record;
    /// A merge of patches keeps their columns as they are (it runs with the synthetic patch metadata, version 0), so the result has
    /// the structure version of its sources: the ALTERs above it are still to be applied when the patch is read. The predicate does
    /// not merge patches with structure commands between them.
    if (claimed->future_part->part_info.isPatch())
    {
        Int32 version = metadata_snapshot->getMetadataVersion();
        for (const auto & source : claimed->future_part->parts)
            version = std::min(version, source->getMetadataVersion());
        part->setColumns(part->getColumns(), part->getSerializationInfos(), version);
    }
    const bool write_extra_data = storage.writesKeeperPartsExtraData();
    const String part_generation = write_extra_data ? toString(UUIDHelpers::generateV4()) : String{};
    record.metadata_version = part->getMetadataVersion();
    record.merged_by = intention.id;
    record.attempt = attempt;
    record.merged_on = storage.replica_name;
    record.generation = part_generation;

    /// G05: persist the exact sources of a pure merge for `prefer_warmed_unmerged_parts_seconds` (only when the
    /// merged part and all sources are indistinguishable for a read; any doubt leaves the fields empty and the
    /// result never falls back to its sources).
    /// Only for the ordinary engine: the merge of the others is meant to change what a read without FINAL shows (replaced, collapsed or
    /// summed rows), so the sources would bring back rows that are gone from the merged part.
    bool prefer_sources_eligible = !is_mutation
        && storage.merging_params.mode == MergeTreeData::MergingParams::Ordinary
        && intention.merge_type == static_cast<UInt8>(MergeType::Regular)
        && !intention.final && !intention.cleanup && !intention.deduplicate
        && !metadata_snapshot->hasAnyTTL()
        && intention.patch_parts.empty()
        && !part->info.isPatch()
        && intention.sources.size() >= 2
        && intention.sources.size() <= 1024
        && intention_state.source_records.size() == intention.sources.size()
        && claimed->future_part->parts.size() == intention.sources.size()
        && intention_state.partition_czxid != 0
        && !part->hasLightweightDelete()
        && write_extra_data;
    Strings source_generations;
    if (prefer_sources_eligible)
    {
        source_generations.reserve(intention.sources.size());
        for (size_t i = 0; i < intention.sources.size(); ++i)
        {
            const auto & source = claimed->future_part->parts[i];
            if (source->name != intention.sources[i].name
                || source->info.isPatch() || source->isProjectionPart() || source->hasLightweightDelete()
                || source->getMetadataVersion() != part->getMetadataVersion()
                || source->info.mutation != part->info.mutation
                || intention.sources[i].czxid <= 0
                || intention_state.source_records[i].empty())
            {
                prefer_sources_eligible = false;
                break;
            }
            const auto source_record = StorageSharedMergeTree::PartRecord::parse(intention_state.source_records[i]);
            if (source_record.generation.empty() || source_record.metadata_version != part->getMetadataVersion())
            {
                prefer_sources_eligible = false;
                break;
            }
            source_generations.push_back(source_record.generation);
        }
    }
    if (prefer_sources_eligible)
    {
        record.merge_sources.reserve(intention.sources.size());
        record.merge_source_generations.reserve(intention.sources.size());
        record.merge_source_record_czxids.reserve(intention.sources.size());
        for (size_t i = 0; i < intention.sources.size(); ++i)
        {
            record.merge_sources.push_back(intention.sources[i].name);
            record.merge_source_generations.push_back(std::move(source_generations[i]));
            record.merge_source_record_czxids.push_back(toString(intention.sources[i].czxid));
        }
        record.merge_sources_instance = intention_state.partition_czxid;
        if (record.toString(write_extra_data).size() > 8192)
        {
            record.merge_sources.clear();
            record.merge_source_generations.clear();
            record.merge_source_record_czxids.clear();
            record.merge_sources_instance = 0;
        }
    }
    ops.emplace_back(zkutil::makeCreateRequest(
        partition_path / part->name, record.toString(write_extra_data), zkutil::CreateMode::Persistent));
    {
        /// The sources leave the set of parts: a batch of `outdated_parts` (design 6.1), read by OutdatedPartsQuorumThread.
        OutdatedPartsBatch batch{.partition_id = intention_state.partition_id, .parts = {}, .min_metadata_version = {}};
        for (const auto & source : intention.sources)
            batch.parts.push_back({.name = source.name, .record_czxid = source.czxid});
        /// The structure versions of the sources, if every record was read (otherwise the batch blocks ALTER truncation).
        bool all_known = !intention_state.source_records.empty();
        for (const auto & source_record : intention_state.source_records)
        {
            if (source_record.empty())
            {
                all_known = false;
                break;
            }
            Int32 version = StorageSharedMergeTree::PartRecord::parse(source_record).metadata_version;
            batch.min_metadata_version = batch.min_metadata_version ? std::min(*batch.min_metadata_version, version) : version;
        }
        if (!all_known)
            batch.min_metadata_version.reset();
        batch.addCreateRequests(table_path, OutdatedPartsBatch::useCompactFormat(storage), ops);
    }
    /// No check of `{table}/metadata` (as RMT merges and mutations): the result carries the structure version it was made with
    /// (the snapshot of prepare(), never lower than a source version, see the rule there), the sources leave in the same multi
    /// into an `outdated_parts` batch with their minimum version, and the ALTER truncation holds back while a record it listed
    /// is gone before it was read (SharedMergeTreeMutations::truncate). An ALTER mutation is protected by its entry versions.
    /// A part mutation: the entries it applies are still the versions it read (a KILL changes the version), in the same
    /// instance of the partition (design 5.7).
    const size_t mutation_check_idx = ops.size();
    for (const auto & [entry_path, entry_version] : mutation_entries)
        ops.emplace_back(zkutil::makeCheckRequest(entry_path, entry_version));
    if (is_mutation)
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
            table_path / "block_numbers" / intention_state.partition_id, -1, mutation_partition_instance));
    const size_t mutation_check_end = ops.size();
    ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
    ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
    const size_t barrier_idx = ops.size();
    storage.getWriteBarrier().addTo(ops);

    fiu_do_on(FailPoints::smt_commit_merge_change_version_before_op,
    {
        /// The intention changes as under a takeover: the commit must fail on its version.
        auto zookeeper = storage.getZooKeeper();
        String value;
        if (zookeeper->tryGet(intention_path, value))
            zookeeper->set(intention_path, value);
    });

    /// The outcome of the sends so far. Unknown after a send that may have happened; decided by a read (design 5.5).
    enum class Outcome : uint8_t { Committed, CommittedByRead, NotCommitted, Unknown };
    Outcome outcome = Outcome::Unknown;
    String failure_reason;
    bool intention_lost = false;
    bool may_be_sent = false;

    /// Reads the result record and the intention after a send that may have happened (a new session: the old one is fenced).
    /// Returns Committed / NotCommitted (the intention is still the same instance and version: nothing was applied) /
    /// Unknown (the intention changed or is gone without our attempt id, or Keeper cannot be read).
    auto decide_by_read = [&]() -> Outcome
    {
        try
        {
            auto main_zookeeper = storage.getZooKeeperAfterFence();
            auto responses = main_zookeeper->tryGet(Strings{partition_path / part->name, intention_path});
            for (size_t i = 0; i < responses.size(); ++i)
                if (Coordination::isHardwareError(responses[i].error))
                    return Outcome::Unknown;
            if (responses[0].error == Coordination::Error::ZOK && StorageSharedMergeTree::PartRecord::parse(responses[0].data).attempt == attempt)
                return Outcome::CommittedByRead;
            if (responses[1].error == Coordination::Error::ZOK && responses[1].stat.czxid == intention_state.intention_czxid
                && responses[1].stat.version == intention_state.intention_version)
                return Outcome::NotCommitted;
            failure_reason = "the intention changed or is gone";
            return Outcome::Unknown;
        }
        catch (...)
        {
            tryLogCurrentException(storage.log.load(), "Cannot read the outcome of merge " + part->name);
            return Outcome::Unknown;
        }
    };

    for (size_t attempt_number = 0; attempt_number < MAX_COMMIT_ATTEMPTS; ++attempt_number)
    {
        if (attempt_number > 0)
            sleepForMilliseconds(100 * std::min<size_t>(attempt_number, 50));

        if (may_be_sent)
        {
            outcome = decide_by_read();
            if (outcome == Outcome::CommittedByRead)
                break;
            if (outcome == Outcome::Unknown && !failure_reason.empty())
                break;   /// Changed by someone else: nothing to resend, and not provably ours.
            if (outcome == Outcome::Unknown)
                continue;   /// Keeper is not readable now: read again.
            /// Not committed: the same objects are sent again.
        }

        MetaInKeeperCommitOutcome send_outcome;
        try
        {
            /// The wrapper only for the forced failures of the official fail points (no random faults here).
            auto zookeeper = std::make_shared<ZooKeeperWithFaultInjection>(storage.getZooKeeper());
            fiu_do_on(FailPoints::smt_commit_merge_mutate_zk_fail_before_op, { zookeeper->forceFailureBeforeOperation(); });
            fiu_do_on(FailPoints::smt_commit_merge_mutate_zk_fail_after_op, { zookeeper->forceFailureAfterOperation(); });
            /// The objects stay until the result is proved not committed (design 4.2, 5.5).
            TransactionCommitOptionsVariant options = MetaInKeeperCommitOptions<ZooKeeperWithFaultInjection>{
                .need_rollback_blobs = false,
                .may_retry = true,
                .zookeeper = zookeeper.get(),
                .additional_requests = ops,
            };
            const bool was_sent_before = std::exchange(may_be_sent, true);
            try
            {
                send_outcome = getKeeperOutcome(part->getDataPartStorage().tryCommitTransaction(options));
            }
            catch (...)
            {
                /// Thrown while the files were staged, before anything was sent: as below, refused as a whole.
                if (!isTableDroppedException())
                    throw;
                may_be_sent = was_sent_before;
                send_outcome.code = Coordination::Error::ZNONODE;
                send_outcome.barrier_failed = true;
            }
        }
        catch (...)
        {
            /// No Keeper session for the send (or a failure around it): decided by a read.
            tryLogCurrentException(storage.log.load(), "Commit of merge " + part->name + " failed");
            outcome = Outcome::Unknown;
            continue;
        }

        if (send_outcome.code == Coordination::Error::ZOK)
        {
            outcome = Outcome::Committed;
            break;
        }
        if (Coordination::isHardwareError(send_outcome.code))
        {
            outcome = Outcome::Unknown;
            continue;
        }
        if (Coordination::isUserError(send_outcome.code) || send_outcome.code == Coordination::Error::ZBADARGUMENTS)
        {
            /// Refused as a whole. Every earlier send of these objects was proved not committed before this one was made.
            outcome = Outcome::NotCommitted;
            failure_reason = fmt::format("{}", send_outcome.code);
            if (send_outcome.barrier_failed)
                failure_reason = "the table is dropped or is being dropped";
            else if (Coordination::isUserError(send_outcome.code) && !send_outcome.responses.empty())
            {
                const size_t failed = zkutil::getFailedOpIndex(send_outcome.code, send_outcome.responses);
                if (failed >= send_outcome.first_additional_request_idx)
                {
                    const size_t failed_additional = failed - send_outcome.first_additional_request_idx;
                    if (failed_additional >= barrier_idx)
                        failure_reason = "the table is dropped or is being dropped";
                    else if (failed_additional >= mutation_check_idx && failed_additional < mutation_check_end)
                        failure_reason = "a mutation entry was killed or truncated, or the partition is another instance";
                    else if (failed_additional >= intention_check_idx && failed_additional < intention_check_idx + 2)
                    {
                        failure_reason = "the intention was taken over or removed";
                        intention_lost = true;
                    }
                    else
                        failure_reason += ", path " + ops.at(failed_additional)->getPath();
                }
            }
            break;
        }
        /// Any other code: not known whether it was applied.
        outcome = Outcome::Unknown;
    }

    /// Never sent (no Keeper session for any attempt): surely not committed.
    if (!may_be_sent)
        outcome = Outcome::NotCommitted;

    if (outcome == Outcome::NotCommitted)
    {
        /// Proved not committed: the objects are removed; the intention stays ours and is released by its holder.
        unregister();
        part->getDataPartStorage().undoTransaction();
        if (failure_reason.empty())
            failure_reason = "it could not be sent in " + std::to_string(MAX_COMMIT_ATTEMPTS) + " attempts";
        write_part_log(ExecutionStatus(ErrorCodes::ABORTED, failure_reason));
        if (intention_lost)
            not_committed_reason = NotCommittedReason::IntentionLost;
        throw Exception(ErrorCodes::ABORTED, "Merge {} was not committed: {}", part->name, failure_reason);
    }

    if (outcome == Outcome::Unknown)
    {
        /// Not known: the objects stay (they may be the published result) and are never undone; the local part is not used.
        /// The intention is left to its holder: if it is still the same instance and version (nothing was applied) it is
        /// released, otherwise it is not touched (released later in the background, or published, or taken over).
        part->is_temp = false;
        unregister();
        write_part_log(ExecutionStatus(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Unknown status of the merge"));
        storage.parts_updater.trigger();
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Unknown status of merge {} (attempt {}){}", part->name, attempt,
            failure_reason.empty() ? "" : ": " + failure_reason);
    }

    /// Published: the intention is gone with the commit. From here the objects are the published result: never undone.
    claimed->finished = true;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergePartsMovedToOudated, intention.sources.size());
    storage.parts_updater.noteLocalCommit(part->name, intention_state.partition_id, intention_state.partition_czxid);
    /// G09: a merge result just published here (also a TTL merge, and a takeover that completed here) postpones the next merge
    /// containing it on this replica. Mutations are not postponed (design 5.x). Never throws.
    if (!is_mutation)
        storage.noteLocallyMergedPart(intention_state.partition_id, part->name, intention_state.partition_czxid, part->rows_count);

    auto use_shared_part = [&]
    {
        /// The local object is not used: the part is loaded from the shared tree (as finish_committed_without_local_part of
        /// the sink). `is_temp` is cleared first, so that dropping the local object does not remove the published files.
        part->is_temp = false;
        unregister();
        try
        {
            if (!storage.loadSharedPartFromKeeper(part->name))
                storage.parts_updater.trigger();
        }
        catch (...)
        {
            tryLogCurrentException(storage.log.load(), "The merge is committed, but the result was not loaded on this replica");
            storage.parts_updater.trigger();
        }
    };

    if (outcome == Outcome::CommittedByRead)
    {
        /// The disk transaction of these objects is not finished (it is kept for a retry): it is not committed locally.
        LOG_INFO(storage.log.load(), "Merge {} was committed (attempt {} found)", part->name, attempt);
        use_shared_part();
    }
    else
    {
        bool local_part_committed = false;
        try
        {
            transaction.commit();
            local_part_committed = true;
            storage.notePartIdentity(part, StorageSharedMergeTree::LocalPartIdentity{
                .partition_instance_czxid = intention_state.partition_czxid,
                .generation = part_generation,
                .record_czxid = 0,
            });
        }
        catch (...)
        {
            tryLogCurrentException(storage.log.load(), "Local commit of a published merge failed, loading it from the shared tree");
            use_shared_part();
        }
        /// Merges only: MutateFromLogEntryTask does not fill the caches either.
        if (local_part_committed && !is_mutation)
        {
            /// As MergeFromLogEntryTask::finalize (after the rename: the key of a cache entry is the final name). The merge is
            /// published already: a failure here does not change its outcome or its part log.
            try
            {
                auto prewarm_caches = storage.getCachesToPrewarm(part->getBytesUncompressedOnDisk());
                if (prewarm_caches.mark_cache)
                    addMarksToCache(*part, cached_marks, prewarm_caches.mark_cache.get());
                if (prewarm_caches.index_mark_cache)
                    addMarksToCache(*part, cached_index_marks, prewarm_caches.index_mark_cache.get());
                if (prewarm_caches.primary_index_cache)
                    part->moveIndexToCache(*prewarm_caches.primary_index_cache);
            }
            catch (...)
            {
                tryLogCurrentException(storage.log.load(), "Cannot put the caches of merged part " + part->name);
            }
        }
    }
    write_part_log({});
    /// The result is in the local set (or loading from the shared tree): the part is not in progress any more.
    unregisterPartInProgress();
    LOG_DEBUG(storage.log.load(), "Merged {} parts into {}", intention.sources.size(), part->name);
}

}
