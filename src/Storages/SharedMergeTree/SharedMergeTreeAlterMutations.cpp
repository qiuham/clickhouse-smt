#include <Storages/StorageSharedMergeTree.h>

#include <Storages/SharedMergeTree/DatabaseDDLOperations.h>
#include <Storages/SharedMergeTree/SharedCatalogTable.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/AlterCommands.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/MergeTree/EphemeralLockInZooKeeper.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/extractKeyExpressionList.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Core/Settings.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>
#include <base/sleep.h>


/** ALTER, mutations and KILL MUTATION of SharedMergeTree (design 5.7), as StorageReplicatedMergeTree::alter, ::mutate and
  * ::killMutation without the replication log: the structure is published by a versioned Set of `{table}/metadata` (with
  * `columns`), a data change by an entry of `{table}/mutations`; the replicas apply them by watching (SharedMergeTreeMutations).
  */

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 alter_sync;
    extern const SettingsUInt64 mutations_sync;
    extern const SettingsBool materialize_ttl_after_modify;
    extern const SettingsBool allow_suspicious_primary_key;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsUInt64 finished_mutations_to_keep;
    extern const MergeTreeSettingsString cache_populated_by_fetch_filename_regexp;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms;
    extern const MergeTreeSettingsMilliseconds shared_merge_tree_update_replica_flags_delay_ms;
}

namespace FailPoints
{
    extern const char smt_commit_write_zk_fail_before_op[];
    extern const char smt_commit_write_zk_fail_after_op[];
    extern const char smt_commit_tweaks_gate_open[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNFINISHED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

String astToString(const ASTPtr & query)
{
    return query ? query->formatIgnoringRedundantParentheses() : "";
}

/// Rewrites `IN PARTITION {expr}` to `IN PARTITION ID {id}` before the command is stored in the entry (design 5.7 item 4):
/// the execution on every replica then recomputes the same partition ID, whatever its session settings or time zone.
void rewritePartitionScopesToIds(MutationCommands & commands, const StorageSharedMergeTree & storage, ContextPtr context)
{
    for (auto & command : commands)
    {
        if (command.ast_text.empty())
            continue;
        auto ast = command.ast();
        if (!ast || !ast->partition)
            continue;
        auto * partition_ast = ast->partition->as<ASTPartition>();
        if (!partition_ast || !partition_ast->value)
            continue;   /// Already an ID (`IN PARTITION ID`) or PARTITION ALL.
        String partition_id = storage.getPartitionIDFromQuery(ASTPtr(ast->partition), context);
        auto new_partition = make_intrusive<ASTPartition>();
        new_partition->setPartitionID(make_intrusive<ASTLiteral>(partition_id));
        auto handle = command.mutateAst();
        static_cast<IAST &>(*handle).replace(handle->partition, std::move(new_partition));
        handle.commit();
    }
}

/// The number of a sequential node `0000000042`.
Int64 sequenceNumber(const String & name)
{
    return parse<Int64>(name);
}

String createdEntryName(const Coordination::ResponsePtr & response)
{
    const String & created = dynamic_cast<const Coordination::CreateResponse &>(*response).path_created;
    return created.substr(created.find_last_of('/') + 1);
}

/// Whether the task of the Replicated database is finished: by the multi of the statement, or by the database itself (an ALTER of
/// only the settings or the comment has no multi of the table).
bool isDatabaseTaskCommitted(const ContextPtr & query_context, const std::shared_ptr<DatabaseDDLOperations> & database_ddl)
{
    if (database_ddl)
        return database_ddl->isCommitted();
    const auto txn = query_context->getZooKeeperMetadataTransaction();
    return txn && txn->isExecuted();
}

/// Sends a multi of ALTER or of a mutation together with the task of the Replicated database it is; the memo id decides a lost
/// answer. ZOK: applied (`responses` are empty if the answer was lost). Another code: refused by a request of `ops`, or not sent
/// at all (ZBADARGUMENTS). Nothing: not applied, compute it again.
std::optional<Coordination::Error> commitWithDatabaseDDL(
    const StorageSharedMergeTree & storage, const String & what, DatabaseDDLOperations & database_ddl, const zkutil::ZooKeeperPtr & zookeeper,
    Coordination::Requests ops, const Coordination::Requests & definition, Coordination::Responses & responses)
{
    database_ddl.addTo(ops, definition);
    const auto memo = makePublishMemo(storage, zookeeper);
    const size_t memo_check_idx = ops.size();
    memo.addRequests(ops, what);

    const auto log = getLogger(storage.getLogName());
    const auto sender = zookeeper->getArgs();
    auto keeper = ZooKeeperWithFaultInjection::createInstance(0, 0, zookeeper, "SharedMergeTreeDatabaseDDL", log);
    fiu_do_on(FailPoints::smt_commit_write_zk_fail_before_op, { keeper->forceFailureBeforeOperation(); });
    fiu_do_on(FailPoints::smt_commit_write_zk_fail_after_op, { keeper->forceFailureAfterOperation(); });
    FailPointInjection::pauseFailPoint(FailPoints::smt_commit_tweaks_gate_open);

    auto code = Coordination::Error::ZOPERATIONTIMEOUT;
    std::exception_ptr error;
    try
    {
        code = tryFencedMulti(keeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
    }
    catch (...)
    {
        if (isTableDroppedException())
            throw;
        /// Does not prove that nothing was sent.
        const auto * keeper_error = current_exception_cast<const Coordination::Exception *>();
        if (!keeper_error || !Coordination::isHardwareError(keeper_error->code))
            error = std::current_exception();
        tryLogCurrentException(log, "Failed to commit " + what);
        responses.clear();
    }

    if (code == Coordination::Error::ZOK)
    {
        database_ddl.setCommitted();
        return code;
    }
    if (code == Coordination::Error::ZBADARGUMENTS)
        return code;
    if (Coordination::isUserError(code) && !responses.empty())
    {
        const size_t failed_idx = zkutil::getFailedOpIndex(code, responses);
        if (database_ddl.contains(failed_idx))
            database_ddl.throwRefused(what, code);
        if (failed_idx == memo_check_idx)
        {
            LOG_INFO(log, "{}: memo bucket {} was closed, choosing a new one", what, memo.bucket_path);
            return {};
        }
        return code;
    }

    responses.clear();
    const auto outcome = decideByMemo(storage, memo, &database_ddl, sender);
    if (outcome == CommitOutcome::Committed)
    {
        LOG_INFO(log, "{}: the answer was lost ({}), it is committed", what, code);
        database_ddl.setCommitted();
        return Coordination::Error::ZOK;
    }
    if (outcome == CommitOutcome::Unknown)
    {
        database_ddl.setUnknown();
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The outcome of {} is unknown (Keeper error {}): it may have been applied; nothing is undone", what, code);
    }
    LOG_INFO(log, "{}: the answer was lost ({}), it is not committed", what, code);
    if (error)
        std::rethrow_exception(error);   /// Not a lost answer: it would fail again.
    return {};
}

}

void StorageSharedMergeTree::assertWritableForAlter() const
{
    if (is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} is in readonly mode", getStorageID().getNameForLogs());
}

void StorageSharedMergeTree::fenceLostSession(const zkutil::ZooKeeperPtr & zookeeper, Coordination::Error code)
{
    /// These two are answers of Keeper (CatalogStore::send): it has refused the request, and will refuse it again.
    if (code == Coordination::Error::ZNOAUTH || code == Coordination::Error::ZOUTOFMEMORY)
        throw Coordination::Exception::fromMessage(code, "Keeper has refused the request, nothing was applied");
    if (!zookeeper->expired())
        zookeeper->finalize("The outcome of a request is not known");
}

void StorageSharedMergeTree::recalculateImplicitStatistics(StorageInMemoryMetadata & new_metadata, const MergeTreeSettings & settings) const
{
    removeImplicitStatistics(new_metadata.columns);
    const auto [auto_statistics_types, _] = getNewImplicitStatisticsTypes(new_metadata, settings);
    addImplicitStatistics(new_metadata.columns, auto_statistics_types);
}

void StorageSharedMergeTree::setTableStructure(const StorageID & table_id, const ContextPtr & local_context,
    ColumnsDescription new_columns, const ReplicatedMergeTreeTableMetadata::Diff & metadata_diff, int32_t new_metadata_version)
{
    /// As StorageReplicatedMergeTree::setTableStructure.
    /// Under the lock of ALTER: not what the query has read before it.
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/ true);
    const StorageInMemoryMetadata & old_metadata = *metadata_snapshot;

    StorageInMemoryMetadata new_metadata = metadata_diff.getNewMetadata(new_columns, old_metadata.virtuals, local_context, old_metadata);
    new_metadata.setMetadataVersion(new_metadata_version);

    recalculateImplicitStatistics(new_metadata, *getSettings());

    checkTTLExpressions(new_metadata, old_metadata);
    setProperties(new_metadata, old_metadata);

    try
    {
        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/false);
        /// A new structure version invalidates the disk metadata cache of the table (step 11 hints; a new column set).
        invalidateMetadataCache(relative_data_path, /*recursive=*/ true);
    }
    catch (...)
    {
        LOG_ERROR(log, "Failed to set table structure, reverting changes");
        setProperties(old_metadata, new_metadata);
        throw;
    }
}

void StorageSharedMergeTree::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    if (isSnapshotMount())
    {
        /// The disk is the one with the parts of the source table, and `table_readonly = 0` would only look as if it did something.
        auto check_setting = [&](const String & name)
        {
            const std::string_view resolved = MergeTreeSettings::resolveName(name);
            if (resolved == "disk" || resolved == "storage_policy" || resolved == "table_readonly")
                throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
                    "Table {} mounts the parts of a lightweight snapshot, its setting `{}` cannot be changed", getStorageID().getNameForLogs(), name);
        };
        for (const auto & command : commands)
        {
            for (const auto & change : command.settings_changes)
                check_setting(change.name);
            for (const auto & name : command.settings_resets)
                check_setting(name);
        }
    }

    MergeTreeData::checkAlterIsPossible(commands, local_context);

    SettingsChanges stated;
    bool changes_settings = false;
    for (const auto & command : commands)
    {
        changes_settings |= command.isSettingsAlter();
        if (command.type == AlterCommand::MODIFY_SETTING)
            stated.insert(stated.end(), command.settings_changes.begin(), command.settings_changes.end());
    }
    if (!changes_settings)
        return;

    auto metadata_handle = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata future_metadata = *metadata_handle;
    /// As MergeTreeData::checkAlterIsPossible: the auto-added statistics are not applied over (AlterCommands.cpp ADD_STATISTICS).
    removeImplicitStatistics(future_metadata.columns);
    const auto current_settings = getSettings();
    commands.apply(future_metadata, local_context, (*current_settings)[MergeTreeSetting::share_nested_offsets]);
    if (!future_metadata.settings_changes)
        return;   /// changeSettings() changes nothing either.

    /// The settings after the ALTER, with the same three steps in the same order as MergeTreeData::changeSettings. The base
    /// check above has already checked an inline disk.
    auto future_settings = getDefaultSettings();
    future_settings->applyChanges(
        future_metadata.settings_changes->as<const ASTSetQuery &>().changes, local_context, /*is_loading_from_existing_metadata=*/ true);
    completeSettings(*future_settings, /*check_storage_policy=*/ false);   /// Checked next, together with the TTL.

    checkStaysOnSharedDisk(*future_settings, future_metadata.table_ttl.move_ttl);

    /// As MergeTreeData::checkAlterIsPossible: only the first run of a DDL of a Replicated database decides.
    const auto txn = local_context->getZooKeeperMetadataTransaction();
    if (!txn || txn->isInitialQuery())
        checkNewSettings(*future_settings, current_settings.get(), stated, local_context);
}

void StorageSharedMergeTree::onSettingsChanged()
{
    /// `table_readonly`: the coordinator resigns or is elected, the claimed merges are given back or merges start again.
    merge_coordinator.triggerElection();
    merge_selecting_task.trigger();
    merge_worker.triggerFast();
    background_operations_assignee.trigger();
    /// G04: recompile the filename regexp (checked first in checkNewSettings) and recompute the warmer state
    /// (`cache_populated_by_fetch` may have been turned on/off by this ALTER). This is a settings change, not an
    /// activation: it must not clear the stopped state of a partialShutdown.
    setFilenameRegexpForCachePrewarming((*getSettings())[MergeTreeSetting::cache_populated_by_fetch_filename_regexp].toString());
    cache_warmer.onSettingsChanged();
    /// The broken-part thresholds may have been turned on/off: re-run the check now instead of waiting for the cleanup period.
    part_check_thread.trigger();
    /// G09: with the postpone window off, the records are dropped (the registry is memory-only, and a window turned on again
    /// would be measured from now on anyway).
    if ((*getSettings())[MergeTreeSetting::shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms] == 0)
    {
        std::lock_guard lock(locally_merged_parts_mutex);
        locally_merged_parts.clear();
    }
    /// G11: the reconciliation task follows `shared_merge_tree_update_replica_flags_delay_ms` — turned on it is woken now (the
    /// snapshot_cleaner_period change it reconciles against is picked up on its next tick), turned off it is paused (no periodic
    /// reconciliation; the one-shot of the next activation still creates the advertisement). This is a settings change, not a
    /// shutdown: `replica_flags_started` stays true and `flags_advertisement_blocked` is not set, so a later 0 -> non-zero
    /// wakes the task again.
    if ((*getSettings())[MergeTreeSetting::shared_merge_tree_update_replica_flags_delay_ms].totalMilliseconds() > 0)
        wakeReplicaFlagsReconciliation();
    else
        replica_flags_task->deactivate();
}

int32_t StorageSharedMergeTree::readMutationsVersion(const zkutil::ZooKeeperPtr & zookeeper, Int64 & max_sequence, Int64 & min_sequence) const
{
    Coordination::Stat stat;
    Strings names = zookeeper->getChildren(fs::path(zookeeper_path) / "mutations", &stat);
    max_sequence = -1;
    min_sequence = -1;
    for (const auto & name : names)
    {
        Int64 number = sequenceNumber(name);
        max_sequence = std::max(max_sequence, number);
        min_sequence = min_sequence == -1 ? number : std::min(min_sequence, number);
    }
    /// The version of the data: every creation of an entry sets it with the version read (R:8558-8583).
    zookeeper->get(fs::path(zookeeper_path) / "mutations", &stat);
    return stat.version;
}

StorageSharedMergeTree::MutationBlockNumbers StorageSharedMergeTree::allocateMutationBlockNumbers(
    const MutationCommands & commands, ContextPtr query_context, const zkutil::ZooKeeperPtr & zookeeper) const
{
    /// As StorageReplicatedMergeTree::allocateBlockNumbersInAffectedPartitions (R:6808), plus the instance of each partition
    /// (design 5.7, the entry applies only to it).
    MutationBlockNumbers result;
    const std::set<String> affected = getPartitionIdsAffectedByCommands(commands, query_context);
    const String lock_data = serializeCommittingBlockOpToString(CommittingBlock::Op::Mutation);
    const fs::path block_numbers_path = fs::path(zookeeper_path) / "block_numbers";
    if (affected.size() == 1)
    {
        const auto & partition_id = *affected.begin();
        result.single = allocateBlockNumber(partition_id, ZooKeeperWithFaultInjection::createInstance(0, 0, zookeeper, "mutate", log.load()), {}, lock_data);
        if (!result.single->isLocked())
            throw Exception(ErrorCodes::ABORTED, "Cannot allocate a block number in partition {}", partition_id);
        result.block_numbers[partition_id] = result.single->getNumber();
    }
    else
    {
        result.all.emplace(block_numbers_path, "block-", "", lock_data, *zookeeper);
        for (const auto & lock : result.all->getLocks())
        {
            if (lock.partition_id.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
                continue;
            if (affected.empty() || affected.contains(lock.partition_id))
                result.block_numbers[lock.partition_id] = lock.number;
        }
    }
    Strings partition_ids;
    Strings paths;
    for (const auto & [partition_id, _] : result.block_numbers)
    {
        partition_ids.push_back(partition_id);
        paths.push_back(block_numbers_path / partition_id);
    }
    auto stats = zookeeper->exists(paths);
    for (size_t i = 0; i < partition_ids.size(); ++i)
    {
        if (stats[i].error != Coordination::Error::ZOK)
            throw Exception(ErrorCodes::ABORTED, "Partition {} was removed while a mutation took its block number", partition_ids[i]);
        result.instances[partition_ids[i]] = stats[i].stat.czxid;
    }
    return result;
}

void StorageSharedMergeTree::MutationBlockNumbers::release()
{
    if (single)
        single.reset();
    if (all)
        all.reset();
}

StorageSharedMergeTree::EntryScan StorageSharedMergeTree::scanForEntry(
    const zkutil::ZooKeeperPtr & zookeeper, const String & operation_id, Int64 max_sequence_before) const
{
    const fs::path mutations_path = fs::path(zookeeper_path) / "mutations";
    Strings names = zookeeper->getChildren(mutations_path);
    Strings paths;
    Strings candidates;
    for (const auto & name : names)
    {
        if (sequenceNumber(name) <= max_sequence_before)
            continue;
        candidates.push_back(name);
        paths.push_back(mutations_path / name);
    }
    auto values = zookeeper->tryGet(paths);
    EntryScan res;
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        if (values[i].error != Coordination::Error::ZOK)
            res.unsure = true;
        else if (SharedMergeTreeMutationEntry::parse(values[i].data, candidates[i]).operation_id == operation_id)
        {
            res.znode_name = candidates[i];
            break;
        }
    }
    return res;
}

std::optional<String> StorageSharedMergeTree::findCommittedEntry(const String & operation_id, Int64 max_sequence_before) const
{
    constexpr size_t max_attempts = 5;
    for (size_t attempt = 0; attempt < max_attempts; ++attempt)
    {
        if (attempt)
            sleepForMilliseconds(200);
        try
        {
            auto zookeeper = getZooKeeper();
            zookeeper->sync(fs::path(zookeeper_path) / "mutations");
            const auto scan = scanForEntry(zookeeper, operation_id, max_sequence_before);
            if (scan.znode_name || !scan.unsure)
                return scan.znode_name;
        }
        catch (const Coordination::Exception &)
        {
            tryLogCurrentException(log, "Cannot look for the entry of a committed mutation");
        }
    }
    throw Exception(ErrorCodes::ABORTED, "The entry of the mutation (operation id {}) cannot be found: the entries cannot be read", operation_id);
}

StorageSharedMergeTree::EntryCreateOutcome StorageSharedMergeTree::decideEntryCreated(
    const String & operation_id, int32_t mutations_version_before, Int64 max_sequence_before) const
{
    /// After the session fence (design 4.3): the entry with our operation id proves it; the version of `mutations` unchanged
    /// proves "not created" (the multi sets it with that version); not found while no finished prefix can have taken it
    /// (the smallest entry is at most one above the largest before, or nothing is truncated) also proves "not created"
    /// (truncation removes only a continuous finished prefix, so a truncated new entry takes every older one with it).
    auto zookeeper = getZooKeeperAfterFence();
    Int64 max_sequence = -1;
    Int64 min_sequence = -1;
    const int32_t version = readMutationsVersion(zookeeper, max_sequence, min_sequence);
    /// The scan only proves "created" (by the operation id); a candidate that cannot be read makes the scan unable to prove
    /// "not created" by the sequence check below.
    const auto scan = scanForEntry(zookeeper, operation_id, max_sequence_before);
    if (scan.znode_name)
        return {.created = true, .znode_name = *scan.znode_name};
    if (version == mutations_version_before)
        return {.created = false, .znode_name = {}};   /// The version Set of the create multi did not apply.
    if (scan.unsure)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The creation of the mutation has an unknown outcome: an entry of it could not be read");
    /// Nothing was found by the operation id, but the version of `mutations` changed since the attempt. The entry may have been
    /// created and truncated (truncation removes a continuous finished prefix, so a truncated new entry takes every older one
    /// with it): after scanning all the candidates, the smallest entry still present must be at most one above the largest
    /// before the attempt, otherwise the outcome is unknown. The sequence only grows (the prefix is truncated monotonically),
    /// so this inequality after the scan proves nothing was truncated up to the new entry.
    Strings names_after = zookeeper->getChildren(fs::path(zookeeper_path) / "mutations");
    Int64 min_after = -1;
    for (const auto & name : names_after)
    {
        Int64 number = sequenceNumber(name);
        min_after = min_after == -1 ? number : std::min(min_after, number);
    }
    if (min_after != -1 && min_after <= max_sequence_before + 1)
        return {.created = false, .znode_name = {}};
    throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
        "The creation of the mutation has an unknown outcome: it may have been created and already truncated; it is not created again");
}

void StorageSharedMergeTree::mutate(const MutationCommands & commands, ContextPtr query_context)
{
    std::shared_ptr<DatabaseDDLOperations> database_ddl;
    try
    {
        mutateImpl(commands, query_context, database_ddl);
    }
    catch (...)
    {
        leaveDatabaseTask(query_context, isDatabaseTaskCommitted(query_context, database_ddl));
    }
}

void StorageSharedMergeTree::mutateImpl(
    const MutationCommands & commands, const ContextPtr & query_context, std::shared_ptr<DatabaseDDLOperations> & database_ddl)
{
    /// As StorageReplicatedMergeTree::mutate (R:8479-8618): the block numbers of the affected partitions are taken, then one
    /// multi checks the version of `mutations` and creates the entry, so a later entry has larger block numbers everywhere.
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::mutate");
    assertNotReadonly();
    database_ddl = DatabaseDDLOperations::create(query_context, *this);
    delayMutationOrThrowIfNeeded(&partial_shutdown_event, query_context);

    SharedMergeTreeMutationEntry entry;
    entry.source_replica = replica_name;
    entry.commands = commands;
    rewritePartitionScopesToIds(entry.commands, *this, query_context);
    entry.operation_id = toString(UUIDHelpers::generateV4());

    const String mutations_path = fs::path(zookeeper_path) / "mutations";
    /// Empty after a lost answer of a multi that is proven to be applied: looked for by the operation id.
    std::optional<String> znode_name;
    Int64 max_sequence = -1;
    while (true)
    {
        if (shutdown_called || partial_shutdown_event.tryWait(0))
            throw Exception(ErrorCodes::ABORTED, "Cannot assign mutation because shutdown called");
        auto zookeeper = getZooKeeper();
        Int64 min_sequence = -1;
        const int32_t mutations_version = readMutationsVersion(zookeeper, max_sequence, min_sequence);

        auto block_numbers = allocateMutationBlockNumbers(entry.commands, query_context, zookeeper);
        entry.block_numbers = block_numbers.block_numbers;
        entry.partition_instances = block_numbers.instances;
        entry.create_time = time(nullptr);

        Coordination::Requests requests;
        requests.emplace_back(zkutil::makeSetRequest(mutations_path, "", mutations_version));
        requests.emplace_back(zkutil::makeCreateRequest(fs::path(mutations_path) / "", entry.toString(), zkutil::CreateMode::PersistentSequential));
        Coordination::Responses responses;
        Coordination::Error rc;
        if (database_ddl)
        {
            const auto res = commitWithDatabaseDDL(*this, "The mutation", *database_ddl, zookeeper, requests, {}, responses);
            if (!res)
                continue;   /// The locks go with their holder.
            rc = *res;
        }
        else try
        {
            rc = tryFencedMulti(zookeeper, getWriteBarrier(), requests, responses, /*check_session_valid=*/ true);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            rc = e.code;
        }
        /// The locks go right after the multi (RMT releases them after it too); on a lost answer at once.
        block_numbers.release();

        if (rc == Coordination::Error::ZOK)
        {
            if (!responses.empty())
                znode_name = createdEntryName(responses[1]);
            break;
        }
        if (rc == Coordination::Error::ZBADVERSION)
        {
            LOG_TRACE(log, "Version conflict when trying to create a mutation node, retrying...");
            continue;
        }
        if (!database_ddl && Coordination::isHardwareError(rc))
        {
            fenceLostSession(zookeeper, rc);
            auto outcome = decideEntryCreated(entry.operation_id, mutations_version, max_sequence);
            if (outcome.created)
            {
                znode_name = outcome.znode_name;
                break;
            }
            continue;   /// Proved not created: again, with new block numbers.
        }
        throw Coordination::Exception::fromMessage(rc, "Unable to create a mutation znode");
    }
    auto wait_until_visible = [&]
    {
        if (!znode_name)
            znode_name = findCommittedEntry(entry.operation_id, max_sequence);
        LOG_TRACE(log, "Created mutation with ID {} (data versions: {})", znode_name.value_or("(finished already)"), entry.getBlockNumbersForLogs());

        /// The new entry is in the local view before the next query (as RMT pulls the log right away; stateless fix plan item 12).
        mutations.update(getZooKeeper(), {});
        merge_selecting_task.trigger();
        merge_worker.triggerFast();   /// Way B too (as onActionLockRemove; stateless fix plan section 22).
        parts_updater.trigger();
        const UInt64 sync = query_context->getSettingsRef()[Setting::mutations_sync];
        if (sync && znode_name)
            mutations.waitForMutation(getZooKeeper(), *znode_name, sync, query_context);
    };
    if (database_ddl)
        finishCommitted("The mutation", query_context, /*database_ddl_committed=*/ true, /*is_restore=*/ false, [] {}, wait_until_visible);
    else
        wait_until_visible();
}

CancellationCode StorageSharedMergeTree::killMutation(const String & mutation_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::killMutation");
    assertWritableForAlter();
    /// Mutations do not run while the table is readonly by its setting, and their entries are not changed either.
    assertNotReadonly();
    LOG_INFO(log, "Killing mutation {}", mutation_id);
    auto code = mutations.kill(getZooKeeper(), mutation_id);
    /// The kill is in the local view before the next query (stateless fix plan item 12).
    mutations.update(getZooKeeper(), {});
    parts_updater.trigger();
    return code;
}

void StorageSharedMergeTree::alter(const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder)
{
    std::shared_ptr<DatabaseDDLOperations> database_ddl;
    try
    {
        alterImpl(commands, query_context, table_lock_holder, database_ddl);
    }
    catch (...)
    {
        leaveDatabaseTask(query_context, isDatabaseTaskCommitted(query_context, database_ddl));
    }
}

void StorageSharedMergeTree::alterImpl(
    const AlterCommands & commands, const ContextPtr & query_context, AlterLockHolder & table_lock_holder,
    std::shared_ptr<DatabaseDDLOperations> & database_ddl)
{
    /// As StorageReplicatedMergeTree::alter (R:6858-7215).
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::alter");
    assertWritableForAlter();
    /// As StorageMergeTree::alter: the settings can always be changed, so that `table_readonly` can be turned off.
    if (!commands.isSettingsAlter())
        assertNotReadonly();

    auto table_id = getStorageID();
    const auto & query_settings = query_context->getSettingsRef();

    /// Not from the cache of the query, which may be older than the lock of ALTER: a column that another ALTER has added since would be lost.
    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    StorageInMemoryMetadata future_metadata = *metadata_snapshot;
    KeyDescription old_sorting_key = future_metadata.sorting_key;

    removeImplicitStatistics(future_metadata.columns);
    auto old_settings = getSettings();
    commands.apply(future_metadata, query_context, (*old_settings)[MergeTreeSetting::share_nested_offsets]);
    auto [auto_statistics_types, statistics_changed] = getNewImplicitStatisticsTypes(future_metadata, *old_settings);
    addImplicitStatistics(future_metadata.columns, auto_statistics_types);

    checkMetadataDoesNotExceedMaxQuerySize(table_id, future_metadata, query_context);

    /// In a Shared database everything is committed at once together with the definition, and nothing is changed in memory here.
    ISharedCatalogAlter * const catalog_alter = getCatalogAlter(query_context);
    if (catalog_alter && !changesSharedStructure(commands))
    {
        commitCatalogDefinition(*catalog_alter, future_metadata, metadata_snapshot->getMetadataVersion(), query_context);
        table_lock_holder.unlock();
        return;
    }

    /// Settings and comments are local (design 5.7: table settings by the DDL of a Replicated database), as the three branches
    /// of R:6891-6950.
    if (!catalog_alter && commands.isSettingsAlter())
    {
        changeSettings(future_metadata.settings_changes, table_lock_holder);
        onSettingsChanged();
        if (statistics_changed)
            setInMemoryMetadata(future_metadata);
        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, future_metadata, /*validate_new_create_query=*/true);
        return;
    }
    if (!catalog_alter && commands.isCommentAlter())
    {
        setInMemoryMetadata(future_metadata);
        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, future_metadata, /*validate_new_create_query=*/true);
        return;
    }
    if (!catalog_alter && commands.areNonReplicatedAlterCommands())
    {
        changeSettings(future_metadata.settings_changes, table_lock_holder);
        onSettingsChanged();
        auto committed_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        future_metadata.escape_index_filenames = committed_metadata->escape_index_filenames;
        for (auto & index : future_metadata.secondary_indices)
            index.escape_filenames = committed_metadata->escape_index_filenames;
        setInMemoryMetadata(future_metadata);
        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, future_metadata, /*validate_new_create_query=*/true);
        return;
    }

    if (!query_settings[Setting::allow_suspicious_primary_key] && MergeTreeData::sortingKeyChanged(old_sorting_key, future_metadata.sorting_key))
        MergeTreeData::verifySortingKey(future_metadata.sorting_key);

    std::optional<String> mutation_znode;
    Int32 new_metadata_version = 0;
    /// The structure this ALTER was prepared against (future_metadata, the commands of the interpreter).
    const Int32 entry_metadata_version = metadata_snapshot->getMetadataVersion();
    /// The mutations to wait for are those up to the last unfinished one seen first (as StorageMergeTree::alter, :547-586, where
    /// the versions are monotonic over the table): every unfinished one up to that cutoff is waited for, one by one (a SMT
    /// mutation is done per partition, so the last one being done does not imply the earlier ones are; agy code review 4 M1);
    /// a mutation created while waiting (after the cutoff) is not (the same window as StorageMergeTree).
    std::optional<String> wait_cutoff;
    /// The entry is empty after a lost answer of a multi that is proven to be applied: looked for by its operation id.
    String mutation_operation_id;
    Int64 max_sequence = -1;
    /// The task is committed together with the structure. An ALTER of the settings or the comment together with the structure is never
    /// a task: a Replicated database refuses it (validateReplicatedDatabaseSegments of InterpreterAlterQuery).
    database_ddl = DatabaseDDLOperations::create(query_context, *this);
    while (true)
    {
        if (shutdown_called || shutdown_prepared_called || partial_shutdown_event.tryWait(0))
            throw Exception(ErrorCodes::ABORTED, "Cannot assign alter because shutdown called");
        auto zookeeper = getZooKeeper();
        /// The version of `mutations` first, then the local list (stateless fix plan item 21): a mutation created after this
        /// read makes the multi below fail (Set or Check of `mutations` with this version), and the wait is decided again.
        Int64 min_sequence = -1;
        const int32_t mutations_version = readMutationsVersion(zookeeper, max_sequence, min_sequence);
        mutations.update(zookeeper, {});
        for (const auto & command : commands)
            if (command.isDropOrRename())
                checkDropOrRenameCommandDoesntAffectInProgressMutations(command, getUnfinishedMutationCommands(), query_context);

        /// Not from the query cache: a round after a wait or a failed multi must see the structure, settings and comment the
        /// table has now (the cache keeps the first snapshot of the query).
        auto current_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        /// `future_metadata` was made from the structure at the beginning, and nothing else may be replaced by it.
        if (current_metadata->getMetadataVersion() != entry_metadata_version)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                "The structure of table {} was changed by a concurrent ALTER (version {}, this ALTER began with {}). You can retry this error",
                table_id.getNameForLogs(), current_metadata->getMetadataVersion(), entry_metadata_version);
        ReplicatedMergeTreeTableMetadata future_metadata_in_zk(*this, current_metadata);
        if (astToString(future_metadata.sorting_key.definition_ast) != astToString(current_metadata->sorting_key.definition_ast))
            future_metadata_in_zk.sorting_key = astToString(extractKeyExpressionList(future_metadata.sorting_key.definition_ast));
        if (astToString(future_metadata.sampling_key.definition_ast) != astToString(current_metadata->sampling_key.definition_ast))
            future_metadata_in_zk.sampling_expression = astToString(extractKeyExpressionList(future_metadata.sampling_key.definition_ast));
        if (astToString(future_metadata.partition_key.definition_ast) != astToString(current_metadata->partition_key.definition_ast))
            future_metadata_in_zk.partition_key = astToString(extractKeyExpressionList(future_metadata.partition_key.definition_ast));
        if (astToString(future_metadata.table_ttl.definition_ast) != astToString(current_metadata->table_ttl.definition_ast))
            future_metadata_in_zk.ttl_table = future_metadata.table_ttl.definition_ast ? astToString(future_metadata.table_ttl.definition_ast) : "";
        if (String indices = future_metadata.secondary_indices.explicitToString(); indices != current_metadata->secondary_indices.explicitToString())
            future_metadata_in_zk.skip_indices = indices;
        if (String projections = future_metadata.projections.toString(); projections != current_metadata->projections.toString())
            future_metadata_in_zk.projections = projections;
        if (String constraints = future_metadata.constraints.toString(); constraints != current_metadata->constraints.toString())
            future_metadata_in_zk.constraints = constraints;

        const String new_metadata_str = future_metadata_in_zk.toString();
        const String new_columns_str = future_metadata.columns.toString(true);
        new_metadata_version = current_metadata->getMetadataVersion() + 1;

        /// One multi (R:7129): `metadata` with the version this replica is at (a replica behind cannot publish over a newer
        /// structure), `columns`, and the mutation entry of the data part, if any.
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeSetRequest(fs::path(zookeeper_path) / "metadata", new_metadata_str, current_metadata->getMetadataVersion()));
        ops.emplace_back(zkutil::makeSetRequest(fs::path(zookeeper_path) / "columns", new_columns_str, -1));

        auto mutation_commands = commands.getMutationCommands(
            *current_metadata, query_settings[Setting::materialize_ttl_after_modify], query_context, /*with_alters=*/ false,
            (*old_settings)[MergeTreeSetting::share_nested_offsets]);
        const bool have_mutation = !mutation_commands.empty();

        /// As StorageMergeTree::alter (stateless fix plan item 21): an ALTER with a barrier (RENAME) waits for the last unfinished
        /// mutation before it changes the structure, any other ALTER waits for an unfinished RENAME; otherwise an earlier data
        /// mutation would run with the new structure and lose a renamed column. The alter lock is released while waiting (the
        /// local application of a structure version takes it, and an earlier ALTER mutation needs that version to run).
        const bool is_barrier = have_mutation && mutation_commands.containBarrierCommand();
        if (!wait_cutoff)
            wait_cutoff = mutations.getLastUnfinished(/*barrier_only=*/ !is_barrier);
        if (auto to_wait = wait_cutoff ? mutations.getLastUnfinished(/*barrier_only=*/ !is_barrier, wait_cutoff) : std::nullopt)
        {
            Coordination::Stat keeper_metadata_stat;
            zookeeper->get(fs::path(zookeeper_path) / "metadata", &keeper_metadata_stat);
            if (keeper_metadata_stat.version != current_metadata->getMetadataVersion())
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "Metadata on replica is not up to date with common metadata in Zookeeper. "
                    "It means that this replica still not applied some of previous alters."
                    " Probably too many alters executing concurrently (highly not recommended). You can retry this error");
            if (is_barrier)
                LOG_DEBUG(log, "Cannot change metadata with barrier alter query, will wait for mutation {}", *to_wait);
            else
                LOG_DEBUG(log, "Cannot change metadata while rename mutation {} is not finished, will wait for it", *to_wait);
            table_lock_holder.unlock();
            mutations.waitForMutation(zookeeper, *to_wait, 1, query_context, /*wait_for_another_mutation=*/ true);
            LOG_DEBUG(log, "Mutation {} finished", *to_wait);
            table_lock_holder = lockForAlter(query_settings[Setting::lock_acquire_timeout]);
            assertWritableForAlter();
            /// The current metadata, not the query cache: an ALTER that ran meanwhile (also one that changed only the settings
            /// or the comment, which this ALTER would otherwise overwrite with the values read before the wait) is a conflict,
            /// as a concurrent ALTER in RMT.
            auto metadata_after_wait = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
            auto settings_to_str = [](ASTPtr query) -> String { return query ? query->formatIgnoringRedundantParentheses() : ""; };
            if (metadata_after_wait->getMetadataVersion() != entry_metadata_version
                || metadata_after_wait->comment != current_metadata->comment
                || settings_to_str(metadata_after_wait->settings_changes) != settings_to_str(current_metadata->settings_changes))
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "The structure, the settings or the comment of table {} changed while the ALTER waited for mutation {}. You can retry this error",
                    table_id.getNameForLogs(), *to_wait);
            continue;
        }

        /// As R:7051-7080 (stateless fix plan item 5): the settings and the comment of a mixed ALTER are local (not replicated),
        /// set here before the shared structure; applying a structure version later keeps them (getNewMetadata copies the local
        /// metadata).
        auto ast_to_str = [](ASTPtr query) -> String { return query ? query->formatIgnoringRedundantParentheses() : ""; };
        const bool settings_are_changed = ast_to_str(current_metadata->settings_changes) != ast_to_str(future_metadata.settings_changes);
        const bool comment_is_changed = current_metadata->comment != future_metadata.comment;
        if (!catalog_alter && (settings_are_changed || comment_is_changed))
        {
            StorageInMemoryMetadata metadata_copy = *current_metadata;
            if (settings_are_changed)
                metadata_copy.settings_changes = future_metadata.settings_changes;
            if (comment_is_changed)
                metadata_copy.setComment(future_metadata.comment);
            checkMetadataDoesNotExceedMaxQuerySize(table_id, metadata_copy, query_context);
            if (settings_are_changed)
            {
                changeSettings(metadata_copy.settings_changes, table_lock_holder);
                onSettingsChanged();
            }
            if (comment_is_changed)
                setInMemoryMetadata(metadata_copy);
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, metadata_copy, /*validate_new_create_query=*/true);
        }

        SharedMergeTreeMutationEntry entry;
        std::optional<MutationBlockNumbers> block_numbers;
        size_t mutation_path_idx = 0;
        mutation_operation_id.clear();
        if (!have_mutation)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "mutations", mutations_version));
        else
        {
            delayMutationOrThrowIfNeeded(&partial_shutdown_event, query_context);
            entry.alter_version = new_metadata_version;
            entry.source_replica = replica_name;
            entry.commands = std::move(mutation_commands);
            rewritePartitionScopesToIds(entry.commands, *this, query_context);
            entry.operation_id = toString(UUIDHelpers::generateV4());
            mutation_operation_id = entry.operation_id;
            /// The whole structure of this version: a replica behind applies exactly it (design 5.7, AltersSequence).
            entry.metadata_str = new_metadata_str;
            entry.columns_str = new_columns_str;
            block_numbers = allocateMutationBlockNumbers(entry.commands, query_context, zookeeper);
            entry.block_numbers = block_numbers->block_numbers;
            entry.partition_instances = block_numbers->instances;
            entry.create_time = time(nullptr);
            ops.emplace_back(zkutil::makeSetRequest(fs::path(zookeeper_path) / "mutations", "", mutations_version));
            mutation_path_idx = ops.size();
            ops.emplace_back(zkutil::makeCreateRequest(fs::path(zookeeper_path) / "mutations" / "", entry.toString(), zkutil::CreateMode::PersistentSequential));
        }

        /// As R:7140: the DDL task and the definition of the table in a Replicated database are committed by the same multi. The
        /// structure is applied locally without the query context, so the definition is updated here.
        /// Unlike RMT the operations are kept: a multi that was not applied is sent again here (the client copies the requests).
        Coordination::Requests definition;
        if (const auto txn = query_context->getZooKeeperMetadataTransaction())
        {
            const String metadata_zk_path = fs::path(txn->getDatabaseZooKeeperPath()) / "metadata" / escapeForFileName(table_id.table_name);
            auto ast = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getCreateTableQuery(table_id.table_name, query_context);
            applyMetadataChangesToCreateQuery(ast, future_metadata, query_context);
            definition.emplace_back(zkutil::makeSetRequest(metadata_zk_path, getObjectDefinitionFromCreateQuery(ast), -1));
        }
        const size_t catalog_begin = ops.size();
        if (catalog_alter)
            definition = catalog_alter->makeRequests(future_metadata, query_context);

        Coordination::Responses results;
        Coordination::Error rc;
        if (database_ddl)
        {
            const auto res = commitWithDatabaseDDL(*this, "ALTER", *database_ddl, zookeeper, ops, definition, results);
            if (!res)
                continue;   /// The locks go with their holder.
            rc = *res;
        }
        else try
        {
            ops.insert(ops.end(), definition.begin(), definition.end());
            rc = tryFencedMulti(zookeeper, getWriteBarrier(), ops, results, /*check_session_valid=*/ true);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            rc = e.code;
        }
        if (block_numbers)
            block_numbers->release();

        if (rc == Coordination::Error::ZOK)
        {
            if (have_mutation && !results.empty())
                mutation_znode = createdEntryName(results[mutation_path_idx]);
            if (catalog_alter)
                catalog_alter->onCommitted(getCatalogResponses(results, catalog_begin));
            break;
        }
        if (catalog_alter && isCatalogRefused(rc, results, catalog_begin))
        {
            catalog_alter->onRefused(rc, getCatalogResponses(results, catalog_begin));
            continue;
        }
        if (rc == Coordination::Error::ZBADVERSION)
        {
            if (results[0]->error != Coordination::Error::ZOK)
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "Metadata on replica is not up to date with common metadata in Zookeeper. "
                    "It means that this replica still not applied some of previous alters."
                    " Probably too many alters executing concurrently (highly not recommended). You can retry this error");
            continue;   /// The version of `mutations` changed: again.
        }
        if (!database_ddl && Coordination::isHardwareError(rc))
        {
            /// The outcome is unknown (design 5.7): with a mutation, its operation id decides; a pure structure change is
            /// committed if `metadata` is now at the next version with exactly what was written, not committed if the version
            /// did not move; anything else is unknown, and nothing is sent again.
            fenceLostSession(zookeeper, rc);
            if (have_mutation)
            {
                auto outcome = decideEntryCreated(entry.operation_id, mutations_version, max_sequence);
                if (catalog_alter)
                    checkCatalogAgrees(*catalog_alter, getZooKeeperAfterFence(), outcome.created);
                if (outcome.created)
                {
                    mutation_znode = outcome.znode_name;
                    break;
                }
                /// Not created: the multi was not applied (the metadata Set is in the same multi).
                if (catalog_alter)
                    throwCatalogAlterNotApplied(rc);
                continue;
            }
            auto fenced = getZooKeeperAfterFence();
            auto values = fenced->get(Strings{fs::path(zookeeper_path) / "metadata", fs::path(zookeeper_path) / "columns"});
            const bool is_structure_committed
                = values[0].stat.version == new_metadata_version && values[0].data == new_metadata_str && values[1].data == new_columns_str;
            const bool is_structure_unchanged = values[0].stat.version == current_metadata->getMetadataVersion();
            if (catalog_alter && is_structure_unchanged)
                checkCatalogAgrees(*catalog_alter, fenced, /*is_table_committed=*/ false);
            /// The structure alone does not say who has written it: another server may have executed the same ALTER. The operation in the
            /// history of the catalog does, also if the structure was changed once more since.
            const bool is_committed
                = catalog_alter && !is_structure_unchanged ? catalog_alter->findOutcome(fenced) : is_structure_committed;
            if (is_committed)
                break;
            if (is_structure_unchanged && catalog_alter)
                throwCatalogAlterNotApplied(rc);
            if (is_structure_unchanged)
                continue;
            if (catalog_alter)
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "The structure of table {} was changed by a concurrent ALTER, this one was not applied. You can retry this error",
                    table_id.getNameForLogs());
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "The outcome of ALTER is unknown: the structure changed meanwhile");
        }
        throw Coordination::Exception::fromMessage(rc, "Alter cannot be assigned because of Zookeeper error");
    }

    auto update_state = [&]
    {
        /// As R:7208: the alter lock goes before waiting, or the local application (lockForAlter) would wait for this query.
        table_lock_holder.unlock();
        LOG_DEBUG(log, "Updated shared metadata nodes in Keeper (version {}). Waiting for replicas to apply changes.", new_metadata_version);
        parts_updater.trigger();
    };
    auto wait_until_visible = [&]
    {
        const UInt64 alter_sync = query_settings[Setting::alter_sync];
        auto zookeeper = getZooKeeper();
        if (alter_sync >= 1)
            mutations.waitForMetadataVersion(zookeeper, new_metadata_version, query_context);
        /// The structure wait runs also when a data change follows (agy M2.2): the replicas must apply the structure even when the
        /// data change has nothing to rewrite (an empty table, or no matching part).
        if (alter_sync >= 2)
            waitForReplicasMetadataVersion(new_metadata_version, /*only_active=*/ alter_sync == 3, query_context);
        if (!mutation_operation_id.empty())
        {
            merge_selecting_task.trigger();
            merge_worker.triggerFast();   /// Way B too (stateless fix plan section 22).
            if (alter_sync >= 1 && !mutation_znode)
                mutation_znode = findCommittedEntry(mutation_operation_id, max_sequence);
            if (alter_sync >= 1 && mutation_znode)
                mutations.waitForMutation(zookeeper, *mutation_znode, alter_sync, query_context);
        }
    };
    if (database_ddl)
        finishCommitted("ALTER", query_context, /*database_ddl_committed=*/ true, /*is_restore=*/ false, update_state, wait_until_visible);
    else
    {
        update_state();
        wait_until_visible();
    }
}

void StorageSharedMergeTree::waitForReplicasMetadataVersion(Int32 version, bool only_active, ContextPtr query_context)
{
    /// Design 5.7: a pure structure ALTER with `alter_sync` 2 (all replicas) or 3 (active ones) waits for
    /// `replicas/{r}/metadata_version` (official: PR #117365), not over HTTP. An inactive replica is waited for at most
    /// `replication_wait_for_inactive_replica_timeout` (0: not at all, negative: forever).
    const Int64 inactive_timeout = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    const time_t start = time(nullptr);
    for (bool first = true;; first = false)
    {
        if (shutdown_called || partial_shutdown_event.tryWait(0))
            throw Exception(ErrorCodes::ABORTED, "The table is shut down while waiting");
        if (auto element = query_context->getProcessListElementSafe())
            element->checkTimeLimit();

        auto zookeeper = getZooKeeper();
        auto replicas = replica_set.get(zookeeper, /*fresh=*/ first);   /// Then the watches keep it.
        Strings paths;
        std::vector<const SharedMergeTreeReplicaSet::Replica *> waited;
        for (const auto & replica : replicas->replicas)
        {
            if (only_active && !replica.active)
                continue;
            if (!replica.active && (inactive_timeout == 0 || (inactive_timeout > 0 && time(nullptr) - start >= inactive_timeout)))
                continue;
            paths.push_back(fs::path(zookeeper_path) / "replicas" / replica.name / "metadata_version");
            waited.push_back(&replica);
        }
        auto values = zookeeper->tryGet(paths);
        bool behind = false;
        for (size_t i = 0; i < values.size(); ++i)
        {
            if (values[i].error == Coordination::Error::ZOK)
                behind |= parse<Int32>(values[i].data) < version;
            else if (Coordination::isHardwareError(values[i].error))
                throw zkutil::KeeperException::fromPath(values[i].error, paths[i]);
            else
                behind = true;   /// ZNONODE (being dropped): the next round re-reads the replica set.
        }
        if (!behind)
        {
            /// The inactive replicas not waited for (`alter_sync = 2`): one that has not applied the version makes the wait
            /// unfinished (as RMT).
            if (!only_active)
            {
                Strings inactive_paths;
                Strings names;
                for (const auto & replica : replicas->replicas)
                {
                    if (replica.active)
                        continue;
                    inactive_paths.push_back(fs::path(zookeeper_path) / "replicas" / replica.name / "metadata_version");
                    names.push_back(replica.name);
                }
                auto inactive_values = zookeeper->tryGet(inactive_paths);
                for (size_t i = 0; i < inactive_values.size(); ++i)
                {
                    if (inactive_values[i].error == Coordination::Error::ZOK)
                    {
                        if (parse<Int32>(inactive_values[i].data) < version)
                            throw Exception(ErrorCodes::UNFINISHED, "ALTER is done, but replica {} is inactive and did not apply it", names[i]);
                    }
                    else if (Coordination::isHardwareError(inactive_values[i].error))
                        throw zkutil::KeeperException::fromPath(inactive_values[i].error, inactive_paths[i]);
                }
            }
            return;
        }
        sleepForMilliseconds(200);
    }
}

}
