#include <Storages/SharedMergeTree/CommittedStatement.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <QueryPipeline/Pipe.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>


/** What happens when something fails after a statement was committed (design M6). The statement is applied whatever follows, so
  * the error says it, and it has no code that makes somebody repeat the statement:
  *   - DDLWorker::tryExecuteQuery repeats a query for a list of codes and for everything that is not a DB::Exception;
  *   - a task of a Replicated database that failed is read again, and skipped if the log pointer says it was executed: the
  *     statement and the task are committed together (DatabaseDDLOperations).
  */

namespace DB
{

namespace Setting
{
    extern const SettingsBool shared_merge_tree_sync_parts_on_partition_operations;
    extern const SettingsUInt64 alter_sync;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int KEEPER_EXCEPTION;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NOT_A_LEADER;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
    extern const int UNFINISHED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

/// The paths of one request that reads the targets of a command.
constexpr size_t TARGETS_BATCH = 1000;

/// The error in flight is one DDLWorker::tryExecuteQuery repeats the query for.
bool isRepeatedByDDLWorker()
{
    if (!current_exception_cast<Exception *>())
        return true;
    const int code = getCurrentExceptionCode();
    return code == ErrorCodes::KEEPER_EXCEPTION
        || code == ErrorCodes::UNFINISHED
        || code == ErrorCodes::NOT_A_LEADER
        || code == ErrorCodes::TABLE_IS_READ_ONLY
        || code == ErrorCodes::CANNOT_ASSIGN_ALTER
        || code == ErrorCodes::CANNOT_ALLOCATE_MEMORY
        || code == ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES
        || code == ErrorCodes::MEMORY_LIMIT_EXCEEDED;
}

/// In a catch block. `may_keep_code`: nobody repeats the statement by the code of the error.
[[noreturn]] void rethrowCommitted(const String & text, bool may_keep_code)
{
    if (auto * e = current_exception_cast<Exception *>())
    {
        if (isQueryCancellation(std::current_exception()) || e->code() == ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION
            || (may_keep_code && e->code() == ErrorCodes::UNFINISHED))
        {
            e->addMessage("{}", text);
            throw;
        }
    }
    throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "{}: {}", text, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
}

}

String CommittedSteps::describe() const
{
    constexpr size_t max_shown = 10;
    String res;
    size_t count = 0;
    for (const auto & step : steps)
    {
        if (!step.committed)
            continue;
        if (++count <= max_shown)
            res += (count > 1 ? ", " : "") + step.what;
    }
    if (count > max_shown)
        res += fmt::format(" and {} more", count - max_shown);
    return res;
}

void StorageSharedMergeTree::handleErrorAfterCommit(
    const String & what, AfterCommitStep step, const ContextPtr & query_context, bool database_ddl_committed, bool is_restore) const
{
    try
    {
        parts_updater.trigger();
    }
    catch (...)
    {
        tryLogCurrentException(log);   /// Must not replace the error.
    }

    /// The task was recorded as finished by the multi of the statement: nobody waits for this error.
    const auto txn = query_context && !is_restore ? query_context->getZooKeeperMetadataTransaction() : nullptr;
    if (step == AfterCommitStep::Visibility && database_ddl_committed && txn && !txn->isInitialQuery())
    {
        LOG_ERROR(log, "{} is committed, but this replica does not show the result yet, it catches up in the background: {}",
            what, getCurrentExceptionMessage(/*with_stacktrace=*/ true));
        return;
    }

    const String text = step == AfterCommitStep::Visibility
        ? fmt::format("{} is committed, do not repeat it. This replica does not show the result yet, it catches up in the background", what)
        : fmt::format("{} is committed, do not repeat it, but the state of this replica was not updated", what);
    rethrowCommitted(text, /*may_keep_code=*/ !is_restore && !(query_context && query_context->isDDLOrOnClusterInternal()));
}

void StorageSharedMergeTree::finishCommitted(
    const String & what, const ContextPtr & query_context, bool database_ddl_committed, bool is_restore,
    const std::function<void()> & update_state, const std::function<void()> & wait_until_visible) const
{
    try
    {
        update_state();
    }
    catch (...)
    {
        handleErrorAfterCommit(what, AfterCommitStep::Bookkeeping, query_context, database_ddl_committed, is_restore);
    }
    if (!wait_until_visible)
        return;
    try
    {
        wait_until_visible();
    }
    catch (...)
    {
        handleErrorAfterCommit(what, AfterCommitStep::Visibility, query_context, database_ddl_committed, is_restore);
    }
}

void StorageSharedMergeTree::leaveDatabaseTask(const ContextPtr & query_context, bool committed)
{
    const auto txn = query_context ? query_context->getZooKeeperMetadataTransaction() : nullptr;
    /// The error of the initial query goes to the user.
    if (!txn || txn->isInitialQuery() || txn->getTaskZooKeeperPath().empty() || !isRepeatedByDDLWorker())
        throw;

    /// The same task object must not be executed again, it has lost its operations (DDLTaskBase::makeQueryContext). With another
    /// code the task is read from Keeper again, with its log pointer.
    const String message = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
    if (committed)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "The task of the Replicated database is committed, do not repeat the statement: {}", message);
    throw Exception(ErrorCodes::ABORTED, "The task of the Replicated database must be started anew, nothing is committed: {}", message);
}

std::shared_ptr<CommittedSteps> StorageSharedMergeTree::getCommittedSteps(const ContextPtr & query_context) const
{
    if (query_context)
    {
        std::lock_guard lock(committed_steps_mutex);
        if (auto it = committed_steps.find(query_context.get()); it != committed_steps.end())
            return it->second;
    }
    return std::make_shared<CommittedSteps>();
}

Pipe StorageSharedMergeTree::alterPartition(
    const StorageMetadataPtr & metadata_snapshot, const PartitionCommands & commands, ContextPtr query_context)
{
    /// No exceptions, so that a command added later is refused too. Among them are commands that would write into the directory of the
    /// source table (FREEZE), and commands about the detached parts, of which such a table has none.
    if (isSnapshotMount() && !commands.empty())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table {} mounts the parts of a lightweight snapshot, it does not support {}",
            getStorageID().getNameForLogs(), commands.front().typeToString());

    /// All the commands in one call: it returns the results of all of them (`alter_partition_verbose_result`).
    const auto steps = std::make_shared<CommittedSteps>();
    {
        std::lock_guard lock(committed_steps_mutex);
        committed_steps[query_context.get()] = steps;
    }
    SCOPE_EXIT({
        std::lock_guard lock(committed_steps_mutex);
        committed_steps.erase(query_context.get());
    });

    try
    {
        return MergeTreeData::alterPartition(metadata_snapshot, commands, query_context);
    }
    catch (...)
    {
        if (query_context->getZooKeeperMetadataTransaction())
            leaveDatabaseTask(query_context, steps->any());
        if (!steps->any())
            throw;

        const String text = "A part of the statement is committed, do not repeat it: " + steps->describe();
        if (query_context->isDDLOrOnClusterInternal())
            rethrowCommitted(text, /*may_keep_code=*/ false);
        if (auto * e = current_exception_cast<Exception *>())
            e->addMessage("{}", text);
        throw;
    }
}

StorageSharedMergeTree::PartitionTargets StorageSharedMergeTree::readPartitionTargets(const std::set<String> & partition_ids) const
{
    PartitionTargets res;
    auto zookeeper = getZooKeeper();
    /// The session can be another one than the one that committed, and behind it.
    const String virtual_parts_path = fs::path(zookeeper_path) / "virtual_parts";
    zookeeper->sync(virtual_parts_path);
    Coordination::Stat virtual_parts_stat;
    zookeeper->get(virtual_parts_path, &virtual_parts_stat);
    res.view_zxid = virtual_parts_stat.mzxid;

    const Strings ids(partition_ids.begin(), partition_ids.end());
    for (size_t begin = 0; begin < ids.size(); begin += TARGETS_BATCH)
    {
        Strings paths;
        for (size_t i = begin; i < std::min(ids.size(), begin + TARGETS_BATCH); ++i)
            paths.push_back(fs::path(zookeeper_path) / "parts" / ids[i]);
        auto stats = zookeeper->exists(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (stats[i].error == Coordination::Error::ZOK)
                res.partitions[ids[begin + i]] = stats[i].stat.mzxid;
            else if (stats[i].error == Coordination::Error::ZNONODE)
                /// Gone: an older instance is below the zxid of the view, a partition created again later is above it.
                res.partitions[ids[begin + i]] = res.view_zxid;
            else
                throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
        }
    }
    return res;
}

void StorageSharedMergeTree::triggerAfterPartitionCommand()
{
    parts_updater.trigger();
    background_operations_assignee.trigger();
    /// A drop range written by the command is reduced as soon as possible, not after half a sleep period (design 5.6).
    reduce_blocking_parts_task.trigger();
}

void StorageSharedMergeTree::waitForPartitionCommand(
    bool cross_table_command, const std::set<String> & partition_ids, const ContextPtr & query_context, bool is_attach) const
{
    /// After a command is applied: this replica sees it at once (design 5.12). The cross-table commands (MOVE/REPLACE/ATTACH FROM)
    /// follow `shared_merge_tree_sync_parts_on_partition_operations`; the others follow `alter_sync` (design 5.7): 0 does not
    /// sync even locally, 1 waits for this replica, 2/3 waits for this replica and then for the target replicas (agy M3.1).
    if (partition_ids.empty())
        return;
    bool sync = true;
    UInt64 alter_sync = 1;
    if (query_context)
    {
        const auto & settings = query_context->getSettingsRef();
        const bool sync_partition_operations = settings[Setting::shared_merge_tree_sync_parts_on_partition_operations];
        if (cross_table_command)
            sync = sync_partition_operations;
        else
        {
            alter_sync = settings[Setting::alter_sync];
            /// ATTACH is one of the commands of the setting ("after MOVE|REPLACE|ATTACH partition operations").
            sync = alter_sync >= 1 || (is_attach && sync_partition_operations);
        }
    }
    if (!sync)
        return;

    /// Only the partitions of the command: a part of another partition that cannot be loaded does not matter for it.
    const auto targets = readPartitionTargets(partition_ids);
    parts_updater.updateUntilApplied(targets.view_zxid, targets.partitions);
    if (!cross_table_command && query_context && alter_sync >= 2)
        waitForReplicasToSeeParts(targets.partitions, targets.view_zxid, alter_sync, query_context);
}

}
