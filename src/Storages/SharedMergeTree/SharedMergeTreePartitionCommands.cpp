#include <Storages/StorageSharedMergeTree.h>

#include <Storages/SharedMergeTree/CommittedStatement.h>
#include <Storages/SharedMergeTree/DatabaseDDLOperations.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/OutdatedPartsQuorumThread.h>
#include <Storages/SharedMergeTree/ReduceBlockingPartsTask.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/EphemeralLockInZooKeeper.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/PartitionCommands.h>
#include <Storages/StorageProxy.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <Core/Settings.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <base/sleep.h>

#include <algorithm>
#include <chrono>
#include <exception>
#include <functional>
#include <set>


/** The partition commands of SharedMergeTree (design 5.6, 5.12): drop ranges ("blocking parts") written by DROP/DETACH
  * PARTITION, TRUNCATE, REPLACE and MOVE; DROP/DETACH PART without a range; ATTACH and ATTACH FROM; FORGET.
  *
  * Every command is one Keeper multi (with the disk transaction of the shared tree when it links or moves files) that sets
  * `alter_partition_version` with the version read before (the mutual exclusion of the partition commands, as RMT) and removes
  * its block number locks, each checked as the instance it was created as. A lost answer (a hardware error) is decided after
  * the session fence (design 5.6 item 5):
  *   - one of its locks still there as the same instance, or one of the nodes it sets with a version still unchanged: the multi
  *     was not applied (it removes all of them at once); it is sent again with the same block numbers while all its locks are
  *     still the same instances (a command without locks: with the current session); a lock gone: ABORTED;
  *   - otherwise the records it creates (its range, its new parts) in the same partition instances prove it applied;
  *   - otherwise the outcome is unknown: UNKNOWN_STATUS_OF_TRANSACTION, nothing is undone, nothing is redone with a new snapshot.
  *     None of its locks is ours then (it would have been decided "not applied"), so nothing of a live session is kept.
  * A command that is a task of a Replicated database is committed together with the task (DatabaseDDLOperations); then, and for
  * FORGET, which creates nothing, a memo id in the multi decides.
  */

namespace ProfileEvents
{
    extern const Event SharedMergeTreePartitionOperationRetries;
}

namespace DB
{

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool allow_replace_partition_from_empty_source;
}

namespace FailPoints
{
    extern const char smt_commit_write_zk_fail_before_op[];
    extern const char smt_commit_write_zk_fail_after_op[];
    extern const char smt_clone_partition_pause_before_commit[];
    extern const char smt_restore_attach_retry[];
    extern const char smt_write_barrier_pause_before_send[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int CANNOT_FORGET_PARTITION;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_DROPPED;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool always_use_copy_instead_of_hardlinks;
}

static String partName(const MergeTreePartInfo & part_info)
{
    /// As StorageReplicatedMergeTree::getPartNamePossiblyFake (R:7226); the shared directory is always format version 1.
    return part_info.getPartNameV1();
}

namespace
{

constexpr size_t MAX_RESENDS = 10;
constexpr size_t MAX_RETRIES = 1000;

LoggerPtr commandsLog()
{
    return getLogger("SharedMergeTreePartitionCommands");
}

ZooKeeperWithFaultInjectionPtr withoutFaults(const zkutil::ZooKeeperPtr & zookeeper)
{
    return ZooKeeperWithFaultInjection::createInstance(0, 0, zookeeper, "SharedMergeTreePartitionCommands", commandsLog());
}

/// A partition command needs an active replica (as RMT: assertNotReadonly) with a known shared directory.
void assertWritable(const StorageSharedMergeTree & table)
{
    if (table.isTableReadOnly() || table.getSharedPathOnDisk().empty())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} is in readonly mode", table.getStorageID().getNameForLogs());
    /// alterPartition() refuses all the commands of such a table already.
    if (table.isSnapshotMount())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table {} mounts the parts of a lightweight snapshot, it cannot be changed", table.getStorageID().getNameForLogs());
}

/// Cross-table commands need the same Keeper metadata disk (design 5.12: the disk names may differ).
void assertSameSharedDisk(const StorageSharedMergeTree & lhs, const StorageSharedMergeTree & rhs)
{
    auto a = lhs.getSharedDisk()->getMetadataStorage();
    auto b = rhs.getSharedDisk()->getMetadataStorage();
    if (a->getZooKeeperName() != b->getZooKeeperName() || a->getZooKeeperPath() != b->getZooKeeperPath())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables {} and {} are not on the same shared disk",
            lhs.getStorageID().getNameForLogs(), rhs.getStorageID().getNameForLogs());
}

/// always_use_copy_instead_of_hardlinks = 1 asks for an independent copy of the part. The shared-tree partition commands link
/// parts whole (design 5.12) and do not copy, so they refuse it instead of silently hardlinking.
void assertHardlinkCloningAllowed(const StorageSharedMergeTree & table, const String & what)
{
    if ((*table.getSettings())[MergeTreeSetting::always_use_copy_instead_of_hardlinks])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "{}: SharedMergeTree does not support always_use_copy_instead_of_hardlinks = 1 for partition cloning", what);
}

/// A block number lock of the command, as the instance it was created as.
struct LockRef
{
    String path;
    int64_t czxid = 0;
    int64_t owner = 0;
};

LockRef statLock(const zkutil::ZooKeeperPtr & zookeeper, const String & path)
{
    Coordination::Stat stat;
    if (!zookeeper->exists(path, &stat))
        throw Exception(ErrorCodes::ABORTED, "The block number lock {} disappeared right after it was taken", path);
    return {.path = path, .czxid = stat.czxid, .owner = stat.ephemeralOwner};
}

/// The removal of a lock of the command in its multi: as the instance it was created as (design 5.6 item 5).
void removeLock(Coordination::Requests & ops, const LockRef & lock)
{
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(lock.path, -1, lock.czxid, lock.owner));
    ops.emplace_back(zkutil::makeRemoveRequest(lock.path, -1));
}

/// A node the multi sets with a version.
struct VersionedNode
{
    String path;
    int64_t czxid = 0;
    int32_t version = 0;
};

VersionedNode readAlterPartitionVersion(const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper)
{
    const String path = fs::path(storage.zookeeper_path) / "alter_partition_version";
    Coordination::Stat stat;
    zookeeper->get(path, &stat);
    return {.path = path, .czxid = stat.czxid, .version = stat.version};
}

Coordination::RequestPtr setVersioned(const VersionedNode & node)
{
    return zkutil::makeSetRequest(node.path, "", node.version);
}

/// The new records of a command carry the structure version of the table they are written into: the multi checks that it is
/// still that version (design 5.7, as an insert and a merge do). A command whose table changed structure meanwhile stops: it
/// is not sent again with a stale version.
Coordination::RequestPtr checkStructureVersion(const StorageSharedMergeTree & table, const StorageMetadataPtr & metadata_snapshot)
{
    return zkutil::makeCheckRequest(fs::path(table.zookeeper_path) / "metadata", metadata_snapshot->getMetadataVersion());
}

Int32 readStructureVersion(const StorageSharedMergeTree & table, const zkutil::ZooKeeperPtr & zookeeper)
{
    Coordination::Stat stat;
    zookeeper->get(fs::path(table.zookeeper_path) / "metadata", &stat);
    return stat.version;
}

void assertStructureVersion(const StorageSharedMergeTree & table, const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot)
{
    const Int32 version = readStructureVersion(table, zookeeper);
    if (version != metadata_snapshot->getMetadataVersion())
        throw Exception(ErrorCodes::ABORTED, "The structure of table {} changed during the command (version {} -> {}): run it again",
            table.getStorageID().getNameForLogs(), metadata_snapshot->getMetadataVersion(), version);
}

/// What decides a lost answer of one command.
struct OutcomeCheck
{
    std::vector<VersionedNode> versioned;
    std::vector<LockRef> locks;
    std::set<std::pair<String, int64_t>> instances;   /// `block_numbers/<p>` paths and their czxid.
    Strings proof_records;
    /// Decides instead of all of these: one node per multi, created by it.
    std::optional<SharedMergeTreePublishMemo> memo = {};
    /// The task of a Replicated database in the same multi.
    DatabaseDDLOperations * database_ddl = nullptr;
    /// The other table of a cross-table command: the write barrier of the source table and of the target table are both in the multi.
    const StorageSharedMergeTree * other_table = nullptr;

    void addInstance(const String & block_numbers_path, int64_t czxid, Coordination::Requests & ops)
    {
        if (instances.emplace(block_numbers_path, czxid).second)
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(block_numbers_path, -1, czxid));
    }
};

CommitOutcome decideOutcome(const StorageSharedMergeTree & storage, const OutcomeCheck & check)
{
    try
    {
        /// The main session after the fence: no request of the old session can be applied after these reads (design 4.3).
        auto zookeeper = storage.getZooKeeperAfterFence();
        for (const auto & lock : check.locks)
        {
            Coordination::Stat stat;
            if (zookeeper->exists(lock.path, &stat) && stat.czxid == lock.czxid && stat.ephemeralOwner == lock.owner)
                return CommitOutcome::NotCommitted;   /// The multi removes every lock of the command.
        }
        for (const auto & node : check.versioned)
        {
            Coordination::Stat stat;
            if (zookeeper->exists(node.path, &stat) && stat.czxid == node.czxid && stat.version == node.version)
                return CommitOutcome::NotCommitted;   /// The multi sets every one of them.
        }
        if (check.proof_records.empty())
            return CommitOutcome::Unknown;
        for (const auto & [path, czxid] : check.instances)
        {
            Coordination::Stat stat;
            if (!zookeeper->exists(path, &stat) || stat.czxid != czxid)
                return CommitOutcome::Unknown;
        }
        for (const auto & path : check.proof_records)
            if (!zookeeper->exists(path))
                return CommitOutcome::Unknown;
        return CommitOutcome::Committed;
    }
    catch (...)
    {
        tryLogCurrentException(commandsLog(), "Cannot decide the outcome of a partition command");
        return CommitOutcome::Unknown;
    }
}

bool locksStillOurs(const StorageSharedMergeTree & storage, const std::vector<LockRef> & locks)
{
    try
    {
        auto zookeeper = storage.getZooKeeperAfterFence();
        for (const auto & lock : locks)
        {
            Coordination::Stat stat;
            if (!zookeeper->exists(lock.path, &stat) || stat.czxid != lock.czxid || stat.ephemeralOwner != lock.owner)
                return false;
        }
        return true;
    }
    catch (...)
    {
        return false;
    }
}

/// Releases the block number locks of a command that is abandoned (an unknown outcome or an abort): the holders are marked
/// unlocked (their destructors must not remove by path alone), then every lock is removed as the instance it was created as
/// (design 5.6 item 5; a recreated block-0 after FORGET is a different instance and stays).
void abandonLocks(StorageSharedMergeTree & storage, const OutcomeCheck & check, const std::function<void()> & mark_unlocked)
{
    if (mark_unlocked)
        mark_unlocked();
    for (const auto & lock : check.locks)
        storage.releaseBlockNumberLock(lock.path, lock.czxid, lock.owner);
}

/// The last requests of a command: the task of the Replicated database it is, if it is one.
void addDatabaseDDL(
    const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, DatabaseDDLOperations * database_ddl, OutcomeCheck & check,
    Coordination::Requests & ops)
{
    if (!database_ddl)
        return;
    database_ddl->addTo(ops);
    check.database_ddl = database_ddl;
    check.memo.emplace(makePublishMemo(storage, zookeeper));
}

/// Sends the multi of a command (with the disk transaction if there is one; that transaction checks the session itself) and
/// decides a lost answer. Returns ZOK or the user error of the multi (nothing applied: the caller reads again).
/// `failed_op`, if given, is set to the index in `ops` of the request that refused the multi (a user error), when it is known.
/// Anything but a success or a refusal by a request of the multi is an unknown outcome: also an exception, or a user error without
/// responses.
Coordination::Error commitCommand(
    StorageSharedMergeTree & storage, const String & what, const MetadataTransactionPtr & transaction,
    const Coordination::Requests & ops, OutcomeCheck & check, const std::function<void()> & mark_unlocked,
    std::optional<size_t> * failed_op = nullptr)
{
    std::vector<SharedMergeTreeWriteBarrier> barriers{storage.getWriteBarrier()};
    if (check.other_table && check.other_table != &storage)
        barriers.push_back(check.other_table->getWriteBarrier());

    for (size_t attempt = 0;; ++attempt)
    {
        /// The current session of the table; after a lost answer the old one may be finalized (only the restarting thread
        /// replaces it), so a resend uses the session after the fence (the main session of the server, re-initialized on a
        /// lost session). The staged state of the disk transaction was read once before the fence and is re-checked by the
        /// multi itself, so it stays valid for the resend.
        const auto session = attempt == 0 ? storage.getZooKeeper() : storage.getZooKeeperAfterFence();
        const auto sender = session->getArgs();   /// Of this very send: its fence decides.
        auto keeper = withoutFaults(session);
        /// The official fail points of a commit to the shared tree (the insert commit uses them the same way).
        fiu_do_on(FailPoints::smt_commit_write_zk_fail_before_op, { keeper->forceFailureBeforeOperation(); });
        fiu_do_on(FailPoints::smt_commit_write_zk_fail_after_op, { keeper->forceFailureAfterOperation(); });

        Coordination::Requests requests = ops;
        if (check.memo)
            check.memo->addRequests(requests, what);
        const size_t barrier_begin = requests.size();
        for (const auto & barrier : barriers)
            barrier.addTo(requests);

        auto code = Coordination::Error::ZOPERATIONTIMEOUT;
        Coordination::Responses responses;
        size_t first_request = 0;
        std::exception_ptr error;
        try
        {
            if (transaction)
            {
                TransactionCommitOptionsVariant options = MetaInKeeperCommitOptions<ZooKeeperWithFaultInjection>{
                    .need_rollback_blobs = false, .may_retry = true, .zookeeper = keeper.get(), .additional_requests = requests};
                auto outcome = getKeeperOutcome(transaction->tryCommit(options));
                /// The table requests with the same barrier come first, so this is a directory that was closed or dropped before the send.
                if (outcome.barrier_failed)
                    throw Exception(ErrorCodes::TABLE_IS_DROPPED,
                        "{} was not applied: a table it writes is dropped or is being dropped, or is closed on this server ({})", what, outcome.code);
                code = outcome.code;
                responses = std::move(outcome.responses);
                first_request = outcome.first_additional_request_idx;
            }
            else
            {
                FailPointInjection::pauseFailPoint(FailPoints::smt_write_barrier_pause_before_send);
                code = keeper->tryMulti(requests, responses, /*check_session_valid=*/ true);
            }
        }
        catch (...)
        {
            if (isTableDroppedException())
                throw;
            /// Does not prove that nothing was sent.
            const auto * keeper_error = current_exception_cast<const Coordination::Exception *>();
            if (!keeper_error || !Coordination::isHardwareError(keeper_error->code))
                error = std::current_exception();
            tryLogCurrentException(commandsLog(), "Failed to commit " + what);
            code = Coordination::Error::ZOPERATIONTIMEOUT;
            responses.clear();
        }

        if (code == Coordination::Error::ZOK)
        {
            if (check.database_ddl)
                check.database_ddl->setCommitted();
            return code;
        }
        if (code == Coordination::Error::ZBADARGUMENTS)
            return code;   /// Refused before it was sent.
        if (Coordination::isUserError(code) && !responses.empty())
        {
            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            if (failed < first_request)
                return code;   /// A request of the disk.
            const size_t failed_request = failed - first_request;
            /// Thrown here: the codes are those of a conflict, which many commands try again.
            throwIfBarrierRefused(barriers, barrier_begin, failed_request, code);
            /// Before any conflict of the table is looked for: the requests of the database have the same error codes.
            if (check.database_ddl && check.database_ddl->contains(failed_request))
                check.database_ddl->throwRefused(what, code);
            if (check.memo && failed_request == ops.size() && attempt + 1 < MAX_RESENDS)
            {
                LOG_INFO(commandsLog(), "{}: memo bucket {} was closed, choosing a new one", what, check.memo->bucket_path);
                check.memo.emplace(makePublishMemo(storage, session));
                continue;
            }
            if (failed_op)
                *failed_op = failed_request;
            return code;
        }

        const auto outcome = check.memo ? decideByMemo(storage, *check.memo, check.database_ddl, sender) : decideOutcome(storage, check);
        LOG_INFO(commandsLog(), "{}: the answer was lost ({}), decided: {}", what, code,
            outcome == CommitOutcome::Committed ? "committed" : outcome == CommitOutcome::NotCommitted ? "not committed" : "unknown");
        if (outcome == CommitOutcome::Committed)
        {
            if (check.database_ddl)
                check.database_ddl->setCommitted();
            return Coordination::Error::ZOK;
        }
        if (outcome == CommitOutcome::Unknown)
        {
            if (check.database_ddl)
                check.database_ddl->setUnknown();
            abandonLocks(storage, check, mark_unlocked);
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "The outcome of {} is unknown (Keeper error {}): it may have been applied; nothing is undone", what, code);
        }
        if (error)
            std::rethrow_exception(error);   /// Not a lost answer: it would fail again.
        if (attempt + 1 >= MAX_RESENDS)
        {
            abandonLocks(storage, check, mark_unlocked);
            throw Exception(ErrorCodes::ABORTED, "{} was not applied after {} attempts (Keeper error {})", what, MAX_RESENDS, code);
        }
        if (!locksStillOurs(storage, check.locks))
        {
            abandonLocks(storage, check, mark_unlocked);
            throw Exception(ErrorCodes::ABORTED,
                "{} was not applied and its block number lock is gone (the session was lost): run it again", what);
        }
        /// Not applied and still protected by the same locks: the same request again (the same block numbers).
    }
}

void countRetry()
{
    ProfileEvents::increment(ProfileEvents::SharedMergeTreePartitionOperationRetries);
}

/// A drop range: blocks [0, N-1] of the partition, level MAX_LEVEL, mutation version MAX_BLOCK_NUMBER (design 5.6, R:7241-7288).
struct DropRange
{
    String name;
    MergeTreePartInfo info;
    std::optional<EphemeralLockInZooKeeper> lock;
    LockRef lock_ref;
    int64_t partition_czxid = 0;   /// The instance of the partition: the czxid of `block_numbers/<p>`.
};

/// Takes the delimiting block number N; without a lock (N == 0, an empty partition) there is nothing to drop (R:7270).
DropRange makeDropRange(StorageSharedMergeTree & storage, const String & partition_id, const zkutil::ZooKeeperPtr & zookeeper)
{
    DropRange range;
    range.lock = storage.allocateBlockNumber(partition_id, withoutFaults(zookeeper), {}, storage.committingBlockLockData(CommittingBlock::Op::NewPart));
    range.lock_ref = statLock(zookeeper, range.lock->getPath());
    const UInt64 right = range.lock->getNumber();
    if (right == 0)
    {
        range.lock.reset();   /// Removed by its holder.
        return range;
    }
    range.info = MergeTreePartInfo(partition_id, 0, right - 1, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);
    range.name = partName(range.info);
    Coordination::Stat partition_stat;
    if (!zookeeper->exists(fs::path(storage.zookeeper_path) / "block_numbers" / partition_id, &partition_stat))
        throw Exception(ErrorCodes::ABORTED, "Partition {} was removed while its block number was taken", partition_id);
    range.partition_czxid = partition_stat.czxid;
    return range;
}

UInt64 queryLockTimeout(const StorageSharedMergeTree & storage)
{
    if (CurrentThread::isInitialized())
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            return query_context->getSettingsRef()[Setting::lock_acquire_timeout].totalSeconds();
    return storage.getContext()->getSettingsRef()[Setting::lock_acquire_timeout].totalSeconds();
}

std::function<void()> makeCheckInterrupted(const StorageSharedMergeTree & storage)
{
    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            process_list_element = query_context->getProcessListElement();
    return [&storage, process_list_element]()
    {
        /// shutdown_prepared_called: DROP and DETACH TABLE set it before they wait for the table lock this command holds.
        if (storage.shutdown_called || storage.shutdown_prepared_called)
            throw Exception(ErrorCodes::ABORTED, "Table {} is shutting down", storage.getStorageID().getNameForLogs());
        if (process_list_element && !process_list_element->checkTimeLimit())
            throw Exception(ErrorCodes::ABORTED, "Query was cancelled");
    };
}

/// Waits (`lock_acquire_timeout`) for the in-range block number locks to disappear (R:9033-9103). The own lock is at N, not
/// < N; a command only waits for smaller numbers, so there is no cycle. Timeout: the command fails and writes no range.
void waitForInRangeLocks(
    const StorageSharedMergeTree & storage, const String & partition_id, const MergeTreePartInfo & range,
    const std::function<void()> & check_interrupted)
{
    const UInt64 timeout = queryLockTimeout(storage);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(timeout);
    auto zookeeper = storage.getZooKeeper();
    const fs::path block_numbers_path = fs::path(storage.zookeeper_path) / "block_numbers" / partition_id;
    for (;;)
    {
        check_interrupted();
        Strings locks;
        if (zookeeper->tryGetChildren(block_numbers_path, locks) != Coordination::Error::ZOK)
            throw Exception(ErrorCodes::ABORTED, "Partition {} was removed while the command waited", partition_id);
        bool present = false;
        for (const auto & lock_name : locks)
            if (lock_name.starts_with("block-")
                && parse<UInt64>(lock_name.c_str() + 6, lock_name.size() - 6) <= static_cast<UInt64>(range.max_block))
                present = true;
        if (!present)
            return;
        if (std::chrono::steady_clock::now() >= deadline)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "Timeout of {} seconds while waiting for the in-flight operations of partition {}", timeout, partition_id);
        sleepForMilliseconds(100);
    }
}

/// A source part as it is in Keeper (no local object is needed: its files are in the shared tree).
struct SourcePart
{
    String name;
    Coordination::Stat stat;
    String record;   /// The record (its structure version goes into the detached copy, stateless fix plan item 15).
};

struct SourceParts
{
    std::vector<SourcePart> parts;
    /// `parts/<partition>` as of the very listing the parts come from; empty if the partition does not exist. The multi of the
    /// command checks it: a drop range, a new part and a merge all set this node (a version read later would not do: a range
    /// written in between leaves the records of the dropped parts as they are).
    std::optional<Coordination::Stat> partition_stat;
};

/// The active part records of the partition inside `range`, read from Keeper: no intentions, no ranges, and nothing a drop
/// range that is not reduced yet covers (those parts are dropped already: they must not come back).
/// std::nullopt: a record listed in this round was gone when it was read (a merge or a mutation consumed it); the caller reads
/// again (its retry loop). A partition that is not there has no source (an empty list). `zookeeper`: a session of `storage`.
std::optional<SourceParts> readSourceParts(
    const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id,
    const MergeTreePartInfo & range)
{
    SourceParts out;
    const fs::path partition_path = fs::path(storage.zookeeper_path) / "parts" / partition_id;
    Strings children;
    Coordination::Stat partition_stat;
    const auto code = zookeeper->tryGetChildren(partition_path, children, &partition_stat);
    if (code == Coordination::Error::ZNONODE)
        return out;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, partition_path);
    out.partition_stat = partition_stat;
    std::vector<MergeTreePartInfo> drop_ranges;
    for (const auto & child : children)
        if (auto info = MergeTreePartInfo::tryParsePartName(child, storage.format_version); info && info->isFakeDropRangePart())
            drop_ranges.push_back(*info);
    Strings paths;
    for (const auto & child : children)
    {
        if (MergeMutateIntention::isIntention(child))
            continue;
        auto info = MergeTreePartInfo::tryParsePartName(child, storage.format_version);
        if (info && !info->isFakeDropRangePart() && range.contains(*info)
            && std::ranges::none_of(drop_ranges, [&](const auto & drop) { return drop.contains(*info); }))
            paths.push_back(partition_path / child);
    }
    const auto records = tryGetInBatches(zookeeper, paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (records[i].error == Coordination::Error::ZNONODE)
        {
            LOG_INFO(commandsLog(), "Source part {} went away while it was read, reading the partition again", paths[i]);
            return std::nullopt;
        }
        if (records[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(records[i].error, paths[i]);
        out.parts.push_back({.name = fs::path(paths[i]).filename(), .stat = records[i].stat, .record = records[i].data});
    }
    return out;
}

/// The parts of a command are still the ones that were listed.
void checkSourcePartition(Coordination::Requests & ops, const String & partition_path, const SourceParts & source_parts)
{
    if (source_parts.partition_stat)
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
            partition_path, source_parts.partition_stat->version, source_parts.partition_stat->czxid));
}

/// Whether the parts can be taken with this snapshot of the source. False: a part is newer than the snapshot (an ALTER came in
/// between), read everything again. `allow_older_parts`: the new parts keep the versions of the old ones (the same table).
/// `source_zookeeper`: the session of the source that read `source_version` (CrossTableStructures). It sees every ALTER entry up
/// to that version, and the mutations of the source must not be replaced by what a session of another table sees.
bool checkSourcePartVersions(
    StorageSharedMergeTree & source, const zkutil::ZooKeeperPtr & source_zookeeper, const std::vector<SourcePart> & parts,
    Int32 source_version, bool allow_older_parts, const String & what)
{
    std::optional<Int32> oldest;
    String oldest_name;
    for (const auto & part : parts)
    {
        const Int32 version = StorageSharedMergeTree::PartRecord::parse(part.record).metadata_version;
        if (version > source_version)
            return false;
        if (version < source_version && (!oldest || version < *oldest))
        {
            oldest = version;
            oldest_name = part.name;
        }
    }
    if (!oldest || allow_older_parts)
        return true;

    /// The entries first, then the history: the truncation removes an entry and raises `removed` in one multi, so an entry
    /// missing in the first read is seen in the second.
    source.mutations.update(source_zookeeper, {});
    const auto history = SharedMergeTreeAlterHistory::parse(source_zookeeper->get(fs::path(source.zookeeper_path) / "alter_history"));
    /// An old part attached after the truncation: nobody can say any more what it needs.
    const bool unknown = history.removed > *oldest;
    if (unknown || source.mutations.hasReadConversionsBetween(*oldest, source_version))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot execute {}: part {} of table {} has the structure version {} and the table has {}: {}. "
            "Wait until the mutations of the table are finished, or run OPTIMIZE TABLE ... PARTITION ... FINAL on it, and try again",
            what, oldest_name, source.getStorageID().getNameForLogs(), *oldest, source_version,
            unknown ? "the ALTERs between them are not kept any more"
                    : "a column, an index or a projection was dropped, renamed or changed between them");
    return true;
}

/// The unapplied patch parts of the source partition (design 5.9): DETACH, MOVE and REPLACE refuse a source with a patch
/// whose data version is above the oldest source part (as MergeTreeData::assertNoPatchesForParts). Read directly from Keeper
/// (another replica may have published a patch that this replica has not loaded yet).
///
/// Returns the version of the `parts` root read before the patches (-1: no sources): every publish of a patch sets this node, so
/// a multi that checks the version fails if another replica published a patch after this check (agy M1).
int32_t assertNoPatchesForSources(
    const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id,
    const std::vector<SourcePart> & sources)
{
    if (sources.empty())
        return -1;
    Int64 min_data_version = std::numeric_limits<Int64>::max();
    for (const auto & source : sources)
        min_data_version = std::min(min_data_version, MergeTreePartInfo::fromPartName(source.name, storage.format_version).getDataVersion());
    const fs::path parts_root = fs::path(storage.zookeeper_path) / "parts";
    Coordination::Stat parts_root_stat;
    Strings patch_partitions;
    for (const auto & child : zookeeper->getChildren(parts_root, &parts_root_stat))
        if (isPatchPartitionId(child) && getOriginalPartitionIdOfPatch(child) == partition_id)
            patch_partitions.push_back(child);
    size_t num_patches = 0;
    for (const auto & patch_partition : patch_partitions)
    {
        Strings names;
        const auto error = zookeeper->tryGetChildren(fs::path(storage.zookeeper_path) / "parts" / patch_partition, names);
        if (error == Coordination::Error::ZNONODE)
            continue;   /// The patch partition is gone: no unapplied patch there.
        if (error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(error, fs::path(storage.zookeeper_path) / "parts" / patch_partition);
        for (const auto & name : names)
        {
            if (MergeMutateIntention::isIntention(name))
                continue;
            auto info = MergeTreePartInfo::tryParsePartName(name, storage.format_version);
            if (info && !info->isFakeDropRangePart() && info->getDataVersion() > min_data_version)
                ++num_patches;
        }
    }
    if (num_patches > 0)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot execute this command because there are {} unapplied patch parts for partition {}; run ALTER TABLE ... APPLY PATCHES first",
            num_patches, partition_id);
    return parts_root_stat.version;
}

/// Serializes the system columns to invalidate for a part cloned to `target_info` (a patch part: none). Reuses the official
/// writeInvalidatedSystemColumns format (writeEscapedString + '\n', IMergeTreeDataPart.cpp:1887-1893).
String serializeInvalidatedSystemColumns(const MergeTreePartInfo & target_info)
{
    const NameSet columns = IMergeTreeDataPart::getSystemColumnsToInvalidate(target_info);
    if (columns.empty())
        return {};
    WriteBufferFromOwnString out;
    IMergeTreeDataPart::writeInvalidatedSystemColumns(out, columns);
    return out.str();
}

void hardlinkTreeImpl(IMetadataStorage & metadata, IMetadataTransaction & transaction, const fs::path & src, const fs::path & dst,
    const NameSet & skip_files)
{
    transaction.createDirectoryRecursive(dst);
    for (const auto & child : metadata.listDirectory(src))
    {
        const fs::path name = fs::path(child).filename();
        if (skip_files.contains(name.string()))
            continue;
        const fs::path src_child = src / name;
        if (metadata.existsDirectory(src_child))
            hardlinkTreeImpl(metadata, transaction, src_child, dst / name, {});
        else
            transaction.createHardLink(src_child, dst / name);
    }
}

/// Hardlinks the part directory `src` to `dst` (paths on the shared disk) through the transaction, from the metadata of the
/// shared tree (the part need not be loaded here; the cache of this server is refreshed first, as loadSharedPartObject does).
/// A Packed part is one `data.packed` file node and is hardlinked whole (design 5.12): its structure version lives in Keeper,
/// not inside the archive, so nothing inside the archive is rewritten. `skip_files` are not linked; a clone to a new block
/// number must not keep the source's invalidated_system_columns.txt (its block numbers belong to the source). When `target_info`
/// is set (a clone to a new block number), _block_number/_block_offset are invalidated in a separate file of the target; a
/// DETACH passes no `target_info` and keeps the source part's identity, so its invalidated file is hardlinked as it is.
void hardlinkPart(IMetadataStorage & metadata, IMetadataTransaction & transaction, const fs::path & src, const fs::path & dst,
    const NameSet & skip_files, const std::optional<MergeTreePartInfo> & target_info = std::nullopt)
{
    metadata.updateCache({src.string()}, /*recursive=*/ true, /*enforce_fresh=*/ false, nullptr);
    if (!metadata.existsDirectory(src) || metadata.isDirectoryEmpty(src))
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "The directory of part {} is not in the shared tree", src.string());
    hardlinkTreeImpl(metadata, transaction, src, dst, skip_files);
    if (target_info)
        if (const String serialized = serializeInvalidatedSystemColumns(*target_info); !serialized.empty())
            transaction.writeInlineDataToFile(dst / IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, serialized);
}

/// DETACH (stateless fix plan item 15): the part is hardlinked into detached/ without a `metadata_version.txt` of the source
/// (a hard link to it would be changed below together with the source), and the structure version of its record is written
/// there in the same disk transaction (the official file, METADATA_VERSION_FILE_NAME, as writeMetadataVersion writes it; it
/// is not in checksums.txt). The shared parts keep their version only in Keeper; ATTACH reads the file back.
void detachPart(IMetadataStorage & metadata, IMetadataTransaction & transaction, const fs::path & src, const fs::path & dst,
    const String & record)
{
    hardlinkPart(metadata, transaction, src, dst, {IMergeTreeDataPart::METADATA_VERSION_FILE_NAME});
    const Int32 metadata_version = StorageSharedMergeTree::PartRecord::parse(record).metadata_version;
    transaction.writeInlineDataToFile(dst / IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, toString(metadata_version));
}

/// The structure version of a detached part (stateless fix plan item 15): `metadata_version.txt` strictly parsed (only
/// digits, not above the table version), else CORRUPTED_DATA (the plan says BAD_DATA_PART, which is not an error code); no file (a very old detached part, a RESTORE): the table
/// version (the fallback of MergeTreeData::loadPartAndFixMetadataImpl).
Int32 detachedPartMetadataVersion(const DiskPtr & disk, const fs::path & source_dir, Int32 table_metadata_version)
{
    const fs::path file = source_dir / IMergeTreeDataPart::METADATA_VERSION_FILE_NAME;
    if (!disk->existsFile(file))
        return table_metadata_version;
    String content;
    {
        auto in = disk->readFile(file, getReadSettings());
        readStringUntilEOF(content, *in);
    }
    std::optional<Int32> version;
    if (!content.empty() && content.size() <= 10 && std::ranges::all_of(content, [](char c) { return c >= '0' && c <= '9'; }))
        if (UInt64 value = std::stoull(content); value <= static_cast<UInt64>(table_metadata_version))
            version = static_cast<Int32>(value);
    if (!version)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The structure version in {} is not valid for a table at version {}: '{}'",
            file.string(), table_metadata_version, content);
    return *version;
}

/// A name under `dir` that is not taken: `name`, else `name_tryN` (as IMergeTreeDataPart::getRelativePathForPrefix).
String freeDirectoryName(IMetadataStorage & metadata, const fs::path & dir, const String & name)
{
    for (size_t i = 0; i < 1000; ++i)
    {
        String candidate = i == 0 ? name : name + "_try" + std::to_string(i);
        metadata.invalidateCache(dir / candidate);
        if (!metadata.existsFileOrDirectory(dir / candidate))
            return candidate;
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot find a free name for {} in {}", name, dir.string());
}

/// A new block number of `table` for a new part; a number whose directory is still in the shared tree (block numbers of a
/// forgotten partition start from 0 again, design 5.12) is skipped, as an insert does.
struct NewPart
{
    std::optional<EphemeralLockInZooKeeper> lock;
    LockRef lock_ref;
    String name;
    int64_t partition_czxid = 0;
};

/// `level`: the merge level the new part keeps from its source (MergeTreeData::getLevelForAdoptedPart).
NewPart allocateNewPart(StorageSharedMergeTree & table, const String & partition_id, UInt32 level, const zkutil::ZooKeeperPtr & zookeeper)
{
    auto metadata = table.getSharedDisk()->getMetadataStorage();
    for (size_t i = 0; i < 1000; ++i)
    {
        NewPart part;
        part.lock = table.allocateBlockNumber(partition_id, withoutFaults(zookeeper), {}, table.committingBlockLockData(CommittingBlock::Op::NewPart));
        part.lock_ref = statLock(zookeeper, part.lock->getPath());
        part.name = partName(MergeTreePartInfo(partition_id, part.lock->getNumber(), part.lock->getNumber(), level, 0));
        const fs::path dir = fs::path(table.getSharedPathOnDisk()) / part.name;
        metadata->invalidateCache(dir);
        if (metadata->existsFileOrDirectory(dir))
        {
            LOG_INFO(commandsLog(), "Directory {} exists in the shared tree, taking a new block number", dir.string());
            continue;   /// The lock goes with `part`.
        }
        Coordination::Stat stat;
        if (!zookeeper->exists(fs::path(table.zookeeper_path) / "block_numbers" / partition_id, &stat))
            throw Exception(ErrorCodes::ABORTED, "Partition {} was removed while its block number was taken", partition_id);
        part.partition_czxid = stat.czxid;
        return part;
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot find a free block number in partition {}", partition_id);
}

String partNameFromAST(const ASTPtr & partition)
{
    const auto * literal = partition->as<ASTLiteral>();
    if (!literal)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a string literal for part name, got: {}", partition->formatForErrorMessage());
    return literal->value.safeGet<String>();
}

bool isPartitionAll(const ASTPtr & partition)
{
    const auto * ast = partition->as<ASTPartition>();
    return ast && ast->all;
}

/// The partitions of the table in Keeper (PARTITION ALL, as RMT iterates its partitions): the patch partitions are excluded
/// (as StorageReplicatedMergeTree.cpp:9233), a partition command never operates on them directly.
Strings allPartitions(const StorageSharedMergeTree & table)
{
    Strings partitions;
    table.getZooKeeper()->tryGetChildren(fs::path(table.zookeeper_path) / "parts", partitions);
    std::erase_if(partitions, [](const String & id) { return isPatchPartitionId(id); });
    return partitions;
}

void notify(Coordination::Requests & ops, const StorageSharedMergeTree & table, const String & partition_id)
{
    ops.emplace_back(zkutil::makeSetRequest(fs::path(table.zookeeper_path) / "parts" / partition_id, "", -1));
    ops.emplace_back(zkutil::makeSetRequest(fs::path(table.zookeeper_path) / "virtual_parts", "", -1));
}

/// After the commit, so that the same data can be inserted again without a conflict. Only a shortcut: an insert checks the drop
/// ranges itself, and the reduction of a range removes its hashes before the range. A failure is not one of the command.
void clearHashesOfCommittedRanges(const StorageSharedMergeTree & storage, const Strings & range_paths)
{
    try
    {
        auto zookeeper = storage.getZooKeeper();
        const auto nodes = tryGetInBatches(zookeeper, range_paths);
        std::vector<KeeperDropRange> ranges;
        for (size_t i = 0; i < range_paths.size(); ++i)
        {
            if (nodes[i].error == Coordination::Error::ZNONODE)
                continue;   /// Reduced already, and its hashes were removed before it.
            if (nodes[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(nodes[i].error, range_paths[i]);
            ranges.push_back({
                .info = MergeTreePartInfo::fromPartName(fs::path(range_paths[i]).filename(), storage.format_version),
                .czxid = nodes[i].stat.czxid});
        }
        if (!ReduceBlockingPartsTask::clearDeduplicationHashes(zookeeper, storage, ranges))
            LOG_WARNING(commandsLog(), "The command is applied; some of its deduplication hashes are left to the reduction of its range");
    }
    catch (...)
    {
        tryLogCurrentException(commandsLog(), "The command is applied; its deduplication hashes are removed later");
    }
}

}

bool ReduceBlockingPartsTask::coveredByDropRange(
    const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info)
{
    Strings children;
    if (zookeeper->tryGetChildren(fs::path(storage.zookeeper_path) / "parts" / info.getPartitionId(), children) != Coordination::Error::ZOK)
        return false;
    for (const auto & child : children)
        if (auto range = MergeTreePartInfo::tryParsePartName(child, storage.format_version); range && range->isFakeDropRangePart() && range->contains(info))
            return true;
    return false;
}

/// The deduplication hashes whose part (the value) is inside `info`, as CheckStat + Remove for the command's own multi (DROP
/// PART and the detach of a broken part: the same multi as the record, R:10214-10235). No range is written that would end a
/// hash left behind, so every hash of the partition must be read and understood, or the caller changes nothing.
void ReduceBlockingPartsTask::addHashRemovals(
    const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, Coordination::Requests & ops)
{
    const fs::path hashes_path = fs::path(storage.zookeeper_path) / "deduplication_hashes";
    const String & partition_id = info.getPartitionId();
    Strings hashes;
    if (const auto code = zookeeper->tryGetChildren(hashes_path, hashes); code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, hashes_path);
    Strings paths;
    for (const auto & hash_name : hashes)
        if (ReduceBlockingPartsTask::isDeduplicationHashOf(partition_id, hash_name))
            paths.push_back(hashes_path / hash_name);
    const auto nodes = tryGetInBatches(zookeeper, paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        const auto & node = nodes[i];
        if (node.error == Coordination::Error::ZNONODE)
            continue;
        if (node.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(node.error, paths[i]);
        const auto part = ReduceBlockingPartsTask::parseDeduplicationHash(storage, partition_id, node.data);
        if (!part)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The metadata of table {} in Keeper is damaged: deduplication hash {} holds '{}', which is not a part of partition {}. "
                "Part {} was not removed. Check whether the data of the hash is in the table, remove this node and run the command again",
                storage.getStorageID().getNameForLogs(), paths[i], node.data, partition_id, partName(info));
        if (info.contains(*part))
        {
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(paths[i], node.stat.version, node.stat.czxid));
            ops.emplace_back(zkutil::makeRemoveRequest(paths[i], node.stat.version));
        }
    }
}

std::optional<PartitionCommandResultInfo> StorageSharedMergeTree::attachSharedPart(
    const String & what, const String & source_dir, const String & source_name, const String & partition_id,
    const StorageMetadataPtr & metadata_snapshot, const ContextPtr & query_context)
{
    /// Every publisher (ATTACH, RESTORE) needs an active replica: a readonly one reports TABLE_IS_READ_ONLY (as RMT).
    assertWritable(*this);
    auto check_interrupted = makeCheckInterrupted(*this);
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String shared_path = getSharedPathOnDisk();
    /// As ReplicatedMergeTreeSink::writeExistingPart: a merged part of a special engine is known to be collapsed.
    const auto steps = getCommittedSteps(query_context);
    const size_t step = steps->prepare(what);
    const UInt32 level = merging_params.mode != MergingParams::Ordinary && MergeTreePartInfo::fromPartName(source_name, format_version).level > 0 ? 1 : 0;
    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        /// Consumed by another ATTACH meanwhile (two replicas attaching the same directory, 02443): only one does it.
        metadata->invalidateCache(source_dir);
        if (!metadata->existsDirectory(source_dir))
        {
            LOG_INFO(log, "{}: the source directory {} is not there any more (consumed by another query)", what, source_dir);
            return std::nullopt;
        }
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);
        assertStructureVersion(*this, zookeeper, metadata_snapshot);
        auto target = allocateNewPart(*this, partition_id, level, zookeeper);

        /// One disk transaction: the source directory moved under the new name (its file records go as they are, so a
        /// blobs.list part is published too), the record, the notifications, the lock.
        auto transaction = metadata->createTransaction();
        Int32 attach_metadata_version = 0;
        try
        {
            metadata->updateCache({source_dir}, /*recursive=*/ true, /*enforce_fresh=*/ false, nullptr);
            /// The part keeps the structure version it was detached with (official loadPartAndFixMetadataImpl: "Do not overwrite
            /// metadata version from the table"); the file goes in the same disk transaction (stateless fix plan item 15).
            attach_metadata_version = detachedPartMetadataVersion(getSharedDisk(), source_dir, metadata_snapshot->getMetadataVersion());
            transaction->moveDirectory(source_dir, fs::path(shared_path) / target.name);
            transaction->unlinkFile(fs::path(shared_path) / target.name / IMergeTreeDataPart::METADATA_VERSION_FILE_NAME,
                /*if_exists=*/ true, /*should_remove_objects=*/ false);
            /// The moved part may already carry an invalidated_system_columns.txt (it may be a part cloned earlier, shared with
            /// its source through a link record). Its block numbers belong to the old name: release the (possibly shared)
            /// reference first, then write the file for the new block number. Writing over a shared record would change the
            /// source too (rewriteRecord follows the link), so the reference is released with should_remove_objects = true.
            transaction->unlinkFile(fs::path(shared_path) / target.name / IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME,
                /*if_exists=*/ true, /*should_remove_objects=*/ true);
            if (const String serialized = serializeInvalidatedSystemColumns(MergeTreePartInfo::fromPartName(target.name, format_version)); !serialized.empty())
                transaction->writeInlineDataToFile(
                    fs::path(shared_path) / target.name / IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, serialized);
        }
        catch (...)
        {
            if (isTableDroppedException())
                throw;   /// The directory is gone with the table, no other query has taken it.
            metadata->invalidateCache(source_dir);
            if (!metadata->existsDirectory(source_dir))
            {
                LOG_INFO(log, "{}: the source directory {} was consumed by another query meanwhile", what, source_dir);
                return std::nullopt;
            }
            throw;
        }

        /// As every publish of a part (SharedMergeTreeAlterHistory): no part of a structure version whose ALTER entries may be gone. The
        /// node is read before the entries and checked in the multi: a truncation that begins meanwhile makes this attempt start again.
        const String history_path = fs::path(zookeeper_path) / "alter_history";
        Coordination::Stat history_stat;
        const auto history = SharedMergeTreeAlterHistory::parse(zookeeper->get(history_path, &history_stat));
        if (attach_metadata_version < history.closed)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute {}: the part in {} has the structure version {}, and the ALTERs up to the version {} that dropped, renamed or "
                "changed something in the table are not kept any more, so it is not known how to read the part. Attach it to a table with the "
                "structure it was detached from, and insert its data into this one from there",
                what, source_dir, attach_metadata_version, history.closed);

        PartRecord record;
        record.metadata_version = attach_metadata_version;
        record.generation = makePartGeneration();
        const String record_path = fs::path(zookeeper_path) / "parts" / partition_id / target.name;
        OutcomeCheck check{.versioned = {alter_version}, .locks = {target.lock_ref}, .instances = {}, .proof_records = {record_path}};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        ops.emplace_back(checkStructureVersion(*this, metadata_snapshot));
        ops.emplace_back(makeCheckStatRequest(history_path, history_stat.version, history_stat.czxid));
        /// An older part needs the ALTER entries above its version for its conversions: each one that exists now is checked
        /// (instance and version) in the same multi; one changed meanwhile (killed) stops the ATTACH (stateless fix plan item 15).
        const size_t alter_entries_begin = ops.size();
        if (attach_metadata_version < metadata_snapshot->getMetadataVersion())
        {
            const fs::path mutations_path = fs::path(zookeeper_path) / "mutations";
            Strings entry_paths;
            for (const auto & name : zookeeper->getChildren(mutations_path))
                entry_paths.push_back(mutations_path / name);
            const auto entries = tryGetInBatches(zookeeper, entry_paths);
            for (size_t i = 0; i < entry_paths.size(); ++i)
            {
                if (entries[i].error == Coordination::Error::ZNONODE)
                    throw Exception(ErrorCodes::ABORTED,
                        "Mutation {} was removed while a part of an older structure was being attached. You can retry this error",
                        entry_paths[i]);
                if (entries[i].error != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(entries[i].error, entry_paths[i]);
                const auto entry = SharedMergeTreeMutationEntry::parse(entries[i].data, fs::path(entry_paths[i]).filename());
                if (entry.alter_version > attach_metadata_version && entry.alter_version <= metadata_snapshot->getMetadataVersion())
                    ops.emplace_back(makeCheckStatRequest(entry_paths[i], entries[i].stat.version, entries[i].stat.czxid));
            }
        }
        const size_t alter_entries_end = ops.size();
        check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, target.partition_czxid, ops);
        ops.emplace_back(zkutil::makeCreateRequest(record_path, record.toString(writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
        removeLock(ops, target.lock_ref);
        notify(ops, *this, partition_id);

        /// As replicated_merge_tree_restore_attach_retry in ReplicatedMergeTreeSink: the first attempt to attach a restored part (it has no
        /// query context) is not applied, and the part is attached by the next one.
        bool is_attempt_lost = false;
        if (!query_context)
        {
            fiu_do_on(FailPoints::smt_restore_attach_retry, { is_attempt_lost = true; });
        }
        if (is_attempt_lost)
        {
            countRetry();
            continue;
        }

        std::optional<size_t> failed_op;
        auto code = commitCommand(*this, what, transaction, ops, check, [&]{ target.lock->assumeUnlocked(); }, &failed_op);
        if (code != Coordination::Error::ZOK && failed_op && *failed_op >= alter_entries_begin && *failed_op < alter_entries_end)
            throw Exception(ErrorCodes::ABORTED,
                "{}: the structure change records changed while the part was being attached (version {}, {}): run it again",
                what, attach_metadata_version, ops[*failed_op]->getPath());
        if (code == Coordination::Error::ZOK)
        {
            steps->setCommitted(step);
            finishCommitted(what, query_context, /*database_ddl_committed=*/ false, /*is_restore=*/ !query_context,
                [&] { target.lock->assumeUnlocked(); }, {});
            return PartitionCommandResultInfo{
                .command_type = what, .partition_id = partition_id, .part_name = target.name, .old_part_name = source_name};
        }
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
        {
            countRetry();   /// A conflict, or the source consumed by another ATTACH: the check above decides.
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, record_path);
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: another partition command is always in flight", what);
}

void StorageSharedMergeTree::commitDatabaseDDLAlone(DatabaseDDLOperations & database_ddl)
{
    if (database_ddl.isCommitted())
        return;
    const String what = "The end of a statement without changes";
    Coordination::Requests ops;
    OutcomeCheck check;
    addDatabaseDDL(*this, getZooKeeper(), &database_ddl, check, ops);
    const auto code = commitCommand(*this, what, nullptr, ops, check, {});
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromMessage(code, what + " was not committed");
}

void StorageSharedMergeTree::checkAlterPartitionIsPossible(
    const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot, const Settings & settings, ContextPtr local_context) const
{
    /// A mounted table is permanently read-only: refuse every partition command before the generic checks (which would
    /// report, for example, a not empty partition for FORGET PARTITION instead).
    if (isSnapshotMount())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table {} mounts the parts of a lightweight snapshot, it cannot be changed", getStorageID().getNameForLogs());
    MergeTreeData::checkAlterPartitionIsPossible(commands, metadata_snapshot, settings, local_context);

    /// always_use_copy_instead_of_hardlinks = 1 is refused for the whole statement before its first command runs: a
    /// multi-command ALTER must not have an earlier DROP applied before a later clone command is refused. Both tables of a
    /// cross-table command are checked here (an unresolvable other table is left to the execution entry, which reports the
    /// missing table); the execution entries keep their per-partition checks as a backstop.
    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case PartitionCommand::DROP_PARTITION:
                if (command.detach)
                    assertHardlinkCloningAllowed(*this, command.part ? "DETACH PART" : "DETACH PARTITION");
                break;
            case PartitionCommand::REPLACE_PARTITION:
            {
                const String what = command.replace ? "REPLACE PARTITION" : "ATTACH PARTITION FROM";
                assertHardlinkCloningAllowed(*this, what);
                const StorageID source_id = local_context->tryResolveStorageID({command.from_database, command.from_table});
                if (source_id)
                    if (const auto source = DatabaseCatalog::instance().tryGetTable(source_id, local_context))
                        if (const auto shared = castStorage<StorageSharedMergeTree>(source, DeferredTable::Load))
                            assertHardlinkCloningAllowed(*shared, what);
                break;
            }
            case PartitionCommand::MOVE_PARTITION:
                if (command.move_destination_type == PartitionCommand::MoveDestinationType::TABLE)
                {
                    assertHardlinkCloningAllowed(*this, "MOVE PARTITION");
                    const StorageID dest_id = local_context->tryResolveStorageID({command.to_database, command.to_table});
                    if (dest_id)
                        if (const auto dest = DatabaseCatalog::instance().tryGetTable(dest_id, local_context))
                            if (const auto shared = castStorage<StorageSharedMergeTree>(dest, DeferredTable::Load))
                                assertHardlinkCloningAllowed(*shared, "MOVE PARTITION");
                }
                break;
            default:
                /// ATTACH, DROP DETACHED, FETCH, FREEZE, UNFREEZE and FORGET do not hardlink a part into another table.
                break;
        }
    }

    if (!local_context->getZooKeeperMetadataTransaction())
        return;

    /// Committed with the task of the database by one multi. Then the task is finished: another command of the statement, also one
    /// that publishes nothing (FREEZE), would not be executed any more if it failed.
    bool publishes = false;
    bool once = true;
    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case PartitionCommand::FREEZE_PARTITION:
            case PartitionCommand::FREEZE_ALL_PARTITIONS:
            case PartitionCommand::UNFREEZE_PARTITION:
            case PartitionCommand::UNFREEZE_ALL_PARTITIONS:
                break;
            case PartitionCommand::MOVE_PARTITION:
                publishes |= command.move_destination_type == PartitionCommand::MoveDestinationType::TABLE;
                break;
            case PartitionCommand::REPLACE_PARTITION:   /// Also ATTACH PARTITION ... FROM.
                publishes = true;
                once &= !isPartitionAll(command.partition);
                break;
            case PartitionCommand::FORGET_PARTITION:
                publishes = true;
                break;
            default:
                /// DROP, DETACH and ATTACH are not tasks of a database (DatabaseReplicated::shouldReplicateQuery) unless they are
                /// mixed with other commands. Many of them publish several times, none is committed with a task.
                publishes = true;
                once = false;
        }
    }
    if (publishes && (!once || commands.size() > 1))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "A partition command of a SharedMergeTree table in a Replicated database with several shards must be the only command of "
            "its ALTER and be about one partition: it is committed together with the task of the database. Split the statement");
}

void StorageSharedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    /// A readonly replica is refused before allPartitions() (which would throw NO_ZOOKEEPER on a table without Keeper, and
    /// silently succeed as nothing-to-do on a table with zero partitions).
    assertWritable(*this);
    std::set<String> committed;
    if (isPartitionAll(partition))
    {
        /// DROP/DETACH PARTITION ALL: every partition, one by one (as RMT).
        for (const auto & partition_id : allPartitions(*this))
            if (dropPartitionById(partition_id, detach, query_context))
                committed.insert(partition_id);
    }
    else if (const String partition_id = getPartitionIDFromQuery(partition, query_context); dropPartitionById(partition_id, detach, query_context))
        committed.insert(partition_id);

    finishCommitted(detach ? "DETACH PARTITION" : "DROP PARTITION", query_context, /*database_ddl_committed=*/ false, /*is_restore=*/ false,
        [] {}, [&] { waitForPartitionCommand(/*cross_table_command=*/ false, committed, query_context); });
}

bool StorageSharedMergeTree::dropPartitionById(const String & partition_id, bool detach, const ContextPtr & query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPartition");
    assertWritable(*this);
    auto check_interrupted = makeCheckInterrupted(*this);
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String what = fmt::format("{} {}", detach ? "DETACH PARTITION" : "DROP PARTITION", partition_id);
    if (detach)
        assertHardlinkCloningAllowed(*this, what);
    const String shared_path = getSharedPathOnDisk();
    const auto steps = getCommittedSteps(query_context);
    const size_t step = steps->prepare(what);

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);
        auto range = makeDropRange(*this, partition_id, zookeeper);
        if (!range.lock)
            return false;   /// N == 0: nothing to drop (design 5.6, O4-3).

        waitForInRangeLocks(*this, partition_id, range.info, check_interrupted);   /// On failure the lock goes with `range`.

        OutcomeCheck check{.versioned = {alter_version}, .locks = {range.lock_ref}, .instances = {}, .proof_records = {}};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, range.partition_czxid, ops);

        /// DETACH: the covered parts (as they are in Keeper now, checked in the same multi) are hardlinked to detached/ in the
        /// same disk transaction (design 5.12); they leave the set with the range.
        MetadataTransactionPtr transaction;
        if (detach)
        {
            auto read_sources = readSourceParts(*this, zookeeper, partition_id, range.info);
            if (!read_sources)
            {
                countRetry();   /// A source was consumed meanwhile: read again (the range lock goes with `range`).
                continue;
            }
            const auto & sources = read_sources->parts;
            const int32_t parts_root_version = assertNoPatchesForSources(*this, zookeeper, partition_id, sources);
            if (parts_root_version != -1)
                ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts", parts_root_version));
            checkSourcePartition(ops, fs::path(zookeeper_path) / "parts" / partition_id, *read_sources);
            if (!sources.empty())
            {
                transaction = metadata->createTransaction();
                const fs::path detached = fs::path(shared_path) / MergeTreeData::DETACHED_DIR_NAME;
                for (const auto & source : sources)
                {
                    ops.emplace_back(makeCheckStatRequest(
                        fs::path(zookeeper_path) / "parts" / partition_id / source.name, source.stat.version, source.stat.czxid));
                    detachPart(*metadata, *transaction, fs::path(shared_path) / source.name,
                        detached / freeDirectoryName(*metadata, detached, source.name), source.record);
                }
            }
        }

        const String range_path = fs::path(zookeeper_path) / "parts" / partition_id / range.name;
        ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
        check.proof_records.push_back(range_path);
        removeLock(ops, range.lock_ref);
        notify(ops, *this, partition_id);

        auto code = commitCommand(*this, what, transaction, ops, check, [&]{ if (range.lock) range.lock->assumeUnlocked(); });
        if (code == Coordination::Error::ZOK)
        {
            steps->setCommitted(step);
            finishCommitted(what, query_context, /*database_ddl_committed=*/ false, /*is_restore=*/ false, [&]
            {
                range.lock->assumeUnlocked();
                clearHashesOfCommittedRanges(*this, {range_path});
                triggerAfterPartitionCommand();
            }, {});
            return true;
        }
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE || (detach && code == Coordination::Error::ZNODEEXISTS))
        {
            countRetry();   /// Another partition command, or a concurrent DETACH took the detached name: read again.
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, fs::path(zookeeper_path) / "alter_partition_version");
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: the partition kept changing (another partition command or a merge was always in flight)", what);
}

void StorageSharedMergeTree::truncate(
    const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder & table_holder)
{
    std::shared_ptr<DatabaseDDLOperations> database_ddl;
    try
    {
        truncateImpl(query_context, table_holder, database_ddl);
    }
    catch (...)
    {
        leaveDatabaseTask(query_context, database_ddl && database_ddl->isCommitted());
    }
}

void StorageSharedMergeTree::truncateImpl(
    const ContextPtr & query_context, TableExclusiveLockHolder & table_holder, std::shared_ptr<DatabaseDDLOperations> & database_ddl)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::truncate");
    /// As RMT: the work is done in Keeper, selects need not wait for it (StorageReplicatedMergeTree::truncate).
    table_holder.release();
    assertNotReadonly();
    assertWritable(*this);
    database_ddl = DatabaseDDLOperations::create(query_context, *this);
    auto check_interrupted = makeCheckInterrupted(*this);
    const fs::path table_path = zookeeper_path;

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);

        /// One lock in every partition, the empty ones too (O6-1); the constructor checks the version of `block_numbers`.
        EphemeralLocksInAllPartitions all_locks(
            table_path / "block_numbers", "block-", "", committingBlockLockData(CommittingBlock::Op::NewPart), *zookeeper);
        const bool nothing_to_drop = std::ranges::all_of(all_locks.getLocks(), [](const auto & lock) { return lock.number == 0; });
        if (nothing_to_drop)
        {
            /// Every partition is empty: all the locks are released by their holder (design 5.12).
            if (database_ddl)
                commitDatabaseDDLAlone(*database_ddl);
            return;
        }

        OutcomeCheck check{.versioned = {alter_version}, .locks = {}, .instances = {}, .proof_records = {}};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        std::set<String> partition_ids;
        for (const auto & lock : all_locks.getLocks())
        {
            auto lock_ref = statLock(zookeeper, lock.path);
            check.locks.push_back(lock_ref);
            removeLock(ops, lock_ref);   /// Every lock, the N == 0 ones included, in the same multi (O6-1).
            if (isPatchPartitionId(lock.partition_id))
                continue;   /// Never a drop range on a patch partition (design 5.9): the original partition is the only boundary.
            if (lock.number == 0)
                continue;
            MergeTreePartInfo info(lock.partition_id, 0, lock.number - 1, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);
            waitForInRangeLocks(*this, lock.partition_id, info, check_interrupted);

            const String block_numbers_path = table_path / "block_numbers" / lock.partition_id;
            Coordination::Stat partition_stat;
            if (!zookeeper->exists(block_numbers_path, &partition_stat))
                throw Exception(ErrorCodes::ABORTED, "Partition {} was removed during TRUNCATE", lock.partition_id);
            const String range_path = table_path / "parts" / lock.partition_id / partName(info);
            check.addInstance(block_numbers_path, partition_stat.czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / lock.partition_id, "", -1));
            check.proof_records.push_back(range_path);
            partition_ids.insert(lock.partition_id);
        }
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
        addDatabaseDDL(*this, zookeeper, database_ddl.get(), check, ops);

        /// One multi or nothing (O5-M3): too big is a failure, never several visible steps.
        auto code = commitCommand(*this, "TRUNCATE", nullptr, ops, check, [&]{ all_locks.assumeUnlocked(); });
        if (code == Coordination::Error::ZOK)
        {
            finishCommitted("TRUNCATE", query_context, database_ddl && database_ddl->isCommitted(), /*is_restore=*/ false, [&]
            {
                all_locks.assumeUnlocked();
                clearHashesOfCommittedRanges(*this, check.proof_records);   /// The proofs of TRUNCATE are its ranges.
                triggerAfterPartitionCommand();
            }, [&] { waitForPartitionCommand(/*cross_table_command=*/ false, partition_ids, query_context); });
            return;
        }
        if (code == Coordination::Error::ZBADARGUMENTS)
            throw zkutil::KeeperException::fromMessage(code, "TRUNCATE does not fit one Keeper request; nothing was written");
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
        {
            countRetry();
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, table_path / "alter_partition_version");
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute TRUNCATE: another partition command is always in flight");
}

void StorageSharedMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPart");
    assertWritable(*this);
    auto check_interrupted = makeCheckInterrupted(*this);
    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const String partition_id = part_info.getPartitionId();
    const fs::path partition_path = fs::path(zookeeper_path) / "parts" / partition_id;
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String what = fmt::format("{} {}", detach ? "DETACH PART" : "DROP PART", part_name);
    if (detach)
        assertHardlinkCloningAllowed(*this, what);
    const String shared_path = getSharedPathOnDisk();
    const auto steps = getCommittedSteps(query_context);
    const size_t step = steps->prepare(what);

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);

        /// No fake range for one part (R:10148-10190): the target record itself, read once (value and stat together).
        auto responses = zookeeper->tryGet(Strings{partition_path / part_name});
        if (responses[0].error == Coordination::Error::ZNONODE || ReduceBlockingPartsTask::coveredByDropRange(*this, zookeeper, part_info))
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} does not exist", part_name);
        if (responses[0].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[0].error, partition_path / part_name);
        const auto record_stat = responses[0].stat;
        if (!PartRecord::parse(responses[0].data).locked_by.empty())
            throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Part {} is currently participating in a background operation", part_name);

        MetadataTransactionPtr transaction;
        int32_t parts_root_version = -1;
        if (detach)
        {
            /// The source part must not have unapplied patch parts (design 5.9, 03100_lwu_22).
            std::vector<SourcePart> one{{.name = part_name, .stat = record_stat, .record = responses[0].data}};
            parts_root_version = assertNoPatchesForSources(*this, zookeeper, partition_id, one);
            transaction = metadata->createTransaction();
            const fs::path detached = fs::path(shared_path) / MergeTreeData::DETACHED_DIR_NAME;
            detachPart(*metadata, *transaction, fs::path(shared_path) / part_name, detached / freeDirectoryName(*metadata, detached, part_name),
                responses[0].data);
        }

        OutdatedPartsBatch batch{.partition_id = partition_id, .parts = {{.name = part_name, .record_czxid = record_stat.czxid}},
            .min_metadata_version = PartRecord::parse(responses[0].data).metadata_version};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        if (parts_root_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts", parts_root_version));
        ops.emplace_back(makeCheckStatRequest(partition_path / part_name, record_stat.version, record_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(partition_path / part_name, record_stat.version));
        /// Its deduplication hashes in the same multi (R:10214-10235).
        ReduceBlockingPartsTask::addHashRemovals(*this, zookeeper, part_info, ops);
        batch.addCreateRequests(fs::path(zookeeper_path), OutdatedPartsBatch::useCompactFormat(*this), ops);
        notify(ops, *this, partition_id);

        /// Nothing created proves a commit (the record is removed): a lost answer after a changed version stays unknown.
        OutcomeCheck check{.versioned = {alter_version}, .locks = {}, .instances = {}, .proof_records = {}};
        auto code = commitCommand(*this, what, transaction, ops, check, {});
        if (code == Coordination::Error::ZOK)
        {
            steps->setCommitted(step);
            finishCommitted(what, query_context, /*database_ddl_committed=*/ false, /*is_restore=*/ false,
                [&] { triggerAfterPartitionCommand(); },
                [&] { waitForPartitionCommand(/*cross_table_command=*/ false, {partition_id}, query_context); });
            return;
        }
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE || (detach && code == Coordination::Error::ZNODEEXISTS))
        {
            countRetry();   /// A concurrent DETACH took the detached name: pick another one.
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, partition_path / part_name);
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: another partition command is always in flight", what);
}

void StorageSharedMergeTree::forgetPartition(const ASTPtr & partition, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::forgetPartition");
    /// Also `table_readonly`: MergeTreeData::alterPartition() does not name this command among those it refuses for such a table.
    assertNotReadonly();
    assertWritable(*this);
    const String partition_id = getPartitionIDFromQuery(partition, query_context);
    const fs::path table_path = zookeeper_path;
    const String what = "FORGET PARTITION " + partition_id;
    const auto database_ddl = DatabaseDDLOperations::create(query_context, *this);
    const auto steps = getCommittedSteps(query_context);
    const size_t step = steps->prepare(what);

    /// First the drop ranges of the partition are reduced synchronously (design 5.12).
    reduce_blocking_parts_task.reducePartition(partition_id);

    for (size_t retry = 0; retry < 100; ++retry)
    {
        auto zookeeper = getZooKeeper();
        /// The same instance of the partition: no record at all (no part, intention or range) and no block number lock.
        Coordination::Stat partition_stat;
        Strings records;
        if (zookeeper->tryGetChildren(table_path / "parts" / partition_id, records, &partition_stat) != Coordination::Error::ZOK)
            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} does not exist", partition_id);
        if (!records.empty())
            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} is not empty ({} records, e.g. {})",
                partition_id, records.size(), records.front());
        Coordination::Stat block_numbers_stat;
        Strings locks;
        if (zookeeper->tryGetChildren(table_path / "block_numbers" / partition_id, locks, &block_numbers_stat) != Coordination::Error::ZOK)
            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} has no block numbers node", partition_id);
        if (!locks.empty())
            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} has block number locks in flight", partition_id);
        /// The patches of the partition are not removed here (they go through outdated_parts, with the locked_by checks): with
        /// one left, a partition created again under the same name would get them applied to its new parts.
        Coordination::Stat parts_root_stat;
        if (auto patch = ReduceBlockingPartsTask::findNonEmptyPatchPartition(zookeeper, table_path, partition_id, parts_root_stat))
            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} has patch parts ({} is not empty)", partition_id, *patch);
        /// A partition with an isolated broken part is not forgotten: it would let a new INSERT reuse the block numbers and the
        /// directory name of the kept broken part (design phase 2 block 4).
        Coordination::Stat broken_parent_stat;
        Strings broken_records;
        const auto broken_code = zookeeper->tryGetChildren(table_path / "broken_parts" / partition_id, broken_records, &broken_parent_stat);
        const bool broken_parent_exists = broken_code == Coordination::Error::ZOK;
        if (broken_code != Coordination::Error::ZOK && broken_code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(broken_code, table_path / "broken_parts" / partition_id);
        if (!broken_records.empty())
            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION,
                "Partition {} has isolated broken parts (e.g. {}), handle them before forgetting the partition",
                partition_id, broken_records.front());

        Coordination::Requests ops;
        /// The version and the cversion of the `parts` root: no patch was published and no patch partition was created since the
        /// check above.
        ops.emplace_back(makeCheckStatRequest(table_path / "parts", parts_root_stat.version, /*czxid=*/ -1, /*ephemeral_owner=*/ -1,
            parts_root_stat.cversion));
        /// A concurrent detach of a broken part creates a child of `broken_parts/<p>`: it must conflict with this FORGET.
        if (broken_parent_exists)
            ops.emplace_back(makeCheckStatRequest(
                table_path / "broken_parts" / partition_id, /*version=*/ -1, broken_parent_stat.czxid, /*ephemeral_owner=*/ -1, broken_parent_stat.cversion));
        else
            zkutil::addCheckNotExistsRequest(ops, *zookeeper, table_path / "broken_parts" / partition_id);
        ops.emplace_back(makeCheckStatRequest(table_path / "parts" / partition_id, -1, partition_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(table_path / "parts" / partition_id, -1));
        ops.emplace_back(makeCheckStatRequest(table_path / "block_numbers" / partition_id, -1, block_numbers_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(table_path / "block_numbers" / partition_id, -1));   /// A late new lock: ZNOTEMPTY.
        ops.emplace_back(zkutil::makeSetRequest(table_path / "block_numbers", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));

        /// Nothing created proves a commit: the memo id does.
        OutcomeCheck check;
        addDatabaseDDL(*this, zookeeper, database_ddl.get(), check, ops);
        if (!check.memo)
            check.memo.emplace(makePublishMemo(*this, zookeeper));
        const auto code = commitCommand(*this, what, nullptr, ops, check, {});
        if (code == Coordination::Error::ZOK)
        {
            steps->setCommitted(step);
            finishCommitted(what, query_context, database_ddl && database_ddl->isCommitted(), /*is_restore=*/ false,
                [&] { triggerAfterPartitionCommand(); },
                [&] { waitForPartitionCommand(/*cross_table_command=*/ false, {partition_id}, query_context); });
            return;
        }
        if (code == Coordination::Error::ZNOTEMPTY || code == Coordination::Error::ZBADVERSION)
        {
            countRetry();
            continue;   /// A part, a lock or a patch appeared, or the `parts` root changed: check again (and refuse).
        }
        if (code == Coordination::Error::ZNONODE)
            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} was removed meanwhile (forgotten by another replica)", partition_id);
        throw zkutil::KeeperException::fromPath(code, table_path / "parts" / partition_id);
    }
    throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Cannot forget partition {}: it keeps changing", partition_id);
}

PartitionCommandsResultInfo StorageSharedMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::attachPartition");
    assertWritable(*this);
    const String shared_path = getSharedPathOnDisk();
    const fs::path detached_dir = fs::path(shared_path) / MergeTreeData::DETACHED_DIR_NAME;
    auto metadata = getSharedDisk()->getMetadataStorage();

    /// The directories of detached/ (any replica may have put them there: the shared tree, design 5.12).
    Strings names;
    metadata->updateCache({detached_dir.string()}, /*recursive=*/ false, /*enforce_fresh=*/ false, nullptr);
    if (command.part)
    {
        names.push_back(partNameFromAST(command.partition));
        if (!metadata->existsDirectory(detached_dir / names.front()))
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Detached part {} does not exist", names.front());
    }
    else
    {
        const bool all = isPartitionAll(command.partition);
        const String partition_id = all ? String{} : getPartitionIDFromQuery(command.partition, query_context);
        if (metadata->existsDirectory(detached_dir))
            for (const auto & child : metadata->listDirectory(detached_dir))
            {
                const String name = fs::path(child).filename();
                /// As MergeTreeData::getDetachedParts(): a detached directory may carry a reason prefix (`broken_*`,
                /// `ignored_*`, `deleting_*`, ...) or a `_tryN` suffix left by a failed rename; none of those is a part
                /// to attach (tryParsePartName would happily parse `broken_all_0_0_0` as partition `broken_all`).
                auto info = DetachedPartInfo::parseDetachedPartName(getSharedDisk(), name, format_version);
                if (info.valid_name && info.prefix.empty() && !info.has_try_suffix && (all || info.getPartitionId() == partition_id))
                    names.push_back(name);
            }

        /// As MergeTreeData::tryLoadPartsToAttach: a directory that intersects another one is renamed `ignored_`, one covered by
        /// another is renamed `inactive_` (so a repeated ATTACH does not attach it again), and the covering ones are attached in
        /// the order of their part info (needed by Replacing and the other special MergeTree variants).
        auto move_aside = [&](const String & name, const String & prefix)
        {
            const fs::path source = detached_dir / name;
            try
            {
                getSharedDisk()->moveDirectory(source, detached_dir / freeDirectoryName(*metadata, detached_dir, prefix + name));
            }
            catch (...)
            {
                if (isTableDroppedException())
                    throw;   /// The directory is gone with the table, no other query has taken it.
                /// Consumed by a concurrent ATTACH or DROP DETACHED: nothing to do. Still there: it stays a candidate, so the
                /// covering part must not be attached over it.
                metadata->invalidateCache(source);
                if (metadata->existsDirectory(source))
                    throw;
                LOG_INFO(log, "Detached part {} is not there any more (taken by another query)", name);
            }
        };
        ActiveDataPartSet active_parts(format_version);
        for (const auto & name : names)
        {
            String reason;
            if (active_parts.tryAdd(name, &reason) == ActiveDataPartSet::AddPartOutcome::HasIntersectingPart)
            {
                LOG_WARNING(log, "Ignoring detached part {} because it intersects another detached part: {}", name, reason);
                move_aside(name, "ignored_");
            }
        }
        std::erase_if(names, [&](const String & name) { return active_parts.getContainingPart(name).empty(); });
        std::sort(names.begin(), names.end(), [&](const String & a, const String & b)
        {
            return MergeTreePartInfo::fromPartName(active_parts.getContainingPart(a), format_version)
                < MergeTreePartInfo::fromPartName(active_parts.getContainingPart(b), format_version);
        });
        std::erase_if(names, [&](const String & name)
        {
            const String containing_part = active_parts.getContainingPart(name);
            if (containing_part == name)
                return false;
            LOG_DEBUG(log, "Found containing part {} for part {}", containing_part, name);
            move_aside(name, "inactive_");
            return true;
        });
    }

    PartitionCommandsResultInfo result;
    std::set<String> partition_ids;
    for (const auto & detached_name : names)
    {
        const auto info = MergeTreePartInfo::fromPartName(detached_name, format_version);
        const String partition_id = info.getPartitionId();
        const String what = "ATTACH PART " + detached_name;
        auto published = attachSharedPart(what, detached_dir / detached_name, detached_name, partition_id, metadata_snapshot, query_context);
        if (!published)
        {
            if (command.part)
                throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Detached part {} does not exist", detached_name);
            LOG_INFO(log, "Detached part {} is not there any more (attached by another query)", detached_name);
            continue;
        }
        result.push_back(std::move(*published));
        partition_ids.insert(partition_id);
    }
    if (!result.empty())
        finishCommitted("ATTACH PARTITION", query_context, /*database_ddl_committed=*/ false, /*is_restore=*/ false,
            [&] { triggerAfterPartitionCommand(); },
            [&] { waitForPartitionCommand(/*cross_table_command=*/ false, partition_ids, query_context, /*is_attach=*/ true); });
    return result;
}

StorageSharedMergeTree::CrossTableStructures StorageSharedMergeTree::takeStructures(
    StorageSharedMergeTree & source, StorageSharedMergeTree & target, const ContextPtr & query_context,
    const std::function<void()> & check_interrupted, std::chrono::milliseconds & wait_left)
{
    std::optional<std::chrono::steady_clock::time_point> waiting_since;
    for (;;)
    {
        check_interrupted();
        /// Not from the query cache: it keeps the first structure the query has seen.
        CrossTableStructures res{
            .source_zookeeper = source.getZooKeeper(),
            .source = source.getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true),
            .target = target.getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true)};
        StorageSharedMergeTree * behind = nullptr;
        if (readStructureVersion(source, res.source_zookeeper) != res.source->getMetadataVersion())
            behind = &source;
        else if (readStructureVersion(target, target.getZooKeeper()) != res.target->getMetadataVersion())
            behind = &target;

        const auto now = std::chrono::steady_clock::now();
        const auto waited = waiting_since
            ? std::chrono::duration_cast<std::chrono::milliseconds>(now - *waiting_since) : std::chrono::milliseconds{0};
        if (!behind)
        {
            wait_left = std::max(wait_left - waited, std::chrono::milliseconds{0});
            target.checkStructureAndGetMergeTreeData(source, res.source, res.target);
            return res;
        }
        if (waited >= wait_left)
            throw Exception(ErrorCodes::ABORTED,
                "This replica has not applied the last ALTER of table {} yet. You can retry this error",
                behind->getStorageID().getNameForLogs());
        if (!waiting_since)
            waiting_since = now;
        /// The updater applies the structure, in its own thread and order; never this query.
        behind->parts_updater.trigger();
        sleepForMilliseconds(static_cast<UInt64>(std::min(std::chrono::milliseconds{100}, wait_left - waited).count()));
    }
}

void StorageSharedMergeTree::replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context)
{
    const String what = replace ? "REPLACE PARTITION" : "ATTACH PARTITION FROM";
    auto source = castStorage<StorageSharedMergeTree>(source_table, DeferredTable::Load);
    if (!source)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The source table of {} is not a SharedMergeTree table", what);

    /// As RMT (StorageReplicatedMergeTree::replacePartitionFrom): both tables locked for share, the structures compatible (here
    /// and again in every attempt).
    const auto & settings = query_context->getSettingsRef();
    auto lock_this = lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto lock_source = source_table->lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    assertSameSharedDisk(*this, *source);
    assertWritable(*this);
    /// Before the partitions are listed: a table whose RESTORE was interrupted has only some of the parts.
    if (source->isSnapshotMount())
        source->assertSnapshotMountIsReadable(query_context);
    /// The source parts are read from the shared tree of the source: it must be initialized (an uninitialized source would
    /// resolve `fs::path("") / part.name` to the root of the shared disk and `allPartitions()` to NO_ZOOKEEPER).
    if (source->getSharedPathOnDisk().empty() || !source->arePartsLoadedOnce())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Source table {} is not initialized", source->getStorageID().getNameForLogs());

    const auto check_interrupted = [check_source = makeCheckInterrupted(*source), check_target = makeCheckInterrupted(*this)]
    {
        check_source();
        check_target();
    };
    const auto database_ddl = DatabaseDDLOperations::create(query_context, *this);
    std::chrono::milliseconds wait_left = std::chrono::seconds(queryLockTimeout(*this));
    takeStructures(*source, *this, query_context, check_interrupted, wait_left);

    /// ATTACH PARTITION ALL FROM (REPLACE PARTITION ALL is refused before, as RMT).
    std::set<String> committed;
    for (const auto & partition_id : isPartitionAll(partition) ? allPartitions(*source) : Strings{getPartitionIDFromQuery(partition, query_context)})
        if (replacePartitionFromById(*source, partition_id, replace, query_context, check_interrupted, wait_left, database_ddl.get()))
            committed.insert(partition_id);
    if (committed.empty())
    {
        if (database_ddl)
            commitDatabaseDDLAlone(*database_ddl);
        return;
    }
    finishCommitted(what, query_context, database_ddl && database_ddl->isCommitted(), /*is_restore=*/ false,
        [] {}, [&] { waitForPartitionCommand(/*cross_table_command=*/ true, committed, query_context); });
}

bool StorageSharedMergeTree::replacePartitionFromById(
    StorageSharedMergeTree & source, const String & partition_id, bool replace, ContextPtr query_context,
    const std::function<void()> & check_interrupted, std::chrono::milliseconds & wait_left, DatabaseDDLOperations * database_ddl)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::replacePartitionFrom");
    const String what = fmt::format("{} {}", replace ? "REPLACE PARTITION" : "ATTACH PARTITION FROM", partition_id);
    assertHardlinkCloningAllowed(*this, what);
    assertHardlinkCloningAllowed(source, what);
    const auto steps = getCommittedSteps(query_context);
    const size_t step = steps->prepare(what);
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String shared_path = getSharedPathOnDisk();
    /// The parts of a table that mounts a snapshot are in the directory of the source table of the snapshot.
    const String source_shared_path = source.isSnapshotMount() ? source.getPartsRootOnDisk() : source.getSharedPathOnDisk();
    /// REPLACE PARTITION FROM the table itself: one history of ALTERs, the new parts keep the versions of the old ones.
    const bool same_table = &source == this;
    const fs::path source_partition_path = fs::path(source.zookeeper_path) / "parts" / partition_id;
    const MergeTreePartInfo whole_partition(partition_id, 0, MergeTreePartInfo::MAX_BLOCK_NUMBER, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        if (source.isSnapshotMount())
            source.assertSnapshotMountIsReadable(query_context);
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);
        const auto structures = takeStructures(source, *this, query_context, check_interrupted, wait_left);

        /// The source parts as they are in Keeper (their files are read from the shared tree: no local object needed). An empty
        /// source: REPLACE refuses it unless allowed (R:9303-9316, 04238), ATTACH FROM has nothing to do.
        auto read_sources = readSourceParts(source, structures.source_zookeeper, partition_id, whole_partition);
        if (!read_sources)
        {
            countRetry();   /// A source was consumed meanwhile: read again.
            continue;
        }
        const auto & sources = read_sources->parts;
        if (!checkSourcePartVersions(
                source, structures.source_zookeeper, sources, structures.source->getMetadataVersion(), same_table, what))
        {
            countRetry();   /// An ALTER came in between: the structures again.
            continue;
        }
        const int32_t source_parts_root_version = assertNoPatchesForSources(source, structures.source_zookeeper, partition_id, sources);
        if (sources.empty())
        {
            if (!replace)
                return false;
            if (!query_context->getSettingsRef()[Setting::allow_replace_partition_from_empty_source])
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot replace partition {}: the source partition is empty", partition_id);
        }

        /// REPLACE into a non-empty target writes a range [0, N-1]; an empty target (N == 0) is ATTACH FROM (R:9344-9352).
        std::optional<DropRange> range;
        if (replace)
        {
            range = makeDropRange(*this, partition_id, zookeeper);
            if (!range->lock)
                range.reset();
        }
        if (!range && sources.empty())
            return false;   /// An empty source into an empty target: nothing to write.
        if (range)
            waitForInRangeLocks(*this, partition_id, range->info, check_interrupted);

        auto transaction = metadata->createTransaction();
        OutcomeCheck check{.versioned = {alter_version}, .locks = {}, .instances = {}, .proof_records = {}};
        check.other_table = &source;
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        ops.emplace_back(checkStructureVersion(*this, structures.target));
        if (!same_table)
            ops.emplace_back(checkStructureVersion(source, structures.source));
        /// In the same multi as the hard links: while the pin exists, the source table cannot remove the mounted parts.
        std::optional<size_t> pin_check_op;
        if (source.isSnapshotMount())
        {
            pin_check_op = ops.size();
            ops.emplace_back(source.makeCheckSnapshotMountPinRequest());
        }
        if (source_parts_root_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(source.zookeeper_path) / "parts", source_parts_root_version));
        checkSourcePartition(ops, source_partition_path, *read_sources);
        /// A source partition that did not exist when it was read (REPLACE from an empty source): it still does not, or the target
        /// would be emptied although the source has data now.
        std::optional<std::pair<size_t, size_t>> missing_partition_ops;
        if (!read_sources->partition_stat)
        {
            const size_t begin = ops.size();
            zkutil::addCheckNotExistsRequest(ops, *zookeeper, source_partition_path);
            missing_partition_ops.emplace(begin, ops.size());
        }
        if (range)
        {
            const String range_path = fs::path(zookeeper_path) / "parts" / partition_id / range->name;
            check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, range->partition_czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
            removeLock(ops, range->lock_ref);
            check.locks.push_back(range->lock_ref);
            check.proof_records.push_back(range_path);
        }

        std::vector<NewPart> targets;
        for (const auto & source_part : sources)
        {
            /// The record instance of the source in the same multi: a source changed meanwhile makes the command read again.
            ops.emplace_back(makeCheckStatRequest(
                fs::path(source.zookeeper_path) / "parts" / partition_id / source_part.name, source_part.stat.version, source_part.stat.czxid));
            const auto level = getLevelForAdoptedPart(source, MergeTreePartInfo::fromPartName(source_part.name, format_version).level);
            auto target = allocateNewPart(*this, partition_id, level, zookeeper);
            hardlinkPart(*metadata, *transaction, fs::path(source_shared_path) / source_part.name, fs::path(shared_path) / target.name,
                {IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME},
                MergeTreePartInfo::fromPartName(target.name, format_version));
            /// The new part is a part of this table: its structure version is the one of this table (as RMT writes
            /// `metadata_version_to_write` of the destination when it clones).
            PartRecord record;
            record.metadata_version = same_table
                ? PartRecord::parse(source_part.record).metadata_version : structures.target->getMetadataVersion();
            record.generation = makePartGeneration();
            const String record_path = fs::path(zookeeper_path) / "parts" / partition_id / target.name;
            check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, target.partition_czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(record_path, record.toString(writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
            removeLock(ops, target.lock_ref);
            check.locks.push_back(target.lock_ref);
            check.proof_records.push_back(record_path);
            targets.push_back(std::move(target));
        }
        notify(ops, *this, partition_id);
        addDatabaseDDL(*this, zookeeper, database_ddl, check, ops);

        FailPointInjection::pauseFailPoint(FailPoints::smt_clone_partition_pause_before_commit);
        std::optional<size_t> failed_op;
        auto code = commitCommand(*this, what, transaction, ops, check, [&]
        {
            if (range && range->lock)
                range->lock->assumeUnlocked();
            for (auto & target : targets)
                target.lock->assumeUnlocked();
        }, &failed_op);
        if (code == Coordination::Error::ZOK)
        {
            steps->setCommitted(step);
            finishCommitted(what, query_context, database_ddl && database_ddl->isCommitted(), /*is_restore=*/ false, [&]
            {
                if (range)
                    range->lock->assumeUnlocked();
                for (auto & target : targets)
                    target.lock->assumeUnlocked();
                if (range)
                    clearHashesOfCommittedRanges(*this, {(fs::path(zookeeper_path) / "parts" / partition_id / range->name).string()});
                triggerAfterPartitionCommand();
            }, {});
            return true;
        }
        if (pin_check_op && failed_op == pin_check_op)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "Cannot execute {}: pin {} of the source table {} was removed, its parts are not protected any more",
                what, source.getSnapshotMountPinPath(), source.getStorageID().getNameForLogs());
        const bool source_partition_appeared = missing_partition_ops && failed_op
            && *failed_op >= missing_partition_ops->first && *failed_op < missing_partition_ops->second;
        /// ZNODEEXISTS is retried only for a lost create race of the disk (a refcount node; commitCommand leaves `failed_op`
        /// unset then). A table request already existing is `source_partition_appeared` (the check-not-exists of the source
        /// partition), or ZBADVERSION/ZNONODE; a create of a range or part record cannot collide on a fresh read.
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE || source_partition_appeared
            || (code == Coordination::Error::ZNODEEXISTS && !failed_op))
        {
            /// Another partition command, a source changed, or a lost create race (a refcount node of the disk): the multi
            /// applied nothing, so the loop reads again with fresh block numbers and a fresh transaction (the locks go with
            /// their holders).
            countRetry();
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, fs::path(zookeeper_path) / "alter_partition_version");
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: the partition kept changing (another partition command or a merge was always in flight)", what);
}

void StorageSharedMergeTree::movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::movePartitionToTable");
    auto dest = castStorage<StorageSharedMergeTree>(dest_table, DeferredTable::Load);
    if (!dest)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The destination table of MOVE PARTITION is not a SharedMergeTree table");
    /// Two replicas of one table on this server: its parts are in both already. (The multi would set the same version twice and never pass.)
    if (dest->zookeeper_path == zookeeper_path && dest->table_czxid == table_czxid)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot move a partition of {} to {}: they are replicas of the same table {}",
            getStorageID().getNameForLogs(), dest->getStorageID().getNameForLogs(), zookeeper_path);
    assertHardlinkCloningAllowed(*this, "MOVE PARTITION");
    assertHardlinkCloningAllowed(*dest, "MOVE PARTITION");

    /// As RMT (StorageReplicatedMergeTree::movePartitionToTable): both tables locked for share, the structures compatible.
    const auto & settings = query_context->getSettingsRef();
    auto lock_this = lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto lock_dest = dest_table->lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    assertSameSharedDisk(*this, *dest);
    assertWritable(*this);
    dest->assertNotReadonly();
    assertWritable(*dest);
    const auto check_interrupted = [check_source = makeCheckInterrupted(*this), check_target = makeCheckInterrupted(*dest)]
    {
        check_source();
        check_target();
    };
    const auto database_ddl = DatabaseDDLOperations::create(query_context, *this);
    std::chrono::milliseconds wait_left = std::chrono::seconds(queryLockTimeout(*this));
    takeStructures(*this, *dest, query_context, check_interrupted, wait_left);
    /// The same back pressure as for the inserts into the destination (as RMT and MergeTree, stateless fix plan item 13b),
    /// before anything is linked or published.
    dest->delayInsertOrThrowIfNeeded(nullptr, query_context, true);

    const String partition_id = getPartitionIDFromQuery(partition, query_context);
    const String what = "MOVE PARTITION " + partition_id;
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String shared_path = getSharedPathOnDisk();
    const String dest_shared_path = dest->getSharedPathOnDisk();
    const auto steps = getCommittedSteps(query_context);
    const size_t step = steps->prepare(what);

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);
        auto dest_alter_version = readAlterPartitionVersion(*dest, zookeeper);
        const auto structures = takeStructures(*this, *dest, query_context, check_interrupted, wait_left);

        auto range = makeDropRange(*this, partition_id, zookeeper);
        if (!range.lock)
        {
            /// The source partition is empty: nothing to move.
            if (database_ddl)
                commitDatabaseDDLAlone(*database_ddl);
            return;
        }
        waitForInRangeLocks(*this, partition_id, range.info, check_interrupted);

        /// Only the parts below the delimiting number move: writes after the command started stay (O3-4).
        auto read_sources = readSourceParts(*this, structures.source_zookeeper, partition_id, range.info);
        if (!read_sources)
        {
            countRetry();   /// A source was consumed meanwhile: read again (the range lock goes with `range`).
            continue;
        }
        const auto & sources = read_sources->parts;
        if (!checkSourcePartVersions(
                *this, structures.source_zookeeper, sources, structures.source->getMetadataVersion(), /*allow_older_parts=*/ false, what))
        {
            countRetry();   /// An ALTER came in between: the structures again.
            continue;
        }
        const int32_t parts_root_version = assertNoPatchesForSources(*this, structures.source_zookeeper, partition_id, sources);

        auto transaction = metadata->createTransaction();
        const String range_path = fs::path(zookeeper_path) / "parts" / partition_id / range.name;
        OutcomeCheck check{.versioned = {alter_version, dest_alter_version}, .locks = {range.lock_ref}, .instances = {}, .proof_records = {range_path}};
        check.other_table = dest.get();
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        ops.emplace_back(setVersioned(dest_alter_version));
        ops.emplace_back(checkStructureVersion(*dest, structures.target));
        ops.emplace_back(checkStructureVersion(*this, structures.source));
        if (parts_root_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts", parts_root_version));
        checkSourcePartition(ops, fs::path(zookeeper_path) / "parts" / partition_id, *read_sources);
        check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, range.partition_czxid, ops);
        ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
        removeLock(ops, range.lock_ref);

        std::vector<NewPart> targets;
        for (const auto & source_part : sources)
        {
            ops.emplace_back(makeCheckStatRequest(
                fs::path(zookeeper_path) / "parts" / partition_id / source_part.name, source_part.stat.version, source_part.stat.czxid));
            const auto level = dest->getLevelForAdoptedPart(*this, MergeTreePartInfo::fromPartName(source_part.name, format_version).level);
            auto target = allocateNewPart(*dest, partition_id, level, zookeeper);
            hardlinkPart(*metadata, *transaction, fs::path(shared_path) / source_part.name, fs::path(dest_shared_path) / target.name,
                {IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME},
                MergeTreePartInfo::fromPartName(target.name, dest->format_version));
            PartRecord record;
            record.metadata_version = structures.target->getMetadataVersion();
            record.generation = dest->makePartGeneration();
            const String record_path = fs::path(dest->zookeeper_path) / "parts" / partition_id / target.name;
            check.addInstance(fs::path(dest->zookeeper_path) / "block_numbers" / partition_id, target.partition_czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(record_path, record.toString(dest->writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
            removeLock(ops, target.lock_ref);
            check.locks.push_back(target.lock_ref);
            check.proof_records.push_back(record_path);
            targets.push_back(std::move(target));
        }
        notify(ops, *this, partition_id);
        /// An empty source publishes no record in the destination (no block number is taken there): its `parts/<p>` node
        /// may not exist, so it is notified only when a target part was written into it.
        if (!targets.empty())
            notify(ops, *dest, partition_id);
        addDatabaseDDL(*this, zookeeper, database_ddl.get(), check, ops);

        FailPointInjection::pauseFailPoint(FailPoints::smt_clone_partition_pause_before_commit);
        std::optional<size_t> failed_op;
        auto code = commitCommand(*this, what, transaction, ops, check, [&]
        {
            range.lock->assumeUnlocked();
            for (auto & target : targets)
                target.lock->assumeUnlocked();
        }, &failed_op);
        if (code == Coordination::Error::ZOK)
        {
            steps->setCommitted(step);
            finishCommitted(what, query_context, database_ddl && database_ddl->isCommitted(), /*is_restore=*/ false, [&]
            {
                range.lock->assumeUnlocked();
                for (auto & target : targets)
                    target.lock->assumeUnlocked();
                /// The moved parts leave this table: their hashes go, so the same token can insert again (design 5.6 item 4).
                clearHashesOfCommittedRanges(*this, {range_path});
                triggerAfterPartitionCommand();
                dest->triggerAfterPartitionCommand();
            }, [&]
            {
                /// Both tables, also if one of them fails.
                std::exception_ptr first_error;
                for (const StorageSharedMergeTree * table : {static_cast<const StorageSharedMergeTree *>(this), static_cast<const StorageSharedMergeTree *>(dest.get())})
                {
                    try
                    {
                        table->waitForPartitionCommand(/*cross_table_command=*/ true, {partition_id}, query_context);
                    }
                    catch (...)
                    {
                        if (first_error)
                            tryLogCurrentException(log);
                        else
                            first_error = std::current_exception();
                    }
                }
                if (first_error)
                    std::rethrow_exception(first_error);
            });
            return;
        }
        /// ZNODEEXISTS is retried only for a lost create race of the disk (a refcount node; commitCommand leaves `failed_op`
        /// unset then). A create of a range or part record cannot collide on a fresh read.
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE
            || (code == Coordination::Error::ZNODEEXISTS && !failed_op))
        {
            /// Another partition command, or a lost create race (a refcount node of the disk): the multi applied nothing, so
            /// the loop reads again with fresh block numbers and a fresh transaction.
            countRetry();
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, fs::path(zookeeper_path) / "alter_partition_version");
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: the partition kept changing (another partition command or a merge was always in flight)", what);
}

}
