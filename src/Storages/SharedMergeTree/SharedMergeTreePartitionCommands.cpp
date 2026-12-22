#include <Storages/StorageSharedMergeTree.h>

#include <Storages/SharedMergeTree/OutdatedPartsQuorumThread.h>
#include <Storages/SharedMergeTree/ReduceBlockingPartsTask.h>
#include <Storages/MergeTree/EphemeralLockInZooKeeper.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/PartitionCommands.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Interpreters/Context.h>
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

#include <algorithm>
#include <functional>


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
    extern const SettingsBool shared_merge_tree_sync_parts_on_partition_operations;
    extern const SettingsUInt64 alter_sync;
}

namespace FailPoints
{
    extern const char smt_commit_write_zk_fail_before_op[];
    extern const char smt_commit_write_zk_fail_after_op[];
    extern const char smt_clone_partition_pause_before_commit[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_FORGET_PARTITION;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

constexpr size_t MAX_RESENDS = 10;
constexpr size_t MAX_RETRIES = 1000;

LoggerPtr commandsLog()
{
    return getLogger("SharedMergeTreePartitionCommands");
}

String partName(const MergeTreePartInfo & part_info)
{
    /// As StorageReplicatedMergeTree::getPartNamePossiblyFake (R:7226); the shared directory is always format version 1.
    return part_info.getPartNameV1();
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

void assertStructureVersion(const StorageSharedMergeTree & table, const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot)
{
    Coordination::Stat stat;
    zookeeper->get(fs::path(table.zookeeper_path) / "metadata", &stat);
    if (stat.version != metadata_snapshot->getMetadataVersion())
        throw Exception(ErrorCodes::ABORTED, "The structure of table {} changed during the command (version {} -> {}): run it again",
            table.getStorageID().getNameForLogs(), metadata_snapshot->getMetadataVersion(), stat.version);
}

/// What decides a lost answer of one command.
struct OutcomeCheck
{
    std::vector<VersionedNode> versioned;
    std::vector<LockRef> locks;
    std::set<std::pair<String, int64_t>> instances;   /// `block_numbers/<p>` paths and their czxid.
    Strings proof_records;

    void addInstance(const String & block_numbers_path, int64_t czxid, Coordination::Requests & ops)
    {
        if (instances.emplace(block_numbers_path, czxid).second)
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(block_numbers_path, -1, czxid));
    }
};

enum class Outcome : uint8_t { Committed, NotCommitted, Unknown };

Outcome decideOutcome(const StorageSharedMergeTree & storage, const OutcomeCheck & check)
{
    try
    {
        /// The main session after the fence: no request of the old session can be applied after these reads (design 4.3).
        auto zookeeper = storage.getZooKeeperAfterFence();
        for (const auto & lock : check.locks)
        {
            Coordination::Stat stat;
            if (zookeeper->exists(lock.path, &stat) && stat.czxid == lock.czxid && stat.ephemeralOwner == lock.owner)
                return Outcome::NotCommitted;   /// The multi removes every lock of the command.
        }
        for (const auto & node : check.versioned)
        {
            Coordination::Stat stat;
            if (zookeeper->exists(node.path, &stat) && stat.czxid == node.czxid && stat.version == node.version)
                return Outcome::NotCommitted;   /// The multi sets every one of them.
        }
        if (check.proof_records.empty())
            return Outcome::Unknown;
        for (const auto & [path, czxid] : check.instances)
        {
            Coordination::Stat stat;
            if (!zookeeper->exists(path, &stat) || stat.czxid != czxid)
                return Outcome::Unknown;
        }
        for (const auto & path : check.proof_records)
            if (!zookeeper->exists(path))
                return Outcome::Unknown;
        return Outcome::Committed;
    }
    catch (...)
    {
        tryLogCurrentException(commandsLog(), "Cannot decide the outcome of a partition command");
        return Outcome::Unknown;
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

/// Sends the multi of a command (with the disk transaction if there is one; that transaction checks the session itself) and
/// decides a lost answer. Returns ZOK or the user error of the multi (nothing applied: the caller reads again).
Coordination::Error commitCommand(
    StorageSharedMergeTree & storage, const String & what, const MetadataTransactionPtr & transaction,
    const Coordination::Requests & ops, const OutcomeCheck & check, const std::function<void()> & mark_unlocked)
{
    for (size_t attempt = 0;; ++attempt)
    {
        /// The current session of the table; after a lost answer the old one may be finalized (only the restarting thread
        /// replaces it), so a resend uses the session after the fence (the main session of the server, re-initialized on a
        /// lost session). The staged state of the disk transaction was read once before the fence and is re-checked by the
        /// multi itself, so it stays valid for the resend.
        auto keeper = withoutFaults(attempt == 0 ? storage.getZooKeeper() : storage.getZooKeeperAfterFence());
        /// The official fail points of a commit to the shared tree (the insert commit uses them the same way).
        fiu_do_on(FailPoints::smt_commit_write_zk_fail_before_op, { keeper->forceFailureBeforeOperation(); });
        fiu_do_on(FailPoints::smt_commit_write_zk_fail_after_op, { keeper->forceFailureAfterOperation(); });

        Coordination::Error code;
        try
        {
            if (transaction)
            {
                TransactionCommitOptionsVariant options = MetaInKeeperCommitOptions<ZooKeeperWithFaultInjection>{
                    .need_rollback_blobs = false, .may_retry = true, .zookeeper = keeper.get(), .additional_requests = ops};
                code = getKeeperOutcome(transaction->tryCommit(options)).code;
            }
            else
            {
                Coordination::Responses responses;
                code = keeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
            }
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            code = e.code;
        }

        if (!Coordination::isHardwareError(code))
            return code;

        auto outcome = decideOutcome(storage, check);
        LOG_INFO(commandsLog(), "{}: the answer was lost ({}), decided: {}", what, code,
            outcome == Outcome::Committed ? "committed" : outcome == Outcome::NotCommitted ? "not committed" : "unknown");
        if (outcome == Outcome::Committed)
            return Coordination::Error::ZOK;
        if (outcome == Outcome::Unknown)
        {
            abandonLocks(storage, check, mark_unlocked);
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "The outcome of {} is unknown (Keeper error {}): it may have been applied; nothing is undone", what, code);
        }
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
    range.lock = storage.allocateBlockNumber(partition_id, withoutFaults(zookeeper), {}, serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart));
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
        if (storage.shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Table is shutting down");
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
};

/// The active part records of the partition inside `range`, read from Keeper: no intentions, no ranges, and nothing a drop
/// range that is not reduced yet covers (those parts are dropped already: they must not come back).
std::vector<SourcePart> readSourceParts(const StorageSharedMergeTree & storage, const String & partition_id, const MergeTreePartInfo & range)
{
    std::vector<SourcePart> out;
    const fs::path partition_path = fs::path(storage.zookeeper_path) / "parts" / partition_id;
    auto zookeeper = storage.getZooKeeper();
    Strings children;
    if (zookeeper->tryGetChildren(partition_path, children) != Coordination::Error::ZOK)
        return out;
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
    auto stats = zookeeper->exists(paths);
    for (size_t i = 0; i < paths.size(); ++i)
        if (stats[i].error == Coordination::Error::ZOK)
            out.push_back({.name = fs::path(paths[i]).filename(), .stat = stats[i].stat});
    return out;
}

/// The versions of the notification nodes read while the patches are checked: the caller's multi re-checks them at the same
/// cut, so a patch published by another replica after this check makes the multi fail (agy M1).
struct PatchProtectionVersions
{
    int32_t parts_version = -1;              /// `parts` root.
    int32_t partition_parts_version = -1;    /// `parts/<orig>`.
};

/// The unapplied patch parts of the source partition (design 5.9): DETACH, MOVE and REPLACE refuse a source with a patch
/// whose data version is above the oldest source part (as MergeTreeData::assertNoPatchesForParts). Read directly from Keeper
/// (another replica may have published a patch that this replica has not loaded yet).
PatchProtectionVersions assertNoPatchesForSources(const StorageSharedMergeTree & storage, const String & partition_id, const std::vector<SourcePart> & sources)
{
    if (sources.empty())
        return {};
    Int64 min_data_version = std::numeric_limits<Int64>::max();
    for (const auto & source : sources)
        min_data_version = std::min(min_data_version, MergeTreePartInfo::fromPartName(source.name, storage.format_version).getDataVersion());
    auto zookeeper = storage.getZooKeeper();
    const fs::path parts_root = fs::path(storage.zookeeper_path) / "parts";
    const fs::path partition_parts = parts_root / partition_id;
    PatchProtectionVersions versions;
    Coordination::Stat parts_root_stat;
    Coordination::Stat partition_parts_stat;
    if (zookeeper->exists(parts_root, &parts_root_stat))
        versions.parts_version = parts_root_stat.version;
    if (zookeeper->exists(partition_parts, &partition_parts_stat))
        versions.partition_parts_version = partition_parts_stat.version;
    Strings patch_partitions;
    for (const auto & child : zookeeper->getChildren(parts_root))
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
    return versions;
}

bool coveredByDropRange(const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info)
{
    Strings children;
    if (zookeeper->tryGetChildren(fs::path(storage.zookeeper_path) / "parts" / info.getPartitionId(), children) != Coordination::Error::ZOK)
        return false;
    for (const auto & child : children)
        if (auto range = MergeTreePartInfo::tryParsePartName(child, storage.format_version); range && range->isFakeDropRangePart() && range->contains(info))
            return true;
    return false;
}

void hardlinkTreeImpl(IMetadataStorage & metadata, IMetadataTransaction & transaction, const fs::path & src, const fs::path & dst)
{
    transaction.createDirectoryRecursive(dst);
    for (const auto & child : metadata.listDirectory(src))
    {
        const fs::path name = fs::path(child).filename();
        const fs::path src_child = src / name;
        if (metadata.existsDirectory(src_child))
            hardlinkTreeImpl(metadata, transaction, src_child, dst / name);
        else
            transaction.createHardLink(src_child, dst / name);
    }
}

/// Hardlinks the part directory `src` to `dst` (paths on the shared disk) through the transaction, from the metadata of the
/// shared tree (the part need not be loaded here; the cache of this server is refreshed first, as loadSharedPartObject does).
/// Packed parts are refused (design 5.12: they are cloned whole).
void hardlinkPart(IMetadataStorage & metadata, IMetadataTransaction & transaction, const fs::path & src, const fs::path & dst)
{
    metadata.updateCache({src.string()}, /*recursive=*/ true, /*enforce_fresh=*/ false, nullptr);
    if (!metadata.existsDirectory(src) || metadata.isDirectoryEmpty(src))
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "The directory of part {} is not in the shared tree", src.string());
    if (metadata.existsFile(src / "data.packed"))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Packed part {} cannot be hardlinked by files", src.string());
    hardlinkTreeImpl(metadata, transaction, src, dst);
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

NewPart allocateNewPart(StorageSharedMergeTree & table, const String & partition_id, const zkutil::ZooKeeperPtr & zookeeper)
{
    auto metadata = table.getSharedDisk()->getMetadataStorage();
    for (size_t i = 0; i < 1000; ++i)
    {
        NewPart part;
        part.lock = table.allocateBlockNumber(partition_id, withoutFaults(zookeeper), {}, serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart));
        part.lock_ref = statLock(zookeeper, part.lock->getPath());
        part.name = partName(MergeTreePartInfo(partition_id, part.lock->getNumber(), part.lock->getNumber(), 0, 0));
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

/// The deduplication hashes whose part (the value) is inside `info`, as CheckStat + Remove for the command's own multi (DROP
/// PART: the same multi as the record, R:10214-10235).
void addHashRemovals(const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, Coordination::Requests & ops)
{
    const fs::path hashes_path = fs::path(storage.zookeeper_path) / "deduplication_hashes";
    Strings hashes;
    if (zookeeper->tryGetChildren(hashes_path, hashes) != Coordination::Error::ZOK)
        return;
    const String prefix = info.getPartitionId() + "_";
    Strings paths;
    for (const auto & hash_name : hashes)
        if (hash_name.starts_with(prefix))
            paths.push_back(hashes_path / hash_name);
    for (size_t begin = 0; begin < paths.size(); begin += 100)
    {
        const Strings batch(paths.begin() + begin, paths.begin() + std::min(paths.size(), begin + 100));
        auto values = zookeeper->tryGet(batch);
        for (size_t i = 0; i < batch.size(); ++i)
        {
            if (values[i].error != Coordination::Error::ZOK)
                continue;
            auto part = MergeTreePartInfo::tryParsePartName(values[i].data, storage.format_version);
            if (part && info.contains(*part))
            {
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(batch[i], values[i].stat.version, values[i].stat.czxid));
                ops.emplace_back(zkutil::makeRemoveRequest(batch[i], values[i].stat.version));
            }
        }
    }
}


}

void StorageSharedMergeTree::syncPartsAfterPartitionCommand(bool cross_table_command, const String & partition_id)
{
    /// After a command is applied: this replica sees it at once (design 5.12). The cross-table commands (MOVE/REPLACE/ATTACH)
    /// follow `shared_merge_tree_sync_parts_on_partition_operations`; the others follow `alter_sync` (design 5.7): 0 does not
    /// sync even locally, 1 waits for this replica, 2/3 waits for this replica and then for the target replicas (agy M3.1). A
    /// failure here does not make the applied command fail: the background update catches up.
    ContextPtr query_context;
    if (CurrentThread::isInitialized())
        query_context = CurrentThread::get().tryGetQueryContext();
    bool sync = true;
    UInt64 alter_sync = 1;
    if (cross_table_command)
    {
        if (query_context)
            sync = query_context->getSettingsRef()[Setting::shared_merge_tree_sync_parts_on_partition_operations];
    }
    else if (query_context)
    {
        alter_sync = query_context->getSettingsRef()[Setting::alter_sync];
        sync = alter_sync >= 1;
    }
    parts_updater.trigger();
    background_operations_assignee.trigger();
    /// A drop range written by the command is reduced as soon as possible, not after half a sleep period (design 5.6).
    reduce_blocking_parts_task.trigger();
    if (!sync)
        return;
    try
    {
        parts_updater.updateFromKeeper(/*force=*/ true);
    }
    catch (...)
    {
        tryLogCurrentException(log, "The command is applied; the parts of this replica catch up in the background");
    }
    if (!cross_table_command && query_context && alter_sync >= 2)
    {
        /// The shared state is already proven (the command committed); read the targets and wait for the target replicas.
        /// UNFINISHED (an inactive replica) or a cancellation must reach the caller (agy M2), not be swallowed here.
        auto zookeeper = getZooKeeper();
        Coordination::Stat virtual_parts_stat;
        zookeeper->get(fs::path(zookeeper_path) / "virtual_parts", &virtual_parts_stat);
        std::map<String, int64_t> targets;
        if (!partition_id.empty())
        {
            Coordination::Stat stat;
            if (zookeeper->exists(fs::path(zookeeper_path) / "parts" / partition_id, &stat))
                targets[partition_id] = stat.mzxid;
        }
        waitForReplicasToSeeParts(targets, virtual_parts_stat.mzxid, alter_sync, query_context);
    }
}

void StorageSharedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    /// A readonly replica is refused before allPartitions() (which would throw NO_ZOOKEEPER on a table without Keeper, and
    /// silently succeed as nothing-to-do on a table with zero partitions).
    assertWritable(*this);
    if (isPartitionAll(partition))
    {
        /// DROP/DETACH PARTITION ALL: every partition, one by one (as RMT).
        for (const auto & partition_id : allPartitions(*this))
            dropPartitionById(partition_id, detach);
        return;
    }
    dropPartitionById(getPartitionIDFromQuery(partition, query_context), detach);
}

void StorageSharedMergeTree::dropPartitionById(const String & partition_id, bool detach)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPartition");
    assertWritable(*this);
    auto check_interrupted = makeCheckInterrupted(*this);
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String what = fmt::format("{} {}", detach ? "DETACH PARTITION" : "DROP PARTITION", partition_id);
    const String shared_path = getSharedPathOnDisk();

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);
        auto range = makeDropRange(*this, partition_id, zookeeper);
        if (!range.lock)
            return;   /// N == 0: nothing to drop (design 5.6, O4-3).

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
            auto sources = readSourceParts(*this, partition_id, range.info);
            const auto patch_versions = assertNoPatchesForSources(*this, partition_id, sources);
            /// A patch published by another replica between the check and this multi bumps parts/<orig> and parts (its publish
            /// does not change alter_partition_version): these Checks make the multi fail and be retried (agy M1).
            if (patch_versions.parts_version != -1)
                ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts", patch_versions.parts_version));
            if (patch_versions.partition_parts_version != -1)
                ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts" / partition_id, patch_versions.partition_parts_version));
            if (!sources.empty())
            {
                transaction = metadata->createTransaction();
                const fs::path detached = fs::path(shared_path) / MergeTreeData::DETACHED_DIR_NAME;
                for (const auto & source : sources)
                {
                    ops.emplace_back(makeCheckStatRequest(
                        fs::path(zookeeper_path) / "parts" / partition_id / source.name, source.stat.version, source.stat.czxid));
                    hardlinkPart(*metadata, *transaction, fs::path(shared_path) / source.name,
                        detached / freeDirectoryName(*metadata, detached, source.name));
                }
            }
        }

        ReduceBlockingPartsTask::clearDeduplicationHashes(*this, partition_id, range.info);

        const String range_path = fs::path(zookeeper_path) / "parts" / partition_id / range.name;
        ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(), zkutil::CreateMode::Persistent));
        check.proof_records.push_back(range_path);
        removeLock(ops, range.lock_ref);
        notify(ops, *this, partition_id);

        auto code = commitCommand(*this, what, transaction, ops, check, [&]{ if (range.lock) range.lock->assumeUnlocked(); });
        if (code == Coordination::Error::ZOK)
        {
            range.lock->assumeUnlocked();
            syncPartsAfterPartitionCommand(/*cross_table_command=*/ false, partition_id);
            return;
        }
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE || (detach && code == Coordination::Error::ZNODEEXISTS))
        {
            countRetry();   /// Another partition command, or a concurrent DETACH took the detached name: read again.
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, fs::path(zookeeper_path) / "alter_partition_version");
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: another partition command is always in flight", what);
}

void StorageSharedMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder & table_holder)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::truncate");
    /// As RMT: the work is done in Keeper, selects need not wait for it (StorageReplicatedMergeTree::truncate).
    table_holder.release();
    assertWritable(*this);
    auto check_interrupted = makeCheckInterrupted(*this);
    const fs::path table_path = zookeeper_path;

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);

        /// One lock in every partition, the empty ones too (O6-1); the constructor checks the version of `block_numbers`.
        EphemeralLocksInAllPartitions all_locks(
            table_path / "block_numbers", "block-", "", serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart), *zookeeper);
        const bool nothing_to_drop = std::ranges::all_of(all_locks.getLocks(), [](const auto & lock) { return lock.number == 0; });
        if (nothing_to_drop)
            return;   /// Every partition is empty: all the locks are released by their holder (design 5.12).

        OutcomeCheck check{.versioned = {alter_version}, .locks = {}, .instances = {}, .proof_records = {}};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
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
            ReduceBlockingPartsTask::clearDeduplicationHashes(*this, lock.partition_id, info);

            const String block_numbers_path = table_path / "block_numbers" / lock.partition_id;
            Coordination::Stat partition_stat;
            if (!zookeeper->exists(block_numbers_path, &partition_stat))
                throw Exception(ErrorCodes::ABORTED, "Partition {} was removed during TRUNCATE", lock.partition_id);
            const String range_path = table_path / "parts" / lock.partition_id / partName(info);
            check.addInstance(block_numbers_path, partition_stat.czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(), zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / lock.partition_id, "", -1));
            check.proof_records.push_back(range_path);
        }
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));

        /// One multi or nothing (O5-M3): too big is a failure, never several visible steps.
        auto code = commitCommand(*this, "TRUNCATE", nullptr, ops, check, [&]{ all_locks.assumeUnlocked(); });
        if (code == Coordination::Error::ZOK)
        {
            all_locks.assumeUnlocked();
            syncPartsAfterPartitionCommand(/*cross_table_command=*/ false, /*partition_id=*/ "");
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

void StorageSharedMergeTree::dropPart(const String & part_name, bool detach, ContextPtr)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPart");
    assertWritable(*this);
    auto check_interrupted = makeCheckInterrupted(*this);
    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const String partition_id = part_info.getPartitionId();
    const fs::path partition_path = fs::path(zookeeper_path) / "parts" / partition_id;
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String what = fmt::format("{} {}", detach ? "DETACH PART" : "DROP PART", part_name);
    const String shared_path = getSharedPathOnDisk();

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);

        /// No fake range for one part (R:10148-10190): the target record itself, read once (value and stat together).
        auto responses = zookeeper->tryGet(Strings{partition_path / part_name});
        if (responses[0].error == Coordination::Error::ZNONODE || coveredByDropRange(*this, zookeeper, part_info))
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} does not exist", part_name);
        if (responses[0].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[0].error, partition_path / part_name);
        const auto record_stat = responses[0].stat;
        if (!PartRecord::parse(responses[0].data).locked_by.empty())
            throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Part {} is currently participating in a background operation", part_name);

        MetadataTransactionPtr transaction;
        PatchProtectionVersions patch_versions;
        if (detach)
        {
            /// The source part must not have unapplied patch parts (design 5.9, 03100_lwu_22).
            std::vector<SourcePart> one{{.name = part_name, .stat = record_stat}};
            patch_versions = assertNoPatchesForSources(*this, partition_id, one);
            transaction = metadata->createTransaction();
            const fs::path detached = fs::path(shared_path) / MergeTreeData::DETACHED_DIR_NAME;
            hardlinkPart(*metadata, *transaction, fs::path(shared_path) / part_name, detached / freeDirectoryName(*metadata, detached, part_name));
        }

        OutdatedPartsBatch batch{.partition_id = partition_id, .parts = {{.name = part_name, .record_czxid = record_stat.czxid}},
            .min_metadata_version = PartRecord::parse(responses[0].data).metadata_version};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        if (patch_versions.parts_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts", patch_versions.parts_version));
        if (patch_versions.partition_parts_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts" / partition_id, patch_versions.partition_parts_version));
        ops.emplace_back(makeCheckStatRequest(partition_path / part_name, record_stat.version, record_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(partition_path / part_name, record_stat.version));
        /// Its deduplication hashes in the same multi (R:10214-10235).
        addHashRemovals(*this, zookeeper, part_info, ops);
        batch.addCreateRequests(fs::path(zookeeper_path), OutdatedPartsBatch::useCompactFormat(*this), ops);
        notify(ops, *this, partition_id);

        /// Nothing created proves a commit (the record is removed): a lost answer after a changed version stays unknown.
        OutcomeCheck check{.versioned = {alter_version}, .locks = {}, .instances = {}, .proof_records = {}};
        auto code = commitCommand(*this, what, transaction, ops, check, {});
        if (code == Coordination::Error::ZOK)
        {
            syncPartsAfterPartitionCommand(/*cross_table_command=*/ false, partition_id);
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
    assertWritable(*this);
    const String partition_id = getPartitionIDFromQuery(partition, query_context);
    const fs::path table_path = zookeeper_path;
    auto zookeeper = getZooKeeper();

    /// First the drop ranges of the partition are reduced synchronously (design 5.12).
    reduce_blocking_parts_task.reducePartition(partition_id);

    for (size_t retry = 0; retry < 100; ++retry)
    {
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

        Coordination::Requests ops;
        ops.emplace_back(makeCheckStatRequest(table_path / "parts" / partition_id, -1, partition_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(table_path / "parts" / partition_id, -1));
        ops.emplace_back(makeCheckStatRequest(table_path / "block_numbers" / partition_id, -1, block_numbers_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(table_path / "block_numbers" / partition_id, -1));   /// A late new lock: ZNOTEMPTY.
        ops.emplace_back(zkutil::makeSetRequest(table_path / "block_numbers", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
        if (code == Coordination::Error::ZOK)
        {
            syncPartsAfterPartitionCommand(/*cross_table_command=*/ false, partition_id);
            return;
        }
        if (code == Coordination::Error::ZNOTEMPTY)
        {
            countRetry();
            continue;   /// A part or a lock appeared: check again (and refuse).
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
    auto check_interrupted = makeCheckInterrupted(*this);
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
    }

    PartitionCommandsResultInfo result;
    for (const auto & detached_name : names)
    {
        const auto info = MergeTreePartInfo::fromPartName(detached_name, format_version);
        const String partition_id = info.getPartitionId();
        const fs::path source_dir = detached_dir / detached_name;
        const String what = "ATTACH PART " + detached_name;

        bool done = false;
        for (size_t retry = 0; retry < MAX_RETRIES && !done; ++retry)
        {
            check_interrupted();
            /// Consumed by another ATTACH meanwhile (two replicas attaching the same directory, 02443): only one does it.
            metadata->invalidateCache(source_dir);
            if (!metadata->existsDirectory(source_dir))
            {
                if (command.part && retry == 0)
                    throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Detached part {} does not exist", detached_name);
                LOG_INFO(log, "Detached part {} is not there any more (attached by another query)", detached_name);
                done = true;
                break;
            }
            auto zookeeper = getZooKeeper();
            auto alter_version = readAlterPartitionVersion(*this, zookeeper);
            assertStructureVersion(*this, zookeeper, metadata_snapshot);
            auto target = allocateNewPart(*this, partition_id, zookeeper);

            /// One disk transaction: the detached directory moved under the new name (its file records go as they are, so a
            /// packed part is attached too), the record, the lock. A concurrent ATTACH of it then finds no source.
            auto transaction = metadata->createTransaction();
            try
            {
                metadata->updateCache({source_dir.string()}, /*recursive=*/ true, /*enforce_fresh=*/ false, nullptr);
                transaction->moveDirectory(source_dir, fs::path(shared_path) / target.name);
            }
            catch (...)
            {
                metadata->invalidateCache(source_dir);
                if (!metadata->existsDirectory(source_dir))
                {
                    LOG_INFO(log, "Detached part {} was attached by another query meanwhile", detached_name);
                    done = true;
                    break;
                }
                throw;
            }

            PartRecord record;
            record.metadata_version = metadata_snapshot->getMetadataVersion();
            const String record_path = fs::path(zookeeper_path) / "parts" / partition_id / target.name;
            OutcomeCheck check{.versioned = {alter_version}, .locks = {target.lock_ref}, .instances = {}, .proof_records = {record_path}};
            Coordination::Requests ops;
            ops.emplace_back(setVersioned(alter_version));
            ops.emplace_back(checkStructureVersion(*this, metadata_snapshot));
            check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, target.partition_czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(record_path, record.toString(), zkutil::CreateMode::Persistent));
            removeLock(ops, target.lock_ref);
            notify(ops, *this, partition_id);

            auto code = commitCommand(*this, what, transaction, ops, check, [&]{ target.lock->assumeUnlocked(); });
            if (code == Coordination::Error::ZOK)
            {
                target.lock->assumeUnlocked();
                result.push_back(PartitionCommandResultInfo{
                    .command_type = "ATTACH PART", .partition_id = partition_id, .part_name = target.name, .old_part_name = detached_name});
                done = true;
                break;
            }
            if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
            {
                countRetry();   /// A conflict, or the entry consumed by another ATTACH: the check above decides.
                continue;
            }
            throw zkutil::KeeperException::fromPath(code, record_path);
        }
        if (!done)
            throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: another partition command is always in flight", what);
    }
    if (!result.empty())
        syncPartsAfterPartitionCommand(/*cross_table_command=*/ false, "");
    return result;
}

void StorageSharedMergeTree::replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context)
{
    const String what = replace ? "REPLACE PARTITION" : "ATTACH PARTITION FROM";
    auto source = std::dynamic_pointer_cast<StorageSharedMergeTree>(source_table);
    if (!source)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The source table of {} is not a SharedMergeTree table", what);

    /// As RMT (StorageReplicatedMergeTree::replacePartitionFrom): both tables locked for share, the structures compatible.
    const auto & settings = query_context->getSettingsRef();
    auto lock_this = lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto lock_source = source_table->lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    auto source_metadata_snapshot = source_table->getInMemoryMetadataPtr(query_context, false);
    checkStructureAndGetMergeTreeData(source_table, source_metadata_snapshot, metadata_snapshot);
    assertSameSharedDisk(*this, *source);
    assertWritable(*this);
    /// The source parts are read from the shared tree of the source: it must be initialized (an uninitialized source would
    /// resolve `fs::path("") / part.name` to the root of the shared disk and `allPartitions()` to NO_ZOOKEEPER).
    if (source->getSharedPathOnDisk().empty())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Source table {} is not initialized", source->getStorageID().getNameForLogs());

    if (isPartitionAll(partition))
    {
        /// ATTACH PARTITION ALL FROM (REPLACE PARTITION ALL is refused before, as RMT).
        for (const auto & partition_id : allPartitions(*source))
            replacePartitionFromById(*source, partition_id, replace, metadata_snapshot, query_context);
        return;
    }
    replacePartitionFromById(*source, getPartitionIDFromQuery(partition, query_context), replace, metadata_snapshot, query_context);
}

void StorageSharedMergeTree::replacePartitionFromById(
    StorageSharedMergeTree & source, const String & partition_id, bool replace, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::replacePartitionFrom");
    const String what = fmt::format("{} {}", replace ? "REPLACE PARTITION" : "ATTACH PARTITION FROM", partition_id);
    auto check_interrupted = makeCheckInterrupted(*this);
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String shared_path = getSharedPathOnDisk();
    const String source_shared_path = source.getSharedPathOnDisk();
    const MergeTreePartInfo whole_partition(partition_id, 0, MergeTreePartInfo::MAX_BLOCK_NUMBER, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);
        assertStructureVersion(*this, zookeeper, metadata_snapshot);

        /// The source parts as they are in Keeper (their files are read from the shared tree: no local object needed). An empty
        /// source: REPLACE refuses it unless allowed (R:9303-9316, 04238), ATTACH FROM has nothing to do.
        auto sources = readSourceParts(source, partition_id, whole_partition);
        const auto patch_versions = assertNoPatchesForSources(source, partition_id, sources);
        if (sources.empty())
        {
            if (!replace)
                return;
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
            return;   /// An empty source into an empty target: nothing to write.
        if (range)
            waitForInRangeLocks(*this, partition_id, range->info, check_interrupted);

        auto transaction = metadata->createTransaction();
        OutcomeCheck check{.versioned = {alter_version}, .locks = {}, .instances = {}, .proof_records = {}};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        ops.emplace_back(checkStructureVersion(*this, metadata_snapshot));
        if (patch_versions.parts_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(source.zookeeper_path) / "parts", patch_versions.parts_version));
        if (patch_versions.partition_parts_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(source.zookeeper_path) / "parts" / partition_id, patch_versions.partition_parts_version));
        if (range)
        {
            const String range_path = fs::path(zookeeper_path) / "parts" / partition_id / range->name;
            check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, range->partition_czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(), zkutil::CreateMode::Persistent));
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
            auto target = allocateNewPart(*this, partition_id, zookeeper);
            hardlinkPart(*metadata, *transaction, fs::path(source_shared_path) / source_part.name, fs::path(shared_path) / target.name);
            /// The new part is a part of this table: its structure version is the one of this table (as RMT writes
            /// `metadata_version_to_write` of the destination when it clones).
            PartRecord record;
            record.metadata_version = metadata_snapshot->getMetadataVersion();
            const String record_path = fs::path(zookeeper_path) / "parts" / partition_id / target.name;
            check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, target.partition_czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(record_path, record.toString(), zkutil::CreateMode::Persistent));
            removeLock(ops, target.lock_ref);
            check.locks.push_back(target.lock_ref);
            check.proof_records.push_back(record_path);
            targets.push_back(std::move(target));
        }
        /// The hashes go only when the sources are accepted (the hard links above refused nothing, e.g. a packed part).
        if (range)
            ReduceBlockingPartsTask::clearDeduplicationHashes(*this, partition_id, range->info);
        notify(ops, *this, partition_id);

        FailPointInjection::pauseFailPoint(FailPoints::smt_clone_partition_pause_before_commit);
        auto code = commitCommand(*this, what, transaction, ops, check, [&]
        {
            if (range && range->lock)
                range->lock->assumeUnlocked();
            for (auto & target : targets)
                target.lock->assumeUnlocked();
        });
        if (code == Coordination::Error::ZOK)
        {
            if (range)
                range->lock->assumeUnlocked();
            for (auto & target : targets)
                target.lock->assumeUnlocked();
            syncPartsAfterPartitionCommand(/*cross_table_command=*/ true, "");
            return;
        }
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
        {
            countRetry();   /// Another partition command, or a source changed: read again (the locks go with their holders).
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, fs::path(zookeeper_path) / "alter_partition_version");
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: another partition command is always in flight", what);
}

void StorageSharedMergeTree::movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::movePartitionToTable");
    auto dest = std::dynamic_pointer_cast<StorageSharedMergeTree>(dest_table);
    if (!dest)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The destination table of MOVE PARTITION is not a SharedMergeTree table");

    /// As RMT (StorageReplicatedMergeTree::movePartitionToTable): both tables locked for share, the structures compatible.
    const auto & settings = query_context->getSettingsRef();
    auto lock_this = lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto lock_dest = dest_table->lockForShare(query_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    auto dest_metadata_snapshot = dest_table->getInMemoryMetadataPtr(query_context, false);
    dest->checkStructureAndGetMergeTreeData(*this, metadata_snapshot, dest_metadata_snapshot);
    assertSameSharedDisk(*this, *dest);
    assertWritable(*this);
    assertWritable(*dest);

    const String partition_id = getPartitionIDFromQuery(partition, query_context);
    const String what = "MOVE PARTITION " + partition_id;
    auto check_interrupted = makeCheckInterrupted(*this);
    auto metadata = getSharedDisk()->getMetadataStorage();
    const String shared_path = getSharedPathOnDisk();
    const String dest_shared_path = dest->getSharedPathOnDisk();

    for (size_t retry = 0; retry < MAX_RETRIES; ++retry)
    {
        check_interrupted();
        auto zookeeper = getZooKeeper();
        auto alter_version = readAlterPartitionVersion(*this, zookeeper);
        auto dest_alter_version = readAlterPartitionVersion(*dest, zookeeper);
        assertStructureVersion(*dest, zookeeper, dest_metadata_snapshot);

        auto range = makeDropRange(*this, partition_id, zookeeper);
        if (!range.lock)
            return;   /// The source partition is empty: nothing to move.
        waitForInRangeLocks(*this, partition_id, range.info, check_interrupted);

        /// Only the parts below the delimiting number move: writes after the command started stay (O3-4).
        auto sources = readSourceParts(*this, partition_id, range.info);
        const auto patch_versions = assertNoPatchesForSources(*this, partition_id, sources);

        auto transaction = metadata->createTransaction();
        const String range_path = fs::path(zookeeper_path) / "parts" / partition_id / range.name;
        OutcomeCheck check{.versioned = {alter_version, dest_alter_version}, .locks = {range.lock_ref}, .instances = {}, .proof_records = {range_path}};
        Coordination::Requests ops;
        ops.emplace_back(setVersioned(alter_version));
        ops.emplace_back(setVersioned(dest_alter_version));
        ops.emplace_back(checkStructureVersion(*dest, dest_metadata_snapshot));
        if (patch_versions.parts_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts", patch_versions.parts_version));
        if (patch_versions.partition_parts_version != -1)
            ops.emplace_back(zkutil::makeCheckRequest(fs::path(zookeeper_path) / "parts" / partition_id, patch_versions.partition_parts_version));
        check.addInstance(fs::path(zookeeper_path) / "block_numbers" / partition_id, range.partition_czxid, ops);
        ops.emplace_back(zkutil::makeCreateRequest(range_path, PartRecord{}.toString(), zkutil::CreateMode::Persistent));
        removeLock(ops, range.lock_ref);

        std::vector<NewPart> targets;
        for (const auto & source_part : sources)
        {
            ops.emplace_back(makeCheckStatRequest(
                fs::path(zookeeper_path) / "parts" / partition_id / source_part.name, source_part.stat.version, source_part.stat.czxid));
            auto target = allocateNewPart(*dest, partition_id, zookeeper);
            hardlinkPart(*metadata, *transaction, fs::path(shared_path) / source_part.name, fs::path(dest_shared_path) / target.name);
            PartRecord record;
            record.metadata_version = dest_metadata_snapshot->getMetadataVersion();
            const String record_path = fs::path(dest->zookeeper_path) / "parts" / partition_id / target.name;
            check.addInstance(fs::path(dest->zookeeper_path) / "block_numbers" / partition_id, target.partition_czxid, ops);
            ops.emplace_back(zkutil::makeCreateRequest(record_path, record.toString(), zkutil::CreateMode::Persistent));
            removeLock(ops, target.lock_ref);
            check.locks.push_back(target.lock_ref);
            check.proof_records.push_back(record_path);
            targets.push_back(std::move(target));
        }
        /// The moved parts leave this table: their hashes go, so the same token can insert again (design 5.6 item 4). The
        /// hard links above refused nothing (e.g. a packed part) before the hashes are cleared.
        ReduceBlockingPartsTask::clearDeduplicationHashes(*this, partition_id, range.info);
        notify(ops, *this, partition_id);
        notify(ops, *dest, partition_id);

        FailPointInjection::pauseFailPoint(FailPoints::smt_clone_partition_pause_before_commit);
        auto code = commitCommand(*this, what, transaction, ops, check, [&]
        {
            range.lock->assumeUnlocked();
            for (auto & target : targets)
                target.lock->assumeUnlocked();
        });
        if (code == Coordination::Error::ZOK)
        {
            range.lock->assumeUnlocked();
            for (auto & target : targets)
                target.lock->assumeUnlocked();
            syncPartsAfterPartitionCommand(/*cross_table_command=*/ true, "");
            dest->syncPartsAfterPartitionCommand(/*cross_table_command=*/ true, "");
            return;
        }
        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
        {
            countRetry();
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, fs::path(zookeeper_path) / "alter_partition_version");
    }
    throw Exception(ErrorCodes::ABORTED, "Cannot execute {}: another partition command is always in flight", what);
}

}
