#include <Storages/SharedMergeTree/SharedMergeTreeSinkPatch.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/PatchParts/PatchPartIndex.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Core/Settings.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <boost/algorithm/string/predicate.hpp>

#include <set>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_commit_write_zk_fail_before_op[];
    extern const char smt_commit_write_zk_fail_after_op[];
    extern const char smt_add_part_sleep_after_add_before_commit[];
}

SharedMergeTreeSinkPatch::SharedMergeTreeSinkPatch(
    StorageSharedMergeTree & storage_,
    PatchPartMetadata patch_metadata_,
    StorageSharedMergeTree::LightweightUpdateHolder holder_,
    MutationCommands commands_,
    ContextPtr context_,
    bool allow_retry_)
    : SinkToStorage(std::make_shared<const Block>(patch_metadata_.metadata->getSampleBlock()))
    , storage(storage_)
    , patch_metadata(std::move(patch_metadata_))
    , holder(std::move(holder_))
    , commands(std::move(commands_))
    , context(std::move(context_))
    , allow_retry(allow_retry_)
    , log(getLogger(storage.getLogName() + " (SharedMergeTreeSinkPatch)"))
{
}

SharedMergeTreeSinkPatch::~SharedMergeTreeSinkPatch()
{
    /// The holder releases its Keeper locks (as ~ReplicatedMergeTreeSinkPatch).
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSinkPatch::~SharedMergeTreeSinkPatch");
    holder.reset();
}

void SharedMergeTreeSinkPatch::consume(Chunk & chunk)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSinkPatch::consume");
    auto block = getHeader().cloneWithColumns(chunk.getColumns());
    storage.throwLightweightUpdateIfNeeded(block.bytes());
    /// Split by the patch metadata's partition key (`__patchPartitionID(_part, hash)`): the block carries the patch system
    /// columns (`_part`, `_block_number`, ...), which the table metadata does not know.
    BlocksWithPartition part_blocks = MergeTreeDataWriter::splitBlockIntoParts(std::move(block), 0, patch_metadata.metadata, context);

    for (auto & current_block : part_blocks)
    {
        auto patch_partition_id = getPartitionIdForPatch(current_block.partition);
        auto original_partition_id = getOriginalPartitionIdOfPatch(patch_partition_id);
        auto it = holder.block_numbers.find(original_partition_id);
        if (it == holder.block_numbers.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Not found block number for original partition {}", original_partition_id);
        const UInt64 data_version = it->second;
        auto patch_part_index = buildPatchPartIndex(*current_block.block, data_version, patch_metadata);
        auto temp_part = storage.writer.writeTempPatchPart(
            current_block, patch_metadata.metadata, patch_partition_id, std::move(patch_part_index), context);
        if (!temp_part->part)
            continue;
        PartToCommit part_to_commit;
        part_to_commit.block_with_partition = std::move(current_block);
        part_to_commit.temp_part = std::move(temp_part);
        part_to_commit.patch_partition_id = patch_partition_id;
        part_to_commit.original_partition_id = std::move(original_partition_id);
        part_to_commit.data_version = data_version;
        parts_to_commit.push_back(std::move(part_to_commit));
    }
}

void SharedMergeTreeSinkPatch::onFinish()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSinkPatch::onFinish");
    /// Zero rows: only the block number locks are released (by the holder), no patch part and no directory is published.
    if (parts_to_commit.empty())
        return;

    /// 方案 A (design 5.9): first commit every patch part to the shared disk under its final name (independent directories),
    /// then one table-level Keeper multi publishes all the patch records atomically and removes all the block number locks.
    const fs::path table_path = storage.zookeeper_path;
    const String attempt = toString(UUIDHelpers::generateV4());

    /// 1. The min_block / max_block of every patch part (from block_numbers/patch-...) and the disk commit of every part.
    struct Published
    {
        PartToCommit * part;
        Int64 patch_block = 0;   /// The min_block/max_block of the patch part in its patch partition.
        int64_t patch_partition_czxid = 0;
        bool patch_partition_exists = false;   /// Whether parts/patch-… already exists (first occurrence is created in the multi).
    };
    std::vector<Published> published;
    published.reserve(parts_to_commit.size());
    std::vector<EphemeralLockInZooKeeper> patch_locks;   /// Kept alive until the publish multi removed them.
    patch_locks.reserve(parts_to_commit.size());
    try
    {
        for (auto & part_to_commit : parts_to_commit)
        {
            part_to_commit.temp_part->finalize();
            auto & part = part_to_commit.temp_part->part;
            if (!part->info.isPatch())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a patch part, got {}", part->name);

            /// The min_block of the patch part is its own block number in block_numbers/patch-...; the data version is the
            /// Op::Update block number of the original partition (design 5.9, agy M1). Only the block numbers parent is
            /// created here: parts/patch-… is created by the publish multi (agy M3.3).
            auto patch_lock = storage.allocatePatchBlockNumber(part_to_commit.patch_partition_id,
                ZooKeeperWithFaultInjection::createInstance(0, 0, holder.zookeeper, "lightweight_update", log), {},
                serializeCommittingBlockOpToString(CommittingBlock::Op::Unknown));
            part->info.min_block = patch_lock.getNumber();
            part->info.max_block = patch_lock.getNumber();
            part->info.mutation = part_to_commit.data_version;
            part->setName(part->getNewName(part->info));

            Coordination::Stat patch_partition_stat;
            const bool patch_partition_exists = holder.zookeeper->exists(table_path / "parts" / part_to_commit.patch_partition_id, &patch_partition_stat);

            Published p;
            p.part = &part_to_commit;
            p.patch_block = patch_lock.getNumber();
            p.patch_partition_czxid = patch_partition_stat.czxid;
            p.patch_partition_exists = patch_partition_exists;

            storage.getSharedDisk()->getMetadataStorage()->invalidateCache(fs::path(storage.getRelativeDataPath()) / part->name);
            part->renameTo(part->name, /*remove_new_dir_if_exists=*/ false);
            part->getDataPartStorage().commitTransaction();

            patch_locks.push_back(std::move(patch_lock));
            published.push_back(p);
        }
    }
    catch (...)
    {
        /// Only the parts whose disk transaction already committed (those in `published`) are removed explicitly: a committed
        /// transaction is not rolled back by undoTransaction() (it is a no-op after commitTransaction()). The uncommitted ones
        /// are left to the temp_part destructor (agy M3).
        for (const auto & p : published)
        {
            try
            {
                p.part->temp_part->part->getDataPartStorage().removeSharedRecursive(false);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to remove a committed patch part");
            }
        }
        throw;
    }

    /// 2. One table-level multi: the patch records, the notifications, the removal of all the block number locks (Op::Update
    /// of the original partitions and the patch partitions), and the checks of the versions read for the calculation
    /// (alter_partition_version and this replica's structure version), design 5.9. The Create requests of the first patch
    /// partitions are recorded in `dir_create_indices` so a ZNODEEXISTS can be attributed to them (openai M2).
    auto remove_uncommitted_parts = [&]
    {
        for (auto & part_to_commit : parts_to_commit)
            if (part_to_commit.temp_part && part_to_commit.temp_part->part)
                part_to_commit.temp_part->part->getDataPartStorage().removeSharedRecursive(false);
    };
    auto abort_for_structure_change = [&]
    {
        remove_uncommitted_parts();
        storage.throwStructureChangedDuringInsert();
    };

    Coordination::Stat replica_metadata_stat;
    auto read_replica_metadata_version = [&]
    {
        try
        {
            return parse<Int32>(holder.zookeeper->get(fs::path(storage.replica_path) / "metadata_version", &replica_metadata_stat));
        }
        catch (...)
        {
            /// No multi was sent (or the preceding one was definitely refused): these objects are certainly uncommitted.
            remove_uncommitted_parts();
            throw;
        }
    };
    fiu_do_on(FailPoints::smt_add_part_sleep_after_add_before_commit, { sleepForSeconds(5); });
    if (read_replica_metadata_version() > holder.metadata_version)
        abort_for_structure_change();

    const size_t metadata_check_idx = 1;   /// Immediately after Check(alter_partition_version).
    auto build_ops = [&](std::vector<size_t> & dir_create_indices)
    {
        Coordination::Requests ops;
        /// A concurrent partition command (DETACH/MOVE/REPLACE) or ALTER after the calculation makes the publish fail.
        ops.emplace_back(zkutil::makeCheckRequest(table_path / "alter_partition_version", holder.alter_partition_version));
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
            fs::path(storage.replica_path) / "metadata_version", replica_metadata_stat.version, replica_metadata_stat.czxid));
        /// The Op::Update locks of the original partitions (all of them, also those that produced no patch), and the instance of
        /// every original partition (block_numbers czxid and parts czxid): a FORGET + rebuild after the calculation makes the
        /// publish fail (openai M2).
        if (holder.single)
            holder.single->getUnlockOp(ops);
        else if (holder.all)
            holder.all->getUnlockOps(ops);
        for (const auto & [partition_id, instance] : holder.instances)
        {
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
                table_path / "block_numbers" / partition_id, -1, instance));
            auto parts_it = holder.orig_parts_czxids.find(partition_id);
            if (parts_it != holder.orig_parts_czxids.end())
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
                    table_path / "parts" / partition_id, -1, parts_it->second));
        }
        std::set<String> created_partitions;
        for (const auto & p : published)
        {
            /// The first occurrence of a patch partition is created in the same multi as Set parts/<orig> (design 5.9, agy M3.3):
            /// a reader that watches parts/<orig> notices the new patch partition. Several patch parts of one update share one
            /// patch partition, so the Create is emitted only once.
            if (!p.patch_partition_exists && created_partitions.insert(p.part->patch_partition_id).second)
            {
                dir_create_indices.push_back(ops.size());
                ops.emplace_back(zkutil::makeCreateRequest(
                    table_path / "parts" / p.part->patch_partition_id, "", zkutil::CreateMode::Persistent));
            }
            /// Only the instance (czxid) of the patch partition: a concurrent update into the same patch partition bumps its
            /// version, which must not be a conflict (agy M3.3).
            if (p.patch_partition_exists)
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
                    table_path / "parts" / p.part->patch_partition_id, -1, p.patch_partition_czxid));
            StorageSharedMergeTree::PartRecord record;
            record.metadata_version = holder.metadata_version;
            record.attempt = attempt;
            ops.emplace_back(zkutil::makeCreateRequest(
                table_path / "parts" / p.part->patch_partition_id / p.part->temp_part->part->name, record.toString(),
                zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / p.part->patch_partition_id, "", -1));
            /// A new patch partition directory appears: readers that check the version of `parts/<orig>` and `parts` notice it.
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / p.part->original_partition_id, "", -1));
        }
        ops.emplace_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
        for (auto & patch_lock : patch_locks)
            patch_lock.getUnlockOp(ops);
        return ops;
    };

    auto check_size = [&](const Coordination::Requests & ops_to_send)
    {
        /// The multi must fit one Keeper request (design 5.9): the number of patches and their record size. Only enforced when a
        /// client-side limit is configured, same as the rest of SharedMergeTree (PartsRemover / ReduceBlockingPartsTask).
        if (UInt64 limit = holder.zookeeper->getArgs().max_request_size)
        {
            size_t ops_bytes = 0;
            for (const auto & op : ops_to_send)
                ops_bytes += op->bytesSize() + 64;
            if (ops_bytes >= limit)
            {
                for (auto & part_to_commit : parts_to_commit)
                    if (part_to_commit.temp_part && part_to_commit.temp_part->part)
                        part_to_commit.temp_part->part->getDataPartStorage().removeSharedRecursive(false);
                throw Exception(ErrorCodes::ABORTED, "A lightweight update with {} patch parts does not fit one Keeper request", published.size());
            }
        }
    };

    /// The instance (czxid) of a patch partition for the local-commit protection: a partition created by this very multi did
    /// not exist in step 1 (czxid 0), so its czxid is read again now that the directory exists (agy M7).
    auto patch_partition_czxid = [&](Published & p, const zkutil::ZooKeeperPtr & keeper)
    {
        if (p.patch_partition_czxid == 0)
        {
            try
            {
                Coordination::Stat stat;
                keeper->exists(table_path / "parts" / p.part->patch_partition_id, &stat);
                p.patch_partition_czxid = stat.czxid;
            }
            catch (...)
            {
                /// Fall back to 0 (the local-commit protection is then weaker, but the publish is already committed) (agy S1).
                tryLogCurrentException(log, "Failed to read the czxid of a patch partition created by this update");
            }
        }
        return p.patch_partition_czxid;
    };

    auto zookeeper = ZooKeeperWithFaultInjection::createInstance(0, 0, holder.zookeeper, "lightweight_update_publish", log);
    std::vector<size_t> dir_create_indices;
    auto ops = build_ops(dir_create_indices);
    check_size(ops);
    Coordination::Responses responses;
    fiu_do_on(FailPoints::smt_commit_write_zk_fail_before_op, { zookeeper->forceFailureBeforeOperation(); });
    fiu_do_on(FailPoints::smt_commit_write_zk_fail_after_op, { zookeeper->forceFailureAfterOperation(); });
    /// No-throw: a hardware error (lost response, session loss) is the result-unknown outcome below, not an exception.
    auto code = Coordination::Error::ZOK;
    auto send_with_directory_retries = [&]
    {
        responses.clear();
        code = zookeeper->tryMultiNoThrow(ops, responses, /*check_session_valid=*/ true);
        /// A bounded retry for concurrent first-creation races of the patch partition directories (agy S1): a concurrent update
        /// may create one of the first directories between the existence check in step 1 and this multi (nothing was applied: the
        /// multi is atomic). Only the ones that now really exist get their CheckStat and lose their Create (agy M7, openai M2).
        for (size_t retry = 0;
             retry < published.size() && code == Coordination::Error::ZNODEEXISTS && !responses.empty()
                 && std::ranges::any_of(dir_create_indices, [&](size_t i) { return i == zkutil::getFailedOpIndex(code, responses); });
             ++retry)
        {
            for (auto & p : published)
            {
                if (p.patch_partition_exists)
                    continue;
                Coordination::Stat stat;
                if (holder.zookeeper->exists(table_path / "parts" / p.part->patch_partition_id, &stat))
                {
                    p.patch_partition_czxid = stat.czxid;
                    p.patch_partition_exists = true;
                }
            }
            dir_create_indices.clear();
            ops = build_ops(dir_create_indices);
            check_size(ops);
            responses.clear();
            code = zookeeper->tryMultiNoThrow(ops, responses, /*check_session_valid=*/ true);
        }
    };
    send_with_directory_retries();

    /// Only a failed per-replica structure CheckStat is resent this way. The multi was not applied, so the same committed
    /// patch objects and the same attempt id are kept; a structure version beyond the patch aborts without recomputing it.
    size_t structure_guard_retries = 0;
    while (code == Coordination::Error::ZBADVERSION && !responses.empty()
        && zkutil::getFailedOpIndex(code, responses) == metadata_check_idx)
    {
        /// Classify every refusal, including the first one with a zero retry budget and the last allowed retry. A new node
        /// instance belongs to a different replica and must not be accepted as a refreshed guard.
        const int64_t previous_czxid = replica_metadata_stat.czxid;
        const Int32 current_version = read_replica_metadata_version();
        if (current_version > holder.metadata_version || replica_metadata_stat.czxid != previous_czxid)
            abort_for_structure_change();
        if (++structure_guard_retries > context->getSettingsRef()[Setting::insert_keeper_max_retries])
            break;
        dir_create_indices.clear();
        ops = build_ops(dir_create_indices);
        check_size(ops);
        send_with_directory_retries();
    }
    if (code == Coordination::Error::ZOK)
    {
        /// Unlock first: a failure to load a patch into the local set must not leave the locks held or the commit reported as
        /// failed (agy M7).
        storage.markUpdateBlockNumbersUnlocked(holder);
        for (auto & patch_lock : patch_locks)
            patch_lock.assumeUnlocked();
        for (auto & p : published)
        {
            auto & part = p.part->temp_part->part;
            part->is_temp = false;
            /// The real instance (czxid) of the patch partition, not 0: the local commit protection must not treat the commit
            /// as one into an older instance (agy M3.3, M7).
            storage.parts_updater.noteLocalCommit(part->name, p.part->patch_partition_id, patch_partition_czxid(p, holder.zookeeper));
            /// PartLog (agy S3), as ReplicatedMergeTreeSinkPatch.
            PartLog::addNewPart(storage.getContext(),
                PartLog::PartLogEntry(part, p.part->watch.elapsedNanoseconds()), {}, ExecutionStatus(0));
            storage.incrementInsertedPartsProfileEvent(part->getType());
            /// Read your writes (design 5.3): load the patch into the local set at once, as SharedMergeTreeSink does, so an
            /// immediately following SELECT on this replica sees it (agy M3.3).
            try
            {
                if (!storage.loadSharedPartFromKeeper(part->name))
                    storage.parts_updater.trigger();
            }
            catch (Exception & e)
            {
                storage.parts_updater.trigger();
                LOG_WARNING(log, "The patch part {} is committed, but was not loaded on this replica: {}", part->name, e.message());
            }
        }
        storage.parts_updater.trigger();
        storage.merge_selecting_task.trigger();
        return;
    }
    if (Coordination::isHardwareError(code))
    {
        /// Unknown outcome (design 5.9): fence, then every patch record decides whether the multi was applied (openai M1).
        auto fenced = storage.getZooKeeperAfterFence();
        Strings paths;
        paths.reserve(published.size());
        for (const auto & p : published)
            paths.push_back(table_path / "parts" / p.part->patch_partition_id / p.part->temp_part->part->name);
        auto records = fenced->tryGet(paths);
        bool all_committed = true;
        bool all_absent = true;
        for (size_t i = 0; i < records.size(); ++i)
        {
            if (records[i].error == Coordination::Error::ZOK)
            {
                all_absent = false;
                if (StorageSharedMergeTree::PartRecord::parse(records[i].data).attempt != attempt)
                    all_committed = false;
            }
            else if (records[i].error == Coordination::Error::ZNONODE)
            {
                all_committed = false;
            }
            else
            {
                /// A read failed: the outcome cannot be determined. Keep the committed disk objects and report unknown.
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                    "Cannot determine whether the lightweight update was committed: {}", Coordination::errorMessage(records[i].error));
            }
        }
        if (all_committed)
        {
            /// Committed: the multi was applied (all of it: it is atomic). Unlock first, then load (agy M7).
            storage.markUpdateBlockNumbersUnlocked(holder);
            for (auto & patch_lock : patch_locks)
                patch_lock.assumeUnlocked();
            for (auto & p : published)
            {
                auto & part = p.part->temp_part->part;
                part->is_temp = false;
                storage.parts_updater.noteLocalCommit(part->name, p.part->patch_partition_id, patch_partition_czxid(p, fenced));
                PartLog::addNewPart(storage.getContext(),
                    PartLog::PartLogEntry(part, p.part->watch.elapsedNanoseconds()), {}, ExecutionStatus(0));
                storage.incrementInsertedPartsProfileEvent(part->getType());
                try
                {
                    if (!storage.loadSharedPartFromKeeper(part->name))
                        storage.parts_updater.trigger();
                }
                catch (Exception & e)
                {
                    storage.parts_updater.trigger();
                    LOG_WARNING(log, "The patch part {} is committed, but was not loaded on this replica: {}", part->name, e.message());
                }
            }
            storage.parts_updater.trigger();
            storage.merge_selecting_task.trigger();
            return;
        }
        if (all_absent)
        {
            /// The fence guarantees the old session is dead, so its ephemeral locks (Op::Update and the patch block locks) are
            /// gone; with none of the patch records present the atomic multi was not applied. Remove the committed disk objects.
            for (auto & part_to_commit : parts_to_commit)
                if (part_to_commit.temp_part && part_to_commit.temp_part->part)
                    part_to_commit.temp_part->part->getDataPartStorage().removeSharedRecursive(false);
            throw zkutil::KeeperException::fromPath(code, table_path / "parts");
        }
        /// Some records exist with a different attempt (a later update reused the names after a rebuild) or a mixed state:
        /// the outcome cannot be determined. Keep the disk objects (openai M1).
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "Cannot determine whether the lightweight update was committed: the patch records do not all match this attempt");
    }
    /// A user error: the multi was not applied. Classify by the failed request (agy M3.3): only the first request, the
    /// Check(alter_partition_version, V), means a concurrent partition command and a re-computation; an exhausted structure
    /// guard conflict or an over-large multi fails at once.
    const size_t failed_idx = responses.empty() ? ops.size() : zkutil::getFailedOpIndex(code, responses);
    const bool version_conflict = failed_idx == 0;
    remove_uncommitted_parts();
    parts_to_commit.clear();
    if (!version_conflict || !allow_retry || holder.version_retries >= 3)
        zkutil::KeeperMultiException::check(code, ops, responses);   /// A source gone, a metadata conflict or exhausted: fail.
    /// A partition conflict and a structure change may happen together. Never recompute the old UPDATE under newer columns.
    if (read_replica_metadata_version() > holder.metadata_version)
        storage.throwStructureChangedDuringInsert();
    ++holder.version_retries;
    holder.single.reset();
    holder.all.reset();
    if (!storage.retryLightweightUpdateOnce(commands, context, holder))
        throw Exception(ErrorCodes::ABORTED, "A lightweight update cannot be retried: one of its source partitions is gone");
}

}
