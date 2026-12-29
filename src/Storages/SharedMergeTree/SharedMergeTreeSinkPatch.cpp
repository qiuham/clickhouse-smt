#include <Storages/SharedMergeTree/SharedMergeTreeSinkPatch.h>

#include <Storages/SharedMergeTree/DatabaseDDLOperations.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/PatchParts/PatchPartIndex.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Core/Settings.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/IDiskTransaction.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <boost/algorithm/string/predicate.hpp>

#include <optional>
#include <set>
#include <utility>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_DATA_PART;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_commit_write_zk_fail_before_op[];
    extern const char smt_commit_write_zk_fail_after_op[];
    extern const char smt_commit_tweaks_gate_open[];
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
    undoParts();
    holder.reset();
}

void SharedMergeTreeSinkPatch::undoParts()
{
    for (auto & part_to_commit : parts_to_commit)
    {
        try
        {
            /// The disk transaction removes the objects (or keeps them, if the publish may have happened), not the part.
            if (part_to_commit.temp_part->part)
                part_to_commit.temp_part->part->is_temp = false;
            part_to_commit.temp_part->cancel();
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    }
    parts_to_commit.clear();
    if (disk_transaction)
        disk_transaction->undo();
    disk_transaction.reset();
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
        if (!disk_transaction)
            disk_transaction = storage.getSharedDisk()->createTransaction();
        auto temp_part = storage.writer.writeTempPatchPart(
            current_block, patch_metadata.metadata, patch_partition_id, std::move(patch_part_index), context,
            /*may_have_leftover=*/ true, disk_transaction);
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
    /// Not of the holder: it is moved into the next sink if the update is computed again.
    const auto database_ddl = holder.database_ddl;
    try
    {
        commit(database_ddl);
    }
    catch (...)
    {
        StorageSharedMergeTree::leaveDatabaseTask(context, database_ddl && database_ddl->isCommitted());
    }
}

void SharedMergeTreeSinkPatch::commit(const std::shared_ptr<DatabaseDDLOperations> & database_ddl)
{
    /// Zero rows: only the block number locks are released (by the holder), no patch part and no directory is published.
    if (parts_to_commit.empty())
    {
        if (database_ddl)
            storage.commitDatabaseDDLAlone(*database_ddl);
        return;
    }

    /// One Keeper multi publishes the files of all the patch parts (one disk transaction) together with their records and
    /// removes all the block number locks (design 5.9), as the commit of an insert does with one part.
    const fs::path table_path = storage.zookeeper_path;

    /// 1. The min_block / max_block of every patch part (from block_numbers/patch-...) and its final name.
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
    for (auto & part_to_commit : parts_to_commit)
    {
        part_to_commit.temp_part->finalize();
        auto & part = part_to_commit.temp_part->part;
        if (!part->info.isPatch())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a patch part, got {}", part->name);

        /// The min_block of the patch part is its own block number in block_numbers/patch-...; the data version is the
        /// Op::Update block number of the original partition (design 5.9, agy M1). Only the block numbers parent is
        /// created here: parts/patch-… is created by the publish multi (agy M3.3).
        const String temporary_part_name = part->name;
        const String temporary_part_dir = part->getDataPartStorage().getPartDirectory();
        while (true)
        {
            auto patch_lock = storage.allocatePatchBlockNumber(part_to_commit.patch_partition_id,
                ZooKeeperWithFaultInjection::createInstance(0, 0, holder.zookeeper, "lightweight_update", log), {},
                storage.committingBlockLockData(CommittingBlock::Op::Unknown));
            part->info.min_block = patch_lock.getNumber();
            part->info.max_block = patch_lock.getNumber();
            part->info.mutation = part_to_commit.data_version;
            part->setName(part->getNewName(part->info));

            Coordination::Stat patch_partition_stat;
            const bool patch_partition_exists = holder.zookeeper->exists(table_path / "parts" / part_to_commit.patch_partition_id, &patch_partition_stat);

            storage.getSharedDisk()->getMetadataStorage()->invalidateCache(fs::path(storage.getRelativeDataPath()) / part->name);
            try
            {
                part->renameTo(part->name, /*remove_new_dir_if_exists=*/ false);
            }
            catch (const Exception & e)
            {
                /// As SharedMergeTreeSink: an empty patch partition was removed and its block numbers started from 0 again, while a
                /// directory of an older patch with this name is not deleted yet. Another number is taken; the lock goes with `patch_lock`.
                if (e.code() != ErrorCodes::DIRECTORY_ALREADY_EXISTS || part->getDataPartStorage().getPartDirectory() != temporary_part_dir)
                    throw;
                LOG_INFO(log, "Directory of patch part {} exists in the shared tree, taking a new block number", part->name);
                part->setName(temporary_part_name);
                continue;
            }

            Published p;
            p.part = &part_to_commit;
            p.patch_block = patch_lock.getNumber();
            p.patch_partition_czxid = patch_partition_stat.czxid;
            p.patch_partition_exists = patch_partition_exists;
            patch_locks.push_back(std::move(patch_lock));
            published.push_back(p);
            break;
        }
    }

    /// All the block number locks of the update as the instances they were created as. After an unknown outcome they are not removed
    /// by path alone: the multi may have removed them, and after a FORGET a new lock can have the same path.
    std::vector<StorageSharedMergeTree::LockToRelease> locks;
    {
        Strings paths;
        if (holder.single)
            paths.push_back(holder.single->getPath());
        else if (holder.all)
            for (const auto & lock : holder.all->getLocks())
                paths.push_back(lock.path);
        for (const auto & patch_lock : patch_locks)
            paths.push_back(patch_lock.getPath());
        const int64_t session_id = holder.zookeeper->getClientID();
        auto stats = holder.zookeeper->exists(paths);
        locks.reserve(paths.size());
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (stats[i].error != Coordination::Error::ZOK && stats[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
            if (stats[i].error == Coordination::Error::ZNONODE || stats[i].stat.ephemeralOwner != session_id)
                throw Exception(ErrorCodes::ABORTED, "The block number lock {} of the lightweight update is gone (the session was lost)", paths[i]);
            locks.push_back({paths[i], stats[i].stat.czxid, stats[i].stat.ephemeralOwner});
        }
    }
    auto assume_unlocked = [&]
    {
        storage.markUpdateBlockNumbersUnlocked(holder);
        for (auto & patch_lock : patch_locks)
            patch_lock.assumeUnlocked();
    };

    /// 2. The requests of the table in the multi: the patch records, the notifications, the removal of all the block number
    /// locks (Op::Update of the original partitions and the patch partitions), the checks of the versions read for the calculation
    /// (alter_partition_version and this replica's structure version), and the memo id of this publish, design 5.9.
    Coordination::Stat replica_metadata_stat;
    auto read_replica_metadata_version = [&]
    {
        return parse<Int32>(holder.zookeeper->get(fs::path(storage.replica_path) / "metadata_version", &replica_metadata_stat));
    };
    /// Whether the structure of this replica advanced past the calculation since the last read. A new node instance belongs to
    /// a different replica: this one is not in the table any more.
    auto structure_changed = [&]
    {
        const int64_t previous_czxid = replica_metadata_stat.czxid;
        const Int32 version = read_replica_metadata_version();
        if (replica_metadata_stat.czxid != previous_czxid)
            throw Exception(ErrorCodes::ABORTED, "The replica was removed and created again during the lightweight update; it was not committed");
        return version > holder.metadata_version;
    };
    /// The ALTER entries needed to read the patch are kept (as in SharedMergeTreeSink).
    Coordination::Stat history_stat;
    auto check_alter_history = [&]
    {
        const auto history = SharedMergeTreeAlterHistory::parse(holder.zookeeper->get(table_path / "alter_history", &history_stat));
        if (history.closed > holder.metadata_version)
            storage.throwStructureTooOld(holder.metadata_version, history);
    };
    fiu_do_on(FailPoints::smt_add_part_sleep_after_add_before_commit, { sleepForSeconds(5); });
    /// Nothing is published yet, so the whole statement can run again with new block numbers and the current structure: the same
    /// as if the client repeated it. A patch of the old structure is never published behind the ALTER.
    auto recompute = [&]
    {
        if (!allow_retry || holder.version_retries >= 3)
            return false;
        undoParts();
        ++holder.version_retries;
        LOG_INFO(log, "The lightweight update is computed again (time {}), nothing of it was published", holder.version_retries);
        holder.single.reset();
        holder.all.reset();
        patch_locks.clear();
        if (!storage.retryLightweightUpdateOnce(commands, context, holder))
            throw Exception(ErrorCodes::ABORTED, "A lightweight update cannot be retried: one of its source partitions is gone");
        return true;
    };
    if (read_replica_metadata_version() > holder.metadata_version)
    {
        if (recompute())
            return;
        storage.throwStructureChangedDuringUpdate();
    }
    check_alter_history();

    auto zookeeper = ZooKeeperWithFaultInjection::createInstance(0, 0, holder.zookeeper, "lightweight_update_publish", log);
    SharedMergeTreePublishMemo memo;
    memo.id = toString(UUIDHelpers::generateV4());
    auto choose_memo_bucket = [&]
    {
        if (!memo.chooseBucket(zookeeper, storage.getWriteBarrier()))
            throw Exception(ErrorCodes::ABORTED, "The memo bucket of the current time is closed already (clock skew?)");
    };
    choose_memo_bucket();

    const size_t metadata_check_idx = 1;   /// Immediately after Check(alter_partition_version).
    const size_t history_check_idx = 2;
    /// The Create requests of the first patch partitions, so a ZNODEEXISTS can be attributed to them (openai M2).
    std::vector<size_t> dir_create_indices;
    size_t memo_check_idx = 0;
    const auto barrier = storage.getWriteBarrier();
    size_t barrier_idx = 0;
    auto build_ops = [&]
    {
        dir_create_indices.clear();
        Coordination::Requests ops;
        /// A concurrent partition command (DETACH/MOVE/REPLACE) or ALTER after the calculation makes the publish fail.
        ops.emplace_back(zkutil::makeCheckRequest(table_path / "alter_partition_version", holder.alter_partition_version));
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
            fs::path(storage.replica_path) / "metadata_version", replica_metadata_stat.version, replica_metadata_stat.czxid));
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(table_path / "alter_history", history_stat.version, history_stat.czxid));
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
            ops.emplace_back(zkutil::makeCreateRequest(
                table_path / "parts" / p.part->patch_partition_id / p.part->temp_part->part->name,
                record.toString(storage.writesKeeperPartsExtraData()), zkutil::CreateMode::Persistent));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / p.part->patch_partition_id, "", -1));
            /// A new patch partition directory appears: readers that check the version of `parts/<orig>` and `parts` notice it.
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / p.part->original_partition_id, "", -1));
        }
        ops.emplace_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
        for (auto & patch_lock : patch_locks)
            patch_lock.getUnlockOp(ops);
        if (database_ddl)
            database_ddl->addTo(ops);
        memo_check_idx = ops.size();
        memo.addRequests(ops, published.front().part->temp_part->part->name);
        barrier_idx = ops.size();
        barrier.addTo(ops);
        return ops;
    };

    /// The instance (czxid) of a patch partition for the local-commit protection: a partition created by this very multi did
    /// not exist in step 1 (czxid 0), so its czxid is read again now that the directory exists (agy M7).
    auto patch_partition_czxid = [&](Published & p)
    {
        if (p.patch_partition_czxid == 0)
        {
            try
            {
                Coordination::Stat stat;
                storage.getZooKeeper()->exists(table_path / "parts" / p.part->patch_partition_id, &stat);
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

    auto finish_committed = [&]
    {
        /// The multi has committed: the locks are gone. Release this object's responsibility before anything that can throw,
        /// so a later allocation failure cannot delete by path a lock that now belongs to another operation.
        assume_unlocked();
        if (database_ddl)
            database_ddl->setCommitted();
        /// From here on an error says that the update is committed: a repeated UPDATE is applied twice.
        storage.finishCommitted("The lightweight update", context, database_ddl != nullptr, /*is_restore=*/ false, [&]
        {
            /// The files are of the shared tree now, and all the parts are known to be ours before anything else can fail.
            for (auto & p : published)
                p.part->temp_part->part->is_temp = false;
            /// The real instance (czxid) of the patch partition, not 0: the local commit protection must not treat the commit
            /// as one into an older instance (agy M3.3, M7).
            for (auto & p : published)
                storage.parts_updater.noteLocalCommit(p.part->temp_part->part->name, p.part->patch_partition_id, patch_partition_czxid(p));
            storage.parts_updater.trigger();
            storage.merge_selecting_task.trigger();
            for (auto & p : published)
            {
                auto & part = p.part->temp_part->part;
                /// PartLog (agy S3), as ReplicatedMergeTreeSinkPatch.
                PartLog::addNewPart(storage.getContext(),
                    PartLog::PartLogEntry(part, p.part->watch.elapsedNanoseconds()), {}, ExecutionStatus(0));
                storage.incrementInsertedPartsProfileEvent(part->getType());
            }
        }, [&]
        {
            /// Read your writes (design 5.3): "immediately visible in SELECT queries" on this replica, as SharedMergeTreeSink.
            try
            {
                bool all_loaded = true;
                for (auto & p : published)
                    all_loaded &= storage.loadSharedPartFromKeeper(p.part->temp_part->part->name);
                if (all_loaded)
                    return;
            }
            catch (...)
            {
                /// Repeated below only if that can help, with the same rule as the updates of the parts. A part that is in Keeper but
                /// not active here (NO_SUCH_DATA_PART) was replaced meanwhile. A cancelled query and a damaged part are errors.
                const auto error = std::current_exception();
                if (isQueryCancellation(error)
                    || (!isRetryableLoadError(error) && getCurrentExceptionCode() != ErrorCodes::NO_SUCH_DATA_PART))
                    throw;
                tryLogCurrentException(log, "Cannot load the patch parts of a committed lightweight update, updating the view");
            }
            /// A patch is merged or removed already, or was not loaded: a view of its partitions shows it, or what replaced it.
            std::set<String> partition_ids;
            for (const auto & p : published)
            {
                partition_ids.insert(p.part->patch_partition_id);
                partition_ids.insert(p.part->original_partition_id);
            }
            const auto targets = storage.readPartitionTargets(partition_ids);
            storage.parts_updater.updateUntilApplied(targets.view_zxid, targets.partitions);
        });
    };

    fiu_do_on(FailPoints::smt_commit_write_zk_fail_before_op, { zookeeper->forceFailureBeforeOperation(); });
    fiu_do_on(FailPoints::smt_commit_write_zk_fail_after_op, { zookeeper->forceFailureAfterOperation(); });

    /// The arguments of the session that actually sends the multi: copied before the send (copying may allocate, and after
    /// the send an exception here would skip the handling of an unknown result).
    const auto sender = holder.zookeeper->getArgs();
    Coordination::Requests ops;
    MetaInKeeperCommitOutcome outcome;
    size_t directory_retries = 0;
    size_t structure_guard_retries = 0;
    /// The refused request of `ops`; nothing if a request of the disk was refused, or the multi was not sent at all.
    std::optional<size_t> failed_idx;
    while (true)
    {
        ops = build_ops();
        failed_idx.reset();
        /// All the checks are done and the requests are made, the multi is not sent yet.
        FailPointInjection::pauseFailPoint(FailPoints::smt_commit_tweaks_gate_open);
        /// The disk transaction is out of the hands of undoParts() while the multi may have been applied.
        auto transaction = std::exchange(disk_transaction, nullptr);
        try
        {
            /// The objects stay and the operations are kept for the next attempt (may_retry), as in SharedMergeTreeSink.
            TransactionCommitOptionsVariant options = MetaInKeeperCommitOptions<ZooKeeperWithFaultInjection>{
                .need_rollback_blobs = false, .may_retry = true, .zookeeper = zookeeper.get(), .additional_requests = ops};
            outcome = getKeeperOutcome(transaction->tryCommit(options));
        }
        catch (...)
        {
            if (isTableDroppedException())
            {
                /// Thrown while the files were staged, before anything was sent.
                disk_transaction = std::move(transaction);
                throw;
            }
            /// Does not prove that nothing was sent: decided by the memo id below.
            tryLogCurrentException(log, "Failed to commit the patch parts");
            outcome = {};
            outcome.code = Coordination::Error::ZOPERATIONTIMEOUT;
        }
        const auto code = outcome.code;
        if (code == Coordination::Error::ZOK)
            return finish_committed();
        if (outcome.barrier_failed)
        {
            disk_transaction = std::move(transaction);
            barrier.throwDropped(code);
        }

        /// Refused as in SharedMergeTreeSink: a user error in the responses of the server, or ZBADARGUMENTS (refused before it
        /// was sent, for example bigger than `max_request_size`).
        if (code != Coordination::Error::ZBADARGUMENTS && (!Coordination::isUserError(code) || outcome.responses.empty()))
        {
            /// Unknown outcome (design 5.9): the fence, then the memo id decides. Not the patch records: a published patch may
            /// be merged and moved to `outdated_parts` before it is looked for here.
            const auto decided = decideByMemo(storage, memo, database_ddl.get(), sender);
            if (decided == CommitOutcome::Committed)
                return finish_committed();
            if (decided == CommitOutcome::Unknown)
            {
                if (database_ddl)
                    database_ddl->setUnknown();
                assume_unlocked();
                for (const auto & lock : locks)
                {
                    /// A failure to register a lock for release is logged separately: it must not hide the unknown outcome.
                    try
                    {
                        storage.releaseBlockNumberLock(lock.path, lock.czxid, lock.owner);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Cannot release the block number lock " + lock.path + " of the lightweight update");
                    }
                }
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                    "Cannot determine whether the lightweight update was committed (Keeper error {}): memo id {} in bucket {}, the reason is "
                    "in the server log", code, memo.id, memo.bucket_path);
            }
            disk_transaction = std::move(transaction);
            throw zkutil::KeeperException::fromPath(code, table_path / "parts");
        }

        /// The multi was not applied: the same objects can be sent again.
        disk_transaction = std::move(transaction);
        if (outcome.responses.empty())
            throw Exception(ErrorCodes::ABORTED,
                "The commit of a lightweight update with {} patch parts was refused before sending (too big? raise `max_request_size` of "
                "Keeper; other reasons are in the server log)", published.size());
        const size_t failed_request = zkutil::getFailedOpIndex(code, outcome.responses);
        if (failed_request < outcome.first_additional_request_idx)
            break;
        failed_idx = failed_request - outcome.first_additional_request_idx;
        throwIfBarrierRefused({&barrier, 1}, barrier_idx, *failed_idx, code);
        LOG_INFO(log, "The multi of the lightweight update was refused by request {}: {}, {}", *failed_idx, ops[*failed_idx]->getPath(), code);
        /// First: the requests of the database have the same error codes as the conflicts of the table.
        if (database_ddl && database_ddl->contains(*failed_idx))
            database_ddl->throwRefused("The lightweight update", code);

        if ((failed_idx == metadata_check_idx || failed_idx == history_check_idx) && code == Coordination::Error::ZBADVERSION)
        {
            /// Classify every refusal, including the first one with a zero retry budget and the last allowed retry.
            if (structure_changed())
            {
                if (recompute())
                    return;
                storage.throwStructureChangedDuringUpdate();
            }
            check_alter_history();
            if (++structure_guard_retries > context->getSettingsRef()[Setting::insert_keeper_max_retries])
                break;
        }
        else if (failed_idx == memo_check_idx)
        {
            LOG_INFO(log, "Memo bucket {} was closed, choosing a new one", memo.bucket_path);
            choose_memo_bucket();
        }
        else if (code == Coordination::Error::ZNODEEXISTS && directory_retries < published.size()
            && std::ranges::find(dir_create_indices, *failed_idx) != dir_create_indices.end())
        {
            /// A concurrent update created one of the first directories of the patch partitions after the check in step 1 (agy
            /// S1). Only the ones that now really exist get their CheckStat and lose their Create (agy M7, openai M2).
            ++directory_retries;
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
        }
        else
            break;
    }

    /// A user error: the multi was not applied. Classify by the failed request (agy M3.3): only the first request, the
    /// Check(alter_partition_version, V), means a concurrent partition command and a re-computation; an exhausted structure
    /// guard conflict or a conflict of the disk fails at once.
    if (failed_idx == 0 && recompute())
        return;
    /// A source gone, a metadata conflict or exhausted: fail.
    throw zkutil::KeeperException::fromPath(
        outcome.code, getFirstFailedPath(outcome.code, outcome.responses, outcome.first_additional_request_idx, ops));
}

}
