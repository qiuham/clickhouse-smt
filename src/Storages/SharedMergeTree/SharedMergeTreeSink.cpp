#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/ReduceBlockingPartsTask.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Core/Settings.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEventsScope.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <fmt/ranges.h>

#include <algorithm>


namespace ProfileEvents
{
    extern const Event DuplicatedInsertedBlocks;
    extern const Event SelfDuplicatedAsyncInserts;
    extern const Event DuplicatedAsyncInserts;
    extern const Event DuplicationElapsedMicroseconds;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool async_insert_use_deduplication_cache;
    extern const SettingsFloat insert_keeper_fault_injection_probability;
    extern const SettingsUInt64 insert_keeper_fault_injection_seed;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 insert_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 insert_keeper_retry_max_backoff_ms;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
}

namespace FailPoints
{
    extern const char smt_commit_exception_before_op[];
    extern const char smt_commit_write_zk_fail_before_op[];
    extern const char smt_commit_write_zk_fail_after_op[];
    extern const char smt_throw_keeper_exception_after_successful_insert[];
    extern const char smt_insert_retry_timeout[];
    extern const char smt_sleep_after_hardware_in_insert[];
    extern const char smt_add_part_sleep_after_add_before_commit[];
    extern const char smt_dedup_conflict_part_name_missing[];
}

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int FAULT_INJECTED;
    extern const int INSERT_WAS_DEDUPLICATED;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNEXPECTED_ZOOKEEPER_ERROR;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace
{

constexpr auto MEMO_BUCKET_OPEN = "open";
/// Set by the cleanup (design 5.3): a closed bucket gets no new child, as every publish checks the open version of its bucket.
constexpr auto MEMO_BUCKET_CLOSED = "closed";
constexpr time_t MEMO_BUCKET_SECONDS = 60;

/// Where the publish of one part is. The states only move forward within one attempt; `Committed` is final: after it the
/// part is never sent again and its objects are never removed.
enum class PublishState : uint8_t
{
    /// Nothing was sent, or what was sent surely failed.
    NotSent,
    /// A commit multi may have been sent and its outcome is not known: decided by the memo id.
    MaybeSent,
    /// The memo id (or the success of the multi) proves the part is in the shared set of parts.
    Committed,
};

/// One part through all its attempts.
struct CommitState
{
    SharedMergeTreePublishMemo memo;

    /// The block number lock of the current attempt: its path, the czxid of its node and the session that owns it. It is
    /// released only as this instance (design 5.3, how a block number lock ends).
    std::optional<EphemeralLockInZooKeeper> lock;
    String lock_path;
    int64_t lock_czxid = -1;
    int64_t lock_owner = -1;
    /// The part is under its final name in the disk transaction and PreActive in the working set: the attempt can be sent
    /// again as it is (for example, with another memo bucket).
    bool prepared = false;
    /// The part needs another block number, but its disk transaction already moved it to the old name: it is written
    /// again (the old objects are removed, they were proved not committed), so that no rename is ever replayed over a
    /// name that may exist by now.
    bool need_rewrite = false;
    PublishState publish = PublishState::NotSent;
    /// The czxid of `{table}/parts/<partition>` when the part was prepared.
    int64_t partition_czxid = 0;
    /// G05: the record identity of this part, generated when the final name is prepared.
    String generation;

    std::vector<DeduplicationHash> conflicts;
};

}

bool SharedMergeTreePublishMemo::chooseBucket(const ZooKeeperWithFaultInjectionPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier)
{
    const time_t bucket_start = time(nullptr) / MEMO_BUCKET_SECONDS * MEMO_BUCKET_SECONDS;
    const String path = fs::path(barrier.table_path) / "memo_ids" / toString(bucket_start);
    fencedCreateIfNotExists(zookeeper, barrier, path, String(MEMO_BUCKET_OPEN));
    Coordination::Stat stat;
    if (zookeeper->get(path, &stat) != MEMO_BUCKET_OPEN)
        return false;
    bucket_path = path;
    bucket_stat = stat;
    return true;
}

void SharedMergeTreePublishMemo::addRequests(Coordination::Requests & ops, const String & value) const
{
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(bucket_path, bucket_stat.version, bucket_stat.czxid));
    ops.emplace_back(zkutil::makeCreateRequest(fs::path(bucket_path) / id, value, zkutil::CreateMode::Persistent));
}

std::optional<bool> SharedMergeTreePublishMemo::isCommitted(const zkutil::ZooKeeperPtr & fenced_zookeeper) const
{
    /// M first, then B: if B is still the same open instance after M was not found, no child of B was removed meanwhile.
    auto responses = fenced_zookeeper->tryGet(Strings{fs::path(bucket_path) / id, bucket_path});
    for (size_t i = 0; i < responses.size(); ++i)
        if (Coordination::isHardwareError(responses[i].error))
            throw zkutil::KeeperException(responses[i].error);

    if (responses[0].error == Coordination::Error::ZOK)
        return true;

    const auto & bucket = responses[1];
    if (responses[0].error == Coordination::Error::ZNONODE && bucket.error == Coordination::Error::ZOK
        && bucket.data == MEMO_BUCKET_OPEN && bucket.stat.czxid == bucket_stat.czxid && bucket.stat.version == bucket_stat.version)
        return false;
    return std::nullopt;
}

SharedMergeTreeSink::SharedMergeTreeSink(
    bool async_insert_,
    StorageSharedMergeTree & storage_,
    const StorageMetadataPtr & metadata_snapshot_,
    size_t max_parts_per_block_,
    ContextPtr context_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , storage(storage_)
    , metadata_snapshot(metadata_snapshot_)
    , max_parts_per_block(max_parts_per_block_)
    , context(context_)
    , is_async_insert(async_insert_)
    , deduplicate((*storage.getSettings())[MergeTreeSetting::replicated_deduplication_window] != 0)
    , log(getLogger(storage.getLogName() + " (Shared OutputStream)"))
{
    /// As in ReplicatedMergeTreeSink: "too many parts" is evaluated on the query thread before any sink of the insert runs,
    /// and thrown from onStart().
    try
    {
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ true, /*allow_delay=*/ false);
    }
    catch (...)
    {
        too_many_parts_exception = std::current_exception();
    }
}

SharedMergeTreeSink::~SharedMergeTreeSink()
{
    /// The objects of an unsent part are removed through the Keeper disk (as ~SharedMergeTreeSinkPatch).
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::~SharedMergeTreeSink");
    for (auto & part : parts_to_commit)
    {
        try
        {
            /// cancel() drops the part from the temporary part; keep it to remove the objects of a part that was never sent.
            /// A part that went to commitPart() was handled there (removed, kept as unknown, or committed).
            auto data_part = part.temp_part->part;
            part.temp_part->cancel();
            if (data_part && !part.sent)
                data_part->getDataPartStorage().undoTransaction();
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    }
}

MergeTreeTemporaryPartPtr SharedMergeTreeSink::writePart(const BlockWithPartition & part_input, const StorageMetadataPtr & part_metadata) const
{
    BlockWithPartition block_to_write = part_input;
    block_to_write.block = std::make_shared<Block>(*part_input.block);
    return storage.writer.writeTempPart(block_to_write, part_metadata, context);
}

ZooKeeperWithFaultInjectionPtr SharedMergeTreeSink::createKeeper(const String & name) const
{
    const auto & settings = context->getSettingsRef();
    return ZooKeeperWithFaultInjection::createInstance(
        static_cast<double>(settings[Setting::insert_keeper_fault_injection_probability]),
        settings[Setting::insert_keeper_fault_injection_seed],
        storage.getZooKeeper(),
        name,
        log);
}

void SharedMergeTreeSink::onStart()
{
    if (too_many_parts_exception)
        std::rethrow_exception(too_many_parts_exception);

    storage.delayInsertOrThrowIfNeeded(&storage.partial_shutdown_event, context, /*allow_throw=*/ false);
}

void SharedMergeTreeSink::onFinish()
{
    if (isCancelled() || parts_to_commit.empty())
        return;

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::onFinish");
    commitParts(createKeeper("SharedMergeTreeSink::onFinish"));
}

void SharedMergeTreeSink::consume(Chunk & chunk)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::consume");
    if (num_blocks_processed > 0)
        storage.delayInsertOrThrowIfNeeded(&storage.partial_shutdown_event, context, false);

    auto block = getHeader().cloneWithColumns(chunk.getColumns());
    auto deduplication_info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();

    IColumn::Selector partition_selector;
    BlocksWithPartition part_blocks = MergeTreeDataWriter::splitBlockIntoParts(
        std::move(block), max_parts_per_block, metadata_snapshot, context, &partition_selector);

    if (deduplication_info && deduplicate && !deduplication_info->isDisabled())
    {
        if (auto process_list_element = context->getProcessListElement())
            process_list_element->checkTimeLimit();

        ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
        deduplication_info->prewarmDataHashes();
    }

    for (size_t part_index = 0; part_index < part_blocks.size(); ++part_index)
    {
        auto & current_block = part_blocks[part_index];

        Stopwatch watch;
        ProfileEvents::Counters part_counters;
        auto profile_events_scope = std::make_unique<ProfileEventsScope>(&part_counters);

        auto current_deduplication_info = deduplication_info->filterToPartition(partition_selector, part_index, deduplicate);
        {
            ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
            auto result = current_deduplication_info->deduplicateSelf(deduplicate, current_block.partition_id, context);
            if (result.removed_rows > 0)
            {
                ProfileEvents::increment(ProfileEvents::SelfDuplicatedAsyncInserts, result.removed_tokens);
                current_block.block = result.filtered_block;
                current_deduplication_info = result.deduplication_info;
            }
        }

        /// `current_block` stays the input of the part: the writer consumes what it is given (it moves the partition value
        /// and may merge the block in place), and a part may have to be written again (design 5.3, another block number).
        auto temp_part = writePart(current_block, metadata_snapshot);
        if (!temp_part->part)
            continue;

        profile_events_scope.reset();
        parts_to_commit.push_back(
        {
            .block_with_partition = std::move(current_block),
            .metadata = metadata_snapshot,
            .deduplication_info = std::move(current_deduplication_info),
            .temp_part = std::move(temp_part),
            .elapsed_ns = watch.elapsed(),
            .part_counters = std::move(part_counters),
        });
    }

    if (!parts_to_commit.empty())
        commitParts(createKeeper("SharedMergeTreeSink::consume"));
    ++num_blocks_processed;
}

void SharedMergeTreeSink::commitParts(const ZooKeeperWithFaultInjectionPtr & zookeeper)
{
    const size_t max_rewrites = context->getSettingsRef()[Setting::insert_keeper_max_retries];

    for (auto & partition : parts_to_commit)
    {
        ExecutionStatus status;
        std::vector<String> block_ids_for_log;
        {
            Stopwatch watch;
            SCOPE_EXIT({ partition.elapsed_ns += watch.elapsed(); });
            auto profile_events_scope = std::make_unique<ProfileEventsScope>(&partition.part_counters);

            size_t rewrites = 0;
            while (true)
            {
                partition.temp_part->finalize();
                const auto & partition_id = partition.block_with_partition.partition_id;
                auto deduplication_hashes = partition.deduplication_info->getDeduplicationHashes(partition_id, deduplicate);

                /// From here commitPart() decides about the objects of the part (removes, keeps or publishes them).
                partition.sent = true;
                auto result = commitPart(zookeeper, partition.temp_part->part, deduplication_hashes);

                if (result.outcome == CommitOutcome::Committed)
                {
                    block_ids_for_log = getDeduplicationBlockIds(deduplication_hashes);
                    /// Only the object that is in the working set (it was renamed and committed here) has caches to warm.
                    if (result.local_part_committed)
                        partition.temp_part->prewarmCaches();
                    break;
                }

                if (result.outcome == CommitOutcome::Rewrite)
                {
                    if (++rewrites > max_rewrites)
                        throw Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
                            "Cannot commit a part of partition {} after {} attempts (new block numbers)",
                            partition_id, rewrites - 1);
                    partition.temp_part = writePart(partition.block_with_partition, partition.metadata);
                    partition.sent = false;
                    if (!partition.temp_part->part)
                        break;
                    continue;
                }

                /// Duplicates: the part was not published and its objects are removed.
                storage.deduplication_hashes_cache.triggerCacheUpdate();
                auto conflicts = std::move(result.conflicts);
                {
                    ProfileEventTimeIncrement<Microseconds> duplication_elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
                    LOG_DEBUG(log, "Found duplicate block IDs: {}", fmt::join(getDeduplicationBlockIds(conflicts), ", "));

                    /// Only the conflicting tokens go: a batch of async inserts [seen A, new B] keeps B (ReplicatedMergeTreeSink.cpp).
                    auto filtered = partition.deduplication_info->deduplicateBlock(getDeduplicationBlockIds(conflicts), partition_id, context);
                    if (is_async_insert)
                        ProfileEvents::increment(ProfileEvents::DuplicatedAsyncInserts, filtered.removed_tokens);
                    else
                        ProfileEvents::increment(ProfileEvents::DuplicatedInsertedBlocks, filtered.removed_tokens);

                    partition.block_with_partition.block = filtered.filtered_block;
                    partition.deduplication_info = std::move(filtered.deduplication_info);
                }

                if (partition.block_with_partition.block->rows() == 0)
                {
                    for (const auto & hash : conflicts)
                        LOG_INFO(log, "Block with ID {} already exists as part {}; ignoring it.",
                            hash.getBlockId(), hash.hasConflictPartName() ? hash.getConflictPartName() : "(unknown)");
                    block_ids_for_log = getDeduplicationBlockIds(conflicts);
                    status = ExecutionStatus(ErrorCodes::INSERT_WAS_DEDUPLICATED, "The part was deduplicated");
                    break;
                }

                partition.temp_part = writePart(partition.block_with_partition, partition.metadata);
                partition.sent = false;
                if (!partition.temp_part->part)
                    break;
            }
        }

        if (!partition.temp_part->part)
            continue;

        auto counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(partition.part_counters.getPartiallyAtomicSnapshot());
        PartLog::addNewPart(
            storage.getContext(),
            PartLog::PartLogEntry(partition.temp_part->part, partition.elapsed_ns, counters_snapshot),
            block_ids_for_log,
            status);
    }

    parts_to_commit.clear();
}

std::vector<DeduplicationHash> SharedMergeTreeSink::resolveConflicts(
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const String & partition_id,
    std::vector<DeduplicationHash> conflicts,
    bool from_cache) const
{
    /// A conflict reported by a write of this session is not older than the reads below. A hit of the cache has no such write.
    /// The path is the table: the partition may not exist.
    if (from_cache)
        zookeeper->sync(storage.zookeeper_path);

    /// The ranges before the hashes: a range reduced before this read has removed its hashes already. In the other order a hash
    /// could be read, then removed with its range, and be taken for a duplicate.
    const auto drop_ranges = ReduceBlockingPartsTask::readDropRanges(zookeeper, storage, partition_id);

    auto paths = getDeduplicationPaths(storage.zookeeper_path, conflicts);
    auto responses = tryGetInBatches(zookeeper, paths);

    Coordination::Stat partition_stat;
    bool partition_exists = zookeeper->exists(fs::path(storage.zookeeper_path) / "block_numbers" / partition_id, &partition_stat);

    std::vector<DeduplicationHash> result;
    for (size_t i = 0; i < conflicts.size(); ++i)
    {
        auto & hash = conflicts[i];
        Coordination::Error error = responses[i].error;
        String part_name = responses[i].data;
        Coordination::Stat stat = responses[i].stat;

        if (error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(error, paths[i]);

        if (from_cache)
        {
            /// The cache is a snapshot, not a proof: only a hash that is in Keeper now is a duplicate, and only in an existing
            /// partition (without it, the hash is of an older instance: the real allocation decides).
            if (error == Coordination::Error::ZNONODE || !partition_exists)
                continue;
        }
        else
        {
            bool simulate_missing_node = false;
            fiu_do_on(FailPoints::smt_dedup_conflict_part_name_missing, { simulate_missing_node = true; });

            /// The official fail point: a duplicate whose part is unknown (as ReplicatedMergeTreeSink and
            /// 04327_replicated_dedup_conflict_part_name_missing).
            if (simulate_missing_node)
            {
                result.push_back(hash);
                continue;
            }
            /// The hash went away after the conflict: its range was reduced, or its window ended. Unlike RMT the hashes are removed
            /// after the partition command is committed, so the data may be dropped already: the next attempt decides.
            if (error == Coordination::Error::ZNONODE)
            {
                LOG_INFO(log, "Deduplication hash {} went away after the conflict, trying again", hash.getBlockId());
                continue;
            }
        }

        if (partition_exists && stat.czxid < partition_stat.czxid)
        {
            /// Left by an older instance of the partition (design 5.3, 5.12): remove exactly this instance of the node.
            LOG_INFO(log, "Removing deduplication hash {} of an older instance of partition {}", hash.getBlockId(), partition_id);
            Coordination::Responses remove_responses;
            zookeeper->tryMulti(
                {StorageSharedMergeTree::makeCheckStatRequest(paths[i], stat.version, stat.czxid),
                 zkutil::makeRemoveRequest(paths[i], stat.version)},
                remove_responses);
            continue;
        }

        /// Neither a duplicate (the data may be dropped) nor a new block (it may be there): only a person can decide.
        const auto part_info = ReduceBlockingPartsTask::parseDeduplicationHash(storage, partition_id, part_name);
        if (!part_info)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The metadata of table {} in Keeper is damaged: deduplication hash {} holds '{}', which is not a part of partition {}. "
                "The block was not inserted. Check whether its data is in the table; if it is not, remove this node and insert it again",
                storage.getStorageID().getNameForLogs(), paths[i], part_name, partition_id);

        /// The part of the hash is covered by a drop range that is not reduced yet (design 5.6 item 4, step 4 S3): it is
        /// dropped, the same data may be inserted again; exactly this instance of the hash is removed.
        if (std::ranges::any_of(drop_ranges, [&](const auto & range) { return range.endsHash(*part_info, stat.czxid); }))
        {
            LOG_INFO(log, "Removing deduplication hash {} of part {} under a drop range", hash.getBlockId(), part_name);
            Coordination::Responses remove_responses;
            zookeeper->tryMulti(
                {StorageSharedMergeTree::makeCheckStatRequest(paths[i], stat.version, stat.czxid),
                 zkutil::makeRemoveRequest(paths[i], stat.version)},
                remove_responses);
            continue;
        }

        hash.setConflictPartName(part_name);
        result.push_back(hash);
    }
    return result;
}

SharedMergeTreeSink::CommitResult SharedMergeTreeSink::commitPart(
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    MergeTreeData::MutableDataPartPtr & part,
    const std::vector<DeduplicationHash> & deduplication_hashes)
{
    CommitState state;
    MergeTreeData::Transaction transaction(storage, NO_TRANSACTION_RAW);
    const String partition_id_of_part = part->info.getPartitionId();
    const UInt64 activation = [&]
    {
        std::shared_lock lock(storage.activation_mutex);
        return storage.activation;
    }();

    /// Releases the lock of the current attempt as its instance. If Keeper cannot be asked now, the storage keeps trying
    /// (a lock of a live session would make partition commands wait for it).
    auto release_lock = [&]
    {
        if (!state.lock)
            return;
        state.lock->assumeUnlocked();
        state.lock.reset();
        storage.releaseBlockNumberLock(state.lock_path, state.lock_czxid, state.lock_owner);
    };

    /// The part leaves the working set without a rolled back version (it is never committed locally from here).
    auto unregister_part = [&]
    {
        if (transaction.isEmpty())
            return;
        try
        {
            transaction.rollbackPartsToTemporaryState();
        }
        catch (...)
        {
            /// Never the ordinary rollback of the transaction (it would mark a published part as rolled back).
            transaction.clear();
            throw;
        }
    };

    /// The part is published. Its local object is not used any more unless the local commit succeeded: its disk transaction
    /// keeps the objects and is never undone; the part is loaded from the shared tree (read your writes, design 5.3).
    auto finish_committed_without_local_part = [&]() -> CommitResult
    {
        unregister_part();
        part->is_temp = false;
        state.publish = PublishState::Committed;
        storage.parts_updater.noteLocalCommit(part->name, partition_id_of_part, state.partition_czxid);
        try
        {
            /// The part may also be merged or removed meanwhile: a round of the updater shows the current view.
            if (!storage.loadSharedPartFromKeeper(part->name))
                storage.parts_updater.updateFromKeeper();
        }
        catch (Exception & e)
        {
            storage.parts_updater.trigger();
            e.addMessage("The insert of part {} is committed, but the part was not loaded on this replica", part->name);
            throw;
        }
        return {CommitOutcome::Committed, {}, false};
    };

    /// The outcome of a send is unknown: decide it by the memo id (design 5.3, an unknown outcome).
    /// Returns true if it was committed; false if it surely was not; throws if it cannot be decided.
    auto resolve_unknown_outcome = [&]() -> bool
    {
        fiu_do_on(FailPoints::smt_sleep_after_hardware_in_insert, { sleepForSeconds(5); });
        fiu_do_on(FailPoints::smt_insert_retry_timeout,
        {
            throw zkutil::KeeperException::fromMessage(Coordination::Error::ZOPERATIONTIMEOUT, "Fault injected (smt_insert_retry_timeout)");
        });

        /// The main session: after a real timeout or a lost connection it is a new session, whose initSession() made the
        /// old request fail for good; after an injected error it is the same session, which handles requests in order.
        if (auto committed = state.memo.isCommitted(storage.getZooKeeperAfterFence()))
            return *committed;

        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "Unknown status of part {}: memo id {} is not in bucket {}, and the bucket is not the instance seen before the commit",
            part->name, state.memo.id, state.memo.bucket_path);
    };

    try
    {
        part->is_prewarmed = true;

        const auto & settings = context->getSettingsRef();
        ZooKeeperRetriesControl retries_ctl(
            "commitPart",
            log,
            ZooKeeperRetriesInfo{
                settings[Setting::insert_keeper_max_retries],
                settings[Setting::insert_keeper_retry_initial_backoff_ms],
                settings[Setting::insert_keeper_retry_max_backoff_ms],
                context->getProcessListElement()});

        const fs::path table_path = storage.zookeeper_path;
        const String partition_id = part->info.getPartitionId();
        const auto deduplication_paths = getDeduplicationPaths(storage.zookeeper_path, deduplication_hashes);
        const String temporary_part_dir = part->getDataPartStorage().getPartDirectory();
        const String temporary_part_name = part->name;
        const auto disk = storage.getSharedDisk();
        state.memo.id = toString(UUIDHelpers::generateV4());
        bool use_deduplication_cache = is_async_insert && settings[Setting::async_insert_use_deduplication_cache];
        size_t structure_guard_retries = 0;

        auto choose_memo_bucket = [&]
        {
            if (state.memo.chooseBucket(zookeeper, storage.getWriteBarrier()))
                return true;
            retries_ctl.setUserError(Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
                "The memo bucket of the current time is closed already (clock skew?)"));
            return false;
        };

        /// Takes a block number and puts the part under its final name: renamed in the disk transaction (once, never over an
        /// existing directory) and PreActive in the working set. Returns false if the caller has to return (conflicts found).
        auto prepare = [&]() -> bool
        {
            while (true)
            {
                if (use_deduplication_cache)
                {
                    /// The cache only spares a block number: its hits are checked in Keeper, then it is not used again.
                    use_deduplication_cache = false;
                    auto cached = storage.deduplication_hashes_cache.detectConflicts(deduplication_hashes, deduplication_cache_version);
                    if (!cached.empty())
                    {
                        deduplication_cache_version = 0;
                        state.conflicts = resolveConflicts(zookeeper, partition_id, std::move(cached), /*from_cache=*/ true);
                        if (!state.conflicts.empty())
                            return false;
                    }
                }

                auto lock = storage.allocateBlockNumber(
                    partition_id, zookeeper, deduplication_paths, storage.committingBlockLockData(CommittingBlock::Op::NewPart));

                if (!lock.getConflictPath().empty())
                {
                    const String conflict_id = fs::path(lock.getConflictPath()).filename();
                    std::vector<DeduplicationHash> conflicts;
                    for (const auto & hash : deduplication_hashes)
                        if (hash.getBlockId() == conflict_id)
                            conflicts.push_back(hash);
                    state.conflicts = resolveConflicts(zookeeper, partition_id, std::move(conflicts), /*from_cache=*/ false);
                    if (!state.conflicts.empty())
                        return false;
                    continue;
                }

                /// The instance of the lock and its owner. The lock is never removed by path alone.
                /// The path is copied while the lock is still local: if the copy fails, the local lock removes itself by path,
                /// which is safe only now (this session has just created it). Then the state takes the whole lock over.
                String lock_path = lock.getPath();
                state.lock_czxid = -1;
                state.lock_owner = zookeeper->getKeeper() ? zookeeper->getKeeper()->getClientID() : -1;
                state.lock_path = std::move(lock_path);
                /// From here the lock is released only by release_lock() (never by its destructor).
                state.lock.emplace(std::move(lock));
                {
                    Coordination::Stat lock_stat;
                    if (!zookeeper->exists(state.lock_path, &lock_stat) || lock_stat.ephemeralOwner != state.lock_owner)
                        throw zkutil::KeeperException::fromPath(Coordination::Error::ZSESSIONEXPIRED, state.lock_path);
                    state.lock_czxid = lock_stat.czxid;
                }

                /// The instance of the partition the part goes into (the commit checks it; local commit protection uses it).
                /// If the partition was removed after the lock was taken, a new block number recreates it.
                Coordination::Stat partition_stat;
                if (!zookeeper->exists(table_path / "parts" / partition_id, &partition_stat))
                {
                    LOG_INFO(log, "Partition {} was removed after its block number was taken, taking a new one", partition_id);
                    release_lock();
                    continue;
                }
                state.partition_czxid = partition_stat.czxid;

                part->info.min_block = state.lock->getNumber();
                part->info.max_block = state.lock->getNumber();
                part->setName(part->getNewName(part->info));

                /// Never over an existing directory: a directory of an older part with this name can still be in the shared
                /// tree (the block numbers of the partition started from 0 again, design 5.12). Then take a new number.
                disk->getMetadataStorage()->invalidateCache(fs::path(storage.getRelativeDataPath()) / part->name);
                try
                {
                    part->renameTo(part->name, /*remove_new_dir_if_exists=*/ false);
                }
                catch (const Exception & e)
                {
                    if (part->getDataPartStorage().getPartDirectory() != temporary_part_dir)
                        throw;
                    part->setName(temporary_part_name);
                    release_lock();
                    if (e.code() != ErrorCodes::DIRECTORY_ALREADY_EXISTS)
                        throw;
                    LOG_INFO(log, "Directory of part with block {} exists in the shared tree, taking a new block number", state.lock_path);
                    continue;
                }

                if (!storage.addPartUnderFinalName(part, transaction))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "New part {} is covered by an existing part", part->name);
                state.generation = toString(UUIDHelpers::generateV4());
                state.prepared = true;
                fiu_do_on(FailPoints::smt_add_part_sleep_after_add_before_commit, { sleepForSeconds(5); });
                return true;
            }
        };

        /// One attempt to publish. Returns when the part is committed, conflicts are found, a rewrite is needed, or the
        /// retry controller got an error.
        auto attempt = [&]
        {
            std::optional<std::pair<SharedMergeTreeAlterHistory, Coordination::Stat>> alter_history;
            while (true)
            {
                if (storage.is_readonly)
                {
                    if (storage.shutdown_prepared_called)
                        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                            "Table is in readonly mode due to shutdown: replica_path={}", storage.replica_path);
                    retries_ctl.setUserError(Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "Table is in readonly mode: replica_path={}", storage.replica_path));
                    return;
                }

                /// The bucket is chosen after the objects are uploaded and before the first send; kept by all attempts until
                /// it is proved closed.
                if (state.memo.bucket_path.empty() && !choose_memo_bucket())
                    return;

                if (!state.prepared)
                {
                    /// An earlier attempt stopped between taking the lock and finishing the preparation.
                    if (part->getDataPartStorage().getPartDirectory() != temporary_part_dir)
                    {
                        state.need_rewrite = true;
                        return;
                    }
                    release_lock();
                    if (!prepare())
                        return;
                }

                const fs::path partition_path = table_path / "parts" / partition_id;
                /// The ALTERs made after the structure of this part was taken are applied to it by the reads and merges, so the part
                /// may be published while their entries are kept (SharedMergeTreeAlterHistory).
                if (!alter_history)
                {
                    Coordination::Stat stat;
                    auto history = SharedMergeTreeAlterHistory::parse(zookeeper->get(table_path / "alter_history", &stat));
                    alter_history.emplace(history, stat);
                }
                if (alter_history->first.closed > part->getMetadataVersion())
                    storage.throwStructureTooOld(part->getMetadataVersion(), alter_history->first);

                Coordination::Requests ops;
                /// The partition is still the instance the part was prepared for; checked first, so that a removed partition
                /// fails here (and not at the creation of the record below).
                const size_t partition_check_idx = ops.size();
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(partition_path, -1, state.partition_czxid));
                const bool write_extra_data = storage.writesKeeperPartsExtraData();
                if (!write_extra_data)
                    state.generation.clear();
                else if (state.generation.empty())
                    state.generation = toString(UUIDHelpers::generateV4());
                StorageSharedMergeTree::PartRecord part_record;
                part_record.metadata_version = part->getMetadataVersion();
                if (write_extra_data)
                    part_record.generation = state.generation;
                ops.emplace_back(zkutil::makeCreateRequest(
                    partition_path / part->name, part_record.toString(write_extra_data), zkutil::CreateMode::Persistent));
                /// Notifications only, without versions (design 3.4).
                ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
                ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
                const size_t history_check_idx = ops.size();
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
                    table_path / "alter_history", alter_history->second.version, alter_history->second.czxid));
                const size_t deduplication_begin_idx = ops.size();
                for (const auto & path : deduplication_paths)
                    ops.emplace_back(zkutil::makeCreateRequest(path, part->name, zkutil::CreateMode::Persistent));
                /// The lock is removed as the instance this attempt took (design 5.3).
                const size_t lock_check_idx = ops.size();
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(state.lock_path, -1, state.lock_czxid, state.lock_owner));
                ops.emplace_back(zkutil::makeRemoveRequest(state.lock_path, -1));
                const size_t bucket_check_idx = ops.size();
                state.memo.addRequests(ops, part->name);
                const size_t barrier_idx = ops.size();
                const auto barrier = storage.getWriteBarrier();
                barrier.addTo(ops);

                fiu_do_on(FailPoints::smt_commit_exception_before_op,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Fault injected (smt_commit_exception_before_op)");
                });
                fiu_do_on(FailPoints::smt_commit_write_zk_fail_before_op, { zookeeper->forceFailureBeforeOperation(); });
                fiu_do_on(FailPoints::smt_commit_write_zk_fail_after_op, { zookeeper->forceFailureAfterOperation(); });

                /// The objects stay until this part is proved not committed (may_retry keeps the disk transaction for the
                /// next attempt; need_rollback_blobs = false makes the disk keep the objects on any failure), design 4.2.
                TransactionCommitOptionsVariant options = MetaInKeeperCommitOptions<ZooKeeperWithFaultInjection>{
                    .need_rollback_blobs = false,
                    .may_retry = true,
                    .zookeeper = zookeeper.get(),
                    .additional_requests = ops,
                };
                /// From here an exception does not prove that nothing was sent.
                state.publish = PublishState::MaybeSent;
                MetaInKeeperCommitOutcome outcome;
                try
                {
                    outcome = getKeeperOutcome(part->getDataPartStorage().tryCommitTransaction(options));
                }
                catch (...)
                {
                    /// Thrown while the files were staged, before anything was sent.
                    if (isTableDroppedException())
                        state.publish = PublishState::NotSent;
                    throw;
                }
                if (outcome.barrier_failed)
                {
                    state.publish = PublishState::NotSent;
                    barrier.throwDropped(outcome.code);
                }

                if (outcome.code == Coordination::Error::ZOK)
                {
                    fiu_do_on(FailPoints::smt_throw_keeper_exception_after_successful_insert,
                    {
                        throw zkutil::KeeperException::fromMessage(Coordination::Error::ZOPERATIONTIMEOUT,
                            "Fault injected (smt_throw_keeper_exception_after_successful_insert)");
                    });
                    state.publish = PublishState::Committed;
                    state.lock->assumeUnlocked();
                    state.lock.reset();
                    return;
                }

                if (Coordination::isHardwareError(outcome.code))
                {
                    LOG_INFO(log, "Outcome of the commit of part {} is unknown ({}), will check memo id {}", part->name, outcome.code, state.memo.id);
                    throw zkutil::KeeperException::fromMessage(outcome.code, fmt::format("Commit of part {} has unknown outcome", part->name));
                }

                if (outcome.code == Coordination::Error::ZBADARGUMENTS)
                {
                    /// The request was refused before it was sent (bigger than `max_request_size`, design 15.2, or another failure
                    /// of the disk before sending, logged by the disk): nothing was sent.
                    state.publish = PublishState::NotSent;
                    throw zkutil::KeeperException::fromMessage(outcome.code, fmt::format(
                        "The commit request of part {} was refused before sending (too big? raise `max_request_size` of Keeper, or enable "
                        "`shared_merge_tree_use_blobs_list_for_parts` to store a part in one node; other reasons are in the server log)",
                        part->name));
                }

                if (!Coordination::isUserError(outcome.code) || outcome.responses.empty())
                {
                    /// Neither a known failure of a request nor a lost answer: decided by the memo id in the next step.
                    retries_ctl.setUserError(Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
                        "Commit of part {} failed with {}", part->name, outcome.code));
                    return;
                }

                /// A user error: the multi was not applied.
                state.publish = PublishState::NotSent;
                const size_t failed_idx = zkutil::getFailedOpIndex(outcome.code, outcome.responses);
                if (failed_idx < outcome.first_additional_request_idx)
                {
                    /// A request of the disk failed; the disk does not say which (design 4.2). The directory of the part may
                    /// have appeared: another block number, with the part written again.
                    LOG_INFO(log, "A request of the disk transaction of part {} failed ({}), writing it again with another block number",
                        part->name, outcome.code);
                    state.need_rewrite = true;
                    return;
                }

                const size_t failed_additional_idx = failed_idx - outcome.first_additional_request_idx;
                throwIfBarrierRefused({&barrier, 1}, barrier_idx, failed_additional_idx, outcome.code);
                const String failed_path = ops.at(failed_additional_idx)->getPath();

                if (failed_additional_idx == bucket_check_idx)
                {
                    /// The bucket was closed: surely not committed (design 5.3). Keep the lock, the number and the objects;
                    /// send again with the open bucket.
                    LOG_INFO(log, "Memo bucket {} was closed, choosing a new one", state.memo.bucket_path);
                    state.memo.bucket_path.clear();
                    continue;
                }

                if (failed_additional_idx == lock_check_idx)
                {
                    state.lock->assumeUnlocked();
                    state.lock.reset();
                    /// The lock is gone (its session expired: the partition commands of SMT wait for the locks and never remove
                    /// them, unlike RMT, R:9479) or another instance is under this path: not ours any more. The multi was refused
                    /// as a whole, so the part is written again with another block number.
                    LOG_INFO(log, "The block number lock {} of part {} is lost ({}), writing it again with another block number",
                        failed_path, part->name, outcome.code);
                    state.need_rewrite = true;
                    return;
                }

                if (outcome.code == Coordination::Error::ZNODEEXISTS
                    && failed_additional_idx >= deduplication_begin_idx && failed_additional_idx < lock_check_idx)
                {
                    std::vector<DeduplicationHash> conflicts;
                    for (const auto & hash : deduplication_hashes)
                        if (hash.getBlockId() == fs::path(failed_path).filename().string())
                            conflicts.push_back(hash);
                    state.conflicts = resolveConflicts(zookeeper, partition_id, std::move(conflicts), /*from_cache=*/ false);
                    if (!state.conflicts.empty())
                        return;
                    /// A hash of an older instance of the partition was removed: the same prepared part can be sent again.
                    continue;
                }

                if (failed_additional_idx == partition_check_idx)
                {
                    /// The partition was removed and created again: another block number in the new instance.
                    state.need_rewrite = true;
                    return;
                }

                if (failed_additional_idx == history_check_idx && outcome.code == Coordination::Error::ZBADVERSION)
                {
                    /// The multi was refused as a whole. Read the node again: if it still allows this part, the same objects are
                    /// sent again; otherwise this uncommitted part is rolled back by the catch below.
                    alter_history.reset();
                    if (++structure_guard_retries > settings[Setting::insert_keeper_max_retries])
                    {
                        retries_ctl.stopRetries();
                        retries_ctl.setUserError(Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
                            "Cannot commit part {}: the history of the ALTERs kept changing", part->name));
                        return;
                    }
                    continue;
                }

                retries_ctl.setUserError(Exception(ErrorCodes::UNEXPECTED_ZOOKEEPER_ERROR,
                    "Unexpected Keeper error while adding part {}: {}, path {}", part->name, outcome.code, failed_path));
                return;
            }
        };

        retries_ctl.retryLoop([&]
        {
            if (state.publish == PublishState::Committed || state.need_rewrite)
                return;

            zookeeper->setKeeper(storage.getZooKeeper());

            if (state.publish == PublishState::MaybeSent)
            {
                if (resolve_unknown_outcome())
                {
                    LOG_INFO(log, "Part {} was committed (memo id {} found)", part->name, state.memo.id);
                    /// The commit multi removed the lock.
                    if (state.lock)
                        state.lock->assumeUnlocked();
                    state.lock.reset();
                    state.publish = PublishState::Committed;
                    state.prepared = false;
                    return;
                }
                LOG_INFO(log, "Part {} was not committed (memo id {} not found), retrying", part->name, state.memo.id);
                state.publish = PublishState::NotSent;
                /// Its lock may be gone with the old session: another block number, so the part is written again.
                state.need_rewrite = true;
                return;
            }

            attempt();
        });
    }
    catch (...)
    {
        auto error = std::current_exception();

        if (state.publish == PublishState::Committed)
        {
            /// Only reached from the local loading of a published part: never undone.
            std::rethrow_exception(error);
        }

        if (state.publish == PublishState::MaybeSent)
        {
            /// The last word on a send that may have happened.
            bool committed = false;
            try
            {
                committed = resolve_unknown_outcome();
            }
            catch (...)
            {
                /// Keep the objects (they may be referenced by the published part). The part may become visible later.
                if (state.lock)
                    state.lock->assumeUnlocked();
                state.lock.reset();
                storage.releaseBlockNumberLock(state.lock_path, state.lock_czxid, state.lock_owner);
                unregister_part();
                part->is_temp = false;
                storage.parts_updater.trigger();
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                    "Unknown status of part {} (memo id {}): {}. The data may be in the table",
                    part->name, state.memo.id, getExceptionMessage(error, false));
            }
            if (committed)
            {
                LOG_INFO(log, "Part {} was committed (memo id {} found after the error)", part->name, state.memo.id);
                if (state.lock)
                    state.lock->assumeUnlocked();
                state.lock.reset();
                return finish_committed_without_local_part();
            }
            state.publish = PublishState::NotSent;
        }

        /// Surely not committed: nothing refers to the objects.
        release_lock();
        unregister_part();
        part->getDataPartStorage().undoTransaction();
        std::rethrow_exception(error);
    }

    if (state.publish == PublishState::Committed)
    {
        release_lock();
        if (!state.prepared || transaction.isEmpty())
            return finish_committed_without_local_part();
        std::shared_lock activation_lock(storage.activation_mutex);
        if (storage.activation != activation)
        {
            /// The replica was activated again since the part was prepared: it may be merged or dropped already.
            activation_lock.unlock();
            return finish_committed_without_local_part();
        }

        /// The local commit of a published part. If it fails, the part is still published: it is loaded from the shared tree
        /// instead, and never rolled back as a local part.
        try
        {
            /// Before the part becomes active: an update that read an older state must not remove it.
            storage.parts_updater.noteLocalCommit(part->name, partition_id_of_part, state.partition_czxid);
            transaction.commit();
            storage.notePartIdentity(part, StorageSharedMergeTree::LocalPartIdentity{
                .partition_instance_czxid = state.partition_czxid,
                .generation = state.generation,
                .record_czxid = 0,
            });
            /// A new part may make a merge (as RMT schedules merge selection after an insert).
            storage.merge_selecting_task.trigger();
            return {CommitOutcome::Committed, {}, true};
        }
        catch (...)
        {
            auto local_error = std::current_exception();
            auto result = finish_committed_without_local_part();
            tryLogException(local_error, log, "Local commit of a published part failed, it was loaded from the shared tree");
            return result;
        }
    }

    /// Not published: duplicates, or another block number is needed. The objects are proved not committed.
    release_lock();
    unregister_part();
    part->getDataPartStorage().undoTransaction();

    if (state.need_rewrite)
        return {CommitOutcome::Rewrite, {}, false};
    if (state.conflicts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} is neither committed nor deduplicated", part->name);
    return {CommitOutcome::Duplicate, std::move(state.conflicts), false};
}


size_t SharedMergeTreeSink::clearOldMemoIds(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, Int64 remove_timeout_seconds, LoggerPtr log)
{
    const fs::path memo_ids_path = fs::path(barrier.table_path) / "memo_ids";
    Strings bucket_names;
    if (zookeeper->tryGetChildren(memo_ids_path, bucket_names) != Coordination::Error::ZOK || bucket_names.empty())
        return 0;

    struct Bucket
    {
        String path;
        String data;
        Coordination::Stat stat;
    };
    std::vector<Bucket> buckets;
    Strings paths;
    for (const auto & name : bucket_names)
        paths.push_back(memo_ids_path / name);
    auto bucket_responses = tryGetInBatches(zookeeper, paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (bucket_responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (bucket_responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(bucket_responses[i].error, paths[i]);
        buckets.push_back({paths[i], bucket_responses[i].data, bucket_responses[i].stat});
    }

    /// Keeper time only, as ReplicatedMergeTreeCleanupThread::clearOldBlocks: the newest ctime of a bucket is "now".
    Int64 now = 0;
    for (const auto & bucket : buckets)
        now = std::max(now, bucket.stat.ctime);
    /// The ctime of a bucket is the first publish into it; its end is at most a bucket length later. A negative timeout is
    /// taken as 0 ([inferred]: the official description does not say). The time a bucket is kept is computed without overflow:
    /// a timeout beyond what milliseconds can represent never expires.
    const UInt64 timeout_seconds = static_cast<UInt64>(std::max<Int64>(0, remove_timeout_seconds));
    const UInt64 session_timeout_ms = zookeeper->getSessionTimeoutMS();
    if (timeout_seconds > (std::numeric_limits<UInt64>::max() - session_timeout_ms) / 1000 - static_cast<UInt64>(MEMO_BUCKET_SECONDS))
        return 0;
    const UInt64 keep_ms = (static_cast<UInt64>(MEMO_BUCKET_SECONDS) + timeout_seconds) * 1000 + session_timeout_ms;
    const bool try_remove = zookeeper->isFeatureEnabled(KeeperFeatureFlag::TRY_REMOVE);

    size_t removed = 0;
    for (const auto & bucket : buckets)
    {
        /// The time elapsed since the first publish into the bucket (`now` is the newest ctime, so it is not negative).
        const UInt64 elapsed_ms = now > bucket.stat.ctime ? static_cast<UInt64>(now - bucket.stat.ctime) : 0;
        if (elapsed_ms < keep_ms)
            continue;

        /// 1. Close the bucket: the publishes that still check its open version fail and go to an open bucket. The czxid is
        /// checked too: a bucket removed and created again under the same name has version 0 again.
        Int32 closed_version = bucket.stat.version;
        if (bucket.data == MEMO_BUCKET_OPEN)
        {
            Coordination::Requests ops;
            ops.push_back(StorageSharedMergeTree::makeCheckStatRequest(bucket.path, bucket.stat.version, bucket.stat.czxid));
            ops.push_back(zkutil::makeSetRequest(bucket.path, MEMO_BUCKET_CLOSED, bucket.stat.version));
            Coordination::Responses close_responses;
            const auto close_code = tryFencedMulti(zookeeper, barrier, ops, close_responses);
            if (close_code != Coordination::Error::ZOK)
            {
                /// ZBADVERSION: the bucket changed (closed or re-created); ZNONODE: it was removed. Both are someone else's
                /// work: the next round reads it again. Any other user error is not normal competition.
                if (close_code != Coordination::Error::ZBADVERSION && close_code != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(close_code, bucket.path);
                continue;
            }
            closed_version = dynamic_cast<const Coordination::SetResponse &>(*close_responses[1]).stat.version;
        }
        else if (bucket.data != MEMO_BUCKET_CLOSED)
            continue;

        /// 2. Remove the children in batches, each checking that the bucket is still the instance closed above.
        /// tryGetChildren returns only ZOK or ZNONODE (it throws for anything else): a non-ZOK here is the bucket removed by
        /// another cleaner meanwhile.
        Strings children;
        if (zookeeper->tryGetChildren(bucket.path, children) != Coordination::Error::ZOK)
            continue;
        bool all_removed = true;
        for (size_t begin = 0; begin < children.size(); begin += zkutil::MULTI_BATCH_SIZE)
        {
            Coordination::Requests ops;
            ops.push_back(StorageSharedMergeTree::makeCheckStatRequest(bucket.path, closed_version, bucket.stat.czxid));
            for (size_t i = begin; i < std::min(children.size(), begin + zkutil::MULTI_BATCH_SIZE); ++i)
                ops.push_back(zkutil::makeRemoveRequest(fs::path(bucket.path) / children[i], -1, try_remove));
            Coordination::Responses responses;
            /// A hardware error (or an unexpected user error below) throws: the round ends and the next one starts again from
            /// the list of buckets.
            const auto code = zookeeper->tryMulti(ops, responses);
            if (code == Coordination::Error::ZOK)
                continue;
            /// ZBADVERSION: the bucket is not the closed instance any more; ZNONODE: the bucket or a child was already removed
            /// by another cleaner (without TryRemove a removed child fails the batch with ZNONODE). Both are left to the next
            /// round. Any other user error is not normal competition.
            if (code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(code, bucket.path);
            all_removed = false;
            if (!responses.empty() && zkutil::getFailedOpIndex(code, responses) == 0)
                break;   /// Not the closed instance any more.
        }
        if (!all_removed)
            continue;

        /// 3. Remove the empty bucket, still the closed instance (Keeper does not remove a node with children).
        Coordination::Requests ops;
        ops.push_back(StorageSharedMergeTree::makeCheckStatRequest(bucket.path, closed_version, bucket.stat.czxid));
        ops.push_back(zkutil::makeRemoveRequest(bucket.path, closed_version));
        Coordination::Responses responses;
        const auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
            ++removed;
        /// ZBADVERSION / ZNONODE: the bucket changed or was removed by another cleaner (left as not removed). Anything else —
        /// a child appearing in a closed bucket (ZNOTEMPTY), for example — is not normal competition.
        else if (code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(code, bucket.path);
    }
    if (removed)
        LOG_DEBUG(log, "Removed {} old memo buckets", removed);
    return removed;
}

}
