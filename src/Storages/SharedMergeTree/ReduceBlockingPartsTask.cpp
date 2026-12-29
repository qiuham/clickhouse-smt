#include <Storages/SharedMergeTree/ReduceBlockingPartsTask.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/OutdatedPartsQuorumThread.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Names.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>
#include <algorithm>
#include <limits>
#include <set>
#include <unordered_map>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_reduce_blocking_parts_task;
    extern const MergeTreeSettingsUInt64 reduce_blocking_parts_sleep_ms;
    extern const MergeTreeSettingsBool shared_merge_tree_enable_automatic_empty_partitions_cleanup;
    extern const MergeTreeSettingsSeconds shared_merge_tree_empty_partition_lifetime;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window_seconds;
}

ReduceBlockingPartsTask::ReduceBlockingPartsTask(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (ReduceBlockingPartsTask)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ run(); });
    task->deactivate();
}

void ReduceBlockingPartsTask::start()
{
    task->activateAndSchedule();
}

void ReduceBlockingPartsTask::stop()
{
    task->deactivate();
}

void ReduceBlockingPartsTask::trigger()
{
    task->schedule();
}

void ReduceBlockingPartsTask::run()
{
    auto component_guard = Coordination::setCurrentComponent("ReduceBlockingPartsTask");
    const auto settings = storage.getSettings();
    const UInt64 sleep_ms = (*settings)[MergeTreeSetting::reduce_blocking_parts_sleep_ms];
    if (!(*settings)[MergeTreeSetting::allow_reduce_blocking_parts_task] || storage.is_readonly
        || storage.reduce_blocking_parts_blocker.isCancelled())
    {
        task->scheduleAfter(sleep_ms);
        return;
    }
    bool progress = false;
    try
    {
        progress = reduce();
        if (!progress)
            cleanupEmptyPartitions();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to reduce blocking parts");
    }
    task->scheduleAfter(progress ? std::min<UInt64>(sleep_ms, 100) : sleep_ms);
}

bool ReduceBlockingPartsTask::reduce()
{
    auto zookeeper = storage.getZooKeeper();
    bool progress = false;
    for (const auto & [partition_id, partition] : storage.parts_updater.getVirtualParts())
        for (const auto & [name, record] : partition.records)
        {
            /// SYSTEM STOP REDUCE BLOCKING PARTS stops the background work between ranges (not FORGET's own reduction).
            if (storage.reduce_blocking_parts_blocker.isCancelled() || storage.shutdown_called)
                return progress;
            auto range = MergeTreePartInfo::tryParsePartName(name, storage.format_version);
            if (range && range->isFakeDropRangePart())
                progress = reduceRange(zookeeper, partition_id, name, *range) || progress;
        }
    return progress;
}

void ReduceBlockingPartsTask::cleanupEmptyPartitions()
{
    const auto settings = storage.getSettings();
    if (!(*settings)[MergeTreeSetting::shared_merge_tree_enable_automatic_empty_partitions_cleanup])
        return;
    const auto lifetime = std::chrono::seconds((*settings)[MergeTreeSetting::shared_merge_tree_empty_partition_lifetime].totalSeconds());
    const fs::path table_path = storage.zookeeper_path;
    auto zookeeper = storage.getZooKeeper();
    const auto now = std::chrono::steady_clock::now();
    for (const auto & [partition_id, partition] : storage.parts_updater.getVirtualParts())
    {
        if (!partition.records.empty())
            continue;
        if (storage.reduce_blocking_parts_blocker.isCancelled() || storage.shutdown_called)
            return;
        /// A patch partition is cleaned the same way (agy M8); mutations apply to original partitions only, so the check
        /// below is a no-op for a patch partition.
        if (!isPatchPartitionId(partition_id) && storage.mutations.hasUnfinishedEntriesForPartition(partition_id))
            continue;
        Coordination::Stat parts_stat;
        Strings records;
        if (zookeeper->tryGetChildren(table_path / "parts" / partition_id, records, &parts_stat) != Coordination::Error::ZOK || !records.empty())
            continue;
        Coordination::Stat block_numbers_stat;
        Strings locks;
        if (zookeeper->tryGetChildren(table_path / "block_numbers" / partition_id, locks, &block_numbers_stat) != Coordination::Error::ZOK
            || !locks.empty())
            continue;
        /// A partition whose last active part was detached as broken keeps its broken_parts records: it must not be cleaned (a
        /// new INSERT would reuse the block numbers and the directory name of the kept broken part, design phase 2 block 4).
        Coordination::Stat broken_parent_stat;
        Strings broken_records;
        const auto broken_code = zookeeper->tryGetChildren(table_path / "broken_parts" / partition_id, broken_records, &broken_parent_stat);
        const bool broken_parent_exists = broken_code == Coordination::Error::ZOK;
        if (broken_code != Coordination::Error::ZOK && broken_code != Coordination::Error::ZNONODE)
            continue;
        if (!broken_records.empty())
            continue;   /// Kept for the broken part; the partition is not reused.
        /// Since when it is empty: the first time this process saw it empty with this Keeper stat (a change of the partition
        /// restarts the time), on the monotonic clock of this server (design 5.7, S5).
        auto & seen = empty_partitions[partition_id];
        const bool same = seen.czxid == parts_stat.czxid && seen.version == parts_stat.version
            && seen.cversion == parts_stat.cversion && seen.pzxid == parts_stat.pzxid;
        if (!same)
        {
            seen = {parts_stat.czxid, parts_stat.version, parts_stat.cversion, parts_stat.pzxid, now};
            continue;
        }
        if (now - seen.first_seen < lifetime)
            continue;

        /// The patches of the partition go first, through outdated_parts (cleanupUnusedPatches, with the locked_by checks): its
        /// block numbers are not reset while one is left. The version and the cversion of the `parts` root are checked in the
        /// removal multi: a patch published meanwhile Sets the root, a new patch partition adds a child to it (design 5.9, agy M8).
        Coordination::Stat parts_root_stat;
        if (!isPatchPartitionId(partition_id))
        {
            if (auto patch = findNonEmptyPatchPartition(zookeeper, table_path, partition_id, parts_root_stat))
            {
                LOG_DEBUG(log, "The empty partition {} is not removed now: its patch partition {} is not empty", partition_id, *patch);
                continue;
            }
        }
        else
            zookeeper->get(table_path / "parts", &parts_root_stat);

        Coordination::Requests ops;
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
            table_path / "parts", parts_root_stat.version, /*czxid=*/ -1, /*ephemeral_owner=*/ -1, parts_root_stat.cversion));
        /// A concurrent detach of a broken part creates a child of `broken_parts/<p>`: it must conflict with this cleanup.
        if (broken_parent_exists)
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
                table_path / "broken_parts" / partition_id, /*version=*/ -1, broken_parent_stat.czxid, /*ephemeral_owner=*/ -1, broken_parent_stat.cversion));
        else
            zkutil::addCheckNotExistsRequest(ops, *zookeeper, table_path / "broken_parts" / partition_id);
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(table_path / "parts" / partition_id, parts_stat.version, parts_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(table_path / "parts" / partition_id, -1));   /// A new record: ZNOTEMPTY.
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(table_path / "block_numbers" / partition_id, -1, block_numbers_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(table_path / "block_numbers" / partition_id, -1));   /// A new lock: ZNOTEMPTY.
        ops.emplace_back(zkutil::makeSetRequest(table_path / "block_numbers", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
        Coordination::Responses responses;
        auto code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
        if (code == Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Removed the empty partition {}", partition_id);
            empty_partitions.erase(partition_id);
        }
        else
            LOG_DEBUG(log, "The empty partition {} is not removed now: {}", partition_id, code);
    }
    /// Forget the timers of partitions that are not empty or are gone (S3): the map must not grow without bound.
    std::set<String> known;
    for (const auto & [partition_id, _] : storage.parts_updater.getVirtualParts())
        known.insert(partition_id);
    std::erase_if(empty_partitions, [&](const auto & entry) { return !known.contains(entry.first); });
}

bool ReduceBlockingPartsTask::reducePartition(const String & partition_id)
{
    auto zookeeper = storage.getZooKeeper();
    const fs::path partition_path = fs::path(storage.zookeeper_path) / "parts" / partition_id;
    Strings children;
    if (zookeeper->tryGetChildren(partition_path, children) != Coordination::Error::ZOK)
        return false;
    bool progress = false;
    for (const auto & name : children)
    {
        Coordination::Stat stat;
        if (!zookeeper->exists(partition_path / name, &stat))
            continue;
        auto range = MergeTreePartInfo::tryParsePartName(name, storage.format_version);
        if (range && range->isFakeDropRangePart())
            progress = reduceRange(zookeeper, partition_id, name, *range) || progress;
    }
    return progress;
}

/// Two phases (agy M1, M5): first every covered patch intention, then the covered patch records. Any covered intention or
/// record seen this round blocks the drop range of the original partition; only a clean re-read that sees none of them lets
/// the range go. A record is removed only while its locked_by is empty (an active merge intention still reads it otherwise).
bool ReduceBlockingPartsTask::clearCoveredPatches(const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, const MergeTreePartInfo & range)
{
    const fs::path table_path = storage.zookeeper_path;
    Strings patch_partitions;
    for (const auto & child : zookeeper->getChildren(table_path / "parts"))
        if (isPatchPartitionId(child) && getOriginalPartitionIdOfPatch(child) == partition_id)
            patch_partitions.push_back(child);

    std::vector<std::pair<String, String>> covered_intentions;   // (patch_partition, name)
    std::vector<std::pair<String, String>> covered_patches;      // (patch_partition, name)
    for (const auto & patch_partition : patch_partitions)
    {
        Strings names;
        if (zookeeper->tryGetChildren(table_path / "parts" / patch_partition, names) != Coordination::Error::ZOK)
            return true;   /// Could not read the patch partition: the range stays.
        for (const auto & name : names)
        {
            const bool intention = MergeMutateIntention::isIntention(name);
            auto info = MergeTreePartInfo::tryParsePartName(
                intention ? name.substr(strlen(MergeMutateIntention::PREFIX)) : name, storage.format_version);
            if (!info || info->isFakeDropRangePart())
                continue;
            /// The patch updates base rows at block numbers below its data version; inside the range it is covered.
            if (info->getDataVersion() > range.max_block)
                continue;
            if (intention)
                covered_intentions.emplace_back(patch_partition, name);
            else
                covered_patches.emplace_back(patch_partition, name);
        }
    }

    if (!covered_intentions.empty())
    {
        /// An intention of a patch-patch merge covered by the range: remove it as the main reduceRange removes an intention,
        /// clearing the lock it put on its source patches in the same multi. Never written to OutdatedPartsBatch.
        for (const auto & [patch_partition, name] : covered_intentions)
        {
            const fs::path partition_path = table_path / "parts" / patch_partition;
            Coordination::Stat stat;
            if (!zookeeper->exists(partition_path / name, &stat))
                continue;   /// Gone already.
            String value;
            if (!zookeeper->tryGet(partition_path / name, value))
                continue;
            const auto parsed = MergeMutateIntention::parse(value);
            struct SourceUpdate
            {
                String path;
                String record;
                int32_t version;
                int64_t czxid;
            };
            std::vector<SourceUpdate> sources;
            bool read_failed = false;
            for (const auto & source : parsed.sources)
            {
                Coordination::Stat source_stat;
                if (!zookeeper->exists(partition_path / source.name, &source_stat))
                    continue;
                String source_value;
                if (!zookeeper->tryGet(partition_path / source.name, source_value))
                {
                    read_failed = true;
                    break;
                }
                auto record = StorageSharedMergeTree::PartRecord::parse(source_value);
                if (record.locked_by != parsed.id)
                    continue;   /// Not locked by this intention any more.
                record.locked_by.clear();
                sources.push_back({(partition_path / source.name).string(), record.toString(/*with_extra_data=*/true), source_stat.version, source_stat.czxid});
            }
            if (read_failed)
                continue;
            Coordination::Requests ops;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(partition_path / name, stat.version, stat.czxid));
            for (const auto & source : sources)
            {
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(source.path, source.version, source.czxid));
                ops.emplace_back(zkutil::makeSetRequest(source.path, source.record, source.version));
            }
            ops.emplace_back(zkutil::makeRemoveRequest(partition_path / name, stat.version));
            ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
            Coordination::Responses responses;
            tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
        }
        return true;   /// Covered intentions seen: the range stays, the next round re-reads.
    }

    if (!covered_patches.empty())
    {
        for (const auto & [patch_partition, name] : covered_patches)
        {
            const fs::path partition_path = table_path / "parts" / patch_partition;
            Coordination::Stat stat;
            if (!zookeeper->exists(partition_path / name, &stat))
                continue;
            String value;
            if (!zookeeper->tryGet(partition_path / name, value))
                continue;
            /// Still locked by an active merge intention: it is being read, the range stays (agy M1).
            if (!StorageSharedMergeTree::PartRecord::parse(value).locked_by.empty())
                continue;
            Coordination::Requests ops;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(partition_path / name, stat.version, stat.czxid));
            ops.emplace_back(zkutil::makeRemoveRequest(partition_path / name, stat.version));
            OutdatedPartsBatch batch{.partition_id = patch_partition, .parts = {}, .min_metadata_version = {}};
            batch.parts.push_back({.name = name, .record_czxid = stat.czxid});
            batch.addCreateRequests(table_path, OutdatedPartsBatch::useCompactFormat(storage), ops);
            ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
            Coordination::Responses responses;
            tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
        }
        return true;   /// Covered patches seen: the range stays; a clean re-read with none left lets it go.
    }

    return false;   /// No covered intention and no covered patch: the range may go.
}

std::optional<String> ReduceBlockingPartsTask::findNonEmptyPatchPartition(
    const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, const String & partition_id, Coordination::Stat & parts_root_stat)
{
    const fs::path root = table_path;
    const Strings parts_children = zookeeper->getChildren(root / "parts", &parts_root_stat);
    const Strings block_numbers_children = zookeeper->getChildren(root / "block_numbers");
    for (const auto & [dir, children] : {std::pair{"parts", &parts_children}, std::pair{"block_numbers", &block_numbers_children}})
    {
        for (const auto & child : *children)
        {
            if (!isPatchPartitionId(child) || getOriginalPartitionIdOfPatch(child) != partition_id)
                continue;
            const String path = root / dir / child;
            Strings records;
            if (zookeeper->tryGetChildren(path, records) == Coordination::Error::ZOK && !records.empty())
                return path;
        }
    }
    return std::nullopt;
}

std::vector<KeeperDropRange> ReduceBlockingPartsTask::readDropRanges(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const StorageSharedMergeTree & storage, const String & partition_id)
{
    const fs::path partition_path = fs::path(storage.zookeeper_path) / "parts" / partition_id;
    Strings children;
    const auto code = zookeeper->tryGetChildren(partition_path, children);
    if (code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, partition_path);

    std::vector<MergeTreePartInfo> infos;
    Strings paths;
    for (const auto & child : children)
    {
        auto info = MergeTreePartInfo::tryParsePartName(child, storage.format_version);
        if (info && info->isFakeDropRangePart())
        {
            infos.push_back(*info);
            paths.push_back(partition_path / child);
        }
    }

    std::vector<KeeperDropRange> result;
    const auto nodes = tryGetInBatches(zookeeper, paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (nodes[i].error == Coordination::Error::ZNONODE)
            continue;   /// Reduced meanwhile: its hashes were removed before it.
        if (nodes[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(nodes[i].error, paths[i]);
        result.push_back({.info = infos[i], .czxid = nodes[i].stat.czxid});
    }
    return result;
}

bool ReduceBlockingPartsTask::isDeduplicationHashOf(const String & partition_id, const String & hash_name)
{
    if (!hash_name.starts_with(partition_id + "_"))
        return false;
    const size_t separator = hash_name.find('_', partition_id.size() + 1);
    return separator != String::npos && hash_name.find('_', separator + 1) == String::npos;
}

std::optional<MergeTreePartInfo> ReduceBlockingPartsTask::parseDeduplicationHash(
    const StorageSharedMergeTree & storage, const String & partition_id, const String & value)
{
    auto info = MergeTreePartInfo::tryParsePartName(value, storage.format_version);
    if (info && !info->isFakeDropRangePart() && info->getPartitionId() == partition_id)
        return info;
    return std::nullopt;
}

bool ReduceBlockingPartsTask::clearDeduplicationHashes(
    const zkutil::ZooKeeperPtr & zookeeper, const StorageSharedMergeTree & storage, const std::vector<KeeperDropRange> & ranges)
{
    if (ranges.empty())
        return true;
    const auto hashes_log = getLogger(storage.getStorageID().getFullTableName() + " (ReduceBlockingPartsTask)");
    const fs::path hashes_path = fs::path(storage.zookeeper_path) / "deduplication_hashes";
    Strings hashes;
    if (const auto code = zookeeper->tryGetChildren(hashes_path, hashes); code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, hashes_path);
    std::ranges::sort(hashes);

    bool complete = true;

    for (const auto & range : ranges)
    {
        const String & partition_id = range.info.getPartitionId();

        /// The hashes of `paths` that are ended by the range.
        auto find_removals = [&](const Strings & paths)
        {
            std::vector<HashRemoval> removals;
            const auto nodes = tryGetInBatches(zookeeper, paths);
            for (size_t i = 0; i < paths.size(); ++i)
            {
                const auto & node = nodes[i];
                if (node.error == Coordination::Error::ZNONODE)
                    continue;   /// Removed already.
                if (node.error != Coordination::Error::ZOK)
                {
                    LOG_WARNING(hashes_log, "Cannot read deduplication hash {}: {}", paths[i], node.error);
                    complete = false;
                    continue;
                }
                if (node.stat.czxid >= range.czxid)
                    continue;   /// Of a newer instance of the partition, whatever it says.
                const auto part = parseDeduplicationHash(storage, partition_id, node.data);
                if (!part)
                {
                    LOG_ERROR(hashes_log, "Deduplication hash {} holds '{}', which is not a part of partition {}: the drop range {} stays",
                        paths[i], node.data, partition_id, range.info.getPartNameV1());
                    complete = false;
                    continue;
                }
                if (range.endsHash(*part, node.stat.czxid))
                    removals.push_back({.path = paths[i], .version = node.stat.version, .czxid = node.stat.czxid});
            }
            return removals;
        };

        const String prefix = partition_id + "_";
        Strings paths;
        for (auto it = std::ranges::lower_bound(hashes, prefix); it != hashes.end() && it->starts_with(prefix); ++it)
            if (isDeduplicationHashOf(partition_id, *it))
                paths.push_back(hashes_path / *it);

        const auto all_removals = find_removals(paths);
        removeDeduplicationHashes(zookeeper, all_removals, [&](const Strings & paths_) { return find_removals(paths_); });
    }
    return complete;
}

void ReduceBlockingPartsTask::removeDeduplicationHashes(
    const zkutil::ZooKeeperPtr & zookeeper, const std::vector<HashRemoval> & removals,
    const std::function<std::vector<HashRemoval>(const std::vector<String> & paths)> & read_again)
{
    for (size_t begin = 0; begin < removals.size(); begin += HASHES_BATCH)
    {
        std::vector<HashRemoval> batch(
            removals.begin() + begin, removals.begin() + std::min(removals.size(), begin + HASHES_BATCH));
        for (size_t round = 0; !batch.empty(); ++round)
        {
            Coordination::Requests ops;
            Strings batch_paths;
            for (const auto & removal : batch)
            {
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(removal.path, removal.version, removal.czxid));
                ops.emplace_back(zkutil::makeRemoveRequest(removal.path, removal.version));
                batch_paths.push_back(removal.path);
            }
            Coordination::Responses responses;
            const auto code = zookeeper->tryMulti(ops, responses);
            if (code == Coordination::Error::ZOK)
                break;
            if (!Coordination::isUserError(code) || round >= 100)
                throw zkutil::KeeperException::fromPath(code, batch.front().path);
            /// One of them changed and the batch was rolled back: read it again (never "already handled" by guess).
            batch = read_again(batch_paths);
        }
    }
}

size_t ReduceBlockingPartsTask::clearOldDeduplicationHashes(
    const zkutil::ZooKeeperPtr & zookeeper, const StorageSharedMergeTree & storage, DeduplicationHashesCache & cache)
{
    const auto settings = storage.getSettings();
    const LoggerPtr log = getLogger(storage.getStorageID().getFullTableName() + " (ReduceBlockingPartsTask)");
    const fs::path hashes_path = fs::path(storage.zookeeper_path) / "deduplication_hashes";
    Strings names;
    const auto list_code = zookeeper->tryGetChildren(hashes_path, names);
    if (list_code == Coordination::Error::ZNONODE)
        return 0;   /// No hashes yet: nothing to remove.
    if (list_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(list_code, hashes_path);
    const NameSet listed(names.begin(), names.end());
    std::erase_if(cache, [&](const auto & entry) { return !listed.contains(entry.first); });

    /// Reads the nodes into the cache; what is gone leaves it.
    auto refresh = [&](const Strings & paths)
    {
        const auto stats = existsInBatches(zookeeper, paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            const String name = fs::path(paths[i]).filename();
            if (stats[i].error == Coordination::Error::ZOK)
                cache[name] = {stats[i].stat.ctime, stats[i].stat.czxid, stats[i].stat.version};
            else if (stats[i].error == Coordination::Error::ZNONODE)
                cache.erase(name);
            else
                throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
        }
    };
    Strings unknown;
    for (const auto & name : names)
        if (!cache.contains(name))
            unknown.push_back(hashes_path / name);
    refresh(unknown);
    if (cache.empty())
        return 0;

    /// The newest first. The newest ctime is "now".
    std::vector<std::pair<String, HashInstance>> hashes(cache.begin(), cache.end());
    std::ranges::sort(hashes, std::greater<>(), [](const auto & hash) { return std::pair(hash.second.ctime, hash.second.czxid); });
    /// Saturating multiply: the window is a plain number, so 1000 * it may overflow.
    const UInt64 window_seconds = (*settings)[MergeTreeSetting::replicated_deduplication_window_seconds];
    const UInt64 window_milliseconds = window_seconds > static_cast<UInt64>(std::numeric_limits<Int64>::max()) / 1000
        ? static_cast<UInt64>(std::numeric_limits<Int64>::max())
        : window_seconds * 1000;
    /// The ctime of a node can be negative for the earliest nodes; the guarded difference cannot overflow.
    const Int64 newest_ctime = hashes.front().second.ctime;
    const Int64 threshold = newest_ctime > static_cast<Int64>(window_milliseconds)
        ? newest_ctime - static_cast<Int64>(window_milliseconds)
        : 0;
    const size_t window = (*settings)[MergeTreeSetting::replicated_deduplication_window];

    std::vector<HashRemoval> removals;
    for (size_t i = 0; i < hashes.size(); ++i)
        if (i >= window || hashes[i].second.ctime < threshold)
            removals.push_back({hashes_path / hashes[i].first, hashes[i].second.version, hashes[i].second.czxid});

    std::map<String, int64_t> judged;   /// Path -> the instance that is expired.
    for (const auto & removal : removals)
        judged.emplace(removal.path, removal.czxid);
    removeDeduplicationHashes(zookeeper, removals, [&](const Strings & paths)
    {
        refresh(paths);
        std::vector<HashRemoval> same;
        for (const auto & path : paths)
        {
            if (auto it = cache.find(fs::path(path).filename()); it != cache.end())
            {
                if (it->second.czxid == judged.at(path))
                    same.push_back({path, it->second.version, it->second.czxid});
                else
                    /// The node was removed and re-created under the same name while this round judged the old instance: the
                    /// new one is newer and is left for the next round.
                    LOG_DEBUG(log, "Deduplication hash {} (table {}) was re-created while judged as an old instance (czxid {} -> {}): kept for the next round",
                        path, storage.zookeeper_path, judged.at(path), it->second.czxid);
            }
        }
        return same;
    });
    return removals.size();
}

bool ReduceBlockingPartsTask::reduceRange(
    const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, const String & range_name,
    const MergeTreePartInfo & range)
{
    const fs::path table_path = storage.zookeeper_path;
    const fs::path partition_path = table_path / "parts" / partition_id;
    const String range_path = partition_path / range_name;
    const auto format_version = storage.format_version;
    const size_t max_request_size = zookeeper->getArgs().max_request_size;
    const size_t max_batch_bytes = max_request_size ? std::max<size_t>(1024, max_request_size / 2) : 512 * 1024;
    bool progress = false;

    for (size_t iteration = 0; iteration < MAX_ITERATIONS; ++iteration)
    {
        if (storage.shutdown_called)
            return progress;

        /// The current records, read directly from Keeper: the range itself, what it covers (part records, intentions, and
        /// smaller ranges, which go with it).
        Strings children;
        auto code = zookeeper->tryGetChildren(partition_path, children);
        if (code == Coordination::Error::ZNONODE)
            return progress;   /// The partition is gone, the range with it.
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, partition_path);

        Strings covered_parts;
        Strings covered_intentions;
        Strings covered_ranges;
        bool range_there = false;
        for (const auto & child : children)
        {
            if (child == range_name)
            {
                range_there = true;
                continue;
            }
            const bool intention = MergeMutateIntention::isIntention(child);
            auto info = MergeTreePartInfo::tryParsePartName(intention ? child.substr(strlen(MergeMutateIntention::PREFIX)) : child, format_version);
            if (!info || !range.contains(*info))
                continue;
            if (intention)
                covered_intentions.push_back(child);
            else if (info->isFakeDropRangePart())
                covered_ranges.push_back(child);
            else
                covered_parts.push_back(child);
        }
        if (!range_there)
            return progress;   /// Reduced by another replica meanwhile.

        Strings all_paths{range_path};
        for (const auto * names : {&covered_parts, &covered_intentions, &covered_ranges})
            for (const auto & name : *names)
                all_paths.push_back(partition_path / name);
        /// Not of one moment: every removal below checks the instance it was read as.
        const auto stats = existsInBatches(zookeeper, all_paths);
        if (stats[0].error != Coordination::Error::ZOK)
            continue;
        const Coordination::Stat range_stat = stats[0].stat;
        std::unordered_map<String, Coordination::Stat> stat_by_path;
        for (size_t i = 1; i < all_paths.size(); ++i)
            if (stats[i].error == Coordination::Error::ZOK)
                stat_by_path.emplace(all_paths[i], stats[i].stat);
        auto stat_of = [&](const String & name) -> std::optional<Coordination::Stat>
        {
            auto it = stat_by_path.find((partition_path / name).string());
            return it != stat_by_path.end() ? std::optional(it->second) : std::nullopt;
        };
        /// A request of the multi is a CheckStat and a Remove of one path.
        auto remove_request_bytes = [](const String & path) { return 2 * path.size() + 128; };

        /// 1. The covered intentions: each removed as the instance it is (czxid, version) while the range is the same instance.
        ///    Not the release of this replica's own intentions (no retry queue, no trigger): a late worker of it fails on the
        ///    version of the intention at its commit, and its release finds another (or no) instance and touches nothing. Its
        ///    sources are covered by the range and are removed below with their lock.
        if (!covered_intentions.empty())
        {
            Coordination::Requests ops;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(range_path, range_stat.version, range_stat.czxid));
            /// In batches as the parts below: the next round of the loop reads what is left.
            size_t bytes = 0;
            size_t removed = 0;
            for (const auto & name : covered_intentions)
                if (auto stat = stat_of(name))
                {
                    const String path = partition_path / name;
                    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(path, stat->version, stat->czxid));
                    ops.emplace_back(zkutil::makeRemoveRequest(path, stat->version));
                    bytes += remove_request_bytes(path);
                    if (++removed >= MAX_PARTS_PER_BATCH || bytes >= max_batch_bytes)
                        break;
                }
            if (removed == 0)
                continue;
            ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
            ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
            Coordination::Responses responses;
            code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses);
            if (code == Coordination::Error::ZOK)
                progress = true;
            else if (!Coordination::isUserError(code) && !Coordination::isHardwareError(code))
                throw zkutil::KeeperException::fromPath(code, partition_path);
            continue;   /// A conflict (taken over meanwhile, removed): read again.
        }

        /// 2. The covered part records, in batches; they leave the set as one batch of `outdated_parts` each (design 6.1).
        if (!covered_parts.empty())
        {
            Coordination::Requests ops;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(range_path, range_stat.version, range_stat.czxid));
            OutdatedPartsBatch batch{.partition_id = partition_id, .parts = {}, .min_metadata_version = {}};
            size_t bytes = 0;
            for (const auto & name : covered_parts)
            {
                auto stat = stat_of(name);
                if (!stat)
                    continue;
                const String path = partition_path / name;
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(path, stat->version, stat->czxid));
                ops.emplace_back(zkutil::makeRemoveRequest(path, stat->version));
                batch.parts.push_back({.name = name, .record_czxid = stat->czxid});
                /// The part goes into the batch of `outdated_parts` as well.
                bytes += remove_request_bytes(path) + name.size() + 32;
                if (bytes >= max_batch_bytes || batch.parts.size() >= MAX_PARTS_PER_BATCH)
                    break;
            }
            if (!batch.parts.empty())
            {
                batch.addCreateRequests(table_path, OutdatedPartsBatch::useCompactFormat(storage), ops);
                ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
                ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
                Coordination::Responses responses;
                code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses);
                if (code == Coordination::Error::ZOK)
                    progress = true;
                else if (!Coordination::isUserError(code) && !Coordination::isHardwareError(code))
                    throw zkutil::KeeperException::fromPath(code, partition_path);
            }
            continue;
        }

        /// 3. Nothing covered is left (as read at the top of this round). The range goes only when no committed block number
        ///    lock inside it is left: read `block_numbers/<p>` first and `parts/<p>` again after it (design 5.6 item 3). A
        ///    commit into the range is atomic (its record appears and its lock goes in one multi), so with no in-range lock
        ///    left every earlier writer has committed and its record is already visible to the parts read that follows; the
        ///    reverse order would let a late commit slip between the two reads and resurrect under the removed range.
        const fs::path block_numbers_path = table_path / "block_numbers" / partition_id;
        Coordination::Stat block_numbers_stat;
        Strings locks;
        code = zookeeper->tryGetChildren(block_numbers_path, locks, &block_numbers_stat);
        if (code != Coordination::Error::ZOK)
            return progress;   /// No instance to check the range against: a later round (or the partition is being forgotten).
        for (const auto & lock_name : locks)
            if (lock_name.starts_with("block-")
                && parse<UInt64>(lock_name.c_str() + 6, lock_name.size() - 6) <= static_cast<UInt64>(range.max_block))
                return progress;

        Strings children_after;
        code = zookeeper->tryGetChildren(partition_path, children_after);
        if (code == Coordination::Error::ZNONODE)
            return progress;
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, partition_path);
        bool has_covered = false;
        for (const auto & child : children_after)
        {
            if (child == range_name)
                continue;
            const bool intention = MergeMutateIntention::isIntention(child);
            auto info = MergeTreePartInfo::tryParsePartName(intention ? child.substr(strlen(MergeMutateIntention::PREFIX)) : child, format_version);
            /// A record or an intention covered by the range appeared since the first read: reduce it first. A smaller drop
            /// range is removed with this one below.
            if (info && range.contains(*info) && (intention || !info->isFakeDropRangePart()))
            {
                has_covered = true;
                break;
            }
        }
        /// The range stays this round: the next round of the loop reads the late record again and reduces it first.
        if (has_covered)
            continue;

        /// The patch parts of the partition covered by the range go before the range itself (design 5.9): otherwise they
        /// would come back once the range is gone. While any covered patch (or intention) remains, the range stays.
        if (clearCoveredPatches(zookeeper, partition_id, range))
            continue;

        /// The deduplication hashes of the covered parts, if any are left (normally cleared by the command already). The range is
        /// what ends them: it stays while one of them is left.
        if (!clearDeduplicationHashes(zookeeper, storage, {{.info = range, .czxid = range_stat.czxid}}))
            return progress;

        Coordination::Requests ops;
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(block_numbers_path, -1, block_numbers_stat.czxid));
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(range_path, range_stat.version, range_stat.czxid));
        /// The smaller ranges first if they do not fit into one request with this one: it covers everything they do.
        size_t bytes = 0;
        size_t removed_ranges = 0;
        for (const auto & name : covered_ranges)
        {
            const auto stat = stat_of(name);
            if (!stat)
                continue;
            if (removed_ranges >= MAX_PARTS_PER_BATCH || bytes >= max_batch_bytes)
                break;
            const String path = partition_path / name;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(path, stat->version, stat->czxid));
            ops.emplace_back(zkutil::makeRemoveRequest(path, stat->version));
            bytes += remove_request_bytes(path);
            ++removed_ranges;
        }
        const bool all_ranges = removed_ranges == static_cast<size_t>(std::ranges::count_if(covered_ranges, [&](const String & name) { return stat_of(name).has_value(); }));
        if (all_ranges)
            ops.emplace_back(zkutil::makeRemoveRequest(range_path, range_stat.version));
        ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
        Coordination::Responses responses;
        code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses);
        if (code == Coordination::Error::ZOK && !all_ranges)
        {
            progress = true;
            continue;
        }
        if (code == Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Removed the drop range {} of partition {}", range_name, partition_id);
            return true;
        }
        if (!Coordination::isUserError(code) && !Coordination::isHardwareError(code))
            throw zkutil::KeeperException::fromPath(code, partition_path);
        /// A conflict or an unknown outcome: read again.
    }
    return progress;
}

}
