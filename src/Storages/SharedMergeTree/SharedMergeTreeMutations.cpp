#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/SharedMergeTree/KeeperMultiRead.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Databases/DatabaseReplicated.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <Common/AsyncLoader.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ErrorCodes.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>
#include <base/sleep.h>

#include <algorithm>
#include <iterator>
#include <limits>
#include <ranges>
#include <tuple>
#include <unordered_map>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 finished_mutations_to_keep;
    extern const MergeTreeSettingsUInt64 replicated_max_mutations_in_one_entry;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
}

namespace ErrorCodes
{
    extern const int UNFINISHED;
    extern const int ABORTED;
}

namespace FailPoints
{
    extern const char storage_shared_merge_tree_mutate_pause_before_wait[];
}

namespace
{
constexpr UInt64 WAIT_POLL_MS = 200;

String mutationsPath(const StorageSharedMergeTree & storage)
{
    return fs::path(storage.zookeeper_path) / "mutations";
}

/// The number of a lock node `block-NNNNNNNNNN`.
std::optional<Int64> lockNumber(const String & name)
{
    if (!name.starts_with("block-"))
        return {};
    return parse<Int64>(name.c_str() + 6, name.size() - 6);
}
}

/// An ALTER can have both kinds of commands. The structure commands (DROP, RENAME, a new type) belong to the structure version:
/// every part below it needs them. CLEAR changes the data and not the structure: like an UPDATE it belongs to the parts below
/// the block number of its partition, and with IN PARTITION only to that one.
static MutationCommands getStructureCommands(const SharedMergeTreeMutationEntry & entry)
{
    MutationCommands result;
    std::ranges::copy_if(entry.commands, std::back_inserter(result), [](const auto & command) { return !command.clear; });
    return result;
}

static MutationCommands getClearCommands(const SharedMergeTreeMutationEntry & entry, const String & partition_id)
{
    MutationCommands result;
    for (const auto & command : entry.commands)
    {
        if (!command.clear)
            continue;
        const auto ast = command.ast();
        const auto * partition = ast && ast->partition ? ast->partition->as<ASTPartition>() : nullptr;
        /// The ALTER replaced a partition value by its ID (rewritePartitionScopesToIds).
        if (partition && partition->id && partition->id->as<ASTLiteral &>().value.safeGet<String>() != partition_id)
            continue;
        result.push_back(command);
    }
    return result;
}

/// The mutations for the reads, as ReplicatedMergeTreeQueue::MutationsSnapshot.
class SharedMergeTreeMutations::Snapshot final : public MergeTreeData::MutationsSnapshotBase
{
public:
    using ByVersion = std::map<String, std::map<Int64, SharedMergeTreeMutationEntryPtr>>;
    using AlterByVersion = std::map<Int32, SharedMergeTreeMutationEntryPtr>;

    Snapshot() = default;
    using PartitionInstances = std::map<String, int64_t>;

    Snapshot(Params params_, MutationCounters counters_, ByVersion by_partition_, AlterByVersion alters_,
        PartitionInstances partition_instances_, MergeTreeData::DataPartsVector patches_)
        : MutationsSnapshotBase(std::move(params_), std::move(counters_), std::move(patches_))
        , by_partition(std::move(by_partition_))
        , alter_mutations_by_version(std::move(alters_))
        , partition_instances(std::move(partition_instances_)) {}

    MutationCommands getOnFlyMutationCommandsForPart(const MergeTreeData::DataPartPtr & part) const override
    {
        const String & partition_id = part->info.getOriginalPartitionId();
        const Int64 part_data_version = part->info.getDataVersion();
        const Int64 part_metadata_version = part->getMetadataVersion();
        bool seen_all_data_mutations = (!hasDataMutations() && !hasAlterMutations()) || part->info.isPatch();
        bool seen_all_metadata_mutations = part_metadata_version >= params.metadata_version;
        const auto in_partition = by_partition.find(partition_id);
        if (seen_all_data_mutations && seen_all_metadata_mutations && in_partition == by_partition.end())
            return {};

        struct EntryToApply
        {
            SharedMergeTreeMutationEntryPtr entry;
            Int64 mutation_version = 0;
            bool clear = false;   /// The CLEAR commands of an ALTER, not its structure commands.
        };
        std::vector<EntryToApply> entries;
        for (const auto & [alter_version, entry] : alter_mutations_by_version)
        {
            if (alter_version > params.metadata_version)
                continue;
            /// The block numbers of a partition created again start from 0: the number taken in the old instance says nothing
            /// about the updates and patches of the new one, which are all later than the ALTER.
            Int64 mutation_version = 0;
            auto block_number = entry->block_numbers.find(partition_id);
            auto instance = entry->partition_instances.find(partition_id);
            auto current = partition_instances.find(partition_id);
            if (block_number != entry->block_numbers.end() && instance != entry->partition_instances.end()
                && current != partition_instances.end() && instance->second == current->second)
                mutation_version = block_number->second;
            entries.push_back({entry, mutation_version});
        }
        if (in_partition != by_partition.end())
            for (const auto & [mutation_version, entry] : in_partition->second)
                entries.push_back({entry, mutation_version, /*clear=*/ entry->isAlterMutation()});

        /// Data mutations and ALTERs still execute in their global mutation order. Their znode names order them; an alter
        /// version and a partition block number are different domains and must never be compared with each other.
        std::ranges::sort(entries, [](const auto & left, const auto & right)
        {
            return left.entry->znode_name > right.entry->znode_name;
        });
        MutationCommands result;
        for (const auto & [entry, mutation_version, clear] : entries)
        {
            /// As the mutation itself: only the parts below its block number (also the patches made before it).
            if (clear)
            {
                if (mutation_version > part_data_version)
                    addSupportedCommands(getClearCommands(*entry, partition_id), mutation_version, result);
                continue;
            }
            if (seen_all_data_mutations && seen_all_metadata_mutations)
                continue;
            const auto alter_version = entry->alter_version;
            if (alter_version != -1)
            {
                if (seen_all_metadata_mutations || alter_version > params.metadata_version)
                    continue;
                if (alter_version > part_metadata_version)
                    addSupportedCommands(getStructureCommands(*entry), mutation_version, result);
                else
                    seen_all_metadata_mutations = true;
            }
            else if (!seen_all_data_mutations)
            {
                if (mutation_version > part_data_version)
                    addSupportedCommands(entry->commands, mutation_version, result);
                else
                    seen_all_data_mutations = true;
            }
        }
        std::reverse(result.begin(), result.end());
        return result;
    }

    std::shared_ptr<MergeTreeData::IMutationsSnapshot> cloneEmpty() const override { return std::make_shared<Snapshot>(); }

    NameSet getColumnsChangedOnFly() const override
    {
        NameSet res = getColumnsUpdatedInPatches();
        if (!hasDataMutations() && !hasAlterMutations())
            return res;
        for (const auto & [_, mutations] : by_partition)
            for (const auto & [version, entry] : mutations)
                addColumnsChangedOnFly(entry->commands, res);
        for (const auto & [version, entry] : alter_mutations_by_version)
            addColumnsChangedOnFly(entry->commands, res);
        return res;
    }

    ByVersion by_partition;
    AlterByVersion alter_mutations_by_version;
    PartitionInstances partition_instances;   /// Only with ALTERs.

    /// G05: the exact state of the snapshot, frozen when a query has the cold-read settings. The entries are the
    /// immutable Keeper values (shared pointers), kept even if the mutation is later killed or truncated.
    bool has_frozen_state = false;
    ByVersion frozen_by_partition;
    AlterByVersion frozen_alter_mutations;
    PartitionInstances frozen_partition_instances;
    MergeTreeData::DataPartsVector snapshot_patches;
};

namespace
{

struct BuiltSnapshotData
{
    MutationCounters counters;
    std::map<String, std::map<Int64, SharedMergeTreeMutationEntryPtr>> by_partition;
    std::map<Int32, SharedMergeTreeMutationEntryPtr> alter_mutations;
};

const SharedMergeTreeMutationEntryPtr & snapshotEntry(const SharedMergeTreeMutationEntryPtr & entry)
{
    return entry;
}

const SharedMergeTreeMutationEntryPtr & snapshotEntry(const SharedMergeTreeMutations::StatusPtr & status)
{
    return status->entry;
}

/// Builds the entries and counters of a mutation snapshot. `by_partition` / `alter_mutations` are the
/// candidate entries (the current ones for getSnapshot(), the frozen ones for getSnapshotForParts()); the
/// params provide the upper mutation-version bound and the min part versions.
template <typename ByPartitionMap, typename AlterMap>
BuiltSnapshotData buildSnapshotDataImpl(
    const MergeTreeData::IMutationsSnapshot::Params & params,
    const ByPartitionMap & by_partition,
    const AlterMap & alter_mutations,
    Int64 min_part_metadata_version)
{
    BuiltSnapshotData result;

    for (const auto & [alter_version, entry_or_status] : alter_mutations | std::views::reverse)
    {
        if (alter_version > params.metadata_version)
            continue;
        if (alter_version <= min_part_metadata_version)
            break;
        const auto & entry = snapshotEntry(entry_or_status);
        const auto commands = getStructureCommands(*entry);
        if (MergeTreeData::IMutationsSnapshot::needIncludeMutationToSnapshot(params, commands))
        {
            result.alter_mutations.emplace(alter_version, entry);
            incrementMutationsCounters(result.counters, commands);
        }
    }

    for (const auto & [partition_id, mutations] : by_partition)
    {
        const Int64 min_part_data_version = MergeTreeData::IMutationsSnapshot::getMinPartDataVersionForPartition(params, partition_id);
        const Int64 max_mutation_version_to_include = MergeTreeData::IMutationsSnapshot::getMaxMutationVersionForPartition(params, partition_id);
        for (const auto & [mutation_version, entry_or_status] : mutations | std::views::reverse)
        {
            if (mutation_version > max_mutation_version_to_include)
                continue;
            if (mutation_version <= min_part_data_version)
                break;
            const auto & entry = snapshotEntry(entry_or_status);
            if (entry->isAlterMutation())
            {
                /// Its CLEAR commands, visible together with the structure of the ALTER.
                const auto commands = getClearCommands(*entry, partition_id);
                if (entry->alter_version <= params.metadata_version
                    && MergeTreeData::IMutationsSnapshot::needIncludeMutationToSnapshot(params, commands))
                {
                    result.by_partition[partition_id].emplace(mutation_version, entry);
                    incrementMutationsCounters(result.counters, commands);
                }
                continue;
            }
            if (MergeTreeData::IMutationsSnapshot::needIncludeMutationToSnapshot(params, entry->commands))
            {
                result.by_partition[partition_id].emplace(mutation_version, entry);
                incrementMutationsCounters(result.counters, entry->commands);
            }
        }
    }

    return result;
}

MergeTreeData::DataPartsVector flattenPatches(const PatchesByPartition & patches_by_partition)
{
    MergeTreeData::DataPartsVector result;
    for (const auto & [partition_id, patches] : patches_by_partition)
        result.insert(result.end(), patches.begin(), patches.end());
    return result;
}

}

SharedMergeTreeMutations::SharedMergeTreeMutations(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log(getLogger(storage.getStorageID().getFullTableName() + " (SharedMergeTreeMutations)"))
{
}

bool SharedMergeTreeMutations::hasEntries() const
{
    std::lock_guard lock(mutex);
    return !by_partition.empty();
}

MutationCounters SharedMergeTreeMutations::getCounters(Int32 min_local_part_metadata_version) const
{
    std::lock_guard lock(mutex);
    MutationCounters result = counters;
    /// A finished ALTER still changes the reading of the parts of this replica older than it (as RMT counts by the parts of
    /// its own queue, ReplicatedMergeTreeQueue.cpp:2568,2632).
    for (const auto & status : finished_alters_for_counters)
        if (status->entry->alter_version > min_local_part_metadata_version)
            incrementMutationsCounters(result, status->entry->commands);
    return result;
}

int64_t SharedMergeTreeMutations::getPartitionInstance(const String & partition_id) const
{
    std::lock_guard lock(mutex);
    auto it = partition_instances.find(partition_id);
    return it == partition_instances.end() ? 0 : it->second;
}

std::map<String, int64_t> SharedMergeTreeMutations::getPartitionInstances() const
{
    std::lock_guard lock(mutex);
    return partition_instances;
}

bool SharedMergeTreeMutations::hasUnfinishedEntriesForPartition(const String & partition_id) const
{
    std::lock_guard lock(mutex);
    auto it = by_partition.find(partition_id);
    if (it == by_partition.end())
        return false;
    return std::ranges::any_of(it->second, [](const auto & entry) { return !entry.second->is_done; });
}

void SharedMergeTreeMutations::rebuildLocked()
{
    by_partition.clear();
    by_partition_for_reads.clear();
    has_clear_for_reads = false;
    alter_mutations_by_version.clear();
    counters = {};
    finished_alters_for_counters.clear();
    for (const auto & [_, status] : by_znode)
    {
        const auto & entry = *status->entry;
        /// Structure conversions are table-wide: a new partition (including a FORGET-ed and recreated one) still needs the
        /// historical RENAME / DROP / type changes. Killed ALTERs stay here because KILL cancels their data stage, not the structure.
        if (entry.isAlterMutation())
            alter_mutations_by_version[entry.alter_version] = status;

        bool counted = false;
        for (const auto & [partition_id, version] : entry.block_numbers)
        {
            /// Only the instance of the partition the entry was created in (a newer instance is not affected).
            auto instance = entry.partition_instances.find(partition_id);
            auto current = partition_instances.find(partition_id);
            if (instance != entry.partition_instances.end() && (current == partition_instances.end() || current->second != instance->second))
                continue;
            if (!entry.is_killed)
            {
                by_partition[partition_id][version] = status;
                const bool has_clear = entry.isAlterMutation() && !getClearCommands(entry, partition_id).empty();
                if (!entry.isAlterMutation() || has_clear)
                    by_partition_for_reads[partition_id][version] = status;
                has_clear_for_reads |= has_clear;
                counted = true;
            }
        }
        /// The counters: the unfinished entries that are not killed (as RMT). Every finished, not killed ALTER is retained for
        /// getCounters(), even on an empty table or when its old partition instances are gone.
        if (!entry.is_killed)
        {
            if (!status->is_done)
            {
                if (counted)
                    incrementMutationsCounters(counters, entry.commands);
            }
            else if (entry.isAlterMutation())
                finished_alters_for_counters.push_back(status);
        }
    }
}

void SharedMergeTreeMutations::update(const zkutil::ZooKeeperPtr & zookeeper, Coordination::WatchCallbackPtr watch)
{
    std::lock_guard update_lock(update_mutex);
    updateImpl(zookeeper, std::move(watch));
}

void SharedMergeTreeMutations::updateImpl(const zkutil::ZooKeeperPtr & zookeeper, Coordination::WatchCallbackPtr watch)
{
    const String path = mutationsPath(storage);
    /// The watch first: a change during the round makes the next one (creating an entry, KILL and truncation all Set
    /// `mutations`; a pure structure ALTER sets only `metadata` and `columns`, and the watch on `metadata` is what wakes the
    /// other replicas for it, so they do not wait for the idle period).
    Coordination::Stat mutations_stat;
    if (watch)
    {
        zookeeper->getWatch(path, &mutations_stat, watch);
        zookeeper->getWatch(fs::path(storage.zookeeper_path) / "metadata", nullptr, watch);
    }
    Strings names = zookeeper->getChildren(path);
    std::sort(names.begin(), names.end());

    std::map<String, StatusPtr> old;
    {
        std::lock_guard lock(mutex);
        old = by_znode;
    }

    /// The stat of every entry, then the value of the new and changed ones. Each entry is decided on its own (no two entries are
    /// compared for one snapshot), so the reads are batched like any other multi-read.
    Strings paths;
    for (const auto & name : names)
        paths.push_back(fs::path(path) / name);
    auto stats = existsInBatches(zookeeper, paths);
    Strings to_read;
    std::vector<size_t> to_read_index;
    for (size_t i = 0; i < names.size(); ++i)
    {
        if (stats[i].error == Coordination::Error::ZNONODE)
            continue;
        if (stats[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(stats[i].error, paths[i]);
        auto it = old.find(names[i]);
        if (it == old.end() || it->second->node_version != stats[i].stat.version)
        {
            to_read.push_back(paths[i]);
            to_read_index.push_back(i);
        }
    }
    auto values = tryGetInBatches(zookeeper, to_read);

    std::map<String, StatusPtr> fresh;
    for (size_t i = 0; i < names.size(); ++i)
        if (stats[i].error == Coordination::Error::ZOK)
            if (auto it = old.find(names[i]); it != old.end() && it->second->node_version == stats[i].stat.version)
                fresh[names[i]] = it->second;
    std::vector<SharedMergeTreeMutationEntryPtr> newly_killed;
    /// The entries read again whose old status exists: the failure fields are copied under `mutex` below, as noteFailure()
    /// writes them there into the status in `by_znode`.
    std::vector<std::pair<String, StatusPtr>> read_again;
    for (size_t j = 0; j < to_read.size(); ++j)
    {
        if (values[j].error == Coordination::Error::ZNONODE)
            continue;   /// Truncated meanwhile.
        if (values[j].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(values[j].error, to_read[j]);
        const String & name = names[to_read_index[j]];
        auto status = std::make_shared<Status>();
        /// Throws as ReplicatedMergeTreeQueue::updateMutations: an entry that cannot be read must not look like a finished one.
        status->entry = std::make_shared<const SharedMergeTreeMutationEntry>(SharedMergeTreeMutationEntry::parse(values[j].data, name));
        status->node_version = values[j].stat.version;
        if (auto it = old.find(name); it != old.end())
        {
            /// The same entry (a KILL changed it): what this replica knows about it stays. `is_done` and `finish_time` are
            /// written only by this function (serialized by update_mutex); the failure fields are copied under the lock below.
            status->is_done = it->second->is_done;
            status->finish_time = it->second->finish_time;
            read_again.emplace_back(name, status);
            if (status->entry->is_killed && !it->second->entry->is_killed)
                newly_killed.push_back(status->entry);
        }
        else
        {
            LOG_TRACE(log, "Loaded mutation {} (alter version {})", name, status->entry->alter_version);
        }
        fresh[name] = std::move(status);
    }

    /// The current instance of every partition the entries name (also kept for the reads).
    std::set<String> partitions;
    for (const auto & [_, status] : fresh)
        for (const auto & [partition_id, version] : status->entry->block_numbers)
            partitions.insert(partition_id);
    std::map<String, int64_t> instances;
    {
        Strings partition_paths;
        Strings partition_ids(partitions.begin(), partitions.end());
        for (const auto & partition_id : partition_ids)
            partition_paths.push_back(fs::path(storage.zookeeper_path) / "block_numbers" / partition_id);
        auto partition_stats = existsInBatches(zookeeper, partition_paths);
        for (size_t i = 0; i < partition_ids.size(); ++i)
            if (partition_stats[i].error == Coordination::Error::ZOK)
                instances[partition_ids[i]] = partition_stats[i].stat.czxid;
    }

    /// The completion of the unfinished entries, read directly from Keeper (design 5.7).
    std::vector<StatusPtr> done_now;
    for (const auto & [_, status] : fresh)
        if (!status->is_done && !status->entry->is_killed && checkDone(zookeeper, *status->entry))
            done_now.push_back(status);

    /// Before the new entries are used: are ALTERs gone that the local parts still need? Only if this replica was away for longer
    /// than the others wait for it, then its parts were replaced meanwhile. The entries and `removed` change in one multi, so
    /// `removed` read after the listing covers everything missing in it.
    const bool alter_gone = std::ranges::any_of(old, [&](const auto & item)
    {
        return item.second->entry->isAlterMutation() && !fresh.contains(item.first);
    });
    if (storage.parts_loaded_once && (alter_gone || was_away))
    {
        const auto history = SharedMergeTreeAlterHistory::parse(zookeeper->get(fs::path(storage.zookeeper_path) / "alter_history"));
        if (storage.getMinMetadataVersionOfLocalParts() < history.removed)
        {
            LOG_WARNING(log, "The ALTER entries needed by the parts of this replica are removed, no reads until the parts are updated");
            storage.startRestoring();
            storage.parts_updater.trigger();
        }
    }
    {
        std::lock_guard lock(mutex);
        for (const auto & [name, status] : read_again)
        {
            if (auto it = by_znode.find(name); it != by_znode.end())
            {
                status->latest_failed_part = it->second->latest_failed_part;
                status->latest_fail_time = it->second->latest_fail_time;
                status->latest_fail_reason = it->second->latest_fail_reason;
                status->latest_fail_error_code_name = it->second->latest_fail_error_code_name;
            }
        }
        by_znode = std::move(fresh);
        partition_instances = std::move(instances);
        for (const auto & status : done_now)
        {
            status->is_done = true;
            status->finish_time = time(nullptr);
            LOG_INFO(log, "Mutation {} is done", status->entry->znode_name);
        }
        /// A killed entry is finished here once no earlier entry is unfinished and no part mutation of it runs on this replica
        /// (the official description of `system.mutations.is_killed`, StorageSystemMutations.cpp: "is_done may stay 0 for a long
        /// time ... blocked by another long-running mutation"). [推断] of the exact condition. A waiting query still sees it as
        /// killed (waitForMutation checks is_killed first).
        bool earlier_unfinished = false;
        for (const auto & [name, status] : by_znode)
        {
            if (status->is_done)
                continue;
            if (status->entry->is_killed && !earlier_unfinished && !hasPartInProgressLocked(*status->entry))
            {
                status->is_done = true;
                status->finish_time = time(nullptr);
                LOG_INFO(log, "Killed mutation {} is finished", name);
                continue;
            }
            earlier_unfinished = true;
        }
        rebuildLocked();
    }

    /// An entry that just completed may advance the structure (ReplicatedMergeTreeAltersSequence: its data stage is done, the
    /// next metadata stage can be applied). The completion is detected here in whichever round update() runs (the parts updater
    /// or the truncation of OutdatedPartsQuorumThread); the structure itself is applied by the parts updater.
    if (!done_now.empty())
        storage.parts_updater.trigger();

    /// The running part mutations of an entry killed on another replica stop here too (as R:8667-8673 on the KILL replica).
    for (const auto & entry : newly_killed)
        for (const auto & [partition_id, version] : entry->block_numbers)
            storage.getContext()->getMergeList().cancelPartMutations(storage.getStorageID(), partition_id, version);
}

bool SharedMergeTreeMutations::checkDone(const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeMutationEntry & entry) const
{
    const fs::path table_path = storage.zookeeper_path;
    for (const auto & [partition_id, version] : entry.block_numbers)
    {
        if (partition_id.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
            continue;
        /// 1. The committing block numbers below the version, in the same instance of the partition.
        Coordination::Stat block_numbers_stat;
        Strings locks;
        auto code = zookeeper->tryGetChildren(table_path / "block_numbers" / partition_id, locks, &block_numbers_stat);
        if (code == Coordination::Error::ZNONODE)
            continue;   /// The partition is gone: nothing of this instance is left.
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, table_path / "block_numbers" / partition_id);
        if (auto instance = entry.partition_instances.find(partition_id);
            instance != entry.partition_instances.end() && instance->second != block_numbers_stat.czxid)
            continue;   /// Another instance of the partition: the entry does not apply to it.
        for (const auto & lock_name : locks)
            if (auto number = lockNumber(lock_name); number && *number < version)
                return false;

        /// 2, 3. Then the records of the partition, directly from Keeper: no part (not covered by a drop range, which is as
        /// good as removed) and no intention result with a data version below the version.
        Strings records;
        code = zookeeper->tryGetChildren(table_path / "parts" / partition_id, records);
        if (code == Coordination::Error::ZNONODE)
            continue;
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, table_path / "parts" / partition_id);
        std::vector<MergeTreePartInfo> drop_ranges;
        for (const auto & name : records)
            if (auto info = MergeTreePartInfo::tryParsePartName(name, storage.format_version); info && info->isFakeDropRangePart())
                drop_ranges.push_back(*info);
        for (const auto & name : records)
        {
            const bool intention = MergeMutateIntention::isIntention(name);
            auto info = MergeTreePartInfo::tryParsePartName(intention ? name.substr(strlen(MergeMutateIntention::PREFIX)) : name, storage.format_version);
            if (!info || info->isFakeDropRangePart())
                continue;
            if (std::ranges::any_of(drop_ranges, [&](const auto & range) { return range.contains(*info); }))
                continue;
            if (info->getDataVersion() < version)
                return false;
        }
    }
    return true;
}

std::optional<SharedMergeTreeMutations::Expected> SharedMergeTreeMutations::getExpectedMutationVersion(const MergeTreeData::DataPartPtr & part) const
{
    /// As ReplicatedMergeTreeZooKeeperMergePredicate::getExpectedMutationVersion: the entries appear in the order of their
    /// versions in every partition, so all the entries below a loaded one are loaded too.
    std::lock_guard lock(mutex);
    auto in_partition = by_partition.find(part->info.getPartitionId());
    if (in_partition == by_partition.end() || in_partition->second.empty())
        return {};

    const UInt64 mutations_limit = (*storage.getSettings())[MergeTreeSetting::replicated_max_mutations_in_one_entry];
    UInt64 mutations_count = 0;
    const Int64 data_version = part->info.getDataVersion();
    Int64 current_version = 0;
    if (auto it = in_partition->second.upper_bound(data_version); it != in_partition->second.begin())
        current_version = std::prev(it)->first;
    Int64 max_version = in_partition->second.begin()->first;

    /// The data versions of the active patch parts of this partition (design 5.9): two mutations with a patch version between
    /// them must not be combined into one MUTATE_PART (as ReplicatedMergeTreeMergePredicate.cpp:192-233).
    std::set<Int64> versions_of_patches;
    for (const auto & patch : storage.getPatchPartsVectorForPartition(part->info.getPartitionId()))
        versions_of_patches.insert(patch->info.getDataVersion());

    Int32 alter_version = -1;
    bool barrier_found = false;
    for (auto it = in_partition->second.begin(); it != in_partition->second.end(); ++it)
    {
        const auto & [mutation_version, status] = *it;
        /// Some commands cannot stick together with other commands.
        if (status->entry->commands.containBarrierCommand())
        {
            if (max_version != mutation_version && max_version > current_version)
                break;
            if (mutation_version > current_version)
                barrier_found = true;
        }

        if (it != in_partition->second.begin() && std::prev(it)->first > current_version)
        {
            auto prev_pos = versions_of_patches.lower_bound(std::prev(it)->first);
            auto cur_pos = versions_of_patches.upper_bound(mutation_version);
            /// A patch part between the two mutation versions: executing them together would violate the order of applying
            /// mutations and patches.
            if (prev_pos != cur_pos)
                break;
        }

        max_version = mutation_version;
        if (current_version < max_version)
            ++mutations_count;

        if (status->entry->isAlterMutation())
        {
            /// Alters execute one by one in strict order (as RMT).
            if (mutation_version > current_version || !status->is_done)
            {
                alter_version = status->entry->alter_version;
                break;
            }
        }

        if (mutations_limit && mutations_count == mutations_limit)
            break;
        if (barrier_found)
            break;
    }

    if (current_version >= max_version)
        return {};
    return Expected{.mutation_version = max_version, .alter_version = alter_version};
}

std::optional<SharedMergeTreeMutations::CommandsToApply> SharedMergeTreeMutations::getCommandsForPart(
    const MergeTreeData::DataPartPtr & part, Int64 desired_version) const
{
    /// As ReplicatedMergeTreeQueue::getMutationCommands.
    std::lock_guard lock(mutex);
    const String partition_id = part->info.getPartitionId();
    auto in_partition = by_partition.find(partition_id);
    if (in_partition == by_partition.end())
        return {};
    auto begin = in_partition->second.upper_bound(part->info.getDataVersion());
    auto end = in_partition->second.lower_bound(desired_version);
    if (end == in_partition->second.end() || end->first != desired_version)
        return {};   /// Killed or truncated meanwhile: the merge selection decides again.
    ++end;

    CommandsToApply result;
    if (auto instance = partition_instances.find(partition_id); instance != partition_instances.end())
        result.partition_instance = instance->second;
    for (auto it = begin; it != end; ++it)
    {
        const auto & entry = *it->second->entry;
        result.ids.push_back(entry.znode_name);
        result.entries.emplace_back(fs::path(mutationsPath(storage)) / entry.znode_name, it->second->node_version);
        result.commands.insert(result.commands.end(), entry.commands.begin(), entry.commands.end());
    }
    return result;
}

MergeTreeData::MutationsSnapshotPtr SharedMergeTreeMutations::getSnapshot(const MergeTreeData::IMutationsSnapshot::Params & params, bool freeze) const
{
    /// As ReplicatedMergeTreeQueue::getMutationsSnapshot, except ALTER conversions are table-wide (F9): a partition created
    /// after an ALTER still reads old parts through that ALTER, independently of the entry's original block numbers.
    MergeTreeData::DataPartsVector active_patch_parts;
    if (params.need_patch_parts || params.need_alter_mutations)
        active_patch_parts = storage.getPatchPartsVectorForInternalUsage();
    MergeTreeData::DataPartsVector patches;
    if (params.need_patch_parts)
        patches = active_patch_parts;
    /// The patches are read through the ALTERs too, and can be older than every regular part.
    /// (A merge asks for the ALTERs of the patches it applies without asking for the patches.)
    Int64 min_part_metadata_version = params.min_part_metadata_version;
    if (params.need_patch_parts || params.need_alter_mutations)
        for (const auto & patch : active_patch_parts)
            min_part_metadata_version = std::min<Int64>(min_part_metadata_version, patch->getMetadataVersion());

    std::lock_guard lock(mutex);

    Snapshot::ByVersion frozen_by_partition;
    Snapshot::AlterByVersion frozen_alter_mutations;
    Snapshot::PartitionInstances frozen_partition_instances;
    if (freeze)
    {
        frozen_partition_instances = partition_instances;
        for (const auto & [partition_id, mutations] : by_partition_for_reads)
            for (const auto & [version, status] : mutations)
                frozen_by_partition[partition_id].emplace(version, status->entry);
        for (const auto & [alter_version, status] : alter_mutations_by_version)
            frozen_alter_mutations.emplace(alter_version, status->entry);
    }

    BuiltSnapshotData built;
    const bool early_return = !params.need_data_mutations && !params.need_alter_mutations
        && min_part_metadata_version >= params.metadata_version && !has_clear_for_reads;
    if (!early_return)
    {
        if (freeze)
            built = buildSnapshotDataImpl(params, frozen_by_partition, frozen_alter_mutations, min_part_metadata_version);
        else
            built = buildSnapshotDataImpl(params, by_partition_for_reads, alter_mutations_by_version, min_part_metadata_version);
    }

    const bool use_partition_instances = !early_return && !built.alter_mutations.empty();
    auto snapshot = std::make_shared<Snapshot>(params, std::move(built.counters), std::move(built.by_partition),
        std::move(built.alter_mutations),
        use_partition_instances ? partition_instances : Snapshot::PartitionInstances{},
        std::move(patches));
    snapshot->has_frozen_state = freeze;
    snapshot->frozen_by_partition = std::move(frozen_by_partition);
    snapshot->frozen_alter_mutations = std::move(frozen_alter_mutations);
    snapshot->frozen_partition_instances = std::move(frozen_partition_instances);
    if (freeze)
        snapshot->snapshot_patches = flattenPatches(snapshot->patches_by_partition);
    return snapshot;
}

std::optional<MergeTreeData::MutationsSnapshotPtr> SharedMergeTreeMutations::getSnapshotForParts(
    const MergeTreeData::MutationsSnapshotPtr & original,
    const MergeTreeData::PartsSnapshotInfo & parts_info,
    const MergeTreeData::DataPartsVector & effective_parts) const
{
    if (!original)
        return std::nullopt;
    const auto * orig = dynamic_cast<const Snapshot *>(original.get());
    if (!orig || !orig->has_frozen_state)
        return std::nullopt;
    if (effective_parts.empty())
        return original->cloneEmpty();

    auto params = orig->params;
    params.min_part_metadata_version = parts_info.min_metadata_version;
    params.min_part_data_versions = parts_info.min_data_versions;
    params.has_lightweight_delete_parts = parts_info.has_lightweight_delete_parts;

    MergeTreeData::DataPartsVector filtered_patches;
    if (params.need_patch_parts)
    {
        std::unordered_map<String, MergeTreeData::DataPartsVector> effective_by_partition;
        for (const auto & part : effective_parts)
            effective_by_partition[part->info.getPartitionId()].push_back(part);
        for (const auto & patch : orig->snapshot_patches)
        {
            auto it = effective_by_partition.find(patch->info.getOriginalPartitionId());
            if (it == effective_by_partition.end())
                continue;
            for (const auto & part : it->second)
            {
                if (!getPatchesForPart(part->info, patch).empty())
                {
                    filtered_patches.push_back(patch);
                    break;
                }
            }
        }
        params.need_patch_parts = !filtered_patches.empty();
    }

    if (params.need_patch_parts || params.need_alter_mutations)
        for (const auto & patch : filtered_patches)
            params.min_part_metadata_version = std::min<Int64>(params.min_part_metadata_version, patch->getMetadataVersion());

    BuiltSnapshotData built = buildSnapshotDataImpl(params, orig->frozen_by_partition, orig->frozen_alter_mutations, params.min_part_metadata_version);
    auto snapshot_instances = built.alter_mutations.empty() ? Snapshot::PartitionInstances{} : orig->frozen_partition_instances;
    auto snapshot = std::make_shared<Snapshot>(params, std::move(built.counters), std::move(built.by_partition),
        std::move(built.alter_mutations), std::move(snapshot_instances),
        params.need_patch_parts ? std::move(filtered_patches) : MergeTreeData::DataPartsVector{});
    return snapshot;
}

template <typename Predicate>
bool SharedMergeTreeMutations::anyStructureCommandBetween(Int32 left, Int32 right, const Predicate & predicate) const
{
    std::lock_guard lock(mutex);
    for (auto it = alter_mutations_by_version.upper_bound(left); it != alter_mutations_by_version.end() && it->first <= right; ++it)
        if (std::ranges::any_of(getStructureCommands(*it->second->entry), predicate))
            return true;
    return false;
}

bool SharedMergeTreeMutations::hasStructureCommandsBetween(Int32 left, Int32 right) const
{
    return anyStructureCommandBetween(left, right, [](const MutationCommand &) { return true; });
}

bool SharedMergeTreeMutations::hasReadConversionsBetween(Int32 left, Int32 right) const
{
    return anyStructureCommandBetween(left, right, [](const MutationCommand & command)
    {
        return AlterConversions::isSupportedMetadataMutation(command.type)
            || AlterConversions::isSupportedAlterMutation(command.type)
            || command.type == MutationCommand::Type::DROP_INDEX
            || command.type == MutationCommand::Type::DROP_PROJECTION;
    });
}

std::map<String, MutationCommands> SharedMergeTreeMutations::getUnfinishedCommands() const
{
    std::lock_guard lock(mutex);
    std::map<String, MutationCommands> result;
    for (const auto & [name, status] : by_znode)
        if (!status->is_done && !status->entry->is_killed)
            result[name] = status->entry->commands;
    return result;
}

std::optional<String> SharedMergeTreeMutations::getLastUnfinished(bool barrier_only, const std::optional<String> & cutoff) const
{
    std::lock_guard lock(mutex);
    for (const auto & [name, status] : std::views::reverse(by_znode))
        if ((!cutoff || name <= *cutoff) && !status->is_done && !status->entry->is_killed && (!barrier_only || status->entry->commands.containBarrierCommand()))
            return name;
    return std::nullopt;
}

std::vector<MergeTreeMutationStatus> SharedMergeTreeMutations::getStatus() const
{
    /// As ReplicatedMergeTreeQueue::getMutationsStatus; the parts to do are the local active parts of the affected partition
    /// instances below the version.
    auto parts = storage.getDataPartsVectorForInternalUsage({MergeTreeDataPartState::Active});
    std::lock_guard lock(mutex);
    std::vector<MergeTreeMutationStatus> result;
    for (const auto & [name, status] : by_znode)
    {
        const auto & entry = *status->entry;
        Names parts_to_do;
        Names parts_in_progress_names;
        if (!status->is_done && !entry.is_killed)
        {
            for (const auto & [_, in_progress] : parts_in_progress)
                if (isPartInProgressOf(in_progress, entry))
                    parts_in_progress_names.push_back(in_progress.source_part);
            for (const auto & part : parts)
            {
                auto it = entry.block_numbers.find(part->info.getPartitionId());
                if (it == entry.block_numbers.end() || part->info.getDataVersion() >= it->second)
                    continue;
                auto instance = entry.partition_instances.find(it->first);
                auto current = partition_instances.find(it->first);
                if (instance != entry.partition_instances.end() && (current == partition_instances.end() || current->second != instance->second))
                    continue;
                parts_to_do.push_back(part->name);
            }
        }
        for (const auto & command : entry.commands)
        {
            MergeTreeMutationStatus res;
            res.id = name;
            res.command = command.ast_text;
            res.create_time = entry.create_time;
            res.finish_time = status->finish_time;
            res.block_numbers = entry.block_numbers;
            res.parts_to_do_names = parts_to_do;
            res.parts_in_progress_names = parts_in_progress_names;
            res.is_done = status->is_done;
            res.latest_failed_part = status->latest_failed_part;
            res.latest_fail_time = status->latest_fail_time;
            res.latest_fail_reason = status->latest_fail_reason;
            res.latest_fail_error_code_name = status->latest_fail_error_code_name;
            res.is_killed = entry.is_killed;
            result.push_back(std::move(res));
        }
    }
    return result;
}

bool SharedMergeTreeMutations::isPartInProgressOf(const PartInProgress & in_progress, const SharedMergeTreeMutationEntry & entry)
{
    /// As ReplicatedMergeTreeQueue::addPartInProgressToMutations: source data version < block number <= result version.
    auto it = entry.block_numbers.find(in_progress.partition_id);
    if (it == entry.block_numbers.end() || in_progress.source_data_version >= it->second
        || it->second > in_progress.result_mutation_version)
        return false;
    /// The same instance of the partition as the entry (as parts_to_do in getStatus; agy code review M1).
    auto instance = entry.partition_instances.find(in_progress.partition_id);
    return instance == entry.partition_instances.end() || instance->second == in_progress.partition_instance;
}

bool SharedMergeTreeMutations::hasPartInProgressLocked(const SharedMergeTreeMutationEntry & entry) const
{
    return std::ranges::any_of(parts_in_progress, [&](const auto & in_progress) { return isPartInProgressOf(in_progress.second, entry); });
}

UInt64 SharedMergeTreeMutations::addPartInProgress(
    const String & partition_id, const String & source_part, Int64 source_data_version, Int64 result_mutation_version,
    int64_t partition_instance, const Strings & entry_ids)
{
    std::lock_guard lock(mutex);
    /// Under the same lock as the finishing of killed entries (updateImpl): an entry killed or finished after the task took its
    /// commands is not worked on (its finishing did not wait for this part, and a cancel did not find the task yet).
    for (const auto & id : entry_ids)
    {
        auto it = by_znode.find(id);
        if (it == by_znode.end() || it->second->is_done || it->second->entry->is_killed)
            throw Exception(ErrorCodes::ABORTED, "Mutation {} of part {} is not needed any more (killed, finished or truncated)",
                id, source_part);
    }
    const UInt64 id = ++next_part_in_progress_id;
    parts_in_progress.emplace(id, PartInProgress{partition_id, source_part, source_data_version, result_mutation_version, partition_instance});
    return id;
}

void SharedMergeTreeMutations::removePartInProgress(UInt64 id) noexcept
{
    std::lock_guard lock(mutex);
    parts_in_progress.erase(id);
}

void SharedMergeTreeMutations::noteFailure(const Strings & ids, const String & part_name, int code, const String & reason)
{
    std::lock_guard lock(mutex);
    for (const auto & id : ids)
    {
        auto it = by_znode.find(id);
        if (it == by_znode.end())
            continue;
        it->second->latest_failed_part = part_name;
        it->second->latest_fail_time = time(nullptr);
        it->second->latest_fail_reason = reason;
        it->second->latest_fail_error_code_name = ErrorCodes::getName(code);
    }
}

void SharedMergeTreeMutations::checkWaitInterrupted(const ContextPtr & query_context) const
{
    /// shutdown_prepared_called: DETACH stops the table before shutdown_called is set (stateless fix plan item 21).
    if (storage.shutdown_called || storage.shutdown_prepared_called || storage.partial_shutdown_event.tryWait(0))
        throw Exception(ErrorCodes::ABORTED, "The table is shut down while waiting");
    if (query_context)
        if (auto element = query_context->getProcessListElementSafe())
            element->checkTimeLimit();
}

void SharedMergeTreeMutations::waitForMutation(
    const zkutil::ZooKeeperPtr & zookeeper, const String & znode_name, UInt64 sync_level, ContextPtr query_context, bool wait_for_another_mutation)
{
    /// Before the wait of mutate(): the official pause point (StorageMergeTree.cpp:1185, only in StorageMergeTree::mutate).
    if (!wait_for_another_mutation)
        FailPointInjection::pauseFailPoint(FailPoints::storage_shared_merge_tree_mutate_pause_before_wait);
    SharedMergeTreeMutationEntry entry_copy;
    bool have_entry = false;
    while (true)
    {
        checkWaitInterrupted(query_context);
        update(zookeeper, {});
        {
            std::lock_guard lock(mutex);
            auto it = by_znode.find(znode_name);
            if (it == by_znode.end())
                break;   /// Truncated: it was finished.
            const auto & status = *it->second;
            /// Killed first: a killed entry is also marked done once it is finished (updateImpl), which is not a success.
            if (status.entry->is_killed)
            {
                /// An ALTER waiting for an earlier mutation goes on (StorageMergeTree: a killed mutation leaves the list).
                if (wait_for_another_mutation)
                    return;
                throw Exception(ErrorCodes::UNFINISHED, "Mutation {} was killed", znode_name);
            }
            /// Done before the failure: a failure noted here earlier stays in `latest_fail_reason` after the entry is done
            /// (stateless fix plan item 21).
            if (status.is_done)
            {
                entry_copy = *status.entry;
                have_entry = true;
                break;
            }
            if (!status.latest_fail_reason.empty())
                throw Exception(ErrorCodes::UNFINISHED, "Exception happened during execution of mutation '{}' with part '{}' reason: '{}'",
                    znode_name, status.latest_failed_part, status.latest_fail_reason);
        }
        sleepForMilliseconds(WAIT_POLL_MS);
    }
    /// The result in the local set (the second stage of the updater).
    storage.parts_updater.updateFromKeeper();
    if (sync_level >= 2)
    {
        /// Contract of `mutations_sync` / `alter_sync` 2/3 (openai M1, degraded semantics): the shared completion condition is
        /// proven here (the entry is done / killed / failed on THIS replica) and the target replicas are then asked for local
        /// visibility. A remote replica that FAILS to execute the same entry is not reported here: its failure lives in that
        /// replica's memory (design 5.7), so a remote failure surfaces only as an inactive-replica UNFINISHED or a query
        /// timeout, not as that replica's error. The completion condition is the shared-state proof; now read the targets and
        /// wait for the target replicas (design 5.7). Even when the entry was truncated before the first poll (have_entry ==
        /// false), the partition_targets are empty and the remote wait still waits on the current virtual_parts water mark.
        Coordination::Stat virtual_parts_stat;
        zookeeper->get(fs::path(storage.zookeeper_path) / "virtual_parts", &virtual_parts_stat);
        std::map<String, int64_t> partition_targets;
        if (have_entry)
            for (const auto & [partition_id, _] : entry_copy.block_numbers)
            {
                Coordination::Stat stat;
                if (zookeeper->exists(fs::path(storage.zookeeper_path) / "parts" / partition_id, &stat))
                    partition_targets[partition_id] = stat.mzxid;
            }
        storage.waitForReplicasToSeeParts(partition_targets, virtual_parts_stat.mzxid, sync_level, query_context);
    }
}

void SharedMergeTreeMutations::waitForMetadataVersion(const zkutil::ZooKeeperPtr & zookeeper, Int32 version, ContextPtr query_context)
{
    auto local_version = [&]
    {
        auto handle = storage.getInMemoryMetadataPtr(storage.getContext(), true);
        return handle->getMetadataVersion();
    };
    while (local_version() < version)
    {
        checkWaitInterrupted(query_context);
        update(zookeeper, {});
        std::ignore = applyStructure(zookeeper);   /// The local version decides.
        if (local_version() >= version)
            break;
        sleepForMilliseconds(WAIT_POLL_MS);
    }
}

CancellationCode SharedMergeTreeMutations::kill(const zkutil::ZooKeeperPtr & zookeeper, const String & mutation_id)
{
    const String entry_path = fs::path(mutationsPath(storage)) / mutation_id;
    for (size_t attempt = 0; attempt < 100; ++attempt)
    {
        String value;
        Coordination::Stat stat;
        if (!zookeeper->tryGet(entry_path, value, &stat))
            return CancellationCode::NotFound;
        auto entry = SharedMergeTreeMutationEntry::parse(value, mutation_id);
        if (!entry.is_killed)
        {
            entry.is_killed = true;
            Coordination::Requests ops{
                zkutil::makeSetRequest(entry_path, entry.toString(), stat.version),
                zkutil::makeSetRequest(mutationsPath(storage), "", -1),
            };
            Coordination::Responses responses;
            auto code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
            if (code != Coordination::Error::ZOK)
            {
                /// A conflict or an unknown outcome: read the entry again (the KILL is idempotent).
                if (!Coordination::isUserError(code) && !Coordination::isHardwareError(code))
                    throw zkutil::KeeperException::fromPath(code, entry_path);
                continue;
            }
        }
        /// As R:8667-8673: the running part mutations of this replica stop now; the others stop when they see it.
        for (const auto & [partition_id, version] : entry.block_numbers)
            storage.getContext()->getMergeList().cancelPartMutations(storage.getStorageID(), partition_id, version);
        return CancellationCode::CancelSent;
    }
    throw Exception(ErrorCodes::UNFINISHED, "Cannot kill mutation {}: it keeps changing", mutation_id);
}

void SharedMergeTreeMutations::truncate(const zkutil::ZooKeeperPtr & zookeeper)
{
    const UInt64 to_keep = (*storage.getSettings())[MergeTreeSetting::finished_mutations_to_keep];
    if (to_keep == 0)
        return;   /// 0 keeps all (MergeTreeSettings.cpp:1796-1799).

    /// The completion of this round, read again now.
    update(zookeeper, {});

    /// Only a continuous prefix of finished (done or killed) entries, decided under `mutex` (updateImpl writes `is_done` of
    /// the shared status objects under it); only the immutable entries and their node versions are taken out.
    struct Candidate
    {
        SharedMergeTreeMutationEntryPtr entry;
        int32_t node_version = 0;
    };
    std::vector<Candidate> entries;
    {
        std::lock_guard lock(mutex);
        for (const auto & [_, status] : by_znode)
        {
            if (!status->is_done && !status->entry->is_killed)
                break;
            entries.push_back({status->entry, status->node_version});
        }
    }
    if (entries.size() <= to_keep)
        return;

    struct Scan
    {
        int32_t alter_partition_version = 0;
        Int32 min_part_metadata_version = 0;
        /// Something was replaced during the scan: the minimum is not proven, no ALTER entry is removed in this round.
        bool parts_changing = false;
    };
    /// Nothing if no entry may be removed in this round.
    auto scan_parts = [&]() -> std::optional<Scan>
    {
        /// ATTACH can publish a part of an old structure into a partition that was already scanned: it sets this node.
        Coordination::Stat partition_commands_stat;
        zookeeper->get(fs::path(storage.zookeeper_path) / "alter_partition_version", &partition_commands_stat);

        /// What still holds an ALTER entry: an active or outdated part older than its structure version, or an intention that may
        /// still apply it. Read directly from Keeper in batches of `keeper_multiread_batch_size` (0: one request).
        Int32 min_part_metadata_version = std::numeric_limits<Int32>::max();
        bool intention_of_mutation = false;
        /// A record or an intention listed but gone before it was read: a merge may have just replaced it by a result whose
        /// `outdated_parts` batch is already cleaned up, so the minimum version of this round is not proven. No ALTER entry is
        /// removed in this round (merges and data mutations do not check `metadata` at their commit), a later round reads again.
        bool parts_changing = false;
        {
            const fs::path parts_path = fs::path(storage.zookeeper_path) / "parts";
            Strings record_paths;
            for (const auto & partition_id : zookeeper->getChildren(parts_path))
            {
                Strings names;
                auto children_code = zookeeper->tryGetChildren(parts_path / partition_id, names);
                if (children_code == Coordination::Error::ZNONODE)
                {
                    parts_changing = true;   /// The partition is gone meanwhile (FORGET PARTITION): read again next round.
                    continue;
                }
                if (children_code != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(children_code, parts_path / partition_id);
                for (const auto & name : names)
                {
                    auto info = MergeTreePartInfo::tryParsePartName(
                        MergeMutateIntention::isIntention(name) ? name.substr(strlen(MergeMutateIntention::PREFIX)) : name, storage.format_version);
                    if (!info || info->isFakeDropRangePart())
                        continue;
                    record_paths.push_back(parts_path / partition_id / name);
                }
            }
            auto values = tryGetInBatches(zookeeper, record_paths);
            for (size_t i = 0; i < record_paths.size(); ++i)
            {
                if (values[i].error == Coordination::Error::ZNONODE)
                {
                    parts_changing = true;   /// Gone meanwhile.
                    continue;
                }
                if (values[i].error != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(values[i].error, record_paths[i]);
                if (MergeMutateIntention::isIntention(fs::path(record_paths[i]).filename()))
                    intention_of_mutation |= MergeMutateIntention::parse(values[i].data).isMutation();
                else
                    min_part_metadata_version = std::min(min_part_metadata_version, StorageSharedMergeTree::PartRecord::parse(values[i].data).metadata_version);
            }
        }
        if (intention_of_mutation)
            return std::nullopt;   /// A mutation in flight checks the versions of its entries at its commit: a later round.
        {
            const fs::path outdated_path = fs::path(storage.zookeeper_path) / "outdated_parts";
            Strings batches = zookeeper->getChildren(outdated_path);
            Strings paths;
            for (const auto & batch : batches)
                paths.push_back(outdated_path / batch);
            auto values = tryGetInBatches(zookeeper, paths);
            for (size_t i = 0; i < values.size(); ++i)
            {
                if (values[i].error == Coordination::Error::ZNONODE)
                    continue;
                if (values[i].error != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(values[i].error, paths[i]);
                auto batch = OutdatedPartsBatch::parse(values[i].data);
                /// A batch that does not say its structure version holds every ALTER entry (conservative).
                min_part_metadata_version = std::min(min_part_metadata_version, batch.min_metadata_version.value_or(-1));
            }
        }
        return Scan{partition_commands_stat.version, min_part_metadata_version, parts_changing};
    };
    /// How many entries of the prefix may be removed, and the largest ALTER version among them (0: none).
    auto count_removable = [&](const Scan & scan, size_t limit, Int32 max_alter_version)
    {
        std::pair<size_t, Int32> result{0, 0};
        for (; result.first < limit; ++result.first)
        {
            const auto & entry = *entries[result.first].entry;
            if (!entry.isAlterMutation())
                continue;
            /// Still needed for reads, or not proven in this round (the prefix stops here).
            if (scan.parts_changing || entry.alter_version > scan.min_part_metadata_version || entry.alter_version > max_alter_version)
                break;
            result.second = std::max(result.second, entry.alter_version);
        }
        return result;
    };

    auto scan = scan_parts();
    if (!scan)
        return;
    auto [remove_count, max_alter_version] = count_removable(*scan, entries.size() - to_keep, std::numeric_limits<Int32>::max());
    if (remove_count == 0)
        return;

    const String history_path = fs::path(storage.zookeeper_path) / "alter_history";
    SharedMergeTreeAlterHistory history;
    Coordination::Stat history_stat;
    if (max_alter_version > 0)
    {
        /// A new part of an older structure can be published behind the scan. So first no such part may be published any more
        /// (every publish checks this node), then the parts are looked at again: what was published before is seen now.
        history = SharedMergeTreeAlterHistory::parse(zookeeper->get(history_path, &history_stat));
        if (history.closed < max_alter_version)
        {
            history.closed = max_alter_version;
            const auto code = tryFencedSet(
                zookeeper, storage.getWriteBarrier(), history_path, history.toString(), history_stat.version, &history_stat);
            if (code == Coordination::Error::ZBADVERSION)
                return;   /// Another leader truncates: a later round.
            if (code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(code, history_path);
        }
        scan = scan_parts();
        if (!scan)
            return;
        /// Only the entries chosen above and closed before this scan.
        std::tie(remove_count, max_alter_version) = count_removable(*scan, remove_count, history.closed);
        if (remove_count == 0)
            return;
    }

    Coordination::Requests ops;
    for (size_t i = 0; i < remove_count; ++i)
    {
        const String entry_path = fs::path(mutationsPath(storage)) / entries[i].entry->znode_name;
        ops.emplace_back(zkutil::makeCheckRequest(entry_path, entries[i].node_version));
        ops.emplace_back(zkutil::makeRemoveRequest(entry_path, entries[i].node_version));
    }
    ops.emplace_back(zkutil::makeCheckRequest(
        fs::path(storage.zookeeper_path) / "alter_partition_version", scan->alter_partition_version));
    if (max_alter_version > 0)
    {
        history.removed = std::max(history.removed, max_alter_version);
        ops.emplace_back(zkutil::makeSetRequest(history_path, history.toString(), history_stat.version));
    }
    ops.emplace_back(zkutil::makeSetRequest(mutationsPath(storage), "", -1));
    Coordination::Responses responses;
    auto code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
    if (code == Coordination::Error::ZOK)
        LOG_INFO(log, "Removed {} finished mutations", remove_count);
    /// ZBADVERSION / ZNONODE: an entry, the partition version or the history changed or was removed meanwhile (a normal race).
    /// Any other user error is not normal competition: tryMulti returns only ZOK or a user error, so this throw is the
    /// unexpected-user-error path.
    else if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
        LOG_DEBUG(log, "Cannot remove finished mutations now ({}): a later round", code);
    else
        throw zkutil::KeeperException::fromPath(code, mutationsPath(storage));
}

SharedMergeTreeStartupResult SharedMergeTreeMutations::restoreMetadataVersionAfterRestart(
    const zkutil::ZooKeeperPtr & zookeeper, const StorageMetadataPtr & metadata_snapshot, Int32 replica_version,
    const Coordination::Stat & replica_stat, const Coordination::Stat & version_stat, bool allow_structure_replace)
{
    chassert(replica_version >= 0);
    std::lock_guard apply_lock(apply_structure_mutex);

    /// Read the public pair as in applyStructure, but bounded: a constantly changing table goes through the normal restart
    /// backoff instead of holding the restart mutex forever.
    String latest_metadata_str;
    String latest_columns_str;
    Coordination::Stat keeper_metadata_stat;
    bool consistent = false;
    for (size_t attempt = 0; attempt < 100; ++attempt)
    {
        latest_metadata_str = zookeeper->get(fs::path(storage.zookeeper_path) / "metadata", &keeper_metadata_stat);
        latest_columns_str = zookeeper->get(fs::path(storage.zookeeper_path) / "columns");
        Coordination::Stat after;
        zookeeper->exists(fs::path(storage.zookeeper_path) / "metadata", &after);
        if (after.czxid == keeper_metadata_stat.czxid && after.version == keeper_metadata_stat.version)
        {
            consistent = true;
            break;
        }
    }
    if (!consistent)
        throw Exception(ErrorCodes::ABORTED, "The table structure kept changing while the replica was being restored");
    const Int32 keeper_version = keeper_metadata_stat.version;

    /// The entries after the public pair, as in applyStructure(): an ALTER sets `metadata` and creates its entry in one multi, so
    /// every entry with `alter_version <= keeper_version` that is not truncated is seen. In the other order an unfinished ALTER
    /// created between the two reads would be missed and jumped over.
    update(zookeeper, {});

    if (replica_version >= keeper_version)
    {
        /// No crash window to repair. Keep the existing strict compatibility check and initialize the in-session publication
        /// marker too, so the first applyStructure does not issue a redundant same-value Set.
        const Int32 metadata_version = storage.checkTableStructure(zookeeper, metadata_snapshot, /*strict=*/ true);
        if (metadata_version != keeper_version)
        {
            /// The check read the public structure itself, and an ALTER came in between: its version is not proven here.
            LOG_INFO(log, "The table structure changed (from version {} to {}) while the replica was being restored; trying again",
                keeper_version, metadata_version);
            return SharedMergeTreeStartupResult::Failed;
        }
        storage.setInMemoryMetadata(metadata_snapshot->withMetadataVersion(metadata_version));
        published_replica_metadata_version.store(metadata_version, std::memory_order_relaxed);
        return SharedMergeTreeStartupResult::Started;
    }

    struct AlterSnapshot
    {
        SharedMergeTreeMutationEntryPtr entry;
        bool is_done = false;
    };
    std::vector<AlterSnapshot> alters;
    bool earlier_unfinished = false;
    {
        std::lock_guard lock(mutex);
        for (const auto & [_, status] : by_znode)
        {
            if (!status->entry->isAlterMutation())
                continue;
            alters.push_back({status->entry, status->is_done});
            if (status->entry->alter_version <= replica_version && !status->is_done && !status->entry->is_killed)
                earlier_unfinished = true;
        }
    }
    std::ranges::sort(alters, [](const auto & left, const auto & right)
    {
        return left.entry->alter_version < right.entry->alter_version;
    });

    auto resolved = [&](Int32 version, const String & metadata_str, const String & columns_str)
    {
        LOG_INFO(log, "Resolved the local structure after restart to version {} (replica node {}, Keeper {})",
            version, replica_version, keeper_version);
        storage.setInMemoryMetadata(metadata_snapshot->withMetadataVersion(version));
        if (version > replica_version)
            publishReplicaMetadataVersion(
                zookeeper, version, metadata_str, columns_str, replica_stat.czxid, &version_stat);
        else
            published_replica_metadata_version.store(version, std::memory_order_relaxed);
        return SharedMergeTreeStartupResult::Started;
    };

    auto replace_with_target = [&](Int32 target_version, const String & target_metadata, const String & target_columns)
    {
        /// Only a replacement waits for the database. A matched local structure never depends on the database startup tasks.
        if (!allow_structure_replace)
            return SharedMergeTreeStartupResult::WaitDatabaseStartup;
        auto database = storage.getDatabaseStartupState();
        if (!database.status || database.status == LoadStatus::FAILED || database.status == LoadStatus::CANCELED)
        {
            LOG_WARNING(log, "Cannot replace the local structure with version {}: database is missing, stopped, failed or unsupported",
                target_version);
            return SharedMergeTreeStartupResult::Failed;
        }
        if (database.status == LoadStatus::PENDING)
            return SharedMergeTreeStartupResult::WaitDatabaseStartup;
        /// Not `partial_shutdown_event`: it is still set by the partial shutdown of the previous session, until this very startup
        /// succeeds.
        if (storage.shutdown_called || storage.shutdown_prepared_called)
            return SharedMergeTreeStartupResult::Failed;

        LOG_INFO(log, "Replacing the unproven local structure with reachable version {} (replica node {}, Keeper {})",
            target_version, replica_version, keeper_version);
        if (!applyStructureVersion(zookeeper, target_version, target_metadata, target_columns,
                replica_stat.czxid, /*allow_equal_version=*/ true, &version_stat))
            return SharedMergeTreeStartupResult::Failed;
        auto current = storage.getInMemoryMetadataPtr(storage.getContext(), true);
        if (current->getMetadataVersion() != target_version)
        {
            LOG_WARNING(log, "The local structure version {} differs from restoration target {}; retry without publishing the old node",
                current->getMetadataVersion(), target_version);
            return SharedMergeTreeStartupResult::Failed;
        }
        return SharedMergeTreeStartupResult::Started;
    };

    if (earlier_unfinished)
    {
        /// An unfinished ALTER at L proves which structure may be present locally. If the local layout does not match it,
        /// repair to that same version (allow_equal_version), rather than guessing L or waiting for H.
        const AlterSnapshot * at_replica_version = nullptr;
        for (const auto & status : alters)
            if (status.entry->alter_version == replica_version && !status.entry->metadata_str.empty())
            {
                at_replica_version = &status;
                break;
            }
        if (!at_replica_version
            || storage.tableStructureMatches(metadata_snapshot, at_replica_version->entry->metadata_str, at_replica_version->entry->columns_str))
            return resolved(replica_version, {}, {});

        const auto & target = *at_replica_version->entry;
        return replace_with_target(replica_version, target.metadata_str, target.columns_str);
    }

    Int32 restored_version = replica_version;
    String restored_metadata_str;
    String restored_columns_str;
    bool matched = false;
    bool stopped_at_unfinished = false;
    for (const auto & status : alters)
    {
        const auto & entry = *status.entry;
        if (entry.alter_version <= replica_version)
            continue;
        if (entry.alter_version > keeper_version)
            break;
        if (!entry.metadata_str.empty()
            && storage.tableStructureMatches(metadata_snapshot, entry.metadata_str, entry.columns_str))
        {
            restored_version = entry.alter_version;
            restored_metadata_str = entry.metadata_str;
            restored_columns_str = entry.columns_str;
            matched = true;
            break;
        }
        if (!status.is_done && !entry.is_killed)
        {
            stopped_at_unfinished = true;
            restored_version = entry.alter_version;
            restored_metadata_str = entry.metadata_str;
            restored_columns_str = entry.columns_str;
            break;
        }
    }
    if (matched)
        return resolved(restored_version, restored_metadata_str, restored_columns_str);

    /// An unrecorded pure-structure intermediate version matches neither an entry nor latest. Advance to a reachable target:
    /// the first unfinished ALTER itself, or the latest public pair when no such ALTER blocks it. Never mark the old node value.
    if (!stopped_at_unfinished
        && storage.tableStructureMatches(metadata_snapshot, latest_metadata_str, latest_columns_str))
        return resolved(keeper_version, latest_metadata_str, latest_columns_str);
    if (!stopped_at_unfinished)
    {
        restored_version = keeper_version;
        restored_metadata_str = latest_metadata_str;
        restored_columns_str = latest_columns_str;
    }
    if (restored_metadata_str.empty())
    {
        LOG_WARNING(log, "Cannot restore the local structure at version {}: its ALTER history is missing", restored_version);
        return SharedMergeTreeStartupResult::Failed;
    }
    return replace_with_target(restored_version, restored_metadata_str, restored_columns_str);
}

bool SharedMergeTreeMutations::applyStructure(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// Not before the replica has loaded its parts once (the first activation finished): during the first activation the
    /// database startup is still running (DatabaseOrdinary::alterTable waits for it, waitDatabaseStarted), so replacing the
    /// structure through it there would deadlock; the structure is applied by the parts updater right after. On a later
    /// activation (a session expiry) `parts_loaded_once` is already set, and the structure is applied before the parts.
    if (!storage.parts_loaded_once)
        return true;
    std::lock_guard apply_lock(apply_structure_mutex);
    const fs::path table_path = storage.zookeeper_path;
    for (size_t step = 0; step < 100; ++step)
    {
        auto metadata_handle = storage.getInMemoryMetadataPtr(storage.getContext(), true);
        const Int32 local_version = metadata_handle->getMetadataVersion();

        /// The write of `replicas/<r>/metadata_version` failed in an earlier round after the local structure was replaced:
        /// write it again now, even though the version does not grow (design 5.7, as executeMetadataAlter). The per-replica
        /// copies are only a mirror: they are refreshed by the next structure change.
        if (published_replica_metadata_version.load(std::memory_order_relaxed) < local_version)
        {
            auto current_columns = metadata_handle->getColumns().toString(true);
            publishReplicaMetadataVersion(
                zookeeper, local_version, ReplicatedMergeTreeTableMetadata(storage, metadata_handle).toString(), current_columns,
                storage.replica_czxid);
        }

        /// `metadata` and `columns` as one pair: they change together in one multi (R:7129). Read both, then check that
        /// `metadata` did not change during the read; if it did, read again.
        Coordination::Stat metadata_stat;
        String metadata_str = zookeeper->get(table_path / "metadata", &metadata_stat);
        String columns_str = zookeeper->get(table_path / "columns");
        Coordination::Stat metadata_stat_after;
        zookeeper->exists(table_path / "metadata", &metadata_stat_after);
        if (metadata_stat_after.czxid != metadata_stat.czxid || metadata_stat_after.version != metadata_stat.version)
            continue;
        const Int32 latest_version = metadata_stat.version;
        if (latest_version <= local_version)
            return true;   /// Never back.

        /// Refresh the entries before deciding the next version (agy M3): an ALTER sets `metadata` and creates its entry in one
        /// multi, so after observing `metadata` at `latest_version`, a linearizable read of `mutations` sees every ALTER entry
        /// with `alter_version <= latest_version` that is not truncated. Otherwise a concurrent ALTER 1 (v1, with a data
        /// mutation) and ALTER 2 (v2) could make the replica jump from v0 straight to v2, skipping the unfinished M1.
        update(zookeeper, {});

        /// As ReplicatedMergeTreeAltersSequence (design 5.7): one version at a time. The done marks and the entries are read
        /// from one snapshot (one lock), so the completion and the application of a round agree.
        std::optional<StatusPtr> next_alter;
        {
            std::lock_guard lock(mutex);
            for (const auto & [_, status] : by_znode)
            {
                const auto & entry = *status->entry;
                if (!entry.isAlterMutation())
                    continue;
                if (entry.alter_version <= local_version)
                {
                    /// The data stage of a version at or below the local one is not done everywhere yet: stay, do not jump.
                    if (!status->is_done && !entry.is_killed)
                        return true;
                    continue;
                }
                if (entry.alter_version > latest_version)
                    continue;
                if (status->is_done || entry.is_killed)
                    continue;   /// Done (or killed: the structure stays, no data stage): the latest version covers it.
                if (!next_alter || entry.alter_version < (*next_alter)->entry->alter_version)
                    next_alter = status;
            }
        }
        const bool applied = next_alter && !(*next_alter)->entry->metadata_str.empty()
            ? applyStructureVersion(zookeeper, (*next_alter)->entry->alter_version, (*next_alter)->entry->metadata_str,
                (*next_alter)->entry->columns_str, storage.replica_czxid)
            : applyStructureVersion(zookeeper, latest_version, metadata_str, columns_str, storage.replica_czxid);
        if (!applied)
            return false;
    }
    return false;   /// The structure kept changing.
}

bool SharedMergeTreeMutations::applyStructureVersion(
    const zkutil::ZooKeeperPtr & zookeeper, Int32 version, const String & metadata_str, const String & columns_str,
    int64_t expected_replica_czxid, bool allow_equal_version, const Coordination::Stat * expected_version_stat)
{
    /// As ReplicatedMergeTreeQueue::shouldExecuteLogEntry (ALTER_METADATA): not before a Replicated database is initialized.
    const auto table_id = storage.getStorageID();
    const auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    if (!database->canExecuteReplicatedMetadataAlter())
    {
        LOG_TRACE(log, "Cannot apply the structure of version {} because database {} cannot process metadata alters now",
            version, table_id.database_name);
        return false;
    }

    /// As StorageReplicatedMergeTree::executeMetadataAlter: a Replicated database commits its digest in this transaction. The
    /// version of this replica is not a part of it (RMT adds it): here it is published only after the local structure was
    /// replaced, never before.
    ContextPtr alter_context = storage.getContext();
    if (const auto * replicated = dynamic_cast<const DatabaseReplicated *>(database.get()))
    {
        auto mutable_alter_context = Context::createCopy(alter_context);
        mutable_alter_context->makeQueryContext();
        mutable_alter_context->initZooKeeperMetadataTransaction(std::make_shared<ZooKeeperMetadataTransaction>(
            zookeeper, replicated->getZooKeeperPath(), /*is_initial_query=*/ false, /*task_zk_path=*/ ""));
        alter_context = mutable_alter_context;
    }

    /// As StorageReplicatedMergeTree::executeMetadataAlter: the structure is built and checked in memory, replaced locally at
    /// once, and only then `replicas/<r>/metadata_version` (and the per-replica copies, if the table has them) is set.
    auto parse_metadata = storage.getInMemoryMetadataPtr(storage.getContext(), true);
    auto columns = ColumnsDescription::parse(columns_str);
    auto metadata_from_keeper = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        metadata_str, columns,
        parse_metadata->add_minmax_index_for_numeric_columns,
        parse_metadata->add_minmax_index_for_string_columns,
        storage.getContext());
    {
        const auto timeout = (*storage.getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations];
        auto table_lock_holder = storage.lockForShare(RWLockImpl::NO_QUERY, timeout);
        auto alter_lock_holder = storage.lockForAlter(timeout);
        /// The local structure is re-read after the alter lock (agy M2): another thread may have applied this version (or a
        /// newer one) while this thread waited for the lock, and applying the older diff again would roll the table back.
        auto current_metadata = storage.getInMemoryMetadataPtr(storage.getContext(), true);
        if (current_metadata->getMetadataVersion() > version
            || (current_metadata->getMetadataVersion() == version && !allow_equal_version))
        {
            LOG_INFO(log, "The structure of version {} is already applied (local version {})", version, current_metadata->getMetadataVersion());
            return true;
        }
        LOG_INFO(log, "Applying the structure of version {} (local version {})", version, current_metadata->getMetadataVersion());
        const auto table_metadata = ReplicatedMergeTreeTableMetadata(storage, current_metadata);
        auto diff = table_metadata.checkAndFindDiff(metadata_from_keeper, current_metadata->columns, current_metadata->virtuals,
            storage.getStorageID().getNameForLogs(), storage.getContext());
        storage.setTableStructure(table_id, alter_context, std::move(columns), diff, version);
    }
    {
        auto parts_lock = storage.lockParts();
        storage.resetSerializationHints(parts_lock);
    }

    publishReplicaMetadataVersion(zookeeper, version, metadata_str, columns_str, expected_replica_czxid, expected_version_stat);
    LOG_INFO(log, "Applied the structure of version {}", version);
    return true;
}

void SharedMergeTreeMutations::publishReplicaMetadataVersion(
    const zkutil::ZooKeeperPtr & zookeeper, Int32 version, const String & metadata_str, const String & columns_str,
    int64_t expected_replica_czxid, const Coordination::Stat * expected_version_stat)
{
    const fs::path replica_path = storage.replica_path;
    Coordination::Requests ops;
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(replica_path, -1, expected_replica_czxid));
    if (expected_version_stat)
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(
            replica_path / "metadata_version", expected_version_stat->version, expected_version_stat->czxid));
    ops.emplace_back(zkutil::makeSetRequest(replica_path / "metadata_version", std::to_string(version), -1));
    if (zookeeper->exists(replica_path / "metadata"))
    {
        ops.emplace_back(zkutil::makeSetRequest(replica_path / "metadata", metadata_str, -1));
        ops.emplace_back(zkutil::makeSetRequest(replica_path / "columns", columns_str, -1));
    }
    fencedMulti(zookeeper, storage.getWriteBarrier(), ops, /*check_session_valid=*/ true);
    published_replica_metadata_version.store(version, std::memory_order_relaxed);
}

void SharedMergeTreeMutations::invalidateSession()
{
    /// The `replicas/<r>/metadata_version` written by the old session may not have been applied: write it again in the new one.
    published_replica_metadata_version.store(-1, std::memory_order_relaxed);
    was_away = true;
}

std::shared_ptr<const SharedMergeTreeMutations::MergeState> SharedMergeTreeMutations::getMergeState() const
{
    auto state = std::make_shared<MergeState>();
    std::lock_guard lock(mutex);
    state->by_partition = by_partition;
    return state;
}

Int64 SharedMergeTreeMutations::MergeState::getCurrentMutationVersion(const String & partition_id, Int64 data_version) const
{
    auto in_partition = by_partition.find(partition_id);
    if (in_partition == by_partition.end())
        return 0;
    auto it = in_partition->second.upper_bound(data_version);
    if (it == in_partition->second.begin())
        return 0;
    --it;
    return it->first;
}

Int64 SharedMergeTreeMutations::MergeState::getNextMutationVersion(const String & partition_id, Int64 data_version) const
{
    auto in_partition = by_partition.find(partition_id);
    if (in_partition == by_partition.end())
        return 0;
    auto it = in_partition->second.upper_bound(data_version);
    if (it == in_partition->second.end())
        return 0;
    return it->first;
}

}
