#include <Storages/SharedMergeTree/OutdatedPartsQuorumThread.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/SharedMergeTree/KeeperMultiRead.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>

#include <random>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeMergePartsMovedToCondemned;
    extern const Event SharedMergeTreeOutdatedPartsConfirmationRequest;
    extern const Event SharedMergeTreeOutdatedPartsConfirmationInvocations;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool remove_unused_patch_parts;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period_random_add;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window_seconds;
    extern const MergeTreeSettingsInt64 shared_merge_tree_memo_ids_remove_timeout_seconds;
    extern const MergeTreeSettingsBool shared_merge_tree_enable_outdated_parts_check;
    extern const MergeTreeSettingsSeconds shared_merge_tree_inactive_replica_cutoff_seconds;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_outdated_parts_to_process_at_once;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_outdated_parts_group_size;
    extern const MergeTreeSettingsBool shared_merge_tree_use_outdated_parts_compact_format;
}

namespace
{
constexpr auto FORMAT = "format version: 1\n";
/// Each attempt handles every conflict it finds at once; more attempts only for concurrent changes of the batch.
constexpr size_t MAX_MOVE_ATTEMPTS = 5;
}

String OutdatedPartsBatch::toString() const
{
    WriteBufferFromOwnString out;
    out << FORMAT << "partition: " << escape << partition_id << "\n" << "parts: " << parts.size() << "\n";
    for (const auto & part : parts)
        out << escape << part.name << "\t" << part.record_czxid << "\n";
    if (min_metadata_version)
        out << "metadata_version: " << *min_metadata_version << "\n";
    return out.str();
}

void OutdatedPartsBatch::addCreateRequests(const std::filesystem::path & table_path, bool compact, Coordination::Requests & ops) const
{
    if (parts.empty())
        return;
    const auto parent = table_path / "outdated_parts";
    if (compact || parts.size() == 1)
    {
        ops.emplace_back(zkutil::makeCreateRequest(parent / (compact ? "batch-" : "part-"), toString(), zkutil::CreateMode::PersistentSequential));
        return;
    }
    for (const auto & part : parts)
    {
        OutdatedPartsBatch one{.partition_id = partition_id, .parts = {part}, .min_metadata_version = min_metadata_version};
        ops.emplace_back(zkutil::makeCreateRequest(parent / "part-", one.toString(), zkutil::CreateMode::PersistentSequential));
    }
}

bool OutdatedPartsBatch::useCompactFormat(const StorageSharedMergeTree & storage)
{
    return (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_use_outdated_parts_compact_format];
}

OutdatedPartsBatch OutdatedPartsBatch::parse(const String & value)
{
    OutdatedPartsBatch res;
    ReadBufferFromString in(value);
    in >> FORMAT >> "partition: " >> escape >> res.partition_id >> "\n";
    size_t count = 0;
    in >> "parts: " >> count >> "\n";
    for (size_t i = 0; i < count; ++i)
    {
        Part part;
        in >> escape >> part.name >> "\t" >> part.record_czxid >> "\n";
        res.parts.push_back(std::move(part));
    }
    if (!in.eof())
    {
        Int32 version = 0;
        in >> "metadata_version: " >> version >> "\n";
        res.min_metadata_version = version;
    }
    assertEOF(in);
    return res;
}

String CondemnedPartRecord::toString() const
{
    WriteBufferFromOwnString out;
    out << FORMAT << "partition: " << escape << partition_id << "\n"
        << "record_czxid: " << record_czxid << "\n" << "moved_zxid: " << moved_zxid << "\n";
    return out.str();
}

CondemnedPartRecord CondemnedPartRecord::parse(const String & value)
{
    CondemnedPartRecord res;
    ReadBufferFromString in(value);
    in >> FORMAT >> "partition: " >> escape >> res.partition_id >> "\n";
    in >> "record_czxid: " >> res.record_czxid >> "\n" >> "moved_zxid: " >> res.moved_zxid >> "\n";
    assertEOF(in);
    return res;
}

OutdatedPartsQuorumThread::OutdatedPartsQuorumThread(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (OutdatedPartsQuorumThread)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this] { run(); });
    task->deactivate();
}

void OutdatedPartsQuorumThread::start()
{
    task->activateAndSchedule();
}

void OutdatedPartsQuorumThread::stop()
{
    task->deactivate();
    /// After deactivate(): the task does not run now.
    storage.reported_outdated_parts.set(0);
    cached_stats_for_deduplication_hashes.clear();
    cleanup_failures.clear();
}

void OutdatedPartsQuorumThread::trigger()
{
    task->schedule();
}

void OutdatedPartsQuorumThread::run()
{
    auto component_guard = Coordination::setCurrentComponent("OutdatedPartsQuorumThread::run");
    try
    {
        runImpl();
        noteCleanup("round", true);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to confirm outdated parts");
        noteCleanup("round", false);
    }
    /// The period of the cleanup thread of ReplicatedMergeTree ([推断]: no setting of its own is known).
    const auto settings = storage.getSettings();
    UInt64 delay_ms = (*settings)[MergeTreeSetting::cleanup_delay_period] * 1000;
    if (UInt64 random_add = (*settings)[MergeTreeSetting::cleanup_delay_period_random_add])
        delay_ms += std::uniform_int_distribution<UInt64>(0, random_add * 1000)(thread_local_rng);
    task->scheduleAfter(delay_ms);
}

bool OutdatedPartsQuorumThread::updateInactiveReplicas(const SharedMergeTreeReplicaSet::Snapshot & snapshot, UInt64 session_timeout_ms)
{
    time_t cutoff = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_inactive_replica_cutoff_seconds].totalSeconds();
    if (cutoff == 0)
        cutoff = static_cast<time_t>(2 * session_timeout_ms / 1000);
    const time_t now = time(nullptr);

    std::map<String, Inactivity> still_inactive;
    bool blocked = false;
    for (const auto & replica : snapshot.replicas)
    {
        if (replica.active || !replica.has_host)
            continue;   /// Without `host` the replica is being dropped.

        /// Since when it is inactive: the first time this process saw it inactive in the same activation (`host` is set by
        /// every activation, so another mzxid restarts the time).
        auto it = inactive_replicas.find(replica.name);
        Inactivity inactivity;
        if (it != inactive_replicas.end() && it->second.host_mzxid == replica.host_stat.mzxid)
            inactivity = it->second;
        else
            inactivity = {.since = now, .host_mzxid = replica.host_stat.mzxid};
        still_inactive.emplace(replica.name, inactivity);
        if (now - inactivity.since < cutoff)
        {
            LOG_DEBUG(log, "Replica {} is inactive for {} seconds (cutoff {}): outdated parts are not removed", replica.name, now - inactivity.since, cutoff);
            blocked = true;
        }
    }
    /// Only after a complete read: a failed read keeps the known times.
    inactive_replicas = std::move(still_inactive);
    return !blocked;
}

std::optional<std::map<String, String>> OutdatedPartsQuorumThread::readReplicas(const zkutil::ZooKeeperPtr & zookeeper, int32_t & replicas_version)
{
    /// Fresh: the move checks the version of `replicas` read here.
    auto snapshot = storage.replica_set.get(zookeeper, /*fresh=*/ true);
    replicas_version = snapshot->replicas_version;

    std::map<String, String> result;
    for (const auto & replica : snapshot->replicas)
    {
        if (!replica.active)
            continue;
        if (!replica.has_host)
            throw zkutil::KeeperException::fromPath(Coordination::Error::ZNONODE,
                fs::path(storage.zookeeper_path) / "replicas" / replica.name / "host");
        result.emplace(replica.name, replica.host);
    }
    if (!updateInactiveReplicas(*snapshot, zookeeper->getSessionTimeoutMS()))
        return {};
    return result;
}

void OutdatedPartsQuorumThread::noteCleanup(const String & work, bool ok, const String & detail)
{
    if (ok)
    {
        if (auto it = cleanup_failures.find(work); it != cleanup_failures.end() && it->second.rounds)
        {
            LOG_INFO(log, "Table cleanup '{}' recovered after {} failed rounds", work, it->second.rounds);
            cleanup_failures.erase(it);
        }
        return;
    }
    auto & failure = cleanup_failures[work];
    if (failure.rounds == 0)
        failure.since = time(nullptr);
    ++failure.rounds;
    if (detail.empty())
        LOG_ERROR(log, "Table cleanup '{}' failed {} rounds in a row, since {}", work, failure.rounds, failure.since);
    else
        LOG_ERROR(log, "Table cleanup '{}' failed {} rounds in a row, since {} ({})", work, failure.rounds, failure.since, detail);
}

size_t OutdatedPartsQuorumThread::cleanupUnusedPatches(const zkutil::ZooKeeperPtr & zookeeper, String & missing_example)
{
    if (!(*storage.getSettings())[MergeTreeSetting::remove_unused_patch_parts])
        return 0;
    const fs::path table_path = storage.zookeeper_path;
    const auto referenced = storage.patchesReferencedByActiveMerges();
    for (const auto & patch : storage.getPatchPartsVectorForInternalUsage())
    {
        if (referenced.contains(patch->name))
            continue;   /// A running merge still reads it.
        const String orig = getOriginalPartitionIdOfPatch(patch->info.getPartitionId());
        const Int64 max_data_version = patch->getPatchPartIndex().getMaxDataVersion();

        /// 1. No committing block below the patch version in the original partition (agy M7): a hardware error aborts, a
        /// ZNONODE (the partition was forgotten) means no locks at all.
        Strings locks;
        auto code = zookeeper->tryGetChildren(table_path / "block_numbers" / orig, locks);
        if (code == Coordination::Error::ZOK)
        {
            bool blocked = false;
            for (const auto & lock_name : locks)
                if (lock_name.starts_with("block-")
                    && parse<Int64>(lock_name.c_str() + 6, lock_name.size() - 6) < max_data_version)
                {
                    blocked = true;
                    break;
                }
            if (blocked)
                continue;
        }
        else if (code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(code, table_path / "block_numbers" / orig);

        /// 2. No base part (or intention) below the patch version in the original partition, directly from Keeper. A ZNONODE
        /// here means the original partition is gone: the orphan patch may be removed.
        Strings records;
        code = zookeeper->tryGetChildren(table_path / "parts" / orig, records);
        if (code == Coordination::Error::ZNONODE)
            records.clear();
        else if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, table_path / "parts" / orig);
        bool needed = false;
        for (const auto & name : records)
        {
            const bool intention = MergeMutateIntention::isIntention(name);
            auto info = MergeTreePartInfo::tryParsePartName(
                intention ? name.substr(strlen(MergeMutateIntention::PREFIX)) : name, storage.format_version);
            if (info && !info->isFakeDropRangePart() && info->getDataVersion() < max_data_version)
            {
                needed = true;
                break;
            }
        }
        if (needed)
            continue;

        /// 3. The record is read (value and stat together): a patch locked by an active patch-patch merge intention must not be
        /// removed (agy L3), and its metadata version goes into the batch so an ALTER truncation is not blocked early (agy L3).
        const String patch_partition_id = patch->info.getPartitionId();
        const fs::path partition_path = table_path / "parts" / patch_partition_id;
        String patch_value;
        Coordination::Stat patch_stat;
        if (!zookeeper->tryGet(partition_path / patch->name, patch_value, &patch_stat))
            continue;
        const auto patch_record = StorageSharedMergeTree::PartRecord::parse(patch_value);
        if (!patch_record.locked_by.empty())
            continue;   /// A running patch-patch merge still reads it.
        Coordination::Requests ops;
        ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(partition_path / patch->name, patch_stat.version, patch_stat.czxid));
        ops.emplace_back(zkutil::makeRemoveRequest(partition_path / patch->name, patch_stat.version));
        OutdatedPartsBatch batch{.partition_id = patch_partition_id, .parts = {}, .min_metadata_version = patch_record.metadata_version};
        batch.parts.push_back({.name = patch->name, .record_czxid = patch_stat.czxid});
        batch.addCreateRequests(table_path, OutdatedPartsBatch::useCompactFormat(storage), ops);
        ops.emplace_back(zkutil::makeSetRequest(partition_path, "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "parts", "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));
        Coordination::Responses responses;
        code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
        if (code == Coordination::Error::ZOK)
            LOG_INFO(log, "Removed the unused patch part {} of partition {}", patch->name, orig);
        /// ZBADVERSION / ZNONODE: the patch record changed or was removed meanwhile (a normal race). Any other user error
        /// (ZNOTEMPTY, ZNODEEXISTS, ...) is not normal competition: tryMulti returns only ZOK or a user error, so this throw
        /// is the unexpected-user-error path.
        else if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
            LOG_DEBUG(log, "The unused patch part {} is not removed now: {}", patch->name, code);
        else
            throw zkutil::KeeperException::fromPath(code, partition_path / patch->name);
    }

    /// The patches this replica has not loaded cannot be cleaned by it (the loop above iterates the local patches only). Count
    /// the patch parts of the virtual parts that are not local, so a cleaner that cannot load them is visible: a hint, not a
    /// promise to cover every patch of a stopped virtual-parts update.
    size_t missing = 0;
    for (const auto & [_, partition] : storage.parts_updater.getVirtualParts())
    {
        for (const auto & [name, _] : partition.records)
        {
            if (MergeMutateIntention::isIntention(name))
                continue;
            auto info = MergeTreePartInfo::tryParsePartName(name, storage.format_version);
            if (!info || !info->isPatch() || info->isFakeDropRangePart())
                continue;
            /// Covered by a drop range it is being reduced, not "not loaded" here: counting it would overstate the backlog.
            if (storage.partCoveredByDropRange(*info))
                continue;
            if (!storage.getPartIfExists(name, {MergeTreeDataPartState::Active}))
            {
                if (missing == 0)
                    missing_example = name;
                ++missing;
            }
        }
    }
    return missing;
}

void OutdatedPartsQuorumThread::runImpl()
{
    /// Read-only or not loaded once: nothing of an earlier responsibility is kept (the metric and the hash cache).
    if (storage.is_readonly || !storage.parts_loaded_once)
    {
        storage.reported_outdated_parts.set(0);
        cached_stats_for_deduplication_hashes.clear();
        cleanup_failures.clear();
        return;
    }

    auto zookeeper = storage.getZooKeeper();
    const fs::path table_path = storage.zookeeper_path;
    const auto settings = storage.getSettings();

    /// The cached set says which batches are for this replica and since when the others are inactive. It is only a division of
    /// the work: the decision below reads the replicas from Keeper.
    auto cached_replicas = storage.replica_set.get(zookeeper);
    updateInactiveReplicas(*cached_replicas, zookeeper->getSessionTimeoutMS());
    const Strings active_replicas = cached_replicas->getActive();

    /// The table-wide work (the truncation of the mutations, the unused patches, the old hashes and memo ids) belongs to one
    /// replica: the first by the rendezvous hash of the table over the active replicas, as the batches are divided. When it is
    /// gone, the next one takes over. Two of them for a moment (different cached sets) are safe: every removal checks what it
    /// removes.
    const auto cleaner_rank = SharedMergeTreeReplicaSet::getRendezvousRank(storage.zookeeper_path, active_replicas, storage.replica_name);
    const bool is_table_cleaner = cleaner_rank && *cleaner_rank == 0;
    if (!is_table_cleaner)
    {
        /// The table-wide cleanups belong to the cleaner: their failure counters reset when the role is lost.
        cleanup_failures.erase("mutations");
        cleanup_failures.erase("patches");
        cleanup_failures.erase("hashes");
        cleanup_failures.erase("memo ids");
    }

    /// The batches of this replica -> whether it is the first of its group: the first one counts the parts for the metric. The
    /// confirmation is off when the setting is off, but the metric is still reported (the backlog is what one wants to see then).
    const bool check_enabled = (*settings)[MergeTreeSetting::shared_merge_tree_enable_outdated_parts_check];
    const size_t group_size = std::max<UInt64>(1, (*settings)[MergeTreeSetting::shared_merge_tree_outdated_parts_group_size]);
    std::map<String, bool> own_batches;
    for (const auto & name : zookeeper->getChildren(table_path / "outdated_parts"))
        if (auto rank = SharedMergeTreeReplicaSet::getRendezvousRank(name, active_replicas, storage.replica_name); rank && *rank < group_size)
            own_batches.emplace(name, *rank == 0);

    struct Batch
    {
        String name;
        Coordination::Stat stat;
        std::optional<OutdatedPartsBatch> content;
    };
    std::vector<Batch> batches;
    size_t parts_in_keeper = 0;
    {
        Strings names;
        Strings paths;
        std::vector<bool> counts;
        for (const auto & [name, counts_first] : own_batches)
        {
            names.push_back(name);
            paths.push_back(table_path / "outdated_parts" / name);
            counts.push_back(counts_first);
        }
        auto responses = tryGetInBatches(zookeeper, paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZNONODE)
                continue;
            if (responses[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
            Batch batch{.name = names[i], .stat = responses[i].stat, .content = {}};
            try
            {
                batch.content = OutdatedPartsBatch::parse(responses[i].data);
                /// Only the first of the group counts, the others read but do not count: the metric is the sum over the
                /// replicas, eventually consistent.
                if (counts[i])
                    parts_in_keeper += batch.content->parts.size();
            }
            catch (...)
            {
                /// Not understood: left as it is, never moved.
                tryLogCurrentException(log, "Cannot parse outdated parts batch " + batch.name);
            }
            batches.push_back(std::move(batch));
        }
    }
    storage.reported_outdated_parts.set(static_cast<Int64>(parts_in_keeper));
    if (!is_table_cleaner)
        cached_stats_for_deduplication_hashes.clear();
    if (!is_table_cleaner && (!check_enabled || own_batches.empty()))
        return;

    int32_t replicas_version = 0;
    auto replicas = readReplicas(zookeeper, replicas_version);
    /// The finished mutations are truncated by this thread too (design 5.7), when no inactive replica within the cutoff
    /// blocks it (MergeTreeSettings.cpp:1685-1691).
    if (is_table_cleaner && replicas)
    {
        try
        {
            storage.mutations.truncate(zookeeper);
            noteCleanup("mutations", true);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove finished mutations");
            noteCleanup("mutations", false);
        }
        try
        {
            String missing_example;
            const size_t missing_patches = cleanupUnusedPatches(zookeeper, missing_example);
            String detail;
            if (missing_patches)
                detail = fmt::format("{} patch parts in the virtual parts are not loaded here, e.g. {}", missing_patches, missing_example);
            noteCleanup("patches", missing_patches == 0, detail);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove unused patch parts");
            noteCleanup("patches", false);
        }
    }

    /// The old deduplication hashes and memo ids. Each in its own try: one does not stop the other.
    if (is_table_cleaner)
    {
        try
        {
            ReduceBlockingPartsTask::clearOldDeduplicationHashes(zookeeper, storage, cached_stats_for_deduplication_hashes);
            noteCleanup("hashes", true);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove old deduplication hashes");
            noteCleanup("hashes", false);
        }
        try
        {
            SharedMergeTreeSink::clearOldMemoIds(zookeeper, storage.getWriteBarrier(),
                (*settings)[MergeTreeSetting::shared_merge_tree_memo_ids_remove_timeout_seconds], log);
            noteCleanup("memo ids", true);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove old memo ids");
            noteCleanup("memo ids", false);
        }
    }
    if (!check_enabled)
        return;
    if (!replicas || !replicas->contains(storage.replica_name))
        return;

    const size_t at_once = std::max<UInt64>(1, (*settings)[MergeTreeSetting::shared_merge_tree_max_outdated_parts_to_process_at_once]);

    for (const auto & batch : batches)
    {
        if (!batch.content)
            continue;

        ProfileEvents::increment(ProfileEvents::SharedMergeTreeOutdatedPartsConfirmationInvocations);
        const auto & parts = batch.content->parts;
        std::vector<OutdatedPartQuestion> questions;
        for (const auto & part : parts)
            questions.push_back({.name = part.name, .partition_id = batch.content->partition_id,
                .record_czxid = part.record_czxid, .moved_zxid = batch.stat.czxid});

        /// Not used only if every active replica says so.
        std::vector<bool> confirmed(questions.size(), true);
        for (const auto & [replica, host] : *replicas)
        {
            for (size_t begin = 0; begin < questions.size(); begin += at_once)
            {
                std::vector<OutdatedPartQuestion> chunk(questions.begin() + begin, questions.begin() + std::min(questions.size(), begin + at_once));
                std::vector<OutdatedPartAnswer> answers(chunk.size(), OutdatedPartAnswer::Unknown);
                if (replica == storage.replica_name)
                {
                    for (size_t i = 0; i < chunk.size(); ++i)
                        answers[i] = storage.answerOutdatedPart(chunk[i]);
                }
                else
                {
                    try
                    {
                        answers = SharedMergeTreeOutdatedPartsEndpoint::ask(
                            storage, fs::path(storage.zookeeper_path) / "replicas" / replica, ReplicatedMergeTreeAddress(host), chunk);
                    }
                    catch (...)
                    {
                        /// Timeouts, errors, other protocol versions: nothing is confirmed by this replica.
                        tryLogCurrentException(log, fmt::format("Cannot ask replica {} about outdated parts", replica));
                    }
                }
                for (size_t i = 0; i < chunk.size(); ++i)
                    if (answers[i] != OutdatedPartAnswer::NotUsed)
                        confirmed[begin + i] = false;
            }
        }

        /// The confirmed parts (by name and record instance).
        std::set<std::pair<String, int64_t>> confirmed_parts;
        for (size_t i = 0; i < parts.size(); ++i)
            if (confirmed[i])
                confirmed_parts.emplace(parts[i].name, parts[i].record_czxid);
        if (!confirmed_parts.empty())
            moveToCondemned(zookeeper, batch.name, batch.stat.czxid, replicas_version, confirmed_parts);
    }
}

void OutdatedPartsQuorumThread::moveToCondemned(
    const zkutil::ZooKeeperPtr & zookeeper, const String & batch_name, int64_t batch_czxid, int32_t replicas_version,
    const std::set<std::pair<String, int64_t>> & confirmed)
{
    const fs::path table_path = storage.zookeeper_path;
    const String batch_path = table_path / "outdated_parts" / batch_name;

    /// A part leaves the batch only in the multi that creates its condemned record, or if the record of this very part (the
    /// same record instance) is there already. Every attempt reads the batch again (the same instance) and the condemned
    /// records it would create; a record of the same name of another part keeps that part in the batch.
    for (size_t attempt = 0; attempt < MAX_MOVE_ATTEMPTS; ++attempt)
    {
        Coordination::Stat batch_stat;
        String value;
        if (!zookeeper->tryGet(batch_path, value, &batch_stat) || batch_stat.czxid != batch_czxid)
            return;
        auto batch = OutdatedPartsBatch::parse(value);

        std::vector<size_t> candidates;
        Strings condemned_paths;
        for (size_t i = 0; i < batch.parts.size(); ++i)
        {
            if (confirmed.contains({batch.parts[i].name, batch.parts[i].record_czxid}))
            {
                candidates.push_back(i);
                condemned_paths.push_back(table_path / "condemned_parts" / batch.parts[i].name);
            }
        }
        if (candidates.empty())
            return;

        auto existing = tryGetInBatches(zookeeper, condemned_paths);
        std::set<size_t> leave;   /// Indexes of `batch.parts` that leave the batch.
        std::vector<size_t> to_create;
        for (size_t c = 0; c < candidates.size(); ++c)
        {
            const auto & part = batch.parts[candidates[c]];
            if (existing[c].error == Coordination::Error::ZNONODE)
            {
                to_create.push_back(candidates[c]);
                leave.insert(candidates[c]);
                continue;
            }
            if (existing[c].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(existing[c].error, condemned_paths[c]);
            bool same_part = false;
            try
            {
                same_part = CondemnedPartRecord::parse(existing[c].data).record_czxid == part.record_czxid;
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// Not understood: not this part.
            }
            if (same_part)
                leave.insert(candidates[c]);
            else
                LOG_INFO(log, "Part {} has a condemned record of another instance, it stays outdated for now", part.name);
        }
        if (leave.empty())
            return;

        OutdatedPartsBatch remaining{.partition_id = batch.partition_id, .parts = {}, .min_metadata_version = batch.min_metadata_version};
        for (size_t i = 0; i < batch.parts.size(); ++i)
            if (!leave.contains(i))
                remaining.parts.push_back(batch.parts[i]);

        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCheckRequest(table_path / "replicas", replicas_version));
        if (remaining.parts.empty())
            ops.emplace_back(zkutil::makeRemoveRequest(batch_path, batch_stat.version));
        else
            ops.emplace_back(zkutil::makeSetRequest(batch_path, remaining.toString(), batch_stat.version));
        for (size_t i : to_create)
        {
            CondemnedPartRecord record{.partition_id = batch.partition_id, .record_czxid = batch.parts[i].record_czxid,
                .moved_zxid = batch_czxid};
            ops.emplace_back(zkutil::makeCreateRequest(table_path / "condemned_parts" / batch.parts[i].name, record.toString(),
                zkutil::CreateMode::Persistent));
        }

        ProfileEvents::increment(ProfileEvents::SharedMergeTreeOutdatedPartsConfirmationRequest);
        Coordination::Responses responses;
        auto code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
        if (code == Coordination::Error::ZOK)
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergePartsMovedToCondemned, to_create.size());
            LOG_DEBUG(log, "Moved {} parts of batch {} to condemned parts ({} were there already)", to_create.size(), batch_name,
                leave.size() - to_create.size());
            return;
        }
        /// A record created or the batch changed meanwhile: read everything again. Nothing of a failed multi is applied.
        if (code != Coordination::Error::ZNODEEXISTS && code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
        {
            LOG_DEBUG(log, "Cannot move parts of batch {} to condemned parts: {}", batch_name, code);
            return;
        }
    }
}

}
