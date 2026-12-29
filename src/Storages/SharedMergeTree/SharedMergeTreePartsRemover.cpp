#include <Storages/SharedMergeTree/SharedMergeTreePartsRemover.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/SharedMergeTree/OutdatedPartsQuorumThread.h>
#include <Storages/SharedMergeTree/SharedMergeTreeTableRemoval.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/getKeeperMetadataStorage.h>
#include <Interpreters/Context.h>
#include <Core/ServerSettings.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <limits>
#include <ranges>
#include <tuple>
#include <vector>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeCondemnedPartsKillRequest;
    extern const Event SharedMergeTreeCondemnedPartsLockConflict;
    extern const Event SharedMergeTreeCondemnedPartsRemoved;
    extern const Event SharedMergeTreePartsKillerRuns;
    extern const Event SharedMergeTreePartsKillerMicroseconds;
    extern const Event SharedMergeTreePartsKillerPartsMicroseconds;
    extern const Event SharedMergeTreeSnapshotPartsCleanRequest;
    extern const Event SharedMergeTreeSnapshotPartsRemoved;
    extern const Event SharedMergeTreeSnapshotPartsCleanerRuns;
    extern const Event SharedMergeTreeSnapshotPartsCleanerMicroseconds;
    extern const Event SharedMergeTreeSnapshotPartsCleanerPartsMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace ServerSetting
{
    extern const ServerSettingsNonZeroUInt64 parts_killer_max_condemned_parts_per_batch;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_replicas_for_parts_deletion;
}

namespace
{

String snapshotLockPath(const StorageSharedMergeTree & storage, const String & part_name)
{
    /// Official: /clickhouse/snapshot/{table_uuid}/{part_name} (docs of lightweight snapshots).
    return fs::path("/clickhouse/snapshot") / toString(storage.getStorageID().uuid) / part_name;
}

}

UInt64 CondemnedLeftovers::beginRound()
{
    std::lock_guard lock(mutex);
    return ++round;
}

Strings CondemnedLeftovers::leastRecentlyTried() const
{
    std::vector<std::pair<UInt64, String>> by_round;   /// (last_round, name).
    {
        std::lock_guard lock(mutex);
        by_round.reserve(records.size());
        for (const auto & [name, record] : records)
            by_round.emplace_back(record.last_round, name);
    }
    /// Least recently tried first; a record never tried yet (a restarted replica) comes before the tried ones. Sorted without
    /// the lock: the copy above is the one state of the round.
    std::sort(by_round.begin(), by_round.end(), [](const auto & lhs, const auto & rhs)
    {
        return std::tie(lhs.first, lhs.second) < std::tie(rhs.first, rhs.second);
    });
    Strings names;
    names.reserve(by_round.size());
    for (auto & [_, name] : by_round)
        names.push_back(std::move(name));
    return names;
}

bool CondemnedLeftovers::contains(const String & name) const
{
    std::lock_guard lock(mutex);
    return records.contains(name);
}

void CondemnedLeftovers::markTried(const Strings & names, UInt64 round_)
{
    std::lock_guard lock(mutex);
    for (const auto & name : names)
        if (auto it = records.find(name); it != records.end())
            it->second.last_round = std::max(it->second.last_round, round_);
}

bool CondemnedLeftovers::setBroken(const String & name, UInt64 round_)
{
    std::lock_guard lock(mutex);
    auto & record = records[name];
    record.last_round = std::max(record.last_round, round_);
    if (record.broken)
        return false;
    record.broken = true;
    return true;
}

void CondemnedLeftovers::clearBroken(const String & name)
{
    std::lock_guard lock(mutex);
    if (auto it = records.find(name); it != records.end())
        it->second.broken = false;
}

void CondemnedLeftovers::keep(const String & name, UInt64 round_)
{
    std::lock_guard lock(mutex);
    auto & record = records[name];
    record.last_round = std::max(record.last_round, round_);
    record.broken = false;
}

void CondemnedLeftovers::remove(const String & name)
{
    std::lock_guard lock(mutex);
    records.erase(name);
}

size_t CondemnedLeftovers::brokenCount() const
{
    std::lock_guard lock(mutex);
    return std::ranges::count_if(records, [](const auto & entry) { return entry.second.broken; });
}

void CondemnedLeftovers::clear()
{
    std::lock_guard lock(mutex);
    records.clear();
}

SharedMergeTreePartsRemover::SharedMergeTreePartsRemover(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log(getLogger(storage.getStorageID().getFullTableName() + " (SharedMergeTreePartsRemover)"))
{
}

SharedMergeTreeServerThread::PartJobs SharedMergeTreePartsRemover::collectCondemnedParts()
{
    ProfileEvents::increment(ProfileEvents::SharedMergeTreePartsKillerRuns);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::SharedMergeTreePartsKillerMicroseconds);
    return collect(Kind::Condemned);
}

SharedMergeTreeServerThread::PartJobs SharedMergeTreePartsRemover::collectSnapshotParts()
{
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeSnapshotPartsCleanerRuns);
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::SharedMergeTreeSnapshotPartsCleanerMicroseconds);
    return collect(Kind::Snapshot);
}

/// At most `limit` records ("Bounding the batch keeps the listing and multi-get within the Keeper operation timeout",
/// `parts_killer_max_condemned_parts_per_batch`): Keeper itself bounds the answer of a big listing.
static Strings listCondemnedParts(zkutil::ZooKeeper & zookeeper, const String & parent, size_t total, size_t limit)
{
    if (total <= limit || !zookeeper.isFeatureEnabled(KeeperFeatureFlag::GET_CHILDREN_RECURSIVE))
    {
        Strings names = zookeeper.getChildren(parent);
        if (names.size() > limit)
            names.resize(limit);
        return names;
    }
    /// The records come before the locks under them, so the limit is used by records only.
    Strings names;
    for (const auto & path : zookeeper.listRecursive(parent, static_cast<uint32_t>(std::min<size_t>(limit, std::numeric_limits<uint32_t>::max()))))
        if (fs::path(path).parent_path() == fs::path(parent))
            names.push_back(fs::path(path).filename());
    return names;
}

SharedMergeTreeServerThread::PartJobs SharedMergeTreePartsRemover::collect(Kind kind)
{
    SharedMergeTreeServerThread::PartJobs jobs;
    /// A table that mounts a snapshot never owns part directories: its parts are the directories of the source table, under
    /// another path. Nothing in its own tree may touch a directory (6c design: the whole table is read-only).
    if (storage.isSnapshotMount())
        return jobs;
    /// Read-only or shutting down: nothing is kept of an earlier responsibility.
    if (storage.is_readonly || storage.shutdown_called)
    {
        if (kind == Kind::Condemned)
        {
            storage.condemned_leftovers.clear();
            storage.reported_condemned_parts.set(0);
            storage.reported_broken_condemned_parts.set(0);
        }
        return jobs;
    }
    auto zookeeper = storage.getZooKeeper();
    const String parent = fs::path(storage.zookeeper_path) / (kind == Kind::Condemned ? "condemned_parts" : "snapshot_parts");

    /// At most `shared_merge_tree_max_replicas_for_parts_deletion` replicas of the table: the rendezvous hash of the table
    /// and the replica name (upstream text of `snapshot_cleaner_max_replicas`; the table is its Keeper path, the same on
    /// every replica), over the active replicas read now. The snapshot cleaner has no such setting of its own here, it uses this one.
    const size_t max_replicas = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_replicas_for_parts_deletion];
    if (kind == Kind::Snapshot)
    {
        Coordination::Stat parent_stat;
        if (!zookeeper->exists(parent, &parent_stat) || parent_stat.numChildren == 0)
            return jobs;
        /// Only among the replicas whose server runs the cleaner (`snapshot_cleaner_period` can be 0 on some): they say so by a flag. This
        /// one does run it, whether its flag is there yet or not.
        const Strings active = storage.getActiveReplicas(zookeeper);
        Strings flags;
        for (const auto & replica : active)
            flags.push_back(fs::path(storage.zookeeper_path) / "replicas" / replica / "flags" / REPLICA_FLAG_SNAPSHOT_CLEANER);
        const auto stats = existsInBatches(zookeeper, flags);
        Strings cleaners;
        for (size_t i = 0; i < active.size(); ++i)
            if (stats[i].error == Coordination::Error::ZOK || active[i] == storage.replica_name)
                cleaners.push_back(active[i]);
        const auto rank = SharedMergeTreeReplicaSet::getRendezvousRank(storage.zookeeper_path, cleaners, storage.replica_name);
        if (!rank || *rank >= max_replicas)
            return jobs;
    }
    else
    {
        Strings active = storage.getActiveReplicas(zookeeper);
        const auto rank = SharedMergeTreeReplicaSet::getRendezvousRank(storage.zookeeper_path, active, storage.replica_name);
        if (!rank || *rank >= max_replicas)
        {
            storage.condemned_leftovers.clear();
            storage.reported_condemned_parts.set(0);
            storage.reported_broken_condemned_parts.set(0);
            return jobs;
        }
    }

    const auto & server_settings = storage.getContext()->getServerSettings();
    Strings names;
    size_t total = 0;
    UInt64 round = 0;
    if (kind == Kind::Condemned)
    {
        Coordination::Stat parent_stat;
        zookeeper->exists(parent, &parent_stat);
        total = parent_stat.numChildren;
        round = storage.condemned_leftovers.beginRound();

        const size_t limit = server_settings[ServerSetting::parts_killer_max_condemned_parts_per_batch];
        const Strings old = storage.condemned_leftovers.leastRecentlyTried();

        /// The listing is a prefix in Keeper's own order, longer by the leftovers, so that it has `limit` fresh records, or all
        /// of them. The leftovers themselves are read by name, not by the listing (Keeper has no paged listing).
        constexpr size_t max_listing = std::numeric_limits<uint32_t>::max();   /// The type of the limit in the request.
        const size_t capped = std::min(limit, max_listing);
        const size_t list_limit = capped + std::min(old.size(), max_listing - capped);
        Strings fresh = listCondemnedParts(*zookeeper, parent, total, list_limit);
        std::erase_if(fresh, [&](const String & name) { return storage.condemned_leftovers.contains(name); });

        /// One record in eight of the batch on average; with a small batch, one record every few rounds. The normal records go
        /// first; the slots they do not fill go to the leftovers, so neither side starves.
        const size_t share = limit / 8 + (round % 8 < limit % 8 ? 1 : 0);
        const size_t from_old = std::min(old.size(), std::max(share, limit - std::min(limit, fresh.size())));
        auto take = [](const Strings & source, size_t count) { return Strings(source.begin(), source.begin() + std::min(count, source.size())); };
        const Strings tried = take(old, from_old);
        names = tried;
        const Strings more = take(fresh, limit - from_old);
        names.insert(names.end(), more.begin(), more.end());
        /// Tried in this round, whatever comes of it (not understood, locked, failed): so a record that always fails does not
        /// stay in front of the rotation.
        storage.condemned_leftovers.markTried(tried, round);
    }
    else
    {
        /// A big snapshot that is unlocked leaves many records at once, and those still locked stay for long. So a batch of the same size
        /// as above, each time from where the previous one ended. (Keeper has no paged listing: the names are listed all.)
        names = zookeeper->getChildren(parent);
        const size_t limit = std::max<size_t>(1, server_settings[ServerSetting::parts_killer_max_condemned_parts_per_batch]);
        if (names.size() > limit)
        {
            std::sort(names.begin(), names.end());
            std::rotate(names.begin(), std::ranges::upper_bound(names, storage.snapshot_parts_cursor), names.end());
            names.resize(limit);
            storage.snapshot_parts_cursor = names.back();
        }
    }
    std::sort(names.begin(), names.end());

    Strings paths;
    for (const auto & name : names)
        paths.push_back(fs::path(parent) / name);
    auto responses = tryGetInBatches(zookeeper, paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (responses[i].error == Coordination::Error::ZNONODE)
        {
            if (kind == Kind::Condemned)
                storage.condemned_leftovers.remove(names[i]);   /// Gone already.
            continue;
        }
        if (responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
        CondemnedPartRecord record;
        try
        {
            record = CondemnedPartRecord::parse(responses[i].data);
        }
        catch (...)
        {
            if (kind == Kind::Condemned)
            {
                /// Not understood: left in Keeper, counted as broken, and retried by the rotation.
                if (storage.condemned_leftovers.setBroken(names[i], round))
                    tryLogCurrentException(log, "Cannot parse the record of condemned part " + paths[i]);
            }
            continue;
        }
        if (kind == Kind::Condemned)
            storage.condemned_leftovers.clearBroken(names[i]);   /// Parsed now, whatever the result is.

        /// Every part goes to the pool ("executed from multiple threads"); counted when the pool takes it.
        jobs.push_back([remover = *this, kind, zookeeper, name = names[i], stat = responses[i].stat,
                        value = responses[i].data, record, round]() mutable
        {
            ProfileEventTimeIncrement<Microseconds> part_elapsed(kind == Kind::Condemned
                ? ProfileEvents::SharedMergeTreePartsKillerPartsMicroseconds
                : ProfileEvents::SharedMergeTreeSnapshotPartsCleanerPartsMicroseconds);
            Result result = Result::Failed;
            try
            {
                result = remover.processPart(kind, zookeeper, name, stat, value, record);
            }
            catch (...)
            {
                /// An exception also enters the rotation (a session loss, an unknown outcome): the record is retried like a
                /// locked or failed one instead of leaving the round with no trace of it.
                if (kind == Kind::Condemned)
                    remover.storage.condemned_leftovers.keep(name, round);
                throw;
            }
            if (kind == Kind::Condemned)
            {
                if (result == Result::Removed || result == Result::MovedToSnapshot)
                    remover.storage.condemned_leftovers.remove(name);
                else if (result == Result::Failed || result == Result::Skipped)
                    remover.storage.condemned_leftovers.keep(name, round);   /// Retried by the rotation.
                if (result == Result::Removed)
                    ProfileEvents::increment(ProfileEvents::SharedMergeTreeCondemnedPartsRemoved);
            }
            else if (result == Result::Removed)
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeSnapshotPartsRemoved);
        });
    }

    if (kind == Kind::Condemned)
    {
        storage.reported_condemned_parts.set(total);
        storage.reported_broken_condemned_parts.set(storage.condemned_leftovers.brokenCount());
    }
    return jobs;
}

SharedMergeTreePartsRemover::Result SharedMergeTreePartsRemover::processPart(
    Kind kind, const zkutil::ZooKeeperPtr & zookeeper, const String & name, const Coordination::Stat & listed_stat,
    const String & value, const CondemnedPartRecord & record)
{
    const String record_path = fs::path(storage.zookeeper_path) / (kind == Kind::Condemned ? "condemned_parts" : "snapshot_parts") / name;
    const String lock_path = fs::path(record_path) / "lock";
    const String snapshot_lock = snapshotLockPath(storage, name);

    /// The snapshot cleaner touches only parts whose snapshot lock is gone.
    if (kind == Kind::Snapshot)
    {
        if (zookeeper->exists(snapshot_lock))
            return Result::Skipped;
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeSnapshotPartsCleanRequest);
    }

    /// Take the record (design 3.1, 6.3 item 4).
    const auto barrier = storage.getWriteBarrier();
    auto code = Coordination::Error::ZOK;
    try
    {
        code = tryFencedCreate(zookeeper, barrier, lock_path, storage.replica_name, zkutil::CreateMode::Ephemeral);
    }
    catch (...)
    {
        if (!isTableDroppedException())
            throw;
        return Result::Skipped;   /// Its files go with the table.
    }
    if (code == Coordination::Error::ZNODEEXISTS)
    {
        if (kind == Kind::Condemned)
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeCondemnedPartsLockConflict);
        return Result::Skipped;
    }
    if (code == Coordination::Error::ZNONODE)
        return Result::Skipped;   /// The record is gone.
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, lock_path);
    Coordination::Stat lock_stat;
    if (!zookeeper->exists(lock_path, &lock_stat))
        return Result::Skipped;

    Result result = Result::Failed;
    try
    {
        /// The record under the lock must be the one listed.
        Coordination::Stat record_stat;
        if (!zookeeper->exists(record_path, &record_stat) || record_stat.czxid != listed_stat.czxid || record_stat.version != listed_stat.version)
        {
            releaseLock(zookeeper, lock_path, lock_stat.czxid);
            return Result::Skipped;
        }

        const Coordination::RequestPtr check_record = StorageSharedMergeTree::makeCheckStatRequest(record_path, record_stat.version, record_stat.czxid);
        const Coordination::RequestPtr check_lock = StorageSharedMergeTree::makeCheckStatRequest(lock_path, -1, lock_stat.czxid, zookeeper->getClientID());
        Coordination::Requests removal{zkutil::makeRemoveRequest(lock_path, -1), zkutil::makeRemoveRequest(record_path, record_stat.version)};

        if (kind == Kind::Condemned && zookeeper->exists(snapshot_lock))
        {
            /// Held by a snapshot: the part goes to `snapshot_parts`, for the snapshot cleaner (design 6.3).
            Coordination::Requests ops{zkutil::makeCheckRequest(snapshot_lock, -1), check_record, check_lock};
            ops.insert(ops.end(), removal.begin(), removal.end());
            ops.emplace_back(zkutil::makeCreateRequest(fs::path(storage.zookeeper_path) / "snapshot_parts" / name, value, zkutil::CreateMode::Persistent));
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeCondemnedPartsKillRequest);
            Coordination::Responses responses;
            code = tryFencedMulti(zookeeper, barrier, ops, responses, /*check_session_valid=*/ true);
            if (code == Coordination::Error::ZOK)
            {
                LOG_DEBUG(log, "Part {} is held by a snapshot, moved to snapshot parts", name);
                return Result::MovedToSnapshot;
            }
            if (code == Coordination::Error::ZNODEEXISTS)
                LOG_WARNING(log, "Cannot move part {} to snapshot parts: a record of this name is there already", name);
            else
                LOG_DEBUG(log, "Cannot move part {} to snapshot parts: {}", name, code);
        }
        else
        {
            Coordination::Requests checks;
            zkutil::addCheckNotExistsRequest(checks, *zookeeper, snapshot_lock);
            checks.push_back(check_record);
            checks.push_back(check_lock);
            result = removeDirectory(zookeeper, name, record, checks, removal);
            if (result == Result::Removed)
                return result;
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remove part " + name);
    }
    releaseLock(zookeeper, lock_path, lock_stat.czxid);
    return result;
}

SharedMergeTreePartsRemover::Result SharedMergeTreePartsRemover::removeDirectory(
    const zkutil::ZooKeeperPtr & zookeeper, const String & name, const CondemnedPartRecord & record,
    const Coordination::Requests & checks, const Coordination::Requests & removal)
{
    auto disk = storage.getSharedDisk();
    auto metadata = disk->getMetadataStorage();
    const auto * keeper_metadata = getKeeperMetadataStorage(disk);
    if (!keeper_metadata)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The shared disk of a SharedMergeTree table is not a Keeper disk");
    const String dir = fs::path(storage.getRelativeDataPath()) / name;
    const String dir_node = keeper_metadata->keeperPath(dir);

    auto send = [&](const MetadataTransactionPtr & transaction, const Coordination::Requests & requests)
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeCondemnedPartsKillRequest);
        TransactionCommitOptionsVariant options = MetaInKeeperCommitOptions<zkutil::ZooKeeper>{
            .need_rollback_blobs = false,
            .may_retry = false,
            .zookeeper = zookeeper.get(),
            .additional_requests = requests,
        };
        return getKeeperOutcome(transaction->tryCommit(options));
    };

    Coordination::Requests last = checks;
    last.insert(last.end(), removal.begin(), removal.end());

    Coordination::Stat dir_stat;
    if (!zookeeper->exists(dir_node, &dir_stat) || dir_stat.czxid > record.record_czxid)
    {
        /// No directory, or a newer one of the same name (the partition was forgotten and written again): only the record goes.
        if (dir_stat.czxid > record.record_czxid)
            LOG_INFO(log, "Directory of part {} is newer than the part, it is kept", name);
        Coordination::Responses responses;
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeCondemnedPartsKillRequest);
        auto code = zookeeper->tryMulti(last, responses, /*check_session_valid=*/ true);
        return code == Coordination::Error::ZOK ? Result::Removed : Result::Failed;
    }

    /// The whole directory in one multi. The transaction stages the nodes from Keeper itself (not from the cache of the disk)
    /// and checks them as it read them; the directory read after that must be the instance compared above (otherwise the multi
    /// fails, or it is a newer one and nothing is sent).
    auto try_whole = [&]() -> std::optional<Coordination::Error>
    {
        auto transaction = metadata->createTransaction();
        transaction->removeRecursive(dir, {});
        Coordination::Stat staged_stat;
        if (!zookeeper->exists(dir_node, &staged_stat) || staged_stat.czxid != dir_stat.czxid)
            return {};
        return send(transaction, last).code;
    };
    auto code = try_whole();
    if (!code)
        return Result::Failed;
    if (*code == Coordination::Error::ZOK)
        return Result::Removed;
    if (*code != Coordination::Error::ZBADARGUMENTS)
    {
        LOG_DEBUG(log, "Cannot remove part {}: {}", name, *code);
        return Result::Failed;
    }

    /// Too big for one multi: the entries in batches (design 6.3 item 4). Every batch checks the same record, the own lock
    /// (its session too), the snapshot lock and the directory instance, and every node it removes as read: a batch that was
    /// applied although its answer was lost cannot be applied again, and an old batch that lands late fails. So any answer but
    /// OK ends this part for this round; the next round lists what is left from Keeper (nothing removed twice).
    std::vector<std::pair<String, bool>> entries;
    keeper_metadata->listSubtreePostOrder(dir, entries);
    Coordination::Requests middle = checks;
    middle.push_back(StorageSharedMergeTree::makeCheckStatRequest(dir_node, -1, dir_stat.czxid));

    const size_t batch_size = getDiskRemovalBatchSize(*zookeeper, dir_node.size(), entries.size() / 2);
    LOG_INFO(log, "Part {} is too big for one multi, removing {} files in batches of {}", name, entries.size(), batch_size);
    const auto batches = removeDiskEntriesInBatches(
        *metadata, entries, batch_size, [&](const MetadataTransactionPtr & transaction) { return send(transaction, middle); });
    if (batches.code != Coordination::Error::ZOK)
    {
        LOG_WARNING(log, "Batch of files of part {} not removed or not known to be removed ({}); the record stays, the rest is "
            "listed again by the next round", name, batches.code);
        return Result::Failed;
    }

    code = try_whole();
    if (code && *code == Coordination::Error::ZOK)
        return Result::Removed;
    return Result::Failed;
}

void SharedMergeTreePartsRemover::releaseLock(const zkutil::ZooKeeperPtr & zookeeper, const String & lock_path, int64_t lock_czxid)
{
    try
    {
        Coordination::Requests ops{StorageSharedMergeTree::makeCheckStatRequest(lock_path, -1, lock_czxid), zkutil::makeRemoveRequest(lock_path, -1)};
        Coordination::Responses responses;
        zookeeper->tryMulti(ops, responses);
    }
    catch (...)
    {
        /// The lock is ephemeral: it goes with the session.
        tryLogCurrentException(log, "Cannot release " + lock_path);
    }
}

}
