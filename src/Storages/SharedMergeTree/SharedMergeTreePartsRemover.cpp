#include <Storages/SharedMergeTree/SharedMergeTreePartsRemover.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/SharedMergeTree/OutdatedPartsQuorumThread.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Interpreters/Context.h>
#include <Core/ServerSettings.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <limits>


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
    extern const ServerSettingsUInt64 keeper_multiread_batch_size;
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
    if (storage.is_readonly)
        return jobs;
    auto zookeeper = storage.getZooKeeper();
    const String parent = fs::path(storage.zookeeper_path) / (kind == Kind::Condemned ? "condemned_parts" : "snapshot_parts");

    if (kind == Kind::Condemned)
    {
        /// At most `shared_merge_tree_max_replicas_for_parts_deletion` replicas of the table: the rendezvous hash of the table
        /// and the replica name (upstream text of `snapshot_cleaner_max_replicas`; the table is its Keeper path, the same on
        /// every replica), over the active replicas read now.
        const size_t max_replicas = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_replicas_for_parts_deletion];
        Strings active = storage.getActiveReplicas(zookeeper);
        std::vector<std::pair<UInt64, String>> ranked;
        for (const auto & replica : active)
            ranked.emplace_back(sipHash64(storage.zookeeper_path + "/" + replica), replica);
        std::sort(ranked.begin(), ranked.end(), std::greater<>());
        bool participates = false;
        for (size_t i = 0; i < std::min(max_replicas, ranked.size()); ++i)
            participates |= ranked[i].second == storage.replica_name;
        if (!participates)
            return jobs;
    }

    const auto & server_settings = storage.getContext()->getServerSettings();
    Strings names;
    size_t total = 0;
    if (kind == Kind::Condemned)
    {
        Coordination::Stat parent_stat;
        zookeeper->exists(parent, &parent_stat);
        total = parent_stat.numChildren;
        names = listCondemnedParts(*zookeeper, parent, total, server_settings[ServerSetting::parts_killer_max_condemned_parts_per_batch]);
    }
    else
        names = zookeeper->getChildren(parent);
    std::sort(names.begin(), names.end());
    size_t read_batch = server_settings[ServerSetting::keeper_multiread_batch_size];
    if (read_batch == 0)
        read_batch = std::max<size_t>(1, names.size());

    size_t broken = 0;
    for (size_t begin = 0; begin < names.size(); begin += read_batch)
    {
        Strings paths;
        for (size_t i = begin; i < std::min(names.size(), begin + read_batch); ++i)
            paths.push_back(fs::path(parent) / names[i]);
        auto responses = zookeeper->tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZNONODE)
                continue;
            if (responses[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
            CondemnedPartRecord record;
            try
            {
                record = CondemnedPartRecord::parse(responses[i].data);
            }
            catch (...)
            {
                /// Not understood: counted and left as it is.
                ++broken;
                tryLogCurrentException(log, "Cannot parse the record of part " + names[begin + i]);
                continue;
            }

            /// Every part goes to the pool ("executed from multiple threads"); counted when the pool takes it.
            jobs.push_back([remover = *this, kind, zookeeper, name = names[begin + i], stat = responses[i].stat,
                            value = responses[i].data, record]() mutable
            {
                ProfileEventTimeIncrement<Microseconds> part_elapsed(kind == Kind::Condemned
                    ? ProfileEvents::SharedMergeTreePartsKillerPartsMicroseconds
                    : ProfileEvents::SharedMergeTreeSnapshotPartsCleanerPartsMicroseconds);
                if (remover.processPart(kind, zookeeper, name, stat, value, record) == Result::Removed)
                    ProfileEvents::increment(kind == Kind::Condemned
                        ? ProfileEvents::SharedMergeTreeCondemnedPartsRemoved
                        : ProfileEvents::SharedMergeTreeSnapshotPartsRemoved);
            });
        }
    }

    if (kind == Kind::Condemned)
    {
        storage.reported_condemned_parts.set(total);
        storage.reported_broken_condemned_parts.set(broken);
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
    auto code = zookeeper->tryCreate(lock_path, storage.replica_name, zkutil::CreateMode::Ephemeral);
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
            code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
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
    const auto * keeper_metadata = dynamic_cast<const MetadataStorageFromKeeper *>(metadata.get());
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
        return getKeeperOutcome(transaction->tryCommit(options)).code;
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
        return send(transaction, last);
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

    size_t batch_size = std::max<size_t>(1, entries.size() / 2);
    if (UInt64 limit = zookeeper->getArgs().max_request_size)
    {
        /// Estimated from the request bytes: a check, a removal and a queue entry per file.
        size_t bytes_per_entry = 256 + 3 * dir_node.size();
        batch_size = std::min(batch_size, std::max<size_t>(1, limit / 2 / bytes_per_entry));
    }
    LOG_INFO(log, "Part {} is too big for one multi, removing {} files in batches of {}", name, entries.size(), batch_size);

    size_t done = 0;
    while (done < entries.size())
    {
        const size_t end = std::min(entries.size(), done + batch_size);
        auto transaction = metadata->createTransaction();
        for (size_t i = done; i < end; ++i)
        {
            if (entries[i].second)
                transaction->removeRecursive(entries[i].first, {});   /// Empty by now; nothing if it is gone.
            else
                transaction->unlinkFile(entries[i].first, /*if_exists=*/ true, /*should_remove_objects=*/ true);
        }
        auto batch_code = send(transaction, middle);
        if (batch_code == Coordination::Error::ZOK)
        {
            done = end;
            continue;
        }
        if (batch_code == Coordination::Error::ZBADARGUMENTS && batch_size > 1)
        {
            batch_size = std::max<size_t>(1, batch_size / 2);
            continue;
        }
        LOG_WARNING(log, "Batch of files of part {} not removed or not known to be removed ({}); the record stays, the rest is "
            "listed again by the next round", name, batch_code);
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
