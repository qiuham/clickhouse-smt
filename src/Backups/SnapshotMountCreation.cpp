#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/SnapshotMountCreation.h>

#include <Backups/SnapshotMountCleanup.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Storages/SharedMergeTree/KeeperMultiRead.h>
#include <Storages/StorageSharedMergeTree.h>

#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_RESTORE_TABLE;
}

namespace FailPoints
{
    extern const char smt_snapshot_mount_pause_between_holder_batches[];
}

SnapshotMountHolders::SnapshotMountHolders(
    zkutil::ZooKeeperPtr zookeeper_, std::function<zkutil::ZooKeeperPtr()> get_live_zookeeper_, SnapshotMountHolder mount_,
    String source_table_uuid_, int64_t committed_czxid_, LoggerPtr log_)
    : zookeeper(std::move(zookeeper_))
    , get_live_zookeeper(std::move(get_live_zookeeper_))
    , mount(std::move(mount_))
    , source_table_uuid(std::move(source_table_uuid_))
    , committed_czxid(committed_czxid_)
    , log(std::move(log_))
    , committed_path(snapshotCommittedPath(mount.snapshot_id))
    , guard_path(snapshotMountGuardPath(mount.mount_id))
{
}

SnapshotMountHolders::~SnapshotMountHolders()
{
    if (released)
        return;
    try
    {
        /// The guard first: a batch that is still on its way fails then, and the listing of the holders is complete.
        auto live_zookeeper = get_live_zookeeper();
        removeGuard(live_zookeeper);
        removeSnapshotMountHolders(live_zookeeper, source_table_uuid, mount, log);
    }
    catch (...)
    {
        tryLogCurrentException(log,
            "Cannot remove what is left of the failed mount " + mount.mount_id + ", the cleanup of the snapshot locks will", LogsLevel::warning);
    }
}

void SnapshotMountHolders::addChecks(Coordination::Requests & ops) const
{
    chassert(ops.empty());
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(committed_path, /*version=*/ -1, committed_czxid));
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(guard_path, /*version=*/ -1, /*czxid=*/ -1, zookeeper->getClientID()));
}

void SnapshotMountHolders::addRemoveGuardRequest(Coordination::Requests & ops) const
{
    ops.emplace_back(zkutil::makeRemoveRequest(guard_path, -1));
}

void SnapshotMountHolders::throwSnapshotIsGone() const
{
    throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
        "Snapshot {} was unlocked or created again while its parts were being mounted", mount.snapshot_id);
}

void SnapshotMountHolders::throwGuardIsLost() const
{
    throw zkutil::KeeperException::fromMessage(Coordination::Error::ZSESSIONEXPIRED, "The guard " + guard_path + " of the mount is gone");
}

bool SnapshotMountHolders::removeGuard(const zkutil::ZooKeeperPtr & live_zookeeper) const
{
    const auto code = live_zookeeper->tryRemove(guard_path);
    if (code == Coordination::Error::ZOK)
        return true;
    if (code == Coordination::Error::ZNONODE)
        return false;
    throw zkutil::KeeperException::fromPath(code, guard_path);
}

void SnapshotMountHolders::create(const Strings & part_names, const std::function<void()> & check_cancelled)
{
    /// The directory of the guards is never removed, like the other service nodes.
    const String root = std::string(SNAPSHOT_ROOT_PATH);
    for (const String & path : {root, root + "/" + std::string(SNAPSHOT_MOUNT_CREATING_NAME)})
    {
        const auto code = zookeeper->tryCreate(path, "", zkutil::CreateMode::Persistent);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException::fromPath(code, path);
    }
    zookeeper->create(guard_path, serializeSnapshotMountGuard({mount.snapshot_id}), zkutil::CreateMode::Ephemeral);
    createHolders(part_names, check_cancelled);
}

void SnapshotMountHolders::createHolders(const Strings & part_names, const std::function<void()> & check_cancelled)
{
    const size_t max_batch_bytes = getSnapshotMountBatchBytes(*zookeeper);
    const String holder_name = snapshotMountHolderName(mount.mount_id);
    const String holder_data = serializeSnapshotMountHolder(mount);

    for (size_t begin = 0; begin < part_names.size();)
    {
        check_cancelled();

        Coordination::Requests ops;
        Coordination::Responses responses;
        addChecks(ops);
        const size_t checks_size = ops.size();
        size_t bytes = 0;
        size_t end = begin;
        for (; end < part_names.size() && bytes < max_batch_bytes; ++end)
        {
            const String lock_path = snapshotLockChildPath(source_table_uuid, part_names[end], mount.snapshot_id);
            const String holder_path = snapshotLockParentPath(source_table_uuid, part_names[end]) + "/" + holder_name;
            ops.emplace_back(zkutil::makeCheckRequest(lock_path, -1));
            ops.emplace_back(zkutil::makeCreateRequest(holder_path, holder_data, zkutil::CreateMode::Persistent));
            bytes += estimateSnapshotMountRequestBytes(lock_path.size())
                + estimateSnapshotMountRequestBytes(holder_path.size() + holder_data.size());
        }

        const auto code = zookeeper->tryMulti(ops, responses);
        if (code != Coordination::Error::ZOK)
        {
            const size_t failed = zkutil::getFailedOpIndex(code, responses);
            if (failed == COMMITTED_CHECK_INDEX)
                throwSnapshotIsGone();
            if (failed == GUARD_CHECK_INDEX)
                throwGuardIsLost();
            if (code != Coordination::Error::ZNONODE)
                zkutil::KeeperMultiException::check(code, ops, responses);

            /// A lock is gone. Name the parts of this batch without it, not only the first one.
            Strings locks;
            for (size_t i = begin; i < end; ++i)
                locks.push_back(snapshotLockChildPath(source_table_uuid, part_names[i], mount.snapshot_id));
            const auto stats = existsInBatches(zookeeper, locks);
            constexpr size_t max_shown = 10;
            Strings unlocked{part_names[begin + (failed - checks_size) / 2]};
            for (size_t i = 0; i < locks.size() && unlocked.size() < max_shown; ++i)
                if (stats[i].error == Coordination::Error::ZNONODE && part_names[begin + i] != unlocked.front())
                    unlocked.push_back(part_names[begin + i]);
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "Parts of the source table are not locked by snapshot {} any more, they cannot be mounted: {}",
                mount.snapshot_id, fmt::join(unlocked, ", "));
        }

        begin = end;
        if (begin < part_names.size())
            FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_mount_pause_between_holder_batches);
    }
}

}

#endif
