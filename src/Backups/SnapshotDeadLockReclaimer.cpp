#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/SnapshotDeadLockReclaimer.h>

#include <Backups/SnapshotCommon.h>
#include <Backups/SnapshotMountCleanup.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/scope_guard_safe.h>
#include <Core/ServerSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/StorageID.h>

namespace ProfileEvents
{
    extern const Event SharedMergeTreeSnapshotDeadLocksReclaimed;
}

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsUInt64 snapshot_cleaner_period;
}

SnapshotDeadLockReclaimer::SnapshotDeadLockReclaimer(ContextPtr global_context)
    : context(std::move(global_context))
    , log(getLogger("SnapshotDeadLockReclaimer"))
{
}

SnapshotDeadLockReclaimer::~SnapshotDeadLockReclaimer() = default;

void SnapshotDeadLockReclaimer::start()
{
    if (started.exchange(true))
        return;
    task = context->getSchedulePool()->createTask(StorageID::createEmpty(), "SnapshotDeadLockReclaimer", [this] { run(); });
    task->activateAndSchedule();
    LOG_DEBUG(log, "Started");
}

void SnapshotDeadLockReclaimer::shutdown()
{
    if (!started.exchange(false))
        return;
    if (task)
        task->deactivate();
}

void SnapshotDeadLockReclaimer::scheduleAfterRun()
{
    /// `snapshot_cleaner_period` is reused as the cadence (self-defined: no dedicated setting is introduced; the scan is cheap
    /// and idempotent). A value of 0 disables the reclaimer exactly as it disables the snapshot cleaner: `run()` returns
    /// without scanning and this short re-check re-arms it if the period is turned back on.
    UInt64 period_ms = context->getServerSettings()[ServerSetting::snapshot_cleaner_period].value * 1000;
    if (period_ms == 0)
        period_ms = 1000;
    task->scheduleAfter(period_ms);
}

void SnapshotDeadLockReclaimer::run()
{
    auto component_guard = Coordination::setCurrentComponent("SnapshotDeadLockReclaimer");
    SCOPE_EXIT({ scheduleAfterRun(); });

    /// A zero period disables the reclaimer (as it disables the snapshot cleaner): no Keeper I/O, and in particular no
    /// eager creation of `/clickhouse/snapshot` (agy P1.8: the service directories must stay lazily created by the real write
    /// paths). `scheduleAfterRun` re-arms with a short re-check when the period is turned back on.
    if (context->getServerSettings()[ServerSetting::snapshot_cleaner_period].value == 0)
        return;

    try
    {
        auto zookeeper = context->getZooKeeper();
        const String root = std::string(SNAPSHOT_ROOT_PATH);

        /// The reclaimer is a write path: first touch creates the service directories (design 3.3).
        for (const String & path : {root,
                                    root + "/" + std::string(SNAPSHOT_IN_PROGRESS_NAME),
                                    root + "/" + std::string(SNAPSHOT_COMMITTED_NAME)})
        {
            const auto init_code = zookeeper->tryCreate(path, "", zkutil::CreateMode::Persistent);
            if (init_code != Coordination::Error::ZOK && init_code != Coordination::Error::ZNODEEXISTS)
                throw zkutil::KeeperException::fromPath(init_code, path);
        }

        Strings top;
        const auto top_code = zookeeper->tryGetChildren(root, top);
        if (top_code == Coordination::Error::ZNONODE)
            return;   /// Nothing was ever written.
        if (top_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(top_code, root);

        /// One listing of the service directories drives the policy decision (design 4.6); the delete multi still adds a
        /// live `checkNotExists` per child, which is the authoritative fence against a commit that lands meanwhile. Only a
        /// missing directory is "empty"; any other read error aborts this round (it must not be mistaken for an empty set).
        Strings committed_children;
        Strings in_progress_children;
        const String committed_dir = root + "/" + std::string(SNAPSHOT_COMMITTED_NAME);
        const String in_progress_dir = root + "/" + std::string(SNAPSHOT_IN_PROGRESS_NAME);
        const auto committed_code = zookeeper->tryGetChildren(committed_dir, committed_children);
        if (committed_code == Coordination::Error::ZNONODE)
            committed_children.clear();
        else if (committed_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(committed_code, committed_dir);
        const auto in_progress_code = zookeeper->tryGetChildren(in_progress_dir, in_progress_children);
        if (in_progress_code == Coordination::Error::ZNONODE)
            in_progress_children.clear();
        else if (in_progress_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(in_progress_code, in_progress_dir);

        /// The pins of the mounted tables that do not exist any more; the scan below then removes their holders.
        for (const String & snapshot_id : committed_children)
            if (isValidSnapshotId(snapshot_id))
                removeStaleSnapshotMountPins(zookeeper, snapshot_id, log);

        for (const String & table_uuid : top)
        {
            if (isSnapshotServiceNode(table_uuid))
                continue;
            if (!isValidTableUUIDString(table_uuid))
            {
                LOG_WARNING(log, "Unknown child '{}' under {} (not a table UUID); leaving it alone", table_uuid, root);
                continue;
            }

            const String table_root = root + "/" + table_uuid;
            Strings parts;
            const auto parts_code = zookeeper->tryGetChildren(table_root, parts);
            if (parts_code == Coordination::Error::ZNONODE)
                continue;
            if (parts_code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(parts_code, table_root);

            /// An empty `{table_uuid}` directory (an unlock removed its last part parent and crashed) is removed now
            /// (design 4.6); ZNOTEMPTY/ZNONODE are tolerable races.
            if (parts.empty())
            {
                zookeeper->tryRemove(table_root);
                continue;
            }

            for (const String & part : parts)
            {
                const String parent_path = table_root + "/" + part;
                Strings children;
                const auto children_code = zookeeper->tryGetChildren(parent_path, children);
                if (children_code == Coordination::Error::ZNONODE)
                    continue;
                if (children_code != Coordination::Error::ZOK)
                {
                    LOG_WARNING(log, "Cannot read {}: {}", parent_path, children_code);
                    continue;
                }

                if (children.empty())
                {
                    removeEmptySnapshotLockParent(zookeeper, parent_path, table_root);
                    continue;
                }

                /// Pre-validate every child before deleting anything (design 4.6, agy P1.2): an unknown id or an unparseable
                /// record degrades the whole parent and leaves all its children alone — never delete half of a damaged parent.
                const auto lock_children = readSnapshotLockChildren(zookeeper, parent_path, children);
                if (!lock_children)
                {
                    LOG_WARNING(log, "Unknown or malformed child under {}; leaving the whole part alone", parent_path);
                    continue;
                }

                bool removed = false;
                for (const auto & child : *lock_children)
                {
                    const String child_path = parent_path + "/" + child.name;
                    if (child.holder)
                    {
                        if (removeOrphanSnapshotMountHolder(zookeeper, child_path, *child.holder, child.version)
                            == SnapshotMountHolderRemoval::Removed)
                        {
                            LOG_INFO(log, "Removed {}: its mounted table does not exist", child_path);
                            removed = true;
                        }
                        continue;
                    }

                    const auto decision = computeReclaimLockChildDecision(child.name, committed_children, in_progress_children);
                    if (decision != ReclaimLockChildDecision::Reclaim)
                        continue;

                    Coordination::Requests ops;
                    Coordination::Responses responses;
                    zkutil::addCheckNotExistsRequest(ops, *zookeeper, snapshotCommittedPath(child.name));
                    zkutil::addCheckNotExistsRequest(ops, *zookeeper, snapshotInProgressPath(child.name));
                    ops.emplace_back(zkutil::makeRemoveRequest(child_path, child.version));

                    const auto code = zookeeper->tryMulti(ops, responses);
                    if (code == Coordination::Error::ZOK)
                    {
                        ProfileEvents::increment(ProfileEvents::SharedMergeTreeSnapshotDeadLocksReclaimed);
                        removed = true;
                    }
                    /// ZNONODE (unlocked meanwhile), ZBADVERSION (rewritten) and ZNODEEXISTS from the check (now held):
                    /// leave it for the next round.
                }
                if (removed)
                    removeEmptySnapshotLockParent(zookeeper, parent_path, table_root);
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot reclaim dead snapshot locks");
    }
}

}

#endif
