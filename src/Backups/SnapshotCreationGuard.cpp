#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/SnapshotCreationGuard.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Interpreters/ProcessList.h>
#include <Storages/StorageSharedMergeTree.h>

#include <chrono>
#include <thread>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

String snapshotInProgressPath(const String & snapshot_id)
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_IN_PROGRESS_NAME) + "/" + snapshot_id;
}

String snapshotCommittedRoot()
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_COMMITTED_NAME);
}

String snapshotCommitMutexPath()
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_COMMIT_MUTEX_NAME);
}

}

SnapshotCreationGuard::SnapshotCreationGuard(
    zkutil::ZooKeeperPtr zookeeper_, const String & snapshot_id_, UInt64 max_held_snapshots_, QueryStatusPtr process_list_element_)
    : zookeeper(std::move(zookeeper_))
    , snapshot_id(snapshot_id_)
    , max_held_snapshots(max_held_snapshots_)
    , process_list_element(std::move(process_list_element_))
    , log(getLogger("SnapshotCreationGuard"))
{
    lazyInitialize();

    /// Stage 1: the "creation in progress" marker, written before any part lock. (The optional lock-free `max_held_snapshots`
    /// precheck of design 4.1 is deliberately left out: the authoritative check runs under the commit mutex in
    /// `checkMaxHeldSnapshots`, which is the path the tests exercise.)
    const String in_progress_path = snapshotInProgressPath(snapshot_id);
    const String committed_path = snapshotCommittedRoot() + "/" + snapshot_id;
    const auto code = zookeeper->tryCreate(in_progress_path, "", zkutil::CreateMode::Ephemeral);
    if (code == Coordination::Error::ZNODEEXISTS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Snapshot {} is already being created", snapshot_id);
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, in_progress_path);

    /// The authoritative duplicate-id check, AFTER our in_progress reservation (agy round 3): between the entry check and this
    /// reservation, another creator could have committed the same id and removed its in_progress marker. Once WE hold the
    /// in_progress marker no other creator can commit this id (their commit multi checks the in_progress owner), so checking
    /// the committed marker now closes the race: if it is there, we remove our fresh reservation and fail.
    if (zookeeper->exists(committed_path))
    {
        zookeeper->tryRemove(in_progress_path);
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Snapshot {} already exists; unlock it before creating another one", snapshot_id);
    }
}

SnapshotCreationGuard::~SnapshotCreationGuard()
{
    if (armed.load(std::memory_order_acquire))
        rollback();
}

void SnapshotCreationGuard::lazyInitialize()
{
    const String root = std::string(SNAPSHOT_ROOT_PATH);
    for (const String & path : {root,
                                root + "/" + std::string(SNAPSHOT_IN_PROGRESS_NAME),
                                root + "/" + std::string(SNAPSHOT_COMMITTED_NAME)})
    {
        const auto code = zookeeper->tryCreate(path, "", zkutil::CreateMode::Persistent);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException::fromPath(code, path);
    }
}

void SnapshotCreationGuard::recordLock(SnapshotWrittenLock && lock)
{
    std::lock_guard guard(written_mutex);
    written.emplace_back(std::move(lock));
}

void SnapshotCreationGuard::acquireCommitMutex()
{
    const String mutex_path = snapshotCommitMutexPath();
    for (;;)
    {
        /// The strict serialization with a concurrent last-replica DROP (design 4.7) means the wait can last as long as a
        /// whole table removal; it is bounded only by the query cancellation and the Keeper session. Never bypass the mutex.
        if (process_list_element && !process_list_element->checkTimeLimitSoft())
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Cancelled while waiting for the snapshot commit mutex");
        if (zookeeper->expired())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The Keeper session expired while waiting for the snapshot commit mutex");

        const auto code = zookeeper->tryCreate(mutex_path, "", zkutil::CreateMode::Ephemeral);
        if (code == Coordination::Error::ZOK)
        {
            owns_mutex.store(true, std::memory_order_release);
            return;
        }
        if (code == Coordination::Error::ZNODEEXISTS)
        {
            /// Held by a concurrent snapshot commit or a last-replica DROP. The ephemeral node vanishes when its session
            /// ends, so a short wait and a retry cannot spin forever on a live holder.
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            continue;
        }
        throw zkutil::KeeperException::fromPath(code, mutex_path);
    }
}

void SnapshotCreationGuard::revalidateAll()
{
    std::vector<SnapshotWrittenLock> locks;
    {
        std::lock_guard guard(written_mutex);
        locks = written;
    }
    for (const auto & lock : locks)
        lock.table->revalidateSnapshotLock(lock, zookeeper);
}

void SnapshotCreationGuard::checkMaxHeldSnapshots()
{
    if (max_held_snapshots == 0)
        return;
    Strings children;
    const auto code = zookeeper->tryGetChildren(snapshotCommittedRoot(), children);
    if (code == Coordination::Error::ZNONODE)
        return;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, snapshotCommittedRoot());
    if (children.size() >= max_held_snapshots)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The number of held snapshots has reached the limit ({}); unlock a snapshot before creating another one",
            max_held_snapshots);
}

SnapshotCommitOutcome SnapshotCreationGuard::commit(const String & info)
{
    const String committed_path = snapshotCommittedRoot() + "/" + snapshot_id;
    const String in_progress_path = snapshotInProgressPath(snapshot_id);
    const String mutex_path = snapshotCommitMutexPath();

    Coordination::Requests ops;
    /// The commit must run with the mutex it still owns, and the in-progress marker must still be ours: a session loss
    /// (or a reconnect that adopted a foreign node) fails the CheckStat and no committed marker is written.
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(mutex_path, -1, -1, zookeeper->getClientID()));
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(in_progress_path, -1, -1, zookeeper->getClientID()));
    ops.emplace_back(zkutil::makeCreateRequest(committed_path, serializeSnapshotCommitRecord(info), zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeRemoveRequest(in_progress_path, -1));
    ops.emplace_back(zkutil::makeRemoveRequest(mutex_path, -1));

    Coordination::Responses responses;
    Coordination::Error code = Coordination::Error::ZOK;
    try
    {
        code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    }
    catch (...)
    {
        /// A connection / session loss: the multi may have applied with only the reply lost. Re-read to prove the outcome.
        return proveCommitOutcome();
    }

    if (code == Coordination::Error::ZOK)
    {
        disarm();
        return SnapshotCommitOutcome::Committed;
    }

    /// A definite user error (ZNODEEXISTS, ZBADVERSION, ZNONODE, ...): the atomic multi did not apply. Never disarm and never
    /// treat an existing committed marker of a duplicate id as our own. Record the definite failure so the rollback deletes
    /// this guard's (now orphaned) locks without the committed fence.
    commit_definitely_failed.store(true, std::memory_order_release);
    return SnapshotCommitOutcome::DefinitelyFailed;
}

SnapshotCommitOutcome SnapshotCreationGuard::proveCommitOutcome()
{
    const String committed_path = snapshotCommittedRoot() + "/" + snapshot_id;
    const String in_progress_path = snapshotInProgressPath(snapshot_id);

    bool committed_exists = false;
    bool in_progress_exists = false;
    try
    {
        committed_exists = zookeeper->exists(committed_path);
        in_progress_exists = zookeeper->exists(in_progress_path);
    }
    catch (...)
    {
        /// The re-read itself failed: nothing can be proven.
        return SnapshotCommitOutcome::Unknown;
    }

    if (!zookeeper->expired())
    {
        /// The committed marker can only be created by the multi that also removed its own `in_progress` reservation. If it
        /// exists, `in_progress` is gone and this session is still alive, this very multi is the only possible creator.
        if (committed_exists && !in_progress_exists)
        {
            disarm();
            return SnapshotCommitOutcome::Committed;
        }
        /// The marker is provably absent (or still reserved by a live in_progress): this multi did not commit. The rollback
        /// may delete this guard's orphaned locks without the committed fence.
        commit_definitely_failed.store(true, std::memory_order_release);
        return SnapshotCommitOutcome::DefinitelyFailed;
    }

    /// The session expired: the reads cannot prove which state this multi left behind.
    return SnapshotCommitOutcome::Unknown;
}

void SnapshotCreationGuard::rollback() noexcept
{
    try
    {
        if (zookeeper->expired())
            return;   /// The session is gone: the ephemeral markers vanished with it, and the leftover locks are the reclaimer's.

        std::vector<SnapshotWrittenLock> locks;
        {
            std::lock_guard guard(written_mutex);
            locks = std::move(written);
        }

        /// The child removal carries a `checkNotExists(committed/<id>)` fence ONLY when the commit outcome is not a proven
        /// failure: a snapshot whose commit multi may have applied (a lost reply that was never re-proven) must never have its
        /// locks deleted by this rollback. A provably-failed commit (`DefinitelyFailed`, e.g. a duplicate id) leaves this
        /// guard's locks orphaned, so they are deleted without the fence; the `child_version` check still ensures only this
        /// guard's own child instances are removed (the child czxid/version CAS also rejects a foreign child of the same path).
        const bool use_committed_fence = !commit_definitely_failed.load(std::memory_order_acquire);
        const String committed_path = snapshotCommittedRoot() + "/" + snapshot_id;
        for (auto it = locks.rbegin(); it != locks.rend(); ++it)
        {
            const auto & lock = *it;
            {
                Coordination::Requests ops;
                Coordination::Responses responses;
                if (use_committed_fence)
                    zkutil::addCheckNotExistsRequest(ops, *zookeeper, committed_path);
                ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(lock.child_path, lock.child_version, lock.child_czxid));
                ops.emplace_back(zkutil::makeRemoveRequest(lock.child_path, lock.child_version));
                zookeeper->tryMulti(ops, responses);
            }
            if (lock.parent_owned)
            {
                Strings children;
                if (zookeeper->tryGetChildren(lock.parent_path, children) == Coordination::Error::ZOK && children.empty())
                {
                    Coordination::Requests ops;
                    Coordination::Responses responses;
                    if (use_committed_fence)
                        zkutil::addCheckNotExistsRequest(ops, *zookeeper, committed_path);
                    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(lock.parent_path, lock.parent_version, lock.parent_czxid));
                    ops.emplace_back(zkutil::makeRemoveRequest(lock.parent_path, lock.parent_version));
                    zookeeper->tryMulti(ops, responses);

                    /// The empty `<table_uuid>` directory this parent belonged to is best-effort removed too (design 4.6);
                    /// ZNOTEMPTY (another part still has locks) / ZNONODE are tolerable.
                    const String table_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + lock.table_uuid;
                    zookeeper->tryRemove(table_root);
                }
            }
        }

        {
            const String in_progress_path = snapshotInProgressPath(snapshot_id);
            Coordination::Requests ops;
            Coordination::Responses responses;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(in_progress_path, -1, -1, zookeeper->getClientID()));
            ops.emplace_back(zkutil::makeRemoveRequest(in_progress_path, -1));
            zookeeper->tryMulti(ops, responses);
        }

        if (owns_mutex.load(std::memory_order_acquire))
        {
            const String mutex_path = snapshotCommitMutexPath();
            Coordination::Requests ops;
            Coordination::Responses responses;
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(mutex_path, -1, -1, zookeeper->getClientID()));
            ops.emplace_back(zkutil::makeRemoveRequest(mutex_path, -1));
            zookeeper->tryMulti(ops, responses);
        }
    }
    catch (...)
    {
        /// Best-effort: the dead-lock reclaimer clears whatever is left.
        tryLogCurrentException(log, "Cannot roll back snapshot creation " + snapshot_id);
    }
}

}

#endif
