#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/SnapshotCreationGuard.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Interpreters/ProcessList.h>
#include <Storages/StorageSharedMergeTree.h>
#include <base/sleep.h>

#include <chrono>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

String snapshotCommittedRoot()
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_COMMITTED_NAME);
}

}

SnapshotCommitProof getSnapshotCommitProof(bool is_new_session, bool is_marker_ours, bool is_commit_point_ours)
{
    if (is_commit_point_ours)
        return SnapshotCommitProof::Committed;
    if (is_marker_ours)
        return is_new_session ? SnapshotCommitProof::OldSessionIsAlive : SnapshotCommitProof::NotApplied;
    return SnapshotCommitProof::Unknown;
}

SnapshotCreationGuard::SnapshotCreationGuard(
    zkutil::ZooKeeperPtr zookeeper_, const String & snapshot_id_, UInt64 max_held_snapshots_, QueryStatusPtr process_list_element_,
    std::function<zkutil::ZooKeeperPtr()> get_current_session_)
    : zookeeper(std::move(zookeeper_))
    , snapshot_id(snapshot_id_)
    , max_held_snapshots(max_held_snapshots_)
    , process_list_element(std::move(process_list_element_))
    , get_current_session(std::move(get_current_session_))
    , log(getLogger("SnapshotCreationGuard"))
{
    lazyInitialize();

    /// Stage 1: the "creation in progress" marker, written before any part lock. (The optional lock-free `max_held_snapshots`
    /// precheck of design 4.1 is deliberately left out: the authoritative check runs under the commit mutex in
    /// `checkMaxHeldSnapshots`, which is the path the tests exercise.)
    const String in_progress_path = snapshotInProgressPath(snapshot_id);
    const String committed_path = snapshotCommittedRoot() + "/" + snapshot_id;
    auto code = Coordination::Error::ZOK;
    const auto in_progress_czxid = zkutil::EphemeralNodeGuard::tryCreateNode(zookeeper, in_progress_path, code);
    if (code == Coordination::Error::ZNODEEXISTS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Snapshot {} is already being created", snapshot_id);
    if (!in_progress_czxid)
        throw zkutil::KeeperException::fromPath(code, in_progress_path);
    in_progress = std::make_unique<zkutil::EphemeralNodeGuard>(zookeeper, in_progress_path, *in_progress_czxid);

    /// The authoritative duplicate-id check, AFTER our in_progress reservation (agy round 3): between the entry check and this
    /// reservation, another creator could have committed the same id and removed its in_progress marker. Once WE hold the
    /// in_progress marker no other creator can commit this id (their commit multi checks the in_progress owner), so checking
    /// the committed marker now closes the race: if it is there, we remove our fresh reservation and fail.
    if (zookeeper->exists(committed_path))
    {
        in_progress->release();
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
    /// The strict serialization with a concurrent last-replica DROP (design 4.7), which holds the mutex until `dropped` is
    /// created. The wait is bounded only by the query cancellation and the Keeper session. Never bypass the mutex.
    commit_mutex = SnapshotCommitMutexGuard::acquire(zookeeper, /*max_wait_ms=*/ std::nullopt, [this]
    {
        return process_list_element && !process_list_element->checkTimeLimitSoft();
    });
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
    /// With the identity of this creation: the multi below checks the same instance of `in_progress/{id}`.
    const String commit_record = serializeSnapshotCommitRecord(info, in_progress->getCzxid());
    if (!commit_mutex)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Snapshot {} is committed without the commit mutex", snapshot_id);

    Coordination::Requests ops;
    /// The commit must run with the mutex it still owns, and the in-progress marker must still be ours, both as the instances that
    /// were created: otherwise the CheckStat fails and no committed marker is written.
    ops.emplace_back(commit_mutex->makeCheckRequest());
    ops.emplace_back(in_progress->makeCheckRequest());
    ops.emplace_back(zkutil::makeCreateRequest(committed_path, commit_record, zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeRemoveRequest(in_progress->getPath(), -1));
    ops.emplace_back(zkutil::makeRemoveRequest(commit_mutex->getPath(), -1));

    Coordination::Responses responses;
    Coordination::Error code = Coordination::Error::ZOK;
    try
    {
        code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    }
    catch (...)
    {
        /// A connection / session loss: the multi may have applied with only the reply lost. Re-read to prove the outcome.
        return proveCommitOutcome(commit_record);
    }

    if (code == Coordination::Error::ZOK)
    {
        in_progress->detach();
        commit_mutex->detach();
        disarm();
        return SnapshotCommitOutcome::Committed;
    }

    /// A definite user error (ZNODEEXISTS, ZBADVERSION, ZNONODE, ...): the atomic multi did not apply. Never disarm and never
    /// treat an existing committed marker of a duplicate id as our own. Record the definite failure so the rollback deletes
    /// this guard's (now orphaned) locks without the committed fence.
    commit_definitely_failed.store(true, std::memory_order_release);
    return SnapshotCommitOutcome::DefinitelyFailed;
}

zkutil::ZooKeeperPtr SnapshotCreationGuard::getSessionAfterCommit() const
{
    /// The session that sent the multi, if it is alive: it handles requests in order, so its reads are after the multi, applied or not.
    if (!zookeeper->expired())
        return zookeeper;
    if (!get_current_session)
        return nullptr;

    constexpr size_t max_attempts = 10;
    constexpr UInt64 retry_delay_ms = 500;
    for (size_t attempt = 1; attempt <= max_attempts; ++attempt)
    {
        try
        {
            /// A lost connection is the usual reason to be here, and Keeper may need a moment.
            if (attempt > 1)
                sleepForMilliseconds(retry_delay_ms);
            auto session = get_current_session();
            if (session && !session->expired() && session->getClientID() != in_progress->getOwner())
                return session;
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot get a new Keeper session to read the outcome of the commit of snapshot " + snapshot_id);
        }
    }
    return nullptr;
}

SnapshotCommitOutcome SnapshotCreationGuard::proveCommitOutcome(const String & commit_record)
{
    /// Keeper ends a session that nobody uses after its timeout. The marker of the old session goes away with it.
    constexpr UInt64 session_end_margin_ms = 5000;
    constexpr UInt64 poll_delay_ms = 500;
    const auto deadline = std::chrono::steady_clock::now()
        + std::chrono::milliseconds(zookeeper->getSessionTimeoutMS() + session_end_margin_ms);
    try
    {
        while (true)
        {
            const auto session = getSessionAfterCommit();
            if (!session)
                return SnapshotCommitOutcome::Unknown;
            const bool is_new_session = session != zookeeper;
            /// The marker first: if it is gone, the commit point is not read from an older state.
            const Strings paths{in_progress->getPath(), snapshotCommittedPath(snapshot_id)};
            auto nodes = session->tryGet(paths);
            for (size_t i = 0; i < paths.size(); ++i)
                if (nodes[i].error != Coordination::Error::ZOK && nodes[i].error != Coordination::Error::ZNONODE)
                {
                    if (!zookeeper->expired())
                        rollback_forbidden.store(true, std::memory_order_release);
                    return SnapshotCommitOutcome::Unknown;
                }
            if (session->expired())
                return SnapshotCommitOutcome::Unknown;

            const auto & marker = nodes[0];
            const auto & committed = nodes[1];
            /// The instance of `in_progress/{id}` identifies this creation: its czxid is unique, and the multi removes exactly it.
            const bool is_marker_ours = marker.error == Coordination::Error::ZOK && marker.stat.czxid == in_progress->getCzxid()
                && marker.stat.ephemeralOwner == in_progress->getOwner();
            /// The commit point names this very creation. One of another creation has another czxid in its record, even with the same id
            /// and info (committed after ours was unlocked, or after our marker was lost).
            const bool is_commit_point_ours = committed.error == Coordination::Error::ZOK && committed.data == commit_record;

            switch (getSnapshotCommitProof(is_new_session, is_marker_ours, is_commit_point_ours))
            {
                case SnapshotCommitProof::Committed:
                    in_progress->detach();
                    commit_mutex->detach();
                    disarm();
                    return SnapshotCommitOutcome::Committed;
                case SnapshotCommitProof::NotApplied:
                    commit_definitely_failed.store(true, std::memory_order_release);
                    return SnapshotCommitOutcome::DefinitelyFailed;
                case SnapshotCommitProof::OldSessionIsAlive:
                    /// `zookeeper` stays the old session: the rollback does nothing then. Even its fence is not enough here, the commit
                    /// could apply after the locks are removed.
                    if (std::chrono::steady_clock::now() >= deadline || (process_list_element && !process_list_element->checkTimeLimitSoft()))
                    {
                        /// The old session is still alive and its commit multi may still be in flight. A rollback with only
                        /// the committed-path fence could delete the locks before that multi applies; leave them to the reclaimer.
                        rollback_forbidden.store(true, std::memory_order_release);
                        LOG_WARNING(log, "The Keeper session that sent the commit of snapshot {} is not over yet, the outcome is unknown", snapshot_id);
                        return SnapshotCommitOutcome::Unknown;
                    }
                    sleepForMilliseconds(poll_delay_ms);
                    continue;
                case SnapshotCommitProof::Unknown:
                    /// The multi is applied already or never will be, so the rollback may remove the part locks, which are not
                    /// ephemeral, behind its fence. The ephemeral nodes are of the old session, their guards know it.
                    zookeeper = session;
                    is_marker_gone = true;
                    return SnapshotCommitOutcome::Unknown;
            }
        }
    }
    catch (...)
    {
        /// The re-read itself failed: nothing can be proven. If the old session may still be alive, the multi may still apply,
        /// so rollback must leave the locks to the reclaimer.
        if (!zookeeper->expired())
            rollback_forbidden.store(true, std::memory_order_release);
        tryLogCurrentException(log, "Cannot read the outcome of the commit of snapshot " + snapshot_id);
        return SnapshotCommitOutcome::Unknown;
    }
}

void SnapshotCreationGuard::rollback() noexcept
{
    try
    {
        if (zookeeper->expired() || rollback_forbidden.load(std::memory_order_acquire))
            return;   /// The session is gone or may still commit: the ephemeral markers and the leftover locks are the reclaimer's.

        std::vector<SnapshotWrittenLock> locks;
        {
            std::lock_guard guard(written_mutex);
            locks = std::move(written);
        }

        /// The child removal carries a `checkNotExists(committed/{id})` fence ONLY when the commit outcome is not a proven
        /// failure: a snapshot whose commit multi may have applied (a lost reply that was never re-proven) must never have its
        /// locks deleted by this rollback. A provably-failed commit (`DefinitelyFailed`, e.g. a duplicate id) leaves this
        /// guard's locks orphaned, so they are deleted without the fence; the `child_version` check still ensures only this
        /// guard's own child instances are removed (the child czxid/version CAS also rejects a foreign child of the same path).
        const bool use_committed_fence = !commit_definitely_failed.load(std::memory_order_acquire);
        auto add_fence = [&](Coordination::Requests & ops)
        {
            if (use_committed_fence)
                zkutil::addCheckNotExistsRequest(ops, *zookeeper, snapshotCommittedPath(snapshot_id));
            /// Without our marker another creation can begin with the same id, and it takes over the locks it finds with the same data
            /// (establishSnapshotPartLock). It must not commit without them.
            if (is_marker_gone)
                zkutil::addCheckNotExistsRequest(ops, *zookeeper, in_progress->getPath());
        };
        for (auto it = locks.rbegin(); it != locks.rend(); ++it)
        {
            const auto & lock = *it;
            {
                Coordination::Requests ops;
                Coordination::Responses responses;
                add_fence(ops);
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
                    add_fence(ops);
                    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(lock.parent_path, lock.parent_version, lock.parent_czxid));
                    ops.emplace_back(zkutil::makeRemoveRequest(lock.parent_path, lock.parent_version));
                    zookeeper->tryMulti(ops, responses);

                    /// The empty `{table_uuid}` directory this parent belonged to is best-effort removed too (design 4.6);
                    /// ZNOTEMPTY (another part still has locks) / ZNONODE are tolerable.
                    const String table_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + lock.table_uuid;
                    zookeeper->tryRemove(table_root);
                }
            }
        }

        in_progress->release();
        if (commit_mutex)
            commit_mutex->release();
    }
    catch (...)
    {
        /// Best-effort: the dead-lock reclaimer clears whatever is left.
        tryLogCurrentException(log, "Cannot roll back snapshot creation " + snapshot_id);
    }
}

}

#endif
