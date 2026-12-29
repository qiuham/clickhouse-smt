#pragma once

#include "config.h"

#include <Backups/SnapshotCommitMutexGuard.h>
#include <Backups/SnapshotCommon.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/Logger.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <vector>

namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/// The outcome of the commit multi (design 4.1 stage 5), so the caller can tell "definitely failed" (safe to remove the
/// `.backup`) from "result unknown" (a lost reply / session loss: keep the `.backup` and the locks for inspection).
enum class SnapshotCommitOutcome : UInt8
{
    Committed,        /// The committed marker is there and is provably ours; the guard is disarmed.
    DefinitelyFailed, /// The multi did not apply (a definite user error, or its own session still sees the marker it removes).
    Unknown,          /// Cannot prove either way (connection/session loss during the multi or the re-read).
};

/// What a read of `in_progress/{id}` and `committed/{id}` after an uncertain commit multi says about this multi.
enum class SnapshotCommitProof : UInt8
{
    Committed,         /// The commit point is of this creation.
    NotApplied,        /// Read by the session that sent the multi, so after it, and the marker that the multi removes is still there.
    OldSessionIsAlive, /// The marker is there, but another session reads it: the multi may be still on its way. Nothing may be removed.
    /// The marker is gone and the commit point is not of this creation. Never committed (the session is over), or committed and
    /// unlocked since; then the id and the destination may be of another creation already.
    Unknown,
};
SnapshotCommitProof getSnapshotCommitProof(bool is_new_session, bool is_marker_ours, bool is_commit_point_ours);

/// The RAII guard of one lightweight-snapshot creation (design 4.1). It is held by `BackupsWorker::doBackup` across the
/// whole collection/writing/revalidation/commit life: the collector writes the part locks through it (stage 2), any
/// non-commit exit rolls them back (the destructor), and the commit multi is the only path that disarms it.
///
/// The guard owns three pieces of shared Keeper state, all created by one session:
///   - `in_progress/{id}` (ephemeral): the "not committed yet" marker, written in the constructor;
///   - `commit_mutex` (ephemeral): acquired once before the revalidation and released by the commit multi;
///   - the part lock children, recorded in `written`.
class SnapshotCreationGuard
{
public:
    /// Creates `/clickhouse/snapshot`, `in_progress` and `committed` lazily, runs the lock-free `max_held_snapshots`
    /// precheck (optional fast fail), then creates the `in_progress/{id}` marker. Throws when the same id is in
    /// progress (ZNODEEXISTS) or the quick precheck already sees the limit reached.
    ///
    /// `get_current_session_`: the current session of the server, a new one if the one of the guard is lost. Used only to find out
    /// whether the commit happened. A new session of the server must end the old one, as ZooKeeper::initSession() does: a multi sent with
    /// `check_session_valid` is not applied after it. Without the function a lost session makes the outcome unknown.
    SnapshotCreationGuard(
        zkutil::ZooKeeperPtr zookeeper_, const String & snapshot_id_, UInt64 max_held_snapshots_, QueryStatusPtr process_list_element_ = {},
        std::function<zkutil::ZooKeeperPtr()> get_current_session_ = {});

    ~SnapshotCreationGuard();

    SnapshotCreationGuard(const SnapshotCreationGuard &) = delete;
    SnapshotCreationGuard & operator=(const SnapshotCreationGuard &) = delete;

    /// Appends one written lock (stage 2). Thread-safe: the collector writes the locks of different tables in parallel.
    void recordLock(SnapshotWrittenLock && lock);

    /// Stage 4: acquires the shared commit mutex (ephemeral, same session). Blocks briefly on ZNODEEXISTS while a
    /// concurrent snapshot commit or a last-replica DROP holds it. Must be called before `revalidateAll`/`checkMaxHeld`/`commit`.
    void acquireCommitMutex();

    /// Re-validates every written lock (design 4.3). Throws on the first failure; the destructor then rolls back.
    void revalidateAll();

    /// The authoritative `max_held_snapshots` check, inside the commit mutex: counts only `committed` children.
    void checkMaxHeldSnapshots();

    /// Stage 5: one multi that checks the ownership of `commit_mutex` and `in_progress/{id}`, creates
    /// `committed/{id}` with the credential-free info and removes both ephemeral markers. Disarms the guard only when the
    /// commit is proven to have applied.
    SnapshotCommitOutcome commit(const String & info);

    /// Only the commit multi success disarms the guard; everything else leaves `armed` and rolls back.
    void disarm() noexcept { armed.store(false, std::memory_order_release); }

    bool isArmed() const { return armed.load(std::memory_order_acquire); }

    /// The one Keeper session the whole creation uses: the `in_progress` marker, the `commit_mutex`, the part locks
    /// (`backupData` writes them through this session) and the revalidation must all talk to the same session (design 4.1/4.3),
    /// so a reconnect cannot split the ephemeral markers from the locks.
    const zkutil::ZooKeeperPtr & getZooKeeper() const { return zookeeper; }

private:
    void lazyInitialize();
    void rollback() noexcept;
    /// Re-reads the commit point after an uncertain multi to prove whether this very multi committed (design 4.1 stage 5, the
    /// lost-reply oracle). Only disarms when the proof is positive.
    SnapshotCommitOutcome proveCommitOutcome(const String & commit_record);
    /// The session to read the outcome with: the one of the multi while it is alive, then a new one. nullptr if there is none.
    zkutil::ZooKeeperPtr getSessionAfterCommit() const;

    zkutil::ZooKeeperPtr zookeeper;
    String snapshot_id;
    UInt64 max_held_snapshots = 0;
    QueryStatusPtr process_list_element;
    std::function<zkutil::ZooKeeperPtr()> get_current_session;

    std::atomic<bool> armed{true};
    /// Both known by their instances (czxid), not only by the session: other operations of this server use the same session. The instance of
    /// `in_progress/{id}` is also what identifies this very creation, see proveCommitOutcome.
    std::unique_ptr<zkutil::EphemeralNodeGuard> in_progress;
    std::unique_ptr<SnapshotCommitMutexGuard> commit_mutex;
    /// Set by `commit` before it returns DefinitelyFailed: the multi provably did not apply, so this guard's locks are orphaned
    /// and the rollback must delete them without the `checkNotExists(committed/{id})` fence (a foreign committed marker of the
    /// same id would otherwise keep them alive forever).
    std::atomic<bool> commit_definitely_failed{false};
    /// Set when the outcome of the commit is unknown: `in_progress/{id}` is not ours any more, so the id is not reserved for this creation.
    bool is_marker_gone = false;
    /// Set when the session that sent the commit multi may still be alive (its commit may still apply after a lost reply or a
    /// timeout/cancel while waiting for the marker to disappear). The destructor must then not remove the part locks: the
    /// reclaimer owns them. The marker and the commit mutex are left on the old session too.
    std::atomic<bool> rollback_forbidden{false};

    std::mutex written_mutex;
    std::vector<SnapshotWrittenLock> written;

    LoggerPtr log;
};

}
