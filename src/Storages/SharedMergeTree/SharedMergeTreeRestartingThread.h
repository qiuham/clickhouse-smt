#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/defines.h>
#include <base/types.h>

#include <atomic>
#include <mutex>


namespace DB
{

class StorageSharedMergeTree;

/// Result of one activation attempt. Waiting for the database is neither a successfully started replica nor a Keeper failure.
enum class SharedMergeTreeStartupResult : uint8_t
{
    Started,
    WaitDatabaseStartup,
    Failed,
};

/** Activates the replica of a SharedMergeTree table and keeps it active (as ReplicatedMergeTreeRestartingThread does for RMT):
  *   runImpl -> tryStartup -> activateReplica -> setNotReadonly.
  * Activation creates `replicas/<r>/is_active`, sets `host` and `replicas` in one multi, then updates the parts from Keeper,
  * and only then the table accepts writes. When the session is lost, partialShutdown() makes the table readonly: writes,
  * merges, mutations and partition commands are refused, SELECT keeps reading the local parts.
  */
class SharedMergeTreeRestartingThread
{
public:
    explicit SharedMergeTreeRestartingThread(StorageSharedMergeTree & storage_);

    void start(bool schedule);
    void wakeup();
    void shutdown(bool part_of_full_shutdown);
    void run();
    /// SYSTEM RESTART REPLICA (design 5.11.8): the forced restart is serialized on the restarting thread itself — set the
    /// replica readonly, shut its background tasks down, then re-activate (a new `is_active` generation) and start them again.
    /// Returns the new replica generation, or 0 when the restart failed.
    int64_t restart();
    /// The bound pooled session was renewed elsewhere (a fence): ask the restarting thread to run the normal
    /// readonly -> partialShutdown -> re-activate cycle for this table.
    void noteSessionLost();
    /// Shuts the replica down now, not in the background: when it returns, nothing of an activation that was running is left. The table is
    /// activated again as after a lost session.
    void stopNow();
    /// Lets the replica be activated again without waiting for the next attempt. Does nothing before the first one.
    void resume();

    /// G11 (design 3.x): the value written into `is_active` and into the replica flags advertisement (the same session-wide
    /// identifier). The reconciliation task of the storage writes the advertisement with this value, so the advertisement and
    /// `is_active` always carry the same content.
    const String & getActiveNodeIdentifier() const { return active_node_identifier; }

private:
    /// Returns whether the replica is active. `user_restart`: SYSTEM RESTART REPLICA made the table readonly itself (the
    /// activation is logged at the Debug level, as the activation of a new RMT instance).
    SharedMergeTreeStartupResult runImpl(bool user_restart = false);
    SharedMergeTreeStartupResult tryStartup();
    void activateReplica();
    /// The pin of a table that mounts a snapshot does not exist, or it is another one. Wakes this thread up when the pin is removed.
    /// An error of Keeper is not an answer: false.
    bool isSnapshotMountPinLost(const zkutil::ZooKeeperPtr & zookeeper);
    void partialShutdown(bool part_of_full_shutdown = false);
    void setReadonly(bool on_shutdown = false);
    void setNotReadonly();
    /// Counts the table in CurrentMetrics::ReadonlyReplica, or not. Once per state, under readonly_state_mutex.
    void setReadonlyMetric(bool is_counted) TSA_REQUIRES(readonly_state_mutex);

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    std::atomic<bool> need_stop {false};
    std::atomic<bool> session_lost {false};

    /// What this server writes into `is_active`: lets it remove its own node left by a previous session.
    const String active_node_identifier;

    BackgroundSchedulePoolTaskHolder task;
    Int64 check_period_ms = 0;
    UInt32 consecutive_check_failures = 0;
    /// Serializes the forced restart (SYSTEM RESTART REPLICA) with the background activation (agy M3): only one runs runImpl
    /// at a time.
    std::mutex restart_mutex;
    bool first_time = true;
    bool waiting_for_database_startup = false;
    /// The change of `is_readonly` and of its metric is one step: a lost session is noted without restart_mutex, at any time.
    std::mutex readonly_state_mutex;
    /// The table is shut down for good: it is not a readonly replica any more, whoever notes a lost session later.
    bool readonly_metric_closed TSA_GUARDED_BY(readonly_state_mutex) = false;
};

}
