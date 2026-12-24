#pragma once

#include "config.h"

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Logger.h>

#include <atomic>

namespace DB
{

/** The server-wide reclaimer of dead lightweight-snapshot locks (design 4.6). It periodically scans the lock tree
  * `/clickhouse/snapshot` and removes the lock children of snapshots that are neither committed nor in progress, plus the
  * empty parents and empty `{table_uuid}` directories left behind by an unlock that removed its last child and crashed.
  * It also removes the pins of the mounted tables that do not exist any more, and the holders of the mounts that have neither a
  * pin nor a creation guard (6c design 5.6). It never removes the nodes of a table.
  *
  * One schedule-pool task owned by the global Context (created on first use, stopped by the server shutdown). Its cadence is
  * `snapshot_cleaner_period` (self-defined: no dedicated setting is introduced; the scan is cheap and idempotent).
  */
class SnapshotDeadLockReclaimer
{
public:
    explicit SnapshotDeadLockReclaimer(ContextPtr global_context);
    ~SnapshotDeadLockReclaimer();

    SnapshotDeadLockReclaimer(const SnapshotDeadLockReclaimer &) = delete;
    SnapshotDeadLockReclaimer & operator=(const SnapshotDeadLockReclaimer &) = delete;

    void start();
    void shutdown();

private:
    void run();
    void scheduleAfterRun();

    ContextPtr context;
    BackgroundSchedulePoolTaskHolder task;
    std::atomic<bool> started{false};
    LoggerPtr log;
};

}
