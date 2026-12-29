#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger.h>
#include <Common/ThreadPool_fwd.h>
#include <base/types.h>

#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>


namespace DB
{

class StorageSharedMergeTree;

/** A server-wide background thread over all SharedMergeTree tables of the process: `PartsKillerThread` (design 6.3) and
  * `SnapshotCleanerThread` (design 6.4). Their names, periods and pool sizes are official (ServerSettings.cpp:
  * `parts_kill_delay_period`, `parts_kill_delay_period_random_add`, `parts_killer_pool_size`, `snapshot_cleaner_period`,
  * `snapshot_cleaner_pool_size`), and so is their shape (ProfileEvents.cpp: the parts killer "main thread", the parts "scheduled
  * by the killer", their removal "executed from multiple threads"): the main thread (a task of the schedule pool) reads the
  * records of a table whose run is due, and every part goes to the pool. Where they live is not official ([inferred]): Context owns
  * them as it owns its server-wide schedule pools (Context::getPartsKillerThread, getSnapshotCleanerThread).
  *
  * A table registers at startup and unregisters at shutdown; unregistering waits until the round of the table (its reading
  * and all its parts) ends. The task and the pool run while at least one table is registered. Every table has its own next
  * run: the period plus a random addition, from the end of its previous round. A period of 0 disables the thread
  * (`snapshot_cleaner_period = 0`, upstream setting text) while it is 0.
  */
class SharedMergeTreeServerThread
{
public:
    /// The jobs of the parts of one round of a table (run in the pool).
    using PartJobs = std::vector<std::function<void()>>;

    struct Config
    {
        String name;
        std::function<UInt64()> period;
        std::function<UInt64()> random_add;
        std::function<UInt64()> pool_size;
        /// The main thread: reads the records of the table, returns a job per part.
        std::function<PartJobs(StorageSharedMergeTree &)> collect;
        /// A part was taken by the pool (the "scheduled" event of the thread).
        std::function<void()> part_scheduled;
        /// After all parts of a round (may be empty).
        std::function<void(StorageSharedMergeTree &)> after_round;
    };

    explicit SharedMergeTreeServerThread(Config config_);
    ~SharedMergeTreeServerThread();

    void registerTable(const std::shared_ptr<StorageSharedMergeTree> & table);
    void unregisterTable(const StorageSharedMergeTree * table);

    /// The next run of the table is now.
    void trigger(const StorageSharedMergeTree * table);
    /// The shutdown of the server: waits for the rounds in progress and stops for good (a later registration is ignored).
    void shutdown();

private:
    void schedule();
    void startLocked();
    void stopLocked();
    void finishRound(const StorageSharedMergeTree * key);

    const Config config;
    const LoggerPtr log;

    /// The start and the stop of the task and the pool (never held while waiting for a round).
    std::mutex lifecycle_mutex;
    bool shut_down = false;
    BackgroundSchedulePoolTaskHolder task;
    std::unique_ptr<ThreadPool> pool;

    /// The tables and their rounds. No table object is ever destroyed while it is held.
    std::mutex mutex;
    std::condition_variable round_finished;
    struct Entry
    {
        std::weak_ptr<StorageSharedMergeTree> table;
        time_t next_run = 0;
        bool running = false;
    };
    std::map<const StorageSharedMergeTree *, Entry> tables;
};

struct PartsKillerThread
{
    static std::unique_ptr<SharedMergeTreeServerThread> create();
};

struct SnapshotCleanerThread
{
    static std::unique_ptr<SharedMergeTreeServerThread> create();
};

}
