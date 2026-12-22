#include <Storages/SharedMergeTree/PartsKillerThread.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>

#include <random>


namespace ProfileEvents
{
    extern const Event SharedMergeTreePartsKillerParts;
    extern const Event SharedMergeTreeSnapshotPartsCleanerParts;
}

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeThreads;
    extern const Metric SharedMergeTreeThreadsActive;
    extern const Metric SharedMergeTreeThreadsScheduled;
}

namespace DB
{

namespace FailPoints
{
    extern const char after_snapshot_clean_pause[];
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 parts_kill_delay_period;
    extern const ServerSettingsUInt64 parts_kill_delay_period_random_add;
    extern const ServerSettingsUInt64 parts_killer_pool_size;
    extern const ServerSettingsUInt64 snapshot_cleaner_period;
    extern const ServerSettingsUInt64 snapshot_cleaner_pool_size;
}

namespace
{
/// How often the thread looks for tables whose run is due.
constexpr UInt64 SCHEDULE_INTERVAL_MS = 1000;
}

SharedMergeTreeServerThread::SharedMergeTreeServerThread(Config config_)
    : config(std::move(config_))
    , log(getLogger(config.name))
{
}

SharedMergeTreeServerThread::~SharedMergeTreeServerThread() = default;

void SharedMergeTreeServerThread::startLocked()
{
    if (task)
        return;
    auto context = Context::getGlobalContextInstance();
    /// The queue is not bounded: every part of a round waits for a thread (a round is bounded by
    /// `parts_killer_max_condemned_parts_per_batch`); a bounded queue would drop the parts beyond the pool size.
    const size_t threads = std::max<UInt64>(1, config.pool_size());
    pool = std::make_unique<ThreadPool>(
        CurrentMetrics::SharedMergeTreeThreads, CurrentMetrics::SharedMergeTreeThreadsActive, CurrentMetrics::SharedMergeTreeThreadsScheduled,
        threads, /*max_free_threads=*/ threads, /*queue_size=*/ 0);
    task = context->getSchedulePool()->createTask(StorageID::createEmpty(), config.name, [this] { schedule(); });
    task->activateAndSchedule();
    LOG_DEBUG(log, "Started");
}

void SharedMergeTreeServerThread::stopLocked()
{
    if (!task)
        return;
    /// No new jobs, then the running ones (there are none: every table waited for its own) finish.
    task->deactivate();
    pool->wait();
    task = {};
    pool.reset();
    LOG_DEBUG(log, "Stopped");
}

void SharedMergeTreeServerThread::registerTable(const std::shared_ptr<StorageSharedMergeTree> & table)
{
    std::lock_guard lifecycle_lock(lifecycle_mutex);
    if (shut_down)
        return;
    {
        std::lock_guard lock(mutex);
        auto & entry = tables[table.get()];
        entry.table = table;
        entry.next_run = 0;
    }
    startLocked();
}

void SharedMergeTreeServerThread::unregisterTable(const StorageSharedMergeTree * table)
{
    /// Only this table waits: the others register, unregister and run meanwhile. The thread itself stops with the server-wide
    /// shutdown (ContextSharedPart::shutdown), never here: stopping here would call pool->wait() on a pool worker thread that
    /// holds the last table reference, which would wait for itself.
    std::unique_lock lock(mutex);
    if (!tables.contains(table))
        return;
    round_finished.wait(lock, [&]
    {
        auto it = tables.find(table);
        return it == tables.end() || !it->second.running;
    });
    tables.erase(table);
}

void SharedMergeTreeServerThread::shutdown()
{
    std::lock_guard lifecycle_lock(lifecycle_mutex);
    shut_down = true;
    {
        std::unique_lock lock(mutex);
        round_finished.wait(lock, [&] { return std::ranges::none_of(tables, [](const auto & entry) { return entry.second.running; }); });
        tables.clear();
    }
    stopLocked();
}

void SharedMergeTreeServerThread::trigger(const StorageSharedMergeTree * table)
{
    {
        std::lock_guard lock(mutex);
        auto it = tables.find(table);
        if (it == tables.end())
            return;
        it->second.next_run = 0;
    }
    std::lock_guard lifecycle_lock(lifecycle_mutex);
    if (task)
        task->schedule();
}

void SharedMergeTreeServerThread::finishRound(const StorageSharedMergeTree * key)
{
    UInt64 delay = config.period();
    if (UInt64 random_add = config.random_add())
        delay += std::uniform_int_distribution<UInt64>(0, random_add)(thread_local_rng);
    std::lock_guard lock(mutex);
    if (auto it = tables.find(key); it != tables.end())
    {
        it->second.running = false;
        it->second.next_run = time(nullptr) + static_cast<time_t>(delay);
    }
    round_finished.notify_all();
}

void SharedMergeTreeServerThread::schedule()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeServerThread::schedule");
    /// While the period is 0 the thread does nothing, and it goes on as soon as the period is not 0 (no restart).
    if (config.period() == 0)
    {
        task->scheduleAfter(SCHEDULE_INTERVAL_MS);
        return;
    }

    /// The due tables are taken under the lock; everything else (reading Keeper, the pool, the table objects) outside it.
    std::vector<std::pair<const StorageSharedMergeTree *, std::shared_ptr<StorageSharedMergeTree>>> due;
    {
        const time_t now = time(nullptr);
        std::lock_guard lock(mutex);
        for (auto & [key, entry] : tables)
        {
            if (entry.running || entry.next_run > now)
                continue;
            auto table = entry.table.lock();
            if (!table)
                continue;
            entry.running = true;
            due.emplace_back(key, std::move(table));
        }
    }

    for (auto & [key, table] : due)
    {
        PartJobs parts;
        try
        {
            parts = config.collect(*table);   /// The main thread.
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to read the parts of table " + table->getStorageID().getNameForLogs());
        }

        /// The round ends with its last part. The table is released before the round ends: its unregistration may wait for
        /// the round, and no table is destroyed by a thread that holds the lock.
        struct Round
        {
            std::shared_ptr<StorageSharedMergeTree> table;
            std::atomic<size_t> left;
        };
        auto round = std::make_shared<Round>(std::move(table), parts.size());
        auto end_part = [this, key](const std::shared_ptr<Round> & state)
        {
            if (state->left.fetch_sub(1) != 1)
                return;
            try
            {
                if (config.after_round)
                    config.after_round(*state->table);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to finish a round");
            }
            /// The round ends before the table is released: if this is its last reference, its destruction unregisters the
            /// table and waits for the round to finish, which must not wait on this very thread (a self-deadlock). `last_table`
            /// is released at the end of this scope, after finishRound().
            auto last_table = std::move(state->table);
            finishRound(key);
        };

        if (parts.empty())
        {
            round->left = 1;
            end_part(round);
            continue;
        }
        for (auto & part : parts)
        {
            auto job = [part_job = std::move(part), round, end_part]() mutable
            {
                /// The thread-local component does not follow the job into the pool (as StorageReplicatedMergeTree's
                /// `local_component_guard`).
                auto local_component_guard = Coordination::setCurrentComponent("SharedMergeTreeServerThread::job");
                try
                {
                    part_job();
                }
                catch (...)
                {
                    tryLogCurrentException(getLogger("SharedMergeTreeServerThread"), "Failed to remove a part");
                }
                part_job = {};
                end_part(round);
            };
            if (pool->trySchedule(std::move(job)))
            {
                if (config.part_scheduled)
                    config.part_scheduled();
            }
            else
                end_part(round);   /// Not taken (the pool stops): this part waits for the next round.
        }
    }
    task->scheduleAfter(SCHEDULE_INTERVAL_MS);
}

std::unique_ptr<SharedMergeTreeServerThread> PartsKillerThread::create()
{
    return std::make_unique<SharedMergeTreeServerThread>(SharedMergeTreeServerThread::Config{
        .name = "PartsKillerThread",
        .period = [] { return Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::parts_kill_delay_period].value; },
        .random_add = [] { return Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::parts_kill_delay_period_random_add].value; },
        .pool_size = [] { return Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::parts_killer_pool_size].value; },
        .collect = [](StorageSharedMergeTree & table) { return table.collectCondemnedParts(); },
        .part_scheduled = [] { ProfileEvents::increment(ProfileEvents::SharedMergeTreePartsKillerParts); },
        .after_round = {},
    });
}

std::unique_ptr<SharedMergeTreeServerThread> SnapshotCleanerThread::create()
{
    return std::make_unique<SharedMergeTreeServerThread>(SharedMergeTreeServerThread::Config{
        .name = "SnapshotCleanerThread",
        .period = [] { return Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::snapshot_cleaner_period].value; },
        .random_add = [] { return UInt64{0}; },
        .pool_size = [] { return Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::snapshot_cleaner_pool_size].value; },
        .collect = [](StorageSharedMergeTree & table) { return table.collectSnapshotParts(); },
        .part_scheduled = [] { ProfileEvents::increment(ProfileEvents::SharedMergeTreeSnapshotPartsCleanerParts); },
        /// After a round of the cleaner (official PAUSEABLE fail point).
        .after_round = [](StorageSharedMergeTree &) { FailPointInjection::pauseFailPoint(FailPoints::after_snapshot_clean_pause); },
    });
}

}
