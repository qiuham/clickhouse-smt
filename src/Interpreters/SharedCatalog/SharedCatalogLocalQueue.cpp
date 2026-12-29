#include <Interpreters/SharedCatalog/SharedCatalogLocalQueue.h>

#include <Access/DefinerDependencies.h>
#include <Databases/DatabaseShared.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/IStorage.h>
#include <Common/CurrentMetrics.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/typeid_cast.h>
#include <base/isSharedPtrUnique.h>

#include <algorithm>
#include <chrono>


namespace CurrentMetrics
{
    extern const Metric SharedCatalogDropLocalThreads;
    extern const Metric SharedCatalogDropLocalThreadsActive;
    extern const Metric SharedCatalogDropLocalThreadsScheduled;
    extern const Metric SharedDatabaseCatalogTablesInLocalDropDetachQueue;
    extern const Metric SharedCatalogDropDetachLocalTablesErrors;
}

namespace DB
{

namespace
{

/// Nobody tells when a query releases a table, so it is looked at from time to time, as in DatabaseCatalog::dropTableDataTask.
constexpr auto POLL_PERIOD = std::chrono::milliseconds(100);
constexpr UInt64 WARNING_PERIOD_MS = 60 * 1000;

UInt64 getNowMs()
{
    return clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
}

}

SharedCatalogLocalQueue::SharedCatalogLocalQueue(size_t threads, OnReleased on_released_)
    : on_released(std::move(on_released_))
    , log(getLogger("SharedCatalogLocalQueue"))
    , pool(CurrentMetrics::SharedCatalogDropLocalThreads, CurrentMetrics::SharedCatalogDropLocalThreadsActive,
        CurrentMetrics::SharedCatalogDropLocalThreadsScheduled, threads)
{
}

SharedCatalogLocalQueue::~SharedCatalogLocalQueue()
{
    shutdown();
}

void SharedCatalogLocalQueue::startup()
{
    if (!thread)
        thread = std::make_unique<ThreadFromGlobalPool>([this] { run(); });
}

void SharedCatalogLocalQueue::shutdown()
{
    {
        std::lock_guard lock(mutex);
        if (is_shutdown)
            return;
        is_shutdown = true;
    }
    wakeup.notify_all();
    if (thread && thread->joinable())
        thread->join();
    pool.wait();

    std::list<Entry> rest;
    {
        std::lock_guard lock(mutex);
        rest.swap(entries);
    }
    for (auto & entry : rest)
    {
        if (entry.object.storage && !entry.is_closed)
            close(entry.object.storage, entry.name_for_logs);
        if (entry.object.database)
            close(entry.object.database, entry.name_for_logs);
        CurrentMetrics::sub(CurrentMetrics::SharedDatabaseCatalogTablesInLocalDropDetachQueue);
        if (entry.has_error)
            CurrentMetrics::sub(CurrentMetrics::SharedCatalogDropDetachLocalTablesErrors);
    }
}

void SharedCatalogLocalQueue::push(CatalogReleasedObject object)
{
    Entry entry;
    entry.name_for_logs = object.storage ? object.storage->getStorageID().getNameForLogs() : toString(object.uuid);
    entry.begin_ms = getNowMs();
    entry.warned_ms = entry.begin_ms;
    /// A database is closed when nobody uses it any more, see release().
    entry.is_closed = !object.storage;
    entry.object = std::move(object);

    bool is_late = false;
    {
        std::lock_guard lock(mutex);
        is_late = is_shutdown;
        if (!is_late)
        {
            entries.push_back(std::move(entry));
            CurrentMetrics::add(CurrentMetrics::SharedDatabaseCatalogTablesInLocalDropDetachQueue);
        }
    }
    if (!is_late)
        wakeup.notify_all();
    else if (entry.object.storage)
        close(entry.object.storage, entry.name_for_logs);
    else if (entry.object.database)
        close(entry.object.database, entry.name_for_logs);
}

bool SharedCatalogLocalQueue::contains(const UUID & uuid) const
{
    std::lock_guard lock(mutex);
    return std::ranges::any_of(entries, [&](const auto & entry) { return entry.object.uuid == uuid; });
}

bool SharedCatalogLocalQueue::close(const StoragePtr & storage, const String & name_for_logs) const
{
    try
    {
        storage->flushAndShutdown();
        return true;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot shut down " + name_for_logs);
        return false;
    }
}

bool SharedCatalogLocalQueue::close(const DatabasePtr & database, const String & name_for_logs) const
{
    /// It has nothing of its own, and its tables are closed by themselves.
    if (typeid_cast<const DatabaseShared *>(database.get()))
        return true;
    try
    {
        database->shutdown();
        return true;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot shut down database " + name_for_logs);
        return false;
    }
}

void SharedCatalogLocalQueue::warnAboutOldEntries(UInt64 now_ms)
{
    for (auto & entry : entries)
    {
        if (now_ms - entry.warned_ms < WARNING_PERIOD_MS)
            continue;
        entry.warned_ms = now_ms;
        LOG_WARNING(log, "{} is not needed on this server any more, but it is still {} after {} seconds. Another table with the same UUID "
            "cannot be attached before it is released", entry.name_for_logs, entry.is_closed ? "used by queries" : "shutting down",
            (now_ms - entry.begin_ms) / 1000);
    }
}

bool SharedCatalogLocalQueue::waitForWork() TSA_NO_THREAD_SAFETY_ANALYSIS   /// TSA does not support unique_lock
{
    std::unique_lock lock(mutex);
    if (entries.empty())
        wakeup.wait(lock, [this]() TSA_NO_THREAD_SAFETY_ANALYSIS { return is_shutdown || !entries.empty(); });
    else
        wakeup.wait_for(lock, POLL_PERIOD, [this]() TSA_NO_THREAD_SAFETY_ANALYSIS { return is_shutdown; });
    return !is_shutdown;
}

std::list<SharedCatalogLocalQueue::Entry> SharedCatalogLocalQueue::processEntries()
{
    std::lock_guard lock(mutex);
    std::list<Entry> released;
    for (auto it = entries.begin(); it != entries.end();)
    {
        const auto current = it++;
        auto & entry = *current;
        if (!entry.is_closed)
        {
            if (entry.is_closing)
                continue;
            /// Nobody else touches the storage of an entry that is not closed. If the pool is full, it is tried again in the next round.
            entry.is_closing = pool.trySchedule([this, &entry]
            {
                const bool is_ok = close(entry.object.storage, entry.name_for_logs);
                std::lock_guard entry_lock(mutex);
                entry.is_closed = true;
                entry.has_error = !is_ok;
                if (!is_ok)
                    CurrentMetrics::add(CurrentMetrics::SharedCatalogDropDetachLocalTablesErrors);
            });
        }
        else if ((!entry.object.storage || isSharedPtrUnique(entry.object.storage))
            && (!entry.object.database || isSharedPtrUnique(entry.object.database)))
            released.splice(released.end(), entries, current);
    }
    warnAboutOldEntries(getNowMs());
    return released;
}

void SharedCatalogLocalQueue::release(Entry entry) const
{
    const UUID uuid = entry.object.uuid;
    const UInt64 object_generation = entry.object.object_generation;
    try
    {
        if (entry.object.storage)
        {
            /// By the UUID, so a new table with the same name is not affected.
            const auto table_id = entry.object.storage->getStorageID();
            DefinerDependencies::instance().removeDependencies(table_id);
            NamedCollectionFactory::instance().removeDependencies(table_id);
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot forget the dependencies of " + entry.name_for_logs);
    }
    if (entry.object.database)
        close(entry.object.database, entry.name_for_logs);
    entry.object.storage.reset();
    entry.object.database.reset();
    /// Before the message: whoever waits for it may want the UUID.
    entry.object.reservation.reset();
    CurrentMetrics::sub(CurrentMetrics::SharedDatabaseCatalogTablesInLocalDropDetachQueue);
    if (entry.has_error)
        CurrentMetrics::sub(CurrentMetrics::SharedCatalogDropDetachLocalTablesErrors);
    LOG_DEBUG(log, "Released {}", entry.name_for_logs);
    on_released(uuid, object_generation);
}

void SharedCatalogLocalQueue::run()
{
    setThreadName(ThreadName::DROP_TABLES);
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogLocalQueue::run");
    while (waitForWork())
        for (auto & entry : processEntries())
            release(std::move(entry));
}

}
