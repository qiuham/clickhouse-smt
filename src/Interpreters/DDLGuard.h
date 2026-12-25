#pragma once

#include <Common/SharedMutex.h>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>

#include "config.h"


namespace DB
{

/// Allows executing DDL query only in one thread.
/// Puts an element into the map, locks tables's mutex, counts how much threads run parallel query on the table,
/// when counter is 0 erases element in the destructor.
/// If the element already exists in the map, waits when ddl query will be finished in other thread.
class DDLGuard
{
public:
    struct Entry
    {
      std::unique_ptr<std::mutex> mutex;
      UInt32 counter;
    };

    /// Element name -> (mutex, counter).
    /// NOTE: using std::map here (and not std::unordered_map) to avoid iterator invalidation on insertion.
    using Map = std::map<String, Entry>;

    DDLGuard(
        Map & map_,
        SharedMutex & db_mutex_,
        std::unique_lock<std::mutex> guards_lock_,
        const String & elem,
        const String & database_name);
#if CLICKHOUSE_CLOUD
    /// Does not wait. If isAcquired() is false, it holds nothing.
    DDLGuard(
        Map & map_,
        SharedMutex & db_mutex_,
        std::unique_lock<std::mutex> guards_lock_,
        const String & elem,
        std::try_to_lock_t);
    bool isAcquired() const { return is_acquired; }
#endif
    ~DDLGuard();

    /// Unlocks table name, keeps holding read lock for database name
    void releaseTableLock() noexcept;

#if CLICKHOUSE_CLOUD && defined(DEBUG_OR_SANITIZER_BUILD)
    /// To verify that a query of the Shared Catalog does not wait for a thread that needs its guards.
    static size_t getNumberHeldByThisThread();

private:
    /// Counts for the thread that has made the guard, whoever destroys it.
    struct HeldCounter
    {
        HeldCounter();
        ~HeldCounter();
        HeldCounter(const HeldCounter &) = delete;
        HeldCounter & operator=(const HeldCounter &) = delete;
        const std::shared_ptr<std::atomic<size_t>> counter;
    };
    HeldCounter held_counter;
#endif

private:
    Map & map;
    SharedMutex & db_mutex;
    Map::iterator it;
    std::unique_lock<std::mutex> guards_lock;
    std::unique_lock<std::mutex> table_lock;
    bool table_lock_removed = false;
    bool is_database_guard = false;
    bool is_acquired = true;
};

using DDLGuardPtr = std::unique_ptr<DDLGuard>;

}
