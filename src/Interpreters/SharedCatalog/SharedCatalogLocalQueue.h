#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogLocalSlots.h>
#include <Common/Logger_fwd.h>
#include <Common/ThreadPool.h>
#include <base/defines.h>

#include <condition_variable>
#include <functional>
#include <list>
#include <memory>
#include <mutex>


namespace DB
{

/** Closes the objects of the catalog that are not needed on this server any more (G23 design 5.11): shuts the table down, waits until no
  * query uses it, forgets what it has registered in this process, and destroys it. The same after DROP and DETACH: IStorage::drop is never
  * called, because everything that is shared is removed by the catalog.
  */
class SharedCatalogLocalQueue
{
public:
    /// Called without any lock when the object is destroyed. Its UUID may still be reserved by others.
    using OnReleased = std::function<void(const UUID & uuid, UInt64 object_generation)>;

    SharedCatalogLocalQueue(size_t threads, OnReleased on_released_);
    ~SharedCatalogLocalQueue();

    void startup();
    /// Closes everything that is left, without waiting for the queries that still use it.
    void shutdown();

    void push(CatalogReleasedObject object);
    bool contains(const UUID & uuid) const;

private:
    struct Entry
    {
        CatalogReleasedObject object;
        String name_for_logs;
        UInt64 begin_ms = 0;
        UInt64 warned_ms = 0;
        bool is_closing = false;
        bool is_closed = false;
        bool has_error = false;
    };

    void run();
    /// Returns false at the shutdown.
    bool waitForWork();
    /// Begins to close the new entries. Returns the ones that nobody uses any more.
    std::list<Entry> processEntries();
    void release(Entry entry) const;
    /// Of a storage; exceptions are logged. Returns whether there were none.
    bool close(const StoragePtr & storage, const String & name_for_logs) const;
    /// The same for a database that nobody uses any more.
    bool close(const DatabasePtr & database, const String & name_for_logs) const;
    void warnAboutOldEntries(UInt64 now_ms) TSA_REQUIRES(mutex);

    const OnReleased on_released;
    const LoggerPtr log;

    mutable std::mutex mutex;
    std::condition_variable wakeup;
    /// The addresses of the entries do not change: the threads that close them hold references.
    std::list<Entry> entries TSA_GUARDED_BY(mutex);
    bool is_shutdown TSA_GUARDED_BY(mutex) = false;

    ThreadPool pool;
    std::unique_ptr<ThreadFromGlobalPool> thread;
};

}
