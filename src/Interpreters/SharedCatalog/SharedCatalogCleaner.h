#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Interpreters/SharedCatalog/SharedCatalogRemoval.h>
#include <Common/Logger_fwd.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <base/defines.h>

#include <Poco/Event.h>

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <vector>


namespace DB
{

/** Finds the creations that nobody continues (G23 design 5.13). A living creator has `intention_lock`, but it may lose its session for a
  * while, so the lock must be missing for a long time, by two clocks. The one of Keeper says how old the record is; if it jumps, the clock of
  * this process does not agree. The latter knows only what this process has seen, so a server that has just started does nothing.
  */
class CatalogStuckIntentions
{
public:
    static constexpr UInt64 MIN_OBSERVED_MS = 10 * 60 * 1000;

    /// `objects` are all INTENTIONs of the catalog, `now_ms` is monotonic. Returns the ones that were seen without the lock and without any
    /// change for long enough.
    std::vector<CatalogUnknownObject> observe(const std::vector<CatalogUnknownObject> & objects, UInt64 now_ms);

    /// Whether it is old enough by the clock of Keeper as well.
    static bool isOld(const CatalogUnknownObject & object, int64_t keeper_now_ms, UInt64 timeout_seconds);

private:
    struct Observation
    {
        RecordIdentity identity;
        UInt64 since_ms = 0;
    };
    std::map<UUID, Observation> observations;
};

/// The background removal of everything that is dropped (CatalogRemover). Every server does it; the locks in Keeper decide who removes what.
class SharedCatalogCleaner
{
public:
    SharedCatalogCleaner(ContextPtr global_context, SharedCatalogConnectionPtr connection_, CatalogStateFetcher & fetcher_);
    ~SharedCatalogCleaner();

    void startup();
    /// Interrupts the removals: another server, or this one after the restart, continues them.
    void shutdown();

    /// To begin the next round now.
    void wake() { wake_event.set(); }

private:
    void run();
    void startRemovals();
    void remove(const UUID & uuid);
    void cancelStuckIntentions();

    const SharedCatalogConnectionPtr connection;
    CatalogStateFetcher & fetcher;
    const LoggerPtr log;
    /// Its time is monotonic.
    const Stopwatch uptime;
    std::atomic<bool> need_stop = false;
    const CatalogRemover remover;

    /// Only for the thread.
    CatalogStuckIntentions stuck_intentions;

    std::mutex mutex;
    std::set<UUID> running TSA_GUARDED_BY(mutex);
    /// Not before this time, for that instance of the record. A new version of the record (for example after
    /// `--data-verified`) is tried at once.
    struct Postponed
    {
        UInt64 until_ms = 0;
        RecordIdentity identity;
    };
    std::map<UUID, Postponed> postponed TSA_GUARDED_BY(mutex);

    Poco::Event wake_event;
    ThreadPool pool;
    std::unique_ptr<ThreadFromGlobalPool> thread;
};

}
