#pragma once

#include <Interpreters/SharedCatalogKeeper.h>
#include <Interpreters/SharedCatalogState.h>
#include <Common/Logger_fwd.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>

#include <Poco/Event.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>


namespace DB
{

/// Reads the state of the catalog, without any state of its own (G23 design 4.2).
class CatalogStateReader
{
public:
    CatalogStateReader(CatalogPaths paths_, CatalogReadLimits limits_) : paths(std::move(paths_)), limits(limits_) {}

    enum class Status : UInt8
    {
        Fetched,
        /// Keeper has an older state than `from` even after `sync`.
        Backwards,
        /// Only for fetchIncremental: the whole state must be read, `reason` says why.
        NeedFull,
        /// Only for fetchFull: the catalog has changed too much meanwhile, try again.
        TryAgain,
    };

    struct Result
    {
        Status status = Status::Fetched;
        CatalogTargetStatePtr state;
        String reason;
    };

    /// By the entries of the history after `from`. If nothing has changed, returns `from`. `watch` is set on `uuids` before anything is
    /// read, so no later commit is missed.
    Result fetchIncremental(
        const zkutil::ZooKeeperPtr & zookeeper, const CatalogTargetStatePtr & from, const Coordination::EventPtr & watch) const;

    /// Reads all records. `min_version`: what this server knows already. All with one session: with another one the reads could go back.
    Result fetchFull(const zkutil::ZooKeeperPtr & zookeeper, Int32 min_version, const Coordination::EventPtr & watch) const;

private:
    void setWatch(const zkutil::ZooKeeperPtr & zookeeper, const Coordination::EventPtr & watch) const;
    /// Folds the entries (from.last_seq, to.last_seq] into `state`. Returns false if one of them is removed already.
    bool foldEntries(
        const zkutil::ZooKeeperPtr & zookeeper, CatalogTargetState & state, const CatalogVersions & from, const CatalogVersions & to,
        CatalogFoldMode mode) const;

    const CatalogPaths paths;
    const CatalogReadLimits limits;
};

/// What the server knows about the catalog.
struct CatalogStateSnapshot
{
    CatalogTargetStatePtr target;
    /// What this server has applied and published. Written by whoever does it.
    Int32 applied_version = 0;
};

/** Keeps the state of the catalog up to date in a background thread: waits for the watch on `uuids`, and looks every 10 seconds anyway.
  *
  * If the state cannot be read, the catalog becomes unavailable: the last state stays, DDL queries are refused, and every minute there is
  * another round of attempts to read the whole state. If Keeper has an older state than this server, nothing is read any more until the server is restarted: somebody
  * must look at what has happened to the data of Keeper.
  *
  * S1 gives only this class. The server creates it, starts and stops it, publishes what `on_new_state` gets and calls setAppliedVersion in S2.
  */
class CatalogStateFetcher
{
public:
    using OnNewState = std::function<void(const CatalogTargetStatePtr & state)>;

    /// `on_new_state` is called from the thread (and from fetchNow) after every change of the version.
    CatalogStateFetcher(std::shared_ptr<const CatalogSession> session_, CatalogReadLimits limits, OnNewState on_new_state_);
    ~CatalogStateFetcher();

    /// Reads the state now: for the start of the server and after the session was lost. Throws NO_ZOOKEEPER if the catalog is unavailable;
    /// the server must not start then.
    void fetchNow();

    /// Both can be called many times and from different threads. After shutdown() it cannot be started again.
    void startup();
    void shutdown();
    /// To look at Keeper now.
    void wake() { wake_event->set(); }

    CatalogStateSnapshot getSnapshot() const;
    void setAppliedVersion(Int32 version);

    /// Why the catalog is unavailable; nothing if it is not.
    std::optional<String> getUnavailableReason() const;
    /// Throws NO_ZOOKEEPER with the reason. Every DDL query must call it.
    void checkAvailable() const;

private:
    /// Fetches once in the way that is due. Returns how long to wait, in milliseconds, if nothing happens.
    UInt64 fetch();
    /// One round: a few attempts with growing delays. Returns whether the state was read; if not, the catalog is unavailable.
    bool fetchFull();
    zkutil::ZooKeeperPtr getSyncedSession();

    void publish(const CatalogTargetStatePtr & state);
    void setUnavailable(const String & reason, bool is_backwards);
    void warnIfUnavailable();
    void run();

    const std::shared_ptr<const CatalogSession> session;
    const CatalogStateReader reader;
    const OnNewState on_new_state;
    const LoggerPtr log;

    /// The watch, `wake` and `shutdown`. It is shared with the Keeper client, which may outlive this object.
    const Coordination::EventPtr wake_event = std::make_shared<Poco::Event>();
    std::atomic<bool> is_shutdown = false;
    /// Without it: `wake_event` is set by the watch as well.
    Poco::Event shutdown_event{/*autoReset=*/ false};

    /// Only one fetch at a time.
    std::mutex fetch_mutex;
    /// The session of the last fetch: a new one may be connected to a Keeper node that lags behind.
    zkutil::ZooKeeperPtr synced_session;
    size_t incremental_failures = 0;
    std::optional<Stopwatch> unavailable_warning_watch;

    mutable std::mutex state_mutex;
    CatalogTargetStatePtr target;
    Int32 applied_version = 0;
    std::optional<String> unavailable_reason;
    /// Never reset.
    bool is_backwards_detected = false;

    /// Not taken by the thread itself.
    std::mutex lifecycle_mutex;
    std::unique_ptr<ThreadFromGlobalPool> thread;
};

}
