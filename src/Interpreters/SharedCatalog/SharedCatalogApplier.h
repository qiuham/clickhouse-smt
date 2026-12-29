#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Interpreters/SharedCatalog/SharedCatalogDDL.h>
#include <Interpreters/SharedCatalog/SharedCatalogLocalQueue.h>
#include <Interpreters/SharedCatalog/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalog/SharedCatalogQueryStatus.h>
#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>
#include <Common/Logger_fwd.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadPool.h>
#include <base/defines.h>

#include <Poco/Event.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string_view>
#include <vector>


namespace DB
{

/// What the catalog wants on this server.
struct CatalogWantedObjects
{
    std::map<UUID, CatalogObjectPtr> databases;
    std::map<UUID, CatalogObjectPtr> tables;
    /// What cannot be here, with the reasons.
    std::map<UUID, String> failed;
};

/// `has_local_database` tells whether this server has a database of its own with the name: it is never replaced.
CatalogWantedObjects collectCatalogWantedObjects(
    const CatalogTargetState & state, const std::function<bool(const String & database_name)> & has_local_database);

/// How long to wait before the next attempt to get the locks of the DDL queries.
UInt64 getPublicationRetryDelay(size_t attempt);

/** Brings this server to the state of the catalog, not by repeating the queries but by the difference (G23 design 4.4): makes the new
  * objects, publishes everything at once, closes the old objects, and tells the others the version it has reached.
  *
  * Everything is done by one thread. It never waits for a DDL query, for a table to be closed, or for the structure of a table.
  */
class SharedCatalogApplier
{
public:
    SharedCatalogApplier(
        ContextPtr global_context_, SharedCatalogConnectionPtr connection_, CatalogStateFetcher & fetcher_, CatalogCreations & creations_);
    ~SharedCatalogApplier();

    /// Before startup(): applies the state that is fetched already. Throws if some objects cannot be made after several attempts, the
    /// server must not start then. The others are told nothing: neither the version nor what has failed at first is written.
    void applyAtStartup(const std::function<bool()> & is_cancelled);

    void startup();
    void shutdown();
    /// After shutdown(), when nothing uses the tables any more.
    void clear() { slots.clear(); }

    /// Tells the others what is published now. For the thread that applies, and before startup(). Keeper errors are thrown.
    CatalogProgressWriteResult writeProgress();

    /// There is something new to apply.
    void wake() { wake_event.set(); }

    /// Waits until this server shows `version`, and the object if it is given. Throws if the object could not be made here. `hint` tells the
    /// user of a query that is interrupted what has become of it.
    void waitForVersion(
        Int32 version, const std::optional<UUID> & uuid, const ContextPtr & query_context,
        std::string_view hint = CATALOG_QUERY_IS_COMMITTED) const;

    /// The same for the version alone, but not longer than `timeout_ms`. Returns whether it is reached.
    bool tryWaitForVersion(Int32 version, UInt64 timeout_ms, const ContextPtr & query_context) const;

    /// Whether a previous object with one of the UUIDs is still closed or used: a new one cannot be made before it is gone.
    bool isReleasing(const std::vector<UUID> & uuids) const;
    /// The caller must not hold anything of the objects itself, and not a snapshot either.
    void waitForRelease(const std::vector<UUID> & uuids, const ContextPtr & query_context, std::string_view hint) const;

    /// The object was not published and never will be.
    void close(CatalogReleasedObject object) { local_queue.push(std::move(object)); }
    bool isBeingClosed(const UUID & uuid) const { return local_queue.contains(uuid); }

    /// Of what is published now.
    CatalogReplicaProgress getProgress() const;

    /// The object of a database by its definition. Also to verify the definition before it is committed: it has no side effects.
    DatabasePtr buildDatabase(const CatalogObject & object) const;

    /// Held while a query of the catalog makes its plan: nothing is published meanwhile, so the published snapshot, the dependencies in
    /// DatabaseCatalog and this state are of the same version. It is nullptr before the first publication.
    SharedMutex & getPublishMutex() { return publish_mutex; }
    /// Only with getPublishMutex() held, at least shared. (Not TSA_REQUIRES_SHARED: the analysis does not know std::shared_lock.)
    CatalogTargetStatePtr getPublishedTarget() const { return applied_target; }

private:
    struct DDLLocks;

    void run();
    /// Returns how long to wait, in milliseconds, if nothing happens.
    UInt64 applyOnce();

    void processReleased();
    /// Changes the slots; the objects are not made yet.
    void updateSlots(const CatalogTargetStatePtr & target, const CatalogWantedObjects & wanted);
    void buildObjects(const CatalogTargetState & target);
    void buildTables(const CatalogTargetState & target, const std::vector<UUID> & uuids);
    void setBuildResult(const UUID & uuid, DatabasePtr database, StoragePtr storage, const String & error);
    StoragePtr buildTable(const CatalogObjectPtr & object, const String & database_name) const;
    ContextMutablePtr makeReplayContext(const CatalogObjectPtr & object) const;

    /// Returns false if a DDL query is in the way.
    bool publish(const CatalogTargetStatePtr & target);
    /// Never waits. Takes all locks or none; in the latter case returns the name that is locked by somebody else.
    static std::optional<String> tryLock(const SharedCatalogDiff & diff, DDLLocks & locks);
    /// Makes the objects that are published agree with their definitions after ALTER, each one under its own lock of ALTER. Waits for these
    /// locks no longer than a second in total. Returns whether something has changed.
    bool alignObjects(const CatalogTargetState & target);
    void setProgress(const CatalogWantedObjects & wanted);
    /// `is_reached` is called with `progress_mutex`.
    void waitForProgress(const std::function<bool()> & is_reached, const ContextPtr & query_context, std::string_view hint) const;

    const ContextPtr global_context;
    const SharedCatalogConnectionPtr connection;
    CatalogStateFetcher & fetcher;
    CatalogCreations & creations;
    const LoggerPtr log;

    SharedMutex publish_mutex;
    /// Changed only by the thread that applies.
    CatalogTargetStatePtr applied_target;

    /// Only for the thread that applies.
    CatalogLocalSlots slots;
    /// The slots are not as they are published.
    bool is_changed = false;
    /// Taken out of the slots, but the published snapshot still has them.
    std::vector<CatalogReleasedObject> released_objects;
    /// Of the objects that could not even get a slot.
    std::map<UUID, String> unreserved_objects;
    /// Something else is being created here with the same UUIDs.
    std::set<UUID> blocked_by_creations;
    UInt64 generation = 0;
    size_t blocked_publications = 0;
    UInt64 blocked_since_ms = 0;
    UInt64 blocked_warned_ms = 0;
    bool is_progress_written = true;
    bool is_starting = true;

    std::mutex messages_mutex;
    std::vector<std::pair<UUID, UInt64>> released_messages TSA_GUARDED_BY(messages_mutex);

    mutable std::mutex progress_mutex;
    mutable std::condition_variable progress_changed;
    CatalogReplicaProgress progress TSA_GUARDED_BY(progress_mutex);
    /// Whose slots are Releasing.
    std::set<UUID> releasing TSA_GUARDED_BY(progress_mutex);
    bool is_shutdown TSA_GUARDED_BY(progress_mutex) = false;

    Poco::Event wake_event;
    std::atomic<bool> need_stop = false;
    ThreadPool build_pool;
    SharedCatalogLocalQueue local_queue;
    std::unique_ptr<ThreadFromGlobalPool> thread;
};

}
