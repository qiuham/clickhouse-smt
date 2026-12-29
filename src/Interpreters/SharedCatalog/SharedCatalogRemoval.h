#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/SharedCatalog/SharedCatalogStore.h>
#include <Common/Logger_fwd.h>

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <vector>


namespace DB
{

class CatalogStateFetcher;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

/** The removal of dropped objects (G23 design 5.3, 5.5 - 5.8). DROP only changes records; what is shared is removed later by any server, in
  * the same way for a dropped table, a failed creation and the tables of a dropped database:
  *
  *   D1  takes `drop_lock` of the main object of the group;
  *   D2  reads the current state and proves that the shared entities are the ones of the records;
  *   D3  if nobody was given time for UNDROP, lets the other servers forget the tables first (only to spare them errors);
  *   D4  commits DROP_IN_PROGRESS together with the write barrier of the tables. There is no way back from here;
  *   D5  removes the entities, the one of the main object last;
  *   D6  removes the records.
  *
  * The version of the main record is the epoch of the removal: whoever continues after another server commits a new version first, and every
  * request of D5 and D6 checks the version and the lock. So a request of the previous server fails, however late it arrives.
  */

/// What is removed together.
struct CatalogRemovalGroup
{
    /// The main object is the last one.
    std::vector<CatalogObject> objects;
    /// The group is not as it must be. It is removed all the same.
    Strings warnings;
};

/// Whether a server may take the object to remove it. A group is taken by its main object, a database when it has no tables any more.
bool canRemoveCatalogObject(const CatalogTargetState & state, const UUID & uuid, UInt64 now);
/// All such objects.
std::vector<UUID> findCatalogRemovals(const CatalogTargetState & state, UInt64 now);
/// Of an object that can be removed and is not a database.
CatalogRemovalGroup getCatalogRemovalGroup(const CatalogTargetState & state, const UUID & uuid);

/// What a server that has just taken a group has to do first.
enum class CatalogRemovalStep : UInt8
{
    Fence,           /// D4.
    TakeOver,        /// D4 was done by another server or in another session: a new epoch.
    RemoveRecords,   /// D6: there is nothing shared, or it is removed already.
};
CatalogRemovalStep decideOnCatalogRemoval(const std::vector<CatalogObject> & objects);

/// D4. `snapshot_mutex` is nullptr if there is no table to fence. Every object must have the version that was judged in D2.
CatalogPlan makeCatalogFencePlan(
    const std::vector<CatalogObject> & objects, const zkutil::EphemeralNodeGuard & drop_lock,
    const zkutil::EphemeralNodeGuard * snapshot_mutex, UInt64 now);
CatalogPlan makeCatalogTakeOverPlan(const CatalogObject & main_object, const zkutil::EphemeralNodeGuard & drop_lock);
/// The data of the object is removed. It goes into the multi that removes the root (SharedMergeTreeRemovalCredentials::final_requests).
CatalogPlan makeCatalogDataRemovedPlan(const CatalogObject & object);
/// D6.
CatalogPlan makeCatalogRecordsRemovalPlan(const std::vector<CatalogObject> & objects, const EphemeralNodeGuardPtr & drop_lock);

/// After the answer to one of these commits was lost, with a new session: whether it was applied. The main record says it by the operation,
/// and after D4 every `dropped` that was created must have the same operation: that some `dropped` exists proves nothing. Throws
/// UNKNOWN_STATUS_OF_TRANSACTION if the nodes contradict each other.
bool isCatalogRemovalCommitApplied(const CatalogStore & store, const zkutil::ZooKeeperPtr & zookeeper, const CatalogPlan & plan);

/// The right to remove something of the group: checked by every request. `main_object` is with its current version.
Coordination::Requests makeCatalogRemovalCredentials(
    const CatalogPaths & paths, const CatalogObject & main_object, const zkutil::EphemeralNodeGuard & drop_lock);

/// One of the objects that has parts locked by a snapshot, also by one that is still being made. Such a table is neither dropped nor removed.
std::optional<UUID> findCatalogSnapshotLock(const zkutil::ZooKeeperPtr & zookeeper, const std::vector<UUID> & uuids);

/// The objects in Keeper that `state` does not have: the INTENTIONs, and what was changed after it.
struct CatalogUnknownObject
{
    CatalogObject object;
    /// By the clock of Keeper.
    int64_t create_time_ms = 0;
    /// Its creator is alive.
    bool has_intention_lock = false;
};
std::vector<CatalogUnknownObject> readUnknownCatalogObjects(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits, const CatalogTargetState & state);

class CatalogRemover
{
public:
    enum class Outcome : UInt8
    {
        Removed,
        Progress,         /// There is something else to do now, e.g. with the tables of the database.
        Nothing,          /// Another server does it, or there is nothing to do any more.
        SnapshotLocked,   /// Wait for the snapshots.
        Stopped,          /// Somebody has to find out where the data is.
    };

    CatalogRemover(
        ContextPtr global_context_, SharedCatalogConnectionPtr connection_, CatalogStateFetcher & fetcher_, std::function<bool()> is_cancelled_);

    /// One attempt. Throws if it was interrupted: it can be repeated at any time, by any server. Can be called from many threads.
    Outcome remove(const UUID & uuid) const;

    /// Nobody creates the object any more: it goes the same way as after a failed creation.
    void cancelIntention(const CatalogObject & object) const;

private:
    using DropLock = EphemeralNodeGuardPtr;

    /// The state that is not older than `zookeeper` now.
    CatalogTargetStatePtr getCurrentState(const zkutil::ZooKeeperPtr & zookeeper) const;
    /// Call it just before the commit: the plan gets the newest entry of the history that is known now.
    CatalogPlan addOrigin(CatalogPlan plan) const;
    CatalogLockedCommitResult commitUnderLock(const CatalogPlan & plan, const DropLock & drop_lock) const;
    /// Throws ABORTED if the session of the lock is lost: even if the plan was committed, the lock has to be taken again.
    void commit(CatalogPlan plan, const DropLock & drop_lock) const;

    Outcome removeGroup(const UUID & uuid, const DropLock & drop_lock, const CatalogTargetStatePtr & state) const;
    Outcome removeDatabase(const CatalogObject & database, const DropLock & drop_lock, const CatalogTargetStatePtr & state) const;

    /// D2. Why the data of the object cannot be removed, or cannot be removed by this server.
    std::optional<String> findProblem(
        const zkutil::ZooKeeperPtr & zookeeper, const CatalogObject & object, std::map<UUID, DiskPtr> & disks) const;
    DiskPtr tryGetDisk(const CatalogRecord & record) const;
    /// D3.
    void waitForActiveReplicas(const zkutil::ZooKeeperPtr & zookeeper, Int32 version) const;
    /// D4. Returns false if there is a snapshot.
    bool fence(std::vector<CatalogObject> & objects, const DropLock & drop_lock) const;
    /// The lost session may keep the mutex until it expires, and nobody can make a snapshot meanwhile.
    void removeLostSnapshotMutex(const zkutil::EphemeralNodeGuard & snapshot_mutex) const;
    /// D5.
    void removeTableData(
        CatalogObject & object, const CatalogObject & main_object, const DropLock & drop_lock, const DiskPtr & disk) const;
    /// The same for a refreshable materialized view (5.9).
    void removeRefreshCoordination(CatalogObject & object, const CatalogObject & main_object, const DropLock & drop_lock) const;
    /// The names in the database that belong to nothing. Returns false if there is a name of an existing table.
    bool removeLeftNames(const CatalogObject & database, const DropLock & drop_lock) const;

    void checkCancelled() const;

    const ContextPtr global_context;
    const SharedCatalogConnectionPtr connection;
    const CatalogPaths & paths;
    CatalogStateFetcher & fetcher;
    const std::function<bool()> is_cancelled;
    const LoggerPtr log;
};

}
