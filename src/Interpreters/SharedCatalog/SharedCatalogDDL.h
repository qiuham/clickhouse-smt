#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogConnection.h>
#include <Interpreters/SharedCatalog/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalog/SharedCatalogStore.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/MaterializedView/SharedCatalogRefresh.h>
#include <Interpreters/SharedCatalog/SharedCatalogTable.h>
#include <Common/Logger_fwd.h>
#include <base/defines.h>

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>


namespace DB
{

/** A table that is being created by a query of this server, from the INTENTION in the catalog until the table is published or given up
  * (G23 design 3.6). It is the only owner of the reservation of the UUID, of the lock in Keeper and of the storage.
  *
  * The query works with it in its own thread. The thread that restores a lost session may renew the lock at the same time, therefore the
  * mutex.
  */
class CatalogPendingObject
{
public:
    CatalogPendingObject(UUIDReservation reservation_, CatalogIntention intention_)
        : reservation(std::move(reservation_))
        , uuid(intention_.object.identity.uuid)
        , record_czxid(intention_.object.identity.czxid)
        , intention(std::move(intention_))
    {
    }

    const UUID & getUUID() const { return uuid; }
    /// Of the record; it never changes.
    int64_t getRecordCzxid() const { return record_czxid; }
    CatalogObject getObject() const;

    /// The storage and its definition, which is final only now: the storage may have added something to it.
    void setStorage(StoragePtr storage_, String create_query_);
    StoragePtr getStorage() const;
    String getCreateQuery() const;

    /// See CatalogStore::createOwnedRoot.
    int64_t createRoot(
        const CatalogStore & store, CatalogInstance instance, const Coordination::Requests & create_root, const String & root_data);
    /// Does nothing if the lock is of the current session. Throws ABORTED if the INTENTION was cleaned up.
    void renewLock(const SharedCatalogConnection & connection);

    /// What to commit, with the lock of the current session.
    CatalogPlan::Target makePromotion(const SharedCatalogConnection & connection, std::vector<UUID> inner_uuids);
    /// Throws ABORTED if the object is not an INTENTION any more.
    CatalogPlan::Target makeFailure(const SharedCatalogConnection & connection, UInt64 time);

    /// Everything local goes away from here, to be published or to be closed. Does not wait for Keeper. The next calls return nothing.
    CatalogReleasedObject release();

private:
    void renewLockUnlocked(const SharedCatalogConnection & connection) TSA_REQUIRES(mutex);
    /// Takes the record from Keeper: the multi that created the root has changed it, and its answer may have been lost.
    void refreshObjectUnlocked(const SharedCatalogConnection & connection) TSA_REQUIRES(mutex);

    /// Of what is on this server. Never held during a request to Keeper, as opposed to `mutex`: the thread that applies the state takes it.
    mutable std::mutex local_mutex;
    /// The members are destroyed in the reverse order: the storage first.
    UUIDReservation reservation TSA_GUARDED_BY(local_mutex);
    const UUID uuid;
    const int64_t record_czxid;
    mutable std::mutex mutex;
    CatalogIntention intention TSA_GUARDED_BY(mutex);
    String create_query TSA_GUARDED_BY(local_mutex);
    StoragePtr storage TSA_GUARDED_BY(local_mutex);
};
using CatalogPendingObjectPtr = std::shared_ptr<CatalogPendingObject>;

/// Everything that one query creates: the main object is the first one, its inner tables follow.
struct CatalogPendingSet
{
    CatalogObject database;
    std::vector<CatalogPendingObjectPtr> objects;

    CatalogPendingObjectPtr tryGet(const UUID & uuid) const;
    /// The ones that this query has created.
    std::vector<UUID> getUUIDs() const;
    /// By the UUID if there is one, otherwise by the name.
    StoragePtr tryGetStorage(const StorageID & table_id) const;
};
using CatalogPendingSetPtr = std::shared_ptr<CatalogPendingSet>;

/** The objects that queries of this server have created: whoever applies the state of the catalog must not make them once more, but take
  * them from here.
  *
  * Whether a creation was committed is said only by the catalog: a record that is Created and has the czxid of this creation cannot come from
  * anybody else, because only the holder of `intention_lock` takes a record out of INTENTION in this way. So the object can be taken as soon
  * as the record is seen, whatever has happened to the query since its commit.
  */
class CatalogCreations
{
public:
    void add(const CatalogPendingObjectPtr & object);
    /// The query knows that they were committed. They may be taken already. `version` is not less than the one of the commit.
    void setCommitted(const std::vector<UUID> & uuids, Int32 version);
    void remove(const UUID & uuid);

    /// For an object that is Created in the catalog. nullopt: nothing with this UUID is being created here. nullptr: something is, but it is
    /// not this object; it has failed, and it keeps the UUID until it is cleaned up.
    std::optional<CatalogPendingObjectPtr> take(const RecordIdentity & created);
    /// The committed ones that `version` must have, except the wanted ones: they were dropped before anybody could take them.
    template <typename IsWanted>
    std::vector<CatalogPendingObjectPtr> takeObsolete(Int32 version, const IsWanted & is_wanted)
    {
        std::lock_guard lock(mutex);
        std::vector<CatalogPendingObjectPtr> result;
        std::erase_if(entries, [&](const auto & uuid_and_entry)
        {
            const auto & [uuid, entry] = uuid_and_entry;
            if (!entry.committed_version || *entry.committed_version > version || is_wanted(uuid))
                return false;
            result.push_back(entry.object);
            return true;
        });
        return result;
    }
    /// All that were not taken.
    std::vector<CatalogPendingObjectPtr> getAll() const;
    /// At the shutdown.
    std::vector<CatalogPendingObjectPtr> takeAll();

private:
    struct Entry
    {
        CatalogPendingObjectPtr object;
        std::optional<Int32> committed_version;
    };

    mutable std::mutex mutex;
    std::map<UUID, Entry> entries TSA_GUARDED_BY(mutex);
};

class CatalogTableAlter;

/// In the context of a query that the catalog itself executes, and of the creation of a table by its record (G23 design 3.3).
struct SharedCatalogDDL
{
    SharedCatalogConnectionPtr connection;
    /// The query that changes the catalog, as opposed to the servers that follow it.
    bool is_initial = false;
    /// Initial only. Weak: the storages keep copies of the context, and they must not keep other storages.
    std::weak_ptr<CatalogPendingSet> pending;
    /// Initial only: ALTER of a table.
    std::shared_ptr<CatalogTableAlter> table_alter;
    /// Initial only: the table is the temporary one of a refresh of this view.
    std::optional<UUID> refreshed_view;
    /// Initial only: the table has a temporary name (CREATE OR REPLACE), for which the user needs no rights.
    bool is_replace_temp = false;
    /// Not initial only: what is being created.
    CatalogObjectPtr replayed;
    /// Not initial only: the object is made only to take its metadata, and will never work. It must not touch anything that the real one uses.
    bool is_for_metadata_only = false;

    /// The connection of a table with the catalog. Throws LOGICAL_ERROR if the table is not the one that is being created.
    SharedCatalogTablePtr makeTable(const StorageID & table_id) const;
    /// Not initial only: where the table is. Throws LOGICAL_ERROR as well.
    const SharedMergeTreeInstance & getInstanceOfReplayedTable(const StorageID & table_id) const;
    /// What the SharedMergeTree table uses on this server instead of the settings in its definition. Throws LOGICAL_ERROR as well.
    SettingsChanges getReplicaGroupSettings(const UUID & table_uuid) const;

    /// The same for the coordination of a refreshable materialized view.
    SharedCatalogRefreshPtr makeRefresh(const StorageID & view_id, const ContextPtr & context) const;

    /// {shard} and {replica} in the paths of a Shared database, whatever the macros of this server are: there is one shard, and the replica
    /// is the one of the catalog, because the catalog decides whose it is (G23 design 4.7).
    String expandPathMacros(String path) const;
};
using SharedCatalogDDLPtr = std::shared_ptr<const SharedCatalogDDL>;

/// The replica name in the arguments of the engine: every server must get its own one from it, and the catalog must know whose it is.
/// Throws BAD_ARGUMENTS.
void checkReplicaNameArgumentInSharedDatabase(const String & replica_name);
/// The query for the inner interpreter. The outer one has normalized it, and where there was nothing it has left empty lists, which mean
/// something else than no lists: "a table without columns" instead of "the columns are found out by the engine". A Replicated database gets
/// rid of them because it sends the query as a text.
ASTPtr cloneNormalizedCreateQuery(const ASTPtr & query);
/// The only shard of the catalog.
inline constexpr auto SHARED_CATALOG_SHARD_NAME = "default";

}
