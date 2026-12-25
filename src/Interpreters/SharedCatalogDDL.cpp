#include <Interpreters/SharedCatalogDDL.h>

#include <Core/ServerUUID.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalogPublished.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>

#include <utility>
#include <variant>

#include <boost/algorithm/string/replace.hpp>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_DROPPED;
}

CatalogObject CatalogPendingObject::getObject() const
{
    std::lock_guard lock(mutex);
    return intention.object;
}

void CatalogPendingObject::setStorage(StoragePtr storage_, String create_query_)
{
    std::lock_guard lock(local_mutex);
    if (storage)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is created twice by the same query", uuid);
    storage = std::move(storage_);
    create_query = std::move(create_query_);
}

StoragePtr CatalogPendingObject::getStorage() const
{
    std::lock_guard lock(local_mutex);
    return storage;
}

String CatalogPendingObject::getCreateQuery() const
{
    std::lock_guard lock(local_mutex);
    return create_query;
}

int64_t CatalogPendingObject::createRoot(
    const CatalogStore & store, const SharedMergeTreeInstance & instance, const Coordination::Requests & create_root)
{
    std::lock_guard lock(mutex);
    return store.createOwnedRoot(intention, instance, create_root, /*root_data=*/ "");
}

void CatalogPendingObject::renewLockUnlocked(const SharedCatalogConnection & connection)
{
    const auto zookeeper = connection.session->get();
    /// A second guard of the same node would remove it.
    if (zookeeper == intention.lock->getZooKeeper())
        return;
    zookeeper->sync(connection.session->getPaths().uuids());
    intention.lock = connection.store->renewIntentionLock(
        zookeeper, intention.object.identity, intention.lock->getCzxid(), intention.lock_sessions);
}

void CatalogPendingObject::refreshObjectUnlocked(const SharedCatalogConnection & connection)
{
    const auto zookeeper = connection.session->get();
    zookeeper->sync(connection.session->getPaths().uuids());
    auto current = connection.store->tryReadObject(zookeeper, uuid);
    if (!current || current->identity.czxid != intention.object.identity.czxid || current->record.stage != CatalogObjectStage::Intention)
        throw Exception(ErrorCodes::ABORTED, "Object {} is not being created in the Shared Catalog any more", uuid);
    intention.object = std::move(*current);
}

void CatalogPendingObject::renewLock(const SharedCatalogConnection & connection)
{
    std::lock_guard lock(mutex);
    renewLockUnlocked(connection);
}

CatalogPlan::Target CatalogPendingObject::makePromotion(const SharedCatalogConnection & connection, std::vector<UUID> inner_uuids)
{
    String final_create_query;
    {
        std::lock_guard lock(local_mutex);
        if (!storage)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} was not created, but its query has finished", uuid);
        final_create_query = create_query;
    }
    std::lock_guard lock(mutex);
    renewLockUnlocked(connection);
    auto target = makeCatalogPromotion(intention.object, intention.lock, std::move(inner_uuids));
    target.after->create_query = std::move(final_create_query);
    return target;
}

CatalogPlan::Target CatalogPendingObject::makeFailure(const SharedCatalogConnection & connection, UInt64 time)
{
    std::lock_guard lock(mutex);
    refreshObjectUnlocked(connection);
    renewLockUnlocked(connection);
    return makeCatalogFailedCreation(intention.object, intention.lock, time);
}

CatalogReleasedObject CatalogPendingObject::release()
{
    std::lock_guard lock(local_mutex);
    CatalogReleasedObject released;
    released.reservation = std::exchange(reservation, nullptr);
    released.uuid = uuid;
    released.storage = std::exchange(storage, nullptr);
    return released;
}

CatalogPendingObjectPtr CatalogPendingSet::tryGet(const UUID & uuid) const
{
    for (const auto & object : objects)
        if (object->getUUID() == uuid)
            return object;
    return nullptr;
}

StoragePtr CatalogPendingSet::tryGetStorage(const StorageID & table_id) const
{
    if (table_id.hasUUID())
    {
        const auto object = tryGet(table_id.uuid);
        return object ? object->getStorage() : nullptr;
    }
    if (table_id.database_name != database.record.name)
        return nullptr;
    for (const auto & object : objects)
        if (object->getObject().record.name == table_id.table_name)
            return object->getStorage();
    return nullptr;
}

void CatalogCreations::add(const CatalogPendingObjectPtr & object)
{
    std::lock_guard lock(mutex);
    if (!entries.emplace(object->getUUID(), Entry{.object = object, .committed_version = std::nullopt}).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is being created already", object->getUUID());
}

void CatalogCreations::setCommitted(const std::vector<UUID> & uuids, Int32 version)
{
    std::lock_guard lock(mutex);
    for (const auto & uuid : uuids)
        if (const auto it = entries.find(uuid); it != entries.end())
            it->second.committed_version = version;
}

void CatalogCreations::remove(const UUID & uuid)
{
    std::lock_guard lock(mutex);
    entries.erase(uuid);
}

std::optional<CatalogPendingObjectPtr> CatalogCreations::take(const RecordIdentity & created)
{
    std::lock_guard lock(mutex);
    const auto it = entries.find(created.uuid);
    if (it == entries.end())
        return std::nullopt;
    if (it->second.object->getRecordCzxid() != created.czxid)
        return CatalogPendingObjectPtr{};
    auto object = std::move(it->second.object);
    entries.erase(it);
    return object;
}

std::vector<CatalogPendingObjectPtr> CatalogCreations::getAll() const
{
    std::lock_guard lock(mutex);
    std::vector<CatalogPendingObjectPtr> result;
    for (const auto & [_, entry] : entries)
        result.push_back(entry.object);
    return result;
}

std::vector<CatalogPendingObjectPtr> CatalogCreations::takeAll()
{
    std::lock_guard lock(mutex);
    std::vector<CatalogPendingObjectPtr> result;
    for (auto & [_, entry] : entries)
        result.push_back(std::move(entry.object));
    entries.clear();
    return result;
}

void SharedCatalogLiveTables::add(const StoragePtr & table)
{
    table->is_managed_by_shared_catalog = true;
    std::lock_guard lock(mutex);
    std::erase_if(tables, [](const auto & other) { return other.expired(); });
    tables.push_back(table);
}

void SharedCatalogLiveTables::remove(const StoragePtr & table)
{
    std::lock_guard lock(mutex);
    std::erase_if(tables, [&](const auto & other) { return other.expired() || other.lock() == table; });
}

std::vector<StoragePtr> SharedCatalogLiveTables::getAll() const
{
    std::lock_guard lock(mutex);
    std::vector<StoragePtr> result;
    for (const auto & table : tables)
        if (auto locked = table.lock())
            result.push_back(std::move(locked));
    return result;
}

namespace
{

class SharedCatalogTable final : public ISharedCatalogTable
{
public:
    SharedCatalogTable(SharedCatalogConnectionPtr connection_, const CatalogObject & object, std::weak_ptr<CatalogPendingObject> pending_)
        : connection(std::move(connection_))
        , uuid(object.identity.uuid)
        , record_czxid(object.identity.czxid)
        , pending(std::move(pending_))
    {
        if (object.record.instance)
            instance = std::get<SharedMergeTreeInstance>(*object.record.instance);
    }

    std::optional<SharedMergeTreeInstance> getInstance() const override
    {
        std::lock_guard lock(mutex);
        return instance;
    }

    SharedMergeTreeCatalogOwner makeOwner(const SharedMergeTreeInstance & table_instance) const override
    {
        return makeCatalogOwner(connection->catalog_uuid, uuid, table_instance);
    }

    int64_t createRoot(const SharedMergeTreeInstance & new_instance, const Coordination::Requests & create_root) override
    {
        const auto object = pending.lock();
        if (!object)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is created outside of a query of the Shared Catalog", uuid);
        const int64_t root_czxid = object->createRoot(*connection->store, new_instance, create_root);
        std::lock_guard lock(mutex);
        instance = new_instance;
        instance->root_czxid = root_czxid;
        return root_czxid;
    }

    bool ownsReplicaName() const override { return connection->replica->isActive(); }

    void addRegistrationChecks(const zkutil::ZooKeeperPtr & zookeeper, Coordination::Requests & ops) const override
    {
        /// The version is read every time: it is changed when something that depends on the table is created.
        const auto object = connection->store->tryReadObject(zookeeper, uuid);
        if (!object || object->identity.czxid != record_czxid
            || (object->record.stage != CatalogObjectStage::Intention && object->record.stage != CatalogObjectStage::Created))
            throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is not in the Shared Catalog any more", uuid);
        ops.emplace_back(connection->replica->makeActiveCheck());
        ops.emplace_back(zkutil::makeCheckInstanceRequest(
            connection->session->getPaths().object(uuid), object->identity.czxid, object->identity.version));
    }

    bool isPublished() const override
    {
        const auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
        const auto * object = snapshot ? snapshot->tryGet(uuid) : nullptr;
        return object && object->state == SharedCatalogPublishedObject::State::Ready;
    }

private:
    const SharedCatalogConnectionPtr connection;
    const UUID uuid;
    const int64_t record_czxid;
    /// Only while the table is being created.
    const std::weak_ptr<CatalogPendingObject> pending;

    mutable std::mutex mutex;
    std::optional<SharedMergeTreeInstance> instance TSA_GUARDED_BY(mutex);
};

}

SharedCatalogTablePtr SharedCatalogDDL::makeTable(const StorageID & table_id) const
{
    if (is_initial)
    {
        const auto pending_set = pending.lock();
        const auto object = pending_set ? pending_set->tryGet(table_id.uuid) : nullptr;
        if (!object)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Table {} is created without an INTENTION in the Shared Catalog", table_id.getNameForLogs());
        return std::make_shared<SharedCatalogTable>(connection, object->getObject(), object);
    }

    (void)getInstanceOfReplayedTable(table_id);
    return std::make_shared<SharedCatalogTable>(connection, *replayed, std::weak_ptr<CatalogPendingObject>{});
}

const SharedMergeTreeInstance & SharedCatalogDDL::getInstanceOfReplayedTable(const StorageID & table_id) const
{
    if (!replayed || replayed->identity.uuid != table_id.uuid)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Table {} is not the one that the Shared Catalog creates now", table_id.getNameForLogs());
    const auto * instance = replayed->record.instance ? std::get_if<SharedMergeTreeInstance>(&*replayed->record.instance) : nullptr;
    if (!instance)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The record of table {} does not say where the table is", table_id.getNameForLogs());
    return *instance;
}

String SharedCatalogDDL::expandPathMacros(String path) const
{
    boost::replace_all(path, "{shard}", SHARED_CATALOG_SHARD_NAME);
    boost::replace_all(path, "{replica}", connection->settings.replica_name);
    return path;
}

void checkReplicaNameArgumentInSharedDatabase(const String & replica_name)
{
    if (!replica_name.contains("{replica}"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The replica name of a table in a Shared database must contain the macro {{replica}}, but it is '{}': "
            "all servers use the same definition, and each needs its own name", replica_name);
}

ASTPtr cloneNormalizedCreateQuery(const ASTPtr & query)
{
    auto result = query->clone();
    auto & create = result->as<ASTCreateQuery &>();
    if (!create.columns_list)
        return result;

    auto & lists = *create.columns_list;
    auto reset_if_empty = [&](ASTExpressionList *& list)
    {
        if (list && list->children.empty())
            lists.reset(list);
    };
    reset_if_empty(lists.columns);
    reset_if_empty(lists.indices);
    reset_if_empty(lists.constraints);
    reset_if_empty(lists.projections);
    if (lists.children.empty())
        create.reset(create.columns_list);
    return result;
}

}
