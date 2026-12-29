#include <Interpreters/SharedCatalog/SharedCatalogRemoval.h>

#include <Backups/BackupsHelper.h>
#include <Backups/SnapshotCommitMutexGuard.h>
#include <Backups/SnapshotCommon.h>
#include <Disks/DiskType.h>
#include <Disks/IDisk.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalog/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalog/SharedCatalogInspection.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/MaterializedView/SharedCatalogRefresh.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreeTableRemoval.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>
#include <base/sort.h>

#include <algorithm>
#include <ctime>
#include <utility>

#include <fmt/format.h>


namespace DB
{

namespace FailPoints
{
    extern const char shared_catalog_pause_after_removal_fence[];
    extern const char shared_catalog_pause_before_records_removal[];
    extern const char shared_catalog_pause_before_removal_fence[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

constexpr UInt64 STATE_POLL_MS = 20;
/// The other servers have this time to forget a table that was dropped without a delay.
constexpr UInt64 MAX_WAIT_FOR_REPLICAS_MS = 60 * 1000;
constexpr UInt64 REPLICAS_POLL_MS = 200;

UInt64 getNow()
{
    return static_cast<UInt64>(std::time(nullptr));
}

bool isParentBeingRemoved(const CatalogTargetState & state, const CatalogRecord & record)
{
    const auto database = state.tryGetParent(record);
    return database && database->record.stage == CatalogObjectStage::DropInProgress;
}

/// An inner table whose main object is not there any more. Only after somebody has damaged the catalog.
bool isOrphan(const CatalogTargetState & state, const CatalogRecord & record)
{
    return record.main_uuid != UUIDHelpers::Nil && !state.tryGet(record.main_uuid) && !state.malformed.contains(record.main_uuid);
}

/// Otherwise it is removed by itself, never by both. The temporary table of a refresh whose view is in another database still belongs to the view if
/// its own database is dropped; if the view is dropped, it does not belong to it any more (makeCatalogDropTargets).
bool isRemovedWithMainObject(const CatalogRecord & record, const CatalogRecord & main_record)
{
    return record.parent_uuid == main_record.parent_uuid;
}

/// Of a group that is not removed yet.
bool hasDataToRemove(const CatalogRecord & record)
{
    return record.instance && record.cleanup != CatalogCleanup::Done;
}

const SharedMergeTreeInstance * tryGetTableToRemove(const CatalogRecord & record)
{
    return hasDataToRemove(record) ? std::get_if<SharedMergeTreeInstance>(&*record.instance) : nullptr;
}

CatalogPlan::Target makeTarget(const CatalogObject & object, std::optional<CatalogRecord> after)
{
    CatalogPlan::Target target;
    target.uuid = object.identity.uuid;
    target.before = object;
    target.after = std::move(after);
    return target;
}

[[noreturn]] void throwLostRight(const UUID & uuid, Coordination::Error code)
{
    throw Exception(ErrorCodes::ABORTED, "The removal of object {} of the Shared Catalog was interrupted ({}): the session of its lock was "
        "lost, or something has changed. It will be continued", uuid, code);
}

}

bool canRemoveCatalogObject(const CatalogTargetState & state, const UUID & uuid, UInt64 now)
{
    const auto object = state.tryGet(uuid);
    if (!object)
        return false;
    const auto & record = object->record;
    const bool is_expired = record.stage == CatalogObjectStage::DropScheduled && record.drop_time + record.drop_delay_seconds <= now;

    if (record.isDatabase())
    {
        if (record.stage != CatalogObjectStage::DropInProgress)
            return is_expired;
        return std::ranges::none_of(state.objects, [&](const auto & uuid_and_object) { return uuid_and_object.second->record.parent_uuid == uuid; });
    }

    if (record.stage != CatalogObjectStage::DropInProgress && !is_expired && !isParentBeingRemoved(state, record))
        return false;
    if (record.main_uuid == UUIDHelpers::Nil || isFailedCatalogCreation(record) || isOrphan(state, record))
        return true;
    const auto main_object = state.tryGet(record.main_uuid);
    return main_object && !isRemovedWithMainObject(record, main_object->record);
}

std::vector<UUID> findCatalogRemovals(const CatalogTargetState & state, UInt64 now)
{
    std::vector<UUID> uuids;
    for (const auto & [uuid, _] : state.objects)
        if (canRemoveCatalogObject(state, uuid, now))
            uuids.push_back(uuid);
    return uuids;
}

CatalogRemovalGroup getCatalogRemovalGroup(const CatalogTargetState & state, const UUID & uuid)
{
    const auto main_object = state.tryGet(uuid);
    if (!main_object || main_object->record.isDatabase())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} is not a table of the Shared Catalog", uuid);
    const auto & record = main_object->record;

    CatalogRemovalGroup group;
    if (isFailedCatalogCreation(record))
    {
        group.objects.push_back(*main_object);
        return group;
    }
    if (isOrphan(state, record))
        group.warnings.push_back(fmt::format("its main object {} does not exist", toString(record.main_uuid)));

    const bool is_parent_removed = isParentBeingRemoved(state, record);
    for (const auto & [inner_uuid, inner] : state.objects)
    {
        if (inner->record.main_uuid != uuid || isFailedCatalogCreation(inner->record) || !isRemovedWithMainObject(inner->record, record))
            continue;
        if (inner->record.isDropped() || is_parent_removed)
            group.objects.push_back(*inner);
        else
            group.warnings.push_back(fmt::format("its inner table {} is {}, it is not removed", toString(inner_uuid), toText(inner->record.stage)));
    }
    ::sort(group.objects.begin(), group.objects.end(), [](const auto & lhs, const auto & rhs) { return lhs.identity.uuid < rhs.identity.uuid; });
    for (const auto & inner_uuid : record.inner_uuids)
        if (std::ranges::none_of(group.objects, [&](const auto & object) { return object.identity.uuid == inner_uuid; }))
            group.warnings.push_back(fmt::format("its inner table {} is not there", toString(inner_uuid)));
    group.objects.push_back(*main_object);
    return group;
}

CatalogRemovalStep decideOnCatalogRemoval(const std::vector<CatalogObject> & objects)
{
    /// A failed creation without an entity needs no barrier: nothing can create one after the record has left INTENTION.
    if (std::ranges::any_of(objects, [](const auto & object)
        {
            const auto & record = object.record;
            return record.stage != CatalogObjectStage::DropInProgress || (record.cleanup == CatalogCleanup::None && record.instance);
        }))
        return CatalogRemovalStep::Fence;
    if (objects.back().record.cleanup == CatalogCleanup::Fenced
        || std::ranges::any_of(objects, [](const auto & object) { return hasDataToRemove(object.record); }))
        return CatalogRemovalStep::TakeOver;
    return CatalogRemovalStep::RemoveRecords;
}

CatalogPlan makeCatalogFencePlan(
    const std::vector<CatalogObject> & objects, const zkutil::EphemeralNodeGuard & drop_lock,
    const zkutil::EphemeralNodeGuard * snapshot_mutex, UInt64 now)
{
    CatalogPlan plan;
    plan.extra.push_back(drop_lock.makeCheckRequest());
    if (snapshot_mutex)
        plan.extra.push_back(snapshot_mutex->makeCheckRequest());

    for (const auto & object : objects)
    {
        auto after = object.record;
        /// A table of a dropped database was not dropped by itself, and keeps its name until its record is removed.
        if (!after.isDropped())
        {
            after.drop_reason = CatalogDropReason::DatabaseDropped;
            after.drop_time = now;
        }
        after.stage = CatalogObjectStage::DropInProgress;
        const bool is_fenced_now = after.cleanup == CatalogCleanup::None;
        if (is_fenced_now)
            after.cleanup = CatalogCleanup::Fenced;
        plan.targets.push_back(makeTarget(object, std::move(after)));

        const auto * table = is_fenced_now ? tryGetTableToRemove(object.record) : nullptr;
        if (!table)
            continue;
        if (!snapshot_mutex)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is fenced without the mutex of the snapshots", object.identity.uuid);
        const String & path = table->zookeeper_path;
        plan.extra.push_back(zkutil::makeCheckInstanceRequest(path, table->root_czxid.value()));
        plan.extra.push_back(zkutil::makeCheckRequest(path + "/" + String(CATALOG_OWNER_TABLE_NODE), -1));
        plan.extra.push_back(zkutil::makeCreateRequest(path + "/dropped", toString(plan.operation_id), zkutil::CreateMode::Persistent));
    }

    if (snapshot_mutex)
        plan.extra.push_back(zkutil::makeRemoveRequest(snapshot_mutex->getPath(), -1));
    return plan;
}

CatalogPlan makeCatalogTakeOverPlan(const CatalogObject & main_object, const zkutil::EphemeralNodeGuard & drop_lock)
{
    CatalogPlan plan;
    plan.targets.push_back(makeTarget(main_object, main_object.record));
    plan.extra.push_back(drop_lock.makeCheckRequest());
    return plan;
}

CatalogPlan makeCatalogDataRemovedPlan(const CatalogObject & object)
{
    auto after = object.record;
    after.cleanup = CatalogCleanup::Done;
    CatalogPlan plan;
    plan.targets.push_back(makeTarget(object, std::move(after)));
    return plan;
}

CatalogPlan makeCatalogRecordsRemovalPlan(const std::vector<CatalogObject> & objects, const EphemeralNodeGuardPtr & drop_lock)
{
    CatalogPlan plan;
    for (const auto & object : objects)
        plan.targets.push_back(makeTarget(object, std::nullopt));
    /// It is under the record of the main object.
    plan.targets.back().lock = drop_lock;
    return plan;
}

bool isCatalogRemovalCommitApplied(const CatalogStore & store, const zkutil::ZooKeeperPtr & zookeeper, const CatalogPlan & plan)
{
    const auto & main_target = plan.targets.back();
    const auto current = store.tryReadObject(zookeeper, main_target.uuid);
    const bool is_same_record = current && current->identity.czxid == main_target.before->identity.czxid;
    if (!main_target.after)
        return !is_same_record;
    /// If another server has continued already, the operation is its own. The answer is then wrong but harmless: in both cases this server
    /// begins from the start.
    if (!is_same_record || current->record.operation_id != plan.operation_id || current->record.cleanup != main_target.after->cleanup)
        return false;

    for (const auto & target : plan.targets)
    {
        const auto * table = target.before->record.cleanup == CatalogCleanup::None && target.after
            && target.after->cleanup == CatalogCleanup::Fenced ? tryGetTableToRemove(*target.after) : nullptr;
        if (!table)
            continue;
        String dropped_by;
        if (!zookeeper->tryGet(table->zookeeper_path + "/dropped", dropped_by) || dropped_by != toString(plan.operation_id))
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "The record of object {} says that its removal has begun, but `dropped` of table {} is not of the same operation",
                main_target.uuid, table->zookeeper_path);
    }
    return true;
}

Coordination::Requests makeCatalogRemovalCredentials(
    const CatalogPaths & paths, const CatalogObject & main_object, const zkutil::EphemeralNodeGuard & drop_lock)
{
    const auto & identity = main_object.identity;
    return {zkutil::makeCheckInstanceRequest(paths.object(identity.uuid), identity.czxid, identity.version), drop_lock.makeCheckRequest()};
}

std::optional<UUID> findCatalogSnapshotLock(const zkutil::ZooKeeperPtr & zookeeper, const std::vector<UUID> & uuids)
{
    for (size_t begin = 0; begin < uuids.size(); begin += zkutil::MULTI_BATCH_SIZE)
    {
        const size_t end = std::min(uuids.size(), begin + zkutil::MULTI_BATCH_SIZE);
        Strings nodes;
        for (size_t i = begin; i < end; ++i)
            nodes.push_back(String(SNAPSHOT_ROOT_PATH) + "/" + toString(uuids[i]));
        auto locks = zookeeper->tryGetChildren(nodes);
        for (size_t i = 0; i < nodes.size(); ++i)
        {
            if (locks[i].error != Coordination::Error::ZOK && locks[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(locks[i].error, nodes[i]);
            if (locks[i].error == Coordination::Error::ZOK && !locks[i].names.empty())
                return uuids[begin + i];
        }
    }
    return std::nullopt;
}

std::vector<CatalogUnknownObject> readUnknownCatalogObjects(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits, const CatalogTargetState & state)
{
    std::vector<UUID> uuids;
    Strings nodes;
    for (const auto & name : zookeeper->getChildren(paths.uuids()))
    {
        if (!isCanonicalUUIDString(name))
            continue;
        const UUID uuid = parseFromString<UUID>(name);
        if (state.objects.contains(uuid) || state.malformed.contains(uuid))
            continue;
        uuids.push_back(uuid);
        nodes.push_back(paths.object(uuid));
    }
    std::vector<CatalogUnknownObject> result;
    if (nodes.empty())
        return result;

    const auto records = readCatalogNodes(zookeeper, nodes, limits);
    for (size_t i = 0; i < records.size(); ++i)
    {
        if (records[i].error == Coordination::Error::ZNONODE)
            continue;
        try
        {
            CatalogUnknownObject unknown;
            unknown.object = parseCatalogObject(uuids[i], records[i].data, records[i].stat);
            unknown.create_time_ms = records[i].stat.ctime;
            /// After the record: a creator that has finished meanwhile has also changed the record.
            unknown.has_intention_lock = zookeeper->exists(paths.intentionLock(uuids[i]));
            result.push_back(std::move(unknown));
        }
        catch (const Coordination::Exception &)
        {
            throw;
        }
        catch (const Exception &)
        {
            /// The tool shows it.
            tryLogCurrentException("SharedCatalogRemoval", "Cannot read the record of object " + toString(uuids[i]), LogsLevel::warning);
        }
    }
    return result;
}

CatalogRemover::CatalogRemover(
    ContextPtr global_context_, SharedCatalogConnectionPtr connection_, CatalogStateFetcher & fetcher_, std::function<bool()> is_cancelled_)
    : global_context(std::move(global_context_))
    , connection(std::move(connection_))
    , paths(connection->session->getPaths())
    , fetcher(fetcher_)
    , is_cancelled(std::move(is_cancelled_))
    , log(getLogger("SharedCatalogRemover"))
{
}

void CatalogRemover::checkCancelled() const
{
    if (is_cancelled())
        throw Exception(ErrorCodes::ABORTED, "The removal of an object of the Shared Catalog was interrupted by the shutdown, it will be continued");
}

CatalogTargetStatePtr CatalogRemover::getCurrentState(const zkutil::ZooKeeperPtr & zookeeper) const
{
    zookeeper->sync(paths.uuids());
    const Int32 version = readCatalogVersions(zookeeper, paths).version;
    while (true)
    {
        checkCancelled();
        fetcher.checkAvailable();
        if (auto state = fetcher.getSnapshot().target; state && state->versions.version >= version)
            return state;
        fetcher.wake();
        sleepForMilliseconds(STATE_POLL_MS);
    }
}

CatalogPlan CatalogRemover::addOrigin(CatalogPlan plan) const
{
    plan.history_seq = fetcher.getSnapshot().target->versions.last_seq;
    plan.initiator = connection->settings.replica_name;
    plan.on_extra_failed = [uuid = plan.targets.back().uuid](size_t, Coordination::Error code) { throwLostRight(uuid, code); };
    return plan;
}

void CatalogRemover::commit(CatalogPlan plan, const DropLock & drop_lock) const
{
    const UUID uuid = plan.targets.back().uuid;
    if (commitUnderLock(addOrigin(std::move(plan)), drop_lock) != CatalogLockedCommitResult::Committed)
        throwLostRight(uuid, Coordination::Error::ZSESSIONEXPIRED);
}

CatalogLockedCommitResult CatalogRemover::commitUnderLock(const CatalogPlan & plan, const DropLock & drop_lock) const
{
    return connection->store->commitUnderLock(drop_lock->getZooKeeper(), plan, [&](const zkutil::ZooKeeperPtr & zookeeper)
    {
        return isCatalogRemovalCommitApplied(*connection->store, zookeeper, plan);
    });
}

CatalogRemover::Outcome CatalogRemover::remove(const UUID & uuid) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogRemover::remove");
    const auto zookeeper = connection->session->get();
    const String lock_path = paths.dropLock(uuid);
    auto code = Coordination::Error::ZOK;
    const auto lock_czxid = zkutil::EphemeralNodeGuard::tryCreateNode(zookeeper, lock_path, code);
    if (!lock_czxid)
        return Outcome::Nothing;
    const auto drop_lock = std::make_shared<zkutil::EphemeralNodeGuard>(zookeeper, lock_path, *lock_czxid);

    /// Under the lock: whoever had it before may have changed everything.
    const auto state = getCurrentState(zookeeper);
    if (!canRemoveCatalogObject(*state, uuid, getNow()))
        return Outcome::Nothing;
    const auto object = state->tryGet(uuid);
    const auto outcome = object->record.isDatabase() ? removeDatabase(*object, drop_lock, state) : removeGroup(uuid, drop_lock, state);
    /// Whoever looks for the next object must see what was done.
    if (outcome == Outcome::Removed || outcome == Outcome::Progress)
        (void)getCurrentState(zookeeper);
    return outcome;
}

void CatalogRemover::cancelIntention(const CatalogObject & object) const
{
    CatalogPlan plan;
    plan.targets.push_back(makeCatalogStuckIntentionCleanup(object, getNow()));
    connection->store->commit(addOrigin(std::move(plan)));
    LOG_INFO(log, "Nobody continues the creation of table `{}` ({}), it is cancelled", object.record.name, object.identity.uuid);
}

CatalogRemover::Outcome CatalogRemover::removeGroup(
    const UUID & uuid, const DropLock & drop_lock, const CatalogTargetStatePtr & state) const
{
    const auto & zookeeper = drop_lock->getZooKeeper();
    auto [objects, warnings] = getCatalogRemovalGroup(*state, uuid);
    const String name = objects.back().record.name;
    for (const auto & warning : warnings)
        LOG_WARNING(log, "The group of table `{}` ({}) is damaged, it is removed as it is: {}", name, uuid, warning);

    std::map<UUID, DiskPtr> disks;
    for (const auto & object : objects)
    {
        if (const auto problem = findProblem(zookeeper, object, disks))
        {
            LOG_ERROR(log, "Table `{}` ({}) cannot be removed, neither its data nor its record is touched: {}. If you know that there is "
                "nothing to remove any more, run `clickhouse shared-catalog-util drop {} --data-verified`",
                object.record.name, object.identity.uuid, *problem, object.identity.uuid);
            return Outcome::Stopped;
        }
    }

    switch (decideOnCatalogRemoval(objects))
    {
        case CatalogRemovalStep::Fence:
            if (std::ranges::any_of(objects, [](const auto & object)
                {
                    return object.record.stage == CatalogObjectStage::DropScheduled && object.record.drop_delay_seconds == 0;
                }))
                waitForActiveReplicas(zookeeper, state->versions.version);
            FailPointInjection::pauseFailPoint(FailPoints::shared_catalog_pause_before_removal_fence);
            if (!fence(objects, drop_lock))
                return Outcome::SnapshotLocked;
            FailPointInjection::pauseFailPoint(FailPoints::shared_catalog_pause_after_removal_fence);
            break;
        case CatalogRemovalStep::TakeOver:
            commit(makeCatalogTakeOverPlan(objects.back(), *drop_lock), drop_lock);
            ++objects.back().identity.version;
            LOG_INFO(log, "Continuing the removal of table `{}` ({})", name, uuid);
            break;
        case CatalogRemovalStep::RemoveRecords:
            break;
    }

    /// The main object is the last one: the removal of its data changes the version that all the others check.
    for (auto & object : objects)
    {
        if (tryGetTableToRemove(object.record))
            removeTableData(object, objects.back(), drop_lock, disks.at(object.identity.uuid));
        else if (hasDataToRemove(object.record))
            removeRefreshCoordination(object, objects.back(), drop_lock);
    }

    FailPointInjection::pauseFailPoint(FailPoints::shared_catalog_pause_before_records_removal);
    checkCancelled();
    commit(makeCatalogRecordsRemovalPlan(objects, drop_lock), drop_lock);
    LOG_INFO(log, "Removed table `{}` ({}) with {} inner tables", name, uuid, objects.size() - 1);
    return Outcome::Removed;
}

std::optional<String> CatalogRemover::findProblem(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogObject & object, std::map<UUID, DiskPtr> & disks) const
{
    const auto & record = object.record;
    if (!isTableEngineAllowedInSharedDatabase(record.engine) && !isTableFunctionAllowedInSharedDatabase(record.engine))
        return fmt::format("it is not known what a table with engine {} leaves behind", record.engine);
    if (!hasDataToRemove(record))
        return std::nullopt;
    if (auto problem = findCatalogInstanceProblem(zookeeper, connection->catalog_uuid, object))
        return problem;

    const auto * table = tryGetTableToRemove(record);
    if (!table)
        return std::nullopt;   /// A coordination root is only in Keeper.
    auto disk = tryGetDisk(record);
    if (!disk)
        return fmt::format("this server has no disk with its directory {} (metadata at {} in Keeper, objects in {})",
            table->path_on_disk, table->disk.metadata_zookeeper_path, table->disk.objects_namespace);
    disks.emplace(object.identity.uuid, std::move(disk));
    return std::nullopt;
}

DiskPtr CatalogRemover::tryGetDisk(const CatalogRecord & record) const
{
    const auto & expected = std::get<SharedMergeTreeInstance>(*record.instance).disk;
    auto find = [&]() -> DiskPtr
    {
        for (const auto & [_, disk] : global_context->getDisksMap())
        {
            SnapshotMountSourceInfo identity;
            if (isDiskObjectStorage(disk) && !readSnapshotMountDisk(disk, identity)
                && findSnapshotMountDiskDifference(identity, expected).empty())
                return disk;
        }
        return nullptr;
    };
    if (auto disk = find())
        return disk;

    /// A disk that is described in the definition of the table appears when somebody loads the table. This server may never have done it.
    try
    {
        const auto ast = parseCatalogDefinition(record, "_");
        const auto & create = ast->as<const ASTCreateQuery &>();
        if (create.storage && create.storage->settings)
        {
            auto changes = create.storage->settings->changes;
            MergeTreeSettings::resolveDiskSetting(changes, global_context, /*is_loading_from_existing_metadata=*/ true);
        }
    }
    catch (...)
    {
        LOG_WARNING(log, "Cannot create the disk of table `{}`: {}", record.name,
            hideSecretsInText(getCurrentExceptionMessage(/*with_stacktrace=*/ false)));
    }
    return find();
}

void CatalogRemover::waitForActiveReplicas(const zkutil::ZooKeeperPtr & zookeeper, Int32 version) const
{
    const Stopwatch watch;
    while (watch.elapsedMilliseconds() < MAX_WAIT_FOR_REPLICAS_MS)
    {
        checkCancelled();
        if (std::ranges::none_of(readCatalogReplicaStatuses(zookeeper, paths, /*uuids=*/ {}), [&](const auto & name_and_status)
            {
                const auto & status = name_and_status.second;
                return status.is_active && status.version < version;
            }))
            return;
        sleepForMilliseconds(REPLICAS_POLL_MS);
    }
    LOG_INFO(log, "Some servers have not applied version {} of the Shared Catalog in time, not waiting for them any more", version);
}

bool CatalogRemover::fence(std::vector<CatalogObject> & objects, const DropLock & drop_lock) const
{
    const auto & zookeeper = drop_lock->getZooKeeper();
    std::vector<UUID> tables;
    for (const auto & object : objects)
        if (tryGetTableToRemove(object.record))
            tables.push_back(object.identity.uuid);

    /// While it is held no snapshot can be completed: either its locks are seen here, or it will see `dropped`.
    std::unique_ptr<SnapshotCommitMutexGuard> snapshot_mutex;
    if (!tables.empty())
    {
        snapshot_mutex = SnapshotCommitMutexGuard::acquire(zookeeper, SnapshotCommitMutexGuard::MAX_WAIT_MS_OF_DROP, is_cancelled);
        if (const auto locked = findCatalogSnapshotLock(zookeeper, tables))
        {
            LOG_INFO(log, "The removal of table {} is postponed: its parts are locked by a snapshot", *locked);
            return false;
        }
    }

    const auto plan = addOrigin(makeCatalogFencePlan(objects, *drop_lock, snapshot_mutex.get(), getNow()));
    /// If Keeper refuses the commit, the guard releases the mutex. It does that only if the node is still the one that it has created. If it is
    /// not known what has happened (an exception as well), the session is closed: nothing is done and nothing is assumed about the mutex.
    const auto result = commitUnderLock(plan, drop_lock);
    if (snapshot_mutex)
    {
        if (result == CatalogLockedCommitResult::Lost)
            removeLostSnapshotMutex(*snapshot_mutex);
        snapshot_mutex->detach();   /// Removed by the commit, or by the new session.
    }
    if (result != CatalogLockedCommitResult::Committed)
        throwLostRight(objects.back().identity.uuid, Coordination::Error::ZSESSIONEXPIRED);

    for (size_t i = 0; i < objects.size(); ++i)
    {
        objects[i].record = *plan.targets[i].after;
        ++objects[i].identity.version;
    }
    return true;
}

void CatalogRemover::removeLostSnapshotMutex(const zkutil::EphemeralNodeGuard & snapshot_mutex) const
{
    try
    {
        /// The new session has fenced the lost one off, so nothing that relies on the mutex can happen any more.
        const Coordination::Requests ops{snapshot_mutex.makeCheckRequest(), zkutil::makeRemoveRequest(snapshot_mutex.getPath(), -1)};
        Coordination::Responses responses;
        connection->session->get()->tryMulti(ops, responses);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remove the snapshot mutex of a lost session, it goes away when the session expires");
    }
}

void CatalogRemover::removeTableData(
    CatalogObject & object, const CatalogObject & main_object, const DropLock & drop_lock, const DiskPtr & disk) const
{
    const auto & zookeeper = drop_lock->getZooKeeper();
    const auto & table = std::get<SharedMergeTreeInstance>(*object.record.instance);
    const String dropped_path = table.zookeeper_path + "/dropped";
    Coordination::Stat dropped_stat;
    if (!zookeeper->exists(dropped_path, &dropped_stat))
        throwLostRight(object.identity.uuid, Coordination::Error::ZNONODE);

    SharedMergeTreeRemovalCredentials credentials;
    credentials.checks = makeCatalogRemovalCredentials(paths, main_object, *drop_lock);
    credentials.checks.push_back(zkutil::makeCheckInstanceRequest(table.zookeeper_path, table.root_czxid.value()));
    credentials.checks.push_back(zkutil::makeCheckInstanceRequest(dropped_path, dropped_stat.czxid));
    credentials.final_requests = connection->store->buildCommit(addOrigin(makeCatalogDataRemovedPlan(object))).requests;

    const SharedMergeTreeRemoval removal{
        .zookeeper = zookeeper,
        .zookeeper_path = table.zookeeper_path,
        .disk = disk,
        .expected_path_on_disk = table.path_on_disk,
        .credentials = std::move(credentials),
        .is_cancelled = is_cancelled,
        .log = log};
    if (!removeSharedTable(removal))
        throwLostRight(object.identity.uuid, Coordination::Error::ZBADVERSION);

    /// The last multi has changed the record.
    object.record.cleanup = CatalogCleanup::Done;
    ++object.identity.version;
    LOG_INFO(log, "Removed the data of table `{}` ({}) at {}", object.record.name, object.identity.uuid, table.zookeeper_path);
}

void CatalogRemover::removeRefreshCoordination(CatalogObject & object, const CatalogObject & main_object, const DropLock & drop_lock) const
{
    const auto & root = std::get<RefreshCoordinationInstance>(*object.record.instance);
    RefreshCoordinationRemoval removal{
        .zookeeper = drop_lock->getZooKeeper(),
        .coordination_path = root.zookeeper_path,
        .checks = makeCatalogRemovalCredentials(paths, main_object, *drop_lock),
        .final_requests = connection->store->buildCommit(addOrigin(makeCatalogDataRemovedPlan(object))).requests,
        .is_cancelled = is_cancelled,
        .log = log};
    removal.checks.push_back(zkutil::makeCheckInstanceRequest(root.zookeeper_path, root.root_czxid.value()));
    if (!DB::removeRefreshCoordination(removal))
        throwLostRight(object.identity.uuid, Coordination::Error::ZBADVERSION);

    object.record.cleanup = CatalogCleanup::Done;
    ++object.identity.version;
    LOG_INFO(log, "Removed the coordination root {} of view `{}` ({})", root.zookeeper_path, object.record.name, object.identity.uuid);
}

CatalogRemover::Outcome CatalogRemover::removeDatabase(
    const CatalogObject & database, const DropLock & drop_lock, const CatalogTargetStatePtr & state) const
{
    const auto & identity = database.identity;
    const auto & record = database.record;
    if (record.stage == CatalogObjectStage::DropScheduled)
    {
        if (record.drop_delay_seconds == 0)
            waitForActiveReplicas(drop_lock->getZooKeeper(), state->versions.version);
        /// From now on nothing can be added to it: the beginning and the end of every creation check the version of the database.
        auto after = record;
        after.stage = CatalogObjectStage::DropInProgress;
        CatalogPlan plan;
        plan.targets.push_back(makeTarget(database, std::move(after)));
        plan.extra.push_back(drop_lock->makeCheckRequest());
        commit(std::move(plan), drop_lock);
        LOG_INFO(log, "Removing database `{}` ({}) with all its tables", record.name, identity.uuid);
        return Outcome::Progress;
    }

    /// The state has no tables of the database, but there may be creations that have begun before.
    const auto & zookeeper = drop_lock->getZooKeeper();
    auto outcome = Outcome::Removed;
    for (const auto & unknown : readUnknownCatalogObjects(zookeeper, paths, connection->settings.read_limits, *state))
    {
        if (unknown.object.record.parent_uuid != identity.uuid)
            continue;
        if (outcome == Outcome::Removed)
            outcome = Outcome::Nothing;
        /// There is no reason to wait for its creator, the creation cannot succeed any more.
        if (unknown.object.record.stage == CatalogObjectStage::Intention && !unknown.has_intention_lock)
        {
            try
            {
                cancelIntention(unknown.object);
                outcome = Outcome::Progress;
            }
            catch (...)
            {
                /// Another server was faster, or the creator has found out itself. The others are cancelled all the same.
                tryLogCurrentException(log, "Cannot cancel the creation of object " + toString(unknown.object.identity.uuid), LogsLevel::information);
            }
        }
    }
    if (outcome != Outcome::Removed)
        return outcome;

    if (!removeLeftNames(database, drop_lock))
        return Outcome::Stopped;
    commit(makeCatalogRecordsRemovalPlan({database}, drop_lock), drop_lock);
    LOG_INFO(log, "Removed database `{}` ({})", record.name, identity.uuid);
    return Outcome::Removed;
}

bool CatalogRemover::removeLeftNames(const CatalogObject & database, const DropLock & drop_lock) const
{
    const auto & zookeeper = drop_lock->getZooKeeper();
    const String directory = paths.tableNames(database.identity.uuid);
    for (const auto & name : zookeeper->getChildren(directory))
    {
        const String path = directory + "/" + name;
        String uuid_text;
        Coordination::Stat stat;
        if (!zookeeper->tryGet(path, uuid_text, &stat))
            continue;

        auto ops = makeCatalogRemovalCredentials(paths, database, *drop_lock);
        if (isCanonicalUUIDString(uuid_text))
        {
            const String object_path = paths.object(parseFromString<UUID>(uuid_text));
            if (zookeeper->exists(object_path))
            {
                LOG_ERROR(log, "Database `{}` ({}) cannot be removed: name {} in it is of object {}, whose record does not say so. "
                    "Run `clickhouse shared-catalog-util check`", database.record.name, database.identity.uuid, path, uuid_text);
                return false;
            }
            ops.push_back(zkutil::makeCheckRequest(object_path, -1, /*not_exists=*/ true));
        }
        ops.push_back(zkutil::makeCheckInstanceRequest(path, stat.czxid, stat.version));
        ops.push_back(zkutil::makeRemoveRequest(path, stat.version));
        Coordination::Responses responses;
        const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
        if (code != Coordination::Error::ZOK)
            throwLostRight(database.identity.uuid, code);
        LOG_WARNING(log, "Removed name {} of database `{}`: object '{}' does not exist", path, database.record.name, uuid_text);
    }
    return true;
}

}
