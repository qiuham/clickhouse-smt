#include <Interpreters/SharedCatalog/SharedCatalogApplier.h>

#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseShared.h>
#include <Databases/TablesDependencyGraph.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLGuard.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Parsers/ASTCreateQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageMaterializedView.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/sleep.h>

#include <algorithm>
#include <chrono>

#include <Poco/Timespan.h>

#include <fmt/ranges.h>


namespace CurrentMetrics
{
    extern const Metric SharedCatalogStateApplicationThreads;
    extern const Metric SharedCatalogStateApplicationThreadsActive;
    extern const Metric SharedCatalogStateApplicationThreadsScheduled;
    extern const Metric SharedCatalogNumberOfObjectsInState;
}

namespace ProfileEvents
{
    extern const Event SharedDatabaseCatalogFailedToApplyState;
    extern const Event SharedDatabaseCatalogStateApplicationMicroseconds;
}

namespace DB
{

namespace FailPoints
{
    extern const char shared_catalog_fail_to_build_table[];
    extern const char shared_catalog_pause_before_publish[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int ASYNC_LOAD_FAILED;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr UInt64 IDLE_PERIOD_MS = 10 * 1000;
/// After something that has nothing to do with a particular object has failed.
constexpr UInt64 ERROR_RETRY_MS = 1000;
constexpr UInt64 BLOCKED_WARNING_PERIOD_MS = 60 * 1000;
constexpr UInt64 ALTER_LOCK_TIMEOUT_MS = 1000;
constexpr size_t MAX_STARTUP_ATTEMPTS = 10;
constexpr auto WAIT_CHECK_PERIOD = std::chrono::milliseconds(100);

/// For the other servers, in `pending` (G23 design 4.5).
constexpr auto PENDING_LOCAL_RELEASE = "local_release: the previous table with this UUID is still in use";
constexpr auto PENDING_SETTINGS = "settings: the new definition is not applied yet, another ALTER of the table is running";
constexpr auto PENDING_LOCAL_CREATION = "local_creation: a creation with this UUID that has failed here is not cleaned up yet";

UInt64 getNowMs()
{
    return clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
}

/// An error goes to Keeper and to the users.
String getErrorText()
{
    return hideSecretsInText(getCurrentExceptionMessage(/*with_stacktrace=*/ false));
}

SharedCatalogDiff::Dependencies getDependencies(
    const ContextPtr & global_context, const CatalogRecord & record, const QualifiedTableName & table)
{
    const auto ast = parseCatalogDefinition(record, table.database);
    auto referential = getDependenciesFromCreateQuery(
        global_context, table, ast, /*current_database=*/ table.database, /*can_throw=*/ false, /*validate_current_database=*/ false);
    SharedCatalogDiff::Dependencies result;
    result.table = table;
    result.referential = std::move(referential.dependencies);
    result.loading = getLoadingDependenciesFromCreateQuery(global_context, table, ast);
    if (referential.mv_from_dependency)
        result.view.insert(referential.mv_from_dependency->getQualifiedName());
    return result;
}

}

struct SharedCatalogApplier::DDLLocks
{
    std::vector<DDLGuardPtr> tables;
    std::vector<std::unique_lock<SharedMutex>> databases;

    void release()
    {
        databases.clear();
        tables.clear();
    }
};

CatalogWantedObjects collectCatalogWantedObjects(
    const CatalogTargetState & state, const std::function<bool(const String & database_name)> & has_local_database)
{
    const auto problems = findCatalogStateProblems(state);
    CatalogWantedObjects wanted;
    for (const auto & [uuid, reason] : problems)
    {
        /// What is not visible is not missed by anybody.
        const auto object = state.tryGet(uuid);
        if (!object || object->record.stage == CatalogObjectStage::Created)
            wanted.failed.emplace(uuid, reason);
    }

    for (const auto & [uuid, object] : state.objects)
    {
        const auto & record = object->record;
        if (!record.isDatabase() || problems.contains(uuid) || !isCatalogObjectVisible(record, nullptr))
            continue;
        if (has_local_database(record.name))
            wanted.failed.emplace(uuid, "this server has a database of its own with the name " + backQuote(record.name));
        else
            wanted.databases.emplace(uuid, object);
    }

    for (const auto & [uuid, object] : state.objects)
    {
        const auto & record = object->record;
        if (record.isDatabase() || problems.contains(uuid))
            continue;
        const auto database = state.tryGetParent(record);
        if (!isCatalogObjectVisible(record, database ? &database->record : nullptr))
            continue;
        if (wanted.databases.contains(record.parent_uuid))
            wanted.tables.emplace(uuid, object);
        else
            wanted.failed.emplace(uuid, "its database is not available on this server");
    }
    return wanted;
}

UInt64 getPublicationRetryDelay(size_t attempt)
{
    constexpr UInt64 min_delay_ms = 10;
    constexpr UInt64 max_delay_ms = 1000;
    constexpr size_t max_shift = 10;
    return std::min(max_delay_ms, min_delay_ms << std::min(attempt, max_shift));
}

SharedCatalogApplier::SharedCatalogApplier(
    ContextPtr global_context_, SharedCatalogConnectionPtr connection_, CatalogStateFetcher & fetcher_, CatalogCreations & creations_)
    : global_context(std::move(global_context_))
    , connection(std::move(connection_))
    , fetcher(fetcher_)
    , creations(creations_)
    , log(getLogger("SharedCatalogApplier"))
    , slots(connection->settings.replica_group)
    , build_pool(CurrentMetrics::SharedCatalogStateApplicationThreads, CurrentMetrics::SharedCatalogStateApplicationThreadsActive,
        CurrentMetrics::SharedCatalogStateApplicationThreadsScheduled, connection->settings.state_application_threads)
    , local_queue(connection->settings.drop_local_threads, [this](const UUID & uuid, UInt64 object_generation)
    {
        {
            std::lock_guard lock(messages_mutex);
            released_messages.emplace_back(uuid, object_generation);
        }
        wake();
    })
{
}

SharedCatalogApplier::~SharedCatalogApplier()
{
    shutdown();
}

void SharedCatalogApplier::startup()
{
    is_starting = false;
    if (!thread)
        thread = std::make_unique<ThreadFromGlobalPool>([this] { run(); });
}

void SharedCatalogApplier::shutdown()
{
    need_stop = true;
    {
        std::lock_guard lock(progress_mutex);
        is_shutdown = true;
    }
    progress_changed.notify_all();
    wake();
    if (thread && thread->joinable())
        thread->join();
    thread.reset();

    /// The tables in the published snapshot are shut down with their databases. The others are closed here: the snapshot does not have them
    /// any more, or did not get them in time.
    const auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
    std::vector<UUID> not_published;
    for (const auto & [uuid, slot] : slots.getAll())
    {
        const auto * published = snapshot ? snapshot->tryGet(uuid) : nullptr;
        const bool is_published
            = published && published->storage == slot.storage && (!slot.database || published->database == slot.database);
        if ((slot.storage || slot.database) && !is_published)
            not_published.push_back(uuid);
    }
    for (const auto & uuid : not_published)
        if (auto released = slots.unwant(uuid))
            released_objects.push_back(std::move(*released));
    for (auto & object : released_objects)
        local_queue.push(std::move(object));
    released_objects.clear();
    local_queue.shutdown();
}

void SharedCatalogApplier::applyAtStartup(const std::function<bool()> & is_cancelled)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogApplier::applyAtStartup");
    local_queue.startup();
    for (size_t attempt = 1;; ++attempt)
    {
        applyOnce();
        const auto current = getProgress();
        if (current.generation && current.failed.empty())
            return;
        if (is_cancelled())
            throw Exception(ErrorCodes::ABORTED, "Loading of the tables of the Shared Catalog was cancelled");
        if (attempt >= MAX_STARTUP_ATTEMPTS)
        {
            const auto target = fetcher.getSnapshot().target;
            Strings descriptions;
            for (const auto & [uuid, error] : current.failed)
            {
                const auto object = target->tryGet(uuid);
                const auto database = object ? target->tryGetParent(object->record) : nullptr;
                descriptions.push_back(fmt::format("{} {}{} (engine {}): {}",
                    toString(uuid), database ? backQuote(database->record.name) + "." : "", object ? backQuote(object->record.name) : "?",
                    object ? object->record.engine : "?", error));
            }
            throw Exception(ErrorCodes::ASYNC_LOAD_FAILED,
                "Cannot load {} objects of the Shared Catalog after {} attempts. An object that nobody needs can be removed with "
                "`clickhouse shared-catalog-util drop <uuid>`. The objects:\n{}",
                descriptions.size(), MAX_STARTUP_ATTEMPTS, fmt::join(descriptions, "\n"));
        }
        LOG_WARNING(log, "{} objects of the Shared Catalog are not loaded yet (attempt {} of {})",
            current.failed.size(), attempt, MAX_STARTUP_ATTEMPTS);
        sleepForMilliseconds(ERROR_RETRY_MS);
        slots.retryFailedNow();
    }
}

void SharedCatalogApplier::run()
{
    setThreadName(ThreadName::CREATE_TABLES);
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogApplier::run");
    UInt64 delay_ms = 0;
    while (!need_stop)
    {
        wake_event.tryWait(delay_ms);
        if (need_stop)
            break;
        try
        {
            delay_ms = applyOnce();
        }
        catch (...)
        {
            ProfileEvents::increment(ProfileEvents::SharedDatabaseCatalogFailedToApplyState);
            tryLogCurrentException(log, "Cannot apply the state of the Shared Catalog");
            delay_ms = ERROR_RETRY_MS;
        }
    }
}

UInt64 SharedCatalogApplier::applyOnce()
{
    const auto target = fetcher.getSnapshot().target;
    if (!target)
        return IDLE_PERIOD_MS;
    ProfileEventTimeIncrement<Microseconds> time_watch(ProfileEvents::SharedDatabaseCatalogStateApplicationMicroseconds);

    processReleased();
    const auto wanted = collectCatalogWantedObjects(*target, [](const String & database_name)
    {
        const auto & catalog = DatabaseCatalog::instance();
        const auto database = catalog.tryGetDatabase(database_name);
        return database && !catalog.isPublishedDatabase(database);
    });
    updateSlots(target, wanted);
    buildObjects(*target);

    if (is_changed || target != applied_target)
    {
#if CLICKHOUSE_CLOUD
        FailPointInjection::pauseFailPoint(FailPoints::shared_catalog_pause_before_publish);
#endif
        if (!publish(target))
            return getPublicationRetryDelay(blocked_publications++);
        alignObjects(*target);
        setProgress(wanted);
    }
    else if (alignObjects(*target))
        setProgress(wanted);
    if (!is_progress_written && !is_starting)
    {
        try
        {
            /// NotActive: the session is lost, everything is written again when it is restored (recoverCatalogSession).
            writeProgress();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot write the version of this server into the Shared Catalog");
        }
    }

    UInt64 delay_ms = is_progress_written && unreserved_objects.empty() && blocked_by_creations.empty() ? IDLE_PERIOD_MS : ERROR_RETRY_MS;
    if (const auto retry_at_ms = slots.getNextRetryTime())
    {
        const UInt64 now_ms = getNowMs();
        delay_ms = std::min(delay_ms, *retry_at_ms > now_ms ? *retry_at_ms - now_ms : 0);
    }
    return delay_ms;
}

void SharedCatalogApplier::processReleased()
{
    std::vector<std::pair<UUID, UInt64>> messages;
    {
        std::lock_guard lock(messages_mutex);
        messages.swap(released_messages);
    }
    for (const auto & [uuid, object_generation] : messages)
        is_changed |= slots.onReleased(uuid, object_generation);
}

void SharedCatalogApplier::updateSlots(const CatalogTargetStatePtr & target, const CatalogWantedObjects & wanted)
{
    auto is_wanted = [&](const UUID & uuid) { return wanted.databases.contains(uuid) || wanted.tables.contains(uuid); };
    auto add_released = [&](std::optional<CatalogReleasedObject> released)
    {
        if (!released)
            return;
        released_objects.push_back(std::move(*released));
        is_changed = true;
    };

    for (const auto & object : creations.takeObsolete(target->versions.version, is_wanted))
        local_queue.push(object->release());

    std::vector<UUID> unwanted;
    for (const auto & [uuid, slot] : slots.getAll())
        if (slot.want && !is_wanted(uuid))
            unwanted.push_back(uuid);
    for (const auto & uuid : unwanted)
    {
        add_released(slots.unwant(uuid));
        is_changed = true;
    }

    const UInt64 now_ms = getNowMs();
    std::map<UUID, String> new_unreserved_objects;
    std::set<UUID> new_blocked_by_creations;
    auto want = [&](const UUID & uuid, const CatalogObjectPtr & object)
    {
        if (!slots.tryGet(uuid))
        {
            if (const auto creation = creations.take(object->identity))
            {
                if (!*creation)
                {
                    new_blocked_by_creations.insert(uuid);
                    return;
                }
                /// It was committed, also if its query does not know that or is gone.
                auto definition = (*creation)->getCreateQuery();
                auto created = (*creation)->release();
                slots.adopt(uuid, object, std::move(created.reservation), std::move(created.storage), std::move(definition));
                is_changed = true;
                return;
            }
        }
        try
        {
            add_released(slots.want(uuid, object, now_ms, [&] { return std::make_shared<TemporaryLockForUUIDDirectory>(uuid); }));
        }
        catch (...)
        {
            /// The UUID is used by a table that is not in the catalog.
            new_unreserved_objects.emplace(uuid, getErrorText());
        }
    };
    for (const auto * objects : {&wanted.databases, &wanted.tables})
        for (const auto & [uuid, object] : *objects)
            want(uuid, object);

    if (new_unreserved_objects != unreserved_objects || new_blocked_by_creations != blocked_by_creations)
        is_changed = true;
    unreserved_objects = std::move(new_unreserved_objects);
    blocked_by_creations = std::move(new_blocked_by_creations);
}

ContextMutablePtr SharedCatalogApplier::makeReplayContext(const CatalogObjectPtr & object) const
{
    auto ddl = std::make_shared<SharedCatalogDDL>();
    ddl->connection = connection;
    ddl->is_initial = false;
    ddl->replayed = object;

    auto context = Context::createCopy(global_context);
    context->makeQueryContext();
    context->setCurrentQueryId("");
    context->setDDLOrOnClusterInternal(true);
    context->setRecoveryFromStoredMetadata(true);
    context->getClientInfo().is_shared_catalog_internal = true;
    context->setSharedCatalogDDL(std::move(ddl));
    return context;
}

DatabasePtr SharedCatalogApplier::buildDatabase(const CatalogObject & object) const
{
    const auto ast = parseCatalogDefinition(object.record, object.record.name);
    /// As at the start of a server: MySQL and the others were checked by the query that has created them, and now it does not matter whether
    /// they answer.
    return DatabaseFactory::instance().get(
        ast->as<const ASTCreateQuery &>(), /*metadata_path=*/ "", makeReplayContext(std::make_shared<const CatalogObject>(object)),
        LoadingStrictnessLevel::ATTACH, /*internal=*/ true, /*is_metadata_replay=*/ true);
}

StoragePtr SharedCatalogApplier::buildTable(const CatalogObjectPtr & object, const String & database_name) const
{
    const auto ast = parseCatalogDefinition(object->record, database_name);
    const auto & create = ast->as<const ASTCreateQuery &>();
    checkTableIsAllowedInSharedDatabase(create);
    if (create.uuid != object->identity.uuid)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The definition of table {} has another UUID", object->identity.uuid);

    fiu_do_on(FailPoints::shared_catalog_fail_to_build_table,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault while table {} of the Shared Catalog is created", object->identity.uuid);
    });

    auto storage = createTableFromAST(
        create, database_name, DatabaseShared::getDataPathOfTable(create), makeReplayContext(object),
        LoadingStrictnessLevel::SECONDARY_CREATE).second;
    connection->live_tables->add(storage);
    try
    {
        /// For a SharedMergeTree table returns after the first attempt to activate the replica. If it fails, the table is readonly, not broken.
        storage->startup();
    }
    catch (...)
    {
        connection->live_tables->remove(storage);
        storage->flushAndShutdown();
        throw;
    }
    return storage;
}

void SharedCatalogApplier::setBuildResult(const UUID & uuid, DatabasePtr database, StoragePtr storage, const String & error)
{
    if (error.empty())
    {
        slots.setBuilt(uuid, std::move(database), std::move(storage));
        is_changed = true;
        return;
    }
    const auto & record = slots.tryGet(uuid)->want->record;
    LOG_ERROR(log, "Cannot create {} `{}` ({}) of the Shared Catalog on this server: {}", toText(record.kind), record.name, uuid, error);
    ProfileEvents::increment(ProfileEvents::SharedDatabaseCatalogFailedToApplyState);
    /// If it is broken for the same reason as before, there is nothing new to publish.
    is_changed |= slots.tryGet(uuid)->error != error;
    slots.setFailed(uuid, error, getNowMs());
}

void SharedCatalogApplier::buildObjects(const CatalogTargetState & target)
{
    std::vector<UUID> databases;
    std::vector<UUID> tables;
    for (const auto & [uuid, slot] : slots.getAll())
        if (slot.state == CatalogLocalSlot::State::Building && slot.want)
            (slot.want->record.isDatabase() ? databases : tables).push_back(uuid);

    for (const auto & uuid : databases)
    {
        DatabasePtr database;
        String error;
        try
        {
            const auto & object = slots.tryGet(uuid)->want;
            database = buildDatabase(*object);
            /// Nothing is loaded, but the PostgreSQL one begins its work here.
            database->loadStoredObjects(makeReplayContext(object), LoadingStrictnessLevel::ATTACH);
        }
        catch (...)
        {
            error = getErrorText();
        }
        setBuildResult(uuid, std::move(database), nullptr, error);
    }
    if (!tables.empty())
        buildTables(target, tables);
}

void SharedCatalogApplier::buildTables(const CatalogTargetState & target, const std::vector<UUID> & uuids)
{
    /// A table is made after the tables that it needs to be loaded, as in TablesLoader.
    std::unordered_map<QualifiedTableName, UUID> uuids_by_name;
    std::unordered_map<UUID, String> database_names;
    for (const auto & uuid : uuids)
    {
        const auto & record = slots.tryGet(uuid)->want->record;
        const auto & database_name = target.tryGetParent(record)->record.name;
        database_names.emplace(uuid, database_name);
        uuids_by_name.emplace(QualifiedTableName{database_name, record.name}, uuid);
    }

    std::vector<std::vector<UUID>> levels;
    if (uuids.size() > 1)
    {
        TablesDependencyGraph graph("SharedCatalogApplier");
        for (const auto & [name, uuid] : uuids_by_name)
        {
            TableNamesSet dependencies;
            try
            {
                dependencies = getLoadingDependenciesFromCreateQuery(
                    global_context, name, parseCatalogDefinition(slots.tryGet(uuid)->want->record, name.database));
            }
            catch (...)
            {
                /// The creation fails with the same error.
                tryLogCurrentException(log, "Cannot find what table " + name.getFullName() + " depends on", LogsLevel::debug);
            }
            std::erase_if(dependencies, [&](const auto & dependency) { return !uuids_by_name.contains(dependency); });
            graph.addDependencies(name, dependencies);
        }
        for (const auto & level : graph.getTablesSplitByDependencyLevel())
        {
            levels.emplace_back();
            for (const auto & table_id : level)
                levels.back().push_back(uuids_by_name.at(table_id.getQualifiedName()));
        }
    }
    else
        levels.push_back(uuids);

    for (const auto & level : levels)
    {
        struct Result
        {
            StoragePtr storage;
            String error;
        };
        std::vector<Result> results(level.size());
        ThreadPoolCallbackRunnerLocal<void> runner(build_pool, ThreadName::CREATE_TABLES);
        for (size_t i = 0; i < level.size(); ++i)
        {
            /// All of these live longer than the runner.
            runner.enqueueAndKeepTrack([this, &results, &level, &database_names, i, object = slots.tryGet(level[i])->want]
            {
                auto component_guard = Coordination::setCurrentComponent("SharedCatalogApplier::buildTables");
                try
                {
                    results[i].storage = buildTable(object, database_names.at(level[i]));
                }
                catch (...)
                {
                    results[i].error = getErrorText();
                }
            });
        }
        runner.waitForAllToFinishAndRethrowFirstError();
        for (size_t i = 0; i < level.size(); ++i)
            setBuildResult(level[i], nullptr, std::move(results[i].storage), results[i].error);
    }
}

/// The order is the one of the G23 design (4.4): the guards of the tables by (database, table), then the databases by name, both sorted by
/// SharedCatalogDiff; a database never has both. No deadlock is possible in any case: nothing here waits, and if one lock is taken by
/// somebody, all the others are released before the next attempt, so nobody ever waits for a thread that waits.
std::optional<String> SharedCatalogApplier::tryLock(const SharedCatalogDiff & diff, DDLLocks & locks)
{
    auto & catalog = DatabaseCatalog::instance();
    std::optional<String> blocked_by;
    for (const auto & [database_name, table_name] : diff.locked_tables)
    {
        if (auto guard = catalog.tryGetDDLGuard(database_name, table_name))
            locks.tables.push_back(std::move(guard));
        else
        {
            blocked_by = backQuote(database_name) + "." + backQuote(table_name);
            break;
        }
    }
    if (!blocked_by)
    {
        for (const auto & database_name : diff.locked_databases)
        {
            auto lock = catalog.tryGetExclusiveDDLGuardForDatabase(database_name);
            if (!lock.owns_lock())
            {
                blocked_by = backQuote(database_name);
                break;
            }
            locks.databases.push_back(std::move(lock));
        }
    }
    if (blocked_by)
        locks.release();
    return blocked_by;
}

bool SharedCatalogApplier::publish(const CatalogTargetStatePtr & target)
{
    auto & catalog = DatabaseCatalog::instance();
    /// Held until the end of the function: the old snapshot and the old state must not be destroyed under a lock.
    const auto old_snapshot = catalog.getSharedCatalogSnapshot();
    auto new_or_old_target = target;
    auto new_snapshot = makeSharedCatalogSnapshot(slots, target->versions, generation + 1);
    const size_t objects = new_snapshot->objects.size();
    const auto diff = makeSharedCatalogDiff(old_snapshot, *new_snapshot, [&](const CatalogRecord & record, const QualifiedTableName & table)
    {
        return getDependencies(global_context, record, table);
    });

    std::vector<StoragePtr> new_storages;
    /// The ones that have got another name between their creation and this publication, with the old names. The diff does not have them.
    std::vector<std::pair<StoragePtr, StorageID>> renamed_new_storages;
    {
        DDLLocks locks;
        auto blocked_by = tryLock(diff, locks);
        if (!blocked_by)
        {
            std::lock_guard publish_lock(publish_mutex);
            /// Nobody else publishes, so the snapshot is still the one that the new one was made from.
            chassert(catalog.getSharedCatalogSnapshot() == old_snapshot);
            blocked_by = catalog.publishSharedCatalog(diff, std::move(new_snapshot));
            if (!blocked_by)
            {
                for (const auto & database : diff.databases)
                    if (!database.old_name.empty() && !database.new_name.empty())
                        if (auto * shared_database = typeid_cast<DatabaseShared *>(database.database.get()))
                            shared_database->renameInMemory(database.new_name);
                for (const auto & rename : diff.renames)
                {
                    try
                    {
                        rename.storage->renameInMemory(rename.new_id);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Cannot rename " + rename.old_id.getNameForLogs() + " in memory");
                    }
                }
                const auto published = catalog.getSharedCatalogSnapshot();
                new_storages = slots.takeNewStorages();
                for (const auto & storage : new_storages)
                {
                    const auto id = storage->getStorageID();
                    const auto name = published->getTableName(published->tryGet(id.uuid)->object->record);
                    if (name.database == id.database_name && name.table == id.table_name)
                        continue;
                    try
                    {
                        storage->renameInMemory(StorageID(name.database, name.table, id.uuid));
                        renamed_new_storages.emplace_back(storage, id);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Cannot rename " + id.getNameForLogs() + " in memory");
                    }
                }
                applied_target.swap(new_or_old_target);
            }
        }

        if (blocked_by)
        {
            const UInt64 now_ms = getNowMs();
            if (!blocked_publications)
                blocked_since_ms = blocked_warned_ms = now_ms;
            if (now_ms - blocked_warned_ms >= BLOCKED_WARNING_PERIOD_MS)
            {
                blocked_warned_ms = now_ms;
                LOG_WARNING(log, "Version {} of the Shared Catalog cannot be published for {} seconds: a DDL query works with {}",
                    target->versions.version, (now_ms - blocked_since_ms) / 1000, *blocked_by);
            }
            return false;
        }
    }

    blocked_publications = 0;
    ++generation;
    is_changed = false;
    fetcher.setAppliedVersion(target->versions.version);
    CurrentMetrics::set(CurrentMetrics::SharedCatalogNumberOfObjectsInState, objects);
    LOG_DEBUG(log, "Published version {} of the Shared Catalog (generation {}, {} objects)", target->versions.version, generation, objects);

    for (const auto & rename : diff.renames)
    {
        try
        {
            rename.storage->finishRenameInMemory(rename.old_id);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot finish the renaming of " + rename.old_id.getNameForLogs());
        }
    }
    for (const auto & storage : new_storages)
    {
        try
        {
            /// Not a virtual in IStorage: only a materialized view starts refresh work when it is first published.
            if (auto * view = typeid_cast<StorageMaterializedView *>(storage.get()))
                view->onPublishedByCatalog();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot start the work of " + storage->getStorageID().getNameForLogs());
        }
    }
    /// After onPublishedByCatalog: a refresh task is not registered by its name before.
    for (const auto & [storage, old_id] : renamed_new_storages)
    {
        try
        {
            storage->finishRenameInMemory(old_id);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot finish the renaming of " + old_id.getNameForLogs());
        }
    }
    for (auto & object : released_objects)
        local_queue.push(std::move(object));
    released_objects.clear();
    return true;
}

bool SharedCatalogApplier::alignObjects(const CatalogTargetState & target)
{
    std::vector<UUID> uuids;
    const UInt64 now_ms = getNowMs();
    for (const auto & [uuid, slot] : slots.getAll())
        if (!slot.isAligned() && slot.align_at_ms <= now_ms)
            uuids.push_back(uuid);

    /// The slots always have the newest definition, and there is one thread, so an older one never replaces a newer one.
    const UInt64 lock_deadline_ms = now_ms + ALTER_LOCK_TIMEOUT_MS;
    bool has_changes = false;
    for (const auto & uuid : uuids)
    {
        const auto & slot = *slots.tryGet(uuid);
        const auto & record = slot.want->record;
        const String old_error = slot.alignment_error;
        const bool is_first_attempt = slot.alignment_failures == 0;
        String error;
        bool is_aligned = false;
        try
        {
            if (record.isDatabase())
            {
                slot.database->setDatabaseComment(getCatalogComment(record));
                is_aligned = true;
            }
            else
            {
                const UInt64 current_ms = getNowMs();
                const Poco::Timespan lock_timeout(
                    static_cast<Poco::Timespan::TimeDiff>(lock_deadline_ms > current_ms ? lock_deadline_ms - current_ms : 0) * 1000);
                is_aligned = alignCatalogTable(
                    slot.storage, record, slot.definition, target.tryGetParent(record)->record.name, makeReplayContext(slot.want), lock_timeout);
            }
        }
        catch (...)
        {
            error = getErrorText();
        }

        if (is_aligned)
        {
            slots.setAligned(uuid);
            has_changes = true;
            continue;
        }
        if (!error.empty() && error != old_error)
        {
            LOG_ERROR(log, "Cannot change `{}` ({}) by its new definition in the Shared Catalog, it works with the old one: {}",
                record.name, uuid, error);
            ProfileEvents::increment(ProfileEvents::SharedDatabaseCatalogFailedToApplyState);
        }
        has_changes |= is_first_attempt || error != old_error;
        /// Another ALTER of the table is running, or it is something that does not become better so soon.
        const UInt64 delay_ms = error.empty()
            ? ALTER_LOCK_TIMEOUT_MS
            : std::min(CatalogLocalSlots::MAX_RETRY_DELAY_MS, ALTER_LOCK_TIMEOUT_MS << std::min<size_t>(slot.alignment_failures, 6));
        slots.setNotAligned(uuid, std::move(error), getNowMs() + delay_ms);
    }
    return has_changes;
}

void SharedCatalogApplier::setProgress(const CatalogWantedObjects & wanted)
{
    CatalogReplicaProgress new_progress;
    new_progress.version = applied_target->versions.version;
    new_progress.generation = generation;
    new_progress.failed = wanted.failed;
    new_progress.failed.insert(unreserved_objects.begin(), unreserved_objects.end());
    for (const auto & uuid : blocked_by_creations)
        new_progress.pending.emplace(uuid, PENDING_LOCAL_CREATION);
    std::set<UUID> new_releasing;
    for (const auto & [uuid, slot] : slots.getAll())
    {
        if (slot.state == CatalogLocalSlot::State::Releasing)
            new_releasing.insert(uuid);
        if (!slot.want)
            continue;
        if (slot.state == CatalogLocalSlot::State::Failed)
            new_progress.failed.emplace(uuid, slot.error);
        else if (slot.state != CatalogLocalSlot::State::Ready)
            new_progress.pending.emplace(uuid, PENDING_LOCAL_RELEASE);
        else if (!slot.alignment_error.empty())
            new_progress.failed.emplace(uuid, slot.alignment_error);
        else if (!slot.isAligned())
            new_progress.pending.emplace(uuid, PENDING_SETTINGS);
    }
    {
        std::lock_guard lock(progress_mutex);
        progress = std::move(new_progress);
        releasing = std::move(new_releasing);
    }
    progress_changed.notify_all();
    is_progress_written = false;
}

CatalogReplicaProgress SharedCatalogApplier::getProgress() const
{
    std::lock_guard lock(progress_mutex);
    return progress;
}

CatalogProgressWriteResult SharedCatalogApplier::writeProgress()
{
    const auto result = connection->replica->writeProgress(getProgress());
    is_progress_written = true;
    return result;
}

void SharedCatalogApplier::waitForProgress(
    const std::function<bool()> & is_reached, const ContextPtr & query_context, std::string_view hint) const
{
    while (true)
    {
        {
            std::unique_lock lock(progress_mutex);
            const bool is_ready = progress_changed.wait_for(
                lock, WAIT_CHECK_PERIOD, [&] { return TSA_SUPPRESS_WARNING_FOR_READ(is_shutdown) || is_reached(); });
            if (TSA_SUPPRESS_WARNING_FOR_READ(is_shutdown))
                throw Exception(ErrorCodes::ABORTED, "The server is shutting down. {}", hint);
            if (is_ready)
                return;
        }
        throwIfCatalogQueryIsCancelled(query_context, hint);
    }
}

void SharedCatalogApplier::waitForVersion(
    Int32 version, const std::optional<UUID> & uuid, const ContextPtr & query_context, std::string_view hint) const
{
    std::optional<String> error;
    waitForProgress([&]
    {
        const auto & current = TSA_SUPPRESS_WARNING_FOR_READ(progress);
        if (current.version < version || (uuid && current.pending.contains(*uuid)))
            return false;
        if (const auto it = uuid ? current.failed.find(*uuid) : current.failed.end(); it != current.failed.end())
            error = it->second;
        return true;
    }, query_context, hint);
    if (error)
        throw Exception(ErrorCodes::ASYNC_LOAD_FAILED, "{}. But object {} is not available on this server: {}", hint, *uuid, *error);
}

bool SharedCatalogApplier::tryWaitForVersion(Int32 version, UInt64 timeout_ms, const ContextPtr & query_context) const
{
    const Stopwatch watch;
    bool is_applied = false;
    waitForProgress([&]
    {
        is_applied = TSA_SUPPRESS_WARNING_FOR_READ(progress).version >= version;
        return is_applied || watch.elapsedMilliseconds() >= timeout_ms;
    }, query_context, /*hint=*/ {});
    return is_applied;
}

bool SharedCatalogApplier::isReleasing(const std::vector<UUID> & uuids) const
{
    std::lock_guard lock(progress_mutex);
    return std::ranges::any_of(uuids, [&](const auto & uuid) { return TSA_SUPPRESS_WARNING_FOR_READ(releasing).contains(uuid); });
}

void SharedCatalogApplier::waitForRelease(const std::vector<UUID> & uuids, const ContextPtr & query_context, std::string_view hint) const
{
    waitForProgress([&]
    {
        return std::ranges::none_of(uuids, [&](const auto & uuid) { return TSA_SUPPRESS_WARNING_FOR_READ(releasing).contains(uuid); });
    }, query_context, hint);
}

}
