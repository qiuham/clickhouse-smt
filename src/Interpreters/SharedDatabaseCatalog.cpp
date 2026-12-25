#include <Interpreters/SharedDatabaseCatalog.h>

#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabaseShared.h>
#include <Databases/DatabasesCommon.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLGuard.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/SharedCatalogApplier.h>
#include <Interpreters/SharedCatalogCluster.h>
#include <Interpreters/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalogStartup.h>
#include <Interpreters/SharedCatalogStateFetcher.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTUndropQuery.h>
#include <QueryPipeline/BlockIO.h>
#include <Storages/AlterCommands.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Macros.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <ctime>
#include <limits>
#include <shared_mutex>
#include <utility>

#include <fmt/ranges.h>


namespace DB
{

namespace FailPoints
{
    extern const char shared_catalog_fail_after_creation_commit[];
    extern const char shared_catalog_pause_after_creation_commit[];
    extern const char shared_catalog_pause_before_creation_commit[];
}

namespace Setting
{
    extern const SettingsBool cloud_mode;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int FAULT_INJECTED;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_IS_PROHIBITED;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int TABLE_IS_DROPPED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

constexpr UInt64 MAINTENANCE_PERIOD_MS = 1000;
constexpr UInt64 TRIM_PERIOD_SECONDS = 60;

/// In parallel, because a table may be waiting for an answer of Keeper. Returns when all are done.
template <typename Action>
void forEachSharedMergeTree(const SharedCatalogLiveTables & live_tables, const Action & action)
{
    const auto tables = live_tables.getAll();
    ThreadPoolCallbackRunnerLocal<void> runner(getDatabaseCatalogDropTablesThreadPool().get(), ThreadName::DROP_TABLES);
    for (const auto & table : tables)
        if (typeid_cast<StorageSharedMergeTree *>(table.get()))
            runner.enqueueAndKeepTrack([table, action] { action(typeid_cast<StorageSharedMergeTree &>(*table)); });
    runner.waitForAllToFinishAndRethrowFirstError();
}

/// The server is shutting down if there is none: its databases are in the snapshot otherwise.
SharedCatalogSnapshotPtr getPublishedSnapshot()
{
    auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
    if (!snapshot)
        throw Exception(ErrorCodes::ABORTED, "The Shared Catalog is not available: the server is starting or shutting down");
    return snapshot;
}

/// Of everything but RENAME.
String getDatabaseNameOfQuery(const ContextPtr & context, const ASTPtr & query)
{
    const auto * query_with_table = dynamic_cast<const ASTQueryWithTableAndOutput *>(query.get());
    if (!query_with_table)
        return {};
    const String name = query_with_table->getDatabase();
    return name.empty() ? context->getCurrentDatabase() : name;
}

/// The definition of the database for the record.
String makeDatabaseDefinition(const ASTCreateQuery & query, const UUID & uuid)
{
    const auto ast = query.clone();
    auto & create = ast->as<ASTCreateQuery &>();
    cleanupObjectDefinitionFromTemporaryFlags(create);
    create.cluster.clear();
    create.attach = true;
    create.uuid = uuid;
    create.setDatabase(TABLE_WITH_UUID_NAME_PLACEHOLDER);
    if (!create.storage)
        create.set(create.storage, make_intrusive<ASTStorage>());
    if (!create.storage->engine)
    {
        auto engine = make_intrusive<ASTFunction>();
        engine->name = DatabaseShared::ENGINE_NAME;
        engine->setNoEmptyArgs(true);
        create.storage->set(create.storage->engine, engine);
    }

    WriteBufferFromOwnString buffer;
    create.format(buffer, IAST::FormatSettings(/*one_line=*/ false));
    writeChar('\n', buffer);
    return buffer.str();
}

void checkCreateTableIsImplemented(const ASTCreateQuery & create, QueryFlags flags)
{
    if (create.attach)
    {
        if (!create.has_attach_from_path && !create.attach_as_replicated.has_value()
            && (create.attach_short_syntax || (!create.storage && !create.columns_list)))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ATTACH in a Shared database is not implemented yet");
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "ATTACH with a full definition, FROM a path or AS REPLICATED is not supported in a Shared database: there is no local data to "
            "attach. "
            "Use CREATE or RESTORE");
    }
    if (flags.distributed_backup_restore)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "RESTORE into a Shared database is not implemented yet");
    if (create.create_or_replace || create.replace_table || create.replace_view)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CREATE OR REPLACE and REPLACE are not implemented yet in a Shared database");
    if (create.isCreateQueryWithImmediateInsertSelect() || create.is_clone_as || create.is_populate)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "CREATE with AS SELECT, CLONE AS or POPULATE is not implemented yet in a Shared database, use separate CREATE and INSERT");
}

}

void SharedDatabaseCatalog::checkQueryIsImplemented(const ASTPtr & query, QueryFlags flags)
{
    if (const auto * create = query->as<ASTCreateQuery>())
    {
        if (create->table)
            checkCreateTableIsImplemented(*create, flags);
        return;
    }

    String what;
    if (const auto * drop = query->as<ASTDropQuery>())
    {
        const bool is_drop = drop->kind == ASTDropQuery::Kind::Drop;
        if (!drop->table && !is_drop)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} DATABASE is not supported for a Shared database",
                drop->kind == ASTDropQuery::Kind::Detach ? "DETACH" : "TRUNCATE");
        what = is_drop ? (drop->table ? "DROP of a table" : "DROP DATABASE") : "DETACH";
    }
    else if (const auto * rename = query->as<ASTRenameQuery>())
        what = rename->database ? "RENAME DATABASE" : (rename->exchange ? "EXCHANGE" : "RENAME");
    else if (const auto * alter = query->as<ASTAlterQuery>())
        what = alter->alter_object == ASTAlterQuery::AlterObjectType::DATABASE
            ? "ALTER DATABASE" : "ALTER of the structure, the settings or the comment of a table";
    else if (query->as<ASTUndropQuery>())
        what = "UNDROP";
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected query for the Shared Catalog: {}", sanitizeQueryForHistory(query));
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not implemented yet for a Shared database. Nothing was changed", what);
}

std::unique_ptr<SharedDatabaseCatalog> SharedDatabaseCatalog::catalog;
std::atomic<bool> SharedDatabaseCatalog::is_initialized = false;

SharedDatabaseCatalog::SharedDatabaseCatalog(const ContextMutablePtr & global_context_)
    : global_context(global_context_), log(getLogger("SharedDatabaseCatalog"))
{
}

SharedDatabaseCatalog::~SharedDatabaseCatalog()
{
    stop();
}

bool SharedDatabaseCatalog::isEnabled(const Poco::Util::AbstractConfiguration & config)
{
    return SharedCatalogSettings::isEnabled(config);
}

SharedDatabaseCatalog & SharedDatabaseCatalog::instance()
{
    /// Not by the flag: the object is there also after destroy(), for those who have looked at the flag just before.
    if (!catalog)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "This server does not use the Shared Catalog (there is no `{}` in the configuration)", SharedCatalogSettings::CONFIG_SECTION);
    return *catalog;
}

String SharedDatabaseCatalog::initialize(const ContextMutablePtr & global_context, const String & default_database_name)
{
    if (catalog)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The Shared Catalog is initialized twice");
    /// Not visible to anybody before it is ready.
    std::unique_ptr<SharedDatabaseCatalog> new_catalog(new SharedDatabaseCatalog(global_context));
    String local_default_database_name = new_catalog->start(default_database_name);
    catalog = std::move(new_catalog);
    is_initialized.store(true, std::memory_order_release);
    return local_default_database_name;
}

String SharedDatabaseCatalog::start(const String & default_database_name)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::start");
    connection = std::make_shared<SharedCatalogConnection>();
    connection->settings = SharedCatalogSettings::load(global_context->getConfigRef(), *global_context->getMacros());
    const auto & settings = connection->settings;
    for (const auto & [name, value] : settings.getPrintable())
        LOG_DEBUG(log, "{} = {}", name, value);

    if (!settings.allow_static_cluster_with_same_name)
        for (const auto & cluster_name : {settings.cluster_name, ALL_GROUPS_CLUSTER_PREFIX + settings.cluster_name})
            if (global_context->tryGetCluster(cluster_name))
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                    "Cluster `{}` is in the configuration, it would hide the cluster of the Shared Catalog. Remove it, give the other one a "
                    "name with `{}.cluster_name`, or set `{}.allow_static_cluster_with_same_name`",
                    cluster_name, SharedCatalogSettings::CONFIG_SECTION, SharedCatalogSettings::CONFIG_SECTION);

    connection->session = std::make_shared<const CatalogSession>(
        [] { return Context::getGlobalContextInstance()->getZooKeeper(); }, CatalogPaths(settings.zookeeper_path));
    connection->store = std::make_shared<const CatalogStore>(connection->session, settings.read_limits);
    connection->replica = std::make_shared<CatalogReplica>(connection->session, settings.replica_name, CatalogReplicaInfo{
        .host = global_context->getInterserverIOAddress().first, .port = global_context->getTCPPort(),
        .replica_group = settings.replica_group, .server_uuid = ServerUUID::get()});
    fetcher = std::make_unique<CatalogStateFetcher>(
        connection->session, settings.read_limits, [this](const CatalogTargetStatePtr &) { applier->wake(); });
    applier = std::make_unique<SharedCatalogApplier>(global_context, connection, *fetcher, creations);
    cluster = std::make_unique<SharedCatalogCluster>(global_context, connection);

    /// Step 2: only the names and the UUIDs.
    const auto local_databases = readCatalogLocalDatabases(global_context);
    /// Step 3.
    connection->catalog_uuid = startSharedCatalog(
        *connection->session, *connection->replica, *fetcher, [] { return DatabaseCatalog::instance().isShuttingDown(); });
    LOG_INFO(log, "Joined Shared Catalog {} at {} as replica {}", connection->catalog_uuid, settings.zookeeper_path, settings.replica_name);

    /// Step 4: nothing of either side is in DatabaseCatalog yet.
    const auto check_conflicts = [&]
    {
        if (const auto conflicts = findCatalogLocalConflicts(local_databases, *fetcher->getSnapshot().target); !conflicts.empty())
            throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS,
                "The databases of this server contradict the Shared Catalog, the server cannot start. Rename or remove one of the two: {}",
                fmt::join(conflicts, "; "));
    };
    check_conflicts();

    /// Step 5.
    switch (chooseCatalogDefaultDatabase(default_database_name, local_databases, *fetcher->getSnapshot().target))
    {
        case CatalogDefaultDatabaseSource::Local:
            return default_database_name;
        case CatalogDefaultDatabaseSource::Catalog:
            return {};
        case CatalogDefaultDatabaseSource::CreateInCatalog:
            break;
    }
    /// If the name is taken, another server that has started at the same time was faster.
    auto query = make_intrusive<ASTCreateQuery>();
    query->setDatabase(default_database_name);
    if (commitDatabase(*query, makePlan(query, global_context)))
        LOG_INFO(log, "Created the default database {} in the Shared Catalog", backQuote(default_database_name));
    fetcher->fetchNow();
    check_conflicts();
    return {};
}

void SharedDatabaseCatalog::loadTables()
{
    /// Step 7.
    applier->applyAtStartup([this] { return is_stopping || DatabaseCatalog::instance().isShuttingDown(); });
    /// Step 8. The ports must not be opened before the others know what this server has. Loading may take longer than a session.
    if (applier->writeProgress() != CatalogProgressWriteResult::Written)
        recoverSession();
    fetcher->startup();
    applier->startup();
    maintenance_thread = std::make_unique<ThreadFromGlobalPool>([this] { runMaintenance(); });
}

void SharedDatabaseCatalog::stop()
{
    is_stopping = true;
    stop_event.set();
    /// First, because the maintenance may be waiting for it.
    if (fetcher)
        fetcher->shutdown();
    if (maintenance_thread && maintenance_thread->joinable())
        maintenance_thread->join();
    maintenance_thread.reset();
    if (!applier)
        return;
    applier->shutdown();

    /// What was created and could not be published: no query cares about it any more. The unfinished ones belong to their queries.
    std::vector<CatalogPendingSetPtr> abandoned;
    {
        std::lock_guard lock(unknown_creations_mutex);
        abandoned.swap(unknown_creations);
    }
    for (const auto & pending : abandoned)
        closeLocally(*pending);
    for (const auto & object : creations.takeObsolete(std::numeric_limits<Int32>::max(), [](const UUID &) { return false; }))
        applier->close(object->release());
}

void SharedDatabaseCatalog::shutdown()
{
    if (initialized())
        catalog->stop();
}

void SharedDatabaseCatalog::destroy()
{
    if (!is_initialized.exchange(false))
        return;
    catalog->stop();
    for (const auto & object : catalog->creations.takeAll())
        catalog->applier->close(object->release());
    /// The tables are destroyed here if nobody uses them, then their UUIDs are unlocked.
    DatabaseCatalog::instance().publishSharedCatalog({}, nullptr);
    catalog->applier->clear();

    /// The object itself stays until the end of the process: somebody may have seen it just before. It keeps neither the context nor a
    /// session with Keeper.
    catalog->cluster.reset();
    catalog->applier.reset();
    catalog->fetcher.reset();
    catalog->connection.reset();
    catalog->global_context.reset();
}

bool SharedDatabaseCatalog::isDatabaseEngineSupported(const String & engine_name)
{
    return engine_name == DatabaseShared::ENGINE_NAME;
}

bool SharedDatabaseCatalog::isInitialQuery(const ContextPtr & context)
{
    const auto ddl = context->getSharedCatalogDDL();
    return !ddl || ddl->is_initial;
}

bool SharedDatabaseCatalog::shouldReplicateQuery(const ContextPtr & context, const ASTPtr & query)
{
    if (!initialized())
        return false;
    const auto is_managed = [](const String & database_name)
    {
        const auto & database_catalog = DatabaseCatalog::instance();
        return !database_name.empty() && database_catalog.isPublishedDatabase(database_catalog.tryGetDatabase(database_name));
    };
    if (const auto * rename = query->as<ASTRenameQuery>())
    {
        const String current_database = context->getCurrentDatabase();
        const auto is_name_managed = [&](const String & name) { return is_managed(name.empty() ? current_database : name); };
        /// A table can neither leave the catalog nor come into it by a RENAME. The new name of a database is only a name.
        return std::ranges::any_of(rename->getElements(), [&](const auto & element)
        {
            return is_name_managed(element.from.getDatabase()) || (!rename->database && is_name_managed(element.to.getDatabase()));
        }) && shouldReplicateQueryOfManagedDatabase(context, query);
    }
    return is_managed(getDatabaseNameOfQuery(context, query)) && shouldReplicateQueryOfManagedDatabase(context, query);
}

bool SharedDatabaseCatalog::shouldReplicateQueryOfManagedDatabase(const ContextPtr & context, const ASTPtr & query)
{
    if (!initialized() || context->getClientInfo().is_shared_catalog_internal)
        return false;

    if (const auto * alter = query->as<ASTAlterQuery>())
    {
        if (alter->alter_object == ASTAlterQuery::AlterObjectType::DATABASE)
            return true;
        if (alter->isAttachAlter() || alter->isFetchAlter() || alter->isDropPartitionAlter() || alter->isFreezeAlter()
            || alter->isUnlockSnapshot())
            return false;
        /// The commands with partitions and the mutations are not in the definition: the table commits them itself.
        for (const auto & child : alter->command_list->children)
            if (AlterCommand::parse(child->as<ASTAlterCommand>()))
                return true;
        return false;
    }
    if (const auto * drop = query->as<ASTDropQuery>())
        return !drop->table || drop->kind != ASTDropQuery::Kind::Truncate;
    return query->as<ASTCreateQuery>() || query->as<ASTRenameQuery>() || query->as<ASTUndropQuery>();
}

bool SharedDatabaseCatalog::shouldCreateDatabase(const ContextPtr & context, const ASTCreateQuery & query)
{
    if (!initialized())
        return false;
    if (!query.storage || !query.storage->engine)
        return context->getSettingsRef()[Setting::cloud_mode];
    return isDatabaseEngineSupported(query.storage->engine->name);
}

void SharedDatabaseCatalog::checkCanExecuteDDLQueries(const ContextPtr & context) const
{
    if (!DatabaseCatalog::instance().canPerformReplicatedDDLQueries())
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Replicated DDL queries are disabled");
    if (context->getCurrentTransaction() && context->getSettingsRef()[Setting::throw_on_unsupported_query_inside_transaction])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DDL queries of a Shared database inside transactions are not supported");
    fetcher->checkAvailable();
    if (const auto target = fetcher->getSnapshot().target)
        checkCatalogVersionForNewDDL(target->versions.version);
}

void SharedDatabaseCatalog::catchUp(const ContextPtr & context) const
{
    const auto zookeeper = connection->session->get();
    zookeeper->sync(connection->session->getPaths().uuids());
    const auto versions = readCatalogVersions(zookeeper, connection->session->getPaths());
    fetcher->wake();
    applier->waitForVersion(versions.version, std::nullopt, context);
}

BlockIO SharedDatabaseCatalog::tryExecuteDDLQuery(const ASTPtr & query, ContextPtr context, QueryFlags flags)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::tryExecuteDDLQuery");

#if defined(DEBUG_OR_SANITIZER_BUILD)
    chassert(DDLGuard::getNumberHeldByThisThread() == 0);
#endif

    /// Before anything else, so that the answer does not depend on the state of the catalog.
    checkQueryIsImplemented(query, flags);
    checkCanExecuteDDLQueries(context);
    const auto & create = query->as<const ASTCreateQuery &>();
    return create.table ? createTable(query, context, flags) : createDatabase(create, context);
}

CatalogPlan SharedDatabaseCatalog::makePlan(const ASTPtr & query, const ContextPtr & context) const
{
    CatalogPlan plan;
    /// The commit is after everything that this server has read.
    if (const auto target = fetcher->getSnapshot().target)
        plan.history_seq = target->versions.last_seq;
    plan.initiator = context->getClientInfo().initial_user;
    plan.query_id = context->getClientInfo().current_query_id;
    if (query)
        plan.sanitized_query = sanitizeQueryForHistory(query);
    return plan;
}

std::optional<std::pair<UUID, Int32>> SharedDatabaseCatalog::commitDatabase(const ASTCreateQuery & query, CatalogPlan plan) const
{
    CatalogObject object;
    object.identity.uuid = query.uuid == UUIDHelpers::Nil ? UUIDHelpers::generateV4() : query.uuid;
    auto & record = object.record;
    record.kind = CatalogObjectKind::Database;
    record.stage = CatalogObjectStage::Created;
    record.name = query.getDatabase();
    record.engine = DatabaseShared::ENGINE_NAME;
    record.create_query = makeDatabaseDefinition(query, object.identity.uuid);
    record.create_time = static_cast<UInt64>(std::time(nullptr));
    /// Every server has to make it, so a wrong definition must not get into the catalog.
    applier->buildDatabase(object);

    CatalogPlan::Target target;
    target.uuid = object.identity.uuid;
    target.after = std::move(record);
    plan.targets.push_back(std::move(target));
    const auto result = connection->store->commit(std::move(plan));
    if (result.status == CatalogCommitResult::Status::NameExists)
        return std::nullopt;
    return std::pair{object.identity.uuid, result.version};
}

BlockIO SharedDatabaseCatalog::createDatabase(const ASTCreateQuery & query, const ContextPtr & context)
{
    const auto committed = commitDatabase(query, makePlan(query.clone(), context));
    if (!committed)
    {
        if (!query.if_not_exists)
            throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists.", backQuote(query.getDatabase()));
        catchUp(context);
        return {};
    }
    fetcher->wake();
    applier->waitForVersion(committed->second, committed->first, context);
    return {};
}

void SharedDatabaseCatalog::beginObject(
    const ContextPtr & context, const ASTPtr & create_query, TemporaryLockForUUIDDirectory && uuid_lock)
{
    const auto ddl = context->getSharedCatalogDDL();
    const auto pending = ddl && ddl->is_initial ? ddl->pending.lock() : nullptr;
    if (!pending)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A table is created in a Shared database outside of a query of the Shared Catalog");
    const auto & create = create_query->as<const ASTCreateQuery &>();
    if (create.getDatabase() != pending->database.record.name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A query of the Shared Catalog creates a table in another database {}", create.getDatabase());

    checkTableIsAllowedInSharedDatabase(create);
    if (context->getSnapshotMountProvenanceToPersist())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "A table that mounts the parts of a snapshot cannot be created in a Shared database");

    CatalogRecord record;
    record.kind = CatalogObjectKind::Table;
    record.name = create.getTable();
    record.parent_uuid = pending->database.identity.uuid;
    /// The main object begins first, and its constructor creates the inner tables.
    if (!pending->objects.empty())
    {
        record.main_uuid = pending->objects.front()->getUUID();
        record.inner_role = CatalogInnerRole::Target;
    }
    record.engine = getTableEngineName(create);
    record.create_query = getObjectDefinitionFromCreateQuery(create_query);
    record.create_time = static_cast<UInt64>(std::time(nullptr));

    auto reservation = std::make_shared<TemporaryLockForUUIDDirectory>(std::move(uuid_lock));
    auto intention = connection->store->beginObject(create.uuid, std::move(record), pending->database);
    auto object = std::make_shared<CatalogPendingObject>(std::move(reservation), std::move(intention));
    pending->objects.push_back(object);
    creations.add(object);
}

StoragePtr SharedDatabaseCatalog::tryGetStorageFromIntentions(const StorageID & table_id, ContextPtr context) const
{
    const auto ddl = context->getSharedCatalogDDL();
    const auto pending = ddl ? ddl->pending.lock() : nullptr;
    return pending ? pending->tryGetStorage(table_id) : nullptr;
}

BlockIO SharedDatabaseCatalog::createTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    const auto & create = query->as<const ASTCreateQuery &>();

    const auto pending = std::make_shared<CatalogPendingSet>();
    {
        const auto snapshot = getPublishedSnapshot();
        const auto it = snapshot->databases.find(create.getDatabase());
        if (it == snapshot->databases.end())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuote(create.getDatabase()));
        pending->database = *snapshot->tryGet(it->second)->object;
    }

    try
    {
        auto ddl = std::make_shared<SharedCatalogDDL>();
        ddl->connection = connection;
        ddl->is_initial = true;
        ddl->pending = pending;
        /// As the user, and as a new table: everything that is checked for a query of a user is checked.
        auto create_context = Context::createCopy(context);
        create_context->getClientInfo().is_shared_catalog_internal = true;
        create_context->setDDLOrOnClusterInternal(true);
        create_context->setSharedCatalogDDL(std::move(ddl));

        InterpreterCreateQuery interpreter(query->clone(), create_context);
        interpreter.setInternal(flags.internal);
        interpreter.execute();
    }
    catch (...)
    {
        giveUp(pending);
        throw;
    }
    /// The table exists already (IF NOT EXISTS), nothing was begun.
    if (pending->objects.empty())
        return {};

    std::vector<UUID> uuids;
    for (const auto & object : pending->objects)
        uuids.push_back(object->getUUID());

    FailPointInjection::pauseFailPoint(FailPoints::shared_catalog_pause_before_creation_commit);
    std::optional<Int32> version;
    try
    {
        version = commitCreation(*pending, query, context);
        if (version)
        {
            /// From now on the table exists, whatever happens to this query or to this server: its objects are taken by the thread that applies
            /// the state as soon as it sees the record, and after a restart they are made by the records.
            FailPointInjection::pauseFailPoint(FailPoints::shared_catalog_pause_after_creation_commit);
            fiu_do_on(FailPoints::shared_catalog_fail_after_creation_commit,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault after the commit of the creation of a table");
            });
            setCommitted(uuids, *version);
        }
    }
    catch (...)
    {
        if (getCurrentExceptionCode() == ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION)
        {
            std::lock_guard lock(unknown_creations_mutex);
            unknown_creations.push_back(pending);
        }
        else
            giveUp(pending);   /// If it was committed all the same, this only finds that out.
        throw;
    }
    if (!version)
    {
        giveUp(pending);
        if (!create.if_not_exists)
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {}.{} already exists",
                backQuote(create.getDatabase()), backQuote(create.getTable()));
        catchUp(context);
        return {};
    }

    for (const auto & uuid : uuids)
        applier->waitForVersion(*version, uuid, context);
    return {};
}

std::optional<Int32> SharedDatabaseCatalog::commitCreation(
    const CatalogPendingSet & pending, const ASTPtr & query, const ContextPtr & context) const
{
    auto plan = makePlan(query, context);
    std::vector<UUID> inner_uuids;
    for (size_t i = 1; i < pending.objects.size(); ++i)
        inner_uuids.push_back(pending.objects[i]->getUUID());
    for (const auto & object : pending.objects)
        plan.targets.push_back(object->makePromotion(*connection, std::exchange(inner_uuids, {})));

    {
        /// The versions are of one published state.
        std::shared_lock publish_lock(applier->getPublishMutex());
        const auto snapshot = getPublishedSnapshot();
        plan.history_seq = std::min(plan.history_seq, snapshot->versions.last_seq);

        const auto * database = snapshot->tryGet(pending.database.identity.uuid);
        plan.parents.push_back(database ? *database->object : pending.database);

        /// What the new objects depend on must not disappear at the same moment: it gets a new version. If it is in another database, that
        /// database as well.
        for (const auto & target : plan.targets)
        {
            const QualifiedTableName table{plan.parents.front().record.name, target.after->name};
            const auto found = getDependenciesFromCreateQuery(
                global_context, table, parseCatalogDefinition(*target.after, table.database), table.database);
            auto dependencies = found.dependencies;
            if (found.mv_from_dependency)
                dependencies.insert(found.mv_from_dependency->getQualifiedName());
            for (const auto & dependency : dependencies)
            {
                const auto it = snapshot->databases.find(dependency.database);
                if (it == snapshot->databases.end())
                    continue;   /// It is in a database of this server, or nowhere.
                const auto * dependency_object = snapshot->tryGetTable(it->second, dependency.table);
                if (!dependency_object)
                    continue;
                plan.blockers.push_back(*dependency_object->object);
                if (it->second != pending.database.identity.uuid)
                    plan.blockers.push_back(*snapshot->tryGet(it->second)->object);
            }
        }
    }

    for (const auto & target : plan.targets)
        addCatalogInstanceChecks(plan.extra, *target.after);
    plan.on_extra_failed = [](size_t, Coordination::Error code)
    {
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "The table disappeared from Keeper while it was being created ({})", code);
    };

    const auto result = connection->store->commit(std::move(plan));
    if (result.status == CatalogCommitResult::Status::NameExists)
        return std::nullopt;
    return result.version;
}

void SharedDatabaseCatalog::setCommitted(const std::vector<UUID> & uuids, Int32 version)
{
    creations.setCommitted(uuids, version);
    /// If they are dropped already, the state is here, and only this was missing.
    applier->wake();
    fetcher->wake();
}

void SharedDatabaseCatalog::commitFailure(const CatalogPendingSet & pending) const
{
    auto plan = makePlan(/*query=*/ nullptr, global_context);
    const auto now = static_cast<UInt64>(std::time(nullptr));
    for (const auto & object : pending.objects)
        plan.targets.push_back(object->makeFailure(*connection, now));
    connection->store->commit(std::move(plan));
}

void SharedDatabaseCatalog::closeLocally(const CatalogPendingSet & pending)
{
    for (const auto & object : pending.objects)
    {
        creations.remove(object->getUUID());
        applier->close(object->release());
    }
}

void SharedDatabaseCatalog::giveUp(const CatalogPendingSetPtr & pending) noexcept
{
    if (pending->objects.empty())
        return;
    try
    {
        /// Nothing that is shared is removed here: the record says what has to be removed, and any server can do it.
        commitFailure(*pending);
        closeLocally(*pending);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot mark the creation of a table as failed in the Shared Catalog, it will be tried again");
        std::lock_guard lock(unknown_creations_mutex);
        unknown_creations.push_back(pending);
    }
}

bool SharedDatabaseCatalog::tryResolveUnknownCreation(const CatalogPendingSet & pending)
{
    /// If an answer was lost, the store has closed that session, and the new one is fenced from it (CatalogStore::send).
    const auto zookeeper = connection->session->get();
    zookeeper->sync(connection->session->getPaths().uuids());
    const auto expected = pending.objects.front()->getObject();
    const auto current = connection->store->tryReadObject(zookeeper, expected.identity.uuid);

    if (!current || current->identity.czxid != expected.identity.czxid || current->record.isDropped())
    {
        LOG_INFO(log, "The creation of table {} has failed", expected.identity.uuid);
        closeLocally(pending);
        return true;
    }
    if (current->record.stage == CatalogObjectStage::Intention)
    {
        commitFailure(pending);
        LOG_INFO(log, "The creation of table {} was not committed, it is marked as failed", expected.identity.uuid);
        closeLocally(pending);
        return true;
    }
    /// Only the query that holds the lock could take the record out of INTENTION in this way, so it is not needed to compare the operation.
    LOG_INFO(log, "The creation of table {} was committed", expected.identity.uuid);
    std::vector<UUID> uuids;
    for (const auto & object : pending.objects)
        uuids.push_back(object->getUUID());
    setCommitted(uuids, readCatalogVersions(zookeeper, connection->session->getPaths()).version);
    return true;
}

void SharedDatabaseCatalog::resolveUnknownCreations()
{
    std::vector<CatalogPendingSetPtr> creations_to_resolve;
    {
        std::lock_guard lock(unknown_creations_mutex);
        creations_to_resolve.swap(unknown_creations);
    }
    for (const auto & pending : creations_to_resolve)
    {
        bool is_resolved = false;
        try
        {
            is_resolved = tryResolveUnknownCreation(*pending);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot find out whether a table was created in the Shared Catalog, it will be tried again");
        }
        if (is_resolved)
            continue;
        std::lock_guard lock(unknown_creations_mutex);
        unknown_creations.push_back(pending);
    }
}

void SharedDatabaseCatalog::recoverSession()
{
    LOG_WARNING(log, "This server is not registered in the Shared Catalog any more: its session with Keeper was lost. "
        "The tables of the catalog are readonly until it is registered again");
    CatalogSessionRecovery recovery;
    recovery.stop_tables = [this]
    {
        forEachSharedMergeTree(*connection->live_tables, [](auto & table) { table.onReplicaNameLost(); });
    };
    recovery.renew_intentions = [this]
    {
        for (const auto & object : creations.getAll())
        {
            try
            {
                object->renewLock(*connection);
            }
            catch (const Exception & e)
            {
                /// Any other error is one of Keeper: the whole recovery is repeated.
                if (e.code() != ErrorCodes::ABORTED)
                    throw;
                /// It is not an INTENTION any more, whatever has happened to it.
                LOG_INFO(log, "Table {} is not locked again: {}", object->getUUID(), e.message());
            }
        }
    };
    recovery.fetch_state = [this] { fetcher->fetchNow(); };
    recovery.get_progress = [this] { return applier->getProgress(); };
    recovery.resume_tables = [this]
    {
        forEachSharedMergeTree(*connection->live_tables, [](auto & table) { table.onReplicaNameRestored(); });
    };
    recoverCatalogSession(*connection->session, *connection->replica, recovery, [this] { return is_stopping.load(); });
    LOG_INFO(log, "This server is registered in the Shared Catalog again");
}

void SharedDatabaseCatalog::runMaintenance()
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::runMaintenance");
    Stopwatch trim_watch;
    CatalogSessionWatch session_watch;
    while (!stop_event.tryWait(MAINTENANCE_PERIOD_MS))
    {
        try
        {
            session_watch.check([this] { return connection->replica->isActive(); }, [this] { recoverSession(); });
            resolveUnknownCreations();
            if (trim_watch.elapsedSeconds() >= TRIM_PERIOD_SECONDS)
            {
                trim_watch.restart();
                trimCatalogHistory(
                    connection->session->get(), connection->session->getPaths().history(), connection->settings.history_limits, log);
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "The maintenance of the Shared Catalog has failed, it will be tried again");
        }
    }
}

void SharedDatabaseCatalog::undropTable(const UUID &, const String &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "UNDROP is not implemented yet in a Shared database");
}

UInt64 SharedDatabaseCatalog::alterDatabase(const UUID &, const ASTPtr &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ALTER DATABASE is not implemented yet for a Shared database");
}

const String & SharedDatabaseCatalog::getClusterName() const
{
    return connection->settings.cluster_name;
}

ClusterPtr SharedDatabaseCatalog::getCluster(const String & cluster_name) const
{
    if (cluster_name == getClusterName())
        return cluster->tryGet(/*all_groups=*/ false);
    if (cluster_name == ALL_GROUPS_CLUSTER_PREFIX + getClusterName())
        return cluster->tryGet(/*all_groups=*/ true);
    return nullptr;
}

ReplicasInfo SharedDatabaseCatalog::tryGetReplicasInfo(const ClusterPtr & catalog_cluster) const
{
    return cluster->tryGetReplicasInfo(catalog_cluster);
}

std::pair<ClusterPtr, ReplicasInfo> SharedDatabaseCatalog::getClusterWithReplicasInfo(const String & cluster_name) const
{
    auto catalog_cluster = getCluster(cluster_name);
    if (!catalog_cluster)
        return {};
    auto replicas_info = tryGetReplicasInfo(catalog_cluster);
    return {std::move(catalog_cluster), std::move(replicas_info)};
}

bool SharedDatabaseCatalog::isTableInLocalDropOrDetachQueue(const UUID & table_uuid) const
{
    return applier->isBeingClosed(table_uuid);
}

bool SharedDatabaseCatalog::shouldRestoreDatabase(const ASTPtr & create_database_query) const
{
    const auto & create = create_database_query->as<const ASTCreateQuery &>();
    return create.storage && create.storage->engine && isDatabaseEngineSupported(create.storage->engine->name);
}

void SharedDatabaseCatalog::createDatabaseRestoredFromBackup(
    const String & database_name, const ASTPtr &, ContextMutablePtr, std::shared_ptr<IRestoreCoordination>, UInt64)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "RESTORE of Shared database {} is not implemented yet", backQuote(database_name));
}

}
