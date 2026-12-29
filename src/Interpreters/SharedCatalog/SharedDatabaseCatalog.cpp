#include <Interpreters/SharedDatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedDatabaseCatalogImpl.h>
#include <Interpreters/SharedCatalog/SharedCatalogQueryVersions.h>

#include <Core/ServerSettings.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabaseShared.h>
#include <Databases/DatabasesCommon.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLGuard.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/SharedCatalog/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalog/SharedCatalogApplier.h>
#include <Interpreters/SharedCatalog/SharedCatalogCleaner.h>
#include <Interpreters/SharedCatalog/SharedCatalogCluster.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalog/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalog/SharedCatalogOnCluster.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalog/SharedCatalogQueryStatus.h>
#include <Interpreters/SharedCatalog/SharedCatalogRemoval.h>
#include <Interpreters/SharedCatalog/SharedCatalogStartup.h>
#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTUndropQuery.h>
#include <QueryPipeline/BlockIO.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Macros.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <base/sleep.h>
#include <base/sort.h>

#include <algorithm>
#include <ctime>
#include <limits>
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
    extern const SettingsBool check_referential_table_dependencies;
    extern const SettingsBool check_table_dependencies;
    extern const SettingsBool cloud_mode;
    extern const SettingsBool database_atomic_wait_for_drop_and_detach_synchronously;
    extern const SettingsUInt64 database_shared_drop_table_delay_seconds;
    extern const SettingsDistributedDDLOutputMode distributed_ddl_output_mode;
    extern const SettingsInt64 distributed_ddl_task_timeout;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 database_atomic_delay_before_drop_table_sec;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int FAULT_INJECTED;
    extern const int INCORRECT_QUERY;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int QUERY_IS_PROHIBITED;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int TABLE_IS_DROPPED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
    extern const int UNKNOWN_TABLE;
}

namespace
{

constexpr UInt64 MAINTENANCE_PERIOD_MS = 1000;
constexpr UInt64 TRIM_PERIOD_SECONDS = 60;
constexpr UInt64 REMOVAL_POLL_MS = 100;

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

/// Of a database that was made only to verify its definition. Only for the ones whose tables are in another system: they have threads and tables of
/// their own. A Shared one has nothing, and its shutdown() is about the published tables with its UUID, which may be the one of another database.
void shutdownCheckedDatabase(const DatabasePtr & database)
{
    if (hasDatabaseTablesInSharedCatalog(database->getEngineName()))
        return;
    try
    {
        database->shutdown();
    }
    catch (...)
    {
        /// The definition is right all the same.
        tryLogCurrentException(getLogger("SharedDatabaseCatalog"), "Cannot shut down a database that was made to verify its definition");
    }
}

bool isCreateOrReplace(const ASTCreateQuery & create)
{
    return create.create_or_replace || create.replace_table || create.replace_view;
}

void checkCreateTableIsImplemented(const ASTCreateQuery & create)
{
    if (create.attach)
    {
        if (!create.has_attach_from_path && !create.attach_as_replicated.has_value()
            && (create.attach_short_syntax || ((!create.storage || !create.storage->engine) && !create.columns_list)))
            return;
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "ATTACH with a full definition, FROM a path or AS REPLICATED is not supported in a Shared database: there is no local data to "
            "attach. "
            "Use CREATE or RESTORE");
    }
    /// It is not one query for the catalog, see createOrReplaceTable.
    if (isCreateOrReplace(create))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CREATE OR REPLACE and REPLACE cannot be executed as one change of the Shared Catalog");
}

}

SharedCatalogSnapshotPtr getPublishedSharedCatalogSnapshot()
{
    /// Otherwise its databases are in the snapshot.
    auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
    if (!snapshot)
        throw Exception(ErrorCodes::ABORTED, "The Shared Catalog is not available: the server is starting or shutting down");
    return snapshot;
}

void SharedDatabaseCatalog::checkQueryIsImplemented(const ASTPtr & query)
{
    if (const auto * create = query->as<ASTCreateQuery>())
    {
        if (create->table)
            checkCreateTableIsImplemented(*create);
        return;
    }

    if (const auto * drop = query->as<ASTDropQuery>())
    {
        if (!drop->table && drop->kind != ASTDropQuery::Kind::Drop)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} DATABASE is not supported for a database of the Shared Catalog",
                drop->kind == ASTDropQuery::Kind::Detach ? "DETACH" : "TRUNCATE");
        if (!drop->table && drop->if_empty)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DROP IF EMPTY is not implemented for databases");
        return;
    }

    if (const auto * rename = query->as<ASTRenameQuery>())
    {
        if (rename->rename_if_cannot_exchange)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CREATE OR REPLACE and REPLACE cannot be executed as one change of the Shared Catalog");
        return;
    }
    if (const auto * alter = query->as<ASTAlterQuery>())
    {
        checkCatalogAlterIsSupported(*alter);
        return;
    }
    if (query->as<ASTUndropQuery>())
        return;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected query for the Shared Catalog: {}", sanitizeQueryForHistory(query));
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
    cleaner = std::make_unique<SharedCatalogCleaner>(global_context, connection, *fetcher);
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
    cleaner->startup();
    maintenance_thread = std::make_unique<ThreadFromGlobalPool>([this] { runMaintenance(); });
}

void SharedDatabaseCatalog::stop()
{
    is_stopping = true;
    stop_event.set();
    /// First, because the maintenance may be waiting for it.
    if (fetcher)
        fetcher->shutdown();
    if (cleaner)
        cleaner->shutdown();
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
    catalog->cleaner.reset();
    catalog->applier.reset();
    catalog->fetcher.reset();
    catalog->connection.reset();
    catalog->global_context.reset();
}

bool SharedDatabaseCatalog::isDatabaseEngineSupported(const String & engine_name)
{
    return isDatabaseEngineAllowedInSharedCatalog(engine_name);
}

bool SharedDatabaseCatalog::hasTablesOf(const DatabasePtr & database)
{
    /// Nobody else makes such objects, see registerDatabaseShared.
    return typeid_cast<const DatabaseShared *>(database.get()) != nullptr;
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
    const auto is_managed = [](const String & database_name, bool is_about_database)
    {
        const auto & database_catalog = DatabaseCatalog::instance();
        const auto database = database_name.empty() ? nullptr : database_catalog.tryGetDatabase(database_name);
        return database_catalog.isPublishedDatabase(database) && (is_about_database || hasTablesOf(database));
    };
    if (const auto * rename = query->as<ASTRenameQuery>())
    {
        const String current_database = context->getCurrentDatabase();
        const auto is_name_managed = [&](const String & name) { return is_managed(name.empty() ? current_database : name, rename->database); };
        /// A table can neither leave the catalog nor come into it by a RENAME. The new name of a database is only a name.
        return std::ranges::any_of(rename->getElements(), [&](const auto & element)
        {
            return is_name_managed(element.from.getDatabase()) || (!rename->database && is_name_managed(element.to.getDatabase()));
        }) && shouldReplicateQueryOfManagedDatabase(context, query);
    }
    const auto * query_with_table = dynamic_cast<const ASTQueryWithTableAndOutput *>(query.get());
    const bool is_about_database = query_with_table && query_with_table->getTable().empty();
    return is_managed(getDatabaseNameOfQuery(context, query), is_about_database) && shouldReplicateQueryOfManagedDatabase(context, query);
}

bool SharedDatabaseCatalog::shouldReplicateQueryOfManagedDatabase(const ContextPtr & context, const ASTPtr & query)
{
    if (!initialized() || context->getClientInfo().is_shared_catalog_internal)
        return false;

    if (const auto * alter = query->as<ASTAlterQuery>())
    {
        if (alter->alter_object == ASTAlterQuery::AlterObjectType::DATABASE || alter->on_local_group)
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
    if (const auto * create = query->as<ASTCreateQuery>())
        return !isCreateOrReplace(*create);   /// Every step of it changes the catalog by itself.
    return query->as<ASTRenameQuery>() || query->as<ASTUndropQuery>();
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

Int32 SharedDatabaseCatalog::readCurrentVersion() const
{
    const auto zookeeper = connection->session->get();
    zookeeper->sync(connection->session->getPaths().uuids());
    const auto versions = readCatalogVersions(zookeeper, connection->session->getPaths());
    fetcher->wake();
    return versions.version;
}

void SharedDatabaseCatalog::catchUp(const ContextPtr & context) const
{
    applier->waitForVersion(readCurrentVersion(), std::nullopt, context, /*hint=*/ "Nothing was changed by this query");
}

bool SharedDatabaseCatalog::sync(UInt64 timeout_ms, const ContextPtr & context) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::sync");
    return applier->tryWaitForVersion(readCurrentVersion(), timeout_ms, context);
}

SharedDatabaseCatalog::Published SharedDatabaseCatalog::lockPublished() const
{
    Published published;
    published.lock = std::shared_lock(applier->getPublishMutex());
    published.snapshot = getPublishedSharedCatalogSnapshot();
    published.state = applier->getPublishedTarget();
    return published;
}

CatalogObjectPtr SharedDatabaseCatalog::getDatabase(const Published & published, const UUID & uuid, const String & name)
{
    auto database = published.state->tryGet(uuid);
    if (!database || !database->record.isDatabase() || database->record.stage != CatalogObjectStage::Created)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuote(name));
    return database;
}

void SharedDatabaseCatalog::bindPlan(CatalogPlan & plan, const Published & published, const CatalogObjectPtr & database)
{
    plan.history_seq = std::min(plan.history_seq, published.state->versions.last_seq);
    plan.parents.push_back(*database);
}

void SharedDatabaseCatalog::addDependencies(CatalogPlan & plan, const Published & published) const
{
    const auto & snapshot = *published.snapshot;
    for (const auto & target : plan.targets)
    {
        const UUID database_uuid = target.after->parent_uuid;
        const QualifiedTableName table{getDatabase(published, database_uuid, toString(database_uuid))->record.name, target.after->name};
        const auto found = getDependenciesFromCreateQuery(
            global_context, table, parseCatalogDefinition(*target.after, table.database), table.database);
        auto dependencies = found.dependencies;
        if (found.mv_from_dependency)
            dependencies.insert(found.mv_from_dependency->getQualifiedName());
        for (const auto & dependency : dependencies)
        {
            const auto it = snapshot.names->databases.find(dependency.database);
            if (it == snapshot.names->databases.end())
                continue;   /// It is in a database of this server, or nowhere.
            const auto * dependency_object = snapshot.tryGetTable(it->second, dependency.table);
            if (!dependency_object)
                continue;
            plan.blockers.push_back(*dependency_object->object);
            if (it->second != database_uuid)
                plan.blockers.push_back(*snapshot.tryGet(it->second)->object);
        }
    }
}

void SharedDatabaseCatalog::waitForThisServer(const CommittedChange & change, const ContextPtr & context) const
{
    fetcher->wake();
    if (change.uuids.empty())
        applier->waitForVersion(change.version, std::nullopt, context);
    for (const auto & uuid : change.uuids)
        applier->waitForVersion(change.version, uuid, context);
}

BlockIO SharedDatabaseCatalog::finishQuery(
    Int32 version, const std::vector<UUID> & uuids, const ContextPtr & context, QueryFlags flags) const
{
    waitForThisServer({.version = version, .uuids = uuids}, context);
    /// A step of another query needs only this server.
    if (flags.internal && !flags.user_initiated)
        return {};
    return getSharedCatalogQueryStatus(connection, version, uuids, context);
}

BlockIO SharedDatabaseCatalog::tryExecuteDDLQuery(const ASTPtr & query, ContextPtr context, QueryFlags flags)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::tryExecuteDDLQuery");

#if defined(DEBUG_OR_SANITIZER_BUILD)
    chassert(DDLGuard::getNumberHeldByThisThread() == 0);
#endif

    /// Before anything else, so that the answer does not depend on the state of the catalog.
    checkQueryIsImplemented(query);
    checkCanExecuteDDLQueries(context);
    if (const auto * drop = query->as<ASTDropQuery>())
        return drop->table ? dropOrDetachTable(query, context, flags) : dropDatabase(query, context, flags);
    if (const auto * undrop = query->as<ASTUndropQuery>())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "UNDROP of {} is not executed by undropTable", backQuote(undrop->getTable()));
    if (query->as<ASTRenameQuery>())
        return rename(query, context, flags);
    if (const auto * alter = query->as<ASTAlterQuery>())
        return alter->alter_object == ASTAlterQuery::AlterObjectType::DATABASE
            ? alterDatabaseComment(query, context, flags) : alterTable(query, context, flags);
    const auto & create = query->as<const ASTCreateQuery &>();
    if (!create.table)
        return createDatabase(create, context, flags);
    return create.attach ? attachTable(query, context, flags) : createTable(query, context, flags);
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
    record.engine = query.storage && query.storage->engine ? query.storage->engine->name : DatabaseShared::ENGINE_NAME;
    record.create_query = makeDatabaseDefinition(query, object.identity.uuid);
    record.create_time = static_cast<UInt64>(std::time(nullptr));
    /// Every server has to make it, so a wrong definition must not get into the catalog.
    shutdownCheckedDatabase(applier->buildDatabase(object));

    CatalogPlan::Target target;
    target.uuid = object.identity.uuid;
    target.after = std::move(record);
    plan.targets.push_back(std::move(target));
    const auto result = connection->store->commit(std::move(plan));
    if (result.status == CatalogCommitResult::Status::NameExists)
        return std::nullopt;
    return std::pair{object.identity.uuid, result.version};
}

void SharedDatabaseCatalog::checkExternalDatabase(ASTCreateQuery & query, const ContextPtr & context, bool internal)
{
    /// The object is not used: every server makes its own one from the record, without the user and without waiting for the other system.
    auto check_context = Context::createCopy(context);
    /// So that it writes nothing on the disks of this server.
    check_context->getClientInfo().is_shared_catalog_internal = true;
    shutdownCheckedDatabase(
        DatabaseFactory::instance().get(query, /*metadata_path=*/ "", check_context, LoadingStrictnessLevel::CREATE, internal));
}

BlockIO SharedDatabaseCatalog::createDatabase(const ASTCreateQuery & query, const ContextPtr & context, QueryFlags flags)
{
    const auto definition = query.clone();
    auto & new_database = definition->as<ASTCreateQuery &>();
    if (new_database.storage && new_database.storage->engine && !hasDatabaseTablesInSharedCatalog(new_database.storage->engine->name))
        checkExternalDatabase(new_database, context, flags.internal);
    const auto committed = commitDatabase(new_database, makePlan(query.clone(), context));
    if (!committed)
    {
        if (!query.if_not_exists)
            throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists.", backQuote(query.getDatabase()));
        catchUp(context);
        return {};
    }
    return finishQuery(committed->second, {committed->first}, context, flags);
}

/// Of the table that the view `view_uuid` refreshes, if both are SharedMergeTree.
static ReplicaGroupSettings getGroupSettingsOfRefreshTarget(const UUID & view_uuid, const CatalogRecord & refresh_table)
{
    const auto snapshot = getPublishedSharedCatalogSnapshot();
    const auto * view = snapshot->tryGet(view_uuid);
    const auto * storage = view ? typeid_cast<const StorageMaterializedView *>(view->storage.get()) : nullptr;
    if (!storage || !isSharedMergeTreeEngine(refresh_table.engine))
        return {};
    const auto * target = snapshot->tryGetTable(refresh_table.parent_uuid, storage->getTargetTableId().table_name);
    return target && isSharedMergeTreeEngine(target->object->record.engine) ? target->object->record.group_settings : ReplicaGroupSettings{};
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
    if (ddl->refreshed_view)
    {
        if (!pending->objects.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The target of a refreshable materialized view without APPEND cannot be a table that has inner tables");
        record.main_uuid = *ddl->refreshed_view;
        record.inner_role = CatalogInnerRole::RefreshTmp;
    }
    else if (!pending->objects.empty())
    {
        record.main_uuid = pending->objects.front()->getUUID();
        record.inner_role = CatalogInnerRole::Target;
    }
    record.engine = getTableEngineName(create);
    record.create_query = getObjectDefinitionFromCreateQuery(create_query);
    record.create_time = static_cast<UInt64>(std::time(nullptr));
    if (record.inner_role == CatalogInnerRole::RefreshTmp)
    {
        /// The refresh writes into it as into the target: the definition may be readonly, but not for the group of this server.
        record.group_settings = getGroupSettingsOfRefreshTarget(*ddl->refreshed_view, record);
        checkReplicaGroupSettingsOfRefreshedTable(record, context);
    }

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
    const auto created = createAndPublishTable(query, context, flags);
    if (!created)
        return {};
    return finishQuery(created->version, created->uuids, context, flags);
}

std::optional<SharedDatabaseCatalog::CommittedChange> SharedDatabaseCatalog::createAndPublishTable(
    const ASTPtr & query, const ContextPtr & context, QueryFlags flags, bool is_replace_temp)
{
    const auto & create = query->as<const ASTCreateQuery &>();

    const auto pending = std::make_shared<CatalogPendingSet>();
    {
        const auto snapshot = getPublishedSharedCatalogSnapshot();
        const auto it = snapshot->names->databases.find(create.getDatabase());
        if (it == snapshot->names->databases.end())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuote(create.getDatabase()));
        pending->database = *snapshot->tryGet(it->second)->object;
    }

    try
    {
        auto ddl = std::make_shared<SharedCatalogDDL>();
        ddl->connection = connection;
        ddl->is_initial = true;
        ddl->pending = pending;
        ddl->refreshed_view = context->getParentTable();
        ddl->is_replace_temp = is_replace_temp;
        /// As the user, and as a new table: everything that is checked for a query of a user is checked.
        auto create_context = Context::createCopy(context);
        create_context->getClientInfo().is_shared_catalog_internal = true;
        create_context->setDDLOrOnClusterInternal(true);
        create_context->setSharedCatalogDDL(std::move(ddl));

        InterpreterCreateQuery interpreter(cloneNormalizedCreateQuery(query), create_context);
        interpreter.setInternal(flags.internal);
        interpreter.setIsRestoreFromBackup(flags.distributed_backup_restore);
        /// AS SELECT, POPULATE and CLONE AS: the table is filled before anybody can see it, and if that fails, there is no table.
        auto fill = interpreter.execute();
        if (fill.pipeline.initialized())
            fill.pipeline.setProcessListElement(context->getProcessListElementSafe());
        executeTrivialBlockIO(fill, create_context, /*with_interactive_cancel=*/ true);
    }
    catch (...)
    {
        giveUp(pending);
        throw;
    }
    /// The table exists already (IF NOT EXISTS), nothing was begun.
    if (pending->objects.empty())
        return std::nullopt;

    const auto uuids = pending->getUUIDs();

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
        return std::nullopt;
    }

    CommittedChange created{.version = *version, .uuids = uuids};
    waitForThisServer(created, context);
    return created;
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
        const auto published = lockPublished();
        bindPlan(plan, published, getDatabase(published, pending.database.identity.uuid, pending.database.record.name));
        addDependencies(plan, published);
        if (const auto view_uuid = context->getParentTable())
            bindRefreshedView(plan, published, *view_uuid);
    }

    /// Together with the ones of the refresh: whichever fails, the table must not be there.
    for (const auto & target : plan.targets)
        addCatalogInstanceChecks(plan.extra, *target.after);
    plan.on_extra_failed = [](size_t, Coordination::Error code)
    {
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "The table disappeared from Keeper while it was being created ({})", code);
    };
    addRefreshChecks(plan, context);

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
    setCommitted(pending.getUUIDs(), readCatalogVersions(zookeeper, connection->session->getPaths()).version);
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
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::recoverSession");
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

BlockIO SharedDatabaseCatalog::dropOrDetachTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    const auto & drop = query->as<const ASTDropQuery &>();
    const bool is_drop = drop.kind == ASTDropQuery::Kind::Drop;
    if (const auto view_uuid = context->getParentTable())
        return dropRefreshTable(query, context, *view_uuid);

    const String database_name = getDatabaseNameOfQuery(context, query);
    const String table_name = drop.getTable();
    const auto & settings = context->getSettingsRef();
    catchUp(context);

    /// The table that the interpreter has seen, if it says which one: another one may have got its name meanwhile.
    auto find_table = [&](const SharedCatalogSnapshot & snapshot) -> const SharedCatalogPublishedObject *
    {
        const auto database = snapshot.names->databases.find(database_name);
        const auto * table = database == snapshot.names->databases.end() ? nullptr : snapshot.tryGetTable(database->second, table_name);
        return table && (drop.uuid == UUIDHelpers::Nil || table->object->identity.uuid == drop.uuid) ? table : nullptr;
    };

    std::optional<UUID> checked_uuid;
    {
        /// Not with the lock, because it reads from Keeper. Only here, not on the other servers.
        const auto snapshot = getPublishedSharedCatalogSnapshot();
        if (const auto * table = find_table(*snapshot))
        {
            checked_uuid = table->object->identity.uuid;
            const auto * main_table = snapshot->tryGet(table->object->record.main_uuid);
            checkIsNotCatalogInnerTable(*table->object, main_table ? main_table->object : nullptr, is_drop ? "drop" : "detach");
            /// As InterpreterDropQuery: DROP DICTIONARY and DETACH DICTIONARY are always right for a dictionary.
            if (table->storage && !(table->storage->isDictionary() && drop.is_dictionary))
            {
                if (is_drop)
                    table->storage->checkTableCanBeDropped(context);
                else
                    table->storage->checkTableCanBeDetached();
            }
            /// The inner tables have the data of the group, and the limits are about them as well.
            if (is_drop)
                for (const auto & [_, inner] : snapshot->objects)
                    if (inner.storage && inner.object->record.main_uuid == *checked_uuid)
                        inner.storage->checkTableCanBeDropped(context);
        }
    }

    auto plan = makePlan(query, context);
    {
        const auto published = lockPublished();
        const auto * table = find_table(*published.snapshot);
        if (!table || table->object->identity.uuid != checked_uuid)
        {
            if (drop.if_exists)
                return {};
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} does not exist", backQuote(database_name), backQuote(table_name));
        }

        /// DETACH as well: it is always permanent here.
        const bool check_referential = settings[Setting::check_referential_table_dependencies];
        DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed(
            StorageID{database_name, table_name, *checked_uuid}, check_referential,
            !check_referential && settings[Setting::check_table_dependencies]);

        const auto now = static_cast<UInt64>(std::time(nullptr));
        plan.targets = is_drop ? makeCatalogDropTargets(*published.state, *checked_uuid, getDropDelaySeconds(drop.sync, context), now)
                               : makeCatalogDetachTargets(*published.state, *checked_uuid, now);
        bindPlan(plan, published, getDatabase(published, table->object->record.parent_uuid, database_name));
    }

    std::vector<UUID> uuids;
    for (const auto & target : plan.targets)
        uuids.push_back(target.uuid);
    if (is_drop)
        checkNoSnapshotLocks(uuids);
    const auto identity = plan.targets.front().before->identity;
    const auto version = connection->store->commit(std::move(plan)).version;

    if (drop.sync)
        waitForRelease(version, uuids, context);
    if (drop.sync && is_drop)
        waitForRemoval(identity, context);
    return finishQuery(version, /*uuids=*/ {}, context, flags);
}

BlockIO SharedDatabaseCatalog::dropDatabase(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    const auto & drop = query->as<const ASTDropQuery &>();
    const String database_name = drop.getDatabase();
    const auto & settings = context->getSettingsRef();

    for (size_t attempt = 0;; ++attempt)
    {
        catchUp(context);

        UUID database_uuid{};
        {
            const auto snapshot = getPublishedSharedCatalogSnapshot();
            const auto database = snapshot->names->databases.find(database_name);
            if (database == snapshot->names->databases.end())
            {
                if (drop.if_exists)
                    return {};
                throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuote(database_name));
            }
            database_uuid = database->second;
            /// As for a table. The dictionaries are always dropped with their database.
            if (const auto tables = snapshot->names->tables.find(database_uuid); tables != snapshot->names->tables.end())
            {
                for (const auto & [_, uuid] : tables->second)
                {
                    throwIfCatalogQueryIsCancelled(context, /*hint=*/ {});
                    if (const auto * table = snapshot->tryGet(uuid); table && table->storage && !table->storage->isDictionary())
                        table->storage->checkTableCanBeDropped(context);
                }
            }
        }

        auto plan = makePlan(query, context);
        std::vector<UUID> uuids;
        {
            const auto published = lockPublished();
            /// It may have been dropped by another query since the checks.
            const auto current = published.state->tryGet(database_uuid);
            if (drop.if_exists && (!current || !isCatalogObjectVisible(current->record, nullptr)))
                return {};
            (void)getDatabase(published, database_uuid, database_name);
            const bool check_referential = settings[Setting::check_referential_table_dependencies];
            for (const auto & [uuid, object] : published.state->objects)
            {
                const auto & record = object->record;
                if (record.isDatabase() || record.parent_uuid != database_uuid || record.isDropped())
                    continue;
                uuids.push_back(uuid);
                if (record.stage == CatalogObjectStage::Created)
                    DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed(
                        StorageID{database_name, record.name, uuid}, check_referential,
                        !check_referential && settings[Setting::check_table_dependencies], /*is_drop_database=*/ true);
            }
            plan.targets = makeCatalogDropTargets(
                *published.state, database_uuid, getDropDelaySeconds(drop.sync, context), static_cast<UInt64>(std::time(nullptr)));
            plan.history_seq = std::min(plan.history_seq, published.state->versions.last_seq);
        }
        checkNoSnapshotLocks(uuids);

        /// The records of the tables are changed when the time of the database is over (G23 design 5.8).
        const auto identity = plan.targets.front().before->identity;
        Int32 version = 0;
        try
        {
            version = connection->store->commit(std::move(plan)).version;
        }
        catch (const Exception & e)
        {
            /// DROP DATABASE IF EXISTS may race with another server dropping the same database.
            if (drop.if_exists && e.code() == ErrorCodes::ABORTED && attempt < 3)
                continue;
            throw;
        }
        if (drop.sync)
        {
            /// Only of the tables: the interpreter still holds the database, and nobody needs its UUID.
            waitForRelease(version, uuids, context);
            waitForRemoval(identity, context);
        }
        return finishQuery(version, /*uuids=*/ {}, context, flags);
    }
}

void SharedDatabaseCatalog::checkNoSnapshotLocks(const std::vector<UUID> & uuids) const
{
    if (const auto locked = findCatalogSnapshotLock(connection->session->get(), uuids))
        throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Table {} has live snapshot locks; unlock the snapshots before DROP", *locked);
}

UInt64 SharedDatabaseCatalog::getDropDelaySeconds(bool sync, const ContextPtr & context)
{
    return sync ? 0 : context->getSettingsRef()[Setting::database_shared_drop_table_delay_seconds].value;
}

UInt64 SharedDatabaseCatalog::getTemporaryTableDropDelaySeconds() const
{
    return global_context->getServerSettings()[ServerSetting::database_atomic_delay_before_drop_table_sec].value;
}

void SharedDatabaseCatalog::waitForRelease(Int32 version, const std::vector<UUID> & uuids, const ContextPtr & context) const
{
    fetcher->wake();
    applier->waitForVersion(version, std::nullopt, context);
    applier->waitForRelease(uuids, context, CATALOG_QUERY_IS_COMMITTED);
}

void SharedDatabaseCatalog::waitForRemoval(const RecordIdentity & object, const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    const Int64 timeout_seconds = settings[Setting::distributed_ddl_task_timeout];
    const Stopwatch watch;
    cleaner->wake();
    while (true)
    {
        const auto current = fetcher->getSnapshot().target->tryGet(object.uuid);
        if (!current || current->identity.czxid != object.czxid)
            return;
        if (is_stopping)
            throw Exception(ErrorCodes::ABORTED, "The server is shutting down. {}", CATALOG_QUERY_IS_COMMITTED);
        throwIfCatalogQueryIsCancelled(context, CATALOG_QUERY_IS_COMMITTED);
        if (timeout_seconds >= 0 && watch.elapsedSeconds() >= static_cast<double>(timeout_seconds))
            break;
        sleepForMilliseconds(REMOVAL_POLL_MS);
    }

    const auto output_mode = settings[Setting::distributed_ddl_output_mode].value;
    if (timeout_seconds == 0 || output_mode == DistributedDDLOutputMode::NEVER_THROW
        || output_mode == DistributedDDLOutputMode::NULL_STATUS_ON_TIMEOUT
        || output_mode == DistributedDDLOutputMode::NULL_STATUS_ON_TIMEOUT_ONLY_ACTIVE)
    {
        LOG_INFO(log, "Not waiting any longer for the removal of object {} (waited for {:.3f} seconds, distributed_ddl_task_timeout is {}), "
            "it goes on in the background", object.uuid, watch.elapsedSeconds(), timeout_seconds);
        return;
    }
    throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
        "{}. The data of object {} is not removed yet, it goes on in the background. Was waiting for {:.3f} seconds, which is longer than "
        "distributed_ddl_task_timeout", CATALOG_QUERY_IS_COMMITTED, object.uuid, watch.elapsedSeconds());
}

bool SharedDatabaseCatalog::isExecutedByEveryServer(const ContextPtr & context, const ASTPtr & query, bool can_wait) const
{
    /// CREATE OR REPLACE: every step of it is a change of the catalog.
    if (query->as<ASTCreateQuery>() || shouldReplicateQueryOfManagedDatabase(context, query))
        return false;
    const auto * query_with_table = dynamic_cast<const ASTQueryWithTableAndOutput *>(query.get());
    if (!query_with_table)
        return false;

    const StorageID table_id{getDatabaseNameOfQuery(context, query), query_with_table->getTable()};
    auto table = DatabaseCatalog::instance().tryGetTable(table_id, context);
    if (!table && can_wait)
    {
        /// Maybe another server has just created it.
        catchUp(context);
        table = DatabaseCatalog::instance().tryGetTable(table_id, context);
    }
    /// This server says what is wrong with it.
    if (!table)
        return false;
    /// The statements about the data of a materialized view are about its target.
    if (const auto * view = typeid_cast<const StorageMaterializedView *>(table.get()))
        if (auto target = view->tryGetTargetTable())
            table = std::move(target);

    /// The servers share the data and the parts of a SharedMergeTree table: once is enough, and every other one would repeat it. Only
    /// FREEZE makes and removes a copy that belongs to the server.
    const auto * alter = query->as<ASTAlterQuery>();
    return !table->isSharedStorage() || (alter && alter->isFreezeAlter());
}

bool SharedDatabaseCatalog::tryRemoveOnCluster(const ASTPtr & query, const ContextPtr & context)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::tryRemoveOnCluster");
    auto * query_on_cluster = dynamic_cast<ASTQueryWithOnCluster *>(query.get());
    if (!initialized() || context->getClientInfo().is_shared_catalog_internal || !query_on_cluster || query_on_cluster->cluster.empty())
        return false;

    const auto & catalog_instance = instance();
    const String & catalog_cluster = catalog_instance.getClusterName();
    const String cluster_name = context->getMacros()->expand(query_on_cluster->cluster);
    const auto * create = query->as<ASTCreateQuery>();
    const auto * rename = query->as<ASTRenameQuery>();
    const auto * query_with_table = dynamic_cast<const ASTQueryWithTableAndOutput *>(query.get());
    const bool is_about_database = rename ? rename->database : query_with_table && query_with_table->getTable().empty();

    auto find_databases = [&]
    {
        std::vector<CatalogNamedDatabase> databases;
        if (create && !create->table)
        {
            /// It does not exist yet.
            const bool is_managed = !create->attach && shouldCreateDatabase(context, *create);
            databases.push_back({create->getDatabase(), is_managed ? CatalogDatabaseOwner::Catalog : CatalogDatabaseOwner::Other});
            return databases;
        }
        const auto & database_catalog = DatabaseCatalog::instance();
        for (const auto & name : getDatabasesOfOnClusterQuery(query, context->getCurrentDatabase()))
        {
            const auto database = database_catalog.tryGetDatabase(name);
            /// The database is in the catalog, but its tables may be in another system (MySQL and others).
            const bool is_of_catalog = database_catalog.isPublishedDatabase(database) && (is_about_database || hasTablesOf(database));
            databases.push_back({name, !database ? CatalogDatabaseOwner::Missing
                : (is_of_catalog ? CatalogDatabaseOwner::Catalog : CatalogDatabaseOwner::Other)});
        }
        return databases;
    };
    auto find_missing = [](const std::vector<CatalogNamedDatabase> & databases)
    {
        return std::ranges::find(databases, CatalogDatabaseOwner::Missing, &CatalogNamedDatabase::owner);
    };

    auto databases = find_databases();
    if (isClusterOfCatalog(cluster_name, catalog_cluster) && find_missing(databases) != databases.end())
    {
        /// Maybe another server has just created it.
        catalog_instance.catchUp(context);
        databases = find_databases();
        if (const auto missing = find_missing(databases); create && missing != databases.end())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuote(missing->name));
    }
    /// What works with the data of every server has to be sent to all of them, and to any cluster.
    if (!is_about_database && std::ranges::contains(databases, CatalogDatabaseOwner::Catalog, &CatalogNamedDatabase::owner)
        && catalog_instance.isExecutedByEveryServer(context, query, /*can_wait=*/ isClusterOfCatalog(cluster_name, catalog_cluster)))
        return false;
    if (!shouldRemoveOnCluster(cluster_name, catalog_cluster, databases))
        return false;
    query_on_cluster->cluster.clear();
    return true;
}

BlockIO SharedDatabaseCatalog::alterTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    static constexpr auto nothing_changed = "Nothing was changed by this query";
    const auto & alter = query->as<const ASTAlterQuery &>();
    if (alter.on_local_group)
        return alterTableReplicaGroupSettings(query, context, flags);
    const String database_name = getDatabaseNameOfQuery(context, query);
    const String table_name = alter.getTable();
    catchUp(context);

    auto find_table = [&]
    {
        const auto snapshot = getPublishedSharedCatalogSnapshot();
        const auto database = snapshot->names->databases.find(database_name);
        const auto * table = database == snapshot->names->databases.end() ? nullptr : snapshot->tryGetTable(database->second, table_name);
        if (!table)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Could not find table: {}", table_name);
        if (!table->storage)
            throw makeUnavailableTableException(*table, database_name);
        return table->object;
    };
    auto table = find_table();
    if (table->record.engine == "Alias")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "ALTER through alias is not supported in a Shared database. Execute the ALTER directly on the target table of {}.{}",
            backQuote(database_name), backQuote(table_name));
    /// The new definition is made from the metadata in memory, so the last one must be applied already. Whoever changes the table after that
    /// changes the version of its record, and the commit fails.
    applier->waitForVersion(/*version=*/ 0, table->identity.uuid, context, nothing_changed);
    table = find_table();

    auto make_plan = [&](CatalogRecord new_record)
    {
        auto plan = makePlan(query, context);
        const auto published = lockPublished();
        const QualifiedTableName name{database_name, table_name};
        const auto definition = parseCatalogDefinition(new_record, database_name);
        DatabaseCatalog::instance().checkTableCanBeAddedWithNoCyclicDependencies(name,
            getDependenciesFromCreateQuery(global_context, name, definition, database_name).dependencies,
            getLoadingDependenciesFromCreateQuery(global_context, name, definition));

        CatalogPlan::Target target;
        target.uuid = table->identity.uuid;
        target.before = *table;
        target.after = std::move(new_record);
        plan.targets.push_back(std::move(target));
        bindPlan(plan, published, getDatabase(published, table->record.parent_uuid, database_name));
        addDependencies(plan, published);
        return plan;
    };
    const auto table_alter = std::make_shared<CatalogTableAlter>(
        connection->store, connection->session->getPaths().uuids(), *table, database_name, make_plan);
    {
        auto ddl = std::make_shared<SharedCatalogDDL>();
        ddl->connection = connection;
        ddl->is_initial = true;
        ddl->table_alter = table_alter;
        /// As createTable: as the user, with all checks of a query of a user.
        auto alter_context = Context::createCopy(context);
        alter_context->getClientInfo().is_shared_catalog_internal = true;
        alter_context->setDDLOrOnClusterInternal(true);
        alter_context->setSharedCatalogDDL(std::move(ddl));
        try
        {
            /// Waits for the structure and the data by `alter_sync` and `mutations_sync`, which is not what finishQuery waits for: an ALTER with a
            /// long mutation must not hold the other queries of the catalog.
            InterpreterAlterQuery(query->clone(), alter_context).execute();
        }
        catch (Exception & e)
        {
            if (table_alter->getCommittedVersion())
            {
                fetcher->wake();
                e.addMessage(String(CATALOG_QUERY_IS_COMMITTED));
            }
            throw;
        }
    }
    const auto version = table_alter->getCommittedVersion();
    if (!version)
        return {};
    return finishQuery(*version, {table->identity.uuid}, context, flags);
}

BlockIO SharedDatabaseCatalog::alterTableReplicaGroupSettings(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    static constexpr size_t max_attempts = 5;
    const auto & alter = query->as<const ASTAlterQuery &>();
    checkReplicaGroupSettingsAlterSyntax(alter);
    const String & group = connection->settings.replica_group;
    checkReplicaGroupName(group);
    const String database_name = getDatabaseNameOfQuery(context, query);
    const String table_name = alter.getTable();

    /// Known after the first attempt: the next ones are about the same table, whatever has the name then.
    UUID uuid{};
    for (size_t attempt = 1;; ++attempt)
    {
        catchUp(context);
        auto plan = makePlan(query, context);
        {
            const auto published = lockPublished();
            const auto & snapshot = *published.snapshot;
            const auto database = snapshot.names->databases.find(database_name);
            const SharedCatalogPublishedObject * table = nullptr;
            if (uuid != UUIDHelpers::Nil)
                table = snapshot.tryGet(uuid);
            else if (database != snapshot.names->databases.end())
                table = snapshot.tryGetTable(database->second, table_name);
            if (!table)
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "Could not find table: {}", table_name);
            /// The table itself is not needed: maybe it does not work just because of these settings.
            const auto & object = *table->object;
            uuid = object.identity.uuid;
            auto new_record = alterReplicaGroupSettings(object.record, group, alter, context);
            if (!new_record)
                return {};

            CatalogPlan::Target target;
            target.uuid = uuid;
            target.before = object;
            target.after = std::move(new_record);
            plan.targets.push_back(std::move(target));
            bindPlan(plan, published, getDatabase(published, object.record.parent_uuid, database_name));
        }

        Int32 version = 0;
        try
        {
            version = connection->store->commit(std::move(plan)).version;
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::ABORTED)
                throw;
            if (attempt == max_attempts)
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "The settings of table {} for the replica group were not changed after {} attempts. You can retry this error. The last one: {}",
                    table_name, attempt, e.message());
            LOG_DEBUG(log, "ALTER ... ON LOCAL GROUP of table {} is tried again: {}", uuid, e.message());
            continue;
        }
        return finishQuery(version, {uuid}, context, flags);
    }
}

BlockIO SharedDatabaseCatalog::alterDatabaseComment(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    const auto & alter = query->as<const ASTAlterQuery &>();
    const String database_name = alter.getDatabase();
    catchUp(context);

    auto plan = makePlan(query, context);
    UUID uuid;
    {
        const auto published = lockPublished();
        const auto it = published.snapshot->names->databases.find(database_name);
        uuid = it == published.snapshot->names->databases.end() ? UUIDHelpers::Nil : it->second;
        const auto database = getDatabase(published, uuid, database_name);

        const auto definition = parseCatalogDefinition(database->record, database_name);
        auto & create = definition->as<ASTCreateQuery &>();
        /// They are only about the comment, see checkCatalogAlterIsSupported. The last one stays.
        for (const auto & child : alter.command_list->children)
            create.set(create.comment, make_intrusive<ASTLiteral>(AlterCommand::parse(child->as<ASTAlterCommand>())->comment.value()));

        CatalogPlan::Target target;
        target.uuid = uuid;
        target.before = *database;
        target.after = database->record;
        target.after->create_query = makeDatabaseDefinition(create, uuid);
        plan.targets.push_back(std::move(target));
        plan.history_seq = std::min(plan.history_seq, published.state->versions.last_seq);
    }
    const auto version = connection->store->commit(std::move(plan)).version;
    return finishQuery(version, {uuid}, context, flags);
}

BlockIO SharedDatabaseCatalog::rename(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    const auto & rename_query = query->as<const ASTRenameQuery &>();
    if (const auto view_uuid = context->getParentTable())
        return exchangeRefreshTable(query, context, *view_uuid);

    const String current_database = context->getCurrentDatabase();
    catchUp(context);
    checkRenameIsWithinCatalog(rename_query, current_database);

    std::optional<Int32> version;
    std::vector<UUID> uuids;
    /// One after another, as in the other databases: if one fails, the ones before it are renamed already.
    for (const auto & element : rename_query.getElements())
    {
        if (rename_query.database)
        {
            if (const auto renamed = renameDatabase(query, context, element.from.getDatabase(), element.to.getDatabase(), element.if_exists))
            {
                uuids.push_back(renamed->first);
                version = renamed->second;
            }
            continue;
        }
        auto get_id = [&](const ASTRenameQuery::Table & table)
        {
            const String database_name = table.getDatabase();
            return StorageID{database_name.empty() ? current_database : database_name, table.getTable()};
        };
        const RenamedTables names{
            .from = get_id(element.from), .to = get_id(element.to), .is_exchange = rename_query.exchange,
            .is_dictionary = rename_query.dictionary, .if_exists = element.if_exists};
        if (const auto renamed = renameTable(query, context, names, uuids))
            version = renamed;
    }
    if (!version)
        return {};
    /// The same table may be renamed several times by one query.
    ::sort(uuids.begin(), uuids.end());
    uuids.erase(std::unique(uuids.begin(), uuids.end()), uuids.end());
    return finishQuery(*version, uuids, context, flags);
}

void SharedDatabaseCatalog::checkRenameIsWithinCatalog(const ASTRenameQuery & query, const String & current_database)
{
    const auto snapshot = getPublishedSharedCatalogSnapshot();
    auto check = [&](const String & name)
    {
        const String & database_name = name.empty() ? current_database : name;
        const auto it = snapshot->names->databases.find(database_name);
        /// Of a database that is nowhere the element itself says so, and it may have IF EXISTS.
        const bool is_other = it == snapshot->names->databases.end()
            ? DatabaseCatalog::instance().tryGetDatabase(database_name) != nullptr
            : !query.database && !snapshot->names->tables.contains(it->second);
        if (is_other)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "One RENAME cannot change the Shared Catalog together with something else: the {} {} not in it",
                query.database ? "database " + backQuote(database_name) : "tables of database " + backQuote(database_name),
                query.database ? "is" : "are");
    };
    for (const auto & element : query.getElements())
    {
        check(element.from.getDatabase());
        if (!query.database)
            check(element.to.getDatabase());
    }
}

std::optional<Int32> SharedDatabaseCatalog::renameTable(
    const ASTPtr & query, const ContextPtr & context, const RenamedTables & names, std::vector<UUID> & uuids)
{
    const auto & from = names.from;
    const auto & to = names.to;
    const auto & settings = context->getSettingsRef();
    catchUp(context);

    auto plan = makePlan(query, context);
    {
        const auto published = lockPublished();
        const auto & snapshot = *published.snapshot;
        auto find_database = [&](const String & name)
        {
            const auto it = snapshot.names->databases.find(name);
            if (it == snapshot.names->databases.end() && DatabaseCatalog::instance().tryGetDatabase(name))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Moving tables between databases of different engines is not supported: database {} is not in the Shared Catalog", backQuote(name));
            auto database = getDatabase(published, it == snapshot.names->databases.end() ? UUIDHelpers::Nil : it->second, name);
            if (!hasDatabaseTablesInSharedCatalog(database->record.engine))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Moving tables between databases of different engines is not supported: database {} has engine {}",
                    backQuote(name), database->record.engine);
            return database;
        };
        const auto from_database = find_database(from.database_name);
        const auto to_database = find_database(to.database_name);

        const auto * table = snapshot.tryGetTable(from_database->identity.uuid, from.table_name);
        const auto * other = snapshot.tryGetTable(to_database->identity.uuid, to.table_name);
        if (names.replaced_uuid && (other ? other->object->identity.uuid : UUIDHelpers::Nil) != *names.replaced_uuid)
            throw Exception(ErrorCodes::ABORTED, "Table {} was replaced by a concurrent query. You can retry this error", to.getNameForLogs());
        const bool is_exchange = names.is_exchange || (names.rename_if_cannot_exchange && other);
        const std::string_view what = is_exchange ? "exchange" : "rename";
        if (!table && names.if_exists)
            return std::nullopt;
        if (!table || (is_exchange && !other))
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", (table ? to : from).getNameForLogs());
        if (is_exchange && table == other)
            return std::nullopt;
        if (!is_exchange && other)
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} already exists", to.getNameForLogs());

        auto check = [&](const SharedCatalogPublishedObject & object, const StorageID & new_name)
        {
            const auto & record = object.object->record;
            const auto * main_object = snapshot.tryGet(record.main_uuid);
            checkIsNotCatalogInnerTable(*object.object, main_object ? main_object->object : nullptr, what);
            /// As DatabaseAtomic::renameTable.
            if (names.is_dictionary && record.engine != "Dictionary")
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "Use RENAME/EXCHANGE TABLE (instead of RENAME/EXCHANGE DICTIONARY) for tables");
            if (object.storage)
                object.storage->checkTableCanBeRenamed(StorageID{new_name.database_name, new_name.table_name, object.object->identity.uuid});
        };
        check(*table, to);
        if (is_exchange)
            check(*other, from);

        /// As InterpreterRenameQuery::executeToTables.
        auto & database_catalog = DatabaseCatalog::instance();
        if (is_exchange)
            database_catalog.checkTablesCanBeExchangedWithNoCyclicDependencies(from, to);
        else
        {
            database_catalog.checkTableCanBeRenamedWithNoCyclicDependencies(from, to);
            const bool check_referential = settings[Setting::check_referential_table_dependencies];
            database_catalog.checkTableCanBeRemovedOrRenamed(
                from, check_referential, !check_referential && settings[Setting::check_table_dependencies]);
        }

        const UUID table_uuid = table->object->identity.uuid;
        plan.targets = is_exchange
            ? makeCatalogExchangeTargets(*published.state, table_uuid, other->object->identity.uuid)
            : makeCatalogRenameTargets(*published.state, table_uuid, to_database->identity.uuid, to.table_name);
        bindPlan(plan, published, to_database);
        if (from_database->identity.uuid != to_database->identity.uuid)
        {
            bindPlan(plan, published, from_database);
            /// What was in the same database with the table may be in another one now, and DROP DATABASE must see that.
            addDependencies(plan, published);
        }
    }

    for (const auto & target : plan.targets)
        uuids.push_back(target.uuid);
    const auto result = connection->store->commit(std::move(plan));
    if (result.status == CatalogCommitResult::Status::NameExists)
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} or one of its inner tables already exists", to.getNameForLogs());
    /// The query itself must find the tables by their new names (InterpreterRenameQuery).
    if (context->hasQueryContext())
        for (const auto & id : {from, to})
            context->getQueryContext()->dropStorageCacheEntry(id);
    return result.version;
}

std::optional<std::pair<UUID, Int32>> SharedDatabaseCatalog::renameDatabase(
    const ASTPtr & query, const ContextPtr & context, const String & old_name, const String & new_name, bool if_exists)
{
    const auto & settings = context->getSettingsRef();
    catchUp(context);

    auto plan = makePlan(query, context);
    UUID uuid;
    {
        const auto published = lockPublished();
        const auto & snapshot = *published.snapshot;
        const auto it = snapshot.names->databases.find(old_name);
        if (it == snapshot.names->databases.end() && if_exists)
            return std::nullopt;
        uuid = it == snapshot.names->databases.end() ? UUIDHelpers::Nil : it->second;
        const auto database = getDatabase(published, uuid, old_name);
        /// As IDatabase::renameDatabase: their objects cannot get another name.
        if (!hasDatabaseTablesInSharedCatalog(database->record.engine))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{}: RENAME DATABASE is not supported", database->record.engine);
        /// Also a database that only this server has. Another server that has one shows the catalog's as broken.
        if (DatabaseCatalog::instance().isDatabaseExist(new_name))
            throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists", backQuote(new_name));

        /// As DatabaseAtomic::renameDatabase.
        const bool check_referential = settings[Setting::check_referential_table_dependencies];
        for (const auto & [table_name, table_uuid] : snapshot.names->tables.at(uuid))
        {
            DatabaseCatalog::instance().checkTableCanBeRemovedOrRenamed(
                StorageID{old_name, table_name, table_uuid}, check_referential,
                !check_referential && settings[Setting::check_table_dependencies]);
            if (const auto * table = snapshot.tryGet(table_uuid); table && table->storage)
                table->storage->checkTableCanBeRenamed(StorageID{new_name, table_name, table_uuid});
        }

        /// The tables know their database by its UUID.
        CatalogPlan::Target target;
        target.uuid = uuid;
        target.before = *database;
        target.after = database->record;
        target.after->name = new_name;
        plan.targets.push_back(std::move(target));
        plan.history_seq = std::min(plan.history_seq, published.state->versions.last_seq);
    }
    const auto result = connection->store->commit(std::move(plan));
    if (result.status == CatalogCommitResult::Status::NameExists)
        throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists", backQuote(new_name));
    return std::pair{uuid, result.version};
}

BlockIO SharedDatabaseCatalog::attachTable(const ASTPtr & query, const ContextPtr & context, QueryFlags flags)
{
    const auto & create = query->as<const ASTCreateQuery &>();
    const String database_name = getDatabaseNameOfQuery(context, query);
    const String table_name = create.getTable();
    catchUp(context);

    auto plan = makePlan(query, context);
    {
        const auto published = lockPublished();
        const auto it = published.snapshot->names->databases.find(database_name);
        const auto database = getDatabase(published, it == published.snapshot->names->databases.end() ? UUIDHelpers::Nil : it->second, database_name);
        const UUID database_uuid = database->identity.uuid;
        if (published.snapshot->tryGetTable(database_uuid, table_name))
        {
            if (create.if_not_exists)
                return {};
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {}.{} already exists", backQuote(database_name), backQuote(table_name));
        }
        const auto table = findDetachedCatalogTable(*published.state, database_uuid, table_name);
        if (!table)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "There is no detached table {}.{}", backQuote(database_name), backQuote(table_name));

        /// As InterpreterCreateQuery::createTable.
        const bool is_dictionary = table->record.engine == "Dictionary";
        if (is_dictionary != create.is_dictionary)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot ATTACH {} {}.{}, it is a {}",
                create.is_dictionary ? "DICTIONARY" : "TABLE", backQuote(database_name), backQuote(table_name),
                is_dictionary ? "Dictionary" : "Table");

        plan.targets = makeCatalogAttachTargets(*published.state, table->identity.uuid);
        bindPlan(plan, published, database);
        addDependencies(plan, published);
    }
    return restoreTables(std::move(plan), context, flags);
}

BlockIO SharedDatabaseCatalog::undropTable(
    const UUID & database_uuid, const String & table_name, const UUID & table_uuid, ContextPtr context)
{
    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::undropTable");
#if defined(DEBUG_OR_SANITIZER_BUILD)
    chassert(DDLGuard::getNumberHeldByThisThread() == 0);
#endif
    checkCanExecuteDDLQueries(context);
    catchUp(context);

    auto check_name_is_free = [&](const Published & published, const String & database_name)
    {
        if (published.snapshot->tryGetTable(database_uuid, table_name))
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS,
                "Cannot undrop table, {}.{} already exists", backQuote(database_name), backQuote(table_name));
    };

    std::vector<CatalogObjectPtr> candidates;
    {
        const auto published = lockPublished();
        check_name_is_free(published, getDatabase(published, database_uuid, toString(database_uuid))->record.name);
        if (table_uuid == UUIDHelpers::Nil)
            candidates = findCatalogUndropCandidates(*published.state, database_uuid, table_name);
    }

    /// Without the lock, because Keeper is asked. If one of them is dropped or changed after that, the commit fails or it does not matter.
    UUID uuid = table_uuid;
    if (uuid == UUIDHelpers::Nil)
    {
        Strings nodes;
        for (const auto & candidate : candidates)
            nodes.push_back(connection->session->getPaths().object(candidate->identity.uuid));
        std::vector<std::optional<Coordination::Stat>> stats;
        if (!nodes.empty())
        {
            auto records = connection->session->get()->exists(nodes);
            for (size_t i = 0; i < nodes.size(); ++i)
            {
                if (records[i].error != Coordination::Error::ZOK && records[i].error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(records[i].error, nodes[i]);
                stats.push_back(records[i].error == Coordination::Error::ZOK ? std::optional(records[i].stat) : std::nullopt);
            }
        }
        const auto last = chooseCatalogUndropCandidate(candidates, stats);
        if (!last)
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "Table {} is being dropped, has been dropped, or the database engine does not support UNDROP", backQuote(table_name));
        uuid = *last;
    }

    auto undrop = make_intrusive<ASTUndropQuery>();
    CatalogPlan plan;
    {
        const auto published = lockPublished();
        const auto database = getDatabase(published, database_uuid, toString(database_uuid));
        check_name_is_free(published, database->record.name);
        undrop->setDatabase(database->record.name);
        undrop->setTable(table_name);
        undrop->uuid = uuid;
        plan = makePlan(undrop, context);
        plan.targets = makeCatalogUndropTargets(*published.state, database_uuid, table_name, uuid);
        bindPlan(plan, published, database);
        addDependencies(plan, published);
    }
    return restoreTables(std::move(plan), context, /*flags=*/ {});
}

BlockIO SharedDatabaseCatalog::restoreTables(CatalogPlan plan, const ContextPtr & context, QueryFlags flags)
{
    std::vector<UUID> uuids;
    for (const auto & target : plan.targets)
        uuids.push_back(target.uuid);

    /// Without this check the query would be committed, and then wait for the queries that use the old table.
    if (applier->isReleasing(uuids))
    {
        if (!context->getSettingsRef()[Setting::database_atomic_wait_for_drop_and_detach_synchronously])
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Cannot attach table with UUID {}, "
                "because it was detached but still used by some query. Retry later.", uuids.front());
        applier->waitForRelease(uuids, context, /*hint=*/ "Nothing was changed by this query");
    }

    const String table_name = backQuote(plan.parents.front().record.name) + "." + backQuote(plan.targets.front().after->name);
    const auto result = connection->store->commit(std::move(plan));
    if (result.status == CatalogCommitResult::Status::NameExists)
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} or one of its inner tables already exists", table_name);
    return finishQuery(result.version, uuids, context, flags);
}

std::optional<SharedDatabaseCatalog::UnavailableTable> SharedDatabaseCatalog::tryGetUnavailableTable(const StorageID & table_id)
{
    const auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
    if (!snapshot)
        return std::nullopt;
    const auto database = snapshot->names->databases.find(table_id.database_name);
    const auto * table = database == snapshot->names->databases.end() ? nullptr : snapshot->tryGetTable(database->second, table_id.table_name);
    if (!table || table->storage)
        return std::nullopt;
    const auto & engine = table->object->record.engine;
    return UnavailableTable{
        .uuid = table->object->identity.uuid, .is_view = engine == "View" || engine == "MaterializedView",
        .is_dictionary = engine == "Dictionary"};
}

std::vector<CatalogDroppedTable> SharedDatabaseCatalog::getDroppedTables() const
{
    const auto target = fetcher->getSnapshot().target;
    return target ? listCatalogDroppedTables(*target) : std::vector<CatalogDroppedTable>{};
}

UInt64 SharedDatabaseCatalog::alterDatabase(const UUID &, const ASTPtr &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "A database of the Shared Catalog is altered outside of a query of the catalog");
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

CatalogWaitResult SharedDatabaseCatalog::waitForReplicas(
    const ContextPtr & context, const Cluster & catalog_cluster, UInt64 timeout_ms, CatalogWaitMode mode) const
{
    const auto state = context->getSharedCatalogQueryWaitState();
    const auto required = state ? state->getRequired() : std::nullopt;
    if (!required)
        return {};

    auto component_guard = Coordination::setCurrentComponent("SharedDatabaseCatalog::waitForReplicas");
    /// This server has everything that the query has found in it, whether the others know that already or not.
    const String & own_name = connection->settings.replica_name;
    CatalogWaitResult result;
    Strings names;
    for (const auto & shard : catalog_cluster.getShardsAddresses())
        for (const auto & address : shard)
            if (address.database_replica_name == own_name)
                result.ready.insert(own_name);
            else
                names.push_back(address.database_replica_name);
    if (names.empty())
        return result;

    const auto check_interrupted = [&] { throwIfCatalogWaitIsInterrupted(context); };
    const auto read = [&](const Strings & replicas, const CatalogWaitTime & until)
    {
        return readCatalogReplicaStates(*connection->session, replicas, required->uuids, until, check_interrupted);
    };
    result.merge(waitForCatalogReplicas(names, *required, state->beginWait(timeout_ms), mode, read, check_interrupted));
    return result;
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

std::optional<String> SharedDatabaseCatalog::tryGetKeeperPathOfTable(const UUID & table_uuid)
{
    const auto snapshot = DatabaseCatalog::instance().getSharedCatalogSnapshot();
    const auto * table = snapshot ? snapshot->tryGet(table_uuid) : nullptr;
    const auto * instance = table && table->object->record.instance
        ? std::get_if<SharedMergeTreeInstance>(&*table->object->record.instance) : nullptr;
    return instance ? std::make_optional(instance->zookeeper_path) : std::nullopt;
}

}
