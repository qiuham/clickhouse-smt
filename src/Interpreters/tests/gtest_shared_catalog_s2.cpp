#include <gtest/gtest.h>

#include <Core/ServerUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DatabaseShared.h>
#include <Databases/registerDatabases.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalogApplier.h>
#include <Interpreters/SharedCatalogCluster.h>
#include <Interpreters/SharedCatalogDDL.h>
#include <Interpreters/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalogStartup.h>
#include <Interpreters/SharedCatalogStateFetcher.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ConstraintsDescription.h>
#include <Storages/MemorySettings.h>
#include <Storages/StorageMemory.h>
#include <Storages/registerStorages.h>
#include <Storages/SharedMergeTree/SharedCatalogTable.h>
#include <Storages/TableZnodeInfo.h>
#include <Common/Exception.h>
#include <Common/Macros.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Common/typeid_cast.h>

#include <boost/smart_ptr/weak_ptr.hpp>
#include <base/sleep.h>

#include <Poco/Timespan.h>
#include <Poco/Util/MapConfiguration.h>

#include <atomic>
#include <functional>
#include <map>
#include <set>
#include <thread>
#include <vector>

using namespace DB;

namespace DB::MemorySetting
{
    extern const MemorySettingsUInt64 max_rows_to_keep;
    extern const MemorySettingsUInt64 min_rows_to_keep;
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int ASYNC_LOAD_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SETTING_CONSTRAINT_VIOLATION;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int TABLE_UUID_MISMATCH;
    extern const int UNFINISHED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
}

namespace
{

/// Every test has UUIDs of its own: DatabaseCatalog is one for all.
UUID makeUUID(UInt64 test, UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x2222'0000 + test;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

template <typename Function>
int getErrorCode(Function && function)
{
    try
    {
        function();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

ASTPtr parseCreate(const String & query)
{
    ParserCreateQuery parser;
    return parseQuery(parser, query, 0, 0, 0);
}

int checkEngine(const String & query)
{
    return getErrorCode([&] { checkTableIsAllowedInSharedDatabase(parseCreate(query)->as<const ASTCreateQuery &>()); });
}

CatalogObjectPtr makeDatabase(const UUID & uuid, const String & name, Int32 version = 0)
{
    CatalogObject object;
    object.identity = {.uuid = uuid, .czxid = 5, .version = version};
    object.record.kind = CatalogObjectKind::Database;
    object.record.stage = CatalogObjectStage::Created;
    object.record.name = name;
    object.record.engine = "Shared";
    object.record.create_query = "ATTACH DATABASE _ UUID '" + toString(uuid) + "' ENGINE = Shared";
    object.record.operation_id = makeUUID(0, 1);
    return std::make_shared<const CatalogObject>(std::move(object));
}

CatalogObjectPtr makeTable(
    const UUID & uuid, const String & name, const UUID & parent, const String & columns = "x UInt8", const String & engine = "Memory",
    Int32 version = 1)
{
    CatalogObject object;
    object.identity = {.uuid = uuid, .czxid = 6, .version = version};
    object.record.stage = CatalogObjectStage::Created;
    object.record.name = name;
    object.record.parent_uuid = parent;
    object.record.engine = engine;
    object.record.create_query = "ATTACH TABLE _ UUID '" + toString(uuid) + "' (" + columns + ") ENGINE = " + engine;
    object.record.operation_id = makeUUID(0, 1);
    return std::make_shared<const CatalogObject>(std::move(object));
}

StoragePtr makeStorage(const UUID & uuid, const String & database, const String & name)
{
    ColumnsDescription columns;
    columns.add(ColumnDescription("x", std::make_shared<DataTypeUInt8>()));
    return std::make_shared<StorageMemory>(
        StorageID(database, name, uuid), std::move(columns), ConstraintsDescription{}, String{}, MemorySettings{});
}

UUIDReservation reserve(const UUID & uuid)
{
    return std::make_shared<TemporaryLockForUUIDDirectory>(uuid);
}

SharedCatalogDiff::Dependencies noDependencies(const CatalogRecord &, const QualifiedTableName & table)
{
    SharedCatalogDiff::Dependencies result;
    result.table = table;
    return result;
}

/// Publishes the slots as the applier does.
void publish(const CatalogLocalSlots & slots, Int32 version, const GetCatalogDependencies & get_dependencies = noDependencies)
{
    auto & catalog = DatabaseCatalog::instance();
    const auto old_snapshot = catalog.getSharedCatalogSnapshot();
    auto snapshot = makeSharedCatalogSnapshot(slots, {.version = version, .first_seq = 0, .last_seq = version - 1}, version);
    const auto diff = makeSharedCatalogDiff(old_snapshot, *snapshot, get_dependencies);
    ASSERT_FALSE(catalog.publishSharedCatalog(diff, std::move(snapshot)));
}

bool waitFor(const std::function<bool()> & condition)
{
    for (size_t i = 0; i < 200; ++i)
    {
        if (condition())
            return true;
        sleepForMilliseconds(50);
    }
    return false;
}

}

TEST(SharedCatalogS2, Engines)
{
    tryRegisterFunctions();
    for (const auto * engine : {"SharedMergeTree", "SharedReplacingMergeTree", "SharedCoalescingMergeTree", "Null", "Memory", "Kafka", "S3"})
        EXPECT_TRUE(isTableEngineAllowedInSharedDatabase(engine)) << engine;
    for (const auto * engine : {"MergeTree", "ReplicatedMergeTree", "SharedSet", "SharedFooMergeTree", "Shared", "MergeTreeShared", "Buffer",
             "Distributed", "Remote", "RabbitMQ", "NATS", "KeeperMap", "S3Queue", "IcebergS3", "DeltaLake", "Log", "File", "Join", "", "memory"})
        EXPECT_FALSE(isTableEngineAllowedInSharedDatabase(engine)) << engine;

    EXPECT_EQ(checkEngine("CREATE TABLE t (x UInt8) ENGINE = SharedMergeTree ORDER BY x"), 0);
    EXPECT_EQ(checkEngine("CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x"), ErrorCodes::SUPPORT_IS_DISABLED);
    EXPECT_EQ(checkEngine("CREATE TABLE t (x UInt8) AS s3('http://h/b/f.csv')"), 0);
    EXPECT_EQ(checkEngine("CREATE TABLE t (x UInt8) AS S3('http://h/b/f.csv')"), 0);
    EXPECT_EQ(checkEngine("CREATE TABLE t (x UInt8) AS remote('h', 'd', 't')"), ErrorCodes::SUPPORT_IS_DISABLED);
    EXPECT_EQ(checkEngine("CREATE TABLE t (x UInt8) ENGINE = Kafka('b', 't', 'g', 'CSV')"), 0);
    EXPECT_EQ(checkEngine("CREATE TABLE t (x UInt8) ENGINE = Kafka('b', 't', 'g', 'CSV') SETTINGS kafka_keeper_path = '/k', kafka_replica_name = 'r'"),
        ErrorCodes::SUPPORT_IS_DISABLED);
    EXPECT_EQ(checkEngine("CREATE VIEW v AS SELECT 1"), 0);
    EXPECT_EQ(checkEngine("CREATE MATERIALIZED VIEW v ENGINE = SharedMergeTree ORDER BY x AS SELECT x FROM t"), 0);
    EXPECT_EQ(checkEngine("CREATE MATERIALIZED VIEW v ENGINE = MergeTree ORDER BY x AS SELECT x FROM t"), ErrorCodes::SUPPORT_IS_DISABLED);
    EXPECT_EQ(checkEngine("CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR ENGINE = SharedMergeTree ORDER BY x AS SELECT x FROM t"), 0);
}

TEST(SharedCatalogS2, StatementsAreRefusedAtTheEntrance)
{
    auto check = [](const String & query)
    {
        ParserQuery parser(query.data() + query.size());
        const auto ast = parseQuery(parser, query, 0, 0, 0);
        return getErrorCode([&] { SharedDatabaseCatalog::checkQueryIsImplemented(ast); });
    };
    for (const auto * query : {"CREATE DATABASE d", "CREATE TABLE d.t (x UInt8) ENGINE = Memory", "CREATE VIEW d.v AS SELECT 1",
             "CREATE TABLE d.t EMPTY AS SELECT 1 AS x", "CREATE TABLE d.t ENGINE = Memory AS SELECT 1 AS x", "CREATE TABLE d.t CLONE AS d.t2",
             "CREATE MATERIALIZED VIEW d.v ENGINE = Memory POPULATE AS SELECT 1 AS x", "DROP TABLE d.t", "DROP DATABASE d", "DETACH TABLE d.t", "UNDROP TABLE d.t",
             "ATTACH TABLE d.t", "ATTACH DICTIONARY d.t", "RENAME TABLE d.t TO d.t2", "EXCHANGE TABLES d.t AND d.t2",
             "RENAME DATABASE d TO d2", "ALTER TABLE d.t ADD COLUMN y UInt8, MODIFY COMMENT 'c'", "ALTER DATABASE d MODIFY COMMENT 'c'"})
        EXPECT_EQ(check(query), 0) << query;
    for (const auto * query : {"DROP DATABASE IF EMPTY d", "DETACH DATABASE d", "TRUNCATE DATABASE d",
             "ALTER DATABASE d MODIFY SETTING x = 1",
             "ATTACH TABLE d.t (x UInt8) ENGINE = Memory", "ATTACH TABLE d.t FROM 'p' (x UInt8) ENGINE = Memory",
             /// Several changes, see SharedDatabaseCatalog::createOrReplaceTable.
             "CREATE OR REPLACE TABLE d.t (x UInt8) ENGINE = Memory", "REPLACE TABLE d.t (x UInt8) ENGINE = Memory",
             "CREATE OR REPLACE VIEW d.v AS SELECT 1"})
        EXPECT_EQ(check(query), ErrorCodes::NOT_IMPLEMENTED) << query;
}

TEST(SharedCatalogS2, ReplicaActions)
{
    auto decide = [](bool owns, std::optional<String> creator, bool is_active)
    {
        return decideOnSharedCatalogReplica(owns, creator, is_active, "table", "me");
    };
    EXPECT_EQ(decide(false, std::nullopt, false), SharedCatalogReplicaAction::Refuse);
    EXPECT_EQ(decide(false, "table|me", false), SharedCatalogReplicaAction::Refuse);
    EXPECT_EQ(decide(true, std::nullopt, false), SharedCatalogReplicaAction::Register);
    /// Also if the previous session of this server is still there: the activation deals with it.
    EXPECT_EQ(decide(true, "table|me", true), SharedCatalogReplicaAction::Activate);
    EXPECT_EQ(decide(true, "table|other", true), SharedCatalogReplicaAction::WaitForPrevious);
    EXPECT_EQ(decide(true, "table|other", false), SharedCatalogReplicaAction::TakeOver);
    EXPECT_EQ(decide(true, "table2|me", false), SharedCatalogReplicaAction::Refuse);
    EXPECT_EQ(decide(true, "table", false), SharedCatalogReplicaAction::Refuse);
}

TEST(SharedCatalogS2, ReplicaNameAndMacros)
{
    EXPECT_EQ(getErrorCode([] { checkReplicaNameArgumentInSharedDatabase("{replica}"); }), 0);
    EXPECT_EQ(getErrorCode([] { checkReplicaNameArgumentInSharedDatabase("auto_{replica}"); }), 0);
    EXPECT_EQ(getErrorCode([] { checkReplicaNameArgumentInSharedDatabase("r1"); }), ErrorCodes::BAD_ARGUMENTS);

    auto connection = std::make_shared<SharedCatalogConnection>();
    connection->settings.replica_name = "node-7";
    SharedCatalogDDL ddl;
    ddl.connection = connection;
    EXPECT_EQ(ddl.expandPathMacros("/clickhouse/tables/{uuid}/{shard}"), "/clickhouse/tables/{uuid}/default");
    EXPECT_EQ(ddl.expandPathMacros("auto_{replica}"), "auto_node-7");
}

TEST(SharedCatalogS2, ReplayedTableStaysWhereItIs)
{
    auto connection = std::make_shared<SharedCatalogConnection>();
    connection->settings.replica_name = "node-7";
    const UUID uuid = makeUUID(9, 1);
    auto object = *makeTable(uuid, "t", makeUUID(9, 2), "x UInt8", "SharedMergeTree");
    SharedMergeTreeInstance instance;
    instance.zookeeper_path = "/tables/of_the_creator/t";
    instance.root_czxid = 10;
    object.record.instance = instance;

    auto ddl = std::make_shared<SharedCatalogDDL>();
    ddl->connection = connection;
    ddl->replayed = std::make_shared<const CatalogObject>(object);
    auto context = Context::createCopy(getContext().context);
    context->setMacros(std::make_unique<Macros>(std::map<String, String, std::less<>>{{"replica", "other"}, {"shard", "01"}}));
    context->setDDLOrOnClusterInternal(true);
    context->setSharedCatalogDDL(ddl);

    /// Neither the database nor the macro is known on this server.
    const String path = "/tables/{macro_of_the_creator}/{uuid}/{shard}";
    const auto info = TableZnodeInfo::resolve(
        path, "auto_{replica}", StorageID("no_such_database", "t", uuid), ASTCreateQuery{}, LoadingStrictnessLevel::SECONDARY_CREATE, context);
    EXPECT_EQ(info.path, instance.zookeeper_path);
    EXPECT_EQ(info.path_prefix_for_drop, instance.zookeeper_path);
    EXPECT_EQ(info.replica_name, "auto_node-7");
    EXPECT_EQ(info.full_path_for_metadata, path);
    EXPECT_EQ(info.replica_name_for_metadata, "auto_{replica}");
    EXPECT_EQ(info.renaming_restrictions, RenamingRestrictions::ALLOW_PRESERVING_UUID);
    context->setMacros(std::make_unique<Macros>(std::map<String, String, std::less<>>{}));
}

TEST(SharedCatalogS2, ContextKeepsTheDDL)
{
    auto context = Context::createCopy(getContext().context);
    EXPECT_TRUE(SharedDatabaseCatalog::isInitialQuery(context));
    auto ddl = std::make_shared<SharedCatalogDDL>();
    context->setSharedCatalogDDL(ddl);
    EXPECT_FALSE(SharedDatabaseCatalog::isInitialQuery(context));
    const auto copy = Context::createCopy(Context::createCopy(context));
    EXPECT_EQ(copy->getSharedCatalogDDL(), ddl);
    /// Outside of the table that is being created there is nothing to connect with.
    EXPECT_EQ(getErrorCode([&] { ddl->makeTable(StorageID("d", "t", makeUUID(1, 1))); }), ErrorCodes::LOGICAL_ERROR);
}

TEST(SharedCatalogS2, SlotTransitions)
{
    getContext();
    const UUID uuid = makeUUID(2, 1);
    const UUID parent = makeUUID(2, 2);
    const auto first = makeTable(uuid, "t", parent);
    const auto second = makeTable(uuid, "t", parent, "x UInt8, y UInt8");
    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object, UInt64 now_ms = 0) { return slots.want(uuid, object, now_ms, [&] { return reserve(uuid); }); };
    auto get_state = [&] { return slots.tryGet(uuid)->state; };
    using State = CatalogLocalSlot::State;

    EXPECT_FALSE(want(first));
    EXPECT_EQ(get_state(), State::Building);
    EXPECT_TRUE(DatabaseCatalog::instance().hasUUIDMapping(uuid));

    slots.setFailed(uuid, "broken", 1000);
    EXPECT_EQ(get_state(), State::Failed);
    EXPECT_EQ(slots.getNextRetryTime(), 1000 + CatalogLocalSlots::MIN_RETRY_DELAY_MS);
    want(first, 1000);
    EXPECT_EQ(get_state(), State::Failed);
    /// Another definition does not wait.
    want(second, 1000);
    EXPECT_EQ(get_state(), State::Building);
    for (size_t i = 0; i < 40; ++i)
        slots.setFailed(uuid, "broken", 0);
    EXPECT_EQ(slots.getNextRetryTime(), CatalogLocalSlots::MAX_RETRY_DELAY_MS);
    slots.retryFailedNow();
    want(second, 0);
    EXPECT_EQ(get_state(), State::Building);

    slots.setBuilt(uuid, nullptr, makeStorage(uuid, "d", "t"));
    EXPECT_EQ(get_state(), State::Ready);
    EXPECT_FALSE(want(second));

    /// Another definition: the old object goes first.
    auto released = want(first);
    ASSERT_TRUE(released);
    EXPECT_TRUE(released->storage);
    EXPECT_EQ(get_state(), State::Releasing);
    /// Not wanted, wanted again: nothing happens until the object is destroyed.
    EXPECT_FALSE(slots.unwant(uuid));
    EXPECT_FALSE(want(first));
    EXPECT_EQ(get_state(), State::Releasing);

    EXPECT_FALSE(slots.onReleased(uuid, released->object_generation + 1));
    EXPECT_EQ(get_state(), State::Releasing);
    EXPECT_TRUE(slots.onReleased(uuid, released->object_generation));
    EXPECT_EQ(get_state(), State::Building);
    /// A message of the past.
    EXPECT_FALSE(slots.onReleased(uuid, released->object_generation));

    const auto old_generation = released->object_generation;
    released.reset();
    slots.setBuilt(uuid, nullptr, makeStorage(uuid, "d", "t"));
    released = slots.unwant(uuid);
    ASSERT_TRUE(released);
    EXPECT_GT(released->object_generation, old_generation);
    EXPECT_TRUE(slots.onReleased(uuid, released->object_generation));
    EXPECT_FALSE(slots.tryGet(uuid));

    /// The UUID is locked while anybody holds the object.
    EXPECT_TRUE(DatabaseCatalog::instance().hasUUIDMapping(uuid));
    EXPECT_EQ(getErrorCode([&] { reserve(uuid); }), ErrorCodes::TABLE_ALREADY_EXISTS);
    released.reset();
    EXPECT_FALSE(DatabaseCatalog::instance().hasUUIDMapping(uuid));
}

TEST(SharedCatalogS2, SharedMergeTreeFollowsItsStructureItself)
{
    const UUID uuid = makeUUID(3, 1);
    const UUID parent = makeUUID(3, 2);
    auto can_update = [&](const String & old_engine, const String & new_engine)
    {
        return canUpdateCatalogObjectInPlace(
            makeTable(uuid, "t", parent, "x UInt8", old_engine)->record, makeTable(uuid, "t", parent, "x UInt8, y UInt8", new_engine)->record);
    };
    EXPECT_TRUE(can_update("SharedMergeTree", "SharedMergeTree"));
    EXPECT_FALSE(can_update("Memory", "Memory"));
    EXPECT_FALSE(can_update("SharedMergeTree", "SharedReplacingMergeTree"));
    /// Only the name is different.
    EXPECT_TRUE(canUpdateCatalogObjectInPlace(makeTable(uuid, "a", parent)->record, makeTable(uuid, "b", parent)->record));
}

TEST(SharedCatalogS2, WantedObjects)
{
    const UUID database = makeUUID(4, 1);
    const UUID local = makeUUID(4, 2);
    const UUID dropped = makeUUID(4, 3);
    const UUID table = makeUUID(4, 11);
    const UUID table_of_local = makeUUID(4, 12);
    const UUID table_of_dropped = makeUUID(4, 13);
    const UUID orphan = makeUUID(4, 14);
    const UUID malformed = makeUUID(4, 15);

    CatalogTargetState state;
    state.objects[database] = makeDatabase(database, "d");
    state.objects[local] = makeDatabase(local, "local");
    auto dropped_database = *makeDatabase(dropped, "dropped");
    dropped_database.record.stage = CatalogObjectStage::DropScheduled;
    dropped_database.record.drop_reason = CatalogDropReason::Query;
    dropped_database.record.drop_time = 1;
    state.objects[dropped] = std::make_shared<const CatalogObject>(dropped_database);
    state.objects[table] = makeTable(table, "t", database);
    state.objects[table_of_local] = makeTable(table_of_local, "t", local);
    state.objects[table_of_dropped] = makeTable(table_of_dropped, "t", dropped);
    state.objects[orphan] = makeTable(orphan, "o", makeUUID(4, 99));
    state.malformed[malformed] = {.identity = {.uuid = malformed, .czxid = 1, .version = 0}, .reason = "malformed"};

    const auto wanted = collectCatalogWantedObjects(state, [](const String & name) { return name == "local"; });
    EXPECT_EQ(wanted.databases.size(), 1u);
    EXPECT_TRUE(wanted.databases.contains(database));
    EXPECT_EQ(wanted.tables.size(), 1u);
    EXPECT_TRUE(wanted.tables.contains(table));
    EXPECT_EQ(wanted.failed.size(), 4u);
    for (const auto & uuid : {local, table_of_local, orphan, malformed})
        EXPECT_TRUE(wanted.failed.contains(uuid));
}

TEST(SharedCatalogS2, Diff)
{
    getContext();
    const UUID database = makeUUID(5, 1);
    const UUID table_a = makeUUID(5, 11);
    const UUID table_b = makeUUID(5, 12);
    const UUID broken = makeUUID(5, 13);

    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object)
    {
        const UUID uuid = object->identity.uuid;
        slots.want(uuid, object, 0, [&] { return reserve(uuid); });
    };
    want(makeDatabase(database, "d"));
    slots.setBuilt(database, std::make_shared<DatabaseShared>("d", database), nullptr);
    want(makeTable(table_a, "a", database));
    slots.setBuilt(table_a, nullptr, makeStorage(table_a, "d", "a"));
    want(makeTable(table_b, "b", database));
    slots.setBuilt(table_b, nullptr, makeStorage(table_b, "d", "b"));
    want(makeTable(broken, "broken", database));
    slots.setFailed(broken, "broken", 0);

    auto make_snapshot = [&](UInt64 generation)
    {
        return SharedCatalogSnapshotPtr(makeSharedCatalogSnapshot(slots, {}, generation));
    };
    const auto first = make_snapshot(1);
    const auto created = makeSharedCatalogDiff(nullptr, *first, noDependencies);
    ASSERT_EQ(created.databases.size(), 1u);
    EXPECT_EQ(created.databases.front().new_name, "d");
    EXPECT_EQ(created.added_dependencies.size(), 2u);
    EXPECT_EQ(created.locked_databases, std::set<String>{"d"});
    /// The lock of the database is enough, and both cannot be taken.
    EXPECT_TRUE(created.locked_tables.empty());

    /// Only the versions: nobody is disturbed, also not because of the broken table.
    want(makeTable(table_a, "a", database, "x UInt8", "Memory", 7));
    const auto second = make_snapshot(2);
    EXPECT_EQ(second->tryGet(table_a)->object->identity.version, 7);
    const auto bumped = makeSharedCatalogDiff(first, *second, noDependencies);
    EXPECT_TRUE(bumped.databases.empty() && bumped.renames.empty() && bumped.locked_tables.empty() && bumped.locked_databases.empty());
    EXPECT_TRUE(bumped.added_dependencies.empty() && bumped.removed_dependencies.empty());

    /// RENAME: the views follow the table.
    want(makeTable(table_a, "c", database));
    const auto third = make_snapshot(3);
    const auto renamed = makeSharedCatalogDiff(second, *third, noDependencies);
    ASSERT_EQ(renamed.renames.size(), 1u);
    EXPECT_EQ(renamed.renames.front().new_id.table_name, "c");
    ASSERT_EQ(renamed.renamed_sources.size(), 1u);
    EXPECT_EQ(renamed.locked_tables, (std::set<std::pair<String, String>>{{"d", "a"}, {"d", "c"}}));

    /// EXCHANGE: they stay with the name.
    want(makeTable(table_a, "b", database));
    want(makeTable(table_b, "c", database));
    const auto exchanged = makeSharedCatalogDiff(third, *make_snapshot(4), noDependencies);
    EXPECT_EQ(exchanged.renames.size(), 2u);
    EXPECT_TRUE(exchanged.renamed_sources.empty());
}

TEST(SharedCatalogS2, LookupsInDatabaseCatalog)
{
    auto context = Context::createCopy(getContext().context);
    auto & catalog = DatabaseCatalog::instance();
    const UUID database_uuid = makeUUID(6, 1);
    const UUID ready = makeUUID(6, 11);
    const UUID broken = makeUUID(6, 12);
    const UUID releasing = makeUUID(6, 13);

    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object)
    {
        const UUID uuid = object->identity.uuid;
        return slots.want(uuid, object, 0, [&] { return reserve(uuid); });
    };
    want(makeDatabase(database_uuid, "s2_lookup"));
    const auto database = std::make_shared<DatabaseShared>("s2_lookup", database_uuid);
    slots.setBuilt(database_uuid, database, nullptr);
    want(makeTable(ready, "ready", database_uuid));
    const auto storage = makeStorage(ready, "s2_lookup", "ready");
    slots.setBuilt(ready, nullptr, storage);
    want(makeTable(broken, "broken", database_uuid));
    slots.setFailed(broken, "some reason", 0);
    want(makeTable(releasing, "releasing", database_uuid));
    slots.setBuilt(releasing, nullptr, makeStorage(releasing, "s2_lookup", "releasing"));
    const auto released = want(makeTable(releasing, "releasing", database_uuid, "y UInt8"));

    EXPECT_FALSE(catalog.isDatabaseExist("s2_lookup"));
    EXPECT_EQ(database->getDatabaseStartupStatus(), LoadStatus::PENDING);
    publish(slots, 1);
    EXPECT_EQ(database->getDatabaseStartupStatus(), LoadStatus::OK);

    /// The database is there for everybody, as any other one.
    EXPECT_EQ(catalog.tryGetDatabase("s2_lookup"), database);
    EXPECT_EQ(catalog.tryGetDatabase(database_uuid), database);
    EXPECT_TRUE(catalog.isPublishedDatabase(database));
    EXPECT_FALSE(catalog.isPublishedDatabase(std::make_shared<DatabaseShared>("s2_lookup", database_uuid)));
    EXPECT_EQ(catalog.tryGetRawMapping(database_uuid), (DatabaseAndTable{database, nullptr}));

    EXPECT_EQ(catalog.tryGetByUUID(ready), (DatabaseAndTable{database, storage}));
    EXPECT_EQ(catalog.tryGetRawMapping(ready), DatabaseAndTable{});
    EXPECT_EQ(catalog.getTable(StorageID("s2_lookup", "ready"), context), storage);
    EXPECT_EQ(catalog.getTable(StorageID("s2_lookup", "ready", ready), context), storage);
    EXPECT_TRUE(catalog.isTableExist(StorageID("s2_lookup", "ready"), context));

    /// A table that is not available is never taken for a database.
    for (const auto & uuid : {broken, releasing})
    {
        EXPECT_EQ(catalog.tryGetByUUID(uuid), DatabaseAndTable{});
        EXPECT_FALSE(catalog.tryGetDatabase(uuid));
        EXPECT_TRUE(catalog.hasUUIDMapping(uuid));
    }
    auto get_error = [&](const StorageID & id) { return getErrorCode([&] { catalog.getTable(id, context); }); };
    EXPECT_EQ(get_error({"s2_lookup", "broken"}), ErrorCodes::ASYNC_LOAD_FAILED);
    EXPECT_EQ(get_error({"s2_lookup", "broken", broken}), ErrorCodes::ASYNC_LOAD_FAILED);
    EXPECT_EQ(get_error({"s2_lookup", "releasing"}), ErrorCodes::UNFINISHED);
    EXPECT_EQ(get_error({"s2_lookup", "nothing"}), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_FALSE(catalog.tryGetTable(StorageID("s2_lookup", "broken"), context));
    /// The definition is there all the same.
    EXPECT_TRUE(database->tryGetCreateTableQuery("broken", context));
    EXPECT_EQ(database->getAllTableNames(context).size(), 3u);

    /// The names are of the snapshot, although the storage still has the old one.
    want(makeTable(ready, "renamed", database_uuid));
    publish(slots, 2);
    EXPECT_EQ(storage->getStorageID().table_name, "ready");
    EXPECT_EQ(catalog.getTable(StorageID("s2_lookup", "renamed", ready), context), storage);
    EXPECT_EQ(get_error({"s2_lookup", "ready", ready}), ErrorCodes::TABLE_UUID_MISMATCH);

    /// A database of this server is not replaced.
    const UUID other_uuid = makeUUID(6, 2);
    const UUID local_uuid = makeUUID(6, 3);
    catalog.addUUIDMapping(local_uuid);
    catalog.attachDatabase("s2_local", std::make_shared<DatabaseShared>("s2_local", local_uuid));
    SharedCatalogDiff conflict;
    conflict.databases.push_back({.uuid = other_uuid, .old_name = "", .new_name = "s2_local", .database = database});
    EXPECT_EQ(catalog.publishSharedCatalog(conflict, std::make_unique<SharedCatalogSnapshot>()), std::optional<String>("s2_local"));
    EXPECT_TRUE(catalog.isDatabaseExist("s2_lookup"));
    EXPECT_EQ(catalog.getSharedCatalogSnapshot()->versions.version, 2);
    catalog.detachDatabase(context, "s2_local");

    slots.unwant(ready);
    slots.unwant(broken);
    slots.unwant(releasing);
    slots.unwant(database_uuid);
    publish(slots, 3);
    EXPECT_FALSE(catalog.isDatabaseExist("s2_lookup"));
    EXPECT_FALSE(catalog.tryGetByUUID(ready).second);
}

TEST(SharedCatalogS2, DependenciesArePublished)
{
    getContext();
    auto & catalog = DatabaseCatalog::instance();
    const UUID database_uuid = makeUUID(7, 1);
    const UUID source = makeUUID(7, 11);
    const UUID view = makeUUID(7, 12);
    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object)
    {
        const UUID uuid = object->identity.uuid;
        slots.want(uuid, object, 0, [&] { return reserve(uuid); });
    };
    want(makeDatabase(database_uuid, "s2_deps"));
    slots.setBuilt(database_uuid, std::make_shared<DatabaseShared>("s2_deps", database_uuid), nullptr);
    want(makeTable(source, "source", database_uuid));
    slots.setBuilt(source, nullptr, makeStorage(source, "s2_deps", "source"));
    want(makeTable(view, "view", database_uuid));
    slots.setBuilt(view, nullptr, makeStorage(view, "s2_deps", "view"));

    auto get_dependencies = [](const CatalogRecord & record, const QualifiedTableName & table)
    {
        auto result = noDependencies(record, table);
        if (record.name == "view")
        {
            result.view.insert({"s2_deps", "source"});
            result.referential.insert({"s2_deps", "source"});
        }
        return result;
    };
    publish(slots, 1, get_dependencies);
    EXPECT_EQ(catalog.getDependentViews(StorageID("s2_deps", "source")).size(), 1u);
    EXPECT_EQ(catalog.getReferentialDependents(StorageID("s2_deps", "source")).size(), 1u);

    want(makeTable(source, "source2", database_uuid));
    publish(slots, 2, get_dependencies);
    EXPECT_TRUE(catalog.getDependentViews(StorageID("s2_deps", "source")).empty());
    EXPECT_EQ(catalog.getDependentViews(StorageID("s2_deps", "source2")).size(), 1u);

    /// The view still says `source` in its definition, but the dependency is on the renamed table, and it stays so.
    want(makeTable(view, "view2", database_uuid));
    publish(slots, 3, get_dependencies);
    ASSERT_EQ(catalog.getDependentViews(StorageID("s2_deps", "source2")).size(), 1u);
    EXPECT_EQ(catalog.getDependentViews(StorageID("s2_deps", "source2")).front().table_name, "view2");

    /// The whole database: both ends move.
    want(makeDatabase(database_uuid, "s2_deps2"));
    publish(slots, 4, get_dependencies);
    EXPECT_TRUE(catalog.getDependentViews(StorageID("s2_deps", "source2")).empty());
    ASSERT_EQ(catalog.getDependentViews(StorageID("s2_deps2", "source2")).size(), 1u);
    EXPECT_EQ(catalog.getDependentViews(StorageID("s2_deps2", "source2")).front().database_name, "s2_deps2");

    slots.unwant(view);
    publish(slots, 5, get_dependencies);
    EXPECT_TRUE(catalog.getDependentViews(StorageID("s2_deps2", "source2")).empty());
    EXPECT_TRUE(catalog.getReferentialDependents(StorageID("s2_deps", "source")).empty());
    slots.unwant(source);
    slots.unwant(database_uuid);
    publish(slots, 6, get_dependencies);
    EXPECT_FALSE(catalog.isDatabaseExist("s2_deps2"));

    /// As at the shutdown.
    EXPECT_FALSE(catalog.publishSharedCatalog({}, nullptr));
    EXPECT_FALSE(catalog.getSharedCatalogSnapshot());
    EXPECT_FALSE(catalog.tryGetByUUID(source).second);
}

TEST(SharedCatalogS2, GuardsNeverWait)
{
    getContext();
    auto & catalog = DatabaseCatalog::instance();
    {
        const auto guard = catalog.getDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_guard", nullptr);
        EXPECT_FALSE(catalog.tryGetDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_guard"));
        EXPECT_TRUE(catalog.tryGetDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_guard2"));
        EXPECT_FALSE(catalog.tryGetExclusiveDDLGuardForDatabase(DatabaseCatalog::TEMPORARY_DATABASE).owns_lock());
    }
    {
        const auto lock = catalog.tryGetExclusiveDDLGuardForDatabase(DatabaseCatalog::TEMPORARY_DATABASE);
        EXPECT_TRUE(lock.owns_lock());
        EXPECT_FALSE(catalog.tryGetDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_guard"));
    }
    /// The attempts that have failed have left nothing locked.
    EXPECT_TRUE(catalog.tryGetDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_guard"));
    EXPECT_TRUE(catalog.tryGetExclusiveDDLGuardForDatabase(DatabaseCatalog::TEMPORARY_DATABASE).owns_lock());

    EXPECT_EQ(getPublicationRetryDelay(0), 10u);
    EXPECT_EQ(getPublicationRetryDelay(3), 80u);
    EXPECT_EQ(getPublicationRetryDelay(1000), 1000u);
}

/// For the thread sanitizer: the locks are taken in the same order by those who wait and by those who do not.
TEST(SharedCatalogS2, GuardsOfDifferentKindsTogether)
{
    getContext();
    auto & catalog = DatabaseCatalog::instance();
    std::atomic<size_t> inside = 0;
    std::atomic<bool> is_shared = false;
    auto enter = [&]
    {
        if (++inside != 1)
            is_shared = true;
        --inside;
    };
    std::vector<std::thread> threads;
    for (size_t i = 0; i < 4; ++i)
    {
        threads.emplace_back([&, is_waiting = i % 2 == 0]
        {
            for (size_t j = 0; j < 2000; ++j)
            {
                const auto guard = is_waiting ? catalog.getDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_race", nullptr)
                                              : catalog.tryGetDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_race");
                if (guard)
                    enter();
            }
        });
    }
    for (auto & thread : threads)
        thread.join();
    EXPECT_FALSE(is_shared);
    EXPECT_TRUE(catalog.tryGetDDLGuard(DatabaseCatalog::TEMPORARY_DATABASE, "s2_race"));
    EXPECT_TRUE(catalog.tryGetExclusiveDDLGuardForDatabase(DatabaseCatalog::TEMPORARY_DATABASE).owns_lock());
}

TEST(SharedCatalogS2, TableOfTheQueryIsFoundByItOnly)
{
    getContext();
    const UUID database_uuid = makeUUID(10, 1);
    const UUID uuid = makeUUID(10, 11);
    CatalogPendingSet pending;
    pending.database = *makeDatabase(database_uuid, "d");
    const auto object = std::make_shared<CatalogPendingObject>(
        reserve(uuid), CatalogIntention{.object = *makeTable(uuid, "t", database_uuid), .lock = nullptr});
    pending.objects.push_back(object);
    EXPECT_FALSE(pending.tryGetStorage(StorageID("d", "t")));
    const auto storage = makeStorage(uuid, "d", "t");
    object->setStorage(storage, "");
    EXPECT_EQ(pending.tryGetStorage(StorageID("d", "t")), storage);
    EXPECT_EQ(pending.tryGetStorage(StorageID("any", "name", uuid)), storage);
    EXPECT_FALSE(pending.tryGetStorage(StorageID("d2", "t")));
    EXPECT_FALSE(pending.tryGetStorage(StorageID("d", "t", database_uuid)));
}

TEST(SharedCatalogS2, CreationsAreKnownByTheirRecords)
{
    getContext();
    const UUID uuid = makeUUID(11, 1);
    const auto table = makeTable(uuid, "t", makeUUID(11, 2));
    CatalogCreations creations;
    EXPECT_FALSE(creations.take(table->identity));
    creations.add(std::make_shared<CatalogPendingObject>(reserve(uuid), CatalogIntention{.object = *table, .lock = nullptr}));

    /// The same UUID, but another creation, e.g. of another server after this one has failed.
    auto other = table->identity;
    ++other.czxid;
    const auto not_ours = creations.take(other);
    ASSERT_TRUE(not_ours);
    EXPECT_FALSE(*not_ours);
    /// The version is not important: the record may be changed already.
    auto changed = table->identity;
    changed.version += 5;
    const auto ours = creations.take(changed);
    ASSERT_TRUE(ours);
    EXPECT_TRUE(*ours);
    EXPECT_TRUE(creations.getAll().empty());
    creations.setCommitted({uuid}, 1);
}

TEST(SharedCatalogS2, RecoveryIsRepeatedUntilItIsComplete)
{
    CatalogSessionWatch watch;
    bool is_active = true;
    size_t steps_that_work = 0;
    size_t recoveries = 0;
    size_t completed = 0;
    auto check = [&]
    {
        return getErrorCode([&]
        {
            watch.check([&] { return is_active; }, [&]
            {
                ++recoveries;
                is_active = true;   /// The registration succeeds, a later step does not.
                if (!steps_that_work)
                    throw Exception(ErrorCodes::ABORTED, "a later step");
                ++completed;
            });
        });
    };
    EXPECT_EQ(check(), 0);
    EXPECT_EQ(recoveries, 0u);
    is_active = false;
    EXPECT_EQ(check(), ErrorCodes::ABORTED);
    EXPECT_EQ(check(), ErrorCodes::ABORTED);
    EXPECT_EQ(recoveries, 2u);
    steps_that_work = 1;
    EXPECT_EQ(check(), 0);
    EXPECT_EQ(check(), 0);
    EXPECT_EQ(recoveries, 3u);
    EXPECT_EQ(completed, 1u);
}

/// A SELECT finds all its tables by the names of one moment.
TEST(SharedCatalogS2, NamesOfASelect)
{
    auto context = Context::createCopy(getContext().context);
    auto & catalog = DatabaseCatalog::instance();
    const UUID database_uuid = makeUUID(13, 1);
    const UUID first = makeUUID(13, 11);
    const UUID second = makeUUID(13, 12);
    const UUID third = makeUUID(13, 13);
    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object)
    {
        const UUID uuid = object->identity.uuid;
        slots.want(uuid, object, 0, [&] { return reserve(uuid); });
    };
    want(makeDatabase(database_uuid, "s2_names"));
    const auto database = std::make_shared<DatabaseShared>("s2_names", database_uuid);
    slots.setBuilt(database_uuid, database, nullptr);
    const auto storage_1 = makeStorage(first, "s2_names", "a");
    const auto storage_2 = makeStorage(second, "s2_names", "b");
    want(makeTable(first, "a", database_uuid));
    slots.setBuilt(first, nullptr, storage_1);
    want(makeTable(second, "b", database_uuid));
    slots.setBuilt(second, nullptr, storage_2);
    publish(slots, 1);

    auto make_query = [&](bool is_select)
    {
        auto query = Context::createCopy(context);
        query->makeQueryContext();
        if (is_select)
            query->keepSharedCatalogNames();
        return query;
    };
    auto exchange = [&](bool back, Int32 version)
    {
        want(makeTable(first, back ? "a" : "b", database_uuid));
        want(makeTable(second, back ? "b" : "a", database_uuid));
        publish(slots, version);
        storage_1->renameInMemory(StorageID("s2_names", back ? "a" : "b", first));
        storage_2->renameInMemory(StorageID("s2_names", back ? "b" : "a", second));
    };
    const StorageID a("s2_names", "a");
    const StorageID b("s2_names", "b");

    const auto select = make_query(true);
    const auto not_started = make_query(true);
    EXPECT_EQ(catalog.getTable(a, select), storage_1);
    const boost::weak_ptr<const SharedCatalogSnapshot> old_snapshot = catalog.getSharedCatalogSnapshot();
    exchange(false, 2);
    /// Only the names are kept.
    EXPECT_TRUE(old_snapshot.expired());

    /// Also in a subquery, by the UUID, and whatever the storage is called now.
    const auto subquery = Context::createCopy(select);
    subquery->keepSharedCatalogNames();
    EXPECT_EQ(catalog.getTable(b, subquery), storage_2);
    EXPECT_EQ(catalog.getTable(a, subquery), storage_1);
    EXPECT_EQ(subquery->resolveStorageID(b).uuid, second);
    EXPECT_EQ(subquery->tryResolveStorageID(a).uuid, first);
    EXPECT_EQ(catalog.getTable(subquery->resolveStorageID(b), subquery), storage_2);
    EXPECT_EQ(catalog.getTable(storage_1->getStorageID(), subquery), storage_1);
    EXPECT_EQ(database->tryGetTable("b", subquery), storage_2);
    /// The others see the new names, and so does a query that has not looked for anything before.
    EXPECT_EQ(catalog.getTable(a, make_query(false)), storage_2);
    EXPECT_EQ(catalog.getTable(a, not_started), storage_2);
    EXPECT_EQ(catalog.getTable(b, not_started), storage_1);

    /// A new table with an old name is not taken instead of the dropped one, and a new name is not there.
    slots.unwant(second);
    want(makeTable(third, "a", database_uuid));
    const auto storage_3 = makeStorage(third, "s2_names", "a");
    slots.setBuilt(third, nullptr, storage_3);
    publish(slots, 3);
    EXPECT_EQ(getErrorCode([&] { catalog.getTable(b, select); }), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_EQ(getErrorCode([&] { catalog.getTable(StorageID("s2_names", "b", second), select); }), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_FALSE(database->tryGetTable("b", select));
    EXPECT_EQ(database->getAllTableNames(select).size(), 1u);
    EXPECT_EQ(database->getAllTableNames(context).size(), 2u);
    EXPECT_EQ(catalog.getTable(a, make_query(true)), storage_3);

    /// The same with the databases: a renamed one is there only under its old name, a new one is not there.
    const UUID other_database_uuid = makeUUID(13, 2);
    want(makeDatabase(database_uuid, "s2_names_renamed"));
    want(makeDatabase(other_database_uuid, "s2_names_other"));
    slots.setBuilt(other_database_uuid, std::make_shared<DatabaseShared>("s2_names_other", other_database_uuid), nullptr);
    publish(slots, 4);
    database->renameInMemory("s2_names_renamed");
    EXPECT_EQ(catalog.getTable(a, select), storage_1);
    for (const auto * name : {"s2_names_renamed", "s2_names_other"})
    {
        const StorageID id(name, "a");
        EXPECT_EQ(getErrorCode([&] { catalog.getTable(id, select); }), ErrorCodes::UNKNOWN_DATABASE) << name;
        EXPECT_FALSE(catalog.tryGetTable(id, select)) << name;
        EXPECT_FALSE(select->tryResolveStorageID(id).hasUUID()) << name;
    }
    EXPECT_EQ(catalog.getTable(StorageID("s2_names_renamed", "a"), make_query(true)), storage_3);

    for (const auto & uuid : {first, third, database_uuid, other_database_uuid})
        slots.unwant(uuid);
    publish(slots, 5);
}

/// Every SELECT finds both tables, while they are exchanged all the time.
TEST(SharedCatalogS2, SelectsDuringExchanges)
{
    auto context = Context::createCopy(getContext().context);
    auto & catalog = DatabaseCatalog::instance();
    const UUID database_uuid = makeUUID(14, 1);
    const UUID first = makeUUID(14, 11);
    const UUID second = makeUUID(14, 12);
    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object)
    {
        const UUID uuid = object->identity.uuid;
        slots.want(uuid, object, 0, [&] { return reserve(uuid); });
    };
    want(makeDatabase(database_uuid, "s2_exchanges"));
    slots.setBuilt(database_uuid, std::make_shared<DatabaseShared>("s2_exchanges", database_uuid), nullptr);
    const auto storage_1 = makeStorage(first, "s2_exchanges", "a");
    const auto storage_2 = makeStorage(second, "s2_exchanges", "b");
    want(makeTable(first, "a", database_uuid));
    slots.setBuilt(first, nullptr, storage_1);
    want(makeTable(second, "b", database_uuid));
    slots.setBuilt(second, nullptr, storage_2);
    publish(slots, 1);

    std::atomic<bool> stop = false;
    std::atomic<size_t> wrong = 0;
    std::vector<std::thread> readers;
    for (size_t i = 0; i < 4; ++i)
    {
        readers.emplace_back([&]
        {
            while (!stop)
            {
                auto query = Context::createCopy(context);
                query->makeQueryContext();
                query->keepSharedCatalogNames();
                auto get = [&](const String & name)
                {
                    return catalog.tryGetTable(query->tryResolveStorageID(StorageID("s2_exchanges", name)), query);
                };
                const auto a = get("a");
                const auto b = get("b");
                wrong += !a || !b || a == b || a != get("a");
            }
        });
    }
    for (Int32 version = 2; version < 500; ++version)
    {
        const bool back = version % 2;
        want(makeTable(first, back ? "a" : "b", database_uuid));
        want(makeTable(second, back ? "b" : "a", database_uuid));
        publish(slots, version);
        storage_1->renameInMemory(StorageID("s2_exchanges", back ? "a" : "b", first));
        storage_2->renameInMemory(StorageID("s2_exchanges", back ? "b" : "a", second));
    }
    stop = true;
    for (auto & reader : readers)
        reader.join();
    EXPECT_EQ(wrong, 0u);
    for (const auto & uuid : {first, second, database_uuid})
        slots.unwant(uuid);
    publish(slots, 500);
}

/// For the thread sanitizer: readers take the snapshot while it is replaced, and the last of them destroys it.
TEST(SharedCatalogS2, ReadersDuringPublications)
{
    auto context = Context::createCopy(getContext().context);
    auto & catalog = DatabaseCatalog::instance();
    const UUID database_uuid = makeUUID(12, 1);
    const UUID uuid = makeUUID(12, 11);
    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object)
    {
        const UUID object_uuid = object->identity.uuid;
        slots.want(object_uuid, object, 0, [&] { return reserve(object_uuid); });
    };
    want(makeDatabase(database_uuid, "s2_readers"));
    slots.setBuilt(database_uuid, std::make_shared<DatabaseShared>("s2_readers", database_uuid), nullptr);
    want(makeTable(uuid, "even", database_uuid));
    slots.setBuilt(uuid, nullptr, makeStorage(uuid, "s2_readers", "even"));
    publish(slots, 1);

    std::atomic<bool> stop = false;
    std::atomic<size_t> wrong = 0;
    std::vector<std::thread> readers;
    for (size_t i = 0; i < 4; ++i)
    {
        readers.emplace_back([&]
        {
            while (!stop)
            {
                const auto snapshot = catalog.getSharedCatalogSnapshot();
                /// The table is there under exactly one of its names.
                wrong += (snapshot->tryGetTable(database_uuid, "even") != nullptr) == (snapshot->tryGetTable(database_uuid, "odd") != nullptr);
                wrong += !catalog.tryGetByUUID(uuid).second;
            }
        });
    }
    for (Int32 version = 2; version < 500; ++version)
    {
        want(makeTable(uuid, version % 2 ? "odd" : "even", database_uuid));
        publish(slots, version);
    }
    stop = true;
    for (auto & reader : readers)
        reader.join();
    EXPECT_EQ(wrong, 0u);
    slots.unwant(uuid);
    slots.unwant(database_uuid);
    publish(slots, 500);
}

TEST(SharedCatalogS2, Cluster)
{
    const std::map<String, CatalogReplicaInfo> replicas{
        {"r2", {.host = "h2", .port = 9000, .replica_group = "", .server_uuid = {}}},
        {"r1", {.host = "h1", .port = 9000, .replica_group = "", .server_uuid = {}}},
        {"x1", {.host = "h3", .port = 9000, .replica_group = "x", .server_uuid = {}}}};
    const auto own = selectCatalogClusterReplicas(replicas, "", /*all_groups=*/ false);
    ASSERT_EQ(own.size(), 2u);
    EXPECT_EQ(own.front().first, "r1");
    EXPECT_EQ(selectCatalogClusterReplicas(replicas, "x", false).size(), 1u);
    EXPECT_EQ(selectCatalogClusterReplicas(replicas, "", /*all_groups=*/ true).size(), 3u);
}

/// The applier with a catalog in this process.
class SharedCatalogApplierTest : public testing::Test
{
protected:
    static constexpr auto DATABASE = "s2_applier";
    const UUID database_uuid = makeUUID(8, 1);

    std::shared_ptr<SharedCatalogConnection> connection;
    CatalogCreations creations;
    std::unique_ptr<CatalogStateFetcher> fetcher;
    std::unique_ptr<SharedCatalogApplier> applier;
    ContextMutablePtr context;
    zkutil::ZooKeeperPtr zookeeper;

    void SetUp() override
    {
        tryRegisterFunctions();
        static struct Register
        {
            Register()
            {
                registerDatabases();
                registerStorages();
            }
        } registered;
        static bool config_set = [&]
        {
            getContext().context->setConfig(Poco::AutoPtr<Poco::Util::MapConfiguration>(new Poco::Util::MapConfiguration()));
            return true;
        }();
        (void)config_set;
        context = Context::createCopy(getContext().context);
        ServerUUID::setRandomForUnitTests();
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        zookeeper = zkutil::ZooKeeper::create(args, nullptr, nullptr);
        const CatalogPaths paths("/clickhouse/shared_catalog");

        connection = std::make_shared<SharedCatalogConnection>();
        connection->settings.replica_name = "r1";
        connection->session = std::make_shared<const CatalogSession>([this] { return zookeeper; }, paths);
        connection->store = std::make_shared<const CatalogStore>(connection->session);
        connection->replica = std::make_shared<CatalogReplica>(
            connection->session, "r1", CatalogReplicaInfo{.host = "h", .port = 9000, .replica_group = "", .server_uuid = ServerUUID::get()});
        fetcher = std::make_unique<CatalogStateFetcher>(
            connection->session, CatalogReadLimits{}, [this](const auto &) { applier->wake(); });
        applier = std::make_unique<SharedCatalogApplier>(getContext().context, connection, *fetcher, creations);

        connection->catalog_uuid = initializeCatalogRoot(zookeeper, paths);
        connection->replica->activate({});
        CatalogPlan plan;
        CatalogPlan::Target target;
        target.uuid = database_uuid;
        target.after = makeDatabase(database_uuid, DATABASE)->record;
        plan.targets.push_back(std::move(target));
        connection->store->commit(std::move(plan));
        fetcher->fetchNow();
        applier->applyAtStartup([] { return false; });
        fetcher->startup();
        applier->startup();
    }

    void TearDown() override
    {
        fetcher->shutdown();
        applier->shutdown();
        /// The other tests publish as well: nothing of this one may stay.
        CatalogLocalSlots no_slots;
        publish(no_slots, 100);
        applier->clear();
    }

    CatalogPendingObjectPtr begin(const CatalogObjectPtr & table)
    {
        const UUID uuid = table->identity.uuid;
        const auto database = connection->store->tryReadObject(connection->session->get(), database_uuid);
        auto reservation = reserve(uuid);
        auto object = std::make_shared<CatalogPendingObject>(
            std::move(reservation), connection->store->beginObject(uuid, table->record, *database));
        creations.add(object);
        return object;
    }

    /// TestKeeper gives ephemeral nodes the owner 1 while its session id is 0, so its lock checks never pass.
    void stripLock(CatalogPlan::Target & target)
    {
        if (!target.lock)
            return;
        target.lock->detach();
        zookeeper->tryRemove(target.lock->getPath());
        target.lock.reset();
    }

    void stripLocks(CatalogPlan & plan)
    {
        for (auto & target : plan.targets)
            stripLock(target);
    }

    Int32 commit(CatalogPlan::Target target)
    {
        stripLock(target);
        CatalogPlan plan;
        plan.targets.push_back(std::move(target));
        plan.history_seq = fetcher->getSnapshot().target->versions.last_seq;
        const auto version = connection->store->commit(std::move(plan)).version;
        fetcher->wake();
        return version;
    }

    /// A table that another server has created.
    Int32 createElsewhere(const CatalogObjectPtr & table)
    {
        const auto database = connection->store->tryReadObject(connection->session->get(), database_uuid);
        const auto intention = connection->store->beginObject(table->identity.uuid, table->record, *database);
        return commit(makeCatalogPromotion(intention.object, intention.lock, {}));
    }

    Int32 setStage(const UUID & uuid, CatalogObjectStage stage)
    {
        CatalogPlan::Target target;
        target.uuid = uuid;
        target.before = connection->store->tryReadObject(connection->session->get(), uuid);
        target.after = target.before->record;
        target.after->stage = stage;
        return commit(std::move(target));
    }

    StoragePtr tryGetTable(const String & name) const
    {
        return DatabaseCatalog::instance().tryGetDatabase(DATABASE)->tryGetTable(name, context);
    }
};

TEST_F(SharedCatalogApplierTest, FollowsOtherServers)
{
    const UUID uuid = makeUUID(8, 11);
    applier->waitForVersion(createElsewhere(makeTable(uuid, "t", database_uuid)), uuid, context);
    auto storage = tryGetTable("t");
    ASSERT_TRUE(storage);
    EXPECT_TRUE(storage->is_managed_by_shared_catalog);
    EXPECT_TRUE(waitFor([&] { return fetcher->getSnapshot().applied_version == applier->getProgress().version; }));

    /// DETACH while a query uses the table, and ATTACH before it ends: there is never a second object.
    applier->waitForVersion(setStage(uuid, CatalogObjectStage::Detached), std::nullopt, context);
    EXPECT_FALSE(tryGetTable("t"));
    EXPECT_TRUE(applier->isBeingClosed(uuid));
    EXPECT_TRUE(applier->isReleasing({makeUUID(8, 12), uuid}));
    applier->waitForVersion(setStage(uuid, CatalogObjectStage::Created), std::nullopt, context);
    EXPECT_FALSE(tryGetTable("t"));
    EXPECT_TRUE(applier->getProgress().pending.contains(uuid));

    storage.reset();
    EXPECT_TRUE(waitFor([&] { return tryGetTable("t") != nullptr; }));
    EXPECT_FALSE(applier->isBeingClosed(uuid));
    applier->waitForRelease({uuid}, context, "");

    /// DETACH SYNC and ATTACH at once: the second one must not find the UUID locked by the first one.
    for (size_t i = 0; i < 5; ++i)
    {
        applier->waitForVersion(setStage(uuid, CatalogObjectStage::Detached), std::nullopt, context);
        applier->waitForRelease({uuid}, context, "");
        EXPECT_FALSE(applier->isReleasing({uuid}));
        applier->waitForVersion(setStage(uuid, CatalogObjectStage::Created), uuid, context);
        EXPECT_TRUE(tryGetTable("t"));
    }
    EXPECT_TRUE(waitFor([&] { return applier->getProgress().pending.empty(); }));
}

TEST_F(SharedCatalogApplierTest, BrokenTableDoesNotStopTheOthers)
{
    const UUID broken = makeUUID(8, 21);
    const UUID good = makeUUID(8, 22);
    const auto broken_version = createElsewhere(makeTable(broken, "broken", database_uuid, "x UInt8", "Log"));
    EXPECT_EQ(getErrorCode([&] { applier->waitForVersion(broken_version, broken, context); }), ErrorCodes::ASYNC_LOAD_FAILED);
    applier->waitForVersion(createElsewhere(makeTable(good, "good", database_uuid)), good, context);
    EXPECT_TRUE(tryGetTable("good"));
    EXPECT_TRUE(applier->getProgress().failed.contains(broken));

    /// It can be removed without the object.
    setStage(broken, CatalogObjectStage::Detached);
    EXPECT_TRUE(waitFor([&] { return applier->getProgress().failed.empty(); }));
}

/// The query may be stuck or gone after its commit: the record alone says that the table exists.
TEST_F(SharedCatalogApplierTest, TakesTheTableOfTheQueryByItsRecord)
{
    const UUID uuid = makeUUID(8, 31);
    const auto table = makeTable(uuid, "mine", database_uuid);
    const auto object = begin(table);
    const auto storage = makeStorage(uuid, DATABASE, "mine");
    object->setStorage(storage, table->record.create_query);
    ASSERT_EQ(creations.getAll().size(), 1u);

    const auto version = commit(object->makePromotion(*connection, {}));
    /// Nobody has called setCommitted.
    applier->waitForVersion(version, uuid, context);
    EXPECT_EQ(tryGetTable("mine"), storage);
    EXPECT_TRUE(creations.getAll().empty());
    EXPECT_TRUE(applier->getProgress().pending.empty());

    /// The query, or whoever finds out about it later, comes too late, and nothing is broken by that.
    creations.setCommitted({uuid}, version);
    EXPECT_EQ(getErrorCode([&] { object->makeFailure(*connection, 1); }), ErrorCodes::ABORTED);
    const auto released = object->release();
    EXPECT_FALSE(released.storage);
    EXPECT_FALSE(released.reservation);
    EXPECT_EQ(tryGetTable("mine"), storage);
}

TEST_F(SharedCatalogApplierTest, CommittedAndDroppedBeforeItWasTaken)
{
    const UUID uuid = makeUUID(8, 32);
    const auto table = makeTable(uuid, "short", database_uuid);
    auto object = begin(table);
    object->setStorage(makeStorage(uuid, DATABASE, "short"), table->record.create_query);
    const auto version = applier->getProgress().version;
    /// Nothing is published while the guard is held, so both commits are applied at once or one after another: the result is the same.
    {
        const auto guard = DatabaseCatalog::instance().getDDLGuard(DATABASE, "short", nullptr);
        creations.setCommitted({uuid}, commit(object->makePromotion(*connection, {})));
        setStage(uuid, CatalogObjectStage::Detached);
    }
    object.reset();
    applier->waitForVersion(version + 2, std::nullopt, context);
    EXPECT_FALSE(tryGetTable("short"));
    EXPECT_TRUE(waitFor([&] { return creations.getAll().empty() && !DatabaseCatalog::instance().hasUUIDMapping(uuid); }));
}

TEST_F(SharedCatalogApplierTest, BlockedPublicationHoldsNothing)
{
    auto & catalog = DatabaseCatalog::instance();
    auto guard = catalog.getDDLGuard(DATABASE, "z", nullptr);
    const auto database = connection->store->tryReadObject(connection->session->get(), database_uuid);
    CatalogPlan plan;
    for (const auto & [number, name] : std::map<UInt64, String>{{71, "a"}, {72, "z"}})
    {
        const auto table = makeTable(makeUUID(8, number), name, database_uuid);
        const auto intention = connection->store->beginObject(table->identity.uuid, table->record, *database);
        plan.targets.push_back(makeCatalogPromotion(intention.object, intention.lock, {}));
    }
    stripLocks(plan);
    const auto version = connection->store->commit(std::move(plan)).version;
    fetcher->wake();
    sleepForMilliseconds(300);
    EXPECT_LT(applier->getProgress().version, version);
    EXPECT_FALSE(tryGetTable("a"));
    /// Between the attempts the other name is free.
    EXPECT_TRUE(waitFor([&] { return catalog.tryGetDDLGuard(DATABASE, "a") != nullptr; }));
    guard.reset();
    applier->waitForVersion(version, std::nullopt, context);
    EXPECT_TRUE(tryGetTable("a"));
    EXPECT_TRUE(tryGetTable("z"));
}

/// The publication was held up, and meanwhile another server has renamed the table.
TEST_F(SharedCatalogApplierTest, RenamedBeforeTheFirstPublication)
{
    const UUID uuid = makeUUID(8, 91);
    auto guard = DatabaseCatalog::instance().getDDLGuard(DATABASE, "first", nullptr);
    createElsewhere(makeTable(uuid, "first", database_uuid));
    auto find_storage = [&]() -> StoragePtr
    {
        for (const auto & storage : connection->live_tables->getAll())
            if (storage->getStorageID().uuid == uuid)
                return storage;
        return nullptr;
    };
    ASSERT_TRUE(waitFor([&] { return find_storage() != nullptr; }));
    const auto storage = find_storage();
    EXPECT_EQ(storage->getStorageID().table_name, "first");

    CatalogPlan::Target target;
    target.uuid = uuid;
    target.before = connection->store->tryReadObject(connection->session->get(), uuid);
    target.after = target.before->record;
    target.after->name = "second";
    const auto version = commit(std::move(target));
    guard.reset();
    applier->waitForVersion(version, uuid, context);
    EXPECT_EQ(tryGetTable("second"), storage);
    EXPECT_FALSE(tryGetTable("first"));
    EXPECT_EQ(storage->getStorageID().table_name, "second");
}

TEST_F(SharedCatalogApplierTest, FailedCreationUnlocksTheUUID)
{
    const UUID uuid = makeUUID(8, 41);
    const auto table = makeTable(uuid, "failed", database_uuid);
    auto object = begin(table);
    object->setStorage(makeStorage(uuid, DATABASE, "failed"), table->record.create_query);
    applier->waitForVersion(commit(object->makeFailure(*connection, 1)), std::nullopt, context);
    creations.remove(uuid);
    applier->close(object->release());
    object.reset();

    EXPECT_FALSE(tryGetTable("failed"));
    EXPECT_TRUE(waitFor([&] { return !DatabaseCatalog::instance().hasUUIDMapping(uuid); }));
    const auto record = connection->store->tryReadObject(connection->session->get(), uuid)->record;
    EXPECT_EQ(record.stage, CatalogObjectStage::DropInProgress);
    EXPECT_EQ(record.drop_reason, CatalogDropReason::FailedCreate);
}

TEST_F(SharedCatalogApplierTest, NothingIsToldBeforeEverythingIsLoaded)
{
    if (!std::getenv("SMT_TESTKEEPER_LOCK_TESTS"))
        GTEST_SKIP() << "TestKeeper gives ephemeral nodes the owner 1 while its session id is 0, so the active check of writeProgress cannot pass";
    const auto zookeeper = connection->session->get();
    const auto path = connection->session->getPaths().replica("r1");
    /// The first version is written by the thread, not while the server is still loading.
    EXPECT_TRUE(waitFor([&] { return zookeeper->get(path) == toString(applier->getProgress().version); }));
    EXPECT_EQ(applier->writeProgress(), CatalogProgressWriteResult::Written);
}

/// ALTER does not make the table again: Memory would lose its data, and the queries would not find the table meanwhile.
TEST_F(SharedCatalogApplierTest, AlteredTableStaysTheSameObject)
{
    const UUID uuid = makeUUID(8, 81);
    applier->waitForVersion(createElsewhere(makeTable(uuid, "altered", database_uuid)), uuid, context);
    const auto storage = tryGetTable("altered");
    ASSERT_TRUE(storage);
    auto set_comment = [&](const String & comment)
    {
        CatalogPlan::Target target;
        target.uuid = uuid;
        target.before = connection->store->tryReadObject(connection->session->get(), uuid);
        target.after = target.before->record;
        target.after->create_query = makeTable(uuid, "altered", database_uuid)->record.create_query + " COMMENT '" + comment + "'";
        return commit(std::move(target));
    };
    auto get_comment = [&] { auto metadata = storage->getInMemoryMetadataPtr(context, true); return metadata->comment; };

    applier->waitForVersion(set_comment("first"), uuid, context);
    EXPECT_EQ(tryGetTable("altered"), storage);
    EXPECT_EQ(get_comment(), "first");

    /// While somebody else holds the lock of ALTER, the table works with the old definition, and the others are not held up.
    {
        const auto alter_lock = storage->lockForAlter(Poco::Timespan(0, 0));
        const auto version = set_comment("second");
        applier->waitForVersion(version, std::nullopt, context);
        EXPECT_TRUE(applier->getProgress().pending.contains(uuid));
        EXPECT_EQ(tryGetTable("altered"), storage);
        EXPECT_EQ(get_comment(), "first");
        /// Only the last definition matters.
        applier->waitForVersion(set_comment("third"), std::nullopt, context);
    }
    EXPECT_TRUE(waitFor([&] { return applier->getProgress().pending.empty(); }));
    EXPECT_EQ(get_comment(), "third");
    EXPECT_EQ(tryGetTable("altered"), storage);
}

/// The outer interpreter leaves empty lists in the query: the engine must still find out the columns by itself.
TEST(SharedCatalogS2, NormalizedQueryForTheInnerInterpreter)
{
    auto normalize = [](const String & query)
    {
        /// As the end of InterpreterCreateQuery::getTablePropertiesAndNormalizeCreateQuery.
        auto ast = parseCreate(query);
        auto & create = ast->as<ASTCreateQuery &>();
        if (!create.columns_list)
            create.set(create.columns_list, make_intrusive<ASTColumns>());
        auto & lists = *create.columns_list;
        for (auto * list : {&lists.columns, &lists.indices, &lists.constraints, &lists.projections})
            if (!*list)
                lists.set(*list, make_intrusive<ASTExpressionList>());
        return ast;
    };
    for (const auto * query : {"CREATE TABLE d.a ENGINE = Alias(d, t)", "CREATE TABLE d.f AS numbers(10)"})
    {
        const auto normalized = normalize(query);
        const auto inner = cloneNormalizedCreateQuery(normalized);
        EXPECT_FALSE(inner->as<const ASTCreateQuery &>().columns_list) << query;
        EXPECT_EQ(inner->formatWithSecretsOneLine(), parseCreate(query)->formatWithSecretsOneLine());
        /// The query itself is not changed.
        EXPECT_TRUE(normalized->as<const ASTCreateQuery &>().columns_list) << query;
    }

    const auto with_columns = cloneNormalizedCreateQuery(normalize("CREATE TABLE d.t (x UInt8, CONSTRAINT c CHECK x > 0) ENGINE = Memory"));
    const auto * lists = with_columns->as<const ASTCreateQuery &>().columns_list;
    ASSERT_TRUE(lists);
    ASSERT_TRUE(lists->columns);
    EXPECT_EQ(lists->columns->children.size(), 1u);
    ASSERT_TRUE(lists->constraints);
    EXPECT_EQ(lists->constraints->children.size(), 1u);
    EXPECT_FALSE(lists->indices);
    EXPECT_FALSE(lists->projections);
}

/// Both definitions are valid, but not the new maximum with the old minimum.
TEST_F(SharedCatalogApplierTest, MemorySettingsFollowTheDefinition)
{
    const UUID uuid = makeUUID(8, 83);
    auto object = *makeTable(uuid, "resized", database_uuid);
    const String definition = object.record.create_query;
    object.record.create_query = definition + " SETTINGS min_rows_to_keep = 5, max_rows_to_keep = 10";
    applier->waitForVersion(createElsewhere(std::make_shared<const CatalogObject>(object)), uuid, context);
    const auto storage = tryGetTable("resized");
    ASSERT_TRUE(storage);

    CatalogPlan::Target target;
    target.uuid = uuid;
    target.before = connection->store->tryReadObject(connection->session->get(), uuid);
    target.after = target.before->record;
    target.after->create_query = definition + " SETTINGS max_rows_to_keep = 3";
    applier->waitForVersion(commit(std::move(target)), uuid, context);

    EXPECT_FALSE(applier->getProgress().failed.contains(uuid));
    EXPECT_EQ(tryGetTable("resized"), storage);
    const auto & settings = typeid_cast<const StorageMemory &>(*storage).getMemorySettingsRef();
    EXPECT_EQ(settings[MemorySetting::min_rows_to_keep].value, 0u);
    EXPECT_EQ(settings[MemorySetting::max_rows_to_keep].value, 3u);
}

/// Wrong settings must be refused before they are in the catalog, also if the query changes something else as well.
TEST_F(SharedCatalogApplierTest, MemorySettingsAreCheckedBeforeTheCommit)
{
    const UUID uuid = makeUUID(8, 82);
    applier->waitForVersion(createElsewhere(makeTable(uuid, "limited", database_uuid)), uuid, context);
    const auto storage = tryGetTable("limited");
    ASSERT_TRUE(storage);

    AlterCommand settings;
    settings.type = AlterCommand::MODIFY_SETTING;
    settings.settings_changes.emplace_back("min_rows_to_keep", 100);
    settings.settings_changes.emplace_back("max_rows_to_keep", 10);
    AlterCommand comment;
    comment.type = AlterCommand::COMMENT_TABLE;
    comment.comment = "c";
    for (const auto & list : {std::vector<AlterCommand>{settings}, std::vector<AlterCommand>{settings, comment}})
    {
        AlterCommands commands;
        for (const auto & command : list)
            commands.push_back(command);
        const auto metadata = storage->getInMemoryMetadataPtr(context, true);
        commands.prepare(*metadata);
        auto replay_context = Context::createCopy(context);
        replay_context->setSharedCatalogDDL(std::make_shared<SharedCatalogDDL>());
        auto lock = storage->lockForAlter(Poco::Timespan(1, 0));
        EXPECT_EQ(getErrorCode([&] { storage->alter(commands, replay_context, lock); }), ErrorCodes::SETTING_CONSTRAINT_VIOLATION);
        const auto metadata_after = storage->getInMemoryMetadataPtr(context, true);
        EXPECT_EQ(metadata_after->comment, "");
    }
}

/// The answer to the multi that has created the root was lost, and the query still has the record as it was before it.
TEST_F(SharedCatalogApplierTest, FailureAfterAnUnknownRoot)
{
    if (!std::getenv("SMT_TESTKEEPER_LOCK_TESTS"))
        GTEST_SKIP() << "TestKeeper gives ephemeral nodes the owner 1 while its session id is 0, so the lock check of createOwnedRoot cannot pass";
    const UUID uuid = makeUUID(8, 51);
    const auto table = makeTable(uuid, "unknown_root", database_uuid, "x UInt8", "SharedMergeTree");
    const auto zookeeper = connection->session->get();
    auto intention = connection->store->beginObject(uuid, table->record, *connection->store->tryReadObject(zookeeper, database_uuid));
    CatalogPendingObject object(reserve(uuid), intention);

    SharedMergeTreeInstance instance;
    instance.zookeeper_path = "/clickhouse/tables/unknown_root";
    instance.path_on_disk = "shared_merge_tree/" + toString(uuid) + "/";
    instance.disk.metadata_type = "keeper";
    instance.disk.metadata_zookeeper_name = "default";
    instance.disk.metadata_zookeeper_path = "/clickhouse/disks/s3";
    instance.disk.object_storage_type = "s3";
    instance.disk.objects_namespace = "bucket";
    const auto root_czxid = connection->store->createOwnedRoot(
        intention, instance, {zkutil::makeCreateRequest(instance.zookeeper_path, "", zkutil::CreateMode::Persistent)}, "");
    EXPECT_EQ(object.getObject().identity.version, 0);

    commit(object.makeFailure(*connection, 1));
    const auto failed = connection->store->tryReadObject(zookeeper, uuid);
    EXPECT_EQ(failed->record.stage, CatalogObjectStage::DropInProgress);
    /// Whoever removes the table must know where it is.
    EXPECT_EQ(failed->record.getInstanceCzxid(), root_czxid);
    /// The second attempt does not repeat it for ever.
    EXPECT_EQ(getErrorCode([&] { object.makeFailure(*connection, 1); }), ErrorCodes::ABORTED);
}

/// The view and its inner table are made by their records, the view does not create the inner table once more.
TEST_F(SharedCatalogApplierTest, ViewWithInnerTableFromAnotherServer)
{
    const UUID view_uuid = makeUUID(8, 61);
    const UUID inner_uuid = makeUUID(8, 62);
    const UUID source_uuid = makeUUID(8, 63);
    applier->waitForVersion(createElsewhere(makeTable(source_uuid, "source", database_uuid)), source_uuid, context);

    auto view = makeTable(view_uuid, "view", database_uuid)->record;
    view.engine = "MaterializedView";
    view.create_query = "ATTACH MATERIALIZED VIEW _ UUID '" + toString(view_uuid) + "' TO INNER UUID '" + toString(inner_uuid)
        + "' (x UInt8) ENGINE = Memory AS SELECT x FROM s2_applier.source";
    auto inner = makeTable(inner_uuid, ".inner_id." + toString(view_uuid), database_uuid)->record;
    inner.main_uuid = view_uuid;
    inner.inner_role = CatalogInnerRole::Target;

    const auto database = connection->store->tryReadObject(connection->session->get(), database_uuid);
    const auto view_intention = connection->store->beginObject(view_uuid, view, *database);
    const auto inner_intention = connection->store->beginObject(inner_uuid, inner, *database);
    CatalogPlan plan;
    plan.targets.push_back(makeCatalogPromotion(view_intention.object, view_intention.lock, {inner_uuid}));
    plan.targets.push_back(makeCatalogPromotion(inner_intention.object, inner_intention.lock, {}));
    stripLocks(plan);
    const auto version = connection->store->commit(std::move(plan)).version;
    fetcher->wake();
    applier->waitForVersion(version, view_uuid, context);
    applier->waitForVersion(version, inner_uuid, context);

    const auto storage = tryGetTable("view");
    ASSERT_TRUE(storage);
    EXPECT_EQ(storage->getName(), "MaterializedView");
    EXPECT_TRUE(tryGetTable(".inner_id." + toString(view_uuid)));
    const auto views = DatabaseCatalog::instance().getDependentViews(StorageID(DATABASE, "source"));
    ASSERT_EQ(views.size(), 1u);
    EXPECT_EQ(views.front().table_name, "view");
}
