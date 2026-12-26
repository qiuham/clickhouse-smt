#include <gtest/gtest.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Backups/DDLAdjustingForBackupVisitor.h>
#include <Core/ServerSettings.h>
#include <Databases/DatabaseShared.h>
#include <Databases/DatabasesCommon.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalogQueryVersions.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ConstraintsDescription.h>
#include <Storages/MemorySettings.h>
#include <Storages/StorageMemory.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

#include <map>
#include <optional>
#include <vector>

using namespace DB;

namespace DB::ServerSetting
{
    extern const ServerSettingsString default_replica_name;
}

namespace
{

/// DatabaseCatalog is one for all tests.
UUID makeUUID(UInt64 test, UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x6666'0000 + test;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

CatalogObjectPtr makeDatabase(const UUID & uuid, const String & name, const String & engine)
{
    CatalogObject object;
    object.identity = {.uuid = uuid, .czxid = 5, .version = 0};
    object.record.kind = CatalogObjectKind::Database;
    object.record.stage = CatalogObjectStage::Created;
    object.record.name = name;
    object.record.engine = engine;
    object.record.create_query = "ATTACH DATABASE _ UUID '" + toString(uuid) + "' ENGINE = " + engine;
    object.record.operation_id = makeUUID(0, 1);
    return std::make_shared<const CatalogObject>(std::move(object));
}

CatalogObjectPtr makeTable(
    const UUID & uuid, const String & name, const UUID & parent, const String & engine = "Memory", std::optional<CatalogInstance> instance = {})
{
    CatalogObject object;
    object.identity = {.uuid = uuid, .czxid = 6, .version = 1};
    object.record.stage = CatalogObjectStage::Created;
    object.record.name = name;
    object.record.parent_uuid = parent;
    object.record.engine = engine;
    object.record.create_query = "ATTACH TABLE _ UUID '" + toString(uuid) + "' (x UInt8) ENGINE = " + engine;
    object.record.operation_id = makeUUID(0, 1);
    object.record.instance = std::move(instance);
    return std::make_shared<const CatalogObject>(std::move(object));
}

StoragePtr makeStorage(const UUID & uuid, const String & database, const String & name)
{
    ColumnsDescription columns;
    columns.add(ColumnDescription("x", std::make_shared<DataTypeUInt8>()));
    return std::make_shared<StorageMemory>(
        StorageID(database, name, uuid), std::move(columns), ConstraintsDescription{}, String{}, MemorySettings{});
}

/// Stands for a database whose tables are in another system: it finds them itself, and has the UUID of its record.
class ExternalDatabase final : public DatabaseWithOwnTablesBase
{
public:
    ExternalDatabase(const String & name_, const UUID & uuid_, ContextPtr context_)
        : DatabaseWithOwnTablesBase(name_, "ExternalDatabase", context_), uuid(uuid_) {}
    String getEngineName() const override { return "MySQL"; }
    UUID getUUID() const override { return uuid; }

protected:
    ASTPtr getCreateDatabaseQueryImpl() const override { return nullptr; }

private:
    const UUID uuid;
};

struct Published
{
    CatalogLocalSlots slots;
    Int32 version = 0;

    void want(const CatalogObjectPtr & object)
    {
        const UUID uuid = object->identity.uuid;
        slots.want(uuid, object, 0, [&] { return std::make_shared<TemporaryLockForUUIDDirectory>(uuid); });
    }

    void publish()
    {
        auto & catalog = DatabaseCatalog::instance();
        const Int32 new_version = ++version;
        auto snapshot = makeSharedCatalogSnapshot(slots, {.version = new_version, .first_seq = 0, .last_seq = new_version - 1}, new_version);
        const auto diff = makeSharedCatalogDiff(catalog.getSharedCatalogSnapshot(), *snapshot,
            [](const CatalogRecord &, const QualifiedTableName & table)
            {
                SharedCatalogDiff::Dependencies result;
                result.table = table;
                return result;
            });
        ASSERT_FALSE(catalog.publishSharedCatalog(diff, std::move(snapshot)));
    }

    ~Published()
    {
        std::vector<UUID> uuids;
        for (const auto & [uuid, _] : slots.getAll())
            uuids.push_back(uuid);
        for (const auto & uuid : uuids)
            slots.unwant(uuid);
        publish();
    }
};

ASTPtr parseCreate(const String & query)
{
    ParserCreateQuery parser;
    return parseQuery(parser, query, 0, 0, 0);
}

String getEngineArgument(const ASTPtr & create, size_t index)
{
    return create->as<const ASTCreateQuery &>().storage->engine->arguments->children.at(index)->as<const ASTLiteral &>().value.safeGet<String>();
}

}

TEST(SharedCatalogS6, DatabaseEngines)
{
    for (const auto * engine : {"Shared", "MySQL", "PostgreSQL", "DataLakeCatalog"})
    {
        EXPECT_TRUE(isDatabaseEngineAllowedInSharedCatalog(engine)) << engine;
        EXPECT_TRUE(SharedDatabaseCatalog::isDatabaseEngineSupported(engine)) << engine;
        EXPECT_EQ(hasDatabaseTablesInSharedCatalog(engine), String(engine) == "Shared") << engine;
    }
    for (const auto * engine : {"Atomic", "Replicated", "Remote", "MaterializedPostgreSQL", "SQLite", "S3", "Memory", "shared", ""})
        EXPECT_FALSE(isDatabaseEngineAllowedInSharedCatalog(engine)) << engine;
}

/// The definition of an external database is in the catalog, its tables are not: they are found by the database, as without the catalog.
TEST(SharedCatalogS6, TablesOfAnExternalDatabase)
{
    auto context = Context::createCopy(getContext().context);
    auto & catalog = DatabaseCatalog::instance();
    const UUID shared_uuid = makeUUID(1, 1);
    const UUID external_uuid = makeUUID(1, 2);
    const UUID local_uuid = makeUUID(1, 3);

    Published published;
    published.want(makeDatabase(shared_uuid, "s6_shared", "Shared"));
    const auto shared = std::make_shared<DatabaseShared>("s6_shared", shared_uuid);
    published.slots.setBuilt(shared_uuid, shared, nullptr);
    published.want(makeDatabase(external_uuid, "s6_external", "MySQL"));
    const auto external = std::make_shared<ExternalDatabase>("s6_external", external_uuid, context);
    const auto storage = makeStorage(UUIDHelpers::Nil, "s6_external", "t");
    external->attachTable(context, "t", storage, {});
    published.slots.setBuilt(external_uuid, external, nullptr);
    published.publish();

    const auto snapshot = catalog.getSharedCatalogSnapshot();
    EXPECT_TRUE(snapshot->names->tables.contains(shared_uuid));
    EXPECT_FALSE(snapshot->names->tables.contains(external_uuid));

    /// Whose a database is depends on the object, and not on its engine.
    const auto local = std::make_shared<ExternalDatabase>("s6_local", local_uuid, context);
    EXPECT_TRUE(catalog.isPublishedDatabase(external));
    EXPECT_FALSE(catalog.isPublishedDatabase(local));
    EXPECT_FALSE(catalog.isPublishedDatabase(std::make_shared<ExternalDatabase>("s6_external", external_uuid, context)));
    EXPECT_TRUE(SharedDatabaseCatalog::hasTablesOf(shared));
    EXPECT_FALSE(SharedDatabaseCatalog::hasTablesOf(external));
    EXPECT_FALSE(SharedDatabaseCatalog::hasTablesOf(nullptr));

    auto check_lookups = [&]
    {
        EXPECT_EQ(catalog.getTable(StorageID("s6_external", "t"), context), storage);
        EXPECT_FALSE(catalog.tryGetTable(StorageID("s6_external", "nothing"), context));
        EXPECT_FALSE(catalog.tryGetTable(StorageID("s6_shared", "t"), context));
    };
    check_lookups();
    EXPECT_FALSE(catalog.tryGetUUIDByNamesOfQuery(StorageID("s6_external", "t"), context));
    /// A SELECT, which keeps its names.
    context->keepSharedCatalogNames();
    check_lookups();
    EXPECT_FALSE(catalog.tryGetUUIDByNamesOfQuery(StorageID("s6_external", "t"), context));
    EXPECT_EQ(catalog.tryGetUUIDByNamesOfQuery(StorageID("s6_shared", "t"), context), std::make_optional(UUIDHelpers::Nil));
}

TEST(SharedCatalogS6, TablesForBackup)
{
    auto context = Context::createCopy(getContext().context);
    const UUID database_uuid = makeUUID(2, 1);
    const UUID ready = makeUUID(2, 11);
    const UUID broken = makeUUID(2, 12);

    Published published;
    published.want(makeDatabase(database_uuid, "s6_backup", "Shared"));
    const auto database = std::make_shared<DatabaseShared>("s6_backup", database_uuid);
    published.slots.setBuilt(database_uuid, database, nullptr);
    published.want(makeTable(ready, "ready", database_uuid));
    const auto storage = makeStorage(ready, "s6_backup", "ready");
    published.slots.setBuilt(ready, nullptr, storage);
    SharedMergeTreeInstance instance;
    instance.zookeeper_path = "/clickhouse/tables/x/default";
    instance.root_czxid = 7;
    published.want(makeTable(broken, "broken", database_uuid, "SharedMergeTree ORDER BY x", instance));
    published.slots.setFailed(broken, "some reason", 0);
    published.publish();

    const auto tables = database->getTablesForBackup([](const String &) { return true; }, context);
    ASSERT_EQ(tables.size(), 2u);
    std::map<String, StoragePtr> storages;
    for (const auto & [query, table] : tables)
    {
        const auto & create = query->as<const ASTCreateQuery &>();
        EXPECT_EQ(create.getDatabase(), "s6_backup");
        EXPECT_FALSE(create.attach);
        storages[create.getTable()] = table;
    }
    EXPECT_EQ(storages.at("ready"), storage);
    /// Its definition is in the backup all the same, and the other servers give the data by the path of the record.
    EXPECT_EQ(storages.at("broken"), nullptr);
    EXPECT_EQ(SharedDatabaseCatalog::tryGetKeeperPathOfTable(broken), std::make_optional(instance.zookeeper_path));
    EXPECT_FALSE(SharedDatabaseCatalog::tryGetKeeperPathOfTable(ready));
    EXPECT_FALSE(SharedDatabaseCatalog::tryGetKeeperPathOfTable(makeUUID(2, 99)));

    EXPECT_EQ(database->getTablesForBackup([](const String & name) { return name == "ready"; }, context).size(), 1u);
}

/// With the default settings of the server: /clickhouse/tables/{uuid}/{shard} and {replica}.
TEST(SharedCatalogS6, KeeperPathInBackup)
{
    const auto context = getContext().context;
    const UUID uuid = makeUUID(3, 1);
    auto adjust = [&](const String & path, const String & replica)
    {
        const auto query = parseCreate(
            "CREATE TABLE d.t UUID '" + toString(uuid) + "' (x UInt8) ENGINE = SharedMergeTree('" + path + "', '" + replica + "') ORDER BY x");
        restoreDefaultKeeperPath(query, context);
        return getEngineArgument(query, 0);
    };
    const String replica = context->getServerSettings()[ServerSetting::default_replica_name].value;
    const String default_path = "/clickhouse/tables/{uuid}/{shard}";
    EXPECT_EQ(adjust(default_path, replica), default_path);
    EXPECT_EQ(adjust("/clickhouse/tables/" + toString(uuid) + "/default", replica), default_path);
    /// What the user has given stays: RESTORE finds that it is occupied if the table is still there.
    EXPECT_EQ(adjust("/my/path", replica), "/my/path");
    EXPECT_EQ(adjust("/clickhouse/tables/" + toString(makeUUID(3, 2)) + "/default", replica),
        "/clickhouse/tables/" + toString(makeUUID(3, 2)) + "/default");
}

TEST(SharedCatalogS6, TablesThatCannotBeRestored)
{
    auto find_reason = [](const String & query)
    {
        return findReasonTableIsNotAllowedInSharedDatabase(parseCreate(query)->as<const ASTCreateQuery &>());
    };
    for (const auto * query : {"CREATE TABLE t (x UInt8) ENGINE = SharedMergeTree ORDER BY x", "CREATE VIEW v AS SELECT 1", "CREATE TABLE t (x UInt8) ENGINE = Null",
             "CREATE MATERIALIZED VIEW v ENGINE = SharedMergeTree ORDER BY x AS SELECT x FROM t"})
        EXPECT_FALSE(find_reason(query)) << query;
    for (const auto & [query, engine] : std::map<String, String>{
             {"CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x", "`MergeTree`"},
             {"CREATE TABLE t (x UInt8) ENGINE = ReplicatedMergeTree ORDER BY x", "`ReplicatedMergeTree`"},
             {"CREATE TABLE t (x UInt8) ENGINE = Buffer(d, t, 1, 1, 1, 1, 1, 1, 1)", "`Buffer`"},
             {"CREATE MATERIALIZED VIEW v ENGINE = MergeTree ORDER BY x AS SELECT x FROM t", "inner table"}})
    {
        const auto reason = find_reason(query);
        ASSERT_TRUE(reason) << query;
        EXPECT_TRUE(reason->contains(engine)) << *reason;
    }
}

TEST(SharedCatalogS6, TablesOfAQuery)
{
    const auto context = getContext().context;
    const UUID database_uuid = makeUUID(4, 1);
    const UUID first = makeUUID(4, 11);
    const UUID second = makeUUID(4, 12);

    CatalogLocalSlots slots;
    for (const auto & object : {makeDatabase(database_uuid, "s6_query", "Shared"), makeTable(first, "a", database_uuid), makeTable(second, "b", database_uuid)})
        slots.want(object->identity.uuid, object, 0, [&] { return std::make_shared<TemporaryLockForUUIDDirectory>(object->identity.uuid); });
    const auto snapshot = makeSharedCatalogSnapshot(slots, {}, 1);

    auto make_table_node = [&](const UUID & uuid, const String & name) -> QueryTreeNodePtr
    {
        return std::make_shared<TableNode>(makeStorage(uuid, "s6_query", name), context);
    };
    EXPECT_EQ(collectCatalogTablesOfQuery(make_table_node(first, "a"), *snapshot), std::vector<UUID>{first});
    EXPECT_TRUE(collectCatalogTablesOfQuery(make_table_node(makeUUID(4, 99), "other"), *snapshot).empty());
    EXPECT_TRUE(collectCatalogTablesOfQuery(make_table_node(UUIDHelpers::Nil, "without_uuid"), *snapshot).empty());

    /// SELECT ... FROM b WHERE (a table in an expression), and the same table twice.
    auto subquery = std::make_shared<QueryNode>(Context::createCopy(context));
    subquery->getJoinTreeNode() = make_table_node(first, "a");
    auto query = std::make_shared<QueryNode>(Context::createCopy(context));
    query->getJoinTreeNode() = make_table_node(second, "b");
    query->getWhere() = subquery;
    query->getProjection().getNodes().push_back(make_table_node(first, "a"));
    EXPECT_EQ(collectCatalogTablesOfQuery(query, *snapshot), (std::vector<UUID>{first, second}));
}

TEST(SharedCatalogS6, VersionsOfTheOtherServers)
{
    std::map<String, Int32> in_keeper{{"r1", 5}, {"r2", 3}};
    size_t reads = 0;
    Strings asked;
    const auto read = [&](const Strings & replicas)
    {
        ++reads;
        asked = replicas;
        std::map<String, Int32> result;
        for (const auto & replica : replicas)
            if (const auto it = in_keeper.find(replica); it != in_keeper.end())
                result.insert(*it);
        return result;
    };

    CatalogReplicaVersions versions;
    EXPECT_TRUE(versions.wait(3, {"r1", "r2"}, 0, read).empty());
    EXPECT_EQ(reads, 1u);
    /// It is known already.
    EXPECT_TRUE(versions.wait(2, {"r1", "r2"}, 0, read).empty());
    EXPECT_TRUE(versions.wait(5, {"r1"}, 0, read).empty());
    EXPECT_EQ(reads, 1u);
    /// Only about the one that is behind. A server that is not registered is behind as well.
    EXPECT_EQ(versions.wait(5, {"r1", "r2", "gone"}, 0, read), (Strings{"r2", "gone"}));
    EXPECT_EQ(asked, (Strings{"r2", "gone"}));

    /// It gets there while the query waits.
    const auto read_and_advance = [&](const Strings & replicas)
    {
        auto result = read(replicas);
        ++in_keeper["r2"];
        return result;
    };
    EXPECT_TRUE(versions.wait(6, {"r2"}, 60'000, read_and_advance).empty());

    /// The query is killed.
    EXPECT_THROW(versions.wait(100, {"r1"}, 60'000, [](const Strings &) -> std::map<String, Int32> { throw Exception(1, "killed"); }), Exception);
}
