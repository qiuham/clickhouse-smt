#include <gtest/gtest.h>

#include <Core/ServerUUID.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalogOnCluster.h>
#include <Interpreters/SharedCatalogStateFetcher.h>
#include <Interpreters/SharedCatalogStore.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <algorithm>
#include <optional>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_IS_PROHIBITED;
}

namespace
{

UUID makeUUID(UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x4444;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

const UUID database_a = makeUUID(1);
const UUID database_b = makeUUID(2);
const UUID view_uuid = makeUUID(11);
const UUID inner_uuid = makeUUID(12);
const UUID refresh_uuid = makeUUID(13);
const UUID table_uuid = makeUUID(14);

const CatalogPaths paths("/clickhouse/shared_catalog");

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

ASTPtr parse(const String & query)
{
    ParserQuery parser(query.data() + query.size());
    return parseQuery(parser, query, 0, 0, 0);
}

CatalogRecord makeDatabase(const String & name, const UUID & uuid)
{
    CatalogRecord record;
    record.kind = CatalogObjectKind::Database;
    record.stage = CatalogObjectStage::Created;
    record.name = name;
    record.engine = "Shared";
    record.create_query = "ATTACH DATABASE _ UUID '" + toString(uuid) + "' ENGINE = Shared";
    record.operation_id = makeUUID(100);
    return record;
}

CatalogRecord makeTable(const String & name, const String & definition = "(`x` UInt8) ENGINE = Memory", const String & engine = "Memory")
{
    CatalogRecord record;
    record.stage = CatalogObjectStage::Created;
    record.name = name;
    record.parent_uuid = database_a;
    record.engine = engine;
    record.create_query = "ATTACH TABLE _ UUID '" + toString(table_uuid) + "' " + definition;
    record.operation_id = makeUUID(100);
    return record;
}

CatalogRecord makeView(const String & definition, const String & engine = "View")
{
    auto record = makeTable("v", "", engine);
    record.create_query = definition;
    return record;
}

CatalogObject makeObject(const UUID & uuid, CatalogRecord record, Int32 version = 3)
{
    return {.identity = {.uuid = uuid, .czxid = 5, .version = version}, .record = std::move(record)};
}

void setObject(CatalogTargetState & state, const UUID & uuid, CatalogRecord record)
{
    state.objects[uuid] = std::make_shared<const CatalogObject>(makeObject(uuid, std::move(record)));
}

/// Database a with a view, its inner table and a table; database b is empty.
CatalogTargetState makeState()
{
    CatalogTargetState state;
    setObject(state, database_a, makeDatabase("a", database_a));
    setObject(state, database_b, makeDatabase("b", database_b));
    auto view = makeTable("v", "", "MaterializedView");
    view.inner_uuids = {inner_uuid};
    setObject(state, view_uuid, view);
    auto inner = makeTable(".inner_id." + toString(view_uuid));
    inner.main_uuid = view_uuid;
    inner.inner_role = CatalogInnerRole::Target;
    setObject(state, inner_uuid, inner);
    setObject(state, table_uuid, makeTable("t"));
    return state;
}

const CatalogRecord & getAfter(const std::vector<CatalogPlan::Target> & targets, const UUID & uuid)
{
    return *std::ranges::find_if(targets, [&](const auto & target) { return target.uuid == uuid; })->after;
}

struct TestCatalog
{
    zkutil::ZooKeeperPtr zookeeper;
    std::shared_ptr<const CatalogSession> session;
    std::shared_ptr<const CatalogStore> store;

    TestCatalog()
    {
        tryRegisterFunctions();
        getContext();
        ServerUUID::setRandomForUnitTests();
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        zookeeper = zkutil::ZooKeeper::create(args, nullptr, nullptr);
        initializeCatalogRoot(zookeeper, paths);
        session = std::make_shared<const CatalogSession>([keeper = zookeeper] { return keeper; }, paths);
        store = std::make_shared<const CatalogStore>(session);
        for (const auto & [uuid, name] : {std::pair{database_a, "a"}, std::pair{database_b, "b"}})
        {
            CatalogPlan::Target target;
            target.uuid = uuid;
            target.after = makeDatabase(name, uuid);
            commit({target});
        }
    }

    CatalogObject read(const UUID & uuid) const { return *store->tryReadObject(zookeeper, uuid); }

    CatalogCommitResult commit(std::vector<CatalogPlan::Target> targets) const
    {
        CatalogPlan plan;
        plan.targets = std::move(targets);
        plan.history_seq = readCatalogVersions(zookeeper, paths).last_seq;
        return store->commit(std::move(plan));
    }

    void createTable(const UUID & uuid, CatalogRecord record) const
    {
        const auto intention = store->beginObject(uuid, std::move(record), read(database_a));
        auto target = makeCatalogPromotion(intention.object, intention.lock, {});
        /// TestKeeper does not give the ephemeral nodes the owner that the client expects.
        target.lock.reset();
        intention.lock->detach();
        zookeeper->remove(intention.lock->getPath());
        commit({target});
    }

    CatalogTargetStatePtr readState() const { return CatalogStateReader(paths, {}).fetchFull(zookeeper, 0, nullptr).state; }
};

StorageInMemoryMetadata makeMetadata(const Strings & columns, const String & comment)
{
    StorageInMemoryMetadata metadata;
    ColumnsDescription description;
    for (const auto & name : columns)
        description.add(ColumnDescription(name, std::make_shared<DataTypeUInt8>()));
    metadata.setColumns(description);
    metadata.setComment(comment);
    return metadata;
}

}

TEST(SharedCatalogS4, SupportedAlters)
{
    auto check = [](const String & query)
    {
        const auto ast = parse(query);
        return getErrorCode([&] { checkCatalogAlterIsSupported(ast->as<const ASTAlterQuery &>()); });
    };
    /// The structure, the settings and the comment together.
    EXPECT_EQ(check("ALTER TABLE t ADD COLUMN y UInt8, MODIFY COMMENT 'c', MODIFY SETTING merge_with_ttl_timeout = 1"), 0);
    EXPECT_EQ(check("ALTER TABLE t MODIFY QUERY SELECT 1"), 0);
    EXPECT_EQ(check("ALTER DATABASE d MODIFY COMMENT 'c'"), 0);
    /// More than one segment of commands.
    EXPECT_EQ(check("ALTER TABLE t ADD COLUMN y UInt8, UPDATE x = 1 WHERE 1"), ErrorCodes::QUERY_IS_PROHIBITED);
    EXPECT_EQ(check("ALTER TABLE t MODIFY COMMENT 'c', DROP PARTITION 1"), ErrorCodes::QUERY_IS_PROHIBITED);
    EXPECT_EQ(check("ALTER DATABASE d MODIFY SETTING x = 1"), ErrorCodes::NOT_IMPLEMENTED);
    EXPECT_EQ(check("ALTER TABLE t MODIFY REFRESH EVERY 1 HOUR"), 0);
}

TEST(SharedCatalogS4, WhatIsChangedInPlace)
{
    tryRegisterFunctions();
    auto table = [](const String & definition, const String & engine = "Memory") { return makeTable("t", definition, engine); };
    const auto memory = table("(`x` UInt8) ENGINE = Memory");
    EXPECT_TRUE(canUpdateCatalogObjectInPlace(memory, table("(`x` UInt8) ENGINE = Memory SETTINGS max_rows_to_keep = 5")));
    EXPECT_TRUE(canUpdateCatalogObjectInPlace(memory, table("(`x` UInt8) ENGINE = Memory COMMENT 'c'")));
    EXPECT_FALSE(canUpdateCatalogObjectInPlace(memory, table("(`x` UInt16) ENGINE = Memory")));
    EXPECT_FALSE(canUpdateCatalogObjectInPlace(memory, table("(`x` UInt8) ENGINE = Null", "Null")));
    EXPECT_TRUE(canUpdateCatalogObjectInPlace(
        table("(`x` UInt8) ENGINE = Null", "Null"), table("(`x` UInt8, `y` UInt8) ENGINE = Null", "Null")));
    EXPECT_TRUE(canUpdateCatalogObjectInPlace(
        table("(`x` UInt8) ENGINE = SharedMergeTree ORDER BY x", "SharedMergeTree"),
        table("(`x` UInt8, `y` UInt8) ENGINE = SharedMergeTree ORDER BY x", "SharedMergeTree")));

    const auto view = makeView("ATTACH VIEW _ (`x` UInt8) AS SELECT x FROM a.t");
    EXPECT_TRUE(canUpdateCatalogObjectInPlace(view, makeView("ATTACH VIEW _ (`y` UInt8) AS SELECT y FROM a.t")));
    /// The refresh task has a state of its own.
    const auto refreshable = makeView(
        "ATTACH MATERIALIZED VIEW _ REFRESH EVERY 1 HOUR TO a.t2 (`x` UInt8) AS SELECT x FROM a.t", "MaterializedView");
    EXPECT_FALSE(canUpdateCatalogObjectInPlace(
        makeView("ATTACH MATERIALIZED VIEW _ TO a.t2 (`x` UInt8) AS SELECT x FROM a.t", "MaterializedView"), refreshable));
    EXPECT_TRUE(canUpdateCatalogObjectInPlace(refreshable, makeView(
        "ATTACH MATERIALIZED VIEW _ REFRESH EVERY 2 HOUR TO a.t2 (`x` UInt8) AS SELECT x FROM a.t3", "MaterializedView")));
    EXPECT_FALSE(canUpdateCatalogObjectInPlace(refreshable, makeView(
        "ATTACH MATERIALIZED VIEW _ REFRESH EVERY 1 HOUR APPEND TO a.t2 (`x` UInt8) AS SELECT x FROM a.t", "MaterializedView")));
}

TEST(SharedCatalogS4, SlotRemembersWhatTheObjectIs)
{
    getContext();
    auto make = [](const String & definition, Int32 version)
    {
        return std::make_shared<const CatalogObject>(makeObject(table_uuid, makeTable("t", definition), version));
    };
    const String structure = "(`x` UInt8) ENGINE = Memory";
    CatalogLocalSlots slots;
    auto want = [&](const CatalogObjectPtr & object)
    {
        return slots.want(table_uuid, object, 0, [] { return std::make_shared<TemporaryLockForUUIDDirectory>(table_uuid); });
    };
    want(make(structure, 1));
    slots.setBuilt(table_uuid, nullptr, nullptr);
    const auto & slot = *slots.tryGet(table_uuid);
    EXPECT_TRUE(slot.isAligned());
    EXPECT_FALSE(slots.getNextRetryTime());

    /// Only the version.
    EXPECT_FALSE(want(make(structure, 2)));
    EXPECT_TRUE(slot.isAligned());

    EXPECT_FALSE(want(make(structure + " COMMENT 'a'", 3)));
    EXPECT_FALSE(slot.isAligned());
    EXPECT_EQ(slot.state, CatalogLocalSlot::State::Ready);
    slots.setNotAligned(table_uuid, "error", 700);
    EXPECT_EQ(slots.getNextRetryTime(), 700u);

    /// A newer definition is tried at once, and the older one never.
    EXPECT_FALSE(want(make(structure + " COMMENT 'b'", 4)));
    EXPECT_EQ(slot.align_at_ms, 0u);
    EXPECT_TRUE(slot.alignment_error.empty());
    slots.setAligned(table_uuid);
    EXPECT_TRUE(slot.isAligned());
    EXPECT_TRUE(slot.definition.contains("COMMENT 'b'"));

    /// Taken back because it could not be applied: there is nothing to do, and nothing to complain about.
    want(make(structure + " COMMENT 'c'", 5));
    slots.setNotAligned(table_uuid, "error", 900);
    want(make(structure + " COMMENT 'b'", 6));
    EXPECT_TRUE(slot.isAligned());
    EXPECT_TRUE(slot.alignment_error.empty());
    EXPECT_EQ(slot.alignment_failures, 0u);
    EXPECT_EQ(slot.align_at_ms, 0u);
    EXPECT_FALSE(slots.getNextRetryTime());

    /// Compared with the object, not with the definition before.
    EXPECT_TRUE(want(make("(`x` UInt16) ENGINE = Memory", 7)));
    EXPECT_EQ(slot.state, CatalogLocalSlot::State::Releasing);
}

TEST(SharedCatalogS4, RenameOfAGroup)
{
    auto state = makeState();
    /// In the same database the inner table stays as it is: its name is by the UUID.
    auto targets = makeCatalogRenameTargets(state, view_uuid, database_a, "w");
    ASSERT_EQ(targets.size(), 1u);
    EXPECT_EQ(targets.front().after->name, "w");

    auto refresh = makeTable(".tmp.inner_id." + toString(view_uuid));
    refresh.main_uuid = view_uuid;
    refresh.inner_role = CatalogInnerRole::RefreshTmp;
    setObject(state, refresh_uuid, refresh);
    targets = makeCatalogRenameTargets(state, view_uuid, database_b, "w");
    ASSERT_EQ(targets.size(), 3u);
    for (const auto & target : targets)
        EXPECT_EQ(target.after->parent_uuid, database_b);
    EXPECT_EQ(getAfter(targets, inner_uuid).name, ".inner_id." + toString(view_uuid));
    EXPECT_EQ(getErrorCode([&] { makeCatalogRenameTargets(state, inner_uuid, database_a, "w"); }), ErrorCodes::BAD_ARGUMENTS);
}

TEST(SharedCatalogS4, ExchangeOfGroups)
{
    auto state = makeState();
    auto other = makeTable("t2");
    other.parent_uuid = database_b;
    setObject(state, table_uuid, other);
    const auto targets = makeCatalogExchangeTargets(state, view_uuid, table_uuid);
    ASSERT_EQ(targets.size(), 3u);
    EXPECT_EQ(getAfter(targets, view_uuid).name, "t2");
    EXPECT_EQ(getAfter(targets, view_uuid).parent_uuid, database_b);
    EXPECT_EQ(getAfter(targets, inner_uuid).parent_uuid, database_b);
    EXPECT_EQ(getAfter(targets, table_uuid).name, "v");
    EXPECT_EQ(getAfter(targets, table_uuid).parent_uuid, database_a);
    EXPECT_EQ(getErrorCode([&] { makeCatalogExchangeTargets(state, table_uuid, inner_uuid); }), ErrorCodes::BAD_ARGUMENTS);
}

TEST(SharedCatalogS4, RenameAndExchangeInKeeper)
{
    const TestCatalog catalog;
    const UUID second = makeUUID(15);
    catalog.createTable(table_uuid, makeTable("t"));
    catalog.createTable(second, makeTable("t2"));
    auto get_uuid = [&](const UUID & database, const String & name)
    {
        String uuid;
        catalog.zookeeper->tryGet(paths.tableName(database, name), uuid);
        return uuid;
    };

    /// The name is taken: nothing is changed.
    const auto version = catalog.readState()->versions.version;
    EXPECT_EQ(catalog.commit(makeCatalogRenameTargets(*catalog.readState(), table_uuid, database_a, "t2")).status,
        CatalogCommitResult::Status::NameExists);
    EXPECT_EQ(catalog.readState()->versions.version, version);

    catalog.commit(makeCatalogRenameTargets(*catalog.readState(), table_uuid, database_b, "t"));
    EXPECT_EQ(get_uuid(database_a, "t"), "");
    EXPECT_EQ(get_uuid(database_b, "t"), toString(table_uuid));

    catalog.commit(makeCatalogExchangeTargets(*catalog.readState(), table_uuid, second));
    EXPECT_EQ(get_uuid(database_a, "t2"), toString(table_uuid));
    EXPECT_EQ(get_uuid(database_b, "t"), toString(second));
    EXPECT_TRUE(findCatalogStateProblems(*catalog.readState()).empty());
}

/// The requests of the catalog are a part of the multi of the table.
TEST(SharedCatalogS4, AlterInTheMultiOfTheTable)
{
    const TestCatalog catalog;
    catalog.createTable(table_uuid, makeTable("t"));
    const auto context = Context::createCopy(getContext().context);
    const auto database = catalog.read(database_a);
    size_t plans = 0;
    auto make_plan = [&](CatalogRecord record)
    {
        ++plans;
        CatalogPlan plan;
        CatalogPlan::Target target;
        target.uuid = table_uuid;
        target.before = catalog.read(table_uuid);
        target.after = std::move(record);
        plan.targets.push_back(std::move(target));
        plan.parents.push_back(catalog.read(database_a));
        plan.history_seq = readCatalogVersions(catalog.zookeeper, paths).last_seq;
        return plan;
    };
    auto make_alter = [&]
    {
        return std::make_unique<CatalogTableAlter>(catalog.store, paths.uuids(), catalog.read(table_uuid), "a", make_plan);
    };
    auto send = [&](const Coordination::Requests & requests, Coordination::Responses & responses)
    {
        return catalog.zookeeper->tryMulti(requests, responses);
    };

    auto alter = make_alter();
    auto requests = alter->makeRequests(makeMetadata({"x"}, "first"), context);
    /// Not sent: it is not found.
    EXPECT_FALSE(alter->findOutcome(catalog.zookeeper));
    EXPECT_FALSE(alter->getCommittedVersion());

    /// Something it depends on gets a new version before it is sent: it is read again, and the next attempt succeeds.
    CatalogPlan::Target bump;
    bump.uuid = database_a;
    bump.before = database;
    bump.after = database.record;
    catalog.commit({bump});
    Coordination::Responses responses;
    requests = alter->makeRequests(makeMetadata({"x"}, "first"), context);
    auto code = send(requests, responses);
    ASSERT_NE(code, Coordination::Error::ZOK);
    alter->onRefused(code, responses);
    requests = alter->makeRequests(makeMetadata({"x"}, "first"), context);
    responses.clear();
    ASSERT_EQ(send(requests, responses), Coordination::Error::ZOK);
    /// Both ways to learn about it.
    EXPECT_TRUE(alter->findOutcome(catalog.zookeeper));
    alter->onCommitted(responses);
    EXPECT_EQ(alter->getCommittedVersion(), catalog.readState()->versions.version);
    EXPECT_EQ(plans, 1u);
    EXPECT_EQ(getCatalogComment(catalog.read(table_uuid).record), "first");

    /// The table was altered after this query had begun: an error at once.
    auto late = make_alter();
    requests = late->makeRequests(makeMetadata({"x"}, "late"), context);
    make_alter()->commit(makeMetadata({"x"}, "second"), context);
    responses.clear();
    code = send(requests, responses);
    ASSERT_NE(code, Coordination::Error::ZOK);
    EXPECT_EQ(getErrorCode([&] { late->onRefused(code, responses); }), ErrorCodes::ABORTED);
    EXPECT_EQ(getCatalogComment(catalog.read(table_uuid).record), "second");

    /// The other servers would have to make the table again.
    EXPECT_EQ(getErrorCode([&] { make_alter()->commit(makeMetadata({"x", "y"}, ""), context); }), ErrorCodes::NOT_IMPLEMENTED);
}

TEST(SharedCatalogS4, DatabasesOfOnCluster)
{
    auto get = [](const String & query) { return getDatabasesOfOnClusterQuery(parse(query), "current"); };
    EXPECT_EQ(get("DROP TABLE t ON CLUSTER c"), Strings{"current"});
    EXPECT_EQ(get("ALTER TABLE d.t ON CLUSTER c ADD COLUMN x UInt8"), Strings{"d"});
    EXPECT_EQ(get("UNDROP TABLE d.t ON CLUSTER c"), Strings{"d"});
    EXPECT_EQ(get("CREATE TABLE d.t ON CLUSTER c (x UInt8) ENGINE = Memory"), Strings{"d"});
    EXPECT_EQ(get("DROP DATABASE d ON CLUSTER c"), Strings{"d"});
    EXPECT_EQ(get("ALTER DATABASE d ON CLUSTER c MODIFY COMMENT 'c'"), Strings{"d"});
    EXPECT_EQ(get("RENAME TABLE d.t TO t2, d2.t TO d.t3 ON CLUSTER c"), (Strings{"d", "current", "d2"}));
    EXPECT_EQ(get("EXCHANGE TABLES d.t AND d2.t ON CLUSTER c"), (Strings{"d", "d2"}));
    /// The data commands as well: a shared table must be changed only once. DELETE is rewritten to one of the other two.
    EXPECT_EQ(get("UPDATE d.t ON CLUSTER c SET x = x + 1 WHERE 1"), Strings{"d"});
    EXPECT_EQ(get("ALTER TABLE d.t ON CLUSTER c UPDATE x = x + 1 WHERE 1"), Strings{"d"});
    EXPECT_EQ(get("DELETE FROM d.t ON CLUSTER c WHERE x = 1"), Strings{"d"});
    /// The new name must not exist.
    EXPECT_EQ(get("RENAME DATABASE d TO d2 ON CLUSTER c"), Strings{"d"});
    /// By the engine.
    EXPECT_TRUE(get("CREATE DATABASE d ON CLUSTER c").empty());
}

TEST(SharedCatalogS4, DecisionsOnCluster)
{
    using Owner = CatalogDatabaseOwner;
    auto decide = [](const String & cluster, const std::vector<Owner> & owners) -> std::optional<bool>
    {
        std::vector<CatalogNamedDatabase> databases;
        for (const auto owner : owners)
            databases.push_back({"d" + std::to_string(databases.size()), owner});
        std::optional<bool> result;
        const int code = getErrorCode([&] { result = shouldRemoveOnCluster(cluster, "default", databases); });
        EXPECT_TRUE(code == 0 || code == ErrorCodes::BAD_ARGUMENTS) << code;
        return result;
    };
    for (const auto * cluster : {"default", "all_groups.default"})
    {
        EXPECT_EQ(decide(cluster, {Owner::Catalog}), true);
        EXPECT_EQ(decide(cluster, {Owner::Catalog, Owner::Catalog}), true);
        /// The catalog itself says that there is no such database.
        EXPECT_EQ(decide(cluster, {Owner::Catalog, Owner::Missing}), true);
        EXPECT_EQ(decide(cluster, {Owner::Catalog, Owner::Other}), std::nullopt);
        EXPECT_EQ(decide(cluster, {Owner::Other}), false);
    }
    EXPECT_EQ(decide("other", {Owner::Catalog}), std::nullopt);
    EXPECT_EQ(decide("other", {Owner::Other, Owner::Missing}), false);
    EXPECT_EQ(decide("other", {}), false);
}
