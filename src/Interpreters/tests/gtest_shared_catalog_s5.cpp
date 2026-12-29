#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Core/ServerUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedCatalogDDL.h>
#include <Interpreters/SharedCatalog/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalog/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalog/SharedCatalogRemoval.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/SharedCatalog/SharedCatalogStore.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ConstraintsDescription.h>
#include <Storages/MaterializedView/SharedCatalogRefresh.h>
#include <Storages/MemorySettings.h>
#include <Storages/StorageMemory.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/EphemeralNodeGuard.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <algorithm>
#include <functional>
#include <ranges>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_TABLE;
}

namespace
{

UUID makeUUID(UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x5555;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

const UUID database_a = makeUUID(1);
const UUID database_b = makeUUID(2);
const UUID view_uuid = makeUUID(11);
const UUID inner_uuid = makeUUID(12);
const UUID refresh_uuid = makeUUID(13);
const UUID table_uuid = makeUUID(14);
constexpr UInt64 NOW = 100'000;

const CatalogPaths paths("/clickhouse/shared_catalog");
const String inner_name = ".inner_id." + toString(view_uuid);
const String refresh_name = ".tmp" + inner_name;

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

CatalogRecord makeTable(const String & name, const UUID & parent = database_a)
{
    CatalogRecord record;
    record.stage = CatalogObjectStage::Created;
    record.name = name;
    record.parent_uuid = parent;
    record.engine = "Memory";
    record.create_query = "ATTACH TABLE _ (`x` UInt8) ENGINE = Memory";
    record.operation_id = makeUUID(100);
    return record;
}

CatalogRecord makeRefreshTable(const UUID & parent = database_a)
{
    auto record = makeTable(refresh_name, parent);
    record.main_uuid = view_uuid;
    record.inner_role = CatalogInnerRole::RefreshTmp;
    return record;
}

void setObject(CatalogTargetState & state, const UUID & uuid, CatalogRecord record, Int32 version = 3)
{
    state.objects[uuid] = std::make_shared<const CatalogObject>(
        CatalogObject{.identity = {.uuid = uuid, .czxid = 5, .version = version}, .record = std::move(record)});
}

/// The databases a and b, in a a refreshable view with the temporary table of a refresh. Without `target` it has an inner table.
CatalogTargetState makeState(const String & target = "", const UUID & target_database = database_a)
{
    CatalogTargetState state;
    setObject(state, database_a, makeDatabase("a", database_a));
    setObject(state, database_b, makeDatabase("b", database_b));
    auto view = makeTable("v");
    view.engine = "MaterializedView";
    view.create_query = "ATTACH MATERIALIZED VIEW _ REFRESH EVERY 1 HOUR " + (target.empty() ? "" : "TO " + target) + " (`x` UInt8)"
        + (target.empty() ? " ENGINE = Memory" : "") + " AS SELECT x FROM a.s";
    view.instance = RefreshCoordinationInstance{.zookeeper_path = "/clickhouse/tables/v", .root_czxid = 7};
    if (target.empty())
    {
        view.inner_uuids = {inner_uuid};
        auto inner = makeTable(inner_name);
        inner.main_uuid = view_uuid;
        inner.inner_role = CatalogInnerRole::Target;
        setObject(state, inner_uuid, inner);
    }
    else
        setObject(state, table_uuid, makeTable("t", target_database));
    setObject(state, view_uuid, view);
    setObject(state, refresh_uuid, makeRefreshTable(target_database));
    return state;
}

const CatalogRecord & getAfter(const std::vector<CatalogPlan::Target> & targets, const UUID & uuid)
{
    return *std::ranges::find_if(targets, [&](const auto & target) { return target.uuid == uuid; })->after;
}

void applyTargets(CatalogTargetState & state, const std::vector<CatalogPlan::Target> & targets)
{
    for (const auto & target : targets)
        setObject(state, target.uuid, *target.after, target.before->identity.version + 1);
}

struct TestKeeper
{
    zkutil::ZooKeeperPtr zookeeper;

    TestKeeper()
    {
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        zookeeper = zkutil::ZooKeeper::create(args, nullptr, nullptr);
    }

    void create(const String & path) const { zookeeper->create(path, "", zkutil::CreateMode::Persistent); }
    int64_t getCzxid(const String & path) const
    {
        Coordination::Stat stat;
        EXPECT_TRUE(zookeeper->exists(path, &stat));
        return stat.czxid;
    }
};

}

TEST(SharedCatalogS5, RefreshReplacesTheInnerTable)
{
    tryRegisterFunctions();
    auto state = makeState();
    EXPECT_TRUE(findCatalogStateProblems(state).empty());
    EXPECT_EQ(findCatalogRefreshTables(state, view_uuid), std::vector<UUID>{refresh_uuid});

    const auto targets = makeCatalogRefreshExchangeTargets(state, view_uuid, refresh_uuid, inner_name);
    ASSERT_EQ(targets.size(), 3u);
    for (const auto & target : targets)
        EXPECT_FALSE(target.after->findProblem());
    EXPECT_EQ(getAfter(targets, refresh_uuid).name, inner_name);
    EXPECT_EQ(getAfter(targets, refresh_uuid).inner_role, CatalogInnerRole::Target);
    EXPECT_EQ(getAfter(targets, inner_uuid).name, refresh_name);
    EXPECT_EQ(getAfter(targets, inner_uuid).inner_role, CatalogInnerRole::RefreshTmp);
    EXPECT_EQ(getAfter(targets, view_uuid).inner_uuids, std::vector<UUID>{refresh_uuid});

    applyTargets(state, targets);
    EXPECT_TRUE(findCatalogStateProblems(state).empty());
    EXPECT_EQ(findCatalogRefreshTables(state, view_uuid), std::vector<UUID>{inner_uuid});

    /// The replaced table does not belong to the view any more. It can be neither seen as a dropped table nor brought back.
    const auto drop = makeCatalogRefreshDropTarget(state, view_uuid, inner_uuid, 480, NOW);
    EXPECT_FALSE(drop.after->findProblem());
    EXPECT_EQ(drop.after->stage, CatalogObjectStage::DropScheduled);
    EXPECT_EQ(drop.after->drop_reason, CatalogDropReason::Refresh);
    EXPECT_EQ(drop.after->drop_delay_seconds, 480u);
    EXPECT_EQ(drop.after->main_uuid, UUIDHelpers::Nil);
    applyTargets(state, {drop});
    EXPECT_TRUE(findCatalogRefreshTables(state, view_uuid).empty());
    EXPECT_TRUE(listCatalogDroppedTables(state).empty());
    EXPECT_EQ(getErrorCode([&] { makeCatalogUndropTargets(state, database_a, refresh_name, inner_uuid); }), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_FALSE(canRemoveCatalogObject(state, inner_uuid, NOW + 479));
    EXPECT_TRUE(canRemoveCatalogObject(state, inner_uuid, NOW + 480));
    /// The view is dropped with its new inner table.
    EXPECT_EQ(makeCatalogDropTargets(state, view_uuid, 10, NOW).size(), 2u);
}

/// The settings of the groups may be changed while the new table is being filled.
TEST(SharedCatalogS5, RefreshKeepsTheGroupSettingsOfTheTarget)
{
    tryRegisterFunctions();
    auto state = makeState("a.t");
    auto target = makeTable("t");
    target.engine = "SharedMergeTree";
    target.group_settings["g1"].emplace_back("table_readonly", Field(true));
    auto refresh_table = makeRefreshTable();
    refresh_table.engine = "SharedMergeTree";
    refresh_table.group_settings["g2"].emplace_back("table_readonly", Field(true));
    setObject(state, table_uuid, target);
    setObject(state, refresh_uuid, refresh_table);
    const auto targets = makeCatalogRefreshExchangeTargets(state, view_uuid, refresh_uuid, "t");
    EXPECT_EQ(serializeReplicaGroupSettings(getAfter(targets, refresh_uuid).group_settings), serializeReplicaGroupSettings(target.group_settings));

    /// RESET is not undone either.
    target.group_settings.clear();
    setObject(state, table_uuid, target);
    EXPECT_TRUE(getAfter(makeCatalogRefreshExchangeTargets(state, view_uuid, refresh_uuid, "t"), refresh_uuid).group_settings.empty());
}

TEST(SharedCatalogS5, RefreshReplacesATableOfTheUser)
{
    tryRegisterFunctions();
    auto state = makeState("a.t");
    const auto targets = makeCatalogRefreshExchangeTargets(state, view_uuid, refresh_uuid, "t");
    ASSERT_EQ(targets.size(), 2u);
    EXPECT_EQ(getAfter(targets, refresh_uuid).name, "t");
    EXPECT_EQ(getAfter(targets, refresh_uuid).main_uuid, UUIDHelpers::Nil);
    EXPECT_EQ(getAfter(targets, refresh_uuid).inner_role, CatalogInnerRole::None);
    EXPECT_EQ(getAfter(targets, table_uuid).name, refresh_name);
    EXPECT_EQ(getAfter(targets, table_uuid).main_uuid, view_uuid);
    applyTargets(state, targets);
    EXPECT_TRUE(findCatalogStateProblems(state).empty());

    /// The user has dropped the target: a plain RENAME.
    state = makeState("a.t");
    state.objects.erase(table_uuid);
    const auto renamed = makeCatalogRefreshExchangeTargets(state, view_uuid, refresh_uuid, "t");
    ASSERT_EQ(renamed.size(), 1u);
    EXPECT_EQ(renamed.front().after->main_uuid, UUIDHelpers::Nil);
}

TEST(SharedCatalogS5, RefreshTouchesOnlyItsTables)
{
    tryRegisterFunctions();
    const auto state = makeState();
    auto exchange = [&](const CatalogTargetState & changed, const UUID & view, const UUID & refresh)
    {
        return getErrorCode([&] { makeCatalogRefreshExchangeTargets(changed, view, refresh, inner_name); });
    };
    EXPECT_EQ(exchange(state, view_uuid, inner_uuid), ErrorCodes::ABORTED);
    EXPECT_EQ(exchange(state, makeUUID(99), refresh_uuid), ErrorCodes::ABORTED);
    EXPECT_EQ(getErrorCode([&] { makeCatalogRefreshDropTarget(state, view_uuid, inner_uuid, 0, NOW); }), ErrorCodes::ABORTED);

    /// The view is detached, and its temporary table has left the group.
    auto detached = state;
    applyTargets(detached, makeCatalogDetachTargets(detached, view_uuid, NOW));
    EXPECT_EQ(exchange(detached, view_uuid, refresh_uuid), ErrorCodes::ABORTED);

    /// The target of a view with TO cannot be a table with inner tables.
    auto with_inner = makeState("a.t");
    auto target = makeTable("t");
    target.inner_uuids = {inner_uuid};
    setObject(with_inner, table_uuid, target);
    EXPECT_EQ(getErrorCode([&] { makeCatalogRefreshExchangeTargets(with_inner, view_uuid, refresh_uuid, "t"); }), ErrorCodes::BAD_ARGUMENTS);

    /// The user cannot touch it.
    for (const auto & function : std::vector<std::function<void()>>{
             [&] { makeCatalogDropTargets(state, refresh_uuid, 0, NOW); },
             [&] { makeCatalogRenameTargets(state, refresh_uuid, database_a, "x"); }})
        EXPECT_EQ(getErrorCode(function), ErrorCodes::BAD_ARGUMENTS);
}

TEST(SharedCatalogS5, RefreshTableInAnotherDatabase)
{
    tryRegisterFunctions();
    const auto state = makeState("b.t", database_b);
    EXPECT_TRUE(findCatalogStateProblems(state).empty());

    /// The database of the view: nobody else would remove the table.
    const auto drop_view_database = makeCatalogDropTargets(state, database_a, 480, NOW);
    ASSERT_EQ(drop_view_database.size(), 2u);
    EXPECT_EQ(getAfter(drop_view_database, refresh_uuid).drop_reason, CatalogDropReason::Refresh);
    EXPECT_EQ(getAfter(drop_view_database, refresh_uuid).drop_delay_seconds, 0u);

    /// The database of the target: the table is removed with it, and the view stays.
    auto removed = state;
    applyTargets(removed, makeCatalogDropTargets(removed, database_b, 0, NOW));
    auto database = removed.tryGet(database_b)->record;
    database.stage = CatalogObjectStage::DropInProgress;
    setObject(removed, database_b, database);
    EXPECT_TRUE(canRemoveCatalogObject(removed, refresh_uuid, NOW));
    EXPECT_EQ(getCatalogRemovalGroup(removed, refresh_uuid).objects.size(), 1u);
    EXPECT_FALSE(canRemoveCatalogObject(removed, view_uuid, NOW));

    /// It stays where the target is, but goes with an inner table.
    EXPECT_EQ(makeCatalogRenameTargets(makeState("a.t"), view_uuid, database_b, "v").size(), 1u);
    EXPECT_EQ(makeCatalogRenameTargets(makeState(), view_uuid, database_b, "v").size(), 3u);
}

TEST(SharedCatalogS5, DroppedViewLeavesNothingInAnotherDatabase)
{
    tryRegisterFunctions();
    auto state = makeState("b.t", database_b);
    applyTargets(state, makeCatalogDropTargets(state, view_uuid, 480, NOW));
    /// The temporary table does not wait for the view, and its name in the other database is free.
    const auto & refresh = state.tryGet(refresh_uuid)->record;
    EXPECT_EQ(refresh.main_uuid, UUIDHelpers::Nil);
    EXPECT_EQ(refresh.parent_uuid, database_b);
    EXPECT_FALSE(refresh.hasNameNode());
    EXPECT_EQ(findCatalogRemovals(state, NOW), std::vector<UUID>{refresh_uuid});
    EXPECT_EQ(getCatalogRemovalGroup(state, refresh_uuid).objects.size(), 1u);
    EXPECT_EQ(findCatalogRemovals(state, NOW + 480).size(), 2u);
    const auto group = getCatalogRemovalGroup(state, view_uuid);
    ASSERT_EQ(group.objects.size(), 1u);
    EXPECT_TRUE(group.warnings.empty());

    /// If the other database is dropped first, the table is removed with it, and not once more with the view.
    state = makeState("b.t", database_b);
    auto database = state.tryGet(database_b)->record;
    database.stage = CatalogObjectStage::DropInProgress;
    database.drop_time = NOW;
    database.drop_reason = CatalogDropReason::Query;
    setObject(state, database_b, database);
    auto removed = state.tryGet(refresh_uuid)->record;
    removed.stage = CatalogObjectStage::DropInProgress;
    removed.drop_time = NOW;
    removed.drop_reason = CatalogDropReason::DatabaseDropped;
    setObject(state, refresh_uuid, removed);
    applyTargets(state, makeCatalogDropTargets(state, view_uuid, 0, NOW));
    EXPECT_TRUE(canRemoveCatalogObject(state, refresh_uuid, NOW));
    EXPECT_EQ(getCatalogRemovalGroup(state, view_uuid).objects.size(), 1u);
}

TEST(SharedCatalogS5, OnlyTheTemporaryTableIsCleanedUp)
{
    auto state = makeState("a.t");
    setObject(state, table_uuid, makeTable("_tmp_replace_1_2"));
    EXPECT_TRUE(findCatalogTemporaryTable(state, table_uuid, "_tmp_replace_1_2"));
    /// The exchange was applied, although its answer was lost.
    setObject(state, table_uuid, makeTable("t"));
    EXPECT_FALSE(findCatalogTemporaryTable(state, table_uuid, "_tmp_replace_1_2"));
    EXPECT_FALSE(findCatalogTemporaryTable(state, makeUUID(99), "_tmp_replace_1_2"));
}

TEST(SharedCatalogS5, RemovalOfAViewWithACoordinationRoot)
{
    const TestKeeper keeper;
    zkutil::EphemeralNodeGuard lock(keeper.zookeeper, paths.dropLock(view_uuid), 8);
    lock.detach();
    auto state = makeState();
    applyTargets(state, makeCatalogDropTargets(state, view_uuid, 0, NOW));
    auto objects = getCatalogRemovalGroup(state, view_uuid).objects;
    ASSERT_EQ(objects.size(), 2u);
    EXPECT_EQ(objects.back().identity.uuid, view_uuid);
    EXPECT_EQ(decideOnCatalogRemoval(objects), CatalogRemovalStep::Fence);

    /// There is no table to fence, so no mutex of the snapshots either.
    const auto plan = makeCatalogFencePlan(objects, lock, nullptr, NOW);
    EXPECT_EQ(plan.extra.size(), 1u);
    for (size_t i = 0; i < objects.size(); ++i)
        objects[i].record = *plan.targets[i].after;
    EXPECT_EQ(objects.back().record.cleanup, CatalogCleanup::Fenced);
    EXPECT_EQ(decideOnCatalogRemoval(objects), CatalogRemovalStep::TakeOver);
    /// The records are removed only after the root.
    const auto done = makeCatalogDataRemovedPlan(objects.back());
    EXPECT_EQ(done.targets.front().after->cleanup, CatalogCleanup::Done);
    EXPECT_FALSE(done.targets.front().after->findProblem());
}

TEST(SharedCatalogS5, RemoveCoordinationRoot)
{
    const TestKeeper keeper;
    keeper.create("/epoch");
    const Strings nodes{"/v", "/v/replicas", "/v/replicas/r1", "/v/replicas/r2", "/v/running", "/v/paused"};
    auto make_root = [&]
    {
        for (const auto & node : nodes)
            keeper.create(node);
    };
    auto remove_root = [&]
    {
        for (const auto & node : nodes | std::views::reverse)
            keeper.zookeeper->remove(node);
    };
    auto make_removal = [&]
    {
        return RefreshCoordinationRemoval{
            .zookeeper = keeper.zookeeper, .coordination_path = "/v",
            .checks = {zkutil::makeCheckInstanceRequest("/epoch", keeper.getCzxid("/epoch"), 0),
                zkutil::makeCheckInstanceRequest("/v", keeper.getCzxid("/v"))},
            .final_requests = {zkutil::makeCreateRequest("/done", "", zkutil::CreateMode::Persistent)},
            .is_cancelled = [] { return false; }, .log = getLogger("SharedCatalogS5")};
    };

    make_root();
    auto removal = make_removal();
    removal.is_cancelled = [] { return true; };
    EXPECT_EQ(getErrorCode([&] { removeRefreshCoordination(removal); }), ErrorCodes::ABORTED);
    EXPECT_TRUE(keeper.zookeeper->exists("/v/paused"));

    /// Another server has taken the removal over.
    removal = make_removal();
    keeper.zookeeper->set("/epoch", "2");
    EXPECT_FALSE(removeRefreshCoordination(removal));
    for (const auto * node : {"/v/replicas/r1", "/v/running"})
        EXPECT_TRUE(keeper.zookeeper->exists(node)) << node;
    keeper.zookeeper->remove("/epoch");
    keeper.create("/epoch");

    removal = make_removal();
    EXPECT_TRUE(removeRefreshCoordination(removal));
    EXPECT_FALSE(keeper.zookeeper->exists("/v"));
    EXPECT_TRUE(keeper.zookeeper->exists("/done"));

    /// Another root at the same path is not touched.
    make_root();
    removal = make_removal();
    removal.final_requests.clear();
    remove_root();
    make_root();
    EXPECT_FALSE(removeRefreshCoordination(removal));
    EXPECT_TRUE(keeper.zookeeper->exists("/v/replicas/r2"));
    remove_root();
    EXPECT_FALSE(removeRefreshCoordination(removal));
}

/// It is an error of Keeper, and not a refusal of one of the requests.
TEST(SharedCatalogS5, LostSessionIsAKeeperError)
{
    {
        const TestKeeper keeper;
        keeper.create("/v");
        keeper.create("/v/running");
        size_t calls = 0;
        RefreshCoordinationRemoval removal{
            .zookeeper = keeper.zookeeper, .coordination_path = "/v",
            .checks = {zkutil::makeCheckInstanceRequest("/v", keeper.getCzxid("/v"))}, .final_requests = {},
            /// The second call is after the nodes are listed, just before the multi.
            .is_cancelled = [&]
            {
                if (++calls == 2)
                    keeper.zookeeper->finalize("test");
                return false;
            },
            .log = getLogger("SharedCatalogS5")};
        EXPECT_THROW(removeRefreshCoordination(removal), Coordination::Exception);
        EXPECT_EQ(calls, 2u);
    }

    const TestKeeper keeper;
    auto connection = std::make_shared<SharedCatalogConnection>();
    connection->settings.replica_name = "r1";
    connection->session = std::make_shared<const CatalogSession>([zookeeper = keeper.zookeeper] { return zookeeper; }, paths);
    connection->store = std::make_shared<const CatalogStore>(connection->session);
    SharedCatalogDDL ddl;
    ddl.connection = connection;
    const auto state = makeState();
    ddl.replayed = state.tryGet(view_uuid);
    const auto refresh = ddl.makeRefresh(StorageID("a", "v", view_uuid), getContext().context);
    keeper.zookeeper->finalize("test");
    EXPECT_THROW(refresh->join("", /*is_paused=*/ false), Coordination::Exception);
}

TEST(SharedCatalogS5, CoordinationOfAReplayedView)
{
    SharedCatalogDDL ddl;
    auto connection = std::make_shared<SharedCatalogConnection>();
    connection->settings.replica_name = "r7";
    ddl.connection = connection;
    const auto state = makeState();
    ddl.replayed = state.tryGet(view_uuid);
    const auto refresh = ddl.makeRefresh(StorageID("a", "v", view_uuid), getContext().context);
    /// Not by the macros of this server.
    EXPECT_EQ(refresh->getCoordinationPath(), "/clickhouse/tables/v");
    EXPECT_EQ(refresh->getReplicaName(), "r7");
    EXPECT_EQ(getErrorCode([&] { ddl.makeRefresh(StorageID("a", "t", table_uuid), getContext().context); }), ErrorCodes::LOGICAL_ERROR);

    auto without_root = *state.tryGet(view_uuid);
    without_root.record.instance.reset();
    ddl.replayed = std::make_shared<const CatalogObject>(without_root);
    EXPECT_EQ(getErrorCode([&] { ddl.makeRefresh(StorageID("a", "v", view_uuid), getContext().context); }), ErrorCodes::LOGICAL_ERROR);
}

TEST(SharedCatalogS5, EveryStorageIsAnnouncedOnce)
{
    getContext();
    CatalogLocalSlots slots;
    auto want = [&](const CatalogRecord & record)
    {
        const auto object = std::make_shared<const CatalogObject>(
            CatalogObject{.identity = {.uuid = table_uuid, .czxid = 5, .version = 1}, .record = record});
        slots.want(table_uuid, object, 0, [] { return std::make_shared<TemporaryLockForUUIDDirectory>(table_uuid); });
    };
    want(makeTable("t"));
    EXPECT_TRUE(slots.takeNewStorages().empty());
    ColumnsDescription columns;
    columns.add(ColumnDescription("x", std::make_shared<DataTypeUInt8>()));
    const auto storage = std::make_shared<StorageMemory>(
        StorageID("a", "t", table_uuid), std::move(columns), ConstraintsDescription{}, String{}, MemorySettings{});
    slots.setBuilt(table_uuid, nullptr, storage);
    EXPECT_EQ(slots.takeNewStorages(), std::vector<StoragePtr>{storage});
    EXPECT_TRUE(slots.takeNewStorages().empty());
    want(makeTable("renamed"));
    EXPECT_TRUE(slots.takeNewStorages().empty());
}

#endif
