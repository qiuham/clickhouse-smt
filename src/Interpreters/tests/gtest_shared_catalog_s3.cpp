#include <gtest/gtest.h>

#include <Backups/SnapshotCommon.h>
#include <Core/ServerUUID.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalogCleaner.h>
#include <Interpreters/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalogQueryStatus.h>
#include <Interpreters/SharedCatalogRemoval.h>
#include <Interpreters/SharedCatalogStateFetcher.h>
#include <Interpreters/SharedCatalogStore.h>
#include <Common/Exception.h>
#include <Common/StopToken.h>
#include <Common/ZooKeeper/EphemeralNodeGuard.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <algorithm>
#include <functional>
#include <optional>
#include <set>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
    extern const int UNKNOWN_TABLE;
}

namespace
{

UUID makeUUID(UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x3333;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

const UUID database_uuid = makeUUID(1);
const UUID view_uuid = makeUUID(11);
const UUID inner_uuid = makeUUID(12);
const UUID refresh_uuid = makeUUID(13);
const UUID table_uuid = makeUUID(14);
constexpr UInt64 NOW = 100'000;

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

CatalogRecord makeDatabase(CatalogObjectStage stage = CatalogObjectStage::Created)
{
    CatalogRecord record;
    record.kind = CatalogObjectKind::Database;
    record.stage = stage;
    record.name = "d";
    record.engine = "Shared";
    record.create_query = "ATTACH DATABASE _ UUID '" + toString(database_uuid) + "' ENGINE = Shared";
    record.operation_id = makeUUID(100);
    if (record.isDropped())
    {
        record.drop_time = NOW;
        record.drop_reason = CatalogDropReason::Query;
    }
    return record;
}

CatalogRecord makeTable(const String & name, const String & engine = "Memory")
{
    CatalogRecord record;
    record.stage = CatalogObjectStage::Created;
    record.name = name;
    record.parent_uuid = database_uuid;
    record.engine = engine;
    record.create_query = "ATTACH TABLE _ (x UInt8) ENGINE = " + engine + (engine == "Memory" ? "" : " ORDER BY x");
    record.operation_id = makeUUID(100);
    return record;
}

SharedMergeTreeInstance makeInstance(const String & name, int64_t czxid)
{
    SharedMergeTreeInstance instance;
    instance.zookeeper_path = "/clickhouse/tables/" + name;
    instance.path_on_disk = "shared_merge_tree/" + toString(inner_uuid) + "/";
    instance.disk.metadata_type = "keeper";
    instance.disk.metadata_zookeeper_name = "default";
    instance.disk.metadata_zookeeper_path = "/clickhouse/disks/s3";
    instance.disk.object_storage_type = "s3";
    instance.disk.objects_namespace = "bucket";
    instance.root_czxid = czxid;
    return instance;
}

void setObject(CatalogTargetState & state, const UUID & uuid, CatalogRecord record, Int32 version = 3)
{
    state.objects[uuid] = std::make_shared<const CatalogObject>(
        CatalogObject{.identity = {.uuid = uuid, .czxid = 5, .version = version}, .record = std::move(record)});
}

/// A materialized view with its inner table, both in the stage.
CatalogTargetState makeStateWithView(CatalogObjectStage stage = CatalogObjectStage::Created)
{
    auto view = makeTable("v", "MaterializedView");
    view.create_query = "ATTACH MATERIALIZED VIEW _ UUID '" + toString(view_uuid) + "' TO INNER UUID '" + toString(inner_uuid)
        + "' (x UInt8) ENGINE = SharedMergeTree ORDER BY x AS SELECT x FROM d.t";
    view.inner_uuids = {inner_uuid};
    auto inner = makeTable(".inner_id." + toString(view_uuid), "SharedMergeTree");
    inner.main_uuid = view_uuid;
    inner.inner_role = CatalogInnerRole::Target;
    inner.instance = makeInstance("inner", 77);
    for (auto * record : {&view, &inner})
    {
        record->stage = stage;
        if (record->isDropped())
        {
            record->drop_time = NOW;
            record->drop_delay_seconds = 480;
            record->drop_reason = CatalogDropReason::Query;
        }
    }
    CatalogTargetState state;
    setObject(state, database_uuid, makeDatabase());
    setObject(state, view_uuid, view);
    setObject(state, inner_uuid, inner);
    return state;
}

CatalogRecord makeRefreshTable()
{
    auto record = makeTable(".tmp.inner_id." + toString(view_uuid));
    record.main_uuid = view_uuid;
    record.inner_role = CatalogInnerRole::RefreshTmp;
    return record;
}

/// Changes the record of an object.
void change(CatalogTargetState & state, const UUID & uuid, const std::function<void(CatalogRecord &)> & function)
{
    auto object = *state.tryGet(uuid);
    function(object.record);
    state.objects[uuid] = std::make_shared<const CatalogObject>(std::move(object));
}

const CatalogRecord & getAfter(const std::vector<CatalogPlan::Target> & targets, const UUID & uuid)
{
    return *std::ranges::find_if(targets, [&](const auto & target) { return target.uuid == uuid; })->after;
}

String describe(const Coordination::RequestPtr & request)
{
    if (const auto * check = dynamic_cast<const Coordination::CheckRequest *>(request.get()))
        return (check->not_exists ? "absent " : "check ") + check->path;
    if (const auto * create = dynamic_cast<const Coordination::CreateRequest *>(request.get()))
        return "create " + create->path;
    if (const auto * set = dynamic_cast<const Coordination::SetRequest *>(request.get()))
        return "set " + set->path + " " + std::to_string(set->version);
    if (const auto * remove = dynamic_cast<const Coordination::RemoveRequest *>(request.get()))
        return "remove " + remove->path;
    return "unknown";
}

Strings describe(const Coordination::Requests & requests)
{
    Strings result;
    for (const auto & request : requests)
        result.push_back(describe(request));
    return result;
}

size_t indexOf(const Strings & strings, const String & string)
{
    const auto it = std::ranges::find(strings, string);
    EXPECT_NE(it, strings.end()) << string;
    return it - strings.begin();
}

/// TestKeeper does not give the ephemeral nodes the owner that the client expects, so whatever checks `drop_lock` is not committed here,
/// only its requests are looked at. The rest is covered by the integration tests.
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
    }

    CatalogTargetStatePtr read() const { return CatalogStateReader(paths, {}).fetchFull(zookeeper, 0, nullptr).state; }

    CatalogCommitResult commit(std::vector<CatalogPlan::Target> targets) const
    {
        CatalogPlan plan;
        plan.targets = std::move(targets);
        plan.history_seq = readCatalogVersions(zookeeper, paths).last_seq;
        return store->commit(std::move(plan));
    }

    void createDatabase() const
    {
        CatalogPlan::Target target;
        target.uuid = database_uuid;
        target.after = makeDatabase();
        commit({target});
    }

    /// The first record is of the main object.
    void createTables(const std::vector<std::pair<UUID, CatalogRecord>> & records) const
    {
        std::vector<CatalogIntention> intentions;
        std::vector<CatalogPlan::Target> targets;
        std::vector<UUID> inner_uuids;
        for (const auto & [uuid, record] : records)
        {
            if (record.main_uuid != UUIDHelpers::Nil)
                inner_uuids.push_back(uuid);
            auto begun = record;
            begun.inner_uuids.clear();
            begun.instance.reset();
            intentions.push_back(store->beginObject(uuid, begun, *store->tryReadObject(zookeeper, database_uuid)));
        }
        for (const auto & intention : intentions)
        {
            targets.push_back(makeCatalogPromotion(intention.object, intention.lock, std::exchange(inner_uuids, {})));
            /// The owner of the lock cannot be checked in TestKeeper.
            targets.back().lock.reset();
            intention.lock->detach();
            zookeeper->remove(intention.lock->getPath());
        }
        commit(std::move(targets));
    }
};

}

TEST(SharedCatalogS3, DetachAndAttachOfAGroup)
{
    tryRegisterFunctions();
    auto state = makeStateWithView();
    setObject(state, refresh_uuid, makeRefreshTable());
    EXPECT_EQ(getErrorCode([&] { makeCatalogDetachTargets(state, inner_uuid, NOW); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(getErrorCode([&] { makeCatalogAttachTargets(state, view_uuid); }), ErrorCodes::BAD_ARGUMENTS);

    const auto detached = makeCatalogDetachTargets(state, view_uuid, NOW);
    ASSERT_EQ(detached.size(), 3u);
    for (const auto & uuid : {view_uuid, inner_uuid})
    {
        const auto & after = getAfter(detached, uuid);
        EXPECT_EQ(after.stage, CatalogObjectStage::Detached);
        EXPECT_TRUE(after.hasNameNode());
        EXPECT_FALSE(after.findProblem());
    }
    /// The table of a running refresh leaves the group and is removed at once.
    const auto & refresh = getAfter(detached, refresh_uuid);
    EXPECT_EQ(refresh.stage, CatalogObjectStage::DropScheduled);
    EXPECT_EQ(refresh.drop_reason, CatalogDropReason::Refresh);
    EXPECT_EQ(refresh.main_uuid, UUIDHelpers::Nil);
    EXPECT_EQ(refresh.drop_delay_seconds, 0u);
    EXPECT_FALSE(refresh.findProblem());

    state = makeStateWithView(CatalogObjectStage::Detached);
    ASSERT_TRUE(findDetachedCatalogTable(state, database_uuid, "v"));
    EXPECT_EQ(findDetachedCatalogTable(state, database_uuid, "v")->identity.uuid, view_uuid);
    EXPECT_FALSE(findDetachedCatalogTable(state, view_uuid, "v"));
    EXPECT_EQ(getErrorCode([&] { makeCatalogAttachTargets(state, inner_uuid); }), ErrorCodes::BAD_ARGUMENTS);
    const auto attached = makeCatalogAttachTargets(state, view_uuid);
    ASSERT_EQ(attached.size(), 2u);
    EXPECT_EQ(attached.front().uuid, view_uuid);
    for (const auto & target : attached)
        EXPECT_EQ(target.after->stage, CatalogObjectStage::Created);
}

TEST(SharedCatalogS3, IncompleteGroupIsNotBroughtBack)
{
    tryRegisterFunctions();
    const auto good = makeStateWithView(CatalogObjectStage::DropScheduled);
    auto get_error = [&](const std::function<void(CatalogTargetState &)> & damage)
    {
        auto state = good;
        damage(state);
        return getErrorCode([&] { makeCatalogUndropTargets(state, database_uuid, "v", view_uuid); });
    };
    EXPECT_EQ(get_error([](auto &) {}), 0);
    EXPECT_EQ(get_error([](auto & state) { state.objects.erase(inner_uuid); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(get_error([](auto & state)
        { change(state, inner_uuid, [](auto & record) { record.stage = CatalogObjectStage::DropInProgress; }); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(get_error([](auto & state) { change(state, inner_uuid, [](auto & record) { record.main_uuid = table_uuid; }); }),
        ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(get_error([](auto & state) { change(state, inner_uuid, [](auto & record) { record.name = "other"; }); }),
        ErrorCodes::CORRUPTED_DATA);
    /// The definition needs an inner table, but the record knows none.
    EXPECT_EQ(get_error([](auto & state) { change(state, view_uuid, [](auto & record) { record.inner_uuids.clear(); }); }),
        ErrorCodes::CORRUPTED_DATA);
    /// With an external target it needs none.
    EXPECT_EQ(get_error([](auto & state)
        {
            change(state, view_uuid, [](auto & record)
            {
                record.inner_uuids.clear();
                record.create_query = "ATTACH MATERIALIZED VIEW _ TO d.t2 (x UInt8) AS SELECT x FROM d.t";
            });
        }), 0);
}

TEST(SharedCatalogS3, WhatUndropFinds)
{
    tryRegisterFunctions();
    auto state = makeStateWithView(CatalogObjectStage::DropScheduled);
    auto find = [&](const String & name)
    {
        std::vector<UUID> uuids;
        for (const auto & object : findCatalogUndropCandidates(state, database_uuid, name))
            uuids.push_back(object->identity.uuid);
        return uuids;
    };
    EXPECT_EQ(find("v"), std::vector<UUID>{view_uuid});
    EXPECT_TRUE(find("other").empty());
    /// Not an inner table by itself.
    EXPECT_TRUE(find(".inner_id." + toString(view_uuid)).empty());

    auto same_name = makeTable("v");
    same_name.stage = CatalogObjectStage::DropScheduled;
    same_name.drop_time = NOW;
    same_name.drop_reason = CatalogDropReason::Query;
    setObject(state, table_uuid, same_name);
    EXPECT_EQ(find("v").size(), 2u);
    for (const auto & [stage, reason] : std::vector<std::pair<CatalogObjectStage, CatalogDropReason>>{
             {CatalogObjectStage::DropScheduled, CatalogDropReason::Refresh}, {CatalogObjectStage::DropInProgress, CatalogDropReason::Query},
             {CatalogObjectStage::DropInProgress, CatalogDropReason::FailedCreate}})
    {
        same_name.stage = stage;
        same_name.drop_reason = reason;
        setObject(state, table_uuid, same_name);
        EXPECT_EQ(find("v"), std::vector<UUID>{view_uuid});
    }

    /// The UUID is never replaced by the name.
    auto undrop = [&](const UUID & database, const String & name, const UUID & uuid)
    {
        return getErrorCode([&] { makeCatalogUndropTargets(state, database, name, uuid); });
    };
    EXPECT_EQ(undrop(database_uuid, "v", view_uuid), 0);
    EXPECT_EQ(undrop(database_uuid, "v", makeUUID(99)), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_EQ(undrop(database_uuid, "v", table_uuid), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_EQ(undrop(database_uuid, "w", view_uuid), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_EQ(undrop(makeUUID(2), "v", view_uuid), ErrorCodes::UNKNOWN_TABLE);
    EXPECT_EQ(undrop(database_uuid, ".inner_id." + toString(view_uuid), inner_uuid), ErrorCodes::BAD_ARGUMENTS);

    const auto targets = makeCatalogUndropTargets(state, database_uuid, "v", view_uuid);
    ASSERT_EQ(targets.size(), 2u);
    for (const auto & target : targets)
    {
        EXPECT_TRUE(target.after->hasNameNode());
        EXPECT_FALSE(target.after->findProblem());
        EXPECT_EQ(target.after->drop_reason, CatalogDropReason::None);
    }
}

TEST(SharedCatalogS3, WhatCanBeRemoved)
{
    auto state = makeStateWithView(CatalogObjectStage::DropScheduled);
    EXPECT_TRUE(findCatalogRemovals(state, NOW + 479).empty());
    /// Only by the main object.
    EXPECT_EQ(findCatalogRemovals(state, NOW + 480), std::vector<UUID>{view_uuid});
    EXPECT_TRUE(findCatalogRemovals(makeStateWithView(), NOW * 2).empty());
    EXPECT_TRUE(findCatalogRemovals(makeStateWithView(CatalogObjectStage::Detached), NOW * 2).empty());

    /// The objects of a failed creation have no group.
    state = makeStateWithView(CatalogObjectStage::DropInProgress);
    for (const auto & uuid : {view_uuid, inner_uuid})
        change(state, uuid, [](auto & record) { record.drop_reason = CatalogDropReason::FailedCreate; });
    EXPECT_EQ(findCatalogRemovals(state, 1).size(), 2u);
    EXPECT_EQ(getCatalogRemovalGroup(state, view_uuid).objects.size(), 1u);
    EXPECT_EQ(getCatalogRemovalGroup(state, inner_uuid).objects.size(), 1u);

    /// The inner table of a damaged group would stay for ever.
    state = makeStateWithView(CatalogObjectStage::DropScheduled);
    state.objects.erase(view_uuid);
    EXPECT_EQ(findCatalogRemovals(state, NOW + 480), std::vector<UUID>{inner_uuid});
    EXPECT_EQ(getCatalogRemovalGroup(state, inner_uuid).warnings.size(), 1u);
    /// But a main object that cannot be read may still be there.
    state.malformed[view_uuid] = {.identity = {.uuid = view_uuid, .czxid = 5, .version = 1}, .reason = "x"};
    EXPECT_TRUE(findCatalogRemovals(state, NOW + 480).empty());
}

TEST(SharedCatalogS3, RemovalOfADatabase)
{
    auto state = makeStateWithView();
    auto dropped = makeTable("old");
    dropped.stage = CatalogObjectStage::DropScheduled;
    dropped.drop_time = NOW;
    dropped.drop_delay_seconds = 1'000'000;
    dropped.drop_reason = CatalogDropReason::Query;
    setObject(state, table_uuid, dropped);
    setObject(state, refresh_uuid, makeRefreshTable());

    /// Nothing happens to the tables before the time of the database is over.
    auto database = makeDatabase(CatalogObjectStage::DropScheduled);
    database.drop_delay_seconds = 480;
    setObject(state, database_uuid, database);
    EXPECT_TRUE(findCatalogRemovals(state, NOW + 479).empty());
    EXPECT_EQ(findCatalogRemovals(state, NOW + 480), std::vector<UUID>{database_uuid});

    /// Then all main objects, whatever stage they are in, and the database after them.
    setObject(state, database_uuid, makeDatabase(CatalogObjectStage::DropInProgress));
    const auto removals = findCatalogRemovals(state, NOW);
    EXPECT_EQ(std::set<UUID>(removals.begin(), removals.end()), (std::set<UUID>{view_uuid, table_uuid}));
    const auto group = getCatalogRemovalGroup(state, view_uuid);
    ASSERT_EQ(group.objects.size(), 3u);
    EXPECT_EQ(group.objects.back().identity.uuid, view_uuid);
    EXPECT_TRUE(group.warnings.empty());

    for (const auto & uuid : {view_uuid, inner_uuid, refresh_uuid, table_uuid})
        state.objects.erase(uuid);
    EXPECT_EQ(findCatalogRemovals(state, NOW), std::vector<UUID>{database_uuid});
}

TEST(SharedCatalogS3, StepsOfTheRemoval)
{
    const auto step = [](const CatalogTargetState & state, const UUID & uuid)
    {
        return decideOnCatalogRemoval(getCatalogRemovalGroup(state, uuid).objects);
    };
    auto state = makeStateWithView(CatalogObjectStage::DropScheduled);
    EXPECT_EQ(step(state, view_uuid), CatalogRemovalStep::Fence);

    /// Continued by another server, also if there is nothing left but the main object without an entity.
    state = makeStateWithView(CatalogObjectStage::DropInProgress);
    for (const auto & uuid : {view_uuid, inner_uuid})
        change(state, uuid, [](auto & record) { record.cleanup = CatalogCleanup::Fenced; });
    EXPECT_EQ(step(state, view_uuid), CatalogRemovalStep::TakeOver);
    change(state, inner_uuid, [](auto & record) { record.cleanup = CatalogCleanup::Done; });
    EXPECT_EQ(step(state, view_uuid), CatalogRemovalStep::TakeOver);
    change(state, view_uuid, [](auto & record) { record.cleanup = CatalogCleanup::Done; });
    EXPECT_EQ(step(state, view_uuid), CatalogRemovalStep::RemoveRecords);

    /// A failed creation: with a table in Keeper it needs the barrier, without one there is nothing to remove.
    state = makeStateWithView(CatalogObjectStage::DropInProgress);
    for (const auto & uuid : {view_uuid, inner_uuid})
        change(state, uuid, [](auto & record) { record.drop_reason = CatalogDropReason::FailedCreate; });
    EXPECT_EQ(step(state, inner_uuid), CatalogRemovalStep::Fence);
    EXPECT_EQ(step(state, view_uuid), CatalogRemovalStep::RemoveRecords);
}

TEST(SharedCatalogS3, FenceAndTheEpoch)
{
    const TestCatalog catalog;
    const auto lock = std::make_shared<zkutil::EphemeralNodeGuard>(catalog.zookeeper, paths.dropLock(view_uuid), 8);
    zkutil::EphemeralNodeGuard mutex(catalog.zookeeper, "/clickhouse/snapshot/commit_mutex", 9);
    lock->detach();
    mutex.detach();

    auto objects = getCatalogRemovalGroup(makeStateWithView(CatalogObjectStage::DropScheduled), view_uuid).objects;
    ASSERT_EQ(objects.size(), 2u);
    EXPECT_EQ(getErrorCode([&] { makeCatalogFencePlan(objects, *lock, nullptr, NOW); }), ErrorCodes::LOGICAL_ERROR);

    const auto plan = makeCatalogFencePlan(objects, *lock, &mutex, NOW);
    for (const auto & target : plan.targets)
    {
        EXPECT_EQ(target.after->stage, CatalogObjectStage::DropInProgress);
        EXPECT_EQ(target.after->cleanup, CatalogCleanup::Fenced);
        EXPECT_EQ(target.after->drop_reason, CatalogDropReason::Query);
        EXPECT_FALSE(target.after->findProblem());
    }
    const String root = "/clickhouse/tables/inner";
    EXPECT_EQ(describe(plan.extra), (Strings{
        "check " + paths.dropLock(view_uuid), "check /clickhouse/snapshot/commit_mutex", "check " + root, "check " + root + "/catalog_owner",
        "create " + root + "/dropped", "remove /clickhouse/snapshot/commit_mutex"}));
    const auto & dropped = dynamic_cast<const Coordination::CreateRequest &>(*plan.extra[4]);
    EXPECT_EQ(dropped.data, toString(plan.operation_id));

    /// Every record must have the version that was judged.
    const auto fence = describe(catalog.store->buildCommit(plan).requests);
    for (const auto & uuid : {view_uuid, inner_uuid})
    {
        indexOf(fence, "check " + paths.object(uuid));
        indexOf(fence, "set " + paths.object(uuid) + " 3");
    }

    /// The epoch is the version of the main record after the fence.
    for (size_t i = 0; i < objects.size(); ++i)
    {
        objects[i].record = *plan.targets[i].after;
        ++objects[i].identity.version;
    }
    const auto credentials = makeCatalogRemovalCredentials(paths, objects.back(), *lock);
    EXPECT_EQ(describe(credentials), (Strings{"check " + paths.object(view_uuid), "check " + paths.dropLock(view_uuid)}));
    EXPECT_EQ(dynamic_cast<const Coordination::CheckRequest &>(*credentials[0]).stat_to_check->version, 4);

    /// The end of the data of the inner table does not change the main record, so the epoch stays.
    const auto done = describe(catalog.store->buildCommit(makeCatalogDataRemovedPlan(objects.front())).requests);
    indexOf(done, "set " + paths.object(inner_uuid) + " 4");
    EXPECT_EQ(std::ranges::count(done, "set " + paths.uuids() + " -1"), 1);
    EXPECT_TRUE(std::ranges::none_of(done, [&](const auto & request) { return request.contains(toString(view_uuid)); }));

    /// Another server changes only the main record.
    const auto takeover = describe(catalog.store->buildCommit(makeCatalogTakeOverPlan(objects.back(), *lock)).requests);
    indexOf(takeover, "set " + paths.object(view_uuid) + " 4");
    indexOf(takeover, "check " + paths.dropLock(view_uuid));

    /// The lock is under the record of the main object.
    const auto removal = describe(catalog.store->buildCommit(makeCatalogRecordsRemovalPlan(objects, lock)).requests);
    EXPECT_LT(indexOf(removal, "check " + paths.dropLock(view_uuid)), indexOf(removal, "remove " + paths.dropLock(view_uuid)));
    EXPECT_LT(indexOf(removal, "remove " + paths.dropLock(view_uuid)), indexOf(removal, "remove " + paths.object(view_uuid)));
    indexOf(removal, "remove " + paths.object(inner_uuid));
    EXPECT_TRUE(std::ranges::none_of(removal, [&](const auto & request) { return request.starts_with("remove " + paths.names()); }));
}

TEST(SharedCatalogS3, TablesOfADroppedDatabaseKeepTheirNames)
{
    const TestCatalog catalog;
    const auto lock = std::make_shared<zkutil::EphemeralNodeGuard>(catalog.zookeeper, paths.dropLock(view_uuid), 8);
    zkutil::EphemeralNodeGuard mutex(catalog.zookeeper, "/clickhouse/snapshot/commit_mutex", 9);
    lock->detach();
    mutex.detach();
    auto state = makeStateWithView();
    setObject(state, database_uuid, makeDatabase(CatalogObjectStage::DropInProgress));
    auto objects = getCatalogRemovalGroup(state, view_uuid).objects;
    const auto plan = makeCatalogFencePlan(objects, *lock, &mutex, NOW);
    for (const auto & target : plan.targets)
        EXPECT_EQ(target.after->drop_reason, CatalogDropReason::DatabaseDropped);
    const auto fence = describe(catalog.store->buildCommit(plan).requests);
    EXPECT_TRUE(std::ranges::none_of(fence, [&](const auto & request) { return request.contains(paths.names()); }));

    for (size_t i = 0; i < objects.size(); ++i)
        objects[i].record = *plan.targets[i].after;
    const auto removal = describe(catalog.store->buildCommit(makeCatalogRecordsRemovalPlan(objects, lock)).requests);
    indexOf(removal, "remove " + paths.tableName(database_uuid, "v"));

    /// The database itself has no name any more, only the directory of the names of its tables.
    const auto database_lock = std::make_shared<zkutil::EphemeralNodeGuard>(catalog.zookeeper, paths.dropLock(database_uuid), 8);
    database_lock->detach();
    const auto end = describe(catalog.store->buildCommit(
        makeCatalogRecordsRemovalPlan({*state.tryGet(database_uuid)}, database_lock)).requests);
    indexOf(end, "remove " + paths.tableNames(database_uuid));
    EXPECT_TRUE(std::ranges::none_of(end, [&](const auto & request) { return request == "remove " + paths.databaseName("d"); }));
}

TEST(SharedCatalogS3, DataVerifiedByHand)
{
    auto state = makeStateWithView();
    auto verify = [&](const UUID & uuid) { return makeCatalogDataVerifiedTarget(state, *state.tryGet(uuid), NOW); };
    EXPECT_EQ(getErrorCode([&] { verify(inner_uuid); }), ErrorCodes::BAD_ARGUMENTS);

    /// The removal of a table of a dropped database stops before anything is written about it.
    setObject(state, database_uuid, makeDatabase(CatalogObjectStage::DropInProgress));
    EXPECT_EQ(verify(inner_uuid).after->drop_reason, CatalogDropReason::DatabaseDropped);
    for (const auto stage : {CatalogObjectStage::DropScheduled, CatalogObjectStage::DropInProgress})
    {
        state = makeStateWithView(stage);
        const auto after = *verify(inner_uuid).after;
        EXPECT_EQ(after.stage, CatalogObjectStage::DropInProgress);
        EXPECT_EQ(after.cleanup, CatalogCleanup::Done);
        EXPECT_EQ(after.drop_reason, CatalogDropReason::Query);
        EXPECT_FALSE(after.findProblem());
        /// It has no data.
        EXPECT_EQ(getErrorCode([&] { verify(view_uuid); }), ErrorCodes::BAD_ARGUMENTS);
    }
}

TEST(SharedCatalogS3, DroppedTables)
{
    auto state = makeStateWithView(CatalogObjectStage::DropScheduled);
    auto failed = makeTable("failed");
    failed.stage = CatalogObjectStage::DropInProgress;
    failed.drop_time = NOW;
    failed.drop_reason = CatalogDropReason::StuckIntention;
    setObject(state, table_uuid, failed);
    const auto tables = listCatalogDroppedTables(state);
    ASSERT_EQ(tables.size(), 2u);
    EXPECT_EQ(tables[0].database, "d");
    EXPECT_EQ(tables[0].removal_time, static_cast<time_t>(NOW + 480));
    EXPECT_TRUE(listCatalogDroppedTables(makeStateWithView(CatalogObjectStage::Detached)).empty());
}

TEST(SharedCatalogS3, StuckIntentionsByTwoClocks)
{
    constexpr UInt64 observed_ms = CatalogStuckIntentions::MIN_OBSERVED_MS;
    CatalogUnknownObject object;
    object.object = {.identity = {.uuid = table_uuid, .czxid = 5, .version = 0}, .record = makeTable("t")};
    object.create_time_ms = 1'000'000;

    CatalogStuckIntentions intentions;
    EXPECT_TRUE(intentions.observe({object}, 1000).empty());
    EXPECT_TRUE(intentions.observe({object}, 1000 + observed_ms - 1).empty());
    EXPECT_EQ(intentions.observe({object}, 1000 + observed_ms).size(), 1u);

    /// The creator was there again for a moment, or has written the instance: everything begins again.
    auto locked = object;
    locked.has_intention_lock = true;
    EXPECT_TRUE(intentions.observe({locked}, 2000 + observed_ms).empty());
    EXPECT_TRUE(intentions.observe({object}, 3000 + observed_ms).empty());
    EXPECT_TRUE(intentions.observe({object}, 2999 + 2 * observed_ms).empty());
    auto changed = object;
    changed.object.identity.version = 1;
    EXPECT_TRUE(intentions.observe({changed}, 3000 + 2 * observed_ms).empty());
    EXPECT_EQ(intentions.observe({changed}, 3000 + 3 * observed_ms).size(), 1u);
    /// It is gone, another one with the same UUID begins from the start.
    EXPECT_TRUE(intentions.observe({}, 4000 + 3 * observed_ms).empty());
    EXPECT_TRUE(intentions.observe({changed}, 5000 + 3 * observed_ms).empty());

    /// By the clock of Keeper, which may also be set back.
    EXPECT_FALSE(CatalogStuckIntentions::isOld(object, object.create_time_ms - 1, 3600));
    EXPECT_FALSE(CatalogStuckIntentions::isOld(object, object.create_time_ms + 3'599'999, 3600));
    EXPECT_TRUE(CatalogStuckIntentions::isOld(object, object.create_time_ms + 3'600'000, 3600));
}

TEST(SharedCatalogS3, StateOfAQueryOnAnotherServer)
{
    CatalogReplicaStatus status;
    status.version = 9;
    EXPECT_EQ(getCatalogQueryState(status, 10), CatalogQueryState::Waiting);
    /// What is broken in an older version may be the previous table.
    status.error = "x";
    EXPECT_EQ(getCatalogQueryState(status, 10), CatalogQueryState::Waiting);
    status.version = 10;
    EXPECT_EQ(getCatalogQueryState(status, 10), CatalogQueryState::Failed);
    status.error.reset();
    status.is_pending = true;
    EXPECT_EQ(getCatalogQueryState(status, 10), CatalogQueryState::Waiting);
    status.is_pending = false;
    EXPECT_EQ(getCatalogQueryState(status, 11), CatalogQueryState::Waiting);
    EXPECT_EQ(getCatalogQueryState(status, 10), CatalogQueryState::Finished);
}

TEST(SharedCatalogS3, DropAndUndropInKeeper)
{
    const TestCatalog catalog;
    catalog.createDatabase();
    auto created = makeStateWithView();
    auto view = created.tryGet(view_uuid)->record;
    auto inner = created.tryGet(inner_uuid)->record;
    catalog.createTables({{view_uuid, view}, {inner_uuid, inner}});
    const auto view_name = paths.tableName(database_uuid, "v");
    EXPECT_EQ(catalog.zookeeper->get(view_name), toString(view_uuid));

    /// DETACH keeps the names.
    catalog.commit(makeCatalogDetachTargets(*catalog.read(), view_uuid, NOW));
    EXPECT_TRUE(catalog.zookeeper->exists(view_name));
    catalog.commit(makeCatalogAttachTargets(*catalog.read(), view_uuid));

    catalog.commit(makeCatalogDropTargets(*catalog.read(), view_uuid, 480, NOW));
    EXPECT_FALSE(catalog.zookeeper->exists(view_name));
    EXPECT_TRUE(catalog.zookeeper->getChildren(paths.tableNames(database_uuid)).empty());

    /// The name is taken meanwhile: nothing is changed.
    catalog.createTables({{table_uuid, makeTable("v")}});
    const auto version = catalog.read()->versions.version;
    EXPECT_EQ(catalog.commit(makeCatalogUndropTargets(*catalog.read(), database_uuid, "v", view_uuid)).status,
        CatalogCommitResult::Status::NameExists);
    EXPECT_EQ(catalog.read()->versions.version, version);

    catalog.commit(makeCatalogDropTargets(*catalog.read(), table_uuid, 480, NOW));
    EXPECT_EQ(findCatalogUndropCandidates(*catalog.read(), database_uuid, "v").size(), 2u);
    catalog.commit(makeCatalogUndropTargets(*catalog.read(), database_uuid, "v", view_uuid));
    EXPECT_EQ(catalog.zookeeper->get(view_name), toString(view_uuid));
    EXPECT_EQ(catalog.zookeeper->getChildren(paths.tableNames(database_uuid)).size(), 2u);
    EXPECT_TRUE(findCatalogStateProblems(*catalog.read()).empty());
}

TEST(SharedCatalogS3, UnknownObjectsAndSnapshotLocks)
{
    const TestCatalog catalog;
    catalog.createDatabase();
    const auto state = catalog.read();
    EXPECT_TRUE(readUnknownCatalogObjects(catalog.zookeeper, paths, {}, *state).empty());
    const auto intention = catalog.store->beginObject(
        table_uuid, makeTable("t"), *catalog.store->tryReadObject(catalog.zookeeper, database_uuid));
    auto objects = readUnknownCatalogObjects(catalog.zookeeper, paths, {}, *catalog.read());
    ASSERT_EQ(objects.size(), 1u);
    EXPECT_TRUE(objects[0].has_intention_lock);
    EXPECT_EQ(objects[0].object.identity, intention.object.identity);
    catalog.zookeeper->remove(paths.intentionLock(table_uuid));
    objects = readUnknownCatalogObjects(catalog.zookeeper, paths, {}, *state);
    ASSERT_EQ(objects.size(), 1u);
    EXPECT_FALSE(objects[0].has_intention_lock);

    /// Of the snapshots that are not complete yet as well: whatever is there.
    const std::vector<UUID> uuids{view_uuid, table_uuid};
    EXPECT_FALSE(findCatalogSnapshotLock(catalog.zookeeper, uuids));
    const String locks = String(SNAPSHOT_ROOT_PATH) + "/" + toString(table_uuid);
    catalog.zookeeper->createAncestors(locks + "/all_0_0_0");
    EXPECT_FALSE(findCatalogSnapshotLock(catalog.zookeeper, uuids));
    catalog.zookeeper->create(locks + "/all_0_0_0", "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(findCatalogSnapshotLock(catalog.zookeeper, uuids), table_uuid);
}

/// A query may keep the old snapshot for a moment after the table itself is gone.
TEST(SharedCatalogS3, OwnReservationIsTakenAgain)
{
    getContext();
    const auto object = std::make_shared<const CatalogObject>(
        CatalogObject{.identity = {.uuid = table_uuid, .czxid = 5, .version = 1}, .record = makeTable("t")});
    size_t reserved = 0;
    auto reserve = [&]
    {
        ++reserved;
        return std::make_shared<TemporaryLockForUUIDDirectory>(table_uuid);
    };
    CatalogLocalSlots slots;
    slots.want(table_uuid, object, 0, reserve);
    auto reader = slots.tryGet(table_uuid)->reservation;
    slots.unwant(table_uuid);
    ASSERT_FALSE(slots.tryGet(table_uuid));
    slots.want(table_uuid, object, 0, reserve);
    EXPECT_EQ(slots.tryGet(table_uuid)->reservation, reader);
    EXPECT_EQ(reserved, 1u);

    slots.unwant(table_uuid);
    reader.reset();
    EXPECT_FALSE(DatabaseCatalog::instance().hasUUIDMapping(table_uuid));
    slots.want(table_uuid, object, 0, reserve);
    EXPECT_EQ(reserved, 2u);
}

TEST(SharedCatalogS3, UndropChoosesTheLastDropped)
{
    auto make = [](const UUID & uuid)
    {
        return std::make_shared<const CatalogObject>(
            CatalogObject{.identity = {.uuid = uuid, .czxid = 5, .version = 3}, .record = makeTable("t")});
    };
    auto make_stat = [](int64_t mzxid, Int32 version = 3, int64_t czxid = 5)
    {
        Coordination::Stat stat{};
        stat.czxid = czxid;
        stat.mzxid = mzxid;
        stat.version = version;
        return std::optional(stat);
    };
    const std::vector<CatalogObjectPtr> candidates{make(view_uuid), make(table_uuid)};
    EXPECT_EQ(chooseCatalogUndropCandidate(candidates, {make_stat(10), make_stat(20)}), table_uuid);
    EXPECT_EQ(chooseCatalogUndropCandidate(candidates, {make_stat(30), make_stat(20)}), view_uuid);
    /// The removal of the older one has just begun: its last change is the newest one, but it cannot be brought back.
    EXPECT_EQ(chooseCatalogUndropCandidate(candidates, {make_stat(30, 4), make_stat(20)}), table_uuid);
    /// Another object with the same UUID, and no object at all.
    EXPECT_EQ(chooseCatalogUndropCandidate(candidates, {make_stat(30, 3, 6), make_stat(20)}), table_uuid);
    EXPECT_EQ(chooseCatalogUndropCandidate(candidates, {make_stat(10), std::nullopt}), view_uuid);
    EXPECT_FALSE(chooseCatalogUndropCandidate(candidates, {std::nullopt, make_stat(20, 4)}));
    EXPECT_FALSE(chooseCatalogUndropCandidate({}, {}));
}

/// The query calls this before the other checks, with what it has published.
TEST(SharedCatalogS3, InnerTableNamesItsMainObject)
{
    const auto state = makeStateWithView();
    const auto view = state.tryGet(view_uuid);
    const auto inner = state.tryGet(inner_uuid);
    EXPECT_EQ(getErrorCode([&] { checkIsNotCatalogInnerTable(*view, nullptr, "drop"); }), 0);
    /// The group is broken.
    EXPECT_EQ(getErrorCode([&] { checkIsNotCatalogInnerTable(*inner, nullptr, "drop"); }), 0);
    try
    {
        checkIsNotCatalogInnerTable(*inner, view, "detach");
        FAIL();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
        EXPECT_TRUE(e.message().contains("`v` (" + toString(view_uuid) + "), detach that one")) << e.message();
    }
}

TEST(SharedCatalogS3, CommitUnderALockIsNeverRepeated)
{
    /// The second one takes another server UUID, so Keeper refuses the session of the first one, and the answer counts as lost.
    const TestCatalog first;
    const TestCatalog second;
    CatalogPlan plan;
    CatalogPlan::Target target;
    target.uuid = database_uuid;
    target.after = makeDatabase();
    plan.targets.push_back(target);

    for (const auto & [is_applied, expected] : std::vector<std::pair<bool, CatalogLockedCommitResult>>{
             {false, CatalogLockedCommitResult::Lost}, {true, CatalogLockedCommitResult::CommittedWithoutLock}})
    {
        /// The session of the lock, although the current one is another.
        const auto session = std::make_shared<const CatalogSession>([&] { return second.zookeeper; }, paths);
        size_t asked = 0;
        const auto result = CatalogStore(session).commitUnderLock(first.zookeeper, plan, [&](const zkutil::ZooKeeperPtr & zookeeper)
        {
            ++asked;
            EXPECT_EQ(zookeeper, second.zookeeper);
            return is_applied;
        });
        EXPECT_EQ(result, expected);
        EXPECT_EQ(asked, 1u);
        EXPECT_TRUE(first.zookeeper->expired());
        /// The new session has not sent it.
        EXPECT_FALSE(second.zookeeper->exists(paths.object(database_uuid)));
        EXPECT_EQ(second.read()->versions.version, 0);
    }

    /// Nobody can tell: an exception, and nothing else is done.
    EXPECT_EQ(getErrorCode([&]
    {
        second.store->commitUnderLock(first.zookeeper, plan, [](const auto &) -> bool
        {
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "unknown");
        });
    }), ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
    EXPECT_FALSE(second.zookeeper->exists(paths.object(database_uuid)));

    /// An answer of Keeper is not a loss.
    const auto must_not_ask = [](const zkutil::ZooKeeperPtr &)
    {
        ADD_FAILURE();
        return false;
    };
    auto refused = plan;
    refused.extra.push_back(zkutil::makeCheckRequest("/does/not/exist", -1));
    refused.on_extra_failed = [](size_t, Coordination::Error code) { throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", code); };
    EXPECT_EQ(getErrorCode([&] { second.store->commitUnderLock(second.zookeeper, refused, must_not_ask); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_FALSE(second.zookeeper->expired());
    EXPECT_EQ(second.store->commitUnderLock(second.zookeeper, plan, must_not_ask), CatalogLockedCommitResult::Committed);
    EXPECT_TRUE(second.zookeeper->exists(paths.object(database_uuid)));
}

/// What is asked after the answer to D4 or to a later commit was lost. The history is not needed.
TEST(SharedCatalogS3, WhetherALostCommitWasApplied)
{
    const TestCatalog catalog;
    catalog.createDatabase();
    catalog.createTables({{table_uuid, makeTable("t", "SharedMergeTree")}});
    auto is_applied = [&](const CatalogPlan & plan) { return isCatalogRemovalCommitApplied(*catalog.store, catalog.zookeeper, plan); };
    auto read = [&] { return *catalog.store->tryReadObject(catalog.zookeeper, table_uuid); };

    CatalogPlan fence;
    CatalogPlan::Target target;
    target.uuid = table_uuid;
    target.before = read();
    target.after = target.before->record;
    target.after->stage = CatalogObjectStage::DropInProgress;
    target.after->cleanup = CatalogCleanup::Fenced;
    target.after->drop_reason = CatalogDropReason::Query;
    target.after->drop_time = NOW;
    target.after->instance = makeInstance("t", 77);
    fence.targets.push_back(target);
    EXPECT_FALSE(is_applied(fence));

    /// The record alone is not enough, and `dropped` of somebody else neither.
    catalog.store->commit(fence);
    EXPECT_EQ(getErrorCode([&] { is_applied(fence); }), ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
    const String dropped = "/clickhouse/tables/t/dropped";
    catalog.zookeeper->createAncestors(dropped);
    catalog.zookeeper->create(dropped, toString(makeUUID(200)), zkutil::CreateMode::Persistent);
    EXPECT_EQ(getErrorCode([&] { is_applied(fence); }), ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
    catalog.zookeeper->set(dropped, toString(fence.operation_id));
    EXPECT_TRUE(is_applied(fence));

    /// The same stage by another operation is not this commit.
    auto other = fence;
    other.operation_id = UUIDHelpers::generateV4();
    EXPECT_FALSE(is_applied(other));

    CatalogPlan takeover;
    target.before = read();
    target.after = target.before->record;
    takeover.targets.push_back(target);
    EXPECT_FALSE(is_applied(takeover));
    catalog.store->commit(takeover);
    EXPECT_TRUE(is_applied(takeover));
    EXPECT_FALSE(is_applied(fence));

    CatalogPlan removal;
    target.before = read();
    target.after.reset();
    removal.targets.push_back(target);
    EXPECT_FALSE(is_applied(removal));
    catalog.store->commit(removal);
    EXPECT_TRUE(is_applied(removal));
}

TEST(SharedCatalogS3, RefreshCancelsTheWaitForTheOthers)
{
    const TestCatalog catalog;
    const auto connection = std::make_shared<SharedCatalogConnection>();
    connection->session = catalog.session;
    connection->store = catalog.store;
    auto context = Context::createCopy(getContext().context);
    StopSource stop;
    context->setDDLQueryCancellation(stop.get_token());
    EXPECT_EQ(getErrorCode([&] { throwIfCatalogQueryIsCancelled(context, CATALOG_QUERY_IS_COMMITTED); }), 0);
    stop.request_stop();
    SharedCatalogQueryStatusSource source(connection, /*version_=*/ 1, /*uuids_=*/ {}, context, {"r1"});
    try
    {
        source.generate();
        FAIL();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::QUERY_WAS_CANCELLED);
        EXPECT_TRUE(e.message().contains(CATALOG_QUERY_IS_COMMITTED)) << e.message();
    }
}
