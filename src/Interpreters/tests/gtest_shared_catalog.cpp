#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Core/ServerUUID.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/SharedCatalog/SharedCatalogDependencies.h>
#include <Interpreters/SharedCatalog/SharedCatalogGroups.h>
#include <Interpreters/SharedCatalog/SharedCatalogHistory.h>
#include <Interpreters/SharedCatalog/SharedCatalogInspection.h>
#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <Interpreters/SharedCatalog/SharedCatalogRecord.h>
#include <Interpreters/SharedCatalog/SharedCatalogReplica.h>
#include <Interpreters/SharedCatalog/SharedCatalogSettings.h>
#include <Interpreters/SharedCatalog/SharedCatalogStartup.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>
#include <Interpreters/SharedCatalog/SharedCatalogStore.h>
#include <Common/Exception.h>
#include <Common/Macros.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/tests/gtest_global_context.h>

#include <Poco/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>

#include <algorithm>
#include <functional>
#include <limits>
#include <set>
#include <sstream>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int HAVE_DEPENDENT_OBJECTS;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int NO_ZOOKEEPER;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_FORMAT;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace
{

UUID makeUUID(UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x1111;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

const UUID database_a = makeUUID(1);
const UUID database_b = makeUUID(2);
const UUID table_a = makeUUID(11);
const UUID table_b = makeUUID(12);
const UUID operation = makeUUID(100);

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

CatalogRecord makeDatabase(const String & name)
{
    CatalogRecord record;
    record.kind = CatalogObjectKind::Database;
    record.stage = CatalogObjectStage::Created;
    record.name = name;
    record.engine = "Shared";
    record.create_query = "ATTACH DATABASE _ UUID '" + toString(database_a) + "'\nENGINE = Shared\n";
    record.operation_id = operation;
    record.create_time = 1000;
    return record;
}

CatalogRecord makeTable(const String & name, const UUID & parent, CatalogObjectStage stage = CatalogObjectStage::Created)
{
    CatalogRecord record;
    record.stage = stage;
    record.name = name;
    record.parent_uuid = parent;
    record.engine = "SharedMergeTree";
    record.create_query = "ATTACH TABLE _\n(\n    `s` String DEFAULT '\\\\ \\n'\n)\nENGINE = SharedMergeTree\nORDER BY tuple()\n";
    record.operation_id = operation;
    record.create_time = 1000;
    if (record.isDropped())
    {
        record.drop_time = 2000;
        record.drop_reason = CatalogDropReason::Query;
    }
    return record;
}

SharedMergeTreeInstance makeInstance(std::optional<int64_t> czxid)
{
    SharedMergeTreeInstance instance;
    instance.zookeeper_path = "/clickhouse/tables/t";
    instance.path_on_disk = "shared_merge_tree/" + toString(table_a) + "/";
    instance.disk.metadata_type = "keeper";
    instance.disk.metadata_zookeeper_name = "default";
    instance.disk.metadata_zookeeper_path = "/clickhouse/disks/s3";
    instance.disk.object_storage_type = "s3";
    instance.disk.objects_namespace = "bucket";
    instance.root_czxid = czxid;
    return instance;
}

CatalogObject makeObject(const UUID & uuid, CatalogRecord record, int64_t czxid = 5, Int32 version = 3)
{
    return {.identity = {.uuid = uuid, .czxid = czxid, .version = version}, .record = std::move(record)};
}

void addObject(CatalogTargetState & state, const UUID & uuid, CatalogRecord record, int64_t czxid = 5, Int32 version = 3)
{
    state.objects[uuid] = std::make_shared<const CatalogObject>(makeObject(uuid, std::move(record), czxid, version));
}

CatalogPlan::Target makeTarget(const CatalogObject & before, std::optional<CatalogRecord> after)
{
    CatalogPlan::Target target;
    target.uuid = before.identity.uuid;
    target.before = before;
    target.after = std::move(after);
    return target;
}

CatalogPlan::Target makeNewDatabase(const UUID & uuid, const String & name)
{
    CatalogPlan::Target target;
    target.uuid = uuid;
    target.after = makeDatabase(name);
    return target;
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

const CatalogPaths test_paths("/clickhouse/shared_catalog");

/// The catalog in a coordination service that lives in this process.
struct TestCatalog
{
    zkutil::ZooKeeperPtr zookeeper;
    std::shared_ptr<const CatalogSession> session;

    TestCatalog()
    {
        getContext();
        /// It is a part of the path of the session node.
        ServerUUID::setRandomForUnitTests();
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        zookeeper = zkutil::ZooKeeper::create(args, nullptr, nullptr);
        initializeCatalogRoot(zookeeper, test_paths);
        session = std::make_shared<const CatalogSession>([keeper = zookeeper] { return keeper; }, test_paths);
    }

    CatalogTargetStatePtr readFull(Int32 min_version = 0) const
    {
        const auto result = CatalogStateReader(test_paths, {}).fetchFull(zookeeper, min_version, nullptr);
        EXPECT_EQ(result.status, CatalogStateReader::Status::Fetched) << result.reason;
        return result.state;
    }

    CatalogCommitResult commit(CatalogPlan plan) const { return CatalogStore(session).commit(std::move(plan)); }

    CatalogCommitResult createDatabase(const UUID & uuid, const String & name) const
    {
        CatalogPlan plan;
        plan.targets.push_back(makeNewDatabase(uuid, name));
        return commit(std::move(plan));
    }

    CatalogCommitResult rename(const UUID & uuid, const String & name) const
    {
        const auto object = CatalogStore(session).tryReadObject(zookeeper, uuid);
        CatalogRecord after = object->record;
        after.name = name;
        CatalogPlan plan;
        plan.targets.push_back(makeTarget(*object, after));
        return commit(std::move(plan));
    }
};

}

TEST(SharedCatalog, RecordRoundTrip)
{
    auto record = makeTable("t `a`\n\\", database_a);
    record.instance = makeInstance(77);
    record.inner_uuids = {table_b, makeUUID(13)};
    const String data = record.serialize();
    const auto parsed = CatalogRecord::parse("x", data);
    EXPECT_EQ(parsed.serialize(), data);
    EXPECT_EQ(parsed.name, record.name);
    EXPECT_EQ(parsed.create_query, record.create_query);
    EXPECT_EQ(parsed.inner_uuids, record.inner_uuids);
    EXPECT_EQ(parsed.getInstanceCzxid(), 77);

    record.instance = RefreshCoordinationInstance{.zookeeper_path = "/clickhouse/refresh/v", .root_czxid = 78};
    EXPECT_EQ(CatalogRecord::parse("x", record.serialize()).getInstanceCzxid(), 78);
    EXPECT_EQ(CatalogRecord::parse("x", makeDatabase("d").serialize()).name, "d");

    EXPECT_TRUE(data.ends_with("\ngroup_settings: \n"));
    record.group_settings["g1"].emplace_back("table_readonly", Field(true));
    EXPECT_TRUE(CatalogRecord::parse("x", record.serialize()).group_settings == record.group_settings);
}

TEST(SharedCatalog, MalformedRecord)
{
    const String data = makeTable("t", database_a).serialize();
    auto is_rejected = [](const String & text)
    {
        return getErrorCode([&] { CatalogRecord::parse("x", text); }) == ErrorCodes::UNKNOWN_FORMAT;
    };
    auto replaced = [&](const String & from, const String & to)
    {
        String text = data;
        const size_t position = text.find(from);
        EXPECT_NE(position, String::npos) << from;
        return text.replace(position, from.size(), to);
    };

    EXPECT_FALSE(is_rejected(data));
    EXPECT_TRUE(is_rejected(""));
    EXPECT_TRUE(is_rejected(data + "x: y\n"));
    EXPECT_TRUE(is_rejected(replaced("format version: 1", "format version: 2")));
    EXPECT_TRUE(is_rejected(replaced("cleanup: none\n", "")));
    EXPECT_TRUE(is_rejected(replaced("cleanup: none\n", "cleanup: none\ncleanup: none\n")));
    EXPECT_TRUE(is_rejected(replaced("cleanup: none", "cleanup: maybe")));
    EXPECT_TRUE(is_rejected(replaced("stage: CREATED", "stage: created")));
    EXPECT_TRUE(is_rejected(replaced("create_time: 1000", "create_time: 01000")));
    EXPECT_TRUE(is_rejected(replaced("create_time: 1000", "create_time: -1")));
    EXPECT_TRUE(is_rejected(replaced("create_time: 1000", "create_time: 99999999999999999999")));
    EXPECT_TRUE(is_rejected(replaced("instance: ", "instance: x")));
    EXPECT_TRUE(is_rejected(replaced("group_settings: \n", "")));
    EXPECT_TRUE(is_rejected(replaced("group_settings: ", "group_settings: x")));

    auto is_contradiction = [](auto change)
    {
        auto record = makeTable("t", database_a);
        change(record);
        return record.findProblem().has_value();
    };
    EXPECT_FALSE(is_contradiction([](auto &) {}));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.parent_uuid = UUIDHelpers::Nil; }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.name.clear(); }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.instance = makeInstance(std::nullopt); }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.cleanup = CatalogCleanup::Fenced; }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.drop_reason = CatalogDropReason::Query; }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.stage = CatalogObjectStage::DropScheduled; }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.main_uuid = table_b; }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.inner_uuids = {table_b, table_b}; }));
    EXPECT_TRUE(is_contradiction([](auto & r) { r.kind = CatalogObjectKind::Database; }));
}

TEST(SharedCatalog, SelfBecomesTheCzxidOfTheRecordChange)
{
    auto record = makeTable("t", database_a, CatalogObjectStage::Intention);
    Coordination::Stat stat;
    stat.czxid = 10;
    stat.mzxid = 10;
    EXPECT_FALSE(parseCatalogObject(table_a, record.serialize(), stat).record.instance);

    record.instance = makeInstance(std::nullopt);
    EXPECT_NE(record.serialize().find(INSTANCE_CZXID_SELF), String::npos);
    EXPECT_EQ(getErrorCode([&] { parseCatalogObject(table_a, record.serialize(), stat); }), ErrorCodes::UNKNOWN_FORMAT);
    stat.version = 1;
    stat.mzxid = 25;
    const auto object = parseCatalogObject(table_a, record.serialize(), stat);
    EXPECT_EQ(object.record.getInstanceCzxid(), 25);
    EXPECT_EQ(object.identity, (RecordIdentity{.uuid = table_a, .czxid = 10, .version = 1}));
    stat.version = 2;
    EXPECT_EQ(getErrorCode([&] { parseCatalogObject(table_a, record.serialize(), stat); }), ErrorCodes::UNKNOWN_FORMAT);

    /// Outside of INTENTION it is an error.
    record.stage = CatalogObjectStage::Created;
    EXPECT_EQ(getErrorCode([&] { CatalogRecord::parse("x", record.serialize()); }), ErrorCodes::UNKNOWN_FORMAT);
}

TEST(SharedCatalog, Visibility)
{
    const auto database = makeDatabase("d");
    auto dropped_database = database;
    dropped_database.stage = CatalogObjectStage::DropScheduled;
    const auto table = makeTable("t", database_a);
    EXPECT_TRUE(isCatalogObjectVisible(database, nullptr));
    EXPECT_TRUE(isCatalogObjectVisible(table, &database));
    EXPECT_FALSE(isCatalogObjectVisible(table, &dropped_database));
    EXPECT_FALSE(isCatalogObjectVisible(table, nullptr));
    EXPECT_FALSE(isCatalogObjectVisible(makeTable("t", database_a, CatalogObjectStage::Detached), &database));
}

TEST(SharedCatalog, SecretsAreHidden)
{
    getContext();
    const String shown = hideSecretsInDefinition(
        "ATTACH TABLE _ UUID '" + toString(table_a) + "' (`x` UInt8) ENGINE = MySQL('host:3306', 'db', 't', 'user', 'S3cret!')");
    EXPECT_EQ(shown.find("S3cret!"), String::npos) << shown;
    EXPECT_NE(shown.find("MySQL"), String::npos) << shown;
    EXPECT_EQ(hideSecretsInDefinition("not a query with S3cret!").find("S3cret!"), String::npos);

    /// What is in the history is not trusted, the tool hides the secrets again.
    for (const auto * query : {
             "CREATE TABLE d.t (`x` UInt8) ENGINE = MySQL('host:3306', 'db', 't', 'user', 'S3cret!')",
             "CREATE TABLE d.t (`x` UInt8) ENGINE = S3('https://host/bucket/x', 'key', 'S3cret!', 'CSV')",
             "CREATE TABLE d.t (`x` UInt8) ENGINE = S3('https://host/bucket/x', 'key', 'S3cret!', 'S3cret!', 'CSV')",
             "CREATE DATABASE d ENGINE = PostgreSQL('host:5432', 'db', 'user', 'S3cret!')",
             "CREATE TABLE d.t (`x` UInt8) ENGINE = Null COMMENT 'S3cret!",
             "password = 'S3cret!'",
             "shared-catalog-util drop --token='S3cret!'"})
    {
        const String hidden = hideSecretsInHistoryQuery(query);
        EXPECT_EQ(hidden.find("S3cret!"), String::npos) << hidden;
        EXPECT_FALSE(hidden.empty());
    }
    EXPECT_NE(hideSecretsInHistoryQuery("DROP TABLE d.t").find("DROP TABLE"), String::npos);
    const String tool_query = "shared-catalog-util drop " + toString(table_a) + " --data-verified";
    EXPECT_EQ(hideSecretsInHistoryQuery(tool_query), tool_query);

    const String message = hideSecretsInText(
        "failed: password='S3cret!', aws_secret_access_key = 'S3''cret!', \"session_token\": 'S3cret!', name = 'visible', secret: 'S3cret!");
    EXPECT_EQ(message.find("cret!"), String::npos) << message;
    EXPECT_NE(message.find("visible"), String::npos) << message;
}

TEST(SharedCatalog, HistoryRoundTrip)
{
    CatalogHistoryEntry entry;
    entry.operation_id = operation;
    entry.time = 1234;
    entry.initiator = "host";
    entry.query = "CREATE DATABASE d\n-- \\";
    entry.changed.push_back({.uuid = database_a, .record_czxid = std::nullopt, .new_version = 0, .record = makeDatabase("d")});
    entry.changed.push_back({.uuid = table_a, .record_czxid = 7, .new_version = 2, .record = makeTable("t", database_a)});
    entry.removed.push_back({.uuid = table_b, .record_czxid = 8});
    entry.bumped.push_back({.uuid = database_b, .record_czxid = 9, .new_version = 4});

    const String data = entry.serialize();
    const auto parsed = CatalogHistoryEntry::parse("x", data);
    EXPECT_EQ(parsed.serialize(), data);
    EXPECT_EQ(parsed.query, entry.query);
    EXPECT_FALSE(parsed.changed.at(0).record_czxid);
    EXPECT_EQ(parsed.changed.at(1).record_czxid, 7);
    EXPECT_EQ(CatalogHistoryEntry::tryGetOperationId(data), operation);

    auto is_rejected = [](const String & text)
    {
        return getErrorCode([&] { CatalogHistoryEntry::parse("x", text); }) == ErrorCodes::UNKNOWN_FORMAT;
    };
    EXPECT_TRUE(is_rejected(""));
    EXPECT_TRUE(is_rejected(data + "bumped: x\n"));
    EXPECT_TRUE(is_rejected(data + "removed: " + toString(makeUUID(50)) + " 5\n"));   /// Out of order.
    EXPECT_TRUE(is_rejected(data + "bumped: " + toString(table_a) + " 7 3\n"));       /// Twice.
    EXPECT_TRUE(is_rejected(data.substr(0, data.size() - 1)));

    auto is_contradiction = [&](auto change)
    {
        auto bad = entry;
        change(bad);
        return bad.findProblem().has_value();
    };
    EXPECT_FALSE(is_contradiction([](auto &) {}));
    /// `self` is only for a new database.
    EXPECT_TRUE(is_contradiction([](auto & e) { e.changed[1].record_czxid.reset(); }));
    EXPECT_TRUE(is_contradiction([](auto & e) { e.changed[0].record_czxid = 5; }));
    EXPECT_TRUE(is_contradiction([](auto & e) { e.changed[1].record.operation_id = makeUUID(101); }));
    EXPECT_TRUE(is_contradiction([](auto & e) { e.changed[1].record.stage = CatalogObjectStage::Intention; }));
    EXPECT_TRUE(is_contradiction([](auto & e) { e.changed.clear(); e.removed.clear(); e.bumped.clear(); }));
}

TEST(SharedCatalog, HistoryNodeNames)
{
    EXPECT_EQ(getCatalogHistoryNodeName(12), "ddl-0000000012");
    EXPECT_EQ(parseCatalogHistoryNodeName("ddl-0000000012"), 12);
    for (const auto * name : {"ddl-12", "ddl-00000000012", "ddl-000000001x", "xxx-0000000012", "ddl--000000012", "ddl-9999999999"})
        EXPECT_EQ(getErrorCode([&] { parseCatalogHistoryNodeName(name); }), ErrorCodes::UNKNOWN_FORMAT) << name;
}

TEST(SharedCatalog, HistoryTrim)
{
    constexpr int64_t minute = 60'000;
    auto make = [](size_t count, size_t bytes, int64_t step_ms)
    {
        std::vector<CatalogHistoryNode> nodes;
        for (size_t i = 0; i < count; ++i)
            nodes.push_back({.seq = static_cast<Int32>(i), .bytes = bytes, .ctime_ms = 1'000'000 + static_cast<int64_t>(i) * step_ms});
        return nodes;
    };
    const CatalogHistoryLimits limits{.max_entries = 200, .max_bytes = 1000};
    EXPECT_EQ(planCatalogHistoryTrim({}, limits), 0);
    EXPECT_EQ(planCatalogHistoryTrim(make(200, 1, minute), limits), 0);
    EXPECT_EQ(planCatalogHistoryTrim(make(250, 1, minute), limits), 50);
    /// All of them are younger than 10 minutes.
    EXPECT_EQ(planCatalogHistoryTrim(make(250, 1, 1), limits), 0);
    /// The age does not matter if there are too many bytes.
    EXPECT_EQ(planCatalogHistoryTrim(make(150, 8, 1), limits), 25);
    /// The last 100 stay whatever happens.
    EXPECT_EQ(planCatalogHistoryTrim(make(150, 100, minute), limits), 50);
    EXPECT_EQ(planCatalogHistoryTrim(make(100, 100'000, minute), limits), 0);
}

TEST(SharedCatalog, ReadBatches)
{
    const CatalogReadLimits limits{.max_entries = 3, .max_bytes = 10};
    EXPECT_EQ(planCatalogReadBatches({}, limits), (std::vector<size_t>{}));
    EXPECT_EQ(planCatalogReadBatches({1, 1, 1, 1}, limits), (std::vector<size_t>{3, 4}));
    EXPECT_EQ(planCatalogReadBatches({6, 6, 4}, limits), (std::vector<size_t>{1, 3}));
    EXPECT_EQ(planCatalogReadBatches({100, 1, 100}, limits), (std::vector<size_t>{1, 2, 3}));
}

TEST(SharedCatalog, CommitRequests)
{
    const CatalogStore store(std::make_shared<const CatalogSession>(nullptr, test_paths));
    const auto parent = makeObject(database_a, makeDatabase("a"), 1, 0);
    const auto other_parent = makeObject(database_b, makeDatabase("b"), 2, 5);
    const auto table = makeObject(table_a, makeTable("t", database_a), 3, 1);
    const auto dependency = makeObject(table_b, makeTable("s", database_b), 4, 7);
    auto after = table.record;
    after.name = "u";

    CatalogPlan plan;
    plan.targets.push_back(makeTarget(table, after));
    /// The duplicates disappear: a target is not written as a dependency, a dependency is not checked as a parent.
    plan.blockers = {dependency, other_parent, table, dependency};
    plan.parents = {parent, other_parent, table, parent};
    plan.extra.push_back(zkutil::makeCheckRequest("/extra", 1));
    const auto commit = store.buildCommit(plan);

    const String root = "/clickhouse/shared_catalog";
    const String names = root + "/names/tables/" + toString(database_a);
    EXPECT_EQ(describe(commit.requests), (Strings{
        "check " + root + "/uuids/" + toString(database_a),
        "check " + root + "/uuids/" + toString(table_b),
        "set " + root + "/uuids/" + toString(table_b) + " 7",
        "check " + root + "/uuids/" + toString(database_b),
        "set " + root + "/uuids/" + toString(database_b) + " 5",
        "check " + root + "/uuids/" + toString(table_a),
        "set " + root + "/uuids/" + toString(table_a) + " 1",
        "remove " + names + "/t",
        "create " + names + "/u",
        "check /extra",
        "set " + root + "/uuids -1",
        "create " + root + "/history/ddl-"}));
    EXPECT_EQ(commit.ops.size(), commit.requests.size());
    EXPECT_EQ(commit.ops.at(9).kind, CatalogCommit::OpKind::Extra);
    EXPECT_EQ(commit.version_request, 10u);

    ASSERT_EQ(commit.entry.changed.size(), 1u);
    EXPECT_EQ(commit.entry.changed[0].record_czxid, 3);
    EXPECT_EQ(commit.entry.changed[0].new_version, 2);
    EXPECT_EQ(commit.entry.changed[0].record.operation_id, plan.operation_id);
    ASSERT_EQ(commit.entry.bumped.size(), 2u);
    EXPECT_EQ(commit.entry.bumped[0].new_version, 8);

    /// The czxid and the version are checked everywhere, also of a parent, which is not written; the other fields are not compared.
    auto expect_check = [&](size_t index, const RecordIdentity & identity)
    {
        const auto & check = dynamic_cast<const Coordination::CheckRequest &>(*commit.requests.at(index));
        ASSERT_TRUE(check.stat_to_check);
        Coordination::Stat expected{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
        expected.czxid = identity.czxid;
        expected.version = identity.version;
        EXPECT_EQ(*check.stat_to_check, expected) << index;
    };
    expect_check(0, parent.identity);
    expect_check(1, dependency.identity);
    expect_check(3, other_parent.identity);
    expect_check(5, table.identity);
    const Strings requests = describe(commit.requests);
    EXPECT_EQ(std::ranges::count_if(requests, [&](const auto & r) { return r.starts_with("set " + test_paths.object(database_a)); }), 0);

    /// The data of a dependency does not change.
    const auto & set = dynamic_cast<const Coordination::SetRequest &>(*commit.requests.at(2));
    EXPECT_EQ(set.data, dependency.record.serialize());
}

TEST(SharedCatalog, CommitOfExchangeAndOfWrongPlans)
{
    const CatalogStore store(std::make_shared<const CatalogSession>(nullptr, test_paths));
    const auto a = makeObject(table_a, makeTable("a", database_a), 3, 1);
    const auto b = makeObject(table_b, makeTable("b", database_a), 4, 1);
    auto new_a = a.record;
    auto new_b = b.record;
    std::swap(new_a.name, new_b.name);

    CatalogPlan exchange;
    exchange.targets = {makeTarget(a, new_a), makeTarget(b, new_b)};
    const auto requests = describe(store.buildCommit(exchange).requests);
    /// Both names are removed before they are created again.
    const auto last_remove = std::ranges::find_last_if(requests, [](const auto & r) { return r.starts_with("remove "); }).begin();
    const auto first_name = std::ranges::find_if(requests, [](const auto & r) { return r.starts_with("create ") && r.contains("/names/"); });
    EXPECT_TRUE(last_remove < first_name);
    EXPECT_EQ(std::ranges::count_if(requests, [](const auto & r) { return r.contains("/names/"); }), 4);

    auto get_error = [&](auto change)
    {
        CatalogPlan plan;
        plan.targets.push_back(makeTarget(a, a.record));
        change(plan);
        return getErrorCode([&] { store.buildCommit(plan); });
    };
    EXPECT_EQ(get_error([](auto &) {}), 0);
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    /// LOGICAL_ERROR aborts the process in the other builds.
    EXPECT_EQ(get_error([](auto & p) { p.targets.clear(); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(get_error([](auto & p) { p.targets.push_back(p.targets[0]); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(get_error([](auto & p) { p.targets[0].after->instance = makeInstance(std::nullopt); }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(get_error([](auto & p) { p.targets[0].after->stage = CatalogObjectStage::Intention; }), ErrorCodes::LOGICAL_ERROR);
    EXPECT_EQ(get_error([](auto & p) { p.targets[0].before.reset(); }), ErrorCodes::LOGICAL_ERROR);
    /// A dropped object keeps its name node at most (DatabaseDropped), it does not get one.
    EXPECT_EQ(get_error([](auto & p)
    {
        p.targets[0].after->stage = CatalogObjectStage::DropInProgress;
        p.targets[0].after->drop_reason = CatalogDropReason::DatabaseDropped;
        p.targets[0].after->drop_time = 1;
        p.targets[0].after->name = "other";
    }), ErrorCodes::LOGICAL_ERROR);
#endif
}

TEST(SharedCatalog, IntentionExits)
{
    auto record = makeTable("t", database_a, CatalogObjectStage::Intention);
    record.instance = makeInstance(25);
    const auto object = makeObject(table_a, record, 10, 1);

    const auto stuck = makeCatalogStuckIntentionCleanup(object, 5000);
    EXPECT_TRUE(stuck.require_no_intention_lock);
    EXPECT_EQ(stuck.after->stage, CatalogObjectStage::DropInProgress);
    EXPECT_EQ(stuck.after->drop_reason, CatalogDropReason::StuckIntention);
    EXPECT_EQ(stuck.after->cleanup, CatalogCleanup::None);

    const CatalogStore store(std::make_shared<const CatalogSession>(nullptr, test_paths));
    CatalogPlan plan;
    plan.targets.push_back(stuck);
    const auto commit = store.buildCommit(plan);
    const auto requests = describe(commit.requests);
    EXPECT_EQ(requests.at(0), "absent " + test_paths.intentionLock(table_a));
    EXPECT_EQ(requests.at(1), "check " + test_paths.object(table_a));
    EXPECT_EQ(commit.entry.changed.at(0).new_version, 2);
    /// An INTENTION has no name node, and what failed does not get one.
    EXPECT_TRUE(std::ranges::none_of(requests, [](const auto & r) { return r.contains("/names/"); }));

    Coordination::Requests checks;
    addCatalogInstanceChecks(checks, record);
    EXPECT_EQ(describe(checks), (Strings{"check /clickhouse/tables/t", "absent /clickhouse/tables/t/dropped"}));
}

TEST(SharedCatalog, Transitions)
{
    auto check = [](Int32 v0, Int32 m0, Int32 v1, Int32 first, Int32 m1)
    {
        return checkCatalogTransition(
            {.version = v0, .first_seq = 0, .last_seq = m0}, {.version = v1, .first_seq = first, .last_seq = m1});
    };
    EXPECT_EQ(check(0, -1, 0, 0, -1), CatalogTransition::Valid);
    EXPECT_EQ(check(0, -1, 3, 0, 2), CatalogTransition::Valid);
    EXPECT_EQ(check(10, 9, 12, 10, 11), CatalogTransition::Valid);
    EXPECT_EQ(check(10, 9, 12, 11, 11), CatalogTransition::Trimmed);
    EXPECT_EQ(check(10, 9, 12, 0, 12), CatalogTransition::Mismatch);
    /// The differences are equal, but negative.
    EXPECT_EQ(check(10, 9, 8, 0, 7), CatalogTransition::Backwards);
}

TEST(SharedCatalog, Fold)
{
    CatalogTargetState state;
    addObject(state, database_a, makeDatabase("a"), 5, 3);
    addObject(state, table_a, makeTable("t", database_a), 6, 1);

    CatalogHistoryEntry entry;
    entry.changed.push_back({.uuid = table_a, .record_czxid = 6, .new_version = 2, .record = makeTable("u", database_a)});
    entry.changed.push_back({.uuid = database_b, .record_czxid = std::nullopt, .new_version = 0, .record = makeDatabase("b")});
    entry.bumped.push_back({.uuid = database_a, .record_czxid = 5, .new_version = 4});
    entry.removed.push_back({.uuid = table_b, .record_czxid = 9});
    for (const auto mode : {CatalogFoldMode::Incremental, CatalogFoldMode::Full})
    {
        auto folded = state;
        foldCatalogHistoryEntry(folded, entry, /*entry_czxid=*/ 42, mode, /*entry_version=*/ 7);
        EXPECT_EQ(folded.tryGet(table_a)->commit_version, 7);
        /// It has only got a new version of its node.
        EXPECT_EQ(folded.tryGet(database_a)->commit_version, 0);
        EXPECT_EQ(folded.tryGet(table_a)->record.name, "u");
        EXPECT_EQ(folded.tryGet(table_a)->identity.version, 2);
        /// `self`: the czxid of the entry.
        EXPECT_EQ(folded.tryGet(database_b)->identity.czxid, 42);
        EXPECT_EQ(folded.tryGet(database_a)->identity.version, 4);
        EXPECT_EQ(folded.tryGet(database_a)->record.name, "a");
    }

    auto fold = [&](const CatalogHistoryEntry & other, CatalogFoldMode mode)
    {
        auto folded = state;
        return getErrorCode([&] { foldCatalogHistoryEntry(folded, other, 42, mode); });
    };
    CatalogHistoryEntry unknown;
    unknown.bumped.push_back({.uuid = table_b, .record_czxid = 9, .new_version = 1});
    EXPECT_EQ(fold(unknown, CatalogFoldMode::Incremental), ErrorCodes::UNKNOWN_FORMAT);
    EXPECT_EQ(fold(unknown, CatalogFoldMode::Full), 0);

    CatalogHistoryEntry skipped;
    skipped.changed.push_back({.uuid = table_a, .record_czxid = 6, .new_version = 5, .record = makeTable("u", database_a)});
    EXPECT_EQ(fold(skipped, CatalogFoldMode::Incremental), ErrorCodes::UNKNOWN_FORMAT);
    EXPECT_EQ(fold(skipped, CatalogFoldMode::Full), 0);

    /// Read later than it was removed or changed: the last entry decides.
    CatalogHistoryEntry removed;
    removed.removed.push_back({.uuid = table_a, .record_czxid = 6});
    auto folded = state;
    foldCatalogHistoryEntry(folded, entry, 42, CatalogFoldMode::Full);
    foldCatalogHistoryEntry(folded, removed, 43, CatalogFoldMode::Full);
    EXPECT_FALSE(folded.tryGet(table_a));

    /// A malformed record is repaired by the next change of the object.
    CatalogTargetState with_malformed;
    with_malformed.malformed[table_a] = {.identity = {.uuid = table_a, .czxid = 6, .version = 1}, .reason = "x"};
    CatalogHistoryEntry repair;
    repair.changed.push_back({.uuid = table_a, .record_czxid = 6, .new_version = 2, .record = makeTable("u", database_a)});
    foldCatalogHistoryEntry(with_malformed, repair, 44, CatalogFoldMode::Incremental);
    EXPECT_TRUE(with_malformed.malformed.empty());
    EXPECT_TRUE(with_malformed.tryGet(table_a));
}

TEST(SharedCatalog, StateProblems)
{
    CatalogTargetState state;
    addObject(state, database_a, makeDatabase("a"));
    addObject(state, table_a, makeTable("t", database_a));
    EXPECT_TRUE(findCatalogStateProblems(state).empty());

    {
        auto bad = state;
        addObject(bad, table_b, makeTable("t", database_a));
        const auto problems = findCatalogStateProblems(bad);
        EXPECT_TRUE(problems.contains(table_a) && problems.contains(table_b));
        /// A dropped table does not hold its name.
        addObject(bad, table_b, makeTable("t", database_a, CatalogObjectStage::DropScheduled));
        EXPECT_TRUE(findCatalogStateProblems(bad).empty());
    }
    {
        auto bad = state;
        bad.objects.erase(database_a);
        EXPECT_TRUE(findCatalogStateProblems(bad).contains(table_a));
        /// The tables of a database that is being dropped are all right.
        auto dropped = makeDatabase("a");
        dropped.stage = CatalogObjectStage::DropScheduled;
        dropped.drop_time = 1;
        dropped.drop_reason = CatalogDropReason::Query;
        addObject(bad, database_a, dropped);
        EXPECT_TRUE(findCatalogStateProblems(bad).empty());
    }
    {
        auto group = state;
        auto main_table = makeTable("t", database_a);
        main_table.inner_uuids = {table_b};
        addObject(group, table_a, main_table);
        EXPECT_TRUE(findCatalogStateProblems(group).contains(table_a));
        auto inner = makeTable(".inner_id.x", database_a);
        inner.main_uuid = table_a;
        inner.inner_role = CatalogInnerRole::Target;
        addObject(group, table_b, inner);
        EXPECT_TRUE(findCatalogStateProblems(group).empty());
        main_table.inner_uuids.clear();
        addObject(group, table_a, main_table);
        EXPECT_TRUE(findCatalogStateProblems(group).contains(table_b));
    }
}

TEST(SharedCatalog, DropTargets)
{
    const UUID refresh_uuid = makeUUID(13);
    CatalogTargetState state;
    addObject(state, database_a, makeDatabase("a"));
    auto main_table = makeTable("v", database_a);
    main_table.inner_uuids = {table_b};
    addObject(state, table_a, main_table);
    auto inner = makeTable(".inner_id.v", database_a);
    inner.main_uuid = table_a;
    inner.inner_role = CatalogInnerRole::Target;
    addObject(state, table_b, inner);
    inner.name = ".tmp.inner_id.v";
    inner.inner_role = CatalogInnerRole::RefreshTmp;
    addObject(state, refresh_uuid, inner);

    const auto targets = makeCatalogDropTargets(state, table_a, 100, 5000);
    ASSERT_EQ(targets.size(), 3u);
    for (const auto & target : targets)
    {
        EXPECT_EQ(target.after->stage, CatalogObjectStage::DropScheduled);
        EXPECT_FALSE(target.after->findProblem()) << *target.after->findProblem();
        if (target.uuid == refresh_uuid)
        {
            EXPECT_EQ(target.after->main_uuid, UUIDHelpers::Nil);
            EXPECT_EQ(target.after->drop_delay_seconds, 0u);
        }
        else
            EXPECT_EQ(target.after->drop_delay_seconds, 100u);
    }
    EXPECT_EQ(makeCatalogDropTargets(state, database_a, 100, 5000).size(), 1u);
    EXPECT_EQ(getErrorCode([&] { makeCatalogDropTargets(state, table_b, 100, 5000); }), ErrorCodes::BAD_ARGUMENTS);
    state.objects.erase(table_a);
    EXPECT_EQ(makeCatalogDropTargets(state, table_b, 100, 5000).size(), 1u);
}

TEST(SharedCatalog, NoDropLockOfTheGroup)
{
    Coordination::Requests requests;
    addNoDropLockChecks(requests, test_paths, makeObject(table_a, makeTable("t", database_a)));
    EXPECT_EQ(describe(requests), (Strings{"absent " + test_paths.dropLock(table_a)}));

    /// The removal of a group is locked by its main object.
    auto inner = makeTable(".inner_id.v", database_a);
    inner.main_uuid = table_a;
    inner.inner_role = CatalogInnerRole::Target;
    requests.clear();
    addNoDropLockChecks(requests, test_paths, makeObject(table_b, inner));
    EXPECT_EQ(describe(requests), (Strings{"absent " + test_paths.dropLock(table_b), "absent " + test_paths.dropLock(table_a)}));
}

TEST(SharedCatalog, Dependents)
{
    const auto context = getContext().context;
    const UUID view_uuid = makeUUID(21);
    CatalogTargetState state;
    addObject(state, database_a, makeDatabase("a"));
    addObject(state, database_b, makeDatabase("b"));
    addObject(state, table_a, makeTable("t", database_a));
    addObject(state, table_b, makeTable("s", database_b));
    EXPECT_TRUE(findCatalogDependents(context, state, database_a).empty());

    const String uuid_text = toString(view_uuid);
    auto set_view = [&](const UUID & database, const String & create_query)
    {
        auto view = makeTable("v", database);
        view.create_query = create_query;
        addObject(state, view_uuid, view);
    };
    for (const auto & create_query : {
             "ATTACH VIEW _ UUID '" + uuid_text + "' (`s` String) AS SELECT s FROM a.t",
             "ATTACH VIEW _ UUID '" + uuid_text + "' (`s` String) AS SELECT s FROM s WHERE s IN (SELECT s FROM a.t)",
             "ATTACH MATERIALIZED VIEW _ UUID '" + uuid_text + "' TO a.t (`s` String) AS SELECT s FROM b.s",
             "ATTACH TABLE _ UUID '" + uuid_text + "' (`x` UInt8, `y` String DEFAULT dictGet('a.t', 'v', 1)) ENGINE = Null"})
    {
        set_view(database_b, create_query);
        const auto dependents = findCatalogDependents(context, state, database_a);
        ASSERT_EQ(dependents.size(), 1u) << create_query;
        EXPECT_EQ(dependents[0].uuid, view_uuid);
        EXPECT_NE(dependents[0].reason.find("`a`.`t`"), String::npos) << dependents[0].reason;
        EXPECT_EQ(findCatalogDependents(context, state, table_a).size(), 1u);
        EXPECT_EQ(getErrorCode([&] { checkNoCatalogDependents(context, state, database_a); }), ErrorCodes::HAVE_DEPENDENT_OBJECTS);
    }

    /// In the same database it is dropped together with the table, but the table alone is still used.
    const String view_of_t = "ATTACH VIEW _ UUID '" + uuid_text + "' (`s` String) AS SELECT s FROM a.t";
    set_view(database_a, view_of_t);
    EXPECT_TRUE(findCatalogDependents(context, state, database_a).empty());
    EXPECT_EQ(findCatalogDependents(context, state, table_a).size(), 1u);
    /// Another table with the same name.
    set_view(database_b, "ATTACH VIEW _ UUID '" + uuid_text + "' (`s` String) AS SELECT s FROM b.t");
    EXPECT_TRUE(findCatalogDependents(context, state, database_a).empty());
    /// Dropped already.
    auto dropped = makeTable("v", database_b, CatalogObjectStage::DropScheduled);
    dropped.create_query = view_of_t;
    addObject(state, view_uuid, dropped);
    EXPECT_TRUE(findCatalogDependents(context, state, database_a).empty());
    /// It is not known what it uses. The definition is not quoted.
    set_view(database_b, "S3cret!");
    const auto unknown = findCatalogDependents(context, state, database_a);
    ASSERT_EQ(unknown.size(), 1u);
    EXPECT_EQ(unknown[0].reason.find("S3cret!"), String::npos);

    /// The rule of the tool.
    EXPECT_EQ(getErrorCode([&] { checkCatalogDatabaseIsEmpty(state, database_a); }), ErrorCodes::HAVE_DEPENDENT_OBJECTS);
    addObject(state, table_a, makeTable("t", database_a, CatalogObjectStage::DropScheduled));
    EXPECT_EQ(getErrorCode([&] { checkCatalogDatabaseIsEmpty(state, database_a); }), 0);
}

TEST(SharedCatalog, ToolDropsOnlyWhatNothingDependsOn)
{
    const auto context = getContext().context;
    const UUID view_uuid = makeUUID(21);
    const UUID inner_uuid = makeUUID(22);
    CatalogTargetState state;
    addObject(state, database_a, makeDatabase("a"));
    addObject(state, database_b, makeDatabase("b"));
    addObject(state, table_a, makeTable("t", database_a));
    addObject(state, table_b, makeTable("s", database_a));

    auto drop = [&](const UUID & uuid) { return makeCatalogToolDropTargets(context, state, uuid, 100, 5000); };
    auto get_error = [&](const UUID & uuid) { return getErrorCode([&] { drop(uuid); }); };
    ASSERT_EQ(drop(table_a).size(), 1u);
    EXPECT_EQ(drop(table_a)[0].uuid, table_a);

    /// A view of the table, in the same database or in another one.
    auto view = makeTable("v", database_a);
    for (const auto & database : {database_a, database_b})
    {
        for (const auto * create_query : {
                 "ATTACH VIEW _ (`s` String) AS SELECT s FROM a.t",
                 "ATTACH MATERIALIZED VIEW _ TO a.t (`s` String) AS SELECT s FROM a.s",
                 "ATTACH MATERIALIZED VIEW _ TO b.other (`s` String) AS SELECT s FROM a.t"})
        {
            view.parent_uuid = database;
            view.create_query = create_query;
            addObject(state, view_uuid, view);
            EXPECT_EQ(get_error(table_a), ErrorCodes::HAVE_DEPENDENT_OBJECTS) << create_query;
            EXPECT_EQ(drop(view_uuid).size(), 1u) << create_query;
        }
    }
    /// The last view does not use this one.
    EXPECT_EQ(drop(table_b).size(), 1u);

    /// The view is dropped, so the table can be dropped as well.
    auto dropped_view = makeTable("v", database_b, CatalogObjectStage::DropScheduled);
    dropped_view.create_query = view.create_query;
    addObject(state, view_uuid, dropped_view);
    EXPECT_EQ(drop(table_a).size(), 1u);

    /// The inner table is dropped with its main object, whose own definition does not count, but another user of the inner table does.
    auto main_view = makeTable("m", database_a);
    main_view.create_query = "ATTACH MATERIALIZED VIEW _ (`s` String) ENGINE = Null AS SELECT s FROM a.t";
    main_view.inner_uuids = {inner_uuid};
    addObject(state, table_b, main_view);
    auto inner = makeTable(".inner_id.m", database_a);
    inner.main_uuid = table_b;
    inner.inner_role = CatalogInnerRole::Target;
    addObject(state, inner_uuid, inner);
    EXPECT_EQ(drop(table_b).size(), 2u);
    view.create_query = "ATTACH VIEW _ (`s` String) AS SELECT s FROM a.`.inner_id.m`";
    addObject(state, view_uuid, view);
    EXPECT_EQ(get_error(table_b), ErrorCodes::HAVE_DEPENDENT_OBJECTS);

    /// A database must be empty as well.
    EXPECT_EQ(get_error(database_a), ErrorCodes::HAVE_DEPENDENT_OBJECTS);
    state.objects.erase(view_uuid);
    EXPECT_EQ(get_error(database_a), ErrorCodes::HAVE_DEPENDENT_OBJECTS);
    EXPECT_EQ(drop(database_b).size(), 1u);
}

TEST(SharedCatalog, ProgressDoesNotGoBack)
{
    const CatalogReplicaProgress last{.version = 5, .generation = 2, .failed = {}, .pending = {}};
    auto is_outdated = [&](Int32 version, UInt64 generation)
    {
        return isCatalogProgressOutdated(last, {.version = version, .generation = generation, .failed = {{table_a, "x"}}, .pending = {}});
    };
    EXPECT_TRUE(is_outdated(4, 9));
    /// The same version, but before the failed object was repaired.
    EXPECT_TRUE(is_outdated(5, 1));
    /// The same again: after the session was lost.
    EXPECT_FALSE(is_outdated(5, 2));
    EXPECT_FALSE(is_outdated(5, 3));
    EXPECT_FALSE(is_outdated(6, 0));
}

TEST(SharedCatalog, ActiveNodeDecision)
{
    const UUID mine = makeUUID(1);
    const String other = toString(makeUUID(2));
    EXPECT_EQ(decideOnCatalogActiveNode(other, mine, 30'000, 30'000), CatalogActiveNodeDecision::Wait);
    EXPECT_EQ(decideOnCatalogActiveNode(other, mine, 30'001, 30'000), CatalogActiveNodeDecision::Duplicate);
    EXPECT_EQ(decideOnCatalogActiveNode(toString(mine), mine, 300'000, 30'000), CatalogActiveNodeDecision::Wait);
}

TEST(SharedCatalog, ReplicaInfo)
{
    const CatalogReplicaInfo info{.host = "host", .port = 9000, .replica_group = "", .server_uuid = makeUUID(1)};
    const auto parsed = CatalogReplicaInfo::tryParse(info.serialize());
    ASSERT_TRUE(parsed);
    EXPECT_EQ(parsed->serialize(), info.serialize());
    EXPECT_FALSE(CatalogReplicaInfo::tryParse("x"));
    for (const auto * name : {"", ".", "..", "a/b"})
        EXPECT_EQ(getErrorCode([&] { checkCatalogReplicaName(name); }), ErrorCodes::BAD_ARGUMENTS);
}

TEST(SharedCatalog, VersionLimit)
{
    EXPECT_EQ(getErrorCode([] { checkCatalogVersionForNewDDL(1); }), 0);
    EXPECT_EQ(getErrorCode([] { checkCatalogVersionForNewDDL(1'500'000'000); }), 0);
    EXPECT_EQ(getErrorCode([] { checkCatalogVersionForNewDDL(std::numeric_limits<Int32>::max() - 1000); }), 0);
    EXPECT_EQ(getErrorCode([] { checkCatalogVersionForNewDDL(std::numeric_limits<Int32>::max() - 999); }), ErrorCodes::LIMIT_EXCEEDED);
}

TEST(SharedCatalog, LocalDatabases)
{
    CatalogTargetState state;
    addObject(state, database_a, makeDatabase("a"));
    EXPECT_TRUE(findCatalogLocalConflicts({{.name = "b", .uuid = database_b}}, state).empty());
    EXPECT_EQ(findCatalogLocalConflicts({{.name = "a", .uuid = {}}, {.name = "c", .uuid = database_a}}, state).size(), 2u);

    EXPECT_EQ(chooseCatalogDefaultDatabase("b", {{.name = "b", .uuid = {}}}, state), CatalogDefaultDatabaseSource::Local);
    EXPECT_EQ(chooseCatalogDefaultDatabase("a", {{.name = "b", .uuid = {}}}, state), CatalogDefaultDatabaseSource::Catalog);
    EXPECT_EQ(chooseCatalogDefaultDatabase("default", {}, state), CatalogDefaultDatabaseSource::CreateInCatalog);
}

TEST(SharedCatalog, Settings)
{
    auto load = [](const String & section, const String & top_level = "")
    {
        const String text = "<clickhouse>" + top_level + "<shared_database_catalog>" + section + "</shared_database_catalog></clickhouse>";
        std::istringstream xml(text); // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        const Poco::AutoPtr<Poco::Util::XMLConfiguration> config(new Poco::Util::XMLConfiguration(xml));
        EXPECT_TRUE(SharedCatalogSettings::isEnabled(*config));
        return SharedCatalogSettings::load(*config, Macros(std::map<String, String, std::less<>>{{"replica", "r1"}}));
    };
    const auto defaults = load("");
    EXPECT_EQ(defaults.zookeeper_path, "/clickhouse/shared_catalog");
    EXPECT_EQ(defaults.replica_name, "r1");
    EXPECT_EQ(defaults.cluster_name, "default");
    EXPECT_EQ(defaults.history_limits.max_entries, 5000u);
    EXPECT_EQ(defaults.getReplicaNameArgument("r"), "r");

    const auto settings = load(
        "<zookeeper_path>/x/y/</zookeeper_path><cluster_password>S3cret!</cluster_password><cluster_secret>S3cret!</cluster_secret>",
        "<_functional_tests_helper_shared_catalog_replace_args_macros>1</_functional_tests_helper_shared_catalog_replace_args_macros>");
    EXPECT_EQ(settings.zookeeper_path, "/x/y");
    EXPECT_EQ(settings.getReplicaNameArgument("r"), "rauto_{replica}");
    for (const auto & [name, value] : settings.getPrintable())
        EXPECT_EQ(value.find("S3cret!"), String::npos) << name;

    for (const auto * section : {
             "<zookeeper_path>aux:/x</zookeeper_path>", "<replica_name>a/b</replica_name>", "<max_history_entries>99</max_history_entries>",
             "<state_application_threads>0</state_application_threads>", "<drop_local_threads>100000</drop_local_threads>",
             "<max_read_batch_bytes>99999999999</max_read_batch_bytes>"})
        EXPECT_NE(getErrorCode([&] { load(section); }), 0) << section;
}

TEST(SharedCatalog, CommitAndFetch)
{
    const TestCatalog catalog;
    EXPECT_EQ(readCatalogUUID(catalog.zookeeper, test_paths), initializeCatalogRoot(catalog.zookeeper, test_paths));
    const auto empty = catalog.readFull();
    EXPECT_EQ(empty->versions.version, 0);
    EXPECT_EQ(empty->versions.last_seq, -1);

    const auto created = catalog.createDatabase(database_a, "a");
    EXPECT_EQ(created.status, CatalogCommitResult::Status::Committed);
    EXPECT_EQ(created.version, 1);
    EXPECT_EQ(catalog.createDatabase(database_b, "a").status, CatalogCommitResult::Status::NameExists);
    EXPECT_EQ(catalog.createDatabase(database_b, "b").version, 2);
    EXPECT_EQ(catalog.rename(database_b, "c").version, 3);

    const auto full = catalog.readFull();
    const auto incremental = CatalogStateReader(test_paths, {}).fetchIncremental(catalog.zookeeper, empty, nullptr);
    ASSERT_EQ(incremental.status, CatalogStateReader::Status::Fetched) << incremental.reason;
    for (const auto & state : {full, incremental.state})
    {
        EXPECT_EQ(state->versions.version, 3);
        EXPECT_EQ(state->versions.last_seq, 2);
        ASSERT_EQ(state->objects.size(), 2u);
        EXPECT_EQ(state->tryGet(database_b)->record.name, "c");
    }
    /// The czxid `self` in the history is the real one.
    EXPECT_EQ(full->tryGet(database_a)->identity, incremental.state->tryGet(database_a)->identity);
    EXPECT_EQ(full->tryGet(database_b)->identity, incremental.state->tryGet(database_b)->identity);

    /// Nothing is new: the same state.
    EXPECT_EQ(CatalogStateReader(test_paths, {}).fetchIncremental(catalog.zookeeper, full, nullptr).state, full);

    const auto contents = readCatalogContents(catalog.zookeeper, test_paths, {});
    const auto problems = checkCatalogContents(contents, test_paths, 3600, 5000);
    EXPECT_TRUE(problems.empty()) << problems.front().object << ": " << problems.front().text;
}

TEST(SharedCatalog, CommitConflicts)
{
    const TestCatalog catalog;
    const CatalogStore store(catalog.session);
    catalog.createDatabase(database_a, "a");
    catalog.createDatabase(database_b, "b");
    const auto old_a = *store.tryReadObject(catalog.zookeeper, database_a);
    const auto old_b = *store.tryReadObject(catalog.zookeeper, database_b);
    catalog.rename(database_a, "x");

    auto make_plan = [&]
    {
        auto after = old_b.record;
        after.name = "y";
        CatalogPlan plan;
        plan.targets.push_back(makeTarget(old_b, after));
        plan.parents.push_back(old_a);
        return plan;
    };

    /// The target was changed: an error at once.
    CatalogPlan stale;
    stale.targets.push_back(makeTarget(old_a, old_a.record));
    EXPECT_EQ(getErrorCode([&] { catalog.commit(stale); }), ErrorCodes::ABORTED);

    /// The dependencies are checked again before every retry, the number of retries is limited.
    size_t refreshed = 0;
    auto busy = make_plan();
    busy.on_refreshed = [&](CatalogPlan &) { catalog.rename(database_a, "x" + std::to_string(++refreshed)); };
    EXPECT_EQ(getErrorCode([&] { catalog.commit(busy); }), ErrorCodes::ABORTED);
    EXPECT_EQ(refreshed, 3u);

    /// The parent was changed, but it is still there.
    EXPECT_EQ(catalog.commit(make_plan()).status, CatalogCommitResult::Status::Committed);

    /// The parent is gone.
    CatalogPlan remove;
    remove.targets.push_back(makeTarget(*store.tryReadObject(catalog.zookeeper, database_a), std::nullopt));
    catalog.commit(remove);
    CatalogPlan orphan;
    const auto current_b = *store.tryReadObject(catalog.zookeeper, database_b);
    orphan.targets.push_back(makeTarget(current_b, current_b.record));
    orphan.parents.push_back(old_a);
    EXPECT_EQ(getErrorCode([&] { catalog.commit(orphan); }), ErrorCodes::UNKNOWN_DATABASE);
    EXPECT_FALSE(catalog.readFull()->tryGet(database_a));
}

TEST(SharedCatalog, ExtraRequestsAreMapped)
{
    const TestCatalog catalog;
    CatalogPlan plan;
    plan.targets.push_back(makeNewDatabase(database_a, "a"));
    plan.extra.push_back(zkutil::makeCheckRequest(test_paths.uuids(), -1));
    plan.extra.push_back(zkutil::makeCheckRequest("/does/not/exist", -1));
    size_t failed = 0;
    plan.on_extra_failed = [&](size_t index, Coordination::Error code)
    {
        failed = index;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", code);
    };
    EXPECT_EQ(getErrorCode([&] { catalog.commit(plan); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(failed, 1u);
    EXPECT_EQ(catalog.readFull()->versions.version, 0);
}

TEST(SharedCatalog, BeginAndAbandonObject)
{
    const TestCatalog catalog;
    const CatalogStore store(catalog.session);
    catalog.createDatabase(database_a, "a");
    const auto old_parent = *store.tryReadObject(catalog.zookeeper, database_a);
    catalog.rename(database_a, "b");

    /// The database was changed meanwhile, but it is the same one.
    const auto intention = store.beginObject(table_a, makeTable("t", database_a, CatalogObjectStage::Intention), old_parent);
    EXPECT_EQ(intention.object.identity.version, 0);
    const auto object = store.tryReadObject(catalog.zookeeper, table_a);
    ASSERT_TRUE(object);
    EXPECT_EQ(object->identity, intention.object.identity);
    EXPECT_TRUE(catalog.zookeeper->exists(test_paths.intentionLock(table_a)));

    /// It is not visible, and not in the history.
    const auto state = catalog.readFull();
    EXPECT_EQ(state->versions.version, 2);
    EXPECT_FALSE(state->tryGet(table_a));

    CatalogPlan plan;
    plan.targets.push_back(makeCatalogStuckIntentionCleanup(*object, 5000));
    EXPECT_EQ(getErrorCode([&] { catalog.commit(plan); }), ErrorCodes::ABORTED);
    catalog.zookeeper->remove(test_paths.intentionLock(table_a));
    EXPECT_EQ(catalog.commit(plan).version, 3);
    const auto abandoned = catalog.readFull()->tryGet(table_a);
    ASSERT_TRUE(abandoned);
    EXPECT_EQ(abandoned->record.stage, CatalogObjectStage::DropInProgress);
    EXPECT_EQ(abandoned->identity.czxid, object->identity.czxid);
    EXPECT_EQ(abandoned->identity.version, 1);

    /// The same UUID again.
    const auto parent = *store.tryReadObject(catalog.zookeeper, database_a);
    EXPECT_NE(getErrorCode([&] { store.beginObject(table_a, makeTable("t", database_a, CatalogObjectStage::Intention), parent); }), 0);
}

TEST(SharedCatalog, NothingIsAddedToADroppedDatabase)
{
    const TestCatalog catalog;
    const CatalogStore store(catalog.session);
    catalog.createDatabase(database_a, "a");
    catalog.createDatabase(database_b, "b");
    const auto parent = *store.tryReadObject(catalog.zookeeper, database_a);

    /// The tables of one database do not conflict: its version does not change.
    store.beginObject(table_a, makeTable("t", database_a, CatalogObjectStage::Intention), parent);
    store.beginObject(table_b, makeTable("s", database_a, CatalogObjectStage::Intention), parent);
    EXPECT_EQ(store.tryReadObject(catalog.zookeeper, database_a)->identity, parent.identity);

    CatalogPlan drop;
    drop.targets = makeCatalogDropTargets(*catalog.readFull(), database_a, 100, 5000);
    catalog.commit(drop);
    /// DROP DATABASE has changed only the version. If only the czxid was checked, both of these would succeed.
    EXPECT_EQ(store.tryReadObject(catalog.zookeeper, database_a)->identity.czxid, parent.identity.czxid);
    EXPECT_EQ(getErrorCode([&]
    {
        store.beginObject(makeUUID(13), makeTable("u", database_a, CatalogObjectStage::Intention), parent);
    }), ErrorCodes::UNKNOWN_DATABASE);
    CatalogPlan child;
    const auto other = *store.tryReadObject(catalog.zookeeper, database_b);
    child.targets.push_back(makeTarget(other, other.record));
    child.parents.push_back(parent);
    const Int32 version = catalog.readFull()->versions.version;
    EXPECT_EQ(getErrorCode([&] { catalog.commit(child); }), ErrorCodes::UNKNOWN_DATABASE);
    EXPECT_EQ(catalog.readFull()->versions.version, version);
}

TEST(SharedCatalog, LostSessionCannotCommit)
{
    /// The second one takes another server UUID, so the session of the first one is not valid any more: `check_session_valid` refuses it.
    const TestCatalog first;
    const TestCatalog second;
    const auto session = std::make_shared<const CatalogSession>(
        [&] { return first.zookeeper->expired() ? second.zookeeper : first.zookeeper; }, test_paths);
    CatalogPlan plan;
    plan.targets.push_back(makeNewDatabase(database_a, "a"));
    /// It is not in the history that the new session sees, so it is sent once more.
    EXPECT_EQ(CatalogStore(session).commit(plan).version, 1);
    EXPECT_TRUE(first.zookeeper->expired());
    EXPECT_TRUE(second.readFull()->tryGet(database_a));
}

TEST(SharedCatalog, RootIsCreatedUnderTheRenewedLock)
{
    const TestCatalog catalog;
    const CatalogStore store(catalog.session);
    catalog.createDatabase(database_a, "a");
    const auto parent = *store.tryReadObject(catalog.zookeeper, database_a);
    auto intention = store.beginObject(table_a, makeTable("t", database_a, CatalogObjectStage::Intention), parent);
    const auto identity = intention.object.identity;
    const int64_t old_czxid = intention.lock->getCzxid();

    auto record = intention.object.record;
    record.instance = makeInstance(std::nullopt);
    const Coordination::Requests create_root{zkutil::makeCreateRequest("/clickhouse/tables/t", "", zkutil::CreateMode::Persistent)};
    auto expect_requests = [&]
    {
        const auto requests = store.buildOwnedRootRequests(intention, record, create_root);
        EXPECT_EQ(describe(requests), (Strings{
            "check " + test_paths.intentionLock(table_a), "check " + test_paths.object(table_a), "create /clickhouse/tables/t",
            "set " + test_paths.object(table_a) + " 0"}));
        const auto & lock_check = dynamic_cast<const Coordination::CheckRequest &>(*requests.at(0));
        EXPECT_EQ(lock_check.stat_to_check->czxid, intention.lock->getCzxid());
        EXPECT_EQ(lock_check.stat_to_check->ephemeralOwner, catalog.zookeeper->getClientID());
        const auto & record_check = dynamic_cast<const Coordination::CheckRequest &>(*requests.at(1));
        EXPECT_EQ(record_check.stat_to_check->czxid, identity.czxid);
        EXPECT_EQ(record_check.stat_to_check->version, 0);
    };
    expect_requests();

    /// The session still has the lock.
    std::vector<int64_t> sessions;
    const auto same_lock = store.renewIntentionLock(catalog.zookeeper, identity, old_czxid, sessions);
    EXPECT_EQ(same_lock->getCzxid(), old_czxid);
    EXPECT_TRUE(sessions.empty());
    same_lock->detach();

    /// The ephemeral nodes of TestKeeper are all of one session, so a persistent node stands for the lock of another one.
    auto lock_by_another_session = [&]
    {
        intention.lock->detach();
        catalog.zookeeper->remove(test_paths.intentionLock(table_a));
        catalog.zookeeper->create(test_paths.intentionLock(table_a), "", zkutil::CreateMode::Persistent);
        Coordination::Stat stat;
        EXPECT_TRUE(catalog.zookeeper->exists(test_paths.intentionLock(table_a), &stat));
        EXPECT_NE(stat.ephemeralOwner, catalog.zookeeper->getClientID());
        return stat;
    };

    /// The lock of the lost session is replaced.
    auto stat = lock_by_another_session();
    intention.lock = store.renewIntentionLock(catalog.zookeeper, identity, stat.czxid, sessions);
    EXPECT_NE(intention.lock->getCzxid(), stat.czxid);
    EXPECT_EQ(sessions.size(), 1u);
    expect_requests();

    /// The lock of somebody else, unless it was made by a session of this creation whose answer was lost.
    stat = lock_by_another_session();
    sessions.clear();
    EXPECT_EQ(getErrorCode([&] { store.renewIntentionLock(catalog.zookeeper, identity, old_czxid, sessions); }), ErrorCodes::ABORTED);
    sessions.push_back(stat.ephemeralOwner);
    intention.lock = store.renewIntentionLock(catalog.zookeeper, identity, old_czxid, sessions);
    expect_requests();

    /// The object was cleaned up meanwhile.
    stat = lock_by_another_session();
    auto cleaned = identity;
    cleaned.version = 7;
    EXPECT_EQ(getErrorCode([&] { store.renewIntentionLock(catalog.zookeeper, cleaned, stat.czxid, sessions); }), ErrorCodes::ABORTED);
}

TEST(SharedCatalog, RegistrationSeesEveryOldEntry)
{
    const TestCatalog catalog;
    const CatalogReplicaInfo info{.host = "host", .port = 9000, .replica_group = "", .server_uuid = makeUUID(1)};
    CatalogReplica(catalog.session, "r1", info).activate({});
    catalog.zookeeper->remove(test_paths.replicaActive("r1"));

    size_t active_request = 0;
    const auto ops = makeCatalogRegistrationRequests(catalog.zookeeper, test_paths, "r1", info, active_request);
    /// The previous owner writes its progress after the lists were read.
    catalog.zookeeper->set(test_paths.replica("r1"), "7");
    catalog.zookeeper->create(test_paths.replicaFailed("r1") + "/" + toString(table_a), "x", zkutil::CreateMode::Persistent);
    Coordination::Responses responses;
    EXPECT_EQ(catalog.zookeeper->tryMulti(ops, responses), Coordination::Error::ZBADVERSION);
    EXPECT_EQ(zkutil::getFailedOpIndex(Coordination::Error::ZBADVERSION, responses), 0u);

    CatalogReplica(catalog.session, "r1", info).activate({});
    EXPECT_TRUE(catalog.zookeeper->getChildren(test_paths.replicaFailed("r1")).empty());

    catalog.zookeeper->create(test_paths.replicaFailed("r1") + "/x", "", zkutil::CreateMode::Persistent);
    const auto contents = readCatalogContents(catalog.zookeeper, test_paths, {});
    EXPECT_EQ(contents.replicas.at("r1").malformed_nodes, (Strings{test_paths.replicaFailed("r1") + "/x"}));
    EXPECT_TRUE(contents.replicas.at("r1").failed.empty());
    EXPECT_FALSE(checkCatalogContents(contents, test_paths, 3600, 5000).empty());
}

TEST(SharedCatalog, CommitVersionOfAnObject)
{
    const TestCatalog catalog;
    ASSERT_EQ(catalog.createDatabase(database_a, "a").version, 1);
    const auto first = catalog.readFull();
    EXPECT_EQ(first->tryGet(database_a)->commit_version, 1);

    /// Several changes at once: every object has the version of its own one.
    ASSERT_EQ(catalog.createDatabase(database_b, "b").version, 2);
    ASSERT_EQ(catalog.rename(database_a, "c").version, 3);
    ASSERT_EQ(catalog.rename(database_b, "d").version, 4);
    ASSERT_EQ(catalog.rename(database_b, "e").version, 5);
    const auto second = CatalogStateReader(test_paths, {}).fetchIncremental(catalog.zookeeper, first, nullptr).state;
    ASSERT_TRUE(second);
    EXPECT_EQ(second->tryGet(database_a)->commit_version, 3);
    EXPECT_EQ(second->tryGet(database_b)->commit_version, 5);

    /// It is not known what has happened before a full read.
    EXPECT_EQ(catalog.readFull()->tryGet(database_a)->commit_version, 5);
}

TEST(SharedCatalog, RegistrationsCheck)
{
    const TestCatalog catalog;
    auto info = [](const String & group, UInt64 server)
    {
        return CatalogReplicaInfo{.host = "host", .port = 9000, .replica_group = group, .server_uuid = makeUUID(server)};
    };
    auto check = [&](const CatalogReplicaGroups & groups)
    {
        Coordination::Responses responses;
        return catalog.zookeeper->tryMulti({makeCatalogRegistrationsCheck(test_paths, groups)}, responses);
    };
    CatalogReplica(catalog.session, "r1", info("g1", 1)).activate({});
    auto groups = readCatalogReplicaGroups(catalog.zookeeper, test_paths);
    EXPECT_EQ(groups.groups, std::set<String>{"g1"});
    EXPECT_EQ(check(groups), Coordination::Error::ZOK);

    CatalogReplica(catalog.session, "r2", info("g2", 2)).activate({});
    EXPECT_EQ(check(groups), Coordination::Error::ZBADVERSION);

    /// The same server with another group: the list of the servers does not change.
    groups = readCatalogReplicaGroups(catalog.zookeeper, test_paths);
    EXPECT_EQ(groups.groups, (std::set<String>{"g1", "g2"}));
    catalog.zookeeper->remove(test_paths.replicaActive("r2"));
    CatalogReplica(catalog.session, "r2", info("g3", 2)).activate({});
    EXPECT_EQ(check(groups), Coordination::Error::ZBADVERSION);
    EXPECT_EQ(readCatalogReplicaGroups(catalog.zookeeper, test_paths).groups, (std::set<String>{"g1", "g3"}));
}

TEST(SharedCatalog, FetcherLifecycle)
{
    const TestCatalog catalog;
    CatalogStateFetcher fetcher(catalog.session, {}, {});
    fetcher.shutdown();
    fetcher.startup();   /// Does nothing after shutdown().
    fetcher.shutdown();

    CatalogStateFetcher other(catalog.session, {}, {});
    other.startup();
    other.startup();
    other.shutdown();
    other.shutdown();
}

TEST(SharedCatalog, RegisterAndRemoveReplica)
{
    const TestCatalog catalog;
    const CatalogReplicaInfo info{.host = "host", .port = 9000, .replica_group = "g", .server_uuid = makeUUID(1)};
    CatalogReplica replica(catalog.session, "r1", info);
    replica.activate({});
    EXPECT_TRUE(replica.isActive());
    EXPECT_EQ(catalog.zookeeper->get(test_paths.replica("r1")), "0");
    /// The registration does not touch the global version.
    EXPECT_EQ(catalog.readFull()->versions.version, 0);

    EXPECT_EQ(getErrorCode([&] { removeCatalogReplica(catalog.zookeeper, test_paths, "r1"); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(getErrorCode([&] { removeCatalogReplica(catalog.zookeeper, test_paths, "r2"); }), ErrorCodes::BAD_ARGUMENTS);

    /// The next registration forgets what the previous one has written.
    catalog.zookeeper->remove(test_paths.replicaActive("r1"));
    EXPECT_FALSE(replica.isActive());
    catalog.zookeeper->set(test_paths.replica("r1"), "7");
    catalog.zookeeper->create(test_paths.replicaFailed("r1") + "/" + toString(table_a), "x", zkutil::CreateMode::Persistent);
    CatalogReplica(catalog.session, "r1", info).activate({});
    EXPECT_EQ(catalog.zookeeper->get(test_paths.replica("r1")), "0");
    EXPECT_TRUE(catalog.zookeeper->getChildren(test_paths.replicaFailed("r1")).empty());

    catalog.zookeeper->remove(test_paths.replicaActive("r1"));
    removeCatalogReplica(catalog.zookeeper, test_paths, "r1");
    EXPECT_FALSE(catalog.zookeeper->exists(test_paths.replica("r1")));
}

TEST(SharedCatalog, FindCommitAfterLostAnswer)
{
    const TestCatalog catalog;
    const CatalogStore store(catalog.session);
    EXPECT_FALSE(store.findCommit(catalog.zookeeper, operation, -1));
    const auto first = catalog.createDatabase(database_a, "a");
    const auto second = catalog.createDatabase(database_b, "b");
    /// The version may be a later one, but never less than the one of the commit.
    EXPECT_EQ(store.findCommit(catalog.zookeeper, first.operation_id, -1), 2);
    EXPECT_EQ(store.findCommit(catalog.zookeeper, second.operation_id, 0), 2);
    EXPECT_FALSE(store.findCommit(catalog.zookeeper, operation, -1));
    EXPECT_FALSE(store.findCommit(catalog.zookeeper, operation, 1));

    /// The entry that could be the one is removed.
    catalog.zookeeper->remove(test_paths.historyEntry(0));
    EXPECT_EQ(getErrorCode([&] { store.findCommit(catalog.zookeeper, operation, -1); }), ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION);
    EXPECT_FALSE(store.findCommit(catalog.zookeeper, operation, 0));
    EXPECT_EQ(store.findCommit(catalog.zookeeper, second.operation_id, -1), 2);
}

TEST(SharedCatalog, FetchFallsBackAndRefusesToGoBack)
{
    const TestCatalog catalog;
    const auto empty = catalog.readFull();
    catalog.createDatabase(database_a, "a");
    catalog.createDatabase(database_b, "b");
    const auto full = catalog.readFull();
    const CatalogStateReader reader(test_paths, {});

    catalog.zookeeper->remove(test_paths.historyEntry(0));
    EXPECT_EQ(reader.fetchIncremental(catalog.zookeeper, empty, nullptr).status, CatalogStateReader::Status::NeedFull);

    /// Keeper with an older state than the known one.
    auto newer = std::make_shared<CatalogTargetState>(*full);
    newer->versions.version += 1;
    newer->versions.last_seq += 1;
    EXPECT_EQ(reader.fetchIncremental(catalog.zookeeper, newer, nullptr).status, CatalogStateReader::Status::Backwards);
    EXPECT_EQ(reader.fetchFull(catalog.zookeeper, newer->versions.version, nullptr).status, CatalogStateReader::Status::Backwards);

    CatalogStateFetcher fetcher(catalog.session, {}, {});
    fetcher.fetchNow();
    EXPECT_EQ(fetcher.getSnapshot().target->versions.version, 2);
    EXPECT_FALSE(fetcher.getUnavailableReason());
    fetcher.setAppliedVersion(3);
    EXPECT_EQ(getErrorCode([&] { fetcher.fetchNow(); }), ErrorCodes::NO_ZOOKEEPER);
    EXPECT_EQ(getErrorCode([&] { fetcher.checkAvailable(); }), ErrorCodes::NO_ZOOKEEPER);
    /// The last state stays, and a version that is new enough is not accepted any more.
    EXPECT_EQ(fetcher.getSnapshot().target->versions.version, 2);
    catalog.rename(database_a, "x");
    catalog.rename(database_a, "y");
    EXPECT_EQ(getErrorCode([&] { fetcher.fetchNow(); }), ErrorCodes::NO_ZOOKEEPER);
}

TEST(SharedCatalog, MalformedRecordDoesNotHideTheOthers)
{
    const TestCatalog catalog;
    catalog.createDatabase(database_a, "a");
    catalog.createDatabase(database_b, "b");
    catalog.zookeeper->set(test_paths.object(database_b), "S3cret!");
    const auto state = catalog.readFull();
    EXPECT_TRUE(state->tryGet(database_a));
    ASSERT_TRUE(state->malformed.contains(database_b));
    EXPECT_EQ(state->malformed.at(database_b).reason.find("S3cret!"), String::npos);

    const auto contents = readCatalogContents(catalog.zookeeper, test_paths, {});
    EXPECT_FALSE(checkCatalogContents(contents, test_paths, 3600, 5000).empty());
}

TEST(SharedCatalog, TrimKeepsTheCatalogReadable)
{
    const TestCatalog catalog;
    catalog.createDatabase(database_a, "a");
    for (size_t i = 0; i < 119; ++i)
        catalog.rename(database_a, "a" + std::to_string(i));
    const auto log = getLogger("test");
    EXPECT_EQ(trimCatalogHistory(catalog.zookeeper, test_paths.history(), {.max_entries = 100, .max_bytes = 1}, log), 20u);
    EXPECT_EQ(trimCatalogHistory(catalog.zookeeper, test_paths.history(), {.max_entries = 100, .max_bytes = 1}, log), 0u);
    const auto state = catalog.readFull();
    EXPECT_EQ(state->versions.version, 120);
    EXPECT_EQ(state->versions.first_seq, 20);
    EXPECT_EQ(state->tryGet(database_a)->record.name, "a118");
    EXPECT_EQ(catalog.rename(database_a, "b").version, 121);
}

#endif
