#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedCatalogAlter.h>
#include <Interpreters/SharedCatalog/SharedCatalogDDL.h>
#include <Interpreters/SharedCatalog/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalog/SharedCatalogReplicaGroupSettings.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTToJSON.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <optional>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int SYNTAX_ERROR;
    extern const int UNKNOWN_FORMAT;
}

namespace
{

UUID makeUUID(UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x8888;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

const UUID database_uuid = makeUUID(1);
const UUID table_uuid = makeUUID(2);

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

ReplicaGroupSettingsAlter parseAlter(const String & commands)
{
    return parseReplicaGroupSettingsAlter(parse("ALTER TABLE t " + commands + " ON LOCAL GROUP")->as<const ASTAlterQuery &>());
}

/// What the group has after the commands, one after another.
SettingsChanges makeSettings(const Strings & commands)
{
    SettingsChanges settings;
    for (const auto & command : commands)
        settings = applyReplicaGroupSettingsAlter(settings, parseAlter(command));
    return settings;
}

CatalogRecord makeTable(const String & settings = "", const String & engine = "SharedMergeTree")
{
    CatalogRecord record;
    record.stage = CatalogObjectStage::Created;
    record.name = "t";
    record.parent_uuid = database_uuid;
    record.engine = engine;
    record.create_query = "ATTACH TABLE _ UUID '" + toString(table_uuid) + "' (`x` UInt8) ENGINE = " + engine
        + (engine == "SharedMergeTree" ? " ORDER BY x" : "") + settings;
    record.operation_id = makeUUID(100);
    return record;
}

CatalogObjectPtr makeObject(CatalogRecord record, Int32 version)
{
    return std::make_shared<const CatalogObject>(
        CatalogObject{.identity = {.uuid = table_uuid, .czxid = 5, .version = version}, .record = std::move(record)});
}

}

TEST(SharedCatalogS8, SyntaxOfOnLocalGroup)
{
    auto format = [](const String & query) { return parse(query)->formatWithSecretsOneLine(); };
    for (const String query : {
             "ALTER TABLE d.t MODIFY SETTING table_readonly = 1 ON LOCAL GROUP",
             "ALTER TABLE t MODIFY SETTING merge_selecting_sleep_ms = 1, max_merge_selecting_sleep_ms = 2 ON LOCAL GROUP",
             "ALTER TABLE t RESET SETTING table_readonly, old_parts_lifetime ON LOCAL GROUP",
             "ALTER TABLE t MODIFY SETTING table_readonly = 1 ON LOCAL GROUP SETTINGS alter_sync = 2"})
    {
        const auto ast = parse(query);
        const auto & alter = ast->as<const ASTAlterQuery &>();
        EXPECT_TRUE(alter.on_local_group) << query;
        EXPECT_TRUE(ast->clone()->as<const ASTAlterQuery &>().on_local_group) << query;
        const String formatted = format(query);
        EXPECT_TRUE(formatted.contains(" ON LOCAL GROUP")) << formatted;
        EXPECT_EQ(format(formatted), formatted);
        EXPECT_TRUE(parse(formatted)->as<const ASTAlterQuery &>().on_local_group) << formatted;
        EXPECT_TRUE(sanitizeQueryForHistory(ast).contains("ON LOCAL GROUP"));
    }
    EXPECT_FALSE(parse("ALTER TABLE t MODIFY SETTING table_readonly = 1")->as<const ASTAlterQuery &>().on_local_group);

    /// JSON keeps the flag, and does not add it to another ALTER.
    {
        const auto original = parse("ALTER TABLE t MODIFY SETTING table_readonly = 1 ON LOCAL GROUP");
        const auto restored = IAST::createFromJSON(serializeASTToJSON(*original), 1000, 100000);
        EXPECT_TRUE(restored->as<const ASTAlterQuery &>().on_local_group);
        EXPECT_EQ(restored->formatWithSecretsOneLine(), original->formatWithSecretsOneLine());
        const auto plain_original = parse("ALTER TABLE t MODIFY SETTING table_readonly = 1");
        const auto plain = IAST::createFromJSON(serializeASTToJSON(*plain_original), 1000, 100000);
        EXPECT_FALSE(plain->as<const ASTAlterQuery &>().on_local_group);
        EXPECT_EQ(plain->formatWithSecretsOneLine(), plain_original->formatWithSecretsOneLine());
    }

    auto check = [](const String & query) { return getErrorCode([&] { parse(query); }); };
    EXPECT_EQ(check("ALTER TABLE t ON CLUSTER c MODIFY SETTING table_readonly = 1 ON LOCAL GROUP"), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(check("ALTER TABLE t ON CLUSTER c MODIFY SETTING table_readonly = 1"), 0);
    EXPECT_EQ(check("ALTER TEMPORARY TABLE t MODIFY SETTING table_readonly = 1 ON LOCAL GROUP"), ErrorCodes::SYNTAX_ERROR);
    EXPECT_EQ(check("ALTER DATABASE d MODIFY COMMENT 'c' ON LOCAL GROUP"), ErrorCodes::SYNTAX_ERROR);
}

TEST(SharedCatalogS8, WhatAGroupCanChange)
{
    auto check = [](const String & commands) { return getErrorCode([&] { parseAlter(commands); }); };
    for (const String name : {"table_readonly", "old_parts_lifetime", "max_parts_in_total", "parts_to_delay_insert", "parts_to_throw_insert",
             "max_delay_to_insert", "merge_selecting_sleep_ms", "max_merge_selecting_sleep_ms"})
    {
        EXPECT_EQ(check("MODIFY SETTING " + name + " = 1"), 0) << name;
        EXPECT_EQ(check("RESET SETTING " + name), 0) << name;
    }
    for (const String name : {"storage_policy", "disk", "index_granularity", "enable_block_number_column", "enable_block_offset_column",
             "auto_statistics_types", "share_nested_offsets", "min_bytes_for_wide_part", "there_is_no_such_setting"})
    {
        EXPECT_EQ(check("MODIFY SETTING " + name + " = 1"), ErrorCodes::BAD_ARGUMENTS) << name;
        EXPECT_EQ(check("RESET SETTING " + name), ErrorCodes::BAD_ARGUMENTS) << name;
    }

    EXPECT_EQ(check("MODIFY SETTING table_readonly = 1, table_readonly = 0"), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(check("RESET SETTING table_readonly, table_readonly"), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(check("MODIFY SETTING table_readonly = DEFAULT"), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(check("MODIFY COMMENT 'c', MODIFY SETTING table_readonly = 1"), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(check("ADD COLUMN y UInt8"), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(check("DROP PARTITION 1"), ErrorCodes::BAD_ARGUMENTS);
    /// Only a Bool one can be without a value.
    EXPECT_EQ(check("MODIFY SETTING table_readonly"), 0);
    EXPECT_NE(check("MODIFY SETTING max_parts_in_total"), 0);
    EXPECT_NE(check("MODIFY SETTING max_parts_in_total = 'many'"), 0);

    /// The query is refused before the catalog is asked.
    const auto mixed = parse("ALTER TABLE t MODIFY COMMENT 'c', DROP PARTITION 1 ON LOCAL GROUP");
    EXPECT_EQ(getErrorCode([&] { checkCatalogAlterIsSupported(mixed->as<const ASTAlterQuery &>()); }), ErrorCodes::BAD_ARGUMENTS);

    EXPECT_EQ(getErrorCode([] { checkReplicaGroupName("g1"); }), 0);
    for (const String name : {"", ".", "..", "a/b", "a:b", "a=b", "a\nb"})
        EXPECT_EQ(getErrorCode([&] { checkReplicaGroupName(name); }), ErrorCodes::BAD_ARGUMENTS) << name;
}

TEST(SharedCatalogS8, SettingsOfAGroupAreCanonical)
{
    const auto settings = makeSettings({"MODIFY SETTING table_readonly = 1, max_parts_in_total = 7"});
    const String text = serializeSettingsOfReplicaGroup(settings);
    EXPECT_EQ(text, "max_parts_in_total = 7, table_readonly = true");
    /// Another order, another form of the values, not at once.
    EXPECT_EQ(serializeSettingsOfReplicaGroup(makeSettings({"MODIFY SETTING max_parts_in_total = '7', table_readonly = true"})), text);
    EXPECT_EQ(serializeSettingsOfReplicaGroup(makeSettings(
        {"MODIFY SETTING table_readonly", "MODIFY SETTING max_parts_in_total = 5", "MODIFY SETTING max_parts_in_total = 7"})), text);

    EXPECT_EQ(serializeSettingsOfReplicaGroup(applyReplicaGroupSettingsAlter(settings, parseAlter("RESET SETTING max_parts_in_total"))),
        "table_readonly = true");
    /// It has none.
    EXPECT_EQ(serializeSettingsOfReplicaGroup(applyReplicaGroupSettingsAlter(settings, parseAlter("RESET SETTING old_parts_lifetime"))), text);
    EXPECT_TRUE(applyReplicaGroupSettingsAlter(settings, parseAlter("RESET SETTING table_readonly, max_parts_in_total")).empty());
    EXPECT_EQ(serializeSettingsOfReplicaGroup({}), "");
}

TEST(SharedCatalogS8, SettingsInTheRecord)
{
    auto record = makeTable();
    record.group_settings["g2"] = makeSettings({"MODIFY SETTING old_parts_lifetime = 60, table_readonly = 0"});
    record.group_settings["a \\ g"] = makeSettings({"MODIFY SETTING old_parts_lifetime = 1.5, max_delay_to_insert = 3"});
    const String data = record.serialize();
    const auto parsed = CatalogRecord::parse("x", data);
    EXPECT_EQ(parsed.serialize(), data);
    EXPECT_TRUE(parsed.group_settings == record.group_settings);

    const String text = serializeReplicaGroupSettings(record.group_settings);
    EXPECT_TRUE(tryParseReplicaGroupSettings(text));
    EXPECT_TRUE(tryParseReplicaGroupSettings("")->empty());
    for (const String malformed : {
             "g1", "g1=", "g1=table_readonly", "g1=table_readonly = ", "g1=table_readonly = true\n", "\ng1=table_readonly = true",
             "g1=table_readonly = DEFAULT", "g1=table_readonly  = true", "g1\\x=table_readonly = true",
             "g2=table_readonly = true\ng1=table_readonly = true", "g1=table_readonly = true\ng1=table_readonly = true"})
        EXPECT_FALSE(tryParseReplicaGroupSettings(malformed)) << malformed;

    auto has_problem = [](auto change)
    {
        auto other = makeTable();
        change(other);
        const bool result = other.findProblem().has_value();
        EXPECT_EQ(getErrorCode([&] { CatalogRecord::parse("x", other.serialize()); }), result ? ErrorCodes::UNKNOWN_FORMAT : 0);
        return result;
    };
    const auto readonly = makeSettings({"MODIFY SETTING table_readonly = 1"});
    EXPECT_FALSE(has_problem([&](auto & r) { r.group_settings["g1"] = readonly; }));
    EXPECT_TRUE(has_problem([&](auto & r) { r.group_settings[""] = readonly; }));
    EXPECT_TRUE(has_problem([&](auto & r) { r.group_settings["a/b"] = readonly; }));
    EXPECT_TRUE(has_problem([&](auto & r) { r.group_settings["g1"] = SettingsChanges{}; }));
    EXPECT_TRUE(has_problem([&](auto & r) { r.group_settings["g1"].emplace_back("storage_policy", Field(String("s3"))); }));
    EXPECT_TRUE(has_problem([&](auto & r) { r.group_settings["g1"].emplace_back("max_parts_in_total", Field(String("many"))); }));
    EXPECT_TRUE(has_problem([&](auto & r)
    {
        r.group_settings["g1"] = readonly;
        r.group_settings["g1"].emplace_back("max_parts_in_total", Field(UInt64(1)));
    }));
    EXPECT_TRUE(has_problem([&](auto & r)
    {
        r = makeTable("", "Memory");
        r.group_settings["g1"] = readonly;
    }));
    EXPECT_TRUE(has_problem([&](auto & r)
    {
        r.kind = CatalogObjectKind::Database;
        r.parent_uuid = UUIDHelpers::Nil;
        r.engine = "Shared";
        r.group_settings["g1"] = readonly;
    }));
}

TEST(SharedCatalogS8, SettingsOfTheGroupReplaceTheOnesOfTheDefinition)
{
    const SettingsChanges definition{{"index_granularity", Field(UInt64(8192))}, {"table_readonly", Field(UInt64(0))}};
    auto effective = overrideByReplicaGroupSettings(definition, makeSettings({"MODIFY SETTING table_readonly = 1, max_parts_in_total = 7"}));
    ASSERT_EQ(effective.size(), 3u);
    EXPECT_EQ(effective.tryGet("index_granularity")->safeGet<UInt64>(), 8192u);
    EXPECT_EQ(effective.tryGet("max_parts_in_total")->safeGet<UInt64>(), 7u);
    EXPECT_TRUE(effective.tryGet("table_readonly")->safeGet<bool>());
    /// After RESET.
    EXPECT_TRUE(overrideByReplicaGroupSettings(definition, {}) == definition);

    const ReplicaGroupSettings groups{{"g1", makeSettings({"MODIFY SETTING merge_selecting_sleep_ms = 50000"})}};
    EXPECT_TRUE(getSettingsOfReplicaGroup(groups, "g1") == groups.at("g1"));
    EXPECT_TRUE(getSettingsOfReplicaGroup(groups, "g2").empty());
    EXPECT_TRUE(getSettingsOfReplicaGroup(groups, "").empty());

    /// Good for the table itself, and for a table with the defaults in this group, but not together.
    MergeTreeSettings table_settings;
    checkSettingsInReplicaGroups(table_settings, groups, 32, false);
    table_settings.set("max_merge_selecting_sleep_ms", Field(UInt64(20000)));
    table_settings.sanityCheck(32, false);
    EXPECT_EQ(getErrorCode([&] { checkSettingsInReplicaGroups(table_settings, groups, 32, false); }), ErrorCodes::BAD_ARGUMENTS);
}

TEST(SharedCatalogS8, RefreshableMaterializedViewGroupSettings)
{
    CatalogRecord record;
    record.stage = CatalogObjectStage::Created;
    record.name = "mv";
    record.parent_uuid = database_uuid;
    record.engine = "MaterializedView";
    record.create_query = "ATTACH MATERIALIZED VIEW _ REFRESH EVERY 1 HOUR TO a.t2 (`x` UInt8) AS SELECT x FROM a.t";
    record.operation_id = makeUUID(101);
    EXPECT_TRUE(isRefreshableMaterializedViewRecord(record));
    EXPECT_FALSE(record.findProblem());

    auto refresh_alter = [](const String & commands)
    {
        return parseReplicaGroupSettingsAlter(
            parse("ALTER TABLE t " + commands + " ON LOCAL GROUP")->as<const ASTAlterQuery &>(), ReplicaGroupSettingsKind::Refresh);
    };
    auto allowed = refresh_alter("MODIFY SETTING allow_refresh = 0");
    ASSERT_EQ(allowed.changes.size(), 1u);
    EXPECT_EQ(allowed.changes.front().name, "allow_refresh");
    EXPECT_FALSE(allowed.changes.front().value.safeGet<bool>());
    EXPECT_TRUE(refresh_alter("RESET SETTING allow_refresh").resets.contains("allow_refresh"));
    EXPECT_TRUE(refresh_alter("MODIFY SETTING refresh_retries = 3").changes.front().value.safeGet<Int64>() == 3);

    EXPECT_EQ(getErrorCode([&] { refresh_alter("MODIFY SETTING all_replicas = 1"); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(getErrorCode([&] { refresh_alter("RESET SETTING all_replicas"); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(getErrorCode([&] { refresh_alter("MODIFY SETTING max_parts_in_total = 10"); }), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(getErrorCode([&] { refresh_alter("RESET SETTING max_parts_in_total"); }), ErrorCodes::BAD_ARGUMENTS);

    record.group_settings["g1"] = allowed.changes;
    EXPECT_FALSE(record.findProblem());
    EXPECT_FALSE(findRefreshReplicaGroupSettingsProblem(record.group_settings));

    CatalogRecord with_all_replicas = record;
    with_all_replicas.group_settings["g1"] = SettingsChanges{{"all_replicas", true}};
    EXPECT_TRUE(with_all_replicas.findProblem());
    EXPECT_TRUE(findRefreshReplicaGroupSettingsProblem(with_all_replicas.group_settings));
    EXPECT_TRUE(record.findProblem() == std::nullopt);

    CatalogRecord plain_mv = record;
    plain_mv.create_query = "ATTACH MATERIALIZED VIEW _ TO a.t2 (`x` UInt8) AS SELECT x FROM a.t";
    EXPECT_FALSE(isRefreshableMaterializedViewRecord(plain_mv));
    EXPECT_TRUE(plain_mv.findProblem());
}

/// What an ALTER of the view checks: by the settings of a refresh, not by the ones of a table.
TEST(SharedCatalogS8, RefreshSettingsWithTheDefinition)
{
    ReplicaGroupSettings groups;
    groups["g1"].emplace_back("allow_refresh", Field(false));
    SettingsChanges definition;
    definition.emplace_back("refresh_retries", Field(Int64(5)));
    EXPECT_NO_THROW(checkRefreshSettingsInReplicaGroups(definition, groups));
    groups["g2"].emplace_back("max_parts_in_total", Field(UInt64(5)));
    EXPECT_ANY_THROW(checkRefreshSettingsInReplicaGroups(definition, groups));
}

TEST(SharedCatalogS8, AlterThatChangesNothing)
{
    tryRegisterFunctions();
    const auto context = Context::createCopy(getContext().context);
    auto record = makeTable();
    auto alter_ast = [](const String & commands) { return parse("ALTER TABLE t " + commands + " ON LOCAL GROUP")->as<const ASTAlterQuery &>(); };
    EXPECT_FALSE(alterReplicaGroupSettings(record, "g1", alter_ast("RESET SETTING table_readonly"), context));
    record.group_settings["g1"] = makeSettings({"MODIFY SETTING table_readonly = 1"});
    EXPECT_FALSE(alterReplicaGroupSettings(record, "g1", alter_ast("MODIFY SETTING table_readonly = true"), context));
    EXPECT_FALSE(alterReplicaGroupSettings(record, "g1", alter_ast("RESET SETTING max_parts_in_total"), context));
    EXPECT_FALSE(alterReplicaGroupSettings(record, "g2", alter_ast("RESET SETTING table_readonly"), context));

    EXPECT_EQ(getErrorCode([&]
    {
        alterReplicaGroupSettings(makeTable("", "Memory"), "g1", alter_ast("RESET SETTING table_readonly"), context);
    }), ErrorCodes::NOT_IMPLEMENTED);
}

TEST(SharedCatalogS8, SettingsForTheReplayedTable)
{
    auto record = makeTable();
    record.group_settings["g1"] = makeSettings({"MODIFY SETTING table_readonly = 1"});
    auto connection = std::make_shared<SharedCatalogConnection>();
    connection->settings.replica_group = "g1";
    SharedCatalogDDL ddl;
    ddl.connection = connection;
    ddl.replayed = makeObject(record, 1);
    EXPECT_TRUE(ddl.getReplicaGroupSettings(table_uuid) == record.group_settings.at("g1"));
    connection->settings.replica_group = "g2";
    EXPECT_TRUE(ddl.getReplicaGroupSettings(table_uuid).empty());
    connection->settings.replica_group = "";
    EXPECT_TRUE(ddl.getReplicaGroupSettings(table_uuid).empty());
    ddl.is_initial = true;
    EXPECT_TRUE(ddl.getReplicaGroupSettings(table_uuid).empty());
}

TEST(SharedCatalogS8, SlotFollowsOnlyItsGroup)
{
    getContext();
    CatalogLocalSlots slots("g1");
    auto want = [&](const CatalogRecord & record, Int32 version)
    {
        EXPECT_FALSE(slots.want(table_uuid, makeObject(record, version), 0, [] { return std::make_shared<TemporaryLockForUUIDDirectory>(table_uuid); }));
    };
    auto record = makeTable();
    want(record, 1);
    slots.setBuilt(table_uuid, nullptr, nullptr);
    const auto & slot = *slots.tryGet(table_uuid);
    EXPECT_TRUE(slot.isAligned());

    record.group_settings["g2"] = makeSettings({"MODIFY SETTING table_readonly = 1"});
    want(record, 2);
    EXPECT_TRUE(slot.isAligned());

    record.group_settings["g1"] = makeSettings({"MODIFY SETTING max_parts_in_total = 7"});
    want(record, 3);
    EXPECT_FALSE(slot.isAligned());
    EXPECT_EQ(slot.state, CatalogLocalSlot::State::Ready);
    slots.setNotAligned(table_uuid, "error", 700);
    /// Another group: the same work is still to be done, at the same time.
    record.group_settings.erase("g2");
    want(record, 4);
    EXPECT_EQ(slot.alignment_error, "error");
    EXPECT_EQ(slots.getNextRetryTime(), 700u);

    /// Other settings are tried at once.
    record.group_settings["g1"] = makeSettings({"MODIFY SETTING max_parts_in_total = 8"});
    want(record, 5);
    EXPECT_TRUE(slot.alignment_error.empty());
    EXPECT_EQ(slot.align_at_ms, 0u);
    EXPECT_FALSE(slot.isAligned());
    slots.setAligned(table_uuid);
    EXPECT_TRUE(slot.isAligned());
    EXPECT_EQ(slot.group_settings, "max_parts_in_total = 8");

    record.group_settings.clear();
    want(record, 6);
    EXPECT_FALSE(slot.isAligned());
    slots.setNotAligned(table_uuid, "error", 900);
    /// Taken back.
    record.group_settings["g1"] = makeSettings({"MODIFY SETTING max_parts_in_total = 8"});
    want(record, 7);
    EXPECT_TRUE(slot.isAligned());
    EXPECT_TRUE(slot.alignment_error.empty());
}

TEST(SharedCatalogS8, SlotOfABrokenAndOfANewTable)
{
    getContext();
    auto record = makeTable();
    auto reserve = [] { return std::make_shared<TemporaryLockForUUIDDirectory>(table_uuid); };
    {
        CatalogLocalSlots slots("g1");
        slots.want(table_uuid, makeObject(record, 1), 0, reserve);
        slots.setFailed(table_uuid, "error", 0);
        const auto & slot = *slots.tryGet(table_uuid);
        record.group_settings["g2"] = makeSettings({"MODIFY SETTING table_readonly = 1"});
        slots.want(table_uuid, makeObject(record, 2), 0, reserve);
        EXPECT_EQ(slot.state, CatalogLocalSlot::State::Failed);
        record.group_settings["g1"] = makeSettings({"MODIFY SETTING table_readonly = 1"});
        slots.want(table_uuid, makeObject(record, 3), 0, reserve);
        EXPECT_EQ(slot.state, CatalogLocalSlot::State::Building);
        slots.setBuilt(table_uuid, nullptr, nullptr);
        EXPECT_TRUE(slot.isAligned());
    }
    /// The query has created the table without settings of groups, and meanwhile another server has set them.
    CatalogLocalSlots slots("g1");
    slots.adopt(table_uuid, makeObject(record, 3), reserve(), nullptr, record.create_query);
    EXPECT_FALSE(slots.tryGet(table_uuid)->isAligned());
    slots.setAligned(table_uuid);
    EXPECT_TRUE(slots.tryGet(table_uuid)->isAligned());
}

#endif
