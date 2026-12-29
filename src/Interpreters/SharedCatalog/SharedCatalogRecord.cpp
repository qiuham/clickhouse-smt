#include <Interpreters/SharedCatalog/SharedCatalogRecord.h>

#include <Core/Defines.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/Exception.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/StringUtils.h>
#include <Common/re2.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <unordered_set>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT;
}

namespace
{

/// The names of the values in the records.
template <typename Enum, size_t size>
using ValueNames = std::array<std::pair<Enum, std::string_view>, size>;

constexpr ValueNames<CatalogObjectKind, 2> KINDS{{{CatalogObjectKind::Database, "database"}, {CatalogObjectKind::Table, "table"}}};

constexpr ValueNames<CatalogObjectStage, 5> STAGES{{
    {CatalogObjectStage::Intention, "INTENTION"},
    {CatalogObjectStage::Created, "CREATED"},
    {CatalogObjectStage::Detached, "DETACHED"},
    {CatalogObjectStage::DropScheduled, "DROP_SCHEDULED"},
    {CatalogObjectStage::DropInProgress, "DROP_IN_PROGRESS"}}};

constexpr ValueNames<CatalogInnerRole, 3> INNER_ROLES{{
    {CatalogInnerRole::None, ""}, {CatalogInnerRole::Target, "target"}, {CatalogInnerRole::RefreshTmp, "refresh_tmp"}}};

constexpr ValueNames<CatalogCleanup, 3> CLEANUPS{{
    {CatalogCleanup::None, "none"}, {CatalogCleanup::Fenced, "fenced"}, {CatalogCleanup::Done, "done"}}};

constexpr ValueNames<CatalogDropReason, 6> DROP_REASONS{{
    {CatalogDropReason::None, ""},
    {CatalogDropReason::Query, "query"},
    {CatalogDropReason::Refresh, "refresh"},
    {CatalogDropReason::DatabaseDropped, "database_dropped"},
    {CatalogDropReason::FailedCreate, "failed_create"},
    {CatalogDropReason::StuckIntention, "stuck_intention"}}};

constexpr std::string_view SHARED_MERGE_TREE_INSTANCE = "shared_merge_tree";
constexpr std::string_view REFRESH_COORDINATION_INSTANCE = "refresh_coordination";

template <typename Enum, size_t size>
std::string_view findText(const ValueNames<Enum, size> & names, Enum value)
{
    for (const auto & [candidate, text] : names)
        if (candidate == value)
            return text;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown value {} in a record of the Shared Catalog", static_cast<int>(value));
}

template <typename Enum, size_t size>
bool tryParseText(const ValueNames<Enum, size> & names, std::string_view text, Enum & value)
{
    for (const auto & [candidate, candidate_text] : names)
    {
        if (candidate_text == text)
        {
            value = candidate;
            return true;
        }
    }
    return false;
}

String uuidToText(const UUID & uuid)
{
    return uuid == UUIDHelpers::Nil ? String() : toString(uuid);
}

/// An empty text is Nil.
bool tryParseUUIDText(std::string_view text, UUID & uuid)
{
    uuid = UUIDHelpers::Nil;
    if (text.empty())
        return true;
    if (!isCanonicalUUIDString(text))
        return false;
    uuid = parseFromString<UUID>(text);
    return uuid != UUIDHelpers::Nil;
}

bool tryParseUUIDs(std::string_view text, std::vector<UUID> & uuids)
{
    while (!text.empty())
    {
        const size_t comma = text.find(',');
        UUID uuid;
        if (comma == 0 || !tryParseUUIDText(text.substr(0, comma), uuid))
            return false;
        uuids.push_back(uuid);
        if (comma == std::string_view::npos)
            return true;
        text.remove_prefix(comma + 1);
        if (text.empty())
            return false;
    }
    return true;
}

/// Only the form that std::to_string makes: a record that is parsed and serialized again must be the same.
bool tryParseNumber(std::string_view text, UInt64 & value)
{
    if (text.empty() || (text.size() > 1 && text.front() == '0'))
        return false;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size();
}

String serializeRefreshCoordinationInstance(const RefreshCoordinationInstance & instance)
{
    const String root_czxid = serializeInstanceCzxid(instance.root_czxid);
    return serializeSnapshotMountRecord({{"zookeeper_path", instance.zookeeper_path}, {"root_czxid", root_czxid}});
}

std::optional<RefreshCoordinationInstance> tryParseRefreshCoordinationInstance(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {"zookeeper_path", "root_czxid"});
    RefreshCoordinationInstance instance;
    if (!values || !isSafeSnapshotMountKeeperPath((*values)[0]) || !tryParseInstanceCzxid((*values)[1], instance.root_czxid))
        return std::nullopt;
    instance.zookeeper_path = std::move((*values)[0]);
    return instance;
}

bool tryParseInstance(std::string_view type, std::string_view data, std::optional<CatalogInstance> & instance)
{
    if (type.empty())
        return data.empty();
    if (type == SHARED_MERGE_TREE_INSTANCE)
    {
        if (auto parsed = tryParseSharedMergeTreeInstance(data))
            instance = std::move(*parsed);
    }
    else if (type == REFRESH_COORDINATION_INSTANCE)
    {
        if (auto parsed = tryParseRefreshCoordinationInstance(data))
            instance = std::move(*parsed);
    }
    return instance.has_value();
}

ASTPtr parseWithoutLimits(IParser & parser, const String & query)
{
    return parseQuery(parser, query, /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
}

/// Longer queries are cut: the history is limited by its size in bytes.
constexpr size_t MAX_SANITIZED_QUERY_LENGTH = 10'000;

}

std::string_view toText(CatalogObjectKind kind) { return findText(KINDS, kind); }
std::string_view toText(CatalogObjectStage stage) { return findText(STAGES, stage); }
std::string_view toText(CatalogInnerRole role) { return findText(INNER_ROLES, role); }
std::string_view toText(CatalogCleanup cleanup) { return findText(CLEANUPS, cleanup); }
std::string_view toText(CatalogDropReason reason) { return findText(DROP_REASONS, reason); }

String CatalogRecord::serialize() const
{
    String inner;
    for (const auto & uuid : inner_uuids)
    {
        if (!inner.empty())
            inner += ',';
        inner += toString(uuid);
    }

    std::string_view instance_type;
    String instance_text;
    if (instance)
    {
        if (const auto * table = std::get_if<SharedMergeTreeInstance>(&*instance))
        {
            instance_type = SHARED_MERGE_TREE_INSTANCE;
            instance_text = serializeSharedMergeTreeInstance(*table);
        }
        else
        {
            instance_type = REFRESH_COORDINATION_INSTANCE;
            instance_text = serializeRefreshCoordinationInstance(std::get<RefreshCoordinationInstance>(*instance));
        }
    }

    const String parent_text = uuidToText(parent_uuid);
    const String main_text = uuidToText(main_uuid);
    const String operation_text = uuidToText(operation_id);
    const String create_time_text = std::to_string(create_time);
    const String drop_time_text = std::to_string(drop_time);
    const String drop_delay_text = std::to_string(drop_delay_seconds);
    const String group_settings_text = serializeReplicaGroupSettings(group_settings);
    return serializeSnapshotMountRecord({
        {"kind", toText(kind)},
        {"stage", toText(stage)},
        {"name", name},
        {"parent_uuid", parent_text},
        {"engine", engine},
        {"create_query", create_query},
        {"main_uuid", main_text},
        {"inner_role", toText(inner_role)},
        {"inner_uuids", inner},
        {"instance_type", instance_type},
        {"instance", instance_text},
        {"cleanup", toText(cleanup)},
        {"operation_id", operation_text},
        {"create_time", create_time_text},
        {"drop_time", drop_time_text},
        {"drop_delay_seconds", drop_delay_text},
        {"drop_reason", toText(drop_reason)},
        {"group_settings", group_settings_text}});
}

CatalogRecord CatalogRecord::parse(const String & what, std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {
        "kind", "stage", "name", "parent_uuid", "engine", "create_query", "main_uuid", "inner_role", "inner_uuids", "instance_type",
        "instance", "cleanup", "operation_id", "create_time", "drop_time", "drop_delay_seconds", "drop_reason",
        "group_settings"});
    if (!values)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "The record of {} in the Shared Catalog is malformed: "
            "a field is missing, unknown, repeated or out of order", what);

    auto & fields = *values;
    CatalogRecord record;
    std::string_view bad_field;
    auto require = [&](bool is_valid, std::string_view field)
    {
        if (!is_valid && bad_field.empty())
            bad_field = field;
    };
    require(tryParseText(KINDS, fields[0], record.kind), "kind");
    require(tryParseText(STAGES, fields[1], record.stage), "stage");
    record.name = std::move(fields[2]);
    require(tryParseUUIDText(fields[3], record.parent_uuid), "parent_uuid");
    record.engine = std::move(fields[4]);
    record.create_query = std::move(fields[5]);
    require(tryParseUUIDText(fields[6], record.main_uuid), "main_uuid");
    require(tryParseText(INNER_ROLES, fields[7], record.inner_role), "inner_role");
    require(tryParseUUIDs(fields[8], record.inner_uuids), "inner_uuids");
    require(tryParseInstance(fields[9], fields[10], record.instance), "instance");
    require(tryParseText(CLEANUPS, fields[11], record.cleanup), "cleanup");
    require(tryParseUUIDText(fields[12], record.operation_id), "operation_id");
    require(tryParseNumber(fields[13], record.create_time), "create_time");
    require(tryParseNumber(fields[14], record.drop_time), "drop_time");
    require(tryParseNumber(fields[15], record.drop_delay_seconds), "drop_delay_seconds");
    require(tryParseText(DROP_REASONS, fields[16], record.drop_reason), "drop_reason");
    auto group_settings = tryParseReplicaGroupSettings(fields[17]);
    require(group_settings.has_value(), "group_settings");
    if (!bad_field.empty())
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "The record of {} in the Shared Catalog is malformed: `{}` has a bad value", what, bad_field);
    record.group_settings = std::move(*group_settings);

    if (const auto problem = record.findProblem())
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "The record of {} in the Shared Catalog is malformed: {}", what, *problem);
    return record;
}

std::optional<String> CatalogRecord::findProblem() const
{
    if (name.empty() || engine.empty() || create_query.empty())
        return "it has no name, no engine or no definition";
    if (operation_id == UUIDHelpers::Nil)
        return "it has no `operation_id`";

    if (isDatabase())
    {
        if (parent_uuid != UUIDHelpers::Nil || main_uuid != UUIDHelpers::Nil || inner_role != CatalogInnerRole::None
            || !inner_uuids.empty() || instance || cleanup != CatalogCleanup::None)
            return "a database has a field of a table";
        if (stage == CatalogObjectStage::Intention || stage == CatalogObjectStage::Detached)
            return "a database cannot be in this stage";
    }
    else if (parent_uuid == UUIDHelpers::Nil)
        return "the table has no database";

    if ((main_uuid == UUIDHelpers::Nil) != (inner_role == CatalogInnerRole::None))
        return "`main_uuid` and `inner_role` contradict each other";
    if (main_uuid != UUIDHelpers::Nil && !inner_uuids.empty())
        return "an inner table has inner tables";
    if (std::unordered_set<UUID>(inner_uuids.begin(), inner_uuids.end()).size() != inner_uuids.size()
        || std::ranges::find(inner_uuids, UUIDHelpers::Nil) != inner_uuids.end())
        return "`inner_uuids` has a repeated or an empty value";

    if (hasUnresolvedInstance() && stage != CatalogObjectStage::Intention)
        return "the czxid of the instance is `self` outside of INTENTION";
    if (cleanup != CatalogCleanup::None && stage != CatalogObjectStage::DropInProgress)
        return "`cleanup` has begun, but the object is not being removed";
    if (isDropped() != (drop_reason != CatalogDropReason::None) || isDropped() != (drop_time != 0))
        return "`drop_reason`, `drop_time` and `stage` contradict each other";
    if (!group_settings.empty())
    {
        if (isDatabase())
            return "a database has `group_settings`";
        if (isSharedMergeTreeEngine(engine))
            return findReplicaGroupSettingsProblem(group_settings);
        if (isRefreshableMaterializedViewRecord(*this))
            return findRefreshReplicaGroupSettingsProblem(group_settings);
        return "something else than a SharedMergeTree table or a refreshable materialized view has `group_settings`";
    }
    return std::nullopt;
}

bool isRefreshableMaterializedViewRecord(const CatalogRecord & record)
{
    if (record.engine != "MaterializedView")
        return false;
    try
    {
        ParserCreateQuery parser;
        auto ast = parseQuery(parser, record.create_query, /*max_query_size=*/ 0,
            DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        return ast->as<const ASTCreateQuery &>().refresh_strategy != nullptr;
    }
    catch (...)
    {
        return false;
    }
}

bool CatalogRecord::hasNameNode() const
{
    switch (stage)
    {
        case CatalogObjectStage::Intention:
        case CatalogObjectStage::DropScheduled:
            return false;
        case CatalogObjectStage::Created:
        case CatalogObjectStage::Detached:
            return true;
        case CatalogObjectStage::DropInProgress:
            return drop_reason == CatalogDropReason::DatabaseDropped;
    }
}

bool CatalogRecord::hasUnresolvedInstance() const
{
    return instance && !getInstanceCzxid();
}

void CatalogRecord::resolveInstance(int64_t root_czxid)
{
    if (!hasUnresolvedInstance())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} has no instance with an unknown czxid", name);
    std::visit([&](auto & value) { value.root_czxid = root_czxid; }, *instance);
}

const String * CatalogRecord::getInstancePath() const
{
    if (!instance)
        return nullptr;
    return std::visit([](const auto & value) { return &value.zookeeper_path; }, *instance);
}

std::optional<int64_t> CatalogRecord::getInstanceCzxid() const
{
    if (!instance)
        return std::nullopt;
    return std::visit([](const auto & value) { return value.root_czxid; }, *instance);
}

CatalogObject parseCatalogObject(const UUID & uuid, std::string_view data, const Coordination::Stat & stat)
{
    if (stat.czxid <= 0 || stat.mzxid < stat.czxid || stat.version < 0)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT,
            "Keeper has returned a wrong Stat of object {} of the Shared Catalog: czxid {}, mzxid {}, version {}",
            uuid, stat.czxid, stat.mzxid, stat.version);
    CatalogObject object{
        .identity = {.uuid = uuid, .czxid = stat.czxid, .version = stat.version}, .record = CatalogRecord::parse(toString(uuid), data)};
    auto & record = object.record;
    if (record.stage == CatalogObjectStage::Intention)
    {
        /// Only the multi that creates the root changes the record of an INTENTION, and only once (design 2.2). So the root was created by
        /// the last change of the record.
        if (stat.version != (record.instance ? 1 : 0) || record.hasUnresolvedInstance() != record.instance.has_value())
            throw Exception(ErrorCodes::UNKNOWN_FORMAT,
                "The record of {} in the Shared Catalog is malformed: it is an INTENTION with version {}, and its instance does not match it",
                uuid, stat.version);
        if (record.instance)
            record.resolveInstance(stat.mzxid);
    }
    return object;
}

bool isCatalogObjectVisible(const CatalogRecord & record, const CatalogRecord * database)
{
    if (record.stage != CatalogObjectStage::Created)
        return false;
    return record.isDatabase() || (database && database->isDatabase() && database->stage == CatalogObjectStage::Created);
}

SharedMergeTreeCatalogOwner makeCatalogOwner(const UUID & catalog_uuid, const UUID & table_uuid, const SharedMergeTreeInstance & instance)
{
    return {
        .catalog_uuid = toString(catalog_uuid),
        .table_uuid = toString(table_uuid),
        .path_on_disk = instance.path_on_disk,
        .disk = instance.disk};
}

String sanitizeQueryForHistory(const ASTPtr & query)
{
    /// The first one knows the arguments of the engines and the functions and applies the masking rules of the server.
    return hideSecretsInText(query->formatForLogging(MAX_SANITIZED_QUERY_LENGTH));
}

String hideSecretsInText(const String & text)
{
    /// name = 'value', also with a quoted name and with a value that was cut.
    static const re2::RE2 pattern(
        R"re((?is)(\w*(?:password|passwd|secret|token|credential|access_key|authorization)\w*['"`]?\s*[=:]\s*)'(?:[^'\\]|\\.|'')*(?:'|$))re");
    String result = text;
    re2::RE2::GlobalReplace(&result, pattern, R"(\1'[HIDDEN]')");
    return wipeSensitiveDataAndCutToLength(std::move(result), /*max_length=*/ 0, /*wipe_sensitive=*/ true);
}

String hideSecretsInHistoryQuery(const String & query)
{
    if (query.empty())
        return query;
    if (query.starts_with(CATALOG_TOOL_QUERY_PREFIX)
        && std::ranges::all_of(query, [](char c) { return isAlphaNumericASCII(c) || c == '-' || c == ' '; }))
        return query;
    try
    {
        ParserQuery parser(query.data() + query.size());
        return sanitizeQueryForHistory(parseWithoutLimits(parser, query));
    }
    catch (...) // Ok: as in hideSecretsInDefinition.
    {
        return "[a query that cannot be parsed is not shown]";
    }
}

String hideSecretsInDefinition(const String & create_query)
{
    try
    {
        ParserCreateQuery parser;
        return sanitizeQueryForHistory(parseWithoutLimits(parser, create_query));
    }
    catch (...) // Ok: the message of a syntax error quotes the query, so it is not shown or logged either.
    {
        return "[a definition that cannot be parsed is not shown]";
    }
}

}
