#include <Interpreters/SharedCatalog/SharedCatalogReplicaGroupSettings.h>

#include <Backups/SnapshotCommon.h>
#include <Core/Defines.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MaterializedView/RefreshSettings.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>

#include <algorithm>
#include <array>
#include <functional>
#include <utility>

#include <fmt/ranges.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Only what changes how a server works, and nothing of the table itself: neither its structure, its parts, its disk and its nodes in Keeper,
/// nor what the replicas have to agree about. In particular never a setting that the metadata of the table is made with (the columns, the
/// statistics, the indices, the keys): the metadata is the same in all groups.
constexpr std::array<std::string_view, 8> ALLOWED_SETTINGS{
    "max_delay_to_insert",
    "max_merge_selecting_sleep_ms",
    "max_parts_in_total",
    "merge_selecting_sleep_ms",
    "old_parts_lifetime",
    "parts_to_delay_insert",
    "parts_to_throw_insert",
    "table_readonly"};

bool isAllowedSetting(std::string_view name)
{
    return std::ranges::find(ALLOWED_SETTINGS, name) != ALLOWED_SETTINGS.end();
}

/// As the name of a replica. Besides, it is a key in the record, before `=`.
bool isReplicaGroupNameValid(std::string_view name)
{
    return !name.empty() && name != "." && name != ".."
        && std::ranges::none_of(name, [](char c) { return isControlASCII(c) || c == '/' || c == ':' || c == '='; });
}

/// The name without aliases.
String resolveAllowedSetting(const String & name)
{
    String resolved(MergeTreeSettings::resolveName(name));
    if (!isAllowedSetting(resolved))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting {} cannot be overridden for a replica group. The settings that can: {}",
            backQuoteIfNeed(name), fmt::join(ALLOWED_SETTINGS, ", "));
    return resolved;
}

void checkIsNew(bool is_new, const String & name)
{
    if (!is_new)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting {} is given twice in one ALTER ... ON LOCAL GROUP", backQuoteIfNeed(name));
}

}

namespace
{

/// The raw shape that both kinds share: one MODIFY SETTING or RESET SETTING command, literal values only.
const ASTAlterCommand & getLocalGroupAlterCommand(const ASTAlterQuery & alter)
{
    const auto & commands = alter.command_list->children;
    const auto * command = commands.size() == 1 ? commands.front()->as<const ASTAlterCommand>() : nullptr;
    if (!command || (command->type != ASTAlterCommand::MODIFY_SETTING && command->type != ASTAlterCommand::RESET_SETTING))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "ALTER ... ON LOCAL GROUP must have exactly one command: MODIFY SETTING or RESET SETTING");
    if (command->type == ASTAlterCommand::MODIFY_SETTING)
    {
        const auto & query = command->settings_changes->as<const ASTSetQuery &>();
        if (query.changes.empty() || !query.default_settings.empty() || !query.query_parameters.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "MODIFY SETTING ... ON LOCAL GROUP takes only values of settings. Use RESET SETTING ... ON LOCAL GROUP to remove them");
    }
    return *command;
}

}

void checkReplicaGroupSettingsAlterSyntax(const ASTAlterQuery & alter)
{
    (void)getLocalGroupAlterCommand(alter);
}

void checkReplicaGroupName(const String & group)
{
    if (group.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "ON LOCAL GROUP needs a server that is in a replica group: set `replica_group` in `shared_database_catalog` in its configuration");
    if (!isReplicaGroupNameValid(group))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The replica group '{}' cannot have settings: its name must have neither control characters nor any of '/', ':', '='", group);
}

ReplicaGroupSettingsAlter parseReplicaGroupSettingsAlter(const ASTAlterQuery & alter, ReplicaGroupSettingsKind kind)
{
    const auto & command = getLocalGroupAlterCommand(alter);
    ReplicaGroupSettingsAlter result;
    if (command.type == ASTAlterCommand::RESET_SETTING)
    {
        for (const auto & setting : command.settings_resets->children)
        {
            const String & name = setting->as<const ASTIdentifier &>().name();
            if (kind == ReplicaGroupSettingsKind::Refresh)
            {
                const RefreshSettings refresh_settings;
                if (!refresh_settings.has(name))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot reset setting '{}' because it is not a refresh setting", name);
                if (name == "all_replicas")
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting '{}' cannot be changed `ON LOCAL GROUP`", name);
                checkIsNew(result.resets.insert(name).second, name);
            }
            else
                checkIsNew(result.resets.insert(resolveAllowedSetting(name)).second, name);
        }
        return result;
    }

    const auto & query = command.settings_changes->as<const ASTSetQuery &>();
    std::map<String, Field> values;
    for (const auto & change : query.changes)
    {
        if (kind == ReplicaGroupSettingsKind::Refresh)
        {
            if (change.name == "all_replicas")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting '{}' cannot be changed `ON LOCAL GROUP`", change.name);
            if (!RefreshSettings{}.has(change.name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot change setting '{}' ON LOCAL GROUP: it is not a refresh setting", change.name);
            RefreshSettings settings;
            settings.applyChanges(SettingsChanges{change});
            checkIsNew(values.emplace(change.name, settings.get(change.name)).second, change.name);
        }
        else
        {
            const String name = resolveAllowedSetting(change.name);
            /// Checks the value and gives it the type of the setting.
            MergeTreeSettings settings;
            settings.applyChangesLeavingDiskUnresolved(SettingsChanges{change});
            checkIsNew(values.emplace(name, settings.get(name)).second, change.name);
        }
    }
    for (const auto & [name, value] : values)
        result.changes.emplace_back(name, value);
    return result;
}

SettingsChanges applyReplicaGroupSettingsAlter(const SettingsChanges & group_settings, const ReplicaGroupSettingsAlter & alter)
{
    SettingsChanges result = group_settings;
    for (const auto & change : alter.changes)
        result.setSetting(change.name, change.value);
    for (const auto & name : alter.resets)
        result.removeSetting(name);
    std::ranges::sort(result, {}, &SettingChange::name);
    return result;
}

SettingsChanges getSettingsOfReplicaGroup(const ReplicaGroupSettings & groups, const String & group)
{
    const auto it = groups.find(group);
    return it == groups.end() ? SettingsChanges{} : it->second;
}

SettingsChanges overrideByReplicaGroupSettings(const SettingsChanges & definition_settings, const SettingsChanges & group_settings)
{
    SettingsChanges result;
    /// The definition may have an alias.
    for (const auto & change : definition_settings)
        if (!group_settings.tryGet(MergeTreeSettings::resolveName(change.name)))
            result.push_back(change);
    result.insert(result.end(), group_settings.begin(), group_settings.end());
    return result;
}

void checkSettingsInReplicaGroups(
    const MergeTreeSettings & table_settings, const ReplicaGroupSettings & groups, size_t background_pool_tasks, bool background_pool_auto_lowered)
{
    for (const auto & [group, group_settings] : groups)
    {
        MergeTreeSettings settings = table_settings;
        settings.applyChangesLeavingDiskUnresolved(group_settings);
        try
        {
            settings.sanityCheck(background_pool_tasks, background_pool_auto_lowered);
        }
        catch (Exception & e)
        {
            e.addMessage("With the settings that the replica group '{}' has for the table: {}", group, serializeSettingsOfReplicaGroup(group_settings));
            throw;
        }
    }
}

void checkRefreshSettingsInReplicaGroups(const SettingsChanges & definition_settings, const ReplicaGroupSettings & groups)
{
    for (const auto & [group, group_settings] : groups)
    {
        try
        {
            RefreshSettings settings;
            settings.applyChanges(definition_settings);
            settings.applyChanges(group_settings);
        }
        catch (Exception & e)
        {
            e.addMessage("With the settings that the replica group '{}' has for the view: {}", group, serializeSettingsOfReplicaGroup(group_settings));
            throw;
        }
    }
}

String serializeSettingsOfReplicaGroup(const SettingsChanges & group_settings)
{
    if (group_settings.empty())
        return {};
    const auto query = make_intrusive<ASTSetQuery>();
    query->is_standalone = false;
    query->changes = group_settings;
    return query->formatWithSecretsOneLine();
}

String serializeReplicaGroupSettings(const ReplicaGroupSettings & groups)
{
    String text;
    for (const auto & [group, group_settings] : groups)
    {
        if (!text.empty())
            text += '\n';
        appendEscapedRecordValue(text, group);
        text += '=';
        appendEscapedRecordValue(text, serializeSettingsOfReplicaGroup(group_settings));
    }
    return text;
}

std::optional<ReplicaGroupSettings> tryParseReplicaGroupSettings(std::string_view text)
{
    ReplicaGroupSettings groups;
    for (std::string_view rest = text; !rest.empty();)
    {
        const std::string_view line = rest.substr(0, rest.find('\n'));
        rest.remove_prefix(std::min(rest.size(), line.size() + 1));

        const size_t separator = line.find('=');
        if (separator == std::string_view::npos)
            return std::nullopt;
        const auto group = tryUnescapeRecordValue(line.substr(0, separator));
        const auto settings = tryUnescapeRecordValue(line.substr(separator + 1));
        if (!group || !settings)
            return std::nullopt;
        try
        {
            ParserSetQuery parser(/*parse_only_internals_=*/ true, /*shorthand_syntax_=*/ false);
            const auto query = parseQuery(
                parser, *settings, /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            groups[*group] = query->as<const ASTSetQuery &>().changes;
        }
        catch (...) // Ok: the message of a syntax error quotes the data.
        {
            return std::nullopt;
        }
    }
    /// Also if a group is repeated, or anything is out of order.
    if (serializeReplicaGroupSettings(groups) != text)
        return std::nullopt;
    return groups;
}

std::optional<String> findReplicaGroupSettingsProblem(const ReplicaGroupSettings & groups)
{
    for (const auto & [group, group_settings] : groups)
    {
        if (!isReplicaGroupNameValid(group))
            return "`group_settings` has a wrong name of a replica group";
        if (group_settings.empty())
            return "`group_settings` has a replica group without settings";
        if (std::ranges::adjacent_find(group_settings, std::ranges::greater_equal{}, &SettingChange::name) != group_settings.end())
            return "the settings of a replica group in `group_settings` are repeated or not sorted";
        for (const auto & change : group_settings)
        {
            if (change.shorthand || !isAllowedSetting(change.name))
                return "`group_settings` has a setting that a replica group cannot have";
            try
            {
                MergeTreeSettings::checkCanSet(change.name, change.value);
            }
            catch (...) // Ok: the message has the data.
            {
                return "`group_settings` has a wrong value of a setting";
            }
        }
    }
    return std::nullopt;
}

std::optional<String> findRefreshReplicaGroupSettingsProblem(const ReplicaGroupSettings & groups)
{
    for (const auto & [group, group_settings] : groups)
    {
        if (!isReplicaGroupNameValid(group))
            return "`group_settings` has a wrong name of a replica group";
        if (group_settings.empty())
            return "`group_settings` has a replica group without settings";
        if (std::ranges::adjacent_find(group_settings, std::ranges::greater_equal{}, &SettingChange::name) != group_settings.end())
            return "the settings of a replica group in `group_settings` are repeated or not sorted";
        for (const auto & change : group_settings)
        {
            if (change.shorthand || change.name == "all_replicas" || !RefreshSettings{}.has(change.name))
                return "`group_settings` has a setting that a replica group cannot have";
            try
            {
                RefreshSettings settings;
                settings.applyChanges(SettingsChanges{change});
            }
            catch (...) // Ok: the message has the data.
            {
                return "`group_settings` has a wrong value of a setting";
            }
        }
    }
    return std::nullopt;
}

}
