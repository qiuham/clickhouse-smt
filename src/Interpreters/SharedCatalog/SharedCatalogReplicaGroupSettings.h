#pragma once

#include <Common/SettingsChanges.h>
#include <base/types.h>

#include <map>
#include <optional>
#include <set>
#include <string_view>


namespace DB
{

class ASTAlterQuery;
struct MergeTreeSettings;

/** ALTER TABLE ... MODIFY / RESET SETTING ... ON LOCAL GROUP (G23 S8 design): the settings that the replicas of one group use for a
  * SharedMergeTree table instead of the ones in its definition. They are in the record of the table next to the definition, never in it.
  *
  * The settings of a group are canonical: the names are resolved and sorted, the values have the types of the settings. So the same settings
  * always have the same text, and the text says whether anything is changed.
  */
using ReplicaGroupSettings = std::map<String, SettingsChanges>;

/// Throws BAD_ARGUMENTS if a table cannot have settings for the group: also if the server is in no group.
void checkReplicaGroupName(const String & group);

/// What one query changes. Only one of the two is not empty.
struct ReplicaGroupSettingsAlter
{
    /// Canonical.
    SettingsChanges changes;
    std::set<String> resets;
};

enum class ReplicaGroupSettingsKind : UInt8
{
    MergeTree,   /// SharedMergeTree tables: MergeTreeSettings
    Refresh,     /// Refreshable materialized views: RefreshSettings
};

/// Checks only the syntax and shape of ALTER ... ON LOCAL GROUP, before the object (and its kind) is known.
/// Throws BAD_ARGUMENTS if it is not exactly one MODIFY SETTING or one RESET SETTING.
void checkReplicaGroupSettingsAlterSyntax(const ASTAlterQuery & alter);

/// Throws BAD_ARGUMENTS if the query is not one MODIFY SETTING or one RESET SETTING of the settings that a group of this kind can have.
ReplicaGroupSettingsAlter parseReplicaGroupSettingsAlter(
    const ASTAlterQuery & alter, ReplicaGroupSettingsKind kind = ReplicaGroupSettingsKind::MergeTree);
SettingsChanges applyReplicaGroupSettingsAlter(const SettingsChanges & group_settings, const ReplicaGroupSettingsAlter & alter);

/// Empty if the group has none.
SettingsChanges getSettingsOfReplicaGroup(const ReplicaGroupSettings & groups, const String & group);

/// The settings that a table works with: the ones of the group instead of the same ones in the definition.
SettingsChanges overrideByReplicaGroupSettings(const SettingsChanges & definition_settings, const SettingsChanges & group_settings);

/// Throws if the table would have settings that contradict each other in one of the groups. `table_settings` are complete, by the definition.
void checkSettingsInReplicaGroups(
    const MergeTreeSettings & table_settings, const ReplicaGroupSettings & groups, size_t background_pool_tasks, bool background_pool_auto_lowered);

/// The same for a refreshable materialized view. `definition_settings` are the ones of its REFRESH.
void checkRefreshSettingsInReplicaGroups(const SettingsChanges & definition_settings, const ReplicaGroupSettings & groups);

/// The text of the settings of one group; empty if there are none.
String serializeSettingsOfReplicaGroup(const SettingsChanges & group_settings);
/// The value in the record: a line `group=settings` for every group.
String serializeReplicaGroupSettings(const ReplicaGroupSettings & groups);
/// nullopt if it is not exactly what serializeReplicaGroupSettings makes.
std::optional<ReplicaGroupSettings> tryParseReplicaGroupSettings(std::string_view text);
/// Why a record cannot have these settings; nothing if it can. Does not show the data.
std::optional<String> findReplicaGroupSettingsProblem(const ReplicaGroupSettings & groups);
std::optional<String> findRefreshReplicaGroupSettingsProblem(const ReplicaGroupSettings & groups);

}
