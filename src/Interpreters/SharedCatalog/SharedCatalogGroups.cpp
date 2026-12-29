#include <Interpreters/SharedCatalog/SharedCatalogGroups.h>

#include <IO/WriteHelpers.h>
#include <Interpreters/SharedCatalog/SharedCatalogEngines.h>
#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/TimeSeries/createTimeSeriesInnerTable.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <base/sort.h>

#include <algorithm>
#include <iterator>
#include <set>
#include <string_view>
#include <tuple>
#include <utility>

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_TABLE;
}

namespace
{

CatalogPlan::Target makeTarget(const CatalogObject & object, CatalogObjectStage stage)
{
    CatalogPlan::Target target;
    target.uuid = object.identity.uuid;
    target.before = object;
    target.after = object.record;
    target.after->stage = stage;
    return target;
}

CatalogPlan::Target makeDropTarget(const CatalogObject & object, CatalogDropReason reason, UInt64 delay_seconds, UInt64 now)
{
    auto target = makeTarget(object, CatalogObjectStage::DropScheduled);
    target.after->drop_reason = reason;
    target.after->drop_time = now;
    target.after->drop_delay_seconds = delay_seconds;
    return target;
}

/// Without this mark it would be brought back, or removed, together with a main object that it does not belong to any more.
CatalogPlan::Target makeRefreshTableDropTarget(const CatalogObject & object, UInt64 delay_seconds, UInt64 now)
{
    auto target = makeDropTarget(object, CatalogDropReason::Refresh, delay_seconds, now);
    target.after->main_uuid = UUIDHelpers::Nil;
    target.after->inner_role = CatalogInnerRole::None;
    return target;
}

CatalogObjectPtr getObject(const CatalogTargetState & state, const UUID & uuid)
{
    auto object = state.tryGet(uuid);
    if (!object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no object {} in the Shared Catalog, or its record is malformed", uuid);
    return object;
}

void checkIsNotInnerTable(const CatalogTargetState & state, const CatalogObject & object, std::string_view what)
{
    checkIsNotCatalogInnerTable(object, state.tryGet(object.record.main_uuid), what);
}

CatalogObjectPtr getRefreshTable(const CatalogTargetState & state, const UUID & view_uuid, const UUID & refresh_uuid)
{
    auto table = state.tryGet(refresh_uuid);
    if (!table || table->record.stage != CatalogObjectStage::Created || table->record.main_uuid != view_uuid
        || table->record.inner_role != CatalogInnerRole::RefreshTmp)
        throw Exception(ErrorCodes::ABORTED, "Table {} is not the temporary table of a refresh of view {} any more", refresh_uuid, view_uuid);
    return table;
}

/// The names that the inner tables of the object can have, empty if its definition needs none.
std::set<String> getInnerTableNames(const CatalogObject & object)
{
    /// The names depend only on the UUID.
    const StorageID table_id{"_", object.record.name, object.identity.uuid};
    const auto ast = parseCatalogDefinition(object.record, table_id.database_name);
    const auto & create = ast->as<const ASTCreateQuery &>();
    if (create.is_materialized_view)
        return create.is_materialized_view_with_inner_table()
            ? std::set<String>{StorageMaterializedView::generateInnerTableName(table_id)} : std::set<String>{};

    std::set<String> names;
    if (object.record.engine == "TimeSeries")
        for (const auto kind : {ViewTarget::Samples, ViewTarget::Tags, ViewTarget::Metrics, ViewTarget::RecentSamples})
        {
            /// Only if the definition has it.
            if (kind == ViewTarget::RecentSamples && (!create.targets || !create.targets->tryGetTarget(kind)))
                continue;
            if (!create.getTargetTableID(kind))
                names.insert(getTimeSeriesInnerTableName(kind, table_id));
        }
    return names;
}

/// ATTACH and UNDROP: the whole group becomes Created. A view without its inner table would be worse than no view.
std::vector<CatalogPlan::Target> makeRestoreTargets(const CatalogTargetState & state, const CatalogObject & object)
{
    const auto & record = object.record;
    auto throw_broken = [&](const String & reason)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Table `{}` ({}) cannot be brought back: {}. Run `clickhouse shared-catalog-util check`", record.name, object.identity.uuid, reason);
    };

    std::vector<CatalogPlan::Target> targets;
    auto add = [&](const CatalogObject & restored)
    {
        auto target = makeTarget(restored, CatalogObjectStage::Created);
        target.after->drop_reason = CatalogDropReason::None;
        target.after->drop_time = 0;
        target.after->drop_delay_seconds = 0;
        targets.push_back(std::move(target));
    };
    add(object);

    auto expected_names = getInnerTableNames(object);
    if (!expected_names.empty() && record.inner_uuids.empty())
        throw_broken("its inner tables are not known");
    for (const auto & inner_uuid : record.inner_uuids)
    {
        const auto inner = state.tryGet(inner_uuid);
        if (!inner)
            throw_broken(fmt::format("its inner table {} does not exist", toString(inner_uuid)));
        const auto & inner_record = inner->record;
        if (inner_record.stage != record.stage)
            throw_broken(fmt::format("its inner table {} is {}", toString(inner_uuid), toText(inner_record.stage)));
        if (inner_record.main_uuid != object.identity.uuid || inner_record.inner_role != CatalogInnerRole::Target
            || inner_record.parent_uuid != record.parent_uuid)
            throw_broken(fmt::format("table {} is not its inner table", toString(inner_uuid)));
        /// Every name belongs to one inner table.
        if (!expected_names.erase(inner_record.name))
            throw_broken(fmt::format("its inner table {} has the wrong name `{}`", toString(inner_uuid), inner_record.name));
        add(*inner);
    }
    if (!expected_names.empty())
        throw_broken(fmt::format("its inner table `{}` does not exist", *expected_names.begin()));
    return targets;
}

}

void checkIsNotCatalogInnerTable(const CatalogObject & object, const CatalogObjectPtr & main_object, std::string_view what)
{
    if (object.record.main_uuid != UUIDHelpers::Nil && main_object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table {} (`{}`) is an inner table of `{}` ({}), {} that one",
            object.identity.uuid, object.record.name, main_object->record.name, main_object->identity.uuid, what);
}

std::vector<CatalogPlan::Target> makeCatalogDropTargets(
    const CatalogTargetState & state, const UUID & uuid, UInt64 drop_delay_seconds, UInt64 now)
{
    const auto object = getObject(state, uuid);
    const auto & record = object->record;
    if (record.isDropped())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Object {} (`{}`) is dropped already, it is {}", uuid, record.name, toText(record.stage));
    checkIsNotInnerTable(state, *object, "drop");

    std::vector<CatalogPlan::Target> targets;
    targets.push_back(makeDropTarget(*object, CatalogDropReason::Query, drop_delay_seconds, now));
    if (record.isDatabase())
    {
        /// The tables follow it later, but nobody would remove what the refreshes of its views have in other databases.
        for (const auto & [_, inner] : state.objects)
        {
            const auto view = inner->record.inner_role == CatalogInnerRole::RefreshTmp ? state.tryGet(inner->record.main_uuid) : nullptr;
            if (view && view->record.parent_uuid == uuid && inner->record.parent_uuid != uuid && !inner->record.isDropped())
                targets.push_back(makeRefreshTableDropTarget(*inner, /*delay_seconds=*/ 0, now));
        }
        return targets;
    }
    for (const auto & [_, inner] : state.objects)
    {
        if (inner->record.main_uuid != uuid || inner->record.isDropped())
            continue;
        if (inner->record.inner_role == CatalogInnerRole::Target)
            targets.push_back(makeDropTarget(*inner, CatalogDropReason::Query, drop_delay_seconds, now));
        else
            targets.push_back(makeRefreshTableDropTarget(*inner, /*delay_seconds=*/ 0, now));
    }
    return targets;
}

std::vector<CatalogPlan::Target> makeCatalogDetachTargets(const CatalogTargetState & state, const UUID & uuid, UInt64 now)
{
    const auto object = getObject(state, uuid);
    const auto & record = object->record;
    if (record.isDatabase() || record.stage != CatalogObjectStage::Created)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Object {} (`{}`) cannot be detached, it is {}", uuid, record.name, toText(record.stage));
    checkIsNotInnerTable(state, *object, "detach");

    std::vector<CatalogPlan::Target> targets;
    targets.push_back(makeTarget(*object, CatalogObjectStage::Detached));
    for (const auto & [_, inner] : state.objects)
    {
        if (inner->record.main_uuid != uuid || inner->record.stage != CatalogObjectStage::Created)
            continue;
        if (inner->record.inner_role == CatalogInnerRole::Target)
            targets.push_back(makeTarget(*inner, CatalogObjectStage::Detached));
        else
            targets.push_back(makeRefreshTableDropTarget(*inner, /*delay_seconds=*/ 0, now));
    }
    return targets;
}

CatalogObjectPtr findDetachedCatalogTable(const CatalogTargetState & state, const UUID & database_uuid, const String & table_name)
{
    for (const auto & [_, object] : state.objects)
        if (const auto & record = object->record;
            record.stage == CatalogObjectStage::Detached && record.parent_uuid == database_uuid && record.name == table_name)
            return object;
    return nullptr;
}

std::vector<CatalogPlan::Target> makeCatalogAttachTargets(const CatalogTargetState & state, const UUID & uuid)
{
    const auto object = getObject(state, uuid);
    if (object->record.stage != CatalogObjectStage::Detached)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Object {} (`{}`) cannot be attached, it is {}", uuid, object->record.name, toText(object->record.stage));
    checkIsNotInnerTable(state, *object, "attach");
    return makeRestoreTargets(state, *object);
}

std::vector<CatalogObjectPtr> findCatalogUndropCandidates(
    const CatalogTargetState & state, const UUID & database_uuid, const String & table_name)
{
    std::vector<CatalogObjectPtr> candidates;
    for (const auto & [_, object] : state.objects)
        if (const auto & record = object->record;
            record.stage == CatalogObjectStage::DropScheduled && record.drop_reason == CatalogDropReason::Query
            && record.main_uuid == UUIDHelpers::Nil && record.parent_uuid == database_uuid && record.name == table_name)
            candidates.push_back(object);
    return candidates;
}

std::optional<UUID> chooseCatalogUndropCandidate(
    const std::vector<CatalogObjectPtr> & candidates, const std::vector<std::optional<Coordination::Stat>> & stats)
{
    std::optional<UUID> last;
    int64_t last_mzxid = 0;
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        const auto & identity = candidates[i]->identity;
        const auto & stat = stats.at(i);
        if (!stat || stat->czxid != identity.czxid || stat->version != identity.version || (last && stat->mzxid <= last_mzxid))
            continue;
        last = identity.uuid;
        last_mzxid = stat->mzxid;
    }
    return last;
}

std::vector<CatalogPlan::Target> makeCatalogUndropTargets(
    const CatalogTargetState & state, const UUID & database_uuid, const String & table_name, const UUID & uuid)
{
    const auto object = state.tryGet(uuid);
    if (!object || object->record.stage != CatalogObjectStage::DropScheduled || object->record.parent_uuid != database_uuid
        || object->record.name != table_name || object->record.drop_reason == CatalogDropReason::Refresh)
        throw Exception(ErrorCodes::UNKNOWN_TABLE,
            "Table {} ({}) is being dropped, has been dropped, or the database engine does not support UNDROP", backQuote(table_name), uuid);
    checkIsNotInnerTable(state, *object, "undrop");
    return makeRestoreTargets(state, *object);
}

std::vector<CatalogPlan::Target> makeCatalogRenameTargets(
    const CatalogTargetState & state, const UUID & uuid, const UUID & new_database_uuid, const String & new_name)
{
    const auto object = getObject(state, uuid);
    const auto & record = object->record;
    if (record.isDatabase() || record.stage != CatalogObjectStage::Created)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Object {} (`{}`) cannot be renamed, it is {}", uuid, record.name, toText(record.stage));
    checkIsNotInnerTable(state, *object, "rename");

    std::vector<CatalogPlan::Target> targets;
    targets.push_back(makeTarget(*object, CatalogObjectStage::Created));
    targets.back().after->name = new_name;
    targets.back().after->parent_uuid = new_database_uuid;
    if (record.parent_uuid == new_database_uuid)
        return targets;

    /// The temporary table of a refresh goes with the inner table that it is going to replace. The one of a view with TO stays with the target.
    for (const auto & [_, inner] : state.objects)
    {
        if (inner->record.main_uuid != uuid || inner->record.stage != CatalogObjectStage::Created || record.inner_uuids.empty())
            continue;
        targets.push_back(makeTarget(*inner, CatalogObjectStage::Created));
        targets.back().after->parent_uuid = new_database_uuid;
    }
    return targets;
}

std::vector<CatalogPlan::Target> makeCatalogExchangeTargets(const CatalogTargetState & state, const UUID & first, const UUID & second)
{
    const auto first_object = getObject(state, first);
    const auto second_object = getObject(state, second);
    auto targets = makeCatalogRenameTargets(state, first, second_object->record.parent_uuid, second_object->record.name);
    auto others = makeCatalogRenameTargets(state, second, first_object->record.parent_uuid, first_object->record.name);
    std::ranges::move(others, std::back_inserter(targets));
    return targets;
}

std::vector<CatalogPlan::Target> makeCatalogRefreshExchangeTargets(
    const CatalogTargetState & state, const UUID & view_uuid, const UUID & refresh_uuid, const String & new_name)
{
    const auto table = getRefreshTable(state, view_uuid, refresh_uuid);
    const auto view = state.tryGet(view_uuid);
    if (!view || view->record.stage != CatalogObjectStage::Created)
        throw Exception(ErrorCodes::ABORTED, "View {} was dropped or detached during its refresh", view_uuid);
    const bool is_inner = view->record.parent_uuid == table->record.parent_uuid && getInnerTableNames(*view).contains(new_name);

    CatalogObjectPtr replaced;
    for (const auto & [_, object] : state.objects)
        if (const auto & record = object->record;
            record.stage == CatalogObjectStage::Created && record.parent_uuid == table->record.parent_uuid && record.name == new_name)
            replaced = object;
    if (replaced)
    {
        const auto & record = replaced->record;
        const bool is_expected = is_inner ? record.main_uuid == view_uuid && record.inner_role == CatalogInnerRole::Target
                                          : record.main_uuid == UUIDHelpers::Nil;
        if (!is_expected)
            throw Exception(ErrorCodes::ABORTED, "Table `{}` ({}) is not the target of view `{}` ({})",
                new_name, replaced->identity.uuid, view->record.name, view_uuid);
        if (!record.inner_uuids.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table `{}` has inner tables, so it cannot be the target of a refreshable materialized view without APPEND", new_name);
    }

    std::vector<CatalogPlan::Target> targets;
    targets.push_back(makeTarget(*table, CatalogObjectStage::Created));
    {
        auto & after = *targets.back().after;
        after.name = new_name;
        after.main_uuid = is_inner ? view_uuid : UUIDHelpers::Nil;
        after.inner_role = is_inner ? CatalogInnerRole::Target : CatalogInnerRole::None;
        /// As they are now, not as they were when the refresh began: the commit fails if the replaced table is changed before it.
        if (replaced && isSharedMergeTreeEngine(after.engine) && isSharedMergeTreeEngine(replaced->record.engine))
            after.group_settings = replaced->record.group_settings;
    }
    if (replaced)
    {
        targets.push_back(makeTarget(*replaced, CatalogObjectStage::Created));
        auto & after = *targets.back().after;
        after.name = table->record.name;
        after.main_uuid = view_uuid;
        after.inner_role = CatalogInnerRole::RefreshTmp;
    }
    if (is_inner)
    {
        targets.push_back(makeTarget(*view, CatalogObjectStage::Created));
        /// A refreshable view has one inner table.
        targets.back().after->inner_uuids = {refresh_uuid};
    }
    return targets;
}

CatalogPlan::Target makeCatalogRefreshDropTarget(
    const CatalogTargetState & state, const UUID & view_uuid, const UUID & refresh_uuid, UInt64 drop_delay_seconds, UInt64 now)
{
    return makeRefreshTableDropTarget(*getRefreshTable(state, view_uuid, refresh_uuid), drop_delay_seconds, now);
}

std::vector<UUID> findCatalogRefreshTables(const CatalogTargetState & state, const UUID & view_uuid)
{
    std::vector<UUID> uuids;
    for (const auto & [uuid, object] : state.objects)
        if (const auto & record = object->record; record.stage == CatalogObjectStage::Created && record.main_uuid == view_uuid
            && record.inner_role == CatalogInnerRole::RefreshTmp)
            uuids.push_back(uuid);
    return uuids;
}

CatalogObjectPtr findCatalogTemporaryTable(const CatalogTargetState & state, const UUID & uuid, const String & temporary_name)
{
    auto table = state.tryGet(uuid);
    return table && !table->record.isDropped() && table->record.name == temporary_name ? table : nullptr;
}

CatalogPlan::Target makeCatalogDataVerifiedTarget(const CatalogTargetState & state, const CatalogObject & object, UInt64 now)
{
    const auto & record = object.record;
    const auto database = state.tryGetParent(record);
    const bool is_database_removed = database && database->record.stage == CatalogObjectStage::DropInProgress;
    if (!record.instance || record.cleanup == CatalogCleanup::Done || (!record.isDropped() && !is_database_removed))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`--data-verified` is only for an object that is being removed and has data; object {} is {}, its cleanup is `{}`",
            object.identity.uuid, toText(record.stage), toText(record.cleanup));

    auto target = makeTarget(object, CatalogObjectStage::DropInProgress);
    if (!record.isDropped())
    {
        target.after->drop_reason = CatalogDropReason::DatabaseDropped;
        target.after->drop_time = now;
    }
    target.after->cleanup = CatalogCleanup::Done;
    return target;
}

std::vector<CatalogDroppedTable> listCatalogDroppedTables(const CatalogTargetState & state)
{
    std::vector<CatalogDroppedTable> tables;
    for (const auto & [uuid, object] : state.objects)
    {
        const auto & record = object->record;
        if (record.isDatabase() || !record.isDropped() || isFailedCatalogCreation(record) || record.drop_reason == CatalogDropReason::Refresh)
            continue;
        const auto database = state.tryGetParent(record);
        tables.push_back({
            .uuid = uuid, .database = database ? database->record.name : String(), .name = record.name, .engine = record.engine,
            .removal_time = static_cast<time_t>(record.drop_time + record.drop_delay_seconds)});
    }
    ::sort(tables.begin(), tables.end(), [](const auto & lhs, const auto & rhs)
    {
        return std::tie(lhs.removal_time, lhs.uuid) < std::tie(rhs.removal_time, rhs.uuid);
    });
    return tables;
}

bool isFailedCatalogCreation(const CatalogRecord & record)
{
    return record.drop_reason == CatalogDropReason::FailedCreate || record.drop_reason == CatalogDropReason::StuckIntention;
}

}
