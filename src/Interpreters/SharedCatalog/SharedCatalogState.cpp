#include <Interpreters/SharedCatalog/SharedCatalogState.h>

#include <IO/WriteHelpers.h>
#include <Common/Exception.h>

#include <algorithm>
#include <utility>

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT;
}

CatalogObjectPtr CatalogTargetState::tryGet(const UUID & uuid) const
{
    const auto it = objects.find(uuid);
    return it == objects.end() ? nullptr : it->second;
}

CatalogObjectPtr CatalogTargetState::tryGetParent(const CatalogRecord & record) const
{
    if (record.isDatabase())
        return nullptr;
    auto parent = tryGet(record.parent_uuid);
    return parent && parent->record.isDatabase() ? parent : nullptr;
}

void foldCatalogHistoryEntry(
    CatalogTargetState & state, const CatalogHistoryEntry & entry, int64_t entry_czxid, CatalogFoldMode mode, Int32 entry_version)
{
    const bool is_incremental = mode == CatalogFoldMode::Incremental;

    /// What is known about the object now, also if its record is malformed.
    auto find_identity = [&](const UUID & uuid) -> const RecordIdentity *
    {
        if (const auto it = state.objects.find(uuid); it != state.objects.end())
            return &it->second->identity;
        if (const auto it = state.malformed.find(uuid); it != state.malformed.end())
            return &it->second.identity;
        return nullptr;
    };
    auto check_next = [&](const RecordIdentity & known, const RecordIdentity & next)
    {
        if (is_incremental && (known.czxid != next.czxid || known.version + 1 != next.version))
            throw Exception(ErrorCodes::UNKNOWN_FORMAT,
                "The history of the Shared Catalog does not continue the known state: object {} has version {}, the next one is {}",
                next.uuid, known.version, next.version);
    };

    for (const auto & changed : entry.changed)
    {
        const RecordIdentity identity{
            .uuid = changed.uuid, .czxid = changed.record_czxid.value_or(entry_czxid), .version = changed.new_version};
        if (const auto * known = find_identity(changed.uuid))
            check_next(*known, identity);
        state.malformed.erase(changed.uuid);
        state.objects[changed.uuid] = std::make_shared<const CatalogObject>(
            CatalogObject{.identity = identity, .record = changed.record, .commit_version = entry_version});
    }

    for (const auto & removed : entry.removed)
    {
        state.malformed.erase(removed.uuid);
        state.objects.erase(removed.uuid);
    }

    for (const auto & bumped : entry.bumped)
    {
        const RecordIdentity identity{.uuid = bumped.uuid, .czxid = bumped.record_czxid, .version = bumped.new_version};
        const auto * known = find_identity(bumped.uuid);
        if (!known)
        {
            /// Full: it was removed before its record could be read, and the entry that removed it follows.
            if (is_incremental)
                throw Exception(ErrorCodes::UNKNOWN_FORMAT,
                    "The history of the Shared Catalog does not continue the known state: object {} is not known", bumped.uuid);
            continue;
        }
        check_next(*known, identity);
        if (const auto it = state.objects.find(bumped.uuid); it != state.objects.end())
            /// The record is the same as before.
            it->second = std::make_shared<const CatalogObject>(
                CatalogObject{.identity = identity, .record = it->second->record, .commit_version = it->second->commit_version});
        else
            state.malformed.at(bumped.uuid).identity = identity;
    }
}

CatalogTransition checkCatalogTransition(const CatalogVersions & from, const CatalogVersions & to)
{
    /// By itself: if both differences below are negative, they are equal as well.
    if (to.version < from.version)
        return CatalogTransition::Backwards;
    if (static_cast<Int64>(to.version) - from.version != static_cast<Int64>(to.last_seq) - from.last_seq)
        return CatalogTransition::Mismatch;
    if (to.first_seq > static_cast<Int64>(from.last_seq) + 1)
        return CatalogTransition::Trimmed;
    return CatalogTransition::Valid;
}

std::map<UUID, String> findCatalogStateProblems(const CatalogTargetState & state)
{
    std::map<UUID, String> problems;
    for (const auto & [uuid, malformed] : state.malformed)
        problems.emplace(uuid, malformed.reason);

    /// An object that is dropped has no name and no obligations to its group any more.
    std::map<std::pair<UUID, String>, UUID> names;
    for (const auto & [uuid, object] : state.objects)
    {
        const auto & record = object->record;

        if (record.stage == CatalogObjectStage::Created || record.stage == CatalogObjectStage::Detached)
        {
            const auto [it, inserted] = names.emplace(std::pair{record.parent_uuid, record.name}, uuid);
            if (!inserted)
            {
                problems.emplace(uuid, fmt::format("object {} has the same name `{}`", toString(it->second), record.name));
                problems.emplace(it->second, fmt::format("object {} has the same name `{}`", toString(uuid), record.name));
            }
        }

        if (record.isDatabase())
            continue;
        /// A dropped database stays until its last table is removed.
        if (!state.tryGetParent(record))
            problems.emplace(uuid, fmt::format("its database {} does not exist or is malformed", toString(record.parent_uuid)));

        if (record.stage == CatalogObjectStage::DropInProgress)
            continue;
        for (const auto & inner_uuid : record.inner_uuids)
        {
            const auto inner = state.tryGet(inner_uuid);
            if (!inner || inner->record.main_uuid != uuid || inner->record.inner_role != CatalogInnerRole::Target
                || inner->record.stage != record.stage || inner->record.parent_uuid != record.parent_uuid)
                problems.emplace(uuid, fmt::format("its inner table {} does not exist or is not in the same database and state", toString(inner_uuid)));
        }
        if (record.main_uuid != UUIDHelpers::Nil)
        {
            const auto main_object = state.tryGet(record.main_uuid);
            const bool is_target = record.inner_role == CatalogInnerRole::Target;
            /// The temporary table of a refresh is where the target of the view is.
            if (!main_object || main_object->record.stage != record.stage
                || (is_target && main_object->record.parent_uuid != record.parent_uuid)
                || (is_target && std::ranges::find(main_object->record.inner_uuids, uuid) == main_object->record.inner_uuids.end())
                || (!is_target && record.stage != CatalogObjectStage::Created))
                problems.emplace(uuid, fmt::format("its main object {} does not exist or is not in the same database and state", toString(record.main_uuid)));
        }
    }
    return problems;
}

}
