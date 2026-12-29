#include <Interpreters/SharedCatalog/SharedCatalogLocalSlots.h>

#include <Databases/IDatabase.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/SharedCatalog/SharedCatalogAlter.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>

#include <algorithm>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

const CatalogLocalSlot * CatalogLocalSlots::tryGet(const UUID & uuid) const
{
    const auto it = slots.find(uuid);
    return it == slots.end() ? nullptr : &it->second;
}

CatalogReleasedObject CatalogLocalSlots::release(CatalogLocalSlot & slot, const UUID & uuid)
{
    slot.state = CatalogLocalSlot::State::Releasing;
    CatalogReleasedObject released;
    released.reservation = slot.reservation;
    released.uuid = uuid;
    released.object_generation = slot.object_generation;
    released.database = std::move(slot.database);
    released.storage = std::move(slot.storage);
    slot.database.reset();
    slot.storage.reset();
    return released;
}

void CatalogLocalSlots::erase(std::map<UUID, CatalogLocalSlot>::iterator it)
{
    std::erase_if(former_reservations, [](const auto & uuid_and_reservation) { return uuid_and_reservation.second.expired(); });
    former_reservations[it->first] = it->second.reservation;
    slots.erase(it);
}

void CatalogLocalSlots::setWant(CatalogLocalSlot & slot, const CatalogObjectPtr & object) const
{
    slot.want = object;
    slot.wanted_group_settings = serializeSettingsOfReplicaGroup(getSettingsOfReplicaGroup(object->record.group_settings, replica_group));
}

std::optional<CatalogReleasedObject> CatalogLocalSlots::wantExisting(
    CatalogLocalSlot & slot, const UUID & uuid, const CatalogObjectPtr & object, UInt64 now_ms)
{
    const auto previous = slot.want;
    const String previous_group_settings = slot.wanted_group_settings;
    setWant(slot, object);
    const bool is_same_as_previous = previous && previous->record.create_query == object->record.create_query
        && previous_group_settings == slot.wanted_group_settings;
    switch (slot.state)
    {
        case CatalogLocalSlot::State::Building:
        case CatalogLocalSlot::State::Releasing:
            return std::nullopt;
        case CatalogLocalSlot::State::Ready:
        {
            if (slot.isAligned())
            {
                /// Also if the definition was taken back because it could not be applied.
                slot.resetAlignment();
                return std::nullopt;
            }
            if (is_same_as_previous)
                return std::nullopt;   /// Not aligned yet.
            /// With what the object is, not with what it should have become since.
            CatalogRecord current = previous ? previous->record : object->record;
            current.create_query = slot.definition;
            if (!canUpdateCatalogObjectInPlace(current, object->record))
                return release(slot, uuid);
            slot.resetAlignment();
            return std::nullopt;
        }
        case CatalogLocalSlot::State::Failed:
            /// Another definition may be a good one.
            if (now_ms >= slot.retry_at_ms || !is_same_as_previous)
                slot.state = CatalogLocalSlot::State::Building;
            return std::nullopt;
    }
}

std::optional<CatalogReleasedObject> CatalogLocalSlots::unwant(const UUID & uuid)
{
    const auto it = slots.find(uuid);
    if (it == slots.end())
        return std::nullopt;
    auto & slot = it->second;
    slot.want.reset();
    switch (slot.state)
    {
        case CatalogLocalSlot::State::Ready:
            return release(slot, uuid);
        case CatalogLocalSlot::State::Releasing:
            return std::nullopt;
        case CatalogLocalSlot::State::Building:
        case CatalogLocalSlot::State::Failed:
            erase(it);
            return std::nullopt;
    }
}

void CatalogLocalSlots::adopt(const UUID & uuid, const CatalogObjectPtr & object, UUIDReservation reservation, StoragePtr storage, String definition)
{
    const auto [it, inserted] = slots.emplace(uuid, CatalogLocalSlot{});
    if (!inserted)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Object {} of the Shared Catalog was created by a query, but it is on this server already", uuid);
    auto & slot = it->second;
    slot.reservation = std::move(reservation);
    setWant(slot, object);
    setBuilt(uuid, nullptr, std::move(storage));
    slot.definition = std::move(definition);
    slot.group_settings.clear();
}

void CatalogLocalSlots::setBuilt(const UUID & uuid, DatabasePtr database, StoragePtr storage)
{
    auto & slot = slots.at(uuid);
    if (slot.state != CatalogLocalSlot::State::Building)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} of the Shared Catalog was made twice on this server", uuid);
    slot.state = CatalogLocalSlot::State::Ready;
    slot.object_generation = ++last_object_generation;
    slot.database = std::move(database);
    slot.storage = std::move(storage);
    slot.is_new = true;
    slot.error.clear();
    slot.failures = 0;
    slot.definition = slot.want ? slot.want->record.create_query : String();
    slot.group_settings = slot.wanted_group_settings;
    slot.resetAlignment();
}

std::vector<StoragePtr> CatalogLocalSlots::takeNewStorages()
{
    std::vector<StoragePtr> storages;
    for (auto & [_, slot] : slots)
        if (slot.state == CatalogLocalSlot::State::Ready && slot.want && std::exchange(slot.is_new, false) && slot.storage)
            storages.push_back(slot.storage);
    return storages;
}

void CatalogLocalSlots::setAligned(const UUID & uuid)
{
    auto & slot = slots.at(uuid);
    slot.definition = slot.want->record.create_query;
    slot.group_settings = slot.wanted_group_settings;
    slot.resetAlignment();
}

void CatalogLocalSlots::setNotAligned(const UUID & uuid, String error, UInt64 retry_at_ms)
{
    auto & slot = slots.at(uuid);
    slot.alignment_error = std::move(error);
    ++slot.alignment_failures;
    slot.align_at_ms = retry_at_ms;
}

void CatalogLocalSlots::setFailed(const UUID & uuid, String error, UInt64 now_ms)
{
    auto & slot = slots.at(uuid);
    slot.state = CatalogLocalSlot::State::Failed;
    slot.error = std::move(error);
    constexpr size_t max_shift = 16;
    slot.retry_at_ms = now_ms + std::min(MAX_RETRY_DELAY_MS, MIN_RETRY_DELAY_MS << std::min(slot.failures, max_shift));
    ++slot.failures;
}

bool CatalogLocalSlots::onReleased(const UUID & uuid, UInt64 object_generation)
{
    const auto it = slots.find(uuid);
    if (it == slots.end() || it->second.state != CatalogLocalSlot::State::Releasing || it->second.object_generation != object_generation)
        return false;
    /// The UUID stays reserved if the object is wanted again.
    if (it->second.want)
        it->second.state = CatalogLocalSlot::State::Building;
    else
        erase(it);
    return true;
}

void CatalogLocalSlots::retryFailedNow()
{
    for (auto & [_, slot] : slots)
        if (slot.state == CatalogLocalSlot::State::Failed)
            slot.retry_at_ms = 0;
}

std::optional<UInt64> CatalogLocalSlots::getNextRetryTime() const
{
    std::optional<UInt64> result;
    for (const auto & [_, slot] : slots)
    {
        if (slot.state == CatalogLocalSlot::State::Failed)
            result = std::min(result.value_or(slot.retry_at_ms), slot.retry_at_ms);
        else if (!slot.isAligned())
            result = std::min(result.value_or(slot.align_at_ms), slot.align_at_ms);
    }
    return result;
}

}
