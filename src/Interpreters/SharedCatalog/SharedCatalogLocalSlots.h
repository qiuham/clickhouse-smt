#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogRecord.h>
#include <Storages/IStorage_fwd.h>

#include <map>
#include <memory>
#include <optional>
#include <utility>


namespace DB
{

class IDatabase;
using DatabasePtr = std::shared_ptr<IDatabase>;
class TemporaryLockForUUIDDirectory;

/// Nobody can create another table or database with the UUID while anybody holds it: the slot, the published snapshots and the queue of the
/// objects that are being closed. The last one to go unlocks the UUID (G23 design 4.6).
using UUIDReservation = std::shared_ptr<TemporaryLockForUUIDDirectory>;

/// The object of a UUID on this server. There is never more than one that is alive: a new one is made only after the old one is destroyed.
struct CatalogLocalSlot
{
    enum class State : UInt8
    {
        Building,    /// There is no object, it can be made.
        Ready,
        Releasing,   /// The object is not needed any more, but somebody still uses it.
        Failed,      /// It could not be made.
    };

    UUIDReservation reservation;
    /// Of the object that is there or was the last one. Every object has its own number.
    UInt64 object_generation = 0;
    State state = State::Building;
    /// What the catalog wants now; nullptr: nothing.
    CatalogObjectPtr want;
    /// The text of the settings that `want` has for the replica group of this server.
    String wanted_group_settings;

    /// The object, only if Ready: one of the two.
    DatabasePtr database;
    StoragePtr storage;
    /// What the object agrees with. If the catalog wants another definition, the object works with the old one until it is aligned.
    String definition;
    /// As `wanted_group_settings`. What the record has for the other groups does not matter here.
    String group_settings;
    String alignment_error;
    size_t alignment_failures = 0;
    UInt64 align_at_ms = 0;

    void resetAlignment()
    {
        alignment_error.clear();
        alignment_failures = 0;
        align_at_ms = 0;
    }
    bool isAligned() const
    {
        return state != State::Ready || !want || (want->record.create_query == definition && wanted_group_settings == group_settings);
    }

    /// Nobody has told the storage yet that the queries can see it (StorageMaterializedView::onPublishedByCatalog).
    bool is_new = false;

    /// Only if Failed.
    String error;
    size_t failures = 0;
    UInt64 retry_at_ms = 0;
};

/// What is taken out of a slot to be closed. The storage goes before the reservation.
struct CatalogReleasedObject
{
    UUIDReservation reservation;
    UUID uuid{};
    UInt64 object_generation = 0;
    DatabasePtr database;
    StoragePtr storage;
};

/** The slots of all objects of the catalog on this server (the table of the transitions is in the G23 design, 4.6).
  * Only for the thread that applies the state of the catalog.
  */
class CatalogLocalSlots
{
public:
    static constexpr UInt64 MIN_RETRY_DELAY_MS = 100;
    static constexpr UInt64 MAX_RETRY_DELAY_MS = 60 * 1000;

    /// `replica_group_`: of this server, empty if it is in none.
    explicit CatalogLocalSlots(String replica_group_ = {}) : replica_group(std::move(replica_group_)) {}

    const std::map<UUID, CatalogLocalSlot> & getAll() const { return slots; }
    const CatalogLocalSlot * tryGet(const UUID & uuid) const;

    /// The catalog wants the object. A new slot needs a reservation: `reserve` makes it and may throw, then nothing is changed.
    /// Returns the object that must be closed first, if its definition was changed.
    template <typename Reserve>
    std::optional<CatalogReleasedObject> want(const UUID & uuid, const CatalogObjectPtr & object, UInt64 now_ms, const Reserve & reserve)
    {
        auto it = slots.find(uuid);
        if (it == slots.end())
        {
            /// The UUID may be still locked by our own former reservation: a query that has the old snapshot holds it for a moment.
            const auto former = former_reservations.find(uuid);
            UUIDReservation reservation = former == former_reservations.end() ? nullptr : former->second.lock();
            if (!reservation)
                reservation = reserve();
            it = slots.emplace(uuid, CatalogLocalSlot{}).first;
            it->second.reservation = std::move(reservation);
        }
        return wantExisting(it->second, uuid, object, now_ms);
    }
    /// The catalog does not want the object any more. Returns it if there is one.
    std::optional<CatalogReleasedObject> unwant(const UUID & uuid);

    /// For an object that was created by a query of this server. It may have been altered since: `definition` is the one it was created with,
    /// and it was created without settings of replica groups.
    void adopt(const UUID & uuid, const CatalogObjectPtr & object, UUIDReservation reservation, StoragePtr storage, String definition);

    /// The object agrees with the definition that the catalog wants now.
    void setAligned(const UUID & uuid);
    /// It has to be tried again. An empty error: it is only not the time for it.
    void setNotAligned(const UUID & uuid, String error, UInt64 retry_at_ms);

    /// The outcome of the creation; the slot is Building.
    void setBuilt(const UUID & uuid, DatabasePtr database, StoragePtr storage);
    void setFailed(const UUID & uuid, String error, UInt64 now_ms);

    /// Everything that is Ready is published now. The storages that were not published before.
    std::vector<StoragePtr> takeNewStorages();

    /// The object that was taken from the slot is destroyed. Returns false if the message is about another object: it is ignored.
    bool onReleased(const UUID & uuid, UInt64 object_generation);

    /// The failed objects are tried again at once.
    void retryFailedNow();
    /// When the first of the objects that have failed or are not aligned must be tried again, nullopt if there are none.
    std::optional<UInt64> getNextRetryTime() const;

    void clear()
    {
        slots.clear();
        former_reservations.clear();
    }

private:
    void setWant(CatalogLocalSlot & slot, const CatalogObjectPtr & object) const;
    std::optional<CatalogReleasedObject> wantExisting(
        CatalogLocalSlot & slot, const UUID & uuid, const CatalogObjectPtr & object, UInt64 now_ms);
    static CatalogReleasedObject release(CatalogLocalSlot & slot, const UUID & uuid);
    void erase(std::map<UUID, CatalogLocalSlot>::iterator it);

    const String replica_group;
    /// Ordered, so that everything is done in the same order every time.
    std::map<UUID, CatalogLocalSlot> slots;
    /// Of the slots that are gone.
    std::map<UUID, std::weak_ptr<TemporaryLockForUUIDDirectory>> former_reservations;
    UInt64 last_object_generation = 0;
};

}
