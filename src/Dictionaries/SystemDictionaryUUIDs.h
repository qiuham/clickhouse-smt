#pragma once

#include <Core/UUID.h>

#include <mutex>
#include <unordered_set>


namespace DB
{

/// The UUIDs of the dictionaries in the database `system` (StorageDictionary.cpp adds and removes them).
/// Nothing in this build reads them.
class SystemDictionaryUUIDs
{
public:
    static SystemDictionaryUUIDs & instance()
    {
        static SystemDictionaryUUIDs ret;
        return ret;
    }

    void add(const UUID & uuid)
    {
        std::lock_guard lock(mutex);
        uuids.insert(uuid);
    }

    void remove(const UUID & uuid)
    {
        std::lock_guard lock(mutex);
        uuids.erase(uuid);
    }

private:
    std::mutex mutex;
    std::unordered_set<UUID> uuids;
};

}
