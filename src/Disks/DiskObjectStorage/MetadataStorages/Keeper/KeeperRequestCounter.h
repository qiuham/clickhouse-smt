#pragma once

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>

namespace ProfileEvents
{
    extern const Event MetadataFromKeeperIndividualOperations;
    extern const Event MetadataFromKeeperIndividualOperationsMicroseconds;
    extern const Event MetadataFromKeeperOperations;
}

namespace DB
{

/// Counts one request of the disk to Keeper (single or multi) with the number of its paths, and its time until destroyed.
class KeeperRequestCounter
{
public:
    explicit KeeperRequestCounter(size_t paths = 1)
        : elapsed(ProfileEvents::MetadataFromKeeperIndividualOperationsMicroseconds)
    {
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperOperations);
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperIndividualOperations, paths);
    }

private:
    ProfileEventTimeIncrement<Microseconds> elapsed;
};

}
