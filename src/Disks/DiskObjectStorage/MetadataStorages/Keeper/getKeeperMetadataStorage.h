#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Cache/MetadataStorageFromCacheObjectStorage.h>
#include <Disks/IDisk.h>

namespace DB
{

/// The narrow entry to the Keeper metadata storage of a SharedMergeTree disk (G04, phase 2).
///
/// A disk of type `s3_with_keeper` returns MetadataStorageFromKeeper from getMetadataStorage(). When the
/// same disk is wrapped with a filesystem cache (disk type `cache`, see RegisterDiskCache), the wrapper
/// returns MetadataStorageFromCacheObjectStorage instead, so a direct dynamic_cast to
/// MetadataStorageFromKeeper fails and every SharedMergeTree path that needs a Keeper-specific capability
/// (metadata cache invalidation, blobs.list registration, the PartsKiller cleanup, the peer fetch, the
/// shared freeze) breaks. Ordinary reads and writes keep going through the wrapper; only these narrow
/// capability lookups unwrap it.
inline MetadataStorageFromKeeper * getKeeperMetadataStorage(const DiskPtr & disk)
{
    if (!disk)
        return nullptr;
    auto metadata = disk->getMetadataStorage();
    if (auto * keeper = dynamic_cast<MetadataStorageFromKeeper *>(metadata.get()))
        return keeper;
    if (auto * cached = dynamic_cast<MetadataStorageFromCacheObjectStorage *>(metadata.get()))
        return dynamic_cast<MetadataStorageFromKeeper *>(cached->getUnderlying().get());
    return nullptr;
}

}

#endif
