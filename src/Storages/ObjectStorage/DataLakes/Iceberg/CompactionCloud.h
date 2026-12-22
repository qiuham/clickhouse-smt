#pragma once

#include "config.h"

#if USE_AVRO && CLICKHOUSE_CLOUD

#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>


namespace DB::Iceberg
{

/// Compaction of Iceberg tables in ClickHouse Cloud. The open-source compaction (Compaction.h, Compaction.cpp)
/// is built only without `CLICKHOUSE_CLOUD`; IcebergMetadata.cpp then calls compactIcebergManifests() and uses
/// a background compaction (IcebergMetadata.h, `iceberg_compaction_metadata_generator`).
/// Neither is supported in this build: OPTIMIZE of an Iceberg table fails.

/// The background compaction of one table. Never created in this build (IcebergMetadata::compaction_enabled is false).
class CompactionMetadataGenerator
{
public:
    virtual ~CompactionMetadataGenerator() = default;

    /// Waits until the compaction has taken the current state of the table into account.
    virtual void waitUntilUpdated() = 0;
};

void compactIcebergManifests(
    const PersistentTableComponents & persistent_table_components,
    DB::ObjectStoragePtr object_storage_,
    const DataLakeStorageSettings & data_lake_settings,
    DB::SharedHeader sample_block_,
    DB::ContextPtr context_,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id);

}

#endif
