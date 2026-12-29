#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/System/StorageSystemSharedMergeTreeCondemnedParts.h>

#include <Storages/System/forEachSharedMergeTree.h>
#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <new>


namespace DB
{

ColumnsDescription StorageSystemSharedMergeTreeCondemnedParts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "Name of the database."},
        {"table", std::make_shared<DataTypeString>(), "Name of the table."},
        {"partition_id", std::make_shared<DataTypeString>(), "Partition of the part (empty if the record is not understood)."},
        {"part_name", std::make_shared<DataTypeString>(), "Name of the condemned part."},
        {"record_czxid", std::make_shared<DataTypeInt64>(), "czxid of the record the part had in the set of parts."},
        {"moved_zxid", std::make_shared<DataTypeInt64>(), "zxid at which the part left the set of parts."},
        {"broken", std::make_shared<DataTypeUInt8>(), "The record is not understood (it is not removed)."},
        {"locked", std::make_shared<DataTypeUInt8>(), "A replica is removing the part now (its lock exists)."},
    };
}

void StorageSystemSharedMergeTreeCondemnedParts::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSystemSharedMergeTreeCondemnedParts::fillData");
    forEachSharedMergeTree(context, [&](const String & database, const String & table, StorageSharedMergeTree & storage)
    {
        /// Only the Keeper reads are guarded. Writing the result is outside the guard: an allocation failure there is not a
        /// Keeper read error. A table whose Keeper read fails is left out; a query cancellation still goes through.
        Strings names;
        std::vector<Coordination::GetResponse> responses;
        std::vector<Coordination::ExistsResponse> locks;
        try
        {
            auto zookeeper = storage.getZooKeeper();
            const fs::path parent = fs::path(storage.getZooKeeperPath()) / "condemned_parts";
            if (zookeeper->tryGetChildren(parent, names) != Coordination::Error::ZOK)
                return;
            Strings paths;
            Strings lock_paths;
            for (const auto & name : names)
            {
                paths.push_back(parent / name);
                lock_paths.push_back(parent / name / "lock");
            }
            responses = tryGetInBatches(zookeeper, paths);
            locks = existsInBatches(zookeeper, lock_paths);

            /// All the responses are checked before anything is written: a read error must not leave a half-written table.
            for (size_t n = 0; n < responses.size(); ++n)
            {
                if (responses[n].error == Coordination::Error::ZNONODE)
                    continue;   /// Removed just now.
                if (responses[n].error != Coordination::Error::ZOK)
                {
                    LOG_WARNING(getLogger("StorageSystemSharedMergeTreeCondemnedParts"),
                        "Cannot read the condemned parts of table {}.{}: {}", database, table, responses[n].error);
                    return;
                }
                /// Only a missing node means "not locked": any other error of the lock read is a read error, not `locked = 0`.
                if (locks[n].error != Coordination::Error::ZOK && locks[n].error != Coordination::Error::ZNONODE)
                {
                    LOG_WARNING(getLogger("StorageSystemSharedMergeTreeCondemnedParts"),
                        "Cannot read the locks of the condemned parts of table {}.{}: {}", database, table, locks[n].error);
                    return;
                }
            }
        }
        catch (...)
        {
            if (isQueryCancellation(std::current_exception()) || isNotEnoughMemoryErrorCode(getCurrentExceptionCode()))
                throw;
            LOG_WARNING(getLogger("StorageSystemSharedMergeTreeCondemnedParts"),
                "Cannot read the condemned parts of table {}.{}: {}", database, table, getCurrentExceptionMessage(false));
            return;
        }

        for (size_t n = 0; n < responses.size(); ++n)
        {
            if (responses[n].error != Coordination::Error::ZOK)
                continue;   /// Removed just now.
            CondemnedPartRecord record;
            bool broken = false;
            try
            {
                record = CondemnedPartRecord::parse(responses[n].data);
            }
            catch (const std::bad_alloc &)
            {
                throw;
            }
            catch (...)
            {
                if (isNotEnoughMemoryErrorCode(getCurrentExceptionCode()))
                    throw;
                broken = true;
            }
            size_t i = 0;
            res_columns[i++]->insert(database);
            res_columns[i++]->insert(table);
            res_columns[i++]->insert(record.partition_id);
            res_columns[i++]->insert(names[n]);
            res_columns[i++]->insert(record.record_czxid);
            res_columns[i++]->insert(record.moved_zxid);
            res_columns[i++]->insert(static_cast<UInt8>(broken));
            res_columns[i++]->insert(static_cast<UInt8>(locks[n].error == Coordination::Error::ZOK));
        }
    });
}

}

#endif
