#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/System/StorageSystemSharedMergeTreeOutdatedParts.h>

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

ColumnsDescription StorageSystemSharedMergeTreeOutdatedParts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "Name of the database."},
        {"table", std::make_shared<DataTypeString>(), "Name of the table."},
        {"partition_id", std::make_shared<DataTypeString>(), "Partition of the part (empty when the batch is not understood)."},
        {"part_name", std::make_shared<DataTypeString>(), "Name of the outdated part (empty when the batch is not understood)."},
        {"batch", std::make_shared<DataTypeString>(), "Node of `outdated_parts` that has the part."},
        {"record_czxid", std::make_shared<DataTypeInt64>(), "czxid of the record the part had in the set of parts."},
        {"moved_zxid", std::make_shared<DataTypeInt64>(), "zxid at which the part left the set of parts."},
    };
}

void StorageSystemSharedMergeTreeOutdatedParts::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSystemSharedMergeTreeOutdatedParts::fillData");
    forEachSharedMergeTree(context, [&](const String & database, const String & table, StorageSharedMergeTree & storage)
    {
        /// Only the Keeper reads are guarded. Writing the result is outside the guard: an allocation failure there is not a
        /// Keeper read error. A table whose Keeper read fails is left out; a query cancellation still goes through.
        Strings names;
        std::vector<Coordination::GetResponse> responses;
        try
        {
            auto zookeeper = storage.getZooKeeper();
            const fs::path parent = fs::path(storage.getZooKeeperPath()) / "outdated_parts";
            if (zookeeper->tryGetChildren(parent, names) != Coordination::Error::ZOK)
                return;
            Strings paths;
            for (const auto & name : names)
                paths.push_back(parent / name);
            responses = tryGetInBatches(zookeeper, paths);

            /// All the responses are checked before anything is written: a read error must not leave a half-written table.
            for (size_t n = 0; n < responses.size(); ++n)
            {
                if (responses[n].error == Coordination::Error::ZNONODE)
                    continue;   /// Removed just now.
                if (responses[n].error != Coordination::Error::ZOK)
                {
                    LOG_WARNING(getLogger("StorageSystemSharedMergeTreeOutdatedParts"),
                        "Cannot read the outdated parts of table {}.{}: {}", database, table, responses[n].error);
                    return;
                }
            }
        }
        catch (...)
        {
            if (isQueryCancellation(std::current_exception()) || isNotEnoughMemoryErrorCode(getCurrentExceptionCode()))
                throw;
            LOG_WARNING(getLogger("StorageSystemSharedMergeTreeOutdatedParts"),
                "Cannot read the outdated parts of table {}.{}: {}", database, table, getCurrentExceptionMessage(false));
            return;
        }

        for (size_t n = 0; n < responses.size(); ++n)
        {
            if (responses[n].error != Coordination::Error::ZOK)
                continue;   /// Removed just now.
            OutdatedPartsBatch batch;
            try
            {
                batch = OutdatedPartsBatch::parse(responses[n].data);
            }
            catch (const std::bad_alloc &)
            {
                throw;
            }
            catch (...)
            {
                if (isNotEnoughMemoryErrorCode(getCurrentExceptionCode()))
                    throw;
                /// Not understood: one row with the batch and its moved zxid, and nothing of the parts.
                size_t i = 0;
                res_columns[i++]->insert(database);
                res_columns[i++]->insert(table);
                res_columns[i++]->insert("");
                res_columns[i++]->insert("");
                res_columns[i++]->insert(names[n]);
                res_columns[i++]->insert(static_cast<Int64>(0));
                res_columns[i++]->insert(responses[n].stat.czxid);
                continue;
            }
            for (const auto & part : batch.parts)
            {
                size_t i = 0;
                res_columns[i++]->insert(database);
                res_columns[i++]->insert(table);
                res_columns[i++]->insert(batch.partition_id);
                res_columns[i++]->insert(part.name);
                res_columns[i++]->insert(names[n]);
                res_columns[i++]->insert(part.record_czxid);
                res_columns[i++]->insert(responses[n].stat.czxid);
            }
        }
    });
}

}

#endif
