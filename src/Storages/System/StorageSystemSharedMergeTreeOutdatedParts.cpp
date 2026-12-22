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
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>


namespace DB
{

ColumnsDescription StorageSystemSharedMergeTreeOutdatedParts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "Name of the database."},
        {"table", std::make_shared<DataTypeString>(), "Name of the table."},
        {"partition_id", std::make_shared<DataTypeString>(), "Partition of the part."},
        {"part_name", std::make_shared<DataTypeString>(), "Name of the outdated part."},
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
        /// A table without Keeper now is left out (the others are shown).
        zkutil::ZooKeeperPtr zookeeper;
        try
        {
            zookeeper = storage.getZooKeeper();
        }
        catch (...)
        {
            return;
        }
        const fs::path parent = fs::path(storage.getZooKeeperPath()) / "outdated_parts";
        Strings names;
        if (zookeeper->tryGetChildren(parent, names) != Coordination::Error::ZOK)
            return;
        Strings paths;
        for (const auto & name : names)
            paths.push_back(parent / name);
        auto responses = zookeeper->tryGet(paths);
        for (size_t n = 0; n < names.size(); ++n)
        {
            if (responses[n].error != Coordination::Error::ZOK)
                continue;
            OutdatedPartsBatch batch;
            try
            {
                batch = OutdatedPartsBatch::parse(responses[n].data);
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                continue;   /// Not shown.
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
