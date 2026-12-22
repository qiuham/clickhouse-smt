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
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>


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
        const fs::path parent = fs::path(storage.getZooKeeperPath()) / "condemned_parts";
        Strings names;
        if (zookeeper->tryGetChildren(parent, names) != Coordination::Error::ZOK)
            return;
        Strings paths;
        Strings lock_paths;
        for (const auto & name : names)
        {
            paths.push_back(parent / name);
            lock_paths.push_back(parent / name / "lock");
        }
        auto responses = zookeeper->tryGet(paths);
        auto locks = zookeeper->exists(lock_paths);
        for (size_t n = 0; n < names.size(); ++n)
        {
            if (responses[n].error != Coordination::Error::ZOK)
                continue;
            CondemnedPartRecord record;
            bool broken = false;
            try
            {
                record = CondemnedPartRecord::parse(responses[n].data);
            }
            catch (...)
            {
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
