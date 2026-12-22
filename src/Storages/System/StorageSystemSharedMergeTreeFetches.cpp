#include <Storages/System/StorageSystemSharedMergeTreeFetches.h>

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


namespace DB
{

ColumnsDescription StorageSystemSharedMergeTreeFetches::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "Name of the database."},
        {"table", std::make_shared<DataTypeString>(), "Name of the table."},
        {"part_name", std::make_shared<DataTypeString>(), "Name of the part being loaded."},
        {"source", std::make_shared<DataTypeString>(), "Where the metadata of the part comes from: the shared disk."},
        {"elapsed", std::make_shared<DataTypeFloat64>(), "Seconds since the load started."},
        {"progress", std::make_shared<DataTypeFloat64>(), "Progress of the load, 0 to 1 (not measured yet: 0)."},
    };
}

void StorageSystemSharedMergeTreeFetches::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    forEachSharedMergeTree(context, [&](const String & database, const String & table, StorageSharedMergeTree & storage)
    {
        for (const auto & [part_name, source, elapsed] : storage.parts_updater.getFetches())
        {
            size_t i = 0;
            res_columns[i++]->insert(database);
            res_columns[i++]->insert(table);
            res_columns[i++]->insert(part_name);
            res_columns[i++]->insert(source);
            res_columns[i++]->insert(elapsed);
            res_columns[i++]->insert(0.0);
        }
    });
}

}
