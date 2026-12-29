#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/System/StorageSystemVirtualParts.h>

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

ColumnsDescription StorageSystemVirtualParts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "Name of the database."},
        {"table", std::make_shared<DataTypeString>(), "Name of the table."},
        {"partition_id", std::make_shared<DataTypeString>(), "ID of the partition."},
        {"name", std::make_shared<DataTypeString>(), "Name of the record: a part, an intention or a drop range."},
        {"type", std::make_shared<DataTypeString>(), "Type of the record: Part, Intention, DropRange, Unknown."},
        {"state", std::make_shared<DataTypeString>(), "Whether this replica has the part in its working set: Active, Loading; Broken when the record is not understood."},
        {"source_parts", std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()), "Source parts of an intention."},
        {"assigned_replica", std::make_shared<DataTypeString>(), "Replica that executes an intention."},
        {"mutation_version", std::make_shared<DataTypeInt64>(), "Mutation version of an intention."},
        {"metadata_version", std::make_shared<DataTypeInt32>(), "Metadata version of a part."},
        {"create_time", std::make_shared<DataTypeDateTime>(), "When the record was created in Keeper."},
        {"partition_version", std::make_shared<DataTypeInt32>(), "Version of the partition node when this replica read it."},
    };
}

void StorageSystemVirtualParts::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    forEachSharedMergeTree(context, [&](const String & database, const String & table, StorageSharedMergeTree & storage)
    {
        for (const auto & [partition_id, partition] : storage.parts_updater.getVirtualParts())
        {
            for (const auto & [name, record] : partition.records)
            {
                /// "intention-<part>" also parses as a part name (of partition "intention-...").
                const bool is_intention = MergeMutateIntention::isIntention(name);
                auto info = is_intention ? std::nullopt : MergeTreePartInfo::tryParsePartName(name, storage.format_version);
                const bool is_part = info && !info->isFakeDropRangePart();
                const bool local = is_part && storage.getPartIfExists(name, {MergeTreeDataPartState::Active});
                Int32 metadata_version = 0;
                Int64 mutation_version = 0;
                Array source_parts;
                String assigned_replica;
                bool broken = false;
                try
                {
                    if (is_part)
                        metadata_version = StorageSharedMergeTree::PartRecord::parse(record.value).metadata_version;
                    else if (is_intention)
                    {
                        auto intention = MergeMutateIntention::parse(record.value);
                        for (const auto & source : intention.sources)
                            source_parts.push_back(source.name);
                        assigned_replica = intention.replica;
                        mutation_version = intention.mutation_version;
                    }
                }
                catch (...) // NOLINT(bugprone-empty-catch)
                {
                    /// The record is not understood: shown as Broken, everything else empty.
                    broken = true;
                }

                String type;
                if (is_part)
                    type = "Part";
                else if (info)
                    type = "DropRange";
                else if (is_intention)
                    type = "Intention";
                else
                    type = "Unknown";   /// Neither a part, nor an intention, nor a drop range.

                String state;
                if (broken)
                    state = "Broken";   /// Even of a part that is in the working set: after a restart it cannot be loaded again.
                else if (is_part)
                    state = local ? "Active" : "Loading";

                size_t i = 0;
                res_columns[i++]->insert(database);
                res_columns[i++]->insert(table);
                res_columns[i++]->insert(partition_id);
                res_columns[i++]->insert(name);
                res_columns[i++]->insert(type);
                res_columns[i++]->insert(state);
                res_columns[i++]->insert(source_parts);
                res_columns[i++]->insert(assigned_replica);
                res_columns[i++]->insert(mutation_version);
                res_columns[i++]->insert(metadata_version);
                res_columns[i++]->insert(static_cast<UInt32>(record.stat.ctime / 1000));
                res_columns[i++]->insert(partition.stat.version);
            }
        }
    });
}

}

#endif
