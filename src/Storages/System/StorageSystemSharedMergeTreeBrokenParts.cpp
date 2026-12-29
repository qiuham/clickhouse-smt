#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/System/StorageSystemSharedMergeTreeBrokenParts.h>

#include <Storages/System/forEachSharedMergeTree.h>
#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartCheckThread.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <algorithm>
#include <fmt/format.h>
#include <new>
#include <string_view>


namespace DB
{

namespace FailPoints
{
    extern const char smt_part_check_short_lost_window[];
}

namespace
{

/// Whether the "persistently missing" report uses the short window (the fail point, for the tests).
bool shortLostWindow()
{
    bool shortened = false;
    fiu_do_on(FailPoints::smt_part_check_short_lost_window, { shortened = true; });
    return shortened;
}

/// The part name in a broken_parts node `{name}_{record_czxid}`: the suffix after the last `_` is the (numeric) czxid.
String partNameOfNode(const String & node_name)
{
    const auto pos = node_name.rfind('_');
    if (pos == String::npos || pos + 1 >= node_name.size())
        return node_name;
    const std::string_view suffix(node_name.data() + pos + 1, node_name.size() - pos - 1);
    if (suffix.empty() || !std::ranges::all_of(suffix, [](char c) { return c >= '0' && c <= '9'; }))
        return node_name;
    return node_name.substr(0, pos);
}

}

ColumnsDescription StorageSystemSharedMergeTreeBrokenParts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", std::make_shared<DataTypeString>(), "Name of the database."},
        {"table", std::make_shared<DataTypeString>(), "Name of the table."},
        {"partition_id", std::make_shared<DataTypeString>(), "Partition of the part (empty if the record is not understood)."},
        {"part_name", std::make_shared<DataTypeString>(), "Name of the part."},
        {"status", std::make_shared<DataTypeString>(), "isolated: a detached broken part; suspected: a suspected or persistently missing part of this replica."},
        {"kind", std::make_shared<DataTypeString>(), "corrupt: the bytes differ from the recorded checksums (or are suspected to); missing: the object is not there."},
        {"record_czxid", std::make_shared<DataTypeInt64>(), "czxid of the record the part had in the set of parts."},
        {"bytes_on_disk", std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>()), "The recorded size of the part, when it is known."},
        {"reason", std::make_shared<DataTypeString>(), "The confirmation summary (isolated) or the failure summary (suspected)."},
    };
}

void StorageSystemSharedMergeTreeBrokenParts::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSystemSharedMergeTreeBrokenParts::fillData");
    forEachSharedMergeTree(context, [&](const String & database, const String & table, StorageSharedMergeTree & storage)
    {
        auto insert_row = [&](const String & partition_id, const String & part_name, const String & status,
                              const String & kind, int64_t record_czxid, const std::optional<UInt64> & bytes_on_disk,
                              const String & reason)
        {
            size_t i = 0;
            res_columns[i++]->insert(database);
            res_columns[i++]->insert(table);
            res_columns[i++]->insert(partition_id);
            res_columns[i++]->insert(part_name);
            res_columns[i++]->insert(status);
            res_columns[i++]->insert(kind);
            res_columns[i++]->insert(record_czxid);
            if (bytes_on_disk)
                res_columns[i++]->insert(*bytes_on_disk);
            else
                res_columns[i++]->insertDefault();
            res_columns[i++]->insert(reason);
        };

        /// The isolated part (the `broken_parts` records): only "corrupt" in the first version.
        Strings partitions;
        std::vector<Coordination::GetResponse> responses;
        std::vector<std::pair<String, String>> keys;
        try
        {
            auto zookeeper = storage.getZooKeeper();
            const fs::path root = fs::path(storage.getZooKeeperPath()) / "broken_parts";
            const auto root_code = zookeeper->tryGetChildren(root, partitions);
            if (root_code == Coordination::Error::ZNONODE)
                partitions.clear();   /// An old table without the node.
            else if (root_code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(root_code, root);
            Strings paths;
            for (const auto & partition : partitions)
            {
                Strings names;
                const auto code = zookeeper->tryGetChildren(root / partition, names);
                if (code == Coordination::Error::ZNONODE)
                    continue;   /// Removed just now.
                if (code != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(code, root / partition);
                for (const auto & name : names)
                {
                    paths.push_back(root / partition / name);
                    keys.emplace_back(partition, name);
                }
            }
            responses = tryGetInBatches(zookeeper, paths);
        }
        catch (...)
        {
            if (isQueryCancellation(std::current_exception()) || isNotEnoughMemoryErrorCode(getCurrentExceptionCode()))
                throw;
            LOG_WARNING(getLogger("StorageSystemSharedMergeTreeBrokenParts"),
                "Cannot read the broken parts of table {}.{}: {}", database, table, getCurrentExceptionMessage(false));
            responses.clear();   /// What this replica suspects is known without Keeper.
        }
        for (size_t n = 0; n < responses.size(); ++n)
        {
            if (responses[n].error != Coordination::Error::ZOK)
                continue;
            BrokenPartRecord record;
            bool understood = true;
            try
            {
                record = BrokenPartRecord::parse(responses[n].data);
            }
            catch (const std::bad_alloc &)
            {
                throw;
            }
            catch (...)
            {
                if (isNotEnoughMemoryErrorCode(getCurrentExceptionCode()))
                    throw;
                understood = false;
            }
            if (!understood)
            {
                insert_row(keys[n].first, partNameOfNode(keys[n].second), "isolated", "", 0, std::nullopt, "");
                continue;
            }
            insert_row(record.partition_id, partNameOfNode(keys[n].second), "isolated", record.kind,
                record.record_czxid, record.bytes_on_disk, record.reason);
        }

        /// The suspected ones (from the load failures of this replica; no separate state source, design phase 2 block 4).
        const auto window = shortLostWindow() ? std::chrono::seconds{3} : std::chrono::seconds{LOST_CONFIRM_WINDOW_SECONDS};
        for (const auto & [name, failure] : storage.parts_updater.snapshotLoadFailures())
        {
            String partition_id;
            if (const auto info = MergeTreePartInfo::tryParsePartName(name, storage.format_version))
                partition_id = info->getPartitionId();
            if (failure.kind == LoadFailure::Kind::SuspectedCorrupt)
            {
                insert_row(partition_id, name, "suspected", "corrupt", failure.record_czxid, std::nullopt,
                    fmt::format("suspected corrupt (code {}, {} attempts)", failure.first_error_code, failure.attempts));
                continue;
            }
            if (failure.kind == LoadFailure::Kind::Missing && failure.missing_since
                && failure.missing_since->elapsedSeconds() >= static_cast<double>(window.count()))
            {
                insert_row(partition_id, name, "suspected", "missing", failure.record_czxid, std::nullopt,
                    fmt::format("missing for {} s", failure.missing_since->elapsedSeconds()));
            }
        }
        for (const auto & [name, suspect] : storage.part_check_thread.getSuspectedLoadedParts())
        {
            String partition_id;
            if (const auto info = MergeTreePartInfo::tryParsePartName(name, storage.format_version))
                partition_id = info->getPartitionId();
            insert_row(partition_id, name, "suspected", "corrupt", suspect.record_czxid, std::nullopt,
                fmt::format("a loaded part could not be read ({} times)", suspect.attempts));
        }
    });
}

}

#endif
