#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/System/StorageSystemSnapshotLocks.h>

#include <Backups/SnapshotCommon.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Interpreters/Context.h>
#include <Storages/SharedMergeTree/KeeperMultiRead.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace
{

/// The tables that mount the snapshot, from the pins under its committed marker. A node that is not understood never fails the query.
Array readMountedTables(const zkutil::ZooKeeperPtr & zookeeper, const String & committed_path)
{
    Strings names;
    const auto code = zookeeper->tryGetChildren(committed_path, names);
    if (code == Coordination::Error::ZNONODE)
        return {};   /// Removed concurrently.
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, committed_path);

    const auto log = getLogger("StorageSystemSnapshotLocks");
    Strings paths;
    for (const auto & name : names)
    {
        if (name.starts_with(SNAPSHOT_BACKUP_HOLDER_PREFIX))
            continue;
        if (isCanonicalUUIDString(name))
            paths.push_back(committed_path + "/" + name);
        else
            LOG_WARNING(log, "Node {}/{} is not a pin of a mounted table, skipping it", committed_path, name);
    }

    Array res;
    const auto nodes = tryGetInBatches(zookeeper, paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (nodes[i].error == Coordination::Error::ZNONODE)
            continue;   /// Removed concurrently.
        if (nodes[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(nodes[i].error, paths[i]);
        if (const auto pin = tryParseSnapshotMountPin(nodes[i].data))
            res.push_back(Tuple{pin->mounted_table_name, pin->mounted_zookeeper_path});
        else
            LOG_WARNING(log, "Pin {} of a mounted table is malformed, skipping it", paths[i]);
    }
    return res;
}

}

ColumnsDescription StorageSystemSnapshotLocks::getColumnsDescription()
{
    auto mounted_table_type = std::make_shared<DataTypeTuple>(
        DataTypes{std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>()}, Names{"table", "zookeeper_path"});
    return ColumnsDescription
    {
        {"id", std::make_shared<DataTypeString>(), "The snapshot id."},
        {"info", std::make_shared<DataTypeString>(), "The credential-free locator of the backup, for display only."},
        {"ctime", std::make_shared<DataTypeDateTime>(), "The creation time of the committed marker."},
        {"lock_path", std::make_shared<DataTypeString>(), "The Keeper path of the committed marker."},
        {"mounted_tables", std::make_shared<DataTypeArray>(std::move(mounted_table_type)),
            "The tables that mount the parts of the snapshot (RESTORE with mount_readonly_parts_from_snapshot). `table` is the name, with the "
            "UUID, the table was created with, a RENAME does not change it; `zookeeper_path` is its path in Keeper, as in system.replicas."},
    };
}

void StorageSystemSnapshotLocks::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8> columns_mask) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSystemSnapshotLocks::fillData");
    auto zookeeper = context->getZooKeeper();

    const String committed_root = std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_COMMITTED_NAME);
    Strings ids;
    const auto code = zookeeper->tryGetChildren(committed_root, ids);
    if (code == Coordination::Error::ZNONODE)
        return;   /// Nothing committed yet: read paths treat a missing node as empty (design 3.3).
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, committed_root);

    for (const String & id : ids)
    {
        if (!isValidSnapshotId(id))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The snapshot lock tree has an invalid committed id '{}'", id);

        String data;
        Coordination::Stat stat;
        if (!zookeeper->tryGet(committed_root + "/" + id, data, &stat))
            continue;   /// Removed concurrently.

        const auto record = tryParseSnapshotCommitRecord(data);
        if (!record)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The committed snapshot '{}' does not hold a valid SnapshotCommitRecord", id);

        size_t src_index = 0;
        size_t res_index = 0;
        if (columns_mask[src_index++])
            res_columns[res_index++]->insert(id);
        if (columns_mask[src_index++])
            res_columns[res_index++]->insert(record->info);
        /// Keeper's `stat.ctime` is milliseconds since epoch; the DateTime column expects seconds.
        if (columns_mask[src_index++])
            res_columns[res_index++]->insert(static_cast<UInt64>(stat.ctime > 0 ? stat.ctime / 1000 : 0));
        if (columns_mask[src_index++])
            res_columns[res_index++]->insert(committed_root + "/" + id);
        if (columns_mask[src_index++])
            res_columns[res_index++]->insert(readMountedTables(zookeeper, committed_root + "/" + id));
    }
}

}

#endif
