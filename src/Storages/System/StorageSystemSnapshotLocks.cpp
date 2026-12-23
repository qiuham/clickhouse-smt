#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/System/StorageSystemSnapshotLocks.h>

#include <Backups/SnapshotCommon.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

ColumnsDescription StorageSystemSnapshotLocks::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"id", std::make_shared<DataTypeString>(), "The snapshot id."},
        {"info", std::make_shared<DataTypeString>(), "The credential-free locator of the backup, for display only."},
        {"ctime", std::make_shared<DataTypeDateTime>(), "The creation time of the committed marker."},
        {"lock_path", std::make_shared<DataTypeString>(), "The Keeper path of the committed marker."},
    };
}

void StorageSystemSnapshotLocks::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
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

        size_t i = 0;
        res_columns[i++]->insert(id);
        res_columns[i++]->insert(record->info);
        /// Keeper's `stat.ctime` is milliseconds since epoch; the DateTime column expects seconds.
        res_columns[i++]->insert(static_cast<UInt64>(stat.ctime > 0 ? stat.ctime / 1000 : 0));
        res_columns[i++]->insert(committed_root + "/" + id);
    }
}

}

#endif
