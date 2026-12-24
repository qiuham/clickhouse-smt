#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/System/StorageSystemSnapshotParts.h>

#include <Backups/SnapshotCommon.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

ColumnsDescription StorageSystemSnapshotParts::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"name", std::make_shared<DataTypeString>(), "The name of the held part."},
        {"table_id", std::make_shared<DataTypeUUID>(), "The UUID of the table the part belongs to."},
        {"data_compressed_bytes", std::make_shared<DataTypeUInt64>(), "The compressed size of the part recorded in the lock."},
        {"data_uncompressed_bytes", std::make_shared<DataTypeUInt64>(), "The uncompressed size of the part recorded in the lock."},
        {"snapshots_size", std::make_shared<DataTypeUInt64>(), "The number of snapshots holding the part (valid snapshot ids only)."},
    };
}

void StorageSystemSnapshotParts::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSystemSnapshotParts::fillData");
    auto zookeeper = context->getZooKeeper();
    auto log = getLogger("StorageSystemSnapshotParts");

    const String root = std::string(SNAPSHOT_ROOT_PATH);
    Strings top;
    const auto top_code = zookeeper->tryGetChildren(root, top);
    if (top_code == Coordination::Error::ZNONODE)
        return;   /// Nothing written yet: a read path treats a missing node as empty (design 3.3).
    if (top_code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(top_code, root);

    for (const String & table_uuid : top)
    {
        if (isSnapshotServiceNode(table_uuid))
            continue;
        if (!isValidTableUUIDString(table_uuid))
        {
            LOG_WARNING(log, "Unknown child '{}' under {} (not a table UUID); not counted", table_uuid, root);
            continue;
        }
        const UUID uuid = parse<UUID>(table_uuid);

        const String table_root = root + "/" + table_uuid;
        Strings parts;
        const auto parts_code = zookeeper->tryGetChildren(table_root, parts);
        if (parts_code == Coordination::Error::ZNONODE)
            continue;
        if (parts_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(parts_code, table_root);

        for (const String & part : parts)
        {
            const String parent_path = table_root + "/" + part;
            Strings children;
            const auto children_code = zookeeper->tryGetChildren(parent_path, children);
            if (children_code == Coordination::Error::ZNONODE)
                continue;
            if (children_code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(children_code, parent_path);
            if (children.empty())
                continue;   /// A transient empty parent (design 4.6/4.8).

            /// Two passes (agy P1.10): first the id legality of every child (any unknown child degrades the whole part and
            /// emits no row), only then the record parsing (a bad record or a size disagreement is a whole-query error).
            /// The holders of mounted tables are not snapshots: they are not counted, and a malformed one is an unknown child.
            bool degraded = false;
            Strings snapshot_ids;
            for (const String & child : children)
            {
                if (isValidSnapshotId(child))
                {
                    snapshot_ids.push_back(child);
                    continue;
                }
                if (tryGetMountIdFromHolderName(child))
                {
                    String data;
                    if (!zookeeper->tryGet(parent_path + "/" + child, data) || tryParseSnapshotMountHolder(child, data))
                        continue;
                }
                degraded = true;
                LOG_WARNING(log, "Unknown child '{}' under {}; the part is not counted", child, parent_path);
                break;
            }
            if (degraded)
                continue;

            UInt64 valid_count = 0;
            std::optional<SnapshotLockRecord> sizes;
            for (const String & sid : snapshot_ids)
            {
                String data;
                Coordination::Stat stat;
                if (!zookeeper->tryGet(parent_path + "/" + sid, data, &stat))
                    continue;   /// Removed concurrently.

                const auto record = tryParseSnapshotLockRecord(data);
                if (!record)
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "The snapshot lock '{}' does not hold a valid SnapshotLockRecord", parent_path + "/" + sid);

                /// All the valid children of one part must agree on the sizes: an immutable part has one size. A disagreement
                /// is corrupt data, not something to display partially.
                if (sizes && (sizes->data_compressed_bytes != record->data_compressed_bytes
                              || sizes->data_uncompressed_bytes != record->data_uncompressed_bytes))
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "The snapshot locks under {} disagree on the part sizes", parent_path);

                if (!sizes)
                    sizes = record;
                ++valid_count;
            }

            /// A part whose every child was removed concurrently produces no row.
            if (!sizes)
                continue;

            size_t i = 0;
            res_columns[i++]->insert(part);
            res_columns[i++]->insert(uuid);
            res_columns[i++]->insert(sizes->data_compressed_bytes);
            res_columns[i++]->insert(sizes->data_uncompressed_bytes);
            res_columns[i++]->insert(valid_count);
        }
    }
}

}

#endif
