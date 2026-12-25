#include <Storages/SharedMergeTree/SharedMergeTreeInstance.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>

#include <charconv>
#include <filesystem>

#include <fmt/format.h>

namespace fs = std::filesystem;


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_DROPPED;
    extern const int TABLE_IS_READ_ONLY;
}

namespace
{

/// `path_on_disk` has a trailing slash.
bool isSafePathOnDisk(String path)
{
    if (path.ends_with('/'))
        path.pop_back();
    return isSafeSnapshotMountDiskPath(path);
}

bool isDiskIdentityValid(const SnapshotMountSourceInfo & disk)
{
    return !disk.metadata_type.empty() && !disk.metadata_zookeeper_name.empty()
        && isSafeSnapshotMountKeeperPath(disk.metadata_zookeeper_path) && !disk.object_storage_type.empty()
        && !disk.objects_namespace.empty();
}

/// The six values beginning at `begin`.
SnapshotMountSourceInfo takeDiskIdentity(std::vector<String> & values, size_t begin)
{
    SnapshotMountSourceInfo disk;
    disk.metadata_type = std::move(values[begin]);
    disk.metadata_zookeeper_name = std::move(values[begin + 1]);
    disk.metadata_zookeeper_path = std::move(values[begin + 2]);
    disk.object_storage_type = std::move(values[begin + 3]);
    disk.objects_namespace = std::move(values[begin + 4]);
    disk.endpoint = std::move(values[begin + 5]);
    return disk;
}

}

String serializeInstanceCzxid(std::optional<int64_t> czxid)
{
    return czxid ? std::to_string(*czxid) : String(INSTANCE_CZXID_SELF);
}

bool tryParseInstanceCzxid(std::string_view text, std::optional<int64_t> & czxid)
{
    if (text == INSTANCE_CZXID_SELF)
    {
        czxid.reset();
        return true;
    }
    int64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size() || value <= 0)
        return false;
    czxid = value;
    return true;
}

String serializeCatalogOwner(const SharedMergeTreeCatalogOwner & owner)
{
    return serializeSnapshotMountRecord({
        {"catalog_uuid", owner.catalog_uuid},
        {"table_uuid", owner.table_uuid},
        {"path_on_disk", owner.path_on_disk},
        {"metadata_type", owner.disk.metadata_type},
        {"metadata_zookeeper_name", owner.disk.metadata_zookeeper_name},
        {"metadata_zookeeper_path", owner.disk.metadata_zookeeper_path},
        {"object_storage_type", owner.disk.object_storage_type},
        {"objects_namespace", owner.disk.objects_namespace},
        {"endpoint", owner.disk.endpoint}});
}

std::optional<SharedMergeTreeCatalogOwner> tryParseCatalogOwner(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {
        "catalog_uuid", "table_uuid", "path_on_disk", "metadata_type", "metadata_zookeeper_name", "metadata_zookeeper_path",
        "object_storage_type", "objects_namespace", "endpoint"});
    if (!values)
        return std::nullopt;

    SharedMergeTreeCatalogOwner owner;
    owner.catalog_uuid = std::move((*values)[0]);
    owner.table_uuid = std::move((*values)[1]);
    owner.path_on_disk = std::move((*values)[2]);
    owner.disk = takeDiskIdentity(*values, 3);
    if (!isCanonicalUUIDString(owner.catalog_uuid) || !isCanonicalUUIDString(owner.table_uuid) || !isSafePathOnDisk(owner.path_on_disk)
        || !isDiskIdentityValid(owner.disk))
        return std::nullopt;
    return owner;
}

String serializeSharedMergeTreeInstance(const SharedMergeTreeInstance & instance)
{
    const String root_czxid = serializeInstanceCzxid(instance.root_czxid);
    return serializeSnapshotMountRecord({
        {"zookeeper_path", instance.zookeeper_path},
        {"path_on_disk", instance.path_on_disk},
        {"metadata_type", instance.disk.metadata_type},
        {"metadata_zookeeper_name", instance.disk.metadata_zookeeper_name},
        {"metadata_zookeeper_path", instance.disk.metadata_zookeeper_path},
        {"object_storage_type", instance.disk.object_storage_type},
        {"objects_namespace", instance.disk.objects_namespace},
        {"endpoint", instance.disk.endpoint},
        {"root_czxid", root_czxid}});
}

std::optional<SharedMergeTreeInstance> tryParseSharedMergeTreeInstance(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {
        "zookeeper_path", "path_on_disk", "metadata_type", "metadata_zookeeper_name", "metadata_zookeeper_path",
        "object_storage_type", "objects_namespace", "endpoint", "root_czxid"});
    if (!values)
        return std::nullopt;

    SharedMergeTreeInstance instance;
    instance.zookeeper_path = std::move((*values)[0]);
    instance.path_on_disk = std::move((*values)[1]);
    instance.disk = takeDiskIdentity(*values, 2);
    if (!tryParseInstanceCzxid((*values)[8], instance.root_czxid))
        return std::nullopt;
    if (!isSafeSnapshotMountKeeperPath(instance.zookeeper_path) || !isSafePathOnDisk(instance.path_on_disk)
        || !isDiskIdentityValid(instance.disk))
        return std::nullopt;
    return instance;
}

SharedMergeTreeRootNodes readSharedMergeTreeRootNodes(const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path)
{
    const fs::path table_path = zookeeper_path;
    const Strings paths{
        zookeeper_path, table_path / "replicas", table_path / "dropped", table_path / "path_on_disk", table_path / CATALOG_OWNER_TABLE_NODE};
    auto responses = zookeeper->tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
        if (responses[i].error != Coordination::Error::ZOK && responses[i].error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
    auto exists = [&](size_t i) { return responses[i].error == Coordination::Error::ZOK; };

    SharedMergeTreeRootNodes nodes;
    if (exists(0))
        nodes.root_czxid = responses[0].stat.czxid;
    nodes.has_replicas = exists(1);
    nodes.is_dropped = exists(2);
    if (nodes.is_dropped)
        nodes.dropped_data = responses[2].data;
    if (exists(3))
        nodes.path_on_disk = responses[3].data;
    if (exists(4))
        nodes.catalog_owner = responses[4].data;
    return nodes;
}

std::optional<String> findSharedMergeTreeInstanceProblem(
    const SharedMergeTreeRootNodes & nodes, const SharedMergeTreeInstance & instance, const SharedMergeTreeCatalogOwner & owner)
{
    if (!instance.root_czxid)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The czxid of the instance of table {} is not resolved", instance.zookeeper_path);
    if (!nodes.root_czxid)
        return "it does not exist";
    if (*nodes.root_czxid != *instance.root_czxid)
        return fmt::format("it was created again (czxid {}, expected {})", *nodes.root_czxid, *instance.root_czxid);
    if (!nodes.catalog_owner)
        return "it does not belong to a Shared Catalog";
    const auto actual = tryParseCatalogOwner(*nodes.catalog_owner);
    if (!actual)
        return fmt::format("its node `{}` is malformed", CATALOG_OWNER_TABLE_NODE);
    if (actual->catalog_uuid != owner.catalog_uuid || actual->table_uuid != owner.table_uuid)
        return fmt::format("it belongs to table {} of catalog {}", actual->table_uuid, actual->catalog_uuid);
    if (!nodes.path_on_disk || *nodes.path_on_disk != instance.path_on_disk || actual->path_on_disk != instance.path_on_disk)
        return fmt::format("its directory is {}, expected {}", nodes.path_on_disk.value_or("unknown"), instance.path_on_disk);
    if (const auto difference = findSnapshotMountDiskDifference(actual->disk, instance.disk); !difference.empty())
        return fmt::format("it is on another disk: the {} is different", difference);
    return std::nullopt;
}

int64_t openExistingTable(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeInstance & instance, const SharedMergeTreeCatalogOwner & owner)
{
    const auto nodes = readSharedMergeTreeRootNodes(zookeeper, instance.zookeeper_path);
    if (const auto problem = findSharedMergeTreeInstanceProblem(nodes, instance, owner))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table {} in Keeper cannot be opened: {}", instance.zookeeper_path, *problem);
    if (nodes.is_dropped)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} in Keeper is being dropped", instance.zookeeper_path);
    return *nodes.root_czxid;
}

}
