#include <Storages/SharedMergeTree/SharedMergeTreeUnfinishedDrops.h>

#include <Storages/SharedMergeTree/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInstance.h>
#include <Storages/SharedMergeTree/SharedMergeTreeTableRemoval.h>
#include <Disks/DiskObjectStorage/MetadataStorages/getKeeperMetadataStorage.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>

#include <algorithm>
#include <filesystem>
#include <optional>

namespace fs = std::filesystem;


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

std::optional<SharedMergeTreeUnfinishedDrop> tryReadUnfinishedDrop(const zkutil::ZooKeeperPtr & zookeeper, const String & path)
{
    const auto nodes = readSharedMergeTreeRootNodes(zookeeper, path);
    /// A ReplicatedMergeTree has `dropped` too, but not `path_on_disk`, which is removed only together with the root.
    if (!nodes.root_czxid || !nodes.is_dropped || nodes.has_replicas || nodes.catalog_owner || !nodes.path_on_disk
        || zookeeper->exists(fs::path(path) / "dropped" / "lock"))
        return std::nullopt;
    return SharedMergeTreeUnfinishedDrop{
        .zookeeper_path = path,
        .root_czxid = *nodes.root_czxid,
        .path_on_disk = *nodes.path_on_disk,
        .disk_zookeeper_path = nodes.dropped_data};
}

}

std::vector<SharedMergeTreeUnfinishedDrop> findSharedMergeTreeUnfinishedDrops(const zkutil::ZooKeeperPtr & zookeeper, const String & root)
{
    std::vector<SharedMergeTreeUnfinishedDrop> result;
    Strings level{root};
    while (!level.empty())
    {
        Strings next;
        const size_t batch = multiReadBatch(*zookeeper, level);
        for (size_t begin = 0; begin < level.size(); begin += batch)
        {
            const Strings page(level.begin() + begin, level.begin() + std::min(level.size(), begin + batch));
            auto lists = zookeeper->tryGetChildren(page);
            for (size_t i = 0; i < page.size(); ++i)
            {
                if (lists[i].error == Coordination::Error::ZNONODE)
                    continue;
                if (lists[i].error != Coordination::Error::ZOK)
                    throw zkutil::KeeperException::fromPath(lists[i].error, page[i]);
                const auto & children = lists[i].names;
                auto has = [&](std::string_view name) { return std::ranges::find(children, name) != children.end(); };
                if (has("dropped"))
                {
                    if (auto drop = tryReadUnfinishedDrop(zookeeper, page[i]))
                        result.push_back(std::move(*drop));
                }
                else if (!has("replicas"))
                {
                    for (const auto & child : children)
                        next.push_back(fs::path(page[i]) / child);
                }
            }
        }
        level = std::move(next);
    }
    std::ranges::sort(result, {}, &SharedMergeTreeUnfinishedDrop::zookeeper_path);
    return result;
}

bool finishSharedMergeTreeDrop(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeUnfinishedDrop & drop, const std::vector<DiskPtr> & disks, const LoggerPtr & log)
{
    DiskPtr disk;
    for (const auto & candidate : disks)
    {
        const auto * metadata = getKeeperMetadataStorage(candidate);
        if (!metadata)
            continue;
        /// removeLeftoversOfDroppedTable verifies it again.
        const bool has_directory = drop.disk_zookeeper_path.empty()
            ? zookeeper->exists(metadata->keeperPath(drop.path_on_disk)) : metadata->getZooKeeperPath() == drop.disk_zookeeper_path;
        if (has_directory)
        {
            disk = candidate;
            break;
        }
    }
    if (!disk)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The removal of table {} cannot be finished: no disk in the configuration has its directory {} (the disk is at '{}' in Keeper)",
            drop.zookeeper_path, drop.path_on_disk, drop.disk_zookeeper_path);

    removeLeftoversOfDroppedTable(zookeeper, drop.zookeeper_path, drop.root_czxid, disk, /*is_cancelled=*/ {}, log);
    /// It may have been left to another server, or the path may have a new table already.
    Coordination::Stat stat;
    return !zookeeper->exists(drop.zookeeper_path, &stat) || stat.czxid != drop.root_czxid;
}

}
