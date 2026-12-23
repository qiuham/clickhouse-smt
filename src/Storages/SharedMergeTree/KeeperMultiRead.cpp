#include <Storages/SharedMergeTree/KeeperMultiRead.h>

#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>

#include <algorithm>


namespace DB
{

namespace
{

template <typename KeeperPtr>
std::vector<Coordination::GetResponse> tryGetInBatchesImpl(const KeeperPtr & zookeeper, const Strings & paths, size_t batch)
{
    std::vector<Coordination::GetResponse> result;
    result.reserve(paths.size());
    for (size_t begin = 0; begin < paths.size(); begin += batch)
    {
        const Strings page(paths.begin() + begin, paths.begin() + std::min(paths.size(), begin + batch));
        auto nodes = zookeeper->tryGet(page);
        for (size_t i = 0; i < page.size(); ++i)
            result.push_back(nodes[i]);
    }
    return result;
}

}

size_t multiReadBatch(const zkutil::ZooKeeper & zookeeper, const Strings & paths)
{
    if (paths.empty())
        return 0;
    return KeeperBlobManager::multiReadBatch(zookeeper, paths.size(), std::ranges::max(paths, {}, &String::size).size());
}

std::vector<Coordination::GetResponse> tryGetInBatches(const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths)
{
    if (paths.empty())
        return {};
    return tryGetInBatchesImpl(zookeeper, paths, multiReadBatch(*zookeeper, paths));
}

std::vector<Coordination::GetResponse> tryGetInBatches(const ZooKeeperWithFaultInjectionPtr & zookeeper, const Strings & paths)
{
    if (paths.empty())
        return {};
    const auto keeper = zookeeper->getKeeper();
    const size_t batch = keeper ? multiReadBatch(*keeper, paths) : paths.size();
    return tryGetInBatchesImpl(zookeeper, paths, batch);
}

std::vector<Coordination::ExistsResponse> existsInBatches(const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths)
{
    if (paths.empty())
        return {};
    std::vector<Coordination::ExistsResponse> result;
    result.reserve(paths.size());
    const size_t batch = multiReadBatch(*zookeeper, paths);
    for (size_t begin = 0; begin < paths.size(); begin += batch)
    {
        const Strings page(paths.begin() + begin, paths.begin() + std::min(paths.size(), begin + batch));
        auto stats = zookeeper->exists(page);
        for (size_t i = 0; i < page.size(); ++i)
            result.push_back(stats[i]);
    }
    return result;
}

}
