#include <Storages/SharedMergeTree/KeeperMultiRead.h>

#include <Core/ServerSettings.h>
#include <Interpreters/Context.h>

#include <algorithm>


namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsUInt64 keeper_multiread_batch_size;
}

namespace
{

template <typename Keeper>
std::vector<Coordination::GetResponse> tryGetInBatchesImpl(const Keeper & zookeeper, const Strings & paths, const ContextPtr & context)
{
    std::vector<Coordination::GetResponse> result;
    result.reserve(paths.size());
    size_t batch = context->getServerSettings()[ServerSetting::keeper_multiread_batch_size];
    if (batch == 0)
        batch = std::max<size_t>(1, paths.size());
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

std::vector<Coordination::GetResponse> tryGetInBatches(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths, const ContextPtr & context)
{
    return tryGetInBatchesImpl(zookeeper, paths, context);
}

std::vector<Coordination::GetResponse> tryGetInBatches(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const Strings & paths, const ContextPtr & context)
{
    return tryGetInBatchesImpl(zookeeper, paths, context);
}

}
