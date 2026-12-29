#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/MaterializedView/SharedCatalogRefresh.h>

#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <algorithm>
#include <optional>

#include <fmt/ranges.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
}

namespace
{

constexpr UInt64 MIN_RETRY_DELAY_MS = 100;
constexpr UInt64 MAX_RETRY_DELAY_MS = 5000;
constexpr double WARN_PERIOD_SECONDS = 60;

void checkCancelled(const RefreshCoordinationRemoval & removal)
{
    if (removal.is_cancelled && removal.is_cancelled())
        throw Exception(ErrorCodes::ABORTED,
            "The removal of the coordination root {} was interrupted, it will be continued later", removal.coordination_path);
}

/// Everything under the root, children before their parents. The replicas are the only ones that have a parent below the root. nullopt if there is
/// no root.
std::optional<Strings> listNodes(const RefreshCoordinationRemoval & removal)
{
    Strings children;
    const auto code = removal.zookeeper->tryGetChildren(removal.coordination_path, children);
    if (code == Coordination::Error::ZNONODE)
        return std::nullopt;
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, removal.coordination_path);

    Strings nodes;
    for (const auto & child : children)
    {
        const String path = removal.coordination_path + "/" + child;
        Strings grandchildren;
        const auto child_code = removal.zookeeper->tryGetChildren(path, grandchildren);
        if (child_code == Coordination::Error::ZNONODE)
            continue;
        if (child_code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(child_code, path);
        for (const auto & grandchild : grandchildren)
            nodes.push_back(path + "/" + grandchild);
        nodes.push_back(path);
    }
    return nodes;
}

enum class Step : UInt8 { Done, Conflict, RightLost };

/// `removals` are after the checks, and `others` after them.
Step send(const RefreshCoordinationRemoval & removal, const Coordination::Requests & removals, const Coordination::Requests & others)
{
    Coordination::Requests ops = removal.checks;
    ops.insert(ops.end(), removals.begin(), removals.end());
    ops.insert(ops.end(), others.begin(), others.end());
    Coordination::Responses responses;
    const auto code = removal.zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    if (code == Coordination::Error::ZOK)
        return Step::Done;

    const size_t failed = zkutil::getFailedOpIndex(code, responses);
    const bool is_removal = failed >= removal.checks.size() && failed < removal.checks.size() + removals.size();
    if (is_removal && (code == Coordination::Error::ZNOTEMPTY || code == Coordination::Error::ZNONODE))
        return Step::Conflict;
    if (is_removal)
        zkutil::KeeperMultiException::check(code, ops, responses);
    LOG_WARNING(removal.log, "This server has no right to remove the coordination root {} any more ({}), stopping", removal.coordination_path, code);
    return Step::RightLost;
}

}

bool removeRefreshCoordination(const RefreshCoordinationRemoval & removal)
{
    UInt64 retry_delay_ms = MIN_RETRY_DELAY_MS;
    Stopwatch watch;
    while (true)
    {
        checkCancelled(removal);
        const auto nodes = listNodes(removal);
        if (!nodes)
        {
            LOG_WARNING(removal.log, "The coordination root {} was removed by another server meanwhile", removal.coordination_path);
            return false;
        }

        auto step = Step::Done;
        for (size_t begin = 0; begin < nodes->size() && step == Step::Done; begin += zkutil::MULTI_BATCH_SIZE)
        {
            checkCancelled(removal);
            Coordination::Requests removals;
            for (size_t i = begin; i < std::min(nodes->size(), begin + zkutil::MULTI_BATCH_SIZE); ++i)
                removals.push_back(zkutil::makeRemoveRequest((*nodes)[i], -1));
            step = send(removal, removals, {});
        }
        if (step == Step::Done)
        {
            step = send(removal, {zkutil::makeRemoveRequest(removal.coordination_path, -1)}, removal.final_requests);
            if (step == Step::Done)
                return true;
        }
        if (step == Step::RightLost)
            return false;

        if (watch.elapsedSeconds() >= WARN_PERIOD_SECONDS)
        {
            watch.restart();
            LOG_WARNING(removal.log, "The removal of the coordination root {} does not finish, somebody creates nodes in it. Last seen: {}",
                removal.coordination_path, fmt::join(*nodes, ", "));
        }
        for (UInt64 slept = 0; slept < retry_delay_ms; slept += MIN_RETRY_DELAY_MS)
        {
            checkCancelled(removal);
            sleepForMilliseconds(MIN_RETRY_DELAY_MS);
        }
        retry_delay_ms = std::min(retry_delay_ms * 2, MAX_RETRY_DELAY_MS);
    }
}

}

#endif
