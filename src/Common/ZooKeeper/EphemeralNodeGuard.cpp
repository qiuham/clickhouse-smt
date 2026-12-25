#include <Common/ZooKeeper/EphemeralNodeGuard.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>


namespace zkutil
{

Coordination::RequestPtr makeCheckInstanceRequest(const String & path, int64_t czxid, int32_t version, int64_t ephemeral_owner)
{
    Coordination::Stat stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
    stat.czxid = czxid;
    stat.version = version;
    stat.ephemeralOwner = ephemeral_owner;
    return makeCheckRequest(path, -1, /*not_exists=*/ false, stat);
}

EphemeralNodeGuard::EphemeralNodeGuard(ZooKeeperPtr zookeeper_, String path_, int64_t czxid_)
    : zookeeper(std::move(zookeeper_))
    , path(std::move(path_))
    , czxid(czxid_)
    , owner(zookeeper->getClientID())
{
}

EphemeralNodeGuard::~EphemeralNodeGuard()
{
    release();
}

void EphemeralNodeGuard::addCreateRequests(Coordination::Requests & ops, const String & path)
{
    ops.emplace_back(makeCreateRequest(path, "", CreateMode::Ephemeral));
    ops.emplace_back(makeSetRequest(path, "", -1));
}

int64_t EphemeralNodeGuard::getCreatedCzxid(const Coordination::Responses & responses, size_t create_idx)
{
    return dynamic_cast<const Coordination::SetResponse &>(*responses.at(create_idx + 1)).stat.czxid;
}

std::optional<int64_t> EphemeralNodeGuard::tryCreateNode(const ZooKeeperPtr & zookeeper, const String & path, Coordination::Error & code)
{
    Coordination::Requests ops;
    Coordination::Responses responses;
    addCreateRequests(ops, path);
    code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    if (code == Coordination::Error::ZOK)
        return getCreatedCzxid(responses, 0);
    if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZNONODE)
        return std::nullopt;
    throw KeeperException::fromPath(code, path);
}

Coordination::RequestPtr EphemeralNodeGuard::makeCheckRequest() const
{
    return makeCheckInstanceRequest(path, czxid, /*version=*/ -1, owner);
}

bool EphemeralNodeGuard::release() noexcept
{
    constexpr size_t max_attempts = 3;
    constexpr UInt64 retry_delay_ms = 100;
    for (size_t attempt = 1; attached && attempt <= max_attempts; ++attempt)
    {
        try
        {
            if (attempt > 1)
                sleepForMilliseconds(retry_delay_ms);
            if (zookeeper->expired())
            {
                attached = false;
                LOG_DEBUG(getLogger("EphemeralNodeGuard"), "Node {} is not removed, it goes away with its session", path);
                break;
            }
            Coordination::Requests ops{makeCheckRequest(), makeRemoveRequest(path, -1)};
            Coordination::Responses responses;
            const auto code = zookeeper->tryMulti(ops, responses);
            /// ZNONODE, ZBADVERSION: also the case if it was removed by an attempt whose answer was lost.
            if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
            {
                attached = false;
                if (code != Coordination::Error::ZOK)
                    LOG_DEBUG(getLogger("EphemeralNodeGuard"), "Node {} is not this instance any more ({})", path, code);
                break;
            }
            LOG_WARNING(getLogger("EphemeralNodeGuard"), "Cannot remove node {} (attempt {} of {}): {}", path, attempt, max_attempts, code);
        }
        catch (...)
        {
            DB::tryLogCurrentException("EphemeralNodeGuard", "Cannot remove node " + path);
        }
    }
    return !attached;
}

}
