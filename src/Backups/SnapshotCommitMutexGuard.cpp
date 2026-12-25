#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/SnapshotCommitMutexGuard.h>

#include <Backups/SnapshotCommon.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <base/sleep.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{
constexpr UInt64 POLL_MS = 10;
}

std::unique_ptr<SnapshotCommitMutexGuard> SnapshotCommitMutexGuard::acquire(
    const zkutil::ZooKeeperPtr & keeper, std::optional<UInt64> max_wait_ms, const std::function<bool()> & is_cancelled)
{
    const String root(SNAPSHOT_ROOT_PATH);
    const auto root_code = keeper->tryCreate(root, "", zkutil::CreateMode::Persistent);
    if (root_code != Coordination::Error::ZOK && root_code != Coordination::Error::ZNODEEXISTS)
        throw zkutil::KeeperException::fromPath(root_code, root);

    const String mutex_path = root + "/" + String(SNAPSHOT_COMMIT_MUTEX_NAME);
    const Stopwatch watch;
    while (true)
    {
        if (is_cancelled && is_cancelled())
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Cancelled while waiting for the snapshot commit mutex");
        if (keeper->expired())
            throw Exception(ErrorCodes::ABORTED, "The Keeper session expired while waiting for the snapshot commit mutex. You can retry this error");

        auto code = Coordination::Error::ZOK;
        if (const auto czxid = tryCreateNode(keeper, mutex_path, code))
            return std::make_unique<SnapshotCommitMutexGuard>(keeper, mutex_path, *czxid);
        if (code != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException::fromPath(code, mutex_path);

        if (max_wait_ms && watch.elapsedMilliseconds() >= *max_wait_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "The snapshot commit mutex {} is held by another operation for more than {} seconds. You can retry this error",
                mutex_path, *max_wait_ms / 1000);
        sleepForMilliseconds(POLL_MS);
    }
}

}

#endif
