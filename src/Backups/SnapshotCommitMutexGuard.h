#pragma once

#include <Common/ZooKeeper/EphemeralNodeGuard.h>

#include <functional>
#include <memory>
#include <optional>


namespace DB
{

/// `/clickhouse/snapshot/commit_mutex`, held by a snapshot commit or by a removal of a table (design 4.7; G23 design 5.5). Both check
/// their instance of it in the multi that decides, so exactly one of them goes first: the removal sees the locks of the snapshot, or
/// the snapshot sees `dropped` when it revalidates its locks.
class SnapshotCommitMutexGuard final : public zkutil::EphemeralNodeGuard
{
public:
    using EphemeralNodeGuard::EphemeralNodeGuard;

    /// A table is dropped by background tasks, which must not be blocked by one table (G23 design 5.5). DROP TABLE is not lost, it is
    /// tried again later (DatabaseCatalog::dropTableDataTask).
    static constexpr UInt64 MAX_WAIT_MS_OF_DROP = 30'000;

    /// Creates `/clickhouse/snapshot` if it is not there: a table is dropped where no snapshot was ever made. Waits for the current
    /// holder at most `max_wait_ms` (nullopt: until `is_cancelled`), then throws TIMEOUT_EXCEEDED.
    static std::unique_ptr<SnapshotCommitMutexGuard> acquire(
        const zkutil::ZooKeeperPtr & keeper, std::optional<UInt64> max_wait_ms, const std::function<bool()> & is_cancelled);
};

}
