#pragma once

#include <Backups/SnapshotCommon.h>
#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>
#include <optional>
#include <vector>

namespace DB
{

/// The cleanup of what the tables that mount a lightweight snapshot leave in Keeper (6c design 5.6), shared by both forms of
/// UNLOCK SNAPSHOT and the dead-lock reclaimer. It removes only pins, holders and empty lock parents, never a node of a table.
///
/// The decisions are made on separate reads, so none of them is trusted by itself: every removal is one multi that also checks
/// everything the decision relied on. A Keeper error is never taken for "the node does not exist": it is thrown.

/// The nodes of the table named by a pin, as they were read.
struct SnapshotMountTableState
{
    struct Node
    {
        int64_t czxid = 0;
        int32_t version = 0;
        int32_t cversion = 0;
    };

    struct Replica
    {
        String name;
        std::optional<Node> host;
        /// `host` is empty and there is no `is_active`.
        bool never_activated = false;
        String creator_info;
    };

    std::optional<Node> table;
    std::optional<Node> mount;
    /// nullopt also when the data of `snapshot_mount` is malformed.
    std::optional<SnapshotMountSourceInfo> source_info;
    /// The nodes below are read only when `source_info` has the `mount_id` of the pin.
    std::optional<Node> dropped;
    bool drop_lock_exists = false;
    std::optional<Node> replicas_node;
    std::vector<Replica> replicas;
    bool creating_exists = false;
    bool ready_exists = false;
    String path_on_disk;
};

/// What a pin is (6c design 5.6.2). The first six are stale: the table cannot be read any more, now or later.
enum class SnapshotMountPinState : UInt8
{
    TableRemoved,       /// 1: the table does not exist.
    NotMountedTable,    /// 2: the table is almost removed, or it is another, ordinary table at the same path.
    ReplacedByNewMount, /// 3: another mounted table was created at the same path later.
    DropInterrupted,    /// 4: the last replica was removed, and nobody continues the DROP.
    NoReplicas,         /// 5: the last replica was removed, `dropped` was not created.
    NeverActivated,     /// 6: the creation stopped before the first activation of any replica, and no data was published.

    BeingDropped,       /// A DROP is running and will remove the pin itself.
    Contradiction,      /// `mount_id` and the czxids disagree: must not happen, nothing is removed.
    Valid,              /// Everything else, including what is not understood.
};

/// All nodes created by the multi that creates a mounted table have the same czxid. This is how ClickHouse Keeper works, not a
/// promise of the protocol, so it is only a second condition next to `mount_id`: if it did not hold, nothing would be removed.
SnapshotMountPinState computeSnapshotMountPinState(
    const String & snapshot_id, const String & mount_id, int64_t pin_czxid, const SnapshotMountTableState & state);

enum class SnapshotPinKind : UInt8
{
    Mount,       /// The pin of a mounted table.
    Backup,      /// The holder of a running BACKUP FROM SNAPSHOT (6d design 4.5). It is ephemeral, nobody else removes it.
    Unknown,
};

/// A pin that was not removed.
struct RemainingSnapshotMountPin
{
    SnapshotPinKind kind = SnapshotPinKind::Mount;
    String mount_id;                      /// The name of the node.
    std::optional<SnapshotMountPin> pin;  /// nullopt unless `kind` is Mount.
    /// It is expected to disappear or to change soon.
    bool transient = false;
    String description;                   /// For an error message.
};

/// The commit point of a snapshot, as of one listing of its pins in which nothing was removed.
struct SnapshotMountPins
{
    bool committed = false;
    int32_t version = 0;
    int32_t cversion = 0;
    int64_t czxid = 0;
    std::vector<RemainingSnapshotMountPin> remaining;
};

/// Lists the pins of a snapshot, reads and judges each of them from scratch and removes the stale ones.
SnapshotMountPins removeStaleSnapshotMountPins(const zkutil::ZooKeeperPtr & zookeeper, const String & snapshot_id, const LoggerPtr & log);

enum class SnapshotMountHolderRemoval : UInt8
{
    Removed,     /// Including a concurrent removal.
    Kept,        /// Its pin or its guard exists, or the node was changed.
    FenceFailed, /// One of the requests of `fence` failed.
};

/// Removes a holder if neither the pin nor the guard of its mount exists (6c design 5.6.6). The pin replaces the guard atomically,
/// so there is no moment without both of them while the table is being created. `fence` are additional checks of the caller.
SnapshotMountHolderRemoval removeOrphanSnapshotMountHolder(
    const zkutil::ZooKeeperPtr & zookeeper, const String & holder_path, const SnapshotMountHolder & holder, int32_t holder_version,
    const Coordination::Requests & fence = {});

/// The requests of the mounts are committed in batches of about this size: half of what one request may have.
size_t getSnapshotMountBatchBytes(const zkutil::ZooKeeper & zookeeper);
/// The estimate of one request in a batch, with the rest of it that is not the path and the data.
inline size_t estimateSnapshotMountRequestBytes(size_t path_and_data_bytes) { return std::max<size_t>(256, path_and_data_bytes + 64); }

/// Removes all holders of one mount under the lock tree of its source table, and the lock parents this leaves empty. For the DROP
/// of the mounted table and for a creation that failed; as for everybody, only if neither the pin nor the guard exists.
/// It looks for the holders in the lock tree: the parts of a table whose data was not published are not in its `parts`.
/// `credentials` are additional checks of the caller, in every removal of a holder. Returns false if one of them failed: nothing more
/// was removed then.
bool removeSnapshotMountHolders(
    const zkutil::ZooKeeperPtr & zookeeper, const String & source_table_uuid, const SnapshotMountHolder & mount, const LoggerPtr & log,
    const Coordination::Requests & credentials = {});

/// A child of a lock parent `{table_uuid}/{part}`: a snapshot lock, or a holder of a mount.
struct SnapshotLockChild
{
    String name;
    int32_t version = 0;
    std::optional<SnapshotMountHolder> holder;
};

/// Reads all `children` of a lock parent. nullopt if any of them is unknown or malformed: such a parent is left alone as a whole.
std::optional<std::vector<SnapshotLockChild>> readSnapshotLockChildren(
    const zkutil::ZooKeeperPtr & zookeeper, const String & parent_path, const Strings & children);

/// Removes a lock parent if it is empty, and then the `{table_uuid}` directory if it is empty.
void removeEmptySnapshotLockParent(const zkutil::ZooKeeperPtr & zookeeper, const String & parent_path, const String & table_root);

}
