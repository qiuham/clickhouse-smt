#pragma once

#include <Disks/IDisk.h>
#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <vector>


namespace DB
{

/// A table of an Atomic or a Replicated database whose removal has begun and has no server that does it: `{table}/dropped` exists, its
/// `lock` does not (G23 design 5.12).
struct SharedMergeTreeUnfinishedDrop
{
    String zookeeper_path;
    int64_t root_czxid = 0;
    String path_on_disk;
    /// The root in Keeper of the disk with the directory; empty if it was dropped by an old version.
    String disk_zookeeper_path;
};

/// Looks for them under `root`. Does not look inside of the tables. The tables of the Shared Catalog are not returned: it finishes their
/// removal itself.
std::vector<SharedMergeTreeUnfinishedDrop> findSharedMergeTreeUnfinishedDrops(const zkutil::ZooKeeperPtr & zookeeper, const String & root);

/// Finishes the removal (removeLeftoversOfDroppedTable) with the one of `disks` that has the directory. Throws if there is no such disk.
/// Returns whether the table does not exist any more.
bool finishSharedMergeTreeDrop(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeUnfinishedDrop & drop, const std::vector<DiskPtr> & disks, const LoggerPtr & log);

}
