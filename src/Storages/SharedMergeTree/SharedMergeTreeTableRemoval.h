#pragma once

#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/IDisk.h>
#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/EphemeralNodeGuard.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <functional>
#include <utility>
#include <vector>


namespace DB
{

/// The right to remove a table (G23 design 5.5, 5.6). Every request of the removal carries `checks`, so a server that has lost the right
/// can remove nothing more, not even by a request that arrives late.
struct SharedMergeTreeRemovalCredentials
{
    ///
    /// They are fixed when the right is taken: the czxid of the lock is the epoch of the removal. Whoever takes the lock again, also this
    /// session, gets another czxid, and all requests of the previous removal fail from then on, wherever they still are.
    Coordination::Requests checks;
    /// Added to the last multi, the one that removes the root: what has to happen exactly when the table is removed completely.
    Coordination::Requests final_requests;
};

struct SharedMergeTreeRemoval
{
    zkutil::ZooKeeperPtr zookeeper;
    String zookeeper_path;
    /// The disk with the directory of the table.
    DiskPtr disk;
    /// The caller has proved that it is the directory of this very table and that it is on `disk`. `{table}/path_on_disk` must still name
    /// it, otherwise nothing is removed. Required: without the proof nothing is removed either.
    String expected_path_on_disk;
    SharedMergeTreeRemovalCredentials credentials;
    std::function<bool()> is_cancelled;
    LoggerPtr log;
};

/** Removes everything of a table for which `{table}/dropped` exists, without an object of the table:
  *
  *   1. the pin and the holders of a table that mounts a snapshot, while `snapshot_mount` says what they are;
  *   2. `replicas`;
  *   3. the other nodes except `path_on_disk`, `catalog_owner` and `dropped`;
  *   4. the directory on the shared disk, which `path_on_disk` names;
  *   5. one multi: `path_on_disk`, `catalog_owner`, `dropped` and the root, with `final_requests`.
  *
  * What is needed to continue goes last, so it can be stopped anywhere and called again. Returns false if the credentials are not valid
  * any more: nothing was removed after that, and the caller must not try again with them. Keeper errors and a cancellation are thrown.
  */
bool removeSharedTable(const SharedMergeTreeRemoval & removal);

/// removeSharedTable with the credentials of Atomic and Replicated databases: the instance of the root and the own `{table}/dropped/lock`,
/// which goes together with the root.
bool removeSharedTableUnderDropLock(
    const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, int64_t root_czxid, zkutil::EphemeralNodeGuard & drop_lock,
    const DiskPtr & disk, const String & expected_path_on_disk, const std::function<bool()> & is_cancelled, const LoggerPtr & log);

/// Takes `dropped/lock` of a table without replicas in an Atomic or a Replicated database and removes what is left of it, without an
/// object of the table. Its directory is proved from the nodes of the table and must be on `disk`; throws and removes nothing if it cannot
/// be. Returns false if the removal has to be tried again, true also if another replica does it.
bool removeLeftoversOfDroppedTable(
    const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, int64_t root_czxid, const DiskPtr & disk,
    const std::function<bool()> & is_cancelled, const LoggerPtr & log);

/// Step 1 (SharedMergeTreeSnapshotMount.cpp). Returns false if one of `checks` failed. Throws if `snapshot_mount`
/// is malformed: nothing is removed then.
bool removeSnapshotMountPinAndHolders(
    const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, const Coordination::Requests & checks, const LoggerPtr & log);

/// The number of files whose removal surely fits one multi, by `max_request_size`: a check, a removal and a queue entry per file.
/// At most `max_files`, at least 1.
size_t getDiskRemovalBatchSize(const zkutil::ZooKeeper & zookeeper, size_t path_bytes, size_t max_files);

/// Removes files and directories of the shared disk, listed children first (listSubtreePostOrder), by one transaction per batch. A batch
/// that is too big for a multi (ZBADARGUMENTS) is halved. Returns ZOK, or the outcome of the batch that was not, or may not have been,
/// applied; the batches after it are not sent.
MetaInKeeperCommitOutcome removeDiskEntriesInBatches(
    IMetadataStorage & metadata, const std::vector<std::pair<String, bool>> & entries, size_t batch_size,
    const std::function<MetaInKeeperCommitOutcome(const MetadataTransactionPtr &)> & send);

}
