#pragma once

#include <Storages/SharedMergeTree/PartsKillerThread.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Core/Types.h>

#include <memory>
#include <optional>


namespace zkutil
{
class ZooKeeper;
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

class StorageSharedMergeTree;
struct CondemnedPartRecord;

/** Removes the parts of `{table}/condemned_parts` (PartsKillerThread, design 6.3) and of `{table}/snapshot_parts`
  * (SnapshotCleanerThread, design 6.4) from the shared disk.
  *
  * A record is taken by the ephemeral `{record}/lock` of this session. Every multi checks the record (the instance and the
  * version that were listed), the own lock (czxid and session), and the snapshot lock `/clickhouse/snapshot/{table uuid}/{part}`
  * (official path, docs); the last one removes the lock and the record (design 3.1). The files are removed by a transaction of
  * the metadata storage of the disk in the same multi, which puts the objects into the dead queue of the disk (its
  * BlobKillerThread removes them). The directory is removed only if it is the instance of the part: its czxid is not newer than
  * the record of the part (a directory created again under the same name, after FORGET, stays) [推断].
  * If one multi is too big (ZBADARGUMENTS), the files go in batches of half the size each time, every batch with the same checks
  * and the directory instance; a batch of one file that is still too big is an error and the record stays.
  */
class SharedMergeTreePartsRemover
{
public:
    explicit SharedMergeTreePartsRemover(StorageSharedMergeTree & storage_);

    /// The main thread of PartsKillerThread / SnapshotCleanerThread: reads the records, returns a job per part (for the pool).
    SharedMergeTreeServerThread::PartJobs collectCondemnedParts();
    SharedMergeTreeServerThread::PartJobs collectSnapshotParts();

private:
    enum class Kind : uint8_t { Condemned, Snapshot };
    enum class Result : uint8_t { Removed, MovedToSnapshot, Skipped, Failed };

    SharedMergeTreeServerThread::PartJobs collect(Kind kind);
    Result processPart(Kind kind, const zkutil::ZooKeeperPtr & zookeeper, const String & name, const Coordination::Stat & listed_stat,
        const String & value, const CondemnedPartRecord & record);
    /// Removes the files of the part directory (if it is the instance of the part) and, in the last multi, `common` (the checks
    /// and the removal of the lock and the record).
    Result removeDirectory(const zkutil::ZooKeeperPtr & zookeeper, const String & name, const CondemnedPartRecord & record,
        const Coordination::Requests & checks, const Coordination::Requests & removal);
    void releaseLock(const zkutil::ZooKeeperPtr & zookeeper, const String & lock_path, int64_t lock_czxid);

    StorageSharedMergeTree & storage;
    const LoggerPtr log;
};

}
