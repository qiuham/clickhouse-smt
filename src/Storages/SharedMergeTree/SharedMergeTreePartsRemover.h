#pragma once

#include <Storages/SharedMergeTree/PartsKillerThread.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Core/Types.h>

#include <map>
#include <memory>
#include <mutex>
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

/** The records of `{table}/condemned_parts` this replica tried and could not remove (not understood, failed, locked by another
  * one). Kept in memory only (it lives on the table, not in Keeper), so a record that blocks every listing is still retried
  * fairly: the batch of a round is the fresh listing plus a rotation (about one in eight) of these, by the round they were last
  * tried in. Nothing is kept when this replica stops being responsible for the cleanup (read-only, not selected, shutting down).
  */
struct CondemnedLeftovers
{
    struct Record
    {
        UInt64 last_round = 0;
        bool broken = false;
    };
    mutable std::mutex mutex;
    UInt64 round = 0;
    std::map<String, Record> records;

    /// One round of collect(): the rotation of the leftovers uses this number.
    UInt64 beginRound();
    /// The names, least recently tried first (then by name).
    Strings leastRecentlyTried() const;
    bool contains(const String & name) const;
    /// Tried in this round, whatever comes of it (the ones known already: the fresh ones are added when they fail).
    void markTried(const Strings & names, UInt64 round_);
    /// The record could not be parsed this round. Returns whether it was not known broken before (the first discovery).
    bool setBroken(const String & name, UInt64 round_);
    /// The record parsed this round.
    void clearBroken(const String & name);
    /// The record parsed but was not removed (locked, failed, or the instance changed): keep it for another round.
    void keep(const String & name, UInt64 round_);
    /// Gone from Keeper, or removed.
    void remove(const String & name);
    /// How many of the kept records are not understood (the metric).
    size_t brokenCount() const;
    void clear();
};

/** Removes the parts of `{table}/condemned_parts` (PartsKillerThread, design 6.3) and of `{table}/snapshot_parts`
  * (SnapshotCleanerThread, design 6.4) from the shared disk.
  *
  * A record is taken by the ephemeral `{record}/lock` of this session. Every multi checks the record (the instance and the
  * version that were listed), the own lock (czxid and session), and the snapshot lock `/clickhouse/snapshot/{table uuid}/{part}`
  * (official path, docs); the last one removes the lock and the record (design 3.1). The files are removed by a transaction of
  * the metadata storage of the disk in the same multi, which puts the objects into the dead queue of the disk (its
  * BlobKillerThread removes them). The directory is removed only if it is the instance of the part: its czxid is not newer than
  * the record of the part (a directory created again under the same name, after FORGET, stays) [inferred].
  * If one multi is too big (ZBADARGUMENTS), the files go in batches of half the size each time, every batch with the same checks
  * and the directory instance; a batch of one file that is still too big is an error and the record stays.
  *
  * The remover is a short-lived helper (StorageSharedMergeTree::collectCondemnedParts constructs one per round); the leftovers
  * live on the table, in `StorageSharedMergeTree::condemned_leftovers`.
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
