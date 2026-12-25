#pragma once

#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <span>
#include <vector>


namespace DB
{

/** The write barrier of a table (G23 design 5.4): everything this server writes under `{table}` in Keeper is in one multi with
  *
  *     CheckStat({table}, czxid = the instance this server has opened)
  *     CheckNotExists({table}/dropped)
  *
  * so nothing can be written, or created again, once the removal of the table has begun. A request that fails here means that the table
  * is gone: TABLE_IS_DROPPED is thrown at once, never returned as an ordinary conflict that somebody would retry.
  *
  * The two requests are the last ones of the multi: the callers know their requests by index. The files on the shared disk have the same
  * barrier in MetadataStorageFromKeeper. utils/check-smt-write-barrier.py finds the writes that do not use it.
  */
struct SharedMergeTreeWriteBarrier
{
    static constexpr size_t REQUESTS = 2;

    String table_path;
    int64_t table_czxid = 0;
    /// For the message.
    String table_name;

    void addTo(Coordination::Requests & ops) const;
    [[noreturn]] void throwDropped(Coordination::Error code) const;
};

/// For the multis that have their own way to be sent. `barriers` were added one after another beginning at the index `begin`; throws if
/// the refused request `failed_op` is one of theirs.
void throwIfBarrierRefused(
    std::span<const SharedMergeTreeWriteBarrier> barriers, size_t begin, size_t failed_op, Coordination::Error code);

/// As ZooKeeper::tryMulti for `ops` and the barrier. The indexes in `responses` are those of `ops`.
Coordination::Error tryFencedMulti(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const Coordination::Requests & ops,
    Coordination::Responses & responses, bool check_session_valid = false);
Coordination::Error tryFencedMulti(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const Coordination::Requests & ops,
    Coordination::Responses & responses, bool check_session_valid = false);

/// As ZooKeeper::multi.
void fencedMulti(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const Coordination::Requests & ops,
    bool check_session_valid = false);

/// Creates one node. ZNODEEXISTS and ZNONODE (no parent) are returned. `path_created`: the name of a sequential node.
Coordination::Error tryFencedCreate(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data,
    int32_t mode, String * path_created = nullptr);
/// Creates one node, any error is thrown. Returns its path.
String fencedCreate(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data, int32_t mode);
/// Creates one persistent node if it does not exist.
void fencedCreateIfNotExists(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data);
void fencedCreateIfNotExists(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data);
/// Sets one node; `stat` is the new one.
Coordination::Error tryFencedSet(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data,
    int32_t version, Coordination::Stat * stat = nullptr);

/// The current exception says that the barrier of a table refused the request: nothing was written.
bool isTableDroppedException();

}
