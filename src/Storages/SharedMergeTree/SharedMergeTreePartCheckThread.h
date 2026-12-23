#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Types.h>
#include <Common/Logger.h>
#include <base/types.h>

#include <atomic>
#include <optional>
#include <vector>


namespace zkutil
{
class ZooKeeper;
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}


namespace DB
{

class StorageSharedMergeTree;

/// How long a load must keep failing as Missing before the system table reports it as persistently missing (design phase 2
/// block 4). Shortened by the fail point `smt_part_check_short_lost_window` in the tests; there is no setting of its own.
inline constexpr UInt64 LOST_CONFIRM_WINDOW_SECONDS = 10 * 60;

/// A node of `{table}/broken_parts/<partition>/<name>_<record_czxid>` (design phase 2 block 4). The nested key (the name and
/// the record czxid of the part, not the directory name alone) prevents a collision with a part of the same name written into a
/// recreated partition. The record is write-once and immutable: there is no re-attach and no manual fix in the first version.
struct BrokenPartRecord
{
    String partition_id;
    int64_t partition_czxid = 0;   /// The czxid of `parts/<partition>` at the detach.
    int64_t record_czxid = 0;      /// The czxid of the record the part had in `parts/<partition>`.
    Int32 metadata_version = 0;
    std::optional<UInt64> bytes_on_disk;   /// Nothing if the size could not be told.
    String kind;   /// Only "corrupt" in the first version.
    String reason; /// The confirmation summary (truncated).
    String part_record;   /// The value of the original `parts/<partition>/<name>` record.

    String toString() const;
    static BrokenPartRecord parse(const String & value);
};

/// The pure threshold decision (design phase 2 block 4): the shared isolated set (count, bytes, whether a size could not be
/// told) plus the sizes of the batch must stay within both limits, otherwise the whole batch is refused. A candidate whose size
/// is not known refuses the batch too (the caller must have skipped it before judging the thresholds); an isolated set with an
/// unknown size refuses the batch (the byte budget cannot be proven). Overflow-safe. Exposed for the gtest.
bool brokenPartsWithinThresholds(
    size_t isolated_count, UInt64 isolated_bytes, bool isolated_has_unknown_bytes,
    const std::vector<std::optional<UInt64>> & candidate_bytes, UInt64 max_parts, UInt64 max_bytes);

/** The part check thread of SharedMergeTree (design phase 2 block 4): the one replica chosen by the rendezvous hash of the
  * table (rank 0) looks at the load failures of this replica, re-reads the shared objects of the suspected parts with every
  * content cache disabled and detaches a part only after a full read proves its bytes differ from the recorded checksums.
  *
  * The detach is one Keeper multi for a whole batch, guarded by the data version of `broken_parts` (a root CAS) against a
  * concurrent detacher, and refused whole when the shared isolated set plus the batch would pass either of the two official
  * thresholds `shared_merge_tree_max_suspicious_broken_parts{,_bytes}`. A Missing part is never detached; a lost answer of the
  * multi is decided by the same fence rules as the partition commands.
  */
class SharedMergeTreePartCheckThread
{
public:
    explicit SharedMergeTreePartCheckThread(StorageSharedMergeTree & storage_);

    void start();
    void stop();
    void trigger();

private:
    void run();
    void runImpl();

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;
    /// Set by stop() and cleared by start(): a run() that is in flight when stop() runs must not re-schedule itself with its
    /// trailing scheduleAfter (the deactivate() alone does not cover that window).
    std::atomic<bool> stopped{false};
};

}
