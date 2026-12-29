#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Types.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Common/Logger.h>
#include <base/defines.h>
#include <base/types.h>

#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <utility>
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

/// When the suspected parts whose check was not decided are checked again: a check reads the whole part from the object storage. By the instance
/// of the part: another part with the same name does not wait. Not thread-safe. Exposed for the gtest.
class PostponedPartChecks
{
public:
    using Clock = std::chrono::steady_clock;

    bool isPostponed(const String & part_name, int64_t record_czxid, Clock::time_point now) const;
    /// For `min_ms` the first time, then each time twice as long, up to `max_ms`.
    void postpone(const String & part_name, int64_t record_czxid, UInt64 min_ms, UInt64 max_ms, Clock::time_point now);
    void forget(const String & part_name, int64_t record_czxid);
    /// Removes what is not among the suspects. Not before its time: the failed loads are forgotten with a session and found again by the next one.
    void removeOver(const std::map<String, LoadFailure> & suspects, Clock::time_point now);
    size_t size() const { return checks.size(); }

private:
    struct Check
    {
        UInt64 backoff_ms = 0;
        Clock::time_point next_attempt;
    };
    std::map<std::pair<String, int64_t>, Check> checks;
};

/** The part check thread of SharedMergeTree (design phase 2 block 4): looks at the suspected parts of this replica (a load that failed,
  * or a read, merge or CHECK TABLE that failed on a loaded part), re-reads their shared objects with every content cache disabled and
  * detaches a part only after a full read proves its bytes differ from the recorded checksums.
  *
  * The replicas take turns by the rendezvous hash of the table: rank 0 begins at once, each next one a period later. So usually one of
  * them reads the part; but a part suspected only here, or a first replica that must not write (`table_readonly` of its group), does not
  * leave the part unchecked.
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

    /// A loaded part whose files could not be read. Only a hint: the check decides. `record_czxid`: the record the part object was made of.
    void noteSuspectedPart(const String & part_name, int64_t record_czxid) const;
    /// The parts noted by noteSuspectedPart() and not decided yet.
    std::map<String, LoadFailure> getSuspectedLoadedParts() const;
    /// One round of the check for a replica whose activation failed because of the parts. Never throws.
    void checkDuringActivation();

private:
    void run();
    /// `activation`: the replica is not active yet, and it can not be without this. It does not wait for its turn.
    void runImpl(bool activation = false);
    /// All the suspected parts of this replica: the failed loads and the loaded parts.
    std::map<String, LoadFailure> getSuspects() const;
    /// The part is not suspected any more, as this record instance.
    void forgetSuspect(const String & part_name, int64_t record_czxid);
    void forgetSuspectedLoadedPart(const String & part_name, int64_t record_czxid) const;
    /// The check of the part said nothing: it is repeated later and later.
    void postponeSuspect(const String & part_name, int64_t record_czxid);
    bool isPostponed(const String & part_name, int64_t record_czxid) const;

    StorageSharedMergeTree & storage;
    const String log_name;
    const LoggerPtr log;
    BackgroundSchedulePoolTaskHolder task;
    /// Set by stop() and cleared by start(): a run() that is in flight when stop() runs must not re-schedule itself with its
    /// trailing scheduleAfter (the deactivate() alone does not cover that window).
    std::atomic<bool> stopped{false};
    /// Apart from the load failures of the updater, which are dropped as soon as no plan wants to load the part.
    mutable std::mutex suspected_loaded_parts_mutex;
    mutable std::map<String, LoadFailure> suspected_loaded_parts TSA_GUARDED_BY(suspected_loaded_parts_mutex);
    /// Of all the suspects, the failed loads too.
    mutable std::mutex postponed_checks_mutex;
    PostponedPartChecks postponed_checks TSA_GUARDED_BY(postponed_checks_mutex);
};

}
