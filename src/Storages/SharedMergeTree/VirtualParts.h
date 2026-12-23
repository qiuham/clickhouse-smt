#pragma once

#include <Common/ZooKeeper/IKeeper.h>
#include <Core/Types.h>

#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>


namespace DB
{

/** The virtual parts of a SharedMergeTree table as this replica knows them (design 3.4, 5.4): one entry per partition
  * `{table}/parts/<partition>`, with the stat of the partition node and all its records (active parts now; intentions and
  * drop ranges come with later steps).
  *
  * The cache key of a partition is (czxid, version, cversion, pzxid) of its node. Updates are monotonic: within one instance of
  * the partition (same czxid) only a state that is not older replaces the known one; another instance replaces it only if it
  * is newer (bigger czxid). So late answers and old rounds never bring back an older state.
  */
class VirtualParts
{
public:
    struct Record
    {
        String value;
        Coordination::Stat stat;
    };

    struct Partition
    {
        Coordination::Stat stat;
        std::map<String, Record> records;
        /// The round of the update in which the node of the partition was last seen with this stat.
        UInt64 verified_round = 0;
    };

    using Partitions = std::map<String, Partition>;

    /// Whether the known state of the partition has exactly this stat (then its records need not be read again).
    bool isUpToDate(const String & partition_id, const Coordination::Stat & stat) const;
    /// Marks a partition whose stat did not change as seen in `round`.
    void markVerified(const String & partition_id, UInt64 round);
    /// Applies a state read from Keeper; returns false if it is older than the known one (and keeps the known one).
    bool apply(const String & partition_id, Partition partition);
    /// One atomic step: marks the listed partitions that are not known yet, and the known partitions that the listing does not
    /// have, as incomplete (no decision on them until they are read, or their absence is confirmed), and records the round of
    /// the listing. Returns the known partitions that the listing does not have.
    /// `view_zxid`: the mzxid of `{table}/virtual_parts` read before the listing; every multi that changes the records sets that
    /// node, so a complete view of this round has every change up to it.
    void setAlterPartitionVersion(Int32 version);
    Strings applyListing(const Strings & listed_partitions, UInt64 round, int64_t view_zxid);
    /// The partition node is confirmed not to exist (read after the listing): the partition is forgotten.
    void removeConfirmedAbsent(const String & partition_id);
    /// Applies a complete leader view snapshot atomically (design 5.10, step 11): rejects a view older than the complete view
    /// already applied here and a partition instance older than the known one; drops the confirmed-absent partitions and
    /// stamps the round, the view zxid and the alter_partition_version of the snapshot.
    bool applyLeaderSnapshot(
        const Partitions & new_partitions, const Strings & confirmed_absent, UInt64 round, int64_t view_zxid, Int32 alter_version);

    /// A partition that was listed but could not be read consistently in its latest round: no decision is made on it.
    void setIncomplete(const String & partition_id, bool incomplete);

    struct Snapshot
    {
        Partitions partitions;
        std::set<String> incomplete;
        UInt64 listing_round = 0;
        int64_t listing_zxid = 0;
        /// The alter_partition_version read before the parts were listed (design 5.9): recorded only with the snapshot it
        /// belongs to, so a switch of an old snapshot never stamps a newer version.
        Int32 alter_partition_version = 0;
    };
    Snapshot get() const;
    std::optional<Partition> get(const String & partition_id) const;
    /// The stat of the partition node only (G09: the instance check of a postpone record; the records are not copied).
    std::optional<Coordination::Stat> getPartitionStat(const String & partition_id) const;
    /// The same state without the records.
    struct Stats
    {
        std::map<String, Coordination::Stat> partitions;
        std::set<String> incomplete;
        int64_t listing_zxid = 0;
    };
    Stats getStats() const;
    /// Whether the known state of the partition is exactly the one in `partition` (the same stat).
    bool isSame(const String & partition_id, const Partition * partition) const;
    struct KnownRecord
    {
        bool partition_known = false;
        int64_t partition_mzxid = 0;
        int64_t record_czxid = 0;   /// 0: no such record in the known state.
        /// The partition, or its boundary partition, is not read consistently now.
        bool incomplete = false;
        /// A record of the boundary partition satisfies `is_boundary`.
        bool covered = false;
    };
    /// All from one state. `boundary_partition_id`: the partition whose drop ranges cover the part (the original one of a patch).
    KnownRecord findRecord(const String & partition_id, const String & name, const String & boundary_partition_id,
        const std::function<bool(const String & record_name)> & is_boundary) const;

    static bool isNewer(const Coordination::Stat & lhs, const Coordination::Stat & rhs);

    /// The number of partitions the last listing (or leader snapshot) had, without the patch partitions. Empty before the
    /// first listing: a table that knows nothing yet is not a table without partitions. Maintained by applyListing() and
    /// applyLeaderSnapshot(), read in constant time.
    std::optional<size_t> getNumberOfPartitionsInKeeper() const;

private:
    mutable std::mutex mutex;
    Partitions partitions;
    std::set<String> incomplete;
    UInt64 listing_round = 0;
    int64_t listing_zxid = 0;
    Int32 alter_partition_version = 0;
    size_t number_of_partitions = 0;
};

}
