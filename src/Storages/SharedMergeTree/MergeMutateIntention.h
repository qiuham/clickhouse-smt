#pragma once

#include <Core/Names.h>
#include <Core/Types.h>
#include <Storages/MergeTree/MergeType.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Common/CurrentMetrics.h>

#include <memory>


namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeAssignedCurrentParts;
}

namespace DB
{

class StorageSharedMergeTree;

/** The intention of a merge or a mutation of SharedMergeTree, design 5.5 and 5.7.
  *
  * It is the record `{table}/parts/<partition>/intention-<result part name>` of the virtual parts. It is created by the
  * replica that claims the merge, in one multi that also sets `locked_by = <id>` on every source record (with the version
  * read, so that two intentions cannot take the same source), and it is removed by the multi that publishes the result
  * (with the versions after the lock) or by the release of a merge that is given up.
  *
  * The replica and its generation (the czxid of its `is_active`) tell who executes it: another replica takes it over when
  * the executor's `is_active` is gone or is another instance (the executor restarted).
  */
struct MergeMutateIntention
{
    static constexpr auto PREFIX = "intention-";

    struct Source
    {
        String name;
        int64_t czxid = 0;
    };

    String id;
    String type = "merge";
    String result_name;
    std::vector<Source> sources;
    String replica;
    int64_t replica_generation = 0;
    /// The parameters of the merge.
    bool deduplicate = false;
    Names deduplicate_by_columns;
    bool cleanup = false;
    /// Kept for the executor after a takeover: CLEANUP needs FINAL, a TTL drop merge only drops parts (MergeTask).
    bool final = false;
    UInt8 merge_type = 1;   /// MergeType::Regular
    /// For `type = mutate` (design 5.7): the mutation version of the result (the block number of the last mutation applied in
    /// the partition) and the metadata version of the alter it applies (-1: a data mutation only), as RMT's MUTATE_PART entry.
    Int64 mutation_version = 0;
    Int32 alter_version = -1;
    /// The patch parts this merge applies (apply_patches_on_merge, design 5.9), as the `apply_patches` of
    /// ReplicatedMergeTreeLogEntry.cpp:129-134: their names are checked before they are dropped.
    std::vector<String> patch_parts;

    static constexpr auto TYPE_MERGE = "merge";
    static constexpr auto TYPE_MUTATE = "mutate";
    bool isMutation() const { return type == TYPE_MUTATE; }

    String toString() const;
    static MergeMutateIntention parse(const String & value);

    static String nodeName(const String & result_name) { return PREFIX + result_name; }
    static bool isIntention(const String & node_name) { return node_name.starts_with(PREFIX); }
};

/** What this replica knows of an intention it executes: what the claim (or a takeover) read and wrote, to publish or release
  * it as the same instance (czxid and versions after the lock, design 5.5).
  */
struct IntentionState
{
    MergeMutateIntention intention;
    String partition_id;
    /// The instance of the partition the intention is in.
    int64_t partition_czxid = 0;
    int64_t intention_czxid = 0;
    int32_t intention_version = 0;
    /// Per source: the czxid and the version of its record after the lock, and the record itself.
    std::vector<int32_t> source_versions;
    Strings source_records;
};

/** A claimed intention of this replica with the merge to execute. Releases the intention when destroyed unless it was
  * published (or is not ours any more).
  */
struct ClaimedIntention
{
    StorageSharedMergeTree & storage;
    IntentionState state;
    FutureMergedMutatedPartPtr future_part;
    bool finished = false;
    /// Counted in the live intentions of the storage (one count per holder: a takeover back to this replica adds one).
    bool registered_live = false;
    /// The source parts locked by the merge or mutation, counted once the claim (or takeover) is confirmed ours; the parts are
    /// unlocked when the intention is published or released. Only the sources, not the patch parts.
    CurrentMetrics::Increment assigned_parts{CurrentMetrics::SharedMergeTreeAssignedCurrentParts, 0};

    explicit ClaimedIntention(StorageSharedMergeTree & storage_) : storage(storage_) {}
    ~ClaimedIntention();
};

using ClaimedIntentionPtr = std::shared_ptr<ClaimedIntention>;

}
