#pragma once

#include <Storages/MergeTree/ReplicatedMergeTreeMutationEntry.h>

#include <memory>


namespace DB
{

/** A mutation of a SharedMergeTree table as it is stored in Keeper: `{table}/mutations/<sequential node>` (design 5.7).
  * BackupCoordinationReplicatedTables.cpp includes this header under CLICKHOUSE_CLOUD.
  *
  * The text is the one of ReplicatedMergeTreeMutationEntry (create time, source replica, the block number of every affected
  * partition, the commands, the alter version) followed by two fields of SharedMergeTree [推断: the names and the format]:
  *   - `is killed`: KILL MUTATION sets it with the version of the node (an intention that applies the mutation checks the
  *     version at its commit), instead of removing the node as RMT does: the entry stays until it is truncated, so that a late
  *     executor sees that it was killed;
  *   - `operation id`: written by the replica that creates it, to find the entry after an unknown outcome of the create;
  *   - the instances of the affected partitions, and for an ALTER the structure of its version (see below).
  * The failures of the execution are not written here (they stay in the memory of each replica, design 5.7), so that a KILL
  * never conflicts with a failure record.
  */
struct SharedMergeTreeMutationEntry : public ReplicatedMergeTreeMutationEntry
{
    bool is_killed = false;
    String operation_id;
    /// partition_id -> the czxid of `block_numbers/<partition>` when the block number was taken: the instance of the partition
    /// the mutation applies to. A partition removed and created again (FORGET, empty-partition cleanup) is another instance,
    /// and the entry does not apply to its parts (design 5.7, 5.12).
    std::map<String, int64_t> partition_instances;
    /// For an ALTER mutation (alter_version != -1): the whole structure of that version (`metadata` and `columns` of the
    /// table), as the ALTER_METADATA entry of the RMT log carries it, so that a replica behind can apply exactly that version
    /// before it executes the data part of it (ReplicatedMergeTreeAltersSequence).
    String metadata_str;
    String columns_str;

    String toString() const;
    static SharedMergeTreeMutationEntry parse(const String & str, String name);
};

using SharedMergeTreeMutationEntryPtr = std::shared_ptr<const SharedMergeTreeMutationEntry>;

}
