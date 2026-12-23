#pragma once

#include <Processors/Sinks/SinkToStorage.h>
#include <Common/Stopwatch.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>
#include <Storages/StorageSharedMergeTree.h>

#include <vector>


namespace DB
{

class StorageSharedMergeTree;

/** Writes the patch parts of one lightweight update (design 5.9). The UPDATE pipeline produces one block per original
  * partition; each block is written as a patch part into its patch partition `patch-<columns hash>-<original partition>`,
  * and all patch parts of the update are published by one Keeper multi (see onFinish()).
  */
class SharedMergeTreeSinkPatch final : public SinkToStorage
{
public:
    SharedMergeTreeSinkPatch(
        StorageSharedMergeTree & storage_,
        PatchPartMetadata patch_metadata_,
        StorageSharedMergeTree::LightweightUpdateHolder holder_,
        MutationCommands commands_,
        ContextPtr context_,
        bool allow_retry_ = true);
    ~SharedMergeTreeSinkPatch() override;

    String getName() const override { return "SharedMergeTreeSinkPatch"; }

    void consume(Chunk & chunk) override;
    void onFinish() override;

private:
    void commit(const std::shared_ptr<DatabaseDDLOperations> & database_ddl);
    /// Drops the parts that were not published and removes their objects.
    void undoParts();

    /// One patch part, written and waiting for the publish.
    struct PartToCommit
    {
        BlockWithPartition block_with_partition;
        MergeTreeTemporaryPartPtr temp_part;
        String patch_partition_id;
        String original_partition_id;
        UInt64 data_version = 0;   /// The Op::Update block number (mutation version of the patch).
        Stopwatch watch;           /// Elapsed time of the part, for PartLog (agy S3).
    };

    StorageSharedMergeTree & storage;
    PatchPartMetadata patch_metadata;
    StorageSharedMergeTree::LightweightUpdateHolder holder;
    MutationCommands commands;
    ContextPtr context;
    bool allow_retry = true;
    LoggerPtr log;
    /// The files of all the patch parts: committed together with their records (see onFinish()).
    DiskTransactionPtr disk_transaction;
    std::vector<PartToCommit> parts_to_commit;
};

}
