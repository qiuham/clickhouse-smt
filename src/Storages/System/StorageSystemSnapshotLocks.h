#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/** `system.snapshot_locks` (design 4.8): the committed lightweight snapshots, read from `/clickhouse/snapshot/committed`.
  * Cloud-only. The columns are self-defined (the official docs only expose the committed path and the `info` display).
  * `mounted_tables` costs additional requests to Keeper, so only the queried columns are read.
  */
class StorageSystemSnapshotLocks final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSnapshotLocks"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8> columns_mask) const override;
    bool supportsColumnsMask() const override { return true; }
};

}
