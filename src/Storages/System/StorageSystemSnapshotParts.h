#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/** `system.snapshot_parts` (design 4.8): the parts held by lightweight snapshots, read from the lock tree
  * `/clickhouse/snapshot/{table_uuid}/{part}`. Cloud-only; the columns are self-defined.
  */
class StorageSystemSnapshotParts final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSnapshotParts"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
