#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/** `system.virtual_parts` (docs web/04: it replaces `system.replication_queue` for SharedMergeTree): the virtual parts of the
  * SharedMergeTree tables as this replica knows them, one row per record of `{table}/parts/<partition>`: active parts now;
  * intentions and drop ranges come with later steps. The columns are not official (design 7.2).
  */
class StorageSystemVirtualParts final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemVirtualParts"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
