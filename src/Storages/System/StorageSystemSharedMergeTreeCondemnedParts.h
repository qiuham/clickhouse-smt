#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/** `system.shared_merge_tree_condemned_parts`: the name is official (Cloud changelog 25.12: "lists the condemned parts about
  * to be killed by PartsKillerThread"); the columns are not (design 7.2). It reads Keeper.
  */
class StorageSystemSharedMergeTreeCondemnedParts final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSharedMergeTreeCondemnedParts"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
