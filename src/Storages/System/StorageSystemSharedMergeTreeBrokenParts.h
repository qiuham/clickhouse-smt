#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/** `system.shared_merge_tree_broken_parts` (design phase 2 block 4): the isolated broken parts (from `broken_parts` in
  * Keeper) and the suspected ones (from the load failures of this replica). The name follows the official part check thread;
  * the columns are [inferred].
  */
class StorageSystemSharedMergeTreeBrokenParts final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSharedMergeTreeBrokenParts"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
