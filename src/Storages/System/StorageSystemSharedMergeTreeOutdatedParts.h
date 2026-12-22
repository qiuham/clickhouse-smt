#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/** `system.shared_merge_tree_outdated_parts` and `system.shared_merge_tree_condemned_parts`: the names are official (Cloud
  * changelog 25.12: the condemned table "similar to `shared_merge_tree_outdated_parts`, which lists the condemned parts about to be
  * killed by PartsKillerThread"); the columns are not (design 7.2). They read Keeper.
  */
class StorageSystemSharedMergeTreeOutdatedParts final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSharedMergeTreeOutdatedParts"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
