#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/** `system.shared_merge_tree_fetches` (docs web/04): the loads of new parts in progress on this replica. Only the metadata of
  * a part is loaded (its checksums, index and columns), not its data. The columns are not official (design 7.2).
  */
class StorageSystemSharedMergeTreeFetches final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSharedMergeTreeFetches"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
