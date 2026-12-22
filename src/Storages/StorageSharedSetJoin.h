#pragma once

#include <Storages/StorageSet.h>


namespace DB
{

/// The `SharedSet` table engine of ClickHouse Cloud: a Set table whose data is shared by the replicas
/// (ActionsVisitor.cpp, CollectSets.cpp; docs web/19). The engine is not registered in this build,
/// so no table of this class is ever created.
class StorageSharedSet : public StorageSet
{
public:
    using StorageSet::StorageSet;

    String getName() const override { return "SharedSet"; }

    SetPtr getSet(ContextPtr context) const;
};

}
