# Registered in programs/main.cpp under CLICKHOUSE_CLOUD (like shared-merge-tree-garbage-cleaner).
set (CLICKHOUSE_SHARED_MERGE_TREE_ORPHAN_INVENTORY_SOURCES SharedMergeTreeOrphanInventory.cpp)

set (CLICKHOUSE_SHARED_MERGE_TREE_ORPHAN_INVENTORY_LINK
    PRIVATE
        dbms
        clickhouse_functions
        boost::program_options
)

clickhouse_program_add(shared-merge-tree-orphan-inventory)
