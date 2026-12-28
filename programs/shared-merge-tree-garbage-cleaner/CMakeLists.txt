# A program of ClickHouse Cloud (programs/main.cpp, CLICKHOUSE_CLOUD); not available in this build.
set (CLICKHOUSE_SHARED_MERGE_TREE_GARBAGE_CLEANER_SOURCES SharedMergeTreeGarbageCleaner.cpp SharedMergeTreeOrphanInventory.cpp)

set (CLICKHOUSE_SHARED_MERGE_TREE_GARBAGE_CLEANER_LINK
    PRIVATE
        dbms
        clickhouse_functions
        boost::program_options
)

clickhouse_program_add(shared-merge-tree-garbage-cleaner)
