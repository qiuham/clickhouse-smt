# Registered in programs/main.cpp under CLICKHOUSE_CLOUD (like shared-merge-tree-garbage-cleaner).
set (CLICKHOUSE_SHARED_CATALOG_UTIL_SOURCES SharedCatalogUtil.cpp)

set (CLICKHOUSE_SHARED_CATALOG_UTIL_LINK
    PRIVATE
        dbms
        clickhouse_common_config
        clickhouse_functions
        clickhouse_parsers
        boost::program_options
)

clickhouse_program_add(shared-catalog-util)
