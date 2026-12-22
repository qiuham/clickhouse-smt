#include <iostream>

/// `clickhouse shared-catalog-util`: a program that programs/main.cpp lists under CLICKHOUSE_CLOUD. It is not available in this build.
int mainEntryClickHouseSharedCatalogUtil(int, char **);

int mainEntryClickHouseSharedCatalogUtil(int, char **)
{
    std::cerr << "clickhouse shared-catalog-util is not available in this build\n";
    return 1;
}
