#include <iostream>

/// `clickhouse mangler`: a program that programs/main.cpp lists under CLICKHOUSE_CLOUD. It is not available in this build.
int mainEntryClickHouseMangler(int, char **);

int mainEntryClickHouseMangler(int, char **)
{
    std::cerr << "clickhouse mangler is not available in this build\n";
    return 1;
}
