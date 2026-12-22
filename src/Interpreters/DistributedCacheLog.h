#pragma once

#include <Interpreters/SystemLog.h>
#include <Storages/ColumnsDescription.h>


namespace DB
{

/// `system.distributed_cache_log`: the interactions of this server with the distributed cache (SystemLog.h, LIST_OF_CLOUD_SYSTEM_LOGS).
/// This build has no distributed cache: the log is created only when it is configured,
/// and then creating its table fails (getColumnsDescription() throws).
struct DistributedCacheLogElement
{
    static std::string name() { return "DistributedCacheLog"; }
    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases() { return {}; }
    void appendToBlock(MutableColumns & columns) const;
};

class DistributedCacheLog : public SystemLog<DistributedCacheLogElement>
{
public:
    using SystemLog<DistributedCacheLogElement>::SystemLog;
};

}
