#pragma once

#include <Interpreters/SystemLog.h>
#include <Storages/ColumnsDescription.h>


namespace DB
{

/// `system.distributed_cache_server_log`: the interactions of distributed cache clients with this server (SystemLog.h, LIST_OF_CLOUD_SYSTEM_LOGS).
/// This build has no distributed cache: the log is created only when it is configured,
/// and then creating its table fails (getColumnsDescription() throws).
struct DistributedCacheServerLogElement
{
    static std::string name() { return "DistributedCacheServerLog"; }
    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases() { return {}; }
    void appendToBlock(MutableColumns & columns) const;
};

class DistributedCacheServerLog : public SystemLog<DistributedCacheServerLogElement>
{
public:
    using SystemLog<DistributedCacheServerLogElement>::SystemLog;
};

}
