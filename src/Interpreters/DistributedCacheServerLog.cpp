#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Interpreters/DistributedCacheServerLog.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

ColumnsDescription DistributedCacheServerLogElement::getColumnsDescription()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DistributedCacheServerLog is not supported in this build: there is no distributed cache");
}

void DistributedCacheServerLogElement::appendToBlock(MutableColumns &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DistributedCacheServerLog is not supported in this build: there is no distributed cache");
}

}

#endif
