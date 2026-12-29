#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Interpreters/DistributedCacheLog.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

ColumnsDescription DistributedCacheLogElement::getColumnsDescription()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DistributedCacheLog is not supported in this build: there is no distributed cache");
}

void DistributedCacheLogElement::appendToBlock(MutableColumns &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DistributedCacheLog is not supported in this build: there is no distributed cache");
}

}

#endif
