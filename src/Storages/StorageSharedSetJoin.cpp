#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Storages/StorageSharedSetJoin.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

SetPtr StorageSharedSet::getSet(ContextPtr) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table engine SharedSet is not supported in this build");
}

}

#endif
