#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Server/CloudReadinessHandler.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

HTTPRequestHandlerFactoryPtr createCloudHandlerFactory(IServer &, const Poco::Util::AbstractConfiguration &, const std::string & config_prefix)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "HTTP handler type `cloud` ({}) is not supported in this build", config_prefix);
}

HTTPRequestHandlerFactoryPtr createCloudMainHandlerFactory(IServer &, const Poco::Util::AbstractConfiguration &, const std::string & name)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "HTTP handler factory {} is not supported in this build", name);
}

}

#endif
