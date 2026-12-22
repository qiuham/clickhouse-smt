#pragma once

#include <Server/HTTP/HTTPRequestHandlerFactory.h>

#include <Poco/Util/AbstractConfiguration.h>


namespace DB
{

class IServer;

/// The HTTP handlers of ClickHouse Cloud (handler type `cloud`, factory `CloudHandler-factory`, HTTPHandlerFactory.cpp).
/// Not supported in this build: configuring them fails at startup.
HTTPRequestHandlerFactoryPtr createCloudHandlerFactory(IServer & server, const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix);
HTTPRequestHandlerFactoryPtr createCloudMainHandlerFactory(IServer & server, const Poco::Util::AbstractConfiguration & config, const std::string & name);

}
