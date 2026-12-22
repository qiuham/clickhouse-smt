#pragma once

#include <base/types.h>

#include <Poco/Util/AbstractConfiguration.h>


namespace DB
{

/// Decrypts a key of an encrypted disk (`key_aws`, `key_gcp`, `key_azure`, DiskEncrypted.cpp) with the cloud key
/// management service. Not supported in this build: throws.
String decryptKeyUsingCloudKeyManagementService(
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix,
    const String & key_path,
    const String & config_key);

}
