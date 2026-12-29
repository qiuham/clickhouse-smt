#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Core/KMS.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

String decryptKeyUsingCloudKeyManagementService(
    const Poco::Util::AbstractConfiguration &,
    const String &,
    const String & key_path,
    const String &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "Keys decrypted by a cloud key management service ({}) are not supported in this build", key_path);
}

}

#endif
