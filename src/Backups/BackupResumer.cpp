#include <Backups/BackupResumeParams.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

BackupResumer::BackupResumer(BackupImpl &, const BackupResumeParams &)
{
}

void BackupResumer::openDestination()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Continuing an interrupted backup is not supported in this build");
}

}
