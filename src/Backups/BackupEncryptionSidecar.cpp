#include "config.h"

#if CLICKHOUSE_CLOUD && USE_SSL

#include <Backups/BackupEncryptionSidecar.h>


namespace DB
{

BackupEncryptionSidecar::BackupEncryptionSidecar(BackupImpl &)
{
}

}

#endif
