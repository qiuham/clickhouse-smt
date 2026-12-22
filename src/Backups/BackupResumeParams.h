#pragma once

#include <base/types.h>

#include <functional>


namespace DB
{

/// Parameters of an attempt that continues an interrupted backup (BackupFactory::CreateParams::resume).
/// The fields are the ones used by the `CLICKHOUSE_CLOUD` blocks of BackupImpl.cpp.
/// This build never continues a backup: nothing sets CreateParams::resume.
struct BackupResumeParams
{
    /// Throws if this server does not own the backup anymore.
    std::function<void()> check_owner;
    /// The timestamp of the attempt that is continued, as written in its metadata.
    String timestamp_text;
    /// True if the continued attempt has already written some of its progress.
    bool continuing_existing_progress = false;
    /// Returns true if the metadata of the backup is already in the destination.
    std::function<bool()> metadata_published;
};

class BackupImpl;

/// Reopens the destination of an interrupted backup for the attempt that continues it.
/// BackupImpl.cpp uses it with only this header included (through BackupFactory.h), so it is declared here.
/// Not supported in this build.
class BackupResumer
{
public:
    BackupResumer(BackupImpl & backup, const BackupResumeParams & params);

    void openDestination();
};

}
