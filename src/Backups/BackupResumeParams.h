#pragma once

#include <base/types.h>

#include <functional>


namespace DB
{

/// Parameters of an attempt of a resumable BACKUP FROM SNAPSHOT (BackupFactory::CreateParams::resume), the first one included.
struct BackupResumeParams
{
    /// Throws if this attempt does not own the backup anymore, or if that cannot be found out.
    std::function<void()> check_owner;
    /// The timestamp of the first attempt, as written in the metadata.
    String timestamp_text;
    /// True if the progress was already there when this attempt claimed it, even if no batch was completed.
    bool continuing_existing_progress = false;
    /// How many files the previous attempts have completed. If there are any, the lock file must still be there.
    size_t files_done = 0;
    /// Returns true if the metadata of the backup was already in the destination when it was opened. Called for every file.
    std::function<bool()> metadata_published;
    /// Called when that is found out.
    std::function<void()> on_metadata_published;
    /// Called when the destination is opened: from now on it has something of this backup, so the progress must be kept, even if the
    /// caller never gets the opened backup because of an exception.
    std::function<void()> on_opened;
    /// Called when the destination could not be opened. `lock_left`: the lock file is or may be still there, or it belongs to somebody
    /// else, so the progress must be kept.
    std::function<void(bool lock_left)> on_open_failed;
};

class BackupImpl;

/// Opens the destination of a resumable backup: a new one, or the one an interrupted attempt has left.
/// BackupImpl.cpp uses it with only this header included (through BackupFactory.h), so it is declared here.
class BackupResumer
{
public:
    BackupResumer(BackupImpl & backup_, const BackupResumeParams & params_);

    void openDestination();

private:
    void openDestinationImpl();
    void cleanupAfterFailure();

    BackupImpl & backup;
    const BackupResumeParams & params;
};

}
