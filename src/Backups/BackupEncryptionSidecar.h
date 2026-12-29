#pragma once

#include <base/types.h>

#include <vector>


namespace DB
{

class BackupImpl;

/// The file `encryption_config.json` next to a backup: the key information of the encrypted disks whose data
/// the backup carries (see the comments in BackupImpl.h and BackupImpl.cpp). The interface is the one used
/// by the `CLICKHOUSE_CLOUD && USE_SSL` blocks of BackupImpl.cpp.
/// This build has no cloud key management, so it never writes the file: its size is 0 and there are no key infos. A backup
/// that has the file holds data encrypted with keys this build cannot get: it is refused, not read as if it had no file.
class BackupEncryptionSidecar
{
public:
    using KeyInfos = std::vector<String>;

    explicit BackupEncryptionSidecar(BackupImpl & backup);

    static String fileName() { return "encryption_config.json"; }

    /// Size of the file as written or read; 0 if there is no file.
    size_t getFileSize() const { return 0; }

    /// Called when the backup is opened for reading. Throws NOT_IMPLEMENTED if the backup has the file.
    void read();

    /// Whether the destination already has the file (then a new backup cannot be written there).
    bool existsInDestination() const;

    /// Writes the file when the backup is finalized; returns the number of bytes written.
    size_t write() { return 0; }

    const KeyInfos & getKeyInfos() const { return key_infos; }

private:
    BackupImpl & backup;
    KeyInfos key_infos;
};

}
