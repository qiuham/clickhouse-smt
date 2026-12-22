#pragma once

#include <base/types.h>

#include <vector>


namespace DB
{

class BackupImpl;

/// The file `encryption_config.json` next to a backup: the key information of the encrypted disks whose data
/// the backup carries (see the comments in BackupImpl.h and BackupImpl.cpp). The interface is the one used
/// by the `CLICKHOUSE_CLOUD && USE_SSL` blocks of BackupImpl.cpp.
/// This build has no cloud key management, so a backup has no such file: it is never written and never read,
/// its size is 0 and there are no key infos.
class BackupEncryptionSidecar
{
public:
    using KeyInfos = std::vector<String>;

    explicit BackupEncryptionSidecar(BackupImpl & backup);

    static String fileName() { return "encryption_config.json"; }

    /// Size of the file as written or read; 0 if there is no file.
    size_t getFileSize() const { return 0; }

    /// Reads the file when the backup is opened for reading.
    void read() {}

    /// Whether the destination already has the file (then a new backup cannot be written there).
    bool existsInDestination() const { return false; }

    /// Writes the file when the backup is finalized; returns the number of bytes written.
    size_t write() { return 0; }

    const KeyInfos & getKeyInfos() const { return key_infos; }

private:
    KeyInfos key_infos;
};

}
