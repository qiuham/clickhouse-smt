#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/BackupResumeParams.h>

#include <Backups/BackupIO.h>
#include <Backups/BackupImpl.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WriteHelpers.h>

#include <algorithm>
#include <map>
#include <string_view>


namespace DB
{

namespace FailPoints
{
    extern const char backup_from_snapshot_fail_after_lock_file_creation[];
    extern const char smt_resumable_backup_pause_after_lock_file[];
}

namespace ErrorCodes
{
    extern const int BACKUP_ALREADY_EXISTS;
    extern const int FAULT_INJECTED;
}

namespace
{

/// Finds the top-level UUID in the beginning of the metadata. It is a sequence of <tag>value</tag> up to <contents>, all values are
/// escaped (see BackupImpl::writeBackupMetadata). Returns an empty string for anything else, also if a field is repeated, or if one of those
/// a backup can't be opened without is absent.
String findUUIDInMetadataHeader(std::string_view header)
{
    auto skip = [&](std::string_view expected)
    {
        if (!header.starts_with(expected))
            return false;
        header.remove_prefix(expected.size());
        return true;
    };

    if (!skip("<config>"))
        return {};
    std::map<std::string_view, std::string_view> fields;
    while (!skip("<contents>"))
    {
        const size_t name_end = header.find('>');
        if (name_end == std::string_view::npos || !skip("<"))
            return {};
        const std::string_view name = header.substr(0, name_end - 1);
        header.remove_prefix(name_end);
        const size_t value_end = header.find('<');
        if (value_end == std::string_view::npos)
            return {};
        const std::string_view value = header.substr(0, value_end);
        header.remove_prefix(value_end);
        if (!skip("</") || !skip(name) || !skip(">"))
            return {};
        if (!fields.emplace(name, value).second)
            return {};
    }
    for (std::string_view required : {"version", "timestamp", "uuid"})
        if (fields[required].empty())
            return {};
    return String(fields["uuid"]);
}

String readPartOfFile(IBackupWriter & writer, const String & file_name, size_t file_size, size_t offset, size_t size)
{
    auto in = writer.readFile(file_name, file_size);
    if (offset)
    {
        if (auto * seekable = dynamic_cast<SeekableReadBuffer *>(in.get()))
            seekable->seek(offset, SEEK_SET);
        else
            in->ignore(offset);
    }
    in->setReadUntilPosition(offset + size);
    String data(size, '\0');
    data.resize(in->read(data.data(), size));
    return data;
}

/// The metadata may be huge, so only its beginning and its end are read. Returns an empty string if they don't look like metadata, or if the
/// beginning is longer than that of any backup made from a snapshot (then it is another backup). This doesn't prove that the whole file is
/// valid: what is between them, the list of files, is not checked.
String readUUIDFromMetadata(IBackupWriter & writer)
{
    constexpr size_t max_header_size = 4096;
    constexpr std::string_view tail = "</contents></config>";
    const size_t file_size = writer.getFileSize(".backup");
    if (file_size < tail.size())
        return {};
    if (readPartOfFile(writer, ".backup", file_size, file_size - tail.size(), tail.size()) != tail)
        return {};
    return findUUIDInMetadataHeader(readPartOfFile(writer, ".backup", file_size, 0, std::min(file_size, max_header_size)));
}

}

BackupResumer::BackupResumer(BackupImpl & backup_, const BackupResumeParams & params_)
    : backup(backup_)
    , params(params_)
{
}

void BackupResumer::openDestination()
{
    try
    {
        openDestinationImpl();
    }
    catch (...)
    {
        cleanupAfterFailure();
        throw;
    }
    params.on_opened();
}

void BackupResumer::openDestinationImpl()
{
    LOG_INFO(backup.log, "Writing resumable backup: {}, {} files are done", backup.backup_name_for_logging, params.files_done);
    chassert(backup.uuid);

    /// The lock file is not looked at if the metadata is there: the previous attempt may have removed it already.
    if (backup.writer->fileExists(".backup"))
    {
        if (readUUIDFromMetadata(*backup.writer) != toString(*backup.uuid))
            throw Exception(ErrorCodes::BACKUP_ALREADY_EXISTS, "Backup {} already exists", backup.backup_name_for_logging);
        LOG_INFO(backup.log, "The metadata of backup {} is published already", backup.backup_name_for_logging);
        params.on_metadata_published();
        return;
    }

    if (params.files_done)
    {
        /// If the lock file is gone, so may be the files that are considered done.
        backup.checkLockFile(true);
        return;
    }

    /// This is the first change of the destination.
    params.check_owner();
    backup.createLockFile();
    FailPointInjection::pauseFailPoint(FailPoints::smt_resumable_backup_pause_after_lock_file);
    fiu_do_on(FailPoints::backup_from_snapshot_fail_after_lock_file_creation,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_from_snapshot_fail_after_lock_file_creation is triggered");
    });
}

void BackupResumer::cleanupAfterFailure()
{
    bool owned = false;
    try
    {
        params.check_owner();
        owned = true;
    }
    catch (...)
    {
        tryLogCurrentException(backup.log, "Cannot prove that this attempt still owns the backup, nothing is cleaned up");
    }

    bool lock_left = false;
    if (!owned || params.continuing_existing_progress)
    {
        /// All the attempts write the same contents to the lock file, so it may belong to another one.
        /// BackupImpl::open calls tryRemoveOwnLockFile after this, now it does nothing.
        backup.own_lock_cleanup_result = false;
        lock_left = true;
    }
    else if (backup.created_own_lock_file)
        lock_left = !backup.tryRemoveOwnLockFile();

    try
    {
        params.on_open_failed(lock_left);
    }
    catch (...)
    {
        tryLogCurrentException(backup.log, "Cannot remove the progress of a backup whose destination was not opened");
    }
}

}

#endif
