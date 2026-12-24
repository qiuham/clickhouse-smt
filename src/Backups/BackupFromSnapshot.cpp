#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Backups/BackupFromSnapshot.h>

#include <Backups/BackupFactory.h>
#include <Backups/BackupFileInfo.h>
#include <Backups/BackupInfo.h>
#include <Backups/BackupKeeperSettings.h>
#include <Backups/BackupSettings.h>
#include <Backups/BackupsHelper.h>
#include <Backups/WithRetries.h>
#include <Common/Exception.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/FailPoint.h>
#include <Common/LocalDateTime.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/IDisk.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/WithFileSize.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/StorageSharedMergeTree.h>
#include <base/hex.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <functional>
#include <set>
#include <string_view>
#include <unordered_map>

#include <fmt/ranges.h>


namespace DB
{

namespace FailPoints
{
    extern const char backup_from_snapshot_pause_before_holder_multi[];
    extern const char smt_resumable_backup_pause_before_owner_multi[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int AZURE_OBJECT_CHANGED_DURING_READ;
    extern const int BACKUP_ALREADY_EXISTS;
    extern const int BACKUP_DAMAGED;
    extern const int BACKUP_ENTRY_NOT_FOUND;
    extern const int BACKUP_NOT_FOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_RESTORE_TO_NONENCRYPTED_DISK;
    extern const int CORRUPTED_DATA;
    extern const int FAILED_TO_SYNC_BACKUP_OR_RESTORE;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int S3_OBJECT_CHANGED_DURING_READ;
    extern const int TIMEOUT_EXCEEDED;
    extern const int WRONG_BACKUP_SETTINGS;
}

namespace
{

constexpr std::string_view CHECKSUMS_FILE_NAME = "checksums.txt";

[[noreturn]] void throwSnapshotNotCommitted(const String & snapshot_id)
{
    throw Exception(
        ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
        "Snapshot {} is not committed in this service: it is unlocked already, or it belongs to another service", snapshot_id);
}

[[noreturn]] void throwObjectRemoved(const SnapshotFile & file, const String & details = {})
{
    throw Exception(
        ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
        "Object {} of file {} of the snapshot doesn't exist in the object storage{}", file.object_key, quoteString(file.name), details);
}

/// Another object was seen instead of the expected one.
bool isObjectChangedDuringRead(int exception_code)
{
    return exception_code == ErrorCodes::S3_OBJECT_CHANGED_DURING_READ || exception_code == ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ;
}

/// The operation was stopped by the user or by a limit, whatever happened to the source.
bool isStoppedOperation(int exception_code)
{
    return exception_code == ErrorCodes::QUERY_WAS_CANCELLED || exception_code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT
        || exception_code == ErrorCodes::TIMEOUT_EXCEEDED || exception_code == ErrorCodes::MEMORY_LIMIT_EXCEEDED;
}

/// The directory of a file with the trailing slash, empty for a file in the root.
std::string_view getDirectoryOfFile(std::string_view name)
{
    const size_t pos = name.rfind('/');
    return pos == std::string_view::npos ? std::string_view{} : name.substr(0, pos + 1);
}

/// Calls `func(0)`, ..., `func(count - 1)` in `thread_pool`, rethrows the first exception.
void runInThreadPool(
    ThreadPool & thread_pool, const QueryStatusPtr & process_list_element, size_t count, const std::function<void(size_t)> & func)
{
    std::atomic_bool failed = false;
    ThreadPoolCallbackRunnerLocal<void> runner(thread_pool, ThreadName::BACKUP_WORKER);
    for (size_t i = 0; i != count; ++i)
    {
        if (failed)
            break;

        /// The references are to objects that are destroyed after `runner`.
        runner.enqueueAndKeepTrack([&failed, &process_list_element, &func, i, current_component = Coordination::getCurrentComponent()]()
        {
            if (failed)
                return;
            auto component_guard = Coordination::setCurrentComponent(current_component);
            try
            {
                checkBackupIsNotStopped(process_list_element);
                func(i);
            }
            catch (...)
            {
                failed = true;
                throw;
            }
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();
}

DiskPtr findSnapshotSourceDisk(const IBackup & snapshot, const ContextPtr & context)
{
    std::vector<SnapshotSourceDisk> candidates;
    for (const auto & [name, disk] : context->getDisksMap())
    {
        /// Other disks have no metadata storage to ask about.
        if (!isDiskObjectStorage(disk))
            continue;
        SnapshotSourceDisk candidate;
        /// Returns why the parts of a snapshot cannot be on this disk.
        if (readSnapshotMountDisk(disk, candidate.identity) || !isSnapshotMountDiskOfBackup(candidate.identity, snapshot))
            continue;
        candidate.name = name;
        candidate.disk = disk;
        candidate.is_cached = disk->getDataSourceDescription().is_cached;
        candidates.push_back(std::move(candidate));
    }
    return chooseSnapshotSourceDisk(candidates, snapshot.getOriginalEndpoint(), snapshot.getOriginalNamespace()).disk;
}

/// Checks the objects and remembers their ETags. Hard links make several files refer to one object, it is asked about once.
void checkSnapshotObjects(std::vector<SnapshotFile> & files, ThreadPool & thread_pool, const QueryStatusPtr & process_list_element)
{
    const auto first_files = findFirstFilesOfSnapshotObjects(files);
    std::vector<size_t> objects;
    for (size_t i = 0; i != files.size(); ++i)
        if (!files[i].object_key.empty() && first_files[i] == i)
            objects.push_back(i);

    runInThreadPool(thread_pool, process_list_element, objects.size(), [&](size_t i)
    {
        auto & file = files[objects[i]];
        const auto metadata = file.disk->getObjectStorage()->tryGetObjectMetadata(file.object_key, /*with_tags=*/ false);
        if (!metadata)
            throwObjectRemoved(file);
        if (!metadata->is_size_known || metadata->size_bytes != file.size)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Object {} of file {} of the snapshot has unexpected size {}, must be {}",
                file.object_key, quoteString(file.name),
                metadata->is_size_known ? std::to_string(metadata->size_bytes) : "unknown", file.size);
        /// Without an ETag a replacement of the object can't be detected.
        if (metadata->etag.empty())
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Object {} of file {} of the snapshot has no ETag, can't read it safely", file.object_key, quoteString(file.name));
        file.etag = metadata->etag;
    });

    for (size_t i = 0; i != files.size(); ++i)
        if (first_files[i] != i)
            files[i].etag = files[first_files[i]].etag;
}

/// Checks the files stored in the snapshot itself: nothing pins them, and most destinations copy as many bytes as they are told to,
/// so a file that is longer than the metadata of the snapshot says would be cut silently.
void checkInlineSnapshotFiles(
    const IBackup & snapshot, const std::vector<SnapshotFile> & files, ThreadPool & thread_pool, const QueryStatusPtr & process_list_element)
{
    /// Files with the same size and checksum are stored once.
    std::set<IBackup::SizeAndChecksum> seen;
    std::vector<size_t> inline_files;
    for (size_t i = 0; i != files.size(); ++i)
    {
        const auto & file = files[i];
        if (!file.object_key.empty() || !file.size)
            continue;
        const UInt128 checksum = snapshot.getFileChecksum(file.name);
        /// Different files of the same size would be taken for one file.
        if (!checksum)
            throw Exception(ErrorCodes::BACKUP_DAMAGED, "File {} of the snapshot has no checksum", quoteString(file.name));
        if (seen.emplace(file.size, checksum).second)
            inline_files.push_back(i);
    }

    runInThreadPool(thread_pool, process_list_element, inline_files.size(), [&](size_t i)
    {
        const auto & file = files[inline_files[i]];
        std::unique_ptr<ReadBufferFromFileBase> in;
        try
        {
            in = readSnapshotFile(file, {});
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::CANNOT_RESTORE_TO_NONENCRYPTED_DISK)
                throw;
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "File {} of the snapshot is encrypted by disk, BACKUP FROM SNAPSHOT doesn't support that", quoteString(file.name));
        }

        /// The data is read here only if there is no other way to know its size.
        const auto actual_size = tryGetFileSizeFromReadBuffer(*in);
        if (actual_size ? *actual_size != file.size : (in->tryIgnore(file.size) != file.size || !in->eof()))
            throw Exception(ErrorCodes::BACKUP_DAMAGED,
                "The size of file {} of the snapshot is {}, must be {}",
                quoteString(file.name), actual_size ? std::to_string(*actual_size) : "different", file.size);
    });
}

/// Exactly "YYYY-MM-DD hh:mm:ss". The timestamp gets to the metadata as is, and the reader of the metadata has a looser parser.
bool isValidTimestampText(const String & text)
{
    if (text.size() != 19)
        return false;
    const LocalDateTime time(text.data(), text.size());
    return time.toString() == text && time.year() >= 1970 && time.year() <= 9999 && time.month() >= 1 && time.month() <= 12 && time.day() >= 1
        && time.day() <= DateLUT::instance().daysInMonth(static_cast<Int16>(time.year()), time.month())
        && time.hour() <= 23 && time.minute() <= 59 && time.second() <= 59;
}

String readChecksumsFile(const SnapshotFile & file, const ReadSettings & read_settings)
{
    String data;
    bool is_longer = false;
    try
    {
        auto in = readSnapshotFile(file, read_settings.adjustBufferSize(file.size));
        {
            LimitReadBuffer limited(*in, {.read_no_more = file.size});
            readStringUntilEOF(data, limited);
        }
        is_longer = !in->eof();
    }
    catch (...)
    {
        throwIfSnapshotFileChanged(file);
        throw;
    }
    if (data.size() != file.size || is_longer)
        throw Exception(ErrorCodes::BACKUP_DAMAGED,
            "File {} of the snapshot has {}{} bytes, must be {}",
            quoteString(file.name), is_longer ? "more than " : "", data.size(), file.size);
    return data;
}

/// The checksums of the files that refer to objects: the snapshot has none for them (6d design 4.4). The values are the ones an ordinary
/// BACKUP of the same parts has, that's why the result can be a base backup. nullopt: must be calculated from the data.
std::vector<std::optional<UInt128>> getChecksumsOfSnapshotObjects(
    const std::vector<SnapshotFile> & files,
    bool allow_checksums_from_remote_paths,
    const ReadSettings & read_settings,
    ThreadPool & thread_pool,
    const QueryStatusPtr & process_list_element)
{
    auto find_file = [&](const String & name) -> std::optional<size_t>
    {
        auto it = std::lower_bound(
            files.begin(), files.end(), name, [](const SnapshotFile & file, const String & value) { return file.name < value; });
        if (it == files.end() || it->name != name)
            return std::nullopt;
        return static_cast<size_t>(it - files.begin());
    };

    /// Every directory has its own `checksums.txt`, a projection too.
    std::set<std::string_view> directories;
    for (const auto & file : files)
        if (!file.object_key.empty())
            directories.insert(getDirectoryOfFile(file.name));

    struct ChecksumsFile
    {
        std::string_view directory;
        size_t index;
    };
    std::vector<ChecksumsFile> checksums_files;
    for (const auto & directory : directories)
        if (const auto index = find_file(String(directory) + String(CHECKSUMS_FILE_NAME)))
            checksums_files.push_back({directory, *index});

    std::vector<std::optional<UInt128>> res(files.size());
    runInThreadPool(thread_pool, process_list_element, checksums_files.size(), [&](size_t i)
    {
        const auto & file = files[checksums_files[i].index];
        const auto checksums = parseSnapshotPartChecksums(readChecksumsFile(file, read_settings), file.name);
        for (const auto & [name, listed] : checksums.files)
        {
            /// Only the files of this directory, so no two threads write the same element of `res`. A projection is listed as
            /// a whole, and a listed file may be absent, as for an ordinary BACKUP.
            if (name.contains('/'))
                continue;
            if (const auto index = find_file(String(checksums_files[i].directory) + name))
                res[*index] = getSnapshotFileChecksum(listed, files[*index].size, files[*index].name);
        }
    });

    if (allow_checksums_from_remote_paths)
    {
        /// A file with an object key is always one object (`singleObjectKey` in StorageSharedMergeTree.cpp).
        for (size_t i = 0; i != files.size(); ++i)
            if (!res[i] && !files[i].object_key.empty())
                res[i] = updateChecksumFromRemotePath(0, files[i].object_key, files[i].size);
    }
    return res;
}

}

void checkBackupFromSnapshotQuery(const ASTBackupQuery & query, const BackupSettings & backup_settings)
{
    if (!query.cluster.empty() || backup_settings.internal)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "BACKUP FROM SNAPSHOT is not supported with ON CLUSTER");
    if (backup_settings.experimental_lightweight_snapshot)
        throw Exception(ErrorCodes::WRONG_BACKUP_SETTINGS,
            "The setting experimental_lightweight_snapshot cannot be used with BACKUP FROM SNAPSHOT");
    if (backup_settings.base_backup_info)
        throw Exception(ErrorCodes::WRONG_BACKUP_SETTINGS, "The setting base_backup cannot be used with BACKUP FROM SNAPSHOT");
    if (backup_settings.structure_only)
        throw Exception(ErrorCodes::WRONG_BACKUP_SETTINGS, "The setting structure_only cannot be used with BACKUP FROM SNAPSHOT");
}

BackupInfo prepareLocatorForBackupFromSnapshot(const BackupInfo & backup_info, const ContextPtr & context)
{
    BackupInfo res = backup_info.freezeNamedCollection(context);
    res.name_for_logging = res.id_arg.empty()
        ? res.withoutS3Credentials(context).toStringForLogging()
        : getSnapshotBackupDestination(res, context);
    return res;
}

void checkBackupIsSnapshot(const IBackup & backup)
{
    /// An ordinary backup may have any id, including the id of a committed snapshot, so the format is checked too.
    if (!backup.isLightweightSnapshot() || !isValidSnapshotId(backup.getBackupId()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The backup (id '{}') is not a lightweight snapshot", backup.getBackupId());
    if (backup.hasBaseBackup())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The backup (id '{}') has a base backup: a lightweight snapshot is never incremental", backup.getBackupId());
}

SnapshotBackupHolderNode::SnapshotBackupHolderNode(
    zkutil::ZooKeeperPtr zookeeper_, const String & snapshot_id, const SnapshotBackupHolder & holder)
    : zookeeper(std::move(zookeeper_))
{
    const String committed_path = snapshotCommittedPath(snapshot_id);
    Coordination::Stat stat;
    if (!zookeeper->exists(committed_path, &stat))
        throwSnapshotNotCommitted(snapshot_id);

    FailPointInjection::pauseFailPoint(FailPoints::backup_from_snapshot_pause_before_holder_multi);

    const String path = snapshotBackupHolderPath(snapshot_id, toString(UUIDHelpers::generateV4()));
    Coordination::Requests ops;
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(committed_path, /*version=*/ -1, stat.czxid));
    ops.emplace_back(zkutil::makeCreateRequest(path, serializeSnapshotBackupHolder(holder), zkutil::CreateMode::Ephemeral));
    Coordination::Responses responses;
    /// If the answer is lost, this throws, and the node goes away together with the session.
    const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    if (code != Coordination::Error::ZOK)
    {
        if (zkutil::getFailedOpIndex(code, responses) == 0)
            throwSnapshotNotCommitted(snapshot_id);
        zkutil::KeeperMultiException::check(code, ops, responses);
    }
    node = zkutil::EphemeralNodeHolder::existing(path, *zookeeper);
}

String getSnapshotBackupDestination(const BackupInfo & backup_info, const ContextPtr & context)
{
    /// These engines have no persistent identity.
    if (backup_info.backup_engine_name == "Memory" || backup_info.backup_engine_name == "Null")
        return backup_info.backup_engine_name;
    return BackupFactory::instance().getDestinationIdentity(backup_info, context);
}

BackupEntries makeBackupEntriesFromSnapshot(
    const BackupPtr & snapshot,
    const BackupSettings & backup_settings,
    const ReadSettings & read_settings,
    const ContextPtr & context,
    ThreadPool & thread_pool,
    const QueryStatusPtr & process_list_element)
{
    /// Sorted by name.
    const Strings names = snapshot->listFiles("", /*recursive=*/ true);

    DiskPtr disk;
    std::vector<SnapshotFile> files;
    files.reserve(names.size());
    for (const auto & name : names)
    {
        SnapshotFile file;
        file.snapshot = snapshot;
        file.name = name;
        file.size = snapshot->getFileSize(name);
        file.object_key = snapshot->getObjectKey(name);
        if (!file.object_key.empty())
        {
            /// A snapshot whose files are all inline doesn't need the disk.
            if (!disk)
                disk = findSnapshotSourceDisk(*snapshot, context);
            file.disk = disk;
        }
        files.push_back(std::move(file));
    }

    checkSnapshotObjects(files, thread_pool, process_list_element);
    checkInlineSnapshotFiles(*snapshot, files, thread_pool, process_list_element);
    const auto checksums = getChecksumsOfSnapshotObjects(
        files, backup_settings.allow_checksums_from_remote_paths, read_settings, thread_pool, process_list_element);

    BackupEntries entries;
    entries.reserve(files.size());
    for (size_t i = 0; i != files.size(); ++i)
    {
        auto checksum = files[i].object_key.empty() ? std::make_optional(snapshot->getFileChecksum(names[i])) : checksums[i];
        entries.emplace_back(names[i], std::make_shared<BackupEntryFromSnapshot>(std::move(files[i]), checksum));
    }
    return entries;
}

void throwIfSnapshotFileChanged(const SnapshotFile & file)
{
    if (file.object_key.empty())
        return;

    const int exception_code = getCurrentExceptionCode();
    if (isStoppedOperation(exception_code))
        return;
    const String details = ": " + getCurrentExceptionMessage(/*with_stacktrace=*/ false);

    std::optional<ObjectMetadata> metadata;
    if (!isObjectChangedDuringRead(exception_code))
    {
        try
        {
            metadata = file.disk->getObjectStorage()->tryGetObjectMetadata(file.object_key, /*with_tags=*/ false);
        }
        catch (...)
        {
            tryLogCurrentException("BackupFromSnapshot", fmt::format("Cannot check object {} after an error", file.object_key));
            return;
        }
    }

    switch (findSnapshotObjectProblem(exception_code, metadata, file.size, file.etag))
    {
        case SnapshotObjectProblem::None:
            return;
        case SnapshotObjectProblem::Removed:
            throwObjectRemoved(file, details);
        case SnapshotObjectProblem::Replaced:
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Object {} of file {} of the snapshot was replaced while it was being copied{}",
                file.object_key, quoteString(file.name), details);
    }
}

std::vector<size_t> findFirstFilesOfSnapshotObjects(const std::vector<SnapshotFile> & files)
{
    std::vector<size_t> res(files.size());
    std::unordered_map<std::string_view, size_t> first_file_of_object;
    for (size_t i = 0; i != files.size(); ++i)
    {
        const auto & file = files[i];
        res[i] = i;
        if (file.object_key.empty())
            continue;
        if (!file.size)
            throw Exception(ErrorCodes::BACKUP_DAMAGED,
                "File {} of the snapshot is empty, but refers to object {}", quoteString(file.name), file.object_key);

        const auto [it, inserted] = first_file_of_object.emplace(file.object_key, i);
        res[i] = it->second;
        if (inserted)
        {
            /// True if any of the files that refer to the object is marked as encrypted.
            if (file.snapshot->isFileEncryptedByDisk(file.object_key))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Object {} of file {} of the snapshot is encrypted by disk, BACKUP FROM SNAPSHOT doesn't support that",
                    file.object_key, quoteString(file.name));
        }
        else if (const auto & first = files[it->second]; first.size != file.size)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Files {} and {} of the snapshot refer to the same object {}, but have different sizes {} and {}",
                quoteString(first.name), quoteString(file.name), file.object_key, first.size, file.size);
    }
    return res;
}

String serializeResumableBackupProgress(const ResumableBackupProgress & progress)
{
    return serializeSnapshotMountRecord({
        {"destination", progress.destination},
        {"fingerprint", progress.fingerprint},
        {"snapshot_id", progress.snapshot_id},
        {"backup_uuid", progress.backup_uuid},
        {"timestamp", progress.timestamp},
        {"files_done", std::to_string(progress.files_done)}});
}

std::optional<ResumableBackupProgress> tryParseResumableBackupProgress(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(
        data, {"destination", "fingerprint", "snapshot_id", "backup_uuid", "timestamp", "files_done"});
    if (!values)
        return std::nullopt;

    ResumableBackupProgress progress;
    const String & files_done = (*values)[5];
    const auto [end, error] = std::from_chars(files_done.data(), files_done.data() + files_done.size(), progress.files_done);
    if (error != std::errc{} || end != files_done.data() + files_done.size())
        return std::nullopt;

    progress.destination = std::move((*values)[0]);
    progress.fingerprint = std::move((*values)[1]);
    progress.snapshot_id = std::move((*values)[2]);
    progress.backup_uuid = std::move((*values)[3]);
    progress.timestamp = std::move((*values)[4]);
    if (progress.destination.empty() || progress.fingerprint.empty() || !isValidSnapshotId(progress.snapshot_id)
        || !isCanonicalUUIDString(progress.backup_uuid) || !isValidTimestampText(progress.timestamp))
        return std::nullopt;
    return progress;
}

void checkSettingsOfResumableBackupFromSnapshot(const ASTBackupQuery & query)
{
    const auto is_specified = [&](std::string_view name)
    {
        return query.settings && query.settings->as<const ASTSetQuery &>().changes.tryGet(name);
    };
    /// The id of the operation can't be used twice on one server, and it would get to the metadata, which must be the same after a rerun.
    if (is_specified("id") || is_specified("backup_uuid"))
        throw Exception(ErrorCodes::WRONG_BACKUP_SETTINGS,
            "The settings id and backup_uuid cannot be used with resumable_backup_from_snapshot: every attempt gets a new id, and the backup "
            "keeps the UUID of the first one");
}

void checkDestinationOfResumableBackupFromSnapshot(const BackupInfo & backup_info, const ContextPtr & context)
{
    const bool is_s3 = backup_info.backup_engine_name == "S3";
    Strings components;
    if (is_s3 || backup_info.backup_engine_name == "AzureBlobStorage")
        components = BackupFactory::instance().getDestinationIdentityComponents(backup_info, context);
    const auto has_component = [&](std::string_view component) { return std::ranges::find(components, component) != components.end(); };

    if (!has_component("archive="))
        throw Exception(ErrorCodes::WRONG_BACKUP_SETTINGS,
            "The setting resumable_backup_from_snapshot is supported only for S3 and AzureBlobStorage destinations that are not archives");
    /// What is written would never be found by reading that version.
    if (is_s3 && !has_component("version_id="))
        throw Exception(ErrorCodes::WRONG_BACKUP_SETTINGS,
            "The destination of a backup with resumable_backup_from_snapshot cannot have versionId");
}

void checkBackupIsNotStopped(const QueryStatusPtr & process_list_element)
{
    if (process_list_element && !process_list_element->checkTimeLimit())
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while making a backup from a snapshot");
}

String getResumableBackupProgressPath(const BackupInfo & backup_info, const ContextPtr & context)
{
    String root = context->getConfigRef().getString("backups.zookeeper_path", "/clickhouse/backups");
    while (root.ends_with('/'))
        root.pop_back();
    const String destination = getSnapshotBackupDestination(backup_info, context);
    return root + "/resumable/" + sipHash128String(destination.data(), destination.size());
}

void createAncestorsOfResumableBackupProgress(
    const String & progress_path, const ContextPtr & context, const QueryStatusPtr & process_list_element)
{
    WithRetries with_retries(
        getLogger("BackupFromSnapshot"),
        [global_context = context->getGlobalContext()] { return global_context->getZooKeeper(); },
        BackupKeeperSettings(context),
        process_list_element);
    auto holder = with_retries.createRetriesControlHolder("createAncestorsOfResumableBackupProgress", WithRetries::kInitialization);
    holder.retries_ctl.retryLoop([&, &zk = holder.faulty_zookeeper]()
    {
        with_retries.renewZooKeeper(zk);
        zk->createAncestors(progress_path);
    });
}

String getResumableBackupFingerprint(
    const UUID & snapshot_uuid, const BackupSettings & backup_settings, const BackupFileInfos & file_infos, const BackupEntries & entries)
{
    if (file_infos.size() != entries.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Number of file infos ({}) doesn't match the number of backup entries ({})", file_infos.size(), entries.size());

    SipHash hash;
    auto update_string = [&](std::string_view str)
    {
        hash.update(static_cast<UInt64>(str.size()));
        hash.update(str);
    };

    constexpr UInt64 format_version = 1;
    hash.update(format_version);
    hash.update(snapshot_uuid.toUnderType());
    hash.update(static_cast<UInt8>(backup_settings.deduplicate_files));
    hash.update(static_cast<UInt64>(backup_settings.data_file_name_generator));
    hash.update(static_cast<UInt64>(backup_settings.data_file_name_prefix_length.value_or(0)));
    update_string(backup_settings.s3_storage_class);
    hash.update(static_cast<UInt64>(file_infos.size()));
    for (size_t i = 0; i != file_infos.size(); ++i)
    {
        const auto & info = file_infos[i];
        const auto & file = typeid_cast<const BackupEntryFromSnapshot &>(*entries[i].second).getSnapshotFile();
        update_string(info.file_name);
        hash.update(info.size);
        hash.update(info.checksum);
        update_string(info.data_file_name);
        update_string(file.object_key);
        update_string(file.etag);
    }
    return getHexUIntLowercase(hash.get128());
}

size_t findResumableBackupBatchEnd(const BackupFileInfos & file_infos, size_t begin, UInt64 max_files, UInt64 max_new_bytes)
{
    UInt64 new_bytes = 0;
    size_t end = begin;
    while (end != file_infos.size() && end - begin < max_files && new_bytes < max_new_bytes)
    {
        const auto & info = file_infos[end];
        const UInt64 file_new_bytes = info.data_file_index == end ? info.size : 0;
        /// A file that is too big for any batch gets its own one.
        if (end != begin && file_new_bytes > max_new_bytes - new_bytes)
            break;
        new_bytes += file_new_bytes;
        ++end;
    }
    return end;
}

void addHowToGiveUpResumableBackup(Exception & e, const BackupInfo & backup_info, const ContextPtr & context)
{
    /// The snapshot is unlocked, or its metadata or objects are removed; the lock file is gone; something else is at the destination.
    if (e.code() != ErrorCodes::BACKUP_NOT_FOUND && e.code() != ErrorCodes::BACKUP_ENTRY_NOT_FOUND
        && e.code() != ErrorCodes::FAILED_TO_SYNC_BACKUP_OR_RESTORE
        && e.code() != ErrorCodes::BACKUP_ALREADY_EXISTS && e.code() != ErrorCodes::CORRUPTED_DATA)
        return;
    try
    {
        const String progress_path = getResumableBackupProgressPath(backup_info, context);
        if (!context->getGlobalContext()->getZooKeeper()->exists(progress_path))
            return;
        e.addMessage(
            "There is an unfinished resumable backup at this destination. If it can't be continued, make the backup to a new destination: "
            "this is the only supported way to give it up, and nothing has to be cleaned up for that. When no attempt is running, its "
            "progress in Keeper can be released with: clickhouse keeper-client -q \"rmr '{}'\". This releases only the progress, it doesn't "
            "make the old destination safe to use again", progress_path);
    }
    catch (...)
    {
        tryLogCurrentException("BackupFromSnapshot", "Cannot check the progress of a resumable backup");
    }
}

ResumableBackupOwner::ResumableBackupOwner(
    zkutil::ZooKeeperPtr zookeeper_, const String & progress_path_, const ResumableBackupProgress & new_progress)
    : zookeeper(std::move(zookeeper_))
    , progress_path(progress_path_)
    , owner_path(progress_path + "/owner")
    , token(toString(UUIDHelpers::generateV4()))
    , log(getLogger("ResumableBackupOwner"))
{
    try
    {
        claim(new_progress);
        installWatch();
    }
    catch (...)
    {
        /// The claim may have been applied even if it failed here. `release` removes the nodes only if the owner has our token.
        release();
        throw;
    }
}

ResumableBackupOwner::~ResumableBackupOwner()
{
    release();
}

void ResumableBackupOwner::claim(const ResumableBackupProgress & new_progress)
{
    constexpr size_t max_rounds = 10;
    for (size_t round = 0; round != max_rounds; ++round)
    {
        String data;
        Coordination::Stat stat;
        const bool exists = zookeeper->tryGet(progress_path, data, &stat);

        ResumableBackupProgress claimed = new_progress;
        Coordination::Requests ops;
        if (exists)
        {
            if (zookeeper->exists(owner_path))
                throw Exception(ErrorCodes::ABORTED,
                    "Another attempt of this backup is running. If it has just crashed, wait until its Keeper session expires. "
                    "Its progress is at {} in Keeper", progress_path);

            auto parsed = tryParseResumableBackupProgress(data);
            if (!parsed)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The progress of a resumable backup at {} in Keeper is malformed", progress_path);
            if (parsed->destination != new_progress.destination || parsed->fingerprint != new_progress.fingerprint)
                throw Exception(ErrorCodes::BACKUP_ALREADY_EXISTS,
                    "The unfinished backup at this destination was made from another snapshot (it was '{}', now it's '{}'), with other settings "
                    "that affect its contents, or the objects of the snapshot were replaced: it cannot be continued",
                    parsed->snapshot_id, new_progress.snapshot_id);
            claimed = std::move(*parsed);
            ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(progress_path, stat.version, stat.czxid));
        }
        else
            ops.emplace_back(zkutil::makeCreateRequest(
                progress_path, serializeResumableBackupProgress(claimed), zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(owner_path, token, zkutil::CreateMode::Ephemeral));

        /// `release` needs it if this request is applied but its answer is lost.
        continuing_existing_progress = exists;
        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        try
        {
            code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_INFO(log, "The answer to the claim of {} was lost ({}), checking the result", progress_path, e.code);
            /// Throws if the session is gone, the node goes away with it.
            String owner_data;
            if (!zookeeper->tryGet(owner_path, owner_data) || owner_data != token)
                continue;
        }

        if (code == Coordination::Error::ZOK)
        {
            progress = std::move(claimed);
            return;
        }
        /// The state has changed, look again.
        if (code != Coordination::Error::ZNODEEXISTS && code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }
    throw Exception(ErrorCodes::ABORTED, "The progress of the backup at {} in Keeper keeps changing, retry later", progress_path);
}

void ResumableBackupOwner::installWatch()
{
    /// Nobody but the owner changes the progress, so it is still the one that was claimed.
    Coordination::Stat stat;
    if (!zookeeper->exists(progress_path, &stat))
        throwNotOwner();
    progress_czxid = stat.czxid;
    progress_version = stat.version;

    String data;
    if (!zookeeper->tryGet(owner_path, data, &stat) || data != token)
        throwNotOwner();
    owner_czxid = stat.czxid;

    /// The node is never written again, so any event means that it is gone or that the session is over.
    auto callback = std::make_shared<Coordination::WatchCallback>(
        [lost = owner_lost](const Coordination::WatchResponse &) { lost->store(true); });
    if (!zookeeper->existsWatch(owner_path, &stat, callback) || stat.czxid != owner_czxid)
    {
        owner_lost->store(true);
        throwNotOwner();
    }
}

void ResumableBackupOwner::throwNotOwner() const
{
    throw Exception(ErrorCodes::ABORTED,
        "This attempt of the backup doesn't own its progress at {} in Keeper anymore: the Keeper session was lost, or the node was removed. "
        "Run the same query again to continue", progress_path);
}

void ResumableBackupOwner::checkOwner() const
{
    /// All the queries of the server share the session, so its id doesn't tell whose node it is.
    String data;
    Coordination::Stat stat;
    if (!zookeeper->tryGet(owner_path, data, &stat) || stat.czxid != owner_czxid || data != token)
        throwNotOwner();
}

bool ResumableBackupOwner::isLocallyOwned() const
{
    return !owner_lost->load() && !zookeeper->expired();
}

void ResumableBackupOwner::checkLocallyOwned() const
{
    if (!isLocallyOwned())
        throwNotOwner();
}

ResumableBackupOwner::MultiResult ResumableBackupOwner::tryMultiAsOwner(const Coordination::Requests & requests)
{
    Coordination::Requests ops{StorageSharedMergeTree::makeCheckStatRequest(owner_path, /*version=*/ -1, owner_czxid)};
    ops.insert(ops.end(), requests.begin(), requests.end());
    FailPointInjection::pauseFailPoint(FailPoints::smt_resumable_backup_pause_before_owner_multi);
    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    if (code == Coordination::Error::ZOK)
        return MultiResult::Applied;
    const size_t failed_index = zkutil::getFailedOpIndex(code, responses);
    if (failed_index == 0)
        return MultiResult::NotOwner;
    LOG_WARNING(log, "Request #{} of the owner of {} has failed: {}", failed_index, progress_path, code);
    return MultiResult::RequestFailed;
}

void ResumableBackupOwner::multiAsOwner(const Coordination::Requests & requests)
{
    switch (tryMultiAsOwner(requests))
    {
        case MultiResult::Applied:
            return;
        case MultiResult::NotOwner:
            throwNotOwner();
        case MultiResult::RequestFailed:
            throw Exception(ErrorCodes::ABORTED,
                "The progress of the backup at {} in Keeper was changed or removed by somebody else", progress_path);
    }
}

void ResumableBackupOwner::saveCheckpoint(UInt64 files_done)
{
    keepProgress();
    auto new_progress = progress;
    new_progress.files_done = files_done;
    const String data = serializeResumableBackupProgress(new_progress);
    int32_t new_version = progress_version + 1;
    try
    {
        multiAsOwner({zkutil::makeSetRequest(progress_path, data, progress_version)});
    }
    catch (const Coordination::Exception & e)
    {
        LOG_INFO(log, "The answer to the checkpoint of {} was lost ({}), checking the result", progress_path, e.code);
        String actual_data;
        Coordination::Stat stat;
        if (!zookeeper->tryGet(progress_path, actual_data, &stat) || stat.czxid != progress_czxid || actual_data != data)
            throw;
        checkOwner();
        new_version = stat.version;
    }
    progress = std::move(new_progress);
    progress_version = new_version;
}

void ResumableBackupOwner::removeWithProgress()
{
    try
    {
        multiAsOwner({zkutil::makeRemoveRequest(owner_path, -1), zkutil::makeRemoveRequest(progress_path, progress_version)});
    }
    catch (const Coordination::Exception & e)
    {
        LOG_INFO(log, "The answer to the removal of {} was lost ({}), checking the result", progress_path, e.code);
        if (zookeeper->exists(progress_path))
            throw;
    }
    released = true;
}

void ResumableBackupOwner::release() noexcept
{
    if (released)
        return;
    released = true;

    /// The version of a progress without checkpoints is 0, so it doesn't matter if it wasn't read.
    bool remove_progress = !continuing_existing_progress && !keep_progress;
    constexpr size_t max_attempts = 3;
    for (size_t attempt = 0; attempt != max_attempts; ++attempt)
    {
        try
        {
            if (!owner_czxid || attempt)
            {
                /// The answer to the previous request was lost, or the czxid wasn't read.
                String data;
                Coordination::Stat stat;
                if (!zookeeper->tryGet(owner_path, data, &stat) || data != token)
                    return;
                owner_czxid = stat.czxid;
            }
            Coordination::Requests requests{zkutil::makeRemoveRequest(owner_path, -1)};
            if (remove_progress)
                requests.emplace_back(zkutil::makeRemoveRequest(progress_path, progress_version));
            switch (tryMultiAsOwner(requests))
            {
                case MultiResult::Applied:
                    return;
                case MultiResult::NotOwner:
                    LOG_INFO(log, "{} is not owned by this attempt anymore", owner_path);
                    return;
                case MultiResult::RequestFailed:
                    /// Somebody has changed the progress: leave it alone, but let another attempt start.
                    remove_progress = false;
                    break;
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot remove " + owner_path, LogsLevel::warning);
        }
    }
    LOG_WARNING(log, "{} stays until the Keeper session ends, the backup cannot be continued before that", owner_path);
}

SnapshotObjectProblem findSnapshotObjectProblem(
    int exception_code, const std::optional<ObjectMetadata> & metadata, UInt64 expected_size, const String & expected_etag)
{
    /// Even if the expected object is back already.
    if (isObjectChangedDuringRead(exception_code))
        return SnapshotObjectProblem::Replaced;
    if (!metadata)
        return SnapshotObjectProblem::Removed;
    if (!metadata->is_size_known || metadata->size_bytes != expected_size || metadata->etag != expected_etag)
        return SnapshotObjectProblem::Replaced;
    return SnapshotObjectProblem::None;
}

SnapshotSourceDisk chooseSnapshotSourceDisk(
    const std::vector<SnapshotSourceDisk> & candidates, const String & endpoint, const String & objects_namespace)
{
    if (candidates.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "No disk of this server has the objects of the snapshot: it was taken from endpoint '{}' and namespace '{}', and the disk must "
            "keep its metadata in Keeper and must not be encrypted", endpoint, objects_namespace);

    const auto * res = &candidates.front();
    bool ambiguous = false;
    Strings names;
    for (const auto & candidate : candidates)
    {
        names.push_back(candidate.name);
        ambiguous = ambiguous || !findSnapshotMountDiskDifference(candidates.front().identity, candidate.identity).empty();
        if (res->is_cached && !candidate.is_cached)
            res = &candidate;
    }
    if (ambiguous)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot tell which disk the snapshot was taken from: disks {} all have endpoint '{}' and namespace '{}'",
            fmt::join(names, ", "), endpoint, objects_namespace);
    return *res;
}

MergeTreeDataPartChecksums parseSnapshotPartChecksums(const String & data, const String & file_name)
{
    String reason;
    try
    {
        ReadBufferFromString in(data);
        assertString("checksums format version: ", in);
        /// All the versions have one digit.
        char version_digit = 0;
        readChar(version_digit, in);
        assertChar('\n', in);
        const size_t version = isNumericASCII(version_digit) ? static_cast<size_t>(version_digit - '0') : 0;

        MergeTreeDataPartChecksums checksums;
        if (version < 2 || version > 4)
            reason = fmt::format("format version {} is not supported", quoteString(String(1, version_digit)));
        else if (!checksums.read(in, version, /*strict=*/ true))
            reason = "the format is too old";
        else if (!in.eof())
            reason = "extra data at the end";
        else
            return checksums;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;
        reason = e.message();
    }
    throw Exception(ErrorCodes::BACKUP_DAMAGED, "Cannot parse file {} of the snapshot: {}", quoteString(file_name), reason);
}

UInt128 getSnapshotFileChecksum(const MergeTreeDataPartChecksum & listed, UInt64 size, const String & file_name)
{
    if (listed.file_size != size)
        throw Exception(ErrorCodes::BACKUP_DAMAGED,
            "The size of file {} of the snapshot is {}, but it is {} in checksums.txt", quoteString(file_name), size, listed.file_size);
    /// The hash of the bytes on disk, not of the uncompressed data.
    const UInt128 checksum = listed.file_hash;
    if (size && !checksum)
        throw Exception(ErrorCodes::BACKUP_DAMAGED, "File {} of the snapshot has no hash in checksums.txt", quoteString(file_name));
    return checksum;
}

}

#endif
