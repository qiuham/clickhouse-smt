#include "config.h"

#include <Backups/BackupImpl.h>

#include <Backups/BackupCoordinationLocal.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/BackupFactory.h>
#include <Backups/BackupFileInfo.h>
#include <Backups/BackupFromSnapshot.h>
#include <Backups/BackupIO_Default.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Core/ServerUUID.h>
#include <Disks/DiskLocal.h>
#include <IO/Archives/IArchiveWriter.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/S3Common.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <Common/tests/gtest_global_context.h>

#include <Poco/TemporaryFile.h>

#include <gtest/gtest.h>

#include <functional>
#include <limits>
#include <new>
#include <optional>
#include <unordered_map>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int BACKUP_ALREADY_EXISTS;
    extern const int BACKUP_DAMAGED;
    extern const int FAILED_TO_SYNC_BACKUP_OR_RESTORE;
    extern const int FAULT_INJECTED;
    extern const int INVALID_SHARD_ID;
    extern const int S3_ERROR;
}

namespace
{
struct ExceptionInfo
{
    String message;
    int error_code;
};

class FailingReadBuffer : public ReadBuffer
{
public:
    FailingReadBuffer() : ReadBuffer(nullptr, 0) {}

private:
    bool nextImpl() override { throw Exception(ErrorCodes::S3_ERROR, "Connection reset"); }
};

class FaultyBackupWriter final : public BackupWriterDefault
{
public:
    FaultyBackupWriter();
    ~FaultyBackupWriter() override = default;

    bool fileExists(const String & file_name) override;
    UInt64 getFileSize(const String & file_name) override;

    std::unique_ptr<WriteBuffer> writeFile(const String & file_name) override;
    std::unique_ptr<WriteBuffer> writeFileIfNotExists(const String & file_name) override;

    void copyFile(const String & destination, const String & source, size_t size) override;

    void copyFileFromDisk(
        const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length) override;

    void removeFile(const String & file_name) override;

    size_t getNumberOfThrownExceptions(const String & injection_point);

    std::unordered_map<String, ExceptionInfo> injected_exceptions;
    std::unordered_map<String, size_t> thrown_exceptions;
    size_t num_copies_from_disk = 0;

    static const String FILE_EXISTS_INJECTION_POINT;
    static const String READ_FILE_INJECTION_POINT;
    static const String WRITE_FILE_IF_NOT_EXISTS_INJECTION_POINT;

    /// Called by `writeFileIfNotExists` before it writes anything.
    std::function<void()> on_write_file_if_not_exists;
    /// So many calls of `fileExists` don't see the files yet.
    size_t num_stale_file_exists = 0;
    /// So many buffers returned by `readFile` fail when they are read, then `num_stale_file_exists` is set to that.
    size_t num_failing_reads = 0;
    size_t num_stale_file_exists_after_failing_read = 0;

private:
    std::unique_ptr<ReadBuffer> readFile(const String & file_name, size_t expected_file_size) override;

    void checkInjectedException(const String & injection_point);

    std::unordered_map<String, String> files;
};

const String FaultyBackupWriter::FILE_EXISTS_INJECTION_POINT = "fileExists";
const String FaultyBackupWriter::READ_FILE_INJECTION_POINT = "readFile";
const String FaultyBackupWriter::WRITE_FILE_IF_NOT_EXISTS_INJECTION_POINT = "writeFileIfNotExists";

FaultyBackupWriter::FaultyBackupWriter()
    : BackupWriterDefault(ReadSettings{}, WriteSettings{}, getLogger("FaultyBackupWriter"))
{}


bool FaultyBackupWriter::fileExists(const String & file_name)
{
    checkInjectedException(FILE_EXISTS_INJECTION_POINT);
    if (num_stale_file_exists)
    {
        --num_stale_file_exists;
        return false;
    }

    return files.contains(file_name);
}

UInt64 FaultyBackupWriter::getFileSize(const String & file_name)
{
    return files.at(file_name).size();
}

std::unique_ptr<WriteBuffer> FaultyBackupWriter::writeFile(const String & file_name)
{
    return std::make_unique<WriteBufferFromString>(files[file_name]);
}

std::unique_ptr<WriteBuffer> FaultyBackupWriter::writeFileIfNotExists(const String & file_name)
{
    checkInjectedException(WRITE_FILE_IF_NOT_EXISTS_INJECTION_POINT);
    if (files.contains(file_name))
        throw Exception(ErrorCodes::S3_ERROR, "File {} already exists", file_name);
    if (on_write_file_if_not_exists)
        on_write_file_if_not_exists();
    return writeFile(file_name);
}

void FaultyBackupWriter::copyFile(const String & destination, const String & source, size_t)
{
    files[destination] = files.at(source);
}

void FaultyBackupWriter::copyFileFromDisk(const String & path_in_backup, DiskPtr, const String &, bool, UInt64, UInt64)
{
    ++num_copies_from_disk;
    files[path_in_backup].clear();
}

void FaultyBackupWriter::removeFile(const String & file_name)
{
    files.erase(file_name);
}

size_t FaultyBackupWriter::getNumberOfThrownExceptions(const String & injection_point)
{
    const auto it = thrown_exceptions.find(injection_point);

    return it == thrown_exceptions.end() ? 0 : it->second;
}

std::unique_ptr<ReadBuffer> FaultyBackupWriter::readFile(const String & file_name, size_t)
{
    checkInjectedException(READ_FILE_INJECTION_POINT);
    if (num_failing_reads)
    {
        --num_failing_reads;
        num_stale_file_exists = num_stale_file_exists_after_failing_read;
        return std::make_unique<FailingReadBuffer>();
    }

    return std::make_unique<ReadBufferFromString>(files.at(file_name));
}

void FaultyBackupWriter::checkInjectedException(const String & injection_point)
{
    const auto it = injected_exceptions.find(injection_point);
    if (it == injected_exceptions.end())
    {
        return;
    }

    thrown_exceptions[injection_point]++;

    throw Exception(it->second.error_code, "{}", it->second.message);
}

void writeBackupEntry(BackupImpl & backup, const String & backup_entry_data)
{
    BackupFileInfo info;

    info.file_name = "backup";
    info.data_file_name = "data";
    info.data_file_index = 0;
    info.checksum = UInt128(0x1234ABCDULL) << 96;

    auto entry = std::make_shared<BackupEntryFromMemory>(backup_entry_data.data(), backup_entry_data.size());

    backup.writeFile(info, entry);
}

/// An entry that names a file on a disk and claims it is immutable.
class ImmutableFileEntry : public BackupEntryFromMemory
{
public:
    ImmutableFileEntry(DiskPtr disk_, bool from_snapshot_) : BackupEntryFromMemory("data"), disk(std::move(disk_)), from_snapshot(from_snapshot_) {}

    bool isFromImmutableFile() const override { return true; }
    bool isFromSnapshot() const override { return from_snapshot; }
    DiskPtr getDisk() const override { return disk; }
    String getFilePath() const override { return "file"; }

private:
    const DiskPtr disk;
    const bool from_snapshot;
};

BackupFactory::CreateParams getCreateParams(BackupConcurrencyCounters & backup_concurrency_counters)
{
    BackupFactory::CreateParams params;
    params.open_mode = IBackup::OpenMode::WRITE;
    params.backup_info = BackupInfo::fromString("S3('http://example.com/backup/')");
    params.context = getContext().context;
    params.backup_uuid = UUIDHelpers::generateV4();
    BackupSettings backup_settings;
    // BackupCoordinationLocal requires checksum name generator
    backup_settings.data_file_name_generator = BackupDataFileNameGeneratorType::Checksum;
    backup_settings.data_file_name_prefix_length = 3;

    params.backup_coordination = std::make_shared<BackupCoordinationLocal>(backup_settings, false, backup_concurrency_counters);
    return params;
}
}

class BackupImplLockFile : public testing::TestWithParam<String>
{
public:
    void SetUp() override;
    void TearDown() override;

    void createBackup();

protected:
    std::shared_ptr<FaultyBackupWriter> writer;
    BackupConcurrencyCounters backup_concurrency_counters;
    std::unique_ptr<BackupImpl> backup;
};

void BackupImplLockFile::SetUp()
{
    writer = std::make_shared<FaultyBackupWriter>();
}

void BackupImplLockFile::TearDown()
{
    if (!backup)
    {
        return;
    }

    // ~BackupImpl() asserts that backup is either corrupted or finalized.
    // Prevent assert from firing in case the test failed and backup was neither finalized nor corrupted.
    backup->setIsCorrupted();
}

void BackupImplLockFile::createBackup()
{
    backup = std::make_unique<BackupImpl>(getCreateParams(backup_concurrency_counters), BackupImpl::ArchiveParams{}, writer);
}

/// The files of a snapshot are never copied by their path on a disk, whatever else their entry says: that copy may be a native one,
/// which can't be conditional on the ETag.
TEST(BackupImplWriteFile, SnapshotEntryIsNotCopiedFromDisk)
{
    Poco::TemporaryFile temp_dir;
    temp_dir.createDirectories();
    const auto disk = std::make_shared<DiskLocal>("local_disk", temp_dir.path() + "/");

    for (bool from_snapshot : {false, true})
    {
        BackupConcurrencyCounters backup_concurrency_counters;
        auto writer = std::make_shared<FaultyBackupWriter>();
        BackupImpl backup(getCreateParams(backup_concurrency_counters), BackupImpl::ArchiveParams{}, writer);

        BackupFileInfo info;
        info.file_name = "file";
        info.data_file_name = "data";
        info.data_file_index = 0;
        info.size = 4;
        backup.writeFile(info, std::make_shared<ImmutableFileEntry>(disk, from_snapshot));

        EXPECT_EQ(writer->num_copies_from_disk, from_snapshot ? 0u : 1u);
        EXPECT_EQ(writer->getFileSize("data"), from_snapshot ? 4u : 0u);
        backup.setIsCorrupted();
    }
}

#if USE_MINIZIP
/// A zip writer doesn't check the size it is given.
TEST(BackupImplWriteFile, SnapshotEntryOfWrongSizeIsNotArchived)
{
    /// The entry has 4 bytes.
    for (UInt64 size : {3, 4, 100})
    {
        BackupConcurrencyCounters backup_concurrency_counters;
        auto writer = std::make_shared<FaultyBackupWriter>();
        BackupImpl::ArchiveParams archive_params;
        archive_params.archive_name = "backup.zip";
        archive_params.compression_level = IArchiveWriter::kDefaultCompressionLevel;
        BackupImpl backup(getCreateParams(backup_concurrency_counters), archive_params, writer);

        BackupFileInfo info;
        info.file_name = "file";
        info.data_file_name = "data";
        info.data_file_index = 0;
        info.size = size;
        int code = 0;
        try
        {
            backup.writeFile(info, std::make_shared<ImmutableFileEntry>(nullptr, /*from_snapshot_=*/ true));
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        EXPECT_EQ(code, size == 4 ? 0 : ErrorCodes::BACKUP_DAMAGED);
        backup.setIsCorrupted();
    }
}
#endif

#if CLICKHOUSE_CLOUD
namespace
{
/// What an attempt of a resumable backup that opens the destination finds and reports.
struct ResumableAttempt
{
    /// How many checks of the owner succeed before the ownership is lost.
    size_t successful_owner_checks = std::numeric_limits<size_t>::max();
    bool continuing = false;
    size_t files_done = 0;

    bool published = false;
    bool opened = false;
    std::optional<bool> lock_left = std::nullopt;

    /// Returns the error code.
    int open(const std::shared_ptr<FaultyBackupWriter> & writer, const UUID & uuid)
    {
        BackupConcurrencyCounters backup_concurrency_counters;
        auto params = getCreateParams(backup_concurrency_counters);
        params.backup_uuid = uuid;
        BackupResumeParams resume;
        resume.check_owner = [this]
        {
            if (!successful_owner_checks)
                throw Exception(ErrorCodes::ABORTED, "Not an owner");
            --successful_owner_checks;
        };
        resume.timestamp_text = "2026-12-25 00:00:00";
        resume.continuing_existing_progress = continuing;
        resume.files_done = files_done;
        resume.metadata_published = [this] { return published; };
        resume.on_metadata_published = [this] { published = true; };
        resume.on_opened = [this] { opened = true; };
        resume.on_open_failed = [this](bool lock_left_) { lock_left = lock_left_; };
        params.resume = resume;
        int code = 0;
        try
        {
            BackupImpl backup(params, BackupImpl::ArchiveParams{}, writer);
            backup.setIsCorrupted();
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        /// Exactly one of the two callbacks is called.
        EXPECT_EQ(opened, code == 0);
        EXPECT_EQ(lock_left.has_value(), code != 0);
        return code;
    }
};

void writeFileWithContents(FaultyBackupWriter & writer, const String & file_name, const String & contents)
{
    auto out = writer.writeFile(file_name);
    writeString(contents, *out);
    out->finalize();
}
}

namespace
{
String makeMetadata(const UUID & uuid)
{
    return "<config><version>1</version><deduplicate_files>1</deduplicate_files><timestamp>2026-12-25 00:00:00</timestamp><uuid>"
        + toString(uuid) + "</uuid><backup_id>" + toString(uuid) + "</backup_id><contents>"
        + "<file><name>a</name><size>0</size></file></contents></config>";
}
}

TEST(BackupImplResume, OpenDestination)
{
    const UUID uuid = UUIDHelpers::generateV4();
    const UUID other_uuid = UUIDHelpers::generateV4();

    {
        /// The lock file is created, and the next attempt finds it.
        auto writer = std::make_shared<FaultyBackupWriter>();
        EXPECT_EQ(ResumableAttempt{}.open(writer, uuid), 0);
        EXPECT_TRUE(writer->fileExists(".lock"));
        ResumableAttempt next{.continuing = true, .files_done = 5, .lock_left = std::nullopt};
        EXPECT_EQ(next.open(writer, uuid), 0);
        EXPECT_FALSE(next.published);

        ResumableAttempt foreign{.continuing = true, .files_done = 5, .lock_left = std::nullopt};
        EXPECT_EQ(foreign.open(writer, other_uuid), ErrorCodes::BACKUP_ALREADY_EXISTS);
        EXPECT_EQ(foreign.lock_left, true);
        EXPECT_TRUE(writer->fileExists(".lock"));
    }
    {
        /// The lock file has disappeared after some files were done.
        auto writer = std::make_shared<FaultyBackupWriter>();
        ResumableAttempt attempt{.continuing = true, .files_done = 5, .lock_left = std::nullopt};
        EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::FAILED_TO_SYNC_BACKUP_OR_RESTORE);
        EXPECT_EQ(attempt.lock_left, true);
    }
    {
        /// The metadata is published. The lock file isn't needed.
        auto writer = std::make_shared<FaultyBackupWriter>();
        writeFileWithContents(*writer, ".backup", makeMetadata(uuid));
        ResumableAttempt attempt{.continuing = true, .files_done = 5, .lock_left = std::nullopt};
        EXPECT_EQ(attempt.open(writer, uuid), 0);
        EXPECT_TRUE(attempt.published);
        EXPECT_FALSE(writer->fileExists(".lock"));

        ResumableAttempt other;
        EXPECT_EQ(other.open(writer, other_uuid), ErrorCodes::BACKUP_ALREADY_EXISTS);
        EXPECT_FALSE(other.published);
        /// There is nothing to keep the new progress for.
        EXPECT_EQ(other.lock_left, false);

        /// The UUID isn't where it must be.
        const String uuid_field = "<uuid>" + toString(uuid) + "</uuid>";
        const String full = makeMetadata(uuid);
        const auto replace = [](String text, const String & from, const String & to)
        {
            return text.replace(text.find(from), from.size(), to);
        };
        const String version_field = "<version>1</version>";
        const String timestamp_field = "<timestamp>2026-12-25 00:00:00</timestamp>";
        const std::vector<String> bad_metadata = {
            "",
            uuid_field,
            /// Truncated.
            full.substr(0, full.size() - 1),
            full.substr(0, full.find("<contents>") + 10),
            full.substr(0, full.find("<contents>")),
            replace(full, "<contents>", ""),
            replace(full, "<config>", "<other>"),
            /// No UUID, an empty one, several ones, or it is in another place.
            replace(full, uuid_field, ""),
            replace(full, uuid_field, "<uuid></uuid>"),
            replace(full, uuid_field, "<uuid></uuid>" + uuid_field),
            replace(full, uuid_field, uuid_field + "<uuid></uuid>"),
            replace(full, uuid_field, uuid_field + uuid_field),
            replace(full, uuid_field, "<x>" + uuid_field + "</x>"),
            replace(replace(full, uuid_field, ""), "<contents>", "<contents>" + uuid_field),
            /// The other required fields.
            replace(full, version_field, ""),
            replace(full, version_field, version_field + version_field),
            replace(full, timestamp_field, ""),
            replace(full, timestamp_field, "<timestamp></timestamp>")};
        for (const auto & metadata : bad_metadata)
        {
            writeFileWithContents(*writer, ".backup", metadata);
            ResumableAttempt bad{.continuing = true, .files_done = 5, .lock_left = std::nullopt};
            EXPECT_EQ(bad.open(writer, uuid), ErrorCodes::BACKUP_ALREADY_EXISTS) << metadata;
            EXPECT_FALSE(bad.published);
        }

        /// Longer than the parts that are read.
        String files;
        for (size_t i = 0; i != 1000; ++i)
            files += "<file><name>" + std::to_string(i) + "</name><size>0</size></file>";
        String large = full;
        large.insert(large.find("</contents>"), files);
        writeFileWithContents(*writer, ".backup", large);
        ResumableAttempt with_large_metadata{.continuing = true, .files_done = 5, .lock_left = std::nullopt};
        EXPECT_EQ(with_large_metadata.open(writer, uuid), 0);
        EXPECT_TRUE(with_large_metadata.published);
    }
}

/// The lock file is written, but the caller doesn't get the backup because of an exception. The progress must stay, otherwise nobody would
/// recognize the lock file.
TEST(BackupImplResume, ExceptionAfterDestinationIsOpened)
{
    getContext();
    ServerUUID::setRandomForUnitTests();
    zkutil::ZooKeeperArgs args;
    args.implementation = "testkeeper";
    auto zookeeper = zkutil::ZooKeeper::create(args, nullptr, nullptr);
    const String progress_path = "/backups/resumable/x";
    zookeeper->createAncestors(progress_path);

    ResumableBackupProgress progress;
    progress.destination = "d";
    progress.fingerprint = "f";
    progress.snapshot_id = "s1";
    progress.backup_uuid = toString(UUIDHelpers::generateV4());
    progress.timestamp = "2026-12-25 00:00:00";

    auto writer = std::make_shared<FaultyBackupWriter>();
    const auto open_and_fail = [&]
    {
        ResumableBackupOwner owner(zookeeper, progress_path, progress);
        BackupConcurrencyCounters backup_concurrency_counters;
        auto params = getCreateParams(backup_concurrency_counters);
        params.backup_uuid = parseFromString<UUID>(owner.getProgress().backup_uuid);
        BackupResumeParams resume;
        resume.check_owner = [&] { owner.checkOwner(); };
        resume.timestamp_text = progress.timestamp;
        resume.continuing_existing_progress = owner.isContinuingExistingProgress();
        resume.metadata_published = [] { return false; };
        resume.on_metadata_published = [] {};
        resume.on_opened = [&] { owner.keepProgress(); };
        resume.on_open_failed = [](bool) { FAIL() << "The destination must be opened"; };
        params.resume = resume;
        BackupImpl backup(params, BackupImpl::ArchiveParams{}, writer);
        backup.setIsCorrupted();
        throw std::bad_alloc();
    };
    EXPECT_THROW(open_and_fail(), std::bad_alloc);
    EXPECT_TRUE(writer->fileExists(".lock"));
    EXPECT_TRUE(zookeeper->exists(progress_path));
    EXPECT_FALSE(zookeeper->exists(progress_path + "/owner"));

    /// The next attempt has another UUID of its own, but continues with the one of the lock file.
    const String first_uuid = progress.backup_uuid;
    progress.backup_uuid = toString(UUIDHelpers::generateV4());
    EXPECT_THROW(open_and_fail(), std::bad_alloc);
    EXPECT_EQ(tryParseResumableBackupProgress(zookeeper->get(progress_path))->backup_uuid, first_uuid);
}

TEST(BackupImplResume, LockFileIsNotCreated)
{
    const UUID uuid = UUIDHelpers::generateV4();
    {
        /// The ownership is lost before the destination is changed.
        auto writer = std::make_shared<FaultyBackupWriter>();
        ResumableAttempt attempt{.successful_owner_checks = 0, .lock_left = std::nullopt};
        EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::ABORTED);
        EXPECT_FALSE(writer->fileExists(".lock"));
        EXPECT_EQ(attempt.lock_left, true);
    }
    {
        /// The lock file of somebody else: it stays, and the progress of a new attempt doesn't.
        auto writer = std::make_shared<FaultyBackupWriter>();
        writeFileWithContents(*writer, ".lock", toString(UUIDHelpers::generateV4()));
        ResumableAttempt attempt;
        EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::BACKUP_ALREADY_EXISTS);
        EXPECT_TRUE(writer->fileExists(".lock"));
        EXPECT_EQ(attempt.lock_left, false);
    }
#if USE_AWS_S3
    for (bool continuing : {false, true})
    {
        /// No right to write, or so it says: the error may come from a check made after the write. So the progress stays.
        auto writer = std::make_shared<FaultyBackupWriter>();
        writer->on_write_file_if_not_exists = [] { throw S3Exception("Access Denied", Aws::S3::S3Errors::ACCESS_DENIED); };
        ResumableAttempt attempt{.continuing = continuing, .lock_left = std::nullopt};
        EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::S3_ERROR);
        EXPECT_FALSE(writer->fileExists(".lock"));
        EXPECT_EQ(attempt.lock_left, true);
    }
#endif
    {
        /// Nothing is known about the write, and the lock file isn't seen: it may appear later.
        auto writer = std::make_shared<FaultyBackupWriter>();
        writer->on_write_file_if_not_exists = [] { throw Exception(ErrorCodes::S3_ERROR, "Timeout"); };
        ResumableAttempt attempt;
        EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::S3_ERROR);
        EXPECT_EQ(attempt.lock_left, true);
    }
    {
        /// It can't be found out whether the lock file is there.
        auto writer = std::make_shared<FaultyBackupWriter>();
        writer->injected_exceptions.emplace(
            FaultyBackupWriter::WRITE_FILE_IF_NOT_EXISTS_INJECTION_POINT,
            ExceptionInfo{.message = "Timeout", .error_code = ErrorCodes::S3_ERROR});
        writeFileWithContents(*writer, ".lock", toString(uuid));
        writer->injected_exceptions.emplace(
            FaultyBackupWriter::READ_FILE_INJECTION_POINT, ExceptionInfo{.message = "Timeout", .error_code = ErrorCodes::S3_ERROR});
        ResumableAttempt attempt;
        EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::S3_ERROR);
        EXPECT_EQ(attempt.lock_left, true);
    }
}

/// The lock file is written, but the answer is lost, and the file isn't visible for a while.
TEST(BackupImplResume, AnswerToLockFileIsLost)
{
    const UUID uuid = UUIDHelpers::generateV4();
    const auto make_writer = [&](size_t num_stale)
    {
        auto writer = std::make_shared<FaultyBackupWriter>();
        writer->on_write_file_if_not_exists = [weak = std::weak_ptr(writer), uuid, num_stale]
        {
            auto self = weak.lock();
            writeFileWithContents(*self, ".lock", toString(uuid));
            self->num_stale_file_exists = num_stale;
            throw Exception(ErrorCodes::S3_ERROR, "Timeout");
        };
        return writer;
    };

    /// It is seen at once, or by the second check: the attempt goes on.
    for (size_t num_stale : {0, 1})
    {
        auto writer = make_writer(num_stale);
        ResumableAttempt attempt;
        EXPECT_EQ(attempt.open(writer, uuid), 0);
        EXPECT_FALSE(attempt.lock_left.has_value());
        EXPECT_TRUE(writer->fileExists(".lock"));
    }

    /// It isn't seen until the end: the progress is kept, and the next attempt recognizes the lock file.
    auto writer = make_writer(100);
    ResumableAttempt attempt;
    EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::S3_ERROR);
    EXPECT_EQ(attempt.lock_left, true);
    writer->num_stale_file_exists = 0;
    writer->on_write_file_if_not_exists = nullptr;
    EXPECT_TRUE(writer->fileExists(".lock"));
    ResumableAttempt next{.continuing = true, .lock_left = std::nullopt};
    EXPECT_EQ(next.open(writer, uuid), 0);
}

TEST(BackupImplResume, LockFileIsWrittenButCannotBeRead)
{
    const UUID uuid = UUIDHelpers::generateV4();
    const auto run = [&](auto after_write)
    {
        auto writer = std::make_shared<FaultyBackupWriter>();
        writer->on_write_file_if_not_exists = [&writer_ref = *writer, uuid, after_write]
        {
            writeFileWithContents(writer_ref, ".lock", toString(uuid));
            after_write(writer_ref);
        };
        ResumableAttempt attempt;
        /// The error of the write is reported, not the one of the checks after it.
        EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::S3_ERROR);
        EXPECT_EQ(attempt.lock_left, true);
        writer->injected_exceptions.clear();
        writer->num_stale_file_exists = 0;
        EXPECT_TRUE(writer->fileExists(".lock"));
    };

#if USE_AWS_S3
    /// The check after the upload is not allowed, and the file isn't visible.
    run([](FaultyBackupWriter & writer)
    {
        writer.num_stale_file_exists = 100;
        throw S3Exception("Access Denied", Aws::S3::S3Errors::ACCESS_DENIED);
    });
#endif

    /// The first check fails in the middle of reading, the second one doesn't see the file: that isn't a foreign lock file.
    run([](FaultyBackupWriter & writer)
    {
        writer.num_failing_reads = 1;
        writer.num_stale_file_exists_after_failing_read = 100;
        throw Exception(ErrorCodes::S3_ERROR, "Timeout");
    });

    /// All the checks fail.
    run([](FaultyBackupWriter & writer)
    {
        writer.injected_exceptions.emplace(
            FaultyBackupWriter::FILE_EXISTS_INJECTION_POINT,
            ExceptionInfo{.message = "Forbidden", .error_code = ErrorCodes::INVALID_SHARD_ID});
        throw Exception(ErrorCodes::S3_ERROR, "Timeout");
    });
}

TEST(BackupImplResume, MetadataAppearsWhileLockFileIsCreated)
{
    const UUID uuid = UUIDHelpers::generateV4();
    for (bool owned : {false, true})
    {
        for (bool continuing : {false, true})
        {
            auto writer = std::make_shared<FaultyBackupWriter>();
            writer->on_write_file_if_not_exists = [&] { writeFileWithContents(*writer, ".backup", makeMetadata(uuid)); };
            /// The first check is before the lock file is created.
            ResumableAttempt attempt{.successful_owner_checks = owned ? 2u : 1u, .continuing = continuing, .lock_left = std::nullopt};
            EXPECT_EQ(attempt.open(writer, uuid), ErrorCodes::BACKUP_ALREADY_EXISTS);
            const bool must_be_removed = owned && !continuing;
            EXPECT_EQ(writer->fileExists(".lock"), !must_be_removed);
            EXPECT_EQ(attempt.lock_left, !must_be_removed);
        }
    }
}

#if USE_LIBFIU
TEST(BackupImplResume, CleanupAfterFailedOpen)
{
    for (bool owned : {false, true})
    {
        for (bool continuing : {false, true})
        {
            auto writer = std::make_shared<FaultyBackupWriter>();
            /// The ownership is lost after the lock file is created: the first check is before that.
            ResumableAttempt attempt{.successful_owner_checks = owned ? 2u : 1u, .continuing = continuing, .lock_left = std::nullopt};
            FailPointInjection::enableFailPoint("backup_from_snapshot_fail_after_lock_file_creation");
            EXPECT_EQ(attempt.open(writer, UUIDHelpers::generateV4()), ErrorCodes::FAULT_INJECTED);

            /// Only an attempt that has made the progress itself and still owns it removes the lock file.
            const bool must_be_removed = owned && !continuing;
            EXPECT_EQ(writer->fileExists(".lock"), !must_be_removed);
            EXPECT_EQ(attempt.lock_left, !must_be_removed);
        }
    }
}
#endif
#endif

TEST_P(BackupImplLockFile, CheckLockFileThrowsDuringWriteFile)
{
    createBackup();
    const auto backup_entry_data = String(128, 'A');
    // Random error code and message, which is unlikely to be thrown by the implementation, to make
    // sure that assert checks the intended exception.
    const int expected_error_code = ErrorCodes::INVALID_SHARD_ID;
    const String expected_error_message = "Failed to read lock file due to invalid shard"; // Random message
    writer->injected_exceptions.emplace(GetParam(), ExceptionInfo{.message = expected_error_message, .error_code = expected_error_code});
    EXPECT_THROW({
        try
        {
            writeBackupEntry(*backup, backup_entry_data);
            FAIL() << "Expected writing the backup to fail";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), expected_error_code) << e.displayText();
            EXPECT_EQ(e.message(), expected_error_message) << e.displayText();
            backup->setIsCorrupted();
            throw;
        }
    }, Exception);

    ASSERT_EQ(writer->getNumberOfThrownExceptions(GetParam()), 1);
}

TEST_P(BackupImplLockFile, CheckLockFileSilencesExceptionDuringRemoveAllFiles)
{
    createBackup();

    const int expected_error_code = ErrorCodes::INVALID_SHARD_ID; // Random error code
    const String expected_error_message = "Failed to read lock file due to invalid shard"; // Random message
    writer->injected_exceptions.emplace(GetParam(), ExceptionInfo{.message = expected_error_message, .error_code = expected_error_code});
    backup->setIsCorrupted();

    ASSERT_FALSE(backup->tryRemoveAllFiles());
    ASSERT_EQ(writer->getNumberOfThrownExceptions(GetParam()), 1);
}

INSTANTIATE_TEST_SUITE_P(CheckLockFileExceptions,
                         BackupImplLockFile,
                         testing::Values(FaultyBackupWriter::FILE_EXISTS_INJECTION_POINT, FaultyBackupWriter::READ_FILE_INJECTION_POINT),
                         [](const testing::TestParamInfo<BackupImplLockFile::ParamType> & param_info)
                         {
                            return param_info.param;
                         });
