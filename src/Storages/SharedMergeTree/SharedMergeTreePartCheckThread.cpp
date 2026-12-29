#include <Storages/SharedMergeTree/SharedMergeTreePartCheckThread.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/MergeMutateIntention.h>
#include <Storages/SharedMergeTree/ReduceBlockingPartsTask.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeReplicaSet.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Interpreters/Context.h>
#include <Core/BackgroundSchedulePool.h>
#include <Compression/CompressedReadBuffer.h>
#include <IO/HashingReadBuffer.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>

#include <algorithm>
#include <chrono>
#include <functional>
#include <iterator>
#include <limits>
#include <set>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeBrokenPartsConfirmed;
    extern const Event SharedMergeTreeBrokenDetachDenied;
    extern const Event SharedMergeTreeBrokenPartsDetached;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_suspicious_broken_parts;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_suspicious_broken_parts_bytes;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period_random_add;
}

namespace ErrorCodes
{
    extern const int CHECKSUM_DOESNT_MATCH;
}

namespace
{

constexpr auto FORMAT = "format version: 1\n";

/// One detach multi covers at most this many parts; the request-count / byte budget below may cut it further when the
/// deduplication hashes add many operations (design phase 2 block 4).
constexpr size_t BROKEN_DETACH_BATCH_MAX = 16;
/// The bounded retries of the detach multi: every conflict re-reads the isolated set and recomputes the thresholds.
constexpr size_t MAX_DETACH_ATTEMPTS = 3;
/// The confirmation summary kept in the record.
constexpr size_t MAX_REASON_LENGTH = 512;
/// More suspected loaded parts are not noted: it is not about single parts then.
constexpr size_t MAX_SUSPECTED_LOADED_PARTS = 1000;
/// A check that was not decided (the files cannot be read now, for example) is repeated after these delays. Sooner for a part that is not
/// loaded: this replica works without it, or does not become active.
constexpr UInt64 MIN_LOADED_SUSPECT_POSTPONE_MS = 60 * 1000;
constexpr UInt64 MIN_FAILED_LOAD_POSTPONE_MS = 5 * 1000;
constexpr UInt64 MAX_SUSPECT_POSTPONE_MS = 3600 * 1000;

/// The snapshot lock of a part (official: /clickhouse/snapshot/{table_uuid}/{part_name}, as SharedMergeTreePartsRemover).
String snapshotLockPath(const StorageSharedMergeTree & storage, const String & part_name)
{
    return fs::path("/clickhouse/snapshot") / toString(storage.getStorageID().uuid) / part_name;
}

String bytesToString(const std::optional<UInt64> & value)
{
    return value ? std::to_string(*value) : "?";
}

std::optional<UInt64> bytesFromString(const String & value)
{
    if (value == "?")
        return std::nullopt;
    return parse<UInt64>(value);
}

struct Confirmation
{
    bool confirmed = false;
    bool healthy = false;   /// Every file was read and is as recorded. Neither: nothing is known.
    Int32 metadata_version = 0;
    std::optional<UInt64> bytes_on_disk;
    String reason;
};

struct Candidate
{
    String name;
    String partition_id;
    int64_t record_czxid = 0;
    Int32 metadata_version = 0;
    std::optional<UInt64> bytes_on_disk;
    String reason;
    String part_record;
    MergeTreePartInfo info;
    /// The identity of the load failure this candidate was confirmed from: the detach must not proceed when the failure was
    /// replaced (a newer failure or a successful load) between the confirmation and the commit.
    LoadFailure::Kind kind = LoadFailure::Kind::Other;
    UInt64 attempts = 0;
    int32_t first_error_code = 0;
    /// The broken_parts record the multi writes for this candidate: the proof of a lost answer is matched against it whole.
    BrokenPartRecord broken_record;
};

/// The shared isolated set plus the stat of its root, read as one snapshot: the root stat (czxid + version) is read before the
/// children, and the same czxid + version are passed to the detach multi (a nested-key creation does not advance the root
/// cversion, so the root data version is advanced explicitly by the multi).
struct BrokenSet
{
    int64_t root_czxid = 0;
    int32_t root_version = 0;
    size_t count = 0;
    UInt64 bytes = 0;
    bool has_unknown_bytes = false;
    std::set<String> partitions;   /// The children of `broken_parts` (existing partition parents).
};

/// The parts root, read once for the whole batch: its version and cversion are checked in the detach multi, and its children
/// decide the patch check without re-reading the root per candidate.
struct PartsRootSnapshot
{
    int32_t version = -1;
    int32_t cversion = -1;
    Strings children;
};

enum class DetachOutcome : uint8_t { Committed, Conflict, Unknown };

/// Reads `file_name` fully, as the raw object bytes (no decompression), and computes its actual on-disk size and hash. A
/// compressed file whose compressed stream is bit-rotted still reads here (the raw bytes are readable); decompressing it would
/// throw CHECKSUM_DOESNT_MATCH and hide the completed read. Throws on a truncated read, a network error, or a missing file:
/// the caller must not take that for a completed read.
MergeTreeDataPartChecksums::Checksum computeFileChecksum(
    const IDataPartStorage & part_storage, const ReadSettings & read_settings, const String & file_name)
{
    auto file_buf = part_storage.readFile(file_name, read_settings, std::nullopt);
    HashingReadBuffer hashing_buf(*file_buf);
    hashing_buf.ignoreAll();
    return MergeTreeDataPartChecksums::Checksum(hashing_buf.count(), hashing_buf.getHash());
}

/// Decompresses `file_name` fully and returns its uncompressed size and hash. Throws on a truncated read, a network error, a
/// missing file, or a decompression failure (a corrupt compressed stream): the caller must not take that for a completed
/// uncompressed read.
std::pair<UInt64, MergeTreeDataPartChecksums::Checksum::uint128> computeUncompressedChecksum(
    const IDataPartStorage & part_storage, const ReadSettings & read_settings, const String & file_name)
{
    auto file_buf = part_storage.readFile(file_name, read_settings, std::nullopt);
    HashingReadBuffer compressed_hashing_buf(*file_buf);
    CompressedReadBuffer uncompressing_buf(compressed_hashing_buf, /* allow_different_codecs */ true);
    HashingReadBuffer uncompressed_hashing_buf(uncompressing_buf);
    uncompressed_hashing_buf.ignoreAll();
    return {uncompressed_hashing_buf.count(), uncompressed_hashing_buf.getHash()};
}

BrokenSet readBrokenSet(const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper)
{
    BrokenSet set;
    const fs::path root = fs::path(storage.zookeeper_path) / "broken_parts";
    Coordination::Stat root_stat;
    Strings partitions;
    auto code = zookeeper->tryGetChildren(root, partitions, &root_stat);
    if (code == Coordination::Error::ZNONODE)
    {
        /// An old table without the node: create the (empty) root, then read it again. The empty root is allowed to stay; the
        /// partition parents are created only inside a detach multi, never here (design phase 2 block 4).
        fencedCreateIfNotExists(zookeeper, storage.getWriteBarrier(), root, "");
        partitions = zookeeper->getChildren(root, &root_stat);
    }
    else if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, root);
    set.root_czxid = root_stat.czxid;
    set.root_version = root_stat.version;

    Strings record_paths;
    for (const auto & partition : partitions)
    {
        set.partitions.insert(partition);
        Strings names;
        const auto pcode = zookeeper->tryGetChildren(root / partition, names);
        if (pcode == Coordination::Error::ZNONODE)
            continue;   /// Removed just now.
        if (pcode != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(pcode, root / partition);
        for (const auto & name : names)
            record_paths.push_back(root / partition / name);
    }
    const auto responses = tryGetInBatches(zookeeper, record_paths);
    for (const auto & response : responses)
    {
        if (response.error == Coordination::Error::ZNONODE)
            continue;   /// Removed just now.
        if (response.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(response.error, fs::path(storage.zookeeper_path) / "broken_parts");
        ++set.count;
        try
        {
            const auto record = BrokenPartRecord::parse(response.data);
            if (record.bytes_on_disk)
            {
                if (set.bytes > std::numeric_limits<UInt64>::max() - *record.bytes_on_disk)
                    set.has_unknown_bytes = true;   /// The sum cannot be told: the batch is denied.
                else
                    set.bytes += *record.bytes_on_disk;
            }
            else
                set.has_unknown_bytes = true;
        }
        catch (...)
        {
            /// Not understood (a newer version): counted, but its size is unknown.
            set.has_unknown_bytes = true;
        }
    }
    return set;
}

PartsRootSnapshot readPartsRoot(const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper)
{
    PartsRootSnapshot snapshot;
    Coordination::Stat stat;
    snapshot.children = zookeeper->getChildren(fs::path(storage.zookeeper_path) / "parts", &stat);
    snapshot.version = stat.version;
    snapshot.cversion = stat.cversion;
    return snapshot;
}

/// Whether the record of the part is still the instance the failure is about. Reads the record too: the detach writes it back
/// into the broken record.
bool recordStillCurrent(
    const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id,
    const String & name, int64_t record_czxid, Coordination::Stat & stat, String & record)
{
    return zookeeper->tryGet(fs::path(storage.zookeeper_path) / "parts" / partition_id / name, record, &stat)
        && stat.czxid == record_czxid;
}

/// The unapplied patch parts of the original partition of `info`, judged by the children of the parts root read once for the
/// whole batch (the batch variant of assertNoPatchesForSources): a base part with a patch above it must not be detached.
size_t countUnappliedPatches(
    const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper,
    const Strings & parts_root_children, const MergeTreePartInfo & info)
{
    const String partition_id = info.getPartitionId();
    const Int64 min_data_version = info.getDataVersion();
    size_t num_patches = 0;
    for (const auto & child : parts_root_children)
    {
        if (!isPatchPartitionId(child) || getOriginalPartitionIdOfPatch(child) != partition_id)
            continue;
        Strings names;
        const auto code = zookeeper->tryGetChildren(fs::path(storage.zookeeper_path) / "parts" / child, names);
        if (code == Coordination::Error::ZNONODE)
            continue;   /// The patch partition is gone.
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, fs::path(storage.zookeeper_path) / "parts" / child);
        for (const auto & name : names)
        {
            if (MergeMutateIntention::isIntention(name))
                continue;
            auto patch_info = MergeTreePartInfo::tryParsePartName(name, storage.format_version);
            if (patch_info && !patch_info->isFakeDropRangePart() && patch_info->getDataVersion() > min_data_version)
                ++num_patches;
        }
    }
    return num_patches;
}

/// The only authorization to detach: a full read of the shared object bytes with every content cache and the peer fetch
/// disabled, and the actual bytes compared with the recorded checksums, both the raw on-disk hash and (for a compressed file)
/// the uncompressed hash. The recorded checksums are parsed first (without the part's columns or index, so a broken index does
/// not abort the confirm); then each recorded file is read raw first (so a bit-rotted compressed file still completes that
/// read) and, if the raw bytes match and the file is compressed, decompressed and its uncompressed hash is compared. Only a
/// complete read whose raw or uncompressed hash differs from the recorded one confirms; a checksums.txt that cannot be parsed,
/// a missing entry or file, an EOF / truncated read, a network error, a decompression failure and any size mismatch do not.
Confirmation confirmPartCorrupt(
    const StorageSharedMergeTree & storage, const String & name, const String & record,
    const std::function<bool()> & is_cancelled)
{
    Confirmation result;
    result.metadata_version = StorageSharedMergeTree::PartRecord::parse(record).metadata_version;

    /// Only the disk metadata (the Keeper directory tree) is refreshed here; the content caches are disabled on the read below.
    const String part_path = fs::path(storage.getRelativeDataPath()) / name;
    storage.invalidateMetadataCache(part_path, /*recursive=*/ true);
    auto disk = storage.getSharedDisk();
    disk->getMetadataStorage()->updateCache({part_path}, /*recursive=*/ true, /*enforce_fresh=*/ true, nullptr);

    ReadSettings read_settings = storage.getContext()->getReadSettings();
    read_settings.disableCaches();

    /// The part storage (Full or Packed, transparent over the blobs.list layout) without building a full part object. An empty
    /// directory (or one without data/mark files) yields no storage.
    auto volume = std::make_shared<SingleDiskVolume>("volume_" + name, disk, 0);
    auto [part_storage, mark_type] = MergeTreeDataPartBuilder::getPartStorageAndMarkType(
        volume, storage.getRelativeDataPath(), name, read_settings);
    (void)mark_type;
    if (!part_storage)
    {
        result.reason = "The directory of part " + name + " has no files to check";
        return result;
    }

    MergeTreeDataPartChecksums recorded_checksums;
    try
    {
        auto buf = part_storage->readFile("checksums.txt", read_settings, std::nullopt);
        if (!recorded_checksums.read(*buf))
        {
            result.reason = "The checksums of part " + name + " are in an unsupported format";
            return result;
        }
        assertEOF(*buf);
    }
    catch (...)
    {
        /// The recorded checksums cannot be parsed or read: no complete data read happened, this is not a proof.
        result.reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        return result;
    }
    result.bytes_on_disk = recorded_checksums.getTotalSizeOnDisk();

    for (const auto & [file_name, recorded] : recorded_checksums.files)
    {
        if (is_cancelled())
            return result;
        if (file_name.ends_with(".proj"))
            continue;   /// A projection directory, not a file; its sub-part is not part of this check.
        /// The raw on-disk bytes first: a complete raw read whose hash differs from the recorded one is a real integrity
        /// failure (bit rot of the stored bytes). A size mismatch is a truncation, not a proof, and a failed raw read (EOF /
        /// network / missing file) did not complete.
        MergeTreeDataPartChecksums::Checksum raw;
        try
        {
            raw = computeFileChecksum(*part_storage, read_settings, file_name);
        }
        catch (...)
        {
            result.reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
            return result;
        }
        if (raw.file_size != recorded.file_size)
        {
            result.reason = "The size of file " + file_name + " differs from the recorded one";
            return result;
        }
        if (raw.file_hash != recorded.file_hash)
        {
            result.confirmed = true;
            result.reason = "The bytes of file " + file_name + " differ from the recorded checksum";
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeBrokenPartsConfirmed);
            return result;
        }
        /// The raw bytes match; a compressed file is also checked uncompressed (the official checksum semantic): a wrong
        /// uncompressed hash recorded in checksums.txt is caught here. A decompression failure (EOF / a corrupt stream) is not
        /// a completed uncompressed read, so it is not a confirmation; a size mismatch is a truncation.
        if (recorded.is_compressed)
        {
            UInt64 uncompressed_size = 0;
            MergeTreeDataPartChecksums::Checksum::uint128 uncompressed_hash{};
            try
            {
                auto uncompressed = computeUncompressedChecksum(*part_storage, read_settings, file_name);
                uncompressed_size = uncompressed.first;
                uncompressed_hash = uncompressed.second;
            }
            catch (...)
            {
                result.reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
                return result;
            }

            if (uncompressed_size != recorded.uncompressed_size)
            {
                result.reason = "The uncompressed size of file " + file_name + " differs from the recorded one";
                return result;
            }
            if (uncompressed_hash != recorded.uncompressed_hash)
            {
                result.confirmed = true;
                result.reason = "The uncompressed bytes of file " + file_name + " differ from the recorded checksum";
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeBrokenPartsConfirmed);
                return result;
            }
        }
    }
    /// Every file read completely and matched: the object reads consistently now, there is nothing to detach.
    result.healthy = true;
    return result;
}

/// A lost answer of the detach multi, decided after the session fence with the same rules as the partition commands: the
/// unchanged alter_partition_version proves "not committed" (the multi sets it); the broken records matching the full record
/// the multi would write, with their parts records gone, prove "committed"; anything else stays unknown.
DetachOutcome decideDetachOutcome(
    const StorageSharedMergeTree & storage, const std::vector<Candidate> & candidates, int64_t alter_czxid, int32_t alter_version)
{
    try
    {
        auto zookeeper = storage.getZooKeeperAfterFence();
        const fs::path table_path = storage.zookeeper_path;
        Coordination::Stat stat;
        if (zookeeper->exists(table_path / "alter_partition_version", &stat)
            && stat.czxid == alter_czxid && stat.version == alter_version)
            return DetachOutcome::Conflict;
        for (const auto & c : candidates)
        {
            String value;
            const fs::path proof = table_path / "broken_parts" / c.partition_id / (c.name + "_" + std::to_string(c.record_czxid));
            if (!zookeeper->tryGet(proof, value, &stat))
                return DetachOutcome::Unknown;
            bool same_record = false;
            try
            {
                /// The proof is the whole record: the stored value must re-serialize to exactly what the multi writes.
                same_record = BrokenPartRecord::parse(value).toString() == c.broken_record.toString();
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
            }
            if (!same_record)
                return DetachOutcome::Unknown;
            if (zookeeper->exists(table_path / "parts" / c.partition_id / c.name))
                return DetachOutcome::Unknown;
        }
        return DetachOutcome::Committed;
    }
    catch (...)
    {
        return DetachOutcome::Unknown;
    }
}

}

bool brokenPartsWithinThresholds(
    size_t isolated_count, UInt64 isolated_bytes, bool isolated_has_unknown_bytes,
    const std::vector<std::optional<UInt64>> & candidate_bytes, UInt64 max_parts, UInt64 max_bytes)
{
    if (isolated_has_unknown_bytes)
        return false;   /// The byte sum of the isolated set cannot be proven.
    if (isolated_count > max_parts || isolated_bytes > max_bytes)
        return false;
    size_t proposed_count = isolated_count;
    UInt64 proposed_bytes = isolated_bytes;
    for (const auto & bytes : candidate_bytes)
    {
        if (!bytes)
            return false;   /// A candidate whose size is unknown: the caller must have skipped it already.
        if (proposed_count + 1 > max_parts)
            return false;
        if (*bytes > max_bytes - proposed_bytes)
            return false;
        ++proposed_count;
        proposed_bytes += *bytes;
    }
    return true;
}

String BrokenPartRecord::toString() const
{
    WriteBufferFromOwnString out;
    out << FORMAT
        << "partition: " << escape << partition_id << "\n"
        << "partition_czxid: " << partition_czxid << "\n"
        << "record_czxid: " << record_czxid << "\n"
        << "metadata_version: " << metadata_version << "\n"
        << "bytes_on_disk: " << bytesToString(bytes_on_disk) << "\n"
        << "kind: " << escape << kind << "\n"
        << "reason: " << escape << reason << "\n"
        << "part_record: " << escape << part_record << "\n";
    return out.str();
}

BrokenPartRecord BrokenPartRecord::parse(const String & value)
{
    BrokenPartRecord res;
    ReadBufferFromString in(value);
    in >> FORMAT
       >> "partition: " >> escape >> res.partition_id >> "\n"
       >> "partition_czxid: " >> res.partition_czxid >> "\n"
       >> "record_czxid: " >> res.record_czxid >> "\n"
       >> "metadata_version: " >> res.metadata_version >> "\n"
       >> "bytes_on_disk: ";
    String bytes;
    in >> bytes >> "\n";
    res.bytes_on_disk = bytesFromString(bytes);
    in >> "kind: " >> escape >> res.kind >> "\n"
       >> "reason: " >> escape >> res.reason >> "\n"
       >> "part_record: " >> escape >> res.part_record >> "\n";
    assertEOF(in);
    return res;
}

SharedMergeTreePartCheckThread::SharedMergeTreePartCheckThread(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log_name(storage.getStorageID().getFullTableName() + " (SharedMergeTreePartCheckThread)")
    , log(getLogger(log_name))
{
    task = storage.getContext()->getSchedulePool()->createTask(storage.getStorageID(), log_name, [this]{ run(); });
    task->deactivate();
}

void SharedMergeTreePartCheckThread::start()
{
    stopped.store(false);
    task->activateAndSchedule();
}

void SharedMergeTreePartCheckThread::stop()
{
    stopped.store(true);
    task->deactivate();
}

void SharedMergeTreePartCheckThread::trigger()
{
    task->schedule();
}

bool PostponedPartChecks::isPostponed(const String & part_name, int64_t record_czxid, Clock::time_point now) const
{
    const auto it = checks.find({part_name, record_czxid});
    return it != checks.end() && now < it->second.next_attempt;
}

void PostponedPartChecks::postpone(const String & part_name, int64_t record_czxid, UInt64 min_ms, UInt64 max_ms, Clock::time_point now)
{
    auto & check = checks[{part_name, record_czxid}];
    check.backoff_ms = check.backoff_ms ? std::min(check.backoff_ms * 2, max_ms) : min_ms;
    check.next_attempt = now + std::chrono::milliseconds(check.backoff_ms);
}

void PostponedPartChecks::forget(const String & part_name, int64_t record_czxid)
{
    checks.erase({part_name, record_czxid});
}

void PostponedPartChecks::removeOver(const std::map<String, LoadFailure> & suspects, Clock::time_point now)
{
    std::erase_if(checks, [&](const auto & entry)
    {
        const auto & [part_name, record_czxid] = entry.first;
        const auto it = suspects.find(part_name);
        const bool is_suspect = it != suspects.end() && it->second.record_czxid == record_czxid;
        return !is_suspect && now >= entry.second.next_attempt;
    });
}

void SharedMergeTreePartCheckThread::noteSuspectedPart(const String & part_name, int64_t record_czxid) const
{
    std::lock_guard lock(suspected_loaded_parts_mutex);
    auto it = suspected_loaded_parts.find(part_name);
    if (it == suspected_loaded_parts.end())
    {
        if (suspected_loaded_parts.size() >= MAX_SUSPECTED_LOADED_PARTS)
            return;
        LoadFailure fresh;
        it = suspected_loaded_parts.emplace(part_name, fresh).first;
    }
    auto & suspect = it->second;
    if (suspect.record_czxid > record_czxid)
        return;
    if (suspect.record_czxid < record_czxid)
    {
        LoadFailure fresh;
        suspect = fresh;
        suspect.record_czxid = record_czxid;
        suspect.kind = LoadFailure::Kind::SuspectedCorrupt;
        LOG_WARNING(log, "Part {} could not be read, it will be checked", part_name);
    }
    ++suspect.attempts;
}

std::map<String, LoadFailure> SharedMergeTreePartCheckThread::getSuspectedLoadedParts() const
{
    std::lock_guard lock(suspected_loaded_parts_mutex);
    return suspected_loaded_parts;
}

std::map<String, LoadFailure> SharedMergeTreePartCheckThread::getSuspects() const
{
    auto suspects = storage.parts_updater.snapshotLoadFailures();
    std::erase_if(suspects, [](const auto & entry) { return entry.second.kind != LoadFailure::Kind::SuspectedCorrupt; });
    for (auto & [name, suspect] : getSuspectedLoadedParts())
        if (auto it = suspects.find(name); it == suspects.end() || it->second.record_czxid < suspect.record_czxid)
            suspects[name] = suspect;
    return suspects;
}

void SharedMergeTreePartCheckThread::forgetSuspect(const String & part_name, int64_t record_czxid)
{
    {
        std::lock_guard lock(postponed_checks_mutex);
        postponed_checks.forget(part_name, record_czxid);
    }
    storage.parts_updater.clearLoadFailure(part_name, record_czxid);
    forgetSuspectedLoadedPart(part_name, record_czxid);
}

void SharedMergeTreePartCheckThread::forgetSuspectedLoadedPart(const String & part_name, int64_t record_czxid) const
{
    std::lock_guard lock(suspected_loaded_parts_mutex);
    if (auto it = suspected_loaded_parts.find(part_name); it != suspected_loaded_parts.end() && it->second.record_czxid == record_czxid)
        suspected_loaded_parts.erase(it);
}

void SharedMergeTreePartCheckThread::postponeSuspect(const String & part_name, int64_t record_czxid)
{
    bool is_loaded = false;
    {
        std::lock_guard lock(suspected_loaded_parts_mutex);
        const auto it = suspected_loaded_parts.find(part_name);
        is_loaded = it != suspected_loaded_parts.end() && it->second.record_czxid == record_czxid;
    }
    std::lock_guard lock(postponed_checks_mutex);
    postponed_checks.postpone(part_name, record_czxid, is_loaded ? MIN_LOADED_SUSPECT_POSTPONE_MS : MIN_FAILED_LOAD_POSTPONE_MS,
        MAX_SUSPECT_POSTPONE_MS, PostponedPartChecks::Clock::now());
}

bool SharedMergeTreePartCheckThread::isPostponed(const String & part_name, int64_t record_czxid) const
{
    std::lock_guard lock(postponed_checks_mutex);
    return postponed_checks.isPostponed(part_name, record_czxid, PostponedPartChecks::Clock::now());
}

void SharedMergeTreePartCheckThread::checkDuringActivation()
{
    try
    {
        const auto suspects = getSuspects();
        if (suspects.empty())
            return;
        const auto settings = storage.getSettings();
        LOG_ERROR(log, "{} parts of table {} (e.g. {}) are damaged or can not be read, the replica does not become active because of them. "
            "They are isolated if a full read of them proves it and they are within the limits of the settings "
            "shared_merge_tree_max_suspicious_broken_parts (now {}) and shared_merge_tree_max_suspicious_broken_parts_bytes (now {}); "
            "with 0 in any of them nothing is isolated. To go on without these parts, set both with ALTER TABLE ... MODIFY SETTING on this "
            "replica: the next attempt to become active takes them into account. The parts are listed in system.shared_merge_tree_broken_parts",
            suspects.size(), storage.getStorageID().getNameForLogs(), suspects.begin()->first,
            (*settings)[MergeTreeSetting::shared_merge_tree_max_suspicious_broken_parts].value,
            (*settings)[MergeTreeSetting::shared_merge_tree_max_suspicious_broken_parts_bytes].value);
        runImpl(/*activation=*/ true);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to check the broken parts that keep the replica from becoming active");
    }
}

void SharedMergeTreePartCheckThread::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreePartCheckThread::run");
    if (stopped.load())
        return;
    try
    {
        runImpl();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to check broken parts");
    }
    /// A stop() that ran while this round was executing must not have this round schedule itself again.
    if (stopped.load())
        return;
    /// The period of the cleanup thread of ReplicatedMergeTree: the check has no setting of its own (design phase 2 block 4).
    const auto settings = storage.getSettings();
    UInt64 delay_ms = (*settings)[MergeTreeSetting::cleanup_delay_period] * 1000;
    if (UInt64 random_add = (*settings)[MergeTreeSetting::cleanup_delay_period_random_add])
        delay_ms += std::uniform_int_distribution<UInt64>(0, random_add * 1000)(thread_local_rng);
    task->scheduleAfter(delay_ms);
}

void SharedMergeTreePartCheckThread::runImpl(bool activation)
{
    /// The check is off by default and by either threshold being 0: return before any Keeper or disk I/O (design phase 2
    /// block 4). The M7 backoff and warning still run.
    if ((storage.is_readonly && !activation) || storage.shutdown_called)
        return;
    /// `table_readonly`: nothing of the table is changed. Also a table that mounts a snapshot: a broken part belongs to the source table
    /// and is repaired there. This table has nothing to detach it to.
    if (storage.isReadonlyBySetting())
        return;
    const auto settings = storage.getSettings();
    const UInt64 max_parts = (*settings)[MergeTreeSetting::shared_merge_tree_max_suspicious_broken_parts];
    const UInt64 max_bytes = (*settings)[MergeTreeSetting::shared_merge_tree_max_suspicious_broken_parts_bytes];
    if (!(max_parts > 0 && max_bytes > 0))
        return;

    {
        const auto suspects = getSuspects();
        if (suspects.empty())
            return;
        std::lock_guard lock(postponed_checks_mutex);
        postponed_checks.removeOver(suspects, PostponedPartChecks::Clock::now());
    }

    auto zookeeper = storage.getZooKeeper();
    /// The replicas take turns: a part is of the replica of rank N after N periods. If all of them suspect it, the first one isolates it
    /// before the turn of the next one; the multi decides if two of them do it at once.
    UInt64 turn_seconds = 0;
    if (!activation)
    {
        const auto rank = SharedMergeTreeReplicaSet::getRendezvousRank(
            storage.zookeeper_path, storage.getActiveReplicas(zookeeper), storage.replica_name);
        if (!rank)
            return;
        const UInt64 period = (*settings)[MergeTreeSetting::cleanup_delay_period];
        const UInt64 random_add = (*settings)[MergeTreeSetting::cleanup_delay_period_random_add];
        turn_seconds = *rank * std::max<UInt64>(1, period + random_add);
    }

    const fs::path table_path = storage.zookeeper_path;

    /// Screen + confirm: only a SuspectedCorrupt failure whose full re-read proved a real integrity failure is a candidate.
    std::vector<Candidate> confirmed;
    /// The task is not started during the activation, only the shutdown of the table ends that check.
    auto is_cancelled = [&]
    {
        return storage.shutdown_called.load() || storage.shutdown_prepared_called.load() || (!activation && stopped.load());
    };
    /// Missing and Other are never detached, they are not among the suspects.
    for (const auto & [name, failure] : getSuspects())
    {
        if (is_cancelled())
            return;
        if (failure.since_first.elapsedSeconds() < static_cast<double>(turn_seconds))
            continue;
        const auto part_info = MergeTreePartInfo::fromPartName(name, storage.format_version);
        if (part_info.isPatch())
            continue;   /// A patch part itself is not detached (it is a source of a lightweight update).
        String record;
        Confirmation confirmation;
        /// A part whose files can not even be opened must not keep the others from being checked.
        try
        {
            Coordination::Stat record_stat;
            if (!recordStillCurrent(storage, zookeeper, part_info.getPartitionId(), name, failure.record_czxid, record_stat, record))
            {
                forgetSuspect(name, failure.record_czxid);
                continue;
            }
            if (isPostponed(name, failure.record_czxid))
                continue;
            confirmation = confirmPartCorrupt(storage, name, record, is_cancelled);
        }
        catch (...)
        {
            if (zookeeper->expired())
                throw;   /// Nothing can be checked now.
            tryLogCurrentException(log, "Cannot check part " + name + ", it stays suspected");
            postponeSuspect(name, failure.record_czxid);
            continue;
        }
        if (is_cancelled())
            return;
        /// A load that fails although the files are as recorded is still a failed load, the updater keeps it.
        if (confirmation.healthy)
            forgetSuspectedLoadedPart(name, failure.record_czxid);
        if (!confirmation.confirmed)
        {
            /// A loaded part that is healthy is not a suspect any more: if it is noted again, that is something new.
            if (getSuspects().contains(name))
                postponeSuspect(name, failure.record_czxid);
            else
            {
                std::lock_guard lock(postponed_checks_mutex);
                postponed_checks.forget(name, failure.record_czxid);
            }
            continue;   /// Keep suspected; the M7 retries of a load keep running.
        }
        confirmed.push_back({
            .name = name,
            .partition_id = part_info.getPartitionId(),
            .record_czxid = failure.record_czxid,
            .metadata_version = confirmation.metadata_version,
            .bytes_on_disk = confirmation.bytes_on_disk,
            .reason = confirmation.reason.substr(0, MAX_REASON_LENGTH),
            .part_record = record,
            .info = part_info,
            .kind = failure.kind,
            .attempts = failure.attempts,
            .first_error_code = failure.first_error_code,
            .broken_record = {}});
    }
    if (confirmed.empty())
        return;

    /// Bounded attempts: every conflict re-reads the isolated set and re-checks that the failures are still the ones the
    /// candidates were confirmed from (design phase 2 block 4).
    for (size_t attempt = 0; attempt < MAX_DETACH_ATTEMPTS; ++attempt)
    {
        if (is_cancelled())
            return;
        /// A retry after a conflict or a lost answer: take a fresh session; the previous send may have left a bad handle even
        /// though the local one is not marked expired (design phase 2 block 4).
        if (attempt > 0 || zookeeper->expired())
            zookeeper = storage.getZooKeeper();

        /// The submit re-confirmation: the failure record must be the same instance (record czxid, kind and first error code).
        /// The M7 retries increment `attempts` meanwhile, so a bigger number is still the same failure.
        std::vector<Candidate> batch;
        {
            const auto failures = getSuspects();
            for (const auto & c : confirmed)
            {
                const auto it = failures.find(c.name);
                if (it == failures.end())
                    continue;   /// Cleared by a successful load: not this failure any more.
                if (it->second.record_czxid != c.record_czxid
                    || it->second.kind != LoadFailure::Kind::SuspectedCorrupt
                    || it->second.first_error_code != c.first_error_code
                    || it->second.attempts < c.attempts)
                    continue;   /// Replaced by a newer failure of the same or another kind.
                batch.push_back(c);
            }
        }
        if (batch.empty())
            return;

        /// One snapshot of everything the multi checks: the alter version, the parts root, the broken root (its czxid and
        /// version are the CAS of the thresholds, read before the listing).
        Coordination::Stat alter_stat;
        zookeeper->get(table_path / "alter_partition_version", &alter_stat);
        const auto parts_root = readPartsRoot(storage, zookeeper);
        const auto broken = readBrokenSet(storage, zookeeper);

        /// Eligibility first: drop a candidate whose size is unknown, whose record changed, that is locked, covered by a drop
        /// range, has an unapplied patch, is snapshot-locked, or whose deduplication hashes cannot be read. The full eligible
        /// set is judged by the thresholds as a whole, before the multi is cut to the 16-part / size budget.
        struct Prepared
        {
            Candidate candidate;
            Coordination::Requests ops;
        };
        std::vector<Prepared> prepared;
        for (const auto & c : batch)
        {
            if (is_cancelled())
                return;
            if (!c.bytes_on_disk)
                continue;   /// A candidate whose size cannot be told is not detached (design phase 2 block 4).
            Coordination::Stat stat;
            String record;
            if (!recordStillCurrent(storage, zookeeper, c.partition_id, c.name, c.record_czxid, stat, record))
                continue;
            const auto part_record = StorageSharedMergeTree::PartRecord::parse(record);
            if (!part_record.locked_by.empty())
                continue;   /// A merge or mutation reads it as a source.
            if (ReduceBlockingPartsTask::coveredByDropRange(storage, zookeeper, c.info))
                continue;
            if (countUnappliedPatches(storage, zookeeper, parts_root.children, c.info) > 0)
                continue;
            if (zookeeper->exists(snapshotLockPath(storage, c.name)))
                continue;   /// A snapshot holds the part.
            Coordination::Stat partition_stat;
            if (!zookeeper->exists(table_path / "parts" / c.partition_id, &partition_stat))
                continue;   /// The partition is gone: the multi would fail anyway.
            const fs::path broken_parent = table_path / "broken_parts" / c.partition_id;
            const fs::path broken_record_path = broken_parent / (c.name + "_" + std::to_string(c.record_czxid));
            const fs::path part_path = table_path / "parts" / c.partition_id / c.name;

            /// The broken record is built once here; its serialization is the single source for both the create request and the
            /// outcome proof (decideDetachOutcome compares the stored record against `broken_record.toString()`).
            Candidate prepared_candidate = c;
            prepared_candidate.broken_record.partition_id = c.partition_id;
            prepared_candidate.broken_record.partition_czxid = partition_stat.czxid;
            prepared_candidate.broken_record.record_czxid = c.record_czxid;
            prepared_candidate.broken_record.metadata_version = c.metadata_version;
            prepared_candidate.broken_record.bytes_on_disk = c.bytes_on_disk;
            prepared_candidate.broken_record.kind = "corrupt";
            prepared_candidate.broken_record.reason = c.reason;
            prepared_candidate.broken_record.part_record = record;

            Coordination::Requests one;
            one.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(part_path, stat.version, stat.czxid));
            zkutil::addCheckNotExistsRequest(one, *zookeeper, snapshotLockPath(storage, c.name));
            one.emplace_back(zkutil::makeCreateRequest(
                broken_record_path, prepared_candidate.broken_record.toString(), zkutil::CreateMode::Persistent));
            one.emplace_back(zkutil::makeRemoveRequest(part_path, stat.version));
            try
            {
                ReduceBlockingPartsTask::addHashRemovals(storage, zookeeper, c.info, one);
            }
            catch (...)
            {
                /// The hashes of this candidate cannot be read or understood: it is dropped, the rest still go (design phase 2
                /// block 4). A hash left behind would stay a duplicate, so nothing is guessed.
                LOG_WARNING(log, "Cannot read the deduplication hashes of part {}, it is not detached now", c.name);
                continue;
            }
            prepared.push_back({std::move(prepared_candidate), std::move(one)});
        }
        if (prepared.empty())
            return;

        /// The thresholds are judged on the whole eligible set, before the 16-part / size budget cuts the multi (a batch of 25
        /// broken parts with a limit of 20 must be refused whole, not detached 16 at a time).
        std::vector<std::optional<UInt64>> candidate_bytes;
        candidate_bytes.reserve(prepared.size());
        for (const auto & p : prepared)
            candidate_bytes.push_back(p.candidate.bytes_on_disk);
        if (!brokenPartsWithinThresholds(broken.count, broken.bytes, broken.has_unknown_bytes, candidate_bytes, max_parts, max_bytes))
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeBrokenDetachDenied);
            LOG_ERROR(log, "Not detaching {} broken parts of table {}: the shared isolated set would pass the limits "
                "({} parts / {} bytes are isolated, the batch has {} parts)",
                prepared.size(), storage.getStorageID().getNameForLogs(), broken.count, broken.bytes, prepared.size());
            return;
        }

        /// Build the multi: the 4 header requests and the notify requests count toward the budget too.
        const size_t max_request_size = zookeeper->getArgs().max_request_size;
        const size_t max_batch_bytes = max_request_size ? std::max<size_t>(1024, max_request_size / 2) : 512 * 1024;
        const size_t max_ops = max_batch_bytes / 256;
        auto op_bytes = [](const Coordination::RequestPtr & op) { return 64 + op->bytesSize(); };

        size_t ops_count = 0;
        size_t ops_bytes = 0;
        Coordination::Requests ops;
        auto add_request = [&](Coordination::RequestPtr op)
        {
            ops_count += 1;
            ops_bytes += op_bytes(op);
            ops.emplace_back(std::move(op));
        };
        add_request(zkutil::makeSetRequest(table_path / "alter_partition_version", "", alter_stat.version));
        add_request(StorageSharedMergeTree::makeCheckStatRequest(table_path / "broken_parts", broken.root_version, broken.root_czxid));
        add_request(zkutil::makeSetRequest(table_path / "broken_parts", "", broken.root_version));
        add_request(StorageSharedMergeTree::makeCheckStatRequest(
            table_path / "parts", parts_root.version, /*czxid=*/ -1, /*ephemeral_owner=*/ -1, parts_root.cversion));

        /// The notify requests come after the candidates: reserve room for the most they can be.
        const size_t notify_ops = BROKEN_DETACH_BATCH_MAX + 1;
        const size_t notify_bytes = notify_ops * (64 + 256);

        /// The budget must hold at least one candidate (its check, snapshot-lock, record create and part remove) plus the
        /// header and the notify reserve; otherwise the multi cannot detach anything and the failure must not be silent.
        const size_t min_candidate_ops = 5;
        const size_t min_candidate_bytes = min_candidate_ops * (64 + 256);
        if (ops_count + min_candidate_ops + notify_ops > max_ops || ops_bytes + min_candidate_bytes + notify_bytes > max_batch_bytes)
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeBrokenDetachDenied);
            LOG_ERROR(log, "Cannot detach broken parts of table {}: the multi request budget ({} ops / {} bytes) does not hold "
                "even one candidate", storage.getStorageID().getNameForLogs(), max_ops, max_batch_bytes);
            return;
        }

        std::vector<Candidate> detached;
        std::set<String> affected_partitions;
        std::set<String> created_broken_parents;
        for (auto & p : prepared)
        {
            if (detached.size() >= BROKEN_DETACH_BATCH_MAX)
                break;   /// The rest wait for the next round.
            size_t one_ops = p.ops.size();
            size_t one_bytes = 0;
            for (const auto & op : p.ops)
                one_bytes += op_bytes(op);
            /// The partition parent of `broken_parts` is created only here (never a pre-created empty parent), once per
            /// partition and before its child records (design phase 2 block 4). It is recorded only once the candidate is
            /// actually added to the multi.
            const bool needs_broken_parent = !broken.partitions.contains(p.candidate.partition_id)
                && !created_broken_parents.contains(p.candidate.partition_id);
            if (needs_broken_parent)
            {
                const fs::path broken_parent = table_path / "broken_parts" / p.candidate.partition_id;
                p.ops.insert(p.ops.begin(), zkutil::makeCreateRequest(broken_parent, "", zkutil::CreateMode::Persistent));
                one_ops += 1;
                one_bytes += op_bytes(p.ops.front());
            }
            if (ops_count + one_ops + notify_ops > max_ops || ops_bytes + one_bytes + notify_bytes > max_batch_bytes)
                break;   /// The multi is at its size budget: the rest wait for the next round.
            for (auto & op : p.ops)
                add_request(std::move(op));
            detached.push_back(std::move(p.candidate));
            affected_partitions.insert(detached.back().partition_id);
            if (needs_broken_parent)
                created_broken_parents.insert(detached.back().partition_id);
        }
        if (detached.empty())
            return;

        /// Notify every affected partition and the whole table: deleting a child does not fire the partition data watch.
        for (const auto & partition_id : affected_partitions)
            ops.emplace_back(zkutil::makeSetRequest(table_path / "parts" / partition_id, "", -1));
        ops.emplace_back(zkutil::makeSetRequest(table_path / "virtual_parts", "", -1));

        /// A stop() while the confirm ran must not commit an isolation: check right before the send. The setting may be changed too.
        if (is_cancelled() || storage.isReadonlyBySetting())
            return;

        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOPERATIONTIMEOUT;
        try
        {
            code = tryFencedMulti(zookeeper, storage.getWriteBarrier(), ops, responses, /*check_session_valid=*/ true);
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            /// A lost session / timeout: an unknown outcome, decided below after the fence.
            code = Coordination::Error::ZOPERATIONTIMEOUT;
            responses.clear();
        }
        if (code == Coordination::Error::ZOK)
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeBrokenPartsDetached, detached.size());
            String names;
            for (const auto & c : detached)
                names += (names.empty() ? "" : ", ") + c.name;
            LOG_WARNING(log, "Detached {} broken parts of table {} (moved to broken_parts): {}",
                detached.size(), storage.getStorageID().getNameForLogs(), names);
            for (const auto & c : detached)
                forgetSuspect(c.name, c.record_czxid);
            return;
        }
        if (Coordination::isUserError(code) && !responses.empty())
            continue;   /// A concurrent change: re-read everything and retry (with a fresh session at the top).
        /// A lost answer: decided only after the fence (design phase 2 block 4). Unknown: leave it for the next round.
        const auto outcome = decideDetachOutcome(storage, detached, alter_stat.czxid, alter_stat.version);
        if (outcome == DetachOutcome::Committed)
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeBrokenPartsDetached, detached.size());
            for (const auto & c : detached)
                forgetSuspect(c.name, c.record_czxid);
            return;
        }
        if (outcome == DetachOutcome::Unknown)
        {
            LOG_WARNING(log, "The outcome of detaching {} broken parts is unknown: it is left to the next round", detached.size());
            return;
        }
        /// Proved not committed: re-read everything and retry (with a fresh session at the top).
        continue;
    }
}

}
