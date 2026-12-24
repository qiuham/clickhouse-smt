#pragma once

#include <base/types.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace DB
{

class StorageSharedMergeTree;

/// The Keeper layout of the lightweight-snapshot lock tree (design 3.1).
/// `/clickhouse/snapshot/` holds three service children and one `{table_uuid}` child per locked table:
///   in_progress/{snapshot_id}          ephemeral, empty data, written before any part lock
///   committed/{snapshot_id}            persistent, data = SnapshotCommitRecord; the commit point
///   commit_mutex                       ephemeral, shared by a snapshot commit and a last-replica DROP
///   {table_uuid}/{part_name}/{snapshot_id}   persistent, data = SnapshotLockRecord
inline constexpr std::string_view SNAPSHOT_ROOT_PATH = "/clickhouse/snapshot";
inline constexpr std::string_view SNAPSHOT_IN_PROGRESS_NAME = "in_progress";
inline constexpr std::string_view SNAPSHOT_COMMITTED_NAME = "committed";
inline constexpr std::string_view SNAPSHOT_COMMIT_MUTEX_NAME = "commit_mutex";

/// The three service children of the root are never table-UUID lock trees; every scan of the lock
/// tree (unlock, dead-lock reclaimer, system.snapshot_parts) excludes them.
inline bool isSnapshotServiceNode(std::string_view name)
{
    return name == SNAPSHOT_IN_PROGRESS_NAME || name == SNAPSHOT_COMMITTED_NAME || name == SNAPSHOT_COMMIT_MUTEX_NAME;
}

/// A snapshot id is one tight path segment (design 4.1, entry validation; agy P1.2): non-empty, characters from
/// `[A-Za-z0-9._-]`, and not starting with '.'. This rejects `/`, empty segments, `.`/`..`, and every auxiliary node name an
/// operator could fabricate (e.g. `not@valid`). UUIDs and ordinary ids like `snapshot-1`/`a.b` pass. All three scans (unlock,
/// the reclaimer and system.snapshot_parts) and the entry validation share this single definition.
inline bool isValidSnapshotId(std::string_view id)
{
    if (id.empty() || id.front() == '.')
        return false;
    for (char c : id)
    {
        const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-';
        if (!ok)
            return false;
    }
    return true;
}

/// Whether `s` is a canonical textual UUID (`8-4-4-4-12` lowercase hex, 36 characters). Kept local (no IO dependency)
/// so the scan helpers stay header-only and unit-testable.
inline bool isValidTableUUIDString(std::string_view s)
{
    constexpr size_t LEN = 36;
    if (s.size() != LEN)
        return false;
    auto is_hex = [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'); };
    constexpr size_t positions[] = {8, 13, 18, 23};
    for (size_t i = 0; i < LEN; ++i)
    {
        bool is_separator = false;
        for (size_t p : positions)
            is_separator = is_separator || (i == p);
        if (is_separator)
        {
            if (s[i] != '-')
                return false;
        }
        else if (!is_hex(s[i]))
            return false;
    }
    return true;
}

/// `SnapshotLockRecord` (design 3.2): the data of a lock child. Fixed 24 bytes little-endian:
///   u8 version=1 | u8 reserved[7]=0 | u64 data_compressed_bytes(LE) | u64 data_uncompressed_bytes(LE)
/// Length != 24, version != 1 or a non-zero reserved byte -> parse failure. Only `system.snapshot_parts`
/// parses it; a failure there fails the whole query instead of emitting partially trusted rows.
struct SnapshotLockRecord
{
    UInt64 data_compressed_bytes = 0;
    UInt64 data_uncompressed_bytes = 0;
};

inline String serializeSnapshotLockRecord(const SnapshotLockRecord & record)
{
    String data(24, '\0');
    data[0] = 1;
    auto write_le = [&](size_t offset, UInt64 value)
    {
        for (size_t i = 0; i < 8; ++i)
            data[offset + i] = static_cast<char>((value >> (8 * i)) & 0xFF);
    };
    write_le(8, record.data_compressed_bytes);
    write_le(16, record.data_uncompressed_bytes);
    return data;
}

inline std::optional<SnapshotLockRecord> tryParseSnapshotLockRecord(std::string_view data)
{
    if (data.size() != 24)
        return std::nullopt;
    if (data[0] != 1)
        return std::nullopt;
    for (size_t i = 1; i < 8; ++i)
        if (data[i] != 0)
            return std::nullopt;
    auto read_le = [&](size_t offset)
    {
        UInt64 value = 0;
        for (size_t i = 0; i < 8; ++i)
            value |= static_cast<UInt64>(static_cast<UInt8>(data[offset + i])) << (8 * i);
        return value;
    };
    SnapshotLockRecord record;
    record.data_compressed_bytes = read_le(8);
    record.data_uncompressed_bytes = read_le(16);
    return record;
}

/// `SnapshotCommitRecord` (design 3.2): the data of a committed child.
///   u8 version=1 | String info (unsigned LEB128 length prefix, UTF-8)
/// `info` is the credential-free locator (`backup_info.withoutS3Credentials(context).toString()`): displayed by
/// `system.snapshot_locks`, never used to re-open the backup.
struct SnapshotCommitRecord
{
    String info;
};

inline void appendSnapshotVarUInt(String & out, UInt64 value)
{
    while (value >= 0x80)
    {
        out.push_back(static_cast<char>((value & 0x7F) | 0x80));
        value >>= 7;
    }
    out.push_back(static_cast<char>(value & 0x7F));
}

inline String serializeSnapshotCommitRecord(std::string_view info)
{
    String data;
    data.push_back(1);
    appendSnapshotVarUInt(data, info.size());
    data.append(info.data(), info.size());
    return data;
}

/// Returns the commit record, or nullopt on a truncated varint / wrong version. The caller decides whether a failure
/// is a per-row error (system.snapshot_locks) or a whole-query error.
inline std::optional<SnapshotCommitRecord> tryParseSnapshotCommitRecord(std::string_view data)
{
    if (data.empty() || data[0] != 1)
        return std::nullopt;
    size_t offset = 1;
    UInt64 length = 0;
    for (size_t shift = 0; shift < 64 && offset < data.size(); shift += 7)
    {
        UInt8 byte = static_cast<UInt8>(data[offset++]);
        /// The tenth byte (shift 63) may only contribute the lowest bit; anything more overflows UInt64.
        if (shift == 63 && (byte & 0x7F) > 1)
            return std::nullopt;
        length |= static_cast<UInt64>(byte & 0x7F) << shift;
        if ((byte & 0x80) == 0)
        {
            /// No trailing garbage is tolerated: the record is exactly version + varint + info bytes.
            if (offset + length != data.size())
                return std::nullopt;
            SnapshotCommitRecord record;
            record.info.assign(data.data() + offset, length);
            return record;
        }
    }
    /// A truncated varint, or one that would need more than 64 bits.
    return std::nullopt;
}

/// One part lock written by the producer, kept for the RAII rollback and the pre-commit revalidation (design 4.1/4.3).
/// `table` keeps the storage alive until the revalidation is done: the revalidation reads the table's Keeper nodes and
/// calls the table's own primitives, so the storage object must outlive the guard.
struct SnapshotWrittenLock
{
    std::shared_ptr<StorageSharedMergeTree> table;

    String table_uuid;
    String partition_id;
    String part_name;

    /// The lock tree node /clickhouse/snapshot/{uuid}/{part} and its child .../{sid}.
    String parent_path;
    int64_t parent_czxid = 0;
    int32_t parent_version = 0;
    bool parent_owned = false;

    String child_path;
    int64_t child_czxid = 0;
    int32_t child_version = 0;
    String child_data; /// The SnapshotLockRecord bytes written to the child.

    /// The Keeper metadata node of the part directory on the shared disk (check 3 of the revalidation).
    String part_dir_keeper_path;
    int64_t part_dir_czxid = 0;

    /// The table's parts record `parts/{partition}/{name}` (check 4 of the revalidation).
    String parts_record_path;
    int64_t parts_record_czxid = 0;
    int32_t parts_record_version = 0;
    String parts_record_text;

    /// The structure version of the table's `metadata` node (check 5) and the `alter_partition_version` node
    /// version (check 6) read together with the lock.
    Int32 metadata_version = 0;
    Int32 alter_partition_version = 0;
};

/// What the dead-lock reclaimer does with one lock child (design 4.6). Extracted as a pure decision so it is unit-testable
/// without a Keeper: the live fence (`checkNotExists(committed/{id})` + `checkNotExists(in_progress/{id})`) is still added to
/// the delete multi at run time; this decides the policy from the same inputs.
enum class ReclaimLockChildDecision : UInt8
{
    Reclaim,        /// Neither committed nor in progress: the child is a dead lock.
    SkipUnknownId,  /// Not a legal snapshot id: the whole parent is degraded and skipped, not auto-deleted.
    SkipCommitted,  /// A committed snapshot still holds it.
    SkipInProgress, /// A creation in progress still holds it.
};

inline ReclaimLockChildDecision computeReclaimLockChildDecision(
    std::string_view snapshot_id, const std::vector<String> & committed_children, const std::vector<String> & in_progress_children)
{
    if (!isValidSnapshotId(snapshot_id))
        return ReclaimLockChildDecision::SkipUnknownId;
    if (std::find(committed_children.begin(), committed_children.end(), String(snapshot_id)) != committed_children.end())
        return ReclaimLockChildDecision::SkipCommitted;
    if (std::find(in_progress_children.begin(), in_progress_children.end(), String(snapshot_id)) != in_progress_children.end())
        return ReclaimLockChildDecision::SkipInProgress;
    return ReclaimLockChildDecision::Reclaim;
}

/// The current (re-read) state of the nine revalidation objects, and the pure comparison to the captured state (design 4.3).
/// Extracted so the revalidation decision is unit-testable without a Keeper; `StorageSharedMergeTree::revalidateSnapshotLock`
/// reads the current state from Keeper and turns a non-None failure into an exception.
struct SnapshotRevalidationCurrent
{
    bool parent_exists = false;
    int64_t parent_czxid = 0;
    bool child_exists = false;
    int64_t child_czxid = 0;
    int32_t child_version = 0;
    String child_data;
    bool part_dir_exists = false;
    int64_t part_dir_czxid = 0;
    bool parts_record_exists = false;
    int64_t parts_record_czxid = 0;
    int32_t parts_record_version = 0;
    String parts_record_text;
    bool metadata_exists = false;
    int32_t metadata_version = 0;
    bool apv_exists = false;
    int32_t alter_partition_version = 0;
    bool drop_range_covers = false;
    bool unapplied_patch = false;
    bool table_dropped = false;
};

enum class SnapshotRevalidationFailure : UInt8
{
    None = 0,
    ParentInstance,
    Child,
    PartDir,
    PartsRecord,
    Metadata,
    AlterPartitionVersion,
    DropRange,
    UnappliedPatch,
    TableDropped,
};

inline SnapshotRevalidationFailure computeSnapshotRevalidationFailure(
    const SnapshotWrittenLock & lock, const SnapshotRevalidationCurrent & current)
{
    if (!current.parent_exists || current.parent_czxid != lock.parent_czxid)
        return SnapshotRevalidationFailure::ParentInstance;
    if (!current.child_exists || current.child_czxid != lock.child_czxid || current.child_version != lock.child_version
        || current.child_data != lock.child_data)
        return SnapshotRevalidationFailure::Child;
    if (!current.part_dir_exists || current.part_dir_czxid != lock.part_dir_czxid)
        return SnapshotRevalidationFailure::PartDir;
    if (!current.parts_record_exists || current.parts_record_czxid != lock.parts_record_czxid
        || current.parts_record_version != lock.parts_record_version || current.parts_record_text != lock.parts_record_text)
        return SnapshotRevalidationFailure::PartsRecord;
    if (!current.metadata_exists || current.metadata_version != lock.metadata_version)
        return SnapshotRevalidationFailure::Metadata;
    if (!current.apv_exists || current.alter_partition_version != lock.alter_partition_version)
        return SnapshotRevalidationFailure::AlterPartitionVersion;
    if (current.drop_range_covers)
        return SnapshotRevalidationFailure::DropRange;
    if (current.unapplied_patch)
        return SnapshotRevalidationFailure::UnappliedPatch;
    if (current.table_dropped)
        return SnapshotRevalidationFailure::TableDropped;
    return SnapshotRevalidationFailure::None;
}

/// The full Keeper path of a lock child for `table_uuid`/`part_name`/`snapshot_id`.
inline String snapshotLockChildPath(const String & table_uuid, const String & part_name, const String & snapshot_id)
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + table_uuid + "/" + part_name + "/" + snapshot_id;
}

/// The full Keeper path of a lock parent for `table_uuid`/`part_name`.
inline String snapshotLockParentPath(const String & table_uuid, const String & part_name)
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + table_uuid + "/" + part_name;
}

}
