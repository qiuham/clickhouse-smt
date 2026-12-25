#pragma once

#include <base/types.h>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

namespace DB
{

class StorageSharedMergeTree;

/// The Keeper layout of the lightweight-snapshot lock tree (design 3.1).
/// `/clickhouse/snapshot/` holds four service children and one `{table_uuid}` child per locked table:
///   in_progress/{snapshot_id}          ephemeral; the creation (empty data, written before any part lock) or the
///                                      SYSTEM UNLOCK (data = a random token) of this snapshot id is running
///   committed/{snapshot_id}            persistent, data = SnapshotCommitRecord; the commit point
///   committed/{snapshot_id}/{mount_id} persistent, data = SnapshotMountPin; a table mounts this snapshot (6c design 5.1)
///   committed/{snapshot_id}/@backup-{holder_id}   ephemeral, data = SnapshotBackupHolder; a BACKUP FROM SNAPSHOT is running
///   mount_creating/{mount_id}          ephemeral, data = SnapshotMountGuard; a mounted table is being created
///   commit_mutex                       ephemeral, shared by a snapshot commit and a last-replica DROP
///   {table_uuid}/{part_name}/{snapshot_id}   persistent, data = SnapshotLockRecord
///   {table_uuid}/{part_name}/@mount-{mount_id}   persistent, data = SnapshotMountHolder; keeps the part for a mounted table
inline constexpr std::string_view SNAPSHOT_ROOT_PATH = "/clickhouse/snapshot";
inline constexpr std::string_view SNAPSHOT_IN_PROGRESS_NAME = "in_progress";
inline constexpr std::string_view SNAPSHOT_COMMITTED_NAME = "committed";
inline constexpr std::string_view SNAPSHOT_COMMIT_MUTEX_NAME = "commit_mutex";
inline constexpr std::string_view SNAPSHOT_MOUNT_CREATING_NAME = "mount_creating";

/// The four service children of the root are never table-UUID lock trees; every scan of the lock
/// tree (unlock, dead-lock reclaimer, system.snapshot_parts) excludes them.
inline bool isSnapshotServiceNode(std::string_view name)
{
    return name == SNAPSHOT_IN_PROGRESS_NAME || name == SNAPSHOT_COMMITTED_NAME || name == SNAPSHOT_COMMIT_MUTEX_NAME
        || name == SNAPSHOT_MOUNT_CREATING_NAME;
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

/// A UUID as `toString(UUID)` prints it. The records of the mounts and their node names hold only this form, so they are compared
/// as strings.
inline bool isCanonicalUUIDString(std::string_view s)
{
    return isValidTableUUIDString(s) && std::none_of(s.begin(), s.end(), [](char c) { return c >= 'A' && c <= 'F'; });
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
///   u8 version=2 | u64 creation_czxid(LE) | String info (unsigned LEB128 length prefix, UTF-8)
/// `creation_czxid` is the czxid of the `in_progress/{id}` node of the creation that committed. The commit multi checks and removes that
/// very node, and no other node ever has the same czxid, so it tells which creation made the commit point: the id and `info` may be the
/// same for two of them. Version 1 has no `creation_czxid`; the snapshots committed with it are still read.
/// `info` is the credential-free locator (`backup_info.withoutS3Credentials(context).toString()`): displayed by
/// `system.snapshot_locks`, never used to re-open the backup.
struct SnapshotCommitRecord
{
    int64_t creation_czxid = 0;   /// 0: version 1, not known.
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

inline String serializeSnapshotCommitRecord(std::string_view info, int64_t creation_czxid)
{
    String data;
    data.push_back(2);
    for (size_t i = 0; i < sizeof(UInt64); ++i)
        data.push_back(static_cast<char>((static_cast<UInt64>(creation_czxid) >> (8 * i)) & 0xFF));
    appendSnapshotVarUInt(data, info.size());
    data.append(info.data(), info.size());
    return data;
}

/// Returns the commit record, or nullopt on a truncated varint / wrong version. The caller decides whether a failure
/// is a per-row error (system.snapshot_locks) or a whole-query error.
inline std::optional<SnapshotCommitRecord> tryParseSnapshotCommitRecord(std::string_view data)
{
    if (data.empty() || (data[0] != 1 && data[0] != 2))
        return std::nullopt;
    size_t offset = 1;
    int64_t creation_czxid = 0;
    if (data[0] == 2)
    {
        if (data.size() < offset + sizeof(UInt64))
            return std::nullopt;
        UInt64 value = 0;
        for (size_t i = 0; i < sizeof(UInt64); ++i)
            value |= static_cast<UInt64>(static_cast<UInt8>(data[offset + i])) << (8 * i);
        creation_czxid = static_cast<int64_t>(value);
        if (creation_czxid <= 0)
            return std::nullopt;
        offset += sizeof(UInt64);
    }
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
            /// No trailing garbage is tolerated: the record is exactly the version, the fields and the info bytes.
            if (length != data.size() - offset)
                return std::nullopt;
            SnapshotCommitRecord record;
            record.creation_czxid = creation_czxid;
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

/// The Keeper path of the "in progress" marker of a snapshot id.
inline String snapshotInProgressPath(const String & snapshot_id)
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_IN_PROGRESS_NAME) + "/" + snapshot_id;
}

/// The Keeper path of the commit point of a snapshot.
inline String snapshotCommittedPath(const String & snapshot_id)
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_COMMITTED_NAME) + "/" + snapshot_id;
}

/// The nodes of a table that mounts a snapshot (6c design 5.1), relative to the root of the table.
/// `snapshot_mount` (data = SnapshotMountSourceInfo) makes the table a mounted one. Its children: `creating` (ephemeral, until the
/// first activation) and `ready` (persistent, created together with the last published parts).
inline constexpr std::string_view SNAPSHOT_MOUNT_TABLE_NODE = "snapshot_mount";
inline constexpr std::string_view SNAPSHOT_MOUNT_CREATING_NODE = "creating";
inline constexpr std::string_view SNAPSHOT_MOUNT_READY_NODE = "ready";
/// `manifests` belongs to the layout of the first version of the engine, and every earlier build refuses to open a table that has
/// it. A mounted table creates it for exactly that: a build that does not know `snapshot_mount` would otherwise open the table as
/// an ordinary writable one whose parts it cannot find (6c design 7.2).
inline constexpr std::string_view LEGACY_MANIFESTS_TABLE_NODE = "manifests";

/// `mount_id` is a new random UUID for every attempt to create a mounted table, so it identifies the instance of the table.
inline String snapshotMountPinPath(const String & snapshot_id, const String & mount_id)
{
    return snapshotCommittedPath(snapshot_id) + "/" + mount_id;
}

inline String snapshotMountGuardPath(const String & mount_id)
{
    return std::string(SNAPSHOT_ROOT_PATH) + "/" + std::string(SNAPSHOT_MOUNT_CREATING_NAME) + "/" + mount_id;
}

/// `@` is not allowed in a snapshot id, on purpose: the builds that do not know the holders leave a lock parent with an
/// unknown child alone, so they never remove the part of a mounted table (6c design 7.3).
inline constexpr std::string_view SNAPSHOT_MOUNT_HOLDER_PREFIX = "@mount-";
/// A child of `committed/{snapshot_id}` that belongs to a BACKUP made from the snapshot. The other children are the pins of the mounts.
inline constexpr std::string_view SNAPSHOT_BACKUP_HOLDER_PREFIX = "@backup-";

inline String snapshotMountHolderName(const String & mount_id)
{
    return std::string(SNAPSHOT_MOUNT_HOLDER_PREFIX) + mount_id;
}

/// The `mount_id` in the name of a holder; nullopt when the name is not one of a holder.
inline std::optional<String> tryGetMountIdFromHolderName(std::string_view name)
{
    if (!name.starts_with(SNAPSHOT_MOUNT_HOLDER_PREFIX))
        return std::nullopt;
    name.remove_prefix(SNAPSHOT_MOUNT_HOLDER_PREFIX.size());
    if (!isCanonicalUUIDString(name))
        return std::nullopt;
    return String(name);
}

/// The records of the mounts are texts: the line `format version: 1`, then one `key: value` line per field, every field exactly
/// once and in a fixed order. A backslash and a newline in a value are escaped. Anything else is a parse failure.
inline constexpr std::string_view SNAPSHOT_MOUNT_RECORD_HEADER = "format version: 1";

inline void appendEscapedRecordValue(String & data, std::string_view value)
{
    for (char c : value)
    {
        if (c == '\\')
            data += "\\\\";
        else if (c == '\n')
            data += "\\n";
        else
            data += c;
    }
}

inline std::optional<String> tryUnescapeRecordValue(std::string_view escaped)
{
    String value;
    for (size_t i = 0; i < escaped.size(); ++i)
    {
        if (escaped[i] != '\\')
        {
            value += escaped[i];
            continue;
        }
        if (++i == escaped.size())
            return std::nullopt;
        if (escaped[i] == '\\')
            value += '\\';
        else if (escaped[i] == 'n')
            value += '\n';
        else
            return std::nullopt;
    }
    return value;
}

inline String serializeSnapshotMountRecord(std::initializer_list<std::pair<std::string_view, std::string_view>> fields)
{
    String data(SNAPSHOT_MOUNT_RECORD_HEADER);
    data += '\n';
    for (const auto & [key, value] : fields)
    {
        data += key;
        data += ": ";
        appendEscapedRecordValue(data, value);
        data += '\n';
    }
    return data;
}

/// The values of `keys`, in the same order.
inline std::optional<std::vector<String>> tryParseSnapshotMountRecord(
    std::string_view data, std::initializer_list<std::string_view> keys)
{
    auto read_line = [&]() -> std::optional<std::string_view>
    {
        const size_t end = data.find('\n');
        if (end == std::string_view::npos)
            return std::nullopt;
        const auto line = data.substr(0, end);
        data.remove_prefix(end + 1);
        return line;
    };

    if (read_line() != SNAPSHOT_MOUNT_RECORD_HEADER)
        return std::nullopt;

    std::vector<String> values;
    values.reserve(keys.size());
    for (std::string_view key : keys)
    {
        auto line = read_line();
        if (!line || !line->starts_with(key))
            return std::nullopt;
        line->remove_prefix(key.size());
        if (!line->starts_with(": "))
            return std::nullopt;
        line->remove_prefix(2);

        auto value = tryUnescapeRecordValue(*line);
        if (!value)
            return std::nullopt;
        values.push_back(std::move(*value));
    }
    if (!data.empty())
        return std::nullopt;
    return values;
}

/// The data of a holder.
struct SnapshotMountHolder
{
    String snapshot_id;
    String mount_id;
};

inline String serializeSnapshotMountHolder(const SnapshotMountHolder & holder)
{
    return serializeSnapshotMountRecord({{"snapshot_id", holder.snapshot_id}, {"mount_id", holder.mount_id}});
}

/// `name` is the name of the node: a holder whose data names another mount is malformed.
inline std::optional<SnapshotMountHolder> tryParseSnapshotMountHolder(std::string_view name, std::string_view data)
{
    const auto mount_id = tryGetMountIdFromHolderName(name);
    auto values = tryParseSnapshotMountRecord(data, {"snapshot_id", "mount_id"});
    if (!mount_id || !values || !isValidSnapshotId((*values)[0]) || (*values)[1] != *mount_id)
        return std::nullopt;
    return SnapshotMountHolder{std::move((*values)[0]), std::move((*values)[1])};
}

/// The data of a guard.
struct SnapshotMountGuard
{
    String snapshot_id;
};

inline String serializeSnapshotMountGuard(const SnapshotMountGuard & guard)
{
    return serializeSnapshotMountRecord({{"snapshot_id", guard.snapshot_id}});
}

inline std::optional<SnapshotMountGuard> tryParseSnapshotMountGuard(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {"snapshot_id"});
    if (!values || !isValidSnapshotId((*values)[0]))
        return std::nullopt;
    return SnapshotMountGuard{std::move((*values)[0])};
}

/// A canonical absolute Keeper path: starts with '/', no trailing '/', and no empty, "." or ".." components.
inline bool isSafeSnapshotMountKeeperPath(const String & path)
{
    if (path.size() < 2 || path.front() != '/' || path.back() == '/')
        return false;
    size_t component_begin = 1;
    while (component_begin < path.size())
    {
        const size_t slash = path.find('/', component_begin);
        const size_t component_end = slash == String::npos ? path.size() : slash;
        const std::string_view component(path.data() + component_begin, component_end - component_begin);
        if (component.empty() || component == "." || component == ".." || component.find('\0') != std::string_view::npos)
            return false;
        if (slash == String::npos)
            break;
        component_begin = slash + 1;
    }
    return true;
}

/// A canonical relative disk path: non-empty, no leading or trailing '/', and no empty, "." or ".." components.
inline bool isSafeSnapshotMountDiskPath(const String & path)
{
    if (path.empty() || path.front() == '/' || path.back() == '/')
        return false;
    size_t component_begin = 0;
    while (component_begin <= path.size())
    {
        const size_t slash = path.find('/', component_begin);
        const size_t component_end = slash == String::npos ? path.size() : slash;
        const std::string_view component(path.data() + component_begin, component_end - component_begin);
        if (component.empty() || component == "." || component == ".." || component.find('\0') != std::string_view::npos)
            return false;
        if (slash == String::npos)
            break;
        component_begin = slash + 1;
    }
    return true;
}

/// The data of a pin.
struct SnapshotMountPin
{
    String source_table_uuid;
    /// The root of the mounted table in Keeper.
    String mounted_zookeeper_path;
    /// The name the mounted table was created with, for messages only: a RENAME does not change it.
    String mounted_table_name;
};

inline String serializeSnapshotMountPin(const SnapshotMountPin & pin)
{
    return serializeSnapshotMountRecord({
        {"source_table_uuid", pin.source_table_uuid},
        {"mounted_zookeeper_path", pin.mounted_zookeeper_path},
        {"mounted_table_name", pin.mounted_table_name}});
}

inline std::optional<SnapshotMountPin> tryParseSnapshotMountPin(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {"source_table_uuid", "mounted_zookeeper_path", "mounted_table_name"});
    if (!values || !isCanonicalUUIDString((*values)[0]))
        return std::nullopt;
    const String & path = (*values)[1];
    if (!isSafeSnapshotMountKeeperPath(path))
        return std::nullopt;
    return SnapshotMountPin{std::move((*values)[0]), std::move((*values)[1]), std::move((*values)[2])};
}

/// The data of `{table}/snapshot_mount`: where a mounted table finds the parts, and the identity of the disk that has them (6c
/// design 3.4 and 3.6). It holds neither the address of the backup nor any credentials.
struct SnapshotMountSourceInfo
{
    String mount_id;
    String snapshot_id;
    /// The instance of the commit point: another snapshot may take the same id later.
    int64_t committed_czxid = 0;
    String backup_uuid;
    String source_table_uuid;
    /// The directory of the source table, without a trailing slash. Only for reading and as the source of hard links.
    String source_path_on_disk;

    /// The disk. The paths and the endpoint are stored without a trailing slash; the endpoint may be empty.
    String metadata_type;
    String metadata_zookeeper_name;
    String metadata_zookeeper_path;
    String object_storage_type;
    String objects_namespace;
    String endpoint;
};

inline String serializeSnapshotMountSourceInfo(const SnapshotMountSourceInfo & info)
{
    const String committed_czxid = std::to_string(info.committed_czxid);
    return serializeSnapshotMountRecord({
        {"mount_id", info.mount_id},
        {"snapshot_id", info.snapshot_id},
        {"committed_czxid", committed_czxid},
        {"backup_uuid", info.backup_uuid},
        {"source_table_uuid", info.source_table_uuid},
        {"source_path_on_disk", info.source_path_on_disk},
        {"metadata_type", info.metadata_type},
        {"metadata_zookeeper_name", info.metadata_zookeeper_name},
        {"metadata_zookeeper_path", info.metadata_zookeeper_path},
        {"object_storage_type", info.object_storage_type},
        {"objects_namespace", info.objects_namespace},
        {"endpoint", info.endpoint}});
}

inline std::optional<SnapshotMountSourceInfo> tryParseSnapshotMountSourceInfo(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {
        "mount_id", "snapshot_id", "committed_czxid", "backup_uuid", "source_table_uuid", "source_path_on_disk", "metadata_type",
        "metadata_zookeeper_name", "metadata_zookeeper_path", "object_storage_type", "objects_namespace", "endpoint"});
    if (!values)
        return std::nullopt;

    SnapshotMountSourceInfo info;
    const String & czxid = (*values)[2];
    const auto [end, error] = std::from_chars(czxid.data(), czxid.data() + czxid.size(), info.committed_czxid);
    if (error != std::errc{} || end != czxid.data() + czxid.size() || info.committed_czxid <= 0)
        return std::nullopt;

    info.mount_id = std::move((*values)[0]);
    info.snapshot_id = std::move((*values)[1]);
    info.backup_uuid = std::move((*values)[3]);
    info.source_table_uuid = std::move((*values)[4]);
    info.source_path_on_disk = std::move((*values)[5]);
    info.metadata_type = std::move((*values)[6]);
    info.metadata_zookeeper_name = std::move((*values)[7]);
    info.metadata_zookeeper_path = std::move((*values)[8]);
    info.object_storage_type = std::move((*values)[9]);
    info.objects_namespace = std::move((*values)[10]);
    info.endpoint = std::move((*values)[11]);

    if (!isCanonicalUUIDString(info.mount_id) || !isValidSnapshotId(info.snapshot_id) || !isCanonicalUUIDString(info.backup_uuid)
        || !isCanonicalUUIDString(info.source_table_uuid) || !isSafeSnapshotMountDiskPath(info.source_path_on_disk)
        || info.metadata_type.empty() || info.metadata_zookeeper_name.empty() || !isSafeSnapshotMountKeeperPath(info.metadata_zookeeper_path)
        || info.object_storage_type.empty() || info.objects_namespace.empty())
        return std::nullopt;
    return info;
}

/// The data of `committed/{snapshot_id}/@backup-{holder_id}` (6d design 4.5): while a BACKUP FROM SNAPSHOT runs, it keeps the commit
/// point, and so the locks. `holder_id` is a new random UUID, it is not the UUID of the backup.
struct SnapshotBackupHolder
{
    String operation_id;   /// `id` in system.backups.
    String destination;    /// BackupFactory::getDestinationIdentity, it has no credentials.
};

inline String snapshotBackupHolderPath(const String & snapshot_id, const String & holder_id)
{
    return snapshotCommittedPath(snapshot_id) + "/" + std::string(SNAPSHOT_BACKUP_HOLDER_PREFIX) + holder_id;
}

inline String serializeSnapshotBackupHolder(const SnapshotBackupHolder & holder)
{
    return serializeSnapshotMountRecord({{"operation_id", holder.operation_id}, {"destination", holder.destination}});
}

/// `name` is the name of the node.
inline std::optional<SnapshotBackupHolder> tryParseSnapshotBackupHolder(std::string_view name, std::string_view data)
{
    if (!name.starts_with(SNAPSHOT_BACKUP_HOLDER_PREFIX))
        return std::nullopt;
    name.remove_prefix(SNAPSHOT_BACKUP_HOLDER_PREFIX.size());
    if (!isCanonicalUUIDString(name))
        return std::nullopt;
    auto values = tryParseSnapshotMountRecord(data, {"operation_id", "destination"});
    if (!values || (*values)[0].empty() || (*values)[1].empty())
        return std::nullopt;
    return SnapshotBackupHolder{std::move((*values)[0]), std::move((*values)[1])};
}

/// The disk of a mounted table must be the very disk that has the parts (6c design 3.4). Returns the name of the first of the six
/// fields that differs, or an empty string.
inline std::string_view findSnapshotMountDiskDifference(const SnapshotMountSourceInfo & lhs, const SnapshotMountSourceInfo & rhs)
{
    if (lhs.metadata_type != rhs.metadata_type)
        return "metadata type";
    if (lhs.metadata_zookeeper_name != rhs.metadata_zookeeper_name)
        return "Keeper name";
    if (lhs.metadata_zookeeper_path != rhs.metadata_zookeeper_path)
        return "metadata path in Keeper";
    if (lhs.object_storage_type != rhs.object_storage_type)
        return "object storage type";
    if (lhs.objects_namespace != rhs.objects_namespace)
        return "namespace";
    if (lhs.endpoint != rhs.endpoint)
        return "endpoint";
    return {};
}

/// What a RESTORE with `mount_readonly_parts_from_snapshot` does with a table, by its engine in the backup (6c design 2.2).
enum class SnapshotMountEngineDecision : UInt8
{
    Mount,
    NotShared,                       /// Restored as usual.
    ReplicatedAsShared,              /// Refused: the parts of a Replicated table are copied to a snapshot, they have no locks.
    ViewWithSharedInnerTable,        /// Refused: not supported.
};

/// `inner_engine` is the engine of the inner table of a materialized view, empty for everything else.
inline SnapshotMountEngineDecision computeSnapshotMountEngineDecision(
    std::string_view engine, std::string_view inner_engine, bool restore_replicated_as_shared)
{
    auto is_merge_tree_of = [](std::string_view name, std::string_view prefix) { return name.starts_with(prefix) && name.ends_with("MergeTree"); };
    if (restore_replicated_as_shared && (is_merge_tree_of(engine, "Replicated") || is_merge_tree_of(inner_engine, "Replicated")))
        return SnapshotMountEngineDecision::ReplicatedAsShared;
    if (is_merge_tree_of(inner_engine, "Shared"))
        return SnapshotMountEngineDecision::ViewWithSharedInnerTable;
    return is_merge_tree_of(engine, "Shared") ? SnapshotMountEngineDecision::Mount : SnapshotMountEngineDecision::NotShared;
}

}
