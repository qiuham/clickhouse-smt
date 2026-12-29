#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Memory/MetadataStorageFromMemory.h>
#include <Core/Types.h>

#include <map>
#include <memory>

namespace DB
{

/// The `blobs.list` node of a part (settings `shared_merge_tree_use_blobs_list_for_parts`,
/// `shared_merge_tree_blobs_list_inline_file_max_bytes`; design 3.2, 4.7): one Keeper node `<part directory>/blobs.list` holds
/// every file and directory of the part, by the path relative to the part directory (`columns.txt`, `p.proj/data.bin`), so a
/// move of the part directory moves one node and changes nothing inside. A file is the standard DiskObjectStorageMetadata
/// record (as MetadataStorageFromMemory::getSerializedMetadata produces it: `ref_count` 0; objects, inline data and the read-only
/// flag kept). A part directory with this node has no other child in Keeper.
///
/// The outer encoding is [inferred] (the official one is not public):
///   blobs.list\t<format version>\n<entries>\t<total record bytes>\n
///   then per entry: `d` or `f`, \t, escaped relative path, \t, record length, \n, record bytes, \n.
struct KeeperBlobsList
{
    static constexpr std::string_view NODE_NAME = "blobs.list";
    static constexpr UInt64 FORMAT_VERSION = 1;

    struct Entry
    {
        bool is_directory = false;
        /// The serialized record of a file; empty for a directory.
        String record;
    };
    /// By relative path; a directory has its own entry (an empty projection directory stays).
    using Entries = std::map<String, Entry>;

    static String encode(const Entries & entries);
    /// Throws CORRUPTED_DATA on a broken node: a header or record length beyond the node, a directory with a record, a path
    /// that is empty, absolute, has an empty, `.`, `..` or `blobs.list` component, is repeated, or whose parent directory is not
    /// listed. Objects shared by two records are checked by checkObjectsUnique(), not here.
    static Entries decode(const String & data);

    /// The objects of the records, one per object key (sizes kept: the dead queue gets the real size).
    static std::map<String, StoredObject> collectObjects(const Entries & entries, const String & compatible_key_prefix);
    /// Throws NOT_IMPLEMENTED (an ordinary exception) if two records reference the same object: one part owns an object once,
    /// `refcount` counts parts (CurrentMetrics.cpp:463), and MetadataStorageFromMemory allows one record per object
    /// (findRecordOfBlobUnlocked). Called before a node is written.
    static void checkObjectsUnique(const Entries & entries, const String & compatible_key_prefix, const String & part_for_errors);
};

/// A parsed `blobs.list` for reads: the directory structure in the official MetadataStorageFromMemory (listing and the path
/// topology), the records themselves as stored (the in-memory storage has no read-only flag).
class KeeperBlobsListView
{
public:
    KeeperBlobsListView(KeeperBlobsList::Entries entries_, const String & compatible_key_prefix_);

    bool existsFile(const String & relative_path) const;
    bool existsDirectory(const String & relative_path) const;
    /// Names of the direct children of a directory ("" is the part directory).
    Strings listDirectory(const String & relative_path) const;
    /// The record of a file; nullptr if there is no file at the path.
    DiskObjectStorageMetadataPtr readRecord(const String & relative_path, const String & full_path) const;
    /// Relative paths of all files.
    Strings files() const;

private:
    const KeeperBlobsList::Entries entries;
    const String compatible_key_prefix;
    std::shared_ptr<MetadataStorageFromMemory> tree;
};

using KeeperBlobsListViewPtr = std::shared_ptr<const KeeperBlobsListView>;

}
