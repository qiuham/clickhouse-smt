#pragma once

#include <Backups/SnapshotCommon.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <optional>
#include <string_view>


namespace DB
{

/// `{table}/catalog_owner`: the table belongs to a Shared Catalog (G23 design 5.2). It is created in the multi that creates the root of
/// the table and never changes. The tables of Atomic and Replicated databases do not have it, and these databases never create, join,
/// open or clean up a table that has it.
inline constexpr std::string_view CATALOG_OWNER_TABLE_NODE = "catalog_owner";

/// The records are texts in the format of the snapshot mounts (serializeSnapshotMountRecord). The identity of a disk is the six disk
/// fields of SnapshotMountSourceInfo (readSnapshotMountDisk, findSnapshotMountDiskDifference); its other fields are not used here.
struct SharedMergeTreeCatalogOwner
{
    String catalog_uuid;
    String table_uuid;
    /// As in the node `path_on_disk`.
    String path_on_disk;
    SnapshotMountSourceInfo disk;
};

String serializeCatalogOwner(const SharedMergeTreeCatalogOwner & owner);
std::optional<SharedMergeTreeCatalogOwner> tryParseCatalogOwner(std::string_view data);

/// How the czxid of a node is written by the very multi that creates the node: it is not known yet.
inline constexpr std::string_view INSTANCE_CZXID_SELF = "self";

/// nullopt is written as INSTANCE_CZXID_SELF.
String serializeInstanceCzxid(std::optional<int64_t> czxid);
/// Returns false if the text is neither INSTANCE_CZXID_SELF nor a positive number.
bool tryParseInstanceCzxid(std::string_view text, std::optional<int64_t> & czxid);

/// The only shared entity of a table: where its nodes and its files are (G23 design 2.2). What it says is the proof for the removal.
struct SharedMergeTreeInstance
{
    String zookeeper_path;
    String path_on_disk;
    SnapshotMountSourceInfo disk;
    /// The czxid of the root. nullopt is written as `self`: the root was created by the very multi that wrote this record, so its
    /// czxid is the mzxid of the node with the record.
    std::optional<int64_t> root_czxid;
};

String serializeSharedMergeTreeInstance(const SharedMergeTreeInstance & instance);
std::optional<SharedMergeTreeInstance> tryParseSharedMergeTreeInstance(std::string_view data);

/// What says which table is at a path, read by one request.
struct SharedMergeTreeRootNodes
{
    std::optional<int64_t> root_czxid;   /// nullopt: no table.
    bool has_replicas = false;
    bool is_dropped = false;
    /// The data of `dropped`. Atomic and Replicated databases write there the root in Keeper of the disk with the directory of the table.
    String dropped_data = {};
    std::optional<String> path_on_disk;
    std::optional<String> catalog_owner;
};

SharedMergeTreeRootNodes readSharedMergeTreeRootNodes(const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path);

/// Why the table that is at the path now is not `instance` owned by `owner`; nothing if it is. Without a Keeper request.
std::optional<String> findSharedMergeTreeInstanceProblem(
    const SharedMergeTreeRootNodes & nodes, const SharedMergeTreeInstance & instance, const SharedMergeTreeCatalogOwner & owner);

/// Verifies that the table exists, is the given instance and is not being dropped; throws otherwise. Has no side effects: takes no lock,
/// removes no leftovers and creates nothing, as opposed to CREATE (StorageSharedMergeTree::prepareTablePath). Returns the czxid of
/// the root, which everything written afterwards has to check.
int64_t openExistingTable(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeInstance & instance, const SharedMergeTreeCatalogOwner & owner);

}
