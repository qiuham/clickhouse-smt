#pragma once

#include <Core/Types.h>
#include <Core/UUID.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <functional>
#include <optional>
#include <vector>


namespace DB
{

/// The nodes of the Shared Catalog (G23 design 2.1).
///
///   <root>/format_version                 the version of the format and the UUID of the catalog
///   <root>/uuids                          its version is the global version: every visible commit sets it exactly once
///   <root>/uuids/<uuid>                   CatalogRecord
///   <root>/uuids/<uuid>/intention_lock    ephemeral: the session that is creating the object
///   <root>/uuids/<uuid>/drop_lock         ephemeral: the session that is removing the object
///   <root>/names/databases/<name>         the UUID of the database
///   <root>/names/tables/<uuid>/<name>     the UUID of the table; the first one is of the database
///   <root>/replicas/<name>                the version the server has applied
///   <root>/replicas/<name>/info, active (ephemeral), failed/<uuid>, pending/<uuid>
///   <root>/history/ddl-<number>           CatalogHistoryEntry
class CatalogPaths
{
public:
    explicit CatalogPaths(String root_) : root(std::move(root_)) {}

    const String & getRoot() const { return root; }
    String formatVersion() const { return root + "/format_version"; }

    String uuids() const { return root + "/uuids"; }
    String object(const UUID & uuid) const;
    String intentionLock(const UUID & uuid) const { return object(uuid) + "/intention_lock"; }
    String dropLock(const UUID & uuid) const { return object(uuid) + "/drop_lock"; }

    String names() const { return root + "/names"; }
    String databaseNames() const { return names() + "/databases"; }
    String databaseName(const String & name) const;
    String tableNames() const { return names() + "/tables"; }
    String tableNames(const UUID & database_uuid) const;
    String tableName(const UUID & database_uuid, const String & name) const;

    String replicas() const { return root + "/replicas"; }
    String replica(const String & name) const { return replicas() + "/" + name; }
    String replicaInfo(const String & name) const { return replica(name) + "/info"; }
    String replicaActive(const String & name) const { return replica(name) + "/active"; }
    String replicaFailed(const String & name) const { return replica(name) + "/failed"; }
    String replicaPending(const String & name) const { return replica(name) + "/pending"; }

    String history() const { return root + "/history"; }
    String historyEntry(Int32 seq) const;
    /// For a sequential node.
    String newHistoryEntry() const;

private:
    String root;
};

/// The session with the default Keeper: the catalog and the tables are changed by the same multis.
class CatalogSession
{
public:
    /// Returns the current session, a new one if the last has expired. As Context::getZooKeeper: a new session makes the requests of the
    /// previous ones with `check_session_valid` impossible (ZooKeeper::initSession).
    using Getter = std::function<zkutil::ZooKeeperPtr()>;

    CatalogSession(Getter getter_, CatalogPaths paths_) : getter(std::move(getter_)), paths(std::move(paths_)) {}

    const CatalogPaths & getPaths() const { return paths; }
    zkutil::ZooKeeperPtr get() const { return getter(); }

    /// After an unknown outcome of a multi with `check_session_valid`. Returns a new session that sees everything the old one has done;
    /// from now on the old one can do nothing more. Throws a Keeper error if that cannot be proved now.
    zkutil::ZooKeeperPtr getAfterFence(const zkutil::ZooKeeperPtr & lost) const;

private:
    Getter getter;
    CatalogPaths paths;
};

/// Reads of many nodes are limited in both ways, because one answer is one message.
struct CatalogReadLimits
{
    size_t max_entries = 1000;
    size_t max_bytes = 8 * 1024 * 1024;
};

/// Splits what is read into batches: the ends of the batches, by the sizes of the nodes. At least one node per batch.
std::vector<size_t> planCatalogReadBatches(const std::vector<size_t> & sizes, const CatalogReadLimits & limits);

/// The nodes in the order of `paths`; the error of a node that does not exist is ZNONODE, other errors are thrown. Without `sizes` they
/// are read first. The batches are of different moments.
std::vector<Coordination::GetResponse> readCatalogNodes(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths, const CatalogReadLimits & limits, std::vector<size_t> sizes = {});

/// `uuids` and `history` at one moment.
struct CatalogVersions
{
    /// The global version.
    Int32 version = 0;
    /// The numbers of the oldest and the newest entry. If there are none (only a new catalog): 0 and -1.
    Int32 first_seq = 0;
    Int32 last_seq = -1;
};

/// By one MULTI_READ (design 4.2).
CatalogVersions readCatalogVersions(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths);

/// Throws SUPPORT_IS_DISABLED if Keeper lacks something the catalog needs (design 2.4).
void checkCatalogKeeperFeatures(const zkutil::ZooKeeper & zookeeper);

/// Creates the root if it is not there, checks its format. Returns the UUID of the catalog. Before the first use it verifies how Keeper
/// numbers the sequential nodes, because the history relies on it.
UUID initializeCatalogRoot(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths);
/// Creates nothing: throws if there is no catalog.
UUID readCatalogUUID(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths);

/// The global version is Int32 and cannot begin again. Throws LIMIT_EXCEEDED if there is no room for another DDL query, writes a warning
/// when it is time to think about it.
void checkCatalogVersionForNewDDL(Int32 version);

}
