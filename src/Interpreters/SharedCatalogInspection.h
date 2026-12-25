#pragma once

#include <Interpreters/SharedCatalogReplica.h>
#include <Interpreters/SharedCatalogState.h>
#include <Interpreters/SharedCatalogStore.h>

#include <map>
#include <optional>
#include <set>
#include <vector>


namespace DB
{

/// Everything that the catalog has in Keeper, for people (clickhouse shared-catalog-util). The nodes are read one after another, so the
/// parts may be of different moments; `is_stable` says that no visible commit was made meanwhile.
struct CatalogContents
{
    struct Intention
    {
        CatalogObject object;
        bool is_locked = false;
    };

    struct HistoryEntry
    {
        /// nullopt: malformed, `problem` says why.
        std::optional<CatalogHistoryEntry> entry;
        String problem;
    };

    struct Replica
    {
        /// nullopt: malformed.
        std::optional<Int32> version;
        std::optional<CatalogReplicaInfo> info;
        bool is_active = false;
        std::map<UUID, String> failed;
        std::map<UUID, String> pending;
        /// The children of `failed` and `pending` that are not UUIDs, as they are.
        Strings malformed_nodes;
    };

    UUID catalog_uuid{};
    bool is_stable = false;
    /// The visible objects.
    CatalogTargetState state;
    std::map<UUID, Intention> intentions;
    /// The UUIDs as they are written, by the paths of the nodes.
    std::map<String, String> names;
    /// The databases that have a node for the names of their tables.
    std::set<String> table_name_directories;
    std::map<Int32, HistoryEntry> history;
    std::map<String, Replica> replicas;
    /// Why the shared entities of the objects that are being removed are not what the records say: their removal has stopped (5.3).
    std::map<UUID, String> stopped_removals;
};

/// Only reads.
CatalogContents readCatalogContents(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const CatalogReadLimits & limits);

struct CatalogProblem
{
    /// What it is about: a UUID, a node or the name of a replica.
    String object;
    String text;
};

/// Verifies what the servers rely on. `now` is in seconds, by the clock of this host. An empty result: everything is right.
std::vector<CatalogProblem> checkCatalogContents(
    const CatalogContents & contents, const CatalogPaths & paths, UInt64 intention_timeout_seconds, UInt64 now);

/// Why the shared entity of the object cannot be proved to be its own any more; nothing if it is there as it must be, if there is none,
/// or if it is removed already.
std::optional<String> findCatalogInstanceProblem(
    const zkutil::ZooKeeperPtr & zookeeper, const UUID & catalog_uuid, const CatalogObject & object);

/// Nobody may be removing the object: the lock is on the main object of its group, or on the object itself if it is removed alone (5.7).
void addNoDropLockChecks(Coordination::Requests & requests, const CatalogPaths & paths, const CatalogObject & object);

/// For the tool only: throws HAVE_DEPENDENT_OBJECTS if the database has a table that is not dropped. DROP DATABASE in SQL drops them (5.8).
void checkCatalogDatabaseIsEmpty(const CatalogTargetState & state, const UUID & database_uuid);

/// The targets of DROP of a table with its whole group, or of a database (its tables follow it later). Throws if the object cannot be
/// dropped by itself. `drop_delay_seconds` is how long UNDROP is possible.
std::vector<CatalogPlan::Target> makeCatalogDropTargets(
    const CatalogTargetState & state, const UUID & uuid, UInt64 drop_delay_seconds, UInt64 now);

}
