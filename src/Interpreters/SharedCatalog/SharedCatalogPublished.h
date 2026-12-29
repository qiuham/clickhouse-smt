#pragma once

#include <Core/QualifiedTableName.h>
#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <Interpreters/SharedCatalog/SharedCatalogLocalSlots.h>
#include <Interpreters/SharedCatalog/SharedCatalogNames.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Common/Exception.h>

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <boost/smart_ptr/shared_ptr.hpp>


namespace DB
{

using TableNamesSet = std::unordered_set<QualifiedTableName>;

/// An object of the catalog as the queries of this server see it.
struct SharedCatalogPublishedObject
{
    enum class State : UInt8
    {
        Ready,
        Failed,
        PendingRelease,   /// It is not broken, but not there yet: the previous object with this UUID is still in use.
    };

    /// The storage goes first, the reservation last.
    UUIDReservation reservation;
    CatalogObjectPtr object;
    State state = State::Ready;
    /// The database, or the database of the table.
    DatabasePtr database;
    /// Only of a table that is Ready.
    StoragePtr storage;
    String error;
};

/** Everything of the catalog that this server shows, at one moment (G23 design 4.4). Never changes: a query that has taken it sees
  * databases and tables that belong together, whatever happens meanwhile.
  *
  * Whoever releases an old snapshot last destroys it in its own thread. No storage is destroyed there: the slots own the storages that are
  * published, and SharedCatalogLocalQueue owns the others until nobody uses them. What may happen there is that a UUID is unlocked, which
  * takes only the lock of a part of the mapping.
  */
struct SharedCatalogSnapshot
{
    /// Grows with every publication in this process.
    UInt64 generation = 0;
    /// Of the catalog.
    CatalogVersions versions;
    std::unordered_map<UUID, SharedCatalogPublishedObject> objects;
    /// Never nullptr. Apart from the rest, because a query keeps the names longer than the snapshot (SharedCatalogQueryNames).
    SharedCatalogNamesPtr names = std::make_shared<const SharedCatalogNames>();

    const SharedCatalogPublishedObject * tryGet(const UUID & uuid) const;
    const SharedCatalogPublishedObject * tryGetTable(const UUID & database_uuid, const String & table_name) const;
    /// By the records, not by the storage: its name is changed a little later. Empty for a table whose database is not there.
    QualifiedTableName getTableName(const CatalogRecord & record) const;
};
using SharedCatalogSnapshotPtr = boost::shared_ptr<const SharedCatalogSnapshot>;

/// What DatabaseCatalog must change together with the snapshot. Everything is calculated before.
struct SharedCatalogDiff
{
    struct Database
    {
        UUID uuid{};
        /// Empty: it is not there.
        String old_name;
        String new_name;
        DatabasePtr database;
    };

    struct Dependencies
    {
        QualifiedTableName table;
        TableNamesSet referential;
        TableNamesSet loading;
        /// The source of a materialized view.
        TableNamesSet view;
    };

    struct Rename
    {
        StoragePtr storage;
        StorageID old_id;
        StorageID new_id;
    };

    std::vector<Database> databases;
    /// The tables that have only another name: their dependencies in the graph move with them.
    std::vector<std::pair<QualifiedTableName, QualifiedTableName>> renamed_dependents;
    /// The tables whose dependencies are replaced or removed, by their old names.
    std::vector<QualifiedTableName> removed_dependencies;
    std::vector<Dependencies> added_dependencies;
    /// A plain RENAME of the source of materialized views: the views follow the table. After an EXCHANGE they stay with the name.
    std::vector<std::pair<QualifiedTableName, QualifiedTableName>> renamed_sources;

    /// Not for DatabaseCatalog: the new names of the storages.
    std::vector<Rename> renames;
    /// Nobody may be executing a DDL query with these: the databases whose name was changed, and the tables of the others.
    std::set<String> locked_databases;
    std::set<std::pair<String, String>> locked_tables;
};

/// Why a table that is in the catalog cannot be used on this server; it has no storage.
Exception makeUnavailableTableException(const SharedCatalogPublishedObject & table, const String & database_name);

/// The query of the definition, with the names filled in. `database_name` is of the database, or of the table.
ASTPtr parseCatalogDefinition(const CatalogRecord & record, const String & database_name);

/// The state of the slots as a snapshot. The slots are of the objects that are visible in the catalog and whose databases are here.
std::unique_ptr<SharedCatalogSnapshot> makeSharedCatalogSnapshot(
    const CatalogLocalSlots & slots, const CatalogVersions & versions, UInt64 generation);

/// `get_dependencies` is called only for the tables that are new or whose definition was changed.
using GetCatalogDependencies
    = std::function<SharedCatalogDiff::Dependencies(const CatalogRecord & record, const QualifiedTableName & table)>;
SharedCatalogDiff makeSharedCatalogDiff(
    const SharedCatalogSnapshotPtr & old_snapshot, const SharedCatalogSnapshot & new_snapshot,
    const GetCatalogDependencies & get_dependencies);

}
