#pragma once

#include <Core/Types.h>
#include <Core/UUID.h>
#include <Interpreters/SharedCatalog/SharedCatalogReplicaGroupSettings.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInstance.h>
#include <Common/ZooKeeper/IKeeper.h>

#include <memory>
#include <optional>
#include <string_view>
#include <variant>
#include <vector>


namespace DB
{

/// The data of the Shared Catalog in Keeper (G23 design 2.2, 2.3). The format is our own, it is not the one of ClickHouse Cloud.

enum class CatalogObjectKind : UInt8 { Database, Table };

enum class CatalogObjectStage : UInt8
{
    Intention,       /// Being created, not visible. Only for tables: a database has nothing to prepare.
    Created,
    Detached,
    DropScheduled,   /// Not visible, UNDROP is possible.
    DropInProgress,  /// The data is being removed.
};

/// What an inner table is for its main object.
enum class CatalogInnerRole : UInt8
{
    None,
    Target,
    RefreshTmp,      /// Made by a running refresh, exists only while the main object is Created.
};

/// How far the removal of the shared entity is.
enum class CatalogCleanup : UInt8
{
    None,    /// The write barrier is not there yet.
    Fenced,  /// The write barrier is there, the data is being removed.
    Done,    /// Proved to be removed.
};

enum class CatalogDropReason : UInt8 { None, Query, Refresh, DatabaseDropped, FailedCreate, StuckIntention };

std::string_view toText(CatalogObjectKind kind);
std::string_view toText(CatalogObjectStage stage);
std::string_view toText(CatalogInnerRole role);
std::string_view toText(CatalogCleanup cleanup);
std::string_view toText(CatalogDropReason reason);

/// The root that the replicas of a refreshable materialized view coordinate in.
struct RefreshCoordinationInstance
{
    String zookeeper_path;
    /// As SharedMergeTreeInstance::root_czxid.
    std::optional<int64_t> root_czxid;
};

/// The only shared entity of an object. No entity: it was never created, and it cannot be created once the stage has changed.
using CatalogInstance = std::variant<SharedMergeTreeInstance, RefreshCoordinationInstance>;

struct CatalogRecord
{
    CatalogObjectKind kind = CatalogObjectKind::Table;
    CatalogObjectStage stage = CatalogObjectStage::Intention;
    String name;
    UUID parent_uuid{};                      /// The database. Nil for a database.
    String engine;
    /// By getObjectDefinitionFromCreateQuery. Contains credentials: never print it, see hideSecretsInDefinition.
    String create_query;
    UUID main_uuid{};                        /// Of an inner table.
    CatalogInnerRole inner_role = CatalogInnerRole::None;
    std::vector<UUID> inner_uuids;           /// Of a main object: all its inner tables with the role Target.
    std::optional<CatalogInstance> instance;
    CatalogCleanup cleanup = CatalogCleanup::None;
    UUID operation_id{};                     /// Of the commit that changed the object last.
    UInt64 create_time = 0;                  /// Seconds, as the other times.
    UInt64 drop_time = 0;
    UInt64 drop_delay_seconds = 0;
    CatalogDropReason drop_reason = CatalogDropReason::None;
    /// Only of a SharedMergeTree table. `create_query` never has them. They belong to the UUID: a table that is made from this one has none.
    ReplicaGroupSettings group_settings;

    /// The text: every field exactly once, in a fixed order, empty if it does not apply.
    String serialize() const;
    /// Throws UNKNOWN_FORMAT. `what` is for the message, which never contains the data.
    static CatalogRecord parse(const String & what, std::string_view data);

    /// Why the fields contradict each other; nothing if they do not.
    std::optional<String> findProblem() const;

    bool isDatabase() const { return kind == CatalogObjectKind::Database; }
    /// DROP_SCHEDULED or DROP_IN_PROGRESS.
    bool isDropped() const { return stage == CatalogObjectStage::DropScheduled || stage == CatalogObjectStage::DropInProgress; }

    /// Whether `names` has a node for the object. The tables of a dropped database keep theirs until their records are removed (5.8),
    /// so DatabaseDropped must be set only for the tables that were Created or Detached.
    bool hasNameNode() const;

    /// The czxid of the instance is written as `self`: it is the mzxid of the record (design 2.2).
    bool hasUnresolvedInstance() const;
    void resolveInstance(int64_t root_czxid);
    /// The root of the instance in Keeper; nullptr if there is none.
    const String * getInstancePath() const;
    std::optional<int64_t> getInstanceCzxid() const;
};

/// Who an object is. The version is for compare-and-set.
struct RecordIdentity
{
    UUID uuid{};
    int64_t czxid = 0;
    Int32 version = 0;

    bool operator==(const RecordIdentity &) const = default;
};

struct CatalogObject
{
    RecordIdentity identity;
    CatalogRecord record;
    /// The global version of the catalog that has made the record what it is. If that was before this server has read the catalog, a later one: the
    /// version that was read. 0 if it is not known. It is not written anywhere: the history says it (CatalogStateReader).
    Int32 commit_version = 0;
};
using CatalogObjectPtr = std::shared_ptr<const CatalogObject>;

/// From the node of the record. `self` becomes the number, which is only possible with this very Stat.
CatalogObject parseCatalogObject(const UUID & uuid, std::string_view data, const Coordination::Stat & stat);

/// Whether a query can use the object: it and its database are Created. `database` is ignored for a database.
bool isCatalogObjectVisible(const CatalogRecord & record, const CatalogRecord * database);

/// Whether the record is a refreshable materialized view (its definition has REFRESH). Parses the definition; false on a malformed one.
bool isRefreshableMaterializedViewRecord(const CatalogRecord & record);

/// `catalog_owner` of the table with this instance.
SharedMergeTreeCatalogOwner makeCatalogOwner(const UUID & catalog_uuid, const UUID & table_uuid, const SharedMergeTreeInstance & instance);

/// A query for the history, the logs and the tools: without secrets, and not too long.
String sanitizeQueryForHistory(const ASTPtr & query);
/// The same for a text from the history: whoever wrote it may have forgotten to sanitize it. What cannot be parsed is not shown at all.
String hideSecretsInHistoryQuery(const String & query);
/// For a text that is not a query, e.g. a message: by the masking rules of the server, and the values that are named like secrets.
String hideSecretsInText(const String & text);
/// The tools are not SQL: what they write into the history begins with this and has no secrets.
inline constexpr std::string_view CATALOG_TOOL_QUERY_PREFIX = "shared-catalog-util ";
/// The same for `create_query`. What cannot be parsed is not shown at all.
String hideSecretsInDefinition(const String & create_query);

}
