#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogRecord.h>
#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <optional>
#include <string_view>
#include <vector>


namespace DB
{

/// `history/ddl-<number>`: one per visible commit, never changed, written only by CatalogStore::buildCommit (G23 design 2.5).
struct CatalogHistoryEntry
{
    struct Changed
    {
        UUID uuid{};
        /// nullopt is written as `self`: the record was created by the very multi that created this entry (CREATE DATABASE), so it has the
        /// czxid of the entry. The record of a table is older than its first entry, so its czxid is always written.
        std::optional<int64_t> record_czxid;
        Int32 new_version = 0;
        CatalogRecord record;
    };

    struct Removed
    {
        UUID uuid{};
        int64_t record_czxid = 0;
    };

    /// Only the version was changed, because something that depends on the object was created.
    struct Bumped
    {
        UUID uuid{};
        int64_t record_czxid = 0;
        Int32 new_version = 0;
    };

    UUID operation_id{};
    UInt64 time = 0;
    String initiator;
    String query_id;
    /// By sanitizeQueryForHistory, only for people.
    String query;
    std::vector<Changed> changed;
    std::vector<Removed> removed;
    std::vector<Bumped> bumped;

    String serialize() const;
    /// Throws UNKNOWN_FORMAT. `what` is for the message, which never contains the data.
    static CatalogHistoryEntry parse(const String & what, std::string_view data);
    /// Without parsing the rest, for whoever looks for a commit.
    static std::optional<UUID> tryGetOperationId(std::string_view data);

    std::optional<String> findProblem() const;
};

/// The prefix of the sequential nodes.
inline constexpr std::string_view CATALOG_HISTORY_NODE_PREFIX = "ddl-";
String getCatalogHistoryNodeName(Int32 seq);
/// Throws UNKNOWN_FORMAT.
Int32 parseCatalogHistoryNodeName(std::string_view name);

struct CatalogHistoryLimits
{
    static constexpr size_t MIN_ENTRIES = 100;
    static constexpr int64_t MIN_AGE_MS = 10 * 60 * 1000;

    size_t max_entries = 5000;
    size_t max_bytes = 64 * 1024 * 1024;
};

struct CatalogHistoryNode
{
    Int32 seq = 0;
    size_t bytes = 0;
    int64_t ctime_ms = 0;
};

/// How many of the oldest entries to remove. `nodes` are ordered by their numbers. The time is the one of Keeper: of the newest entry, so
/// an entry is never taken for older than it is.
size_t planCatalogHistoryTrim(const std::vector<CatalogHistoryNode> & nodes, const CatalogHistoryLimits & limits);

/// Removes the oldest entries that are over the limits, always from the very beginning. Returns how many. Can run on several servers.
size_t trimCatalogHistory(
    const zkutil::ZooKeeperPtr & zookeeper, const String & history_path, const CatalogHistoryLimits & limits, const LoggerPtr & log);

}
