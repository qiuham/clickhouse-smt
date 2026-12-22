#pragma once

#include <Common/AggregatedMetrics.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Core/Types.h>
#include <base/defines.h>

#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>

namespace CurrentMetrics
{
    extern const Metric MetadataFromKeeperCacheObjects;
}

namespace DB
{

/// Per-server memory cache of the Keeper nodes of one disk (configuration `metadata_cache_*`).
/// Other servers change the shared tree without telling this one, so an entry may be stale: it lives at most
/// `metadata_cache_cleanup_interval` seconds, the server's own commits invalidate what they touched, and
/// MetadataStorageFromKeeper::updateCache() reloads paths on request (SharedMergeTree does it for parts it learns about).
/// The transactions never read through the cache.
///
/// A reader takes generation() before reading Keeper and passes it to put*(): the value is dropped if anything was invalidated
/// in between, so a slow read never brings back what a local commit has just changed.
class MetadataStorageFromKeeperCache
{
public:
    struct Node
    {
        /// nullopt: there is no node at the path.
        std::optional<String> data;
        Coordination::Stat stat;
    };

    void configure(bool enabled_, UInt64 cleanup_interval_seconds_, bool full_directory_lists_);

    UInt64 generation() const;

    std::optional<Node> getNode(const String & path);
    void putNode(const String & path, Node node, UInt64 read_generation);
    /// A node from a metadata hint (step 11): accepted only if this server has no newer instance and the path was not
    /// invalidated since its last fresh Keeper load (deleted / replaced / expired session). Returns whether it was put.
    bool putNodeFromHint(const String & path, Node node, UInt64 read_generation);
    /// A children list from a metadata hint, with the same guards as putNodeFromHint.
    bool putChildrenFromHint(const String & path, Strings children, UInt64 read_generation);
    /// Blocks every hint until the next fresh Keeper load (a lost session: stale hints must not revive files).
    void blockHints();
    void unblockHints();
    /// Whether the cache holds the node at `path` (for a hint or peer fetch: the part is now readable from the cache).
    bool hasNode(const String & path) const;
    std::optional<Strings> getChildren(const String & path);
    void putChildren(const String & path, Strings children, UInt64 read_generation);

    /// Forgets the node at `path`, its children list and the children list of its parent.
    void invalidate(const String & path);
    /// Forgets `path` and everything under it.
    void invalidateSubtree(const String & path);
    /// Forgets `path`, its children list and the children list of its parent, without blocking hints: for a path that did not
    /// exist before (created by our own commit), which the cache never gave a state of.
    void dropEntry(const String & path);
    /// Forgets the nodes before they are read again by the caller. Not an invalidation: the reads of others are not refused.
    void eraseNodes(const Strings & paths);
    void drop();

    /// Drops everything if the last refresh was at least `not_sooner_than_milliseconds` ago.
    void refresh(UInt64 not_sooner_than_milliseconds);
    /// Removes expired entries; called by the background task of the disk.
    void removeExpired();

    using Nodes = std::vector<std::pair<String, Node>>;
    using Children = std::vector<std::pair<String, Strings>>;
    static String serialize(const Nodes & nodes);
    static Nodes deserialize(const String & data);
    /// Version 2 of the serialized update: nodes and directory listings (the official metadata hint payload).
    static String serializeDescription(const Nodes & nodes, const Children & children);
    static void deserializeDescription(const String & data, Nodes & nodes, Children & children);
    /// Exports the cached subtree under `path` (no Keeper): the root must be cached. Returns whether anything was exported.
    bool exportSubtree(const String & path, Nodes & out_nodes, Children & out_children) const;

    /// Bounds of the cache: above them it is dropped as a whole (推断: the official limits are not known).
    static constexpr size_t MAX_NODES = 1'000'000;
    static constexpr size_t MAX_LISTS = 100'000;

private:
    template <typename T>
    struct Entry
    {
        T value;
        UInt64 inserted_at_seconds;
    };

    bool isFresh(UInt64 inserted_at_seconds) const TSA_REQUIRES(mutex);
    void clear() TSA_REQUIRES(mutex);

    void noteInvalidated(const String & path) TSA_REQUIRES(mutex);
    bool isHintBlocked(const String & path) const TSA_REQUIRES(mutex);

    mutable std::mutex mutex;
    bool enabled TSA_GUARDED_BY(mutex) = false;
    bool hints_blocked TSA_GUARDED_BY(mutex) = false;
    /// Paths (subtrees) invalidated since their last fresh Keeper load: a hint must not bring back what was deleted or replaced.
    std::set<String> invalidated_paths TSA_GUARDED_BY(mutex);
    UInt64 cleanup_interval_seconds TSA_GUARDED_BY(mutex) = 60;
    bool full_directory_lists TSA_GUARDED_BY(mutex) = false;
    UInt64 current_generation TSA_GUARDED_BY(mutex) = 0;

    std::unordered_map<String, Entry<Node>> nodes TSA_GUARDED_BY(mutex);
    std::unordered_map<String, Entry<Strings>> children TSA_GUARDED_BY(mutex);
    AggregatedMetrics::GlobalSum cached_objects TSA_GUARDED_BY(mutex) {CurrentMetrics::MetadataFromKeeperCacheObjects};
    Stopwatch clock TSA_GUARDED_BY(mutex);
    AtomicStopwatch last_refresh;
};

}
