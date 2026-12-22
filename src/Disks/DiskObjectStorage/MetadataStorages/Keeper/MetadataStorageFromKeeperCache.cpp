#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.h>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/ZooKeeperIO.h>

#include <filesystem>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event MetadataFromKeeperCacheHit;
    extern const Event MetadataFromKeeperCacheMiss;
    extern const Event MetadataFromKeeperCacheTooManyInvalidated;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT;
}

namespace
{
constexpr UInt32 DESCRIPTION_FORMAT_VERSION = 1;
constexpr UInt32 DESCRIPTION_FORMAT_VERSION_WITH_CHILDREN = 2;
}

void MetadataStorageFromKeeperCache::configure(bool enabled_, UInt64 cleanup_interval_seconds_, bool full_directory_lists_)
{
    std::lock_guard lock(mutex);
    enabled = enabled_;
    cleanup_interval_seconds = cleanup_interval_seconds_;
    full_directory_lists = full_directory_lists_;
    clear();
    hints_blocked = false;
}

void MetadataStorageFromKeeperCache::clear()
{
    nodes.clear();
    children.clear();
    invalidated_paths.clear();
    cached_objects.set(0);
    ++current_generation;
}

void MetadataStorageFromKeeperCache::blockHints()
{
    std::lock_guard lock(mutex);
    hints_blocked = true;
}

void MetadataStorageFromKeeperCache::unblockHints()
{
    std::lock_guard lock(mutex);
    hints_blocked = false;
}

void MetadataStorageFromKeeperCache::noteInvalidated(const String & path)
{
    if (invalidated_paths.size() >= MAX_LISTS)
    {
        /// Never drop old invalidation proofs (a deleted path could be revived by a late hint): block every hint until the
        /// next fresh Keeper load instead.
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperCacheTooManyInvalidated);
        invalidated_paths.clear();
        hints_blocked = true;
        return;
    }
    invalidated_paths.insert(path);
}

bool MetadataStorageFromKeeperCache::isHintBlocked(const String & path) const
{
    if (hints_blocked)
        return true;
    /// Check the path itself and every ancestor directory: O(depth * log N), no lexicographic sibling shadowing.
    if (invalidated_paths.contains(path))
        return true;
    size_t pos = path.rfind('/');
    while (pos != String::npos && pos > 0)
    {
        if (invalidated_paths.contains(path.substr(0, pos)))
            return true;
        pos = path.rfind('/', pos - 1);
    }
    return invalidated_paths.contains("/");
}

bool MetadataStorageFromKeeperCache::hasNode(const String & path) const
{
    std::lock_guard lock(mutex);
    if (!enabled)
        return false;
    auto it = nodes.find(path);
    return it != nodes.end() && it->second.value.data.has_value();
}

UInt64 MetadataStorageFromKeeperCache::generation() const
{
    std::lock_guard lock(mutex);
    return current_generation;
}

bool MetadataStorageFromKeeperCache::isFresh(UInt64 inserted_at_seconds) const
{
    return clock.elapsedSeconds() < static_cast<double>(inserted_at_seconds + cleanup_interval_seconds);
}

std::optional<MetadataStorageFromKeeperCache::Node> MetadataStorageFromKeeperCache::getNode(const String & path)
{
    std::lock_guard lock(mutex);
    if (!enabled)
        return {};
    auto it = nodes.find(path);
    if (it == nodes.end())
        return {};
    if (!isFresh(it->second.inserted_at_seconds))
    {
        nodes.erase(it);
        cached_objects.set(nodes.size());
        return {};
    }
    return it->second.value;
}

void MetadataStorageFromKeeperCache::putNode(const String & path, Node node, UInt64 read_generation)
{
    std::lock_guard lock(mutex);
    if (!enabled || read_generation != current_generation)
        return;
    if (nodes.size() >= MAX_NODES)
        clear();
    /// A fresh Keeper read of this node proves its current instance: the invalidation marker for the path is resolved.
    invalidated_paths.erase(path);
    nodes[path] = {std::move(node), static_cast<UInt64>(clock.elapsedSeconds())};
    cached_objects.set(nodes.size());
}

bool MetadataStorageFromKeeperCache::putNodeFromHint(const String & path, Node node, UInt64 read_generation)
{
    std::lock_guard lock(mutex);
    if (!enabled || read_generation != current_generation || isHintBlocked(path))
        return false;
    if (nodes.size() >= MAX_NODES)
        return false;
    /// A negative cache entry is never a proof that a file is gone; a hint may not create one (nor overwrite anything).
    if (!node.data.has_value())
        return false;
    auto it = nodes.find(path);
    if (it != nodes.end())
    {
        const auto & old = it->second.value;
        if (old.data.has_value())
        {
            /// Monotonic by node instance and version: never overwrite a newer node with an older hint.
            if (node.stat.czxid < old.stat.czxid)
                return false;
            if (node.stat.czxid == old.stat.czxid
                && (node.stat.version < old.stat.version || node.stat.mzxid < old.stat.mzxid))
                return false;
            if (node.stat.czxid == old.stat.czxid && node.stat.version == old.stat.version
                && node.stat.mzxid == old.stat.mzxid && node.stat.cversion == old.stat.cversion
                && node.stat.pzxid == old.stat.pzxid)
                return true;
        }
        else
            return false;   /// Keep what this server knows (the next Keeper read decides).
    }
    nodes[path] = {std::move(node), static_cast<UInt64>(clock.elapsedSeconds())};
    cached_objects.set(nodes.size());
    return true;
}

std::optional<Strings> MetadataStorageFromKeeperCache::getChildren(const String & path)
{
    std::lock_guard lock(mutex);
    if (!enabled || !full_directory_lists)
        return {};
    auto it = children.find(path);
    if (it == children.end())
        return {};
    if (!isFresh(it->second.inserted_at_seconds))
    {
        children.erase(it);
        return {};
    }
    return it->second.value;
}

void MetadataStorageFromKeeperCache::putChildren(const String & path, Strings list, UInt64 read_generation)
{
    std::lock_guard lock(mutex);
    if (!enabled || !full_directory_lists || read_generation != current_generation)
        return;
    if (children.size() >= MAX_LISTS)
        clear();
    invalidated_paths.erase(path);
    children[path] = {std::move(list), static_cast<UInt64>(clock.elapsedSeconds())};
}

bool MetadataStorageFromKeeperCache::putChildrenFromHint(const String & path, Strings list, UInt64 read_generation)
{
    std::lock_guard lock(mutex);
    if (!enabled || !full_directory_lists || read_generation != current_generation || isHintBlocked(path))
        return false;
    if (children.size() >= MAX_LISTS)
        return false;
    /// No overwrite of an existing directory list: without a stat on the list itself a late hint could replace a fresher
    /// listing read from Keeper. Only fill a missing entry whose directory node is cached (the hint nodes are applied first).
    if (children.contains(path))
        return false;
    auto dir = nodes.find(path);
    if (dir == nodes.end() || !dir->second.value.data.has_value() || !dir->second.value.data->empty())
        return false;
    children[path] = {std::move(list), static_cast<UInt64>(clock.elapsedSeconds())};
    return true;
}

void MetadataStorageFromKeeperCache::invalidate(const String & path)
{
    std::lock_guard lock(mutex);
    nodes.erase(path);
    cached_objects.set(nodes.size());
    children.erase(path);
    children.erase(fs::path(path).parent_path());
    noteInvalidated(path);
    ++current_generation;
}

void MetadataStorageFromKeeperCache::invalidateSubtree(const String & path)
{
    std::lock_guard lock(mutex);
    const String prefix = path + "/";
    std::erase_if(nodes, [&](const auto & entry) { return entry.first == path || entry.first.starts_with(prefix); });
    cached_objects.set(nodes.size());
    std::erase_if(children, [&](const auto & entry) { return entry.first == path || entry.first.starts_with(prefix); });
    children.erase(fs::path(path).parent_path());
    noteInvalidated(path);
    ++current_generation;
}

void MetadataStorageFromKeeperCache::dropEntry(const String & path)
{
    std::lock_guard lock(mutex);
    nodes.erase(path);
    cached_objects.set(nodes.size());
    children.erase(path);
    children.erase(fs::path(path).parent_path());
    ++current_generation;
}

void MetadataStorageFromKeeperCache::eraseNodes(const Strings & paths)
{
    std::lock_guard lock(mutex);
    for (const auto & path : paths)
        nodes.erase(path);
    cached_objects.set(nodes.size());
}

void MetadataStorageFromKeeperCache::drop()
{
    std::lock_guard lock(mutex);
    clear();
    /// Entries of the previous session must not come back through a hint until a fresh Keeper load.
    hints_blocked = true;
}

void MetadataStorageFromKeeperCache::refresh(UInt64 not_sooner_than_milliseconds)
{
    if (!last_refresh.compareAndRestart(0.001 * static_cast<double>(not_sooner_than_milliseconds)))
        return;
    drop();
}

void MetadataStorageFromKeeperCache::removeExpired()
{
    std::lock_guard lock(mutex);
    const double now = clock.elapsedSeconds();
    const UInt64 interval = cleanup_interval_seconds;
    auto expired = [now, interval](UInt64 inserted_at_seconds) { return now >= static_cast<double>(inserted_at_seconds + interval); };
    std::erase_if(nodes, [&](const auto & entry) { return expired(entry.second.inserted_at_seconds); });
    cached_objects.set(nodes.size());
    std::erase_if(children, [&](const auto & entry) { return expired(entry.second.inserted_at_seconds); });
}

bool MetadataStorageFromKeeperCache::exportSubtree(const String & path, Nodes & out_nodes, Children & out_children) const
{
    /// Hard-linked files refer to a link record outside the subtree (a cache miss there makes the receiver read Keeper
    /// once); the exported nodes are only real cached Keeper node values, never synthesized records.
    std::lock_guard lock(mutex);
    if (!enabled)
        return false;
    auto root_it = nodes.find(path);
    if (root_it == nodes.end() || !root_it->second.value.data.has_value())
        return false;
    const String prefix = path + "/";
    out_nodes.clear();
    out_children.clear();
    for (const auto & [node_path, entry] : nodes)
    {
        if (node_path != path && !node_path.starts_with(prefix))
            continue;
        if (!isFresh(entry.inserted_at_seconds))
            continue;
        out_nodes.emplace_back(node_path, entry.value);
    }
    for (const auto & [dir_path, entry] : children)
    {
        if (dir_path != path && !dir_path.starts_with(prefix))
            continue;
        if (!isFresh(entry.inserted_at_seconds))
            continue;
        out_children.emplace_back(dir_path, entry.value);
    }
    return true;
}

String MetadataStorageFromKeeperCache::serialize(const Nodes & list)
{
    WriteBufferFromOwnString out;
    writeIntBinary(DESCRIPTION_FORMAT_VERSION, out);
    writeVarUInt(list.size(), out);
    for (const auto & [path, node] : list)
    {
        writeStringBinary(path, out);
        writeBinary(node.data.has_value(), out);
        if (node.data)
        {
            writeStringBinary(*node.data, out);
            Coordination::write(node.stat, out);
        }
    }
    return out.str();
}

MetadataStorageFromKeeperCache::Nodes MetadataStorageFromKeeperCache::deserialize(const String & data)
{
    ReadBufferFromString in(data);
    UInt32 version = 0;
    readIntBinary(version, in);
    if (version != DESCRIPTION_FORMAT_VERSION && version != DESCRIPTION_FORMAT_VERSION_WITH_CHILDREN)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown version {} of a Keeper metadata cache update", version);

    size_t count = 0;
    readVarUInt(count, in);
    if (count > MAX_NODES)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Too many nodes in a Keeper metadata cache update: {}", count);
    Nodes list;
    list.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        String path;
        readStringBinary(path, in);
        bool exists = false;
        readBinary(exists, in);
        Node node;
        if (exists)
        {
            node.data.emplace();
            readStringBinary(*node.data, in);
            Coordination::read(node.stat, in);
        }
        list.emplace_back(std::move(path), std::move(node));
    }
    if (version == DESCRIPTION_FORMAT_VERSION_WITH_CHILDREN)
    {
        size_t children_count = 0;
        readVarUInt(children_count, in);
        if (children_count > MAX_LISTS)
            throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Too many directory lists in a Keeper metadata cache update: {}", children_count);
        for (size_t i = 0; i < children_count; ++i)
        {
            String path;
            readStringBinary(path, in);
            size_t names_count = 0;
            readVarUInt(names_count, in);
            if (names_count > MAX_NODES)
                throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Too many names in a Keeper metadata cache directory list: {}", names_count);
            for (size_t j = 0; j < names_count; ++j)
            {
                String name;
                readStringBinary(name, in);
            }
        }
    }
    return list;
}

String MetadataStorageFromKeeperCache::serializeDescription(const Nodes & list, const Children & lists)
{
    WriteBufferFromOwnString out;
    writeIntBinary(DESCRIPTION_FORMAT_VERSION_WITH_CHILDREN, out);
    writeVarUInt(list.size(), out);
    for (const auto & [path, node] : list)
    {
        writeStringBinary(path, out);
        writeBinary(node.data.has_value(), out);
        if (node.data)
        {
            writeStringBinary(*node.data, out);
            Coordination::write(node.stat, out);
        }
    }
    writeVarUInt(lists.size(), out);
    for (const auto & [path, names] : lists)
    {
        writeStringBinary(path, out);
        writeVarUInt(names.size(), out);
        for (const auto & name : names)
            writeStringBinary(name, out);
    }
    return out.str();
}

void MetadataStorageFromKeeperCache::deserializeDescription(const String & data, Nodes & nodes_out, Children & children_out)
{
    ReadBufferFromString in(data);
    UInt32 version = 0;
    readIntBinary(version, in);
    if (version != DESCRIPTION_FORMAT_VERSION && version != DESCRIPTION_FORMAT_VERSION_WITH_CHILDREN)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown version {} of a Keeper metadata cache update", version);

    size_t count = 0;
    readVarUInt(count, in);
    if (count > MAX_NODES)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Too many nodes in a Keeper metadata cache update: {}", count);
    nodes_out.clear();
    children_out.clear();
    nodes_out.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        String path;
        readStringBinary(path, in);
        bool exists = false;
        readBinary(exists, in);
        Node node;
        if (exists)
        {
            node.data.emplace();
            readStringBinary(*node.data, in);
            Coordination::read(node.stat, in);
        }
        nodes_out.emplace_back(std::move(path), std::move(node));
    }
    if (version == DESCRIPTION_FORMAT_VERSION_WITH_CHILDREN && !in.eof())
    {
        size_t children_count = 0;
        readVarUInt(children_count, in);
        if (children_count > MAX_LISTS)
            throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Too many directory lists in a Keeper metadata cache update: {}", children_count);
        children_out.reserve(children_count);
        for (size_t i = 0; i < children_count; ++i)
        {
            String path;
            readStringBinary(path, in);
            size_t names_count = 0;
            readVarUInt(names_count, in);
            if (names_count > MAX_NODES)
                throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Too many names in a Keeper metadata cache directory list: {}", names_count);
            Strings names(names_count);
            for (auto & name : names)
                readStringBinary(name, in);
            children_out.emplace_back(std::move(path), std::move(names));
        }
    }
}

}
