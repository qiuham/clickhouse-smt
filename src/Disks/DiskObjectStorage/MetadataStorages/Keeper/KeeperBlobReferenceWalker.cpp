#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobReferenceWalker.h>

#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/escapeForFileName.h>
#include <IO/ReadHelpers.h>

#include <algorithm>
#include <filesystem>
#include <optional>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr std::string_view BLOB_MANAGER_NODE = "_blob_manager";
constexpr std::string_view TRANSACTIONS_NODE = "_transactions";
constexpr std::string_view LINKS_NODE = "links";
constexpr std::string_view REFCOUNT_NODE = "refcount";
constexpr std::string_view PENDING_COPIES_NODE = "pending_copies";
constexpr std::string_view DEAD_NODE = "dead";
constexpr std::string_view LOCK_NODE = "lock";
/// How many extra passes a changed tree gets before the walk is declared not-complete.
constexpr size_t MAX_RESCAN_ROUNDS = 3;

using Form = KeeperBlobReferenceWalker::Form;
using Location = KeeperBlobReferenceWalker::Location;
using Life = KeeperBlobReferenceWalker::Life;
using Status = KeeperBlobReferenceWalker::Status;
using Classification = KeeperBlobReferenceWalker::Classification;
using KeyDimensions = KeeperBlobReferenceWalker::KeyDimensions;
using WalkResult = KeeperBlobReferenceWalker::WalkResult;

struct DirInstance
{
    Int64 czxid = 0;
    Int32 version = 0;
    Int32 cversion = 0;
    Int64 pzxid = 0;
    Int32 numChildren = 0;
    bool operator==(const DirInstance &) const = default;
};

struct FileInstance
{
    Int64 czxid = 0;
    Int32 version = 0;
    bool operator==(const FileInstance &) const = default;
};

/// What one pass over the fixed order collected.
struct PassResult
{
    std::map<String, KeyDimensions> keys;
    std::map<String, DirInstance> dirs;
    std::map<String, FileInstance> files;
    std::set<String> unparseable;
    std::set<String> link_without_path;
    std::set<String> refcount_mismatch;
    /// A node whose children are not the layout the storage writes (an unknown layout): the walk is degraded.
    std::set<String> layout_violations;
    size_t empty_blobs_list_layouts = 0;
    size_t transactions_count = 0;
    Int64 last_transaction_ctime = 0;
    /// A node could not be read: the walk is degraded (best-effort partial pass; whatever was read before is kept).
    bool read_error = false;
    /// A node that a listing returned vanished before it was read: a concurrent change.
    bool listed_then_missing = false;
    /// A required service node (root, _blob_manager and its children, _transactions) vanished during this pass.
    bool required_node_vanished = false;
};

/// The mutable state of one pass: cross-references that the fixed order resolves afterwards
/// (the tree is walked before `links` so the location of a `link:<id>` file node can be propagated).
struct PassContext
{
    PassResult result;
    String compatible_prefix;
    /// link id -> the locations of the file nodes that hold `link:<id>`.
    std::map<String, std::set<Location>> link_locations;
    /// link id -> the file node paths that hold `link:<id>` (for the dangling-link report).
    std::map<String, std::set<String>> link_ref_nodes;
    /// object key -> number of `blobs.list` parts that hold it.
    std::map<String, size_t> blobs_list_holders;
    /// object key -> the value of its `refcount/<key>` node.
    std::map<String, Int64> refcount_values;
};

String blobManagerPath(const String & root)
{
    return fs::path(root) / String(BLOB_MANAGER_NODE);
}

bool isServiceNodeName(std::string_view name)
{
    return name == BLOB_MANAGER_NODE || name == TRANSACTIONS_NODE;
}

bool isActiveServiceDir(const String & path, const String & blob)
{
    return path == fs::path(blob) / String(DEAD_NODE)
        || path == fs::path(blob) / String(LINKS_NODE)
        || path == fs::path(blob) / String(REFCOUNT_NODE);
}

/// The seven service nodes that startup() creates eagerly; any of them missing is a configuration error or a vanished root.
std::vector<String> requiredNodePaths(const String & root)
{
    const String blob = blobManagerPath(root);
    return {
        root,
        blob,
        fs::path(blob) / String(LINKS_NODE),
        fs::path(blob) / String(REFCOUNT_NODE),
        fs::path(blob) / String(PENDING_COPIES_NODE),
        fs::path(blob) / String(DEAD_NODE),
        fs::path(root) / String(TRANSACTIONS_NODE),
    };
}

/// `detached`/`moving`/`tmp`/`tmp_*` are containers, not parts (MergeTreeData); a file under them is `ReservedDir`.
bool isReservedComponent(std::string_view component)
{
    return component == "detached" || component == "moving" || component == "tmp" || component.starts_with("tmp_");
}

Location locationForRelative(std::string_view relative)
{
    if (relative.starts_with("shadow/"))
        return Location::Shadow;
    size_t begin = 0;
    while (begin <= relative.size())
    {
        size_t end = relative.find('/', begin);
        if (end == std::string_view::npos)
            end = relative.size();
        if (isReservedComponent(relative.substr(begin, end - begin)))
            return Location::ReservedDir;
        begin = end + 1;
    }
    return Location::NormalPath;
}

/// `path` is `root` or `root/...`; the relative path without a leading slash (empty for the root itself).
String relativePath(const String & root, const String & path)
{
    if (path == root)
        return {};
    return path.substr(root.size() + 1);
}

String normalizeRootChecked(const String & prefix)
{
    String trimmed = prefix;
    while (!trimmed.empty() && trimmed.back() == '/')
        trimmed.pop_back();
    while (!trimmed.empty() && trimmed.front() == '/')
        trimmed.erase(0, 1);
    if (trimmed.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The Keeper prefix of the disk must not be empty or the root '/': '{}'", prefix);
    return "/" + trimmed;
}

DirInstance dirInstance(const Coordination::Stat & stat)
{
    return DirInstance{stat.czxid, stat.version, stat.cversion, stat.pzxid, stat.numChildren};
}

FileInstance fileInstance(const Coordination::Stat & stat)
{
    return FileInstance{stat.czxid, stat.version};
}

/// A record node must not have children (a directory is an empty value); a node with both data and children is an unknown layout.
void checkRecordNodeHasNoChildren(PassResult & result, const String & path, Int32 num_children)
{
    if (num_children > 0)
        result.layout_violations.insert(path);
}

void mention(
    PassResult & result,
    const String & key,
    const String & keeper_node,
    std::optional<Form> form = {},
    std::optional<Location> location = {},
    std::optional<Life> life = {})
{
    auto & dims = result.keys[key];
    if (form)
        dims.form.insert(*form);
    if (location)
        dims.location.insert(*location);
    if (life)
        dims.life.insert(*life);
    dims.keeper_nodes.insert(keeper_node);
}

size_t pageSize(const zkutil::ZooKeeper & zookeeper, size_t total, size_t path_bytes, size_t hint)
{
    /// The caller's hint is only a cap; multiReadBatch still enforces the request-size bound.
    size_t page = hint ? std::max<size_t>(1, hint) : KeeperBlobManager::multiReadBatch(zookeeper, total, path_bytes);
    if (!hint)
        return page;
    return std::min(page, KeeperBlobManager::multiReadBatch(zookeeper, total, path_bytes));
}

/// Lists a directory without throwing on a vanished node. Returns false when the directory is gone (a concurrent change).
bool listChildren(zkutil::ZooKeeperPtr & zookeeper, const String & path, Strings & children, Coordination::Stat & stat, bool & vanished)
{
    Coordination::Error code = zookeeper->tryGetChildren(path, children, &stat);
    if (code == Coordination::Error::ZNONODE)
    {
        vanished = true;
        return false;
    }
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, path);
    return true;
}

/// A vanished directory: a concurrent change, and `unstable` if it is a required service node.
void onVanishedDirectory(PassResult & result, const String & path, const String & root)
{
    result.dirs[path] = DirInstance{};
    result.listed_then_missing = true;
    for (const String & required : requiredNodePaths(root))
        if (path == required)
            result.required_node_vanished = true;
}

/// A vanished file (listed but gone before read): a concurrent change.
void onVanishedFile(PassResult & result, const String & path)
{
    result.files[path] = FileInstance{};
    result.listed_then_missing = true;
}

void walkBlobManagerRoot(zkutil::ZooKeeperPtr & zookeeper, PassContext & ctx, const String & blob, const String & root)
{
    Strings children;
    Coordination::Stat stat;
    bool vanished = false;
    if (!listChildren(zookeeper, blob, children, stat, vanished))
    {
        onVanishedDirectory(ctx.result, blob, root);
        return;
    }
    ctx.result.dirs[blob] = dirInstance(stat);
    for (const String & child : children)
        if (child != LINKS_NODE && child != REFCOUNT_NODE && child != PENDING_COPIES_NODE && child != DEAD_NODE)
            ctx.result.layout_violations.insert(fs::path(blob) / child);
}

void walkTreeDirectory(zkutil::ZooKeeperPtr & zookeeper, PassContext & ctx, const String & root, const String & path, bool is_root)
{
    Strings children;
    Coordination::Stat stat;
    bool vanished = false;
    if (!listChildren(zookeeper, path, children, stat, vanished))
    {
        onVanishedDirectory(ctx.result, path, root);
        return;
    }
    ctx.result.dirs[path] = dirInstance(stat);

    /// A `blobs.list` part directory has the node as its only child; anything else is an unknown (mixed) layout.
    const bool has_blobs_list = std::ranges::find(children, String(KeeperBlobsList::NODE_NAME)) != children.end();
    if (has_blobs_list && children.size() != 1)
    {
        for (const String & child : children)
            if (child != KeeperBlobsList::NODE_NAME)
                ctx.result.layout_violations.insert(fs::path(path) / child);
    }

    for (const String & child : children)
    {
        if (is_root && isServiceNodeName(child))
            continue;

        const String child_path = fs::path(path) / child;

        /// A `blobs.list` part directory has the node as its only child; it is not a file record.
        if (child == KeeperBlobsList::NODE_NAME)
        {
            String data;
            Coordination::Stat cstat;
            if (!zookeeper->tryGet(child_path, data, &cstat))
            {
                onVanishedFile(ctx.result, child_path);
                continue;
            }
            ctx.result.files[child_path] = fileInstance(cstat);
            checkRecordNodeHasNoChildren(ctx.result, child_path, cstat.numChildren);

            KeeperBlobsList::Entries entries;
            try
            {
                entries = KeeperBlobsList::decode(data);
            }
            catch (const Exception &)
            {
                ctx.result.unparseable.insert(child_path);
                continue;
            }

            const Location location = locationForRelative(relativePath(root, path));
            /// Reuses the public `decode` helper; the records are deserialized one by one (the same `deserializeFromString`
            /// that `KeeperBlobsList::collectObjects` calls internally) so one corrupt entry is reported with its part path and
            /// the per-part holder count for the refcount check is collected without a second pass.
            std::set<String> part_keys;
            for (const auto & [entry_path, entry] : entries)
            {
                if (entry.is_directory)
                    continue;
                DiskObjectStorageMetadata record(ctx.compatible_prefix, entry_path);
                try
                {
                    record.deserializeFromString(entry.record);
                }
                catch (const Exception &)
                {
                    ctx.result.unparseable.insert(child_path);
                    continue;
                }
                for (const auto & object : record.objects)
                {
                    mention(ctx.result, object.remote_path, child_path, Form::BlobsList, location, {});
                    part_keys.insert(object.remote_path);
                }
            }
            if (part_keys.empty())
                ++ctx.result.empty_blobs_list_layouts;
            for (const String & key : part_keys)
                ++ctx.blobs_list_holders[key];
            continue;
        }

        String data;
        Coordination::Stat cstat;
        if (!zookeeper->tryGet(child_path, data, &cstat))
        {
            onVanishedFile(ctx.result, child_path);
            continue;
        }

        if (data.empty())
        {
            walkTreeDirectory(zookeeper, ctx, root, child_path, /*is_root=*/ false);
            continue;
        }

        ctx.result.files[child_path] = fileInstance(cstat);
        checkRecordNodeHasNoChildren(ctx.result, child_path, cstat.numChildren);

        const Location location = locationForRelative(relativePath(root, child_path));
        if (MetadataStorageFromKeeper::isLink(data))
        {
            const String link_id(data.data() + MetadataStorageFromKeeper::LINK_PREFIX.size(),
                data.size() - MetadataStorageFromKeeper::LINK_PREFIX.size());
            ctx.link_locations[link_id].insert(location);
            ctx.link_ref_nodes[link_id].insert(child_path);
            continue;
        }

        DiskObjectStorageMetadata record(ctx.compatible_prefix, relativePath(root, child_path));
        try
        {
            record.deserializeFromString(data);
        }
        catch (const Exception &)
        {
            ctx.result.unparseable.insert(child_path);
            continue;
        }
        for (const auto & object : record.objects)
            mention(ctx.result, object.remote_path, child_path, Form::File, location, {});
    }
}

void walkLinks(zkutil::ZooKeeperPtr & zookeeper, PassContext & ctx, const String & links_path, const String & root)
{
    Strings ids;
    Coordination::Stat stat;
    bool vanished = false;
    if (!listChildren(zookeeper, links_path, ids, stat, vanished))
    {
        onVanishedDirectory(ctx.result, links_path, root);
        return;
    }
    ctx.result.dirs[links_path] = dirInstance(stat);

    const std::set<String> present(ids.begin(), ids.end());
    for (const String & id : ids)
    {
        const String path = fs::path(links_path) / id;
        String data;
        Coordination::Stat cstat;
        if (!zookeeper->tryGet(path, data, &cstat))
        {
            onVanishedFile(ctx.result, path);
            continue;
        }
        ctx.result.files[path] = fileInstance(cstat);
        checkRecordNodeHasNoChildren(ctx.result, path, cstat.numChildren);

        DiskObjectStorageMetadata record(ctx.compatible_prefix, id);
        try
        {
            record.deserializeFromString(data);
        }
        catch (const Exception &)
        {
            ctx.result.unparseable.insert(path);
            continue;
        }

        std::set<Location> locations;
        if (auto it = ctx.link_locations.find(id); it != ctx.link_locations.end())
            locations = it->second;
        if (locations.empty())
            ctx.result.link_without_path.insert(id);

        for (const auto & object : record.objects)
        {
            if (locations.empty())
                mention(ctx.result, object.remote_path, path, Form::Link, {}, {});
            else
                for (const Location location : locations)
                    mention(ctx.result, object.remote_path, path, Form::Link, location, {});
        }
    }

    /// A `link:<id>` file node whose record is missing: the key cannot be resolved -> unparseable.
    for (const auto & [id, nodes] : ctx.link_ref_nodes)
        if (!present.contains(id))
            ctx.result.unparseable.insert(nodes.begin(), nodes.end());
}

void walkRefcount(zkutil::ZooKeeperPtr & zookeeper, PassContext & ctx, const String & refcount_path, const String & root)
{
    Strings children;
    Coordination::Stat stat;
    bool vanished = false;
    if (!listChildren(zookeeper, refcount_path, children, stat, vanished))
    {
        onVanishedDirectory(ctx.result, refcount_path, root);
        return;
    }
    ctx.result.dirs[refcount_path] = dirInstance(stat);

    for (const String & child : children)
    {
        const String path = fs::path(refcount_path) / child;
        String data;
        Coordination::Stat cstat;
        if (!zookeeper->tryGet(path, data, &cstat))
        {
            onVanishedFile(ctx.result, path);
            continue;
        }
        ctx.result.files[path] = fileInstance(cstat);
        checkRecordNodeHasNoChildren(ctx.result, path, cstat.numChildren);

        String key;
        try
        {
            key = unescapeForFileName(child);
            /// The node name must be a well-formed escape of the key: decoding and re-encoding must round-trip.
            if (escapeForFileName(key) != child)
            {
                ctx.result.unparseable.insert(path);
                continue;
            }
            ctx.refcount_values[key] = parse<Int64>(data.data(), data.size());
        }
        catch (const Exception &)
        {
            ctx.result.unparseable.insert(path);
            continue;
        }
        mention(ctx.result, key, path, Form::Refcount, {}, {});
    }
}

void walkPendingCopies(zkutil::ZooKeeperPtr & zookeeper, PassContext & ctx, const String & pending_root, const String & root)
{
    Strings servers;
    Coordination::Stat stat;
    bool vanished = false;
    if (!listChildren(zookeeper, pending_root, servers, stat, vanished))
    {
        onVanishedDirectory(ctx.result, pending_root, root);
        return;
    }
    ctx.result.dirs[pending_root] = dirInstance(stat);

    for (const String & server : servers)
    {
        const String server_path = fs::path(pending_root) / server;
        Strings disks;
        Coordination::Stat server_stat;
        bool server_vanished = false;
        if (!listChildren(zookeeper, server_path, disks, server_stat, server_vanished))
        {
            ctx.result.dirs[server_path] = DirInstance{};
            ctx.result.listed_then_missing = true;
            continue;
        }
        ctx.result.dirs[server_path] = dirInstance(server_stat);

        for (const String & disk : disks)
        {
            const String disk_path = fs::path(server_path) / disk;
            Strings ids;
            Coordination::Stat disk_stat;
            bool disk_vanished = false;
            if (!listChildren(zookeeper, disk_path, ids, disk_stat, disk_vanished))
            {
                ctx.result.dirs[disk_path] = DirInstance{};
                ctx.result.listed_then_missing = true;
                continue;
            }
            ctx.result.dirs[disk_path] = dirInstance(disk_stat);

            for (const String & id : ids)
            {
                const String path = fs::path(disk_path) / id;
                String data;
                Coordination::Stat cstat;
                if (!zookeeper->tryGet(path, data, &cstat))
                {
                    onVanishedFile(ctx.result, path);
                    continue;
                }
                ctx.result.files[path] = fileInstance(cstat);
                checkRecordNodeHasNoChildren(ctx.result, path, cstat.numChildren);

                PendingCopyRecord record;
                try
                {
                    record = parsePendingCopyRecord(data);
                }
                catch (const Exception &)
                {
                    ctx.result.unparseable.insert(path);
                    continue;
                }
                for (const auto & object : record.objects)
                    mention(ctx.result, object.remote_path, path, {}, {}, Life::PendingCopy);
            }
        }
    }
}

void walkDead(zkutil::ZooKeeperPtr & zookeeper, PassContext & ctx, const String & dead_path, size_t batch_size_hint, const String & root)
{
    Strings names;
    Coordination::Stat stat;
    bool vanished = false;
    if (!listChildren(zookeeper, dead_path, names, stat, vanished))
    {
        onVanishedDirectory(ctx.result, dead_path, root);
        return;
    }
    ctx.result.dirs[dead_path] = dirInstance(stat);

    std::sort(names.begin(), names.end());
    const size_t page = pageSize(*zookeeper, names.size(), dead_path.size() + 16, batch_size_hint);
    for (size_t begin = 0; begin < names.size(); begin += page)
    {
        Strings paths;
        for (size_t i = begin; i < std::min(names.size(), begin + page); ++i)
            paths.push_back(fs::path(dead_path) / names[i]);

        auto responses = zookeeper->tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZOK)
            {
                ctx.result.files[paths[i]] = fileInstance(responses[i].stat);
                /// Parse and protect the batch objects before any further read: the batch may disappear while its children
                /// are listed, and the keys already seen must stay in the protecting union.
                StoredObjects objects;
                bool parsed = true;
                try
                {
                    objects = KeeperBlobManager::deserializeBatch(responses[i].data);
                }
                catch (const Exception &)
                {
                    ctx.result.unparseable.insert(paths[i]);
                    parsed = false;
                }
                if (parsed)
                    for (const auto & object : objects)
                        mention(ctx.result, object.remote_path, paths[i], {}, {}, Life::Dead);
                /// A batch being removed carries an ephemeral `lock` child; the batch objects stay protected.
                if (responses[i].stat.numChildren > 0)
                {
                    Strings batch_children;
                    Coordination::Stat batch_stat;
                    bool batch_vanished = false;
                    if (!listChildren(zookeeper, paths[i], batch_children, batch_stat, batch_vanished))
                    {
                        onVanishedFile(ctx.result, paths[i]);
                        continue;
                    }
                    for (const String & child : batch_children)
                        if (child != LOCK_NODE)
                            ctx.result.layout_violations.insert(fs::path(paths[i]) / child);
                }
            }
            else if (responses[i].error == Coordination::Error::ZNONODE)
            {
                onVanishedFile(ctx.result, paths[i]);
            }
            else
            {
                throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
            }
        }
    }
}

void walkTransactions(zkutil::ZooKeeperPtr & zookeeper, PassContext & ctx, const String & transactions_path, const String & root)
{
    Strings servers;
    Coordination::Stat stat;
    bool vanished = false;
    if (!listChildren(zookeeper, transactions_path, servers, stat, vanished))
    {
        onVanishedDirectory(ctx.result, transactions_path, root);
        return;
    }
    ctx.result.dirs[transactions_path] = dirInstance(stat);

    for (const String & server : servers)
    {
        const String server_path = fs::path(transactions_path) / server;
        Strings disks;
        Coordination::Stat server_stat;
        bool server_vanished = false;
        if (!listChildren(zookeeper, server_path, disks, server_stat, server_vanished))
        {
            ctx.result.dirs[server_path] = DirInstance{};
            ctx.result.listed_then_missing = true;
            continue;
        }
        ctx.result.dirs[server_path] = dirInstance(server_stat);

        for (const String & disk : disks)
        {
            const String disk_path = fs::path(server_path) / disk;
            Strings ids;
            Coordination::Stat disk_stat;
            bool disk_vanished = false;
            if (!listChildren(zookeeper, disk_path, ids, disk_stat, disk_vanished))
            {
                ctx.result.dirs[disk_path] = DirInstance{};
                ctx.result.listed_then_missing = true;
                continue;
            }
            ctx.result.dirs[disk_path] = dirInstance(disk_stat);

            for (const String & id : ids)
            {
                const String path = fs::path(disk_path) / id;
                /// Proof records have an empty value; only their ctime is of interest (an activity hint).
                Coordination::Stat cstat;
                if (!zookeeper->exists(path, &cstat))
                {
                    onVanishedFile(ctx.result, path);
                    continue;
                }
                ctx.result.files[path] = fileInstance(cstat);
                ++ctx.result.transactions_count;
                ctx.result.last_transaction_ctime = std::max(ctx.result.last_transaction_ctime, cstat.ctime);
            }
        }
    }
}

void resolveRefcounts(PassContext & ctx)
{
    /// A `refcount/<key>` node exists only for objects shared by two or more `blobs.list` parts ("no node" means one owner).
    for (const auto & [key, value] : ctx.refcount_values)
    {
        size_t holders = 0;
        if (auto it = ctx.blobs_list_holders.find(key); it != ctx.blobs_list_holders.end())
            holders = it->second;
        /// The value must be at least 2 and equal to the number of `blobs.list` parts that hold the key.
        if (value < 2 || holders != static_cast<size_t>(value))
            ctx.result.refcount_mismatch.insert(key);
    }
    /// Two or more `blobs.list` owners without a counter node is equally a mismatch.
    for (const auto & [key, holders] : ctx.blobs_list_holders)
        if (holders >= 2 && !ctx.refcount_values.contains(key))
            ctx.result.refcount_mismatch.insert(key);
}

void runPass(
    zkutil::ZooKeeperPtr & zookeeper,
    PassContext & ctx,
    const String & root,
    size_t batch_size_hint)
{
    const String blob = blobManagerPath(root);

    walkTreeDirectory(zookeeper, ctx, root, root, /*is_root=*/ true);
    walkBlobManagerRoot(zookeeper, ctx, blob, root);
    walkLinks(zookeeper, ctx, fs::path(blob) / String(LINKS_NODE), root);
    walkRefcount(zookeeper, ctx, fs::path(blob) / String(REFCOUNT_NODE), root);
    walkPendingCopies(zookeeper, ctx, fs::path(blob) / String(PENDING_COPIES_NODE), root);
    walkDead(zookeeper, ctx, fs::path(blob) / String(DEAD_NODE), batch_size_hint, root);
    walkTransactions(zookeeper, ctx, fs::path(root) / String(TRANSACTIONS_NODE), root);
    resolveRefcounts(ctx);
}

struct Changes
{
    bool any = false;
    /// An active service directory (dead/links/refcount) was deleted and recreated.
    bool active_czxid = false;
    /// An active service directory changed its content under the same instance (including its direct file children).
    bool active_content = false;
    /// A structural change: an ordinary directory/file instance changed or a node vanished mid-walk.
    bool structural = false;
};

Changes diffPasses(const PassResult & before, const PassResult & after, const String & blob)
{
    Changes changes;
    for (const auto & [path, instance] : before.dirs)
    {
        auto it = after.dirs.find(path);
        if (it == after.dirs.end())
        {
            changes.any = true;
            changes.structural = true;
            continue;
        }
        if (!(it->second == instance))
        {
            changes.any = true;
            if (isActiveServiceDir(path, blob))
            {
                if (it->second.czxid != instance.czxid)
                    changes.active_czxid = true;
                else
                    changes.active_content = true;
            }
            else
            {
                changes.structural = true;
            }
        }
    }
    for (const auto & [path, instance] : after.dirs)
        if (!before.dirs.contains(path))
        {
            changes.any = true;
            changes.structural = true;
        }

    for (const auto & [path, instance] : before.files)
    {
        auto it = after.files.find(path);
        if (it == after.files.end())
        {
            changes.any = true;
            if (isActiveServiceDir(fs::path(path).parent_path(), blob))
                changes.active_content = true;
            else
                changes.structural = true;
            continue;
        }
        if (!(it->second == instance))
        {
            changes.any = true;
            if (isActiveServiceDir(fs::path(path).parent_path(), blob))
                changes.active_content = true;
            else
                changes.structural = true;
        }
    }
    for (const auto & [path, instance] : after.files)
        if (!before.files.contains(path))
        {
            changes.any = true;
            if (isActiveServiceDir(fs::path(path).parent_path(), blob))
                changes.active_content = true;
            else
                changes.structural = true;
        }

    if (before.listed_then_missing || after.listed_then_missing)
    {
        changes.any = true;
        changes.structural = true;
    }
    return changes;
}

void mergeInto(WalkResult & result, const PassResult & pass)
{
    for (const auto & [key, dims] : pass.keys)
    {
        /// Rule 1 of the flat order is per-pass: form and life together within one pass is a contradiction.
        if (!dims.form.empty() && !dims.life.empty())
            result.inconsistent.insert(key);

        auto [it, inserted] = result.mentioned.try_emplace(key, dims);
        if (!inserted)
        {
            auto & merged = it->second;
            /// A differing (form, life) signature across passes is a cross-pass state change, not a contradiction.
            if (merged.form != dims.form || merged.life != dims.life)
                result.changed.insert(key);
            merged.form.insert(dims.form.begin(), dims.form.end());
            merged.location.insert(dims.location.begin(), dims.location.end());
            merged.life.insert(dims.life.begin(), dims.life.end());
            merged.keeper_nodes.insert(dims.keeper_nodes.begin(), dims.keeper_nodes.end());
        }
    }
    result.unparseable_nodes.insert(pass.unparseable.begin(), pass.unparseable.end());
    result.link_without_path.insert(pass.link_without_path.begin(), pass.link_without_path.end());
    result.refcount_mismatch.insert(pass.refcount_mismatch.begin(), pass.refcount_mismatch.end());
    result.layout_violations.insert(pass.layout_violations.begin(), pass.layout_violations.end());
    result.empty_blobs_list_layouts = std::max(result.empty_blobs_list_layouts, pass.empty_blobs_list_layouts);
    result.transactions_count = std::max(result.transactions_count, pass.transactions_count);
    result.last_transaction_ctime = std::max(result.last_transaction_ctime, pass.last_transaction_ctime);
}

/// The eager startup nodes must all be present before the walk starts: their absence is a configuration error (not an empty
/// reference set). Throws BAD_ARGUMENTS.
void validateRequiredNodes(zkutil::ZooKeeperPtr & zookeeper, const String & root)
{
    for (const String & path : requiredNodePaths(root))
        if (!zookeeper->exists(path))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The metadata tree in Keeper at '{}' misses the required service node '{}': "
                "is --keeper-path the prefix of a disk with metadata in Keeper?",
                root, path);
}

/// One pass. Only expected read failures (Keeper errors) are swallowed into `read_error`; what was read before the error is kept,
/// and resource exhaustion or logic errors propagate (the inventory must fail, not report a confident partial walk).
void runPassSafe(
    zkutil::ZooKeeperPtr & zookeeper,
    PassContext & ctx,
    const String & root,
    size_t batch_size_hint)
{
    try
    {
        runPass(zookeeper, ctx, root, batch_size_hint);
    }
    catch (const zkutil::KeeperException & e)
    {
        if (zookeeper->expired() || Coordination::isHardwareError(e.code))
            throw;
        ctx.result.read_error = true;
    }
}

}

const char * KeeperBlobReferenceWalker::formName(Form form)
{
    switch (form)
    {
        case Form::File: return "file";
        case Form::Link: return "link";
        case Form::BlobsList: return "blobs_list";
        case Form::Refcount: return "refcount";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown reference form {}", static_cast<UInt32>(form));
}

const char * KeeperBlobReferenceWalker::locationName(Location location)
{
    switch (location)
    {
        case Location::NormalPath: return "normal_path";
        case Location::ReservedDir: return "reserved_dir";
        case Location::Shadow: return "shadow";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown reference location {}", static_cast<UInt32>(location));
}

const char * KeeperBlobReferenceWalker::lifeName(Life life)
{
    switch (life)
    {
        case Life::PendingCopy: return "pending_copy";
        case Life::Dead: return "dead";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown reference life {}", static_cast<UInt32>(life));
}

const char * KeeperBlobReferenceWalker::statusName(Status status)
{
    switch (status)
    {
        case Status::Complete: return "complete";
        case Status::Incomplete: return "incomplete";
        case Status::Unstable: return "unstable";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown walk status {}", static_cast<UInt32>(status));
}

const char * KeeperBlobReferenceWalker::classificationName(Classification classification)
{
    switch (classification)
    {
        case Classification::Referenced: return "referenced";
        case Classification::ReferencedReserved: return "referenced_reserved";
        case Classification::LinkWithoutPath: return "link_without_path";
        case Classification::RefcountWithoutOwner: return "refcount_without_owner";
        case Classification::PendingRemoval: return "pending_removal";
        case Classification::PendingCopy: return "pending_copy";
        case Classification::Inconsistent: return "inconsistent";
        case Classification::NotReferenced: return "not_referenced";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown classification {}", static_cast<UInt32>(classification));
}

KeeperBlobReferenceWalker::Classification KeeperBlobReferenceWalker::classify(const KeyDimensions & dims, bool same_pass_inconsistent)
{
    /// Rule 1 is per-pass: a key that had both a form and a life within one pass is contradictory.
    if (same_pass_inconsistent)
        return Classification::Inconsistent;

    const bool has_owner_form = dims.form.contains(Form::File) || dims.form.contains(Form::Link) || dims.form.contains(Form::BlobsList);
    const bool has_form = !dims.form.empty();

    /// Rules 2..3: an owner form decides the location family.
    if (has_owner_form)
    {
        if (dims.location.contains(Location::NormalPath) || dims.location.contains(Location::Shadow))
            return Classification::Referenced;
        if (dims.location.contains(Location::ReservedDir))
            return Classification::ReferencedReserved;
        /// An isolated link record (no path points to it).
        return Classification::LinkWithoutPath;
    }
    /// Rule 3: only a refcount node, no owner.
    if (has_form)
        return Classification::RefcountWithoutOwner;
    /// Rules 4..5.
    if (dims.life.contains(Life::Dead))
        return Classification::PendingRemoval;
    if (dims.life.contains(Life::PendingCopy))
        return Classification::PendingCopy;
    /// Rule 6: never mentioned; the caller decides by age.
    return Classification::NotReferenced;
}

KeeperBlobReferenceWalker::WalkResult KeeperBlobReferenceWalker::walk(zkutil::ZooKeeperPtr zookeeper, const String & keeper_path, const KeeperBlobReferenceWalkOptions & options)
{
    const String root = normalizeRootChecked(keeper_path);
    const String blob = blobManagerPath(root);

    for (size_t round = 0; round < 2; ++round)
    {
        try
        {
            if (options.sync_on_start)
                zookeeper->sync(root);
            validateRequiredNodes(zookeeper, root);
            const String compatible_prefix = root.substr(1) + "/";
            WalkResult result;
            result.keeper_start = std::chrono::system_clock::now();

            PassContext ctx1;
            ctx1.compatible_prefix = compatible_prefix;
            if (pass_begin_hook)
                pass_begin_hook(0);
            runPassSafe(zookeeper, ctx1, root, batch_size_hint);
            mergeInto(result, ctx1.result);

            PassContext ctx2;
            ctx2.compatible_prefix = compatible_prefix;
            if (pass_begin_hook)
                pass_begin_hook(1);
            runPassSafe(zookeeper, ctx2, root, batch_size_hint);
            mergeInto(result, ctx2.result);

            PassResult last_pass_storage = ctx2.result;
            const PassResult * last_pass = &last_pass_storage;
            bool read_error = ctx1.result.read_error || ctx2.result.read_error;
            bool any_structural = false;
            bool any_active_czxid = false;

            Changes changes = diffPasses(ctx1.result, ctx2.result, blob);
            any_structural = changes.structural;
            any_active_czxid = changes.active_czxid;

            if (ctx1.result.required_node_vanished || ctx2.result.required_node_vanished || any_active_czxid)
            {
                result.status = Status::Unstable;
                result.degraded = true;
                result.note = "a required service directory vanished or an active service directory was recreated during the walk";
                return result;
            }

            if (changes.any)
            {
                bool resolved = false;
                PassResult previous = ctx2.result;
                for (size_t attempt = 0; attempt < MAX_RESCAN_ROUNDS; ++attempt)
                {
                    PassContext extra_ctx;
                    extra_ctx.compatible_prefix = compatible_prefix;
                    if (pass_begin_hook)
                        pass_begin_hook(2 + attempt);
                    runPassSafe(zookeeper, extra_ctx, root, batch_size_hint);
                    mergeInto(result, extra_ctx.result);
                    read_error = read_error || extra_ctx.result.read_error;

                    const Changes extra_changes = diffPasses(previous, extra_ctx.result, blob);
                    any_structural = any_structural || extra_changes.structural;
                    any_active_czxid = any_active_czxid || extra_changes.active_czxid;
                    if (extra_ctx.result.required_node_vanished || any_active_czxid)
                    {
                        result.status = Status::Unstable;
                        result.degraded = true;
                        result.note = "a required service directory vanished or an active service directory was recreated during the rescan";
                        return result;
                    }
                    previous = extra_ctx.result;
                    last_pass_storage = extra_ctx.result;
                    last_pass = &last_pass_storage;
                    if (!extra_changes.any)
                    {
                        resolved = true;
                        break;
                    }
                }

                if (!resolved)
                {
                    /// A structural change that never converges is unstable; an active service directory that keeps changing is
                    /// merely not-complete (a live cluster keeps the dead queue moving, which is not proof of a broken tree).
                    result.status = any_structural ? Status::Unstable : Status::Incomplete;
                    result.degraded = true;
                    result.note = "the Keeper tree kept changing and could not be walked cleanly";
                    return result;
                }
            }

            if (read_error)
                result.status = Status::Incomplete;
            else if (!result.unparseable_nodes.empty() || !result.layout_violations.empty())
                result.status = Status::Incomplete;
            else
                result.status = Status::Complete;
            result.degraded = result.status != Status::Complete;
            if (const auto it = last_pass->dirs.find(root); it != last_pass->dirs.end())
            {
                const auto & instance = it->second;
                result.keeper_root_instance = std::to_string(instance.czxid) + ":" + std::to_string(instance.version) + ":"
                    + std::to_string(instance.cversion) + ":" + std::to_string(instance.pzxid) + ":"
                    + std::to_string(instance.numChildren);
                result.keeper_root_czxid = instance.czxid;
                result.keeper_root_version = instance.version;
            }
            if (const auto it = last_pass->dirs.find(fs::path(blob) / String(DEAD_NODE)); it != last_pass->dirs.end())
                result.dead_czxid = it->second.czxid;
            return result;
        }
        catch (const zkutil::KeeperException & e)
        {
            if (round == 0 && !options.reject_session_reconnect && (zookeeper->expired() || Coordination::isHardwareError(e.code)))
            {
                zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(zookeeper->getArgs());
                continue;
            }
            WalkResult result;
            result.status = Status::Unstable;
            result.degraded = true;
            result.keeper_start = std::chrono::system_clock::now();
            result.note = options.sync_on_start ? "the Keeper session was lost or sync failed" : "the Keeper session was lost";
            return result;
        }
    }

    WalkResult result;
    result.status = Status::Unstable;
    result.degraded = true;
    result.keeper_start = std::chrono::system_clock::now();
    result.note = "the Keeper session was lost twice";
    return result;
}

}
