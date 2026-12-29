#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperRequestCounter.h>
#include <Disks/DiskObjectStorage/MetadataStorages/StaticDirectoryIterator.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/escapeForFileName.h>
#include <Common/thread_local_rng.h>

#include <base/sleep.h>

#include <algorithm>
#include <filesystem>
#include <map>
#include <ranges>
#include <set>
#include <unordered_set>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event MetadataFromKeeperBackgroundCleanupErrors;
    extern const Event MetadataFromKeeperBackgroundCleanupObjects;
    extern const Event MetadataFromKeeperBackgroundCleanupTransactions;
    extern const Event MetadataFromKeeperCacheHit;
    extern const Event MetadataFromKeeperCacheMiss;
    extern const Event MetadataFromKeeperCacheUpdateMicroseconds;
    extern const Event MetadataFromKeeperTransactionCommit;
    extern const Event MetadataFromKeeperTransactionCommitRetry;
    extern const Event MetadataFromKeeperReconnects;
    extern const Event MetadataFromKeeperUpdateCacheOneLevel;
    extern const Event SharedMergeTreeBlobsListPartsWritten;
    extern const Event SharedMergeTreeBlobsListBlobsWritten;
    extern const Event SharedMergeTreeBlobsListInlineFilesWritten;
    extern const Event SharedMergeTreeBlobRefCounterSharedBlobs;
}

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeBlobRefCounterNodes;
}


namespace DB
{

namespace FailPoints
{
    extern const char meta_in_keeper_create_metadata_failure[];
    extern const char smt_disk_barrier_pause_before_commit[];
}

namespace
{
/// Per-thread transient file content overrides for one part load (keyed by the MetadataStorageFromKeeper instance and the
/// normalized Keeper path). Never written to the metadata cache.
thread_local std::map<const MetadataStorageFromKeeper *, std::unordered_map<String, String>> thread_local_file_overrides;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LIMIT_EXCEEDED;
    extern const int NOT_IMPLEMENTED;
    extern const int FILE_DOESNT_EXIST;
    extern const int FILE_ALREADY_EXISTS;
    extern const int DIRECTORY_DOESNT_EXIST;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int CANNOT_RMDIR;
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
    extern const int TABLE_IS_DROPPED;
}

namespace
{

constexpr UInt64 DEFAULT_CACHE_CLEANUP_INTERVAL_SEC = 60;
constexpr UInt64 DEFAULT_DELETED_OBJECTS_DELAY_SEC = 60;
constexpr UInt64 DEFAULT_CLEANUP_INTERVAL_SEC = 30;
constexpr UInt64 DEFAULT_OLD_TRANSACTIONS_DELAY_SEC = 60;
/// See finalizeBlobsLists().
constexpr UInt64 BLOBS_LIST_REMOVAL_RESERVE = 64 * 1024;
constexpr std::string_view BLOB_MANAGER_NODE = "_blob_manager";
constexpr std::string_view PENDING_COPIES_NODE = "pending_copies";
constexpr std::string_view TRANSACTIONS_NODE = "_transactions";
/// The directories of all SharedMergeTree tables are the children of this one (StorageSharedMergeTree::createTableAndReplicaIfNotExist).
constexpr std::string_view TABLES_DIRECTORY_PREFIX = "shared_merge_tree/";
/// CheckStat of the root of the table and CheckNotExists of its `dropped`.
constexpr size_t REQUESTS_PER_TABLE_BARRIER = 2;

bool isServiceNode(std::string_view name)
{
    return name == BLOB_MANAGER_NODE || name == TRANSACTIONS_NODE;
}

/// Containers inside a table directory that are not parts themselves (MergeTreeData: `detached`, `moving`, `tmp`).
bool isReservedTableSubdirectory(std::string_view name)
{
    return name == "detached" || name == "moving" || name == "tmp";
}

/// The relative path without leading or trailing slashes, normalized.
String normalizeRelative(const String & path)
{
    String relative = fs::path(path).lexically_normal().string();
    while (!relative.empty() && relative.front() == '/')
        relative.erase(0, 1);
    while (!relative.empty() && relative.back() == '/')
        relative.pop_back();
    if (relative == ".")
        relative.clear();
    return relative;
}

/// `shadow/<name>/<rest>` -> `<rest>` (the FREEZE copy of a table directory, MergeTreeData::freezePartitionsByMatcher).
std::optional<String> stripShadowPrefix(const String & relative)
{
    if (!relative.starts_with("shadow/"))
        return {};
    auto slash = relative.find('/', 7);
    if (slash == String::npos)
        return {};
    return relative.substr(slash + 1);
}

/// The service nodes of the disk are not files of the disk.
void eraseServiceNodes(Strings & children)
{
    std::erase_if(children, [](const String & child) { return isServiceNode(child); });
}

String normalizeRoot(const String & prefix)
{
    String trimmed{prefix};
    while (!trimmed.empty() && trimmed.back() == '/')
        trimmed.pop_back();
    while (!trimmed.empty() && trimmed.front() == '/')
        trimmed.erase(0, 1);
    return "/" + trimmed;
}

String joinKeeperPath(const String & parent, const String & relative)
{
    if (relative.empty())
        return parent;
    if (parent == "/")
        return parent + relative;
    return parent + "/" + relative;
}

size_t depth(const String & keeper_path)
{
    return std::ranges::count(keeper_path, '/');
}

/// Logs the current exception; never throws (the message, its arguments and the log call are all inside the try).
/// Used where an exception would turn a known or unknown commit outcome into a false "not sent".
/// Works from `std::current_exception()`, not from `tryLogCurrentException`: its `throw;` inside the official
/// `getCurrentExceptionMessageAndPattern` ended in `std::terminate` ("Terminate called without an active exception") when
/// called from the `catch (...)` of `tryCommit` (the exact ABI reason was not established).
void logCurrentExceptionNoThrow(const LoggerPtr & log, const char * message) noexcept
{
    try
    {
        std::exception_ptr exception = std::current_exception();
        if (!exception)
        {
            LOG_ERROR(log, "{}: no exception is active to describe", message);
            return;
        }
        try
        {
            std::rethrow_exception(exception);
        }
        catch (Exception & e)
        {
            e.markAsLogged();
            LOG_ERROR(log, "{}: Code: {}. {}", message, e.code(), e.message());
        }
        catch (const Poco::Exception & e)
        {
            LOG_ERROR(log, "{}: {}", message, e.displayText());
        }
        catch (const std::exception & e)
        {
            LOG_ERROR(log, "{}: {}", message, e.what());
        }
        catch (...)
        {
            LOG_ERROR(log, "{}: unknown exception type", message);
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch): the log line is dropped, the outcome must stay as decided
    {
    }
}

/// Any hardware error: what MetaInKeeperCommitOutcome carries when the multi may have been sent but its outcome is unknown.
constexpr Coordination::Error UNKNOWN_OUTCOME = Coordination::Error::ZCONNECTIONLOSS;

/// Bounded replay of a plain commit() on ZBADVERSION (the optimistic CAS of the Keeper metadata storage). The conflict is
/// between two replicas linking / setting read-only / releasing the same records, not a business conflict: the official local
/// disk serializes the same operations with a mutex, and the Keeper storage must digest its own CAS conflict.
constexpr size_t MAX_COMMIT_REPLAY_ATTEMPTS = 10;

}

MetadataStorageFromKeeper::MetadataStorageFromKeeper(
    const String & name_,
    const String & zookeeper_name_,
    const String & keeper_prefix_,
    const String & key_compatibility_prefix_,
    ObjectStorageKeyGeneratorPtr key_generator_,
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix,
    ContextPtr global_context_)
    : name(name_)
    , zookeeper_name(zookeeper_name_)
    , root(normalizeRoot(keeper_prefix_))
    , compatible_key_prefix(key_compatibility_prefix_)
    , key_generator(std::move(key_generator_))
    , global_context(global_context_)
    /// One namespace of proof records per disk name of this server: only this instance registers and cleans up records under it
    /// (another disk with the same prefix, an alias for example, has its own), see pending_transactions.
    , transactions_path(joinKeeperPath(
          joinKeeperPath(joinKeeperPath(root, String(TRANSACTIONS_NODE)), toString(ServerUUID::get())), escapeForFileName(name_)))
    , pending_copies_path(joinKeeperPath(
          joinKeeperPath(joinKeeperPath(joinKeeperPath(root, String(BLOB_MANAGER_NODE)), String(PENDING_COPIES_NODE)), toString(ServerUUID::get())),
          escapeForFileName(name_)))
    , blob_manager(root)
    , log(getLogger(fmt::format("MetadataStorageFromKeeper({})", name_)))
{
    /// With an empty prefix the file tree would be the whole Keeper: removing a directory of the disk could remove /clickhouse.
    if (root == "/")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Disk {} with metadata in Keeper needs a non-empty object key prefix", name);
    applyNewSettings(config, config_prefix, global_context);
}

MetadataStorageFromKeeper::~MetadataStorageFromKeeper()
{
    if (cleanup_task)
        cleanup_task->deactivate();
    CurrentMetrics::sub(CurrentMetrics::SharedMergeTreeBlobRefCounterNodes, reported_refcount_nodes.exchange(0));
}

void MetadataStorageFromKeeper::applyNewSettings(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, ContextPtr /* context */)
{
    cache.configure(
        config.getBool(config_prefix + ".metadata_cache_enabled", false),
        config.getUInt64(config_prefix + ".metadata_cache_cleanup_interval", DEFAULT_CACHE_CLEANUP_INTERVAL_SEC),
        config.getBool(config_prefix + ".metadata_cache_full_directory_lists", false));
    const String cleanup_prefix = config_prefix + ".metadata_background_cleanup";
    deleted_objects_delay_sec = config.getUInt64(cleanup_prefix + ".deleted_objects_delay_sec", DEFAULT_DELETED_OBJECTS_DELAY_SEC);
    cleanup_enabled = config.getBool(cleanup_prefix + ".enabled", true);
    cleanup_interval_sec = std::max<UInt64>(config.getUInt64(cleanup_prefix + ".interval_sec", DEFAULT_CLEANUP_INTERVAL_SEC), 1);
    old_transactions_delay_sec = config.getUInt64(cleanup_prefix + ".old_transactions_delay_sec", DEFAULT_OLD_TRANSACTIONS_DELAY_SEC);
}

zkutil::ZooKeeperPtr MetadataStorageFromKeeper::getZooKeeper() const
{
    auto zookeeper = global_context->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
    noteSession(zookeeper->getClientID());
    return zookeeper;
}

void MetadataStorageFromKeeper::noteSession(Int64 session_id) const
{
    if (session_id == last_session.load(std::memory_order_relaxed))
        return;
    std::lock_guard lock(session_mutex);
    /// The first session is not a reconnect. A thread that still holds the previous one does not count it again.
    if (session_id == last_session || session_id == previous_session)
        return;
    if (last_session)
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperReconnects);
    previous_session = last_session;
    last_session = session_id;
}

void MetadataStorageFromKeeper::startup()
{
    std::call_once(startup_flag, [this]
    {
        auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::startup");
        auto zookeeper = getZooKeeper();
        zookeeper->createAncestors(root);
        zookeeper->createIfNotExists(root, "");
        blob_manager.createNodes(*zookeeper);
        zookeeper->createAncestors(transactions_path);
        zookeeper->createIfNotExists(transactions_path, "");
        zookeeper->createAncestors(pending_copies_path);
        zookeeper->createIfNotExists(pending_copies_path, "");

        Coordination::Stat stat;
        if (!zookeeper->exists(transactions_path, &stat))
            throw zkutil::KeeperException::fromPath(Coordination::Error::ZNONODE, transactions_path);
        transactions_path_czxid = stat.czxid;

        /// Records already here belong to a previous process (none is pending yet); the background cleanup takes them by age.
        cleanup_task = global_context->getSchedulePool()->createTask(StorageID::createEmpty(), log->name(), [this] { backgroundCleanup(); });
        cleanup_task->activateAndSchedule();

        LOG_INFO(log, "File tree of disk {} is in Keeper '{}' at {}", name, zookeeper_name, root);
    });
}

void MetadataStorageFromKeeper::shutdown()
{
    if (cleanup_task)
        cleanup_task->deactivate();
}

void MetadataStorageFromKeeper::backgroundCleanup()
{
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::backgroundCleanup");
    cache.removeExpired();
    updateRefcountNodesMetric();
    try
    {
        cleanupOldTransactions();
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperBackgroundCleanupErrors);
        tryLogCurrentException(log, "Cannot clean up old transaction records");
    }
    cleanupPendingCopies();
    cleanup_task->scheduleAfter(cleanup_interval_sec * 1000);
}

void MetadataStorageFromKeeper::updateRefcountNodesMetric() noexcept
{
    /// The real number of counters: the children of `_blob_manager/refcount`, from the stat of the parent (one read).
    try
    {
        Coordination::Stat stat;
        if (!getZooKeeper()->exists(blob_manager.refcountRoot(), &stat))
            return;
        const Int64 now = stat.numChildren;
        CurrentMetrics::add(CurrentMetrics::SharedMergeTreeBlobRefCounterNodes, now - reported_refcount_nodes.exchange(now));
    }
    catch (...)
    {
        logCurrentExceptionNoThrow(log, "Cannot count the refcount nodes");
    }
}

void MetadataStorageFromKeeper::registerBlobsListTable(const String & table_path, BlobsListSettingsGetter getter, ObjectStoragePtr object_storage)
{
    std::lock_guard lock(blobs_list_tables_mutex);
    blobs_list_tables[normalizeRelative(table_path)] = BlobsListTable{.getter = std::move(getter), .object_storage = std::move(object_storage)};
}

void MetadataStorageFromKeeper::unregisterBlobsListTable(const String & table_path)
{
    std::lock_guard lock(blobs_list_tables_mutex);
    blobs_list_tables.erase(normalizeRelative(table_path));
}

void MetadataStorageFromKeeper::registerTableBarrier(
    const String & table_dir, const String & keeper_table_path, int64_t root_czxid, const void * owner)
{
    /// Complete before it gets into the map: an exception leaves no entry without an owner.
    auto new_barrier = std::make_shared<TableBarrier>();
    new_barrier->keeper_table_path = keeper_table_path;
    new_barrier->root_czxid = root_czxid;
    new_barrier->owners.insert(owner);

    std::lock_guard lock(table_barriers_mutex);
    const auto [it, inserted] = table_barriers.emplace(normalizeRelative(table_dir), new_barrier);
    if (inserted)
        return;
    const auto & barrier = it->second;
    if (barrier->keeper_table_path != keeper_table_path || barrier->root_czxid != root_czxid)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Directory {} on disk {} belongs to table {} (czxid {}), table {} (czxid {}) cannot use it",
            table_dir, name, barrier->keeper_table_path, barrier->root_czxid, keeper_table_path, root_czxid);
    barrier->owners.insert(owner);
}

void MetadataStorageFromKeeper::unregisterTableBarrier(const String & table_dir, const void * owner)
{
    std::lock_guard lock(table_barriers_mutex);
    auto it = table_barriers.find(normalizeRelative(table_dir));
    if (it == table_barriers.end())
        return;
    it->second->owners.erase(owner);
    if (it->second->owners.empty())
        table_barriers.erase(it);
}

std::optional<String> MetadataStorageFromKeeper::findTableDirectory(const TableBarriers & barriers, const String & path, bool & is_table_path)
{
    const String relative = normalizeRelative(path);
    is_table_path = relative.starts_with(TABLES_DIRECTORY_PREFIX);
    /// The path itself, then its parents: the first one found is the longest match.
    for (size_t end = relative.size(); end != String::npos && end > 0; end = relative.rfind('/', end - 1))
        if (String directory = relative.substr(0, end); barriers.contains(directory))
            return directory;
    return std::nullopt;
}

void MetadataStorageFromKeeper::addTableBarrierForWrite(const String & path, TableBarriers & barriers) const
{
    TableBarrierPtr barrier;
    bool is_table_path = false;
    {
        std::lock_guard lock(table_barriers_mutex);
        if (auto directory = findTableDirectory(table_barriers, path, is_table_path))
        {
            barrier = table_barriers.at(*directory);
            if (!barrier->rejected)
            {
                barriers.insert_or_assign(std::move(*directory), std::move(barrier));
                return;
            }
        }
    }
    if (barrier)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED,
            "Cannot write {} on disk {}: table {} in Keeper is dropped or is being dropped", path, name, barrier->keeper_table_path);
    if (is_table_path)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED,
            "Cannot write {} on disk {}: it is in the directory of a table that is dropped or is not open on this server", path, name);
}

bool MetadataStorageFromKeeper::areTableBarriersActual(const TableBarriers & barriers) const
{
    std::lock_guard lock(table_barriers_mutex);
    return std::ranges::all_of(barriers, [&](const auto & staged)
    {
        auto it = table_barriers.find(staged.first);
        return it != table_barriers.end() && it->second->root_czxid == staged.second->root_czxid && !it->second->rejected;
    });
}

std::optional<MetadataStorageFromKeeper::BlobsListTableState> MetadataStorageFromKeeper::findBlobsListTable(
    const String & path, bool only_new_part_location) const
{
    String relative = normalizeRelative(path);
    if (auto stripped = stripShadowPrefix(relative))
        relative = std::move(*stripped);

    /// The getter is called under the lock: unregisterBlobsListTable() waits for it, so it never runs on a gone table.
    std::lock_guard lock(blobs_list_tables_mutex);
    if (blobs_list_tables.empty())
        return {};
    auto state = [](const BlobsListTable & table)
    {
        return BlobsListTableState{.settings = table.getter ? table.getter() : BlobsListTableSettings{}, .object_storage = table.object_storage};
    };
    if (only_new_part_location)
    {
        /// `TABLE/PART` (not a container) or `TABLE/detached/PART`.
        const fs::path as_path(relative);
        const String parent = as_path.parent_path();
        const String dir_name = as_path.filename();
        if (auto it = blobs_list_tables.find(parent); it != blobs_list_tables.end())
            return isReservedTableSubdirectory(dir_name) ? std::nullopt : std::optional(state(it->second));
        const fs::path parent_path(parent);
        if (parent_path.filename() == "detached")
            if (auto it = blobs_list_tables.find(parent_path.parent_path()); it != blobs_list_tables.end())
                return state(it->second);
        return {};
    }
    /// Any table directory that is a prefix of the path.
    for (size_t slash = relative.find('/'); slash != String::npos; slash = relative.find('/', slash + 1))
        if (auto it = blobs_list_tables.find(relative.substr(0, slash)); it != blobs_list_tables.end())
            return state(it->second);
    return {};
}

bool MetadataStorageFromKeeper::isNewBlobsListPart(const String & path) const
{
    auto table = findBlobsListTable(path, /*only_new_part_location=*/ true);
    return table && table->settings.use_blobs_list;
}

size_t MetadataStorageFromKeeper::getInlineFileMaxBytes(const std::string & path) const
{
    auto table = findBlobsListTable(path, /*only_new_part_location=*/ false);
    if (!table || !table->settings.use_blobs_list)
        return 0;
    return table->settings.inline_file_max_bytes;
}

ObjectStoragePtr MetadataStorageFromKeeper::objectStorageForCopy(const String & path_from, const String & path_to) const
{
    for (const auto * path : {&path_to, &path_from})
        if (auto table = findBlobsListTable(*path, /*only_new_part_location=*/ false); table && table->object_storage)
            return table->object_storage;
    return nullptr;
}

KeeperBlobsListViewPtr MetadataStorageFromKeeper::parseBlobsList(
    const String & list_keeper_path, const MetadataStorageFromKeeperCache::Node & node) const
{
    {
        std::lock_guard lock(parsed_blobs_lists_mutex);
        if (auto it = parsed_blobs_lists.find(list_keeper_path);
            it != parsed_blobs_lists.end() && it->second.czxid == node.stat.czxid && it->second.version == node.stat.version)
            return it->second.view;
    }
    auto view = std::make_shared<const KeeperBlobsListView>(KeeperBlobsList::decode(*node.data), compatible_key_prefix);
    std::lock_guard lock(parsed_blobs_lists_mutex);
    if (parsed_blobs_lists.size() >= MAX_PARSED_BLOBS_LISTS)
        parsed_blobs_lists.clear();
    parsed_blobs_lists[list_keeper_path] = ParsedBlobsList{.czxid = node.stat.czxid, .version = node.stat.version, .view = view};
    return view;
}

MetadataStorageFromKeeper::ResolvedPath MetadataStorageFromKeeper::resolvePath(const String & path) const
{
    ResolvedPath result;
    const String keeper_path = keeperPath(path);
    const bool is_list_node = fs::path(keeper_path).filename() == KeeperBlobsList::NODE_NAME;

    /// A path under a cached `blobs.list` part has no node of its own (the part directory has no other child): no Keeper read.
    if (!is_list_node)
    {
        if (auto view = findCachedBlobsList(keeper_path, result.relative, &result.list_stat))
        {
            result.view = std::move(view);
            return result;
        }
        result.relative.clear();
    }

    result.node = readNode(keeper_path);
    /// The `blobs.list` node is never a file of the disk.
    if (is_list_node)
        result.node.data.reset();

    auto try_part = [&](const String & dir, const String & relative)
    {
        const String list_path = joinKeeperPath(dir, String(KeeperBlobsList::NODE_NAME));
        auto list = readNode(list_path);
        if (!list.data)
            return false;
        result.view = parseBlobsList(list_path, list);
        result.relative = relative;
        result.list_stat = list.stat;
        return true;
    };

    if (result.node.data)
    {
        if (result.node.data->empty() && keeper_path != root)
            try_part(keeper_path, "");
        return result;
    }

    /// No node: the parent or the grandparent may be the part directory.
    String current = keeper_path;
    String relative;
    for (size_t level = 0; level < 2 && current != root; ++level)
    {
        const String component = fs::path(current).filename();
        relative = relative.empty() ? component : component + "/" + relative;
        current = fs::path(current).parent_path();
        if (current.size() <= root.size())
            break;
        auto node = readNode(current);
        if (!node.data)
            continue;
        if (node.data->empty())
            try_part(current, relative);
        break;
    }
    return result;
}

KeeperBlobsListViewPtr MetadataStorageFromKeeper::findCachedBlobsList(const String & keeper_path, String & relative, Coordination::Stat * list_stat) const
{
    String current = keeper_path;
    relative.clear();
    for (size_t level = 0; level < 2 && current != root; ++level)
    {
        const String component = fs::path(current).filename();
        relative = relative.empty() ? component : component + "/" + relative;
        current = fs::path(current).parent_path();
        if (current.size() <= root.size())
            break;
        const String list_path = joinKeeperPath(current, String(KeeperBlobsList::NODE_NAME));
        if (auto list = cache.getNode(list_path); list && list->data)
        {
            if (list_stat)
                *list_stat = list->stat;
            return parseBlobsList(list_path, *list);
        }
    }
    return nullptr;
}

bool MetadataStorageFromKeeper::listCachedBlobsListFiles(const std::string & part_path, Strings & relative_paths) const
{
    const String list_path = joinKeeperPath(keeperPath(part_path), String(KeeperBlobsList::NODE_NAME));
    auto list = cache.getNode(list_path);
    if (!list || !list->data)
        return false;
    try
    {
        relative_paths = parseBlobsList(list_path, *list)->files();
        return true;
    }
    catch (...)
    {
        return false;
    }
}

Strings MetadataStorageFromKeeper::listChildren(const String & path) const
{
    auto resolved = resolvePath(path);
    if (resolved.view)
        return resolved.view->listDirectory(resolved.relative);
    if (!resolved.node.data || !resolved.node.data->empty())
        return {};
    return readChildren(keeperPath(path));
}

String MetadataStorageFromKeeper::transactionPath(const String & transaction_id) const
{
    return joinKeeperPath(transactions_path, transaction_id);
}

void MetadataStorageFromKeeper::addPendingTransaction(const String & transaction_id)
{
    std::lock_guard lock(pending_transactions_mutex);
    pending_transactions.insert(transaction_id);
}

void MetadataStorageFromKeeper::finishTransaction(const String & transaction_id, bool committed) noexcept
{
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::finishTransaction");
    try
    {
        const String path = transactionPath(transaction_id);

        /// Best effort: a record left here is removed by the background cleanup once it is not pending.
        if (committed)
        {
            try
            {
                getZooKeeper()->tryRemove(path);
            }
            catch (...)
            {
                logCurrentExceptionNoThrow(log, "Cannot remove a transaction record, the background cleanup will");
            }
        }

        std::lock_guard lock(pending_transactions_mutex);
        pending_transactions.erase(transaction_id);
    }
    catch (...)
    {
        logCurrentExceptionNoThrow(log, "Cannot finish a transaction record");
    }
}

bool MetadataStorageFromKeeper::waitForTransactionOutcome(const String & transaction_id) const noexcept
{
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::waitForTransactionOutcome");
    for (size_t attempt = 0;; ++attempt)
    {
        try
        {
            /// A lost session was finalized, so this is a new session: its initSession() made the old multi fail its session
            /// check if it comes late. With a session that was not lost, requests are processed in order.
            auto zookeeper = getZooKeeper();
            const String path = transactionPath(transaction_id);
            if (zookeeper->exists(path))
                return true;

            /// The record is pending, so nobody removed it; it was created under this very parent instance (the multi checks it).
            /// If the parent is another instance now, the namespace was recreated, and the absence proves nothing.
            Coordination::Stat parent_stat;
            if (zookeeper->exists(transactions_path, &parent_stat) && parent_stat.czxid == transactions_path_czxid)
                return false;
            LOG_ERROR(log, "Cannot decide the outcome of transaction {}: {} is not the instance checked at startup",
                transaction_id, transactions_path);
        }
        catch (...)
        {
            logCurrentExceptionNoThrow(log, "Cannot read the record of a transaction with unknown outcome yet");
        }
        sleepForMilliseconds(std::min<UInt64>(100ULL << std::min<size_t>(attempt, 6), 5000));
    }
}

void MetadataStorageFromKeeper::cleanupOldTransactions()
{
    if (!cleanup_enabled)
        return;

    auto zookeeper = getZooKeeper();
    Strings children = zookeeper->getChildren(transactions_path);
    if (children.empty())
        return;

    /// Keeper time: the mtime of our own parent node, set right now.
    Coordination::Stat now_stat;
    zookeeper->set(transactions_path, "", -1, &now_stat);
    const Int64 min_age_ms = std::max<Int64>(
        static_cast<Int64>(old_transactions_delay_sec.load()) * 1000, 2 * static_cast<Int64>(zookeeper->getSessionTimeoutMS()));

    size_t removed = 0;
    const size_t read_batch = multiReadBatch(*zookeeper, children.size(), transactions_path.size() + 40);
    for (size_t begin = 0; begin < children.size(); begin += read_batch)
    {
        Strings paths;
        for (size_t i = begin; i < std::min(children.size(), begin + read_batch); ++i)
            paths.push_back(transactionPath(children[i]));

        auto responses = zookeeper->exists(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error != Coordination::Error::ZOK || responses[i].stat.ctime + min_age_ms > now_stat.mtime)
                continue;

            /// The current pending set, not a snapshot taken before the listing. Transaction ids are random, so a record found
            /// here old and not pending can not become pending later: Keeper is called without the lock.
            {
                std::lock_guard lock(pending_transactions_mutex);
                if (pending_transactions.contains(children[begin + i]))
                    continue;
            }
            removed += zookeeper->tryRemove(paths[i]) == Coordination::Error::ZOK;
        }
    }

    ProfileEvents::increment(ProfileEvents::MetadataFromKeeperBackgroundCleanupTransactions, removed);
    if (removed)
        LOG_INFO(log, "Removed {} old transaction records", removed);
}

void MetadataStorageFromKeeper::addInFlightCopyRecord(const String & record_path)
{
    std::lock_guard lock(in_flight_copy_records_mutex);
    in_flight_copy_records.insert(record_path);
}

void MetadataStorageFromKeeper::forgetInFlightCopyRecord(const String & record_path) noexcept
{
    try
    {
        std::lock_guard lock(in_flight_copy_records_mutex);
        in_flight_copy_records.erase(record_path);
    }
    catch (...)
    {
        logCurrentExceptionNoThrow(log, "Cannot forget an in-flight pending copy record");
    }
}

void MetadataStorageFromKeeper::cleanupPendingCopies() noexcept
{
    if (!cleanup_enabled)
        return;
    try
    {
        auto zookeeper = getZooKeeper();
        const UInt64 min_age_sec = std::max<UInt64>(
            old_transactions_delay_sec.load(), 2 * zookeeper->getSessionTimeoutMS() / 1000);
        auto in_flight_checker = [this](const String & path)
        {
            std::lock_guard lock(in_flight_copy_records_mutex);
            return in_flight_copy_records.contains(path);
        };
        blob_manager.reclaimTerminalPendingCopyRecords(*zookeeper, pending_copies_path, min_age_sec, in_flight_checker);
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperBackgroundCleanupErrors);
        logCurrentExceptionNoThrow(log, "Cannot clean up pending copy records");
    }
}

void MetadataStorageFromKeeper::invalidateAfterCommit(const Strings & created, const Strings & changed, const Strings & removed) noexcept
{
    try
    {
        /// Created by us: the cache never held a state of it; drop any entry, block nothing (a part directory created by an
        /// insert or a merge must not block the hints of the other parts of the table).
        for (const auto & keeper_path : created)
            cache.dropEntry(keeper_path);
        /// Existed before and rewritten: an older hint must not bring the old state back.
        for (const auto & keeper_path : changed)
            cache.invalidate(keeper_path);
        /// Existed before and removed or replaced by a node of the other kind: nothing under it may come back by a hint.
        for (const auto & keeper_path : removed)
            cache.invalidateSubtree(keeper_path);
    }
    catch (...)
    {
        try
        {
            cache.drop();
        }
        catch (...) // NOLINT(bugprone-empty-catch): nothing else to do, and the commit itself must not fail here
        {
        }
    }
}

String MetadataStorageFromKeeper::keeperPath(const String & path) const
{
    String relative = fs::path(path).lexically_normal().string();
    while (!relative.empty() && relative.front() == '/')
        relative.erase(0, 1);
    while (!relative.empty() && relative.back() == '/')
        relative.pop_back();
    if (relative == ".")
        relative.clear();

    if (!relative.empty() && isServiceNode(std::string_view(relative).substr(0, relative.find('/'))))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Path {} on disk {} is reserved for the metadata in Keeper", path, name);
    return joinKeeperPath(root, relative);
}

namespace
{
/// Recursive part of MetadataStorageFromKeeper::listSubtreePostOrder: the entries under `dir` (not `dir` itself), children
/// before their parents. A directory is a node with an empty value (the layout of this storage).
void listSubtreePostOrderImpl(
    const zkutil::ZooKeeperPtr & zookeeper, const String & dir, const String & dir_node, std::vector<std::pair<String, bool>> & out)
{
    Strings children;
    if (auto code = zookeeper->tryGetChildren(dir_node, children); code == Coordination::Error::ZNONODE)
        return;
    else if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, dir_node);
    /// A `blobs.list` part: its files and directories as the paths of the disk (they have no nodes of their own).
    if (std::ranges::find(children, String(KeeperBlobsList::NODE_NAME)) != children.end())
    {
        String data;
        if (zookeeper->tryGet(joinKeeperPath(dir_node, String(KeeperBlobsList::NODE_NAME)), data))
        {
            const auto entries = KeeperBlobsList::decode(data);
            /// Reverse order: what is under a directory sorts after it.
            for (const auto & [relative, entry] : std::views::reverse(entries))
                out.emplace_back(fs::path(dir) / relative, entry.is_directory);
            return;
        }
    }
    Strings nodes;
    nodes.reserve(children.size());
    for (const auto & child : children)
    {
        if (isServiceNode(child))
            continue;
        nodes.push_back(joinKeeperPath(dir_node, child));
    }
    if (nodes.empty())
        return;
    /// Read in pieces that fit into one request of this client (a wide part has thousands of files): the page size of the
    /// multi-read, also bounded by the request size limit.
    const size_t piece = multiReadBatch(*zookeeper, nodes.size(), dir_node.size() + 64);
    std::vector<bool> exists(nodes.size(), false);
    std::vector<bool> empty(nodes.size(), false);
    for (size_t begin = 0; begin < nodes.size(); begin += piece)
    {
        const size_t end = std::min(nodes.size(), begin + piece);
        auto values = zookeeper->tryGet(Strings(nodes.begin() + begin, nodes.begin() + end));
        for (size_t i = begin; i < end; ++i)
        {
            const auto error = values[i - begin].error;
            if (error != Coordination::Error::ZOK && error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(error, nodes[i]);
            exists[i] = error == Coordination::Error::ZOK;
            empty[i] = exists[i] && values[i - begin].data.empty();
        }
    }
    for (size_t i = 0; i < nodes.size(); ++i)
    {
        if (!exists[i])
            continue;   /// Gone meanwhile.
        const String child_name = fs::path(nodes[i]).filename();
        const String path = fs::path(dir) / child_name;
        const bool is_directory = empty[i];
        if (is_directory)
            listSubtreePostOrderImpl(zookeeper, path, nodes[i], out);
        out.emplace_back(path, is_directory);
    }
}
}

void MetadataStorageFromKeeper::listSubtreePostOrder(const String & path, std::vector<std::pair<String, bool>> & out) const
{
    auto zookeeper = getZooKeeper();
    listSubtreePostOrderImpl(zookeeper, path, keeperPath(path), out);
}

const String * MetadataStorageFromKeeper::findFileOverride(const String & path) const
{
    auto storage_it = thread_local_file_overrides.find(this);
    if (storage_it == thread_local_file_overrides.end())
        return nullptr;
    auto it = storage_it->second.find(keeperPath(path));
    return it == storage_it->second.end() ? nullptr : &it->second;
}

MetadataStorageFromKeeper::ScopedFileContentOverrides::ScopedFileContentOverrides(
    const MetadataStorageFromKeeper & storage_, std::map<String, String> overrides_)
    : storage(&storage_)
{
    auto & target = thread_local_file_overrides[storage];
    for (auto & [path, content] : overrides_)
        target[storage->keeperPath(path)] = std::move(content);
}

MetadataStorageFromKeeper::ScopedFileContentOverrides::~ScopedFileContentOverrides()
{
    thread_local_file_overrides.erase(storage);
}

bool MetadataStorageFromKeeper::getCachedFileSize(const std::string & path, size_t & size) const
{
    const String keeper_path = keeperPath(path);
    auto node = cache.getNode(keeper_path);
    if (!node || !node->data)
    {
        /// A file of a cached `blobs.list` part.
        try
        {
            String relative;
            auto view = findCachedBlobsList(keeper_path, relative);
            if (!view)
                return false;
            auto record = view->readRecord(relative, path);
            if (!record)
                return false;
            size = record->objects.empty() ? record->inline_data.size() : getTotalSize(record->objects);
            return true;
        }
        catch (...)
        {
            return false;
        }
    }
    if (node->data->empty() || fs::path(keeper_path).filename() == KeeperBlobsList::NODE_NAME)
        return false;
    String data = *node->data;
    if (isLink(data))
    {
        auto link = cache.getNode(blob_manager.linkPath(data.substr(LINK_PREFIX.size())));
        if (!link || !link->data)
            return false;
        data = *link->data;
    }
    try
    {
        DiskObjectStorageMetadata record(compatible_key_prefix, path);
        record.deserializeFromString(data);
        size = record.inline_data.size();
        for (const auto & object : record.objects)
            size += object.bytes_size;
        return true;
    }
    catch (...)
    {
        return false;
    }
}

MetadataStorageFromKeeperCache::Node MetadataStorageFromKeeper::readNode(const String & keeper_path) const
{
    if (auto cached = cache.getNode(keeper_path))
    {
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperCacheHit);
        return *cached;
    }
    ProfileEvents::increment(ProfileEvents::MetadataFromKeeperCacheMiss);

    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::readNode");
    const UInt64 generation = cache.generation();
    MetadataStorageFromKeeperCache::Node node;
    String data;
    {
        KeeperRequestCounter request_counter;
        if (getZooKeeper()->tryGet(keeper_path, data, &node.stat))
            node.data = std::move(data);
    }
    cache.putNode(keeper_path, node, generation);
    return node;
}

Strings MetadataStorageFromKeeper::readChildren(const String & keeper_path) const
{
    if (auto cached = cache.getChildren(keeper_path))
    {
        ProfileEvents::increment(ProfileEvents::MetadataFromKeeperCacheHit);
        return *cached;
    }
    ProfileEvents::increment(ProfileEvents::MetadataFromKeeperCacheMiss);

    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::readChildren");
    const UInt64 generation = cache.generation();
    Strings children;
    const auto code = [&]
    {
        KeeperRequestCounter request_counter;
        return getZooKeeper()->tryGetChildren(keeper_path, children);
    }();
    if (code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, keeper_path);

    if (keeper_path == root)
        eraseServiceNodes(children);
    cache.putChildren(keeper_path, children, generation);
    return children;
}

DiskObjectStorageMetadataPtr MetadataStorageFromKeeper::parseRecord(const String & path, const String & data) const
{
    auto record = std::make_unique<DiskObjectStorageMetadata>(compatible_key_prefix, path);
    record->deserializeFromString(data);
    return record;
}

DiskObjectStorageMetadataPtr MetadataStorageFromKeeper::readRecord(const String & path) const
{
    if (const String * override_content = findFileOverride(path))
    {
        auto record = std::make_unique<DiskObjectStorageMetadata>(compatible_key_prefix, path);
        record->inline_data = *override_content;
        record->ref_count = 1;
        return record;
    }
    auto resolved = resolvePath(path);
    if (resolved.view)
    {
        if (auto record = resolved.view->readRecord(resolved.relative, path))
            return record;
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist on disk {}", path, name);
    }
    const auto & node = resolved.node;
    if (!node.data || node.data->empty())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist on disk {}", path, name);

    if (!isLink(*node.data))
        return parseRecord(path, *node.data);

    auto link = readNode(blob_manager.linkPath(node.data->substr(LINK_PREFIX.size())));
    if (!link.data)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} on disk {} refers to a missing link record {}", path, name, *node.data);
    return parseRecord(path, *link.data);
}

bool MetadataStorageFromKeeper::existsFile(const std::string & path) const
{
    if (findFileOverride(path))
        return true;
    auto resolved = resolvePath(path);
    if (resolved.view)
        return resolved.view->existsFile(resolved.relative);
    return resolved.node.data && !resolved.node.data->empty();
}

bool MetadataStorageFromKeeper::existsDirectory(const std::string & path) const
{
    auto resolved = resolvePath(path);
    if (resolved.view)
        return resolved.view->existsDirectory(resolved.relative);
    return resolved.node.data && resolved.node.data->empty();
}

bool MetadataStorageFromKeeper::existsFileOrDirectory(const std::string & path) const
{
    auto resolved = resolvePath(path);
    if (resolved.view)
        return resolved.view->existsDirectory(resolved.relative) || resolved.view->existsFile(resolved.relative);
    return resolved.node.data.has_value();
}

uint64_t MetadataStorageFromKeeper::getFileSize(const std::string & path) const
{
    if (const String * override_content = findFileOverride(path))
        return override_content->size();
    auto record = readRecord(path);
    return record->objects.empty() ? record->inline_data.size() : getTotalSize(record->objects);
}

Poco::Timestamp MetadataStorageFromKeeper::getLastModified(const std::string & path) const
{
    auto resolved = resolvePath(path);
    if (resolved.view && !resolved.relative.empty())
    {
        /// A file of a `blobs.list` part changes with its node.
        if (!resolved.view->existsFile(resolved.relative) && !resolved.view->existsDirectory(resolved.relative))
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Path {} does not exist on disk {}", path, name);
        return Poco::Timestamp(resolved.list_stat.mtime * 1000);
    }
    if (!resolved.node.data)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Path {} does not exist on disk {}", path, name);
    return Poco::Timestamp(resolved.node.stat.mtime * 1000);
}

time_t MetadataStorageFromKeeper::getLastChanged(const std::string & path) const
{
    return getLastModified(path).epochTime();
}

std::vector<std::string> MetadataStorageFromKeeper::listDirectory(const std::string & path) const
{
    return listChildren(path);
}

DirectoryIteratorPtr MetadataStorageFromKeeper::iterateDirectory(const std::string & path) const
{
    std::vector<fs::path> paths;
    for (const auto & child : listChildren(path))
        paths.emplace_back(fs::path(path) / child);
    return std::make_unique<StaticDirectoryIterator>(std::move(paths));
}

bool MetadataStorageFromKeeper::isDirectoryEmpty(const std::string & path) const
{
    return listChildren(path).empty();
}

uint32_t MetadataStorageFromKeeper::getHardlinkCount(const std::string & path) const
{
    auto resolved = resolvePath(path);
    if (!resolved.view)
        return readRecord(path)->ref_count;

    /// A file of a `blobs.list` part: the other parts that hold its object (refcount n - 1, no counter: 0) [inferred], as
    /// MetadataStorageFromMemory counts shares in `ref_count`.
    auto record = resolved.view->readRecord(resolved.relative, path);
    if (!record)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist on disk {}", path, name);
    if (record->objects.empty())
        return 0;
    auto counter = readNode(blob_manager.refcountPath(record->objects.front().remote_path));
    if (!counter.data)
        return 0;
    return static_cast<uint32_t>(std::max<Int64>(parse<Int64>(*counter.data) - 1, 0));
}

std::string MetadataStorageFromKeeper::readFileToString(const std::string & path) const
{
    return readRecord(path)->serializeToString();
}

std::string MetadataStorageFromKeeper::readInlineDataToString(const std::string & path) const
{
    if (const String * override_content = findFileOverride(path))
        return *override_content;
    return readRecord(path)->inline_data;
}

std::unordered_map<std::string, std::string> MetadataStorageFromKeeper::getSerializedMetadata(const std::vector<String> & file_paths) const
{
    std::unordered_map<std::string, std::string> result;
    for (const auto & path : file_paths)
    {
        auto record = readRecord(path);
        record->ref_count = 0;
        result[path] = record->serializeToString();
    }
    return result;
}

StoredObjects MetadataStorageFromKeeper::getStorageObjects(const std::string & path) const
{
    if (findFileOverride(path))
        return {};
    return readRecord(path)->objects;
}

MetadataTransactionPtr MetadataStorageFromKeeper::createTransaction()
{
    return std::make_shared<MetadataStorageFromKeeperTransaction>(*this);
}

IMetadataStorage::BlobsToRemove MetadataStorageFromKeeper::getBlobsToRemove(const ClusterConfigurationPtr & cluster, int64_t max_count)
{
    /// Objects are written to every enabled location (DiskObjectStorageTransaction); remove them from every configured one, and
    /// BlobKillerThread records the removal only when all of them succeeded.
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::getBlobsToRemove");
    LocationSet locations;
    for (const auto & [location, _] : cluster->getConfiguration())
        locations.insert(location);
    return blob_manager.getBlobsToRemove(*getZooKeeper(), locations, max_count, deleted_objects_delay_sec);
}

int64_t MetadataStorageFromKeeper::recordAsRemoved(const StoredObjects & blobs)
{
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::recordAsRemoved");
    const int64_t recorded = blob_manager.recordAsRemoved(*getZooKeeper(), blobs);
    ProfileEvents::increment(ProfileEvents::MetadataFromKeeperBackgroundCleanupObjects, recorded);
    return recorded;
}

bool MetadataStorageFromKeeper::hasPendingRemovalBlobs(const StoredObjects & blobs) const
{
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::hasPendingRemovalBlobs");
    return blob_manager.hasPendingRemovalBlobs(*getZooKeeper(), blobs, deleted_objects_delay_sec);
}

int64_t MetadataStorageFromKeeper::getDeadBlobsQueueEstimate()
{
    /// BlobKillerThread::run() calls it outside of any try block; asynchronous metrics call it too.
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::getDeadBlobsQueueEstimate");
    try
    {
        return blob_manager.getDeadBlobsQueueEstimate(*getZooKeeper());
    }
    catch (...)
    {
        tryLogCurrentException(log);
        return 0;
    }
}

void MetadataStorageFromKeeper::refresh(UInt64 not_sooner_than_milliseconds)
{
    cache.refresh(not_sooner_than_milliseconds);
}

void MetadataStorageFromKeeper::updateCache(
    const std::vector<std::string> & paths, bool recursive, bool enforce_fresh, std::string * serialized_cache_update_description)
{
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeper::updateCache");
    ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::MetadataFromKeeperCacheUpdateMicroseconds);
    auto zookeeper = getZooKeeper();
    if (enforce_fresh)
        zookeeper->sync(root);

    MetadataStorageFromKeeperCache::Nodes loaded;
    /// Taken once for a path: whatever is invalidated during its load is not filled again by it.
    UInt64 generation = 0;

    /// One request for many nodes; returns the nodes in the order of the paths.
    auto load_nodes = [&](const Strings & keeper_paths)
    {
        std::vector<MetadataStorageFromKeeperCache::Node> result;
        result.reserve(keeper_paths.size());
        if (keeper_paths.empty())
            return result;
        const size_t read_batch = multiReadBatch(*zookeeper, keeper_paths.size(), std::ranges::max(keeper_paths, {}, &String::size).size() + 64);
        for (size_t begin = 0; begin < keeper_paths.size(); begin += read_batch)
        {
            Strings batch(keeper_paths.begin() + begin, keeper_paths.begin() + std::min(keeper_paths.size(), begin + read_batch));
            KeeperRequestCounter request_counter(batch.size());
            auto responses = zookeeper->tryGet(batch);
            for (size_t i = 0; i < batch.size(); ++i)
            {
                MetadataStorageFromKeeperCache::Node node;
                if (responses[i].error == Coordination::Error::ZOK)
                {
                    node.data = std::move(responses[i].data);
                    node.stat = responses[i].stat;
                }
                else if (responses[i].error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(responses[i].error, batch[i]);
                cache.putNode(batch[i], node, generation);
                loaded.emplace_back(batch[i], node);
                result.push_back(std::move(node));
            }
        }
        return result;
    };

    /// One level of the tree at a time ("a cache update for one level of directory tree").
    auto load = [&](const String & top_path)
    {
        Strings level{top_path};
        while (!level.empty())
        {
            ProfileEvents::increment(ProfileEvents::MetadataFromKeeperUpdateCacheOneLevel);
            const auto nodes = load_nodes(level);
            Strings links;
            Strings directories;
            for (size_t i = 0; i < level.size(); ++i)
            {
                if (!nodes[i].data)
                    continue;
                if (isLink(*nodes[i].data))
                    links.push_back(blob_manager.linkPath(nodes[i].data->substr(LINK_PREFIX.size())));
                else if (recursive && nodes[i].data->empty())
                    directories.push_back(level[i]);
            }

            /// A hard-linked file keeps its content in the link record, outside the refreshed subtree: forget it first, so a dropped
            /// refill (a concurrent invalidation) leaves no entry and reads go to Keeper, never an old record.
            if (!links.empty())
            {
                cache.eraseNodes(links);
                load_nodes(links);
            }

            level.clear();
            if (directories.empty())
                break;
            const size_t read_batch = multiReadBatch(*zookeeper, directories.size(), std::ranges::max(directories, {}, &String::size).size() + 64);
            for (size_t begin = 0; begin < directories.size(); begin += read_batch)
            {
                Strings batch(directories.begin() + begin, directories.begin() + std::min(directories.size(), begin + read_batch));
                KeeperRequestCounter request_counter(batch.size());
                auto responses = zookeeper->tryGetChildren(batch);
                for (size_t i = 0; i < batch.size(); ++i)
                {
                    if (responses[i].error == Coordination::Error::ZNONODE)
                        continue;
                    if (responses[i].error != Coordination::Error::ZOK)
                        throw zkutil::KeeperException::fromPath(responses[i].error, batch[i]);
                    Strings children = std::move(responses[i].names);
                    if (batch[i] == root)
                        eraseServiceNodes(children);
                    cache.putChildren(batch[i], children, generation);
                    for (const auto & child : children)
                        level.push_back(joinKeeperPath(batch[i], child));
                }
            }
        }
    };

    for (const auto & path : paths)
    {
        const String keeper_path = keeperPath(path);
        /// What the cache has under the path is replaced as a whole: descendants that are gone must not stay.
        cache.invalidateSubtree(keeper_path);
        generation = cache.generation();
        try
        {
            load(keeper_path);
        }
        catch (...)
        {
            /// Half of a tree is not a fresh snapshot.
            cache.invalidateSubtree(keeper_path);
            throw;
        }
    }

    if (serialized_cache_update_description)
        *serialized_cache_update_description = MetadataStorageFromKeeperCache::serialize(loaded);
    tryUnblockCacheHints(zookeeper);
}

void MetadataStorageFromKeeper::tryUnblockCacheHints(const zkutil::ZooKeeperPtr & zookeeper)
{
    const auto block = cache.getHintsBlock();
    if (!block)
        return;
    try
    {
        /// The load of one path says nothing about the others. But everything whose invalidation is forgotten was changed before the
        /// block, and this answer of Keeper comes after it (the sync: also after the changes made by other sessions of this server). So
        /// what is created with a bigger zxid was not there yet when the forgotten changes were made.
        zookeeper->sync(root);
        zookeeper->exists(root);
        cache.unblockHints(*block, zookeeper->getLastZXIDSeen());
    }
    catch (...)
    {
        logCurrentExceptionNoThrow(log, "Cannot accept the metadata cache hints again, the next update of the cache will try it");
    }
}

void MetadataStorageFromKeeper::updateCacheFromSerializedDescription(const std::string & serialized_cache_update_description)
{
    MetadataStorageFromKeeperCache::Nodes nodes;
    MetadataStorageFromKeeperCache::Children children;
    try
    {
        MetadataStorageFromKeeperCache::deserializeDescription(serialized_cache_update_description, nodes, children);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Ignoring a broken metadata cache update");
        return;
    }

    /// Step 11 metadata hint: only nodes of this disk, only monotonically newer instances, never over an invalidation
    /// (deleted / replaced) and never after a lost session until a fresh Keeper load. A rejected hint simply leaves the
    /// entry missing, so the read falls back to Keeper.
    const UInt64 generation = cache.generation();
    const String prefix = root + "/";
    for (const auto & [keeper_path, node] : nodes)
    {
        if (keeper_path != root && !keeper_path.starts_with(prefix))
            continue;
        cache.putNodeFromHint(keeper_path, node, generation);
    }
    for (const auto & [dir_path, names] : children)
    {
        if (dir_path != root && !dir_path.starts_with(prefix))
            continue;
        cache.putChildrenFromHint(dir_path, names, generation);
    }
}

bool MetadataStorageFromKeeper::applyCacheHint(
    const std::string & serialized_cache_update_description, const std::string & path, int64_t directory_czxid)
{
    MetadataStorageFromKeeperCache::Nodes nodes;
    MetadataStorageFromKeeperCache::Children children;
    try
    {
        MetadataStorageFromKeeperCache::deserializeDescription(serialized_cache_update_description, nodes, children);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Ignoring a broken metadata cache hint");
        return false;
    }
    return cache.installSubtreeFromHint(keeperPath(path), directory_czxid, nodes, children);
}

bool MetadataStorageFromKeeper::exportCacheSubtree(
    const std::string & path, int64_t directory_czxid, std::string & serialized_cache_update_description) const
{
    MetadataStorageFromKeeperCache::Nodes nodes;
    MetadataStorageFromKeeperCache::Children children;
    if (!cache.exportSubtree(keeperPath(path), directory_czxid, nodes, children))
        return false;
    serialized_cache_update_description = MetadataStorageFromKeeperCache::serializeDescription(nodes, children);
    return true;
}

void MetadataStorageFromKeeper::invalidateCacheSubtree(const std::string & path)
{
    const String keeper_path = keeperPath(path);
    cache.invalidateSubtree(keeper_path);
    /// The `blobs.list` part the path is in (one or two levels up) holds the path too.
    invalidateBlobsListsAbove(keeper_path);
    const String prefix = keeper_path + "/";
    std::lock_guard lock(parsed_blobs_lists_mutex);
    std::erase_if(parsed_blobs_lists, [&](const auto & entry) { return entry.first.starts_with(prefix); });
}

void MetadataStorageFromKeeper::invalidateBlobsListsAbove(const String & keeper_path)
{
    /// The node of the path itself (a part directory) and of its parent and grandparent (a file or projection directory).
    Strings lists;
    String current = keeper_path;
    for (size_t level = 0; level < 3 && current.size() > root.size(); ++level)
    {
        lists.push_back(joinKeeperPath(current, String(KeeperBlobsList::NODE_NAME)));
        current = fs::path(current).parent_path();
    }
    for (const auto & list : lists)
        cache.invalidate(list);
    std::lock_guard lock(parsed_blobs_lists_mutex);
    for (const auto & list : lists)
        parsed_blobs_lists.erase(list);
}

void MetadataStorageFromKeeper::blockCacheHints()
{
    cache.blockHints();
}

void MetadataStorageFromKeeper::invalidateCache(const std::string & path)
{
    const String keeper_path = keeperPath(path);
    cache.invalidate(keeper_path);
    invalidateBlobsListsAbove(keeper_path);
}

void MetadataStorageFromKeeper::dropCache()
{
    cache.drop();
    std::lock_guard lock(parsed_blobs_lists_mutex);
    parsed_blobs_lists.clear();
}


MetadataStorageFromKeeperTransaction::MetadataStorageFromKeeperTransaction(MetadataStorageFromKeeper & storage_)
    : storage(storage_)
{
}

MetadataStorageFromKeeperTransaction::~MetadataStorageFromKeeperTransaction()
{
    /// Copies of a commit that is known not to have happened (or was never sent) are not referenced by anything.
    if (!keep_copied_objects)
        dropCopiedObjects();
    /// Whatever happened, this process is no longer waiting for the record (it is removed by a commit, aborted or left
    /// prepared for the reclaimer). Forget it so the background cleanup does not hold it back as in flight.
    storage.forgetInFlightCopyRecord(copy_record_path);
}

String MetadataStorageFromKeeperTransaction::listNodePath(const String & part_keeper_path)
{
    return joinKeeperPath(part_keeper_path, String(KeeperBlobsList::NODE_NAME));
}

void MetadataStorageFromKeeperTransaction::expandBlobsList(
    const String & part_keeper_path, const Coordination::Stat & list_stat, const String & list_data)
{
    nodes.at(part_keeper_path).blobs_part = true;
    auto & list = nodes[listNodePath(part_keeper_path)];
    list.base_stat = list_stat;
    list.base_data = list_data;
    list.data = list_data;
    list.blobs_list_node = true;
    for (const auto & [relative, entry] : KeeperBlobsList::decode(list_data))
    {
        auto & node = nodes[joinKeeperPath(part_keeper_path, relative)];
        node.part = part_keeper_path;
        node.data = entry.is_directory ? String{} : entry.record;
        node.base_data = *node.data;
    }
}

void MetadataStorageFromKeeperTransaction::makeBlobsListPart(const String & keeper_path)
{
    nodes.at(keeper_path).blobs_part = true;
    /// The node may be staged already (an older part at the same path removed in this transaction): it is rewritten then.
    stageNew(listNodePath(keeper_path)).blobs_list_node = true;
}

StoredObjects MetadataStorageFromKeeperTransaction::copyObjects(const StoredObjects & objects, const String & path_from, const String & path_to)
{
    if (objects.empty())
        return {};
    auto object_storage = storage.objectStorageForCopy(path_from, path_to);
    if (!object_storage)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Hard link {} -> {} on disk {} is between a blobs.list part and a plain file: its objects must be copied, and no "
            "SharedMergeTree table registered the object storage for these paths", path_from, path_to, storage.name);
    if (copied_objects_storage && copied_objects_storage != object_storage)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Copies of one transaction on disk {} go to two object storages", storage.name);
    copied_objects_storage = object_storage;

    /// The keys are generated and registered in the pending copy record before the S3 copies: if the process dies during the
    /// copy, the keys are already tracked. A failure to write the record must not copy anything (the caller aborts the
    /// transaction, and the record of the previous round is cleaned up by dropCopiedObjects()).
    StoredObjects copies;
    copies.reserve(objects.size());
    for (const auto & object : objects)
        copies.emplace_back(storage.key_generator->generate().serialize(), path_to, object.bytes_size);

    StoredObjects record_objects = copied_objects;
    record_objects.insert(record_objects.end(), copies.begin(), copies.end());
    writePendingCopyRecord(record_objects);

    for (size_t i = 0; i < copies.size(); ++i)
    {
        /// Registered before the copy: a copy that fails half way is removed as well.
        copied_objects.push_back(copies[i]);
        written_objects.insert(copies[i].remote_path);
        object_storage->copyObject(objects[i], copies[i], storage.global_context->getReadSettings(), storage.global_context->getWriteSettings());
    }
    return copies;
}

void MetadataStorageFromKeeperTransaction::writePendingCopyRecord(const StoredObjects & record_objects)
{
    auto zk = storage.getZooKeeper();

    if (copy_record_path.empty())
    {
        const String record_id = toString(UUIDHelpers::generateV4());
        const String path = joinKeeperPath(storage.pendingCopiesPath(), record_id);
        const String data = serializePendingCopyRecord(String(PendingCopyRecord::STATE_PREPARED), record_id, record_objects);
        /// In flight before the node exists: the background reclaimer must never see our fresh record out of the set.
        storage.addInFlightCopyRecord(path);
        try
        {
            zk->create(path, data, zkutil::CreateMode::Persistent);
            /// The version is 0 after a create; the czxid is what the commit multi and the reclaimer check.
            if (!zk->exists(path, &copy_record_stat))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The pending copy record {} disappeared right after its creation", path);
        }
        catch (...)
        {
            /// No copy is made. If the create did happen (an unknown outcome), the record lists keys that were never copied:
            /// the reclaimer takes it after the safe age, and removing objects that do not exist is harmless.
            storage.forgetInFlightCopyRecord(path);
            throw;
        }
        copy_record_path = path;
        return;
    }

    const String record_id = fs::path(copy_record_path).filename();
    const String data = serializePendingCopyRecord(String(PendingCopyRecord::STATE_PREPARED), record_id, record_objects);
    /// CAS on the version of the last write: a record changed under us (a reclaimer won) fails the update and no copy is made.
    zk->set(copy_record_path, data, copy_record_stat.version, &copy_record_stat);
}

void MetadataStorageFromKeeperTransaction::dropCopiedObjects() noexcept
{
    if (copied_objects.empty() && copy_record_path.empty())
        return;

    /// The record must go from `prepared` to `aborted` (its terminal state) before the S3 copies may be removed: only then can
    /// a commit multi that was already in flight no longer publish the objects. The CAS on the record instance this
    /// transaction wrote (czxid) and on the version just read is the proof of ownership.
    ///
    /// Three outcomes, kept apart:
    ///   Won      - our abort is in Keeper. The objects to remove are the ones the record lists (read under the CAS), not the
    ///              in-memory list: the record is the complete set by construction (written before every copy).
    ///   Terminal - the record is known consumed: no node (a commit or a reclaimer removed it), or another instance. The
    ///              objects belong to whoever consumed it; this path gives up its responsibility.
    ///   Unknown  - Keeper could not be read, the abort reply was lost and cannot be read back, or the record cannot be
    ///              parsed. Nothing is removed and the record is left as it is: a prepared record is reclaimed after the safe
    ///              age, an aborted one at once, both by the CAS of the reclaimer (a commit that already won removed it).
    enum class Abort : uint8_t { Won, Terminal, Unknown };
    Abort abort = Abort::Unknown;
    StoredObjects record_objects;
    Coordination::Stat aborted_stat;

    if (copy_record_path.empty())
    {
        /// Copies without a record cannot happen (the record is written before the first copy); never remove objects then.
        abort = Abort::Unknown;
    }
    else
    {
        try
        {
            auto zk = storage.getZooKeeper();
            /// Reads the record; Terminal if it is gone or is another instance, nullopt (with the record) otherwise.
            auto read_record = [&](String & data, Coordination::Stat & stat) -> std::optional<Abort>
            {
                if (!zk->tryGet(copy_record_path, data, &stat))
                    return Abort::Terminal;
                if (stat.czxid != copy_record_stat.czxid)
                    return Abort::Terminal;
                return std::nullopt;
            };

            String data;
            Coordination::Stat stat;
            if (auto known = read_record(data, stat))
            {
                abort = *known;
            }
            else
            {
                auto record = parsePendingCopyRecord(data);
                if (record.state == PendingCopyRecord::STATE_ABORTED)
                {
                    /// Only this transaction aborts its record: an aborted record of ours is our own earlier abort.
                    abort = Abort::Won;
                    record_objects = std::move(record.objects);
                    aborted_stat = stat;
                }
                else
                {
                    const String aborted = serializePendingCopyRecord(
                        String(PendingCopyRecord::STATE_ABORTED), record.record_id, record.objects);
                    Coordination::Requests requests{
                        KeeperBlobManager::makeCheckStat(copy_record_path, stat.version, stat.czxid),
                        zkutil::makeSetRequest(copy_record_path, aborted, -1)};
                    Coordination::Responses responses;
                    const auto code = zk->tryMultiNoThrow(requests, responses);
                    if (code == Coordination::Error::ZOK)
                    {
                        abort = Abort::Won;
                        record_objects = std::move(record.objects);
                        aborted_stat = dynamic_cast<const Coordination::SetResponse &>(*responses.at(1)).stat;
                    }
                    else
                    {
                        /// Refused (a commit or a reclaimer changed the record) or a lost reply: read the record back to
                        /// tell which. A read failure throws and ends as Unknown.
                        zk = storage.getZooKeeper();
                        if (auto known_after = read_record(data, stat))
                        {
                            abort = *known_after;
                        }
                        else
                        {
                            auto after = parsePendingCopyRecord(data);
                            if (after.state == PendingCopyRecord::STATE_ABORTED)
                            {
                                abort = Abort::Won;
                                record_objects = std::move(after.objects);
                                aborted_stat = stat;
                            }
                            /// Still prepared: our abort did not apply; Unknown (the reclaimer decides after the safe age).
                        }
                    }
                }
            }
        }
        catch (...)
        {
            abort = Abort::Unknown;
            logCurrentExceptionNoThrow(storage.log, "Cannot abort the pending copy record of a disk transaction that was not committed");
        }
    }

    if (abort == Abort::Won && !copied_objects_storage && !record_objects.empty())
    {
        /// Cannot happen (the object storage is set before the record is written); keep the aborted record for the reclaimer.
        abort = Abort::Unknown;
    }

    if (abort == Abort::Won)
    {
        bool removed = true;
        if (!record_objects.empty())
        {
            try
            {
                copied_objects_storage->removeObjectsIfExist(record_objects);
            }
            catch (...)
            {
                removed = false;
                logCurrentExceptionNoThrow(storage.log, "Cannot remove the object copies of a disk transaction that was not committed");
            }
        }

        /// Only after every object of the record is removed may the aborted record go, and only the instance we aborted
        /// (version and czxid). A failure keeps it for the reclaimer, which moves the objects into dead (removing them again is
        /// harmless).
        if (removed)
        {
            try
            {
                Coordination::Requests requests{
                    KeeperBlobManager::makeCheckStat(copy_record_path, aborted_stat.version, aborted_stat.czxid),
                    zkutil::makeRemoveRequest(copy_record_path, -1)};
                Coordination::Responses responses;
                const auto code = storage.getZooKeeper()->tryMultiNoThrow(requests, responses);
                if (code == Coordination::Error::ZOK)
                    LOG_INFO(storage.log, "Aborted the pending copy record {}: removed its {} object copies", copy_record_path, record_objects.size());
                else
                    LOG_WARNING(storage.log, "Cannot remove the aborted pending copy record {} ({}), the reclaimer will", copy_record_path, code);
            }
            catch (...)
            {
                logCurrentExceptionNoThrow(storage.log, "Cannot remove the aborted pending copy record, the reclaimer will");
            }
        }
    }
    else if (abort == Abort::Unknown && !copy_record_path.empty())
    {
        try
        {
            LOG_WARNING(storage.log, "The pending copy record {} is left for the reclaimer: its abort outcome is unknown", copy_record_path);
        }
        catch (...) // NOLINT(bugprone-empty-catch): the log line is dropped
        {
        }
    }

    /// Whatever the outcome, this transaction is done with the record: the reclaimer may take it from now on.
    storage.forgetInFlightCopyRecord(copy_record_path);
    copy_record_path.clear();
    copied_objects.clear();
}

MetadataStorageFromKeeperTransaction::StagedNode & MetadataStorageFromKeeperTransaction::stageNew(const String & keeper_path)
{
    return nodes[keeper_path];
}

MetadataStorageFromKeeperTransaction::StagedNode & MetadataStorageFromKeeperTransaction::stage(const String & keeper_path, size_t lookup_up)
{
    if (auto it = nodes.find(keeper_path); it != nodes.end())
        return it->second;

    bool service = false;
    if (keeper_path.size() > storage.root.size() + 1)
    {
        const std::string_view relative = std::string_view(keeper_path).substr(storage.root.size() + 1);
        service = isServiceNode(relative.substr(0, relative.find('/')));
    }
    const String parent_path = keeper_path == storage.root ? String{} : String(fs::path(keeper_path).parent_path());

    /// A path in a `blobs.list` part has no node: the part's node holds it (all its files are staged with the part).
    auto staged_in_part = [&]() -> StagedNode *
    {
        if (parent_path.empty())
            return nullptr;
        auto parent = nodes.find(parent_path);
        if (parent == nodes.end())
            return nullptr;
        if (parent->second.blobs_part || isVirtual(parent->second))
        {
            const String part = parent->second.blobs_part ? parent_path : parent->second.part;
            auto & node = stageNew(keeper_path);
            node.part = part;
            return &node;
        }
        /// Nothing can be under a parent that did not exist in Keeper (for example, a directory created by this transaction).
        if (!parent->second.base_stat)
            return &stageNew(keeper_path);
        return nullptr;
    };
    if (auto * node = staged_in_part())
        return *node;

    /// The `blobs.list` node itself is staged only with its part.
    if (!service && fs::path(keeper_path).filename() == KeeperBlobsList::NODE_NAME && !parent_path.empty())
    {
        stage(parent_path, 0);
        if (auto it = nodes.find(keeper_path); it != nodes.end())
            return it->second;
        if (auto * node = staged_in_part())
            return *node;
    }

    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeperTransaction::stage");
    if (!zookeeper)
        zookeeper = storage.getZooKeeper();

    StagedNode node;
    Coordination::Stat stat;
    String data;
    const bool exists = [&]
    {
        KeeperRequestCounter request_counter;
        return zookeeper->tryGet(keeper_path, data, &stat);
    }();
    if (exists)
    {
        node.base_stat = stat;
        node.base_data = data;
        node.data = std::move(data);
        const bool directory = node.data->empty();
        nodes.emplace(keeper_path, std::move(node));
        if (directory && !service && keeper_path != storage.root)
        {
            Coordination::Stat list_stat;
            String list_data;
            KeeperRequestCounter request_counter;
            if (zookeeper->tryGet(listNodePath(keeper_path), list_data, &list_stat))
                expandBlobsList(keeper_path, list_stat, list_data);
        }
        return nodes.at(keeper_path);
    }

    /// No node: it may be in a `blobs.list` part one or two levels up (the part directory, a projection directory).
    if (lookup_up > 0 && !service && !parent_path.empty() && parent_path.size() > storage.root.size() && !nodes.contains(parent_path))
    {
        stage(parent_path, lookup_up - 1);
        if (auto it = nodes.find(keeper_path); it != nodes.end())
            return it->second;
        if (auto * in_part = staged_in_part())
            return *in_part;
    }
    return nodes.emplace(keeper_path, std::move(node)).first->second;
}

MetadataStorageFromKeeperTransaction::StagedNode & MetadataStorageFromKeeperTransaction::stageFile(const String & path)
{
    auto & node = stage(storage.keeperPath(path));
    if (!isFile(node))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist on disk {}", path, storage.name);
    return node;
}

void MetadataStorageFromKeeperTransaction::requireParentDirectory(const String & keeper_path, const String & path)
{
    if (keeper_path == storage.root)
        return;
    auto & parent = stage(fs::path(keeper_path).parent_path());
    if (!isDirectory(parent))
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Parent directory of {} does not exist on disk {}", path, storage.name);
    if (parent.base_stat)
        parent.parent_of_new = true;
}

Strings MetadataStorageFromKeeperTransaction::stagedChildren(const String & keeper_path)
{
    const auto & dir = stage(keeper_path);
    if (!isDirectory(dir))
        return {};

    std::set<String> names;
    /// A `blobs.list` part has all its files staged; its only Keeper child is the `blobs.list` node.
    if (dir.base_stat && !dir.blobs_part)
    {
        auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeperTransaction::stagedChildren");
        if (!zookeeper)
            zookeeper = storage.getZooKeeper();

        Strings children;
        const auto code = [&]
        {
            KeeperRequestCounter request_counter;
            return zookeeper->tryGetChildren(keeper_path, children);
        }();
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(code, keeper_path);
        if (keeper_path == storage.root)
            eraseServiceNodes(children);

        /// Read the children not staged yet in batches.
        Strings to_read;
        for (const auto & child : children)
            if (String child_path = joinKeeperPath(keeper_path, child); !nodes.contains(child_path))
                to_read.push_back(std::move(child_path));

        const size_t read_batch = multiReadBatch(*zookeeper, to_read.size(), keeper_path.size() + 64);
        for (size_t begin = 0; begin < to_read.size(); begin += read_batch)
        {
            Strings batch(to_read.begin() + begin, to_read.begin() + std::min(to_read.size(), begin + read_batch));
            auto responses = [&]
            {
                KeeperRequestCounter request_counter(batch.size());
                return zookeeper->tryGet(batch);
            }();
            for (size_t i = 0; i < batch.size(); ++i)
            {
                StagedNode node;
                if (responses[i].error == Coordination::Error::ZOK)
                {
                    node.base_stat = responses[i].stat;
                    node.base_data = responses[i].data;
                    node.data = responses[i].data;
                }
                nodes.emplace(batch[i], std::move(node));
            }

            /// A child directory may be a `blobs.list` part.
            Strings lists;
            if (keeper_path.size() >= storage.root.size())
                for (const auto & child_path : batch)
                    if (const auto & child = nodes.at(child_path); child.base_stat && isDirectory(child) && !child.blobs_part
                        && !(keeper_path == storage.root))
                        lists.push_back(listNodePath(child_path));
            if (!lists.empty())
            {
                KeeperRequestCounter request_counter(lists.size());
                auto list_responses = zookeeper->tryGet(lists);
                for (size_t i = 0; i < lists.size(); ++i)
                    if (list_responses[i].error == Coordination::Error::ZOK)
                        expandBlobsList(String(fs::path(lists[i]).parent_path()), list_responses[i].stat, list_responses[i].data);
            }
        }
        names.insert(children.begin(), children.end());
    }

    /// The staged nodes one level below override what Keeper has.
    const String prefix = keeper_path + "/";
    for (auto it = nodes.lower_bound(prefix); it != nodes.end() && it->first.starts_with(prefix); ++it)
    {
        String name = it->first.substr(prefix.size());
        if (name.empty() || name.contains('/') || it->second.blobs_list_node)
            continue;
        if (it->second.data)
            names.insert(std::move(name));
        else
            names.erase(name);
    }
    return {names.begin(), names.end()};
}

Strings MetadataStorageFromKeeperTransaction::stagedSubtree(const String & keeper_path)
{
    Strings result;
    for (const auto & child : stagedChildren(keeper_path))
    {
        String child_path = joinKeeperPath(keeper_path, child);
        result.push_back(child_path);
        if (isDirectory(stage(child_path)))
            std::ranges::move(stagedSubtree(child_path), std::back_inserter(result));
    }
    return result;
}

MetadataStorageFromKeeperTransaction::StagedNode & MetadataStorageFromKeeperTransaction::recordHolder(StagedNode & file)
{
    if (!MetadataStorageFromKeeper::isLink(*file.data))
        return file;

    /// The file must still refer to the same link when the multi runs.
    file.depended_on = true;
    return stage(storage.blob_manager.linkPath(file.data->substr(MetadataStorageFromKeeper::LINK_PREFIX.size())));
}

DiskObjectStorageMetadata MetadataStorageFromKeeperTransaction::readStagedRecord(const String & path, const StagedNode & holder) const
{
    if (!holder.data)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "The record of file {} does not exist on disk {}", path, storage.name);
    DiskObjectStorageMetadata record(storage.compatible_key_prefix, path);
    record.deserializeFromString(*holder.data);
    return record;
}

void MetadataStorageFromKeeperTransaction::releaseFile(const String & path, StagedNode & file, bool should_remove_objects)
{
    if (isVirtual(file))
    {
        /// The owners of the objects of a `blobs.list` file are counted when the transaction is finalized.
        if (!should_remove_objects)
            for (const auto & object : readStagedRecord(path, file).objects)
                kept_objects.insert(object.remote_path);
        file.data.reset();
        return;
    }

    auto & holder = recordHolder(file);
    auto record = readStagedRecord(path, holder);

    if (&holder != &file && record.ref_count > 0)
    {
        /// Other paths still refer to the link record: it keeps the objects.
        record.ref_count -= 1;
        holder.data = record.serializeToString();
    }
    else
    {
        /// The last owner of the objects goes.
        if (&holder != &file)
            holder.data.reset();
        if (should_remove_objects)
            objects_to_remove.append_range(record.objects);
    }

    file.data.reset();
}

void MetadataStorageFromKeeperTransaction::rewriteRecord(const String & path, const std::function<void(DiskObjectStorageMetadata &)> & change)
{
    const String keeper_path = storage.keeperPath(path);
    auto & file = stage(keeper_path);
    if (isDirectory(file))
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Path {} on disk {} is a directory", path, storage.name);

    if (!file.data)
    {
        requireParentDirectory(keeper_path, path);
        DiskObjectStorageMetadata record(storage.compatible_key_prefix, path);
        change(record);
        file.data = record.serializeToString();
        return;
    }

    auto & holder = recordHolder(file);
    auto record = readStagedRecord(path, holder);
    change(record);
    holder.data = record.serializeToString();
}

void MetadataStorageFromKeeperTransaction::createMetadataFile(const std::string & path, const StoredObjects & objects)
{
    fiu_do_on(FailPoints::meta_in_keeper_create_metadata_failure,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in createMetadataFile");
    });
    recordOperation([this, path, objects] { createMetadataFile(path, objects); });
    stageWrite(path);
    has_new_objects |= !objects.empty();
    for (const auto & object : objects)
        written_objects.insert(object.remote_path);
    /// A `blobs.list` file: what it drops is counted when the transaction is finalized.
    const bool in_blobs_list = isVirtual(stage(storage.keeperPath(path)));
    if (in_blobs_list)
        for (const auto & object : objects)
            new_blobs_list_objects.emplace(object.remote_path, object);
    rewriteRecord(path, [&](DiskObjectStorageMetadata & record)
    {
        auto dropped = std::exchange(record.objects, objects);
        if (!in_blobs_list)
            objects_to_remove.append_range(dropped);
        record.inline_data.clear();
    });
}

void MetadataStorageFromKeeperTransaction::writeInlineDataToFile(const std::string & path, const std::string & data)
{
    recordOperation([this, path, data] { writeInlineDataToFile(path, data); });
    stageWrite(path);
    const bool in_blobs_list = isVirtual(stage(storage.keeperPath(path)));
    rewriteRecord(path, [&](DiskObjectStorageMetadata & record)
    {
        auto dropped = std::exchange(record.objects, {});
        if (!in_blobs_list)
            objects_to_remove.append_range(dropped);
        record.inline_data = data;
    });
}

void MetadataStorageFromKeeperTransaction::setReadOnly(const std::string & path)
{
    recordOperation([this, path] { setReadOnly(path); });
    stageWrite(path);
    auto & file = stageFile(path);
    /// Already read-only: nothing to rewrite (FREEZE sets it file by file; a second FREEZE must not conflict on it).
    if (readStagedRecord(path, recordHolder(file)).read_only)
        return;
    rewriteRecord(path, [](DiskObjectStorageMetadata & record) { record.read_only = true; });
}

void MetadataStorageFromKeeperTransaction::setLastModified(const std::string & path, const Poco::Timestamp & /* timestamp */)
{
    /// Keeper keeps its own mtime: rewriting the node moves it to the commit time. A node created or moved by this transaction
    /// gets the commit time anyway, so the rewrite folds into its Create.
    recordOperation([this, path] { setLastModified(path, {}); });
    stageWrite(path);
    auto & node = stage(storage.keeperPath(path));
    if (!node.data)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Path {} does not exist on disk {}", path, storage.name);
    /// A file of a `blobs.list` part has the mtime of the part's node.
    if (isVirtual(node))
        nodes.at(listNodePath(node.part)).touched = true;
    else
        node.touched = true;
}

void MetadataStorageFromKeeperTransaction::unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects)
{
    recordOperation([this, path, if_exists, should_remove_objects] { unlinkFile(path, if_exists, should_remove_objects); });
    auto & file = stage(storage.keeperPath(path));
    if (!isFile(file))
    {
        if (if_exists)
            return;
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Can't unlink file {} on disk {}", path, storage.name);
    }
    releaseFile(path, file, should_remove_objects);
}

void MetadataStorageFromKeeperTransaction::createDirectory(const std::string & path)
{
    recordOperation([this, path] { createDirectory(path); });
    stageWrite(path);
    const String keeper_path = storage.keeperPath(path);
    auto & node = stage(keeper_path);
    if (isDirectory(node))
        return;
    if (isFile(node))
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Path {} on disk {} is a file", path, storage.name);

    requireParentDirectory(keeper_path, path);
    node.data.emplace();
    /// A new part directory of a table that writes `blobs.list` parts (a directory inside a `blobs.list` part is a directory of
    /// that part, never a Keeper node).
    if (!isVirtual(node) && storage.isNewBlobsListPart(path))
        makeBlobsListPart(keeper_path);
}

void MetadataStorageFromKeeperTransaction::createDirectoryRecursive(const std::string & path)
{
    recordOperation([this, path] { createDirectoryRecursive(path); });
    fs::path current;
    /// The inner createDirectory() calls are one operation (their replay is the re-run of this loop), so they are not
    /// recorded again: the log stays the original operation sequence and a replay re-creates the directories the same way.
    const bool was_replaying = replaying;
    replaying = true;
    try
    {
        for (const auto & part : fs::path(path).lexically_normal())
        {
            if (part.empty() || part == "/" || part == ".")
                continue;
            current /= part;
            createDirectory(current);
        }
    }
    catch (...)
    {
        replaying = was_replaying;
        throw;
    }
    replaying = was_replaying;
}

void MetadataStorageFromKeeperTransaction::removeDirectory(const std::string & path)
{
    recordOperation([this, path] { removeDirectory(path); });
    const String keeper_path = storage.keeperPath(path);
    auto & node = stage(keeper_path);
    if (!isDirectory(node))
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory {} does not exist on disk {}", path, storage.name);
    if (!stagedChildren(keeper_path).empty())
        throw Exception(ErrorCodes::CANNOT_RMDIR, "Directory {} on disk {} is not empty", path, storage.name);
    node.data.reset();
}

void MetadataStorageFromKeeperTransaction::removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects)
{
    recordOperation([this, path, should_remove_objects] { removeRecursive(path, should_remove_objects); });
    const String keeper_path = storage.keeperPath(path);
    auto & node = stage(keeper_path);

    if (isFile(node))
    {
        /// As MetadataStorageFromDisk: the predicate gets the path relative to `path`, here ".".
        releaseFile(path, node, !should_remove_objects || should_remove_objects(fs::path(path).lexically_relative(path)));
        return;
    }
    if (!isDirectory(node))
        return;

    const Strings subtree = stagedSubtree(keeper_path);
    for (const auto & child_path : std::views::reverse(subtree))
    {
        auto & child = nodes.at(child_path);
        if (isFile(child))
        {
            String relative = child_path.substr(keeper_path.size() + 1);
            releaseFile(fs::path(path) / relative, child, !should_remove_objects || should_remove_objects(relative));
        }
        else
            child.data.reset();
    }
    node.data.reset();
}

void MetadataStorageFromKeeperTransaction::createHardLink(const std::string & path_from, const std::string & path_to)
{
    recordOperation([this, path_from, path_to] { createHardLink(path_from, path_to); });
    stageWrite(path_to);
    const String target_path = storage.keeperPath(path_to);
    auto & source = stageFile(path_from);
    auto & target = stage(target_path);
    auto throw_exists = [&]() -> void
    {
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Can't create hard link {}: the path exists on disk {}", path_to, storage.name);
    };
    requireParentDirectory(target_path, path_to);

    if (isVirtual(source) || isVirtual(target))
    {
        if (isVirtual(source) && isVirtual(target))
        {
            /// Between two `blobs.list` parts: the target part shares the objects (refcount, design 4.5). The source part must
            /// still hold them when the multi runs: its node is checked (a change of any of its files changes its version).
            if (source.part == target.part)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Hard link {} -> {} inside one blobs.list part on disk {}: two files of a part cannot share an object",
                    path_from, path_to, storage.name);
            auto record = readStagedRecord(path_from, source);
            record.ref_count = 0;
            String serialized = record.serializeToString();
            if (target.data)
            {
                /// The target already holds this very file with the same objects: two replicas freezing one part under the
                /// same name (the shadow directory is shared) reach the same state; nothing to share or count twice. Both
                /// nodes are still checked by the multi: the source must still hold the objects and the target part must be
                /// the same instance (if either changed meanwhile, the replay decides).
                if (*target.data == serialized)
                {
                    nodes.at(listNodePath(source.part)).depended_on = true;
                    nodes.at(listNodePath(target.part)).depended_on = true;
                    return;
                }
                throw_exists();
            }
            nodes.at(listNodePath(source.part)).depended_on = true;
            target.data = std::move(serialized);
            return;
        }

        if (target.data)
            throw_exists();

        /// Between the two formats nothing is shared (design 4.5): the target gets copies of the objects. The source must still
        /// be the record that was copied when the multi runs.
        auto & holder = isVirtual(source) ? nodes.at(listNodePath(source.part)) : recordHolder(source);
        holder.depended_on = true;
        auto record = readStagedRecord(path_from, isVirtual(source) ? source : holder);
        DiskObjectStorageMetadata copy(storage.compatible_key_prefix, path_to);
        copy.objects = copyObjects(record.objects, path_from, path_to);
        copy.inline_data = record.inline_data;
        copy.read_only = record.read_only;
        has_new_objects |= !copy.objects.empty();
        if (isVirtual(target))
            for (const auto & object : copy.objects)
                new_blobs_list_objects.emplace(object.remote_path, object);
        target.data = copy.serializeToString();
        return;
    }

    if (MetadataStorageFromKeeper::isLink(*source.data))
    {
        if (target.data)
        {
            /// Already linked to the same link record (two replicas cloning / freezing the same part): nothing to count again.
            /// The multi checks the link record and the target node are still the same instances; a changed one fails the
            /// check and the replay re-stages from Keeper.
            if (*target.data == *source.data)
            {
                recordHolder(source).depended_on = true;
                target.depended_on = true;
                return;
            }
            throw_exists();
        }
        auto & link = recordHolder(source);
        auto record = readStagedRecord(path_from, link);
        record.ref_count += 1;
        link.data = record.serializeToString();
        target.data = source.data;
        return;
    }

    if (target.data)
        throw_exists();

    /// The first hard link moves the record of the file into a link record.
    auto record = readStagedRecord(path_from, source);
    record.ref_count = 1;
    const String link_id = toString(UUIDHelpers::generateV4());
    stageNew(storage.blob_manager.linkPath(link_id)).data = record.serializeToString();

    String reference = String(MetadataStorageFromKeeper::LINK_PREFIX) + link_id;
    source.data = reference;
    target.data = std::move(reference);
}

void MetadataStorageFromKeeperTransaction::moveFile(const std::string & path_from, const std::string & path_to)
{
    /// As IDisk::moveFile (DiskLocal: renameNoReplace): an existing target is an error.
    recordOperation([this, path_from, path_to] { moveFile(path_from, path_to); });
    stageWrite(path_from);
    stageWrite(path_to);
    const String target_path = storage.keeperPath(path_to);
    auto & source = stageFile(path_from);
    auto & target = stage(target_path);
    if (target.data)
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Can't move file {} to {}: the target exists on disk {}", path_from, path_to, storage.name);
    requireParentDirectory(target_path, path_to);

    moveRecordAcrossFormats(path_from, source, path_to, target);
    target.data = std::move(source.data);
    source.data.reset();
}

void MetadataStorageFromKeeperTransaction::replaceFile(const std::string & path_from, const std::string & path_to)
{
    /// As IDisk::replaceFile (DiskLocal: rename): an existing target file is replaced.
    recordOperation([this, path_from, path_to] { replaceFile(path_from, path_to); });
    stageWrite(path_from);
    stageWrite(path_to);
    const String target_path = storage.keeperPath(path_to);
    auto & source = stageFile(path_from);
    auto & target = stage(target_path);
    /// Two names of one hard-linked file: as rename() of one inode onto itself, nothing changes.
    if (&source == &target || (isFile(target) && MetadataStorageFromKeeper::isLink(*source.data) && *source.data == *target.data))
        return;
    if (isDirectory(target))
        throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Can't move file {} to {}: it is a directory on disk {}", path_from, path_to, storage.name);
    if (isFile(target))
        releaseFile(path_to, target, /*should_remove_objects=*/ true);
    else
        requireParentDirectory(target_path, path_to);

    moveRecordAcrossFormats(path_from, source, path_to, target);
    target.data = std::move(source.data);
    source.data.reset();
}

void MetadataStorageFromKeeperTransaction::moveRecordAcrossFormats(
    const String & path_from, const StagedNode & source, const String & path_to, const StagedNode & target)
{
    if (isVirtual(source) == isVirtual(target))
        return;
    /// Only a record that nobody owns yet may change the format: objects written by this transaction, or none.
    if (MetadataStorageFromKeeper::isLink(*source.data))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Can't move hard-linked file {} into a blobs.list part on disk {}", path_from, storage.name);
    auto record = readStagedRecord(path_from, source);
    for (const auto & object : record.objects)
    {
        if (!written_objects.contains(object.remote_path))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Can't move file {} to {} on disk {}: one is in a blobs.list part and the other is not", path_from, path_to, storage.name);
    }
    for (const auto & object : record.objects)
    {
        if (isVirtual(target))
            new_blobs_list_objects.emplace(object.remote_path, object);
        else
            new_blobs_list_objects.erase(object.remote_path);
    }
}

void MetadataStorageFromKeeperTransaction::moveDirectory(const std::string & path_from, const std::string & path_to)
{
    recordOperation([this, path_from, path_to] { moveDirectory(path_from, path_to); });
    stageWrite(path_from);
    stageWrite(path_to);
    const String from = storage.keeperPath(path_from);
    const String to = storage.keeperPath(path_to);

    auto & source = stage(from);
    if (!isDirectory(source) || from == storage.root)
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Directory {} does not exist on disk {}", path_from, storage.name);
    auto & target = stage(to);
    if (target.data)
        throw Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS, "Can't move directory {}: {} exists on disk {}", path_from, path_to, storage.name);
    requireParentDirectory(to, path_to);
    /// A directory keeps its format: a part directory moves as a whole (its `blobs.list` node moves), a directory of a part stays
    /// in a part.
    if (isVirtual(source) != isVirtual(target))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Can't move directory {} to {} on disk {}: one is in a blobs.list part and the other is not", path_from, path_to, storage.name);

    const Strings subtree = stagedSubtree(from);
    target.data.emplace();
    if (source.blobs_part)
        makeBlobsListPart(to);
    /// Parents come before their children: a moved part directory is a part before its files are staged under it.
    for (const auto & child_path : subtree)
    {
        const auto & child = nodes.at(child_path);
        const String target_child_path = joinKeeperPath(to, child_path.substr(from.size() + 1));
        auto & target_child = stage(target_child_path);
        target_child.data = child.data;
        if (child.blobs_part)
            makeBlobsListPart(target_child_path);
    }
    for (const auto & child_path : subtree)
        nodes.at(child_path).data.reset();
    source.data.reset();
}

ObjectStorageKey MetadataStorageFromKeeperTransaction::generateObjectKeyForPath(const std::string & /* path */)
{
    return storage.key_generator->generate();
}

void MetadataStorageFromKeeperTransaction::incrementBlobRefCount(const std::string & blob)
{
    recordOperation([this, blob] { incrementBlobRefCount(blob); });
    ++refcount_changes[blob];
}

void MetadataStorageFromKeeperTransaction::decrementBlobRefCount(const std::string & blob)
{
    recordOperation([this, blob] { decrementBlobRefCount(blob); });
    --refcount_changes[blob];
}

void MetadataStorageFromKeeperTransaction::resolveRefcounts()
{
    /// The counters not staged yet are read in batches (a part has many objects).
    Strings to_read;
    for (const auto & [blob, change] : refcount_changes)
        if (String path = storage.blob_manager.refcountPath(blob); change != 0 && !nodes.contains(path))
            to_read.push_back(std::move(path));
    if (!to_read.empty())
    {
        if (!zookeeper || zookeeper->expired())
            zookeeper = storage.getZooKeeper();
        const size_t read_batch = multiReadBatch(*zookeeper, to_read.size(), to_read.front().size() + 16);
        for (size_t begin = 0; begin < to_read.size(); begin += read_batch)
        {
            Strings batch(to_read.begin() + begin, to_read.begin() + std::min(to_read.size(), begin + read_batch));
            auto responses = [&]
            {
                KeeperRequestCounter request_counter(batch.size());
                return zookeeper->tryGet(batch);
            }();
            for (size_t i = 0; i < batch.size(); ++i)
            {
                StagedNode node;
                if (responses[i].error == Coordination::Error::ZOK)
                {
                    node.base_stat = responses[i].stat;
                    node.base_data = responses[i].data;
                    node.data = responses[i].data;
                }
                else if (responses[i].error != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(responses[i].error, batch[i]);
                nodes.emplace(batch[i], std::move(node));
            }
        }
    }

    for (const auto & [blob, change] : refcount_changes)
    {
        if (change == 0)
            continue;

        /// No node: one owner. The node appears when a second part shares the object.
        auto & counter = stage(storage.blob_manager.refcountPath(blob));
        const Int64 count = (counter.data ? parse<Int64>(*counter.data) : 1) + change;
        if (count <= 0)
        {
            /// The last owner goes. If there was no counter, it must still not exist when the multi runs: a part that started
            /// sharing the object meanwhile created it.
            counter.depended_on = true;
            counter.data.reset();
            /// As a plain file unlinked with should_remove_objects = false (releaseFile): the count goes down, the objects
            /// are not released.
            if (kept_objects.contains(blob))
                continue;
            if (auto it = refcount_objects.find(blob); it != refcount_objects.end())
                objects_to_remove.push_back(it->second);
            else
                objects_to_remove.emplace_back(blob);
        }
        else if (count == 1)
            counter.data.reset();
        else
            counter.data = toString(count);
    }
    refcount_changes.clear();
}

void MetadataStorageFromKeeperTransaction::finalizeBlobsLists()
{
    blobs_list_events = {};
    Strings parts;
    for (const auto & [keeper_path, node] : nodes)
        if (node.blobs_part)
            parts.push_back(keeper_path);
    if (parts.empty() && new_blobs_list_objects.empty())
        return;

    UInt64 max_request_size = 0;
    if (!parts.empty())
    {
        if (!zookeeper)
            zookeeper = storage.getZooKeeper();
        max_request_size = zookeeper->getArgs().max_request_size;
    }

    /// Objects -> the number of `blobs.list` parts holding them before and after (one part holds an object once).
    std::map<String, Int64> before;
    std::map<String, Int64> after;
    std::map<String, StoredObject> known;
    for (const auto & part : parts)
    {
        auto & list = nodes.at(listNodePath(part));
        if (list.base_stat)
            for (auto & [key, object] : KeeperBlobsList::collectObjects(KeeperBlobsList::decode(list.base_data), storage.compatible_key_prefix))
            {
                ++before[key];
                known.emplace(key, object);
            }

        const auto & part_node = nodes.at(part);
        if (!part_node.data)
        {
            /// The part directory goes: its node goes first (children are removed before their parents).
            list.data.reset();
            continue;
        }

        KeeperBlobsList::Entries entries;
        const String prefix = part + "/";
        for (auto it = nodes.lower_bound(prefix); it != nodes.end() && it->first.starts_with(prefix); ++it)
        {
            if (it->second.part != part || !it->second.data)
                continue;
            KeeperBlobsList::Entry entry;
            entry.is_directory = it->second.data->empty();
            if (!entry.is_directory)
                entry.record = *it->second.data;
            entries.emplace(it->first.substr(prefix.size()), std::move(entry));
        }
        KeeperBlobsList::checkObjectsUnique(entries, storage.compatible_key_prefix, part);
        String content = KeeperBlobsList::encode(entries);
        /// Refused before anything is sent (design 15.2): no part of the commit is published. A new node leaves room for its removal: a
        /// part that does not fit into one multi is removed in batches, and each of them writes the rest of the list again, together with
        /// its checks, the objects for the dead queue and the requests of the table. Without the room such a part could never be removed.
        const UInt64 reserve = list.base_stat ? 64 : std::max<UInt64>(64, std::min(BLOBS_LIST_REMOVAL_RESERVE, max_request_size / 8));
        if (max_request_size && content.size() + part.size() + reserve > max_request_size)
            throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                "The blobs.list node of part {} on disk {} has {} bytes, more than max_request_size = {} of the Keeper client allows ({} bytes "
                "are kept for its removal). Raise max_request_size of Keeper (client and server) or disable "
                "shared_merge_tree_use_blobs_list_for_parts",
                part, storage.name, content.size(), max_request_size, reserve);

        auto objects = KeeperBlobsList::collectObjects(entries, storage.compatible_key_prefix);
        for (auto & [key, object] : objects)
        {
            ++after[key];
            known.emplace(key, object);
        }
        if (!list.base_stat)
        {
            ++blobs_list_events.parts;
            blobs_list_events.blobs += objects.size();
            for (const auto & [relative, entry] : entries)
            {
                if (entry.is_directory)
                    continue;
                DiskObjectStorageMetadata record(storage.compatible_key_prefix, relative);
                record.deserializeFromString(entry.record);
                blobs_list_events.inline_files += record.objects.empty() && !record.inline_data.empty();
            }
        }
        if (!list.base_stat || content != list.base_data)
            list.data = std::move(content);
    }

    for (const auto & [key, object] : new_blobs_list_objects)
        known.emplace(key, object);

    std::set<String> keys;
    for (const auto & [key, _] : before)
        keys.insert(key);
    for (const auto & [key, _] : after)
        keys.insert(key);
    for (const auto & [key, _] : new_blobs_list_objects)
        keys.insert(key);

    for (const auto & key : keys)
    {
        const Int64 owners_before = before.contains(key) ? before.at(key) : 0;
        const Int64 owners_after = after.contains(key) ? after.at(key) : 0;
        const auto & object = known.at(key);
        /// Unlinked with should_remove_objects = false: what would be released is not.
        const bool kept = kept_objects.contains(key);

        if (new_blobs_list_objects.contains(key))
        {
            /// Never published: no counter can exist yet. Kept by nobody: straight to the dead queue.
            if (owners_after == 0)
            {
                if (!kept)
                    objects_to_remove.push_back(object);
            }
            else if (owners_after >= 2)
            {
                refcount_changes[key] += owners_after - 1;
                refcount_objects.emplace(key, object);
                blobs_list_events.shared_blobs += owners_after - 1;
            }
            continue;
        }

        if (owners_before == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Object {} comes into a blobs.list part on disk {} from no blobs.list part and is not new", key, storage.name);
        const Int64 change = owners_after - owners_before;
        if (change == 0)
            continue;
        refcount_changes[key] += change;
        refcount_objects.emplace(key, object);
        if (change > 0)
            blobs_list_events.shared_blobs += change;
    }
}

void MetadataStorageFromKeeperTransaction::submitBlobForRemoval(const std::string & remote_path)
{
    recordOperation([this, remote_path] { submitBlobForRemoval(remote_path); });
    objects_to_remove.emplace_back(remote_path);
}

Coordination::Requests MetadataStorageFromKeeperTransaction::buildRequests(size_t & first_enqueue) const
{
    Coordination::Requests checks;
    Coordination::Requests sets;
    std::vector<std::pair<size_t, Coordination::RequestPtr>> removes;
    std::vector<std::pair<size_t, Coordination::RequestPtr>> creates;

    for (const auto & [keeper_path, node] : nodes)
    {
        /// A file or directory of a `blobs.list` part: its part's node carries it.
        if (isVirtual(node))
            continue;
        const bool existed = node.base_stat.has_value();
        const bool exists = node.data.has_value();
        const bool changed = existed != exists || (exists && (*node.data != node.base_data || node.touched));
        /// A directory that becomes a file or back is a new node: Remove fails if the directory still has children (one added
        /// concurrently included), and the new czxid fails whoever checked the old instance.
        const bool replaced = existed && exists && node.base_data.empty() != node.data->empty();

        /// The version is checked for parents too: a directory's version changes only when it is rewritten (children change
        /// its cversion), so concurrent siblings do not conflict.
        if (existed && (changed || node.depended_on || node.parent_of_new))
            checks.push_back(KeeperBlobManager::makeCheckStat(keeper_path, node.base_stat->version, node.base_stat->czxid));
        else if (!existed && !exists && node.depended_on)
            checks.push_back(zkutil::makeCheckRequest(keeper_path, -1, /*not_exists=*/ true));

        if (existed && (!exists || replaced))
            removes.emplace_back(depth(keeper_path), zkutil::makeRemoveRequest(keeper_path, -1));
        if (existed && exists && changed && !replaced)
            sets.push_back(zkutil::makeSetRequest(keeper_path, *node.data, -1));
        if ((!existed || replaced) && exists)
            creates.emplace_back(depth(keeper_path), zkutil::makeCreateRequest(keeper_path, *node.data, zkutil::CreateMode::Persistent));
    }

    /// The pending copy record of a commit with copied objects: it must still be the instance this transaction wrote
    /// (`prepared`, the same version and czxid), and it is removed in the same multi that publishes the part. A reclaimer or an
    /// abort that won the record first makes this CheckStat fail, so the commit cannot publish objects that were removed.
    if (!copy_record_path.empty())
    {
        checks.push_back(KeeperBlobManager::makeCheckStat(copy_record_path, copy_record_stat.version, copy_record_stat.czxid));
        removes.emplace_back(depth(copy_record_path), zkutil::makeRemoveRequest(copy_record_path, -1));
    }

    /// Children are removed before their parents and created after them.
    std::ranges::stable_sort(removes, std::greater{}, &decltype(removes)::value_type::first);
    std::ranges::stable_sort(creates, std::less{}, &decltype(creates)::value_type::first);

    Coordination::Requests requests = std::move(checks);
    for (auto & [_, request] : removes)
        requests.push_back(std::move(request));
    std::ranges::move(sets, std::back_inserter(requests));
    for (auto & [_, request] : creates)
        requests.push_back(std::move(request));

    first_enqueue = requests.size();
    storage.blob_manager.addEnqueueRequests(objects_to_remove, requests);
    return requests;
}

void MetadataStorageFromKeeperTransaction::recordOperation(const std::function<void()> & operation)
{
    if (!replaying)
        operations.push_back(operation);
}

void MetadataStorageFromKeeperTransaction::stageWrite(const String & path)
{
    has_writes = true;
    storage.addTableBarrierForWrite(path, table_barriers);
}

void MetadataStorageFromKeeperTransaction::checkTableDropOptions(const TransactionCommitOptionsVariant & options) const
{
    const bool for_table_drop = std::visit([]<typename Options>(const Options & commit_options)
    {
        if constexpr (std::is_same_v<Options, NoCommitOptions>)
            return false;
        else
            return commit_options.for_table_drop;
    }, options);
    if (for_table_drop && has_writes)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED,
            "A transaction on disk {} for the removal of a table writes something, it is refused as any write to a dropped table", storage.name);
}

void MetadataStorageFromKeeperTransaction::replayOperations()
{
    /// From scratch against the current Keeper state: the staged nodes, the removal and refcount state and the new-object
    /// flag are all rebuilt by the recorded operations (their reads re-read the nodes; a generated link id is re-generated
    /// consistently within this replay). The old zookeeper is dropped so the reads use the current session.
    /// The copies of the failed round are not referenced: the replay makes its own.
    dropCopiedObjects();
    nodes.clear();
    table_barriers.clear();
    has_writes = false;
    objects_to_remove.clear();
    refcount_changes.clear();
    has_new_objects = false;
    new_blobs_list_objects.clear();
    kept_objects.clear();
    refcount_objects.clear();
    written_objects.clear();
    blobs_list_events = {};
    blobs_finalized = false;
    zookeeper.reset();
    replaying = true;
    try
    {
        for (const auto & operation : operations)
            operation();
    }
    catch (...)
    {
        replaying = false;
        throw;
    }
    replaying = false;
}

MetadataStorageFromKeeperTransaction::CommitResult MetadataStorageFromKeeperTransaction::commitImpl(
    const TransactionCommitOptionsVariant & options, const String & proof_id)
{
    auto component_guard = Coordination::setCurrentComponent("MetadataStorageFromKeeperTransaction::commit");
    checkTableDropOptions(options);

    /// Everything that can fail before the multi is sent. The refcount folding runs once per prepared transaction: a resend of
    /// the same transaction (a partition command retried after a lost answer or a memo bucket change) reuses the staged counter
    /// values, so folding the owner changes again would count the owners twice (and leak the objects forever).
    if (!blobs_finalized)
    {
        finalizeBlobsLists();
        /// Marked before resolveRefcounts(): the folding of the owner changes is done once; resolveRefcounts() reads all
        /// counters first and clears the changes after, so a resend after its failure does not fold again.
        blobs_finalized = true;
    }
    resolveRefcounts();
    CommitResult result;
    result.requests = buildRequests(result.first_enqueue);
    if (!proof_id.empty())
    {
        if (storage.transactionsParentCzxid() < 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Disk {} is not started: the parent of its transaction records is not checked", storage.name);
        /// The record is created under the parent instance that waitForTransactionOutcome() relies on.
        result.requests.push_back(KeeperBlobManager::makeCheckStat(storage.transactions_path, -1, storage.transactionsParentCzxid()));
        result.requests.push_back(zkutil::makeCreateRequest(storage.transactionPath(proof_id), "", zkutil::CreateMode::Persistent));
    }
    result.outcome.first_additional_request_idx = result.requests.size();

    std::function<Coordination::Error(Coordination::Responses &)> send;
    std::visit([&]<typename Options>(const Options & commit_options)
    {
        if constexpr (std::is_same_v<Options, NoCommitOptions>)
        {
            /// The main session of the server, see MetadataStorageFromKeeper::getZooKeeper().
            auto main_zookeeper = storage.getZooKeeper();
            send = [&result, main_zookeeper](Coordination::Responses & responses)
            {
                return main_zookeeper->tryMultiNoThrow(result.requests, responses, /*check_session_valid=*/ true);
            };
        }
        else
        {
            result.requests.insert(result.requests.end(), commit_options.additional_requests.begin(), commit_options.additional_requests.end());
            if (commit_options.zookeeper)
            {
                auto * caller_zookeeper = commit_options.zookeeper;
                send = [&result, caller_zookeeper](Coordination::Responses & responses)
                {
                    return caller_zookeeper->tryMultiNoThrow(result.requests, responses, /*check_session_valid=*/ true);
                };
            }
            else
            {
                auto main_zookeeper = storage.getZooKeeper();
                send = [&result, main_zookeeper](Coordination::Responses & responses)
                {
                    return main_zookeeper->tryMultiNoThrow(result.requests, responses, /*check_session_valid=*/ true);
                };
            }
        }
    }, options);

    result.outcome.barrier_start_idx = result.requests.size();
    /// Only if there is something to protect: most directories exist already, and then nothing is sent at all.
    if (result.requests.empty())
        return result;

    /// Last, so that all the other indexes stay as they are. `table_barriers` are those of the staged writes, none in the removal of a table.
    for (const auto & [_, barrier] : table_barriers)
    {
        result.requests.push_back(KeeperBlobManager::makeCheckStat(barrier->keeper_table_path, -1, barrier->root_czxid));
        result.requests.push_back(
            zkutil::makeCheckRequest(joinKeeperPath(barrier->keeper_table_path, "dropped"), -1, /*not_exists=*/ true));
    }
    if (!table_barriers.empty())
        FailPointInjection::pauseFailPoint(FailPoints::smt_disk_barrier_pause_before_commit);
    if (!storage.areTableBarriersActual(table_barriers))
    {
        /// Closed or dropped since the write was staged: nothing is sent.
        result.outcome.code = Coordination::Error::ZNONODE;
        result.outcome.barrier_failed = true;
        return result;
    }

    /// What this commit created, changed and removed. The nodes only checked (a parent of a new node, a hard-link source) are
    /// not touched: invalidating a parent directory would block the hints of every path under it.
    Strings created;
    Strings changed_paths;
    Strings removed;
    for (const auto & [keeper_path, node] : nodes)
    {
        if (isVirtual(node))
            continue;
        const bool existed = node.base_stat.has_value();
        const bool exists = node.data.has_value();
        if (!existed && exists)
            created.push_back(keeper_path);
        else if (existed && !exists)
            removed.push_back(keeper_path);
        else if (existed && exists)
        {
            const bool changed = *node.data != node.base_data || node.touched;
            const bool replaced = node.base_data.empty() != node.data->empty();
            if (replaced)
                removed.push_back(keeper_path);
            else if (changed)
                changed_paths.push_back(keeper_path);
        }
    }

    /// From here on the multi may have been sent: nothing below throws, an exception is an unknown outcome.
    ProfileEvents::increment(ProfileEvents::MetadataFromKeeperTransactionCommit);
    Coordination::Responses responses;
    try
    {
        KeeperRequestCounter request_counter(result.requests.size());
        result.outcome.code = send(responses);
    }
    catch (...)
    {
        result.outcome.code = UNKNOWN_OUTCOME;
        responses.clear();
        logCurrentExceptionNoThrow(storage.log, "The Keeper multi of a disk commit failed, its outcome is unknown");
    }

    /// Whatever happened, what this server remembers about the touched nodes may be wrong now.
    storage.invalidateAfterCommit(created, changed_paths, removed);

    /// The copies stay if the commit happened or may have happened; a known failure removes them (the destructor).
    if (result.outcome.code == Coordination::Error::ZOK || !Coordination::isUserError(result.outcome.code))
        keep_copied_objects = true;
    if (result.outcome.code == Coordination::Error::ZOK)
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeBlobsListPartsWritten, blobs_list_events.parts);
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeBlobsListBlobsWritten, blobs_list_events.blobs);
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeBlobsListInlineFilesWritten, blobs_list_events.inline_files);
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeBlobRefCounterSharedBlobs, blobs_list_events.shared_blobs);
    }

    if (result.outcome.code == Coordination::Error::ZOK && !objects_to_remove.empty())
        storage.blob_manager.rememberEnqueued(objects_to_remove, responses, result.first_enqueue);

    if (Coordination::isUserError(result.outcome.code) && !responses.empty())
    {
        const size_t failed = zkutil::getFailedOpIndex(result.outcome.code, responses);
        if (failed >= result.outcome.barrier_start_idx)
        {
            result.outcome.barrier_failed = true;
            const size_t index = (failed - result.outcome.barrier_start_idx) / REQUESTS_PER_TABLE_BARRIER;
            if (index < table_barriers.size())
                std::next(table_barriers.begin(), index)->second->rejected = true;
        }
    }

    if (Coordination::isUserError(result.outcome.code) && !responses.empty())
        result.outcome.responses = std::move(responses); /// a move: no allocation
    return result;
}

TransactionCommitOutcomeVariant MetadataStorageFromKeeperTransaction::tryCommit(const TransactionCommitOptionsVariant & options)
{
    /// Never throws: DiskObjectStorageTransaction::tryCommit() renews its metadata transaction and decides about the objects only
    /// from the outcome. The Keeper outcome also for NoCommitOptions: a hardware code makes it keep the objects (canRollbackBlobs),
    /// where a plain `false` would remove them.
    /// commitImpl() throws only before the multi is sent, so an exception is "surely not committed":
    ///   - a Keeper error while reading the nodes (a lost connection): its own code, so the caller retries as after a lost
    ///     connection (the outcome check finds nothing committed);
    ///   - anything else (a `blobs.list` node over the request size limit, a broken node, two files of a part sharing an object):
    ///     ZBADARGUMENTS, as the Keeper client refuses a request before sending it; sending it again would fail the same way.
    MetaInKeeperCommitOutcome outcome;
    try
    {
        return commitImpl(options, /*proof_id=*/ "").outcome;
    }
    catch (const Coordination::Exception & e)
    {
        /// Logged inside the handler: the current exception is needed for the message.
        outcome.code = Coordination::isHardwareError(e.code) ? e.code : Coordination::Error::ZBADARGUMENTS;
        logCurrentExceptionNoThrow(storage.log, "A disk commit failed before sending its multi: not committed");
    }
    catch (const Exception & e)
    {
        /// The write barrier of a table: never an ordinary failure, which the caller could try again.
        outcome.barrier_failed = e.code() == ErrorCodes::TABLE_IS_DROPPED;
        outcome.code = outcome.barrier_failed ? Coordination::Error::ZNONODE : Coordination::Error::ZBADARGUMENTS;
        logCurrentExceptionNoThrow(storage.log, "A disk commit failed before sending its multi: not committed");
    }
    catch (...)
    {
        outcome.code = Coordination::Error::ZBADARGUMENTS;
        logCurrentExceptionNoThrow(storage.log, "A disk commit failed before sending its multi: not committed");
    }
    return outcome;
}

void MetadataStorageFromKeeperTransaction::commit(const TransactionCommitOptionsVariant & options)
{
    /// The replay retry is only for the plain commit (the one-operation FREEZE / UNFREEZE style transactions) and only for
    /// ZBADVERSION, or ZNODEEXISTS / ZNONODE on a refcount node of `blobs.list` parts: the optimistic CAS of the Keeper metadata
    /// storage collided (two replicas hard-linking the same file the first time, both setting read-only, a FREEZE against an
    /// UNFREEZE, two servers starting to share one object). The official local disk serializes the same
    /// operations with a mutex, so the Keeper storage digests its own internal conflict. A commit with additional_requests
    /// (a partition command) and tryCommit() never retry: their CAS is decided by the caller of the shared tree.
    const bool retryable = std::holds_alternative<NoCommitOptions>(options);
    /// An unknown outcome is decided below by the main session of the server, which is ordered only after its own former sessions. Whoever
    /// sends a commit with another session decides its outcome too.
    std::visit([&]<typename Options>(const Options & commit_options)
    {
        if constexpr (!std::is_same_v<Options, NoCommitOptions>)
            if (commit_options.zookeeper)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A transaction on disk {} with the Keeper session of the caller must be sent by tryCommit", storage.name);
    }, options);
    for (size_t attempt = 0;; ++attempt)
    {
        const bool with_proof = has_new_objects;
        const String transaction_id = with_proof ? toString(UUIDHelpers::generateV4()) : String{};
        if (with_proof)
            storage.addPendingTransaction(transaction_id);

        CommitResult result;
        try
        {
            result = commitImpl(options, transaction_id);
        }
        catch (...)
        {
            /// commitImpl() throws only before the multi is sent.
            if (with_proof)
                storage.finishTransaction(transaction_id, /*committed=*/ false);
            throw;
        }

        const auto code = result.outcome.code;
        if (code == Coordination::Error::ZOK)
        {
            if (with_proof)
                storage.finishTransaction(transaction_id, /*committed=*/ true);
            return;
        }

        /// Before the conflicts below, whose codes are the same: a dropped table is not tried again.
        if (result.outcome.barrier_failed)
        {
            if (with_proof)
                storage.finishTransaction(transaction_id, /*committed=*/ false);
            throw Exception(ErrorCodes::TABLE_IS_DROPPED,
                "A commit on disk {} was refused ({}): the table whose directory it writes is dropped or is being dropped, or is closed on this server",
                storage.name, code);
        }

        /// Two servers that start sharing the same object at once both create its counter (or one removes it meanwhile):
        /// the same internal CAS conflict as ZBADVERSION, on a refcount node of the disk.
        auto is_refcount_conflict = [&]
        {
            if ((code != Coordination::Error::ZNODEEXISTS && code != Coordination::Error::ZNONODE) || result.outcome.responses.empty())
                return false;
            const size_t failed = zkutil::getFailedOpIndex(code, result.outcome.responses);
            return failed < result.outcome.first_additional_request_idx
                && result.requests.at(failed)->getPath().starts_with(storage.blob_manager.refcountRoot() + "/");
        };
        /// A plain commit whose create lost the race against another replica creating the same node (two replicas freezing the
        /// same part under one name): the replay re-stages from Keeper, and an identical hard-link target counts as done.
        const bool create_race = retryable && code == Coordination::Error::ZNODEEXISTS;
        if (retryable && (code == Coordination::Error::ZBADVERSION || create_race || is_refcount_conflict()) && attempt + 1 < MAX_COMMIT_REPLAY_ATTEMPTS)
        {
            /// The multi did not run at all: nothing of this round is left, no proof record either. Back off first, then
            /// replay the operations against the current Keeper state (so the freshly read versions are used at once) and
            /// send a fresh multi with a fresh transaction id.
            if (with_proof)
                storage.finishTransaction(transaction_id, /*committed=*/ false);
            ProfileEvents::increment(ProfileEvents::MetadataFromKeeperTransactionCommitRetry);
            sleepForMilliseconds(5 + thread_local_rng() % 46);
            replayOperations();
            continue;
        }

        bool committed = false;
        if (with_proof && !Coordination::isUserError(code))
        {
            try
            {
                LOG_WARNING(storage.log, "The outcome of transaction {} is unknown ({}), reading its record", transaction_id, code);
            }
            catch (...) // NOLINT(bugprone-empty-catch): the log line is dropped
            {
            }
            committed = storage.waitForTransactionOutcome(transaction_id);
            try
            {
                LOG_INFO(storage.log, "Transaction {} was {}committed", transaction_id, committed ? "" : "not ");
            }
            catch (...) // NOLINT(bugprone-empty-catch): the log line is dropped
            {
            }
        }

        if (with_proof)
            storage.finishTransaction(transaction_id, committed);

        /// Nothing may throw after a known commit: DiskObjectStorageTransaction::commit() would remove referenced objects.
        if (committed)
        {
            keep_copied_objects = true;
            return;
        }
        /// Proved not committed (or a known failure): the copies are not referenced.
        if (with_proof || Coordination::isUserError(code))
        {
            keep_copied_objects = false;
            dropCopiedObjects();
        }
        if (Coordination::isUserError(code) && !result.outcome.responses.empty())
            throw zkutil::KeeperMultiException(code, result.requests, result.outcome.responses);
        if (with_proof)
            throw zkutil::KeeperException(code, "Transaction {} on disk {} was not committed", transaction_id, storage.name);
        throw zkutil::KeeperException(code, "The outcome of a commit on disk {} is unknown", storage.name);
    }
}

}
