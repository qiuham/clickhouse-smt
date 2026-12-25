#include <Storages/SharedMergeTree/SharedMergeTreeTableRemoval.h>

#include <Storages/SharedMergeTree/KeeperMultiRead.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInstance.h>
#include <Backups/SnapshotMountCleanup.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Disks/DiskObjectStorage/MetadataStorages/getKeeperMetadataStorage.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <algorithm>
#include <filesystem>
#include <optional>

#include <fmt/ranges.h>

namespace fs = std::filesystem;


namespace DB
{

namespace FailPoints
{
    extern const char smt_table_removal_fail_after_replicas[];
    extern const char smt_table_removal_fail_after_nodes[];
    extern const char smt_table_removal_fail_after_directory[];
    extern const char smt_table_removal_pause_before_nodes[];
    extern const char smt_table_removal_pause_before_directory[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
}

namespace
{

/// The part directories removed by one transaction, to begin with.
constexpr size_t MAX_DIRECTORIES_PER_BATCH = 16;

class TableRemover
{
public:
    explicit TableRemover(const SharedMergeTreeRemoval & removal_)
        : removal(removal_)
        , table_path(removal.zookeeper_path)
        , metadata(getKeeperMetadataStorage(removal.disk))
    {
        if (!metadata)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table {} cannot be removed: its shared disk is not known or is not a Keeper disk",
                removal.zookeeper_path);
    }

    bool run()
    {
        const auto nodes = readSharedMergeTreeRootNodes(removal.zookeeper, removal.zookeeper_path);
        if (!nodes.root_czxid)
        {
            LOG_WARNING(removal.log, "Table {} was removed by another server meanwhile", removal.zookeeper_path);
            return false;
        }
        if (removal.expected_path_on_disk.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table {} cannot be removed: its directory is not known", removal.zookeeper_path);
        const String path_on_disk = nodes.path_on_disk.value_or("");
        /// `path_on_disk` goes only together with the root, after the directory. If it is not there or names another directory, nothing
        /// proves that the files are removed: everything stays, because without the root nobody would find them any more.
        if (path_on_disk != removal.expected_path_on_disk)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Table {} is not removed: it works in directory {} of disk {}, but its node `path_on_disk` in Keeper {}. "
                "Check what is in the directory and restore the node", removal.zookeeper_path, removal.expected_path_on_disk,
                removal.disk->getName(), path_on_disk.empty() ? "does not exist or is empty" : "is " + path_on_disk);
        if (!isTableDirectory(path_on_disk))
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Table {} is not removed: '{}' in its node `path_on_disk` is not a directory of a table", removal.zookeeper_path, path_on_disk);

        if (!removeSnapshotMountPinAndHolders(removal.zookeeper, removal.zookeeper_path, removal.credentials.checks, removal.log))
            return false;

        /// More than one round only if a node appears late (see removeNodes).
        while (true)
        {
            FailPointInjection::pauseFailPoint(FailPoints::smt_table_removal_pause_before_nodes);
            if (!removeNodes(table_path / "replicas"))
                return false;
            failIfInjected(FailPoints::smt_table_removal_fail_after_replicas);
            const auto children = listTable();
            if (!children)
                return false;
            for (const auto & child : *children)
                if (!isKeptToTheEnd(child) && !removeNodes(table_path / child))
                    return false;
            failIfInjected(FailPoints::smt_table_removal_fail_after_nodes);

            FailPointInjection::pauseFailPoint(FailPoints::smt_table_removal_pause_before_directory);
            if (!removeDirectory(path_on_disk))
                return false;
            failIfInjected(FailPoints::smt_table_removal_fail_after_directory);

            switch (removeRoot())
            {
                case Step::Done:
                    return true;
                case Step::CredentialsLost:
                    return false;
                case Step::Conflict:
                    waitBeforeRetry(removal.zookeeper_path);
            }
        }
    }

private:
    enum class Step : uint8_t { Done, Conflict, CredentialsLost };

    static void failIfInjected([[maybe_unused]] const char * fail_point)
    {
        fiu_do_on(fail_point, { throw Exception(ErrorCodes::ABORTED, "Injected failure in the removal of a table: {}", fail_point); });
    }

    /// `shared_merge_tree/<name>/`: a damaged node must not lead to another part of the disk.
    static bool isTableDirectory(String path)
    {
        constexpr std::string_view prefix = "shared_merge_tree/";
        if (path.ends_with('/'))
            path.pop_back();
        return isSafeSnapshotMountDiskPath(path) && path.starts_with(prefix) && path.find('/', prefix.size()) == String::npos;
    }

    static bool isKeptToTheEnd(const String & child)
    {
        return child == "path_on_disk" || child == CATALOG_OWNER_TABLE_NODE || child == "dropped";
    }

    void checkCancelled() const
    {
        if (removal.is_cancelled && removal.is_cancelled())
            throw Exception(ErrorCodes::ABORTED, "The removal of table {} was interrupted, it will be continued later", removal.zookeeper_path);
    }

    /// The children of the root; nullopt if there is no table: only another server can have removed it.
    std::optional<Strings> listTable() const
    {
        Strings children;
        const auto code = removal.zookeeper->tryGetChildren(table_path, children);
        if (code == Coordination::Error::ZNONODE)
        {
            LOG_WARNING(removal.log, "Table {} was removed by another server meanwhile", removal.zookeeper_path);
            return std::nullopt;
        }
        if (code != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(code, table_path);
        return children;
    }

    /// A multi of Remove requests that begins with the checks.
    Step sendRemovals(const Coordination::Requests & ops) const
    {
        Coordination::Responses responses;
        const auto code = removal.zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
        if (code == Coordination::Error::ZOK)
            return Step::Done;
        if (zkutil::getFailedOpIndex(code, responses) < removal.credentials.checks.size())
        {
            LOG_WARNING(removal.log, "This server has no right to remove table {} any more ({}), stopping", removal.zookeeper_path, code);
            return Step::CredentialsLost;
        }
        if (code == Coordination::Error::ZNOTEMPTY || code == Coordination::Error::ZNONODE)
            return Step::Conflict;
        zkutil::KeeperMultiException::check(code, ops, responses);
        UNREACHABLE();
    }

    /// The node and everything under it, parents first. Empty if there is no node.
    Strings listSubtree(const String & path) const
    {
        Strings nodes;
        Strings level{path};
        while (!level.empty())
        {
            Strings next;
            const size_t batch = multiReadBatch(*removal.zookeeper, level);
            for (size_t begin = 0; begin < level.size(); begin += batch)
            {
                const Strings page(level.begin() + begin, level.begin() + std::min(level.size(), begin + batch));
                auto lists = removal.zookeeper->tryGetChildren(page);
                for (size_t i = 0; i < page.size(); ++i)
                {
                    if (lists[i].error == Coordination::Error::ZNONODE)
                        continue;
                    if (lists[i].error != Coordination::Error::ZOK)
                        throw zkutil::KeeperException::fromPath(lists[i].error, page[i]);
                    nodes.push_back(page[i]);
                    for (const auto & child : lists[i].names)
                        next.push_back(fs::path(page[i]) / child);
                }
            }
            level = std::move(next);
        }
        return nodes;
    }

    /// Removes a node with everything under it. The ephemeral block number locks have no write barrier (5.4 (c)): they may appear after
    /// the listing, and go away with their sessions, so whatever conflicts is listed again.
    bool removeNodes(const String & path)
    {
        const size_t max_batch_bytes = getSnapshotMountBatchBytes(*removal.zookeeper);
        while (true)
        {
            checkCancelled();
            const Strings nodes = listSubtree(path);
            if (nodes.empty())
                return true;

            auto step = Step::Done;
            for (size_t left = nodes.size(); left > 0 && step == Step::Done;)
            {
                checkCancelled();
                Coordination::Requests ops = removal.credentials.checks;
                size_t bytes = 0;
                for (size_t count = 0; left > 0 && count < zkutil::MULTI_BATCH_SIZE && bytes < max_batch_bytes; ++count)
                {
                    const String & node = nodes[--left];
                    ops.emplace_back(zkutil::makeRemoveRequest(node, -1));
                    bytes += estimateSnapshotMountRequestBytes(node.size());
                }
                step = sendRemovals(ops);
                if (step == Step::Done)
                    noteProgress();
            }
            if (step == Step::CredentialsLost)
                return false;
            if (step == Step::Conflict)
                waitBeforeRetry(path);
        }
    }

    MetaInKeeperCommitOutcome sendDiskRemoval(const MetadataTransactionPtr & transaction) const
    {
        TransactionCommitOptionsVariant options = MetaInKeeperCommitOptions<zkutil::ZooKeeper>{
            .need_rollback_blobs = false,
            .may_retry = false,
            .for_table_drop = true,
            .zookeeper = removal.zookeeper.get(),
            .additional_requests = removal.credentials.checks,
        };
        return getKeeperOutcome(transaction->tryCommit(options));
    }

    /// Of a transaction that was not too big.
    Step judgeDiskRemoval(const MetaInKeeperCommitOutcome & outcome, const String & path) const
    {
        if (outcome.code == Coordination::Error::ZOK)
            return Step::Done;
        /// First: there are no responses then. A removal has no barrier, so it is a transaction that writes something: a bug, stop.
        if (outcome.barrier_failed)
        {
            LOG_WARNING(removal.log, "The removal of directory {} of table {} was refused by a write barrier ({}), stopping",
                path, removal.zookeeper_path, outcome.code);
            return Step::CredentialsLost;
        }
        if (!Coordination::isUserError(outcome.code) || outcome.responses.empty())
            throw zkutil::KeeperException(outcome.code, "Cannot remove {} on disk {}", path, removal.disk->getName());
        const size_t failed = zkutil::getFailedOpIndex(outcome.code, outcome.responses);
        if (failed < outcome.first_additional_request_idx)
            return Step::Conflict;   /// Somebody else has changed or removed a file.
        LOG_WARNING(removal.log, "This server has no right to remove directory {} of table {} any more ({}), stopping",
            path, removal.zookeeper_path, outcome.code);
        return Step::CredentialsLost;
    }

    /// The directory of the table, a few entries at a time: IDisk::removeRecursiveWithLimit cannot take the checks.
    bool removeDirectory(const String & path_on_disk)
    {
        const String directory_node = metadata->keeperPath(path_on_disk);
        metadata->invalidateCacheSubtree(path_on_disk);
        LOG_INFO(removal.log, "Removing directory {} of table {} from disk {}", path_on_disk, removal.zookeeper_path, removal.disk->getName());

        size_t group_size = MAX_DIRECTORIES_PER_BATCH;
        while (true)
        {
            checkCancelled();
            Strings children;
            const auto code = removal.zookeeper->tryGetChildren(directory_node, children);
            if (code == Coordination::Error::ZNONODE)
                return true;
            if (code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(code, directory_node);

            Strings paths;
            for (const auto & child : children)
                paths.push_back(fs::path(path_on_disk) / child);
            if (paths.empty())
                paths.push_back(path_on_disk);

            auto step = Step::Done;
            for (size_t begin = 0; begin < paths.size() && step == Step::Done;)
            {
                checkCancelled();
                const size_t end = std::min(paths.size(), begin + group_size);
                auto transaction = metadata->createTransaction();
                for (size_t i = begin; i < end; ++i)
                    transaction->removeRecursive(paths[i], {});
                auto outcome = sendDiskRemoval(transaction);
                if (outcome.code == Coordination::Error::ZBADARGUMENTS)
                {
                    if (end - begin > 1)
                    {
                        group_size = (end - begin) / 2;
                        continue;
                    }
                    outcome = removeBigDirectory(paths[begin]);
                }
                step = judgeDiskRemoval(outcome, paths[begin]);
                if (step == Step::Done)
                {
                    begin = end;
                    noteProgress();
                }
            }
            if (step == Step::CredentialsLost)
                return false;
            if (step == Step::Conflict)
                waitBeforeRetry(directory_node);
        }
    }

    MetaInKeeperCommitOutcome removeBigDirectory(const String & path) const
    {
        std::vector<std::pair<String, bool>> entries;
        metadata->listSubtreePostOrder(path, entries);
        entries.emplace_back(path, /*is_directory=*/ true);
        const size_t batch_size = getDiskRemovalBatchSize(*removal.zookeeper, metadata->keeperPath(path).size(), entries.size());
        LOG_INFO(removal.log, "Directory {} is too big for one multi, removing {} files in batches of {}", path, entries.size(), batch_size);
        return removeDiskEntriesInBatches(*metadata, entries, batch_size, [this](const MetadataTransactionPtr & transaction)
        {
            checkCancelled();
            return sendDiskRemoval(transaction);
        });
    }

    Step removeRoot() const
    {
        Coordination::Requests ops = removal.credentials.checks;
        const auto children = listTable();
        if (!children)
            return Step::CredentialsLost;
        for (const auto & child : *children)
            if (child != "dropped" && isKeptToTheEnd(child))
                ops.emplace_back(zkutil::makeRemoveRequest(table_path / child, -1));
        ops.insert(ops.end(), removal.credentials.final_requests.begin(), removal.credentials.final_requests.end());
        ops.emplace_back(zkutil::makeRemoveRequest(table_path / "dropped", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(table_path, -1));
        return sendRemovals(ops);
    }

    void noteProgress()
    {
        retry_delay_ms = MIN_RETRY_DELAY_MS;
        retry_watch.restart();
    }

    /// The warning is about the time without any progress.
    void waitBeforeRetry(const String & path)
    {
        if (retry_watch.elapsedSeconds() >= WARN_PERIOD_SECONDS)
        {
            constexpr size_t max_shown = 20;
            const Strings left = listSubtree(table_path);
            LOG_WARNING(removal.log, "The removal of table {} does not finish: {} is being changed. {} nodes are left: {}{}",
                removal.zookeeper_path, path, left.size(),
                fmt::join(left.begin(), left.begin() + std::min(max_shown, left.size()), ", "), left.size() > max_shown ? ", ..." : "");
            retry_watch.restart();
        }
        for (UInt64 slept = 0; slept < retry_delay_ms; slept += MIN_RETRY_DELAY_MS)
        {
            checkCancelled();
            sleepForMilliseconds(MIN_RETRY_DELAY_MS);
        }
        retry_delay_ms = std::min(retry_delay_ms * 2, MAX_RETRY_DELAY_MS);
    }

    static constexpr UInt64 MIN_RETRY_DELAY_MS = 100;
    static constexpr UInt64 MAX_RETRY_DELAY_MS = 5000;
    static constexpr double WARN_PERIOD_SECONDS = 60;

    const SharedMergeTreeRemoval & removal;
    const fs::path table_path;
    MetadataStorageFromKeeper * const metadata;
    UInt64 retry_delay_ms = MIN_RETRY_DELAY_MS;
    Stopwatch retry_watch;
};

}

bool removeSharedTable(const SharedMergeTreeRemoval & removal)
{
    return TableRemover(removal).run();
}

bool removeSharedTableUnderDropLock(
    const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, int64_t root_czxid, zkutil::EphemeralNodeGuard & drop_lock,
    const DiskPtr & disk, const String & expected_path_on_disk, const std::function<bool()> & is_cancelled, const LoggerPtr & log)
{
    const SharedMergeTreeRemoval removal{
        .zookeeper = zookeeper,
        .zookeeper_path = zookeeper_path,
        .disk = disk,
        .expected_path_on_disk = expected_path_on_disk,
        .credentials = {
            .checks = {zkutil::makeCheckInstanceRequest(zookeeper_path, root_czxid), drop_lock.makeCheckRequest()},
            .final_requests = {zkutil::makeRemoveRequest(drop_lock.getPath(), -1)}},
        .is_cancelled = is_cancelled,
        .log = log};
    if (!removeSharedTable(removal))
    {
        LOG_WARNING(log, "Table {} was not completely removed from ZooKeeper, a concurrent operation removes it", zookeeper_path);
        return false;
    }
    drop_lock.detach();   /// Removed together with the root.
    LOG_INFO(log, "Table {} was successfully removed from ZooKeeper", zookeeper_path);
    return true;
}

bool removeLeftoversOfDroppedTable(
    const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, int64_t root_czxid, const DiskPtr & disk,
    const std::function<bool()> & is_cancelled, const LoggerPtr & log)
{
    const String drop_lock_path = fs::path(zookeeper_path) / "dropped" / "lock";
    auto code = Coordination::Error::ZOK;
    const auto lock_czxid = zkutil::EphemeralNodeGuard::tryCreateNode(zookeeper, drop_lock_path, code);
    if (!lock_czxid)
    {
        /// The multi that creates the new table decides whether the path is free.
        LOG_WARNING(log, "The leftovers from table {} were removed or are being removed by another replica ({})", zookeeper_path, code);
        return true;
    }
    zkutil::EphemeralNodeGuard drop_lock(zookeeper, drop_lock_path, *lock_czxid);

    /// Under the lock: the same root, and what it says about its directory. `path_on_disk` is created together with the root and removed
    /// together with it, so it belongs to this instance; the credentials check the root and the lock in every request that follows.
    const auto nodes = readSharedMergeTreeRootNodes(zookeeper, zookeeper_path);
    if (!nodes.root_czxid || *nodes.root_czxid != root_czxid || !nodes.is_dropped || nodes.has_replicas || nodes.catalog_owner)
    {
        LOG_WARNING(log, "Table {} was changed before its leftovers could be removed", zookeeper_path);
        return false;
    }
    if (!nodes.path_on_disk || nodes.path_on_disk->empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The leftovers of table {} are not removed: they have no `path_on_disk`, so it is not known where its files are. "
            "Find the directory and restore the node", zookeeper_path);
    /// The leftovers may be on another disk than this table. Without a mark (made by an older version) only the directory itself
    /// proves that it is this one.
    const auto * metadata_storage = getKeeperMetadataStorage(disk);
    if (!metadata_storage)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Disk {} does not keep its metadata in Keeper", disk->getName());
    const String disk_root = metadata_storage->getZooKeeperPath();
    const bool is_this_disk = nodes.dropped_data.empty()
        ? zookeeper->exists(metadata_storage->keeperPath(*nodes.path_on_disk)) : nodes.dropped_data == disk_root;
    if (!is_this_disk)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The leftovers of table {} are not removed: nothing proves that directory {} was on disk {} ({} in Keeper), the removal was "
            "started for a disk at '{}'. Create the table on that disk, or check the directory and remove the leftovers by hand",
            zookeeper_path, *nodes.path_on_disk, disk->getName(), disk_root, nodes.dropped_data);
    return removeSharedTableUnderDropLock(
        zookeeper, zookeeper_path, root_czxid, drop_lock, disk, *nodes.path_on_disk, is_cancelled, log);
}

size_t getDiskRemovalBatchSize(const zkutil::ZooKeeper & zookeeper, size_t path_bytes, size_t max_files)
{
    size_t batch_size = std::max<size_t>(1, max_files);
    if (UInt64 limit = zookeeper.getArgs().max_request_size)
        batch_size = std::min(batch_size, std::max<size_t>(1, limit / 2 / (256 + 3 * path_bytes)));
    return batch_size;
}

MetaInKeeperCommitOutcome removeDiskEntriesInBatches(
    IMetadataStorage & metadata, const std::vector<std::pair<String, bool>> & entries, size_t batch_size,
    const std::function<MetaInKeeperCommitOutcome(const MetadataTransactionPtr &)> & send)
{
    size_t done = 0;
    while (done < entries.size())
    {
        const size_t end = std::min(entries.size(), done + batch_size);
        auto transaction = metadata.createTransaction();
        for (size_t i = done; i < end; ++i)
        {
            if (entries[i].second)
                transaction->removeRecursive(entries[i].first, {});   /// Empty by now; nothing if it is gone.
            else
                transaction->unlinkFile(entries[i].first, /*if_exists=*/ true, /*should_remove_objects=*/ true);
        }
        auto outcome = send(transaction);
        if (outcome.code == Coordination::Error::ZOK)
        {
            done = end;
            continue;
        }
        if (outcome.code == Coordination::Error::ZBADARGUMENTS && batch_size > 1)
        {
            batch_size = std::max<size_t>(1, std::min(batch_size, end - done) / 2);
            continue;
        }
        return outcome;
    }
    MetaInKeeperCommitOutcome done_outcome;
    done_outcome.code = Coordination::Error::ZOK;
    return done_outcome;
}

}
