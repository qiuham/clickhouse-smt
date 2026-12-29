#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperMultiRead.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <unordered_set>
#include <utility>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event MetadataFromKeeperCleanupTransactionCommit;
    extern const Event MetadataFromKeeperCleanupTransactionCommitRetry;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT;
}

namespace
{
constexpr UInt32 BATCH_FORMAT_VERSION = 1;
constexpr UInt32 PENDING_COPY_RECORD_FORMAT_VERSION = 1;
}

String serializePendingCopyRecord(const String & state, const String & record_id, const StoredObjects & objects)
{
    WriteBufferFromOwnString out;
    writeIntText(PENDING_COPY_RECORD_FORMAT_VERSION, out);
    writeChar('\n', out);
    writeEscapedString(PendingCopyRecord::TYPE, out);
    writeChar('\n', out);
    writeEscapedString(state, out);
    writeChar('\n', out);
    writeEscapedString(record_id, out);
    writeChar('\n', out);
    writeIntText(objects.size(), out);
    writeChar('\n', out);
    for (const auto & object : objects)
    {
        writeIntText(object.bytes_size, out);
        writeChar('\t', out);
        writeEscapedString(object.remote_path, out);
        writeChar('\n', out);
    }
    return out.str();
}

PendingCopyRecord parsePendingCopyRecord(const String & data)
{
    ReadBufferFromString in(data);
    UInt32 version = 0;
    readIntText(version, in);
    assertChar('\n', in);
    if (version != PENDING_COPY_RECORD_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown version {} of a pending copy record", version);

    PendingCopyRecord record;
    readEscapedString(record.type, in);
    assertChar('\n', in);
    if (record.type != PendingCopyRecord::TYPE)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown type {} of a pending copy record", record.type);
    readEscapedString(record.state, in);
    assertChar('\n', in);
    if (record.state != PendingCopyRecord::STATE_PREPARED && record.state != PendingCopyRecord::STATE_ABORTED)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown state of a pending copy record");
    readEscapedString(record.record_id, in);
    assertChar('\n', in);
    /// The id is the leaf of the node path (a UUID): no separator, nothing empty.
    if (record.record_id.empty() || record.record_id.find_first_of("/\t\n") != String::npos)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Bad record id of a pending copy record");

    size_t count = 0;
    readIntText(count, in);
    assertChar('\n', in);

    /// Each object takes at least 4 bytes (`size \t key \n` with a one-digit size and a non-empty key): a count larger than
    /// that is a broken node, and must not reserve memory for it.
    if (count > data.size() / 4)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Pending copy record claims {} objects in {} bytes", count, data.size());

    record.objects.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        StoredObject object;
        readIntText(object.bytes_size, in);
        assertChar('\t', in);
        readEscapedString(object.remote_path, in);
        assertChar('\n', in);
        if (object.remote_path.empty())
            throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Empty object key in a pending copy record");
        record.objects.push_back(std::move(object));
    }
    assertEOF(in);
    return record;
}

Coordination::RequestPtr KeeperBlobManager::makeCheckStat(
    const String & path, int32_t version, int64_t czxid, int64_t ephemeral_owner, int32_t cversion)
{
    Coordination::Stat stat{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1};
    stat.version = version;
    stat.czxid = czxid;
    stat.ephemeralOwner = ephemeral_owner;
    stat.cversion = cversion;
    return zkutil::makeCheckRequest(path, -1, /*not_exists=*/ false, stat);
}

KeeperBlobManager::KeeperBlobManager(const String & disk_root_path)
    : root(fs::path(disk_root_path) / "_blob_manager")
    , links_path(fs::path(root) / "links")
    , refcount_path(fs::path(root) / "refcount")
    , pending_copies_path(fs::path(root) / "pending_copies")
    , dead_path(fs::path(root) / "dead")
    , log(getLogger("KeeperBlobManager"))
{
}

String KeeperBlobManager::linkPath(const String & link_id) const
{
    return fs::path(links_path) / link_id;
}

String KeeperBlobManager::refcountPath(const String & remote_path) const
{
    return fs::path(refcount_path) / escapeForFileName(remote_path);
}

void KeeperBlobManager::createNodes(zkutil::ZooKeeper & zookeeper) const
{
    zookeeper.createAncestors(root);
    for (const auto & path : {root, links_path, refcount_path, pending_copies_path, dead_path})
        zookeeper.createIfNotExists(path, "");
}

String KeeperBlobManager::serializeBatch(const StoredObjects & objects)
{
    WriteBufferFromOwnString out;
    writeIntText(BATCH_FORMAT_VERSION, out);
    writeChar('\n', out);
    writeIntText(objects.size(), out);
    writeChar('\n', out);
    for (const auto & object : objects)
    {
        writeIntText(object.bytes_size, out);
        writeChar('\t', out);
        writeEscapedString(object.remote_path, out);
        writeChar('\n', out);
    }
    return out.str();
}

StoredObjects KeeperBlobManager::deserializeBatch(const String & data)
{
    ReadBufferFromString in(data);
    UInt32 version = 0;
    readIntText(version, in);
    assertChar('\n', in);
    if (version != BATCH_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown version {} of a dead objects batch", version);

    size_t count = 0;
    readIntText(count, in);
    assertChar('\n', in);
    /// As in parsePendingCopyRecord: an object takes at least 4 bytes.
    if (count > data.size() / 4)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "A dead objects batch claims {} objects in {} bytes", count, data.size());

    StoredObjects objects;
    objects.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        StoredObject object;
        readIntText(object.bytes_size, in);
        assertChar('\t', in);
        readEscapedString(object.remote_path, in);
        assertChar('\n', in);
        if (object.remote_path.empty())
            throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Empty object key in a dead objects batch");
        objects.push_back(std::move(object));
    }
    /// A node that has more than it says was not written by this code: none of its keys is taken as the whole truth.
    assertEOF(in);
    return objects;
}

void KeeperBlobManager::addEnqueueRequests(const StoredObjects & objects, Coordination::Requests & requests) const
{
    for (size_t begin = 0; begin < objects.size(); begin += MAX_OBJECTS_IN_BATCH)
    {
        size_t end = std::min(objects.size(), begin + MAX_OBJECTS_IN_BATCH);
        StoredObjects batch(objects.begin() + begin, objects.begin() + end);
        requests.push_back(zkutil::makeCreateRequest(
            fs::path(dead_path) / "batch-", serializeBatch(batch), zkutil::CreateMode::PersistentSequential));
    }
}

Strings KeeperBlobManager::listBatches(zkutil::ZooKeeper & zookeeper) const
{
    Strings children = zookeeper.getChildren(dead_path);
    std::sort(children.begin(), children.end());
    return children;
}

std::vector<KeeperBlobManager::Batch> KeeperBlobManager::readBatchPage(zkutil::ZooKeeper & zookeeper, const Strings & names, size_t begin, size_t page_size) const
{
    Strings paths;
    for (size_t i = begin; i < std::min(names.size(), begin + page_size); ++i)
        paths.push_back(fs::path(dead_path) / names[i]);

    auto responses = zookeeper.tryGet(paths);
    std::vector<Batch> page;
    for (size_t i = 0; i < paths.size(); ++i)
        if (responses[i].error == Coordination::Error::ZOK)
            page.push_back({paths[i], std::move(responses[i].data), responses[i].stat});
    return page;
}

IMetadataStorage::BlobsToRemove KeeperBlobManager::getBlobsToRemove(
    zkutil::ZooKeeper & zookeeper, const LocationSet & locations, int64_t max_count, UInt64 delay_seconds)
{
    std::lock_guard lock(mutex);

    /// Leases of a round that did not finish (an exception, an unknown outcome) must not stay while the session lives.
    releaseLeases(zookeeper, {});

    IMetadataStorage::BlobsToRemove result;
    int64_t issued = 0;
    const int64_t session_id = zookeeper.getClientID();
    const Int64 delay_ms = static_cast<Int64>(delay_seconds) * 1000;
    /// Keeper's time, taken once per round and only if there is an unlocked batch: the mtime of the queue node, set now.
    std::optional<Int64> keeper_now_ms;
    size_t mature_batches = 0;
    size_t mature_objects = 0;

    try
    {
        const Strings names = listBatches(zookeeper);
        const size_t page = multiReadBatch(zookeeper, names.size(), dead_path.size() + 16);
        for (size_t begin = 0; begin < names.size() && !(max_count > 0 && issued >= max_count); begin += page)
        {
            for (const auto & candidate : readBatchPage(zookeeper, names, begin, page))
            {
                if (max_count > 0 && issued >= max_count)
                    break;
                if (candidate.stat.numChildren > 0)
                    continue;
                if (!keeper_now_ms)
                {
                    Coordination::Stat now_stat;
                    zookeeper.set(dead_path, "", -1, &now_stat);
                    keeper_now_ms = now_stat.mtime;
                }
                /// Sequence numbers are not a promise about ctime: skip a young batch, do not stop at it.
                if (candidate.stat.ctime + delay_ms > *keeper_now_ms)
                    continue;

                /// The lease is tracked before the lock exists: whatever happens below, the lock is found by its token and released.
                auto & lease = leased[candidate.path];
                lease.token = toString(UUIDHelpers::generateV4());
                const String lock_path = fs::path(candidate.path) / "lock";

                String lock_data;
                Coordination::Stat lock_stat;
                if (zookeeper.tryCreate(lock_path, lease.token, zkutil::CreateMode::Ephemeral) != Coordination::Error::ZOK
                    || !zookeeper.tryGet(lock_path, lock_data, &lock_stat)
                    || lock_data != lease.token || lock_stat.ephemeralOwner != session_id)
                {
                    if (releaseLock(zookeeper, candidate.path, lease))
                        leased.erase(candidate.path);
                    continue;
                }
                lease.lock_stat = lock_stat;

                /// Read the batch again under our lock: another server may have rewritten it since the listing.
                String data;
                Coordination::Stat batch_stat;
                std::optional<StoredObjects> objects;
                if (zookeeper.tryGet(candidate.path, data, &batch_stat) && batch_stat.ctime + delay_ms <= lock_stat.ctime)
                {
                    try
                    {
                        objects = deserializeBatch(data);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Cannot parse a dead objects batch, skipping it");
                    }
                }

                if (!objects)
                {
                    if (releaseLock(zookeeper, candidate.path, lease))
                        leased.erase(candidate.path);
                    continue;
                }

                ++mature_batches;
                mature_objects += objects->size();
                lease.batch_stat = batch_stat;
                lease.objects = std::move(*objects);
                for (const auto & object : lease.objects)
                {
                    if (max_count > 0 && issued >= max_count)
                        break;
                    result[object] = locations;
                    ++issued;
                }
            }
        }

        if (mature_batches)
            objects_per_batch = static_cast<double>(mature_objects) / static_cast<double>(mature_batches);
    }
    catch (...)
    {
        releaseLeases(zookeeper, {});
        throw;
    }

    return result;
}

int64_t KeeperBlobManager::recordAsRemoved(zkutil::ZooKeeper & zookeeper, const StoredObjects & blobs)
{
    std::lock_guard lock(mutex);
    return releaseLeases(zookeeper, StoredObjectSet(blobs.begin(), blobs.end()));
}

bool KeeperBlobManager::releaseLock(zkutil::ZooKeeper & zookeeper, const String & batch_path, const LeasedBatch & lease) const
{
    const String lock_path = fs::path(batch_path) / "lock";
    String data;
    Coordination::Stat stat;
    if (!zookeeper.tryGet(lock_path, data, &stat))
        return true;
    if (data != lease.token || stat.ephemeralOwner != zookeeper.getClientID())
        return true;

    Coordination::Requests requests{
        makeCheckStat(lock_path, -1, stat.czxid, stat.ephemeralOwner),
        zkutil::makeRemoveRequest(lock_path, -1)};
    Coordination::Responses responses;
    return zookeeper.tryMultiNoThrow(requests, responses) == Coordination::Error::ZOK;
}

int64_t KeeperBlobManager::releaseLeases(zkutil::ZooKeeper & zookeeper, const StoredObjectSet & removed)
{
    int64_t recorded = 0;
    for (auto it = leased.begin(); it != leased.end();)
    {
        auto & [path, lease] = *it;
        bool finished = false;

        try
        {
            if (lease.batch_stat.czxid == -1)
            {
                finished = releaseLock(zookeeper, path, lease);
            }
            else
            {
                StoredObjects remaining;
                int64_t removed_here = 0;
                for (const auto & object : lease.objects)
                {
                    if (removed.contains(object))
                        ++removed_here;
                    else
                        remaining.push_back(object);
                }

                /// Rules for a parent with an ephemeral `lock` child: check the parent instance and our own lock instance in the same multi.
                const String lock_path = fs::path(path) / "lock";
                Coordination::Requests requests;
                requests.push_back(makeCheckStat(path, lease.batch_stat.version, lease.batch_stat.czxid));
                requests.push_back(makeCheckStat(lock_path, -1, lease.lock_stat.czxid, lease.lock_stat.ephemeralOwner));
                if (remaining.empty())
                {
                    requests.push_back(zkutil::makeRemoveRequest(lock_path, -1));
                    requests.push_back(zkutil::makeRemoveRequest(path, -1));
                }
                else
                {
                    if (removed_here)
                        requests.push_back(zkutil::makeSetRequest(path, serializeBatch(remaining), -1));
                    requests.push_back(zkutil::makeRemoveRequest(lock_path, -1));
                }

                Coordination::Responses responses;
                ProfileEvents::increment(ProfileEvents::MetadataFromKeeperCleanupTransactionCommit);
                if (std::exchange(lease.is_commit_tried, true))
                    ProfileEvents::increment(ProfileEvents::MetadataFromKeeperCleanupTransactionCommitRetry);
                auto code = zookeeper.tryMultiNoThrow(requests, responses);
                if (code == Coordination::Error::ZOK)
                {
                    recorded += removed_here;
                    finished = true;
                }
                else if (!Coordination::isHardwareError(code))
                {
                    /// The batch or our lock changed. Removing the same objects again later is harmless (removeObjectsIfExist).
                    LOG_WARNING(log, "Dead objects batch {} changed under our lock ({}), releasing only the lock", path, code);
                    finished = releaseLock(zookeeper, path, lease);
                }
            }
        }
        catch (...)
        {
            try
            {
                tryLogCurrentException(log, "Cannot finish a dead objects batch, will retry");
            }
            catch (...) // NOLINT(bugprone-empty-catch): the lease is kept and retried; nothing else to do
            {
            }
        }

        it = finished ? leased.erase(it) : std::next(it);
    }
    return recorded;
}

void KeeperBlobManager::rememberEnqueued(
    const StoredObjects & objects, const Coordination::Responses & responses, size_t first_enqueue_response) noexcept
{
    std::lock_guard lock(remembered_mutex);
    try
    {
        for (size_t i = 0; i < objects.size(); ++i)
        {
            const size_t response_index = first_enqueue_response + i / MAX_OBJECTS_IN_BATCH;
            if (response_index >= responses.size())
                break;
            const auto * created = dynamic_cast<const Coordination::CreateResponse *>(responses[response_index].get());
            if (!created || created->path_created.empty())
                continue;

            auto [it, inserted] = remembered_batches.insert_or_assign(objects[i].remote_path, created->path_created);
            if (inserted)
                remembered_order.push_back(it->first);
        }
        while (remembered_order.size() > MAX_REMEMBERED_OBJECTS)
        {
            remembered_batches.erase(remembered_order.front());
            remembered_order.pop_front();
        }
    }
    catch (...)
    {
        /// A failed allocation may have left the map and the order out of step, so the bound would no longer hold: start over.
        /// Only waiting for these objects is lost; the commit is done and must not fail. clear() does not allocate.
        remembered_batches.clear();
        remembered_order.clear();
    }
}

bool KeeperBlobManager::hasPendingRemovalBlobs(zkutil::ZooKeeper & zookeeper, const StoredObjects & blobs, UInt64 delay_seconds)
{
    /// Batch node -> our keys in it.
    std::map<String, std::unordered_set<String>> batches;
    {
        std::lock_guard lock(remembered_mutex);
        for (const auto & blob : blobs)
            if (auto it = remembered_batches.find(blob.remote_path); it != remembered_batches.end())
                batches[it->second].insert(blob.remote_path);
    }

    auto forget = [&](const std::unordered_set<String> & keys)
    {
        std::lock_guard lock(remembered_mutex);
        for (const auto & key : keys)
            remembered_batches.erase(key);   /// remembered_order keeps the key until it is trimmed; erasing a missing key is a no-op
    };

    const Int64 delay_ms = static_cast<Int64>(delay_seconds) * 1000;
    std::optional<Int64> keeper_now_ms;
    bool pending = false;

    for (auto & [batch_path, keys] : batches)
    {
        String data;
        Coordination::Stat stat;
        if (!zookeeper.tryGet(batch_path, data, &stat))
        {
            forget(keys);
            continue;
        }

        StoredObjects objects;
        try
        {
            objects = deserializeBatch(data);
        }
        catch (...)
        {
            continue;
        }

        std::unordered_set<String> still_there;
        for (const auto & object : objects)
            if (keys.contains(object.remote_path))
                still_there.insert(object.remote_path);
        if (still_there.size() != keys.size())
        {
            std::unordered_set<String> removed;
            for (const auto & key : keys)
                if (!still_there.contains(key))
                    removed.insert(key);
            forget(removed);
        }
        if (still_there.empty())
            continue;

        if (!keeper_now_ms)
        {
            Coordination::Stat now_stat;
            zookeeper.set(dead_path, "", -1, &now_stat);
            keeper_now_ms = now_stat.mtime;
        }
        if (stat.ctime + delay_ms <= *keeper_now_ms)
            pending = true;
    }
    return pending;
}

int64_t KeeperBlobManager::getDeadBlobsQueueEstimate(zkutil::ZooKeeper & zookeeper) const
{
    Coordination::Stat stat;
    if (!zookeeper.exists(dead_path, &stat))
        return 0;
    return static_cast<int64_t>(static_cast<double>(stat.numChildren) * objects_per_batch.load());
}

bool KeeperBlobManager::tryReclaimPendingCopyRecord(
    zkutil::ZooKeeper & zookeeper, const String & record_path, const Coordination::Stat & stat, const StoredObjects & objects) const
{
    /// CheckStat + Remove + the dead-queue creates: exactly one reclaimer can win the node instance, and the objects are
    /// enqueued in the same multi, so a reclaimer that wins never loses the objects it took ownership of.
    Coordination::Requests requests;
    requests.push_back(makeCheckStat(record_path, stat.version, stat.czxid));
    requests.push_back(zkutil::makeRemoveRequest(record_path, -1));
    addEnqueueRequests(objects, requests);

    Coordination::Responses responses;
    try
    {
        return zookeeper.tryMultiNoThrow(requests, responses) == Coordination::Error::ZOK;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot reclaim a pending copy record, will retry");
        return false;
    }
}

size_t KeeperBlobManager::reclaimTerminalPendingCopyRecords(
    zkutil::ZooKeeper & zookeeper, const String & namespace_path, UInt64 min_age_seconds, const std::function<bool(const String &)> & in_flight_checker) const
{
    Strings children;
    try
    {
        children = zookeeper.getChildren(namespace_path);
    }
    catch (const Coordination::Exception & e)
    {
        if (e.code == Coordination::Error::ZNONODE)
            return 0;
        throw;
    }
    if (children.empty())
        return 0;

    /// Keeper time: the mtime of the namespace node, set right now.
    Coordination::Stat now_stat;
    zookeeper.set(namespace_path, "", -1, &now_stat);
    const Int64 min_age_ms = static_cast<Int64>(min_age_seconds) * 1000;

    size_t reclaimed = 0;
    const size_t read_batch = multiReadBatch(zookeeper, children.size(), namespace_path.size() + 64);
    for (size_t begin = 0; begin < children.size(); begin += read_batch)
    {
        Strings paths;
        for (size_t i = begin; i < std::min(children.size(), begin + read_batch); ++i)
            paths.push_back(fs::path(namespace_path) / children[i]);

        auto responses = zookeeper.tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error != Coordination::Error::ZOK)
                continue;
            const auto & stat = responses[i].stat;

            PendingCopyRecord record;
            try
            {
                record = parsePendingCopyRecord(responses[i].data);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot parse a pending copy record, skipping it");
                continue;
            }
            /// The record id must match the leaf of the node: a record moved to a wrong path is not consumed.
            if (record.record_id != children[begin + i])
                continue;

            /// A record a transaction of this process still handles is left to it, whatever its state: an aborted one is being
            /// finished by dropCopiedObjects() right now (it removes the objects itself, then the record).
            if (in_flight_checker && in_flight_checker(paths[i]))
                continue;
            /// aborted is terminal; prepared becomes terminal only after the safe age.
            /// The age and the in-flight set are scheduling only: the final proof is the CheckStat CAS below.
            if (record.state == PendingCopyRecord::STATE_PREPARED && stat.ctime + min_age_ms > now_stat.mtime)
                continue;

            if (tryReclaimPendingCopyRecord(zookeeper, paths[i], stat, record.objects))
                ++reclaimed;
        }
    }

    if (reclaimed)
        LOG_INFO(log, "Reclaimed {} pending copy records under {}", reclaimed, namespace_path);
    return reclaimed;
}

}
