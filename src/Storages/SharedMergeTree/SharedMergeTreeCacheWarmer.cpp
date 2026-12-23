#include <Storages/SharedMergeTree/SharedMergeTreeCacheWarmer.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeDataPartState.h>
#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Common/re2.h>
#include <Interpreters/Context.h>
#include <Interpreters/getCacheWarmerThreadPool.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <IO/ReadBufferFromFileBase.h>

#include <chrono>
#include <filesystem>
#include <thread>

namespace ProfileEvents
{
    extern const Event CacheWarmerBytesDownloaded;
    extern const Event CacheWarmerDataPartsDownloaded;
}

namespace CurrentMetrics
{
    extern const Metric CacheWarmerBytesInProgress;
}

namespace FailPoints
{
    extern const char cache_warmer_stall[];
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool cache_populated_by_fetch;
}

namespace
{

namespace fs = std::filesystem;

/// The physical cache range backing (part of) a logical file: the key is the object's remote path, the
/// range is the intersection of the file's logical interval with that object's byte range, and the origin
/// is the one the normal read path uses for the object (so a split cache's system/data segment type is kept).
struct RemoteRange
{
    String remote_path;
    String local_path;
    FileCache::OriginInfo origin;
    size_t offset = 0;
    size_t size = 0;
};

/// Returns the physical ranges that must be DOWNLOADED in the filesystem cache for the logical file
/// `name` to be considered warm, or an empty vector when the file is inline (no remote objects).
///
/// For a Wide/Compact file the whole file is one object [0, size). For a Packed part the logical member
/// (including `skp_idx.packed`, which the iterator yields as one member, not its inner substreams) lives
/// inside the single `data.packed` object at [member_offset, member_offset + member_size). A separately
/// written file of a Packed part (a projection, delete-on-destroy.txt, ...) is its own object, resolved
/// with getActualFileNameOnDisk(). A multi-object file is split by the real per-object byte ranges: the
/// logical interval is intersected with each object's [obj_start, obj_start + bytes_size), and the result
/// offset is relative to that object (lo - obj_start).
std::vector<RemoteRange> getRemoteRanges(
    const IDataPartStorage & storage, const String & name, const DiskPtr & disk, FileCache & cache)
{
    size_t logical_offset = 0;
    size_t logical_size = storage.getFileSize(name);
    String object_path = fs::path(storage.getRelativePath()) / name;

    if (isPackedPartStorage(storage))
    {
        const auto & packed = dynamic_cast<const DataPartStorageOnDiskPacked &>(storage);
        const auto file_offset = packed.getFileOffsetAndSize(name);
        logical_offset = file_offset.offset;
        logical_size = file_offset.size;
        object_path = fs::path(storage.getRelativePath()) / packed.getActualFileNameOnDisk(name);
    }

    const auto objects = disk->getStorageObjects(object_path);
    if (objects.empty())
        return {};   /// Inline: no remote objects, nothing to download.

    std::vector<RemoteRange> result;
    result.reserve(objects.size());
    const size_t logical_end = logical_offset + logical_size;
    size_t obj_start = 0;
    for (const auto & object : objects)
    {
        const size_t object_size = object.bytes_size == StoredObject::UnknownSize
            ? (logical_end - obj_start)
            : static_cast<size_t>(object.bytes_size);
        const size_t obj_end = obj_start + object_size;
        const size_t lo = std::max(logical_offset, obj_start);
        const size_t hi = std::min(logical_end, obj_end);
        if (hi > lo)
            result.push_back(RemoteRange{
                object.remote_path,
                object.local_path,
                cache.getCommonOriginWithSegmentKeyType(fs::path(object_path)),
                lo - obj_start,
                hi - lo});
        obj_start = obj_end;
        if (obj_start >= logical_end)
            break;
    }
    return result;
}

size_t downloadedBytes(FileCache & cache, const std::vector<RemoteRange> & ranges)
{
    size_t downloaded = 0;
    for (const auto & range : ranges)
        downloaded += cache.getDownloadedSize(
            FileCacheKey::fromPath(range.remote_path), range.offset, range.size, range.origin);
    return downloaded;
}

}

SharedMergeTreeCacheWarmer::SharedMergeTreeCacheWarmer(StorageSharedMergeTree & storage_)
    : storage(storage_)
    , log(getLogger(storage.getStorageID().getFullTableName() + " (SharedMergeTreeCacheWarmer)"))
{
}

SharedMergeTreeCacheWarmer::~SharedMergeTreeCacheWarmer()
{
    partialShutdown();
}

void SharedMergeTreeCacheWarmer::recomputeEnabled()
{
    const bool fetch_enabled = (*storage.getSettings())[MergeTreeSetting::cache_populated_by_fetch];
    const auto disk = storage.getSharedDisk();
    const bool has_cache = disk && disk->supportsCache();

    ThreadPool * pool = nullptr;
    if (fetch_enabled && has_cache)
        pool = getCacheWarmerThreadPool(Context::getGlobalContextInstance());

    if (fetch_enabled && !has_cache && !no_cache_logged.exchange(true))
        LOG_INFO(log, "The setting `cache_populated_by_fetch` is enabled, but the disk {} has no filesystem cache; "
            "the cache warmer does nothing", disk ? disk->getName() : "<none>");

    enabled.store(fetch_enabled && has_cache && pool != nullptr, std::memory_order_relaxed);
}

void SharedMergeTreeCacheWarmer::start()
{
    recomputeEnabled();
    stopped.store(false, std::memory_order_relaxed);
    zero_match_logged.store(false, std::memory_order_relaxed);
}

void SharedMergeTreeCacheWarmer::onSettingsChanged()
{
    recomputeEnabled();
    if (!enabled.load(std::memory_order_relaxed))
    {
        /// Turning the setting off cancels the pending parts; the in-flight jobs notice `enabled == false`
        /// between files and bail. The stopped state of a partialShutdown is deliberately left untouched.
        std::lock_guard lock(mutex);
        queue.clear();
    }
}

void SharedMergeTreeCacheWarmer::partialShutdown() noexcept
{
    stopped.store(true, std::memory_order_relaxed);
    {
        std::lock_guard lock(mutex);
        queue.clear();
    }
    /// Wait for this table's in-flight jobs to drain (the pool is process-level and stays alive). Never
    /// waits on a worker thread for itself: the draining job does not call partialShutdown().
    try
    {
        std::unique_lock lock(mutex);
        drained_cv.wait(lock, [&] { return in_flight == 0; });
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }
}

void SharedMergeTreeCacheWarmer::enqueue(const std::shared_ptr<const IMergeTreeDataPart> & part) noexcept
{
    bool took_slot = false;
    try
    {
        if (!enabled.load(std::memory_order_relaxed) || stopped.load(std::memory_order_relaxed))
            return;
        if (!part || part->is_prewarmed.load(std::memory_order_relaxed))
            return;

        std::weak_ptr<const IMergeTreeDataPart> weak(part);
        {
            std::lock_guard lock(mutex);
            /// Re-check under the lock: a partialShutdown()/onSettingsChanged() may have raced the fast check.
            if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
                return;
            if (in_flight >= MAX_IN_FLIGHT_PER_TABLE)
            {
                if (queue.size() >= MAX_QUEUE_PER_TABLE)
                    return;   /// The per-table queue is full: drop, never block the switch.
                queue.push_back(std::move(weak));
                return;
            }
            ++in_flight;
            took_slot = true;
        }

        ThreadPool * pool = getCacheWarmerThreadPool(Context::getGlobalContextInstance());

        if (!pool || !pool->trySchedule([this, weak, pool] { warm(weak, pool); }))
            finishOneJob(pool);   /// Returns our slot and pulls the next queued part.
    }
    catch (...)
    {
        /// The switch already happened; an enqueue failure must not break it. Return the slot if it was taken.
        if (took_slot)
        {
            try
            {
                finishOneJob(nullptr);
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
            }
        }
    }
}

void SharedMergeTreeCacheWarmer::finishOneJob(ThreadPool * pool) noexcept
{
    try
    {
        while (true)
        {
            std::weak_ptr<const IMergeTreeDataPart> next;
            {
                std::lock_guard lock(mutex);
                if (in_flight)
                    --in_flight;
                if (in_flight == 0)
                    drained_cv.notify_all();

                /// After a cancel/disable, do not dispatch the next queued part; the queue is already cleared
                /// by partialShutdown()/onSettingsChanged(), and the in-flight slots wind down to zero.
                if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
                    return;
                if (in_flight >= MAX_IN_FLIGHT_PER_TABLE || queue.empty())
                    return;

                next = queue.front();
                queue.pop_front();
                ++in_flight;
            }

            /// FORGET + a re-created part under the same name is another instance: drop the stale one.
            if (next.expired())
                continue;

            /// On a schedule failure (a full pool, or no pool), the loop top returns the slot and the next
            /// queued part is tried, so the remaining queue always has an executor until it drains.
            if (!pool || !pool->trySchedule([this, next, pool] { warm(next, pool); }))
                continue;
            return;
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
    }
}

void SharedMergeTreeCacheWarmer::warm(const std::weak_ptr<const IMergeTreeDataPart> & weak, ThreadPool * pool) noexcept
{
    SCOPE_EXIT({ finishOneJob(pool); });

    try
    {
        if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
            return;
        auto part = weak.lock();
        if (!part)
            return;   /// FORGET + a re-created part of the same name is a different instance.
        if (part->getState() != MergeTreeDataPartState::Active)
            return;
        if (part->is_prewarmed.load(std::memory_order_relaxed))
            return;

        /// Simulate a stuck warmer (a hung remote read). Released by disabling the failpoint or by a
        /// partialShutdown (`stopped`); the switch that enqueued this part is never blocked (enqueue is
        /// non-blocking) and the parts keep installing while the warmer is stalled.
        fiu_do_on(FailPoints::cache_warmer_stall,
        {
            while (fiu_fail(FailPoints::cache_warmer_stall)
                && enabled.load(std::memory_order_relaxed)
                && !stopped.load(std::memory_order_relaxed))
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
        });
        if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
            return;

        const auto & part_storage = part->getDataPartStorage();
        auto cache_name = part_storage.getCacheName();
        if (!cache_name)
            return;
        FileCachePtr cache = FileCacheFactory::instance().get(*cache_name);
        const auto disk = storage.getSharedDisk();

        auto read_settings = storage.getContext()->getReadSettings();
        /// Keep the throttlers of the background context; force the filesystem cache and disable the
        /// passive-cache and distributed-cache paths (the warmer must actually fill the local cache).
        read_settings.enable_filesystem_cache = true;
        read_settings.filesystem_cache_settings.read_if_exists_otherwise_bypass = false;
        read_settings.read_through_distributed_cache = false;

        auto regexp_version = storage.getFilenameRegexpForCachePrewarming();
        const re2::RE2 * regexp = regexp_version.get();

        bool any_matched = false;

        auto warm_files_of_storage = [&](const IDataPartStorage & file_storage) -> bool
        {
            for (auto it = file_storage.iterate(); it->isValid(); it->next())
            {
                if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
                    return false;
                if (!it->isFile())
                    continue;
                const String name = it->name();
                if (regexp && !re2::RE2::FullMatch(name, *regexp))
                    continue;
                any_matched = true;

                auto ranges = getRemoteRanges(file_storage, name, disk, *cache);
                if (ranges.empty())
                    continue;   /// Inline: no bytes to download, complete by definition.

                size_t file_bytes = 0;
                for (const auto & range : ranges)
                    file_bytes += range.size;
                if (file_bytes == 0)
                    continue;   /// Zero-length: nothing to download.

                /// A full cache hit is complete and does not count towards CacheWarmerBytesDownloaded.
                const size_t downloaded_before = downloadedBytes(*cache, ranges);
                if (downloaded_before >= file_bytes)
                    continue;

                /// The bytes still missing are what the download has in progress.
                const size_t missing = file_bytes - downloaded_before;
                CurrentMetrics::add(CurrentMetrics::CacheWarmerBytesInProgress, missing);
                SCOPE_EXIT({ CurrentMetrics::sub(CurrentMetrics::CacheWarmerBytesInProgress, missing); });

                auto buf = file_storage.readFile(name, read_settings, std::nullopt);
                /// Consume the buffer in chunks (not `while (!eof()) next()`: eof() refills the buffer and a
                /// following next() would violate the hasPendingData() contract), checking the stop state
                /// between chunks so a large download is cancellable.
                while (!buf->eof())
                {
                    if (const size_t available = buf->available())
                        buf->ignore(available);
                    if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
                        return false;
                }

                /// Count only the bytes this task actually downloaded (a partial hit or a concurrent query
                /// may have filled some of the range), independent of whether a later file fails.
                const size_t downloaded_after = downloadedBytes(*cache, ranges);
                if (downloaded_after > downloaded_before)
                    ProfileEvents::increment(ProfileEvents::CacheWarmerBytesDownloaded, downloaded_after - downloaded_before);

                if (downloaded_after < file_bytes)
                    return false;   /// Cache full / bypassed / partial: not warm, stop.
            }
            return true;
        };

        if (!warm_files_of_storage(part_storage))
            return;

        /// Projections are stored next to the part (for Packed parts too); their files are warmed as part
        /// of "the whole part".
        for (const auto & [proj_name, proj_part] : part->getProjectionParts())
        {
            if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
                return;
            if (!warm_files_of_storage(proj_part->getDataPartStorage()))
                return;
        }

        if (!any_matched)
        {
            if (!zero_match_logged.exchange(true))
                LOG_INFO(log, "No file of part {} matches `cache_populated_by_fetch_filename_regexp`; the part is not marked prewarmed",
                    part->name);
            return;
        }

        /// Re-confirm after the reads: the part may have been removed/replaced, or a stop/disable may have
        /// raced the last file.
        if (stopped.load(std::memory_order_relaxed) || !enabled.load(std::memory_order_relaxed))
            return;
        if (part->getState() != MergeTreeDataPartState::Active)
            return;

        ProfileEvents::increment(ProfileEvents::CacheWarmerDataPartsDownloaded, 1);
        part->is_prewarmed.store(true, std::memory_order_relaxed);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot prewarm a part into the filesystem cache");
    }
}

}
