#pragma once

#include <atomic>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>

#include <base/defines.h>
#include <Common/Logger.h>
#include <Common/ThreadPool.h>

namespace DB
{

class IMergeTreeDataPart;
class StorageSharedMergeTree;

/// The filesystem-cache warmer of one SharedMergeTree table (G04, phase 2): pulls the logical data
/// files of a part that just became Active into the local filesystem cache in the background, so the
/// first SELECT does not pay the remote download. [Inferred] A descriptive name, not an official class.
///
/// Scheduling model: a process-level shared pool (see getCacheWarmerThreadPool in
/// Interpreters/getCacheWarmerThreadPool.h), sized by the global default of `cache_warmer_threads` (0 disables
/// the warmer entirely). Every table has its own bounded queue of parts (held by std::weak_ptr, so a
/// FORGET + re-create under the same name is a different instance and the old task is skipped) and a
/// small per-table concurrency cap. `enqueue` never blocks and never throws: it is called after
/// switchSharedParts() (outside the parts lock, but the caller may still hold the switch mutex), and a
/// full queue or a full pool just drops the part.
class SharedMergeTreeCacheWarmer
{
public:
    explicit SharedMergeTreeCacheWarmer(StorageSharedMergeTree & storage_);
    ~SharedMergeTreeCacheWarmer();

    /// Activation (the constructor and the restarting thread on re-activation): recompute the enabled
    /// state and clear the stopped state. Must run before the parts of the round are switched, so their
    /// switch enqueues them.
    void start();

    /// ALTER ... SETTINGS: recompute the enabled state. Turning `cache_populated_by_fetch` off drops the
    /// queue and makes the in-flight reads bail; it does NOT clear the stopped state of a partialShutdown.
    void onSettingsChanged();

    /// SYSTEM RESTART REPLICA / shutdown: stop accepting, drop the queue, and wait for the in-flight jobs
    /// of this table to drain (the pool is process-level and is not stopped here). Non-throwing.
    void partialShutdown() noexcept;

    /// Non-blocking, non-throwing. The part just became Active (local sink/merge parts already have
    /// `is_prewarmed = true` and are filtered here).
    void enqueue(const std::shared_ptr<const IMergeTreeDataPart> & part) noexcept;

private:
    /// The pool is captured by each scheduled job and passed down, so finishOneJob() never looks up (and
    /// thus never replaces) the process pool on one of its own worker threads. The pool outlives the
    /// tables (owned by the shared context part), so the pointer stays valid for the whole job.
    void warm(const std::weak_ptr<const IMergeTreeDataPart> & part, ThreadPool * pool) noexcept;
    void finishOneJob(ThreadPool * pool) noexcept;
    /// Recomputes `enabled` from the table setting, the disk having a filesystem cache, and the pool.
    void recomputeEnabled();

    StorageSharedMergeTree & storage;
    LoggerPtr log;

    /// Whether prewarming is on. When it is off, enqueue drops, warm bails between files, and
    /// finishOneJob does not dispatch the next queued part.
    std::atomic<bool> enabled {false};
    /// Set by partialShutdown(), cleared only by start() (a full activation), never by onSettingsChanged.
    std::atomic<bool> stopped {false};
    /// Logged once per table when the setting is on but the disk has no filesystem cache.
    std::atomic<bool> no_cache_logged {false};
    /// The zero-match INFO is logged once per table activation (not once per part).
    std::atomic<bool> zero_match_logged {false};

    /// The per-table bounded queue of parts and the per-table concurrency cap. `in_flight` counts the
    /// parts currently warming (one job per part); the completion of a job pulls the next part from the
    /// queue, so a table cannot flood the shared pool. `drained_cv` is notified when in_flight reaches 0.
    std::mutex mutex;
    std::condition_variable drained_cv;
    size_t in_flight = 0;
    std::deque<std::weak_ptr<const IMergeTreeDataPart>> queue;

    /// Per-table concurrency cap and queue bound (inferred; not a setting).
    static constexpr size_t MAX_IN_FLIGHT_PER_TABLE = 4;
    static constexpr size_t MAX_QUEUE_PER_TABLE = 1024;
};

}
