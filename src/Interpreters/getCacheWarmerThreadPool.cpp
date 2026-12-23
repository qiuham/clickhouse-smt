#include <Interpreters/getCacheWarmerThreadPool.h>

#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Common/CurrentMetrics.h>
#include <Common/logger_useful.h>

namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeThreads;
    extern const Metric SharedMergeTreeThreadsActive;
    extern const Metric SharedMergeTreeThreadsScheduled;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 cache_warmer_threads;
}

namespace
{

std::mutex pool_mutex;
std::shared_ptr<ThreadPool> cache_warmer_pool;
bool cache_warmer_pool_shut_down = false;

}

ThreadPool * getCacheWarmerThreadPool(const ContextPtr & context)
{
    if (!context)
        return nullptr;
    /// The warmer reads the global default of the session setting (the pool is shared by all tables, and
    /// a per-query override must not change it). 0 disables the warmer: no pool is created then.
    const size_t pool_size = context->getSettingsRef()[Setting::cache_warmer_threads].value;
    if (pool_size == 0)
        return nullptr;

    std::lock_guard lock(pool_mutex);
    if (cache_warmer_pool_shut_down)
        return nullptr;
    if (!cache_warmer_pool)
    {
        /// Fixed at the first effective non-zero value; a later config change does not replace a running
        /// pool (a replacement could be destroyed on one of its own worker threads).
        cache_warmer_pool = std::make_shared<ThreadPool>(
            CurrentMetrics::SharedMergeTreeThreads,
            CurrentMetrics::SharedMergeTreeThreadsActive,
            CurrentMetrics::SharedMergeTreeThreadsScheduled,
            pool_size,
            /*max_free_threads_=*/ pool_size,
            /*queue_size_=*/ pool_size * 32,
            /*shutdown_on_exception_=*/ false);
    }
    return cache_warmer_pool.get();
}

void shutdownCacheWarmerThreadPool()
{
    std::shared_ptr<ThreadPool> pool;
    {
        std::lock_guard lock(pool_mutex);
        cache_warmer_pool_shut_down = true;
        pool = std::move(cache_warmer_pool);
    }
    /// Wait and destroy outside the lock, and never on a pool worker thread (this runs on the context
    /// destructor after the tables drained).
    if (pool)
    {
        try
        {
            pool->wait();
        }
        catch (...)
        {
            tryLogCurrentException("CacheWarmerThreadPool");
        }
    }
}

}
