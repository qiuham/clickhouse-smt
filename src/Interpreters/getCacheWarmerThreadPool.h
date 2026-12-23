#pragma once

#include <Common/ThreadPool.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

/// The process-level pool of the SharedMergeTree filesystem-cache warmer (G04), sized by the global
/// default of `cache_warmer_threads` read from `context`. Returns nullptr when that setting is 0 (the
/// warmer is disabled) or when the pool was already shut down. The size is fixed at the first effective
/// non-zero value; a later config change does not replace a running pool.
///
/// Declared here (not in Context.h) so that touching the warmer does not rebuild the whole server. The
/// pool itself is a process-level singleton defined in getCacheWarmerThreadPool.cpp.
ThreadPool * getCacheWarmerThreadPool(const ContextPtr & context);

/// Waits for the pool jobs and destroys the pool. Called from ContextSharedPart's destructor, which runs
/// after the tables drained and before GlobalThreadPool::shutdown(). Idempotent and non-throwing.
void shutdownCacheWarmerThreadPool();

}
