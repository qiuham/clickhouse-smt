#include <Interpreters/SharedCatalog/SharedCatalogCleaner.h>

#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <base/sort.h>

#include <algorithm>
#include <ctime>
#include <utility>


namespace CurrentMetrics
{
    extern const Metric SharedCatalogDropZooKeeperThreads;
    extern const Metric SharedCatalogDropZooKeeperThreadsActive;
    extern const Metric SharedCatalogDropZooKeeperThreadsScheduled;
}

namespace DB
{

namespace
{

constexpr UInt64 ROUND_MS = 5 * 1000;
constexpr UInt64 INTENTIONS_PERIOD_MS = 60 * 1000;
constexpr UInt64 RETRY_AFTER_ERROR_MS = 10 * 1000;
constexpr UInt64 RETRY_AFTER_SNAPSHOT_MS = 5 * 60 * 1000;
/// Also how often the message about it is repeated.
constexpr UInt64 RETRY_AFTER_STOP_MS = 10 * 60 * 1000;

}

std::vector<CatalogUnknownObject> CatalogStuckIntentions::observe(const std::vector<CatalogUnknownObject> & objects, UInt64 now_ms)
{
    std::map<UUID, Observation> current;
    std::vector<CatalogUnknownObject> stuck;
    for (const auto & object : objects)
    {
        if (object.has_intention_lock)
            continue;
        const auto & identity = object.object.identity;
        const auto it = observations.find(identity.uuid);
        const bool is_same = it != observations.end() && it->second.identity == identity;
        const UInt64 since_ms = is_same ? it->second.since_ms : now_ms;
        current.emplace(identity.uuid, Observation{.identity = identity, .since_ms = since_ms});
        if (now_ms - since_ms >= MIN_OBSERVED_MS)
            stuck.push_back(object);
    }
    observations = std::move(current);
    return stuck;
}

bool CatalogStuckIntentions::isOld(const CatalogUnknownObject & object, int64_t keeper_now_ms, UInt64 timeout_seconds)
{
    return keeper_now_ms > object.create_time_ms
        && static_cast<UInt64>(keeper_now_ms - object.create_time_ms) / 1000 >= timeout_seconds;
}

SharedCatalogCleaner::SharedCatalogCleaner(
    ContextPtr global_context, SharedCatalogConnectionPtr connection_, CatalogStateFetcher & fetcher_)
    : connection(std::move(connection_))
    , fetcher(fetcher_)
    , log(getLogger("SharedCatalogCleaner"))
    , remover(std::move(global_context), connection, fetcher, [this] { return need_stop.load(); })
    , pool(CurrentMetrics::SharedCatalogDropZooKeeperThreads, CurrentMetrics::SharedCatalogDropZooKeeperThreadsActive,
        CurrentMetrics::SharedCatalogDropZooKeeperThreadsScheduled, connection->settings.drop_zookeeper_threads)
{
}

SharedCatalogCleaner::~SharedCatalogCleaner()
{
    shutdown();
}

void SharedCatalogCleaner::startup()
{
    if (!thread)
        thread = std::make_unique<ThreadFromGlobalPool>([this] { run(); });
}

void SharedCatalogCleaner::shutdown()
{
    need_stop = true;
    wake_event.set();
    if (thread && thread->joinable())
        thread->join();
    thread.reset();
    pool.wait();
}

void SharedCatalogCleaner::run()
{
    setThreadName(ThreadName::DROP_TABLES);
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogCleaner::run");
    UInt64 intentions_checked_ms = 0;
    while (!need_stop)
    {
        wake_event.tryWait(ROUND_MS);
        if (need_stop)
            break;
        try
        {
            /// The last known state may be wrong then, and nothing may be removed because of it.
            if (fetcher.getUnavailableReason())
                continue;
            startRemovals();
            if (const UInt64 now_ms = uptime.elapsedMilliseconds(); now_ms - intentions_checked_ms >= INTENTIONS_PERIOD_MS)
            {
                intentions_checked_ms = now_ms;
                cancelStuckIntentions();
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot look for what has to be removed from the Shared Catalog, it will be tried again");
        }
    }
}

void SharedCatalogCleaner::startRemovals()
{
    const auto state = fetcher.getSnapshot().target;
    if (!state)
        return;
    const auto found = findCatalogRemovals(*state, static_cast<UInt64>(std::time(nullptr)));

    /// Every server has an order of its own, so they rarely compete for the same object.
    std::vector<std::pair<UInt64, UUID>> uuids;
    for (const auto & uuid : found)
    {
        SipHash hash;
        hash.update(connection->settings.replica_name);
        hash.update(uuid.toUnderType());
        uuids.emplace_back(hash.get64(), uuid);
    }
    ::sort(uuids.begin(), uuids.end());

    std::lock_guard lock(mutex);
    std::erase_if(postponed, [&](const auto & entry)
    {
        if (std::ranges::find(found, entry.first) == found.end())
            return true;
        const auto object = state->tryGet(entry.first);
        return !object || object->identity != entry.second.identity;
    });
    const UInt64 now_ms = uptime.elapsedMilliseconds();
    for (const auto & [_, uuid] : uuids)
    {
        if (const auto it = postponed.find(uuid); it != postponed.end() && it->second.until_ms > now_ms)
            continue;
        if (!running.insert(uuid).second)
            continue;
        /// If all threads are busy, the rest is left to the next round, and to the other servers.
        if (!pool.trySchedule([this, uuid] { remove(uuid); }))
        {
            running.erase(uuid);
            break;
        }
    }
}

void SharedCatalogCleaner::remove(const UUID & uuid)
{
    setThreadName(ThreadName::DROP_TABLES);
    UInt64 delay_ms = 0;
    bool need_next_round = false;
    try
    {
        switch (remover.remove(uuid))
        {
            case CatalogRemover::Outcome::Removed:
            case CatalogRemover::Outcome::Progress:
                need_next_round = true;
                break;
            case CatalogRemover::Outcome::Nothing:
                break;
            case CatalogRemover::Outcome::SnapshotLocked:
                delay_ms = RETRY_AFTER_SNAPSHOT_MS;
                break;
            case CatalogRemover::Outcome::Stopped:
                delay_ms = RETRY_AFTER_STOP_MS;
                break;
        }
    }
    catch (...)
    {
        if (!need_stop)
            tryLogCurrentException(log, "The removal of object " + toString(uuid) + " of the Shared Catalog has failed, it will be continued");
        delay_ms = RETRY_AFTER_ERROR_MS;
    }

    {
        std::lock_guard lock(mutex);
        running.erase(uuid);
        const auto state = fetcher.getSnapshot().target;
        const auto object = state ? state->tryGet(uuid) : nullptr;
        if (delay_ms && object)
            postponed[uuid] = {.until_ms = uptime.elapsedMilliseconds() + delay_ms, .identity = object->identity};
        else
            postponed.erase(uuid);
    }
    if (need_next_round)
        wake();
}

void SharedCatalogCleaner::cancelStuckIntentions()
{
    const auto state = fetcher.getSnapshot().target;
    if (!state)
        return;
    auto objects = readUnknownCatalogObjects(
        connection->session->get(), connection->session->getPaths(), connection->settings.read_limits, *state);
    std::erase_if(objects, [](const auto & object) { return object.object.record.stage != CatalogObjectStage::Intention; });
    const auto stuck = stuck_intentions.observe(objects, uptime.elapsedMilliseconds());
    if (stuck.empty())
        return;

    const int64_t keeper_now_ms = connection->replica->getKeeperTimeMs();
    for (const auto & object : stuck)
    {
        if (!CatalogStuckIntentions::isOld(object, keeper_now_ms, connection->settings.intention_timeout_seconds))
            continue;
        try
        {
            remover.cancelIntention(object.object);
        }
        catch (...)
        {
            /// Another server was faster, or the creator is back.
            tryLogCurrentException(log, "Cannot cancel the creation of object " + toString(object.object.identity.uuid), LogsLevel::information);
        }
    }
}

}
