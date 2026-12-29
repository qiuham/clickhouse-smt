#include <Interpreters/SharedCatalog/SharedCatalogStateFetcher.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <utility>

#include <fmt/format.h>


namespace ProfileEvents
{
    extern const Event SharedCatalogStateFetchFullFallback;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int NO_ZOOKEEPER;
    extern const int UNKNOWN_FORMAT;
}

namespace
{

/// To read a consistent pair of versions after `sync`.
constexpr size_t MAX_VERSION_READS = 3;

constexpr UInt64 POLL_PERIOD_MS = 10'000;
constexpr UInt64 MIN_RETRY_DELAY_MS = 1000;
constexpr UInt64 MAX_RETRY_DELAY_MS = 10'000;
constexpr size_t MAX_INCREMENTAL_FAILURES = 5;
constexpr size_t MAX_FULL_ATTEMPTS = 5;
constexpr UInt64 UNAVAILABLE_RETRY_PERIOD_MS = 60'000;
constexpr double UNAVAILABLE_WARNING_PERIOD_SECONDS = 60;

UInt64 getRetryDelay(size_t failures)
{
    UInt64 delay = MIN_RETRY_DELAY_MS;
    for (size_t i = 1; i < failures && delay < MAX_RETRY_DELAY_MS; ++i)
        delay *= 2;
    return std::min(delay, MAX_RETRY_DELAY_MS);
}

}

void CatalogStateReader::setWatch(const zkutil::ZooKeeperPtr & zookeeper, const Coordination::EventPtr & watch) const
{
    if (!zookeeper->exists(paths.uuids(), nullptr, watch))
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Node {} of the Shared Catalog does not exist", paths.uuids());
}

bool CatalogStateReader::foldEntries(
    const zkutil::ZooKeeperPtr & zookeeper, CatalogTargetState & state, const CatalogVersions & from, const CatalogVersions & to,
    CatalogFoldMode mode) const
{
    Strings entries;
    for (Int32 seq = from.last_seq; seq < to.last_seq; ++seq)
        entries.push_back(paths.historyEntry(seq + 1));

    if (!entries.empty())
    {
        const auto nodes = readCatalogNodes(zookeeper, entries, limits);
        for (size_t i = 0; i < nodes.size(); ++i)
        {
            if (nodes[i].error == Coordination::Error::ZNONODE)
                return false;
            /// The versions and the entries grow together (checkCatalogTransition).
            const auto entry_version = static_cast<Int32>(from.version + static_cast<Int64>(i) + 1);
            foldCatalogHistoryEntry(state, CatalogHistoryEntry::parse(entries[i], nodes[i].data), nodes[i].stat.czxid, mode, entry_version);
        }
    }
    state.versions = to;
    return true;
}

CatalogStateReader::Result CatalogStateReader::fetchIncremental(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogTargetStatePtr & from, const Coordination::EventPtr & watch) const
{
    setWatch(zookeeper, watch);
    for (size_t attempt = 1;; ++attempt)
    {
        const auto versions = readCatalogVersions(zookeeper, paths);
        switch (checkCatalogTransition(from->versions, versions))
        {
            case CatalogTransition::Valid:
            {
                /// The range is fixed here, whatever is committed later is for the next time.
                if (versions.version == from->versions.version)
                    return {.status = Status::Fetched, .state = from, .reason = {}};
                auto state = std::make_shared<CatalogTargetState>(*from);
                if (!foldEntries(zookeeper, *state, from->versions, versions, CatalogFoldMode::Incremental))
                    return {.status = Status::NeedFull, .state = nullptr, .reason = "the entries of the history that are needed were removed"};
                return {.status = Status::Fetched, .state = std::move(state), .reason = {}};
            }
            case CatalogTransition::Trimmed:
                return {.status = Status::NeedFull, .state = nullptr, .reason = "the entries of the history that are needed were removed"};
            case CatalogTransition::Backwards:
                if (attempt > MAX_VERSION_READS)
                    return {.status = Status::Backwards, .state = nullptr,
                        .reason = fmt::format("version {} is known, but Keeper has version {}", from->versions.version, versions.version)};
                break;
            case CatalogTransition::Mismatch:
                if (attempt > MAX_VERSION_READS)
                    return {.status = Status::NeedFull, .state = nullptr,
                        .reason = fmt::format("version {} and entry {} do not continue version {} and entry {}",
                            versions.version, versions.last_seq, from->versions.version, from->versions.last_seq)};
                break;
        }
        zookeeper->sync(paths.uuids());
    }
}

CatalogStateReader::Result CatalogStateReader::fetchFull(
    const zkutil::ZooKeeperPtr & zookeeper, Int32 min_version, const Coordination::EventPtr & watch) const
{
    setWatch(zookeeper, watch);
    auto begin = readCatalogVersions(zookeeper, paths);
    if (begin.version < min_version)
    {
        zookeeper->sync(paths.uuids());
        begin = readCatalogVersions(zookeeper, paths);
        if (begin.version < min_version)
            return {.status = Status::Backwards, .state = nullptr,
                .reason = fmt::format("version {} is known, but Keeper has version {}", min_version, begin.version)};
    }

    auto lists = zookeeper->getChildren(
        std::vector<std::string>{paths.uuids()}, Coordination::ListRequestType::ALL, /*with_stat=*/ true, /*with_data=*/ false);
    const auto & list = lists[0];
    if (list.stats.size() != list.names.size())
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Keeper has not returned the stats of the objects of the Shared Catalog");
    UUIDs uuids;
    Strings nodes;
    std::vector<size_t> sizes;
    uuids.reserve(list.names.size());
    nodes.reserve(list.names.size());
    sizes.reserve(list.names.size());
    for (size_t i = 0; i < list.names.size(); ++i)
    {
        if (!isCanonicalUUIDString(list.names[i]))
            throw Exception(ErrorCodes::UNKNOWN_FORMAT, "The Shared Catalog has an object with the name '{}', which is not a UUID", list.names[i]);
        uuids.push_back(parseFromString<UUID>(list.names[i]));
        nodes.push_back(paths.uuids() + "/" + list.names[i]);
        sizes.push_back(static_cast<size_t>(std::max(0, list.stats[i].dataLength)));
    }

    auto state = std::make_shared<CatalogTargetState>();
    if (!nodes.empty())
    {
        const auto records = readCatalogNodes(zookeeper, nodes, limits, std::move(sizes));
        for (size_t i = 0; i < records.size(); ++i)
        {
            if (records[i].error == Coordination::Error::ZNONODE)
                continue;   /// Removed meanwhile.
            const auto & stat = records[i].stat;
            try
            {
                auto object = parseCatalogObject(uuids[i], records[i].data, stat);
                /// If it was changed after `begin`, one of the entries that follow says when.
                object.commit_version = begin.version;
                if (object.record.stage != CatalogObjectStage::Intention)
                    state->objects.emplace(uuids[i], std::make_shared<const CatalogObject>(std::move(object)));
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::UNKNOWN_FORMAT)
                    throw;
                state->malformed.emplace(uuids[i], CatalogTargetState::Malformed{
                    .identity = {.uuid = uuids[i], .czxid = stat.czxid, .version = stat.version}, .reason = e.message()});
            }
        }
    }

    const auto end = readCatalogVersions(zookeeper, paths);
    switch (checkCatalogTransition(begin, end))
    {
        case CatalogTransition::Valid:
            break;
        case CatalogTransition::Trimmed:
            return {.status = Status::TryAgain, .state = nullptr, .reason = "the history was trimmed while the catalog was being read"};
        case CatalogTransition::Backwards:
        case CatalogTransition::Mismatch:
            return {.status = Status::TryAgain, .state = nullptr,
                .reason = fmt::format("version {} and entry {} do not continue version {} and entry {}",
                    end.version, end.last_seq, begin.version, begin.last_seq)};
    }
    if (!foldEntries(zookeeper, *state, begin, end, CatalogFoldMode::Full))
        return {.status = Status::TryAgain, .state = nullptr, .reason = "the history was trimmed while the catalog was being read"};
    return {.status = Status::Fetched, .state = std::move(state), .reason = {}};
}

CatalogStateFetcher::CatalogStateFetcher(
    std::shared_ptr<const CatalogSession> session_, CatalogReadLimits limits, OnNewState on_new_state_)
    : session(std::move(session_))
    , reader(session->getPaths(), limits)
    , on_new_state(std::move(on_new_state_))
    , log(getLogger("SharedCatalogStateFetcher"))
{
}

CatalogStateFetcher::~CatalogStateFetcher()
{
    shutdown();
}

void CatalogStateFetcher::startup()
{
    std::lock_guard lock(lifecycle_mutex);
    if (!thread && !is_shutdown)
        thread = std::make_unique<ThreadFromGlobalPool>([this] { run(); });
}

void CatalogStateFetcher::shutdown()
{
    /// Before the mutex: fetchNow of another thread stops as well.
    is_shutdown = true;
    shutdown_event.set();
    wake_event->set();
    std::lock_guard lock(lifecycle_mutex);
    if (thread && thread->joinable())
        thread->join();
    thread.reset();
}

CatalogStateSnapshot CatalogStateFetcher::getSnapshot() const
{
    std::lock_guard lock(state_mutex);
    return {.target = target, .applied_version = applied_version};
}

void CatalogStateFetcher::setAppliedVersion(Int32 version)
{
    std::lock_guard lock(state_mutex);
    applied_version = std::max(applied_version, version);
}

std::optional<String> CatalogStateFetcher::getUnavailableReason() const
{
    std::lock_guard lock(state_mutex);
    return unavailable_reason;
}

void CatalogStateFetcher::checkAvailable() const
{
    if (const auto reason = getUnavailableReason())
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "The Shared Catalog is unavailable, DDL queries are not possible: {}", *reason);
}

zkutil::ZooKeeperPtr CatalogStateFetcher::getSyncedSession()
{
    auto zookeeper = session->get();
    if (zookeeper != synced_session)
    {
        zookeeper->sync(session->getPaths().uuids());
        synced_session = zookeeper;
    }
    return zookeeper;
}

void CatalogStateFetcher::publish(const CatalogTargetStatePtr & state)
{
    bool is_new = false;
    {
        std::lock_guard lock(state_mutex);
        is_new = !target || target->versions.version != state->versions.version;
        target = state;
        if (unavailable_reason)
            LOG_INFO(log, "The Shared Catalog is available again, version {}", state->versions.version);
        unavailable_reason.reset();
    }
    incremental_failures = 0;
    unavailable_warning_watch.reset();
    if (!is_new || !on_new_state)
        return;
    try
    {
        on_new_state(state);
    }
    catch (...)
    {
        /// The state is read all the same.
        tryLogCurrentException(log, "Cannot process a new state of the Shared Catalog");
    }
}

void CatalogStateFetcher::setUnavailable(const String & reason, bool is_backwards)
{
    std::lock_guard lock(state_mutex);
    unavailable_reason = reason;
    is_backwards_detected |= is_backwards;
}

void CatalogStateFetcher::warnIfUnavailable()
{
    std::lock_guard fetch_lock(fetch_mutex);
    const auto reason = getUnavailableReason();
    if (!reason || (unavailable_warning_watch && unavailable_warning_watch->elapsedSeconds() < UNAVAILABLE_WARNING_PERIOD_SECONDS))
        return;
    LOG_ERROR(log, "The Shared Catalog is unavailable, this server works with the last known state and refuses DDL queries: {}", *reason);
    unavailable_warning_watch.emplace();
}

bool CatalogStateFetcher::fetchFull()
{
    Int32 min_version = 0;
    {
        std::lock_guard lock(state_mutex);
        if (is_backwards_detected)
            return false;
        min_version = std::max(applied_version, target ? target->versions.version : 0);
    }

    String reason;
    for (size_t attempt = 1; attempt <= MAX_FULL_ATTEMPTS; ++attempt)
    {
        if (attempt > 1 && shutdown_event.tryWait(getRetryDelay(attempt - 1)))
            return false;
        try
        {
            auto result = reader.fetchFull(getSyncedSession(), min_version, wake_event);
            if (result.status == CatalogStateReader::Status::Fetched)
            {
                publish(result.state);
                return true;
            }
            if (result.status == CatalogStateReader::Status::Backwards)
            {
                setUnavailable(result.reason + ": the data of Keeper went back, maybe it was restored from an old copy. "
                    "Check it and restart the server", /*is_backwards=*/ true);
                return false;
            }
            reason = std::move(result.reason);
        }
        catch (const Exception & e)
        {
            reason = e.message();
        }
        LOG_WARNING(log, "Cannot read the state of the Shared Catalog (attempt {} of {}): {}", attempt, MAX_FULL_ATTEMPTS, reason);
    }
    setUnavailable(reason, /*is_backwards=*/ false);
    return false;
}

UInt64 CatalogStateFetcher::fetch()
{
    std::lock_guard fetch_lock(fetch_mutex);
    CatalogTargetStatePtr known;
    bool is_available = true;
    {
        std::lock_guard lock(state_mutex);
        known = target;
        is_available = !unavailable_reason;
    }
    if (!known || !is_available)
        return fetchFull() ? POLL_PERIOD_MS : UNAVAILABLE_RETRY_PERIOD_MS;

    String reason;
    bool need_full = false;
    try
    {
        auto result = reader.fetchIncremental(getSyncedSession(), known, wake_event);
        if (result.status == CatalogStateReader::Status::Fetched)
        {
            publish(result.state);
            return POLL_PERIOD_MS;
        }
        /// It is the same for the whole state, which also decides about Backwards.
        need_full = true;
        reason = std::move(result.reason);
    }
    catch (const Exception & e)
    {
        /// An entry is malformed or does not fit: it will not become better.
        need_full = e.code() == ErrorCodes::UNKNOWN_FORMAT;
        reason = e.message();
    }

    if (!need_full)
    {
        ++incremental_failures;
        LOG_WARNING(log, "Cannot read the changes of the Shared Catalog (failure {}): {}", incremental_failures, reason);
        if (incremental_failures < MAX_INCREMENTAL_FAILURES)
            return getRetryDelay(incremental_failures);
        ProfileEvents::increment(ProfileEvents::SharedCatalogStateFetchFullFallback);
    }
    LOG_INFO(log, "Reading the whole state of the Shared Catalog: {}", reason);
    return fetchFull() ? POLL_PERIOD_MS : UNAVAILABLE_RETRY_PERIOD_MS;
}

void CatalogStateFetcher::fetchNow()
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogStateFetcher::fetchNow");
    std::lock_guard fetch_lock(fetch_mutex);
    if (fetchFull())
        return;
    checkAvailable();
    throw Exception(ErrorCodes::NO_ZOOKEEPER, "Reading of the Shared Catalog was interrupted by the shutdown of the server");
}

void CatalogStateFetcher::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogStateFetcher::run");
    UInt64 delay_ms = 0;
    while (!is_shutdown)
    {
        /// An unavailable catalog is not read more often because of the watch.
        if (getUnavailableReason())
            shutdown_event.tryWait(delay_ms);
        else
            wake_event->tryWait(delay_ms);
        if (is_shutdown)
            break;
        try
        {
            delay_ms = fetch();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot read the state of the Shared Catalog");
            delay_ms = MAX_RETRY_DELAY_MS;
        }
        warnIfUnavailable();
    }
}

}
