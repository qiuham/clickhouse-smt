#include <Interpreters/SharedCatalog/SharedCatalogQueryVersions.h>

#if CLICKHOUSE_CLOUD

#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <future>
#include <thread>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

using Clock = std::chrono::steady_clock;
using WaitMilliseconds = std::chrono::milliseconds;

constexpr WaitMilliseconds CHECK_PERIOD{50};
constexpr WaitMilliseconds MIN_POLL_PERIOD{50};
constexpr WaitMilliseconds MAX_POLL_PERIOD{500};
constexpr WaitMilliseconds MAX_FIRST_ANSWER_TIME{500};
/// 10 years: the time point must not overflow.
constexpr UInt64 MAX_TIMEOUT_MS = 10ULL * 365 * 24 * 3600 * 1000;
/// Without a deadline: a server that is only being restarted or has lost its session is back by then, and one that is gone never comes back.
constexpr WaitMilliseconds MAX_INACTIVE_TIME{30'000};

/// The version, `active`, and the two lists. The lists as a whole and not every object of the query in them: a query may have thousands of tables,
/// while the lists are empty most of the time.
constexpr size_t REQUESTS_PER_REPLICA = 4;
constexpr size_t MAX_REPLICAS_PER_REQUEST = 64;

/// Not longer than until `until`, and never longer than CHECK_PERIOD.
WaitMilliseconds getSlice(const CatalogWaitTime & until)
{
    if (!until)
        return CHECK_PERIOD;
    const auto left = std::chrono::ceil<WaitMilliseconds>(*until - Clock::now());
    return std::clamp(left, WaitMilliseconds{0}, CHECK_PERIOD);
}

bool isOver(const CatalogWaitTime & until)
{
    return until && Clock::now() >= *until;
}

CatalogWaitTime getEarliest(const CatalogWaitTime & left, const CatalogWaitTime & right)
{
    return left && right ? std::min(*left, *right) : (left ? left : right);
}

/// Whether the same request can have another answer.
bool isTemporaryError(Coordination::Error error)
{
    /// ZMARSHALLINGERROR: the request is too big, or the answer is not one to it.
    return Coordination::isHardwareError(error) && error != Coordination::Error::ZNOAUTH && error != Coordination::Error::ZMARSHALLINGERROR;
}

/// Returns whether the node exists.
bool checkResponse(const Coordination::Response & response, const Coordination::Request & request)
{
    if (response.error != Coordination::Error::ZOK && response.error != Coordination::Error::ZNONODE)
        throw zkutil::KeeperException::fromPath(response.error, request.getPath());
    return response.error == Coordination::Error::ZOK;
}

std::set<UUID> selectListed(const Coordination::Response & response, const std::set<UUID> & uuids)
{
    std::set<UUID> result;
    for (const auto & name : dynamic_cast<const Coordination::ListResponse &>(response).names)
        if (UUID uuid; tryParse(uuid, name) && uuids.contains(uuid))
            result.insert(uuid);
    return result;
}

CatalogWaitResult classify(const std::map<String, CatalogReplicaState> & replicas, const CatalogWaitRequirement & required)
{
    CatalogWaitResult result;
    for (const auto & [name, state] : replicas)
    {
        switch (getCatalogReplicaReadiness(state, required))
        {
            case CatalogReplicaReadiness::Ready:
                result.ready.insert(name);
                break;
            case CatalogReplicaReadiness::Behind:
                result.behind.insert(name);
                break;
            case CatalogReplicaReadiness::Failed:
                result.failed.emplace(name, *std::ranges::find_if(required.uuids, [&](const auto & uuid) { return state.failed.contains(uuid); }));
                break;
            case CatalogReplicaReadiness::Inactive:
                result.inactive.insert(name);
                break;
        }
    }
    return result;
}

}

void CatalogWaitRequirement::merge(const CatalogWaitRequirement & other)
{
    version = std::max(version, other.version);
    uuids.insert(other.uuids.begin(), other.uuids.end());
}

void CatalogWaitResult::merge(const CatalogWaitResult & other)
{
    ready.insert(other.ready.begin(), other.ready.end());
    behind.insert(other.behind.begin(), other.behind.end());
    inactive.insert(other.inactive.begin(), other.inactive.end());
    failed.insert(other.failed.begin(), other.failed.end());
}

void SharedCatalogQueryWaitState::require(const CatalogWaitRequirement & more)
{
    std::lock_guard lock(mutex);
    if (!required)
        required.emplace();
    required->merge(more);
}

std::optional<CatalogWaitRequirement> SharedCatalogQueryWaitState::getRequired() const
{
    std::lock_guard lock(mutex);
    return required;
}

void SharedCatalogQueryWaitState::addClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster)
{
    std::lock_guard lock(mutex);
    std::erase_if(cluster_all_replicas_clusters, [](const auto & known) { return known.expired(); });
    cluster_all_replicas_clusters.push_back(cluster);
}

bool SharedCatalogQueryWaitState::isClusterAllReplicasCluster(const std::shared_ptr<const Cluster> & cluster) const
{
    std::lock_guard lock(mutex);
    return cluster && std::ranges::any_of(cluster_all_replicas_clusters, [&](const auto & known) { return known.lock() == cluster; });
}

CatalogWaitDeadline SharedCatalogQueryWaitState::beginWait(UInt64 timeout_ms)
{
    const auto now = Clock::now();
    const WaitMilliseconds timeout{std::min(timeout_ms, MAX_TIMEOUT_MS)};
    std::lock_guard lock(mutex);
    if (!deadline)
        deadline.emplace(timeout_ms ? CatalogWaitTime(now + timeout) : std::nullopt);
    CatalogWaitDeadline result{.deadline = *deadline, .first_answer = *deadline};
    if (*deadline)
        result.first_answer = std::max(**deadline, now + std::min(timeout, MAX_FIRST_ANSWER_TIME));
    return result;
}

CatalogReplicaReadiness getCatalogReplicaReadiness(const CatalogReplicaState & state, const CatalogWaitRequirement & required)
{
    const auto is_listed = [&](const std::set<UUID> & list)
    {
        return std::ranges::any_of(required.uuids, [&](const auto & uuid) { return list.contains(uuid); });
    };
    if (!state.is_active)
        return CatalogReplicaReadiness::Inactive;
    /// Before the lists: they are about the version that the server has.
    if (state.version < required.version)
        return CatalogReplicaReadiness::Behind;
    if (is_listed(state.failed))
        return CatalogReplicaReadiness::Failed;
    return is_listed(state.pending) ? CatalogReplicaReadiness::Behind : CatalogReplicaReadiness::Ready;
}

CatalogWaitResult waitForCatalogReplicas(
    const Strings & names, const CatalogWaitRequirement & required, const CatalogWaitDeadline & deadline, CatalogWaitMode mode,
    const ReadCatalogReplicaStates & read, const std::function<void()> & check_interrupted)
{
    CatalogWaitResult unknown;
    unknown.behind.insert(names.begin(), names.end());
    const Strings unique_names(unknown.behind.begin(), unknown.behind.end());
    if (unique_names.empty())
        return {};

    const CatalogWaitTime inactive_deadline = Clock::now() + MAX_INACTIVE_TIME;
    CatalogWaitResult result = unknown;
    auto poll_period = MIN_POLL_PERIOD;
    for (bool is_first = true;; is_first = false)
    {
        check_interrupted();
        const auto answer = read(unique_names, is_first ? deadline.first_answer : deadline.deadline);
        switch (answer.status)
        {
            case CatalogReplicaStates::Status::Complete:
            {
                /// Of this answer alone, never together with an older one.
                result = classify(answer.replicas, required);
                const bool is_somebody_missing = mode != CatalogWaitMode::UseReady && !result.failed.empty();
                const bool waits_for_inactive
                    = mode == CatalogWaitMode::NeedAll && !result.inactive.empty() && (deadline.deadline || !isOver(inactive_deadline));
                if (is_somebody_missing || (result.behind.empty() && !waits_for_inactive))
                    return result;
                break;
            }
            case CatalogReplicaStates::Status::TimedOut:
                break;   /// The last answer is still the best that is known.
            case CatalogReplicaStates::Status::Lost:
                result = unknown;
                break;
        }

        const CatalogWaitTime next_poll = getEarliest(deadline.deadline, Clock::now() + poll_period);
        while (!isOver(next_poll))
        {
            check_interrupted();
            std::this_thread::sleep_for(getSlice(next_poll));
        }
        if (isOver(deadline.deadline))
            return result;
        poll_period = std::min(poll_period * 2, MAX_POLL_PERIOD);
    }
}

CatalogReplicaStates readCatalogReplicaStates(
    const CatalogSession & session, const Strings & names, const std::set<UUID> & uuids, const CatalogWaitTime & until,
    const std::function<void()> & check_interrupted)
{
    using Status = CatalogReplicaStates::Status;
    const auto & paths = session.getPaths();
    CatalogReplicaStates result;
    try
    {
        const auto zookeeper = session.get();

        struct Batch
        {
            Coordination::Requests requests;
            std::future<Coordination::MultiResponse> response;
        };
        std::vector<Batch> batches;
        for (size_t begin = 0; begin < names.size(); begin += MAX_REPLICAS_PER_REQUEST)
        {
            auto & batch = batches.emplace_back();
            for (size_t i = begin; i < std::min(names.size(), begin + MAX_REPLICAS_PER_REQUEST); ++i)
            {
                batch.requests.push_back(zkutil::makeGetRequest(paths.replica(names[i])));
                batch.requests.push_back(zkutil::makeExistsRequest(paths.replicaActive(names[i])));
                batch.requests.push_back(zkutil::makeSimpleListRequest(paths.replicaFailed(names[i])));
                batch.requests.push_back(zkutil::makeSimpleListRequest(paths.replicaPending(names[i])));
            }
            batch.response = zookeeper->asyncTryMultiNoThrow(batch.requests);
        }

        size_t first_name = 0;
        for (auto & batch : batches)
        {
            while (batch.response.wait_for(getSlice(until)) != std::future_status::ready)
            {
                check_interrupted();
                /// Nobody needs the answer any more, and nothing here is used by it.
                if (isOver(until))
                    return {.status = Status::TimedOut, .replicas = {}};
            }

            const auto multi = batch.response.get();
            if (multi.error != Coordination::Error::ZOK && multi.error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(multi.error, batch.requests.front()->getPath());
            if (multi.responses.size() != batch.requests.size())
                throw zkutil::KeeperException::fromPath(Coordination::Error::ZMARSHALLINGERROR, batch.requests.front()->getPath());

            for (size_t i = 0; i < batch.requests.size(); i += REQUESTS_PER_REPLICA)
            {
                const auto get_response = [&](size_t offset) { return multi.responses[i + offset]; };
                const auto exists = [&](size_t offset) { return checkResponse(*get_response(offset), *batch.requests[i + offset]); };
                CatalogReplicaState state;
                if (exists(0) && !tryParse(state.version, dynamic_cast<const Coordination::GetResponse &>(*get_response(0)).data))
                    state.version = 0;
                state.is_active = exists(1);
                if (exists(2))
                    state.failed = selectListed(*get_response(2), uuids);
                if (exists(3))
                    state.pending = selectListed(*get_response(3), uuids);
                result.replicas.emplace(names[first_name + i / REQUESTS_PER_REPLICA], std::move(state));
            }
            first_name += batch.requests.size() / REQUESTS_PER_REPLICA;
        }
    }
    catch (const Coordination::Exception & e)
    {
        if (!isTemporaryError(e.code))
            throw;
        LOG_DEBUG(getLogger("SharedCatalogQueryVersions"), "Cannot read the state of the servers of the Shared Catalog: {}", e.message());
        return {.status = Status::Lost, .replicas = {}};
    }
    result.status = Status::Complete;
    return result;
}

void throwIfCatalogWaitIsInterrupted(const ContextPtr & context)
{
    const auto element = context->getProcessListElementSafe();
    if (!element)
        return;
    element->throwIfKilled();
    if (!element->checkTimeLimit())
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The time of the query is over while it waits for the servers of the Shared Catalog");
}

}

#endif
