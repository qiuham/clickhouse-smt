#include <Interpreters/SharedCatalog/SharedCatalogReplica.h>

#include <Backups/SnapshotCommon.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/SharedCatalog/SharedCatalogRecord.h>
#include <Common/Exception.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/EphemeralNodeGuard.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <charconv>
#include <tuple>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int REPLICA_ALREADY_EXISTS;
}

namespace
{

constexpr UInt64 ACTIVE_POLL_MS = 500;
constexpr size_t MAX_PROGRESS_ATTEMPTS = 3;
constexpr UInt64 WAIT_MESSAGE_PERIOD_MS = 10'000;
/// The reasons are texts of exceptions.
constexpr size_t MAX_REASON_LENGTH = 1000;

/// Removes the children of a node of the replica, which have no children themselves.
void addRemoveChildren(Coordination::Requests & ops, const zkutil::ZooKeeperPtr & zookeeper, const String & path)
{
    for (const auto & child : zookeeper->getChildren(path))
        ops.emplace_back(zkutil::makeRemoveRequest(path + "/" + child, -1));
}

/// Changes the children of `path` from `written` to `wanted`.
void addListChanges(
    Coordination::Requests & ops, const String & path, const std::map<UUID, String> & written, const std::map<UUID, String> & wanted)
{
    for (const auto & [uuid, reason] : written)
        if (!wanted.contains(uuid))
            ops.emplace_back(zkutil::makeRemoveRequest(path + "/" + toString(uuid), -1));
    for (const auto & [uuid, reason] : wanted)
    {
        const auto it = written.find(uuid);
        if (it != written.end() && it->second == reason)
            continue;
        const String node = path + "/" + toString(uuid);
        const String data = wipeSensitiveDataAndCutToLength(hideSecretsInText(reason), MAX_REASON_LENGTH, /*wipe_sensitive=*/ false);
        ops.emplace_back(it == written.end()
            ? zkutil::makeCreateRequest(node, data, zkutil::CreateMode::Persistent) : zkutil::makeSetRequest(node, data, -1));
    }
}

}

String CatalogReplicaInfo::serialize() const
{
    const String port_text = std::to_string(port);
    const String server_uuid_text = toString(server_uuid);
    return serializeSnapshotMountRecord(
        {{"host", host}, {"port", port_text}, {"replica_group", replica_group}, {"server_uuid", server_uuid_text}});
}

std::optional<CatalogReplicaInfo> CatalogReplicaInfo::tryParse(std::string_view data)
{
    auto values = tryParseSnapshotMountRecord(data, {"host", "port", "replica_group", "server_uuid"});
    if (!values || (*values)[0].empty() || !isCanonicalUUIDString((*values)[3]))
        return std::nullopt;
    CatalogReplicaInfo info;
    const String & port_text = (*values)[1];
    const auto [end, error] = std::from_chars(port_text.data(), port_text.data() + port_text.size(), info.port);
    if (error != std::errc{} || end != port_text.data() + port_text.size() || info.port == 0)
        return std::nullopt;
    info.server_uuid = parseFromString<UUID>((*values)[3]);
    info.host = std::move((*values)[0]);
    info.replica_group = std::move((*values)[2]);
    return info;
}

CatalogActiveNodeDecision decideOnCatalogActiveNode(
    std::string_view active_server_uuid, const UUID & server_uuid, UInt64 waited_ms, UInt64 session_timeout_ms)
{
    if (active_server_uuid != toString(server_uuid) && waited_ms > session_timeout_ms)
        return CatalogActiveNodeDecision::Duplicate;
    return CatalogActiveNodeDecision::Wait;
}

void checkCatalogReplicaName(const String & name)
{
    if (name.empty() || name == "." || name == ".." || name.find('/') != String::npos || name.find('\0') != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' cannot be the name of a replica of the Shared Catalog", name);
}

CatalogReplica::CatalogReplica(std::shared_ptr<const CatalogSession> session_, String name_, CatalogReplicaInfo info_)
    : session(std::move(session_))
    , paths(session->getPaths())
    , name(std::move(name_))
    , info(std::move(info_))
    , log(getLogger("SharedCatalogReplica"))
{
    checkCatalogReplicaName(name);
}

Coordination::Requests makeCatalogRegistrationRequests(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const String & name, const CatalogReplicaInfo & info,
    size_t & active_request)
{
    const String replica_path = paths.replica(name);
    const String active_path = paths.replicaActive(name);
    const String server_uuid = toString(info.server_uuid);

    Coordination::Requests ops;
    /// Before the lists are read: every write of the lists changes the version of this node (writeProgress).
    Coordination::Stat stat;
    if (zookeeper->exists(replica_path, &stat))
    {
        ops.emplace_back(zkutil::makeCheckInstanceRequest(replica_path, stat.czxid, stat.version));
        ops.emplace_back(zkutil::makeSetRequest(replica_path, "0", stat.version));
        ops.emplace_back(zkutil::makeSetRequest(paths.replicaInfo(name), info.serialize(), -1));
        addRemoveChildren(ops, zookeeper, paths.replicaFailed(name));
        addRemoveChildren(ops, zookeeper, paths.replicaPending(name));
    }
    else
    {
        auto create = [&](const String & path, const String & data)
        {
            ops.emplace_back(zkutil::makeCreateRequest(path, data, zkutil::CreateMode::Persistent));
        };
        create(replica_path, "0");
        create(paths.replicaInfo(name), info.serialize());
        create(paths.replicaFailed(name), "");
        create(paths.replicaPending(name), "");
    }
    /// As EphemeralNodeGuard::addCreateRequests, with data: the second request returns the Stat of the new node.
    active_request = ops.size();
    ops.emplace_back(zkutil::makeCreateRequest(active_path, server_uuid, zkutil::CreateMode::Ephemeral));
    ops.emplace_back(zkutil::makeSetRequest(active_path, server_uuid, -1));
    /// For makeCatalogRegistrationsCheck.
    ops.emplace_back(zkutil::makeSetRequest(paths.replicas(), "", -1));
    return ops;
}

std::optional<CatalogReplica::Registration> CatalogReplica::tryRegister(const zkutil::ZooKeeperPtr & zookeeper) const
{
    size_t active_request = 0;
    Coordination::Requests ops;
    try
    {
        ops = makeCatalogRegistrationRequests(zookeeper, paths, name, info, active_request);
    }
    catch (const Coordination::Exception & e)
    {
        /// The tool has removed the replica between two reads.
        if (e.code == Coordination::Error::ZNONODE)
            return std::nullopt;
        throw;
    }

    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    /// Somebody was faster, the lists were changed after they were read, or the tool has removed the replica: activate() begins again.
    if (code == Coordination::Error::ZNODEEXISTS || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
        return std::nullopt;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return Registration{
        .zookeeper = zookeeper, .active_czxid = zkutil::EphemeralNodeGuard::getCreatedCzxid(responses, active_request), .written = {}};
}

bool CatalogReplica::isRegisteredNode(const zkutil::ZooKeeperPtr & zookeeper, const Coordination::Stat & stat) const
{
    std::lock_guard lock(mutex);
    return registration && registration->zookeeper == zookeeper && registration->active_czxid == stat.czxid;
}

void CatalogReplica::activate(const std::function<bool()> & is_cancelled)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogReplica::activate");
    const String active_path = paths.replicaActive(name);
    const Stopwatch watch;
    UInt64 next_message_ms = 0;
    while (true)
    {
        if (is_cancelled && is_cancelled())
            throw Exception(ErrorCodes::ABORTED, "The registration of replica {} in the Shared Catalog was cancelled", name);

        const auto zookeeper = session->get();
        String active_server_uuid;
        Coordination::Stat stat;
        if (!zookeeper->tryGet(active_path, active_server_uuid, &stat))
        {
            if (auto registered = tryRegister(zookeeper))
            {
                std::lock_guard lock(mutex);
                registration = std::move(registered);
                LOG_INFO(log, "Registered replica {} in the Shared Catalog", name);
                return;
            }
        }
        else if (isRegisteredNode(zookeeper, stat))
            return;
        else
        {
            const UInt64 waited_ms = watch.elapsedMilliseconds();
            if (decideOnCatalogActiveNode(active_server_uuid, info.server_uuid, waited_ms, zookeeper->getSessionTimeoutMS())
                == CatalogActiveNodeDecision::Duplicate)
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                    "Replica {} of the Shared Catalog is used by another running server (server UUID {}). "
                    "Every server must have its own `replica_name`", name, active_server_uuid);
            if (waited_ms >= next_message_ms)
            {
                LOG_INFO(log, "Waiting for the previous session of replica {} (server UUID {}) to expire", name, active_server_uuid);
                next_message_ms = waited_ms + WAIT_MESSAGE_PERIOD_MS;
            }
        }
        sleepForMilliseconds(ACTIVE_POLL_MS);
    }
}

Coordination::RequestPtr CatalogReplica::makeActiveCheckUnlocked() const
{
    if (!registration)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Replica {} is not registered in the Shared Catalog yet", name);
    return zkutil::makeCheckInstanceRequest(
        paths.replicaActive(name), registration->active_czxid, /*version=*/ -1, registration->zookeeper->getClientID());
}

Coordination::RequestPtr CatalogReplica::makeActiveCheck() const
{
    std::lock_guard lock(mutex);
    return makeActiveCheckUnlocked();
}

bool CatalogReplica::isActive() const
{
    std::lock_guard lock(mutex);
    if (!registration || registration->zookeeper->expired())
        return false;
    try
    {
        Coordination::Stat stat;
        return registration->zookeeper->exists(paths.replicaActive(name), &stat) && stat.czxid == registration->active_czxid;
    }
    catch (const Coordination::Exception &)
    {
        if (registration->zookeeper->expired())
            return false;
        throw;
    }
}

int64_t CatalogReplica::getKeeperTimeMs() const
{
    std::lock_guard lock(mutex);
    const Coordination::Requests ops{
        makeActiveCheckUnlocked(), zkutil::makeSetRequest(paths.replicaActive(name), toString(info.server_uuid), -1)};
    Coordination::Responses responses;
    const auto code = registration->zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    zkutil::KeeperMultiException::check(code, ops, responses);
    return dynamic_cast<const Coordination::SetResponse &>(*responses.at(1)).stat.mtime;
}

std::map<String, CatalogReplicaStatus> readCatalogReplicaStatuses(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const std::vector<UUID> & uuids)
{
    std::map<String, CatalogReplicaStatus> result;
    for (const auto & name : zookeeper->getChildren(paths.replicas()))
    {
        /// One MULTI_READ: the version and the lists are written together, and are right only together.
        Strings nodes{paths.replica(name), paths.replicaActive(name)};
        for (const auto & uuid : uuids)
        {
            nodes.push_back(paths.replicaFailed(name) + "/" + toString(uuid));
            nodes.push_back(paths.replicaPending(name) + "/" + toString(uuid));
        }
        auto responses = zookeeper->tryGet(nodes);
        for (size_t i = 0; i < nodes.size(); ++i)
            if (responses[i].error != Coordination::Error::ZOK && responses[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(responses[i].error, nodes[i]);
        auto exists = [&](size_t i) { return responses[i].error == Coordination::Error::ZOK; };
        if (!exists(0))
            continue;   /// Removed by the tool.

        CatalogReplicaStatus status;
        if (!tryParse(status.version, responses[0].data))
            status.version = 0;
        status.is_active = exists(1);
        for (size_t i = 2; i < nodes.size(); i += 2)
        {
            if (!status.error && exists(i))
                status.error = responses[i].data;
            status.is_pending |= exists(i + 1);
        }
        result.emplace(name, std::move(status));
    }
    return result;
}

bool isCatalogProgressOutdated(const CatalogReplicaProgress & last, const CatalogReplicaProgress & next)
{
    return std::tie(next.version, next.generation) < std::tie(last.version, last.generation);
}

CatalogProgressWriteResult CatalogReplica::writeProgress(const CatalogReplicaProgress & progress)
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogReplica::writeProgress");
    std::lock_guard lock(mutex);
    if (!registration || registration->zookeeper->expired())
        return CatalogProgressWriteResult::NotActive;
    /// Under the mutex: whoever comes later compares with what was really written.
    if (isCatalogProgressOutdated(newest, progress))
    {
        LOG_DEBUG(log, "Version {} (generation {}) is not written, version {} (generation {}) is there already",
            progress.version, progress.generation, newest.version, newest.generation);
        return CatalogProgressWriteResult::Outdated;
    }

    constexpr size_t active_request = 0;
    Coordination::Requests ops;
    ops.emplace_back(makeActiveCheckUnlocked());
    ops.emplace_back(zkutil::makeSetRequest(paths.replica(name), toString(progress.version), -1));
    addListChanges(ops, paths.replicaFailed(name), registration->written.failed, progress.failed);
    addListChanges(ops, paths.replicaPending(name), registration->written.pending, progress.pending);

    Coordination::Responses responses;
    /// Of the session that is registered, not of the current one.
    const auto code = registration->zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
    if (code == Coordination::Error::ZOK)
    {
        registration->written = progress;
        newest = progress;
        return CatalogProgressWriteResult::Written;
    }
    if (zkutil::getFailedOpIndex(code, responses) == active_request)
        return CatalogProgressWriteResult::NotActive;
    throw Exception(ErrorCodes::CORRUPTED_DATA,
        "The nodes of replica {} in the Shared Catalog were changed by somebody else ({}): cannot write version {}",
        name, code, progress.version);
}

Coordination::RequestPtr makeCatalogRegistrationsCheck(const CatalogPaths & paths, const CatalogReplicaGroups & groups)
{
    return zkutil::makeCheckRequest(paths.replicas(), groups.registrations_version);
}

CatalogReplicaGroups readCatalogReplicaGroups(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths)
{
    CatalogReplicaGroups result;
    /// First of all: who registers after this read makes the check fail. If the node is not there, this is not a catalog.
    Coordination::Stat stat;
    zookeeper->get(paths.replicas(), &stat);
    result.registrations_version = stat.version;

    const Strings names = zookeeper->getChildren(paths.replicas());
    if (names.empty())
        return result;
    Strings nodes;
    for (const auto & name : names)
        nodes.push_back(paths.replicaInfo(name));
    const auto infos = readCatalogNodes(zookeeper, nodes, /*limits=*/ {});
    for (size_t i = 0; i < names.size(); ++i)
    {
        /// It is created together with the replica, so the replica was removed meanwhile.
        if (infos[i].error == Coordination::Error::ZNONODE)
            continue;
        const auto info = CatalogReplicaInfo::tryParse(infos[i].data);
        if (!info)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The node {} is malformed: the group of replica {} of the Shared Catalog is not known", nodes[i], names[i]);
        if (!info->replica_group.empty())
            result.groups.insert(info->replica_group);
    }
    return result;
}

void removeCatalogReplica(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const String & name)
{
    checkCatalogReplicaName(name);
    const String replica_path = paths.replica(name);
    Coordination::Stat stat;
    if (!zookeeper->exists(replica_path, &stat))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no replica {} in the Shared Catalog", name);

    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCheckRequest(paths.replicaActive(name), -1, /*not_exists=*/ true));
    ops.emplace_back(zkutil::makeCheckInstanceRequest(replica_path, stat.czxid, stat.version));
    for (const auto & child : zookeeper->getChildren(replica_path))
    {
        const String path = replica_path + "/" + child;
        if (path == paths.replicaActive(name))
            continue;   /// The check above fails.
        addRemoveChildren(ops, zookeeper, path);
        ops.emplace_back(zkutil::makeRemoveRequest(path, -1));
    }
    ops.emplace_back(zkutil::makeRemoveRequest(replica_path, stat.version));

    Coordination::Responses responses;
    const auto code = zookeeper->tryMulti(ops, responses);
    if (code == Coordination::Error::ZNODEEXISTS && zkutil::getFailedOpIndex(code, responses) == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Replica {} of the Shared Catalog is active, it cannot be removed", name);
    if (Coordination::isUserError(code))
        throw Exception(ErrorCodes::ABORTED, "Replica {} of the Shared Catalog was changed at the same time ({}), try again", name, code);
    zkutil::KeeperMultiException::check(code, ops, responses);
}

void recoverCatalogSession(
    const CatalogSession & session, CatalogReplica & replica, const CatalogSessionRecovery & recovery, const std::function<bool()> & is_cancelled)
{
    recovery.stop_tables();
    session.get()->sync(session.getPaths().uuids());
    replica.activate(is_cancelled);
    recovery.renew_intentions();
    recovery.fetch_state();
    /// Outdated: something newer was published after `get_progress`. The registration has begun from 0, so it is written here anyway.
    CatalogProgressWriteResult written = CatalogProgressWriteResult::Outdated;
    for (size_t attempt = 0; attempt < MAX_PROGRESS_ATTEMPTS && written == CatalogProgressWriteResult::Outdated; ++attempt)
        written = replica.writeProgress(recovery.get_progress());
    if (written != CatalogProgressWriteResult::Written)
        throw Exception(ErrorCodes::ABORTED, "The version of this server could not be written after the session with Keeper was lost");
    recovery.resume_tables();
}

}
