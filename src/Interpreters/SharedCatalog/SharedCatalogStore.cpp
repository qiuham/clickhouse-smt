#include <Interpreters/SharedCatalog/SharedCatalogStore.h>

#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

#include <algorithm>
#include <ctime>
#include <functional>
#include <map>
#include <unordered_set>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
    extern const int UNKNOWN_TABLE;
}

namespace
{

/// Of a commit whose parents or dependencies were changed, and of the other multis that lose a race that can be repeated.
constexpr size_t MAX_RETRIES = 3;

/// To get a new session and to find out what happened to a multi.
constexpr size_t MAX_FENCE_ATTEMPTS = 10;
constexpr UInt64 FENCE_RETRY_DELAY_MS = 1000;

/// The nodes of a new or a removed name.
std::optional<String> getNamePath(const CatalogPaths & paths, const CatalogRecord & record)
{
    if (!record.hasNameNode())
        return std::nullopt;
    return record.isDatabase() ? paths.databaseName(record.name) : paths.tableName(record.parent_uuid, record.name);
}

CatalogPlan::Target makeIntentionExit(const CatalogObject & object, CatalogObjectStage stage)
{
    if (object.record.stage != CatalogObjectStage::Intention)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} of the Shared Catalog is not an INTENTION", object.identity.uuid);
    CatalogPlan::Target target;
    target.uuid = object.identity.uuid;
    target.before = object;
    target.after = object.record;
    target.after->stage = stage;
    return target;
}

}

CatalogStore::CatalogStore(std::shared_ptr<const CatalogSession> session_, CatalogReadLimits read_limits_)
    : session(std::move(session_))
    , paths(session->getPaths())
    , read_limits(read_limits_)
    , log(getLogger("SharedCatalogStore"))
{
}

CatalogCommit CatalogStore::buildCommit(const CatalogPlan & plan) const
{
    if (plan.targets.empty() || plan.operation_id == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog has no targets or no operation");

    std::unordered_set<UUID> target_uuids;
    for (const auto & target : plan.targets)
        if (!target_uuids.insert(target.uuid).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog changes object {} twice", target.uuid);

    CatalogCommit commit;
    commit.operation_id = plan.operation_id;
    auto & entry = commit.entry;
    entry.operation_id = plan.operation_id;
    entry.time = static_cast<UInt64>(std::time(nullptr));
    entry.initiator = plan.initiator;
    entry.query_id = plan.query_id;
    entry.query = plan.sanitized_query;

    using OpKind = CatalogCommit::OpKind;
    auto add = [&](OpKind kind, size_t index, Coordination::RequestPtr request)
    {
        commit.requests.push_back(std::move(request));
        commit.ops.push_back({.kind = kind, .index = index});
    };

    /// An object is written once: as a target rather than as a dependency, as a dependency rather than as a parent.
    std::unordered_set<UUID> written_uuids = target_uuids;
    std::vector<size_t> blockers;
    for (size_t i = 0; i < plan.blockers.size(); ++i)
        if (written_uuids.insert(plan.blockers[i].identity.uuid).second)
            blockers.push_back(i);

    std::unordered_set<UUID> known_uuids = written_uuids;
    for (size_t i = 0; i < plan.parents.size(); ++i)
    {
        const auto & identity = plan.parents[i].identity;
        if (known_uuids.insert(identity.uuid).second)
            add(OpKind::Parent, i, zkutil::makeCheckInstanceRequest(paths.object(identity.uuid), identity.czxid, identity.version));
    }

    for (const size_t i : blockers)
    {
        const auto & identity = plan.blockers[i].identity;
        const auto & record = plan.blockers[i].record;
        const String path = paths.object(identity.uuid);
        add(OpKind::Blocker, i, zkutil::makeCheckInstanceRequest(path, identity.czxid, identity.version));
        add(OpKind::Blocker, i, zkutil::makeSetRequest(path, record.serialize(), identity.version));
        entry.bumped.push_back({.uuid = identity.uuid, .record_czxid = identity.czxid, .new_version = identity.version + 1});
    }

    /// The nodes of the names, by their paths: the names may move between the targets.
    std::map<String, std::pair<UUID, size_t>> old_names;
    std::map<String, std::pair<UUID, size_t>> new_names;

    for (size_t i = 0; i < plan.targets.size(); ++i)
    {
        const auto & target = plan.targets[i];
        const String path = paths.object(target.uuid);
        if (!target.before && !target.after)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog does nothing with object {}", target.uuid);
        if (target.before && target.before->identity.uuid != target.uuid)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog takes object {} for {}",
                target.before->identity.uuid, target.uuid);

        /// Before the record: a node with children cannot be removed.
        if (target.lock)
        {
            add(OpKind::Lock, i, target.lock->makeCheckRequest());
            add(OpKind::Lock, i, zkutil::makeRemoveRequest(target.lock->getPath(), -1));
        }
        if (target.require_no_intention_lock)
            add(OpKind::Lock, i, zkutil::makeCheckRequest(paths.intentionLock(target.uuid), -1, /*not_exists=*/ true));

        if (target.before)
        {
            const auto & identity = target.before->identity;
            add(OpKind::Target, i, zkutil::makeCheckInstanceRequest(path, identity.czxid, identity.version));
            if (auto name_path = getNamePath(paths, target.before->record))
                old_names.emplace(std::move(*name_path), std::pair{target.uuid, i});
        }

        if (!target.after)
        {
            add(OpKind::Target, i, zkutil::makeRemoveRequest(path, target.before->identity.version));
            entry.removed.push_back({.uuid = target.uuid, .record_czxid = target.before->identity.czxid});
            continue;
        }

        CatalogRecord record = *target.after;
        record.operation_id = plan.operation_id;
        if (record.hasUnresolvedInstance())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The czxid of the instance of object {} is not known in a visible commit to the Shared Catalog", target.uuid);
        if (record.stage == CatalogObjectStage::Intention)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A visible commit to the Shared Catalog makes an INTENTION of object {}", target.uuid);
        if (const auto problem = record.findProblem())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog has a wrong record of object {}: {}", target.uuid, *problem);

        const auto old_name_path = target.before ? getNamePath(paths, target.before->record) : std::nullopt;
        auto name_path = getNamePath(paths, record);
        if (record.isDropped() && name_path && name_path != old_name_path)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog gives a name to the dropped object {}", target.uuid);
        if (name_path)
            if (!new_names.emplace(std::move(*name_path), std::pair{target.uuid, i}).second)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Two targets of a commit to the Shared Catalog have the same name `{}`", record.name);

        if (target.before)
        {
            const auto & identity = target.before->identity;
            add(OpKind::Target, i, zkutil::makeSetRequest(path, record.serialize(), identity.version));
            entry.changed.push_back({
                .uuid = target.uuid, .record_czxid = identity.czxid, .new_version = identity.version + 1, .record = std::move(record)});
        }
        else
        {
            if (!record.isDatabase())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} is created in the Shared Catalog without an INTENTION", target.uuid);
            add(OpKind::Target, i, zkutil::makeCreateRequest(path, record.serialize(), zkutil::CreateMode::Persistent));
            entry.changed.push_back({.uuid = target.uuid, .record_czxid = std::nullopt, .new_version = 0, .record = std::move(record)});
        }
    }

    for (const auto & [path, owner] : old_names)
        if (const auto it = new_names.find(path); it == new_names.end() || it->second.first != owner.first)
            add(OpKind::Name, owner.second, zkutil::makeRemoveRequest(path, -1));
    for (const auto & [path, owner] : new_names)
        if (const auto it = old_names.find(path); it == old_names.end() || it->second.first != owner.first)
            add(OpKind::Name, owner.second, zkutil::makeCreateRequest(path, toString(owner.first), zkutil::CreateMode::Persistent));
    for (size_t i = 0; i < plan.targets.size(); ++i)
    {
        const auto & target = plan.targets[i];
        if (!target.before)
            add(OpKind::Name, i, zkutil::makeCreateRequest(paths.tableNames(target.uuid), "", zkutil::CreateMode::Persistent));
        else if (!target.after && target.before->record.isDatabase())
            add(OpKind::Name, i, zkutil::makeRemoveRequest(paths.tableNames(target.uuid), -1));
    }

    for (size_t i = 0; i < plan.extra.size(); ++i)
        add(OpKind::Extra, i, plan.extra[i]);

    if (const auto problem = entry.findProblem())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog has a wrong history entry: {}", *problem);
    commit.version_request = commit.requests.size();
    add(OpKind::Version, 0, zkutil::makeSetRequest(paths.uuids(), "", -1));
    add(OpKind::History, 0, zkutil::makeCreateRequest(paths.newHistoryEntry(), entry.serialize(), zkutil::CreateMode::PersistentSequential));
    return commit;
}

CatalogStore::SendResult CatalogStore::send(
    zkutil::ZooKeeperPtr zookeeper, const Coordination::Requests & requests, const FindApplied & find_applied, bool resend) const
{
    SendResult result;
    result.zookeeper = std::move(zookeeper);

    /// Finds out what happened, with a new session if the last one is lost.
    auto find = [&]() -> bool
    {
        for (size_t attempt = 1;; ++attempt)
        {
            try
            {
                if (result.zookeeper->expired())
                    result.zookeeper = session->getAfterFence(result.zookeeper);
                return find_applied(result.zookeeper);
            }
            catch (const Coordination::Exception & e)
            {
                LOG_WARNING(log, "Cannot find out whether a commit was applied (attempt {} of {}): {}", attempt, MAX_FENCE_ATTEMPTS, e.message());
                if (attempt == MAX_FENCE_ATTEMPTS)
                    throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                        "The answer of Keeper to a commit to the Shared Catalog was lost, and it is not possible to find out "
                        "whether it was applied: {}", e.message());
            }
            sleepForMilliseconds(FENCE_RETRY_DELAY_MS);
        }
    };

    bool was_lost = false;
    while (true)
    {
        Coordination::Responses responses;
        const auto code = result.zookeeper->tryMultiNoThrow(requests, responses, /*check_session_valid=*/ true);
        if (code == Coordination::Error::ZOK)
        {
            result.status = SendResult::Status::Applied;
            result.responses = std::move(responses);
            return result;
        }

        /// These two are answers of Keeper: it has refused the request, and the session is alive.
        const bool is_refused = code == Coordination::Error::ZNOAUTH || code == Coordination::Error::ZOUTOFMEMORY;
        if (Coordination::isHardwareError(code) && !is_refused)
        {
            LOG_WARNING(log, "The answer to a commit was lost ({})", code);
            /// Nothing of this session may be applied after the check, also if it is still alive.
            if (!result.zookeeper->expired())
                result.zookeeper->finalize("The outcome of a commit to the Shared Catalog is not known");
            if (find())
            {
                result.status = SendResult::Status::Applied;
                return result;
            }
            if (!resend || was_lost)
            {
                result.status = SendResult::Status::LostNotApplied;
                result.code = code;
                return result;
            }
            was_lost = true;
            continue;
        }

        /// The error of a repeated multi may be there just because the first one was applied, so it says nothing by itself.
        if (was_lost && find())
        {
            result.status = SendResult::Status::Applied;
            return result;
        }
        if (!Coordination::isUserError(code))
            throw zkutil::KeeperException(code, "Cannot commit to the Shared Catalog");
        result.status = SendResult::Status::Refused;
        result.code = code;
        result.failed_request = zkutil::getFailedOpIndex(code, responses);
        result.responses = std::move(responses);
        return result;
    }
}

std::optional<Int32> CatalogStore::findCommit(
    const zkutil::ZooKeeperPtr & zookeeper, const UUID & operation_id, Int32 history_seq) const
{
    std::vector<Int32> seqs;
    for (const auto & name : zookeeper->getChildren(paths.history()))
        seqs.push_back(parseCatalogHistoryNodeName(name));
    std::ranges::sort(seqs, std::greater<>());
    const bool is_complete = seqs.empty() ? history_seq < 0 : (seqs.back() <= history_seq + 1 && seqs.front() >= history_seq);
    std::erase_if(seqs, [&](Int32 seq) { return seq <= history_seq; });

    Strings entries;
    entries.reserve(seqs.size());
    for (const Int32 seq : seqs)
        entries.push_back(paths.historyEntry(seq));
    bool is_trimmed = false;
    if (!entries.empty())
    {
        for (const auto & node : readCatalogNodes(zookeeper, entries, read_limits))
        {
            if (node.error == Coordination::Error::ZNONODE)
                is_trimmed = true;
            else if (CatalogHistoryEntry::tryGetOperationId(node.data) == operation_id)
            {
                Coordination::Stat stat;
                if (!zookeeper->exists(paths.uuids(), &stat))
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Node {} of the Shared Catalog does not exist", paths.uuids());
                return stat.version;
            }
        }
    }
    if (!is_complete || is_trimmed)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "The answer of Keeper to a commit to the Shared Catalog was lost, and the part of the history that says whether it was applied "
            "is removed already");
    return std::nullopt;
}

CatalogObject CatalogStore::refreshReference(const zkutil::ZooKeeperPtr & zookeeper, const CatalogObject & object) const
{
    auto current = tryReadObject(zookeeper, object.identity.uuid);
    if (!current || current->identity.czxid != object.identity.czxid || current->record.stage != CatalogObjectStage::Created)
        throw Exception(object.record.isDatabase() ? ErrorCodes::UNKNOWN_DATABASE : ErrorCodes::UNKNOWN_TABLE,
            "{} `{}` ({}) was dropped or detached during the query",
            object.record.isDatabase() ? "Database" : "Table", object.record.name, object.identity.uuid);
    return std::move(*current);
}

void CatalogStore::refreshReferences(CatalogPlan & plan) const
{
    const auto zookeeper = session->get();
    zookeeper->sync(paths.uuids());
    auto is_target = [&](const UUID & uuid)
    {
        return std::ranges::any_of(plan.targets, [&](const auto & target) { return target.uuid == uuid; });
    };
    for (auto * objects : {&plan.parents, &plan.blockers})
        for (auto & object : *objects)
            if (!is_target(object.identity.uuid))
                object = refreshReference(zookeeper, object);

    plan.operation_id = UUIDHelpers::generateV4();
    if (plan.on_refreshed)
        plan.on_refreshed(plan);
}

void CatalogStore::detachLocks(const CatalogPlan & plan)
{
    for (const auto & target : plan.targets)
        if (target.lock)
            target.lock->detach();
}

bool CatalogStore::isReferenceRefused(const CatalogCommit & commit, size_t failed_request)
{
    const auto kind = commit.ops.at(failed_request).kind;
    return kind == CatalogCommit::OpKind::Parent || kind == CatalogCommit::OpKind::Blocker;
}

Int32 CatalogStore::getCommittedVersion(const CatalogCommit & commit, const Coordination::Responses & responses)
{
    return dynamic_cast<const Coordination::SetResponse &>(*responses.at(commit.version_request)).stat.version;
}

CatalogCommitResult CatalogStore::getRefusedResult(
    const CatalogPlan & plan, const CatalogCommit & commit, Coordination::Error code, size_t failed_request,
    const Coordination::Responses & responses)
{
    const auto & op = commit.ops.at(failed_request);
    switch (op.kind)
    {
        case CatalogCommit::OpKind::Parent:
        case CatalogCommit::OpKind::Blocker:
            throw Exception(ErrorCodes::ABORTED,
                "The objects the query depends on are being changed all the time by concurrent DDL queries. You can retry this error");

        case CatalogCommit::OpKind::Lock:
            throw Exception(ErrorCodes::ABORTED,
                "The state of the lock of object {} in the Shared Catalog is not as expected ({}): its session was lost, "
                "or another server works with the object", plan.targets[op.index].uuid, code);

        case CatalogCommit::OpKind::Target:
            throw Exception(ErrorCodes::ABORTED,
                "Object {} of the Shared Catalog was changed by a concurrent DDL query ({}). You can retry this error",
                plan.targets[op.index].uuid, code);

        case CatalogCommit::OpKind::Name:
            if (code == Coordination::Error::ZNODEEXISTS)
                return {.status = CatalogCommitResult::Status::NameExists, .version = 0, .operation_id = commit.operation_id, .target = op.index};
            if (code == Coordination::Error::ZNOTEMPTY)
                throw Exception(ErrorCodes::ABORTED, "Database {} of the Shared Catalog still has tables", plan.targets[op.index].uuid);
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The node of the name of object {} in the Shared Catalog is not as its record says ({}). "
                "Run `clickhouse shared-catalog-util check`", plan.targets[op.index].uuid, code);

        case CatalogCommit::OpKind::Extra:
            if (plan.on_extra_failed)
                plan.on_extra_failed(op.index, code);
            break;

        case CatalogCommit::OpKind::Version:
        case CatalogCommit::OpKind::History:
            break;
    }
    throw zkutil::KeeperMultiException(code, commit.requests, responses);
}

void CatalogStore::handleRefusal(
    CatalogPlan & plan, const CatalogCommit & commit, Coordination::Error code, const Coordination::Responses & responses,
    size_t retries) const
{
    const size_t failed_request = zkutil::getFailedOpIndex(code, responses);
    if (isReferenceRefused(commit, failed_request) && retries < MAX_RETRIES)
    {
        LOG_DEBUG(log, "Something the commit depends on was changed ({}), trying again", code);
        refreshReferences(plan);
        return;
    }
    getRefusedResult(plan, commit, code, failed_request, responses);
    throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog was refused without a reason");
}

CatalogCommitResult CatalogStore::commit(CatalogPlan plan) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogStore::commit");
    for (size_t retry = 0;; ++retry)
    {
        const auto commit = buildCommit(plan);
        std::optional<Int32> found_version;
        auto find_applied = [&](const zkutil::ZooKeeperPtr & zookeeper)
        {
            found_version = findCommit(zookeeper, commit.operation_id, plan.history_seq);
            return found_version.has_value();
        };
        const auto sent = send(session->get(), commit.requests, find_applied, /*resend=*/ true);

        if (sent.status == SendResult::Status::Applied)
        {
            detachLocks(plan);
            return {
                .status = CatalogCommitResult::Status::Committed,
                .version = found_version ? *found_version : getCommittedVersion(commit, sent.responses),
                .operation_id = commit.operation_id,
                .target = 0};
        }

        if (sent.status == SendResult::Status::LostNotApplied)
            throw Exception(ErrorCodes::ABORTED,
                "The connection to Keeper was lost twice during a commit to the Shared Catalog ({}). It was not applied. You can retry this error",
                sent.code);
        if (isReferenceRefused(commit, sent.failed_request) && retry < MAX_RETRIES)
        {
            LOG_DEBUG(log, "Something the commit depends on was changed ({}), trying again", sent.code);
            refreshReferences(plan);
            continue;
        }
        return getRefusedResult(plan, commit, sent.code, sent.failed_request, sent.responses);
    }
}

CatalogLockedCommitResult CatalogStore::commitUnderLock(
    const zkutil::ZooKeeperPtr & lock_session, const CatalogPlan & plan, const FindApplied & find_applied) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogStore::commitUnderLock");
    const auto commit = buildCommit(plan);
    const auto sent = send(lock_session, commit.requests, find_applied, /*resend=*/ false);
    switch (sent.status)
    {
        case SendResult::Status::Applied:
            detachLocks(plan);
            /// `send` closes the session as soon as an answer is lost, and goes on with another one.
            return sent.zookeeper == lock_session ? CatalogLockedCommitResult::Committed : CatalogLockedCommitResult::CommittedWithoutLock;
        case SendResult::Status::LostNotApplied:
            return CatalogLockedCommitResult::Lost;
        case SendResult::Status::Refused:
            break;
    }
    if (getRefusedResult(plan, commit, sent.code, sent.failed_request, sent.responses).status == CatalogCommitResult::Status::NameExists)
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Object {} of the Shared Catalog cannot get its name, it is taken", plan.targets.back().uuid);
    throw Exception(ErrorCodes::LOGICAL_ERROR, "A commit to the Shared Catalog was refused without a reason");
}

std::optional<CatalogObject> CatalogStore::tryReadObject(const zkutil::ZooKeeperPtr & zookeeper, const UUID & uuid) const
{
    String data;
    Coordination::Stat stat;
    if (!zookeeper->tryGet(paths.object(uuid), data, &stat))
        return std::nullopt;
    return parseCatalogObject(uuid, data, stat);
}

EphemeralNodeGuardPtr CatalogStore::renewIntentionLock(
    const zkutil::ZooKeeperPtr & zookeeper, const RecordIdentity & identity, int64_t old_lock_czxid,
    std::vector<int64_t> & lock_sessions) const
{
    const String lock_path = paths.intentionLock(identity.uuid);
    for (size_t attempt = 0; attempt <= MAX_RETRIES; ++attempt)
    {
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCheckInstanceRequest(paths.object(identity.uuid), identity.czxid, identity.version));

        /// The node of a lost session stays until the session expires. It is known to be ours, so there is nothing to wait for.
        Coordination::Stat stat;
        if (zookeeper->exists(lock_path, &stat))
        {
            if (stat.ephemeralOwner == zookeeper->getClientID())
                return std::make_shared<zkutil::EphemeralNodeGuard>(zookeeper, lock_path, stat.czxid);
            if (stat.czxid != old_lock_czxid && std::ranges::find(lock_sessions, stat.ephemeralOwner) == lock_sessions.end())
                throw Exception(ErrorCodes::ABORTED, "Object {} of the Shared Catalog is locked by another session", identity.uuid);
            ops.emplace_back(zkutil::makeCheckInstanceRequest(lock_path, stat.czxid));
            ops.emplace_back(zkutil::makeRemoveRequest(lock_path, -1));
        }

        const size_t lock_request = ops.size();
        zkutil::EphemeralNodeGuard::addCreateRequests(ops, lock_path);
        lock_sessions.push_back(zookeeper->getClientID());
        Coordination::Responses responses;
        const auto code = zookeeper->tryMulti(ops, responses, /*check_session_valid=*/ true);
        if (code == Coordination::Error::ZOK)
            return std::make_shared<zkutil::EphemeralNodeGuard>(
                zookeeper, lock_path, zkutil::EphemeralNodeGuard::getCreatedCzxid(responses, lock_request));
        if (zkutil::getFailedOpIndex(code, responses) == 0)
            break;
        /// The old lock went away between the read and the multi.
    }
    throw Exception(ErrorCodes::ABORTED,
        "The creation of object {} in the Shared Catalog was interrupted: its session was lost, and the object was cleaned up", identity.uuid);
}

CatalogIntention CatalogStore::beginObject(
    const UUID & uuid, CatalogRecord record, CatalogObject parent, const Coordination::Requests & extra) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogStore::beginObject");
    if (record.isDatabase() || record.instance || record.parent_uuid != parent.identity.uuid || !parent.record.isDatabase())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} cannot begin as an INTENTION of the Shared Catalog", uuid);
    record.stage = CatalogObjectStage::Intention;

    for (size_t retry = 0;; ++retry)
    {
        record.operation_id = UUIDHelpers::generateV4();
        if (const auto problem = record.findProblem())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} begins with a wrong record in the Shared Catalog: {}", uuid, *problem);

        const String lock_path = paths.intentionLock(uuid);
        constexpr size_t parent_request = 0;
        constexpr size_t record_request = 1;
        constexpr size_t lock_request = 2;
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCheckInstanceRequest(
            paths.object(parent.identity.uuid), parent.identity.czxid, parent.identity.version));
        ops.emplace_back(zkutil::makeCreateRequest(paths.object(uuid), record.serialize(), zkutil::CreateMode::Persistent));
        zkutil::EphemeralNodeGuard::addCreateRequests(ops, lock_path);
        ops.insert(ops.end(), extra.begin(), extra.end());

        CatalogIntention intention{.object = {.identity = {.uuid = uuid, .czxid = 0, .version = 0}, .record = record}, .lock = nullptr};
        auto find_applied = [&](const zkutil::ZooKeeperPtr & zookeeper)
        {
            /// It is not in the history, but nobody else changes the record.
            const auto current = tryReadObject(zookeeper, uuid);
            if (!current || current->record.operation_id != record.operation_id)
                return false;
            intention.object.identity = current->identity;
            /// The lock was created by the same transaction as the record, so it has the same czxid.
            intention.lock = renewIntentionLock(zookeeper, current->identity, current->identity.czxid, intention.lock_sessions);
            return true;
        };
        const auto sent = send(session->get(), ops, find_applied, /*resend=*/ true);
        if (sent.status == SendResult::Status::Applied)
        {
            if (!intention.lock)
            {
                const int64_t czxid = zkutil::EphemeralNodeGuard::getCreatedCzxid(sent.responses, lock_request);
                intention.object.identity.czxid = czxid;
                intention.lock = std::make_shared<zkutil::EphemeralNodeGuard>(sent.zookeeper, lock_path, czxid);
            }
            return intention;
        }
        if (sent.status == SendResult::Status::LostNotApplied)
            throw Exception(ErrorCodes::ABORTED,
                "The connection to Keeper was lost twice at the beginning of the creation of object {} ({}). You can retry this error",
                uuid, sent.code);

        if (sent.failed_request == parent_request && retry < MAX_RETRIES)
        {
            sent.zookeeper->sync(paths.uuids());
            parent = refreshReference(sent.zookeeper, parent);
            continue;
        }
        if (sent.failed_request == record_request && sent.code == Coordination::Error::ZNODEEXISTS)
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "There is an object with UUID {} in the Shared Catalog already", uuid);
        throw Exception(ErrorCodes::ABORTED,
            "Cannot begin the creation of object {} in the Shared Catalog: something it depends on was changed ({}). You can retry this error",
            uuid, sent.code);
    }
}

Coordination::Requests CatalogStore::buildOwnedRootRequests(
    const CatalogIntention & intention, const CatalogRecord & record, const Coordination::Requests & create_root) const
{
    /// The version is always 0 here, never -1: so this is applied only once, and never after the object has left INTENTION.
    const auto & identity = intention.object.identity;
    Coordination::Requests ops;
    ops.emplace_back(intention.lock->makeCheckRequest());
    ops.emplace_back(zkutil::makeCheckInstanceRequest(paths.object(identity.uuid), identity.czxid, /*version=*/ 0));
    ops.insert(ops.end(), create_root.begin(), create_root.end());
    ops.emplace_back(zkutil::makeSetRequest(paths.object(identity.uuid), record.serialize(), 0));
    return ops;
}

int64_t CatalogStore::createOwnedRoot(
    CatalogIntention & intention, CatalogInstance instance, const Coordination::Requests & create_root, const String & root_data) const
{
    auto component_guard = Coordination::setCurrentComponent("SharedCatalogStore::createOwnedRoot");
    auto & identity = intention.object.identity;
    auto & known_record = intention.object.record;
    CatalogRecord record = known_record;
    record.instance = std::move(instance);
    if (!intention.lock || identity.version != 0 || known_record.instance || !record.hasUnresolvedInstance() || create_root.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The root of object {} cannot be created now", identity.uuid);
    const String root_path = *record.getInstancePath();
    const bool is_table = std::holds_alternative<SharedMergeTreeInstance>(*record.instance);
    if (!is_table && root_data.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The coordination root {} has no mark of its creation", root_path);

    constexpr size_t root_requests_begin = 2;
    for (size_t retry = 0;; ++retry)
    {
        /// The multi is sent by the session that has the lock. If that one is lost, the node of the lock is still there for a while, and it
        /// would satisfy the check, but not protect the creation: the lock is taken again before anything else.
        if (const auto zookeeper = session->get(); zookeeper != intention.lock->getZooKeeper())
        {
            zookeeper->sync(paths.uuids());
            intention.lock = renewIntentionLock(zookeeper, identity, intention.lock->getCzxid(), intention.lock_sessions);
        }
        intention.lock->getZooKeeper()->createAncestors(root_path);

        /// Built in every round: after a loss `find_applied` has replaced the lock.
        const auto ops = buildOwnedRootRequests(intention, record, create_root);
        const size_t set_request = ops.size() - 1;

        std::optional<int64_t> found_czxid;
        auto find_applied = [&](const zkutil::ZooKeeperPtr & zookeeper)
        {
            const auto current = tryReadObject(zookeeper, identity.uuid);
            if (!current || current->identity.czxid != identity.czxid || current->record.stage != CatalogObjectStage::Intention)
                throw Exception(ErrorCodes::ABORTED, "The creation of object {} was interrupted: it was cleaned up", identity.uuid);
            intention.lock = renewIntentionLock(
                zookeeper, current->identity, intention.lock->getCzxid(), intention.lock_sessions);
            if (!current->record.instance)
                return false;

            /// tryReadObject has replaced `self` with the number.
            String current_root_data;
            Coordination::Stat root_stat;
            bool is_ours = zookeeper->tryGet(root_path, current_root_data, &root_stat)
                && root_stat.czxid == current->record.getInstanceCzxid() && *current->record.getInstancePath() == root_path;
            if (is_table)
            {
                const auto * table = std::get_if<SharedMergeTreeInstance>(&*current->record.instance);
                is_ours = is_ours && table && table->path_on_disk == std::get<SharedMergeTreeInstance>(*record.instance).path_on_disk;
            }
            else
                is_ours = is_ours && current_root_data == root_data;
            if (!is_ours)
                throw Exception(ErrorCodes::ABORTED, "The root {} was not created by this query for object {}", root_path, identity.uuid);
            found_czxid = root_stat.czxid;
            return true;
        };

        /// It is not sent again as it is: after a loss the lock is another one.
        const auto sent = send(intention.lock->getZooKeeper(), ops, find_applied, /*resend=*/ false);
        if (sent.status == SendResult::Status::Applied)
        {
            /// The transaction that created the root was the last change of the record.
            const int64_t root_czxid = found_czxid ? *found_czxid
                : dynamic_cast<const Coordination::SetResponse &>(*sent.responses.at(set_request)).stat.mzxid;
            record.resolveInstance(root_czxid);
            known_record = std::move(record);
            identity.version = 1;
            return root_czxid;
        }

        const bool is_root_request = sent.status == SendResult::Status::Refused
            && sent.failed_request >= root_requests_begin && sent.failed_request < set_request;
        if (is_root_request && sent.code == Coordination::Error::ZNODEEXISTS)
            throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Path {} in Keeper is used by another table", root_path);
        /// The empty ancestors may be removed by a DROP of another table.
        const bool can_retry = sent.status == SendResult::Status::LostNotApplied
            || (is_root_request && sent.code == Coordination::Error::ZNONODE);
        if (!can_retry || retry >= MAX_RETRIES)
            throw Exception(ErrorCodes::ABORTED,
                "Cannot create the root {} of object {}: the creation was interrupted ({})", root_path, identity.uuid, sent.code);
    }
}

CatalogPlan::Target makeCatalogPromotion(const CatalogObject & object, EphemeralNodeGuardPtr intention_lock, std::vector<UUID> inner_uuids)
{
    if (!intention_lock)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} of the Shared Catalog is not locked by its creator", object.identity.uuid);
    auto target = makeIntentionExit(object, CatalogObjectStage::Created);
    target.after->inner_uuids = std::move(inner_uuids);
    target.lock = std::move(intention_lock);
    return target;
}

CatalogPlan::Target makeCatalogFailedCreation(const CatalogObject & object, EphemeralNodeGuardPtr intention_lock, UInt64 time)
{
    if (!intention_lock)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} of the Shared Catalog is not locked by its creator", object.identity.uuid);
    auto target = makeIntentionExit(object, CatalogObjectStage::DropInProgress);
    target.after->drop_reason = CatalogDropReason::FailedCreate;
    target.after->drop_time = time;
    target.lock = std::move(intention_lock);
    return target;
}

CatalogPlan::Target makeCatalogStuckIntentionCleanup(const CatalogObject & object, UInt64 time)
{
    auto target = makeIntentionExit(object, CatalogObjectStage::DropInProgress);
    target.after->drop_reason = CatalogDropReason::StuckIntention;
    target.after->drop_time = time;
    target.require_no_intention_lock = true;
    return target;
}

void addCatalogInstanceChecks(Coordination::Requests & requests, const CatalogRecord & record)
{
    if (!record.instance)
        return;
    const auto czxid = record.getInstanceCzxid();
    if (!czxid)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The czxid of the instance of `{}` is not known", record.name);
    const String & path = *record.getInstancePath();
    requests.emplace_back(zkutil::makeCheckInstanceRequest(path, *czxid));
    if (std::holds_alternative<SharedMergeTreeInstance>(*record.instance))
        requests.emplace_back(zkutil::makeCheckRequest(path + "/dropped", -1, /*not_exists=*/ true));
}

}
