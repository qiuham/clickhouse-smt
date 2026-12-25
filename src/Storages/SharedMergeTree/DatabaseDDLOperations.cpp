#include <Storages/SharedMergeTree/DatabaseDDLOperations.h>

#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Core/UUID.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

LoggerPtr databaseDDLLog()
{
    return getLogger("SharedMergeTreeDatabaseDDL");
}

}

KeeperProof KeeperProof::create(const ZooKeeperMetadataTransaction & txn)
{
    KeeperProof proof;
    proof.value = toString(UUIDHelpers::generateV4());
    proof.path = fs::path(txn.getTaskZooKeeperPath()) / ("smt_keeper_proof_" + proof.value);
    auto keeper = txn.getZooKeeper();
    keeper->create(proof.path, proof.value, zkutil::CreateMode::Persistent);
    Coordination::Stat stat;
    if (!keeper->exists(proof.path, &stat))
        throw Exception(ErrorCodes::ABORTED, "Node {} disappeared right after it was created: the task of the database is gone", proof.path);
    proof.czxid = stat.czxid;
    return proof;
}

bool KeeperProof::isSeenBy(const zkutil::ZooKeeperPtr & keeper, const String & sync_path) const
{
    /// The session may be connected to a node of Keeper that is behind.
    keeper->sync(sync_path);
    String data;
    Coordination::Stat stat;
    return keeper->tryGet(path, data, &stat) && data == value && stat.czxid == czxid;
}

Coordination::RequestPtr KeeperProof::makeCheck() const
{
    return StorageSharedMergeTree::makeCheckStatRequest(path, /*version=*/ 0, czxid);
}

std::shared_ptr<DatabaseDDLOperations> DatabaseDDLOperations::create(const ContextPtr & query_context, const StorageSharedMergeTree & storage)
{
    const auto txn = query_context ? query_context->getZooKeeperMetadataTransaction() : nullptr;
    /// No task: the background application of a structure has a transaction without one.
    if (!txn || txn->isExecuted() || txn->getTaskZooKeeperPath().empty())
        return nullptr;

    /// The object first: it removes the node if the check fails.
    auto res = std::make_shared<DatabaseDDLOperations>(txn, KeeperProof::create(*txn));
    if (!res->proof.isSeenBy(storage.getZooKeeper(), storage.zookeeper_path))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "A SharedMergeTree table and its Replicated database must be in the same Keeper: the task {} of the database is not seen by "
            "the session of table {}", txn->getTaskZooKeeperPath(), storage.getStorageID().getNameForLogs());
    return res;
}

DatabaseDDLOperations::DatabaseDDLOperations(ZooKeeperMetadataTransactionPtr txn_, KeeperProof proof_)
    : txn(std::move(txn_)), proof(std::move(proof_))
{
}

DatabaseDDLOperations::~DatabaseDDLOperations()
{
    if (unknown)
        return;
    try
    {
        /// A lost session: the node goes with the task (DDLWorker::cleanupQueue).
        if (auto keeper = txn->getZooKeeper(); !keeper->expired())
            keeper->tryRemove(proof.path);
    }
    catch (...)
    {
        tryLogCurrentException(databaseDDLLog(), "Cannot remove " + proof.path, LogsLevel::debug);
    }
}

void DatabaseDDLOperations::addTo(Coordination::Requests & requests, const Coordination::Requests & definition)
{
    if (!taken)
    {
        txn->moveOpsTo(operations);
        taken = true;

        /// A run of the same task object that failed with a retryable error has lost the first operations: they are moved into the
        /// transaction of the first run (DDLTaskBase::makeQueryContext). The table would be changed and the task never finished.
        const String finished_path = fs::path(txn->getTaskZooKeeperPath()) / "finished" / "";
        const bool complete = std::ranges::any_of(operations, [&](const Coordination::RequestPtr & request)
        {
            const auto * create = dynamic_cast<const Coordination::CreateRequest *>(request.get());
            return create && create->path.starts_with(finished_path);
        });
        if (!complete)
            throw Exception(ErrorCodes::ABORTED,
                "The task {} of the Replicated database was already tried and its operations are not complete: nothing is applied, the "
                "task must be started anew", txn->getTaskZooKeeperPath());

        /// Of the client the task was started with. Never made again: a newer session belongs to another run of the task.
        txn->getZooKeeper()->addCheckSessionOp(operations);
        operations.push_back(proof.makeCheck());
    }
    begin = requests.size();
    requests.insert(requests.end(), operations.begin(), operations.end());
    requests.insert(requests.end(), definition.begin(), definition.end());
    end = requests.size();
}

void DatabaseDDLOperations::throwRefused(const String & what, Coordination::Error code) const
{
    /// Not an error DDLWorker::tryExecuteQuery repeats with the same task object.
    throw Exception(ErrorCodes::ABORTED,
        "{} was not applied: the operations of the task {} of the Replicated database were refused ({}). The task was cancelled, its "
        "session was replaced, or the table is not in the same Keeper as the database any more", what, txn->getTaskZooKeeperPath(), code);
}

SharedMergeTreePublishMemo makePublishMemo(const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper)
{
    SharedMergeTreePublishMemo memo;
    memo.id = toString(UUIDHelpers::generateV4());
    auto keeper = ZooKeeperWithFaultInjection::createInstance(0, 0, zookeeper, "SharedMergeTreeDatabaseDDL", databaseDDLLog());
    if (!memo.chooseBucket(keeper, storage.getWriteBarrier()))
        throw Exception(ErrorCodes::ABORTED, "The memo bucket of the current time is closed already (clock skew?)");
    return memo;
}

CommitOutcome decideByMemo(const StorageSharedMergeTree & storage, const SharedMergeTreePublishMemo & memo,
    const DatabaseDDLOperations * database_ddl, const zkutil::ZooKeeperArgs & sender) noexcept
{
    try
    {
        /// No request of the old session can be applied after the reads made with this one (design 4.3).
        auto zookeeper = storage.getZooKeeperAfterFence();
        if (database_ddl && !database_ddl->getProof().isSeenBy(zookeeper, storage.zookeeper_path))
            return CommitOutcome::Unknown;   /// Not "not applied": it is not known what this Keeper says about the request.
        const auto committed = memo.isCommitted(zookeeper);
        if (!committed)
            return CommitOutcome::Unknown;
        if (*committed)
            return CommitOutcome::Committed;
        if (database_ddl)
        {
            /// The fence is the version of one node: with other paths (a reloaded configuration) it does not stop the sender.
            const auto fenced = zookeeper->getArgs();
            if (fenced.sessions_path != sender.sessions_path || fenced.zookeeper_name != sender.zookeeper_name)
                return CommitOutcome::Unknown;
        }
        return CommitOutcome::NotCommitted;
    }
    catch (...)
    {
        tryLogCurrentException(databaseDDLLog(), "Cannot decide the outcome of a request by its memo id");
        return CommitOutcome::Unknown;
    }
}

}
