#pragma once

#include <Interpreters/Context_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/types.h>

#include <memory>


namespace DB
{

class StorageSharedMergeTree;
struct SharedMergeTreePublishMemo;
class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

/// Whether a multi was applied, after an answer that does not tell.
enum class CommitOutcome : uint8_t { Committed, NotCommitted, Unknown };

/// A node only this statement knows, made by the session the database gave the task to. A request that checks it can be applied
/// only by the same Keeper with the same chroot, whichever session sends it. Persistent: it still proves the Keeper after that
/// session is lost, when the outcome of a request must be decided. It is in the node of the task, and goes with it at the latest.
struct KeeperProof
{
    String path;
    String value;
    int64_t czxid = 0;

    static KeeperProof create(const ZooKeeperMetadataTransaction & txn);
    /// After a sync of `sync_path` (a node of the table). False: another Keeper, another chroot, or the node is gone. A Keeper
    /// error is thrown.
    bool isSeenBy(const zkutil::ZooKeeperPtr & keeper, const String & sync_path) const;
    Coordination::RequestPtr makeCheck() const;
};

/** The operations of a DDL of a Replicated database (its log pointer, the status of the task, ...), committed by the multi that
  * applies the statement to the table, as StorageReplicatedMergeTree::alter does (R:7140). With them go the check of the session
  * the task was given to, and the proof that it is the same Keeper.
  *
  * One object for one statement, whatever is computed or sent again: the operations can be taken from the transaction only once.
  */
class DatabaseDDLOperations
{
public:
    /// Nothing if the statement is not a task of a Replicated database. Refuses a database in another Keeper than the table.
    /// Takes nothing yet.
    static std::shared_ptr<DatabaseDDLOperations> create(const ContextPtr & query_context, const StorageSharedMergeTree & storage);

    DatabaseDDLOperations(ZooKeeperMetadataTransactionPtr txn_, KeeperProof proof_);
    ~DatabaseDDLOperations();

    /// Appends the operations to the multi that applies the whole statement, and `definition` (what the statement changes in the
    /// database). The first call takes them from the transaction; throws ABORTED if they are not complete.
    void addTo(Coordination::Requests & requests, const Coordination::Requests & definition = {});

    /// Whether the request (an index in the requests given to addTo) is one of them.
    bool contains(size_t failed_request) const { return failed_request >= begin && failed_request < end; }
    /// The multi was refused by one of them: this run of the task is over, nothing was applied.
    [[noreturn]] void throwRefused(const String & what, Coordination::Error code) const;

    /// Only after the whole multi is proven to be applied.
    void setCommitted() noexcept { committed = true; }
    bool isCommitted() const noexcept { return committed; }
    /// The outcome of the multi is not known: the proof stays in Keeper.
    void setUnknown() noexcept { unknown = true; }

    const KeeperProof & getProof() const { return proof; }

private:
    ZooKeeperMetadataTransactionPtr txn;
    KeeperProof proof;
    Coordination::Requests operations;
    size_t begin = 0;
    size_t end = 0;
    bool taken = false;
    bool committed = false;
    bool unknown = false;
};

/// The memo id of one multi that is not an insert, in the bucket that is open now. A new one after the multi is proven to be not applied.
/// `zookeeper`: the session the multi is sent with (a resend: the one after the fence, the session of the table can be lost).
SharedMergeTreePublishMemo makePublishMemo(const StorageSharedMergeTree & storage, const zkutil::ZooKeeperPtr & zookeeper);

/// Decides by the memo id of a multi whether it was applied, after the fence of the session that sent it. `sender`: the
/// arguments of that session. With the operations of a database, only where they were sent to: a memo that is not found in another
/// Keeper, or without the fence of that very session, proves nothing. Never throws.
CommitOutcome decideByMemo(const StorageSharedMergeTree & storage, const SharedMergeTreePublishMemo & memo,
    const DatabaseDDLOperations * database_ddl, const zkutil::ZooKeeperArgs & sender) noexcept;

}
