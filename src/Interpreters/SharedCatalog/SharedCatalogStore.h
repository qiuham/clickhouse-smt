#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogHistory.h>
#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <Interpreters/SharedCatalog/SharedCatalogRecord.h>
#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/EphemeralNodeGuard.h>

#include <functional>
#include <memory>
#include <optional>
#include <vector>


namespace DB
{

using EphemeralNodeGuardPtr = std::shared_ptr<zkutil::EphemeralNodeGuard>;

/// One visible change of the catalog (G23 design 3.5). It is bound to the instances of the objects, not to their names.
struct CatalogPlan
{
    struct Target
    {
        UUID uuid{};
        /// nullopt: created by this commit. Only a database: a table begins with CatalogStore::beginObject.
        std::optional<CatalogObject> before;
        /// nullopt: the record is removed. `operation_id` is filled in by buildCommit.
        std::optional<CatalogRecord> after;
        /// `intention_lock` or `drop_lock` of the object: checked, and removed together with the change.
        EphemeralNodeGuardPtr lock;
        /// There must be no `intention_lock`: nobody is creating the object any more.
        bool require_no_intention_lock = false;
    };

    /// Another one for every multi.
    UUID operation_id = UUIDHelpers::generateV4();
    std::vector<Target> targets;
    /// What the targets depend on: written with the same data, just for a new version, so that it cannot be dropped at the same time.
    std::vector<CatalogObject> blockers;
    /// The databases of the targets: their czxid and version are checked, but nothing is written, so that the changes of different tables
    /// do not conflict. The version is needed: DROP DATABASE changes only it, not the czxid, and nothing may be added to the database then.
    std::vector<CatalogObject> parents;
    /// Requests of the table and of the refresh task.
    Coordination::Requests extra;
    /// Maps a failure of `extra` (by the index in it) to an exception and throws it.
    std::function<void(size_t index, Coordination::Error code)> on_extra_failed;
    /// Called after `parents` and `blockers` were read again and `operation_id` was changed: checks the dependencies once more, and
    /// builds `extra` again if it has `operation_id`. Must not change the targets. Throws to give up.
    std::function<void(CatalogPlan & plan)> on_refreshed;

    /// The newest entry of the history that the plan has seen: its own entry is after it.
    Int32 history_seq = -1;

    String initiator;
    String query_id;
    /// By sanitizeQueryForHistory.
    String sanitized_query;
};

/// The multi of a plan.
struct CatalogCommit
{
    enum class OpKind : UInt8 { Parent, Blocker, Lock, Target, Name, Extra, Version, History };

    struct Op
    {
        OpKind kind;
        /// In the vector of the plan that the request is made from.
        size_t index;
    };

    UUID operation_id{};
    CatalogHistoryEntry entry;
    Coordination::Requests requests;
    /// Of every request.
    std::vector<Op> ops;
    size_t version_request = 0;
};

struct CatalogCommitResult
{
    enum class Status : UInt8
    {
        Committed,
        NameExists,   /// Nothing was changed: the name of a target is taken. For IF NOT EXISTS, or for an error.
    };

    Status status = Status::Committed;
    /// Not less than the version of the commit. 0 if nothing was changed.
    Int32 version = 0;
    UUID operation_id{};
    /// Of the target whose name is taken.
    size_t target = 0;
};

/// Of a commit that is protected by a lock of its session. If Keeper has refused it, or if it is not known whether it was applied, there is an
/// exception instead.
enum class CatalogLockedCommitResult : UInt8
{
    Committed,
    /// It was applied, but the answer was lost. The lock has gone with its session: it has to be taken again before anything else is done.
    CommittedWithoutLock,
    /// It was not applied and never will be, and the lock is lost as well.
    Lost,
};

/// A table that is being created.
struct CatalogIntention
{
    /// The instance is resolved: its czxid is known as soon as the root exists.
    CatalogObject object;
    EphemeralNodeGuardPtr lock;
    /// The sessions that have tried to take the lock. If the answer was lost, the lock of one of them may be there with a czxid that
    /// nobody knows.
    std::vector<int64_t> lock_sessions = {};
};

/** The only writer of the records, of `uuids` and of the history. Every visible change is one multi of buildCommit, so the version of
  * `uuids` and the history always grow together, by one (design 2.6); utils/check-shared-catalog-commit.py verifies that there is no
  * other place that writes them.
  *
  * The changes of an INTENTION are not visible and are not in the history.
  */
class CatalogStore
{
public:
    explicit CatalogStore(std::shared_ptr<const CatalogSession> session_, CatalogReadLimits read_limits_ = {});

    /// Throws LOGICAL_ERROR if the plan would write a contradiction.
    CatalogCommit buildCommit(const CatalogPlan & plan) const;

    /// Commits the plan, or throws:
    ///  - a target was changed: ABORTED at once, the user repeats the query;
    ///  - a parent or a dependency was changed: tries again up to 3 times with the same targets, unless it is gone;
    ///  - UNKNOWN_STATUS_OF_TRANSACTION: the answer was lost, and it is not possible to find out what happened.
    CatalogCommitResult commit(CatalogPlan plan) const;

    /// Tells whether a multi was applied. Called with a new session, when a request that is still on its way cannot be applied any more.
    /// If it cannot tell, it throws.
    using FindApplied = std::function<bool(const zkutil::ZooKeeperPtr & zookeeper)>;

    /// For a plan that checks an ephemeral lock of `lock_session`. It is sent by this very session and never again: another session has not
    /// got the lock, although its node may be there for a while. Nothing of the plan is read again either. If the answer is lost,
    /// `find_applied` decides (not the history, a part of which may be removed while the lock is held for a long time).
    CatalogLockedCommitResult commitUnderLock(
        const zkutil::ZooKeeperPtr & lock_session, const CatalogPlan & plan, const FindApplied & find_applied) const;

    /// For the requests of buildCommit that somebody else sends as a part of an own multi. `responses` are of these requests.
    /// The version of the commit.
    static Int32 getCommittedVersion(const CatalogCommit & commit, const Coordination::Responses & responses);
    /// One of the requests was refused. If it is about something that the targets depend on, reads that again and changes the operation, as
    /// commit() does; `retries` is how many times it was done already. Otherwise throws the same as commit().
    void handleRefusal(
        CatalogPlan & plan, const CatalogCommit & commit, Coordination::Error code, const Coordination::Responses & responses,
        size_t retries) const;

    /// Creates the record of a table as an INTENTION together with its lock. `parent` is its database. `extra`: additional checks.
    CatalogIntention beginObject(
        const UUID & uuid, CatalogRecord record, CatalogObject parent, const Coordination::Requests & extra = {}) const;

    /// Creates the root of the shared entity of the object, and writes the entity into the record by the same multi (design 2.2).
    /// `create_root` creates the root and its first children, `instance` has no czxid. `root_data` is the data of the root: for a
    /// coordination root it must have a random mark of this attempt, the root of a table is known by its random `path_on_disk`. Never
    /// joins an existing root: throws TABLE_ALREADY_EXISTS. Returns the czxid of the root.
    int64_t createOwnedRoot(
        CatalogIntention & intention, CatalogInstance instance, const Coordination::Requests & create_root, const String & root_data) const;

    /// The multi of createOwnedRoot, with the lock that `intention` has now. `record` is with the new instance.
    Coordination::Requests buildOwnedRootRequests(
        const CatalogIntention & intention, const CatalogRecord & record, const Coordination::Requests & create_root) const;

    /// Takes the lock again with a new session, after the one that created the node `old_lock_czxid` was lost; `identity` is the current one
    /// of the record. Throws ABORTED if the INTENTION is cleaned up already, or if the lock is not one of this creation.
    EphemeralNodeGuardPtr renewIntentionLock(
        const zkutil::ZooKeeperPtr & zookeeper, const RecordIdentity & identity, int64_t old_lock_czxid,
        std::vector<int64_t> & lock_sessions) const;

    std::optional<CatalogObject> tryReadObject(const zkutil::ZooKeeperPtr & zookeeper, const UUID & uuid) const;

    /// The version of the commit with this operation if it is in the history after `history_seq`, nullopt if it surely is not there.
    /// Throws UNKNOWN_STATUS_OF_TRANSACTION if a part of the history that could have it is removed.
    std::optional<Int32> findCommit(const zkutil::ZooKeeperPtr & zookeeper, const UUID & operation_id, Int32 history_seq) const;

private:
    struct SendResult
    {
        enum class Status : UInt8
        {
            Applied,
            Refused,          /// `code` and `failed_request` say why.
            LostNotApplied,   /// The answer was lost; it was not applied and never will be.
        };

        Status status = Status::Applied;
        /// The last used session.
        zkutil::ZooKeeperPtr zookeeper;
        /// Empty if the answer was lost.
        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;
        size_t failed_request = 0;
    };

    /// Sends a multi with `check_session_valid`. If the answer is lost, finds out what happened, and with `resend` sends it once more.
    /// The multi must not be able to be applied twice.
    SendResult send(
        zkutil::ZooKeeperPtr zookeeper, const Coordination::Requests & requests, const FindApplied & find_applied, bool resend) const;

    /// Something that the targets depend on was changed.
    static bool isReferenceRefused(const CatalogCommit & commit, size_t failed_request);
    /// The outcome of a commit that Keeper has refused: the name is taken, or an exception.
    static CatalogCommitResult getRefusedResult(
        const CatalogPlan & plan, const CatalogCommit & commit, Coordination::Error code, size_t failed_request,
        const Coordination::Responses & responses);
    static void detachLocks(const CatalogPlan & plan);

    /// Reads `plan.parents` and `plan.blockers` again; throws if one of them is not the same object or is not Created any more.
    void refreshReferences(CatalogPlan & plan) const;
    CatalogObject refreshReference(const zkutil::ZooKeeperPtr & zookeeper, const CatalogObject & object) const;

    const std::shared_ptr<const CatalogSession> session;
    const CatalogPaths & paths;
    const CatalogReadLimits read_limits;
    const LoggerPtr log;
};

/// The commits that take an object out of INTENTION. `object` is read together with its Stat (tryReadObject, CatalogIntention), so the
/// czxid of the instance is a number (design 2.2).
CatalogPlan::Target makeCatalogPromotion(const CatalogObject & object, EphemeralNodeGuardPtr intention_lock, std::vector<UUID> inner_uuids);
/// The creation has failed. The removal goes the same way as after a DROP.
CatalogPlan::Target makeCatalogFailedCreation(const CatalogObject & object, EphemeralNodeGuardPtr intention_lock, UInt64 time);
/// Nobody holds `intention_lock` for a long time.
CatalogPlan::Target makeCatalogStuckIntentionCleanup(const CatalogObject & object, UInt64 time);

/// The checks that the entity of the object is still there and is not being removed. For `extra`.
void addCatalogInstanceChecks(Coordination::Requests & requests, const CatalogRecord & record);

}
