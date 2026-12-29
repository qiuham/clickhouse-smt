#pragma once

#include <Core/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <chrono>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <vector>

namespace DB
{

/// Read-only inventory of the S3 object keys that the Keeper metadata tree of a `s3_with_keeper` disk references.
///
/// The walker only ever reads Keeper (`getChildren`/`tryGet`/`exists`); it never writes a node and never starts a real
/// `MetadataStorageFromKeeper` (whose `startup()` creates nodes). It uses the same narrow public helpers the storage uses
/// (`parsePendingCopyRecord`, `KeeperBlobsList::decode`/`collectObjects`, `DiskObjectStorageMetadata::deserializeFromString`,
/// `escapeForFileName`/`unescapeForFileName`, `KeeperBlobManager::deserializeBatch`, `MetadataStorageFromKeeper::isLink`).
///
/// The walk is run twice over the fixed order (directory tree -> `_blob_manager/links` -> `refcount` -> `pending_copies`
/// -> `dead`, and finally `_transactions` as an activity hint only), and the object keys mentioned by any pass form the
/// protection set. A per-key reference is recorded in three independent dimensions (design 5):
///   form     {File, Link, BlobsList, Refcount}
///   location {NormalPath, ReservedDir, Shadow}
///   life     {PendingCopy, Dead}
/// The directory instances `(czxid, version, cversion, pzxid, numChildren)` and the file instances `(czxid, version)` read in
/// every pass are compared; a change triggers a rescan (up to a few rounds), and a walk that cannot be confirmed complete is
/// marked `degraded` (the caller must then never report an `orphan_candidate`).
struct KeeperBlobReferenceWalkOptions
{
    /// Run sync(keeper_path) on the actual session before the required-node check on every round.
    bool sync_on_start = false;
    /// Fail with Unstable on session loss instead of reconnecting and rerunning (reclaim requires the synced session).
    bool reject_session_reconnect = false;
};

class KeeperBlobReferenceWalker
{
public:
    enum class Form : UInt8
    {
        File = 1,
        Link = 2,
        BlobsList = 3,
        Refcount = 4,
    };

    enum class Location : UInt8
    {
        NormalPath = 1,
        ReservedDir = 2,
        Shadow = 3,
    };

    enum class Life : UInt8
    {
        PendingCopy = 1,
        Dead = 2,
    };

    enum class Status : UInt8
    {
        Complete = 1,
        Incomplete = 2,
        Unstable = 3,
    };

    /// The classification of one mentioned key (design 5, the flat order).
    enum class Classification : UInt8
    {
        Referenced = 1,
        ReferencedReserved = 2,
        LinkWithoutPath = 3,
        RefcountWithoutOwner = 4,
        PendingRemoval = 5,
        PendingCopy = 6,
        Inconsistent = 7,
        /// Empty form and empty life: the key was never mentioned; the age-based decision is the caller's.
        NotReferenced = 8,
    };

    /// The three independent reference dimensions of one object key, merged over all passes.
    struct KeyDimensions
    {
        std::set<Form> form;
        std::set<Location> location;
        std::set<Life> life;
        /// The Keeper node paths that mentioned the key (for the report).
        std::set<String> keeper_nodes;
    };

    /// What tells one state of a directory from another.
    struct DirectoryInstance
    {
        Int64 czxid = 0;
        Int32 version = 0;
        Int32 cversion = 0;
        Int64 pzxid = 0;
        Int32 numChildren = 0;
        bool operator==(const DirectoryInstance &) const = default;
    };

    struct WalkResult
    {
        Status status = Status::Complete;
        /// true once any node was unreadable/unparseable or the tree could not be walked cleanly: no `orphan_candidate` may be
        /// reported from such a walk (everything unmatched becomes `unknown`).
        bool degraded = false;
        /// Wall clock taken before the Keeper traversal starts: the age of an S3 object is compared to this moment, never to the
        /// (later) S3 listing time.
        std::chrono::system_clock::time_point keeper_start;
        /// Protection set: the union of every key mentioned by any pass or rescan, with the merged dimensions.
        std::map<String, KeyDimensions> mentioned;
        /// Keys that had both a form and a life within one pass (design 5 rule 1).
        std::set<String> inconsistent;
        /// Keys whose (form, life) signature differed between two passes (a cross-pass state change, not a contradiction).
        std::set<String> changed;
        std::set<String> unparseable_nodes;
        /// Nodes whose children do not match the layout the storage writes (an unknown layout): the walk is degraded.
        std::set<String> layout_violations;
        /// Link ids whose `links/<id>` record has no file node pointing to it (still protected).
        std::set<String> link_without_path;
        /// Object keys whose `refcount/<key>` value differs from the number of `blobs.list` parts that hold the key.
        std::set<String> refcount_mismatch;
        /// `blobs.list` parts that hold no object (an empty layout, G21): an informational count only.
        size_t empty_blobs_list_layouts = 0;
        /// Activity hint only: the number of `_transactions` proof records and their newest ctime. Not a proof of anything
        /// in flight, and not used for protection or classification.
        size_t transactions_count = 0;
        Int64 last_transaction_ctime = 0;
        /// A human-readable note about the status.
        String note;
        /// The root node instance `czxid:version:cversion:pzxid:numChildren` of the final converged pass. Conservative
        /// identity check for reclaim (not a globally unique cluster identity).
        String keeper_root_instance;
        Int64 keeper_root_czxid = 0;
        Int32 keeper_root_version = 0;
        /// Every directory of the disk (the service ones too) as the final converged pass saw it: whoever acts on the result checks that
        /// they are still the same. A server that publishes, removes or renames anything changes at least one of them.
        std::map<String, DirectoryInstance> directories;
    };

    explicit KeeperBlobReferenceWalker(size_t batch_size_hint_ = 0) : batch_size_hint(batch_size_hint_) {}

    /// Walks the Keeper tree rooted at `keeper_path` (the object key prefix of the disk; empty or `/` is refused). The
    /// connection is read-only and is created by the caller with `ZooKeeper::createWithoutKillingPreviousSessions` (no session
    /// node is written). On a lost session the walker reconnects once with the same args and reruns; a second loss is `unstable`.
    WalkResult walk(zkutil::ZooKeeperPtr zookeeper, const String & keeper_path, const KeeperBlobReferenceWalkOptions & options = {});

    /// The flat classification (design 5). Rule 1 (form and life together -> inconsistent) is per-pass: the caller of the
    /// report passes whether the key was actually inconsistent within one pass, so a key that moved between a file and the dead
    /// queue across passes is not misreported as a contradiction.
    static Classification classify(const KeyDimensions & dims, bool same_pass_inconsistent);

    /// For a single consistent state: rule 1 is `form` and `life` both non-empty.
    static Classification classify(const KeyDimensions & dims)
    {
        return classify(dims, !dims.form.empty() && !dims.life.empty());
    }

    /// Reporting names (stable strings for TSV/JSONL).
    static const char * formName(Form form);
    static const char * locationName(Location location);
    static const char * lifeName(Life life);
    static const char * statusName(Status status);
    static const char * classificationName(Classification classification);

    /// Test seam: called with the pass index (0, 1, then rescans) before each pass reads Keeper. Tests mutate the Keeper tree
    /// here to exercise the change-detection protocol; production leaves it empty.
    std::function<void(size_t)> pass_begin_hook;

private:
    size_t batch_size_hint = 0;
};

}
