#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/escapeForFileName.h>
#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/OrphanReclaim/KeeperBlobReferenceWalker.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>

#include <map>
#include <set>
#include <string>
#include <vector>

using namespace DB;

namespace
{

using Form = KeeperBlobReferenceWalker::Form;
using WalkerLocation = KeeperBlobReferenceWalker::Location;
using Life = KeeperBlobReferenceWalker::Life;
using Status = KeeperBlobReferenceWalker::Status;
using Classification = KeeperBlobReferenceWalker::Classification;

/// An in-process keeper (implementation "testkeeper"): the same `zkutil::ZooKeeper` interface the walker uses, no network and no
/// session node writes (createWithoutKillingPreviousSessions, like the standalone program).
zkutil::ZooKeeperPtr makeZooKeeper()
{
    zkutil::ZooKeeperArgs args;
    args.implementation = "testkeeper";
    args.session_timeout_ms = 60000;
    args.operation_timeout_ms = 10000;
    return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(args);
}

void createNode(zkutil::ZooKeeperPtr & zk, const String & path, const String & data = "")
{
    zk->createIfNotExists(path, data);
}

/// The root and the seven service nodes the walker requires (metadata_background_cleanup's startup nodes).
void seedBaseTree(zkutil::ZooKeeperPtr & zk)
{
    createNode(zk, "/disk");
    createNode(zk, "/disk/_blob_manager");
    createNode(zk, "/disk/_blob_manager/links");
    createNode(zk, "/disk/_blob_manager/refcount");
    createNode(zk, "/disk/_blob_manager/pending_copies");
    createNode(zk, "/disk/_blob_manager/dead");
    createNode(zk, "/disk/_transactions");
}

/// A standard DiskObjectStorageMetadata record for one object (the format the walker parses).
String makeFileRecord(const String & key, size_t size, const String & rel_path)
{
    DiskObjectStorageMetadata metadata("disk/", rel_path);
    metadata.objects = StoredObjects{StoredObject(key, "", size)};
    return metadata.serializeToString();
}

String makeLinkValue(const String & link_id)
{
    return String(MetadataStorageFromKeeper::LINK_PREFIX) + link_id;
}

String makeBlobsList(const std::map<String, String> & records)
{
    KeeperBlobsList::Entries entries;
    for (const auto & [name, record] : records)
        entries[name] = KeeperBlobsList::Entry{false, record};
    return KeeperBlobsList::encode(entries);
}

String makePendingCopyRecord(const String & id, const String & key, size_t size)
{
    return serializePendingCopyRecord(String(PendingCopyRecord::STATE_PREPARED), id, StoredObjects{StoredObject(key, "", size)});
}

/// A dead-queue batch node value: version, count, then one `size \t key` per object (KeeperBlobManager::serializeBatch).
String makeDeadBatch(const std::vector<std::pair<String, size_t>> & objects)
{
    String data = "1\n" + std::to_string(objects.size()) + "\n";
    for (const auto & [key, size] : objects)
        data += std::to_string(size) + "\t" + key + "\n";
    return data;
}

}

TEST(KeeperBlobReferenceWalker, SourcesAndClassification)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);
    createNode(zk, "/disk/t");
    createNode(zk, "/disk/t/part");
    createNode(zk, "/disk/t/detached");
    createNode(zk, "/disk/shadow");
    createNode(zk, "/disk/shadow/s1");

    /// form=File, location=NormalPath.
    createNode(zk, "/disk/t/data.bin", makeFileRecord("file-key-1", 10, "t/data.bin"));
    /// form=File, location=ReservedDir (under `detached`).
    createNode(zk, "/disk/t/detached/res.bin", makeFileRecord("detached-key", 11, "t/detached/res.bin"));
    /// form=File, location=Shadow (FREEZE copy).
    createNode(zk, "/disk/shadow/s1/data.bin", makeFileRecord("shadow-key", 12, "shadow/s1/data.bin"));
    /// form=Link with a path: the location of the `link:<id>` node propagates to the record's objects.
    createNode(zk, "/disk/t/ln.bin", makeLinkValue("link1"));
    createNode(zk, "/disk/_blob_manager/links/link1", makeFileRecord("link-key-1", 13, "link1"));
    /// form=Link without a path: a link record nobody points to.
    createNode(zk, "/disk/_blob_manager/links/link2", makeFileRecord("link-key-2", 14, "link2"));
    /// form=BlobsList: a part directory whose only child is `blobs.list`; it holds bloblist-key and ref-key once each.
    createNode(zk, "/disk/t/part/blobs.list", makeBlobsList({
        {"data.bin", makeFileRecord("bloblist-key", 15, "data.bin")},
        {"shared.bin", makeFileRecord("ref-key", 16, "shared.bin")},
    }));
    /// form=Refcount: ref-key claims 2 holders (actual 1 -> mismatch); refonly-key has no owner at all.
    createNode(zk, "/disk/_blob_manager/refcount/" + escapeForFileName("ref-key"), "2");
    createNode(zk, "/disk/_blob_manager/refcount/" + escapeForFileName("refonly-key"), "1");
    /// life=PendingCopy.
    createNode(zk, "/disk/_blob_manager/pending_copies/server1");
    createNode(zk, "/disk/_blob_manager/pending_copies/server1/diskd");
    createNode(zk, "/disk/_blob_manager/pending_copies/server1/diskd/rec1", makePendingCopyRecord("rec1", "pc-key", 17));
    /// life=Dead for dead-key, and dead-key-2 which is also still a file -> a same-pass contradiction.
    createNode(zk, "/disk/also-file", makeFileRecord("dead-key-2", 18, "also-file"));
    createNode(zk, "/disk/_blob_manager/dead/batch1", makeDeadBatch({{"dead-key", 100}, {"dead-key-2", 200}}));
    /// _transactions is only an activity hint: one proof record.
    createNode(zk, "/disk/_transactions/server1");
    createNode(zk, "/disk/_transactions/server1/diskd");
    createNode(zk, "/disk/_transactions/server1/diskd/txn1", "");

    /// A batch_size_hint keeps the dead-queue read away from the global server setting (no context in a unit test).
    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    auto result = walker.walk(zk, "/disk");

    EXPECT_EQ(result.status, Status::Complete);
    EXPECT_FALSE(result.degraded);
    EXPECT_TRUE(result.unparseable_nodes.empty());

    const auto & mentioned = result.mentioned;
    auto dims = [&](const String & key) { return mentioned.at(key); };

    EXPECT_TRUE(dims("file-key-1").form.contains(Form::File));
    EXPECT_TRUE(dims("file-key-1").location.contains(WalkerLocation::NormalPath));
    EXPECT_FALSE(dims("file-key-1").location.contains(WalkerLocation::ReservedDir));

    EXPECT_TRUE(dims("shadow-key").location.contains(WalkerLocation::Shadow));
    EXPECT_TRUE(dims("detached-key").location.contains(WalkerLocation::ReservedDir));
    EXPECT_FALSE(dims("detached-key").location.contains(WalkerLocation::NormalPath));

    EXPECT_TRUE(dims("link-key-1").form.contains(Form::Link));
    EXPECT_TRUE(dims("link-key-1").location.contains(WalkerLocation::NormalPath));

    EXPECT_TRUE(dims("link-key-2").form.contains(Form::Link));
    EXPECT_TRUE(dims("link-key-2").location.empty());

    EXPECT_TRUE(dims("bloblist-key").form.contains(Form::BlobsList));
    EXPECT_TRUE(dims("ref-key").form.contains(Form::Refcount));
    EXPECT_TRUE(dims("ref-key").form.contains(Form::BlobsList));
    EXPECT_TRUE(dims("refonly-key").form.contains(Form::Refcount));
    EXPECT_TRUE(dims("pc-key").life.contains(Life::PendingCopy));
    EXPECT_TRUE(dims("dead-key").life.contains(Life::Dead));
    EXPECT_TRUE(dims("dead-key-2").form.contains(Form::File));
    EXPECT_TRUE(dims("dead-key-2").life.contains(Life::Dead));

    EXPECT_EQ(result.link_without_path, std::set<String>{"link2"});
    EXPECT_EQ(result.refcount_mismatch, (std::set<String>{"ref-key", "refonly-key"}));
    EXPECT_EQ(result.inconsistent, std::set<String>{"dead-key-2"});
    EXPECT_TRUE(result.changed.empty());
    EXPECT_EQ(result.transactions_count, 1u);
    EXPECT_EQ(result.empty_blobs_list_layouts, 0u);

    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("file-key-1")), Classification::Referenced);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("shadow-key")), Classification::Referenced);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("detached-key")), Classification::ReferencedReserved);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("link-key-1")), Classification::Referenced);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("link-key-2")), Classification::LinkWithoutPath);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("ref-key")), Classification::Referenced);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("refonly-key")), Classification::RefcountWithoutOwner);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("pc-key")), Classification::PendingCopy);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("dead-key")), Classification::PendingRemoval);
    /// The single-argument classify() applies rule 1 to the merged view; the report passes the per-pass flag explicitly.
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("dead-key-2")), Classification::Inconsistent);
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims("dead-key-2"), /*same_pass_inconsistent*/ false), Classification::Referenced);
}

TEST(KeeperBlobReferenceWalker, DanglingLinkIsUnparseable)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);
    createNode(zk, "/disk/t");
    /// `link:nosuch` with no `links/nosuch` record: the key cannot be resolved -> unparseable -> degraded.
    createNode(zk, "/disk/t/dangling", "link:nosuch");

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    auto result = walker.walk(zk, "/disk");

    EXPECT_EQ(result.status, Status::Incomplete);
    EXPECT_TRUE(result.degraded);
    EXPECT_TRUE(result.unparseable_nodes.contains("/disk/t/dangling"));
}

TEST(KeeperBlobReferenceWalker, EmptyTreeIsComplete)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    auto result = walker.walk(zk, "/disk");

    EXPECT_EQ(result.status, Status::Complete);
    EXPECT_FALSE(result.degraded);
    EXPECT_TRUE(result.mentioned.empty());
    EXPECT_TRUE(result.unparseable_nodes.empty());
}

TEST(KeeperBlobReferenceWalker, MissingRequiredServiceNodeThrows)
{
    auto zk = makeZooKeeper();
    createNode(zk, "/disk");
    createNode(zk, "/disk/_blob_manager");
    /// links/refcount/pending_copies/dead/_transactions are all missing: a configuration error, not an empty reference set.
    KeeperBlobReferenceWalker walker;
    EXPECT_THROW(walker.walk(zk, "/disk"), DB::Exception);
}

TEST(KeeperBlobReferenceWalker, RootPrefixIsRefused)
{
    auto zk = makeZooKeeper();
    KeeperBlobReferenceWalker walker;
    EXPECT_THROW(walker.walk(zk, "/"), DB::Exception);
    EXPECT_THROW(walker.walk(zk, ""), DB::Exception);
}

TEST(KeeperBlobReferenceWalker, CrossPassChangeIsNotInconsistent)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);
    createNode(zk, "/disk/x", makeFileRecord("changing-key", 20, "x"));

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    /// Between pass 1 and pass 2 the object moves from a file into the dead queue: a cross-pass state change.
    walker.pass_begin_hook = [&](size_t pass_index)
    {
        if (pass_index == 1)
        {
            zk->remove("/disk/x");
            createNode(zk, "/disk/_blob_manager/dead/batch1", makeDeadBatch({{"changing-key", 100}}));
        }
    };
    auto result = walker.walk(zk, "/disk");

    /// The rescan converges and the walk is complete; the change is reported, not misreported as a contradiction.
    EXPECT_EQ(result.status, Status::Complete);
    EXPECT_FALSE(result.degraded);
    EXPECT_TRUE(result.inconsistent.empty());
    EXPECT_EQ(result.changed, std::set<String>{"changing-key"});

    const auto & dims = result.mentioned.at("changing-key");
    EXPECT_TRUE(dims.form.contains(Form::File));
    EXPECT_TRUE(dims.life.contains(Life::Dead));
    EXPECT_EQ(KeeperBlobReferenceWalker::classify(dims, /*same_pass_inconsistent*/ false), Classification::Referenced);
}

TEST(KeeperBlobReferenceWalker, FileVersionChangeTriggersRescanAndKeepsTheKey)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);
    createNode(zk, "/disk/x", makeFileRecord("stable-key", 20, "x"));

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    walker.pass_begin_hook = [&](size_t pass_index)
    {
        if (pass_index == 1)
            zk->set("/disk/x", makeFileRecord("stable-key", 21, "x"));
    };
    auto result = walker.walk(zk, "/disk");

    /// The in-place version change is seen, the rescan converges, and the walk stays complete with the key protected.
    EXPECT_EQ(result.status, Status::Complete);
    EXPECT_FALSE(result.degraded);
    EXPECT_TRUE(result.mentioned.contains("stable-key"));
    EXPECT_TRUE(result.inconsistent.empty());
}

TEST(KeeperBlobReferenceWalker, ActiveServiceDirRecreatedIsUnstable)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    walker.pass_begin_hook = [&](size_t pass_index)
    {
        if (pass_index == 1)
        {
            zk->remove("/disk/_blob_manager/dead");
            createNode(zk, "/disk/_blob_manager/dead");
        }
    };
    auto result = walker.walk(zk, "/disk");

    EXPECT_EQ(result.status, Status::Unstable);
    EXPECT_TRUE(result.degraded);
}

TEST(KeeperBlobReferenceWalker, PersistentChangeDoesNotConverge)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    walker.pass_begin_hook = [&](size_t pass_index)
    {
        createNode(zk, "/disk/x" + std::to_string(pass_index), makeFileRecord("key-" + std::to_string(pass_index), 20, "x" + std::to_string(pass_index)));
    };
    auto result = walker.walk(zk, "/disk");

    /// A file appears in every pass: the tree keeps changing structurally and the walk is unstable.
    EXPECT_EQ(result.status, Status::Unstable);
    EXPECT_TRUE(result.degraded);
}

TEST(KeeperBlobReferenceWalker, UnknownBlobManagerChildDegrades)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);
    createNode(zk, "/disk/_blob_manager/extra");

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    auto result = walker.walk(zk, "/disk");

    EXPECT_EQ(result.status, Status::Incomplete);
    EXPECT_TRUE(result.degraded);
    EXPECT_TRUE(result.layout_violations.contains("/disk/_blob_manager/extra"));
}

TEST(KeeperBlobReferenceWalker, SharedBlobsWithoutCounterNodeIsMismatch)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);
    createNode(zk, "/disk/t");
    createNode(zk, "/disk/t/part1");
    createNode(zk, "/disk/t/part2");
    /// Two blobs.list parts share the same object but there is no refcount node: "no node" means one owner, so this is a mismatch.
    createNode(zk, "/disk/t/part1/blobs.list", makeBlobsList({{"data.bin", makeFileRecord("shared-key", 30, "data.bin")}}));
    createNode(zk, "/disk/t/part2/blobs.list", makeBlobsList({{"data.bin", makeFileRecord("shared-key", 30, "data.bin")}}));

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    auto result = walker.walk(zk, "/disk");

    /// A refcount mismatch is a report, not a degradation: the walk itself is complete and the key is protected.
    EXPECT_EQ(result.status, Status::Complete);
    EXPECT_EQ(result.refcount_mismatch, std::set<String>{"shared-key"});
    EXPECT_TRUE(result.mentioned.contains("shared-key"));
}

/// A `blobs.list` part whose files have no objects (all inline): nothing of it is in the object storage, so it is only counted (G21).
TEST(KeeperBlobReferenceWalker, EmptyBlobsListLayoutIsCountedOnly)
{
    auto zk = makeZooKeeper();
    seedBaseTree(zk);
    createNode(zk, "/disk/t");
    createNode(zk, "/disk/t/empty_part");
    createNode(zk, "/disk/t/empty_part/blobs.list", makeBlobsList({}));
    createNode(zk, "/disk/t/part");
    createNode(zk, "/disk/t/part/blobs.list", makeBlobsList({{"data.bin", makeFileRecord("some-key", 15, "data.bin")}}));

    KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
    const auto result = walker.walk(zk, "/disk");
    EXPECT_EQ(result.status, Status::Complete);
    EXPECT_EQ(result.empty_blobs_list_layouts, 1u);
    EXPECT_EQ(result.mentioned.size(), 1u);

    /// What the offline reclaim compares before and after it adds batches: every directory, the service ones too.
    for (const char * path : {"/disk", "/disk/_blob_manager/dead", "/disk/_transactions", "/disk/t", "/disk/t/part", "/disk/t/empty_part"})
        EXPECT_TRUE(result.directories.contains(path)) << path;
}

/// A batch that is not exactly what serializeBatch() writes must not hide keys: the walk is degraded, so nothing is an orphan.
TEST(KeeperBlobReferenceWalker, BrokenDeadBatchDegrades)
{
    for (const String & data : {makeDeadBatch({{"key", 1}}) + "tail", String("1\n1\n5\t\n"), String("1\n1000000000\n")})
    {
        EXPECT_ANY_THROW(KeeperBlobManager::deserializeBatch(data)) << data;

        auto zk = makeZooKeeper();
        seedBaseTree(zk);
        createNode(zk, "/disk/_blob_manager/dead/batch1", data);
        KeeperBlobReferenceWalker walker(/*batch_size_hint*/ 100);
        const auto result = walker.walk(zk, "/disk");
        EXPECT_TRUE(result.degraded) << data;
        EXPECT_TRUE(result.unparseable_nodes.contains("/disk/_blob_manager/dead/batch1")) << data;
    }
}

#endif
