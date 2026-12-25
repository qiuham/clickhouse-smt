#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeInstance.h>
#include <Storages/SharedMergeTree/SharedMergeTreeWriteBarrier.h>
#include <Common/Exception.h>

using namespace DB;

/// G23 design 5.4 and 5.2: the parts of the write barrier and of the ownership of a table that need no Keeper. The multis themselves are
/// tested by the integration scripts.

namespace DB::ErrorCodes
{
    extern const int TABLE_IS_DROPPED;
}

namespace
{

std::optional<String> findDirectory(const std::vector<String> & tables, const String & path, bool & is_table_path)
{
    MetadataStorageFromKeeper::TableBarriers barriers;
    for (const auto & table : tables)
        barriers.emplace(table, std::make_shared<MetadataStorageFromKeeper::TableBarrier>());
    return MetadataStorageFromKeeper::findTableDirectory(barriers, path, is_table_path);
}

SnapshotMountSourceInfo makeDisk()
{
    SnapshotMountSourceInfo disk;
    disk.metadata_type = "Keeper";
    disk.metadata_zookeeper_name = "default";
    disk.metadata_zookeeper_path = "/disks/smt";
    disk.object_storage_type = "S3";
    disk.objects_namespace = "bucket";
    return disk;
}

const String CATALOG_UUID = "11111111-1111-1111-1111-111111111111";
const String TABLE_UUID = "22222222-2222-2222-2222-222222222222";
const String PATH_ON_DISK = "shared_merge_tree/33333333-3333-3333-3333-333333333333/";

SharedMergeTreeCatalogOwner makeOwner()
{
    return {.catalog_uuid = CATALOG_UUID, .table_uuid = TABLE_UUID, .path_on_disk = PATH_ON_DISK, .disk = makeDisk()};
}

SharedMergeTreeInstance makeInstance(std::optional<int64_t> root_czxid)
{
    return {.zookeeper_path = "/clickhouse/tables/t", .path_on_disk = PATH_ON_DISK, .disk = makeDisk(), .root_czxid = root_czxid};
}

SharedMergeTreeRootNodes makeNodes()
{
    return {.root_czxid = 42, .has_replicas = true, .is_dropped = false, .path_on_disk = PATH_ON_DISK,
        .catalog_owner = serializeCatalogOwner(makeOwner())};
}

}

TEST(SharedMergeTreeWriteBarrier, DirectoryOfPath)
{
    const std::vector<String> tables{"shared_merge_tree/t"};
    bool is_table_path = false;

    for (const String path : {"shared_merge_tree/t", "shared_merge_tree/t/", "/shared_merge_tree/t", "shared_merge_tree/t/detached/x",
             "shared_merge_tree/t/tmp_restore_x/y", "shared_merge_tree/t/moving/x", "shared_merge_tree/./t/../t/x"})
    {
        EXPECT_EQ(findDirectory(tables, path, is_table_path), "shared_merge_tree/t") << path;
        EXPECT_TRUE(is_table_path) << path;
    }

    /// Of another table: whole components only.
    for (const String path : {"shared_merge_tree/tmp", "shared_merge_tree/t2/x", "shared_merge_tree/x/t"})
    {
        EXPECT_EQ(findDirectory(tables, path, is_table_path), std::nullopt) << path;
        EXPECT_TRUE(is_table_path) << path;
    }

    /// Not the directory of a table: a FREEZE copy, the container itself, other files of the disk.
    for (const String path : {"shadow/b/shared_merge_tree/t/x", "shared_merge_tree", "shared_merge_tree/", "", "/", "store/abc/x"})
    {
        EXPECT_EQ(findDirectory(tables, path, is_table_path), std::nullopt) << path;
        EXPECT_FALSE(is_table_path) << path;
    }

    /// The longest match.
    EXPECT_EQ(findDirectory({"shared_merge_tree/t", "shared_merge_tree/t/u"}, "shared_merge_tree/t/u/x", is_table_path), "shared_merge_tree/t/u");
    EXPECT_EQ(findDirectory({"shared_merge_tree/t", "shared_merge_tree/t/u"}, "shared_merge_tree/t/v/x", is_table_path), "shared_merge_tree/t");
}

TEST(SharedMergeTreeWriteBarrier, RefusedRequest)
{
    const std::vector<SharedMergeTreeWriteBarrier> barriers{
        {.table_path = "/source", .table_czxid = 1, .table_name = "db.source"},
        {.table_path = "/target", .table_czxid = 2, .table_name = "db.target"}};

    Coordination::Requests ops{zkutil::makeSetRequest("/source/parts", "", -1), zkutil::makeSetRequest("/target/parts", "", -1)};
    const size_t begin = ops.size();
    for (const auto & barrier : barriers)
        barrier.addTo(ops);
    ASSERT_EQ(ops.size(), begin + 2 * SharedMergeTreeWriteBarrier::REQUESTS);
    EXPECT_EQ(ops[begin]->getPath(), "/source");
    EXPECT_EQ(ops[begin + 1]->getPath(), "/source/dropped");
    EXPECT_EQ(ops[begin + 2]->getPath(), "/target");
    EXPECT_EQ(ops[begin + 3]->getPath(), "/target/dropped");

    for (size_t i = 0; i < begin; ++i)
        EXPECT_NO_THROW(throwIfBarrierRefused(barriers, begin, i, Coordination::Error::ZBADVERSION));
    for (size_t i = begin; i < ops.size(); ++i)
    {
        try
        {
            throwIfBarrierRefused(barriers, begin, i, Coordination::Error::ZNODEEXISTS);
            FAIL() << i;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::TABLE_IS_DROPPED);
            EXPECT_TRUE(isTableDroppedException());
            /// It says which table it is.
            EXPECT_NE(e.message().find(i < begin + 2 ? "db.source" : "db.target"), String::npos);
        }
    }
}

TEST(SharedMergeTreeWriteBarrier, FirstFailedPath)
{
    const Coordination::Requests additional{zkutil::makeSetRequest("/t/parts", "", -1)};
    auto failed_path = [&](size_t failed)
    {
        Coordination::Responses responses;
        for (size_t i = 0; i < 4; ++i)
        {
            responses.push_back(std::make_shared<Coordination::SetResponse>());
            responses.back()->error = i == failed ? Coordination::Error::ZBADVERSION : Coordination::Error::ZOK;
        }
        return getFirstFailedPath(Coordination::Error::ZBADVERSION, responses, /*first_additional_request_idx=*/ 1, additional);
    };
    EXPECT_EQ(failed_path(0), "<in disk transaction>");
    EXPECT_EQ(failed_path(1), "/t/parts");
    EXPECT_EQ(failed_path(2), "<table barrier>");
    EXPECT_EQ(failed_path(3), "<table barrier>");
}

TEST(SharedMergeTreeInstance, Format)
{
    const auto owner = tryParseCatalogOwner(serializeCatalogOwner(makeOwner()));
    ASSERT_TRUE(owner);
    EXPECT_EQ(owner->catalog_uuid, CATALOG_UUID);
    EXPECT_EQ(owner->table_uuid, TABLE_UUID);
    EXPECT_EQ(owner->path_on_disk, PATH_ON_DISK);
    EXPECT_EQ(findSnapshotMountDiskDifference(owner->disk, makeDisk()), "");

    for (const std::optional<int64_t> czxid : {std::optional<int64_t>{}, std::optional<int64_t>{42}})
    {
        const auto instance = tryParseSharedMergeTreeInstance(serializeSharedMergeTreeInstance(makeInstance(czxid)));
        ASSERT_TRUE(instance);
        EXPECT_EQ(instance->zookeeper_path, "/clickhouse/tables/t");
        EXPECT_EQ(instance->path_on_disk, PATH_ON_DISK);
        EXPECT_EQ(instance->root_czxid, czxid);
        EXPECT_EQ(findSnapshotMountDiskDifference(instance->disk, makeDisk()), "");
    }

    const String data = serializeSharedMergeTreeInstance(makeInstance(42));
    EXPECT_FALSE(tryParseSharedMergeTreeInstance(""));
    EXPECT_FALSE(tryParseSharedMergeTreeInstance(data + "more: 1\n"));
    EXPECT_FALSE(tryParseSharedMergeTreeInstance(data.substr(0, data.size() - 1)));
    EXPECT_FALSE(tryParseSharedMergeTreeInstance(serializeSharedMergeTreeInstance(makeInstance(0))));
    EXPECT_FALSE(tryParseSharedMergeTreeInstance(serializeSharedMergeTreeInstance(makeInstance(-1))));
    auto wrong = makeInstance(42);
    wrong.path_on_disk = "shared_merge_tree/../x/";
    EXPECT_FALSE(tryParseSharedMergeTreeInstance(serializeSharedMergeTreeInstance(wrong)));
    auto wrong_owner = makeOwner();
    wrong_owner.table_uuid = "t";
    EXPECT_FALSE(tryParseCatalogOwner(serializeCatalogOwner(wrong_owner)));
}

TEST(SharedMergeTreeInstance, Problem)
{
    const auto owner = makeOwner();
    const auto instance = makeInstance(42);
    EXPECT_EQ(findSharedMergeTreeInstanceProblem(makeNodes(), instance, owner), std::nullopt);

    auto expect_problem = [&](const auto & change)
    {
        auto nodes = makeNodes();
        change(nodes);
        EXPECT_NE(findSharedMergeTreeInstanceProblem(nodes, instance, owner), std::nullopt);
    };
    expect_problem([](auto & nodes) { nodes.root_czxid.reset(); });
    expect_problem([](auto & nodes) { nodes.root_czxid = 43; });
    expect_problem([](auto & nodes) { nodes.path_on_disk.reset(); });
    expect_problem([](auto & nodes) { nodes.path_on_disk = "shared_merge_tree/other/"; });
    /// The table of an Atomic database, a malformed node, another table, another catalog, another disk.
    expect_problem([](auto & nodes) { nodes.catalog_owner.reset(); });
    expect_problem([](auto & nodes) { nodes.catalog_owner = "x"; });
    expect_problem([](auto & nodes)
    {
        auto other = makeOwner();
        other.table_uuid = CATALOG_UUID;
        nodes.catalog_owner = serializeCatalogOwner(other);
    });
    expect_problem([](auto & nodes)
    {
        auto other = makeOwner();
        other.catalog_uuid = TABLE_UUID;
        nodes.catalog_owner = serializeCatalogOwner(other);
    });
    expect_problem([](auto & nodes)
    {
        auto other = makeOwner();
        other.disk.objects_namespace = "other";
        nodes.catalog_owner = serializeCatalogOwner(other);
    });
}

#endif
