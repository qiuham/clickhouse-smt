#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

using namespace DB;

namespace
{

using Cache = MetadataStorageFromKeeperCache;

const String PART = "/disk/table/all_0_0_0";

Cache::Node makeNode(int64_t czxid, const String & data = "", int32_t num_children = 0)
{
    Cache::Node node;
    node.data = data;
    node.stat.czxid = czxid;
    node.stat.mzxid = czxid;
    node.stat.pzxid = czxid;
    node.stat.numChildren = num_children;
    return node;
}

/// The directory of a part with one file, made by the multi `czxid`.
struct Hint
{
    Cache::Nodes nodes;
    Cache::Children children;
};

Hint makeHint(int64_t czxid, const String & file_data = "record")
{
    return {
        .nodes = {{PART, makeNode(czxid, "", 1)}, {PART + "/data.bin", makeNode(czxid, file_data)}},
        .children = {{PART, {"data.bin"}}}};
}

void enable(Cache & cache)
{
    cache.configure(/*enabled_=*/ true, /*cleanup_interval_seconds_=*/ 3600, /*full_directory_lists_=*/ true);
}

bool install(Cache & cache, int64_t czxid, const Hint & hint)
{
    return cache.installSubtreeFromHint(PART, czxid, hint.nodes, hint.children);
}

}

TEST(KeeperMetadataCacheHint, InstalledOnlyAsTheInstanceOfTheRecord)
{
    Cache cache;
    enable(cache);

    EXPECT_FALSE(install(cache, 20, makeHint(10)));   /// The part of a former partition with the same name.
    EXPECT_FALSE(install(cache, 5, makeHint(10)));
    EXPECT_FALSE(cache.getNode(PART));

    auto mixed = makeHint(20);
    mixed.nodes[1].second = makeNode(10, "old record");   /// A file left of the former one.
    EXPECT_FALSE(install(cache, 20, mixed));
    auto outside = makeHint(20);
    outside.nodes.emplace_back("/disk/table/all_1_1_0", makeNode(20));
    EXPECT_FALSE(install(cache, 20, outside));

    EXPECT_TRUE(install(cache, 20, makeHint(20)));
    EXPECT_EQ(*cache.getNode(PART + "/data.bin")->data, "record");
    EXPECT_EQ(cache.getChildren(PART), Strings{"data.bin"});
}

TEST(KeeperMetadataCacheHint, ReplacesAnOlderInstanceAndKeepsNewerNodes)
{
    Cache cache;
    enable(cache);
    cache.putNode(PART, makeNode(10), cache.generation());
    cache.putNode(PART + "/old.bin", makeNode(10, "old"), cache.generation());
    EXPECT_TRUE(install(cache, 20, makeHint(20)));
    EXPECT_FALSE(cache.getNode(PART + "/old.bin"));

    auto newer = makeNode(20, "rewritten");
    newer.stat.version = 1;
    newer.stat.mzxid = 25;
    cache.putNode(PART + "/data.bin", newer, cache.generation());
    EXPECT_FALSE(install(cache, 20, makeHint(20)));
    EXPECT_EQ(*cache.getNode(PART + "/data.bin")->data, "rewritten");
}

TEST(KeeperMetadataCacheHint, ListThatDoesNotMatchTheDirectoryIsNotTaken)
{
    Cache cache;
    enable(cache);
    auto hint = makeHint(20);
    hint.children[0].second = {"data.bin", "gone.bin"};
    EXPECT_TRUE(install(cache, 20, hint));
    EXPECT_FALSE(cache.getChildren(PART));
    EXPECT_TRUE(cache.getNode(PART));
}

TEST(KeeperMetadataCacheHint, InvalidationsAreNotForgottenSilently)
{
    Cache cache;
    enable(cache);
    cache.invalidate(PART + "/data.bin");
    EXPECT_FALSE(install(cache, 20, makeHint(20)));

    /// The proofs go with everything else: no hint at all, until it is known what is newer than they were.
    cache.drop();
    const auto block = cache.getHintsBlock();
    ASSERT_TRUE(block);
    EXPECT_FALSE(install(cache, 20, makeHint(20)));

    cache.unblockHints(*block, /*zxid=*/ 0);   /// Not known.
    EXPECT_TRUE(cache.getHintsBlock());

    cache.drop();   /// Again, after the zxid was read.
    cache.unblockHints(*block, /*zxid=*/ 30);
    EXPECT_TRUE(cache.getHintsBlock());

    cache.unblockHints(*cache.getHintsBlock(), /*zxid=*/ 30);
    EXPECT_FALSE(cache.getHintsBlock());
    EXPECT_FALSE(install(cache, 20, makeHint(20)));
    EXPECT_FALSE(install(cache, 30, makeHint(30)));
    EXPECT_TRUE(install(cache, 31, makeHint(31)));
}

TEST(KeeperMetadataCacheHint, ExportsOneInstance)
{
    Cache cache;
    enable(cache);
    cache.putNode(PART + "/old.bin", makeNode(10, "old"), cache.generation());
    cache.putNode(PART, makeNode(20, "", 1), cache.generation());
    cache.putNode(PART + "/data.bin", makeNode(20, "record"), cache.generation());
    cache.putChildren(PART, {"old.bin"}, cache.generation());

    Cache::Nodes nodes;
    Cache::Children children;
    EXPECT_FALSE(cache.exportSubtree(PART, 10, nodes, children));
    ASSERT_TRUE(cache.exportSubtree(PART, 20, nodes, children));
    EXPECT_EQ(nodes.size(), 2u);
    EXPECT_TRUE(children.empty());   /// The list names a file that is not of this instance.

    Cache::Nodes read_nodes;
    Cache::Children read_children;
    Cache::deserializeDescription(Cache::serializeDescription(nodes, {{PART, {"data.bin"}}}), read_nodes, read_children);
    EXPECT_EQ(read_nodes.size(), 2u);
    ASSERT_EQ(read_children.size(), 1u);
    EXPECT_EQ(read_children[0].second, Strings{"data.bin"});
}

TEST(KeeperMetadataCacheHint, CountsAreCheckedAgainstTheInput)
{
    WriteBufferFromOwnString out;
    writeIntBinary(UInt32{2}, out);
    writeVarUInt(UInt64{900'000}, out);   /// Below the limit of the cache, but there is nothing behind it.
    Cache::Nodes nodes;
    Cache::Children children;
    EXPECT_ANY_THROW(Cache::deserializeDescription(out.str(), nodes, children));
    EXPECT_ANY_THROW(Cache::deserializeDescription(Cache::serializeDescription(makeHint(1).nodes, {}) + "tail", nodes, children));
}

TEST(KeeperMetadataCacheHint, WrongListOfADirectoryIsNotTaken)
{
    /// The directory has `a` and `sub`, and `sub` has `b`. The number of the names is right each time.
    auto make_hint = [](const Strings & names)
    {
        Hint hint;
        hint.nodes = {
            {PART, makeNode(20, "", 2)}, {PART + "/a", makeNode(20, "x")}, {PART + "/sub", makeNode(20, "", 1)}, {PART + "/sub/b", makeNode(20, "x")}};
        hint.children = {{PART, names}};
        return hint;
    };
    for (const auto & [names, is_right] : std::vector<std::pair<Strings, bool>>{
             {{"a", "sub"}, true}, {{"a", "a"}, false}, {{"a", "sub/b"}, false}, {{"a", ""}, false}, {{"a"}, false}})
    {
        Cache cache;
        enable(cache);
        EXPECT_TRUE(install(cache, 20, make_hint(names)));
        EXPECT_EQ(cache.getChildren(PART).has_value(), is_right);
    }
}

#endif
