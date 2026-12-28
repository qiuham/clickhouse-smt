#include <config.h>

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Interpreters/SharedCatalogQueryVersions.h>

#include <chrono>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace DB
{
namespace ErrorCodes
{
    extern const int QUERY_WAS_CANCELLED;
}
}

using namespace DB;

TEST(SharedCatalogQueryVersions, CacheSkipsReadWhenAllReached)
{
    CatalogReplicaVersions versions;
    versions.update({{"r1", 5}, {"r2", 7}});
    bool read_called = false;
    const auto behind = versions.wait(5, {"r1", "r2"}, 1000,
        [&](const Strings &) -> std::map<String, Int32>
        {
            read_called = true;
            return {};
        });
    EXPECT_TRUE(behind.empty());
    EXPECT_FALSE(read_called);
}

TEST(SharedCatalogQueryVersions, ReadsOnlyBehindAndWaits)
{
    CatalogReplicaVersions versions;
    versions.update({{"r1", 5}, {"r2", 2}});
    int reads = 0;
    Strings asked;
    const auto behind = versions.wait(5, {"r1", "r2"}, 1000,
        [&](const Strings & replicas) -> std::map<String, Int32>
        {
            ++reads;
            asked = replicas;
            return {{"r2", 5}};
        });
    EXPECT_TRUE(behind.empty());
    EXPECT_EQ(reads, 1);
    EXPECT_EQ(asked, Strings{"r2"});
    EXPECT_EQ(versions.findBehind(5, {"r1", "r2"}).size(), 0u);
}

TEST(SharedCatalogQueryVersions, TimeoutReturnsBehindAndVersionNeverDecreases)
{
    CatalogReplicaVersions versions;
    versions.update({{"r1", 1}});
    Strings asked;
    const auto behind = versions.wait(5, {"r1", "r2"}, 1,
        [&](const Strings & replicas) -> std::map<String, Int32>
        {
            asked = replicas;
            return {{"r1", 3}, {"r2", 4}};
        });
    EXPECT_EQ(asked, (Strings{"r1", "r2"}));
    EXPECT_EQ(behind, (Strings{"r1", "r2"}));
    versions.update({{"r1", 2}});
    EXPECT_EQ(versions.findBehind(5, {"r1", "r2"}).size(), 2u);
    versions.update({{"r1", 6}, {"r2", 5}});
    EXPECT_TRUE(versions.findBehind(5, {"r1", "r2"}).empty());
}

TEST(SharedCatalogQueryVersions, CancellationCallbackRuns)
{
    CatalogReplicaVersions versions;
    int calls = 0;
    EXPECT_THROW(versions.wait(5, {"r1"}, 1000,
        [](const Strings &) { return std::map<String, Int32>{}; },
        [&] { ++calls; if (calls >= 2) throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "cancelled"); }),
        Exception);
    EXPECT_EQ(calls, 2);
}

TEST(SharedCatalogQueryVersions, QueryWaitStateCollectedOnceAndTargetsCached)
{
    SharedCatalogQueryWaitState state;
    EXPECT_FALSE(state.isCollected());
    state.setRequiredVersion(7);
    state.setCollected(std::nullopt);
    EXPECT_TRUE(state.isCollected());
    EXPECT_EQ(state.getRequiredVersion(), std::optional<Int32>(7));
    state.setRequiredVersion(3);
    EXPECT_EQ(state.getRequiredVersion(), std::optional<Int32>(7));
    state.setCollected(std::optional<Int32>(9));
    EXPECT_EQ(state.getRequiredVersion(), std::optional<Int32>(7));

    bool has_deadline = false;
    std::chrono::steady_clock::time_point deadline;
    std::vector<String> cached_behind;
    EXPECT_TRUE(state.beginWaitForTarget("5|r1|r2", 100, has_deadline, deadline, cached_behind, 7, 11));
    EXPECT_TRUE(has_deadline);
    state.finishWaitForTarget("5|r1|r2", {"r2"}, 7, 11, {{"r1", true}, {"r2", false}});
    std::map<String, bool> cached_active;
    EXPECT_FALSE(state.beginWaitForTarget("5|r1|r2", 100, has_deadline, deadline, cached_behind, 7, 11, &cached_active));
    EXPECT_EQ(cached_behind, (std::vector<String>{"r2"}));
    EXPECT_EQ(cached_active.at("r1"), true);
    EXPECT_EQ(cached_active.at("r2"), false);
    /// A changed cache generation/session invalidates the query-local cached result.
    EXPECT_TRUE(state.beginWaitForTarget("5|r1|r2", 100, has_deadline, deadline, cached_behind, 8, 11));

    /// The shared deadline is the first wait's deadline, not restarted by a second target.
    auto first_deadline = deadline;
    bool has_deadline2 = false;
    std::chrono::steady_clock::time_point deadline2;
    std::vector<String> cached2;
    EXPECT_TRUE(state.beginWaitForTarget("5|r1", 500, has_deadline2, deadline2, cached2, 8, 11));
    EXPECT_EQ(deadline2, first_deadline);
}

TEST(SharedCatalogQueryVersions, TargetKeyIsSortedUnique)
{
    EXPECT_EQ(makeCatalogWaitTargetKey({"r2", "r1", "r2"}, 5), "5|r1|r2");
    checkCatalogWaitInterrupted(nullptr); /// no context: no-op
}

#endif
