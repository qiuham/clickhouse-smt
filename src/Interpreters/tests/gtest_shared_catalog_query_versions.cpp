#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Core/ServerUUID.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <Interpreters/SharedCatalog/SharedCatalogQueryVersions.h>
#include <Interpreters/SharedCatalog/SharedCatalogReplica.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/tests/gtest_global_context.h>

#include <algorithm>
#include <chrono>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

using Clock = std::chrono::steady_clock;
using Readiness = CatalogReplicaReadiness;
using Status = CatalogReplicaStates::Status;
using Replicas = std::map<String, CatalogReplicaState>;

UUID makeUUID(UInt64 number)
{
    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = 0x2222;
    UUIDHelpers::getLowBytes(uuid) = number;
    return uuid;
}

const UUID table_a = makeUUID(1);
const UUID table_b = makeUUID(2);
const CatalogWaitRequirement required{.version = 5, .uuids = {table_a}};
const CatalogPaths test_paths("/clickhouse/shared_catalog");

CatalogReplicaState makeState(Int32 version, std::set<UUID> failed = {}, std::set<UUID> pending = {})
{
    return {.is_active = true, .version = version, .failed = std::move(failed), .pending = std::move(pending)};
}

/// The answers of Keeper one after another; the last one is repeated.
struct Answers
{
    std::vector<CatalogReplicaStates> answers;
    size_t reads = 0;

    CatalogReplicaStates operator()(const Strings &, const CatalogWaitTime &) { return answers.at(std::min(reads++, answers.size() - 1)); }
};

CatalogReplicaStates complete(Replicas replicas)
{
    return {.status = Status::Complete, .replicas = std::move(replicas)};
}

CatalogWaitResult wait(Answers & answers, const Strings & names, CatalogWaitMode mode, UInt64 timeout_ms = 60'000)
{
    SharedCatalogQueryWaitState state;
    return waitForCatalogReplicas(names, required, state.beginWait(timeout_ms), mode, std::ref(answers), [] {});
}

struct TestCatalog
{
    zkutil::ZooKeeperPtr zookeeper;
    std::shared_ptr<const CatalogSession> session;

    TestCatalog()
    {
        getContext();
        ServerUUID::setRandomForUnitTests();
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        zookeeper = zkutil::ZooKeeper::create(args, nullptr, nullptr);
        initializeCatalogRoot(zookeeper, test_paths);
        session = std::make_shared<const CatalogSession>([keeper = zookeeper] { return keeper; }, test_paths);
    }

    CatalogReplicaStates read(const Strings & names) const
    {
        return readCatalogReplicaStates(*session, names, {table_a}, /*until=*/ std::nullopt, [] {});
    }
};

}

TEST(SharedCatalogQueryVersions, Readiness)
{
    EXPECT_EQ(getCatalogReplicaReadiness(makeState(5), required), Readiness::Ready);
    EXPECT_EQ(getCatalogReplicaReadiness(makeState(4), required), Readiness::Behind);
    /// The version is reached, and the table is not there all the same.
    EXPECT_EQ(getCatalogReplicaReadiness(makeState(5, {}, {table_a}), required), Readiness::Behind);
    EXPECT_EQ(getCatalogReplicaReadiness(makeState(5, {table_a}), required), Readiness::Failed);
    /// The next version may repair it.
    EXPECT_EQ(getCatalogReplicaReadiness(makeState(4, {table_a}), required), Readiness::Behind);
    /// The other tables do not matter.
    EXPECT_EQ(getCatalogReplicaReadiness(makeState(5, {table_b}, {table_b}), required), Readiness::Ready);
    EXPECT_EQ(getCatalogReplicaReadiness({.is_active = false, .version = 9, .failed = {}, .pending = {}}, required), Readiness::Inactive);
}

TEST(SharedCatalogQueryVersions, RequirementGrows)
{
    SharedCatalogQueryWaitState state;
    EXPECT_FALSE(state.getRequired());
    state.require({.version = 7, .uuids = {table_a}});
    /// An older table does not take the version back.
    state.require({.version = 3, .uuids = {table_b}});
    EXPECT_EQ(state.getRequired()->version, 7);
    EXPECT_EQ(state.getRequired()->uuids, (std::set<UUID>{table_a, table_b}));
}

TEST(SharedCatalogQueryVersions, DeadlineIsOfTheWholeQuery)
{
    SharedCatalogQueryWaitState state;
    const auto first = state.beginWait(100);
    const auto second = state.beginWait(60'000);
    EXPECT_EQ(first.deadline, second.deadline);
    EXPECT_GE(*second.first_answer, *second.deadline);

    SharedCatalogQueryWaitState unlimited;
    EXPECT_FALSE(unlimited.beginWait(0).deadline);
    EXPECT_FALSE(unlimited.beginWait(100).deadline);
    /// Does not overflow.
    SharedCatalogQueryWaitState long_wait;
    EXPECT_GT(*long_wait.beginWait(std::numeric_limits<UInt64>::max()).deadline, Clock::now());
}

TEST(SharedCatalogQueryVersions, ReadyAtOnce)
{
    Answers answers{.answers = {complete({{"r1", makeState(5)}, {"r2", makeState(6)}})}};
    const auto result = wait(answers, {"r2", "r1", "r2"}, CatalogWaitMode::NeedAll);
    EXPECT_EQ(result.ready, (std::set<String>{"r1", "r2"}));
    EXPECT_EQ(answers.reads, 1u);
}

TEST(SharedCatalogQueryVersions, WaitsForThePendingTable)
{
    Answers answers{.answers = {
        complete({{"r1", makeState(5, {}, {table_a})}}), {.status = Status::Lost, .replicas = {}}, complete({{"r1", makeState(5)}})}};
    EXPECT_EQ(wait(answers, {"r1"}, CatalogWaitMode::NeedAll).ready, std::set<String>{"r1"});
    EXPECT_EQ(answers.reads, 3u);
}

/// r1 is restarted while r2 is waited for: what was seen of r1 before does not count.
TEST(SharedCatalogQueryVersions, RegisteredAgainWhileWaiting)
{
    Answers answers{.answers = {
        complete({{"r1", makeState(5)}, {"r2", makeState(4)}}), complete({{"r1", makeState(0)}, {"r2", makeState(5)}}),
        complete({{"r1", makeState(5)}, {"r2", makeState(5)}})}};
    EXPECT_EQ(wait(answers, {"r1", "r2"}, CatalogWaitMode::NeedAll).ready.size(), 2u);
    EXPECT_EQ(answers.reads, 3u);
}

TEST(SharedCatalogQueryVersions, FailedTable)
{
    const auto failed = complete({{"r1", makeState(5)}, {"r2", makeState(5, {table_a})}, {"r3", makeState(4)}});
    /// Everybody is needed: r3 is not waited for any more.
    Answers answers{.answers = {failed}};
    const auto result = wait(answers, {"r1", "r2", "r3"}, CatalogWaitMode::NeedActive);
    EXPECT_EQ(result.failed, (std::map<String, UUID>{{"r2", table_a}}));
    EXPECT_EQ(answers.reads, 1u);

    /// The query does without r2, and still waits for r3.
    Answers others{.answers = {failed, complete({{"r1", makeState(5)}, {"r2", makeState(5, {table_a})}, {"r3", makeState(5)}})}};
    EXPECT_EQ(wait(others, {"r1", "r2", "r3"}, CatalogWaitMode::UseReady).ready, (std::set<String>{"r1", "r3"}));
    EXPECT_EQ(others.reads, 2u);
}

TEST(SharedCatalogQueryVersions, InactiveReplica)
{
    const auto stopped = complete({{"r1", makeState(5)}, {"r2", {.is_active = false, .version = 5, .failed = {}, .pending = {}}}});
    for (const auto mode : {CatalogWaitMode::UseReady, CatalogWaitMode::NeedActive})
    {
        Answers answers{.answers = {stopped}};
        const auto result = wait(answers, {"r1", "r2"}, mode);
        EXPECT_EQ(result.ready, std::set<String>{"r1"});
        EXPECT_EQ(result.inactive, std::set<String>{"r2"});
        EXPECT_EQ(answers.reads, 1u);
    }
    /// It may only have been restarted.
    Answers answers{.answers = {stopped, complete({{"r1", makeState(5)}, {"r2", makeState(5)}})}};
    EXPECT_EQ(wait(answers, {"r1", "r2"}, CatalogWaitMode::NeedAll).ready.size(), 2u);
}

TEST(SharedCatalogQueryVersions, Timeout)
{
    Answers behind{.answers = {complete({{"r1", makeState(5)}, {"r2", makeState(4)}})}};
    const auto begin = Clock::now();
    const auto result = wait(behind, {"r1", "r2"}, CatalogWaitMode::UseReady, /*timeout_ms=*/ 120);
    EXPECT_GE(Clock::now() - begin, std::chrono::milliseconds(120));
    EXPECT_EQ(result.ready, std::set<String>{"r1"});
    EXPECT_EQ(result.behind, std::set<String>{"r2"});

    /// The last answer is still true if the next one is late, but not if the session is lost.
    Answers late{.answers = {behind.answers.front(), {.status = Status::TimedOut, .replicas = {}}}};
    EXPECT_EQ(wait(late, {"r1", "r2"}, CatalogWaitMode::UseReady, 120).ready, std::set<String>{"r1"});
    Answers lost{.answers = {behind.answers.front(), {.status = Status::Lost, .replicas = {}}}};
    EXPECT_EQ(wait(lost, {"r1", "r2"}, CatalogWaitMode::UseReady, 120).behind, (std::set<String>{"r1", "r2"}));

    /// The time was spent on another cluster of the query: this one is asked all the same, once.
    SharedCatalogQueryWaitState state;
    state.beginWait(1);
    while (Clock::now() <= *state.beginWait(1).deadline) {}
    Answers once{.answers = {behind.answers.front()}};
    const auto second = waitForCatalogReplicas(
        {"r1", "r2"}, required, state.beginWait(1), CatalogWaitMode::UseReady, std::ref(once), [] {});
    EXPECT_EQ(second.ready, std::set<String>{"r1"});
    EXPECT_EQ(once.reads, 1u);
}

TEST(SharedCatalogQueryVersions, Exceptions)
{
    Answers behind{.answers = {complete({{"r1", makeState(4)}})}};
    size_t checks = 0;
    const auto check_interrupted = [&]
    {
        if (++checks == 3)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Cancelled");
    };
    SharedCatalogQueryWaitState state;
    EXPECT_THROW(
        waitForCatalogReplicas({"r1"}, required, state.beginWait(0), CatalogWaitMode::NeedAll, std::ref(behind), check_interrupted), Exception);

    /// An error that does not go away is not taken for a server that is behind.
    const auto refuse = [](const Strings &, const CatalogWaitTime &) -> CatalogReplicaStates
    {
        throw zkutil::KeeperException::fromPath(Coordination::Error::ZBADARGUMENTS, "/");
    };
    EXPECT_THROW(
        waitForCatalogReplicas({"r1"}, required, state.beginWait(0), CatalogWaitMode::NeedAll, refuse, [] {}), Coordination::Exception);
}

TEST(SharedCatalogQueryVersions, ReadsFromKeeper)
{
    const TestCatalog catalog;
    const CatalogReplicaInfo info{.host = "host", .port = 9000, .replica_group = "g", .server_uuid = makeUUID(3)};
    CatalogReplica replica(catalog.session, "r1", info);
    replica.activate({});
    CatalogReplicaProgress progress{.version = 5, .generation = 1, .failed = {{table_a, "x"}}, .pending = {{table_b, "y"}}};
    ASSERT_EQ(replica.writeProgress(progress), CatalogProgressWriteResult::Written);

    auto states = catalog.read({"r1", "r2"});
    ASSERT_EQ(states.status, Status::Complete);
    ASSERT_EQ(states.replicas.size(), 2u);
    EXPECT_TRUE(states.replicas.at("r1").is_active);
    EXPECT_EQ(states.replicas.at("r1").version, 5);
    EXPECT_EQ(states.replicas.at("r1").failed, std::set<UUID>{table_a});
    /// Nobody has asked for the other table.
    EXPECT_TRUE(states.replicas.at("r1").pending.empty());
    /// It was removed from the catalog.
    EXPECT_FALSE(states.replicas.at("r2").is_active);

    /// Repaired at the same version.
    progress = {.version = 5, .generation = 2, .failed = {}, .pending = {}};
    ASSERT_EQ(replica.writeProgress(progress), CatalogProgressWriteResult::Written);
    EXPECT_EQ(getCatalogReplicaReadiness(catalog.read({"r1"}).replicas.at("r1"), required), Readiness::Ready);

    /// A new registration begins from 0.
    catalog.zookeeper->remove(test_paths.replicaActive("r1"));
    CatalogReplica(catalog.session, "r1", info).activate({});
    EXPECT_EQ(getCatalogReplicaReadiness(catalog.read({"r1"}).replicas.at("r1"), required), Readiness::Behind);
}

TEST(SharedCatalogQueryVersions, ReadsManyReplicas)
{
    const TestCatalog catalog;
    Strings names;
    for (size_t i = 0; i < 150; ++i)
    {
        names.push_back("r" + std::to_string(i));
        catalog.zookeeper->create(test_paths.replica(names.back()), std::to_string(i), zkutil::CreateMode::Persistent);
    }
    const auto states = catalog.read(names);
    ASSERT_EQ(states.status, Status::Complete);
    ASSERT_EQ(states.replicas.size(), names.size());
    for (size_t i = 0; i < names.size(); ++i)
        EXPECT_EQ(states.replicas.at(names[i]).version, static_cast<Int32>(i));
}

#endif
