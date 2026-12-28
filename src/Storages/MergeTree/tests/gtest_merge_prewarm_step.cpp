#include <gtest/gtest.h>

#include <Storages/MergeTree/MergePrewarmStepLoop.h>

#include <stdexcept>
#include <vector>

using namespace DB;

namespace
{

struct FakePrewarmLoop
{
    std::vector<PrewarmCandidateResult> open_results;
    size_t open_index = 0;
    bool has_buffer = false;
    size_t chunks_to_read = 0;
    size_t chunks_read = 0;
    bool verify_result = true;
    bool ttl_blocked = false;
    bool cancel_throw = false;

    size_t open_calls = 0;
    size_t chunk_calls = 0;
    size_t verify_calls = 0;

    bool checkContinue()
    {
        if (cancel_throw)
            throw std::runtime_error("cancelled");
        return !ttl_blocked;
    }

    bool hasBuffer() const { return has_buffer; }

    bool atEof()
    {
        /// The test buffer is a logical stream: eof is true after all chunks were read.
        return chunks_read >= chunks_to_read;
    }

    void readOneChunk()
    {
        ++chunk_calls;
        ++chunks_read;
    }

    bool verifyAtEof()
    {
        ++verify_calls;
        has_buffer = false;
        if (verify_result)
        {
            chunks_read = 0;
            chunks_to_read = 0;
        }
        return verify_result;
    }

    PrewarmCandidateResult openNext()
    {
        ++open_calls;
        if (open_index >= open_results.size())
            return PrewarmCandidateResult::Done;
        auto result = open_results[open_index++];
        if (result == PrewarmCandidateResult::Opened)
        {
            has_buffer = true;
            chunks_read = 0;
        }
        return result;
    }

    bool runOnce(UInt64 step_time_ms)
    {
        return runMergePrewarmStep(
            step_time_ms,
            [&] { return checkContinue(); },
            [&] { return hasBuffer(); },
            [&] { return atEof(); },
            [&] { readOneChunk(); },
            [&] { return verifyAtEof(); },
            [&] { return openNext(); });
    }
};

}

TEST(MergePrewarmStepLoop, ZeroTimeSliceAdvancesOneUnitPerCall)
{
    FakePrewarmLoop loop;
    loop.open_results = {PrewarmCandidateResult::Skipped, PrewarmCandidateResult::Opened};
    loop.chunks_to_read = 3;

    /// 1 skipped candidate, open, 3 chunks, verify, then Done -> one unit per call with step_time_ms = 0.
    EXPECT_TRUE(loop.runOnce(0));
    EXPECT_EQ(loop.open_index, 1u);
    EXPECT_FALSE(loop.has_buffer);

    EXPECT_TRUE(loop.runOnce(0));
    EXPECT_TRUE(loop.has_buffer);
    EXPECT_EQ(loop.open_index, 2u);

    EXPECT_TRUE(loop.runOnce(0));
    EXPECT_EQ(loop.chunk_calls, 1u);
    EXPECT_TRUE(loop.runOnce(0));
    EXPECT_EQ(loop.chunk_calls, 2u);
    EXPECT_TRUE(loop.runOnce(0));
    EXPECT_EQ(loop.chunk_calls, 3u);

    EXPECT_TRUE(loop.runOnce(0)); /// at eof, verify succeeds
    EXPECT_EQ(loop.verify_calls, 1u);
    EXPECT_FALSE(loop.has_buffer);

    EXPECT_FALSE(loop.runOnce(0)); /// Done
}

TEST(MergePrewarmStepLoop, LargeTimeSliceCompletesAllUnits)
{
    FakePrewarmLoop loop;
    loop.open_results = {PrewarmCandidateResult::Opened, PrewarmCandidateResult::Skipped, PrewarmCandidateResult::Opened};
    loop.chunks_to_read = 2;

    /// The fake verify resets the buffer; the second opened candidate would need a separate buffer setup,
    /// so only test the first file fully in one call, then Done on the next call.
    bool more = loop.runOnce(1000000);
    EXPECT_FALSE(more); /// after first verify, Skipped consumes one unit, then second Opened has chunks_read=0/chunks_to_read=0 and verify succeeds, then Done
    EXPECT_EQ(loop.verify_calls, 2u);
    EXPECT_EQ(loop.chunk_calls, 2u);
}

TEST(MergePrewarmStepLoop, VerifyFailureStops)
{
    FakePrewarmLoop loop;
    loop.open_results = {PrewarmCandidateResult::Opened};
    loop.chunks_to_read = 1;
    loop.verify_result = false;

    EXPECT_TRUE(loop.runOnce(0));
    EXPECT_TRUE(loop.runOnce(0));
    EXPECT_FALSE(loop.runOnce(0)); /// verify fails -> Stop
    EXPECT_FALSE(loop.runOnce(0)); /// stays stopped (no buffer, open index past end? fake returns Done)
    EXPECT_EQ(loop.verify_calls, 1u);
}

TEST(MergePrewarmStepLoop, TtlBlockedStopsWithoutProgress)
{
    FakePrewarmLoop loop;
    loop.ttl_blocked = true;
    loop.open_results = {PrewarmCandidateResult::Opened};
    EXPECT_FALSE(loop.runOnce(0));
    EXPECT_EQ(loop.open_calls, 0u);
}

TEST(MergePrewarmStepLoop, CancellationPropagates)
{
    FakePrewarmLoop loop;
    loop.cancel_throw = true;
    EXPECT_THROW(loop.runOnce(0), std::runtime_error);
}

TEST(MergePrewarmStepLoop, LargeFileAcrossManySteps)
{
    FakePrewarmLoop loop;
    loop.open_results = {PrewarmCandidateResult::Opened};
    loop.chunks_to_read = 100;

    size_t calls = 0;
    while (loop.runOnce(0))
    {
        ++calls;
        ASSERT_LT(calls, 1000u); /// guards against a livelock like comparing a cumulative counter with the slice
    }
    EXPECT_EQ(loop.chunk_calls, 100u);
    EXPECT_EQ(loop.verify_calls, 1u);
    EXPECT_EQ(calls, 102u); /// open + 100 chunks + verify; the next call returns Done
}
