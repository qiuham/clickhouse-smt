#pragma once

#include <base/types.h>
#include <Common/Stopwatch.h>

namespace DB
{

enum class PrewarmCandidateResult : uint8_t
{
    Opened,
    Skipped,
    Done,
    Stop,
};

/// One cooperative step of the merge prewarm loop. A work unit is either reading one buffer chunk, or
/// inspecting/opening one candidate part. The loop uses only the current call's elapsed time, so
/// `step_time_ms == 0` still advances one unit instead of spinning forever, and no cumulative counter is
/// compared with the time slice.
template <
    typename CheckContinue,
    typename HasBuffer,
    typename AtEof,
    typename ReadOneChunk,
    typename VerifyAtEof,
    typename OpenNext>
bool runMergePrewarmStep(
    UInt64 step_time_ms,
    CheckContinue && check_continue,
    HasBuffer && has_buffer,
    AtEof && at_eof,
    ReadOneChunk && read_one_chunk,
    VerifyAtEof && verify_at_eof,
    OpenNext && open_next)
{
    Stopwatch watch(CLOCK_MONOTONIC_COARSE);
    do
    {
        if (!check_continue())
            return false;

        if (!has_buffer())
        {
            auto result = open_next();
            if (result == PrewarmCandidateResult::Done || result == PrewarmCandidateResult::Stop)
                return false;
        }
        else if (at_eof())
        {
            if (!verify_at_eof())
                return false;
        }
        else
        {
            read_one_chunk();
        }

        if (watch.elapsedMilliseconds() >= step_time_ms)
            break;
    }
    while (true);

    return true;
}

}
