#pragma once

#include <Storages/MergeTree/MergeTreePartInfo.h>

#include <base/types.h>

#include <algorithm>
#include <ctime>
#include <limits>
#include <vector>

namespace DB
{

/// G05: whether a cold-read setting is enabled. Non-positive values disable the setting (the same rule is
/// used by the read filter, the unsupported-combination checks, trivial count and the query result cache).
inline bool isColdReadSettingEnabled(Int64 value)
{
    return value > 0;
}

/// G05: whether a regular base part is cold for a read with the given threshold. The age difference is signed:
/// a part with a modification time in the future is cold and the subtraction cannot overflow. A non-positive
/// threshold disables the check.
inline bool isPartColdForColdRead(bool is_prewarmed, time_t modification_time, time_t now, Int64 threshold_seconds)
{
    if (is_prewarmed || threshold_seconds <= 0)
        return false;
    const Int64 now_i = static_cast<Int64>(now);
    const Int64 mtime_i = static_cast<Int64>(modification_time);
    if (now_i <= mtime_i)
        return true;   /// Future / skewed modification time: age is non-positive, so the part is cold.
    return static_cast<UInt64>(now_i) - static_cast<UInt64>(mtime_i) < static_cast<UInt64>(threshold_seconds);
}

/// G05 (`prefer_warmed_unmerged_parts_seconds`): whether `sources` are a valid source set of the merged part.
/// The names and generations come from the immutable Keeper record of the merged part; the sources are local
/// Outdated parts, so block-number gaps are allowed (block numbers may be consumed by updates, mutations, drops
/// or rolled-back inserts). What must hold: same partition, all regular, disjoint and inside the merged range,
/// the union has the merged min/max block, every source has a smaller level (a merge result), and every source
/// has the same mutation version as the merged part (all equal; a merge that applied a patch increases it).
inline bool mergeSourcesCoverMergedPart(const MergeTreePartInfo & merged, std::vector<MergeTreePartInfo> sources)
{
    if (merged.isPatch() || sources.empty() || merged.min_block > merged.max_block)
        return false;

    for (const auto & source : sources)
    {
        if (source.isPatch() || source.getPartitionId() != merged.getPartitionId())
            return false;
        if (source.min_block > source.max_block)
            return false;
        if (!(merged.level > source.level))
            return false;
        if (merged.mutation != source.mutation)
            return false;
        if (source.min_block < merged.min_block || source.max_block > merged.max_block)
            return false;
    }

    std::sort(sources.begin(), sources.end(), [](const auto & left, const auto & right)
    {
        return left.min_block < right.min_block;
    });

    if (sources.front().min_block != merged.min_block || sources.back().max_block != merged.max_block)
        return false;

    for (size_t i = 1; i < sources.size(); ++i)
        if (sources[i].min_block <= sources[i - 1].max_block)
            return false;

    return true;
}

}
