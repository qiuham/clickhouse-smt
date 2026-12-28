#pragma once

#include <base/types.h>
#include <Core/Types.h>

namespace DB
{

/// Strict Keeper root: '/prefix' or '/a/b', one leading slash, no trailing slash, no empty components; rejects empty and '/'.
String normalizeOrphanKeeperRoot(const String & raw);
/// Strict object key prefix: 'prefix', no leading slash, no empty components, no trailing slash (unless allowed as a single trailing one).
String normalizeOrphanObjectKeyPrefix(const String & raw, bool allow_trailing_slash);

struct OrphanModeOptions
{
    String keeper_address;
    String keeper_path;
    String object_key_prefix;
    String endpoint;
    String bucket;
    String ca_file;
    String report_output;
    String output_format = "tsv";
    /// Empty: read-only inventory report. Non-empty: offline reclaim bound to this prior TSV report.
    String reclaim_from;
    bool offline_reclaim = false;
    UInt64 orphan_min_age_sec = 3600;
    bool allow_short_min_age = false;
    bool include_referenced = false;
    size_t batch_size_hint = 0;
};

/// Runs the orphan inventory (report only) or the offline reclaim mode. Throws on any error; never calls createNodes and
/// never deletes S3 objects itself (reclaim only enqueues eligible objects into `_blob_manager/dead`).
int runOrphanMode(const OrphanModeOptions & options);

}
