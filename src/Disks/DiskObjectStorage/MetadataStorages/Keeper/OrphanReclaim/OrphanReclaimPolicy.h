#pragma once

#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Core/Types.h>

#include <map>
#include <vector>

namespace DB
{

/// Report format identifier written into every orphan inventory/reclaim report.
inline constexpr std::string_view ORPHAN_REPORT_TYPE = "shared_merge_tree_orphan_inventory_v1";

/// The target identity bound into a report and re-checked before reclaim.
struct OrphanTargetIdentity
{
    String s3_endpoint_identity;
    String bucket;
    String object_key_prefix;
    String keeper_addresses;
    String keeper_path;
    String keeper_root_instance;

    bool operator==(const OrphanTargetIdentity &) const = default;
};

struct OrphanReportSummary
{
    OrphanTargetIdentity target;
    String report_type;
    String mode;
    bool offline_reclaim = false;
    String status;
    bool degraded = false;
    UInt64 unparseable_nodes = 0;
    UInt64 layout_violations = 0;
    UInt64 min_age_sec = 0;
    bool allow_short_min_age = false;
};

struct OrphanPriorCandidate
{
    UInt64 size = 0;
    String last_modified;
    String etag;

    bool operator==(const OrphanPriorCandidate &) const = default;
};

struct OrphanPriorReport
{
    OrphanReportSummary summary;
    std::map<String, OrphanPriorCandidate> candidates;
};

/// Strict parser for the TSV report written by --orphan-report (summary `# key<TAB>value` lines, the 9-column object
/// header, then object rows). Fields are unescaped with readEscapedString, symmetric with writeEscapedString. Only
/// orphan_candidate rows are collected; an empty etag is accepted here (valid output of the writer) and skipped later by
/// selectOrphansForReclaim. Throws DB::Exception (CANNOT_PARSE_TEXT) on malformed input.
OrphanPriorReport parseOrphanReportTsv(const String & content);

/// The default object key layout `<prefix>/[a-z]{3}/[a-z]{29}`.
bool isDefaultOrphanObjectKeyLayout(const String & key, const String & object_key_prefix);

struct OrphanCurrentObject
{
    String key;
    UInt64 size = 0;
    /// The listing mtime formatted like the report ("YYYY-MM-DDTHH:MM:SSZ"); empty when unknown.
    String last_modified;
    String etag;
    String classification;
};

struct OrphanReclaimGates
{
    OrphanTargetIdentity current_target;
    String current_report_type = String(ORPHAN_REPORT_TYPE);
    bool current_walk_complete = false;
    bool current_walk_degraded = true;
    UInt64 current_unparseable_nodes = 0;
    UInt64 current_layout_violations = 0;
    UInt64 orphan_min_age_sec = 3600;
    bool allow_short_min_age = false;
};

/// Selects the exact object keys eligible for the dead queue. The prior report must be a complete, undegraded inventory
/// report of the same target identity; the current walk must be complete and undegraded; short min-age must be allowed by
/// both the current run and the prior report; the object must be orphan_candidate in the fresh scan with a non-empty
/// etag and the same size/last_modified/etag in the prior report. Returns sorted keys. Throws DB::Exception
/// (BAD_ARGUMENTS) when a report-level gate fails.
std::vector<String> selectOrphansForReclaim(
    const OrphanPriorReport & prior,
    const std::vector<OrphanCurrentObject> & current,
    const OrphanReclaimGates & gates);

}

#endif
