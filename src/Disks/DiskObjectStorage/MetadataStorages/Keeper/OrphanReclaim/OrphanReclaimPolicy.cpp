#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/OrphanReclaim/OrphanReclaimPolicy.h>

#include <Common/Exception.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <base/defines.h>

#include <algorithm>
#include <charconv>
#include <set>
#include <string_view>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_TEXT;
}

namespace
{

bool parseUInt64Strict(std::string_view value, UInt64 & out)
{
    if (value.empty())
        return false;
    const char * begin = value.data();
    const char * end = begin + value.size();
    auto [ptr, ec] = std::from_chars(begin, end, out, 10);
    return ec == std::errc() && ptr == end;
}

UInt64 parseUInt64(const String & value, const String & what)
{
    UInt64 result = 0;
    if (!parseUInt64Strict(value, result))
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: '{}' is not an unsigned integer: '{}'", what, value);
    return result;
}

bool parseBool01(const String & value, const String & what)
{
    if (value == "0")
        return false;
    if (value == "1")
        return true;
    throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: '{}' must be 0 or 1, got '{}'", what, value);
}

String unescapeField(const String & raw)
{
    try
    {
        ReadBufferFromString in(raw);
        String out;
        readEscapedString(out, in);
        if (!in.eof())
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: trailing characters in escaped field");
        return out;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::CANNOT_PARSE_TEXT)
            throw;
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: cannot unescape field '{}': {}", raw, e.message());
    }
}

std::vector<String> splitTabs(const String & line)
{
    std::vector<String> fields;
    size_t begin = 0;
    while (true)
    {
        size_t end = line.find('\t', begin);
        if (end == String::npos)
        {
            fields.push_back(line.substr(begin));
            break;
        }
        fields.push_back(line.substr(begin, end - begin));
        begin = end + 1;
    }
    return fields;
}

bool isKnownClassification(const String & value)
{
    static const std::set<String> known = {
        "referenced", "referenced_reserved", "link_without_path", "refcount_without_owner",
        "pending_removal", "pending_copy", "inconsistent", "orphan_candidate", "unknown", "foreign_or_unknown",
    };
    return known.contains(value);
}

const String & requireSummary(const std::map<String, String> & summary, const String & key)
{
    auto it = summary.find(key);
    if (it == summary.end())
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: missing summary field '{}'", key);
    return it->second;
}

}

bool isDefaultOrphanObjectKeyLayout(const String & key, const String & object_key_prefix)
{
    if (object_key_prefix.empty())
        return false;
    const size_t expected_size = object_key_prefix.size() + 1 + 3 + 1 + 29;
    if (key.size() != expected_size)
        return false;
    if (!key.starts_with(object_key_prefix) || key[object_key_prefix.size()] != '/')
        return false;
    const size_t first = object_key_prefix.size() + 1;
    const size_t slash = first + 3;
    if (key[slash] != '/')
        return false;
    for (size_t i = first; i < slash; ++i)
        if (key[i] < 'a' || key[i] > 'z')
            return false;
    for (size_t i = slash + 1; i < key.size(); ++i)
        if (key[i] < 'a' || key[i] > 'z')
            return false;
    return true;
}

OrphanPriorReport parseOrphanReportTsv(const String & content)
{
    OrphanPriorReport report;
    std::map<String, String> summary;
    /// Every parsed row by key (all 9 unescaped fields): a repeated key must be byte-identical, even across classifications.
    std::map<String, std::vector<String>> seen_rows;
    bool saw_header = false;
    bool saw_any_object = false;

    size_t begin = 0;
    while (begin <= content.size())
    {
        if (begin == content.size())
            break;
        size_t end = content.find('\n', begin);
        if (end == String::npos)
            end = content.size();
        const String line = content.substr(begin, end - begin);
        begin = end + 1;
        if (line.empty())
            continue;

        if (line.starts_with("# "))
        {
            if (saw_header)
                throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: summary line after object header");
            const String rest = line.substr(2);
            const size_t tab = rest.find('\t');
            if (tab == String::npos)
                throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: summary line without value: '{}'", line);
            const String key = unescapeField(rest.substr(0, tab));
            const String value = unescapeField(rest.substr(tab + 1));
            if (!summary.emplace(key, value).second)
                throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: duplicate summary field '{}'", key);
            continue;
        }

        if (!saw_header)
        {
            const String header = "s3_key\tsize\tlast_modified\tetag\tclassification\tform\tlocation\tlife\tkeeper_node";
            if (line != header)
                throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: bad object header: '{}'", line);
            saw_header = true;
            continue;
        }

        saw_any_object = true;
        const auto raw_fields = splitTabs(line);
        if (raw_fields.size() != 9)
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: expected 9 fields, got {}", raw_fields.size());
        std::vector<String> fields;
        fields.reserve(raw_fields.size());
        for (const String & raw : raw_fields)
            fields.push_back(unescapeField(raw));
        if (fields[0].empty())
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: empty s3_key");
        if (!isKnownClassification(fields[4]))
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: unknown classification '{}'", fields[4]);
        const bool is_candidate = fields[4] == "orphan_candidate";
        OrphanPriorCandidate candidate;
        if (is_candidate)
        {
            if (fields[2].empty())
                throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: orphan_candidate row is missing last_modified");
            candidate.size = parseUInt64(fields[1], "size");
            candidate.last_modified = fields[2];
            candidate.etag = fields[3];
        }
        auto [seen_it, seen_inserted] = seen_rows.emplace(fields[0], fields);
        if (!seen_inserted && seen_it->second != fields)
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT,
                "Malformed orphan report: duplicate key '{}' with different fields (including contradictory classifications)", fields[0]);
        if (!seen_inserted || !is_candidate)
            continue;
        report.candidates.emplace(fields[0], candidate);
    }

    if (!saw_header)
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Malformed orphan report: missing object header");

    auto & s = report.summary;
    s.report_type = requireSummary(summary, "report_type");
    s.mode = requireSummary(summary, "mode");
    s.offline_reclaim = parseBool01(requireSummary(summary, "offline_reclaim"), "offline_reclaim");
    s.target.s3_endpoint_identity = requireSummary(summary, "s3_endpoint_identity");
    s.target.bucket = requireSummary(summary, "bucket");
    s.target.object_key_prefix = requireSummary(summary, "object_key_prefix");
    s.target.keeper_addresses = requireSummary(summary, "keeper_addresses");
    s.target.keeper_path = requireSummary(summary, "keeper_path");
    s.target.keeper_root_instance = requireSummary(summary, "keeper_root_instance");
    s.status = requireSummary(summary, "status");
    s.degraded = parseBool01(requireSummary(summary, "degraded"), "degraded");
    s.unparseable_nodes = parseUInt64(requireSummary(summary, "unparseable_nodes"), "unparseable_nodes");
    s.layout_violations = parseUInt64(requireSummary(summary, "layout_violations"), "layout_violations");
    s.min_age_sec = parseUInt64(requireSummary(summary, "min_age_sec"), "min_age_sec");
    s.allow_short_min_age = parseBool01(requireSummary(summary, "allow_short_min_age"), "allow_short_min_age");
    (void)saw_any_object;
    return report;
}

std::vector<String> selectOrphansForReclaim(
    const OrphanPriorReport & prior,
    const std::vector<OrphanCurrentObject> & current,
    const OrphanReclaimGates & gates)
{
    const auto & s = prior.summary;
    if (s.report_type != gates.current_report_type)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The prior report type '{}' does not match '{}'", s.report_type, gates.current_report_type);
    if (s.mode != "inventory")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The prior report must be a read-only inventory report (mode=inventory), got '{}'", s.mode);
    if (s.status != "complete" || s.degraded)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The prior report is not a complete undegraded scan (status={}, degraded={})", s.status, s.degraded ? 1 : 0);
    if (s.unparseable_nodes != 0 || s.layout_violations != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The prior report has unparseable nodes or layout violations (unparseable_nodes={}, layout_violations={})",
            s.unparseable_nodes, s.layout_violations);
    if (!gates.current_walk_complete || gates.current_walk_degraded || gates.current_unparseable_nodes != 0
        || gates.current_layout_violations != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The current scan is not complete and undegraded (complete={}, degraded={}, unparseable_nodes={}, layout_violations={})",
            gates.current_walk_complete ? 1 : 0, gates.current_walk_degraded ? 1 : 0, gates.current_unparseable_nodes, gates.current_layout_violations);
    if (!(s.target == gates.current_target))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The report target identity does not match the current scan target "
            "(endpoint '{}' vs '{}', bucket '{}' vs '{}', prefix '{}' vs '{}', keeper addresses '{}' vs '{}', "
            "keeper path '{}' vs '{}', keeper root instance '{}' vs '{}')",
            s.target.s3_endpoint_identity, gates.current_target.s3_endpoint_identity,
            s.target.bucket, gates.current_target.bucket,
            s.target.object_key_prefix, gates.current_target.object_key_prefix,
            s.target.keeper_addresses, gates.current_target.keeper_addresses,
            s.target.keeper_path, gates.current_target.keeper_path,
            s.target.keeper_root_instance, gates.current_target.keeper_root_instance);
    if (gates.orphan_min_age_sec < 3600)
    {
        if (!gates.allow_short_min_age)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-min-age-sec below 3600 requires --allow-short-min-age");
        if (!s.allow_short_min_age)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The prior report was made without --allow-short-min-age; a short min-age reclaim requires the prior report to allow it too");
    }

    std::vector<String> selected;
    for (const auto & object : current)
    {
        if (object.classification != "orphan_candidate")
            continue;
        if (!isDefaultOrphanObjectKeyLayout(object.key, gates.current_target.object_key_prefix))
            continue;
        if (object.etag.empty() || object.last_modified.empty())
            continue;
        auto prior_it = prior.candidates.find(object.key);
        if (prior_it == prior.candidates.end())
            continue;
        const auto & prior_candidate = prior_it->second;
        if (prior_candidate.etag.empty() || prior_candidate.size != object.size
            || prior_candidate.last_modified != object.last_modified || prior_candidate.etag != object.etag)
            continue;
        selected.push_back(object.key);
    }
    std::sort(selected.begin(), selected.end());
    selected.erase(std::unique(selected.begin(), selected.end()), selected.end());
    return selected;
}

}

#endif
