#include "config.h"

#if CLICKHOUSE_CLOUD

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/OrphanReclaim/OrphanReclaimPolicy.h>

#include <string>
#include <vector>

using namespace DB;

namespace
{

struct ReportFixture
{
    std::string body;

    ReportFixture()
    {
        body =
            "# report_type\tshared_merge_tree_orphan_inventory_v1\n"
            "# mode\tinventory\n"
            "# offline_reclaim\t0\n"
            "# s3_endpoint_identity\thttps://s3.example.com:9000\n"
            "# bucket\tbkt\n"
            "# object_key_prefix\tdisk\n"
            "# keeper_addresses\tzk1:2181,zk2:2181\n"
            "# keeper_path\t/disk\n"
            "# keeper_root_instance\t1:2:3:4:5\n"
            "# status\tcomplete\n"
            "# degraded\t0\n"
            "# unparseable_nodes\t0\n"
            "# layout_violations\t0\n"
            "# min_age_sec\t3600\n"
            "# allow_short_min_age\t0\n"
            "s3_key\tsize\tlast_modified\tetag\tclassification\tform\tlocation\tlife\tkeeper_node\n";
    }

    static std::string key(char first, const std::string & suffix = "abcdefghijklmnopqrstuvwxyzabc")
    {
        return "disk/" + std::string(3, first) + "/" + suffix;
    }

    void addCandidate(const std::string & k, UInt64 size = 7, const std::string & mtime = "2026-01-01T00:00:00Z", const std::string & etag = "etag1")
    {
        body += k + "\t" + std::to_string(size) + "\t" + mtime + "\t" + etag + "\torphan_candidate\t\t\t\t\n";
    }
};

OrphanReclaimGates makeGates()
{
    OrphanReclaimGates gates;
    gates.current_target.s3_endpoint_identity = "https://s3.example.com:9000";
    gates.current_target.bucket = "bkt";
    gates.current_target.object_key_prefix = "disk";
    gates.current_target.keeper_addresses = "zk1:2181,zk2:2181";
    gates.current_target.keeper_path = "/disk";
    gates.current_target.keeper_root_instance = "1:2:3:4:5";
    gates.current_walk_complete = true;
    gates.current_walk_degraded = false;
    gates.current_unparseable_nodes = 0;
    gates.current_layout_violations = 0;
    gates.orphan_min_age_sec = 3600;
    gates.allow_short_min_age = false;
    return gates;
}

OrphanCurrentObject currentCandidate(const std::string & k, UInt64 size = 7, const std::string & mtime = "2026-01-01T00:00:00Z", const std::string & etag = "etag1")
{
    OrphanCurrentObject object;
    object.key = k;
    object.size = size;
    object.last_modified = mtime;
    object.etag = etag;
    object.classification = "orphan_candidate";
    return object;
}

TEST(OrphanReclaimPolicy, DefaultKeyLayout)
{
    EXPECT_TRUE(isDefaultOrphanObjectKeyLayout("disk/aaa/abcdefghijklmnopqrstuvwxyzabc", "disk"));
    EXPECT_TRUE(isDefaultOrphanObjectKeyLayout("a/b/xyz/abcdefghijklmnopqrstuvwxyzabc", "a/b/xyz"));
    EXPECT_FALSE(isDefaultOrphanObjectKeyLayout("disk/aaa/abcdefghijklmnopqrstuvwxyzab", "disk"));
    EXPECT_FALSE(isDefaultOrphanObjectKeyLayout("disk/AAA/abcdefghijklmnopqrstuvwxyzabc", "disk"));
    EXPECT_FALSE(isDefaultOrphanObjectKeyLayout("disk/aaa/abcdefghijklmnopqrstuvwxyzabc0", "disk"));
    EXPECT_FALSE(isDefaultOrphanObjectKeyLayout("other/aaa/abcdefghijklmnopqrstuvwxyzabc", "disk"));
    EXPECT_FALSE(isDefaultOrphanObjectKeyLayout("disk/aaa/abcdefghijklmnopqrstuvwxyzabc", ""));
}

TEST(OrphanReclaimPolicy, ParsesReportAndEmptyEtagCandidate)
{
    ReportFixture fixture;
    const auto k1 = ReportFixture::key('a');
    const auto k2 = ReportFixture::key('b');
    const auto k3 = ReportFixture::key('c');
    fixture.addCandidate(k1, 7, "2026-01-01T00:00:00Z", "e1");
    fixture.addCandidate(k2, 8, "2026-01-01T00:00:00Z", ""); /// empty etag is valid output
    fixture.body += k3 + "\t9\t2026-01-01T00:00:00Z\te3\treferenced\tfile\tshadow\t\t/disk/x\n";
    auto report = parseOrphanReportTsv(fixture.body);
    ASSERT_EQ(report.candidates.size(), 2u);
    EXPECT_EQ(report.candidates.at(k1).etag, "e1");
    EXPECT_TRUE(report.candidates.at(k2).etag.empty());
    EXPECT_EQ(report.summary.mode, "inventory");
    EXPECT_EQ(report.summary.target.keeper_root_instance, "1:2:3:4:5");
}

TEST(OrphanReclaimPolicy, ParsesEscapedFieldsSymmetrically)
{
    ReportFixture fixture;
    const std::string old_line = "# keeper_root_instance\t1:2:3:4:5";
    const size_t pos = fixture.body.find(old_line);
    ASSERT_NE(pos, std::string::npos);
    fixture.body.replace(pos, old_line.size(), "# keeper_root_instance\t1:2\\t3:4:5");
    const auto k = ReportFixture::key('a');
    fixture.addCandidate(k);
    auto report = parseOrphanReportTsv(fixture.body);
    EXPECT_EQ(report.summary.target.keeper_root_instance, "1:2\t3:4:5");
    ASSERT_TRUE(report.candidates.contains(k));
}

TEST(OrphanReclaimPolicy, RejectsMalformedReports)
{
    ReportFixture fixture;
    fixture.addCandidate(ReportFixture::key('a'));
    /// Duplicate summary key.
    EXPECT_THROW(parseOrphanReportTsv(fixture.body + "# mode\tinventory\n"), Exception);
    /// Repeated summary after the header is also duplicate/malformed.
    auto bad = fixture.body;
    bad += "# mode\tinventory\n";
    EXPECT_THROW(parseOrphanReportTsv(bad), Exception);
    /// Wrong column count.
    bad = fixture.body + "only\tthree\tcolumns\n";
    EXPECT_THROW(parseOrphanReportTsv(bad), Exception);
    /// Unknown classification.
    bad = fixture.body + ReportFixture::key('b') + "\t1\t2026-01-01T00:00:00Z\te\tbogus\t\t\t\t\n";
    EXPECT_THROW(parseOrphanReportTsv(bad), Exception);
    /// Bad size.
    bad = fixture.body + ReportFixture::key('b') + "\tx\t2026-01-01T00:00:00Z\te\torphan_candidate\t\t\t\t\n";
    EXPECT_THROW(parseOrphanReportTsv(bad), Exception);
    /// Duplicate candidate with different fields.
    bad = fixture.body + ReportFixture::key('a') + "\t7\t2026-01-01T00:00:00Z\tother\torphan_candidate\t\t\t\t\n";
    EXPECT_THROW(parseOrphanReportTsv(bad), Exception);
    /// Contradictory duplicate classifications for one key are rejected in either order (candidate first and then referenced,
    /// and referenced first and then candidate).
    const auto dup_key = ReportFixture::key('b');
    const std::string candidate_row = dup_key + "\t7\t2026-01-01T00:00:00Z\te1\torphan_candidate\t\t\t\t\n";
    const std::string referenced_row = dup_key + "\t7\t2026-01-01T00:00:00Z\te1\treferenced\tfile\tshadow\t\t/disk/x\n";
    EXPECT_THROW(parseOrphanReportTsv(fixture.body + candidate_row + referenced_row), Exception);
    EXPECT_THROW(parseOrphanReportTsv(fixture.body + referenced_row + candidate_row), Exception);
    /// Byte-identical duplicate rows are accepted once.
    auto identical = parseOrphanReportTsv(fixture.body + candidate_row + candidate_row);
    EXPECT_EQ(identical.candidates.size(), 2u); /// key 'a' from the fixture and key 'b'
    EXPECT_TRUE(identical.candidates.contains(dup_key));
    /// Missing required summary.
    auto missing = fixture.body;
    const std::string degraded_line = "# degraded\t0\n";
    const size_t degraded_pos = missing.find(degraded_line);
    ASSERT_NE(degraded_pos, std::string::npos);
    missing.replace(degraded_pos, degraded_line.size(), "");
    EXPECT_THROW(parseOrphanReportTsv(missing), Exception);
    /// Missing header.
    EXPECT_THROW(parseOrphanReportTsv("# report_type\tshared_merge_tree_orphan_inventory_v1\n"), Exception);
}

TEST(OrphanReclaimPolicy, SelectsMatchingCandidatesAndSkipsOthers)
{
    ReportFixture fixture;
    const auto good1 = ReportFixture::key('a');
    const auto good2 = ReportFixture::key('b');
    const auto empty_etag = ReportFixture::key('c');
    const auto changed_size = ReportFixture::key('d');
    const auto changed_mtime = ReportFixture::key('e');
    const auto changed_etag = ReportFixture::key('f');
    const auto not_prior = ReportFixture::key('g');
    const auto foreign = "disk/bad-key";
    fixture.addCandidate(good1);
    fixture.addCandidate(good2);
    fixture.addCandidate(empty_etag, 7, "2026-01-01T00:00:00Z", "");
    fixture.addCandidate(changed_size, 7);
    fixture.addCandidate(changed_mtime, 7);
    fixture.addCandidate(changed_etag, 7, "2026-01-01T00:00:00Z", "e1");
    fixture.addCandidate(foreign);
    auto prior = parseOrphanReportTsv(fixture.body);

    std::vector<OrphanCurrentObject> current;
    current.push_back(currentCandidate(good2));
    current.push_back(currentCandidate(good1));
    current.push_back(currentCandidate(empty_etag, 7, "2026-01-01T00:00:00Z", ""));
    current.push_back(currentCandidate(changed_size, 8));
    current.push_back(currentCandidate(changed_mtime, 7, "2026-01-02T00:00:00Z"));
    current.push_back(currentCandidate(changed_etag, 7, "2026-01-01T00:00:00Z", "e2"));
    current.push_back(currentCandidate(not_prior));
    current.push_back(currentCandidate(foreign));
    auto referenced = currentCandidate(ReportFixture::key('h'));
    referenced.classification = "referenced";
    current.push_back(referenced);

    const auto selected = selectOrphansForReclaim(prior, current, makeGates());
    const std::vector<std::string> expected = {good1, good2};
    EXPECT_EQ(selected, expected);
}

TEST(OrphanReclaimPolicy, EmptyEtagPriorIsSkippedNotFatal)
{
    ReportFixture fixture;
    const auto k = ReportFixture::key('a');
    fixture.addCandidate(k, 7, "2026-01-01T00:00:00Z", "");
    auto prior = parseOrphanReportTsv(fixture.body);
    auto current = std::vector<OrphanCurrentObject>{currentCandidate(k, 7, "2026-01-01T00:00:00Z", "e")};
    EXPECT_TRUE(selectOrphansForReclaim(prior, current, makeGates()).empty());
}

TEST(OrphanReclaimPolicy, ReportLevelGatesThrow)
{
    ReportFixture fixture;
    fixture.addCandidate(ReportFixture::key('a'));
    auto prior = parseOrphanReportTsv(fixture.body);
    std::vector<OrphanCurrentObject> current{currentCandidate(ReportFixture::key('a'))};

    auto expect_gate_failure = [&](auto mutate_gates)
    {
        auto gates = makeGates();
        mutate_gates(gates);
        EXPECT_THROW(selectOrphansForReclaim(prior, current, gates), Exception);
    };
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_walk_complete = false; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_walk_degraded = true; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_unparseable_nodes = 1; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_layout_violations = 1; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_target.s3_endpoint_identity = "https://other"; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_target.bucket = "other"; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_target.object_key_prefix = "other"; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_target.keeper_addresses = "zk3:2181"; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_target.keeper_path = "/other"; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_target.keeper_root_instance = "9:9:9:9:9"; });
    expect_gate_failure([](OrphanReclaimGates & g) { g.current_report_type = "other"; });

    /// Short min-age requires both the current flag and the prior report flag.
    {
        auto gates = makeGates();
        gates.orphan_min_age_sec = 60;
        EXPECT_THROW(selectOrphansForReclaim(prior, current, gates), Exception);
        gates.allow_short_min_age = true;
        EXPECT_THROW(selectOrphansForReclaim(prior, current, gates), Exception);
        ReportFixture short_fixture;
        const std::string old_short = "# allow_short_min_age\t0";
        const size_t short_pos = short_fixture.body.find(old_short);
        ASSERT_NE(short_pos, std::string::npos);
        short_fixture.body.replace(short_pos, old_short.size(), "# allow_short_min_age\t1");
        short_fixture.addCandidate(ReportFixture::key('a'));
        auto short_prior = parseOrphanReportTsv(short_fixture.body);
        EXPECT_EQ(selectOrphansForReclaim(short_prior, current, gates).size(), 1u);
    }

    /// Prior report gates.
    auto expect_prior_gate_failure = [&](auto mutate_prior)
    {
        auto bad_prior = prior;
        mutate_prior(bad_prior.summary);
        EXPECT_THROW(selectOrphansForReclaim(bad_prior, current, makeGates()), Exception);
    };
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.report_type = "other"; });
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.mode = "reclaim"; });
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.status = "incomplete"; });
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.degraded = true; });
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.unparseable_nodes = 1; });
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.layout_violations = 1; });
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.target.bucket = "other"; });
    expect_prior_gate_failure([](OrphanReportSummary & s) { s.target.keeper_root_instance = "other"; });
}

}

#endif
