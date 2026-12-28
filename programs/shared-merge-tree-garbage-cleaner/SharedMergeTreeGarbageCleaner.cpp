#include <iostream>
#include <boost/program_options.hpp>

#include <base/types.h>
#include <Core/Types.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>

#include "SharedMergeTreeOrphanInventory.h"

/// `clickhouse shared-merge-tree-garbage-cleaner`: reclaims garbage of a disk whose metadata lives in Keeper.
///
/// Default mode: reclaims the pending copy records of the disk. A pending copy record is the register of the object copies
/// a MetadataStorageFromKeeperTransaction made for a cross-format hard link (design 4.5). The commit multi removes the
/// record together with publishing the part; the cancellation path first transitions it to `aborted`. A record left over
/// by a crashed or retired server is reclaimed here: the terminal records (`aborted`, and `prepared` older than
/// `--min-age-sec`) are atomically moved into the `_blob_manager/dead` queue, where the BlobKillerThread of any server
/// that mounts the disk removes the S3 objects. This program never deletes S3 objects itself.
///
/// Orphan modes (merged from the former shared-merge-tree-orphan-inventory CLI): `--orphan-report <file>` runs the
/// read-only S3 orphan inventory; adding `--orphan-reclaim-from <prior.tsv> --offline-reclaim` enqueues eligible old
/// orphan_candidate objects into the same `_blob_manager/dead` queue. Reclaim is offline-only: the operator attests that
/// all servers mounting the disk are stopped, in-flight/unknown commits converged, old transactions permanently abandon
/// publishing any orphaned upload, every server consuming the dead queue has the same disk target identity as the report,
/// and the object key prefix is exclusive with no key reuse until the dead batches drain.
namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}
}

int mainEntryClickHouseSharedMergeTreeGarbageCleaner(int argc, char ** argv);
int mainEntryClickHouseSharedMergeTreeGarbageCleaner(int argc, char ** argv)
try
{
    namespace po = boost::program_options;
    using namespace DB;

    po::options_description desc("Allowed options");
    desc.add_options()
        ("help,h", "produce help message")
        ("keeper-address,a", po::value<std::string>()->required(),
            "addresses of ZooKeeper instances, comma separated. Example: example01e.clickhouse.com:2181")
        ("keeper-path,p", po::value<std::string>()->required(),
            "the Keeper prefix of the disk (the object key prefix), e.g. /clickhouse-smt-test/run123")
        ("min-age-sec", po::value<UInt64>()->default_value(60),
            "pending-copy mode: reclaim a `prepared` record only when it is at least this old (by Keeper time); `aborted` records are always terminal")
        ("orphan-report", po::value<std::string>(),
            "orphan modes: write the orphan inventory report to this file (TSV/JSONL, atomically renamed); read-only unless --orphan-reclaim-from is given")
        ("orphan-reclaim-from", po::value<std::string>(),
            "orphan offline reclaim: prior inventory report (TSV) authorizing the candidates; requires --orphan-report and --offline-reclaim")
        ("offline-reclaim",
            "explicit offline attestation required for reclaim: all servers mounting the disk are stopped, in-flight/unknown commits converged, "
            "old transactions permanently abandon publishing orphaned uploads, all dead-queue consumers have the report's disk target identity, "
            "the key prefix is exclusive and keys are not reused until dead batches drain")
        ("endpoint", po::value<std::string>(),
            "orphan modes: S3 endpoint URL, e.g. https://s3.example.com:9000/bucket/prefix/ (bucket is the first path segment)")
        ("bucket", po::value<std::string>(), "orphan modes: S3 bucket; must match the bucket in --endpoint when both are given")
        ("object-key-prefix", po::value<std::string>(),
            "orphan modes: S3 object key prefix (no leading slash); defaults to --keeper-path without its leading slash; must match the Keeper root literally")
        ("ca-file", po::value<std::string>(), "orphan modes: CA bundle for the S3 endpoint (optional; env SMT_S3_CA / AWS_CA_BUNDLE otherwise)")
        ("orphan-min-age-sec", po::value<UInt64>()->default_value(3600),
            "orphan modes: an unmatched object is candidate only when its mtime is at least this old at the start of the Keeper walk; production lower bound 3600")
        ("allow-short-min-age", "test-only: allow --orphan-min-age-sec below 3600 (reclaim also requires the prior report to allow it)")
        ("batch-size", po::value<UInt64>(), "orphan modes: Keeper multi-read page size hint (still capped by max_request_size)")
        ("output-format", po::value<std::string>()->default_value("tsv"), "orphan modes: report format tsv or jsonl")
        ("include-referenced", "orphan modes: also report fully referenced objects");

    po::variables_map options;
    po::store(po::parse_command_line(argc, argv, desc), options);

    if (options.contains("help"))
    {
        std::cout << "Reclaim garbage of a Keeper-metadata disk.\n"
                     "  default: move terminal pending_copies records into _blob_manager/dead (S3 objects are deleted later by BlobKillerThread).\n"
                     "  --orphan-report <file>: read-only S3 orphan inventory report.\n"
                     "  --orphan-report <file> --orphan-reclaim-from <prior.tsv> --offline-reclaim:\n"
                     "      offline only. Enqueues objects that are orphan_candidate in both reports (same size/mtime/etag/target identity)\n"
                     "      into _blob_manager/dead; never deletes S3 directly. The flag attests that all servers mounting the disk are stopped,\n"
                     "      in-flight/unknown commits converged, old transactions permanently abandon orphaned uploads, all dead-queue consumers\n"
                     "      use the report target (Keeper root and S3 endpoint/bucket/prefix), the prefix is exclusive and keys are not reused\n"
                     "      until the dead batches drain.\n\n"
                     "Usage: " << argv[0] << " --keeper-address <host:port> --keeper-path <disk prefix> [--min-age-sec <n>]\n"
                     "       " << argv[0] << " --keeper-address <host:port> --keeper-path <disk prefix> --endpoint <s3 url> --orphan-report <file> [orphan options]\n"
                  << desc << std::endl;
        return 1;
    }

    po::notify(options);

    const auto provided = [&](const char * name)
    {
        return options.contains(name) && !options[name].defaulted();
    };

    const String address = options.at("keeper-address").as<std::string>();
    const String keeper_path = normalizeOrphanKeeperRoot(options.at("keeper-path").as<std::string>());

    const bool has_report = options.contains("orphan-report");
    const bool has_reclaim_from = options.contains("orphan-reclaim-from");
    const bool has_offline = options.contains("offline-reclaim");

    if (!has_report && !has_reclaim_from && !has_offline)
    {
        for (const char * orphan_option : {"endpoint", "bucket", "object-key-prefix", "ca-file", "orphan-min-age-sec", "allow-short-min-age",
                                           "output-format", "include-referenced", "batch-size", "orphan-reclaim-from"})
            if (provided(orphan_option))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option --{} requires an orphan mode (--orphan-report)", orphan_option);

        /// Default pending-copy mode, unchanged.
        const UInt64 min_age_sec = options.at("min-age-sec").as<UInt64>();
        auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeGarbageCleaner");
        auto zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(address);
        DB::KeeperBlobManager blob_manager(keeper_path);

        const String pending_root = blob_manager.pendingCopiesRoot();
        DB::Strings servers;
        try
        {
            servers = zookeeper->getChildren(pending_root);
        }
        catch (const Coordination::Exception & e)
        {
            if (e.code == Coordination::Error::ZNONODE)
            {
                std::cerr << "No pending copy records under " << pending_root << std::endl;
                return 0;
            }
            throw;
        }

        size_t records = 0;
        size_t namespaces = 0;
        for (const auto & server : servers)
        {
            const String server_path = pending_root + "/" + server;
            DB::Strings disks;
            try
            {
                disks = zookeeper->getChildren(server_path);
            }
            catch (const Coordination::Exception & e)
            {
                if (e.code == Coordination::Error::ZNONODE)
                    continue;
                throw;
            }
            for (const auto & disk : disks)
            {
                ++namespaces;
                records += blob_manager.reclaimTerminalPendingCopyRecords(
                    *zookeeper, server_path + "/" + disk, min_age_sec, {});
            }
        }

        std::cerr << "Reclaimed " << records << " pending copy record(s) from " << namespaces
                  << " disk namespace(s) under " << pending_root << std::endl;
        return 0;
    }

    if (provided("min-age-sec"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--min-age-sec belongs to pending-copy mode; use --orphan-min-age-sec in orphan mode");
    if (!has_report)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-report is required with --orphan-reclaim-from/--offline-reclaim");
    if (has_reclaim_from && !has_offline)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-reclaim-from requires --offline-reclaim");
    if (!has_reclaim_from && has_offline)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--offline-reclaim requires --orphan-reclaim-from");
    if (!options.contains("endpoint"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Orphan modes require --endpoint");

    String object_key_prefix;
    if (provided("object-key-prefix"))
        object_key_prefix = normalizeOrphanObjectKeyPrefix(options.at("object-key-prefix").as<std::string>(), /*allow_trailing_slash=*/ false);
    else
        object_key_prefix = normalizeOrphanObjectKeyPrefix(keeper_path.substr(1), /*allow_trailing_slash=*/ false);
    if (keeper_path != "/" + object_key_prefix)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The Keeper root '{}' and the object key prefix '{}' do not correspond: they must match literally",
            keeper_path, object_key_prefix);

    OrphanModeOptions orphan_options;
    orphan_options.keeper_address = address;
    orphan_options.keeper_path = keeper_path;
    orphan_options.object_key_prefix = object_key_prefix;
    orphan_options.endpoint = options.at("endpoint").as<std::string>();
    if (options.contains("bucket"))
        orphan_options.bucket = options.at("bucket").as<std::string>();
    if (options.contains("ca-file"))
        orphan_options.ca_file = options.at("ca-file").as<std::string>();
    orphan_options.report_output = options.at("orphan-report").as<std::string>();
    orphan_options.output_format = options.at("output-format").as<std::string>();
    if (orphan_options.output_format != "tsv" && orphan_options.output_format != "jsonl")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--output-format must be tsv or jsonl, got '{}'", orphan_options.output_format);
    orphan_options.reclaim_from = has_reclaim_from ? options.at("orphan-reclaim-from").as<std::string>() : String();
    if (has_reclaim_from && orphan_options.reclaim_from.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "--orphan-reclaim-from must not be empty");
    orphan_options.offline_reclaim = has_offline;
    orphan_options.orphan_min_age_sec = options.at("orphan-min-age-sec").as<UInt64>();
    orphan_options.allow_short_min_age = options.contains("allow-short-min-age");
    orphan_options.include_referenced = options.contains("include-referenced");
    orphan_options.batch_size_hint = provided("batch-size") ? static_cast<size_t>(options.at("batch-size").as<UInt64>()) : 0;
    return runOrphanMode(orphan_options);
}
catch (...)
{
    std::cerr << DB::getCurrentExceptionMessage(true) << '\n';
    return 1;
}
