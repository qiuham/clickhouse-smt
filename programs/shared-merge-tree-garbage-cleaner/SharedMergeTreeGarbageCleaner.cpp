#include <iostream>
#include <boost/program_options.hpp>

#include <base/types.h>
#include <Core/Types.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>

/// `clickhouse shared-merge-tree-garbage-cleaner`: reclaims the pending copy records of a disk whose metadata lives in Keeper.
///
/// A pending copy record is the register of the object copies a MetadataStorageFromKeeperTransaction made for a cross-format
/// hard link (design 4.5). The commit multi removes the record together with publishing the part; the cancellation path first
/// transitions it to `aborted`. A record left over by a crashed or retired server is reclaimed here: the terminal records
/// (`aborted`, and `prepared` older than `--min-age-sec`) are atomically moved into the `_blob_manager/dead` queue, where the
/// BlobKillerThread of any server that mounts the disk removes the S3 objects. This program never deletes S3 objects itself.
int mainEntryClickHouseSharedMergeTreeGarbageCleaner(int argc, char ** argv);
int mainEntryClickHouseSharedMergeTreeGarbageCleaner(int argc, char ** argv)
try
{
    boost::program_options::options_description desc("Allowed options");
    desc.add_options()
        ("help,h", "produce help message")
        ("keeper-address,a", boost::program_options::value<std::string>()->required(),
            "addresses of ZooKeeper instances, comma separated. Example: example01e.clickhouse.com:2181")
        ("keeper-path,p", boost::program_options::value<std::string>()->required(),
            "the Keeper prefix of the disk (the object key prefix), e.g. /clickhouse-smt-test/run123")
        ("min-age-sec", boost::program_options::value<UInt64>()->default_value(60),
            "reclaim a `prepared` record only when it is at least this old (by Keeper time); `aborted` records are always terminal");

    boost::program_options::variables_map options;
    boost::program_options::store(boost::program_options::parse_command_line(argc, argv, desc), options);

    if (options.contains("help"))
    {
        std::cout << "Reclaim the pending copy records of a Keeper metadata disk into its dead objects queue.\n"
                     "The S3 objects themselves are removed by the BlobKillerThread of a server, never here.\n\n"
                     "Usage: " << argv[0] << " --keeper-address <host:port> --keeper-path <disk prefix> [--min-age-sec <n>]\n"
                  << desc << std::endl;
        return 1;
    }

    boost::program_options::notify(options);

    const String address = options.at("keeper-address").as<std::string>();
    String keeper_path = options.at("keeper-path").as<std::string>();
    while (!keeper_path.empty() && keeper_path.back() == '/')
        keeper_path.pop_back();
    if (keeper_path.empty() || keeper_path.front() != '/')
        keeper_path = "/" + keeper_path;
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
catch (...)
{
    std::cerr << DB::getCurrentExceptionMessage(true) << '\n';
    throw;
}
