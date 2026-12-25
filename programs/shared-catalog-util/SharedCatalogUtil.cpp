#include <Backups/SnapshotCommon.h>
#include <Core/Defines.h>
#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Dictionaries/registerDictionaries.h>
#include <Disks/DiskFactory.h>
#include <Disks/IDisk.h>
#include <Disks/registerDisks.h>
#include <Functions/registerFunctions.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/SharedCatalogDependencies.h>
#include <Interpreters/SharedCatalogInspection.h>
#include <Interpreters/SharedCatalogSettings.h>
#include <Interpreters/SharedCatalogStateFetcher.h>
#include <Interpreters/SharedCatalogStore.h>
#include <Storages/SharedMergeTree/SharedMergeTreeUnfinishedDrops.h>
#include <Common/Config/ConfigProcessor.h>
#include <Common/Exception.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/Logger.h>
#include <Common/ThreadPool.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/scope_guard_safe.h>
#include <base/getFQDNOrHostName.h>

#include <Poco/AutoPtr.h>
#include <Poco/ConsoleChannel.h>
#include <Poco/Logger.h>
#include <Poco/Util/Application.h>
#include <boost/program_options.hpp>
#include <fmt/format.h>

#include <ctime>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>


/// `clickhouse shared-catalog-util`: looks at the Shared Catalog in Keeper and repairs what a server cannot repair by itself (G23 design
/// 6.7). The commands are our own, only the name of the program is known from ClickHouse Cloud.
///
/// Exit codes: 0 - done; 1 - an error, or not everything was done; 2 - `check` has found problems.
int mainEntryClickHouseSharedCatalogUtil(int argc, char ** argv);

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int NO_ZOOKEEPER;
    extern const int PART_IS_TEMPORARILY_LOCKED;
}

namespace
{

constexpr int EXIT_CODE_PROBLEMS_FOUND = 2;
constexpr size_t MAX_STATE_READS = 5;
/// The retention of the catalog: 8 hours.
constexpr UInt64 DEFAULT_DROP_DELAY_SECONDS = 8 * 3600;

struct UtilOptions
{
    String command;
    std::optional<String> argument;
    String config_file;
    String tables_path;
    UInt64 drop_delay_seconds = DEFAULT_DROP_DELAY_SECONDS;
    bool data_verified = false;
    bool remove = false;
};

/// One record per line, the fields are separated by tabs and escaped as in the format TSV.
void printLine(const std::vector<String> & fields)
{
    WriteBufferFromOwnString out;
    bool is_first = true;
    for (const auto & field : fields)
    {
        if (!is_first)
            writeChar('\t', out);
        is_first = false;
        writeEscapedString(field, out);
    }
    std::cout << out.str() << '\n';
}

String uuidOrEmpty(const UUID & uuid)
{
    return uuid == UUIDHelpers::Nil ? String() : toString(uuid);
}

/// Without secrets.
void printObject(const CatalogObject & object)
{
    const auto & record = object.record;
    String instance = "none";
    if (record.instance)
    {
        instance = fmt::format("{} (czxid {})", *record.getInstancePath(), serializeInstanceCzxid(record.getInstanceCzxid()));
        if (const auto * table = std::get_if<SharedMergeTreeInstance>(&*record.instance))
            instance += fmt::format(" in {} on disk {}", table->path_on_disk, table->disk.metadata_zookeeper_path);
    }
    String inner_uuids;
    for (const auto & uuid : record.inner_uuids)
        inner_uuids += (inner_uuids.empty() ? "" : ",") + toString(uuid);
    printLine({
        "object",
        toString(object.identity.uuid),
        "kind=" + String(toText(record.kind)),
        "stage=" + String(toText(record.stage)),
        "name=" + record.name,
        "parent=" + uuidOrEmpty(record.parent_uuid),
        "engine=" + record.engine,
        "czxid=" + std::to_string(object.identity.czxid),
        "version=" + std::to_string(object.identity.version),
        "main=" + uuidOrEmpty(record.main_uuid),
        "inner_role=" + String(toText(record.inner_role)),
        "inner=" + inner_uuids,
        "instance=" + instance,
        "cleanup=" + String(toText(record.cleanup)),
        "operation=" + toString(record.operation_id),
        "create_time=" + std::to_string(record.create_time),
        "drop_time=" + std::to_string(record.drop_time),
        "drop_delay_seconds=" + std::to_string(record.drop_delay_seconds),
        "drop_reason=" + String(toText(record.drop_reason)),
        "definition=" + hideSecretsInDefinition(record.create_query)});
}

class SharedCatalogUtil : public Poco::Util::Application
{
public:
    explicit SharedCatalogUtil(UtilOptions options_) : options(std::move(options_)) {}
    ~SharedCatalogUtil() override
    {
        try
        {
            stop();
        }
        catch (...)
        {
            tryLogCurrentException("SharedCatalogUtil");
        }
    }

protected:
    int main(const std::vector<std::string> &) override
    {
        auto component_guard = Coordination::setCurrentComponent("SharedCatalogUtil");
        try
        {
            loadConfig();
            const int code = runCommand();
            std::cout << std::flush;
            stop();
            return code;
        }
        catch (...)
        {
            /// Poco::Util::Application would only log it.
            std::cout << std::flush;
            std::cerr << getCurrentExceptionMessage(/*with_stacktrace=*/ false) << '\n';
            return 1;
        }
    }

private:
    int runCommand()
    {
        const auto & command = options.command;
        if (command == "dump")
            return dump();
        if (command == "check")
            return check();
        if (command == "list-replicas")
            return listReplicas();
        if (command == "drop")
            return drop();
        if (command == "remove-replica")
            return removeReplica();
        if (command == "find-unfinished-drops")
            return findUnfinishedDrops();
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown command '{}', see --help", command);
    }

    void loadConfig()
    {
        const std::filesystem::path config_path = options.config_file;
        if (!std::filesystem::exists(config_path))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no configuration file {}, see --config-file", options.config_file);
        ConfigProcessor::setConfigPath(config_path.parent_path());
        ConfigProcessor config_processor(options.config_file, /*throw_on_bad_incl=*/ false, /*log_to_console=*/ false);
        auto loaded_config = config_processor.loadConfig();
        config().add(loaded_config.configuration.duplicate(), false, false);

        if (config().has("query_masking_rules"))
            SensitiveDataMasker::setInstance(std::make_unique<SensitiveDataMasker>(config(), "query_masking_rules"));

        shared_context = Context::createShared();
        global_context = Context::createGlobal(shared_context.get());
        global_context->makeGlobalContext();
        global_context->setApplicationType(Context::ApplicationType::DISKS);
        global_context->setPath(config().getString("path", DBMS_DEFAULT_PATH));

        paths.emplace(SharedCatalogSettings::loadZooKeeperPath(config()));
        read_limits = SharedCatalogSettings::loadReadLimits(config());
        intention_timeout_seconds = SharedCatalogSettings::loadIntentionTimeout(config());
    }

    void stop()
    {
        for (const auto & disk : disks)
            disk->shutdown();
        disks.clear();
        if (is_writer && global_context)
        {
            /// The node of the session of this process (ZooKeeper::initSession): nobody uses this server UUID any more.
            is_writer = false;
            try
            {
                const auto zookeeper = global_context->getZooKeeper();
                const auto args = zookeeper->getArgs();
                zookeeper->tryRemove(std::filesystem::path(args.sessions_path) / args.zookeeper_name / toString(ServerUUID::get()));
            }
            catch (...)
            {
                /// Only an empty node stays. The result of the command does not depend on it.
                tryLogCurrentException("SharedCatalogUtil", "Cannot remove the node of the session");
            }
        }
        if (global_context)
        {
            global_context->shutdown();
            global_context.reset();
        }
    }

    /// Writes nothing, not even the node of the session.
    zkutil::ZooKeeperPtr connectToRead() const
    {
        return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(
            zkutil::ZooKeeperArgs(config(), zkutil::getZooKeeperConfigName(config())));
    }

    /// The commits have `check_session_valid`, which relies on the server UUID. The one of a server must not be used: it would lose its
    /// session.
    std::shared_ptr<const CatalogSession> connectToWrite()
    {
        UUID uuid = UUIDHelpers::generateV4();
        ServerUUID::set(uuid);
        auto session = std::make_shared<const CatalogSession>([this] { return global_context->getZooKeeper(); }, *paths);
        const auto zookeeper = session->get();
        is_writer = true;   /// Only now there is a node to remove.
        checkCatalogKeeperFeatures(*zookeeper);
        return session;
    }

    CatalogContents readContents() const { return readCatalogContents(connectToRead(), *paths, read_limits); }

    void checkNoArgument() const
    {
        if (options.argument)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Command `{}` has no arguments", options.command);
    }

    const String & getArgument(std::string_view what) const
    {
        if (!options.argument)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Command `{}` needs {}", options.command, what);
        return *options.argument;
    }

    static void warnIfUnstable(const CatalogContents & contents)
    {
        if (!contents.is_stable)
            std::cerr << "The catalog was being changed while it was read: the parts of the output are of different moments\n";
    }

    int dump() const
    {
        checkNoArgument();
        const auto contents = readContents();
        warnIfUnstable(contents);
        const auto & versions = contents.state.versions;
        printLine({"catalog", toString(contents.catalog_uuid), "path=" + paths->getRoot(), "version=" + std::to_string(versions.version),
            "history=" + std::to_string(versions.first_seq) + ".." + std::to_string(versions.last_seq)});

        std::map<UUID, CatalogObjectPtr> objects(contents.state.objects.begin(), contents.state.objects.end());
        for (const auto & [uuid, intention] : contents.intentions)
            objects.emplace(uuid, std::make_shared<const CatalogObject>(intention.object));
        for (const auto & [uuid, object] : objects)
            printObject(*object);
        for (const auto & [uuid, malformed] : std::map<UUID, CatalogTargetState::Malformed>(
                 contents.state.malformed.begin(), contents.state.malformed.end()))
            printLine({"malformed", toString(uuid), malformed.reason});

        for (const auto & [path, uuid] : contents.names)
            printLine({"name", path, uuid});

        for (const auto & [seq, history_entry] : contents.history)
        {
            if (!history_entry.entry)
            {
                printLine({"history", getCatalogHistoryNodeName(seq), history_entry.problem});
                continue;
            }
            const auto & entry = *history_entry.entry;
            String changes;
            auto add_change = [&](std::string_view what, const UUID & uuid)
            {
                changes += fmt::format("{}{} {}", changes.empty() ? "" : ", ", what, toString(uuid));
            };
            for (const auto & object : entry.changed)
                add_change(toText(object.record.stage), object.uuid);
            for (const auto & object : entry.removed)
                add_change("removed", object.uuid);
            for (const auto & object : entry.bumped)
                add_change("bumped", object.uuid);
            printLine({"history", getCatalogHistoryNodeName(seq), "operation=" + toString(entry.operation_id),
                "time=" + std::to_string(entry.time), "initiator=" + entry.initiator, "query_id=" + entry.query_id,
                "query=" + hideSecretsInHistoryQuery(entry.query), "changes=" + changes});
        }
        printReplicas(contents);
        return 0;
    }

    static void printReplicas(const CatalogContents & contents)
    {
        for (const auto & [name, replica] : contents.replicas)
        {
            printLine({
                "replica",
                name,
                replica.is_active ? "active" : "inactive",
                "version=" + (replica.version ? std::to_string(*replica.version) : "?"),
                "behind=" + (replica.version ? std::to_string(contents.state.versions.version - *replica.version) : "?"),
                "address=" + (replica.info ? replica.info->host + ":" + std::to_string(replica.info->port) : "?"),
                "group=" + (replica.info ? replica.info->replica_group : "?"),
                "server_uuid=" + (replica.info ? toString(replica.info->server_uuid) : "?")});
            for (const auto & [uuid, reason] : replica.failed)
                printLine({"replica_failed", name, toString(uuid), reason});
            for (const auto & [uuid, reason] : replica.pending)
                printLine({"replica_pending", name, toString(uuid), reason});
            for (const auto & node : replica.malformed_nodes)
                printLine({"replica_malformed", name, node});
        }
    }

    int listReplicas() const
    {
        checkNoArgument();
        const auto contents = readContents();
        printReplicas(contents);
        return 0;
    }

    int check() const
    {
        checkNoArgument();
        const auto contents = readContents();
        warnIfUnstable(contents);
        const auto problems = checkCatalogContents(
            contents, *paths, intention_timeout_seconds, static_cast<UInt64>(std::time(nullptr)));
        for (const auto & problem : problems)
            printLine({"problem", problem.object, problem.text});
        std::cerr << "Checked " << contents.state.objects.size() << " objects, " << contents.intentions.size() << " being created, "
                  << contents.history.size() << " history entries, " << contents.replicas.size() << " replicas: "
                  << problems.size() << " problems\n";
        return problems.empty() ? 0 : EXIT_CODE_PROBLEMS_FOUND;
    }

    CatalogTargetStatePtr readState(const CatalogSession & session) const
    {
        const CatalogStateReader reader(session.getPaths(), read_limits);
        String reason;
        for (size_t attempt = 0; attempt < MAX_STATE_READS; ++attempt)
        {
            auto result = reader.fetchFull(session.get(), /*min_version=*/ 0, /*watch=*/ nullptr);
            if (result.status == CatalogStateReader::Status::Fetched)
                return result.state;
            reason = std::move(result.reason);
        }
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "Cannot read the state of the Shared Catalog: {}", reason);
    }

    /// As DROP TABLE does: the snapshots of the tables must be unlocked before.
    static void checkNoSnapshotLocks(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPlan & plan)
    {
        auto check_table = [&](const UUID & uuid)
        {
            Strings parts;
            const String path = String(SNAPSHOT_ROOT_PATH) + "/" + toString(uuid);
            const auto code = zookeeper->tryGetChildren(path, parts);
            if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(code, path);
            if (!parts.empty())
                throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED,
                    "Table {} has parts locked by snapshots, run SYSTEM UNLOCK SNAPSHOT before", uuid);
        };
        for (const auto & target : plan.targets)
            check_table(target.uuid);
    }

    int drop()
    {
        const String & uuid_text = getArgument("the UUID of an object");
        if (!isCanonicalUUIDString(uuid_text))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' is not a UUID", uuid_text);
        const UUID uuid = parseFromString<UUID>(uuid_text);

        const auto session = connectToWrite();
        const CatalogStore store(session, read_limits);
        const UInt64 now = static_cast<UInt64>(std::time(nullptr));
        const auto state = readState(*session);
        checkCatalogVersionForNewDDL(state->versions.version);
        const auto zookeeper = session->get();

        CatalogPlan plan;
        plan.history_seq = state->versions.last_seq;
        plan.initiator = getFQDNOrHostName();
        plan.sanitized_query = fmt::format("{}drop {}{}", CATALOG_TOOL_QUERY_PREFIX, uuid_text, options.data_verified ? " --data-verified" : "");

        /// The INTENTIONs are not in the state.
        const auto object = store.tryReadObject(zookeeper, uuid);
        if (!object)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no object {} in the Shared Catalog", uuid);
        const auto & record = object->record;
        String done;
        if (options.data_verified)
        {
            plan.targets.push_back(makeDataVerifiedTarget(zookeeper, *object));
            /// Nobody may be removing it now.
            addNoDropLockChecks(plan.extra, *paths, *object);
            plan.on_extra_failed = [&](size_t, Coordination::Error)
            {
                throw Exception(ErrorCodes::ABORTED, "A server is working on the removal of object {} now, try again later", uuid);
            };
            done = "its data is marked as removed, a server will remove the record";
        }
        else if (record.stage == CatalogObjectStage::Intention)
        {
            if (zookeeper->exists(paths->intentionLock(uuid)))
                throw Exception(ErrorCodes::ABORTED, "Object {} is being created by a running query", uuid);
            plan.targets.push_back(makeCatalogStuckIntentionCleanup(*object, now));
            done = "its creation is cancelled, a server will clean it up";
        }
        else
        {
            /// The definitions of the other objects are analyzed.
            registerFunctions();
            registerDictionaries();
            plan.targets = makeCatalogToolDropTargets(global_context, *state, uuid, options.drop_delay_seconds, now);
            checkNoSnapshotLocks(zookeeper, plan);
            done = fmt::format("dropped, it will be removed in {} seconds", options.drop_delay_seconds);
        }

        const auto result = store.commit(std::move(plan));
        std::cerr << "Object " << uuid_text << " (" << record.name << "): " << done << ". Version " << result.version << '\n';
        return 0;
    }

    /// For the objects whose removal has stopped because it is not possible to prove that their data is removed (5.3).
    CatalogPlan::Target makeDataVerifiedTarget(const zkutil::ZooKeeperPtr & zookeeper, const CatalogObject & object) const
    {
        const auto & record = object.record;
        if (record.stage != CatalogObjectStage::DropInProgress || !record.instance || record.cleanup == CatalogCleanup::Done)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`--data-verified` is only for an object that is being removed and has data; object {} is {}, its cleanup is `{}`",
                object.identity.uuid, toText(record.stage), toText(record.cleanup));
        const auto problem = findCatalogInstanceProblem(zookeeper, readCatalogUUID(zookeeper, *paths), object);
        if (!problem)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The data of object {} is still there and is its own: a server will remove it, there is nothing to verify", object.identity.uuid);
        std::cerr << "The removal has stopped because of " << *problem << '\n';

        CatalogPlan::Target target;
        target.uuid = object.identity.uuid;
        target.before = object;
        target.after = record;
        target.after->cleanup = CatalogCleanup::Done;
        return target;
    }

    int removeReplica()
    {
        const String & name = getArgument("the name of a replica");
        const auto session = connectToWrite();
        removeCatalogReplica(session->get(), *paths, name);
        std::cerr << "Removed replica " << name << '\n';
        return 0;
    }

    int findUnfinishedDrops()
    {
        checkNoArgument();
        if (!isSafeSnapshotMountKeeperPath(options.tables_path))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' is not an absolute path in Keeper", options.tables_path);
        zkutil::ZooKeeperPtr zookeeper;
        if (options.remove)
        {
            connectToWrite();
            zookeeper = global_context->getZooKeeper();
        }
        else
            zookeeper = connectToRead();

        const auto drops = findSharedMergeTreeUnfinishedDrops(zookeeper, options.tables_path);
        for (const auto & drop : drops)
            printLine({"unfinished_drop", drop.zookeeper_path, "path_on_disk=" + drop.path_on_disk, "disk=" + drop.disk_zookeeper_path});
        std::cout << std::flush;
        if (!options.remove || drops.empty())
            return 0;

        createKeeperDisks();
        bool is_everything_removed = true;
        for (const auto & drop : drops)
        {
            try
            {
                const bool is_removed = finishSharedMergeTreeDrop(global_context->getZooKeeper(), drop, disks, getLogger("SharedCatalogUtil"));
                is_everything_removed &= is_removed;
                std::cerr << drop.zookeeper_path << (is_removed ? ": removed\n" : ": not removed, another server works on it\n");
            }
            catch (const Exception & e)
            {
                is_everything_removed = false;
                std::cerr << drop.zookeeper_path << ": " << e.message() << '\n';
            }
        }
        return is_everything_removed ? 0 : 1;
    }

    /// Only the disks with the metadata in Keeper: the others have no tables of this engine. A cache does not matter here.
    void createKeeperDisks()
    {
        getIOThreadPool().initialize(/*max_threads=*/ 100, /*max_free_threads=*/ 0, /*queue_size=*/ 10000);
        registerDisks(/*global_skip_access_check=*/ true);
        const String prefix = "storage_configuration.disks";
        Poco::Util::AbstractConfiguration::Keys names;
        config().keys(prefix, names);
        for (const auto & name : names)
        {
            const String disk_prefix = prefix + "." + name;
            if (!config().getString(disk_prefix + ".type", "").ends_with("_with_keeper")
                && config().getString(disk_prefix + ".metadata_type", "") != "keeper")
                continue;
            if (auto disk = DiskFactory::instance().create(
                    name, config(), disk_prefix, global_context, /*map=*/ {}, /*attach=*/ false, /*custom_disk=*/ false, {}))
                disks.push_back(std::move(disk));
        }
    }

    const UtilOptions options;
    std::optional<CatalogPaths> paths;
    CatalogReadLimits read_limits;
    UInt64 intention_timeout_seconds = 3600;
    SharedContextHolder shared_context;
    ContextMutablePtr global_context;
    std::vector<DiskPtr> disks;
    /// The session has a node of its own in Keeper.
    bool is_writer = false;
};

}

}

int mainEntryClickHouseSharedCatalogUtil(int argc, char ** argv)
{
    namespace po = boost::program_options;

    /// Join the threads before the statics they may use are destroyed, as clickhouse-disks does.
    SCOPE_EXIT_SAFE({
        DB::StaticThreadPool::shutdownAll();
        GlobalThreadPool::shutdown();
    });

    try
    {
        DB::UtilOptions options;
        po::options_description description("Options");
        description.add_options()
            ("help,h", "print this message")
            ("config-file,C", po::value<std::string>(&options.config_file)->default_value("/etc/clickhouse-server/config.xml"),
                "the configuration of the server: Keeper, <shared_database_catalog>, and the disks for `find-unfinished-drops --remove`")
            ("data-verified", po::bool_switch(&options.data_verified),
                "for `drop`: you have found out where the data of the object is, and nothing has to be removed any more")
            ("drop-delay-seconds", po::value<UInt64>(&options.drop_delay_seconds)->default_value(options.drop_delay_seconds),
                "for `drop`: how long UNDROP is possible")
            ("tables-path", po::value<std::string>(&options.tables_path)->default_value("/clickhouse/tables"),
                "for `find-unfinished-drops`: where to look for the tables in Keeper")
            ("remove", po::bool_switch(&options.remove), "for `find-unfinished-drops`: finish the removal of what was found");

        po::options_description hidden;
        std::string argument;
        hidden.add_options()
            ("command", po::value<std::string>(&options.command))
            ("argument", po::value<std::string>(&argument));
        po::positional_options_description positional;
        positional.add("command", 1).add("argument", 1);

        po::options_description all;
        all.add(description).add(hidden);
        po::variables_map variables;
        po::store(po::command_line_parser(argc, argv).options(all).positional(positional).run(), variables);
        po::notify(variables);
        if (variables.contains("argument"))
            options.argument = argument;

        if (variables.contains("help") || options.command.empty())
        {
            std::cout << "Usage: clickhouse shared-catalog-util [options] <command>\n\n"
                         "Commands that only read:\n"
                         "  dump                      print everything in the catalog, without secrets\n"
                         "  check                     look for contradictions; the exit code is 2 if there are any\n"
                         "  list-replicas             print the registered servers and what they have applied\n"
                         "  find-unfinished-drops     print the tables of Atomic and Replicated databases whose removal was interrupted\n"
                         "Commands that write:\n"
                         "  drop <uuid>               drop a table with its inner tables, or an empty database, if nothing depends on it,\n"
                         "                            or cancel an abandoned creation\n"
                         "  drop <uuid> --data-verified   let the removal of an object finish although its data cannot be found\n"
                         "  remove-replica <name>     forget a server that is gone\n"
                         "  find-unfinished-drops --remove   finish the interrupted removals\n\n"
                      << description << std::endl;
            return variables.contains("help") ? 0 : 1;
        }
        if (options.data_verified && options.command != "drop")
            throw po::error("--data-verified is only for `drop`");
        if (!variables["drop-delay-seconds"].defaulted() && (options.command != "drop" || options.data_verified))
            throw po::error("--drop-delay-seconds is only for `drop` without --data-verified");
        while (options.tables_path.size() > 1 && options.tables_path.ends_with('/'))
            options.tables_path.pop_back();
        if (options.remove && options.command != "find-unfinished-drops")
            throw po::error("--remove is only for `find-unfinished-drops`");

        /// The output is for programs, the messages go to stderr.
        Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel(std::cerr));
        Poco::Logger::root().setChannel(channel);
        Poco::Logger::root().setLevel("warning");

        DB::SharedCatalogUtil util(std::move(options));
        return util.run();
    }
    catch (const po::error & e)
    {
        std::cerr << "Bad arguments: " << e.what() << ", see --help\n";
        return 1;
    }
    catch (...)
    {
        std::cerr << DB::getCurrentExceptionMessage(/*with_stacktrace=*/ false) << '\n';
        return 1;
    }
}
