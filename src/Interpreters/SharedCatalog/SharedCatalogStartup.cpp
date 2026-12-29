#include <Interpreters/SharedCatalog/SharedCatalogStartup.h>

#include <Databases/DatabaseOnDisk.h>
#include <Disks/IDisk.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <filesystem>
#include <map>
#include <optional>
#include <unordered_map>

#include <fmt/format.h>

namespace fs = std::filesystem;


namespace DB
{

UUID startSharedCatalog(
    const CatalogSession & session, CatalogReplica & replica, CatalogStateFetcher & fetcher, const std::function<bool()> & is_cancelled)
{
    auto component_guard = Coordination::setCurrentComponent("startSharedCatalog");
    const auto zookeeper = session.get();
    checkCatalogKeeperFeatures(*zookeeper);
    const UUID catalog_uuid = initializeCatalogRoot(zookeeper, session.getPaths());
    replica.activate(is_cancelled);
    fetcher.fetchNow();
    return catalog_uuid;
}

std::vector<CatalogLocalDatabase> readCatalogLocalDatabases(const ContextPtr & context)
{
    const auto log = getLogger("SharedCatalogStartup");
    const auto disk = context->getDatabaseDisk();
    const auto metadata_path = DatabaseCatalog::getMetadataDirPath();
    std::vector<CatalogLocalDatabase> databases;
    if (!disk->existsDirectory(metadata_path))
        return databases;

    /// The same files as in loadMetadata. A database of an old version may have only a directory.
    std::map<String, std::optional<fs::path>> found;
    for (const auto it = disk->iterateDirectory(metadata_path); it->isValid(); it->next())
    {
        auto path = fs::path(it->path());
        if (path.filename().empty())
            path = path.parent_path();
        if (disk->isSymlinkSupported() && disk->isSymlink(path))
            found.try_emplace(unescapeForFileName(path.filename()), std::nullopt);
        else if (path.extension() == ".sql" && !disk->existsDirectory(path))
            found[unescapeForFileName(path.stem())] = path;
    }

    for (const auto & [name, path] : found)
    {
        if (DatabaseCatalog::isPredefinedDatabase(name))
            continue;
        CatalogLocalDatabase database{.name = name};
        if (path)
            if (const auto ast = DatabaseOnDisk::parseQueryFromMetadata(log, context, disk, *path))
                database.uuid = ast->as<const ASTCreateQuery &>().uuid;
        databases.push_back(std::move(database));
    }
    return databases;
}

std::vector<String> findCatalogLocalConflicts(const std::vector<CatalogLocalDatabase> & local_databases, const CatalogTargetState & state)
{
    std::unordered_map<String, UUID> catalog_names;
    for (const auto & [uuid, object] : state.objects)
        if (object->record.isDatabase() && object->record.stage == CatalogObjectStage::Created)
            catalog_names.emplace(object->record.name, uuid);

    std::vector<String> conflicts;
    for (const auto & database : local_databases)
    {
        const String local_text = fmt::format("local database `{}` ({})", database.name, toString(database.uuid));
        if (const auto it = catalog_names.find(database.name); it != catalog_names.end())
            conflicts.push_back(fmt::format("{} has the same name as database {} of the Shared Catalog", local_text, toString(it->second)));
        else if (database.uuid != UUIDHelpers::Nil && (state.objects.contains(database.uuid) || state.malformed.contains(database.uuid)))
            conflicts.push_back(fmt::format("{} has the same UUID as an object of the Shared Catalog", local_text));
    }
    return conflicts;
}

CatalogDefaultDatabaseSource chooseCatalogDefaultDatabase(
    const String & default_database_name, const std::vector<CatalogLocalDatabase> & local_databases, const CatalogTargetState & state)
{
    if (std::ranges::any_of(local_databases, [&](const auto & database) { return database.name == default_database_name; }))
        return CatalogDefaultDatabaseSource::Local;
    const bool is_in_catalog = std::ranges::any_of(state.objects, [&](const auto & uuid_and_object)
    {
        const auto & record = uuid_and_object.second->record;
        return record.isDatabase() && record.stage == CatalogObjectStage::Created && record.name == default_database_name;
    });
    return is_in_catalog ? CatalogDefaultDatabaseSource::Catalog : CatalogDefaultDatabaseSource::CreateInCatalog;
}

}
