#include <Interpreters/SharedCatalog/SharedCatalogNames.h>


namespace DB
{

std::optional<UUID> SharedCatalogNames::tryGetTable(const UUID & database_uuid, const String & table_name) const
{
    const auto database = tables.find(database_uuid);
    if (database == tables.end())
        return std::nullopt;
    const auto table = database->second.find(table_name);
    return table == database->second.end() ? std::nullopt : std::make_optional(table->second);
}

SharedCatalogNamesPtr SharedCatalogQueryNames::get(const SharedCatalogNamesPtr & current)
{
    std::lock_guard lock(mutex);
    if (!names)
        names = current;
    return names;
}

}
