#pragma once

#include <Core/UUID.h>
#include <base/types.h>
#include <base/defines.h>

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>


namespace DB
{

/// The names of everything that a server shows of the Shared Catalog, at one moment. Never changes.
struct SharedCatalogNames
{
    using NameToUUID = std::map<String, UUID>;

    /// Only the databases that are Ready.
    std::unordered_map<String, UUID> databases;
    /// The tables of a database, in every state. Nothing for a database whose tables are not in the catalog (MySQL and others).
    std::unordered_map<UUID, NameToUUID> tables;

    std::optional<UUID> tryGetTable(const UUID & database_uuid, const String & table_name) const;
};
using SharedCatalogNamesPtr = std::shared_ptr<const SharedCatalogNames>;

/** What the names mean for one SELECT, whatever is renamed, exchanged or created while it is analyzed: all its tables are found by the names of
  * one moment, the one when it has looked for the first of them. All copies of its context share this.
  *
  * Only the names are kept, and not the tables: otherwise a long query would hold every table that is dropped meanwhile, also the ones that it
  * does not read, and they could be neither closed nor attached again. A table that was dropped after that moment is not found, and the new one
  * with the same name is not taken instead of it.
  */
class SharedCatalogQueryNames
{
public:
    /// `current` if it is the first call, otherwise the names of the first call.
    SharedCatalogNamesPtr get(const SharedCatalogNamesPtr & current);

private:
    std::mutex mutex;
    SharedCatalogNamesPtr names TSA_GUARDED_BY(mutex);
};
using SharedCatalogQueryNamesPtr = std::shared_ptr<SharedCatalogQueryNames>;

}
