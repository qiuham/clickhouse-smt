#pragma once

#include <Parsers/IAST_fwd.h>
#include <base/types.h>

#include <optional>
#include <string_view>


namespace DB
{

class ASTCreateQuery;

/// The databases that are in the catalog (G23 design 1.2). Of all of them but `Shared` it has only the definition: the tables are in another
/// system, and neither the catalog nor DROP DATABASE touches them.
bool isDatabaseEngineAllowedInSharedCatalog(std::string_view engine);
bool hasDatabaseTablesInSharedCatalog(std::string_view engine);

/// What can be in a Shared database (G23 design 1.3). Only what is proved to leave nothing behind and to touch nothing outside when it is
/// dropped; whatever is not listed is refused.
bool isTableEngineAllowedInSharedDatabase(std::string_view engine);
/// For `CREATE TABLE ... AS a table function`.
bool isTableFunctionAllowedInSharedDatabase(std::string_view table_function);

bool isSharedMergeTreeEngine(std::string_view engine);

/// The engine of the table as it is known to the users, also of a view or a dictionary. For a table function: its name.
String getTableEngineName(const ASTCreateQuery & create);

/// Why the table cannot be in a Shared database, with the list of what is allowed; nullopt if it can.
std::optional<String> findReasonTableIsNotAllowedInSharedDatabase(const ASTCreateQuery & create);
/// Throws SUPPORT_IS_DISABLED with the list of what is allowed. Called before anything of the table is created, after its engine was
/// normalized, and once more by every server that repeats the creation.
void checkTableIsAllowedInSharedDatabase(const ASTCreateQuery & create);

}
