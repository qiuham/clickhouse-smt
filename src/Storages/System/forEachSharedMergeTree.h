#pragma once

#include <Access/ContextAccess.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>


namespace DB
{

/// The system tables of SharedMergeTree: the tables the user may see (as StorageSystemReplicas walks the replicated tables).
template <typename Func>
inline void forEachSharedMergeTree(const ContextPtr & context, Func && func)
{
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
    for (const auto & [database_name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (database->isExternal())
            continue;
        const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, database_name);
        for (auto iterator = database->getTablesIterator(context); iterator->isValid(); iterator->next())
        {
            auto table = castStorage<StorageSharedMergeTree>(iterator->table(), DeferredTable::Skip);
            if (!table)
                continue;
            if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, iterator->name()))
                continue;
            func(database_name, iterator->name(), *table);
        }
    }
}

}
