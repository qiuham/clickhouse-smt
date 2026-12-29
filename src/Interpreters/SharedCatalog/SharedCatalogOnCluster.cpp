#include <Interpreters/SharedCatalog/SharedCatalogOnCluster.h>

#include <Interpreters/SharedDatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTRenameQuery.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

std::vector<String> getDatabasesOfOnClusterQuery(const ASTPtr & query, const String & current_database)
{
    Strings names;
    auto add = [&](const String & name)
    {
        const String & database = name.empty() ? current_database : name;
        if (std::ranges::find(names, database) == names.end())
            names.push_back(database);
    };

    if (const auto * rename = query->as<ASTRenameQuery>())
    {
        for (const auto & element : rename->getElements())
        {
            add(element.from.getDatabase());
            if (!rename->database)
                add(element.to.getDatabase());
        }
        return names;
    }

    const auto * query_with_table = dynamic_cast<const ASTQueryWithTableAndOutput *>(query.get());
    if (!query_with_table || query_with_table->isTemporary())
        return names;
    if (const auto * create = query->as<ASTCreateQuery>(); create && !create->table)
        return names;
    add(query_with_table->getDatabase());
    return names;
}

bool isClusterOfCatalog(const String & cluster, const String & catalog_cluster)
{
    return cluster == catalog_cluster || cluster == SharedDatabaseCatalog::ALL_GROUPS_CLUSTER_PREFIX + catalog_cluster;
}

bool shouldRemoveOnCluster(const String & cluster, const String & catalog_cluster, const std::vector<CatalogNamedDatabase> & databases)
{
    const auto find = [&](CatalogDatabaseOwner owner) { return std::ranges::find(databases, owner, &CatalogNamedDatabase::owner); };
    const auto of_catalog = find(CatalogDatabaseOwner::Catalog);
    if (of_catalog == databases.end())
        return false;
    if (const auto other = find(CatalogDatabaseOwner::Other); other != databases.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A query ON CLUSTER cannot use database {}, which is in the Shared Catalog, together with database {}, which is not",
            backQuote(of_catalog->name), backQuote(other->name));
    if (!isClusterOfCatalog(cluster, catalog_cluster))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Database {} is in the Shared Catalog, whose cluster is {}, but the query has ON CLUSTER {}. All servers of the catalog apply the "
            "query, the clause is not needed", backQuote(of_catalog->name), backQuote(catalog_cluster), backQuote(cluster));
    return true;
}

}
