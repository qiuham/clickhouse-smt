#include <Interpreters/SharedDatabaseCatalog.h>

#include <Databases/DatabaseReplicated.h>
#include <QueryPipeline/BlockIO.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

bool SharedDatabaseCatalog::initialized()
{
    return false;
}

bool SharedDatabaseCatalog::isDatabaseEngineSupported(const String &)
{
    return false;
}

bool SharedDatabaseCatalog::isInitialQuery(const ContextPtr &)
{
    /// Without the catalog every query is an initial one: nothing is replayed by the catalog.
    return true;
}

bool SharedDatabaseCatalog::shouldReplicateQuery(const ContextPtr &, const ASTPtr &)
{
    return false;
}

SharedDatabaseCatalog & SharedDatabaseCatalog::instance()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

BlockIO SharedDatabaseCatalog::tryExecuteDDLQuery(const ASTPtr &, ContextPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

void SharedDatabaseCatalog::undropTable(const UUID &, const String &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

UInt64 SharedDatabaseCatalog::alterDatabase(const UUID &, const ASTPtr &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

StoragePtr SharedDatabaseCatalog::tryGetStorageFromIntentions(const StorageID &, ContextPtr) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

const String & SharedDatabaseCatalog::getClusterName() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

ClusterPtr SharedDatabaseCatalog::getCluster(const String &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

ReplicasInfo SharedDatabaseCatalog::tryGetReplicasInfo(const ClusterPtr &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

std::pair<ClusterPtr, ReplicasInfo> SharedDatabaseCatalog::getClusterWithReplicasInfo(const String &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

bool SharedDatabaseCatalog::isTableInLocalDropOrDetachQueue(const UUID &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

bool SharedDatabaseCatalog::shouldRestoreDatabase(const ASTPtr &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

void SharedDatabaseCatalog::createDatabaseRestoredFromBackup(
    const String &, const ASTPtr &, ContextMutablePtr, std::shared_ptr<IRestoreCoordination>, UInt64)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Shared Catalog is not supported in this build");
}

}
