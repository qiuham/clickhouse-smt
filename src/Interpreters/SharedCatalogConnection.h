#pragma once

#include <Interpreters/SharedCatalogKeeper.h>
#include <Interpreters/SharedCatalogReplica.h>
#include <Interpreters/SharedCatalogQueryVersions.h>
#include <Interpreters/SharedCatalogSettings.h>
#include <Interpreters/SharedCatalogStore.h>
#include <Core/UUID.h>
#include <Storages/IStorage_fwd.h>
#include <base/defines.h>

#include <memory>
#include <mutex>
#include <vector>


namespace DB
{

/// All tables of the catalog in this process, also those that are being created, are not published yet, or are being closed.
class SharedCatalogLiveTables
{
public:
    /// Before the table is started up: whoever stops all tables must not miss one that works already.
    void add(const StoragePtr & table);
    /// The table could not be started.
    void remove(const StoragePtr & table);
    std::vector<StoragePtr> getAll() const;

private:
    mutable std::mutex mutex;
    std::vector<std::weak_ptr<IStorage>> tables TSA_GUARDED_BY(mutex);
};

/// The catalog in Keeper as this server uses it. The tables of the catalog hold it: they need it as long as they live.
struct SharedCatalogConnection
{
    SharedCatalogSettings settings;
    std::shared_ptr<const CatalogSession> session;
    std::shared_ptr<const CatalogStore> store;
    std::shared_ptr<CatalogReplica> replica;
    std::shared_ptr<SharedCatalogLiveTables> live_tables = std::make_shared<SharedCatalogLiveTables>();
#if CLICKHOUSE_CLOUD
    std::shared_ptr<CatalogReplicaVersionCache> query_version_cache = std::make_shared<CatalogReplicaVersionCache>();
#endif
    /// Known after startSharedCatalog.
    UUID catalog_uuid{};
};
using SharedCatalogConnectionPtr = std::shared_ptr<const SharedCatalogConnection>;

}
