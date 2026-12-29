#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogPublished.h>
#include <Interpreters/SharedCatalog/SharedCatalogState.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#include <Interpreters/StorageID.h>
#include <Common/SharedMutex.h>

#include <optional>
#include <shared_mutex>


/// Only for the files that implement SharedDatabaseCatalog.
namespace DB
{

struct SharedDatabaseCatalog::Published
{
    std::shared_lock<SharedMutex> lock;
    SharedCatalogSnapshotPtr snapshot;
    /// All objects of the catalog at the same version, also the ones that are not visible.
    CatalogTargetStatePtr state;
};

struct SharedDatabaseCatalog::RenamedTables
{
    StorageID from;
    StorageID to;
    bool is_exchange = false;
    bool is_dictionary = false;
    bool if_exists = false;
    /// For CREATE OR REPLACE: EXCHANGE if there is a table `to`.
    bool rename_if_cannot_exchange = false;
    /// The table `to` that the caller has checked, Nil: none. Another one is not touched.
    std::optional<UUID> replaced_uuid = std::nullopt;
};

/// What a server that waits for a restored object sees. By the UUID: an object with the same name may be another one.
enum class SharedDatabaseCatalog::RestoredObjectState : UInt8
{
    Restored,
    NameIsTaken,
    Absent,
};

/// Of what is published now. Throws ABORTED if the server is starting or shutting down.
SharedCatalogSnapshotPtr getPublishedSharedCatalogSnapshot();

}
