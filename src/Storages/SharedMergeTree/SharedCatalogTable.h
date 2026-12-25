#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeInstance.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/types.h>

#include <memory>
#include <optional>
#include <string_view>


namespace DB
{

/// What a table of a Shared database needs from its catalog (G23 design 2.2, 4.7). The table does not know how the catalog keeps its records,
/// and a table of another database has none of this.
class ISharedCatalogTable
{
public:
    virtual ~ISharedCatalogTable() = default;

    /// Where the table is. nullopt: it is being created now, and its root does not exist yet.
    virtual std::optional<SharedMergeTreeInstance> getInstance() const = 0;
    /// `catalog_owner` of the table with this instance.
    virtual SharedMergeTreeCatalogOwner makeOwner(const SharedMergeTreeInstance & instance) const = 0;
    /// Creates the root by the requests together with the record of `instance`, whose czxid is not known yet. Never joins an existing root.
    /// Returns the czxid of the root.
    virtual int64_t createRoot(const SharedMergeTreeInstance & instance, const Coordination::Requests & create_root) = 0;

    /// Whether this server is the one that may use its replica name now.
    virtual bool ownsReplicaName() const = 0;
    /// The checks that are in every multi that creates nodes of the replica: this server owns the name, and the table is still in the
    /// catalog, so a late request cannot bring back anything of a table that is removed. Throws if one of the two is not so already.
    virtual void addRegistrationChecks(const zkutil::ZooKeeperPtr & zookeeper, Coordination::Requests & ops) const = 0;

    /// Whether queries can see the table: only then its database can be found by name.
    virtual bool isPublished() const = 0;
};
using SharedCatalogTablePtr = std::shared_ptr<ISharedCatalogTable>;

/// What to do with the node of the replica (G23 design 4.7).
enum class SharedCatalogReplicaAction : UInt8
{
    Register,          /// It does not exist.
    Activate,          /// It was registered by this server.
    TakeOver,          /// It was registered by a server that had this name before.
    WaitForPrevious,   /// The same, but the session of that server is still there.
    Refuse,            /// Another server has the name now, or the replica is of another table.
};

/// `creator_info` is of the replica, nullopt if there is no replica.
inline SharedCatalogReplicaAction decideOnSharedCatalogReplica(
    bool owns_replica_name, const std::optional<String> & creator_info, bool is_active, std::string_view table_uuid, std::string_view server_uuid)
{
    if (!owns_replica_name)
        return SharedCatalogReplicaAction::Refuse;
    if (!creator_info)
        return SharedCatalogReplicaAction::Register;
    const String prefix = String(table_uuid) + "|";
    if (!creator_info->starts_with(prefix))
        return SharedCatalogReplicaAction::Refuse;
    if (std::string_view(*creator_info).substr(prefix.size()) == server_uuid)
        return SharedCatalogReplicaAction::Activate;
    return is_active ? SharedCatalogReplicaAction::WaitForPrevious : SharedCatalogReplicaAction::TakeOver;
}

}
