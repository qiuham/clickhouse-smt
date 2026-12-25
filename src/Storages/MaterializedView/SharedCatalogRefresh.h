#pragma once

#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/types.h>

#include <functional>
#include <memory>


namespace DB
{

/// What the refresh task of a view in a Shared database needs from its catalog (G23 design 4.7, 5.9). The coordination root is the shared entity
/// of the view: the catalog knows where it is, creates it together with the record of the view, and removes it. A view of another database, and
/// a view that is refreshed by every server for itself, has none of this.
class ISharedCatalogRefresh
{
public:
    virtual ~ISharedCatalogRefresh() = default;

    virtual const String & getCoordinationPath() const = 0;
    /// The name of this server in the catalog, whatever its macros are.
    virtual const String & getReplicaName() const = 0;
    /// Whether this server is the one that may use its replica name now.
    virtual bool ownsReplicaName() const = 0;

    /// Registers this server in the root. The query that creates the view creates the root as well, with `root_data`, and never joins an
    /// existing one; everybody else only verifies that the root is the one of the record. `is_paused`: a new root is created with `paused`, so
    /// that no server refreshes the view before the RESTORE is complete.
    virtual void join(const String & root_data, bool is_paused) = 0;
};
using SharedCatalogRefreshPtr = std::shared_ptr<ISharedCatalogRefresh>;

/// The removal of a coordination root by whoever has the right to it (G23 design 5.9).
struct RefreshCoordinationRemoval
{
    zkutil::ZooKeeperPtr zookeeper;
    String coordination_path;
    /// Every request carries them: the right to remove, and that the root is the one that is meant.
    Coordination::Requests checks;
    /// What has to happen exactly when the root is removed.
    Coordination::Requests final_requests;
    std::function<bool()> is_cancelled;
    LoggerPtr log;
};
/// A server that has not noticed the DROP yet may still create nodes in the root, so whatever conflicts is listed again. Returns false if `checks`
/// or `final_requests` are not valid any more: nothing was removed after that. Keeper errors and a cancellation are thrown.
bool removeRefreshCoordination(const RefreshCoordinationRemoval & removal);

}
