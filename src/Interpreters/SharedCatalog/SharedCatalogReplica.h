#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <Common/Logger_fwd.h>

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string_view>
#include <vector>


namespace DB
{

/// `replicas/<name>/info`: how the other servers reach this one.
struct CatalogReplicaInfo
{
    String host;
    UInt16 port = 0;
    String replica_group;
    UUID server_uuid{};

    String serialize() const;
    static std::optional<CatalogReplicaInfo> tryParse(std::string_view data);
};

/// What a server has reached: the version it has applied, and the objects that are not as in this version, with the reasons
/// (G23 design 4.5). They are written together, so whoever waits for the server sees the version together with the exceptions.
struct CatalogReplicaProgress
{
    Int32 version = 0;
    /// Of what is published: it grows when something is published again at the same version, e.g. a failed object is there at last (4.5).
    /// Not written into Keeper.
    UInt64 generation = 0;
    /// The object is broken.
    std::map<UUID, String> failed;
    /// The object is not there yet.
    std::map<UUID, String> pending;
};

/// Whether `next` is what this server had before `last`. The same progress again is not: it is written after the session was lost (4.9).
bool isCatalogProgressOutdated(const CatalogReplicaProgress & last, const CatalogReplicaProgress & next);

enum class CatalogProgressWriteResult : UInt8
{
    Written,
    /// A newer progress is written already, nothing was changed. The version and the lists are written together, so an old writer can
    /// neither take the version back nor bring back an object that is repaired.
    Outdated,
    /// This server is not active any more, nothing was changed: a session that is lost must not write late.
    NotActive,
};

/// What a server has reached, as the others see it. All of it is of one moment.
struct CatalogReplicaStatus
{
    bool is_active = false;
    Int32 version = 0;
    /// About the objects that were asked for: why the first of them is broken there, and whether one of them is not there yet.
    std::optional<String> error;
    bool is_pending = false;
};
/// Of all registered servers.
std::map<String, CatalogReplicaStatus> readCatalogReplicaStatuses(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const std::vector<UUID> & uuids);

/// What to do if `active` exists (design 2.6).
enum class CatalogActiveNodeDecision : UInt8
{
    /// The lost session of this very server (maybe it was restarted): it surely goes away.
    Wait,
    /// Another server that is alive has the same name: do not start.
    Duplicate,
};
CatalogActiveNodeDecision decideOnCatalogActiveNode(
    std::string_view active_server_uuid, const UUID & server_uuid, UInt64 waited_ms, UInt64 session_timeout_ms);

/// The multi that registers a replica, begins from version 0 and forgets everything that the previous owner has written. If the node of the
/// replica exists, it is bound to the version that was read before the old lists, so a list that was changed meanwhile makes it fail: no old
/// entry can stay behind. `active` is created by the request `active_request`.
Coordination::Requests makeCatalogRegistrationRequests(
    const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const String & name, const CatalogReplicaInfo & info,
    size_t & active_request);

/// The groups that have a registered server, active or not.
struct CatalogReplicaGroups
{
    std::set<String> groups;
    /// Of the node `replicas`: every registration writes it, also the one of a server that was there already and has another group now. Its
    /// `cversion` does not say that.
    Int32 registrations_version = 0;
};
CatalogReplicaGroups readCatalogReplicaGroups(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths);
/// Fails a multi if any server has registered since `groups` were read.
Coordination::RequestPtr makeCatalogRegistrationsCheck(const CatalogPaths & paths, const CatalogReplicaGroups & groups);

/// The registration of this server under `replicas` (design 2.6). It never changes the global version of the catalog.
class CatalogReplica
{
public:
    CatalogReplica(std::shared_ptr<const CatalogSession> session_, String name_, CatalogReplicaInfo info_);

    /// Creates `active` and at the same moment begins from version 0 without exceptions, because the server has nothing applied yet.
    /// Waits for the session of a previous owner to expire; never removes its `active`. Throws REPLICA_ALREADY_EXISTS if another server
    /// uses the name, ABORTED if cancelled.
    void activate(const std::function<bool()> & is_cancelled);

    /// Whether `active` of this server is still there. If the session is lost, it is not; the other Keeper errors are thrown.
    bool isActive() const;

    /// Fails a multi unless this server is still the registered one in the same session.
    Coordination::RequestPtr makeActiveCheck() const;

    /// The clock of Keeper, in milliseconds: writes `active` again to look at it. Throws if this server is not registered any more.
    int64_t getKeeperTimeMs() const;

    /// The writes are serialized, and `progress` never goes back, also after a new registration. Keeper errors are thrown.
    CatalogProgressWriteResult writeProgress(const CatalogReplicaProgress & progress);

    const String & getName() const { return name; }

private:
    struct Registration
    {
        zkutil::ZooKeeperPtr zookeeper;
        int64_t active_czxid = 0;
        /// What is in Keeper now.
        CatalogReplicaProgress written;
    };

    std::optional<Registration> tryRegister(const zkutil::ZooKeeperPtr & zookeeper) const;
    bool isRegisteredNode(const zkutil::ZooKeeperPtr & zookeeper, const Coordination::Stat & stat) const;
    Coordination::RequestPtr makeActiveCheckUnlocked() const;

    const std::shared_ptr<const CatalogSession> session;
    const CatalogPaths & paths;
    const String name;
    const CatalogReplicaInfo info;
    const LoggerPtr log;

    mutable std::mutex mutex;
    std::optional<Registration> registration;
    /// The newest progress that was written by this process, in any session: a new registration begins from 0 only in Keeper.
    CatalogReplicaProgress newest;
};

/// Throws BAD_ARGUMENTS if it cannot be the name of a node.
void checkCatalogReplicaName(const String & name);

/// Forgets a server that is gone, for the tool: an inactive server is never removed by itself. Throws if it is active or unknown.
void removeCatalogReplica(const zkutil::ZooKeeperPtr & zookeeper, const CatalogPaths & paths, const String & name);

/// What a server does after its session with Keeper was lost, in this order (design 4.9). The parts that belong to the tables and to the
/// published state are given by their owner.
struct CatalogSessionRecovery
{
    std::function<void()> stop_tables;          /// The tables of the catalog become readonly.
    std::function<void()> renew_intentions;     /// CatalogStore::renewIntentionLock for everything that is being created.
    std::function<void()> fetch_state;          /// CatalogStateFetcher::fetchNow, which also sets the watch again.
    std::function<CatalogReplicaProgress()> get_progress;   /// Of what is published.
    std::function<void()> resume_tables;
};

/// Remembers that the recovery has begun until it is complete. The registration is only one of its steps: if a later one fails, the server is
/// registered already, but the rest has to be done all the same. For one thread.
class CatalogSessionWatch
{
public:
    /// Recovers if the session is lost, or if the last recovery has failed. An exception of `recover` is thrown further.
    void check(const std::function<bool()> & is_active, const std::function<void()> & recover)
    {
        if (!is_recovering && is_active())
            return;
        is_recovering = true;
        recover();
        is_recovering = false;
    }

private:
    bool is_recovering = false;
};

/// Throws if something fails: it has to be repeated from the beginning (CatalogSessionWatch), the tables stay stopped.
void recoverCatalogSession(
    const CatalogSession & session, CatalogReplica & replica, const CatalogSessionRecovery & recovery, const std::function<bool()> & is_cancelled);

}
