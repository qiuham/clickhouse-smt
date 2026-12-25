#pragma once

#include <Common/ZooKeeper/ZooKeeper.h>

#include <boost/noncopyable.hpp>

#include <optional>


namespace zkutil
{

/// A CheckStat request that compares only the given fields (-1: not compared).
Coordination::RequestPtr makeCheckInstanceRequest(const String & path, int64_t czxid, int32_t version = -1, int64_t ephemeral_owner = -1);

/// An ephemeral node that this session created, known as the instance (czxid, owner) it was created as.
///
/// EphemeralNodeHolder removes its node by path. That is wrong for a lock that a multi may have removed already: somebody else may
/// have taken it since. This guard removes only its own instance, and it holds the session, not a reference to it.
class EphemeralNodeGuard : private boost::noncopyable
{
public:
    /// The node must have been created by this session. `czxid` is of this instance.
    EphemeralNodeGuard(ZooKeeperPtr zookeeper_, String path_, int64_t czxid_);
    ~EphemeralNodeGuard();

    /// The requests that create the node, for a multi of the caller. The second one sets the node just to get its Stat: the instance
    /// comes with the answer that says that the node was created. A separate read could fail, and then the session would own a node that
    /// nobody knows about and nobody removes.
    static void addCreateRequests(Coordination::Requests & ops, const String & path);
    /// The czxid of the node, from the successful responses to these requests; `create_idx` is the index of the first of them.
    static int64_t getCreatedCzxid(const Coordination::Responses & responses, size_t create_idx);

    /// Creates the node. Returns its czxid, or nullopt if it was not created, with the reason in `code` (ZNODEEXISTS, ZNONODE). Other
    /// errors are thrown; if the answer was lost, the session is lost too, and the node goes away with it.
    static std::optional<int64_t> tryCreateNode(const ZooKeeperPtr & zookeeper, const String & path, Coordination::Error & code);

    const String & getPath() const { return path; }
    const ZooKeeperPtr & getZooKeeper() const { return zookeeper; }
    int64_t getCzxid() const { return czxid; }
    int64_t getOwner() const { return owner; }

    /// Fails a multi unless the node is still this instance.
    Coordination::RequestPtr makeCheckRequest() const;

    /// Removes the node if it is still this instance, with a few attempts. Returns true if there is nothing left to do: it was removed, it
    /// is not this instance any more, or the session is over and takes it away. Returns false if the node may still be there: the
    /// guard keeps it, release() can be called again, and the destructor tries once more. Never removes by path, never throws.
    bool release() noexcept;
    /// The node is (or may be) removed by somebody else's request from now on: the destructor does nothing.
    void detach() noexcept { attached = false; }

private:
    const ZooKeeperPtr zookeeper;
    const String path;
    const int64_t czxid;
    const int64_t owner;
    bool attached = true;
};

}
