#pragma once

#include <Backups/SnapshotCommon.h>
#include <Common/Logger_fwd.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <functional>

namespace DB
{

/** One attempt to protect the parts of a table that is going to mount them (6c design 5.2): the guard, an ephemeral node of one Keeper
  * session, and the holders of all the parts. The multi that creates the table checks the guard and replaces it with the pin, so the
  * holders have an owner at every moment, and a table never exists without all its holders.
  *
  * Every batch of holders checks the lock of the snapshot of each part, so a part whose lock is gone (and maybe the part with it) is
  * never taken for a protected one; and it checks the guard, so nothing of this attempt can be written after the guard is gone.
  *
  * Unless release() was called, the destructor removes the guard, then the holders. What it cannot remove is left to
  * SnapshotDeadLockReclaimer.
  */
class SnapshotMountHolders
{
public:
    /// `get_live_zookeeper` returns a session that is not lost: the cleanup must work after the loss of `zookeeper_`.
    SnapshotMountHolders(
        zkutil::ZooKeeperPtr zookeeper_, std::function<zkutil::ZooKeeperPtr()> get_live_zookeeper_, SnapshotMountHolder mount_,
        String source_table_uuid_, int64_t committed_czxid_, LoggerPtr log_);
    ~SnapshotMountHolders();

    SnapshotMountHolders(const SnapshotMountHolders &) = delete;
    SnapshotMountHolders & operator=(const SnapshotMountHolders &) = delete;

    /// Creates the guard and the holders of all the parts. A lost session is a hardware error of Keeper: this attempt is void then.
    void create(const Strings & part_names, const std::function<void()> & check_cancelled);

    /// The checks every multi of this attempt begins with: the commit point is the same, then the guard is ours.
    static constexpr size_t COMMITTED_CHECK_INDEX = 0;
    static constexpr size_t GUARD_CHECK_INDEX = 1;
    void addChecks(Coordination::Requests & ops) const;
    void addRemoveGuardRequest(Coordination::Requests & ops) const;

    /// The commit point is not the one this attempt began with.
    [[noreturn]] void throwSnapshotIsGone() const;
    /// The guard is not there: as after the loss of the session.
    [[noreturn]] void throwGuardIsLost() const;

    /// Removes the guard: after that no late request of this attempt can be applied. Returns whether the guard was there.
    bool removeGuard(const zkutil::ZooKeeperPtr & live_zookeeper) const;

    /// The table exists and owns the holders now, or it is not known whether it does: nothing is removed here.
    void release() { released = true; }

private:
    void createHolders(const Strings & part_names, const std::function<void()> & check_cancelled);

    const zkutil::ZooKeeperPtr zookeeper;
    const std::function<zkutil::ZooKeeperPtr()> get_live_zookeeper;
    const SnapshotMountHolder mount;
    const String source_table_uuid;
    const int64_t committed_czxid;
    const LoggerPtr log;
    const String committed_path;
    const String guard_path;
    bool released = false;
};

}
