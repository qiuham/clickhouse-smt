#pragma once

#include <Common/Exception.h>
#include <base/types.h>

#include <optional>

namespace DB
{

/** The CREATE of a table that mounts the parts of a lightweight snapshot, executed again by another replica of a Replicated database
  * (6c-2 design 3.1).
  *
  * An error of such a CREATE stops the DDL queue of the replica at this entry forever, even the DROP of the table behind it. So if the
  * snapshot cannot be mounted here, the replica gets a table that cannot be read or activated, and can be dropped.
  */

/// The mounted table exists in Keeper, but this server cannot mount its parts. Every other error of the creation is an ordinary one.
/// Except in a replay it is reported as any other exception, with its code and text.
class SnapshotMountUnavailable : public Exception
{
public:
    using Exception::Exception;
};

/// How the constructor of a replayed table ended. It is not stored: after a restart only what is in Keeper matters.
/// Broken: the pin or the disk is wrong. Malformed: `snapshot_mount` cannot be parsed, so the table does not know what it mounts.
enum class ReplayConstructionState : UInt8
{
    None,                     /// Not a failed replay.
    BrokenWithOwnReplica,     /// An earlier replay registered the replica: DROP removes it from Keeper, as always.
    BrokenWithoutReplica,     /// Nothing of this replica is in Keeper: DROP removes only the local table.
    MalformedWithOwnReplica,  /// DROP cannot finish until `snapshot_mount` is repaired or the replica is removed by hand.
    MalformedWithoutReplica,
};

/// `creator_info`: the node of the replica in Keeper, nullopt if there is none. `own_creator_info`: what this server writes there.
inline ReplayConstructionState computeReplayConstructionState(
    bool mount_source_is_known, const std::optional<String> & creator_info, const String & own_creator_info)
{
    if (creator_info == own_creator_info)
        return mount_source_is_known ? ReplayConstructionState::BrokenWithOwnReplica : ReplayConstructionState::MalformedWithOwnReplica;
    return mount_source_is_known ? ReplayConstructionState::BrokenWithoutReplica : ReplayConstructionState::MalformedWithoutReplica;
}

}
