#pragma once

#include <Interpreters/Context_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <vector>


namespace DB
{

/// The nodes of `paths`, in their order, read by requests of at most `keeper_multiread_batch_size` paths (server setting; 0:
/// one request). As ZooKeeper::tryGet: the caller looks at the error of every response.
std::vector<Coordination::GetResponse> tryGetInBatches(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths, const ContextPtr & context);
std::vector<Coordination::GetResponse> tryGetInBatches(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const Strings & paths, const ContextPtr & context);

}
