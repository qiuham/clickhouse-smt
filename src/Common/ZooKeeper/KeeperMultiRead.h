#pragma once

#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <vector>


namespace DB
{

/// The number of paths per multi-read request: the server setting `keeper_multiread_batch_size` (0: no batches), and not more than
/// half of the request size limit of this client (`max_request_size`), with `path_bytes` per path. At least 1.
size_t multiReadBatch(const zkutil::ZooKeeper & zookeeper, size_t total, size_t path_bytes);

/// The same for these paths, with the longest one as the estimate. 0 when `paths` is empty.
size_t multiReadBatch(const zkutil::ZooKeeper & zookeeper, const Strings & paths);

/// The nodes of `paths`, in their order, read by requests of at most `multiReadBatch` paths. As ZooKeeper::tryGet: the caller
/// looks at the error of every response. The wrapper with fault injection has no session after an injected loss: one request
/// then, which reports the loss.
std::vector<Coordination::GetResponse> tryGetInBatches(const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths);
std::vector<Coordination::GetResponse> tryGetInBatches(const ZooKeeperWithFaultInjectionPtr & zookeeper, const Strings & paths);

/// As tryGetInBatches, for the stats only.
std::vector<Coordination::ExistsResponse> existsInBatches(const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths);

}
