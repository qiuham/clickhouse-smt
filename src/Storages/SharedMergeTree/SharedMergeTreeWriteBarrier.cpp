#include <Storages/SharedMergeTree/SharedMergeTreeWriteBarrier.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/KeeperException.h>

#include <exception>
#include <filesystem>

namespace fs = std::filesystem;


namespace DB
{

namespace FailPoints
{
    extern const char smt_write_barrier_pause_before_send[];
}

namespace ErrorCodes
{
    extern const int TABLE_IS_DROPPED;
}

void SharedMergeTreeWriteBarrier::addTo(Coordination::Requests & ops) const
{
    ops.emplace_back(StorageSharedMergeTree::makeCheckStatRequest(table_path, -1, table_czxid));
    ops.emplace_back(zkutil::makeCheckRequest(fs::path(table_path) / "dropped", -1, /*not_exists=*/ true));
}

void SharedMergeTreeWriteBarrier::throwDropped(Coordination::Error code) const
{
    throw Exception(ErrorCodes::TABLE_IS_DROPPED,
        "Table {} ({} in Keeper) is dropped or is being dropped ({}): nothing was written", table_name, table_path, code);
}

void throwIfBarrierRefused(
    std::span<const SharedMergeTreeWriteBarrier> barriers, size_t begin, size_t failed_op, Coordination::Error code)
{
    if (failed_op < begin)
        return;
    const size_t index = (failed_op - begin) / SharedMergeTreeWriteBarrier::REQUESTS;
    if (index < barriers.size())
        barriers[index].throwDropped(code);
}

namespace
{

template <typename KeeperPtr>
Coordination::Error tryFencedMultiImpl(
    const KeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const Coordination::Requests & ops,
    Coordination::Responses & responses, bool check_session_valid)
{
    Coordination::Requests fenced = ops;
    barrier.addTo(fenced);
    FailPointInjection::pauseFailPoint(FailPoints::smt_write_barrier_pause_before_send);
    const auto code = zookeeper->tryMulti(fenced, responses, check_session_valid);
    if (Coordination::isUserError(code) && !responses.empty())
        throwIfBarrierRefused({&barrier, 1}, ops.size(), zkutil::getFailedOpIndex(code, responses), code);
    if (responses.size() > ops.size())
        responses.resize(ops.size());
    return code;
}

template <typename KeeperPtr>
void fencedCreateIfNotExistsImpl(
    const KeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data)
{
    Coordination::Responses responses;
    const auto code = tryFencedMultiImpl(
        zookeeper, barrier, {zkutil::makeCreateRequest(path, data, zkutil::CreateMode::Persistent)}, responses, /*check_session_valid=*/ false);
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
        throw zkutil::KeeperException::fromPath(code, path);
}

}

Coordination::Error tryFencedMulti(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const Coordination::Requests & ops,
    Coordination::Responses & responses, bool check_session_valid)
{
    return tryFencedMultiImpl(zookeeper, barrier, ops, responses, check_session_valid);
}

Coordination::Error tryFencedMulti(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const Coordination::Requests & ops,
    Coordination::Responses & responses, bool check_session_valid)
{
    return tryFencedMultiImpl(zookeeper, barrier, ops, responses, check_session_valid);
}

void fencedMulti(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const Coordination::Requests & ops,
    bool check_session_valid)
{
    Coordination::Responses responses;
    const auto code = tryFencedMultiImpl(zookeeper, barrier, ops, responses, check_session_valid);
    zkutil::KeeperMultiException::check(code, ops, responses);
}

Coordination::Error tryFencedCreate(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data,
    int32_t mode, String * path_created)
{
    Coordination::Responses responses;
    const auto code = tryFencedMultiImpl(
        zookeeper, barrier, {zkutil::makeCreateRequest(path, data, mode)}, responses, /*check_session_valid=*/ false);
    if (code == Coordination::Error::ZOK && path_created)
        *path_created = dynamic_cast<const Coordination::CreateResponse &>(*responses.at(0)).path_created;
    return code;
}

String fencedCreate(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data, int32_t mode)
{
    String path_created;
    const auto code = tryFencedCreate(zookeeper, barrier, path, data, mode, &path_created);
    if (code != Coordination::Error::ZOK)
        throw zkutil::KeeperException::fromPath(code, path);
    return path_created;
}

void fencedCreateIfNotExists(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data)
{
    fencedCreateIfNotExistsImpl(zookeeper, barrier, path, data);
}

void fencedCreateIfNotExists(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data)
{
    fencedCreateIfNotExistsImpl(zookeeper, barrier, path, data);
}

Coordination::Error tryFencedSet(
    const zkutil::ZooKeeperPtr & zookeeper, const SharedMergeTreeWriteBarrier & barrier, const String & path, const String & data,
    int32_t version, Coordination::Stat * stat)
{
    Coordination::Responses responses;
    const auto code = tryFencedMultiImpl(
        zookeeper, barrier, {zkutil::makeSetRequest(path, data, version)}, responses, /*check_session_valid=*/ false);
    if (code == Coordination::Error::ZOK && stat)
        *stat = dynamic_cast<const Coordination::SetResponse &>(*responses.at(0)).stat;
    return code;
}

bool isTableDroppedException()
{
    /// Not by `throw;`, see logCurrentExceptionNoThrow in MetadataStorageFromKeeper.cpp.
    const std::exception_ptr exception = std::current_exception();
    if (!exception)
        return false;
    try
    {
        std::rethrow_exception(exception);
    }
    catch (const Exception & e)
    {
        return e.code() == ErrorCodes::TABLE_IS_DROPPED;
    }
    catch (...) // Ok: another exception
    {
        return false;
    }
}

}
