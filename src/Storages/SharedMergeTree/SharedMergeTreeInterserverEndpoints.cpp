#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>

#include <Storages/StorageSharedMergeTree.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterserverCredentials.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/WriteHelpers.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPRequest.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.h>
#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <IO/ReadBufferFromFileBase.h>
#include <filesystem>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeOutdatedPartsHTTPRequest;
    extern const Event SharedMergeTreeOutdatedPartsHTTPResponse;
}

namespace DB
{

namespace FailPoints
{
    extern const char smt_outdated_parts_exception_response[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_interserver_http_connection_timeout_ms;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_interserver_http_timeout_ms;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int FAULT_INJECTED;
    extern const int INCORRECT_DATA;
}

/// The upper bound of every deserialized list of an interserver request (agy D1): a malformed or hostile peer must not make
/// this server allocate an unbounded vector.
constexpr size_t MAX_ENDPOINT_ITEMS = 100000;

/// The common construction of an interserver HTTP POST (agy D1): the URI with the endpoint id and protocol version, the
/// `shared_merge_tree_interserver_http_*` timeouts, the interserver credentials and the HTTP client, as DataPartsExchange
/// does. Returns the response body.
static ReadBufferPtr postInterserverRequest(
    const StorageSharedMergeTree & storage,
    const String & endpoint_id,
    const ReplicatedMergeTreeAddress & address,
    const String & protocol_version,
    const String & request)
{
    const auto settings = storage.getSettings();
    const auto context = storage.getContext();

    Poco::URI uri;
    uri.setScheme(address.scheme);
    uri.setHost(address.host);
    uri.setPort(address.replication_port);
    uri.setQueryParameters({{"endpoint", endpoint_id}, {"protocol_version", protocol_version}, {"compress", "false"}});

    auto timeouts = ConnectionTimeouts()
        .withConnectionTimeout(Poco::Timespan((*settings)[MergeTreeSetting::shared_merge_tree_interserver_http_connection_timeout_ms] * 1000))
        .withSendTimeout(Poco::Timespan((*settings)[MergeTreeSetting::shared_merge_tree_interserver_http_timeout_ms] * 1000))
        .withReceiveTimeout(Poco::Timespan((*settings)[MergeTreeSetting::shared_merge_tree_interserver_http_timeout_ms] * 1000));

    Poco::Net::HTTPBasicCredentials credentials;
    if (auto interserver = context->getInterserverCredentials(); interserver && !interserver->getUser().empty())
    {
        credentials.setUsername(interserver->getUser());
        credentials.setPassword(interserver->getPassword());
    }

    ReadSettings read_settings = context->getReadSettings();
    read_settings.http_settings.max_tries = 1;
    return BuilderRWBufferFromHTTP(uri)
        .withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withBypassProxy(true)
        .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
        .withTimeouts(timeouts)
        .withSettings(read_settings)
        .withOutCallback([&request](std::ostream & os) { os << request; })
        .withDelayInit(false)
        .create(credentials);
}

namespace
{
/// The format of the request and the answer ([推断]); a replica that does not know it refuses, and the asker blocks.
constexpr auto PROTOCOL_VERSION = "1";
}

String SharedMergeTreeOutdatedPartsEndpoint::serializeQuestions(const std::vector<OutdatedPartQuestion> & questions)
{
    WriteBufferFromOwnString out;
    out << "parts: " << questions.size() << "\n";
    for (const auto & question : questions)
        out << escape << question.name << "\t" << escape << question.partition_id << "\t" << question.record_czxid << "\t"
            << question.moved_zxid << "\n";
    return out.str();
}

std::vector<OutdatedPartQuestion> SharedMergeTreeOutdatedPartsEndpoint::parseQuestions(ReadBuffer & in)
{
    size_t count = 0;
    in >> "parts: " >> count >> "\n";
    if (count > MAX_ENDPOINT_ITEMS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many questions about outdated parts: {}", count);
    std::vector<OutdatedPartQuestion> questions;
    for (size_t i = 0; i < count; ++i)
    {
        OutdatedPartQuestion question;
        in >> escape >> question.name >> "\t" >> escape >> question.partition_id >> "\t" >> question.record_czxid >> "\t"
           >> question.moved_zxid >> "\n";
        questions.push_back(std::move(question));
    }
    return questions;
}

void SharedMergeTreeOutdatedPartsEndpoint::processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse &)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeOutdatedPartsEndpoint::processQuery");
    if (blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    fiu_do_on(FailPoints::smt_outdated_parts_exception_response,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected exception in the answer about outdated parts");
    });
    if (params.get("protocol_version", "") != PROTOCOL_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown protocol version of the question about outdated parts");

    auto questions = parseQuestions(*body);
    out << "answers: " << questions.size() << "\n";
    for (const auto & question : questions)
        out << static_cast<UInt32>(storage.answerOutdatedPart(question)) << "\n";
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeOutdatedPartsHTTPResponse);
}

std::vector<OutdatedPartAnswer> SharedMergeTreeOutdatedPartsEndpoint::ask(
    const StorageSharedMergeTree & storage,
    const String & replica_path,
    const ReplicatedMergeTreeAddress & address,
    const std::vector<OutdatedPartQuestion> & questions)
{
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeOutdatedPartsHTTPRequest);
    auto in = postInterserverRequest(storage, getEndpointId(replica_path), address, PROTOCOL_VERSION, serializeQuestions(questions));

    size_t count = 0;
    *in >> "answers: " >> count >> "\n";
    if (count != questions.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Got {} answers about outdated parts for {} questions", count, questions.size());
    std::vector<OutdatedPartAnswer> answers;
    for (size_t i = 0; i < count; ++i)
    {
        UInt32 answer = 0;
        *in >> answer >> "\n";
        answers.push_back(answer <= static_cast<UInt32>(OutdatedPartAnswer::Unknown) ? static_cast<OutdatedPartAnswer>(answer) : OutdatedPartAnswer::Unknown);
    }
    return answers;
}

namespace
{
constexpr auto MERGE_ASSIGNMENT_PROTOCOL_VERSION = "1";

void writeNames(const Strings & names, WriteBuffer & out)
{
    out << names.size() << "\n";
    for (const auto & name : names)
        out << escape << name << "\n";
}

Strings readNames(ReadBuffer & in)
{
    size_t count = 0;
    in >> count >> "\n";
    if (count > MAX_ENDPOINT_ITEMS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many names in the merge assignment request: {}", count);
    Strings names(count);
    for (auto & name : names)
        in >> escape >> name >> "\n";
    return names;
}
}

void SharedMergeTreeMergeCoordinatorEndpoint::writeRequest(const MergeAssignmentRequest & request, WriteBuffer & out)
{
    out << "term: " << request.term << "\n"
        << "replica: " << escape << request.replica << "\n"
        << "generation: " << request.replica_generation << "\n"
        << "capacity: " << request.capacity << "\n"
        << "running: " << request.running << "\n"
        << "accepts: " << (request.accepts ? 1 : 0) << "\n"
        << "claimed: ";
    writeNames(request.claimed, out);
    out << "failed: ";
    writeNames(request.failed, out);
}

MergeAssignmentRequest SharedMergeTreeMergeCoordinatorEndpoint::readRequest(ReadBuffer & in)
{
    MergeAssignmentRequest request;
    UInt32 accepts = 0;
    in >> "term: " >> request.term >> "\n"
       >> "replica: " >> escape >> request.replica >> "\n"
       >> "generation: " >> request.replica_generation >> "\n"
       >> "capacity: " >> request.capacity >> "\n"
       >> "running: " >> request.running >> "\n"
       >> "accepts: " >> accepts >> "\n"
       >> "claimed: ";
    request.accepts = accepts != 0;
    request.claimed = readNames(in);
    in >> "failed: ";
    request.failed = readNames(in);
    return request;
}

void SharedMergeTreeMergeCoordinatorEndpoint::writeResponse(const MergeAssignmentResponse & response, WriteBuffer & out)
{
    out << "coordinator: " << (response.is_coordinator ? 1 : 0) << "\n"
        << "term: " << response.term << "\n"
        << "assignments: " << response.assignments.size() << "\n";
    for (const auto & assignment : response.assignments)
    {
        out << escape << assignment.result_name << "\t" << escape << assignment.partition_id << "\t"
            << static_cast<UInt32>(assignment.merge_type) << "\t" << (assignment.final ? 1 : 0) << "\t"
            << assignment.mutation_version << "\t" << assignment.alter_version << "\n";
        writeNames(assignment.sources, out);
        writeNames(assignment.patch_parts, out);
    }
}

MergeAssignmentResponse SharedMergeTreeMergeCoordinatorEndpoint::readResponse(ReadBuffer & in)
{
    MergeAssignmentResponse response;
    UInt32 is_coordinator = 0;
    size_t count = 0;
    in >> "coordinator: " >> is_coordinator >> "\n" >> "term: " >> response.term >> "\n" >> "assignments: " >> count >> "\n";
    if (count > MAX_ENDPOINT_ITEMS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many assignments in the merge assignment response: {}", count);
    response.is_coordinator = is_coordinator != 0;
    response.assignments.resize(count);
    for (auto & assignment : response.assignments)
    {
        UInt32 merge_type = 0;
        UInt32 final = 0;
        in >> escape >> assignment.result_name >> "\t" >> escape >> assignment.partition_id >> "\t" >> merge_type >> "\t" >> final >> "\t"
            >> assignment.mutation_version >> "\t" >> assignment.alter_version >> "\n";
        assignment.merge_type = static_cast<UInt8>(merge_type);
        assignment.final = final != 0;
        assignment.sources = readNames(in);
        assignment.patch_parts = readNames(in);
    }
    return response;
}

void SharedMergeTreeMergeCoordinatorEndpoint::processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse &)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMergeCoordinatorEndpoint::processQuery");
    if (blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    if (params.get("protocol_version", "") != MERGE_ASSIGNMENT_PROTOCOL_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown protocol version of the merge assignment request");
    auto request = readRequest(*body);
    writeResponse(storage.merge_coordinator.handleRequest(request), out);
}

MergeAssignmentResponse SharedMergeTreeMergeCoordinatorEndpoint::ask(
    const StorageSharedMergeTree & storage,
    const String & replica_path,
    const ReplicatedMergeTreeAddress & address,
    const MergeAssignmentRequest & request)
{
    WriteBufferFromOwnString request_buf;
    writeRequest(request, request_buf);
    auto in = postInterserverRequest(storage, getEndpointId(replica_path), address, MERGE_ASSIGNMENT_PROTOCOL_VERSION, request_buf.str());
    return readResponse(*in);
}

}

namespace DB
{

namespace
{
constexpr auto WAIT_FOR_PARTS_PROTOCOL_VERSION = "1";

/// The bounded long poll of the answering side (design 5.7): well below the interserver HTTP receive timeout.
constexpr UInt64 WAIT_FOR_PARTS_POLL_MS = 2500;
}

String SharedMergeTreeWaitForPartsEndpoint::serializeRequest(int64_t target_view_zxid, const std::vector<WaitForPartsQuestion> & questions)
{
    WriteBufferFromOwnString out;
    out << "view_zxid: " << target_view_zxid << "\n";
    out << "partitions: " << questions.size() << "\n";
    for (const auto & question : questions)
        out << escape << question.partition_id << "\t" << question.parts_mzxid << "\n";
    return out.str();
}

std::vector<WaitForPartsQuestion> SharedMergeTreeWaitForPartsEndpoint::parseQuestions(ReadBuffer & in)
{
    size_t count = 0;
    in >> "partitions: " >> count >> "\n";
    if (count > MAX_ENDPOINT_ITEMS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many partitions in the wait-for-parts request: {}", count);
    std::vector<WaitForPartsQuestion> questions;
    questions.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        WaitForPartsQuestion question;
        in >> escape >> question.partition_id >> "\t" >> question.parts_mzxid >> "\n";
        questions.push_back(std::move(question));
    }
    return questions;
}

void SharedMergeTreeWaitForPartsEndpoint::processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse &)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeWaitForPartsEndpoint::processQuery");
    if (blocker.isCancelled() || storage.isTableReadOnly())
        throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    if (params.get("protocol_version", "") != WAIT_FOR_PARTS_PROTOCOL_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown protocol version of the question about waiting for parts");

    int64_t target_view_zxid = 0;
    *body >> "view_zxid: " >> target_view_zxid >> "\n";
    auto questions = parseQuestions(*body);

    /// A bounded long poll: trigger the updater, then wait for every affected partition (or the table view when the request
    /// carries no partitions) to reach the targets (agy M3, openai M2). The shutdown is checked each iteration, so a shutdown
    /// never blocks the full poll time.
    auto is_ready = [&]
    {
        if (!storage.arePartsLoadedOnce())
            return false;
        if (questions.empty())
            return storage.parts_updater.getAppliedViewZxid() >= target_view_zxid;
        for (const auto & question : questions)
        {
            const auto state = storage.parts_updater.getAppliedState(question.partition_id);
            if (state.partition && state.partition->mzxid >= question.parts_mzxid)
                continue;   /// The partition applied the target or a successor.
            if (!state.incomplete && !state.partition && state.view_zxid >= target_view_zxid)
                continue;   /// The partition is gone and its deletion is applied.
            return false;
        }
        return true;
    };

    storage.parts_updater.trigger();
    Stopwatch watch;
    bool ready = false;
    while (watch.elapsedMilliseconds() < WAIT_FOR_PARTS_POLL_MS)
    {
        if (blocker.isCancelled() || storage.isTableReadOnly())
            break;
        if (is_ready())
        {
            ready = true;
            break;
        }
        sleepForMilliseconds(10);
    }
    out << (ready ? "READY" : "WAITING") << "\n";
}

bool SharedMergeTreeWaitForPartsEndpoint::ask(
    const StorageSharedMergeTree & storage,
    const String & replica_path,
    const ReplicatedMergeTreeAddress & address,
    int64_t target_view_zxid,
    const std::vector<WaitForPartsQuestion> & questions)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeWaitForPartsEndpoint::ask");
    auto in = postInterserverRequest(storage, getEndpointId(replica_path), address, WAIT_FOR_PARTS_PROTOCOL_VERSION, serializeRequest(target_view_zxid, questions));

    String answer;
    readString(answer, *in);
    if (answer != "READY" && answer != "WAITING")
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected answer about waiting for parts: {}", answer);
    return answer == "READY";
}



namespace
{
constexpr auto PARTS_UPDATE_LEADER_PROTOCOL_VERSION = "1";
constexpr auto METADATA_HINT_PROTOCOL_VERSION = "1";
constexpr auto PART_FETCH_PROTOCOL_VERSION = "1";
constexpr size_t MAX_PART_FETCH_FILE_BYTES = 16 * 1024 * 1024;
constexpr size_t MAX_PART_FETCH_TOTAL_BYTES = 64 * 1024 * 1024;
constexpr size_t MAX_PART_FETCH_FILES = 10000;

void writeStatFields(const Coordination::Stat & stat, WriteBuffer & out)
{
    out << stat.czxid << "\t" << stat.version << "\t" << stat.cversion << "\t" << stat.mzxid << "\t" << stat.pzxid;
}

void readStatFields(Coordination::Stat & stat, ReadBuffer & in)
{
    Int32 version = 0;
    Int32 cversion = 0;
    in >> stat.czxid >> "\t" >> version >> "\t" >> cversion >> "\t" >> stat.mzxid >> "\t" >> stat.pzxid;
    stat.version = version;
    stat.cversion = cversion;
}

bool replicaIsActive(StorageSharedMergeTree & storage, const String & replica_name)
{
    if (replica_name.empty())
        return false;
    /// Pure in-memory answer: only the cached replica set, never a Keeper read from an interserver endpoint (the cache is
    /// refreshed by its own watch-triggered task with the 200 ms throttle).
    auto snapshot = storage.replica_set.getCached();
    if (!snapshot)
        return false;
    for (const auto & replica : snapshot->replicas)
        if (replica.name == replica_name)
            return replica.active;
    return false;
}

bool partRecordMatches(
    StorageSharedMergeTree & storage, const String & partition_id, const String & part_name, int64_t record_czxid, Int32 metadata_version)
{
    /// Pure in-memory answer: the local view of the shared parts only (a miss is answered `found = 0`, no Keeper read).
    auto partition = storage.parts_updater.getVirtualPartition(partition_id);
    if (!partition)
        return false;
    auto it = partition->records.find(part_name);
    if (it == partition->records.end() || it->second.stat.czxid != record_czxid)
        return false;
    try
    {
        return StorageSharedMergeTree::PartRecord::parse(it->second.value).metadata_version == metadata_version;
    }
    catch (...)
    {
        return false;
    }
}

MetadataStorageFromKeeper * getKeeperMetadataStorage(const StorageSharedMergeTree & storage)
{
    auto disk = storage.getSharedDisk();
    if (!disk)
        return nullptr;
    return dynamic_cast<MetadataStorageFromKeeper *>(disk->getMetadataStorage().get());
}
}

void SharedMergeTreePartsUpdateLeaderEndpoint::processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse &)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreePartsUpdateLeaderEndpoint::processQuery");
    if (blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    if (params.get("protocol_version", "") != PARTS_UPDATE_LEADER_PROTOCOL_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown protocol version of a parts-update leader snapshot request");

    int64_t required_view_zxid = 0;
    String requester;
    *body >> "required_view_zxid: " >> required_view_zxid >> "\n" >> "requester: " >> escape >> requester >> "\n";

    auto zookeeper = storage.getZooKeeper();
    const auto generation = storage.parts_update_leader.getGeneration();
    if (!storage.parts_update_leader.verifySelfActive(zookeeper))
    {
        out << "ok: 0\n" << "generation_czxid: " << generation.czxid << "\n"
            << "generation_version: " << generation.version << "\n" << "replica_generation: " << storage.replica_generation.load() << "\n";
        return;
    }
    auto snapshot = storage.parts_update_leader.getSnapshot(zookeeper, required_view_zxid, /*wait_ms=*/ 300);
    if (!snapshot || snapshot->generation != generation || snapshot->replica_generation != storage.replica_generation.load())
    {
        out << "ok: 0\n" << "generation_czxid: " << generation.czxid << "\n"
            << "generation_version: " << generation.version << "\n" << "replica_generation: " << storage.replica_generation.load() << "\n";
        return;
    }
    out << "ok: 1\n"
        << "generation_czxid: " << snapshot->generation.czxid << "\n"
        << "generation_version: " << snapshot->generation.version << "\n"
        << "replica_generation: " << snapshot->replica_generation << "\n"
        << "complete: " << (snapshot->complete ? 1 : 0) << "\n"
        << "round_id: " << snapshot->round_id << "\n"
        << "listing_round: " << snapshot->listing_round << "\n"
        << "view_zxid: " << snapshot->view_zxid << "\n"
        << "alter_partition_version: " << snapshot->alter_partition_version << "\n"
        << "partitions: " << snapshot->partitions.size() << "\n";
    for (const auto & [partition_id, partition] : snapshot->partitions)
    {
        out << escape << partition_id << "\t";
        writeStatFields(partition.stat, out);
        out << "\t" << partition.records.size() << "\n";
        for (const auto & [name, record] : partition.records)
        {
            out << escape << name << "\t" << escape << record.value << "\t";
            writeStatFields(record.stat, out);
            out << "\n";
        }
    }
}

VirtualPartsSnapshotResponse SharedMergeTreePartsUpdateLeaderEndpoint::ask(
    const StorageSharedMergeTree & storage,
    const String & replica_path,
    const ReplicatedMergeTreeAddress & address,
    const String & requester_replica,
    int64_t required_view_zxid)
{
    WriteBufferFromOwnString request;
    request << "required_view_zxid: " << required_view_zxid << "\n" << "requester: " << escape << requester_replica << "\n";
    auto in = postInterserverRequest(
        storage, getEndpointId(replica_path), address, PARTS_UPDATE_LEADER_PROTOCOL_VERSION, request.str());

    VirtualPartsSnapshotResponse response;
    UInt32 ok = 0;
    *in >> "ok: " >> ok >> "\n"
        >> "generation_czxid: " >> response.leader_generation_czxid >> "\n"
        >> "generation_version: " >> response.leader_generation_version >> "\n"
        >> "replica_generation: " >> response.replica_generation >> "\n";
    response.ok = ok != 0;
    if (!response.ok)
        return response;
    UInt32 complete = 0;
    size_t count = 0;
    *in >> "complete: " >> complete >> "\n"
        >> "round_id: " >> response.round_id >> "\n"
        >> "listing_round: " >> response.listing_round >> "\n"
        >> "view_zxid: " >> response.view_zxid >> "\n"
        >> "alter_partition_version: " >> response.alter_partition_version >> "\n"
        >> "partitions: " >> count >> "\n";
    if (count > MAX_ENDPOINT_ITEMS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many partitions in a leader snapshot: {}", count);
    response.complete = complete != 0;
    response.partitions.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        VirtualPartsSnapshotPartition partition;
        size_t records = 0;
        *in >> escape >> partition.partition_id >> "\t";
        readStatFields(partition.stat, *in);
        *in >> "\t" >> records >> "\n";
        if (records > MAX_ENDPOINT_ITEMS)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many records in a leader snapshot partition: {}", records);
        partition.records.reserve(records);
        for (size_t j = 0; j < records; ++j)
        {
            String name;
            String value;
            Coordination::Stat record_stat;
            *in >> escape >> name >> "\t" >> escape >> value >> "\t";
            readStatFields(record_stat, *in);
            *in >> "\n";
            partition.records.emplace_back(std::move(name), std::make_pair(std::move(value), record_stat));
        }
        response.partitions.push_back(std::move(partition));
    }
    return response;
}

void SharedMergeTreeMetadataCacheHintEndpoint::processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse &)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMetadataCacheHintEndpoint::processQuery");
    if (blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    if (params.get("protocol_version", "") != METADATA_HINT_PROTOCOL_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown protocol version of a metadata cache hint request");

    MetadataCacheHintRequest request;
    *body >> "requester: " >> escape >> request.requester_replica >> "\n"
          >> "partition: " >> escape >> request.partition_id >> "\n"
          >> "part: " >> escape >> request.part_name >> "\n"
          >> "record_czxid: " >> request.record_czxid >> "\n"
          >> "metadata_version: " >> request.metadata_version >> "\n"
          >> "expected_generation: " >> request.expected_generation >> "\n";

    bool found = false;
    String serialized;
    auto * metadata_storage = getKeeperMetadataStorage(storage);
    const int64_t my_generation = storage.replica_generation.load();
    if (metadata_storage
        && !storage.isTableReadOnly()
        && request.expected_generation != 0
        && request.expected_generation == my_generation
        && replicaIsActive(storage, request.requester_replica)
        && partRecordMatches(storage, request.partition_id, request.part_name, request.record_czxid, request.metadata_version))
    {
        const String part_path = fs::path(storage.getSharedPathOnDisk()) / request.part_name;
        found = metadata_storage->exportCacheSubtree(part_path, serialized);
    }
    out << "found: " << (found ? 1 : 0) << "\n";
    if (found)
        writeStringBinary(serialized, out);
}

std::optional<String> SharedMergeTreeMetadataCacheHintEndpoint::ask(
    const StorageSharedMergeTree & storage,
    const String & replica_path,
    const ReplicatedMergeTreeAddress & address,
    const MetadataCacheHintRequest & request)
{
    WriteBufferFromOwnString body;
    body << "requester: " << escape << request.requester_replica << "\n"
         << "partition: " << escape << request.partition_id << "\n"
         << "part: " << escape << request.part_name << "\n"
         << "record_czxid: " << request.record_czxid << "\n"
         << "metadata_version: " << request.metadata_version << "\n"
         << "expected_generation: " << request.expected_generation << "\n";
    auto in = postInterserverRequest(storage, getEndpointId(replica_path), address, METADATA_HINT_PROTOCOL_VERSION, body.str());
    UInt32 found = 0;
    *in >> "found: " >> found >> "\n";
    if (!found)
        return std::nullopt;
    String serialized;
    readStringBinary(serialized, *in);
    return serialized;
}

void SharedMergeTreeDataPartsFetchEndpoint::processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse &)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeDataPartsFetchEndpoint::processQuery");
    if (blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    if (params.get("protocol_version", "") != PART_FETCH_PROTOCOL_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown protocol version of a part fetch request");

    PartFetchRequest request;
    *body >> "requester: " >> escape >> request.requester_replica >> "\n"
          >> "partition: " >> escape >> request.partition_id >> "\n"
          >> "part: " >> escape >> request.part_name >> "\n"
          >> "record_czxid: " >> request.record_czxid >> "\n"
          >> "metadata_version: " >> request.metadata_version >> "\n"
          >> "expected_generation: " >> request.expected_generation >> "\n";

    /// Pure in-memory endpoint: every check below is against the local virtual-part view and the cached replica set; a
    /// miss returns found=0 without any Keeper read. The small metadata/index file contents are sent raw; nothing is
    /// written into the receiver's metadata cache (its real Keeper metadata records stay untouched).
    PartFetchResponse response;
    response.source_generation = storage.replica_generation.load();
    auto * metadata_storage = getKeeperMetadataStorage(storage);
    if (metadata_storage
        && !storage.isTableReadOnly()
        && request.expected_generation != 0
        && request.expected_generation == response.source_generation
        && replicaIsActive(storage, request.requester_replica)
        && partRecordMatches(storage, request.partition_id, request.part_name, request.record_czxid, request.metadata_version))
    {
        const String part_path = fs::path(storage.getSharedPathOnDisk()) / request.part_name;
        String serialized;
        if (metadata_storage->exportCacheSubtree(part_path, serialized))
        {
            /// The files of the part, relative to its directory: of its `blobs.list` node, or the file nodes under it.
            Strings relative_paths;
            const bool blobs_list = metadata_storage->listCachedBlobsListFiles(part_path, relative_paths);
            MetadataStorageFromKeeperCache::Nodes nodes;
            MetadataStorageFromKeeperCache::Children children;
            try
            {
                if (!blobs_list)
                    MetadataStorageFromKeeperCache::deserializeDescription(serialized, nodes, children);
            }
            catch (...)
            {
                nodes.clear();
            }
            const String part_keeper_path = metadata_storage->keeperPath(part_path);
            auto disk = storage.getSharedDisk();
            auto read_settings = storage.getContext()->getReadSettings();
            size_t total_bytes = 0;
            if (!blobs_list)
            {
                for (const auto & [keeper_path, node] : nodes)
                {
                    if (keeper_path == part_keeper_path || !keeper_path.starts_with(part_keeper_path + "/"))
                        continue;
                    if (!node.data || node.data->empty())
                        continue;
                    relative_paths.push_back(keeper_path.substr(part_keeper_path.size() + 1));
                }
            }
            for (const auto & relative_path : relative_paths)
            {
                PartFetchFile file;
                file.relative_path = relative_path;
                /// In-memory metadata and index files only: the column data stays on S3 (design 5.4).
                auto is_data_file = [](const String & path)
                {
                    /// `data.packed` holds all the files of a Packed part, also the columns.
                    return fs::path(path).filename() == DataPartStorageOnDiskPacked::DATA_FILE_NAME || path.ends_with(".bin") || path.ends_with(".mrk") || path.ends_with(".mrk2") || path.ends_with(".mrk3")
                        || path.ends_with(".cmrk") || path.ends_with(".cmrk2") || path.ends_with(".cmrk3");
                };
                if (is_data_file(file.relative_path))
                    continue;
                const String disk_path = part_path + "/" + file.relative_path;
                size_t file_size = 0;
                /// Check the cached real record's size BEFORE reading anything; a miss or a huge file simply stays on S3.
                if (!metadata_storage->getCachedFileSize(disk_path, file_size))
                    continue;
                if (file_size > MAX_PART_FETCH_FILE_BYTES || total_bytes + file_size > MAX_PART_FETCH_TOTAL_BYTES
                    || response.files.size() >= MAX_PART_FETCH_FILES)
                    break;
                try
                {
                    auto buf = disk->readFile(disk_path, read_settings);
                    readStringUntilEOF(file.content, *buf);
                }
                catch (...)
                {
                    continue;
                }
                if (file.content.size() != file_size)
                    continue;
                total_bytes += file.content.size();
                response.files.push_back(std::move(file));
            }
            response.found = !response.files.empty();
        }
    }

    out << "found: " << (response.found ? 1 : 0) << "\n"
        << "source_generation: " << response.source_generation << "\n"
        << "files: " << response.files.size() << "\n";
    for (const auto & file : response.files)
    {
        out << escape << file.relative_path << "\t" << file.content.size() << "\n";
        out.write(file.content.data(), file.content.size());
    }
}

PartFetchResponse SharedMergeTreeDataPartsFetchEndpoint::ask(
    const StorageSharedMergeTree & storage,
    const String & replica_path,
    const ReplicatedMergeTreeAddress & address,
    const PartFetchRequest & request)
{
    WriteBufferFromOwnString body;
    body << "requester: " << escape << request.requester_replica << "\n"
         << "partition: " << escape << request.partition_id << "\n"
         << "part: " << escape << request.part_name << "\n"
         << "record_czxid: " << request.record_czxid << "\n"
         << "metadata_version: " << request.metadata_version << "\n"
         << "expected_generation: " << request.expected_generation << "\n";
    auto in = postInterserverRequest(storage, getEndpointId(replica_path), address, PART_FETCH_PROTOCOL_VERSION, body.str());
    PartFetchResponse response;
    UInt32 found = 0;
    size_t files = 0;
    *in >> "found: " >> found >> "\n" >> "source_generation: " >> response.source_generation >> "\n" >> "files: " >> files >> "\n";
    if (files > MAX_PART_FETCH_FILES)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many files in a part fetch response: {}", files);
    response.found = found != 0;
    response.files.reserve(files);
    size_t total_bytes = 0;
    for (size_t i = 0; i < files; ++i)
    {
        PartFetchFile file;
        size_t size = 0;
        *in >> escape >> file.relative_path >> "\t" >> size >> "\n";
        if (size > MAX_PART_FETCH_FILE_BYTES || total_bytes + size > MAX_PART_FETCH_TOTAL_BYTES)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many bytes in a part fetch response: {}", total_bytes + size);
        total_bytes += size;
        file.content.resize(size);
        if (size)
            in->readStrict(file.content.data(), size);
        response.files.push_back(std::move(file));
    }
    return response;
}

}
