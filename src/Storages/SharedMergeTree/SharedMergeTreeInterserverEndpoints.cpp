#include <Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.h>

#include <utility>

#include <Storages/StorageSharedMergeTree.h>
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
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/getKeeperMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityAdaptive.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityConstant.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/MergeTree/PrimaryIndexCache.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/KeyDescription.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <Compression/ICompressionCodec.h>
#include <Formats/FormatSettings.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <algorithm>
#include <filesystem>
#include <limits>
#include <set>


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
/// All records of a leader snapshot together (the limits of the partitions and of the records of one partition multiply). Over it the
/// asker reads Keeper itself.
constexpr size_t MAX_LEADER_SNAPSHOT_RECORDS = 10000000;
/// The memory reserved for a list before any item of it has arrived.
constexpr size_t MAX_ENDPOINT_RESERVE = 1000;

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
/// The format of the request and the answer ([inferred]); a replica that does not know it refuses, and the asker blocks.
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
constexpr auto MERGE_ASSIGNMENT_PROTOCOL_VERSION = "2";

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
    out << "postponed: " << request.postponed.size() << "\n";
    for (const auto & postponed : request.postponed)
        out << escape << postponed.result_name << "\t" << postponed.remaining_ms << "\n";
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
    size_t postponed_count = 0;
    in >> "postponed: " >> postponed_count >> "\n";
    if (postponed_count > MAX_ENDPOINT_ITEMS)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many postponed merges in the merge assignment request: {}", postponed_count);
    request.postponed.resize(postponed_count);
    for (auto & postponed : request.postponed)
        in >> escape >> postponed.result_name >> "\t" >> postponed.remaining_ms >> "\n";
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
    /// The same check as for a command of this replica.
    std::map<String, int64_t> targets;
    for (const auto & question : questions)
        targets[question.partition_id] = question.parts_mzxid;
    auto is_ready = [&]
    {
        if (!storage.arePartsLoadedOnce())
            return false;
        if (targets.empty())
            return storage.parts_updater.getAppliedViewZxid() >= target_view_zxid;
        return storage.parts_updater.areApplied(target_view_zxid, targets);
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
constexpr auto PART_FETCH_PROTOCOL_VERSION = "3";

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
    return DB::getKeeperMetadataStorage(storage.getSharedDisk());
}
}

namespace
{

bool partFetchChecksumMatches(const MergeTreeDataPartChecksum & checksum, const String & content)
{
    if (checksum.file_size != content.size() || checksum.is_compressed)
        return false;
    WriteBufferFromOwnString sink;
    HashingWriteBuffer hashing(sink);
    if (!content.empty())
        hashing.write(content.data(), content.size());
    /// Finalize before getHash(), like the writers that compute checksums: a WriteBuffer destructor asserts that it was
    /// finalized or cancelled.
    hashing.finalize();
    auto hash = hashing.getHash();
    return hash.low64 == checksum.file_hash.low64 && hash.high64 == checksum.file_hash.high64;
}

struct PartFetchMetadataGenerator
{
    const IMergeTreeDataPart & part;
    PartFetchGeneratedMetadata & generated;

    size_t total_bytes = 0;
    std::set<String> generated_files;

    bool reserveBudget(size_t bytes)
    {
        if (bytes > MAX_PART_FETCH_TOTAL_BYTES || total_bytes > MAX_PART_FETCH_TOTAL_BYTES - bytes)
            return false;
        total_bytes += bytes;
        return true;
    }

    bool addFile(String name, String content)
    {
        if (content.size() > MAX_PART_FETCH_FILE_BYTES || generated.files.size() >= MAX_PART_FETCH_FILES)
            return false;
        if (const auto it = part.checksums.files.find(name); it != part.checksums.files.end()
            && !partFetchChecksumMatches(it->second, content))
            return false;
        if (!reserveBudget(content.size()))
            return false;
        generated_files.insert(name);
        generated.files.push_back(PartFetchFile{.relative_path = std::move(name), .content = std::move(content)});
        return true;
    }

    bool generateCommonFiles()
    {
        const auto metadata_snapshot = part.getMetadataSnapshot();
        if (!metadata_snapshot)
            return false;

        if (part.uuid != UUIDHelpers::Nil)
        {
            WriteBufferFromOwnString out;
            writeUUIDText(part.uuid, out);
            if (!addFile("uuid.txt", out.str()))
                return false;
        }

        {
            WriteBufferFromOwnString out;
            part.getColumns().writeText(out);
            if (!addFile("columns.txt", out.str()))
                return false;
        }

        if (!part.getColumnsSubstreams().empty())
        {
            WriteBufferFromOwnString out;
            part.getColumnsSubstreams().writeText(out);
            if (!addFile("columns_substreams.txt", out.str()))
                return false;
        }

        {
            WriteBufferFromOwnString out;
            writeIntText(part.rows_count, out);
            if (!addFile("count.txt", out.str()))
                return false;
        }

        if (!part.storage.storesMetadataVersionInPartAttributes())
        {
            WriteBufferFromOwnString out;
            writeIntText(part.getMetadataVersion(), out);
            if (!addFile("metadata_version.txt", out.str()))
                return false;
        }

        if (part.getSerializationInfos().needsPersistence())
        {
            WriteBufferFromOwnString out;
            part.getSerializationInfos().writeJSON(out);
            if (!addFile("serialization.json", out.str()))
                return false;
        }

        if (!part.default_codec)
            return false;

        {
            WriteBufferFromOwnString out;
            writeText(part.default_codec->getFullCodecDesc()->formatWithSecretsOneLine(), out);
            if (!addFile("default_compression_codec.txt", out.str()))
                return false;
        }

        if (!part.invalidated_system_columns.empty())
        {
            WriteBufferFromOwnString out;
            IMergeTreeDataPart::writeInvalidatedSystemColumns(out, part.invalidated_system_columns);
            if (!addFile(IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, out.str()))
                return false;
        }

        if (!part.ttl_infos.empty())
        {
            WriteBufferFromOwnString out;
            part.ttl_infos.write(out);
            if (!addFile("ttl.txt", out.str()))
                return false;
        }

        return true;
    }

    bool generatePartition()
    {
        const auto metadata_snapshot = part.getMetadataSnapshot();
        if (part.storage.format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
            return true;
        if (!metadata_snapshot->hasPartitionKey())
            return true;
        const auto partition_key = MergeTreePartition::adjustPartitionKey(metadata_snapshot, part.storage.getContext());
        const auto & sample_block = partition_key.sample_block;
        if (sample_block.empty())
            return true;
        if (part.partition.value.size() != sample_block.columns())
            return false;
        WriteBufferFromOwnString out;
        for (size_t i = 0; i < sample_block.columns(); ++i)
        {
            const auto & column = sample_block.getByPosition(i);
            column.type->getDefaultSerialization()->serializeBinary(part.partition.value[i], out, {});
        }
        return addFile("partition.dat", out.str());
    }

    bool generateMinMax()
    {
        bool has_minmax_checksum = false;
        for (const auto & [file_name, _] : part.checksums.files)
        {
            if (file_name.starts_with("minmax_") && file_name.ends_with(".idx"))
            {
                has_minmax_checksum = true;
                break;
            }
        }
        if (!has_minmax_checksum)
            return true;

        const auto minmax = part.tryGetMinMaxIndex();
        if (!minmax || !minmax->initialized)
            return false;

        const auto metadata_snapshot = part.getMetadataSnapshot();
        const auto data_settings = part.storage.getSettings();
        const auto minmax_columns = MergeTreeData::getMinMaxColumns(*metadata_snapshot, data_settings);

        struct MinMaxFile
        {
            size_t index;
            DataTypePtr type;
        };
        std::map<String, MinMaxFile> files_by_name;
        size_t column_index = 0;
        for (const auto & column : minmax_columns)
        {
            /// Use the same resolution against `part.checksums` as MinMaxIndex::load(), so a part written with hashed
            /// minmax file names still maps to the name the receiver will look up (agy #2).
            String file_name = "minmax_"
                + IMergeTreeDataPart::MinMaxIndex::getFileColumnName(column.name, part.checksums)
                + ".idx";
            files_by_name.emplace(std::move(file_name), MinMaxFile{.index = column_index, .type = column.type});
            ++column_index;
        }

        for (const auto & [file_name, _] : part.checksums.files)
        {
            if (!file_name.starts_with("minmax_") || !file_name.ends_with(".idx"))
                continue;
            auto it = files_by_name.find(file_name);
            if (it == files_by_name.end())
                return false;
            const auto & file = it->second;
            if (file.index >= minmax->hyperrectangle.size())
                return false;
            if (!isNullableOrLowCardinalityNullable(file.type)
                && (minmax->hyperrectangle[file.index].left.isNull() || minmax->hyperrectangle[file.index].right.isNull()))
                return false;
            WriteBufferFromOwnString out;
            auto serialization = file.type->getDefaultSerialization();
            serialization->serializeBinary(minmax->hyperrectangle[file.index].left, out, {});
            serialization->serializeBinary(minmax->hyperrectangle[file.index].right, out, {});
            if (!addFile(file_name, out.str()))
                return false;
        }
        return true;
    }

    bool generateChecksums()
    {
        WriteBufferFromOwnString out;
        part.checksums.write(out);
        return addFile("checksums.txt", out.str());
    }

    bool generateStorageAndGranularity()
    {
        generated.storage_type = static_cast<uint8_t>(part.getDataPartStorage().getType().getValue());
        if (generated.storage_type == static_cast<uint8_t>(MergeTreeDataPartStorageType::Packed))
        {
#if CLICKHOUSE_CLOUD
            const auto * packed = dynamic_cast<const DataPartStorageOnDiskPacked *>(&part.getDataPartStorage());
            if (!packed)
                return false;
            WriteBufferFromOwnString out_aux;
            packed->serializeAuxiliaryInfo(out_aux);
            generated.auxiliary_info = out_aux.str();
            if (generated.auxiliary_info.empty() || !reserveBudget(generated.auxiliary_info.size()))
                return false;
#else
            return false;
#endif
        }
        else if (generated.storage_type == static_cast<uint8_t>(MergeTreeDataPartStorageType::Full))
        {
            generated.auxiliary_info.clear();
        }
        else
        {
            return false;
        }

        if (!part.index_granularity)
            return false;
        generated.index_granularity = encodePartFetchIndexGranularity(*part.index_granularity);
        if (generated.index_granularity.empty() || !reserveBudget(generated.index_granularity.size()))
            return false;
        return true;
    }

    bool generatePrimaryIndex()
    {
        const auto metadata_snapshot = part.getMetadataSnapshot();
        const auto & primary_key = metadata_snapshot->getPrimaryKey();
        const size_t key_size = primary_key.column_names.size();
        generated.primary_index_present = true;
        generated.primary_key = describePrimaryKeyForPartFetch(primary_key);
        generated.primary_index_columns = 0;
        generated.primary_index.clear();
        if (!reserveBudget(generated.primary_key.size()))
            return false;
        if (key_size == 0)
            return true;

        if (!part.index_granularity)
            return false;
        const size_t marks_count = part.index_granularity->getMarksCount();
        /// Nothing to send: the receiver makes the empty columns itself.
        if (marks_count == 0)
            return true;
        auto loaded_index = part.tryGetIndex();
        /// With `use_primary_key_cache` it is there (IMergeTreeDataPart::moveIndexToCache). Nothing is loaded for a request.
        if (!loaded_index)
            if (const auto index_cache = part.storage.getPrimaryIndexCache())
                loaded_index = index_cache->get(PrimaryIndexCache::hash(part.getSchemaDependentCacheKey(part.getRelativePathOfActivePart())));
        if (!loaded_index)
            return false;
        const size_t columns = loaded_index->size();
        if (columns > key_size || columns == 0)
            return false;
        for (size_t j = 0; j < columns; ++j)
            if (!(*loaded_index)[j] || (*loaded_index)[j]->size() != marks_count)
                return false;

        WriteBufferFromOwnString out_index;
        FormatSettings format_settings;
        for (size_t i = 0; i < marks_count; ++i)
        {
            for (size_t j = 0; j < columns; ++j)
                primary_key.data_types[j]->getDefaultSerialization()->serializeBinary(*(*loaded_index)[j], i, out_index, format_settings);
        }
        generated.primary_index = out_index.str();
        generated.primary_index_columns = static_cast<UInt32>(columns);
        if (generated.primary_index_columns != columns)
            return false;
        return reserveBudget(generated.primary_index.size());
    }

    bool run()
    {
        /// Projection parts have their own metadata and patch parts need source_parts.dat loaded before their metadata
        /// snapshot exists (openai #1): reject before getMetadataSnapshot() so the patch metadata path is never entered.
        if (part.hasProjection() || part.info.isPatch())
            return false;
        const auto metadata_snapshot = part.getMetadataSnapshot();
        if (!metadata_snapshot)
            return false;
        for (const auto & [file_name, _] : part.checksums.files)
        {
            if (file_name.empty() || file_name.contains('/') || file_name.contains('\\') || file_name.contains(".."))
                return false;
        }
        if (!generateCommonFiles())
            return false;
        if (!generatePartition())
            return false;
        if (!generateMinMax())
            return false;
        if (!generateStorageAndGranularity())
            return false;
        if (!generatePrimaryIndex())
            return false;
        if (!generateChecksums())
            return false;
        /// Every in-memory metadata file listed by the real checksums must have been generated. `primary.idx`/`primary.cidx`
        /// are represented by the structured primary index instead; any other omission means the part cannot be served
        /// completely from memory and the receiver must load it from the shared disk as a whole.
        for (const auto & [file_name, _] : part.checksums.files)
        {
            if (!isPartInMemoryDataFile(file_name))
                continue;
            if (file_name == "primary.idx" || file_name == "primary.cidx")
                continue;
            if (!generated_files.contains(file_name))
                return false;
        }
        return true;
    }
};

void writePartFetchSizedString(WriteBuffer & out, std::string_view name, const String & value)
{
    out << name << ": " << value.size() << "\n";
    if (!value.empty())
        out.write(value.data(), value.size());
}

PartFetchResponse readPartFetchResponseBody(ReadBuffer & in)
{
    PartFetchResponse response;
    UInt32 found = 0;
    UInt32 storage_type = 0;
    size_t files = 0;
    in >> "found: " >> found >> "\n"
        >> "source_generation: " >> response.source_generation >> "\n"
        >> "storage_type: " >> storage_type >> "\n"
        >> "files: " >> files >> "\n";
    if (files > MAX_PART_FETCH_FILES)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many files in a part fetch response: {}", files);
    if (storage_type > 255)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid storage type in a part fetch response: {}", storage_type);
    response.found = found != 0;
    response.storage_type = static_cast<uint8_t>(storage_type);
    response.files.reserve(files);
    size_t total_bytes = 0;
    for (size_t i = 0; i < files; ++i)
    {
        PartFetchFile file;
        size_t size = 0;
        in >> escape >> file.relative_path >> "\t" >> size >> "\n";
        if (file.relative_path.size() > 4096 || size > MAX_PART_FETCH_FILE_BYTES
            || total_bytes + size > MAX_PART_FETCH_TOTAL_BYTES)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many bytes in a part fetch response: {}", total_bytes + size);
        total_bytes += size;
        file.content.resize(size);
        if (size)
            in.readStrict(file.content.data(), size);
        response.files.push_back(std::move(file));
    }

    auto read_sized = [&](const char * name_prefix, String & target)
    {
        size_t size = 0;
        in >> name_prefix >> size >> "\n";
        if (size > MAX_PART_FETCH_TOTAL_BYTES || total_bytes > MAX_PART_FETCH_TOTAL_BYTES - size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many bytes in a part fetch response: {}", total_bytes + size);
        total_bytes += size;
        target.resize(size);
        if (size)
            in.readStrict(target.data(), size);
    };

    UInt32 primary_index_present = 0;
    in >> "primary_index_present: " >> primary_index_present >> "\n"
        >> "primary_index_columns: " >> response.primary_index_columns >> "\n";
    response.primary_index_present = primary_index_present != 0;
    read_sized("primary_key_size: ", response.primary_key);
    read_sized("primary_index_size: ", response.primary_index);
    read_sized("auxiliary_info_size: ", response.auxiliary_info);
    read_sized("index_granularity_size: ", response.index_granularity);
    return response;
}

void writePartFetchResponseBody(const PartFetchResponse & response, WriteBuffer & out)
{
    out << "found: " << (response.found ? 1 : 0) << "\n"
        << "source_generation: " << response.source_generation << "\n"
        << "storage_type: " << static_cast<UInt32>(response.storage_type) << "\n"
        << "files: " << response.files.size() << "\n";
    for (const auto & file : response.files)
    {
        out << escape << file.relative_path << "\t" << file.content.size() << "\n";
        if (!file.content.empty())
            out.write(file.content.data(), file.content.size());
    }
    out << "primary_index_present: " << (response.primary_index_present ? 1 : 0) << "\n"
        << "primary_index_columns: " << response.primary_index_columns << "\n";
    writePartFetchSizedString(out, "primary_key_size", response.primary_key);
    writePartFetchSizedString(out, "primary_index_size", response.primary_index);
    writePartFetchSizedString(out, "auxiliary_info_size", response.auxiliary_info);
    writePartFetchSizedString(out, "index_granularity_size", response.index_granularity);
}

}

String describePrimaryKeyForPartFetch(const KeyDescription & primary_key)
{
    WriteBufferFromOwnString out;
    for (size_t i = 0; i < primary_key.column_names.size(); ++i)
        out << escape << primary_key.column_names[i] << "\t" << escape << primary_key.data_types[i]->getName() << "\n";
    return out.str();
}

String encodePartFetchIndexGranularity(const MergeTreeIndexGranularity & granularity)
{
    const size_t marks_count = granularity.getMarksCount();
    if (marks_count > MAX_PART_FETCH_MARKS)
        return {};

    WriteBufferFromOwnString out;
    if (const auto constant = granularity.getConstantGranularity())
    {
        const size_t num_without_final = granularity.getMarksCountWithoutFinal();
        const bool has_final = granularity.hasFinalMark();
        if (num_without_final > marks_count || num_without_final + (has_final ? 1 : 0) != marks_count)
            return {};
        if (marks_count == 0)
        {
            writeBinaryLittleEndian(static_cast<UInt8>('A'), out);
            writeBinaryLittleEndian(static_cast<UInt64>(0), out);
            return out.str();
        }
        if (*constant == 0 && num_without_final > 0)
            return {};
        const size_t last_mark_rows = num_without_final ? granularity.getMarkRows(num_without_final - 1) : 0;
        if (num_without_final > 0 && last_mark_rows == 0)
            return {};
        if (num_without_final > 1
            && *constant > (std::numeric_limits<UInt64>::max() - last_mark_rows) / (num_without_final - 1))
            return {};
        if (num_without_final > 1
            && !std::in_range<size_t>(static_cast<UInt64>(*constant) * (num_without_final - 1) + last_mark_rows))
            return {};
        writeBinaryLittleEndian(static_cast<UInt8>('C'), out);
        writeBinaryLittleEndian(static_cast<UInt64>(*constant), out);
        writeBinaryLittleEndian(static_cast<UInt64>(num_without_final), out);
        writeBinaryLittleEndian(static_cast<UInt64>(has_final ? 1 : 0), out);
        writeBinaryLittleEndian(static_cast<UInt64>(last_mark_rows), out);
        return out.str();
    }

    writeBinaryLittleEndian(static_cast<UInt8>('A'), out);
    writeBinaryLittleEndian(static_cast<UInt64>(marks_count), out);
    for (size_t i = 0; i < marks_count; ++i)
        writeBinaryLittleEndian(static_cast<UInt64>(granularity.getMarkRows(i)), out);
    return out.str();
}

MergeTreeIndexGranularityPtr decodePartFetchIndexGranularity(const String & data)
{
    try
    {
        ReadBufferFromString in(data);
        UInt8 tag = 0;
        readBinaryLittleEndian(tag, in);
        if (tag == 'A')
        {
            UInt64 count = 0;
            readBinaryLittleEndian(count, in);
            if (count > MAX_PART_FETCH_MARKS || count > (data.size() - 9) / sizeof(UInt64))
                return nullptr;
            std::vector<size_t> partial_sums;
            partial_sums.reserve(static_cast<size_t>(count));
            size_t sum = 0;
            bool zero_seen = false;
            for (size_t i = 0; i < count; ++i)
            {
                UInt64 rows = 0;
                readBinaryLittleEndian(rows, in);
                if (rows > std::numeric_limits<size_t>::max() - sum)
                    return nullptr;
                /// Only trailing marks (the final mark) may have zero rows (openai #2).
                if (rows == 0)
                    zero_seen = true;
                else if (zero_seen)
                    return nullptr;
                sum += static_cast<size_t>(rows);
                partial_sums.push_back(sum);
            }
            if (!in.eof())
                return nullptr;
            return std::make_shared<MergeTreeIndexGranularityAdaptive>(partial_sums);
        }
        if (tag == 'C')
        {
            UInt64 constant = 0;
            UInt64 num_without_final = 0;
            UInt64 has_final = 0;
            UInt64 last_mark_rows = 0;
            readBinaryLittleEndian(constant, in);
            readBinaryLittleEndian(num_without_final, in);
            readBinaryLittleEndian(has_final, in);
            readBinaryLittleEndian(last_mark_rows, in);
            if (!in.eof() || has_final > 1 || num_without_final > MAX_PART_FETCH_MARKS)
                return nullptr;
            const UInt64 marks = num_without_final + has_final;
            if (marks == 0 || marks > MAX_PART_FETCH_MARKS)
                return nullptr;
            if (num_without_final > 0 && constant == 0)
                return nullptr;
            /// A data mark has rows. The last one can have more than `constant`: the writer adds a short rest of a block to it
            /// (MergeTreeIndexGranularityAdaptive::optimize keeps such a granularity as a constant one).
            if ((num_without_final == 0) != (last_mark_rows == 0))
                return nullptr;
            if (num_without_final > 1
                && constant > (std::numeric_limits<UInt64>::max() - last_mark_rows) / (num_without_final - 1))
                return nullptr;
            const UInt64 total_rows = num_without_final > 1
                ? constant * (num_without_final - 1) + last_mark_rows
                : last_mark_rows;
            if (!std::in_range<size_t>(total_rows))
                return nullptr;
            /// fixFromRowsCount computes rows_count + constant - 1: keep that addition from wrapping (agy #4).
            if (constant > std::numeric_limits<size_t>::max() - total_rows)
                return nullptr;
            return std::make_shared<MergeTreeIndexGranularityConstant>(
                static_cast<size_t>(constant),
                static_cast<size_t>(last_mark_rows),
                static_cast<size_t>(num_without_final),
                has_final != 0);
        }
    }
    catch (...)
    {
    }
    return nullptr;
}

bool generatePartFetchMetadataFromMemory(const IMergeTreeDataPart & part, PartFetchGeneratedMetadata & out)
{
    out = {};
    try
    {
        PartFetchMetadataGenerator generator{part, out, 0, {}};
        return generator.run();
    }
    catch (...)
    {
        out = {};
        return false;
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
    response.partitions.reserve(std::min(count, MAX_ENDPOINT_RESERVE));
    size_t total_records = 0;
    for (size_t i = 0; i < count; ++i)
    {
        VirtualPartsSnapshotPartition partition;
        size_t records = 0;
        *in >> escape >> partition.partition_id >> "\t";
        readStatFields(partition.stat, *in);
        *in >> "\t" >> records >> "\n";
        if (records > MAX_ENDPOINT_ITEMS)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many records in a leader snapshot partition: {}", records);
        total_records += records;
        if (total_records > MAX_LEADER_SNAPSHOT_RECORDS)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many records in a leader snapshot: {}", total_records);
        partition.records.reserve(std::min(records, MAX_ENDPOINT_RESERVE));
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
        && partRecordMatches(storage, request.partition_id, request.part_name, request.record_czxid, request.metadata_version))
    {
        const String part_path = fs::path(storage.getPartsRootOnDisk()) / request.part_name;
        /// The directory of the part has the czxid of its record: they are created by one multi. The view of the records can be ahead of
        /// the cache, which may still have the directory of a former part of the same name. The asker does not accept more bytes.
        found = metadata_storage->exportCacheSubtree(part_path, request.record_czxid, serialized) && serialized.size() <= MAX_PART_FETCH_TOTAL_BYTES;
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
    readStringBinary(serialized, *in, MAX_PART_FETCH_TOTAL_BYTES);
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

    /// Pure in-memory endpoint: the active part object is selected in memory, bound to the exact record instance by
    /// `partObjectMatchesRecord`, and every file/field is generated from the part's in-memory metadata (no Keeper and no
    /// shared-disk read). Any part that cannot be served completely returns found=0; the receiver then loads it from S3.
    PartFetchResponse response;
    response.source_generation = storage.replica_generation.load();
    if (!storage.isTableReadOnly()
        && request.expected_generation != 0
        && request.expected_generation == response.source_generation)
    {
        try
        {
            auto partition = storage.parts_updater.getVirtualPartition(request.partition_id);
            if (partition)
            {
                auto record_it = partition->records.find(request.part_name);
                if (record_it != partition->records.end() && record_it->second.stat.czxid == request.record_czxid)
                {
                    const auto parsed_record = StorageSharedMergeTree::PartRecord::parse(record_it->second.value);
                    if (parsed_record.metadata_version == request.metadata_version)
                    {
                        auto part = storage.getPartIfExists(request.part_name, {MergeTreeData::DataPartState::Active});
                        if (part
                            && storage.partObjectMatchesRecord(
                                part, request.partition_id, request.part_name, request.record_czxid, parsed_record))
                        {
                            PartFetchGeneratedMetadata generated;
                            if (generatePartFetchMetadataFromMemory(*part, generated))
                            {
                                response.found = true;
                                response.storage_type = generated.storage_type;
                                response.files = std::move(generated.files);
                                response.auxiliary_info = std::move(generated.auxiliary_info);
                                response.index_granularity = std::move(generated.index_granularity);
                                response.primary_index_present = generated.primary_index_present;
                                response.primary_key = std::move(generated.primary_key);
                                response.primary_index_columns = generated.primary_index_columns;
                                response.primary_index = std::move(generated.primary_index);
                            }
                        }
                    }
                }
            }
        }
        catch (...)
        {
            /// A partially generated response must never be sent; found=0 lets the receiver use the shared disk.
            response = PartFetchResponse{};
            response.source_generation = storage.replica_generation.load();
        }
    }

    writePartFetchResponseBody(response, out);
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
    return readPartFetchResponseBody(*in);
}

}
