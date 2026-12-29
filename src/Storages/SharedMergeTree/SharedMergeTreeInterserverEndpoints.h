#pragma once

#include <Interpreters/InterserverIOHandler.h>
#include <Core/Types.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Common/ZooKeeper/IKeeper.h>

#include <map>
#include <optional>
#include <vector>


namespace DB
{

class StorageSharedMergeTree;
struct ReplicatedMergeTreeAddress;

/** The confirmation of outdated parts between replicas (design 6.2): the replica that handles a batch of `outdated_parts` asks
  * every active replica (itself directly) whether it may still read the parts.
  *
  * Only the timeouts (`shared_merge_tree_interserver_http_*`), the limit per request (`..._max_outdated_parts_to_process_at_once`)
  * and the events (`SharedMergeTreeOutdatedPartsHTTP{Request,Response}`) are official. The endpoint and its format are [inferred]:
  * the endpoint id is `SharedMergeTreeOutdatedParts:<replica path in Keeper>`, as DataPartsExchange names its endpoint by the
  * replica path (the local UUIDs of the table may differ between replicas); the address and the credentials are the
  * interserver ones of `replicas/<r>/host`.
  */
struct OutdatedPartQuestion
{
    String name;
    String partition_id;
    /// The czxid of the record of the part in `parts/<partition>` (the instance that was moved to `outdated_parts`).
    int64_t record_czxid = 0;
    /// The zxid at which the part left the set of parts: the czxid of its batch.
    int64_t moved_zxid = 0;
};

/// "Not used" only when this replica proves it: anything that cannot be decided blocks the removal (both review rounds).
enum class OutdatedPartAnswer : uint8_t
{
    InUse = 0,
    NotUsed = 1,
    Unknown = 2,
};

class SharedMergeTreeOutdatedPartsEndpoint final : public InterserverIOEndpoint
{
public:
    explicit SharedMergeTreeOutdatedPartsEndpoint(StorageSharedMergeTree & storage_) : storage(storage_) {}

    static String getEndpointId(const String & replica_path) { return "SharedMergeTreeOutdatedParts:" + replica_path; }
    String getId(const String & replica_path) const override { return getEndpointId(replica_path); }
    void processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;

    /// Asks the replica at `address`. Throws on any failure (the caller treats it as "unknown" for every part).
    static std::vector<OutdatedPartAnswer> ask(
        const StorageSharedMergeTree & storage,
        const String & replica_path,
        const ReplicatedMergeTreeAddress & address,
        const std::vector<OutdatedPartQuestion> & questions);

    static String serializeQuestions(const std::vector<OutdatedPartQuestion> & questions);
    static std::vector<OutdatedPartQuestion> parseQuestions(ReadBuffer & in);

private:
    StorageSharedMergeTree & storage;
};

/** Way B of the merges (design 5.5): a worker asks the merge coordinator for merges.
  *
  * Only the events (`CoordinatedMergesMergeAssignment{Request,Response}*`) and the timeouts of the worker
  * (`shared_merge_tree_merge_worker_*_timeout_ms`) are official. The endpoint and its format are [inferred], as the endpoint of
  * the outdated parts: `SharedMergeTreeMergeCoordinator:<replica path>`, the interserver address of `replicas/<r>/host`.
  * The term is the czxid of the election node of the coordinator: both sides check it; what decides is the claim in Keeper.
  */
struct MergeAssignment
{
    String result_name;
    String partition_id;
    Strings sources;
    UInt8 merge_type = 0;   /// MergeType.
    bool final = false;     /// MergeSelectorChoice::final.
    /// A part mutation (design 5.7): the mutation version of the result (0 for a merge) and the alter version it applies.
    Int64 mutation_version = 0;
    Int32 alter_version = -1;
    /// The patch parts a merge applies (apply_patches_on_merge, design 5.9), by name.
    std::vector<String> patch_parts;

    bool isMutation() const { return mutation_version != 0; }
};

struct MergeAssignmentRequest
{
    int64_t term = 0;
    String replica;
    int64_t replica_generation = 0;
    UInt64 capacity = 0;      /// The merges this replica may hold at once.
    UInt64 running = 0;       /// Claimed or executing now.
    bool accepts = false;     /// False while merges are stopped here or assignments are disabled.
    Strings claimed;          /// Results of the assignments of the previous answer.
    Strings failed;
    /// G09 (design 5.x): the assignments this replica refused because a source was merged here recently; `remaining_ms` is
    /// how long the replica postpones the merge (the coordinator records it per worker).
    struct PostponedAssignment
    {
        String result_name;
        UInt64 remaining_ms = 0;
    };
    std::vector<PostponedAssignment> postponed;
};

struct MergeAssignmentResponse
{
    bool is_coordinator = false;
    int64_t term = 0;
    std::vector<MergeAssignment> assignments;
};

class SharedMergeTreeMergeCoordinatorEndpoint final : public InterserverIOEndpoint
{
public:
    explicit SharedMergeTreeMergeCoordinatorEndpoint(StorageSharedMergeTree & storage_) : storage(storage_) {}

    static String getEndpointId(const String & replica_path) { return "SharedMergeTreeMergeCoordinator:" + replica_path; }
    String getId(const String & replica_path) const override { return getEndpointId(replica_path); }
    void processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;

    /// Asks the coordinator at `address`. Throws on any failure.
    static MergeAssignmentResponse ask(
        const StorageSharedMergeTree & storage,
        const String & replica_path,
        const ReplicatedMergeTreeAddress & address,
        const MergeAssignmentRequest & request);

    static void writeRequest(const MergeAssignmentRequest & request, WriteBuffer & out);
    static MergeAssignmentRequest readRequest(ReadBuffer & in);
    static void writeResponse(const MergeAssignmentResponse & response, WriteBuffer & out);
    static MergeAssignmentResponse readResponse(ReadBuffer & in);

private:
    StorageSharedMergeTree & storage;
};

/** The remote wait of design 5.7: a replica that started a data change, an OPTIMIZE or a partition command with `= 2/3` asks
  * the target replicas whether their local readable set already applied the given publish points.
  *
  * Only the timeouts (`shared_merge_tree_interserver_http_*`) are official; the endpoint and its format are [inferred], as the
  * outdated parts endpoint: `SharedMergeTreeWaitForParts:<replica path>`, the interserver address of `replicas/<r>/host`.
  */
struct WaitForPartsQuestion
{
    String partition_id;
    int64_t parts_mzxid = 0;   /// The target mzxid of `parts/<p>` (a partition that is gone is answered by the view zxid).
};

class SharedMergeTreeWaitForPartsEndpoint final : public InterserverIOEndpoint
{
public:
    explicit SharedMergeTreeWaitForPartsEndpoint(StorageSharedMergeTree & storage_) : storage(storage_) {}

    static String getEndpointId(const String & replica_path) { return "SharedMergeTreeWaitForParts:" + replica_path; }
    String getId(const String & replica_path) const override { return getEndpointId(replica_path); }
    void processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;

    /// Asks the replica at `address`. Throws on any failure. Returns true when the replica answered READY.
    static bool ask(
        const StorageSharedMergeTree & storage,
        const String & replica_path,
        const ReplicatedMergeTreeAddress & address,
        int64_t target_view_zxid,
        const std::vector<WaitForPartsQuestion> & questions);

    static String serializeRequest(int64_t target_view_zxid, const std::vector<WaitForPartsQuestion> & questions);
    static std::vector<WaitForPartsQuestion> parseQuestions(ReadBuffer & in);

private:
    StorageSharedMergeTree & storage;
};



/** The view snapshot of a parts-update leader (design 5.10, step 11, [inferred]). A non-leader asks the leader for the virtual
  * parts of a round: the request carries the table-level lower bound (the mzxid of `virtual_parts` it saw); the answer carries
  * the leader generation, the round id, the lower bound and the alter_partition_version the leader read BEFORE the partitions,
  * the complete flag, and for every partition its five-tuple (czxid, version, cversion, mzxid, pzxid) with the records.
  * Only the events (`SharedMergeTreeVirtualPartsUpdates{ByLeader,FromPeer,PeerNotFound}`) are official; the endpoint id is
  * `SharedMergeTreePartsUpdateLeader:<replica path>`.
  */
struct VirtualPartsSnapshotPartition
{
    String partition_id;
    Coordination::Stat stat;
    std::vector<std::pair<String, std::pair<String, Coordination::Stat>>> records;   /// name -> (value, stat)
};

struct VirtualPartsSnapshotResponse
{
    bool ok = false;
    bool complete = false;
    int64_t leader_generation_czxid = 0;
    Int32 leader_generation_version = 0;
    int64_t replica_generation = 0;
    UInt64 round_id = 0;
    UInt64 listing_round = 0;
    int64_t view_zxid = 0;
    Int32 alter_partition_version = 0;
    std::vector<VirtualPartsSnapshotPartition> partitions;
};

class SharedMergeTreePartsUpdateLeaderEndpoint final : public InterserverIOEndpoint
{
public:
    explicit SharedMergeTreePartsUpdateLeaderEndpoint(StorageSharedMergeTree & storage_) : storage(storage_) {}

    static String getEndpointId(const String & replica_path) { return "SharedMergeTreePartsUpdateLeader:" + replica_path; }
    String getId(const String & replica_path) const override { return getEndpointId(replica_path); }
    void processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;

    /// Asks the leader at `address` for a snapshot covering `required_view_zxid`. Throws on any communication failure.
    static VirtualPartsSnapshotResponse ask(
        const StorageSharedMergeTree & storage,
        const String & replica_path,
        const ReplicatedMergeTreeAddress & address,
        const String & requester_replica,
        int64_t required_view_zxid);

private:
    StorageSharedMergeTree & storage;
};

/** The metadata hint of a part (design 5.4 / step 11, [inferred]): the sender exports the serialized metadata cache of the part
  * from its own memory (no Keeper read); the receiver installs it with the monotonic cache rules (a hint never revives a
  * deleted / replaced node and is rejected after a lost session until a fresh Keeper load). The format of the serialized
  * description is the official MetadataStorage cache description.
  */
struct MetadataCacheHintRequest
{
    String requester_replica;
    String partition_id;
    String part_name;
    int64_t record_czxid = 0;
    Int32 metadata_version = 0;
    /// The generation of the answering replica the requester saw active (`is_active` czxid); the peer answers only if it is
    /// still its own generation (a restarted replica is another instance).
    int64_t expected_generation = 0;
};

class SharedMergeTreeMetadataCacheHintEndpoint final : public InterserverIOEndpoint
{
public:
    explicit SharedMergeTreeMetadataCacheHintEndpoint(StorageSharedMergeTree & storage_) : storage(storage_) {}

    static String getEndpointId(const String & replica_path) { return "SharedMergeTreeMetadataCacheHint:" + replica_path; }
    String getId(const String & replica_path) const override { return getEndpointId(replica_path); }
    void processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;

    /// Returns the serialized metadata cache description of the part, or nullopt when the peer cannot prove the instance from
    /// its own memory. Throws on communication errors.
    static std::optional<String> ask(
        const StorageSharedMergeTree & storage,
        const String & replica_path,
        const ReplicatedMergeTreeAddress & address,
        const MetadataCacheHintRequest & request);

private:
    StorageSharedMergeTree & storage;
};

/** Fetching the in-memory metadata of a part from a replica (design 5.4, step 11, [inferred]): the peer sends the raw contents
  * of the small metadata and index files of the part (not the column data; checked against the cached real metadata sizes and
  * count/byte limits, pure memory/no Keeper). The request carries the part record instance (part name, record czxid, metadata
  * version) and the expected source generation; the peer answers only when its active record matches and its replica
  * generation matches. The receiver serves the contents from a thread-local transient override during loading of that part
  * only (never written into the disk metadata cache), verifies the local record is still the same instance, and falls back
  * to S3 otherwise.
  */
struct PartFetchRequest
{
    String requester_replica;
    String partition_id;
    String part_name;
    int64_t record_czxid = 0;
    Int32 metadata_version = 0;
    int64_t expected_generation = 0;
};

struct PartFetchFile
{
    String relative_path;   /// Relative to the part directory.
    String content;         /// Raw file content (small metadata / index file only).
};

/// The limits of a part fetch response, used by both the sender and the receiver (agy D1). Every generated file and the
/// structured in-memory fields share the total budget; a part that does not fit is served from the shared disk instead.
constexpr size_t MAX_PART_FETCH_FILE_BYTES = 16 * 1024 * 1024;
constexpr size_t MAX_PART_FETCH_TOTAL_BYTES = 64 * 1024 * 1024;
constexpr size_t MAX_PART_FETCH_FILES = 10000;
constexpr size_t MAX_PART_FETCH_MARKS = 10000000;

struct PartFetchResponse
{
    bool found = false;
    int64_t source_generation = 0;
    /// G13 (agy #2): MergeTreeDataPartStorageType::Value of the served part; the receiver checks it against the loaded storage
    /// and requires the Packed auxiliary info / Full emptiness to match it.
    uint8_t storage_type = 0;
    std::vector<PartFetchFile> files;
    /// G13: serialized in-memory archive index of a Packed part (empty for Full) and the serialized index granularity.
    String auxiliary_info;
    String index_granularity;
    /// G13 (agy #4): the in-memory primary index, transferred as structured columns (raw serialized key values) and installed
    /// directly into the part on the receiver (no primary.* file override, no second read from S3).
    bool primary_index_present = false;
    /// The names and types of all the columns of the key the values are serialized with (describePrimaryKeyForPartFetch).
    String primary_key;
    UInt32 primary_index_columns = 0;
    String primary_index;
};

/// G13: the result of a complete in-memory peer fetch, used by the receiver's part load.
struct PartFetchMetadataResult
{
    std::map<String, String> file_overrides;
    String auxiliary_info;
    String index_granularity;
    String primary_key;
    String primary_index;
    UInt32 primary_index_columns = 0;
    uint8_t storage_type = 0;
};

/// G13: what the sender built from the in-memory fields of the Active part.
struct PartFetchGeneratedMetadata
{
    std::vector<PartFetchFile> files;
    String auxiliary_info;
    String index_granularity;
    bool primary_index_present = false;
    String primary_key;
    UInt32 primary_index_columns = 0;
    String primary_index;
    uint8_t storage_type = 0;
};

/// G13: encode/decode the index granularity (constant or adaptive marks) for the peer fetch protocol.
String encodePartFetchIndexGranularity(const MergeTreeIndexGranularity & granularity);
MergeTreeIndexGranularityPtr decodePartFetchIndexGranularity(const String & data);

struct KeyDescription;
/// G13: what both sides must have in common to read the values of a primary index: the names and the types of the key columns.
String describePrimaryKeyForPartFetch(const KeyDescription & primary_key);

class IMergeTreeDataPart;
/// G13: build the whitelisted metadata files, Packed auxiliary info, index granularity and structured primary index of an
/// Active part from its in-memory fields only (no disk / Keeper reads). Returns false when the part cannot be served
/// completely (projection, missing lazy primary index, unknown codec, limits exceeded); the caller falls back to S3.
bool generatePartFetchMetadataFromMemory(const IMergeTreeDataPart & part, PartFetchGeneratedMetadata & out);

class SharedMergeTreeDataPartsFetchEndpoint final : public InterserverIOEndpoint
{
public:
    explicit SharedMergeTreeDataPartsFetchEndpoint(StorageSharedMergeTree & storage_) : storage(storage_) {}

    static String getEndpointId(const String & replica_path) { return "SharedMergeTreeDataPartsFetch:" + replica_path; }
    String getId(const String & replica_path) const override { return getEndpointId(replica_path); }
    void processQuery(const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;

    static PartFetchResponse ask(
        const StorageSharedMergeTree & storage,
        const String & replica_path,
        const ReplicatedMergeTreeAddress & address,
        const PartFetchRequest & request);

private:
    StorageSharedMergeTree & storage;
};

}
