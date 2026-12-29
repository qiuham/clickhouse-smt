#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/ObjectStorageKeyGenerator.h>
/// MetadataStorageFactory.cpp registers this storage with Coordination::setCurrentComponent() and LOG_INFO,
/// having only this header for them.
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <atomic>
#include <functional>
#include <set>
#include <map>
#include <memory>
#include <mutex>
#include <optional>


namespace DB
{

/// The metadata storage of type `keeper` (disk type `s3_with_keeper`), registered by MetadataStorageFactory.cpp.
/// All servers that mount the disk share one file tree in Keeper under `<keeper prefix>` (= the object key prefix):
///   <prefix>/<path>     a directory (empty value) or a file (a standard DiskObjectStorageMetadata record, or `link:<id>`
///                       when the file has hard links, see KeeperBlobManager)
///   <prefix>/_blob_manager/...   hard links, shared object counters, the dead objects queue (KeeperBlobManager)
///   <prefix>/_transactions/<ServerUUID>/<disk name>/<id>   proof that a commit() with new objects was committed (see below)
///   <prefix>/<part>/blobs.list   a part in the `blobs.list` format: its only Keeper child, holding every file and directory of
///                       the part (KeeperBlobsList). Which format a directory has is decided only by this node; a new part
///                       directory gets it if the SharedMergeTree table that registered its directory asks for it.
///
/// Object keys are random, so moving and hard-linking files change only Keeper. An object is put into the dead queue in the
/// multi that drops its last owner; the BlobKillerThread of the disk removes it `deleted_objects_delay_sec` later.
/// There is no zero-copy replication on this disk (DiskObjectStorage::supportZeroCopyReplication), and ReplicatedMergeTree
/// refuses it (StorageReplicatedMergeTree.cpp).
class MetadataStorageFromKeeper final : public IMetadataStorage
{
public:
    MetadataStorageFromKeeper(
        const String & name_,
        const String & zookeeper_name_,
        const String & keeper_prefix_,
        const String & key_compatibility_prefix_,
        ObjectStorageKeyGeneratorPtr key_generator_,
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix,
        ContextPtr global_context);
    ~MetadataStorageFromKeeper() override;

    MetadataTransactionPtr createTransaction() override;
    const std::string & getPath() const override { return root; }
    MetadataStorageType getType() const override { return MetadataStorageType::Keeper; }
    std::string getZooKeeperName() const override { return zookeeper_name; }
    std::string getZooKeeperPath() const override { return root; }

    /// `<root>/<normalized path>`; the root directory of the disk is `root` itself. The service nodes are not files of the disk.
    String keeperPath(const String & path) const;

    /// A file node whose value is `link:<id>` refers to the hard-link record `<root>/_blob_manager/links/<id>`.
    /// Narrow read-only helpers, exposed for the read-only orphan inventory (KeeperBlobReferenceWalker), which must not
    /// re-implement the hard-link value layout.
    static constexpr std::string_view LINK_PREFIX = "link:";
    static bool isLink(const String & data) { return data.starts_with(LINK_PREFIX); }

    /// The namespace of the pending copy records of this disk instance:
    /// `<root>/_blob_manager/pending_copies/<ServerUUID>/<escaped disk name>`. Only this instance writes records here;
    /// another disk with the same prefix (an alias) has another namespace. The background cleanup reclaims only this namespace.
    const String & pendingCopiesPath() const { return pending_copies_path; }

    /// Lists the subtree under `path` fresh (bypassing the cache), children before their parents, each entry as
    /// `(path, is_directory)`. Used by the parts remover to delete a part directory in batches when it is too big for one
    /// multi; "a directory is a node with an empty value" is the layout of this storage, kept here and not in the table layer.
    void listSubtreePostOrder(const String & path, std::vector<std::pair<String, bool>> & out) const;

    bool supportsEmptyFilesWithoutBlobs() const override { return true; }
    bool supportsInlineData() const override { return true; }
    /// `shared_merge_tree_blobs_list_inline_file_max_bytes` of the registered table the path is in, if the table writes
    /// `blobs.list` parts; 0 otherwise. [inferred] The official way to pass the table's threshold to the writer is not public.
    size_t getInlineFileMaxBytes(const std::string & path) const override;

    /// What a SharedMergeTree table asks for its new parts (read when a part directory is created, so a changed setting
    /// applies to the next part).
    struct BlobsListTableSettings
    {
        bool use_blobs_list = false;
        UInt64 inline_file_max_bytes = 0;
    };
    using BlobsListSettingsGetter = std::function<BlobsListTableSettings()>;
    /// A table registers its directory on the disk when it knows it and unregisters it at shutdown (the getter is called under a
    /// lock that unregistration takes, so it may refer to the table). A directory created directly in
    /// the table directory (except the containers `detached`, `moving`, `tmp`), in its `detached`, or in a FREEZE copy of it
    /// (`shadow/NAME/TABLE_DIRECTORY`) is a new part directory: it gets the `blobs.list` format if the table asks for it.
    /// `object_storage` makes the copies of a hard link between the two formats (design 4.5: no object is shared across them).
    void registerBlobsListTable(const String & table_path, BlobsListSettingsGetter getter, ObjectStoragePtr object_storage);
    void unregisterBlobsListTable(const String & table_path);

    /// The write barrier of the directories of SharedMergeTree tables (G23 design 5.4 (d)). Every table registers its directory
    /// `shared_merge_tree/<uuid>` before it writes there for the first time and unregisters it when it is closed, also a table that
    /// mounts a snapshot (which is not in the tables of blobs.list). A commit that writes into a registered directory checks in its multi
    /// that `keeper_table_path` is still the instance `root_czxid` and has no `dropped`. A write into a directory that is not registered,
    /// or whose barrier has failed once, throws TABLE_IS_DROPPED when it is staged, before anything is sent: otherwise a late write
    /// would create the directory of a removed table again, and nobody would know of it. Removals are not checked.
    ///
    /// Several tables of this server may have one directory (two replicas): each is an `owner`, the last one removes the registration.
    void registerTableBarrier(const String & table_dir, const String & keeper_table_path, int64_t root_czxid, const void * owner);
    void unregisterTableBarrier(const String & table_dir, const void * owner);

    struct TableBarrier
    {
        String keeper_table_path;
        int64_t root_czxid = 0;
        std::set<const void *> owners;   /// Under table_barriers_mutex.
        std::atomic<bool> rejected{false};
    };
    using TableBarrierPtr = std::shared_ptr<TableBarrier>;
    using TableBarriers = std::map<String, TableBarrierPtr>;   /// By the normalized directory of the table.

    /// The directory of the table that `path` is in (or is), by whole path components, the longest match; nullopt if none. A FREEZE copy
    /// `shadow/<name>/...` is not in the directory of the table. `is_table_path`: it is below `shared_merge_tree`, so it has to be in one.
    static std::optional<String> findTableDirectory(const TableBarriers & barriers, const String & path, bool & is_table_path);

    /// The files of a cached `blobs.list` part, relative to the part directory, without Keeper (the peer fetch of step 11).
    /// Returns false if the part is not cached in this format.
    bool listCachedBlobsListFiles(const std::string & part_path, Strings & relative_paths) const;
    bool areBlobPathsRandom() const override { return true; }

    bool existsFile(const std::string & path) const override;
    bool existsDirectory(const std::string & path) const override;
    bool existsFileOrDirectory(const std::string & path) const override;
    uint64_t getFileSize(const std::string & path) const override;
    Poco::Timestamp getLastModified(const std::string & path) const override;
    time_t getLastChanged(const std::string & path) const override;
    bool supportsChmod() const override { return false; }
    bool supportsStat() const override { return false; }
    std::vector<std::string> listDirectory(const std::string & path) const override;
    DirectoryIteratorPtr iterateDirectory(const std::string & path) const override;
    bool isDirectoryEmpty(const std::string & path) const override;
    uint32_t getHardlinkCount(const std::string & path) const override;
    std::string readFileToString(const std::string & path) const override;
    std::string readInlineDataToString(const std::string & path) const override;
    std::unordered_map<std::string, std::string> getSerializedMetadata(const std::vector<String> & file_paths) const override;
    StoredObjects getStorageObjects(const std::string & path) const override;

    void startup() override;
    void shutdown() override;

    bool isReadOnly() const override { return false; }
    bool isRemote() const override { return true; }
    ObjectStorageKeyGeneratorPtr getKeyGenerator() const override { return key_generator; }
    bool isTransactional() const override { return true; }

    BlobsToRemove getBlobsToRemove(const ClusterConfigurationPtr & cluster, int64_t max_count) override;
    int64_t recordAsRemoved(const StoredObjects & blobs) override;
    bool hasPendingRemovalBlobs(const StoredObjects & blobs) const override;
    int64_t getDeadBlobsQueueEstimate() override;

    void refresh(UInt64 not_sooner_than_milliseconds) override;
    void updateCache(const std::vector<std::string> & paths, bool recursive, bool enforce_fresh,
        std::string * serialized_cache_update_description) override;
    void updateCacheFromSerializedDescription(const std::string & serialized_cache_update_description) override;
    /// Installs a serialized metadata hint of the directory `path`, if it is the instance `directory_czxid` and nothing here speaks
    /// against it (MetadataStorageFromKeeperCache::installSubtreeFromHint). Returns whether this very hint was installed.
    bool applyCacheHint(const std::string & serialized_cache_update_description, const std::string & path, int64_t directory_czxid);
    /// Pure in-memory check of a cached file's size from its real DiskObjectStorageMetadata record (no Keeper read; a
    /// hardlink whose link record is not cached returns false). Used by the peer fetch endpoint before reading any content.
    bool getCachedFileSize(const std::string & path, size_t & size) const;

    /// Transient in-memory file contents for loading one part's small metadata/index files from a peer (step 11): these
    /// contents are used only by the thread that holds the guard and are never stored in the metadata cache, never seen by
    /// readRecord/getStorageObjects outside the guard and never exported as a hint.
    class ScopedFileContentOverrides
    {
    public:
        ScopedFileContentOverrides(const MetadataStorageFromKeeper & storage_, std::map<String, String> overrides_);
        ~ScopedFileContentOverrides();
        ScopedFileContentOverrides(const ScopedFileContentOverrides &) = delete;
        ScopedFileContentOverrides & operator=(const ScopedFileContentOverrides &) = delete;
    private:
        const MetadataStorageFromKeeper * storage;
    };
    /// The transient content of a file received from a peer on this thread, if any (G13 Packed read path).
    const String * getScopedFileContentOverride(const String & path) const { return findFileOverride(path); }
    /// Exports the cached subtree of the directory `path` without going to Keeper (a metadata hint), if it is the instance `directory_czxid`.
    bool exportCacheSubtree(const std::string & path, int64_t directory_czxid, std::string & serialized_cache_update_description) const;
    void invalidateCache(const std::string & path) override;
    void invalidateCacheSubtree(const std::string & path);
    void blockCacheHints();
    void dropCache() override;

    void applyNewSettings(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, ContextPtr context) override;

private:
    friend class MetadataStorageFromKeeperTransaction;

    /// If the cache refuses all hints: finds out from which zxid on they can be accepted again. Never throws: without it they are only
    /// refused for longer.
    void tryUnblockCacheHints(const zkutil::ZooKeeperPtr & zookeeper);

    /// The main session of the server (Context::getZooKeeper() or the auxiliary one): it is re-initialized with initSession()
    /// on every new session, which is what `check_session_valid` of the commit multi relies on.
    zkutil::ZooKeeperPtr getZooKeeper() const;
    /// Observes the session `getZooKeeper()` got and counts a reconnect when it changes to a new one (not the first one, and
    /// not a late thread still holding the previous one). An approximation: one reconnect per real change of the session.
    void noteSession(Int64 session_id) const;

    /// Proof records of commit() (`<root>/_transactions/<ServerUUID>/<escaped disk name>`). Only this instance registers and
    /// removes records of this namespace, and never a record that it still waits for (`pending_transactions`); another disk with
    /// the same prefix (an alias) has another namespace. So after the session fence, "the record is not there, under the same
    /// parent instance" proves "not committed".
    String transactionPath(const String & transaction_id) const;
    Int64 transactionsParentCzxid() const { return transactions_path_czxid; }
    void addPendingTransaction(const String & transaction_id);
    /// Removes the record if the commit is known to be committed (best effort) and forgets the transaction. Never throws.
    void finishTransaction(const String & transaction_id, bool committed) noexcept;
    /// After an unknown outcome: reads the record with the main session, which went through initSession() (the fence) if the
    /// old session was lost. Waits while it cannot decide. Returns whether the commit was committed. Never throws.
    /// The wait has no limit on purpose: DiskObjectStorageTransaction::commit() (DiskObjectStorageTransaction.cpp:665-678)
    /// undoes the objects on any exception, so giving up on an outcome that may be "committed" would remove committed objects.
    bool waitForTransactionOutcome(const String & transaction_id) const noexcept;
    /// Background task: expired cache entries, and proof records of this ServerUUID that are not pending and are older than
    /// max(old_transactions_delay_sec, 2 x session timeout) by Keeper time (`metadata_background_cleanup`).
    void backgroundCleanup();
    void cleanupOldTransactions();
    /// Background task: reclaims the terminal pending copy records of this disk instance (aborted records, and prepared
    /// records past the safe age that no transaction of this process is waiting on) into the dead queue. Never throws.
    void cleanupPendingCopies() noexcept;

    /// The pending copy records this process is waiting for: a transaction adds its record when it writes it and forgets it
    /// in its destructor. Scheduling only: the final proof that a record may be reclaimed is its CAS (see cleanupPendingCopies).
    void addInFlightCopyRecord(const String & record_path);
    void forgetInFlightCopyRecord(const String & record_path) noexcept;

    /// Forgets what the cache has for the nodes a commit created, changed and removed; drops the whole cache if that fails.
    /// Never throws.
    void invalidateAfterCommit(const Strings & created, const Strings & changed, const Strings & removed) noexcept;

    /// Reads through the cache.
    MetadataStorageFromKeeperCache::Node readNode(const String & keeper_path) const;

    /// Where a path is: its own node, or a file or directory of a `blobs.list` part (the path itself is the part directory, or
    /// it has no node and its parent or grandparent is the part directory: the part directory and a projection directory).
    struct ResolvedPath
    {
        MetadataStorageFromKeeperCache::Node node;
        KeeperBlobsListViewPtr view;
        String relative;
        Coordination::Stat list_stat;
    };
    ResolvedPath resolvePath(const String & path) const;
    Strings listChildren(const String & path) const;
    /// The parsed `blobs.list` node; parsed again when its (czxid, version) differs from the parsed one.
    KeeperBlobsListViewPtr parseBlobsList(const String & list_keeper_path, const MetadataStorageFromKeeperCache::Node & node) const;
    /// The cached `blobs.list` part one or two levels above `keeper_path` (no Keeper read); nullptr if none is cached.
    KeeperBlobsListViewPtr findCachedBlobsList(const String & keeper_path, String & relative, Coordination::Stat * list_stat = nullptr) const;

    struct BlobsListTable
    {
        BlobsListSettingsGetter getter;
        ObjectStoragePtr object_storage;
    };
    struct BlobsListTableState
    {
        BlobsListTableSettings settings;
        ObjectStoragePtr object_storage;
    };
    /// The table whose directory holds `path` (also through `shadow/<name>/`), with its current settings; nullopt if none.
    /// `only_new_part_location`: only if a directory created at `path` is a part directory of the table.
    std::optional<BlobsListTableState> findBlobsListTable(const String & path, bool only_new_part_location) const;
    /// Whether a directory created at `path` is a new `blobs.list` part.
    bool isNewBlobsListPart(const String & path) const;
    /// For a write to `path`: adds the barrier of its table to `barriers`; throws TABLE_IS_DROPPED if the write must not happen.
    void addTableBarrierForWrite(const String & path, TableBarriers & barriers) const;
    /// Whether the staged barriers are still those of open tables.
    bool areTableBarriersActual(const TableBarriers & barriers) const;
    ObjectStoragePtr objectStorageForCopy(const String & path_from, const String & path_to) const;
    /// Forgets the `blobs.list` nodes that may hold `keeper_path` (its own, its parent's, its grandparent's) and their parses.
    void invalidateBlobsListsAbove(const String & keeper_path);
    void updateRefcountNodesMetric() noexcept;
    const String * findFileOverride(const String & path) const;
    Strings readChildren(const String & keeper_path) const;

    /// The record of a file; follows `link:<id>`. Throws if there is no file at `path`.
    DiskObjectStorageMetadataPtr readRecord(const String & path) const;
    DiskObjectStorageMetadataPtr parseRecord(const String & path, const String & data) const;

    const String name;
    const String zookeeper_name;
    const String root;
    const String compatible_key_prefix;
    const ObjectStorageKeyGeneratorPtr key_generator;
    const ContextPtr global_context;

    std::atomic<UInt64> deleted_objects_delay_sec;
    std::atomic<bool> cleanup_enabled;
    std::atomic<UInt64> cleanup_interval_sec;
    std::atomic<UInt64> old_transactions_delay_sec;

    const String transactions_path;
    /// The proof records this instance waits for (commit() in progress). Only this instance registers and cleans up records in
    /// `transactions_path` (the namespace of this disk name on this server).
    std::mutex pending_transactions_mutex;
    std::unordered_set<String> pending_transactions;
    /// The instance of `transactions_path` checked at startup; -1 before.
    std::atomic<Int64> transactions_path_czxid{-1};

    /// The pending copy records of this disk instance (`_blob_manager/pending_copies/<ServerUUID>/<disk>`).
    const String pending_copies_path;
    /// The pending copy records this process is waiting for (a transaction registers its record when it writes it, forgets it
    /// in its destructor). Scheduling only, guarded by the mutex; the reclaimer checks it under the lock.
    std::mutex in_flight_copy_records_mutex;
    std::unordered_set<String> in_flight_copy_records;

    /// Mutable: hasPendingRemovalBlobs() is const in IMetadataStorage and updates what the manager remembers.
    mutable KeeperBlobManager blob_manager;
    mutable MetadataStorageFromKeeperCache cache;

    mutable std::mutex blobs_list_tables_mutex;
    /// By the normalized table directory.
    std::map<String, BlobsListTable> blobs_list_tables;

    mutable std::mutex table_barriers_mutex;
    TableBarriers table_barriers;

    struct ParsedBlobsList
    {
        int64_t czxid = 0;
        int32_t version = 0;
        KeeperBlobsListViewPtr view;
    };
    static constexpr size_t MAX_PARSED_BLOBS_LISTS = 10'000;
    mutable std::mutex parsed_blobs_lists_mutex;
    /// By the Keeper path of the `blobs.list` node; a stale entry is never used (the node's stat is compared), dropped with the cache.
    mutable std::unordered_map<String, ParsedBlobsList> parsed_blobs_lists;
    /// Reported to CurrentMetrics::SharedMergeTreeBlobRefCounterNodes (summed over the disks of the server).
    std::atomic<Int64> reported_refcount_nodes{0};

    /// The current and the previous session id of `getZooKeeper()`, for noteSession().
    mutable std::atomic<Int64> last_session{0};
    mutable std::mutex session_mutex;
    mutable Int64 previous_session = 0;   /// Under session_mutex.

    LoggerPtr log;

    /// A cache disk wraps the same metadata storage and starts it again (DiskObjectStorageCache): start once.
    std::once_flag startup_flag;
    /// Last: stopped first.
    BackgroundSchedulePoolTaskHolder cleanup_task;
};

/// Collects the changes of one disk transaction and commits them as one Keeper multi.
///
/// DiskObjectStorageTransaction replays its operations into this transaction just before the commit (and replays them again into
/// a new one after a failed tryCommit). Every operation changes a staged view of the nodes it touches, read once from Keeper
/// (never from the cache). The multi is the difference between that view and what was read, so chains like
/// "write into tmp_insert_x, setLastModified, move tmp_insert_x to all_1_1_0" become plain Creates of the final paths, and a
/// temporary path that never existed in Keeper never appears there. Every node that a request depends on is checked by
/// (version, czxid), so a node removed and created again under the same path is not mistaken for the one that was read.
///
/// Outcome of the multi:
///   - success: done;
///   - a user error (ZNODEEXISTS, ZBADVERSION, ...): nothing was committed. commit() throws, and DiskObjectStorageTransaction
///     removes the objects written by the transaction; tryCommit() returns the outcome, and the caller decides;
///   - a hardware error (connection loss, timeout, a killed session), or an exception once the multi may have been sent:
///     the outcome is unknown. tryCommit() returns a hardware code (it never throws: DiskObjectStorageTransaction must renew the
///     transaction and keep the objects); the caller decides.
///     commit() must not throw it: DiskObjectStorageTransaction::commit() would remove objects that may be referenced already.
///     So a commit() that brings new objects also creates its proof record `_transactions/<ServerUUID>/<disk name>/<id>` in the multi and
///     decides by reading it after the session fence: there -> success; surely absent -> it throws, and the objects are
///     removed rightly; cannot read -> it waits. A commit() without new objects throws the unknown outcome: nothing is removed.
class MetadataStorageFromKeeperTransaction final : public IMetadataTransaction
{
public:
    explicit MetadataStorageFromKeeperTransaction(MetadataStorageFromKeeper & storage_);
    ~MetadataStorageFromKeeperTransaction() override;

    void commit(const TransactionCommitOptionsVariant & options) override;
    TransactionCommitOutcomeVariant tryCommit(const TransactionCommitOptionsVariant & options) override;

    void writeInlineDataToFile(const std::string & path, const std::string & data) override;
    void setLastModified(const std::string & path, const Poco::Timestamp & timestamp) override;
    bool supportsChmod() const override { return false; }
    void setReadOnly(const std::string & path) override;
    void unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects) override;
    void createDirectory(const std::string & path) override;
    void createDirectoryRecursive(const std::string & path) override;
    void removeDirectory(const std::string & path) override;
    void removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects) override;
    void createHardLink(const std::string & path_from, const std::string & path_to) override;
    void moveFile(const std::string & path_from, const std::string & path_to) override;
    void moveDirectory(const std::string & path_from, const std::string & path_to) override;
    void replaceFile(const std::string & path_from, const std::string & path_to) override;

    ObjectStorageKey generateObjectKeyForPath(const std::string & path) override;
    StoredObjects getSubmittedForRemovalBlobs() override { return objects_to_remove; }
    void createMetadataFile(const std::string & path, const StoredObjects & objects) override;

    void incrementBlobRefCount(const std::string & blob) override;
    void decrementBlobRefCount(const std::string & blob) override;
    void submitBlobForRemoval(const std::string & remote_path) override;

private:
    /// One Keeper node as the transaction sees it.
    struct StagedNode
    {
        /// What Keeper had when the transaction first looked at the node; nullopt: no node.
        std::optional<Coordination::Stat> base_stat;
        String base_data;
        /// What the transaction leaves; nullopt: no node.
        std::optional<String> data;
        /// The staged changes depend on the content read, so the node is checked even if it is left as it was
        /// (by version and czxid; a node that did not exist is checked to still not exist).
        bool depended_on = false;
        /// A new child is created under this directory: it must still be the same instance (czxid).
        bool parent_of_new = false;
        /// Rewrite the node even if its value does not change (moves its mtime).
        bool touched = false;
        /// A file or directory of the `blobs.list` part at this Keeper path: it has no Keeper node of its own, the part's
        /// `blobs.list` holds it. Empty: a real node.
        String part;
        /// A real directory that is a `blobs.list` part.
        bool blobs_part = false;
        /// The `blobs.list` node of a part (never a file of the disk).
        bool blobs_list_node = false;
    };

    /// By Keeper path.
    /// `lookup_up`: if there is no node, how many parent levels may hold the `blobs.list` part it belongs to.
    StagedNode & stage(const String & keeper_path, size_t lookup_up = 2);
    StagedNode & stageNew(const String & keeper_path);
    StagedNode & stageFile(const String & path);
    Strings stagedChildren(const String & keeper_path);
    /// Keeper paths of the files and directories under `keeper_path` (not itself), parents before children.
    Strings stagedSubtree(const String & keeper_path);

    static bool isDirectory(const StagedNode & node) { return node.data && node.data->empty(); }
    static bool isVirtual(const StagedNode & node) { return !node.part.empty(); }
    static String listNodePath(const String & part_keeper_path);
    /// Stages the files and directories of the `blobs.list` part at `part_keeper_path` from its node.
    void expandBlobsList(const String & part_keeper_path, const Coordination::Stat & list_stat, const String & list_data);
    /// Makes the directory at `keeper_path` a new `blobs.list` part.
    void makeBlobsListPart(const String & keeper_path);
    /// Writes the `blobs.list` nodes of the parts from their staged files and turns the change of owners into refcount changes and
    /// dead objects (design 4.5, 4.7): an object new in this transaction that no part keeps goes to the dead queue directly; an
    /// object of a part changes its refcount by the change of the number of parts that hold it.
    void finalizeBlobsLists();
    /// The copy of a file of one format into the other (design 4.5); the copies are made now and removed by this transaction
    /// unless its commit is known to be committed or has an unknown outcome.
    StoredObjects copyObjects(const StoredObjects & objects, const String & path_from, const String & path_to);
    void dropCopiedObjects() noexcept;
    /// moveFile/replaceFile between a `blobs.list` part and a plain directory: only a record nobody owns yet may go across.
    void moveRecordAcrossFormats(const String & path_from, const StagedNode & source, const String & path_to, const StagedNode & target);
    static bool isFile(const StagedNode & node) { return node.data && !node.data->empty(); }

    /// The node that holds the record of a file: the file node itself or its link node.
    StagedNode & recordHolder(StagedNode & file);
    DiskObjectStorageMetadata readStagedRecord(const String & path, const StagedNode & holder) const;

    /// Drops one path of a file; the objects are released when the last path goes.
    void releaseFile(const String & path, StagedNode & file, bool should_remove_objects);
    void rewriteRecord(const String & path, const std::function<void(DiskObjectStorageMetadata &)> & change);
    /// Before a node appears at `keeper_path`: its parent must be a directory, and an existing one is checked in the multi.
    void requireParentDirectory(const String & keeper_path, const String & path);

    /// Folds the refcount changes into staged nodes and enqueued objects (net change per object).
    void resolveRefcounts();
    /// `first_enqueue` is set to the index of the first request that enqueues dead objects.
    Coordination::Requests buildRequests(size_t & first_enqueue) const;

    struct CommitResult
    {
        MetaInKeeperCommitOutcome outcome;
        Coordination::Requests requests;
        size_t first_enqueue = 0;
    };
    /// Prepares and sends the multi. An exception means it was not sent; once it may have been sent, an exception becomes
    /// a hardware code. `proof_id`: create the proof record of commit().
    CommitResult commitImpl(const TransactionCommitOptionsVariant & options, const String & proof_id);

    /// The replay retry of a plain commit() on the internal optimistic-CAS conflict ZBADVERSION (design of the disk layer):
    /// every state-changing method records itself, so a failed round can be replayed from the current Keeper state. The
    /// recorded arguments are by value (the objects a createMetadataFile() got are the already-uploaded blobs, the object
    /// keys are not generated again); `replaying` suppresses re-recording while the log is replayed.
    /// Maintenance contract: any new method that changes the staged state MUST call recordOperation() before it mutates
    /// anything (and nested decomposition calls must suppress re-recording, as createDirectoryRecursive() does); a missed
    /// recording makes the replayed multi differ from the original one.
    void recordOperation(const std::function<void()> & operation);
    /// First in every operation that creates or changes something at `path` (not in the ones that only remove): the write barrier.
    void stageWrite(const String & path);
    /// A transaction for the removal of a table must not write anything: TABLE_IS_DROPPED, which tryCommit() returns as `barrier_failed`.
    void checkTableDropOptions(const TransactionCommitOptionsVariant & options) const;
    void replayOperations();

    MetadataStorageFromKeeper & storage;
    zkutil::ZooKeeperPtr zookeeper;

    std::map<String, StagedNode> nodes;
    /// The tables whose directories this transaction writes.
    MetadataStorageFromKeeper::TableBarriers table_barriers;
    bool has_writes = false;
    StoredObjects objects_to_remove;
    /// Net refcount change per object (incrementBlobRefCount, decrementBlobRefCount).
    std::map<String, Int64> refcount_changes;
    /// createMetadataFile() got objects: the disk transaction wrote them.
    bool has_new_objects = false;
    /// finalizeBlobsLists() ran for this prepared transaction (the guard is set before resolveRefcounts(), so it does not say
    /// whether the refcounts were resolved). A resend of the same transaction (a partition command retried after a lost answer
    /// or a memo bucket change) must not fold the owner changes again: the counters are already staged to their final values,
    /// and folding again would count the owners twice. replayOperations() resets it, as it rebuilds the staged state from the
    /// current Keeper state.
    bool blobs_finalized = false;

    /// Objects that came new into `blobs.list` files in this transaction (written by the disk transaction or copied).
    std::map<String, StoredObject> new_blobs_list_objects;
    /// Objects written by the disk transaction or copied by this one (nobody else owns them yet).
    std::set<String> written_objects;
    /// Objects of `blobs.list` files unlinked with should_remove_objects = false: kept as they are.
    std::set<String> kept_objects;
    /// The objects behind refcount changes (the dead queue gets their real sizes).
    std::map<String, StoredObject> refcount_objects;
    struct BlobsListEvents
    {
        size_t parts = 0;
        size_t blobs = 0;
        size_t inline_files = 0;
        size_t shared_blobs = 0;
    };
    BlobsListEvents blobs_list_events;

    /// Copies made by copyObjects(); not in the written objects of DiskObjectStorageTransaction.
    StoredObjects copied_objects;
    ObjectStoragePtr copied_objects_storage;
    bool keep_copied_objects = false;

    /// The pending copy record of this transaction (empty if it has made no copies). Written before the first S3 copy and
    /// updated by later copyObjects() calls; the commit multi removes it (CheckStat + Remove), dropCopiedObjects() transitions
    /// it to aborted. `copy_record_stat` is the (version, czxid) of the last write, used for the CheckStat.
    String copy_record_path;
    Coordination::Stat copy_record_stat;

    /// Writes (creates or updates) the pending copy record with `record_objects` before the S3 copies are made; throws on
    /// failure, in which case no copy is made. Updates `copy_record_path` and `copy_record_stat`.
    void writePendingCopyRecord(const StoredObjects & record_objects);

    std::vector<std::function<void()>> operations;
    bool replaying = false;
};

}
