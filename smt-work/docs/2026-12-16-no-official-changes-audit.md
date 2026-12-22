# 打开 CLICKHOUSE_CLOUD 开关、官方代码零改动：核对报告

日期：2026-12-16（北京时间）。只读核对。没改代码，没编译，没跑测试。
源码：`/home/ham/work-clickhouse-smt/ClickHouse-v1`，官方基线 `v26.8.65.19-lts`（下文行号都按这个标签，用 `git show v26.8.65.19-lts:<文件>` 读）。
我们的引擎：`src/Storages/StorageSharedMergeTree.{h,cpp}`、`src/Storages/SharedMergeTree/*`（共 9504 行）。

叫法：
- **开关**：编译开关 `CLICKHOUSE_CLOUD`。打开 = 值为 1。
- **云块**：被 `#if CLICKHOUSE_CLOUD` 包住的官方代码。共 89 个文件、188 行带这个宏（`src`、`programs`、`base` 下）。
- **甲类缺口**：云块用到的文件、类、函数，官方开源树里没有，但我们可以**新建文件**补上（新头文件、新类、官方类成员函数在新 `.cpp` 里的定义）。
- **乙类缺口**：云块用到的成员，**官方头文件的类定义里没有声明**。不改官方头文件就补不上。

---

## 一、结论

1. **做不到“开关打开、官方零改动、编译通过”。** 有两处卡住：
   - 开关本身：根目录 `CMakeLists.txt:26` 写死 `set (CLICKHOUSE_CLOUD 0)`，是普通变量；`CMakeLists.txt:16` 又设了 `CMP0126 NEW`。所以 `cmake -DCLICKHOUSE_CLOUD=1` 盖不过它。要么改这一行（官方文件），要么在 cmake 配置后改生成的 `config.h`（构建产物，每次重新配置都会被覆盖）。
   - 乙类缺口至少 8 处，分布在 7 个官方头文件（见第四节 4.3）。例如 `IMergeTreeDataPart` 没有 `is_prewarmed` 成员，但 `MergeFromLogEntryTask.cpp:412` 写 `part->is_prewarmed = true;`。这类缺口只能改官方头文件。
   - 这说明官方注释“byte-identical source files”（`CMakeLists.txt:25`）对这几个头文件不成立（**推断**：开源镜像删掉了私有声明）。
2. **最小改动量（推断，没编译验证）**：
   - 甲类：约 25 个新文件、约 1,200 行桩代码（只求编译和链接通过，云功能全部报“未实现”或关闭）。其中真正和 SMT 有关的只有 3 处：`StorageSharedMergeTree` 的接口对齐、`MetadataStorageFromKeeper`（盘的元数据）、两个空头文件。
   - 乙类：7 个官方头文件、约 20 行声明，加 `CMakeLists.txt:26` 一行。
3. **开关打开后，我们第一版改的 13 个官方文件里，只有 2 处被官方云挂接点覆盖**：
   - `AsyncBlockIDsCache.cpp` 的实例化：云块里已有（`AsyncBlockIDsCache.cpp:4-6`、`:161-163`）。
   - 盘层 5 个文件（`keep_objects_on_remove`）：云块注册了元数据类型 `keeper`，构造我们要写的 `MetadataStorageFromKeeper`（`MetadataStorageFactory.cpp:151-177`、`:264-266`）。“删元数据不删对象”可以全部放在这个类里。
   - 其余 6 处（注册、CMake、设置、SYSTEM SYNC/DROP REPLICA、建表的两处）没有云挂接点。注册可以用静态自注册（不改官方，但要复制约 900 行参数解析）；CMake 可以改放源文件位置绕开；设置可以改读服务器配置；SYNC/DROP REPLICA 找不到挂接点。
4. **最大的风险**：
   - 开关打开会改变很多与 SMT 无关的行为：`min_bytes_for_wide_part` 默认变成 1 GiB（`MergeTreeSettings.cpp:36-40`），`max_table_size_to_drop` 默认变成 0（`Core/Settings.cpp:38-42`），Iceberg 的 OPTIMIZE 改走不存在的后台压缩（`IcebergMetadata.cpp:474-484`），掩码策略、备份续传、加密边车、分布式计划、HTTP 处理器等都接到我们写的桩上。官方 stateless 测试会按“Cloud 构建”判断（`system.build_options` 里 `CLICKHOUSE_CLOUD=1`），一部分测试行为会变。
   - 乙类缺口证明私有树里官方头文件和开源树不同。我们按调用处推出的声明不一定和官方一致，以后合官方新版本时，这些声明是冲突点。
5. **推荐**：不追求“开关打开”。保留开关关闭，只借鉴云块里看到的结构和接口名（类名、文件位置、`keeper` 元数据类型、`MetaInKeeperCommitOptions` 提交接口、`ReplicatedStatus` 接口）。官方改动按第五节逐项压到最少。备选是打开开关并接受约 8 处官方头文件改动。要不要换方向，请用户定。

---

## 二、拼出的官方闭源目录树

标记：
- 【见】直接看到：云块（或其它开关块）里 `#include` 的路径，开源树里不存在。
- 【推】从符号推出：云块里调用了的类、函数，按调用处推出所在文件。
- 【猜】推断：只从设置名、ProfileEvents/CurrentMetrics 名、文档推出，可能存在。
- 只在 `ENABLE_DISTRIBUTED_CACHE` 等其它开关下才引用的，标【另开关】。本报告不要求补它们。

```
src/
├── Access/
│   └── EnabledMaskingPolicies.h            【见】MergeTreeData.cpp:19
│         class EnabledMaskingPolicies { bool hasPolicies(db, table) const;  ASTs getAlterCommands(db, table) const; }
│         using EnabledMaskingPoliciesPtr = std::shared_ptr<const EnabledMaskingPolicies>;
│         （调用处 MergeTreeData.cpp:7537-7538、:12376；ContextAccess.cpp:485 还要 AccessControl::getEnabledMaskingPolicies(user_id, enabled_roles)，属乙类）
├── Backups/
│   ├── BackupEncryptionSidecar.h           【见】BackupImpl.cpp:33（还要 USE_SSL）
│   │     class BackupEncryptionSidecar { explicit (BackupImpl &); size_t getFileSize(); void read(); bool existsInDestination();
│   │       size_t write(); KeyInfos getKeyInfos(); String fileName(); }   （BackupImpl.cpp:251、622、934、956、1659、1782）
│   ├── BackupResumeParams.h                【见】BackupFactory.h:13
│   │     struct BackupResumeParams { std::function<void()> check_owner; String timestamp_text;
│   │       bool continuing_existing_progress; std::function<bool()> metadata_published; }   （BackupImpl.cpp:489、504、995、1558）
│   ├── BackupResumer.{h,cpp}               【推】BackupImpl.cpp:280、BackupImpl.h:36
│   │     class BackupResumer { BackupResumer(BackupImpl &, const BackupResumeParams &); void openDestination(); }
│   ├── BackupsHelper.h                     【见】BackupsWorker.cpp:21、RestorerFromBackup.cpp:49、StorageSystemTables.cpp:10
│   │     LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH（BackupsWorker.cpp:728、817）
│   │     computeSnapshotMountProvenance(restore_settings, backup, backup_info, context, create_query, data_path_in_backup, source_table_uuid)
│   │       → 可判真假的“挂载来源”（RestorerFromBackup.cpp:838-844）
│   └── （官方类成员在私有 .cpp 里的定义）【推】
│         IBackup::getRemoteDiskName / getObjectKey / readRemoteFile（IBackup.h:116-160 只声明）
│         BackupImpl::copyFileToDiskByObjectKey（BackupImpl.h:132）
│         BackupsWorker::unlockSnapshot / openBackupForUnlockSnapshot（BackupsWorker.h:79、116）
├── Common/
│   └── Licensing/LicenseChecker.h          【见】executeQuery.cpp:101（只 include，云块里不调用）
├── Core/
│   └── KMS.h                               【见】DiskEncrypted.cpp:22、NamedCollectionsMetadataStorage.cpp:24
│         String decryptKeyUsingCloudKeyManagementService(config, config_prefix, key_path, config_key)  （DiskEncrypted.cpp:100）
├── Databases/
│   ├── DatabaseShared.h                    【见】DatabaseFactory.cpp:8
│   └── （注册函数）void registerDatabaseShared(DatabaseFactory &)   【推】registerDatabases.cpp:17-18、62-63
├── Dictionaries/
│   └── SystemDictionaryUUIDs.h             【见】StorageDictionary.cpp:22
│         SystemDictionaryUUIDs::instance().add(UUID) / remove(UUID)   （StorageDictionary.cpp:166、179）
├── Disks/DiskObjectStorage/MetadataStorages/
│   └── Keeper/MetadataStorageFromKeeper.{h,cpp}   【见】MetadataStorageFactory.cpp:6
│         构造：(String name, String zookeeper_name, String keeper_prefix, String key_compatibility_prefix,
│                ObjectStorageKeyGeneratorPtr key_generator, const AbstractConfiguration & config, String config_prefix, ContextPtr global)
│         （MetadataStorageFactory.cpp:173-174）；要实现 IMetadataStorage 的 23 个纯虚函数和一个事务类。
│         盘类型 s3_with_keeper（开源已注册，RegisterDiskObjectStorage.cpp:120）会选这个元数据类型（同文件 :72-73）。
├── DistributedCache/                       【另开关】src/CMakeLists.txt:67-71、395-398 有 add_subdirectory 和 add_object_library
│   ├── Utils.h                             【见】DiskObjectStorage.cpp:35（云块里只 include）；其余 include 点都在 ENABLE_DISTRIBUTED_CACHE 下
│   ├── DistributedCacheCommon.h、DistributedCacheRegistry.h   【另开关】
├── Server/
│   ├── CloudReadinessHandler.h             【见】HTTPHandlerFactory.cpp:17
│   │     HTTPRequestHandlerFactoryPtr createCloudHandlerFactory(IServer &, config, String prefix)      （:375）
│   │     HTTPRequestHandlerFactoryPtr createCloudMainHandlerFactory(IServer &, config, String name)    （:458）
│   ├── StatelessWorker/StatelessWorkersProvider.h       【见】DistributedPlanExecutor.cpp:20
│   │     provider->allocate(size_t) → StatelessWorkerAllocationPtr   （:1226）
│   ├── StatelessWorker/StatelessWorkerAllocation.h      【见】:21     getEndpoints() → {host, port} 列表（:1227-1228）
│   ├── StatelessWorker/StatelessWorkerAllocation_fwd.h  【见】DistributedPlanExecutor.h:15   StatelessWorkerAllocationPtr
│   └── DistributedCache/…                  【另开关】
├── Interpreters/
│   ├── SharedDatabaseCatalog.{h,cpp}       【见】14 个文件 include（见下面 4.2 第 2 组）
│   ├── DistributedCacheLog.h               【见】SystemLog.cpp:73、SystemLogBase.cpp:24   系统日志 distributed_cache_log
│   ├── DistributedCacheServerLog.h         【见】SystemLog.cpp:74、SystemLogBase.cpp:25   系统日志 distributed_cache_server_log
│   │     （两个日志名和元素名在 SystemLog.h:50-52、SystemLogBase.h:46-48 的宏里）
│   ├── FileCache/OvercommitFileCachePriority.h   【见】gtest_filecache.cpp:31（只在测试里）
│   └── TransactionManager / MergeTreeTransaction 的 SMT 部分   【猜】官方资料 web/34:7-130 是上游新版本，26.8 没有
├── Processors/QueryPlan/
│   └── ReadFromMergeTreeAtWorker.{h,cpp}   【见】makeDistributed.cpp:4
│         static bool canCreateFrom(const ReadFromMergeTree &); static std::unique_ptr<…Step> createFrom(ReadFromMergeTree &);
│         Strings getShardsForDistributedRead() const   （makeDistributed.cpp:1503、1510-1511）
│     （官方类成员定义）ReadFromObjectStorageStep::setDistributedRead / getShardsForDistributedRead / serialize / deserialize
│         【推】ReadFromObjectStorageStep.h:46-54 只声明
├── Storages/
│   ├── StorageSharedMergeTree.{h,cpp}      【见】ServerAsynchronousMetrics.cpp:42、AsyncBlockIDsCache.cpp:5；StorageSystemReplicas.h:15、24 前向声明
│   │     要求（模板实例化处推出）：getZooKeeper()、getZooKeeperPath()、getSettings()、getStorageID()、getContext()
│   │       （AsyncBlockIDsCache.cpp:63、86-91）；using ReplicatedStatus = ReplicatedTableStatus；
│   │       void getStatus(ReplicatedStatus &, bool with_zk_fields)（StatusRequestsPool.h:66、232-239）
│   ├── StorageSharedSetJoin.{h,cpp}        【见】ActionsVisitor.cpp:41、CollectSets.cpp:7
│   │     class StorageSharedSet { SetPtr getSet(ContextPtr) const; }（ActionsVisitor.cpp:1846-1847；CollectSets.cpp:121-122 要求它和 StorageSet 有继承关系，属乙类）
│   │     class StorageSharedJoin                【猜】引擎名 SharedJoin 出现在 ASTCreateQuery.cpp:764、ParserCreateQuery.cpp:1105
│   ├── ObjectStorage/S3/Serde.h            【见】S3/Configuration.h:11（只 include）
│   └── SharedMergeTree/
│       ├── MergeMutateIntention.h          【见】FunctionsMergeTreePartInfo.cpp:5（只 include）
│       ├── SharedMergeTreeMutationEntry.h  【见】BackupCoordinationReplicatedTables.cpp:5（只 include）
│       ├── PartsKiller（删 condemned 块的对象）            【猜】ProfileEvents SharedMergeTreePartsKiller*、SharedMergeTreeCondemnedParts*；
│       │                                                   ServerSettings parts_kill_delay_period、parts_killer_pool_size、parts_killer_max_condemned_parts_per_batch（ServerSettings.cpp:1362-1380）
│       ├── OutdatedPartsQuorumThread       【猜】MergeTreeSettings.cpp:1685-1691 的说明文字点名
│       ├── 虚拟块更新、领导选举            【猜】SharedMergeTreeVirtualPartsUpdates*；shared_merge_tree_max_parts_update_leaders_*、_leader_update_period_*
│       ├── 合并协调者、合并工人            【猜】shared_merge_tree_merge_coordinator_*、_merge_worker_*；SharedMergeTreeMergeMutationAssignment*
│       ├── 块清单（blobs list）            【猜】shared_merge_tree_use_blobs_list_for_parts；SharedMergeTreeBlobsList*
│       ├── 对象引用计数                    【猜】SharedMergeTreeBlobRefCounter*（ProfileEvents、CurrentMetrics）
│       ├── 快照块清理                      【猜】snapshot_cleaner_period、snapshot_cleaner_pool_size；SharedMergeTreeSnapshotParts*
│       ├── 副本集合                        【猜】shared_merge_tree_replica_set_max_lifetime_seconds；SharedMergeTreeReplicaSetUpdate*
│       ├── 节点间取块、元数据提示缓存      【猜】shared_merge_tree_interserver_http_*；SharedMergeTreeDataPartsFetchFromPeer*；shared_merge_tree_use_metadata_hints_cache
│       └── 系统日志走 SMT                  【猜】ServerSettings use_shared_merge_tree_log_pipeline
└── （官方类成员在私有 .cpp 里的定义）
      DataPartStorageOnDiskFull::tryCommitTransaction / undoTransaction（DataPartStorageOnDiskFull.h:51-52 只声明）【推】
      StorageTimeSeries::getInnerStorageIDs（StorageTimeSeries.h:113 只声明）【推】

programs/（主程序入口，main.cpp:100-108、188-196）【推】
  mainEntryClickHouseSharedMergeTreeGarbageCleaner、…ClearZooKeeperLocks、…SharedCatalogUtil、…Mangler；
  …DistributedCache【另开关】
```

CMake 里能看到的私有目录只有分布式缓存一项（`src/CMakeLists.txt:67-71`、`:395-398`，开关 `ENABLE_CLICKHOUSE_DISTRIBUTED_CACHE`）。`Storages/SharedMergeTree/` 在开源的 `src/CMakeLists.txt` 里没有对应的 `add_object_library`。**推断**：私有树的 `src/CMakeLists.txt` 也和开源不同。

### 我们的代码应放在哪里

| 我们现有 | 官方位置 | 怎么对齐 |
|---|---|---|
| `src/Storages/StorageSharedMergeTree.{h,cpp}`，类名 `StorageSharedMergeTree` | 同（【见】） | 保留。要补 `using ReplicatedStatus = ReplicatedTableStatus;` 和 `void getStatus(ReplicatedStatus &, bool with_zk_fields = true)`，否则开关打开时 `StorageSystemReplicas.h:24` 编译不过 |
| `src/Storages/SharedMergeTree/*.{h,cpp}` | 目录名同（【见】） | 头文件留在原处。`.cpp` 不能留在这里：这个目录不被 CMake 收集（见 3.2）。放到 `src/Storages/`（文件名加 `SharedMergeTree` 前缀），或在 `src/Storages/` 放一个汇总 `.cpp` 逐个 `#include` |
| 变更条目（第一版没有单独文件） | `SharedMergeTree/SharedMergeTreeMutationEntry.h` | 线 A 的变更条目放这个文件名 |
| 合并、变更的“意向”（第一版放在 `SharedPartEntry` 等） | `SharedMergeTree/MergeMutateIntention.h` | 线 A 的合并/变更任务描述放这个文件名 |
| `SharedObjectRemover`（删对象） | 【猜】PartsKiller，服务器级线程池 | 可改名对齐；参数改读 `parts_kill_delay_period` 等服务器设置 |
| 盘：`MetadataStorageFromDisk` + `keep_objects_on_remove` | `Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h`，盘类型 `s3_with_keeper` | 开关打开时必须写这个类；开关关闭时这个注册点不存在 |
| 引擎里查盘：`keepsObjectsOnRemove()`（`StorageSharedMergeTree.cpp:260`） | `getDataSourceDescription().metadata_type == MetadataStorageType::Keeper`（`StorageReplicatedMergeTree.cpp:473` 同样写法） | 改成按元数据类型判断 |
| 故障点 `smt_commit_write_zk_fail_*` 等 | 官方 `FailPoint.cpp` 已声明一批 `smt_*` | 继续用官方名字，不新加 |

---

## 三、总表

“今天”= 我们第一版对官方的改动。“挂接点”优先写开关打开后的官方云挂接点；没有就写开关关闭也能用的挂接点。

| 项 | 今天 | 挂接点 | 可行 | 代价 | 证据 |
|---|---|---|---|---|---|
| 0 开关本身 | — | 无。`set (CLICKHOUSE_CLOUD 0)` 是普通变量，`-D` 盖不过 | 否 | 改 `CMakeLists.txt:26` 一行，或配置后改生成的 `config.h` | `CMakeLists.txt:16`、`:25-26`；`src/Common/config.h.in:6` |
| 1 注册引擎（`registerStorageMergeTree.cpp`，+35 行） | 改官方 `isReplicated`、`create` | 26.8 无云分支。用静态自注册：我们的文件里用静态对象调 `StorageFactory::instance().registerStorage(...)` | 是 | 复制参数解析约 900 行（`create` 388-1221 + 辅助 106-387，都是 `static`） | `registerStorageMergeTree.cpp:215`、`:236`、`:388`；`StorageFactory.cpp:77-82`、`:274-277` |
| 2 CMake（`src/CMakeLists.txt` +1 行） | 加 `add_object_library(... Storages/SharedMergeTree)` | 无云挂接点。`.cpp` 放进已收集的 `src/Storages/` | 是 | 挪文件或加汇总 `.cpp`；不改官方 | `cmake/dbms_glob_sources.cmake:1-9`；`src/CMakeLists.txt:327-328`、`:363` |
| 3 三个新设置（`MergeTreeSettings.cpp`、`SettingsChangesHistory.cpp`） | 新增 3 个 `shared_merge_tree_*` | 无。改用已有服务器设置 `parts_kill_delay_period`；另两个改读服务器配置键 | 部分 | 表级 `SETTINGS` 不能再调这两个值 | `ServerSettings.cpp:1362`；`MergeTreeSettings.cpp:2278`（官方最后一个 SMT 设置） |
| 4 `AsyncBlockIDsCache.cpp`（去掉守卫） | 改官方 | **开关打开后已覆盖** | 是（仅开关打开） | 0 | `AsyncBlockIDsCache.cpp:4-6`、`:161-163` |
| 5 `InterpreterSystemQuery.cpp`（SYNC/DROP REPLICA，+46 行） | 改官方 | 无。26.8 该文件唯一的云块在 2883 行，与此无关 | 否 | 见第六节 | `InterpreterSystemQuery.cpp:1668-1669`、`:1778-1797`、`:2179-2236`、`:2882-2888` |
| 6a `InterpreterCreateQuery.cpp:904` `replicated |= Shared` | 改官方 | 无。只决定 `enable_block_number_column`、`enable_block_offset_column` 从 `<merge_tree>` 还是 `<replicated_merge_tree>` 取默认 | 是（换做法） | 我们的建表函数也统一用 `<merge_tree>`；两段配置不一致时和官方 SMT 可能不同（没核实官方怎么做） | `InterpreterCreateQuery.cpp:904-905`、`:928-929` |
| 6b 同文件 :2737 Replicated 库只许 Replicated 引擎 | 改官方 | 无。`castStorage<StorageReplicatedMergeTree>` 写死 | 否 | 设置 `database_replicated_allow_only_replicated_engine` 默认关（`Core/Settings.cpp:6525`）。开了就建不了 SMT 表 | `InterpreterCreateQuery.cpp:2737-2744` |
| 7 盘层 5 个文件（`keep_objects_on_remove`） | 改官方 | **开关打开后有**：元数据类型 `keeper` → 我们写 `MetadataStorageFromKeeper`。开关关闭时没有：盘工厂会被清空重注册 | 是（仅开关打开） | 新类约 600-900 行（推断） | `MetadataStorageFactory.cpp:151-177`、`:264-266`；`registerDisks.cpp:39-41`；`DiskObjectStorage.h:58` |
| A 线 A（变更） | 设计稿写明不改官方 | 不需要 | 是 | 0 | 线 A 设计稿第 7.15 节、第 583 行 |
| B1 注册 6 个变体 | 计划改注册文件 | 同第 1 项 | 是 | 每个变体一行注册 | 同第 1 项 |
| B2 `cloneAndLoadDataPart` 共享来源强制复制 | 计划改官方约 5 行 | 开关打开：在 `MetadataStorageFromKeeper` 的事务里拒绝“不属于 SMT 表目录”的硬链接 | 部分（推断） | 约 50 行；别的表从 SMT 表 ATTACH FROM 会报错，不会降级成复制 | 线 B 设计稿 2.3 |
| B3 普通 MergeTree 拒绝共享盘 | 计划改官方约 5 行 | 开关打开：`MetadataStorageFromKeeper` 拒绝在未登记目录下写 | 部分（推断） | 约 40 行；报错发生在建目录时，报错信息不如建表检查清楚 | 线 B 设计稿 2.3 |
| B4 `DDLAdjustingForBackupVisitor` 处理 Shared | 计划改官方约 5 行 | 覆盖虚函数 `applyMetadataChangesToCreateQueryForBackup` | 部分 | 约 30 行；`Replicated` 库不调这个函数（`DatabaseReplicated.cpp:2933`） | `DDLAdjustingForBackupVisitor.cpp:80-83`；`IStorage.h:283`；`DatabasesCommon.cpp:722` |
| B5 RESTORE 恢复上下文、丢弃钩子 | 计划改官方约 25 行 | 覆盖 `restoreDataFromBackup`，自己实现取块和挂接 | 是 | 复制约 200 行（`restorePartsFromBackup`、`RestoredPartsHolder` 是私有的） | `IStorage.h:289`；`MergeTreeData.h:1135`、`:1975-1983` |
| C1 键生成（盘层约 100 行） | 计划改官方 | 开关打开：放进 `MetadataStorageFromKeeper::generateObjectKeyForPath` 和它的登记接口 | 是（仅开关打开） | 在新类里，约 100 行 | `MetadataStorageFactory.cpp:166-174` |
| C2 多表 JOIN 改 GLOBAL、`IN` 关并行副本（约 30 行） | 计划改官方 | 无改写点。只能在我们的 `read()` 里发现“并行副本 + 另一张共享表”时拒绝 | 部分 | 少一部分查询能跑 | 线 C 设计稿 2.6 |
| C3 `PlannerJoinTree` | 已撤销 | — | — | 0 | 线 C 设计稿第 14、132 行 |

---

## 四、开关打开后缺什么

### 4.1 开关怎么打开

- `CMakeLists.txt:25-26`：`# This allows to compile some code conditionally in the private build while having byte-identical source files.` / `set (CLICKHOUSE_CLOUD 0)`。
- `CMakeLists.txt:16`：`set (CMAKE_POLICY_DEFAULT_CMP0126 NEW)`。普通变量优先，命令行 `-DCLICKHOUSE_CLOUD=1` 只设缓存变量，不起作用。
- `src/Common/config.h.in:6`：`#cmakedefine01 CLICKHOUSE_CLOUD`，生成 `config.h` 里的 `#define CLICKHOUSE_CLOUD 0`。
- 在编译参数里加 `-DCLICKHOUSE_CLOUD=1` 会和 `config.h` 的定义冲突（宏重定义）。不可行。
- 用 `CMAKE_PROJECT_INCLUDE` 注入脚本：它在 `project()` 结束时执行，早于第 26 行，会被覆盖。不可行。
- CMake 其它用到这个变量的地方只有 3 个第三方库：`contrib/aws-cmake/CMakeLists.txt:155`（KMS）、`contrib/azure-cmake/CMakeLists.txt:34`（Key Vault）、`contrib/google-cloud-cpp-cmake/CMakeLists.txt:6`（KMS 默认开）。`src/` 的 CMake 不看这个变量，**不会**自动加任何云目录。缺了文件只会在编译、链接时报错。
- 结论：要打开，只能改 `CMakeLists.txt:26`，或者每次配置后改生成的 `config.h`（构建脚本里做，第三方库的 KMS 部分不会跟着开）。

### 4.2 甲类缺口（新建文件能补）

按组件分组。“必需”= 对复刻 SMT 有用；“最小”= 可以先给桩；“无关”= 只为编译通过。行数是桩的估计。

| 组 | 要提供的符号（签名从调用处推出） | 官方作用（资料） | 对 SMT | 桩行数 |
|---|---|---|---|---|
| 1 SMT 引擎 | `StorageSharedMergeTree`：`ReplicatedStatus`、`getStatus(ReplicatedStatus&, bool)`、`getZooKeeper()`、`getZooKeeperPath()`（`StatusRequestsPool.h:66`、`:232-239`；`AsyncBlockIDsCache.cpp:63`、`:87`）；空头文件 `SharedMergeTree/MergeMutateIntention.h`、`SharedMergeTreeMutationEntry.h` | SMT 本体 | 必需 | 约 60（我们已有 `getZooKeeper`、`getZooKeeperPath`，`StorageSharedMergeTree.h:137-138`） |
| 2 共享库目录 `SharedDatabaseCatalog` | 静态：`initialized()`、`isDatabaseEngineSupported(String)`、`isInitialQuery(ContextPtr)`、`shouldReplicateQuery(ContextPtr, ASTPtr)`、`instance()`；常量 `INTERNAL_DATABASE_TO_DROP`、`ALL_GROUPS_CLUSTER_PREFIX`；成员 `tryExecuteDDLQuery(ASTPtr, ContextPtr)→BlockIO`、`undropTable(UUID, String)`、`alterDatabase(UUID, ASTPtr)→版本`、`tryGetStorageFromIntentions(StorageID, ContextPtr)→StoragePtr`、`getClusterName()`、`getCluster(String)→ClusterPtr`、`tryGetReplicasInfo(ClusterPtr)→ReplicasInfo`、`getClusterWithReplicasInfo(String)→pair<…, ReplicasInfo>`、`isTableInLocalDropOrDetachQueue(UUID)`、`shouldRestoreDatabase(ASTPtr)`、`createDatabaseRestoredFromBackup(name, query, context, restore_coordination, 毫秒)`。调用处：`DatabasesCommon.cpp:397-428`、`InterpreterAlterQuery.cpp:633-635`、`:714-718`、`InterpreterUndropQuery.cpp:71-73`、`DatabaseCatalog.cpp:751`、`:1228-1231`、`StorageSystemClusters.cpp:80-90`、`executeQuery.cpp(ClusterProxy):827-832`、`StorageKeeperMap.cpp:1166`、`:1952`、`RestorerFromBackup.cpp:577-619`、`AlterCommands.cpp:1143`、`registerQueueStorage.cpp:189`、`DatabaseMySQL.cpp:145`、`BackupEntriesCollector.cpp:443`；另要 `DatabaseShared.h` 和 `registerDatabaseShared(DatabaseFactory&)` | Shared 库引擎：DDL 走 Keeper 同步到所有服务（web/05、web/06、web/65） | 最小（`initialized()` 返回假，其余报错） | 约 170 |
| 3 盘元数据 `MetadataStorageFromKeeper` | 见第二节目录树 | 官方 SMT 盘：元数据在 Keeper（local/00-index.md 第 3.1 节 1-6 条）；提交接口 `MetaInKeeperCommitOptions{need_rollback_blobs, may_retry, zookeeper, additional_requests}`（`DiskCommitTransactionOptions.h:18-31`） | 必需（第 7 项、线 B、线 C 都靠它） | 桩约 250；真实约 600-900 |
| 4 掩码策略 | `EnabledMaskingPolicies`、`EnabledMaskingPoliciesPtr` | 列掩码（`MaskingPolicy` 实体开源已有，`Access/MaskingPolicy.h:30`） | 无关 | 约 40（另有乙类） |
| 5 备份 | `BackupResumeParams`、`BackupResumer`、`BackupEncryptionSidecar`、`BackupsHelper.h`（常量、`computeSnapshotMountProvenance`）、`IBackup` 3 个虚函数定义、`BackupImpl::copyFileToDiskByObjectKey`、`BackupsWorker::unlockSnapshot`、`openBackupForUnlockSnapshot` | 可续传备份、加密边车、轻量快照（web/19） | 最小（报“未实现”） | 约 200 |
| 6 系统日志 | `DistributedCacheLog`、`DistributedCacheServerLog` 和两个元素类（要能被 `SystemLog<>` 模板实例化：`getName`、`getColumnsDescription`、`appendToBlock` 等） | 分布式缓存日志 | 无关 | 约 150 |
| 7 HTTP | `createCloudHandlerFactory`、`createCloudMainHandlerFactory` | 云就绪探针 | 无关 | 约 20 |
| 8 分布式计划 | `ReadFromMergeTreeAtWorker`、`StatelessWorkersProvider`、`StatelessWorkerAllocation(_fwd)`、`ReadFromObjectStorageStep` 4 个成员定义 | 无状态工人节点读共享存储（web/02、web/16） | 无关 | 约 150 |
| 9 杂项 | `Core/KMS.h`（`decryptKeyUsingCloudKeyManagementService`）、`SystemDictionaryUUIDs`、`LicenseChecker.h`、`S3/Serde.h`（空）、`StorageTimeSeries::getInnerStorageIDs` 定义、`DataPartStorageOnDiskFull::tryCommitTransaction/undoTransaction` 定义、`StorageSharedSet`（见乙类）、5 个 `mainEntry…` | KMS 解密、系统字典、许可、程序入口 | 无关 | 约 150 |
| 合计 | 约 25 个文件 | | | 约 1,200 |

### 4.3 乙类缺口（必须改官方头文件）

逐条核过：在 `v26.8.65.19-lts` 全树 `git grep` 找不到声明。

| # | 缺的声明 | 用的地方 | 应在的官方文件 |
|---|---|---|---|
| 1 | `IDataPartStorage` 的虚函数 `tryCommitTransaction(const TransactionCommitOptionsVariant&)`、`undoTransaction()`、`serializeAuxiliaryInfo(WriteBuffer&) const`、`deserializeAuxiliaryInfo(ReadBuffer&)` | 子类写了 `override`：`DataPartStorageOnDiskFull.h:51-54`、`DataPartStorageOnDiskPacked.h:91-92`、`:115-116`；基类只有 `commitTransaction` 等（`IDataPartStorage.h:377-392`） | `Storages/MergeTree/IDataPartStorage.h` |
| 2 | 成员 `is_prewarmed` | `MergeFromLogEntryTask.cpp:412`、`MutateFromLogEntryTask.cpp:308`、`ReplicatedMergeTreeSink.cpp:747` | `Storages/MergeTree/IMergeTreeDataPart.h` |
| 3 | `AccessControl::getEnabledMaskingPolicies(user_id, enabled_roles)` | `ContextAccess.cpp:485` | `Access/AccessControl.h` |
| 4 | 类型 `EnabledMaskingPolicies`、`EnabledMaskingPoliciesPtr` 在头文件里未声明（没有前向声明，也没有 include） | `ContextAccess.h:60`、`:229`、`:268`；`MergeTreeData.h:1343`、`:1349` | `Access/ContextAccess.h`、`Storages/MergeTree/MergeTreeData.h`（也可用编译参数 `-include` 强制带一个声明头，属构建配置，不算改源文件，但很别扭） |
| 5 | `Context::setSnapshotMountProvenanceToPersist`、`setVersionToWaitSharedCatalog`、`getStatelessWorkersProvider` | `RestorerFromBackup.cpp:926`、`DatabasesCommon.cpp:428`、`DistributedPlanExecutor.cpp:1225` | `Interpreters/Context.h` |
| 6 | `ReadFromObjectStorageStep::totalRows()` | `makeDistributed.cpp:815` | `Processors/QueryPlan/ReadFromObjectStorageStep.h` |
| 7 | `StorageSharedSet` 要和 `StorageSet` 有继承关系，但 `StorageSet` 是 `final` | `CollectSets.cpp:122` 的 `static_cast<StorageSharedSet *>(storage_set)`，`storage_set` 是 `StorageSet *`（`CollectSets.cpp:78`）；`StorageSet.h:68` | `Storages/StorageSet.h` |
| 8 | `IcebergMetadata` 成员 `compaction_enabled`、`iceberg_compaction_metadata_generator` | `IcebergMetadata.cpp:475-483`（仅 `USE_AVRO`） | `Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h`（关掉 Avro 可避开，但丢 Avro、Iceberg） |

### 4.4 开关打开后与 SMT 无关的行为变化

- `MergeTreeSettings.cpp:36-40`：`min_bytes_for_wide_part` 默认 1 GiB（开源是另一个值）。
- `Core/Settings.cpp:38-42`：`max_table_size_to_drop` 默认 0。
- `IcebergMetadata.cpp:474-484`：Iceberg 的 OPTIMIZE 改走后台压缩；开源的 `Compaction.cpp`（`Compaction.cpp:39-1478`）整段不编译。
- `SYSTEM DROP DISK METADATA CACHE` 从“未实现”变成要权限（`InterpreterSystemQuery.cpp:2882-2888`）。
- `ReplicatedMergeTreeSink.cpp:747` 等处置 `is_prewarmed`，影响缓存预热（推断）。
- 测试：`system.build_options` 报 `CLICKHOUSE_CLOUD=1`（`StorageSystemBuildOptions.cpp.in:76`），几个官方 stateless 测试按这个值换期望（例如 `04499_system_cluster_access_types.sh:83`）。

---

## 五、逐项明细（13 处官方改动 + 三条线）

### 5.1 注册引擎

- 26.8 的 `registerStorageMergeTree.cpp` 没有云块（全树云块清单里没有这个文件）。官方资料 web/34:407-421 引的云块（`local_group_settings_overrides`）是上游新版本，26.8 没有。所以开关打开也帮不上。
- 静态自注册可行：
  - `StorageFactory::instance()` 是函数内静态对象（`StorageFactory.cpp:274-277`），静态初始化时调用安全。
  - `registerStorage` 只在名字重复或缺 `has_builtin_setting_fn` 时报错（`StorageFactory.cpp:77-82`）。我们的名字不重复。
  - `StorageFactory` 没有清空注册表的函数。对比：盘、对象存储、元数据三个工厂会在 `registerDisks.cpp:39-41` 清空。
  - 对象库直接链接 `.o`，静态对象不会被链接器丢掉。
  - 注意：静态初始化里抛异常会直接终止进程，注册函数里不能抛。
- 官方解析函数拿不到：`create`（`:388`）、`isReplicated`（`:215`）、`extractZooKeeperPathAndReplicaNameFromEngineArgs`（`:236`）等都是 `static`。只有 `extractZooKeeperPathFromReplicatedTableDef`（`:351`）导出，但它只认 `Replicated` 开头，对 SMT 返回空。
  - 影响：`BackupEntriesCollector.cpp:845` 记录的 `replicated_table_zk_path` 对 SMT 表为空。我们的备份走自己的 `backupData`，影响要在线 B 实现时核实（没核实）。
- 运行时可以取到官方创建函数（`StorageFactory::instance().getAllStorages()`），但它会构造 `StorageMergeTree` 或 `StorageReplicatedMergeTree`，构造时会建目录、加载块、连 Keeper。不推荐。
- 结论：复制解析代码约 900 行，放我们自己的文件，按 26.8 冻结。变体（Replacing、Summing 等）每个加一行注册。

### 5.2 CMake

- `cmake/dbms_glob_sources.cmake:1-9`：`add_headers_and_sources` 只收 `<目录>/*.h`、`<目录>/*.cpp`，不递归。
- `src/CMakeLists.txt:327-328`：`add_object_library` 就是 `add_headers_and_sources(dbms <目录>)`。`:363` 收 `Storages`，`:373` 收 `Storages/MergeTree`。
- 所以 `src/Storages/SharedMergeTree/*.cpp` 不会被编译。头文件放哪里都行（include 根是 `src/`）。
- 做法一：`.cpp` 挪到 `src/Storages/`，例如 `src/Storages/SharedMergeTreeCommit.cpp`。做法二：在 `src/Storages/` 放一个 `StorageSharedMergeTreeSources.cpp`，逐个 `#include "SharedMergeTree/xxx.cpp"`。做法二保留目录结构，但成了一个大编译单元，匿名命名空间里的同名函数会冲突。推荐做法一。

### 5.3 设置

官方 26.8 已声明、和 SMT 有关的设置（全部“只在 Cloud 生效”，开源只声明）：

- MergeTree 表设置 52 个 `shared_merge_tree_*`（`MergeTreeSettings.cpp`，最后一个在 `:2278`）。和我们相关的：`shared_merge_tree_inactive_replica_cutoff_seconds`（`:1685`，不活跃副本多久还挡清理）、`shared_merge_tree_enable_automatic_empty_partitions_cleanup`、`shared_merge_tree_empty_partition_lifetime`、`shared_merge_tree_max_suspicious_broken_parts(_bytes)`、`shared_merge_tree_memo_ids_remove_timeout_seconds`（插入去重编号保留多久）、`shared_merge_tree_idle_parts_update_seconds`、`shared_merge_tree_initial/max_parts_update_backoff_ms`、`shared_merge_tree_disable_merges_and_mutations_assignment`、`shared_merge_tree_enable_coordinated_merges` 及 `_merge_coordinator_*`、`_merge_worker_*`。
- 查询设置：`shared_merge_tree_sync_parts_on_partition_operations`（`Core/Settings.cpp:8550`）、`shared_merge_tree_sequential_consistency_*` 3 个、`restore_replicated_merge_tree_to_shared_merge_tree`、`database_shared_drop_table_delay_seconds`、`cloud_mode`（`:6542`）、`cloud_mode_engine`（`:6547`）。
- 服务器设置：`parts_kill_delay_period`（`ServerSettings.cpp:1362`，默认 30 秒，“彻底删除 SMT 块的周期”）、`parts_kill_delay_period_random_add`、`parts_killer_pool_size`、`parts_killer_max_condemned_parts_per_batch`（`:1371`）、`snapshot_cleaner_period`、`snapshot_cleaner_pool_size`、`keeper_multiread_batch_size`、`use_shared_merge_tree_log_pipeline`。

我们的 3 个设置怎么对：

| 我们的设置 | 官方已有 | 建议 |
|---|---|---|
| `shared_merge_tree_parts_kill_delay_seconds`（300 秒） | `parts_kill_delay_period`（服务器级，30 秒）+ `_random_add` | 改读服务器设置。默认值不同：官方 30 秒，我们 300 秒；推荐照官方，在部署配置里设 300 |
| `shared_merge_tree_merge_takeover_seconds`（1800 秒） | 无对应。官方用合并协调者，不按时间接管 | 读服务器配置键，例如 `<shared_merge_tree><merge_takeover_seconds>`（`getContext()->getConfigRef()`），或写死常量 |
| `shared_merge_tree_max_parts_in_drop`（10000） | 无对应（`parts_killer_max_condemned_parts_per_batch` 管删对象的批，不是 DROP 事务） | 同上，读配置键或写死 |

表级 `SETTINGS` 不能用这两个名字：未知设置名会被 `MergeTreeSettings` 拒绝。不改官方就没有办法。

### 5.4 AsyncBlockIDsCache

- 开关打开：`AsyncBlockIDsCache.cpp:4-6` include 我们的头文件，`:161-163` 实例化 `AsyncBlockIDsCache<StorageSharedMergeTree>`。我们的类已有它要的函数。覆盖。
- 开关关闭：模板定义在 `.cpp` 里（`.h` 只有声明，`AsyncBlockIDsCache.h:12-35`），我们的文件里不能实例化。只能自己在 Keeper 里查去重编号（不走缓存，每次插入多一次读）。

### 5.5 SYSTEM SYNC REPLICA、SYSTEM DROP REPLICA

26.8 未改官方时，我们的表（`supportsReplication()` 为真，但不是 `StorageReplicatedMergeTree`）会这样：

| 命令 | 结果 | 证据 |
|---|---|---|
| `SYSTEM SYNC REPLICA t`（含 `LIGHTWEIGHT`、`STRICT`、`PULL`） | 报 `BAD_ARGUMENTS`：“Table … is not replicated” | `:2179-2216` 只认 `castStorage<StorageReplicatedMergeTree>`；`:2235-2236` |
| `SYSTEM DROP REPLICA 'r' FROM TABLE t` | 报 `BAD_ARGUMENTS`：“Table … is not replicated” | `:1668-1669`、`:1778-1782` |
| `SYSTEM DROP REPLICA 'r' FROM DATABASE d` | 静默跳过我们的表 | `:1799-1803` |
| `SYSTEM DROP REPLICA 'r' FROM ZKPATH '<我们表的路径>'` | **危险**：路径下有 `/replicas` 就当作 RMT 表；副本没有 `is_active` 节点就调 `StorageReplicatedMergeTree::dropReplica` 删 `/replicas/r`。我们的布局也用 `/replicas`（例如 `StorageSharedMergeTree.cpp` 有多处 `"replicas"`） | `:1757-1776` |

- 开关打开也一样：该文件唯一的云块在 `:2882-2888`，与此无关。
- 别的通用入口：`SYSTEM WAIT LOADING PARTS` 认 `MergeTreeData`，但调的 `waitForOutdatedPartsToBeLoaded` 不是虚函数（`:2238-2253`；`MergeTreeData.h:1532`）。没找到可覆盖的虚函数。
- 结论：找不到挂接点。见第六节。

### 5.6 建表的两处

- `:904`：只决定 `enable_block_number_column`、`enable_block_offset_column` 两个设置在建表时从哪段服务器配置取默认（`:904-905`、`:928-929`）。去掉改动后，SMT 取 `<merge_tree>`。我们的注册函数也取 `<merge_tree>`，就前后一致。只有管理员把两段配成不同值时才有差别。
- `:2737`：设置 `database_replicated_allow_only_replicated_engine` 打开时，Replicated 库里只能建 `StorageReplicatedMergeTree`。默认关（`Core/Settings.cpp:6525`，Cloud 默认开）。没有挂接点。改 `storesDataOnDisk()` 返回假能绕过，但这个虚函数在官方有 31 处使用，不能乱改。
- 开关打开：`InterpreterCreateQuery.h:150-153`、`:220-222` 声明了 `convertTableEngineForCloud`、`allowPreserveEngine`，但 `.cpp` 里没有调用，不是挂接点。
- 已有的通用识别：`InterpreterCreateQuery.cpp:1432`（临时表拒绝 Shared）、`:1918`（`isReplicated` 认 `Shared` 开头）、`DatabaseReplicated.cpp:1258`、`:1561`，这些不用改。

### 5.7 盘层

- 开关关闭：没有挂接点。
  - 元数据工厂、盘工厂都是函数内静态对象，可以静态注册；但 `registerDisks` 会先 `clearRegistry()`（`registerDisks.cpp:39-41`），静态注册的类型会被清掉。
  - `unlockSharedData` 只管零拷贝那条删块路径，不管临时目录、删表、截断、失败清理等别的删除路径（第一版已核实，本稿不展开）。
- 开关打开：元数据类型 `keeper` 由官方注册（`MetadataStorageFactory.cpp:151-177`、`:264-266`），盘类型 `s3_with_keeper` 自动选它（`RegisterDiskObjectStorage.cpp:72-73`、`:120`）。官方已有的配套：
  - RMT 拒绝这种盘（`StorageReplicatedMergeTree.cpp:472-475`）。
  - 这种盘关闭零拷贝（`DiskObjectStorage.h:54-59`）。
  - 分区命令对它放行（`MergeTreeData.cpp:8389-8393`）。
- 我们写 `MetadataStorageFromKeeper`：
  - 元数据可以先放本地（类里自己按配置建一个本地元数据存储并转发），不必真放 Keeper。名字和官方一致，内容是我们的实现。
  - “删元数据不删对象”：`getBlobsToRemove` 永远返回空（`IMetadataStorage.h:328`）。
  - 硬链接只在登记过的 SMT 表目录之间允许（线 B 的 B2）。
  - 未登记目录不许写（线 B 的 B3）。
  - 键生成按目录登记（线 C 的 C1）。
  - 以后要做“块元数据和表的 Keeper 请求一个 multi 提交”，接口已在开源：`MetaInKeeperCommitOptions::additional_requests`（`DiskCommitTransactionOptions.h:18-31`），事务 `tryCommit`。
- 引擎里检查盘：改成 `metadata_type == MetadataStorageType::Keeper`。

### 5.8 三条线

- 线 A：设计稿写明不改官方（第 26、583 行）。`always_use_copy_instead_of_hardlinks` 那条已放弃（第 424 行）。无需处理。
- 线 B：
  - 注册 6 个变体，同 5.1。
  - `cloneAndLoadDataPart`、普通表拒绝共享盘：开关打开时放进 `MetadataStorageFromKeeper`（推断，要核实硬链接在盘事务里走哪个函数）。开关关闭时没有挂接点。
  - `DDLAdjustingForBackupVisitor`（`:80-83` 只认 `Replicated…MergeTree`）：覆盖 `applyMetadataChangesToCreateQueryForBackup`。`Atomic`、`Ordinary` 库会调它（`DatabasesCommon.cpp:722`）；`Replicated` 库不调（`DatabaseReplicated.cpp:2933`）。部分可行。
  - RESTORE 上下文：覆盖 `restoreDataFromBackup`（`IStorage.h:289`），自己写取块和挂接，不用基类的 `restorePartsFromBackup`。可行，复制约 200 行。
  - 官方已有可用的：`restore_replicated_merge_tree_to_shared_merge_tree`，恢复时把 `Replicated` 换成 `Shared`（`RestorerFromBackup.cpp:886-891`）。
- 线 C：
  - 键生成：同 5.7，开关打开时可行。
  - 多表 JOIN、`IN` 子查询：没有改写挂接点。只能在我们的 `read()` 里拒绝（`read` 拿得到查询树，能看出有没有第二张共享表；推断，没核实）。
  - `make_distributed_plan`：官方 `ReplicatedReadImplementation.cpp:40` 用 `isSharedStorage()` 判断，开关打开后 `makeDistributed.cpp:1498-1517` 会走 `ReadFromMergeTreeAtWorker`（我们给桩）。我们继续拒绝。

---

## 六、找不到挂接点的功能

每项先写推荐。

1. **开关本身**（`CMakeLists.txt:26`）
   - 推荐：不打开开关。
   - 备选甲：改这一行（官方 1 行）。
   - 备选乙：构建脚本在配置后改生成的 `config.h`。代价：不改源文件，但每次重新配置都要重做；第三方库的 KMS 部分不开。

2. **乙类 8 处头文件声明**（只在开关打开时出现）
   - 推荐：不打开开关，就没有这些缺口。
   - 备选：改 7 个官方头文件，约 20 行；关 Avro 可少改 1 个。

3. **SYSTEM SYNC REPLICA**
   - 推荐：不支持这个命令，文档里写替代做法：
     - 读一致：`select_sequential_consistency = 1`，由我们的 `read()` 先同步再读。官方文档推荐的第一选择就是它（web/04:134-138）。
     - 元数据：同节点同会话已是最新。
   - 备选：保留官方 1 处改动（约 46 行）。代价：违反“零改动”。
   - 和官方 SMT 文档的差距：文档在 web/04:138、:144、:150 推荐 `SYSTEM SYNC REPLICA … LIGHTWEIGHT`。相关官方 stateless 测试会失败。

4. **SYSTEM DROP REPLICA**
   - 推荐：
     - 不支持 `FROM TABLE` 和 `FROM DATABASE`。
     - 不活跃副本由引擎按 `shared_merge_tree_inactive_replica_cutoff_seconds`（官方已有，`MergeTreeSettings.cpp:1685`）自动清理。
     - **必须同时改我们的 Keeper 布局**：副本目录不叫 `/replicas`，并且不建 `/dropped`。这样 `FROM ZKPATH` 会报“does not look like a table path”（`InterpreterSystemQuery.cpp:1761-1765`），不会删我们的节点。
   - 备选：保留官方改动（同上 46 行里的一部分）。
   - 代价：用户不能手动摘掉坏副本，只能等超时。

5. **Replicated 库只许 Replicated 引擎**（`InterpreterCreateQuery.cpp:2737`）
   - 推荐：不处理。这个设置默认关；文档写明开了它就建不了 SMT 表。
   - 备选：保留官方 2 行改动。

6. **表级设置**（接管时间、单次 DROP 块数上限）
   - 推荐：改读服务器配置键。
   - 备选：保留官方设置改动（`MergeTreeSettings.cpp` + `SettingsChangesHistory.cpp`，15 行）。

7. **开关关闭时的盘层**（“删元数据不删对象”、线 C 键生成、线 B 两处拦截）
   - 推荐：如果不打开开关，就保留第一版盘层的 5 个官方文件改动，线 C 的键生成也在这里改（约 100 行）。
   - 备选：打开开关，全部放进 `MetadataStorageFromKeeper`（新类约 600-900 行），代价是第 1、2 条。

8. **线 C 多表并行副本的改写**
   - 推荐：在我们的 `read()` 里拒绝这类查询。
   - 备选：改官方约 30 行。

---

## 七、没核实的地方

- 全部结论来自读代码。没有编译，所以 4.2、4.3 的清单可能漏项。真正打开开关编译一次才能确认。
- `MetadataStorageFromKeeper` 里拦硬链接、拦未登记目录的做法，没有核实 `cloneAndLoadDataPart` 和建表时盘事务调用的具体函数。
- 官方 SMT 在 `<merge_tree>` 和 `<replicated_merge_tree>` 两段配置里取哪段，没有资料。
- 私有树的 `registerStorageMergeTree.cpp`、`InterpreterSystemQuery.cpp`、`StorageSystemReplicas.cpp` 怎么接 SMT，开源里看不到。例如 `StorageSystemReplicas.cpp:197` 只收 RMT 表，所以开关打开后 `system.replicas` 也不会列出 SMT 表。
