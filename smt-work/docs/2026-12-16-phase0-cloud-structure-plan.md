# 第 0 步：把我们的 SharedMergeTree 搬到官方云结构

日期：2026-12-16（北京时间）。工作树：`/home/ham/work-clickhouse-smt/ClickHouse-cloud`，分支 `smt-cloud`，官方基线 `v26.8.65.19-lts`。
依据：`2026-12-16-no-official-changes-audit.md`（下称“核对报告”）。

叫法：
- **开关**：编译开关 `CLICKHOUSE_CLOUD`。
- **云块**：官方代码里被 `#if CLICKHOUSE_CLOUD` 包住的部分。
- **补回**：开源镜像删掉了私有内容，我们按官方调用处把它补回来。补回的行一律包在 `#if CLICKHOUSE_CLOUD` 里。
- **桩**：只为编译、链接通过的最小实现。

## 一、结论

1. 开关打开（根 `CMakeLists.txt:26` 改 1 行）。
2. 官方文件改动从第一版的 13 个文件变成 17 个文件。其中 16 条是“补回”，有官方出处；3 条是官方云块本身编译不过的最小修正（第二节第 17-19 条）。功能代码全部在我们自己的文件里。
3. 第一版 13 处改动里，撤掉 9 个文件的改动（盘层 5 个、设置 2 个、建表 1 个、`AsyncBlockIDsCache` 1 个），保留并改写 3 个（注册、`SYSTEM` 命令、CMake）。
4. 新增约 40 个文件，放在官方路径上（第四节）。其中和 SMT 有关的只有 `MetadataStorageFromKeeper`、两个空头文件、`DataPartStorageOnDiskFull` 的两个成员定义；其余是与 SMT 无关的桩。
5. 测试配置要换成盘类型 `s3_with_keeper`，并把云默认值改回开源默认（第六节）。

## 二、官方文件改动（第 0 步之后的全部）

行号按改动后的文件。每一处都包在 `#if CLICKHOUSE_CLOUD` 里（`CMakeLists.txt:26` 和几处 `#include "config.h"` 除外）。

| # | 文件:行 | 改动 | 出处（为什么是补回） |
|---|---|---|---|
| 1 | `CMakeLists.txt:26` | `set (CLICKHOUSE_CLOUD 0)` 改成 `1` | 官方注释 `:25` 说这个开关就是私有构建用的；核对报告 4.1：`-D` 盖不过它 |
| 2 | `src/CMakeLists.txt:143-145` | 收 `Disks/DiskObjectStorage/MetadataStorages/Keeper` | 云块 `MetadataStorageFactory.cpp:6` 包含 `.../Keeper/MetadataStorageFromKeeper.h`，`:173` 构造它；开源 CMake 不收这个目录 |
| 3 | `src/CMakeLists.txt:385-387` | 收 `Storages/SharedMergeTree`（第一版已有，改为包在开关里） | 云块 `FunctionsMergeTreePartInfo.cpp:5`、`BackupCoordinationReplicatedTables.cpp:5` 包含 `Storages/SharedMergeTree/*.h` |
| 4 | `IDataPartStorage.h:4-7`、`:397-402` | 4 个纯虚函数 `tryCommitTransaction`、`undoTransaction`、`serializeAuxiliaryInfo`、`deserializeAuxiliaryInfo`，和它们要的头文件 | 子类写了 `override`：`DataPartStorageOnDiskFull.h:51-54`、`DataPartStorageOnDiskPacked.h:91-92`、`:115-116`（核对报告 4.3 第 1 条） |
| 5 | `IMergeTreeDataPart.h:355-359` | 成员 `bool is_prewarmed` | `MergeFromLogEntryTask.cpp:412`、`MutateFromLogEntryTask.cpp:308`、`ReplicatedMergeTreeSink.cpp:747`（4.3 第 2 条） |
| 6 | `AccessControl.h:11`、`:45-47`、`:244-249` | 前向声明 `EnabledMaskingPolicies`；`getEnabledMaskingPolicies(user_id, enabled_roles)` | `ContextAccess.cpp:485`（4.3 第 3 条） |
| 7 | `ContextAccess.h:26-28` | 前向声明 `EnabledMaskingPolicies` | `ContextAccess.h:60`、`:229`、`:268`（4.3 第 4 条） |
| 8 | `MergeTreeData.h:49-51` | 包含 `Access/EnabledMaskingPolicies.h` | `MergeTreeData.h:1343`、`:1349` 用 `EnabledMaskingPoliciesPtr`；`MergeTreeDataSelectExecutor.cpp:1181`、`ReadFromMergeTree.cpp:1455`、`MergeTreeReadPoolBase.cpp:222` 调 `getAccess()->...` 却不包含 `ContextAccess.h`，只能经这个头文件拿到（4.3 第 4 条） |
| 9 | `Context.h:73-76`、`:1250-1255` | `setSnapshotMountProvenanceToPersist`、`setVersionToWaitSharedCatalog`、`getStatelessWorkersProvider` | `RestorerFromBackup.cpp:926`、`DatabasesCommon.cpp:428`、`DistributedPlanExecutor.cpp:1225`（4.3 第 5 条） |
| 10 | `ReadFromObjectStorageStep.h:50` | `UInt64 totalRows() const` | `makeDistributed.cpp:815`（4.3 第 6 条） |
| 11 | `StorageSet.h:5`、`:69-73` | 开关打开时 `StorageSet` 不加 `final` | `CollectSets.cpp:122` 把 `StorageSet *` `static_cast` 成 `StorageSharedSet *`，要求继承关系（4.3 第 7 条） |
| 12 | `IcebergMetadata.h:32-34`、`:234-237` | 成员 `compaction_enabled`、`iceberg_compaction_metadata_generator`；包含 `CompactionCloud.h` | `IcebergMetadata.cpp:475-483`；`:529` 调 `compactIcebergManifests`，而开源 `Compaction.h:12` 在开关打开时不声明它（4.3 第 8 条） |
| 13 | `RestorerFromBackup.h:5-8`、`:78-80` | 成员 `BackupInfo backup_info_for_restore` | `RestorerFromBackup.cpp:839` 用它，全树没有声明（核对报告漏了这一条，编译时发现） |
| 14 | `registerStorageMergeTree.cpp`（`:11-14`、`:218-232`、`:242-245`、`:1204-1216`、`:4728-4740`） | 认 `Shared*MergeTree`，构造 `StorageSharedMergeTree`，注册 `SharedMergeTree`、`SharedReplacingMergeTree` | 官方文档有 `ENGINE = SharedMergeTree`（web/04）；上游新版本同一文件有 SMT 云块（web/34:407-421，`local_group_settings_overrides`）；`InterpreterCreateQuery.cpp:1918` 已认 `Shared` 前缀。只有分派，没有功能 |
| 15 | `StorageSystemReplicas.cpp:16-19`、`:201-205` | 包含 `StorageSharedMergeTree.h`；把 SMT 表也收进 `system.replicas` | `StorageSystemReplicas.h:15`、`:24` 的状态池已带 `StorageSharedMergeTree`；池在这个 `.cpp` 里实例化，要 `dynamic_cast` 到它，必须有完整类型，所以私有版一定包含它并收 SMT 表 |
| 16 | `InterpreterSystemQuery.cpp:108-110`、`:198-200`、`:1776-1784`、`:1796-1805`、`:2237-2257` | `SYSTEM SYNC REPLICA`、`SYSTEM DROP REPLICA ... FROM TABLE/DATABASE` 分派给 SMT；`FROM ZKPATH` 遇到 SMT 路径报错 | 官方文档 web/04:138、:144、:150 让用户在 SMT 上用 `SYSTEM SYNC REPLICA ... LIGHTWEIGHT`；官方测试 `02438_sync_replica_lightweight.sql` 的标签理由写 SMT 上默认就是 LIGHTWEIGHT。`DROP REPLICA` 见第七节第 1 条 |

下面 3 处不是“补回声明”，而是官方云块照原样编译不过，只能改官方行（编译时发现，核对报告没有）。改法都是最小的：

| # | 文件:行 | 改动 | 为什么 |
|---|---|---|---|
| 17 | `BackupImpl.h:135-139` | 开关打开时 `getObjectKey` 加 `override` | `IBackup.h:126` 在云块里把它声明成虚函数，`BackupImpl` 的同名函数就覆盖了它；不写 `override` 触发 `-Winconsistent-missing-override`（警告当错误） |
| 18 | `BackupImpl.cpp:1690`、`:1697` | `if (use_archive)` 的分支加花括号 | 云块 `:1691-1695` 插在无花括号的 `if` 和 `else` 之间，`else` 失配，语法错误 |
| 19 | `MergeTreeData.h:1346` | 云块参数 `enabled_masking_policies` 加默认值 `nullptr` | `MergeTreeDataSelectExecutor.cpp:949` 只传 3 个参数调 `getAlterConversionsForPart` |

合计：17 个文件，约 180 行（`git diff --stat`）。

## 三、第一版 13 处改动怎么处理

| 第一版改动 | 处理 | 现在由谁做 |
|---|---|---|
| `IMetadataStorage.h`、`MetadataStorageFromDisk.{h,cpp}`、`MetadataStorageFactory.cpp`、`MetadataStorageWithPathWrapper.h`、`MetadataStorageFromCacheObjectStorage.h`（`keep_objects_on_remove`） | 撤掉 | 我们写的 `MetadataStorageFromKeeper`（官方云块注册的元数据类型 `keeper`，盘类型 `s3_with_keeper`）。引擎检查盘改成 `metadata_type == MetadataStorageType::Keeper`，写法同 `StorageReplicatedMergeTree.cpp:473` |
| `AsyncBlockIDsCache.cpp`（去掉守卫） | 撤掉 | 官方云块 `:4-6`、`:161-163` 已实例化 `AsyncBlockIDsCache<StorageSharedMergeTree>` |
| `MergeTreeSettings.cpp`、`SettingsChangesHistory.cpp`（3 个新表设置） | 撤掉 | `shared_merge_tree_parts_kill_delay_seconds` 改读官方服务器设置 `parts_kill_delay_period`（`ServerSettings.cpp:1362`，默认 30 秒）；`_merge_takeover_seconds`（1800）、`_max_parts_in_drop`（10000）改成引擎里的常量 |
| `InterpreterCreateQuery.cpp:904`（`replicated |= Shared`） | 撤掉 | 没有出处。影响：`enable_block_number_column`、`enable_block_offset_column` 在建表时从 `<merge_tree>` 取默认（核对报告 5.6） |
| `InterpreterCreateQuery.cpp:2737`（Replicated 库只许 Replicated 引擎） | 撤掉 | 没有出处。影响：打开 `database_replicated_allow_only_replicated_engine` 时建不了 SMT 表（默认关） |
| `registerStorageMergeTree.cpp` | 保留，包进开关 | 第二节第 14 条 |
| `InterpreterSystemQuery.cpp` | 保留，包进开关；删掉“`FROM DATABASE` 跳过 SMT 表”的策略 | 第二节第 16 条。`FROM DATABASE` 现在和 RMT 一样逐表删副本 |
| `src/CMakeLists.txt` | 保留，包进开关 | 第二节第 3 条 |

## 四、新文件（都在官方路径上）

和 SMT 有关：

| 文件 | 内容 |
|---|---|
| `Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.{h,cpp}` | 元数据类型 `keeper`。元数据仍放本地文件（内部一个 `MetadataStorageFromDisk`，路径同 `s3` 盘）；删文件只删元数据，从不删对象。事务包一层（`MetadataStorageFromKeeperTransaction`）：提交后把本地元数据放进待删队列的对象立刻移出队列，所以队列不增长、`waitBlobRemoval` 不空转（审查 R3-M1）。小文件不内联（`supportsInlineData()` 为假），空文件可以没有对象，`isTransactional()` 为假 |
| `Storages/SharedMergeTree/MergeMutateIntention.h`、`SharedMergeTreeMutationEntry.h` | 空头文件，官方云块只包含不使用；线 A 往里放内容 |
| `Storages/MergeTree/DataPartStorageOnDiskFullCloud.cpp` | `DataPartStorageOnDiskFull::tryCommitTransaction`、`undoTransaction` 的定义（照 `commitTransaction` 和 `DataPartStorageOnDiskPacked` 的同名函数） |
| `StorageSharedMergeTree.{h,cpp}` 增加 | `using ReplicatedStatus = ReplicatedTableStatus`、`getStatus()`：给 `system.replicas` |

与 SMT 无关的桩：

| 组 | 文件 |
|---|---|
| 共享库目录 | `Interpreters/SharedDatabaseCatalog.{h,cpp}`、`Databases/DatabaseShared.{h,cpp}`（`registerDatabaseShared`） |
| 掩码策略 | `Access/EnabledMaskingPolicies.{h,cpp}`（含 `AccessControl::getEnabledMaskingPolicies` 定义） |
| 备份 | `Backups/BackupResumeParams.h`（含 `BackupResumer` 声明）、`BackupResumer.cpp`、`BackupEncryptionSidecar.{h,cpp}`、`BackupsHelper.h`、`BackupLightweightSnapshot.cpp`（`IBackup`、`BackupImpl`、`BackupsWorker` 云成员的定义） |
| 系统日志 | `Interpreters/DistributedCacheLog.{h,cpp}`、`DistributedCacheServerLog.{h,cpp}` |
| HTTP | `Server/CloudReadinessHandler.{h,cpp}` |
| 分布式计划 | `Processors/QueryPlan/ReadFromMergeTreeAtWorker.{h,cpp}`、`ReadFromObjectStorageStepCloud.cpp`、`Server/StatelessWorker/StatelessWorkersProvider.h`、`StatelessWorkerAllocation.h`、`StatelessWorkerAllocation_fwd.h`、`Interpreters/ContextCloud.cpp`（`Context` 3 个云成员的定义） |
| 杂项 | `Core/KMS.{h,cpp}`、`Dictionaries/SystemDictionaryUUIDs.h`、`Common/Licensing/LicenseChecker.h`（空）、`Storages/ObjectStorage/S3/Serde.h`（空）、`Storages/StorageSharedSetJoin.{h,cpp}`、`Storages/StorageTimeSeriesCloud.cpp`、`Storages/ObjectStorage/DataLakes/Iceberg/CompactionCloud.{h,cpp}`、`Server/PrivatePrograms.cpp`（`main.cpp:100-108` 的 4 个程序入口） |

文件名的来源：头文件路径和类名都是官方云块里 `#include` 的原样。官方类成员定义所在的私有 `.cpp` 看不到名字，我们用 `<类名>Cloud.cpp` 或按功能命名（例如 `BackupLightweightSnapshot.cpp`）。程序入口在官方树里应在 `programs/<名>/`，那要改 `programs/CMakeLists.txt`，所以放在已编译的 `src/Server/`。

## 五、桩的规矩

1. 开关类判断返回“功能关闭”：例如 `SharedDatabaseCatalog::initialized()` 返回假，`ReadFromMergeTreeAtWorker::canCreateFrom()` 返回假，`getEnabledMaskingPolicies()` 返回空指针，`computeSnapshotMountProvenance()` 返回空指针。这样走的路径和开关关闭时一样。
2. 其余要真功能的函数一律抛 `NOT_IMPLEMENTED`，消息写“... is not supported in this build”。例如 `CREATE DATABASE ... ENGINE = Shared` 报未知引擎；配了 `distributed_cache_log` 的服务器在建这张日志表时报错。
3. 例外：备份加密边车（`BackupEncryptionSidecar`）在每次备份都会被调用，所以它表示“没有这个文件”：大小 0、不读不写、没有密钥信息。
4. 不编造行为。用到的常量有出处：`LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH = /clickhouse/snapshot/committed`（web/19:157），`ALL_GROUPS_CLUSTER_PREFIX = all_groups.`（`ClusterProxy/executeQuery.cpp` 的注释），`encryption_config.json`（`BackupImpl.h` 的注释）。`INTERNAL_DATABASE_TO_DROP` 没有出处，取空串（不会和任何库名相同）。

## 六、开关打开带来的行为变化，测试配置怎么改

| 变化 | 出处 | 测试配置 |
|---|---|---|
| `min_bytes_for_wide_part` 默认从 10 MiB 变成 1 GiB | `MergeTreeSettings.cpp:36-40` | 新配置把它设回 10485760 |
| `max_table_size_to_drop` 默认从 50 GB 变成 0（不限） | `Core/Settings.cpp:38-42` | 不改（测试不删大表） |
| 盘：`keep_objects_on_remove` 没有了 | 第三节 | 盘类型改 `s3_with_keeper`，去掉 `keep_objects_on_remove` |
| 待删块的对象等多久才删：表设置 300 秒 → 服务器设置 `parts_kill_delay_period`，默认 30 秒 | `ServerSettings.cpp:1362` | 两服务测试设回 300，和第一版一致 |
| `system.build_options` 报 `CLICKHOUSE_CLOUD=1`，部分官方 stateless 测试换期望 | `StorageSystemBuildOptions.cpp.in:76` | 对照组的期望可能变，比较时要注意 |
| Iceberg 的 `OPTIMIZE` 走云端压缩（这里是桩），开源压缩不编译 | `IcebergMetadata.cpp:474-484`、`Compaction.cpp:39` | 相关测试会失败 |

新配置文件（旧的没动，测试正在用）：
- `/home/ham/work-clickhouse-smt/test/server1-cloud.xml`、`server2-cloud.xml`：用 `CFG_SUFFIX=-cloud` 跑 `v1_test.sh`、`scale_test.sh`。
- `/home/ham/work-clickhouse-smt/test/stateless/server-stateless-cloud.xml`：`run_stateless.sh` 现在写死 `server-stateless.xml`，用新配置要改这一行。

## 七、要用户定的事

1. **`SYSTEM DROP REPLICA ... FROM ZKPATH` 的保护**（`InterpreterSystemQuery.cpp:1776-1784`）。它是一个检查，不是纯分派：遇到有 `manifests` 节点的路径就报错，避免按 RMT 的做法删我们的节点、留下对象。推荐：保留，因为去掉它会让这条命令删坏 SMT 表。备选：去掉，同时把我们的副本目录改名（不叫 `/replicas`），代价是改引擎的 Keeper 布局。`DROP REPLICA` 在官方 SMT 上存在的证据只有官方测试标签（`03919`、`03169` 标 `no-shared-merge-tree`），没有文档原文。
2. **两个常量**：合并接管 1800 秒、单次 DROP 最多 10000 个块，现在写死在引擎里。推荐：先写死。备选：读服务器配置键，代价是自造配置名。
3. **`SharedObjectRemover` 改不改名**：官方有 `SharedMergeTreePartsKiller*` 计数，但类名、文件名都是推断。推荐：不改，等有更硬的出处。
4. **`InterpreterCreateQuery.cpp:2737`**：撤掉后，打开 `database_replicated_allow_only_replicated_engine` 就建不了 SMT 表。推荐：接受（默认关）。

5. **第二节第 17-19 条**：官方云块照原样编译不过，我们做了最小修正。推荐：接受；它们不改任何行为。没有别的办法让开关打开后编译通过。

## 八、没做和没核实的

- 只编译，没跑任何测试（构建机上的对照组测试还在跑，不能占端口）。
- `MetadataStorageFromKeeper` 只做了“删元数据不删对象”。线 B（拦硬链接、拦未登记目录）、线 C（按目录生成键）的内容没放进去。
- 这个盘上的非 SMT 表（例如 stateless 对照组的 MergeTree）删块不删对象，S3 上会留下对象。和第一版一样。
- `getStatus()` 只填了只读、会话、路径、副本总数和活跃数；复制队列、日志相关的字段是 0。

## 用户决定

- 2026-12-16：引擎注册（含线 B 的 6 个变体）补回官方 `registerStorageMergeTree.cpp` 的云块，不在自己的文件里复制约 900 行参数解析（Q13）。
- 2026-12-16：ATTACH FROM / REPLACE / MOVE TO TABLE 的来源表和目标表都必须是 Shared 引擎，照官方（Q12）。
