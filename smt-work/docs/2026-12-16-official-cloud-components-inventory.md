# 官方闭源云组件清单（SharedMergeTree 和盘元数据层之外）

日期：2026-12-16（北京时间）。只读调研：没改代码，没动 git，没编译，没跑测试。
源码：`/home/ham/work-clickhouse-smt/ClickHouse-cloud`，官方基线 `v26.8.65.19-lts`。下文 `文件:行` 都按这个标签（`git show v26.8.65.19-lts:<文件>`）。
我们的桩：`git diff v26.8.65.19-lts HEAD`（第 0 步，见 `2026-12-16-phase0-cloud-structure-plan.md` 第四节）。

叫法：
- **开关**：编译开关 `CLICKHOUSE_CLOUD`。**云块**：被它包住的官方代码。
- **另一个开关**：`ENABLE_DISTRIBUTED_CACHE`，由 CMake 选项 `ENABLE_CLICKHOUSE_DISTRIBUTED_CACHE` 控制（`src/CMakeLists.txt:67-71`、`:249-253`、`:395-398`），和 `CLICKHOUSE_CLOUD` 无关。
- **整文件替换**：开源文件里直接写死“只在 Cloud 可用”并抛错，没有云块。私有版必定换了这个文件（推断）。
- 证据等级：**【见】** 直接看到（云块里的 `#include`、调用、官方文档原文）；**【推】** 从符号推出（调用处推出签名、文件位置）；**【猜】** 推断（只从设置名、计数器名、配置段名推出）。
- 和 SMT 的关系：**SMT 必需**（没有它 SMT 不能用）；**SMT 功能用到**（SMT 的某个官方功能要靠它）；**无关**。
- 不在本清单：SMT 引擎本体、`MetadataStorageFromKeeper` 和盘元数据缓存（另两位负责）。

---

## 一、结论

1. **SMT 之外的闭源组件共 15 组。没有一组是“SMT 必需”。** 第 0 步的桩已经让它们全部编译通过、功能关闭，SMT 照常可用。
2. **和 SMT 功能有关的有 6 组**：建表引擎改写、轻量快照、共享库目录（Shared 库引擎）、SharedSet/SharedJoin、系统日志走 SMT、SMT 垃圾清理程序。其余 9 组和 SMT 无关。
3. **推荐顺序**（第五节）：先做 2 组小而直接的——建表引擎改写（约 150 行）、轻量快照（约 2,000 行）；再做共享库目录（最大，约 6,000-10,000 行）；与 SMT 无关的按需要再定。
4. **私有代码不只在云块里。** 至少 4 处是整文件替换或缺调用点：掩码策略的 3 个解释器、JWT 认证、`convertTableEngineForCloud` 的调用点、开源 Iceberg 压缩被整段关掉。做这些就要改官方文件，超出“只补回被删的声明”的规矩，要用户定（第六节第 2 条）。
5. **分布式缓存是最大的一组**（单独的缓存服务、协议、读写缓冲、3 张系统表、一个程序入口），开关也不同。用户已定全部照官方实现；推荐放在最后做（第六节第 3 条）。
6. 规模全部是推断：按调用处要的接口和开源里同类代码的行数估的，没有官方代码可比。

---

## 二、总表

规模：**小** < 500 行，**中** 500-3,000 行，**大** > 3,000 行（推断）。第 0 步状态：**桩**（编译过、功能关闭或报“未实现”），**无**（没写）。

| # | 组件 | 做什么（重构） | 证据 | 和 SMT | 第 0 步 | 规模 | 优先级 |
|---|---|---|---|---|---|---|---|
| 1 | 建表引擎改写 | `ENGINE = MergeTree` 自动改成 `SharedMergeTree`（`cloud_mode_engine` = 2） | 【见】声明；【推】调用点 | SMT 功能用到 | 无 | 小 | P0 |
| 2 | 轻量快照 | 备份只记 SMT 块的对象键，Keeper 里给块加锁；解锁；挂载式恢复 | 【见】 | SMT 功能用到 | 桩 | 中 | P0 |
| 3 | 共享库目录 + Shared 库引擎 | 库、表元数据全放 Keeper，DDL 一个 multi 提交，所有服务按版本追平 | 【见】 | SMT 功能用到 | 桩 | 大 | P1 |
| 4 | SharedSet / SharedJoin | Set、Join 表的数据放共享存储（内表），多服务共用 | 【见】【推】 | SMT 功能用到（内表推断是 SMT） | 桩 | 中 | P1 |
| 5 | 系统日志走 SMT | `system.*_log` 经 S3 → S3Queue → 物化视图落到 SMT 表 | 【见】设置原文 | SMT 功能用到 | 无 | 中 | P2 |
| 6 | 程序入口 5 个 | SMT 垃圾清理、清 Keeper 锁、共享库目录工具、mangler、分布式缓存服务 | 【见】名字；【猜】用途 | 垃圾清理：SMT 功能用到；其余无关或不明 | 桩（报“未实现”） | 各小到中 | 垃圾清理 P0（线 C）；其余 P3 |
| 7 | 可续传备份 | `BACKUP FROM SNAPSHOT` 失败后从断点续 | 【见】 | 无关（依赖第 2 组） | 桩 | 中 | P2 |
| 8 | 备份加密边车 + KMS | 加密盘的密钥用云 KMS 解开；备份旁放 `encryption_config.json` | 【见】 | 无关 | 桩 | 中 | P3 |
| 9 | 无状态工人 | 查询按需租工人节点；工人直接读 SMT 块 | 【见】 | SMT 功能用到（读 SMT 的那一半） | 桩 | 大 | P2 |
| 10 | 分布式缓存 | 每个可用区一组缓存节点，按一致性哈希缓存 S3 数据 | 【见】（另一个开关） | 无关（提速用） | 只有两张日志的桩 | 很大 | P3（最后） |
| 11 | 掩码策略 | 按用户、角色在读时改写列值 | 【见】 | 无关 | 桩 | 中 | P3 |
| 12 | JWT 认证 | `IDENTIFIED WITH jwt` 的用户用令牌登录 | 【见】整文件替换 | 无关 | 无 | 中 | 待定（见第六节第 4 条） |
| 13 | 许可检查 | 企业版许可文件校验、到期告警 | 【见】头文件；【猜】内容 | 无关 | 空头文件 | 小 | P3 |
| 14 | 云就绪探针 | HTTP 处理器类型 `cloud`，给 k8s 探活 | 【见】 | 无关 | 桩 | 小 | P2 |
| 15 | Iceberg 后台压缩 | Iceberg 表的 `OPTIMIZE` 交给后台压缩 | 【见】 | 无关 | 桩 | 中 | 待定（见第六节第 5 条） |
| — | 杂项 | `SystemDictionaryUUIDs`、`S3/Serde.h`、`StorageTimeSeries::getInnerStorageIDs` | 【见】 | 归到第 3、9 组或无关 | 桩 | 小 | 随所属组 |

---

## 三、逐项说明

### 1. 建表引擎改写（`convertTableEngineForCloud`）

- **做什么**：用户写 `ENGINE = MergeTree`，服务器按会话设置改成 `ReplicatedMergeTree` 或 `SharedMergeTree`。例如 `CREATE TABLE t (...) ENGINE = MergeTree ORDER BY x` 实际建成 `SharedMergeTree`。
- **证据**：
  - 【见】`InterpreterCreateQuery.h:150-153` 声明 `convertTableEngineForCloud(ASTStorage &, TableProperties &) const`，注释原文：“Converts the "*MergeTree" table engine to "Replicated*MergeTree" or "Shared*MergeTree" if the corresponding settings are enabled.”
  - 【见】`InterpreterCreateQuery.h:220-222` 声明 `static bool allowPreserveEngine(ASTStorage &, ContextPtr)`。
  - 【见】设置 `cloud_mode_engine`（`Core/Settings.cpp:6547`）：0 不改；1 改成 Replicated；2 改成 SharedMergeTree；3 同 2，但显式指定远程盘的不改；4 同 3，另把 `Distributed` 换成 `Alias`。Cloud 默认 2。
  - 【见】`cloud_mode`（`:6542`，Cloud 默认 1）。`DatabaseReplicated.cpp:1707`、`:1723` 建内部库前把它设成假，说明它也影响库引擎（推断：Atomic/Replicated 改成 Shared）。
  - 【推】开源 `InterpreterCreateQuery.cpp` 里**没有调用点**。调用点应在 `setEngine`（`:1568`）。所以私有版的这个 `.cpp` 和开源不同。
- **要实现**：`InterpreterCreateQuery::convertTableEngineForCloud`、`allowPreserveEngine` 的定义；在 `setEngine` 里加调用（改官方文件，见第六节第 2 条）。
- **依赖**：SMT 引擎注册（已有）。值 3、4 还要判断“显式远程盘”“Distributed”。
- **规模**：约 150 行。

### 2. 轻量快照（lightweight snapshot）

- **做什么**（官方文档 `docs/concepts/features/backup-restore/snapshot.mdx`，即 web/19）：
  - `BACKUP ... SETTINGS experimental_lightweight_snapshot = true, id = '<id>'`：不复制数据，只把 SMT 块（以及 SharedSet、SharedJoin）用到的对象键写进备份清单。
  - 每个被引用的块在 Keeper 加锁：`/clickhouse/snapshot/{table_uuid}/{part_name}`。提交时建 `/clickhouse/snapshot/committed/{snapshot_id}`。删块前服务器先查锁。
  - `SYSTEM UNLOCK SNAPSHOT '<id>' [FROM ...]`、`ALTER TABLE t UNLOCK SNAPSHOT '<id>'`：解锁，块才能被删。
  - 系统表 `system.snapshot_locks`、`system.snapshot_parts`。
  - 恢复时可以“挂载”快照里的块（`mount_readonly_parts_from_snapshot`），不复制。
  - `BACKUP FROM SNAPSHOT`：把快照复制成真正的备份（第 7 组接着做续传）。
- **证据**：
  - 【见】`BackupsWorker.cpp:724-731`：快照编号已存在就报错；`:812-819`：备份完成后建提交节点。路径常量 `LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH` 来自 `Backups/BackupsHelper.h`（`:21`）。
  - 【见】`IBackup.h:116-145`、`:156-161`：云虚函数 `getRemoteDiskName`、`getObjectKey`、`isFileEncryptedByDisk`、`getOriginalNamespace`、`getOriginalEndpoint`、`readRemoteFile`。`BackupImpl.h:132` `copyFileToDiskByObjectKey`。
  - 【见】`BackupsWorker.h:79`、`:116`：`unlockSnapshot`、`openBackupForUnlockSnapshot`；`InterpreterAlterQuery.cpp:646-653` 调 `unlockSnapshot`。解析器、权限在开源：`ParserAlterQuery.cpp:783`、`ParserSystemQuery.cpp:825`、`AccessType.h:225`、`:400`。
  - 【见】`RestorerFromBackup.cpp:829-848`、`:925-927`：`computeSnapshotMountProvenance(...)`、`Context::setSnapshotMountProvenanceToPersist`。设置名 `mount_readonly_parts_from_snapshot` 只出现在报错文字里，开源 `RestoreSettings` 没有声明（推断：私有版的 `RestoreSettings` 也不同）。
  - 【见】`registerBackupEngineAzureBlobStorage.cpp:307-317`、`BackupIO_AzureBlobStorage.cpp:78-130`：按清单里记的原端点建读快照对象的读取器。
  - 【见】服务器设置 `max_held_snapshots`（`ServerSettings.cpp:280`）、`max_snapshot_commit_thread_pool_size`（`:228`）、`snapshot_cleaner_period`、`snapshot_cleaner_pool_size`（`:1374-1378`）；计数器 `SharedMergeTreeSnapshotParts*`、`SharedMergeTreeSnapshotDeadLocksReclaimed`（`ProfileEvents.cpp:1420-1426`）。
  - 开源已有的部分：读快照清单、按对象键读（`BackupImpl.cpp:417`、`:859-864`、`:1250`、`:1395`），`BackupFileInfo::object_key`（`BackupFileInfo.h:52`）。
- **和 SMT 的边界**：块锁的检查（删块前查锁）和快照清理线程（`snapshot_cleaner_*`）属于 SMT 引擎那一侧，要和 SMT 那位对接口。本组负责备份侧：写清单、建锁、提交、解锁、挂载恢复、两张系统表。
- **要实现**：`Backups/BackupsHelper.h`（常量、`computeSnapshotMountProvenance`）；`IBackup`、`BackupImpl` 的云成员定义；`BackupsWorker::unlockSnapshot`、`openBackupForUnlockSnapshot`；SMT 的 `backupData` 产出带对象键的条目；`system.snapshot_locks`、`system.snapshot_parts`；`SYSTEM UNLOCK SNAPSHOT` 的执行。
- **依赖**：SMT（块的对象键、删块前查锁）；Keeper。
- **规模**：约 2,000 行（推断）。

### 3. 共享库目录（`SharedDatabaseCatalog`）+ Shared 库引擎（`DatabaseShared`）

- **做什么**（web/02、web/05、web/06、`docs/products/cloud/features/infrastructure/shared-catalog.mdx`）：
  - 全部库、表的元数据放 Keeper，本地盘上没有。`/uuids` 存 UUID 到元数据，`/names` 存名字到 UUID；`/uuids` 的节点版本就是全局版本。
  - DDL 由一个服务发起，打成一个 Keeper multi，带每个对象的版本检查。其它服务按差异追平，查询可以等到某个版本。
  - 对象生命周期：INTENTION → CREATED → DROP_SCHEDULED → DROP_IN_PROGRESS（另有 DETACHED）。删表由后台线程做；`UNDROP` 默认保留 8 小时（设置 `database_shared_drop_table_delay_seconds`，`Core/Settings.cpp:6539`）。
  - 一个集群名对外暴露两次：本名和 `all_groups.<名>`（推断：`all_groups` 指全部计算组，即多个仓库）。
- **证据**：【见】14 个文件的云块调用它（清单见核对报告 4.2 第 2 组）。要点：
  - `InterpreterAlterQuery.cpp:632-636`、`:713-719`：DDL 转给 `tryExecuteDDLQuery`；`InterpreterUndropQuery.cpp:70-74`：`undropTable`。
  - `DatabasesCommon.cpp:396-432`：`alterDatabase` 返回版本，`Context::setVersionToWaitSharedCatalog` 等它。
  - `DatabaseCatalog.cpp:750-756`（库不落盘）、`:1227-1231`（`tryGetStorageFromIntentions`）。
  - `StorageSystemClusters.cpp:79-92`、`ClusterProxy/executeQuery.cpp:824-834`：`getClusterName`、`getCluster`、`tryGetReplicasInfo`、`getClusterWithReplicasInfo`、`ALL_GROUPS_CLUSTER_PREFIX`。
  - `RestorerFromBackup.cpp:576-620`：恢复时 Atomic/Replicated 库改成 Shared，反过来 Shared 改成 Replicated；`shouldRestoreDatabase`、`createDatabaseRestoredFromBackup`。
  - `StorageKeeperMap.cpp:1164-1167`、`:1950-1953`，`registerQueueStorage.cpp:188-191`，`DatabaseMySQL.cpp:144-148`，`AlterCommands.cpp:1139-1145`：副本重放 DDL 时的特殊处理（`ClientInfo::is_shared_catalog_internal`，`ClientInfo.h:173`）。
  - 【见】计数器：`SharedCatalogStateApplicationThreads*`、`SharedCatalogDropLocalThreads*`、`SharedCatalogDropZooKeeperThreads*`、`SharedDatabaseCatalogTablesInLocalDropDetachQueue`、`SharedCatalogNumberOfObjectsInState`（`CurrentMetrics.cpp:535-555`）；`SharedDatabaseCatalogFailedToApplyState`、`SharedCatalogStateFetchFullFallback`（`ProfileEvents.cpp:1574-1576`）。
  - 【见】配置段 `shared_database_catalog`（`ServerSettings.cpp:2255`）；测试开关 `--shared-catalog`、标签 `no-shared-catalog`（`tests/clickhouse-test:1418`、`:7295`），14 个 stateless 测试带这个标签，理由多是“STOP MERGES 只停当前副本”“不支持普通 MergeTree”。
  - 【见】web/65：私有版在 `/clickhouse/stop_replicated_ddl_queries/{replica}` 建持久节点，`SharedDatabaseCatalog` 读它。
  - 【推】`StorageTimeSeries::getInnerStorageIDs`（`StorageTimeSeries.h:112-114`，基类 `IStorage.h:99`）开源没有调用者。推断是共享库目录删表时找内表用。
- **和 SMT**：SMT 功能用到。官方 SMT 表放在 Shared 库里；删 SMT 表的数据由目录的后台线程做（web/02:318）。我们现在的 SMT 放在 Atomic、Replicated 库里也能用，所以不是必需。
- **要实现**：`Interpreters/SharedDatabaseCatalog.{h,cpp}`（约 20 个接口，签名见核对报告 4.2）；`Databases/DatabaseShared.{h,cpp}` 和 `registerDatabaseShared`；`Context::setVersionToWaitSharedCatalog`；Keeper 布局、状态追平线程、删表线程、INTENTION 清理线程；`shared-catalog-util` 程序（第 6 组）。
- **依赖**：Keeper；SMT（删数据）；第 1 组（库引擎改写）。
- **规模**：约 6,000-10,000 行（推断，参照 `DatabaseReplicated.cpp` 3,340 行加 DDL 执行线程）。

### 4. SharedSet / SharedJoin（`StorageSharedSetJoin`）

- **做什么**：`Set`、`Join` 表的共享版。数据放在一张内表里（建表时生成内表 UUID），多个服务都能读到同一份。
- **证据**：
  - 【见】`ActionsVisitor.cpp:1845-1848`、`CollectSets.cpp:120-122`：`StorageSharedSet::getSet(ContextPtr)`，并且要能从 `StorageSet *` 转过去（继承 `StorageSet`）。
  - 【见】`CreateQueryUUIDs.cpp:119-125`、`ASTCreateQuery.cpp:764`、`ParserCreateQuery.cpp:1105`：只有这两个引擎能写 `TO INNER UUID`。服务器设置 `storage_shared_set_join_use_inner_uuid`（`ServerSettings.cpp:1470`）。
  - 【见】表设置 `notify_newest_block_number`：“Notify newest block number to SharedJoin or SharedSet. Only in ClickHouse Cloud.”（`MergeTreeSettings.cpp:2269-2271`）。推断：内表是 SMT，插入后把最新块编号通知给 Set/Join，让它们重新加载。
  - 【见】`DatabaseReplicated.cpp:2602`：删库时和物化视图一样先删内表；web/19：轻量快照也覆盖这两个引擎；changelog（web/36:43）：Shared 库里支持 `CREATE OR REPLACE`。
- **要实现**：`Storages/StorageSharedSetJoin.{h,cpp}`：两个引擎、注册、内表管理、按块编号刷新。
- **依赖**：SMT（内表）；第 2 组（快照）。
- **规模**：约 1,500 行（推断，开源 `StorageSet.cpp` 409 行、`StorageJoin.cpp` 1,129 行）。

### 5. 系统日志走 SMT（`shared_log_pipeline`）

- **做什么**：打开后，每张 `system.<log>` 变成一条管线：`<log>_s3`（S3 表，刷日志写文件）→ `<log>_s3queue`（S3Queue 有序模式）→ `<log>_mv` → 最终的 `system.<log>`（SMT 表）。
- **证据**：【见】服务器设置 `use_shared_merge_tree_log_pipeline` 的原文说明（`ServerSettings.cpp:1294-1311`）；配置段 `shared_log_pipeline`（`:2257`）。开源没有任何代码读这个设置。另见 web/37：官方系统表不是 SMT，放在 `s3_plain_rewritable`。
- **要实现**：服务器启动时建 4 个对象；表结构变时改名重建；`enable_sync_flush`、`flush_timeout_seconds`。
- **依赖**：SMT、S3Queue（开源已有）。
- **规模**：约 1,000 行（推断）。

### 6. 程序入口（`programs/main.cpp:98-108`、`:186-196`）

| 子命令 | 证据 | 用途 | 和 SMT |
|---|---|---|---|
| `shared-merge-tree-garbage-cleaner` | 【见】名字 | 【猜】扫对象存储，清没有块引用的对象 | SMT 功能用到；线 C 设计稿第 3 节已覆盖 |
| `clear-zookeeper-locks` | 【见】名字 | 【猜】清 Keeper 里残留的锁（零拷贝锁或快照锁） | 不明 |
| `shared-catalog-util` | 【见】名字 | 【猜】查看、修复共享库目录的 Keeper 状态 | 随第 3 组 |
| `mangler` | 【见】名字 | 【猜】不明，可能是数据或查询脱敏工具 | 无关 |
| `distributed-cache` | 【见】名字，另要 `ENABLE_DISTRIBUTED_CACHE` | 分布式缓存服务本身（配置段 `distributed_cache_server`，计数器 `DistrCacheServer*`） | 无关 |

第 0 步把它们放在 `src/Server/PrivatePrograms.cpp`，都报“未实现”。

### 7. 可续传备份（`BackupResumer`、`BackupResumeParams`）

- **做什么**：`BACKUP FROM SNAPSHOT` 中途失败后，重跑时跳过已完成的批。每批之间在 Keeper 记检查点。
- **证据**：【见】设置 `resumable_backup_from_snapshot`（`Core/Settings.cpp:4192`：只在 Cloud、只对目录式 S3 和 Azure 目标）；开源里打开会报错（`BackupsWorker.cpp:441-445`）。云备份设置 `resumable_backup_batch_size`（默认 50,000 个文件）、`resumable_backup_batch_size_bytes`（默认 10 GiB）（`BackupSettings.cpp:22-27`、`BackupSettings.h:116-127`）。`BackupImpl.cpp:278-281`、`:485-505`、`:994-1012`、`:1556-1560`、`:1661-1678`：续传时重开目标、按原时间戳重写、检查所有者。`BackupFactory.h:64-67`。故障点 `backup_from_snapshot_*` 9 个（`FailPoint.cpp:255-268`）。
- **要实现**：`BackupResumeParams`（`check_owner`、`timestamp_text`、`continuing_existing_progress`、`metadata_published`）；`BackupResumer(BackupImpl &, const BackupResumeParams &)::openDestination()`；`BackupImpl::recalculateMetadataCounters`；`BACKUP FROM SNAPSHOT` 的执行。
- **依赖**：第 2 组。
- **规模**：约 1,500 行（推断）。

### 8. 备份加密边车 + KMS

- **做什么**（`docs/products/cloud/guides/security/cmek.mdx`）：TDE（透明数据加密）和 CMEK（用户自己的密钥）。加密盘的数据密钥用云 KMS（AWS、GCP、Azure）解开。备份旁边写 `encryption_config.json`，记密钥信息，恢复时用。
- **证据**：
  - 【见】`DiskEncrypted.cpp:92-103`：配置键 `key_aws`、`key_gcp`、`key_azure` 调 `decryptKeyUsingCloudKeyManagementService(config, config_prefix, key_path, config_key)`（`Core/KMS.h`）。`NamedCollectionsMetadataStorage.cpp:24` 只包含它。
  - 【见】第三方库在开关打开时才编 KMS：`contrib/aws-cmake/CMakeLists.txt:154`、`contrib/azure-cmake/CMakeLists.txt:34`（Key Vault）、`contrib/google-cloud-cpp-cmake/CMakeLists.txt:6`。
  - 【见】`BackupImpl.cpp:250-252`、`:621-623`、`:928-960`、`:1657-1695`、`:1779-1783`，`BackupImpl.h:215-218`：`BackupEncryptionSidecar` 的 `getFileSize`、`existsInDestination`、`write`、`getKeyInfos`、`fileName`。
- **要实现**：`Core/KMS.{h,cpp}`（三家 KMS 解密）；`Backups/BackupEncryptionSidecar.{h,cpp}`。
- **依赖**：三家 SDK；`USE_SSL`。
- **规模**：约 1,000 行（推断）。我们用 WEKA S3，没有云 KMS，实际用不上（推断）。

### 9. 无状态工人（按需算力）

- **做什么**（web/09 “On-Demand Compute”、web/16、web/38）：一条 `SELECT` 带 `make_distributed_plan = 1, distributed_plan_workers_num = 5`，服务器向发现服务租 5 个工人，租期至少 60 秒，查询长就续租；工人直接读 SMT、Iceberg、Delta 的数据。
- **开源已有**：工人端（`Server/StatelessWorker/StatelessWorkerEndpoint.*` 等，`Server.cpp:2362-2392`）、分布式计划和交换（`QueryPipeline/DistributedPlanExecutor.*`、`Server/DistributedQuery/*`）、用静态集群当工人（`stateless_worker_client.cluster`）。
- **闭源部分**：
  - 【见】租工人：`DistributedPlanExecutor.cpp:1196-1200`、`:1213-1232`：配置了 `stateless_worker_client.discovery_service` 就调 `Context::getStatelessWorkersProvider()->allocate(n)`，拿 `getEndpoints()`。头文件 `Server/StatelessWorker/StatelessWorkersProvider.h`、`StatelessWorkerAllocation.h`、`StatelessWorkerAllocation_fwd.h`。
  - 【见】发现服务本身：配置段 `stateless_worker_discovery_service`（`ServerSettings.cpp:2263`）；计数器 `StatelessWorkerDiscovery*`（create/update/get lease、create/delete/get worker、heartbeat，`ProfileEvents.cpp:1700-1720`），工人端注册、心跳、租约丢失（`:1691-1698`），`CurrentMetrics.cpp:565-573`。
  - 【见】工人读 SMT：`makeDistributed.cpp:1498-1517` 的 `ReadFromMergeTreeAtWorker::canCreateFrom`、`createFrom`、`getShardsForDistributedRead`；`ReadFromMergeTree.cpp:6573-6580`（共享存储时允许延后的 FINAL 过滤）。
  - 【见】对象存储分布式读：`ReadFromObjectStorageStep.h:46-54`、`:90-94`（`setDistributedRead`、`getShardsForDistributedRead`、`distributed_read_bucket_count`）、`makeDistributed.cpp:812-818`、`:1202-1206`。`S3/Configuration.h:10-12` 包含 `S3/Serde.h`（推断：把 S3 配置序列化发给工人）。
- **和 SMT**：工人读 SMT 那一半（`ReadFromMergeTreeAtWorker`）要把块清单、标记、FINAL 边界发给工人，必须懂 SMT 的块。其余无关。
- **要实现**：发现服务（独立进程或 k8s 控制器）；`StatelessWorkersProvider`、`StatelessWorkerAllocation`；`ReadFromMergeTreeAtWorker`；`ReadFromObjectStorageStep` 4 个云成员；`S3/Serde.h`。
- **依赖**：SMT；k8s（起停工人）。
- **规模**：约 4,000-6,000 行（推断）。

### 10. 分布式缓存（另一个开关 `ENABLE_DISTRIBUTED_CACHE`）

- **做什么**（web/18）：每个可用区一组缓存节点，按一致性哈希分数据；服务器读 S3 先问缓存。
- **证据**：【见】私有目录 `src/DistributedCache/`、`src/Server/DistributedCache/`（`src/CMakeLists.txt:67-71`、`:395-398`）；缺的头文件 `Core/DistributedCacheDefines.h`、`Core/DistributedCacheProtocol.h`、`Disks/IO/ReadBufferFromDistributedCache.h`、`WriteBufferFromDistributedCache.h`、`IO/DistributedCacheSettings.h`、`DistributedCache/{Utils,DistributedCacheCommon,DistributedCacheRegistry}.h`；24 个文件 52 处开关（读写缓冲、临时数据、文件缓存、`SYSTEM CLEAR DISTRIBUTED CACHE`、系统表、仪表盘 `StorageSystemDashboardsDistributedCache.cpp`、`ConnectionTimeouts.h:60-61`）；约 35 个 `distributed_cache_*` 查询设置；计数器 `DistrCache*`。两张日志 `distributed_cache_log`、`distributed_cache_server_log` 却挂在 `CLICKHOUSE_CLOUD` 下（`SystemLog.h:50-52`）。`gtest_filecache.cpp:31` 还要 `Interpreters/FileCache/OvercommitFileCachePriority.h`。
- **和 SMT**：无关（只是提速）。
- **规模**：很大，> 15,000 行（推断：独立服务 + 协议 + 客户端 + 注册中心）。

### 11. 掩码策略（`EnabledMaskingPolicies`）

- **做什么**（`docs/products/cloud/guides/security/data-masking.mdx`，Cloud 25.12 起）：`CREATE MASKING POLICY p ON t UPDATE email = ... TO role`。读表时按用户的角色把策略变成“读时 UPDATE”（和读时变更同一套 `AlterConversions`）。
- **证据**：
  - 【见】实体、解析、`system.masking_policies` 都在开源（`Access/MaskingPolicy.h`、`ParserCreateMaskingPolicyQuery.*`、`StorageSystemMaskingPolicies.cpp:50`）。
  - 【见】云块：`ContextAccess.cpp:484-486`、`:604-609`（`AccessControl::getEnabledMaskingPolicies(user_id, enabled_roles)`）；`MergeTreeData.cpp:7531-7544`（`hasPolicies(db, table)`）、`:12369-12388`（`getAlterCommands(db, table)` → 变更命令）；`ReadFromMergeTree.cpp:1454`、`MergeTreeDataSelectExecutor.cpp:1180`、`MergeTreeReadPoolBase.cpp:221`、`WhatIfEmpiricalEstimator.cpp:137`、`optimizeDirectReadFromTextIndex.cpp:196-205`；合并、变更传空指针（`MergeTask.cpp:729`、`:961`、`MutateTask.cpp:4106`）。
  - 【见】**整文件替换**：`InterpreterCreateMaskingPolicyQuery.cpp:25`、`InterpreterDropAccessEntityQuery.cpp:32-37`、`InterpreterShowCreateAccessEntityQuery.cpp:354` 无条件抛“Masking Policies are available only in ClickHouse Cloud”。官方测试 `04489_masking_policies_introspection.sql` 期望开源报 `SUPPORT_IS_DISABLED`。
- **要实现**：`Access/EnabledMaskingPolicies.{h,cpp}`、一个按用户角色缓存的 `MaskingPolicyCache`（推断，照 `RowPolicyCache.cpp` 390 行）；改 3 个解释器文件。
- **依赖**：无。对 SMT 表照样生效（走 `MergeTreeData`）。
- **规模**：约 800 行（推断）。

### 12. JWT 认证

- **做什么**：用户 `IDENTIFIED WITH jwt`，用令牌登录。
- **证据**：【见】`AuthenticationData.cpp:416-419` 无条件抛“JWT is available only in ClickHouse Cloud”；`Access/Authentication.cpp` 里没有 JWT 校验分支（`git grep` 无结果）。开源 `Client/JWTProvider.cpp` 只是客户端取令牌。
- **规模**：约 800 行（推断）。和 SMT 无关。

### 13. 许可检查（`Common/Licensing/LicenseChecker.h`）

- **证据**：【见】`executeQuery.cpp:100-102` 只包含，云块里不调用。【见】服务器设置 `license_file`、`license_public_key_for_testing`、`show_license_expiration_warnings`（`ServerSettings.cpp:1383-1385`，说明写“ClickHouse Enterprise Edition”“BYOC license”），`Context.cpp:606-607` 已存值；计量 `LicenseRemainingSeconds`（`CurrentMetrics.cpp:559`）。
- **用途**：【猜】自带云（BYOC）版的许可校验和到期告警。我们自用，不需要。

### 14. 云就绪探针（`CloudReadinessHandler`）

- **证据**：【见】`HTTPHandlerFactory.cpp:372-376`：处理器类型 `cloud` → `createCloudHandlerFactory(server, config, prefix)`；`:456-458`：`CloudHandler-factory` → `createCloudMainHandlerFactory(server, config, name)`。配置段 `cloud`（`ServerSettings.cpp:2270`）。`SYSTEM REPLICA READY/UNREADY` 在开源报“Not implemented”（`InterpreterSystemQuery.cpp:1059-1062`），权限 `SYSTEM_REPLICA_READINESS` 存在（`AccessType.h:384`）。
- **用途**：【猜】给 k8s 的就绪探针；`SYSTEM REPLICA UNREADY` 让服务主动下线（扩缩容时先摘流量）。
- **规模**：约 300 行。对我们在 k8s 上跑有用。

### 15. Iceberg 后台压缩

- **证据**：【见】`IcebergMetadata.cpp:473-484`：开关打开时 `OPTIMIZE` 只等后台压缩器 `iceberg_compaction_metadata_generator->waitUntilUpdated()`；开源的 `Compaction.cpp`（1,478 行）整段被 `#if USE_AVRO && !CLICKHOUSE_CLOUD` 关掉（`:39`）。线程池设置 `iceberg_compaction_threadpool_*`、`iceberg_scheduler_compaction_threadpool_*`（`ServerSettings.cpp:1392-1395`）；计量 `IcebergCompaction*`（`CurrentMetrics.cpp:230-236`）；集群协议第 7 版留给它（`ProtocolDefines.h:46-49`）。
- **影响**：开关打开后，Iceberg 的 `OPTIMIZE` 不能用（现在是桩）。和 SMT 无关。

### 16. 杂项

- `Dictionaries/SystemDictionaryUUIDs.h`：【见】`StorageDictionary.cpp:165-168`、`:177-180` 把 `system` 库里字典的 UUID 加入、移出一个全局集合。谁读这个集合看不到。【猜】配合配置段 `default_user_for_system_dictionaries` 做权限特判。和 SMT 无关。
- 其它私有配置段（`ServerSettings.cpp:2254-2271`）：`server_uuid_from_replica_name`、`distributed_query`、`_functional_tests_helper_shared_catalog*`。【猜】前者按副本名生成服务器 UUID。
- 客户端的 `isCloudEndpoint`（`ClientBaseHelpers.cpp:137`）、`cloud_mode` 对字典来源的限制（`FileDictionarySource.cpp:95` 等）都在开源，不用做。

---

## 四、第 0 步桩和真实实现的差距

| 组 | 第 0 步现在 | 真实实现要加 |
|---|---|---|
| 1 建表引擎改写 | 没写 | 两个函数 + `setEngine` 调用点 |
| 2 轻量快照 | `BackupLightweightSnapshot.cpp` 报未实现；`computeSnapshotMountProvenance` 返回空 | 全部 |
| 3 共享库目录 | `initialized()` 返回假；`ENGINE = Shared` 报未知引擎 | 全部 |
| 4 SharedSet/Join | 只有类声明 | 全部 |
| 7 续传 | 报未实现 | 全部 |
| 8 边车 + KMS | 边车表示“没有这个文件”；KMS 抛错 | 全部 |
| 9 无状态工人 | `canCreateFrom` 返回假；`allocate` 抛错 | 全部 |
| 10 分布式缓存 | 两张日志建表时报错 | 全部（另一个开关） |
| 11 掩码 | 返回空指针 | 缓存 + 3 个解释器 |
| 14 探针 | 抛错 | 全部 |
| 15 Iceberg | 抛错 | 见第六节第 5 条 |

---

## 五、推荐实现顺序

先做和 SMT 功能直接相关、规模小的；再做大的；与 SMT 无关的最后，按用处挑。

1. **建表引擎改写**（第 1 组，约 150 行）。理由：用户写 `MergeTree` 就得到 SMT，是官方 Cloud 的默认用法；只要 SMT 已能用就能做。
2. **轻量快照**（第 2 组，约 2,000 行）。理由：块锁要和 SMT 的删块路径一起定，越早定接口越少返工。要和 SMT 那位先对“删块前查锁”的接口。
3. **SMT 垃圾清理程序**（第 6 组之一）。已在线 C 设计稿里，跟线 C 走。
4. **共享库目录 + Shared 库引擎**（第 3 组，最大）。理由：多服务 DDL 一致、删表由后台做、仓库（多个计算组）都靠它。在 Replicated 库能撑住之前可以不做。
5. **SharedSet/SharedJoin**（第 4 组）。依赖 SMT 和第 2 组。
6. **云就绪探针**（第 14 组，小）、**系统日志走 SMT**（第 5 组）。
7. **可续传备份**（第 7 组）、**无状态工人**（第 9 组）、**掩码策略**（第 11 组）。按业务需要再排。
8. 最后做：分布式缓存（第 10 组，最大）、KMS 和加密边车（第 8 组）、JWT（第 12 组）、Iceberg 后台压缩（第 15 组）、许可（第 13 组）、`mangler` 等其余程序入口。这些和 SMT 无关，用处也最小（我们没有云 KMS，没用 Iceberg）。

---

## 六、要用户定的事

每条先写推荐。讨论时一次只问一条。

1. **范围**：推荐先做第五节第 1-3 步（引擎改写、轻量快照、垃圾清理），再决定要不要做共享库目录。备选：一次排满全部 15 组，代价是共享库目录和无状态工人两组就有约 1 万-1.6 万行，排期长。
2. **超出“补回声明”的官方文件改动**：第 1 组要在 `InterpreterCreateQuery.cpp` 的 `setEngine` 里加调用；第 11 组要改 3 个解释器文件；第 12 组要改 `AuthenticationData.cpp`、`Authentication.cpp`。推荐：只在有官方出处时改（第 1 组有声明和设置说明作出处；第 11 组有官方文档和“只在 Cloud”的报错作出处），改动包在 `#if CLICKHOUSE_CLOUD` 里，写进第 0 步计划的改动表。备选：只在新文件里实现，不碰这几个官方文件，代价是这几组功能打不开。
3. **分布式缓存什么时候做**：推荐放最后。理由：要单独一组缓存节点和自己的协议，规模最大（> 1.5 万行和一套新服务）；我们的数据在 WEKA S3 上，延迟已低（没核实具体数）。备选：和共享库目录并行做，代价是人力分散。
4. **JWT 认证**：我们的身份统一在 Keycloak，令牌登录可能有用。推荐：放在第 7 步之后，和掩码策略一起做（都改访问控制）。
5. **Iceberg 的 `OPTIMIZE`**：开关打开后它坏了。推荐：照官方做后台压缩器（`iceberg_compaction_metadata_generator`、两个线程池、集群协议第 7 版），排在最后。备选：先在 `CompactionCloud.cpp` 里照开源 `Compaction.cpp` 写同步压缩顶着，代价是以后要换掉。

---

## 七、没核实的地方

- 所有“规模”是推断，没有官方代码可比。
- `mangler`、`clear-zookeeper-locks`、`SystemDictionaryUUIDs`、`S3/Serde.h`、许可检查的用途只从名字推，可能不对。
- SharedSet/SharedJoin 的内表是 SMT，是从 `notify_newest_block_number` 推的，没有文档原文。
- “`cloud_mode` 也把库引擎改成 Shared”是推断（设置说明只写了表引擎；`cloud_mode_database_engine` 已作废，`SettingsChangesHistory.cpp:247` 说库引擎“不再依赖它”）。
- 只读代码和文档；没编译、没跑测试。
