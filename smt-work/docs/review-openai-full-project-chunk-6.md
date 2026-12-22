# 全项目逐行审查第 6 块（2026-12-19）

## 审查清单与范围

按用户要求执行：

```text
git diff --name-only --diff-filter=A 6e37833a4 HEAD
```

前 1–5 块文件扣除后，剩余新增文件完整清单为：

- `programs/clear-zookeeper-locks/CMakeLists.txt`
- `programs/clear-zookeeper-locks/ClearZooKeeperLocks.cpp`
- `programs/mangler/CMakeLists.txt`
- `programs/mangler/Mangler.cpp`
- `programs/shared-catalog-util/CMakeLists.txt`
- `programs/shared-catalog-util/SharedCatalogUtil.cpp`
- `programs/shared-merge-tree-garbage-cleaner/CMakeLists.txt`
- `programs/shared-merge-tree-garbage-cleaner/SharedMergeTreeGarbageCleaner.cpp`
- `src/Access/EnabledMaskingPolicies.cpp/.h`
- `src/Backups/BackupEncryptionSidecar.cpp/.h`
- `src/Backups/BackupLightweightSnapshot.cpp`
- `src/Backups/BackupResumeParams.h`
- `src/Backups/BackupResumer.cpp`
- `src/Backups/BackupsHelper.h`
- `src/Common/Licensing/LicenseChecker.h`
- `src/Core/KMS.cpp/.h`
- `src/Databases/DatabaseShared.cpp/.h`
- `src/Dictionaries/SystemDictionaryUUIDs.h`
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.cpp/.h`
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.cpp/.h`
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp/.h`
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp/.h`
- `src/Interpreters/DistributedCacheLog.cpp/.h`
- `src/Interpreters/DistributedCacheServerLog.cpp/.h`
- `src/Interpreters/SharedDatabaseCatalog.cpp/.h`
- `src/Processors/QueryPlan/ReadFromMergeTreeAtWorker.cpp/.h`
- `src/Server/CloudReadinessHandler.cpp/.h`
- `src/Server/StatelessWorker/StatelessWorkerAllocation.h`
- `src/Server/StatelessWorker/StatelessWorkerAllocation_fwd.h`
- `src/Server/StatelessWorker/StatelessWorkersProvider.h`
- `src/Storages/ObjectStorage/DataLakes/Iceberg/CompactionCloud.h`
- `src/Storages/ObjectStorage/S3/Serde.h`
- `src/Storages/SharedMergeTree/MergeWorker.h`
- `src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp/.h`
- `src/Storages/SharedMergeTree/PartsKillerThread.cpp/.h`
- `src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp/.h`
- `src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp`
- `src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.h`
- `src/Storages/SharedMergeTree/SharedMergeTreeMutationEntry.cpp/.h`
- `src/Storages/SharedMergeTree/SharedMergeTreePartsRemover.cpp/.h`
- `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp/.h`
- `src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.h`
- `src/Storages/StorageSharedSetJoin.cpp/.h`
- `src/Storages/System/StorageSystemSharedMergeTreeCondemnedParts.cpp/.h`
- `src/Storages/System/StorageSystemSharedMergeTreeFetches.cpp/.h`
- `src/Storages/System/StorageSystemSharedMergeTreeOutdatedParts.cpp/.h`
- `src/Storages/System/StorageSystemVirtualParts.cpp/.h`
- `src/Storages/System/forEachSharedMergeTree.h`

本次命令实际得到 74 个剩余新增文件；其中若干成对的 `.cpp/.h` 在上面合并列出，未省略文件。

官方原有文件按 `git diff --name-only --diff-filter=M` 并扣除 chunks 表中明确排除的 9 个文件后，当前仓库命令实际得到以下 20 个文件；这与 chunks 表中的“23 个”文字不一致，报告按命令真实结果审查：

- `CMakeLists.txt`
- `programs/CMakeLists.txt`
- `src/Access/AccessControl.h`
- `src/Access/ContextAccess.h`
- `src/Backups/BackupEntryWithChecksumCalculation.cpp`
- `src/Backups/BackupImpl.cpp`
- `src/Backups/BackupImpl.h`
- `src/Backups/RestorerFromBackup.h`
- `src/CMakeLists.txt`
- `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp`
- `src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h`
- `src/Planner/CollectSets.cpp`
- `src/Storages/MergeTree/IDataPartStorage.h`
- `src/Storages/MergeTree/IMergeTreeDataPart.h`
- `src/Storages/MergeTree/MergeTreeData.cpp`
- `src/Storages/MergeTree/MergeTreeData.h`
- `src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h`
- `src/Storages/StorageSet.h`
- `src/Storages/System/StorageSystemReplicas.cpp`
- `src/Storages/System/attachSystemTables.cpp`

对官方文件逐个查看了 diff hunk；新增核心清理/一致性/系统表文件逐个查看了对外接口和核心流程。未修改代码、未编译。

## 结论

**必须改：1 条。**

另有 1 条建议改：新增 SMT system table 的 Keeper 访问没有设置 `Coordination::setCurrentComponent`。

## 1. memo_ids 没有消费清理 timeout，Keeper 节点会无界累积

**文件：`SharedMergeTreeSink.cpp:633-645`；设置：`MergeTreeSettings.cpp:1613`；方面 1/2；严重度：必须改。**

`SharedMergeTreeSink` 为每个 INSERT part 创建 `memo_ids/<bucket>/<memo_id>`，并在 unknown-outcome 判定时读取它。对生产代码执行：

```text
git grep -n -E 'memo_ids|remove_timeout' -- src/Storages/SharedMergeTree programs/shared-merge-tree-garbage-cleaner src/Disks
```

结果只有 Sink 的创建/读取，以及文档/声明；没有任何生产 cleaner 消费 `shared_merge_tree_memo_ids_remove_timeout_seconds`，也没有删除过期 memo bucket 或 memo child 的路径。`SharedMergeTreeGarbageCleaner` 只回收 Keeper metadata disk 的 pending copy records，不能替代 table `memo_ids` 清理。

具体后果：每个成功 INSERT 都留下一个 memo child；unknown outcome 需要短期保留，但超过官方 1800 秒后仍没有清理。长期运行会造成 Keeper children 和 metadata 无界增长，且 `memo_ids/<bucket>` 的 bucket 也没有生命周期收尾。

建议：在 SMT 的表级后台清理或官方 garbage-cleaner 对应的 Keeper table-cleanup 路径中读取该 setting，按 bucket 时间/Keeper ctime 做过期判断；删除时用 `CheckStat`/版本条件，bucket 非空时先按 child 逐个条件删除，不能按路径无条件递归删除可能仍被 `resolve_unknown_outcome()` 读取的 memo。确认 bucket 已关闭或整体超过 timeout 后再删除。`replicated_deduplication_window` 已由 `SharedMergeTreeSink.cpp:142` 读取，用于启用统一 dedup；这不是本条问题。

## 2. PartsRemover 与读取/引用竞争

**文件：`SharedMergeTreePartsRemover.cpp:181-378`、`StorageSharedMergeTree.cpp:1228-1284`；方面 1/3：放行。**

删除不是发现 condemned record 就直接删：`processPart()` 先取得 ephemeral lock，并用 record czxid/version、lock czxid/session、snapshot lock 做条件；snapshot 持有时将 record 原子转到 `snapshot_parts`（`:197-255`）。`removeDirectory()` 从 Keeper metadata storage transaction 读取并删除对应目录/文件，和 Keeper record removal 在同一个 multi；目录 czxid 必须不新于 condemned record，FORGET 后重新写入的同名新目录会被保留（`:293-321`）。大目录按批次删除时每批继续检查 record、lock、snapshot lock 和目录 instance，任一非 OK 都结束本轮而保留 record（`:328-377`）。

读取侧 `StorageSharedMergeTree::answerOutdatedPart()`（`:1234-1263`）在 parts lock 下检查 `isSharedPtrUnique()`、`remove_time` 和 `old_parts_lifetime`；有 SELECT/backup/merge/fetch 持有 shared_ptr 时返回 `InUse`，不进入 Deleting。part 不在本地时还检查 updater 是否 fetching、view 是否完整并已越过 moved zxid（`:1265-1283`）。因此未发现“SELECT 正在引用对象时被 PartsKiller 删除”的具体序列。snapshot lock 也在 remover 的 multi 中再次 check，竞态只会导致 multi 失败重试，不会越过保护。

## 3. OutdatedPartsQuorum 与 Keeper 错误

**文件：`OutdatedPartsQuorumThread.cpp:164-570`、`ReduceBlockingPartsTask.cpp:51-554`；方面 1/3：放行。**

后台 round 的外层 catch 只防止线程退出并记录异常（OutdatedPartsQuorumThread `:169-183`）；底层 `tryGetChildren`、批量 read、非 ZNONODE 错误、解析和 multi 冲突均按不同语义处理。尤其是 readReplicas 的失败会抛出，调用者不把失败当成“无 inactive replica”；跨 replica HTTP 失败把答案保留 Unknown，只有所有副本回答 NotUsed 才进入 condemned。`moveToCondemned()` 用 batch czxid、replicas version、已有 condemned record instance 条件更新，冲突只重读，不错误删除（`:472-570`）。

`ReduceBlockingPartsTask` 对 Keeper ZNONODE/冲突和硬件错误保守重试；清理 drop range 覆盖的 intentions 时同时清 source lock，清理普通 parts/dedup hash 时使用 record czxid/version 条件。没有发现把 Keeper error 吞成成功进度的路径。

## 4. 线程生命周期与组件名

**文件：`PartsKillerThread.cpp:53-289`、`SharedMergeTreeRestartingThread.cpp:36-385`；方面 1/3：放行。**

PartsKiller 的 due table 在锁内标记 running，实际 Keeper/磁盘工作在锁外；每个 part job 持有 round/table 引用，最后 job 结束后才 finishRound，避免 unregister 自等死锁（`:159-259`）。shutdown 先等待所有 running round，再停 pool。RestartingThread 用 restart_mutex 串行后台激活和 SYSTEM RESTART，session lost 先 readonly，再 setZooKeeper、invalidate replica/mutations/cache、重新 startup；activate multi 检查 table/replica instance，创建 is_active、更新 host 和 replicas，并用 is_active czxid 作为 generation。

## 5. 新 system tables：列与权限

**文件：`StorageSystemVirtualParts.cpp:20-88`、`StorageSystemSharedMergeTreeFetches.cpp:20-48`、`StorageSystemSharedMergeTreeOutdatedParts.cpp:20-82`、`StorageSystemSharedMergeTreeCondemnedParts.cpp:20-87`、`forEachSharedMergeTree.h:16-35`、`attachSystemTables.cpp` 对应 hunk；方面 1/2：建议改。**

列定义和填充顺序一致；`forEachSharedMergeTree` 复用 SHOW TABLES/数据库权限过滤，且只枚举 SMT。`attachSystemTables.cpp` 只在 `CLICKHOUSE_CLOUD` 下注册四张表，符合 cloud hook。

但四个 `fillData()` 都直接读 Keeper/parts updater，却没有像官方 system table 的 `StorageSystemClusters::fillData`、`StorageSystemDDLWorkerQueue::fillData` 那样在函数入口调用 `Coordination::setCurrentComponent`. 这会让 Keeper 访问和解析异常缺少组件归属，违反本项目要求的组件追踪边界。建议四个 `fillData()` 分别设置稳定的短组件名，例如 `StorageSystemVirtualParts::fillData`、`StorageSystemSharedMergeTreeFetches::fillData` 等。系统表列本身未发现列数/类型/插入顺序错位；`virtual_parts` 的 `mutation_version` 当前填 0 而 intention 的 mutation version 没有写入，这属于列语义不完整，建议作为 system table schema follow-up，但没有足够官方列定义证据升级为 MUST CHANGE。

## 6. SharedDatabaseCatalog 与 stateless/辅助新增文件

**方面 1/2/3：只登记。**

`SharedDatabaseCatalog.cpp:16-98` 明确是 `CLICKHOUSE_CLOUD` 接口桩：`initialized()` 为 false，非 catalog 路径返回 false，真正使用 catalog 的方法统一抛 `NOT_IMPLEMENTED`。它没有伪造 Keeper catalog 行为，也没有与 SMT 本体混淆。`ReadFromMergeTreeAtWorker`、stateless worker allocation、CloudReadinessHandler、StorageSharedSetJoin、KMS/backup 辅助文件按接口边界提供 cloud/stats/worker hook；没有发现本块重点所述删除 SELECT 引用竞争或 Keeper multi 误判。

## 7. 官方原有文件每个 hunk

**方面 2：放行。**

实际命令得到的 20 个 modified files（chunks 表称 23 个，差异已在清单中明确）逐 hunk 核对：CMake 只接入 cloud/新增 program；`StorageSystemReplicas.cpp` 在 `CLICKHOUSE_CLOUD` 下把 SMT 纳入 replicas；`attachSystemTables.cpp` 在同一 cloud guard 注册四张 SMT 表；其他 hunk 是 backup、metadata transaction、part interface、Iceberg/StorageSet 等官方挂接点。未发现把 SMT 逻辑塞进错误层、替代现成 CLOUD hook 或扩大公共行为的 MUST CHANGE。

## 8. 读过且没问题的函数/组件清单

- `OutdatedPartsBatch::toString/parse/addCreateRequests`、`CondemnedPartRecord::toString/parse`；
- `OutdatedPartsQuorumThread::run/readReplicas/cleanupUnusedPatches/runImpl/moveToCondemned`；
- `ReduceBlockingPartsTask::run/reduce/cleanupEmptyPartitions/reducePartition/clearCoveredPatches/clearDeduplicationHashes/reduceRange`；
- `SharedMergeTreePartsRemover::collect/processPart/removeDirectory/releaseLock`；
- `SharedMergeTreeServerThread::startLocked/stopLocked/registerTable/unregisterTable/shutdown/trigger/schedule/finishRound`；
- `SharedMergeTreeRestartingThread::start/wakeup/noteSessionLost/restart/run/runImpl/tryStartup/activateReplica/partialShutdown/shutdown/setReadonly/setNotReadonly`；
- `StorageSharedMergeTree::answerOutdatedPart` 及四个新增 SMT system table 的 schema/fillData；
- `SharedDatabaseCatalog` 的 disabled-build stub；
- garbage-cleaner 的 pending-copy reclaim 入口；
- 20 个官方 modified files 的每个 diff hunk。

## 最终回报

必须改：**1 条**。

一句话清单：`SharedMergeTreeSink.cpp:633-645` 创建 `memo_ids`，但 `shared_merge_tree_memo_ids_remove_timeout_seconds` 在生产代码中没有任何消费/清理路径，导致 memo 节点无界累积；需补 Keeper 条件过期清理。建议项：四张新增 SMT system table 的 `fillData()` 补 `Coordination::setCurrentComponent`。