# 第 0–4 步“是否偏离官方设计思路”整体审查报告

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official` 分支 `smt-official` 已提交的第 0–4 步（`git log 60f5e9eff^..9f02851e0`，共 5 个提交、81 个文件：云结构桩、盘层 `MetadataStorageFromKeeper`、引擎骨架、虚拟分片、合并方式 A），同时对照设计稿 `docs/2026-12-16-smt-core-official-design.md`。

审查标准：官方代码尽量不改、只用挂接点，但前提是**结构、生命周期、类/线程模型和使用方式与官方一致**；不为了“少改几行官方代码”而在自家代码里绕路或造出与官方不符的结构。

总体判断：第 0–4 步在核心协议（盘事务合批、统一去重、`DistributedMergePredicate` 判定顺序、RMT 风格建表/删表/重启线程）和大部分官方挂接点（`MetadataStorageFactory`、`registerStorageMergeTree`、`StorageSystemReplicas`、`AsyncBlockIDsCache`、`InterpreterSystemQuery`、`attachSystemTables`）上整体贴近官方；但存在 **3 项必须改的结构级偏离**（其中 M2 源自设计稿 4.3 本身为了不改官方文件而绕路）以及 **5 项建议改的中轻度偏离**（另附 1 项合理推断边界说明）。

---

## 一、必须改（3 项）

### M1（结构偏离：线程/任务模型倒置）：`SharedMergeTreePartsUpdater` 吞并了本应属于 `scheduleDataProcessingJob()` + `FetchesExecutor` 的第二段拉取与切换
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:173-196, 330-464`、`src/Storages/StorageSharedMergeTree.cpp:1160-1184`（`9f02851e0`）。注：设计稿 5.4 节写对了名字（“第二段：本地跟上（`scheduleDataProcessingJob`）”），但代码实现偏离了设计与官方模型。
- **官方怎么做**：
  - `src/Common/ProfileEvents.cpp:1401-1416` 明确指出：`SharedMergeTreeScheduleDataProcessingJob*`、`SharedMergeTreeHandleBlockingParts*`、`SharedMergeTreeHandleFetchPartsMicroseconds`、`SharedMergeTreeHandleOutdatedParts*`、`SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds` **全部发生在 `scheduleDataProcessingJob` 中**。
  - `src/Storages/MergeTree/MergeTreeSettings.cpp:1563-1565`：`shared_merge_tree_parts_load_batch_size` = 32 的原文是 *"Amount of fetch parts metadata jobs **to schedule at once**"*。
  - 对照 `StorageReplicatedMergeTree::scheduleDataProcessingJob`（`StorageReplicatedMergeTree.cpp:4315-4340`、`BackgroundJobsAssignee.cpp:71-85`）：由 `BackgroundJobsAssignee` 驱动 `scheduleDataProcessingJob(assignee)`，把新分片元数据拉取通过 `assignee.scheduleFetchTask(...)` 并发派发进全服 `FetchesExecutor`（按 32 个一批并发执行），把合并/变更通过 `assignee.scheduleMergeMutateTask(...)` 派发进 `MergeMutateExecutor`。
- **我们怎么做**：
  - 把整个第二段（`catchUpLocally`、拉取分片元数据、`switchSharedParts`、`forgetOldOutdatedParts`）全都塞进了单线程定时任务 `SharedMergeTreePartsUpdater::run()`，并在 `SharedMergeTreePartsUpdater.cpp:405-418` 用单线程 `for` 循环逐个串行调用 `loadSharedPartObject`（`load_batch` 只是空壳外层循环），同时把 `SharedMergeTreeScheduleDataProcessingJob*`、`HandleOutdatedParts` 事件记在 `PartsUpdater` 里。
  - 真正的 `StorageSharedMergeTree::scheduleDataProcessingJob()` 只剩“从自造 `claimed_merges` deque 弹一个合并给 `scheduleMergeMutateTask`”。
  - 后果：32 并发拉取失效；拉取慢 S3/Keeper 元数据会堵死第一段虚拟分片 watch 更新；后续第 7 步加 `HandleBlockingParts`、第 11 步加对端拉取/元数据提示时，两套入口会持续割裂。
- **建议改法**：
  - 按官方结构与设计 5.4 拆开：`SharedMergeTreePartsUpdater` 只做第一段（更新 `VirtualParts`，有变化即调 `background_operations_assignee.trigger()`）；
  - `StorageSharedMergeTree::scheduleDataProcessingJob(assignee)` 接管第二段：处理 blocking/outdated 切换、通过 `assignee.scheduleFetchTask(...)` 按 `shared_merge_tree_parts_load_batch_size` 并发调度元数据拉取任务，以及合并/变更任务调度；将 `SharedMergeTreeScheduleDataProcessingJob*` 等事件归位到 `scheduleDataProcessingJob`。

### M2（为不改官方文件绕路 + 进程级静态单例，设计稿 4.3 本身偏离）：盘层 `_transactions/<ServerUUID>/<id>` 与 `pendingTransactions()` 进程级静态单例
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:85-99, 177-187, 219-300, 1248-1306`；设计稿 `docs/2026-12-16-smt-core-official-design.md` 第 4.3 节（特别是第 6 条）。
- **官方怎么做**：
  - 1) 官方 ClickHouse 不用 `.cpp` 文件内 `static PendingTransactions pending;` 这类进程级全局静态单例来维护跨盘/跨上下文状态（正如用户指出的原则，进程级共享对象归 `Context` 管理）。
  - 2) 官方没有任何 `_transactions/<ServerUUID>/<id>` 子树或普通 `commit()` 在 Keeper 断线时无限死等的痕迹；`DiskObjectStorageTransaction::tryCommit()`（`DiskObjectStorageTransaction.cpp:688-753`）已有 `canRollbackBlobs(options, outcome)`，而普通 `commit()`（`:665-678`）只是因为 `catch (...)` 无条件 `undo()` 才成了障碍。设计稿 4.3 第 6 条自己也写明：“在 D 的 `catch` 里加 `if (metadata_transaction->canRollbackBlobs()) undo();` 是更好的办法，只因要改官方文件所以单列不做。”
  - 3) SMT 所有数据分片发布都走 `tryCommit()`（表层自有记忆 ID / `attempt`），根本不走普通 `commit()`。为了省掉官方 `DiskObjectStorageTransaction.cpp` 里的 3 行改动，反而自造了 Keeper `_transactions` 子树、全局静态 `PendingTransactions` 单例、可能阻断关机的无限等待循环和后台清理任务，还给 `old_transactions_delay_sec` 强行套用了无官方依据的语义。
- **建议改法**：
  - **推荐（最简且合乎官方思路）**：在 `IMetadataTransaction`（`#if CLICKHOUSE_CLOUD`）和 `DiskObjectStorageTransaction.cpp:674-678`（`#if CLICKHOUSE_CLOUD`）补 3 行，使 `commit()` 遇未知结果（硬件错）时不调 `undo()`、正常抛异常给调用方（孤儿对象统一交官方程序 `shared-merge-tree-garbage-cleaner`），彻底删除 `_transactions` 节点、静态 `pendingTransactions()`、无限等待循环和清理任务，同步精简设计稿 4.3。
  - **备选**（若业务上仍强要求保留证明记录）：至少把 `PendingTransactions` 挪入 `Context` 管理，去掉 `.cpp` 内进程级静态单例。

### M3（结构偏离：基类与 RMT 关键契约未接通）：`partIsAssignedToBackgroundOperation()`、`getTableSharedID()`、析构兜底与会话入口规范
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:217-238, 692-745, 1465-1468`、`src/Storages/StorageSharedMergeTree.h:68-71`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:453, 532`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:292`。
- **官方怎么做**：
  - `partIsAssignedToBackgroundOperation(part)`：RMT 返回 `queue.isVirtualPart(part)`（`StorageReplicatedMergeTree.cpp:4404-4407`），MT 返回 `currently_merging_mutating_parts.contains(part)`（`StorageMergeTree.cpp:1873-1877`）；基类 `MergeTreeData.cpp:12041, 12078` 靠它判定分片是否正参与后台操作。
  - `getTableSharedID()`：RMT 覆盖返回跨副本共享表 ID（`StorageReplicatedMergeTree.cpp:10553`）；基类 `MergeTreeData.cpp:11492` 在跨表硬链接时直接调用它。
  - 析构与会话管理：RMT `~StorageReplicatedMergeTree()`（`StorageReplicatedMergeTree.cpp:6190-6195`）在 `shutdown()` 即使抛异常后仍幂等调用 `background_operations_assignee.finish()`；且 RMT（`StorageReplicatedMergeTree.h:413-421`）严格区分 `getZooKeeper()`、`getZooKeeperAndAssertNotReadonly()` 与 `getZooKeeperIfTableShutDown()`，不在业务路径到处直调 `getContext()->getZooKeeper()`。
- **我们怎么做**：
  - 第 4 步已有合并意图与来源锁定，`partIsAssignedToBackgroundOperation()` 却仍硬编码 `return false;`。
  - 未覆盖 `getTableSharedID()`（沿用基类空串 `""`）。
  - `~StorageSharedMergeTree()` 只调 `shutdown(false)`，若 `shutdown()` 中途抛异常会跳过 `background_operations_assignee.finish()`；合并代码多处直接 `storage.getContext()->getZooKeeper()` 绕开表级会话入口。
- **建议改法**：
  - 将 `partIsAssignedToBackgroundOperation()` 接到本地意图/锁定来源检查；
  - 覆盖 `getTableSharedID()` 返回跨副本共享标识（如 `path_on_disk` 或表稳定共享 UUID）；
  - `~StorageSharedMergeTree()` 末尾照 RMT 幂等调 `background_operations_assignee.finish()`；
  - 将“结果未知栅栏取最新主会话”封装成表级显式方法（如 `getZooKeeperForFence()`），其余路径统一经 `getZooKeeper()` / `getZooKeeperAndAssertNotReadonly()`。

---

## 二、建议（5 项 + 1 项边界说明）

### S1（为不改官方 `.cpp` 拆出 `*Cloud.cpp` 影子文件）
- **位置**：`src/Storages/MergeTree/DataPartStorageOnDiskFullCloud.cpp`、`src/Interpreters/ContextCloud.cpp`、`src/Processors/QueryPlan/ReadFromObjectStorageStepCloud.cpp`、`src/Storages/StorageTimeSeriesCloud.cpp`（commit `60f5e9eff`）。
- **官方怎么做**：同目录 `src/Storages/MergeTree/DataPartStorageOnDiskPacked.cpp:569, 1145` 直接把 `#if CLICKHOUSE_CLOUD` 成员定义放在原 `.cpp` 文件内，不另起 `*Cloud.cpp` 影子文件（仅当官方显式 `#include` 独立云头文件如 `Iceberg/CompactionCloud.h` 时才单独建文件）。
- **我们怎么做**：为了零改动原 `.cpp` 新建了 4 个 `*Cloud.cpp` 并靠 CMake 目录扫描编入，导致同一类的成员散落两处（读 `DataPartStorageOnDiskFull.cpp` 看不到 `tryCommitTransaction`/`undoTransaction`）。
- **建议改法**：将 `DataPartStorageOnDiskFull`、`Context` 等处的 `#if CLICKHOUSE_CLOUD` 成员定义放回原 `.cpp`，与 `DataPartStorageOnDiskPacked.cpp` 保持一致（若为便于将来 rebase 刻意保留，则仅限于未实现的桩，已实现的 `DataPartStorageOnDiskFull` 建议合并回原文件）。

### S2（系统表文件组织偏离官方一表一文件惯例）
- **位置**：`src/Storages/System/StorageSystemVirtualParts.{h,cpp}`。
- **官方怎么做**：`src/Storages/System/` 下严格一张系统表一对 `.h/.cpp`（如 `StorageSystemReplicas.{h,cpp}`、`StorageSystemReplicationQueue.{h,cpp}`、`StorageSystemReplicatedFetches.{h,cpp}`）。
- **我们怎么做**：把 `StorageSystemVirtualParts` 和 `StorageSystemSharedMergeTreeFetches` 塞进了同一个 `StorageSystemVirtualParts.{h,cpp}`（且第 5 步还在继续往里塞 `outdated_parts`/`condemned_parts`）。
- **建议改法**：按官方惯例拆为一表一对文件，公共遍历辅助提取到独立小工具。

### S3（缺少表级 `ReplicaSet` 缓存，表内自造状态容器分散）
- **位置**：`src/Storages/StorageSharedMergeTree.h:221-228`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:299-319, 471-483`。
- **官方怎么做**：官方有表级副本集合缓存与事件（`ProfileEvents.cpp:1432-1434` `SharedMergeTreeReplicaSetUpdatesFromZooKeeper*`、`MergeTreeSettings.cpp:1680-1684` `shared_merge_tree_replica_set_max_lifetime_seconds` = 1800s）；RMT 将虚拟分片、队列、待执行任务状态收口在 `ReplicatedMergeTreeQueue`。
- **我们怎么做**：`MergeSelectingTask::select()` 与 `takeOverIntentions()` 每轮都直查 Keeper `replicas` + 全部 `is_active`；`StorageSharedMergeTree` 里分散放了 `claimed_merges`、`live_intentions`、`pending_intention_releases`、`pending_lock_releases` 四套锁和容器。
- **建议改法**：抽取表级 `ReplicaSet` 缓存（供合并窗口等读多写少场景复用；需要强一致的 outdated 确认仍直读 Keeper），并在重构 M1 时把待调度任务与意图状态收口到统一管理器。

### S4（盘层硬编码 MultiRead 批大小，未接入官方服务器设置）
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h:68`、`MetadataStorageFromKeeper.cpp:48`。
- **官方怎么做**：`src/Core/ServerSettings.cpp:1380-1382` 声明了 Cloud 专用设置 `keeper_multiread_batch_size`（默认 10000，0 禁用分批）；第 3 步 `SharedMergeTreePartsUpdater` 已接入。
- **我们怎么做**：盘层硬编码 `MULTI_READ_BATCH = 100`。
- **建议改法**：统一从 `global_context->getServerSettings()[ServerSetting::keeper_multiread_batch_size]` 读取（为 0 时不分批）。

### S5（`system.replicas.future_parts` 与 `shared_merge_tree_use_too_many_parts_count_from_virtual_parts` 未对齐）
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:890-896`、`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:142-209`。
- **官方怎么做**：设计 7.2 要求 `system.replicas.future_parts` 反映意图数；`MergeTreeSettings.cpp:1642-1645` 有 `shared_merge_tree_use_too_many_parts_count_from_virtual_parts`（默认 false），应通过在 `StorageSharedMergeTree` 覆盖基类分区计数入口接入 `delayInsertOrThrowIfNeeded()`。
- **我们怎么做**：`getStatus()` 填了 `merges_in_queue` / `queue_size`，但 `future_parts` 为 0；上述设置尚未接入。
- **建议改法**：`getStatus()` 补充 `future_parts` 统计；需要支持虚拟分片计数限流时通过覆盖基类虚函数接入，不在 `SharedMergeTreeSink` 另起一套。

### 边界说明（合理推断，不算偏离，无需重做）
- `_blob_manager/links/<id>` + `"link:<id>"` 普通文件硬链接、60 秒分桶 `memo_ids/<bucket>/<M>`、`parts/<p>/intention-<结果名>` + `locked_by` 协议：官方均只留下外围符号/设置/指标痕迹，无内部节点布局证据；设计稿第 14 节已明确标【推断】，且与官方公开接口（`gtest_metadata_local_disk.cpp`、`IMetadataStorage`、`DistributedMergePredicate`）自然贴合，**可保留**（配套指标 `SharedMergeTreeAssignedCurrentParts` 可择机补上，`SharedMergeTreeBlobRefCounterNodes` 留第 12 步补齐）。
