# 结构修正批第 1 轮审查报告

**结论：不放行**（共 6 项必须改：基础正确性/并发/生命周期 5 项，官方事件语义对齐 1 项；另有 4 项建议）。

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，相对 `4164dddd4` 的未提交改动），对照 [2026-12-16-deviation-fix-list.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-deviation-fix-list.md) 与 [2026-12-17-deviation-fix-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-deviation-fix-report.md)。

总体肯定：影子 `*Cloud.cpp` 合回官方 `.cpp` 末尾 `#if CLICKHOUSE_CLOUD` 块、4 个私有程序迁至 `programs/`、4 张系统表拆成一表一对文件、`~StorageSharedMergeTree()` 析构兜底与会话入口收口、`partIsAssignedToBackgroundOperation()`、`system.replicas.future_parts`、`KeeperBlobManager::multiReadBatch()`、`pendingTransactions` 迁入盘实例与注释补充、第 5 步 S1 下移 `listPostOrder` 均做得干净且与官方结构一致。主要问题集中在**第二段拉取切入 `scheduleDataProcessingJob()` 后的并发与调度器契约**以及 **`getMaxPartsCountAndSizeForPartition()` 的分区错配**。

---

## 一、基础正确性：逻辑漏洞、边界情况、并发、异常路径、重启与断线

### 必须改

#### M1. `SharedMergeTreePartsUpdater.cpp:489-497, 536-564` + `MergeTreeBackgroundExecutor.cpp:222, 245-249`：断线/停表取消排队拉取任务导致 `fetches` 永久泄漏、副本再也无法重连激活；且 `fetches.erase` 与写入 `loaded_parts` 之间存在空窗
- **泄漏与无法重连**：`scheduleCatchUp()` 在 `L539` 先写入 `fetches.emplace(name, Stopwatch())`，再于 `L557` 提交 `ExecutableLambdaAdapter(job, ...)` 到 `fetches_executor`。若任务仍在 pending 队列尚未执行时触发断线/停表（`partialShutdown()` → `background_operations_assignee.finish()` → `MergeTreeBackgroundExecutor::removeTasksCorrespondingToStorage()`），`MergeTreeBackgroundExecutor.cpp:222, 245-249` 会取消并销毁 pending 任务（`ExecutableLambdaAdapter::cancel()` 是空操作，`IExecutableTask.h:72`），**`job()` 永不执行**，`loadPart()` 中的 `SCOPE_EXIT({ fetches.erase(name); })`（`L493`）也永不执行，`name` 永久滞留在 `fetches` 中。
  - 随后副本重连（`SharedMergeTreeRestartingThread` → `updateFromKeeper(true)` → `catchUpLocally(true)`）会在 `L610` 命中 `if (fetches.contains(name)) throw Exception(ErrorCodes::UNFINISHED, ...)`，10 次重试全败，**副本卡死在 readonly 永远无法重新激活**；同时 `system.shared_merge_tree_fetches` 残留僵尸项、`answerOutdatedPart()` 永久返回 `InUse`。
- **并发空窗**：`loadPart()` 返回前在 `L493` 就 `fetches.erase(name)`，之后 `job` 才在 `L547-548` 锁 `loaded_mutex` 写 `loaded_parts[name]`。两步之间 `scheduleCatchUp()` / `catchUpLocally()` 既看不到 `loaded_parts` 又看不到 `fetches`，会重复发起拉取（或同步装完并切换后，后台 `job` 又把旧对象写回 `loaded_parts[name]`）。
- **改法**：
  1. 在 `fetches.emplace(name, ...)` 时构造 RAII 守卫（如带自定义 deleter 的 `std::shared_ptr<void>`）并移入 `job`，去掉 `loadPart()` 内的 `fetches.erase(name)`；
  2. `job` 内先锁 `loaded_mutex` 写入 `loaded_parts`，再释放守卫（先可见、后离 `fetches`，消除空窗）；无论 `scheduleFetchTask` 返回 `false` 还是 pending 任务被执行器取消销毁，守卫析构均保证 `fetches.erase(name)` 执行；
  3. 在 `SharedMergeTreePartsUpdater::stop()`（`partialShutdown()` 中于 `background_operations_assignee.finish()` 之后调用）中清空 `loaded_parts`，避免断线前残留对象带入下一次会话。

#### M2. `SharedMergeTreePartsUpdater.cpp:567-584` + `StorageSharedMergeTree.cpp:1321-1356` + `BackgroundJobsAssignee.cpp:79-84, 165-184`：仅做分区切换未入队任务时返回 `true`，违反 `BackgroundJobsAssignee` 契约导致后台调度器停摆
- **问题**：`BackgroundJobsAssignee::threadFunc()`（`BackgroundJobsAssignee.cpp:172, 182-183`）只在 `scheduleDataProcessingJob()` 返回 `false` 时调 `postpone()`；返回 `true` 时**不调用 `trigger()` 也不调用 `postpone()`**（默认调用方已在 `scheduleFetchTask()` / `scheduleMergeMutateTask()` 中调过 `trigger()`，`BackgroundJobsAssignee.cpp:74, 82`）。
- 当 `scheduleCatchUp()` 仅将 `loaded_parts` 切换生效（`L567-568` `something_done = true`）、未调用 `assignee.scheduleFetchTask()` 且无待调度合并时，`scheduleDataProcessingJob()` 返回 `true`（`StorageSharedMergeTree.cpp:1340`），但**无人调用 `trigger()` 或 `postpone()`**。
- **后果**：`background_operations_assignee` 定时任务停摆，直到下一次外部 `trigger()`（空闲表最长 1 小时 `shared_merge_tree_idle_parts_update_seconds`）：刚变为 `Outdated` 的分片在过 `old_parts_lifetime` 后无人触发 `forgetOldOutdatedParts()`；同轮被 `isSame == false` 延后的其它分区也不会自动重跑。
- **改法**：区分“向执行器成功提交了任务（`assignee` 已 `trigger()`）”与“仅完成了本地切换”。若本轮没有向执行器提交任何任务（拉取或合并）：仍有未完成项（`!complete`）时显式调 `assignee.trigger()` 再返回 `true`；否则返回 `false`，让 `BackgroundJobsAssignee::threadFunc()` 走 `postpone()` 保持周期退避唤醒。

#### M3. `SharedMergeTreePartsUpdater.cpp:598-629`：`catchUpLocally()` 复用 `loaded_parts[name]` 后未擦除，导致分片 `use_count >= 2` 破坏 `isSharedPtrUnique()` 并阻挡删除链
- **问题**：`catchUpLocally()` 在 `L603-604` 拷贝了 `loaded_parts[name]`，经 `L627` `switchPartition()` 激活进入 `data_parts_by_info`，但**从未从 `loaded_parts` 擦除**（只有 `scheduleCatchUp()` 在 `L573` 擦除）。
- **后果**：该分片被 `data_parts_by_info` 与 `loaded_parts` 两处共同持有（`use_count >= 2`）。此后它若变为 `Outdated`，`isSharedPtrUnique(part)` 恒为 `false`：`forgetOldOutdatedParts()` 无法释放，且 `StorageSharedMergeTree::answerOutdatedPart()`（`StorageSharedMergeTree.cpp:839`）持续返回 `InUse` 阻挡 `OutdatedPartsQuorumThread`，直到 `scheduleCatchUp()` 碰巧再次运行（空闲表可滞留 1 小时）。
- **改法**：`catchUpLocally()` 在 `switchPartition()` 成功后立即从 `loaded_parts` 擦除该分区的 `to_load` 项（或直接取出所有权）。

#### M4. `SharedMergeTreePartsUpdater.cpp:390-394, 571-579`：分区短暂 `incomplete` 或切换延后时清空其全部 `loaded_parts` 可致高并发下反复重拉活锁；且 `loaded_parts` 仅按名索引
- **问题 1（误清导致抖动/活锁）**：`makePlan()` 遇到 `plan.snapshot.incomplete.contains(partition_id)` 时直接 `continue`（`L390`），该分区所有分片均不进入 `wanted_loads`。随后 `L578` `std::erase_if(loaded_parts, ... !wanted_loads.contains(entry.first))` 会**一次性清空该分区已装好的全部 `loaded_parts`**；同理 `L571-573` 在 `switchPartition()` 因 `isSame == false` 延后时也把整分区 `loaded_parts` 全部清掉。持续写入下，每次第一段短暂把分区置为 `incomplete` 或更新分区 stat，第二段都得把已装好的几十个分片全部扔掉重拉，可能长期切不上去。
- **问题 2（仅按名索引）**：`loaded_parts` 以 `String name` 为键、不含 `record_czxid`；若跨轮保留，分区 `FORGET` 后重建同名分片时可能误复用旧分片对象。
- **改法**：
  1. `loaded_parts` 记录 `(name, record_czxid)`（或值里带 `record_czxid`，读取时核对 `record.stat.czxid` 一致才复用）；
  2. 仅在 `switchPartition()` **成功**后擦除该分区的 `loaded_parts`；`L578` 清理时跳过属于 `plan.snapshot.incomplete` 分区的条目（只清理已完整读出且不再需要的分片）。

#### M5. `StorageSharedMergeTree.cpp:1631-1652`：`getMaxPartsCountAndSizeForPartition()` 混用虚拟分片最大分区数与本地另一分区的字节数，可错误绕过 `TOO_MANY_PARTS`
- **问题**：基类 `MergeTreeData::getMaxPartsCountAndSizeForPartitionWithState()`（`MergeTreeData.cpp:7673-7680`）返回 `{max_parts_count, argmax_parts_size}`（**同一个最大分片数分区**的总大小），`delayInsertOrThrowIfNeeded()`（`MergeTreeData.cpp:7778-7786`）据此算 `average_part_size = size_of_partition / parts_count_in_partition`，超过 `max_avg_part_size_for_too_many_parts` 时豁免 `TOO_MANY_PARTS`。
- 当前代码把虚拟分片里最大分区 `P_virtual` 的 `max_count` 和本地最大分区 `P_local` 的 `local.second` 拼在一起返回。若 `P_local` 有 50 个共 500 GB 的大分片，而另一分区 `P_virtual` 在其它副本上堆积了 3000 个 1 KB 小分片，会算出 `average_part_size = 170 MB` 从而错误绕过 `TOO_MANY_PARTS`。
- **改法**：遍历 `parts_updater.getVirtualParts()` 时记录达到 `max_count` 的 `argmax_partition_id`，再对**这个 `argmax_partition_id`** 汇总本地 `Active` 分片的总字节数（该分区本地尚无分片时为 0，保守不豁免）。

### 建议（基础正确性）

- **S1（`MetadataStorageFromKeeper.cpp:118-120, 272-315` — 旧路径 `_transactions/<ServerUUID>/<id>` 兼容说明）**：
  - 核查结论：**无正确性或启动冲突**。`createAncestors`/`createIfNotExists` 可在已有 `<ServerUUID>` 节点下共存创建 `<disk_name>` 子节点，`waitForTransactionOutcome()` 与 `cleanupOldTransactions()` 均严格限定在 `<ServerUUID>/<escapeForFileName(盘名)>/` 内；`escapeForFileName` 单射不会与其它盘名碰撞，`DiskSelector.cpp:178-180` 重载复用盘实例也不丢 `pending_transactions`。
  - 遗留点：从修改前旧二进制原地升级时，旧平铺路径 `_transactions/<ServerUUID>/<old_id>` 下若残留节点（或将来改盘名/删盘后遗留的旧 `<盘名>` 子树），新版的 `cleanupOldTransactions()` 不会再清它们（且切勿盲目删除 `<ServerUUID>/` 下空兄弟节点，以免误删同机另一盘刚建好的空 `<other_disk>` 目录破坏其 `transactions_path_czxid`）。建议在文档/升级说明中明确旧路径记录交由 `shared-merge-tree-garbage-cleaner` 清理。
- **S2（`SharedMergeTreePartsUpdater.cpp:194-217, 606-615` — `SYSTEM SYNC REPLICA` 等待后台拉取）**：
  - 当前 `catchUpLocally()` 遇 `fetches.contains(name)` 抛 `UNFINISHED`，`updateFromKeeper(true)` 最多重试 10 次（总计仅睡 4.5s）且每次重跑完整 `updateVirtualParts()`。若某个宽分片后台拉取超过 4.5s，`SYSTEM SYNC REPLICA` 会直接失败。建议对正在后台拉取的分片改用条件变量等待其完成（受查询取消/超时控制，且等待时不重复全量扫 Keeper）。
- **S3（测试补充）**：
  - 修完 M1–M6 后建议补测：(1) 拉取任务在 `fetches_executor` 排队/执行中触发断线 `partialShutdown` 后重连激活（覆盖 M1）；(2) 仅完成分区切换、无新拉取/合并时，验证 `forgetOldOutdatedParts()` 到期仍会自动执行（覆盖 M2）；(3) `SYSTEM SYNC REPLICA` 命中 `loaded_parts` 后该分片被合并淘汰，验证 `answerOutdatedPart()` 可返回 `NotUsed`（覆盖 M3）；(4) `shared_merge_tree_use_too_many_parts_count_from_virtual_parts = 1` 下“本地大分区 + 远端小分片爆表分区”混合场景（覆盖 M5）。

---

## 二、官方 Cloud 做法 / RMT 同类结构对齐核查

### 必须改

#### M6. `StorageSharedMergeTree.cpp:1321-1356`、`SharedMergeTreePartsUpdater.cpp:501-502, 537, 581-583`：`SharedMergeTreeScheduleDataProcessingJob*` 与 `SharedMergeTreeFetchDeduplicated` 事件位置偏离官方语义
- **官方依据**：`src/Common/ProfileEvents.cpp:1401-1415`：
  - `SharedMergeTreeScheduleDataProcessingJob`: `"How many times scheduleDataProcessingJob called/"`
  - `SharedMergeTreeScheduleDataProcessingJobNothingToScheduled`: `"How many times scheduleDataProcessingJob called but nothing to do"`
  - `SharedMergeTreeScheduleDataProcessingJobMicroseconds`: `"scheduleDataProcessingJob execute time"`
  - `SharedMergeTreeFetchDeduplicated`: `"Number of part fetches deduplicated because the part was already being fetched or produced by another thread"`
- **问题**：
  1. `SharedMergeTreeScheduleDataProcessingJob`、`...Microseconds`、`...NothingToScheduled` 现记在 `SharedMergeTreePartsUpdater::scheduleCatchUp()` 中而非 `StorageSharedMergeTree::scheduleDataProcessingJob()` 中：当本轮无新分片可拉但 `scheduleDataProcessingJob()` **实际调度了一个合并任务**时，仍会误增 `SharedMergeTreeScheduleDataProcessingJobNothingToScheduled`，且计时不包含合并调度。
  2. `SharedMergeTreeFetchDeduplicated` 目前只在 `L438`（`PreActive`，"produced by another thread"）计数，而在 `L537` 命中 `fetches.contains(name)`（"already being fetched"）时未计数。
- **改法**：将 `SharedMergeTreeScheduleDataProcessingJob` / `Microseconds` / `NothingToScheduled` 移至 `StorageSharedMergeTree::scheduleDataProcessingJob()` 统一覆盖拉取与合并两条路径；在 `SharedMergeTreePartsUpdater.cpp:537` 命中 `fetches.contains(name)` 时递增 `SharedMergeTreeFetchDeduplicated`。

### 建议（官方对齐）

- **S4（`SharedMergeTreePartsUpdater.cpp:495`、`StorageSharedMergeTree.cpp:1164-1171`）**：`ProfileEvents.cpp:1406` 原文 `SharedMergeTreeHandleFetchPartsMicroseconds` 是 `"Time of handling fetched parts in scheduleDataProcessingJob"`（现计在拉取工作线程 `loadPart()` 内）；另外 `StorageSharedMergeTree::loadSharedPartObject()` 的 `updateCache`（`L1164`）与 `loadColumnsChecksumsIndexes`（`L1171`）正好对应官方事件 `SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds` 与 `SharedMergeTreeLoadChecksumAndIndexesMicroseconds`（`ProfileEvents.cpp:1416-1417`），可顺手接入。

### 已对齐项核认（无问题）
- 5 个 `*Cloud.cpp` 合回对应官方 `.cpp` 末尾 `#if CLICKHOUSE_CLOUD` 块（照 `DataPartStorageOnDiskPacked.cpp`），`CompactionCloud.h` 与 `CloudReadinessHandler.{h,cpp}` 保留独立文件，官方原代码零侵入；
- 4 个私有程序移至 `programs/` 下按 `keeper-client` 模式通过 `clickhouse_program_add` + `programs/CMakeLists.txt` 的 `if (CLICKHOUSE_CLOUD)` 挂接；
- 4 张 SMT 系统表拆为一表一对文件，挂接在 `attachSystemTables.cpp` 的 `#if CLICKHOUSE_CLOUD` 中；
- `~StorageSharedMergeTree()` 幂等 `background_operations_assignee.finish()`、`getZooKeeperIfTableShutDown()`、`getZooKeeperAfterFence()`、`partIsAssignedToBackgroundOperation()` 均与 RMT 同类结构一致；
- `pendingTransactions` 移入 `MetadataStorageFromKeeper` 实例 + `waitForTransactionOutcome` 注释 + `KeeperBlobManager::multiReadBatch()` 均符合三家对齐清单。

---

## 三、4 个新无痕迹点逐条确认

1. **副本激活和 `SYSTEM SYNC REPLICA` 仍在当前线程装载** — **同意方向（需修 M1/M3，建议改 S2）**
   - 官方痕迹：`web/01-blog-sharedmergetree-lightweight-updates.md:165`、`web/13-docs-statements-system-update-delete.md:108-115`、`web/36-changelogs-smt-mentions.md:44` 仅说明 `SYNC REPLICA` 为轻量拉取元数据且不等待其它查询，无执行线程归属痕迹。激活时 `background_operations_assignee` 尚未启动，当前线程装载合理；`SYNC REPLICA` 同步装载可接受，但必须修掉复用 `loaded_parts` 不擦除（M3）及断线 `fetches` 泄漏（M1），并建议改善遇后台拉取时的等待策略（S2）。
2. **四个私有程序源文件名**（`SharedCatalogUtil.cpp`、`SharedMergeTreeGarbageCleaner.cpp`、`ClearZooKeeperLocks.cpp`、`Mangler.cpp`）— **同意**
   - 官方痕迹：开源代码仅在 `programs/main.cpp:100-108, 188-196` 给出子命令名和入口函数名，无源文件名痕迹；当前“目录 kebab-case + 源文件 PascalCase + `clickhouse_program_add`”与 `programs/keeper-client/` 等官方子程序惯例完全一致。
3. **`too_many_parts` 用虚拟分片数但分区大小用本地值** — **方向同意，但实现有 bug（见 M5）**
   - 官方痕迹：`MergeTreeSettings.cpp:1643-1646` 仅说明计数依赖 Keeper 共享数据，未说明大小来源，且 Keeper 虚拟分片记录确实不含分片大小。分区大小取本地值合理，但必须取**虚拟分片数最大那个分区（`argmax_partition_id`）**的本地字节数，不能混用本地另一分区的大小（M5）。
4. **后台装好的分片对象先放内存，整分区齐才切换** — **方向同意，但当前实现有 4 处缺陷（见 M1、M2、M3、M4）**
   - 官方痕迹：无暂存结构痕迹，`ProfileEvents.cpp:1406`（`"Time of handling fetched parts in scheduleDataProcessingJob"`）旁证 `scheduleDataProcessingJob` 承接已拉取分片的收尾切换，且符合设计稿 5.4 整分区原子切换要求。按 M1–M4 修复守卫/调度契约/擦除/`(name, czxid)` 与 `incomplete` 保护后即可成立。
