# 第 0–4 步偏离审查交叉核对（二，2026-12-16）

## 一、重判我方 M2

我方上一版 M2 的主要依据确实错误：`PartsKillerThread.cpp:46–112` 是第 5 步未提交代码，不是官方代码；而官方 RMT `StorageReplicatedMergeTree.cpp:491–495` 明确就是每表一个 `merge_selecting_task`，通过 `Context::getSchedulePool()->createTask` 创建。因此“每表一个合并选择任务”本身不是结构偏离，应撤销我方 M2 的这一部分判断。

但仍保留一个**缩小后的结构问题（建议，不再列必须改）**：官方 RMT 的每表选择任务只是调度器，真正执行由 `BackgroundJobsAssignee` → `Context::getMergeMutateExecutor()`（`BackgroundJobsAssignee.cpp:71–85,125–172`）；当前 SMT 选择器也使用 Context schedule pool，执行也使用官方 `scheduleMergeMutateTask`，所以主结构已经对齐。表内 `claimed_merges/live_intentions/pending_intention_releases` 是 SMT 意图协议需要的状态，不足以证明必须抽成 Context 服务。只需后续检查 stop/wait 生命周期，不应因“每表 task”本身重构。

## 二、agy 报告逐条判断

### agy M1：PartsUpdater 吞并第二段拉取

**同意，必须改。**

- 官方痕迹：`src/Common/ProfileEvents.cpp:1401–1416` 把 `SharedMergeTreeScheduleDataProcessingJob*`、`SharedMergeTreeHandleFetchPartsMicroseconds`、`SharedMergeTreeHandleOutdatedParts*` 归到 `scheduleDataProcessingJob`；`src/Storages/MergeTree/MergeTreeSettings.cpp:1563–1566` 对 `shared_merge_tree_parts_load_batch_size` 的解释是“metadata jobs to schedule at once”；RMT `StorageReplicatedMergeTree.cpp:4315–4345` 由 `BackgroundJobsAssignee` 把 fetch/merge 任务交给对应执行器。
- 当前实现：`SharedMergeTreePartsUpdater.cpp:301–443` 在自己的一个 schedule task 中串行 `loadSharedPartObject`，`load_batch` 只是循环分段，没有 `assignee.scheduleFetchTask`；`StorageSharedMergeTree::scheduleDataProcessingJob` 只弹自造 merge 队列。
- 这不是“官方 SMT 私有实现可以任意不同”的问题：设置名、ProfileEvents 名和第八稿 5.4 第 2 段都直接指向官方使用方式。应让第一段只更新 `VirtualParts`，第二段由 `scheduleDataProcessingJob(BackgroundJobsAssignee&)` 调度 fetch jobs，切换/Outdated 收尾在对应任务完成后执行。当前结构会丢掉 `parts_load_batch_size` 的并发语义，也把第 5 步 blocking parts 继续压进错误层。

### agy M2：改公共 DiskObjectStorageTransaction、删 `_transactions`

**不同意“删 `_transactions`”；同意“当前进程级 static pending 应调整”。**

1. **哪边更贴官方结构**：用户已定 `_transactions` 必须保留。依据不是猜测：`tests/integration/test_scheduler_io/test.py:240–245` 明确 `s3_with_keeper` 的 `use_fake_transaction=false`，走普通 `DiskObjectStorageTransaction`；该公共文件在本版本没有 `CLICKHOUSE_CLOUD` 分支，不能据“官方云版可能改过”推翻。SMT 的表层 `tryCommit()` 只覆盖公开 `tryCommit` 路径，盘上的普通 `commit()` 仍由公共调用链使用；第 1 步报告还核到跨盘复制外层会再次 `undo()`。结果未知时仅在公共 D 加三行、把孤儿全部交 cleaner，会改变普通盘事务的官方失败语义，并且无法保证本步所有普通 commit 调用方都以 `need_rollback_blobs=false` 进入。保留 `_transactions` 是更贴当前官方挂接事实的选择。
2. **static pendingTransactions()**：agy 的批评成立，但结论应是“移到 Context/进程生命周期对象”，不是删除证明。当前 `MetadataStorageFromKeeper.cpp:85–99` 的 `.cpp static` 确实绕过了 Context；同一进程多个 Context/盘对象、测试重载和清理任务共享状态，官方 Context 对共享后台状态有现成模式（`Context.cpp:670–680,5734–5753`）。建议把 pending registry 放进 Context 的 Cloud 私有状态，按真实 Keeper 域/证明 UUID 管理；MetadataStorage 只持 Context 引用。若 Context 生命周期不能覆盖所有盘对象，再建明确的进程级服务对象，但不要裸 static。
3. **无限等待循环**：agy 指出的问题成立。`MetadataStorageFromKeeper::waitForTransactionOutcome()` 当前没有上限；这与公共 `DiskObjectStorageTransaction::waitBlobRemoval()` 的 100 轮上限不是同一语义，不能直接拿 100 轮替代“提交结果证明”，但也不能让普通用户请求无限卡死。保留 `_transactions` 后建议分离“安全证明”和“用户等待”：安全层在未知时绝不 undo；等待达到公开/业务超时后返回 `UNKNOWN_STATUS_OF_INSERT` 或交服务器现有 shutdown/后台恢复策略，记录继续由 cleaner/所属进程清理。这里是必须改，但不是删 `_transactions` 的理由。
4. `old_transactions_delay_sec` 的用途应只用于后台清理年龄筛选，不能用于推断提交未发生；当前设计和代码方向符合这一点。

### agy M3：基类契约、共享 ID、析构和会话入口

**部分同意，按项判断：**

- `partIsAssignedToBackgroundOperation()`：**同意，建议改为必须在第 4 步前补。** RMT `StorageReplicatedMergeTree.cpp:4404–4407`、普通 MergeTree `StorageMergeTree.cpp:1873–1877` 都不是恒 false；SMT 有 `locked_by`/intention 和 running merge，恒 false 会让基类错误地把正在合并/领取的片当可用。
- `getTableSharedID()`：**同意建议，但不是当前第 0–4 步必须改。** RMT `StorageReplicatedMergeTree.cpp:10553` 有共享表 ID；跨表硬链接路径 `MergeTreeData.cpp:11492` 会用它。SMT 当前 MOVE/REPLACE 尚未实现，等第 7 步前必须接入稳定的 `path_on_disk`/表共享 UUID，不能留空串。
- 析构兜底：**同意建议。** RMT 析构/关闭路径保证 `background_operations_assignee.finish()` 幂等完成；SMT `shutdown()` 异常时不能跳过执行器收尾。尤其第 4 步已把 Claim/merge task 放入官方执行器，表析构必须有最终兜底。
- 会话入口统一：**同意建议，不同意把所有 `Context::getZooKeeper()` 都判成偏离。** 结果未知核实明确需要主会话，当前直接取 Context 主会话是有设计依据的；但应封装“主会话栅栏/最新会话”方法，普通表操作用 Storage 的会话入口，避免未来辅助/池连接混用。

### agy S1：`*Cloud.cpp` 影子文件

**部分同意。** `DataPartStorageOnDiskFullCloud.cpp` 与官方同目录 `DataPartStorageOnDiskPacked.cpp` 的 `#if CLICKHOUSE_CLOUD` 成员定义相比，确实是为了不改官方 `.cpp` 而分叉文件，结构不如原文件内条件编译清楚。若用户原则优先“源码结构和官方一致”，建议合回对应官方 `.cpp`，严重度建议；但这不是 SMT 协议正确性必须改。`ContextCloud.cpp` 等包含与 Cloud 结构桩有关，不能简单全部合并，需按各官方文件已有 Cloud 条件组织。

### agy S2：系统表一表一文件

**同意建议。** `StorageSystemVirtualParts.cpp` 同时承载 `StorageSystemVirtualParts` 和 `StorageSystemSharedMergeTreeFetches`，而 `src/Storages/System/` 的官方惯例是每表一对文件。第 5 步继续加表会扩大混杂。拆分不改变协议，但应在继续扩展前做。

### agy S3：ReplicaSet 缓存

**同意方向，不同意现在列为必须改。** 官方确有 `SharedMergeTreeReplicaSetUpdates*` 事件和 `shared_merge_tree_replica_set_max_lifetime_seconds`（`MergeTreeSettings.cpp:1680–1684`），说明最终形态应有副本集合缓存；当前每轮直读 `replicas/is_active` 是第 4 步最简单安全做法，不能为了缓存牺牲接管/确认等强一致读。第 5 步 outdated 确认应按设计直接读/核版本，普通 merge 选择可接入缓存。列建议。

### agy S4：盘层 `MULTI_READ_BATCH=100`

**同意，建议改；规模上应提升为必须在盘层正式收口前改。** 官方 `ServerSettings.cpp:1380–1382` 已有 Cloud `keeper_multiread_batch_size`，第 3 步 PartsUpdater 已使用它。`KeeperBlobManager.h:68` 和 `MetadataStorageFromKeeper.cpp` 仍硬编码 100，造成同一官方设置在不同 Keeper 读路径出现两套批量语义。应通过 Context/server settings 统一，值 0 表示禁用 batching；同时仍要保留 payload/request byte 上限，不能盲目把所有死队列 payload 放进一个 MultiRead。

### agy S5：`future_parts` 和虚拟分片计数

**同意。** 官方设置 `shared_merge_tree_use_too_many_parts_count_from_virtual_parts`（`MergeTreeSettings.cpp:1642–1645`）和设计 7.2 都要求 SMT 的 `system.replicas.future_parts`/too-many-parts 判断能看到虚拟分片与意图。当前 `StorageSharedMergeTree::getStatus()` 的 future_parts 仍为 0，`delayInsertOrThrowIfNeeded` 也没有接入虚拟分片计数。属于后续第 5 步前必须补的基类挂接，不应在 Sink 自造另一套计数。

## 三、我认可的最终“必须改”清单

### 现在就必须改

1. **第 3 步第二段拉取结构**：PartsUpdater 只负责第一段虚拟分片；第二段进入官方 `scheduleDataProcessingJob`/`BackgroundJobsAssignee`，用 `FetchesExecutor` 按 `shared_merge_tree_parts_load_batch_size` 调度，而不是单线程 for 循环。
2. **结果未知等待上限**：保留 `_transactions` 证明，但把 `pendingTransactions()` 从 `.cpp static` 移到 Context/明确生命周期的服务对象；普通等待不能无限循环，超时返回未知并保留证明/对象，不能 undo。
3. **`partIsAssignedToBackgroundOperation()`**：接入意图锁定/运行合并状态，不能恒 false。
4. **第 5 步前统一服务器级清理生命周期**：沿用已经核到的官方形态 `Context::getPartsKillerThread().registerTable()`，不要在表内或其他自有单例建 PartsKiller/SnapshotCleaner。

### 第 5 步前必须补

5. **`getTableSharedID()`**：实现稳定共享表 ID，避免跨表共享数据/硬链接路径继续使用空串。
6. **虚拟分片计数挂接**：`future_parts` 与 `shared_merge_tree_use_too_many_parts_count_from_virtual_parts` 走基类入口，不在 Sink 另造计数。
7. **盘层 MultiRead 设置统一**：KeeperBlobManager/MetadataStorageFromKeeper 使用官方 `keeper_multiread_batch_size`，同时保留实际请求字节边界。

### 明确不是必须改

- M2 的 `_transactions` 删除：**不接受**，用户已定且官方公共调用链支持保留。
- 第 4 步“每表一个 merge selector”：**不接受偏离指控**，RMT `StorageReplicatedMergeTree.cpp:491–495` 正是每表一个 task。
- `VirtualParts` 直接读候选 Keeper：**不接受偏离指控**，设计 5.5/第 11 步明确要求 merge predicate 重新直读候选分区。
- `g+2k+9`、`intention/locked_by`、`memo_ids`、硬链接中心记录：当前有必要的官方挂接痕迹或安全理由，保留并维持推断标记。
