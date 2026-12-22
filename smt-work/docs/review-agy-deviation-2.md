# 第 0–4 步偏离审查交叉核对报告

依据：对 `docs/review-openai-deviation-1.md` 逐条核对，结合用户补充的官方证据重审本方 `docs/review-agy-deviation-1.md` 的 M2，并汇总最终认可的“必须改”清单。只读核对，未改代码。

---

## 一、对 OpenAI 报告（`docs/review-openai-deviation-1.md`）逐条核对

### 1. OpenAI M1：`src/Server/PrivatePrograms.cpp` 移回 `programs/` 目录结构
- **结论**：**同意（列必须改）**
- **理由**：核查 `src/Server/PrivatePrograms.cpp:5-7` 自身注释已写明，把 4 个 `mainEntryClickHouse*` 放进 `src/Server/` 纯粹是为了“不改 `programs/CMakeLists.txt`”。官方所有子程序入口都在 `programs/<name>/` 下由 `programs/CMakeLists.txt` 组织（`programs/main.cpp:100-106, 188-193`、`programs/CMakeLists.txt:95-160`），没有把程序 `mainEntry*` 塞进 `src/Server/`（编进 `dbms` 库）的做法。按“目录树照官方、不为了少改官方构建文件而破坏结构”的原则，应移回 `programs/` 并在 `programs/CMakeLists.txt` 加 `if (CLICKHOUSE_CLOUD)` 挂接（改动极小、零风险，且后续实现 `shared-merge-tree-garbage-cleaner` 时无需搬文件）。

### 2. OpenAI M2：将每表 `SharedMergeTreeMergeSelectingTask` 改为 `Context` 管理的服务器级服务
- **结论**：**不同意（去掉误引依据后，M2 不成立）**
- **理由**：
  1. OpenAI 引用的 `PartsKillerThread.cpp:46-112` 不是官方代码，而是本项目第 5 步尚未提交的草稿，不能当作官方证据。
  2. 官方 RMT（`src/Storages/StorageReplicatedMergeTree.cpp:491-496`）的 `merge_selecting_task` 本身就是**每表一个** `getContext()->getSchedulePool()->createTask(getStorageID(), ...)`，由表自己的 `RestartingThread` 启停（同文件 `:481-504` 的 `queue_updating_task`、`mutations_updating_task`、`mutations_finalizing_task` 全是每表一个 `SchedulePool` 任务）。
  3. 官方设置归属也印证了二者边界：`parts_kill_delay_period`、`snapshot_cleaner_period` 在 `ServerSettings.cpp`（服务器级，归 `Context` 管理）；而 `merge_selecting_sleep_ms`、`number_of_partitions_to_consider_for_merge`、`shared_merge_tree_range_for_merge_window_size` 在 `MergeTreeSettings.cpp`（表级）。
  4. 我们的合并**执行**已经复用官方 `background_operations_assignee` + `Context::getMergeMutateExecutor()`，没有另造第二套执行器。
  5. 第 4 步真正需要改的是本方 M1（`PartsUpdater` 吞并了本应属于 `scheduleDataProcessingJob()` + `FetchesExecutor` 的第二段并发拉取）和表内分散容器的适度收口（OpenAI S5 / 本方 S3），而不是把表级 merge selector 硬改成服务器级服务。

### 3. OpenAI S1–S8 逐条表态

| 编号 | OpenAI 意见 | 结论 | 理由 |
|---|---|---|---|
| S1 | `ContextCloud.cpp` 聚合不相关 Cloud API 桩，建议后续归位原文件或明确定位 | **同意** | 与本方 S1（`*Cloud.cpp` 影子文件）一致；第 0 步构建桩可按原 `.cpp` 归位，不让 SMT 依赖未实现桩 |
| S2 | `MetadataStorageFromKeeperCache` 放 Keeper metadata 内部有必要性，与外层对象缓存保持清晰边界 | **同意** | Keeper 节点缓存含 stat/代次/目录/link 语义，不能机械套 `MetadataStorageFromCacheObjectStorage`；现有分层合理 |
| S3 | `_transactions` 与 `_blob_manager/{links,refcount,dead}` 是公共挂接点下的私有实现，不再叠加同类节点 | **部分同意** | 同意不改 `DiskObjectStorageTransaction.cpp`、保留私有协议且不再叠加；但不同意放过其中的进程级静态 `pendingTransactions()`（见第二节） |
| S4 | 保留盘层仅标 `first_additional_request_idx` 边界，不向盘层渗入表级错误语义 | **同意** | 符合分层边界，现代码已遵守，后续继续保持 |
| S5 | `StorageSharedMergeTree` 成员过杂，第 5–8 步前抽离表协议协调对象 | **同意** | 与本方 S3 一致，可顺带补表级 `ReplicaSet` 缓存 |
| S6 | `MergeSelectingTask` 判定第 3 步直读 Keeper 不改 `VirtualParts` 符合官方设计 | **同意** | 符合 `DistributedMergePredicate` 证明和设计 5.5，无偏离 |
| S7 | `StorageSystemReplicas.cpp`、`attachSystemTables.cpp`、`registerStorageMergeTree.cpp`、`src/CMakeLists.txt` 挂接恰当 | **同意** | 属于官方预留挂接点的正确用法，应保留 |
| S8 | 第 5 步 `PartsKiller`/`SnapshotCleaner` 应由 `Context` 管理而非表内单例 | **同意** | 符合用户原则与官方 `Context` 管理模式（第 5 步已按此方向改写） |

---

## 二、对本方 M2（盘层 `DiskObjectStorageTransaction.cpp` 与 `_transactions`）的重审回应

### 1. 是否应改 `DiskObjectStorageTransaction.cpp:674-678`？
- **结论**：**撤回“改 `DiskObjectStorageTransaction.cpp` 3 行”的建议。**
- **核实依据**：
  - 核查 `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp` 全文：**0 处 `#if CLICKHOUSE_CLOUD` 块**；但该文件在 `tryCommit()`（`:718-750`）中已经公开保留了云端使用的 `MetaInKeeperCommitOutcome`、`smt_insert_fake_hardware_error`、`canRollbackBlobs(options, outcome)`，而普通 `commit()`（`:665-678`）保持原样。
  - `tests/integration/test_scheduler_io/test.py:245` 与 `storage_configuration.xml:23-24` 明确证实 `s3_with_keeper` 走的就是开源 `DiskObjectStorageTransaction`（`use_fake_transaction=false`）。
  - 我方**没有**官方云版修改过 `DiskObjectStorageTransaction.cpp` 的证据；相反，现有公开代码强指向官方云版并未修改该文件，普通 `commit()` 的结果未知处理确实放在私有 `MetadataStorageFromKeeper` 内部。
  - 按“结构和使用方式和官方一样”的标准，去改一个官方云版自己都没改的公共文件反而偏离官方结构。因此**不改 `DiskObjectStorageTransaction.cpp`，保留 `MetadataStorageFromKeeper` 内部的结果未知判定与 `_transactions`**。

### 2. 子点 1：进程级静态 `pendingTransactions()`（`MetadataStorageFromKeeper.cpp:88-98`）
- **结论**：**仍是必须改（结构偏离）**。
- **理由**：`static PendingTransactions pending;` 与“表内自建 `PartsKillerThread` 进程级单例”完全同构——用 `.cpp` 匿名空间里的静态全局对象保存跨盘/跨上下文共享状态，脱离 `Context` 生命周期管控（多 `Context` 测试、服务重载、静态析构顺序都不受控）。在 `Context`（`#if CLICKHOUSE_CLOUD` 成员）里托管 `PendingTransactions` 注册表，由 `MetadataStorageFromKeeper` 通过 `global_context` 访问，改动很小且结构与 `Context::getMessageBrokerSchedulePool()` / `Context::getPartsKillerThread()` 完全统一。

### 3. 子点 2：`waitForTransactionOutcome()` 的无上限等待循环（`MetadataStorageFromKeeper.cpp:259-283`）
- **结论**：**同意维持无上限等待（不改为 100 轮上限，不列必须改）**。
- **理由**：它与官方 `waitBlobRemoval`（`DiskObjectStorageTransaction.cpp:57-66`，100 轮上限）的性质完全不同：
  - `waitBlobRemoval` 等的是“已提交删文件的旧对象是否已被 `BlobKillerThread` 删掉”，超时提前返回只是让 S3 清理稍晚完成，**没有任何正确性或数据丢失风险**。
  - `waitForTransactionOutcome()` 处于不改 `DiskObjectStorageTransaction.cpp:665-678` 的约束下：`commit()` 只有两个出口——返回（调用方视为提交成功）或抛异常（`DiskObjectStorageTransaction.cpp:676` 无条件 `undo()` 删掉刚上传的新对象）。如果强加 100 轮上限：
    - 超限抛异常 → 对实际已提交的事务触发 `undo()`，**直接删掉已提交数据（数据丢失）**；
    - 超限正常返回 → 对实际未提交的事务**静默假报成功（丢写）**。
  - 因此在不改 `DiskObjectStorageTransaction.cpp` 的前提下，无法安全地给 `waitForTransactionOutcome()` 设固定次数退出，维持“判不出则持续退避等待，由服务器关机策略兜底”是唯一保正确性的做法（设计稿 4.3 已记录该取舍）。仅作一个小建议：若 `transactions_path` 的 `czxid` 变化导致不可判定，日志限频避免每 5 秒刷屏。

---

## 三、最终认可的“必须改”清单（第 0–4 步范围）

经交叉核对与重审后，第 0–4 步共有 **4 项必须改**（均边界清晰、无争议）：

1. **必须改 1（原 agy M1 — 任务调度模型）**：拆分 `SharedMergeTreePartsUpdater` 与 `StorageSharedMergeTree::scheduleDataProcessingJob()`。
   - `SharedMergeTreePartsUpdater` 只做第一段（刷新 `VirtualParts` 并 `background_operations_assignee.trigger()`）；
   - `StorageSharedMergeTree::scheduleDataProcessingJob(assignee)` 接管第二段（blocking/outdated 切换 + 通过 `assignee.scheduleFetchTask` 按 `shared_merge_tree_parts_load_batch_size` 并发调度元数据拉取 + 合并/变更任务调度），让 `SharedMergeTreeScheduleDataProcessingJob*`、`HandleOutdatedParts` 等官方事件归位。
2. **必须改 2（原 openai M1 — 官方程序目录结构）**：移除 `src/Server/PrivatePrograms.cpp`，按官方 `programs/` 目录树在 `programs/` 下建立私有程序入口/stub，并在 `programs/CMakeLists.txt` 以 `if (CLICKHOUSE_CLOUD)` 挂接。
3. **必须改 3（原 agy M2 收敛项 — 消除进程级静态单例）**：不改 `DiskObjectStorageTransaction.cpp`、保留 `_transactions` 和无上限等待；但将 `MetadataStorageFromKeeper.cpp:88-98` 中的进程级静态 `pendingTransactions()` 迁入 `Context`（`#if CLICKHOUSE_CLOUD`）统一管理生命周期。
4. **必须改 4（原 agy M3 — 基类与 RMT 关键契约）**：`StorageSharedMergeTree` 补齐 `partIsAssignedToBackgroundOperation()`（不再硬编码 `false`）、覆盖 `getTableSharedID()`、`~StorageSharedMergeTree()` 末尾幂等调用 `background_operations_assignee.finish()`，并将业务代码里零散的 `getContext()->getZooKeeper()` 收敛为显式表级会话方法（如 `getZooKeeperForFence()`）。

（注：两家各自提出的其余建议项——如 `*Cloud.cpp` 归位、系统表拆为一表一文件、抽取表级 `ReplicaSet` 缓存与表协议对象、盘层接入 `keeper_multiread_batch_size`、`system.replicas.future_parts` 等——均作为“建议”保留，不阻断主线推进。）
