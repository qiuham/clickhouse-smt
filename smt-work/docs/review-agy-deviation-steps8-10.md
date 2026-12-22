# 第 8–10 步整段偏离审查报告（`8fcdf46e7..c0f5aadec`）

- **审查范围**：`ClickHouse-official` 分支 `smt-official`，提交 `418eaffc3`（第 8 步 ALTER、变更、KILL、轻量删除、TTL）、`29e458732`（第 9 步轻量更新 / 补丁分片）、`c0f5aadec`（第 10 步一致读、OPTIMIZE、等待语义表、`RESTART REPLICA`、`WAIT LOADING PARTS`）。
- **审查原则**：官方代码尽量不改、只用挂接点，前提是结构和使用方式与官方一致；官方依据只认开源官方源码（`SharedMergeTree/` 之外）、官方设置/事件/指标/故障点/测试与 `docs/official-sources/`。只读审查，未改动代码。
- **总评**：第 8–10 步在“官方文件克制改动”和“复用官方 RMT/MergeTree 基础机制”上表现很好（全段 5095 行新增仅改了 2 个官方文件 5 处 `#if CLICKHOUSE_CLOUD` 挂接；第 8 步已按前轮建议抽出表级 `SharedMergeTreeReplicaSet`；第 9 步零官方文件改动完整接续官方补丁基础设施；前轮偏离修复主体保持良好）。但跨步整合后暴露出 **4 处必须改的跨步逻辑/并发/生命周期问题**（`L1–L4`）和 **4 处建议清理的架构债**（`L5`、`D1–D3`），建议在进入第 11 步（leader / 元数据提示 / 对端拉取）前先修完 `L1–L4`，并顺手收口 `D1`（第 11 步还要新增 HTTP 端点）。

---

## 一、逻辑上的跨步结构问题（生命周期、线程/任务模型、并发边界、停表/重启顺序、跨步交互）

### L1：第 10 步一致读在持 `lockForShare(query_id)` 的读路径内调用第 8 步 `mutations.applyStructure()` → `RWLock` AB-BA 死锁 + 查询中途换结构

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:56`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:957-972`、`src/Storages/StorageSharedMergeTree.cpp:1089-1092`
- **官方怎么做（出处）**：
  - `src/Common/RWLock.cpp:131`（`request_has_query_id = query_id != NO_QUERY`）：`RWLockImpl` 按写者优先/FIFO 排队，传入 `RWLockImpl::NO_QUERY` 不能重入当前查询已持有的 `Read` 锁组，遇到排队的写锁（`DROP` / `DETACH` / `RENAME` 的 `lockExclusively()`）会被排在写锁之后；
  - `src/Storages/StorageReplicatedMergeTree.cpp:6311-6344`（`readLocalSequentialConsistencyImpl`）与 `:6410-6440`（`totalRows`/`totalBytes`）在读路径内**从不调用 `executeMetadataAlter()`** 改表结构，且重取或使用快照时始终沿用 Planner 阶段确定的 `storage_snapshot->metadata`。
- **我们怎么做**：
  1. `SELECT ... SETTINGS select_sequential_consistency = 1` 在进入 `StorageSharedMergeTree::read()` / `totalRows()` / `totalBytes()` 之前已持有 `lockForShare(query_id)`。第 10 步 `syncForSequentialConsistency()`（`:56`）在读路径内直接调用第 8 步 `mutations.applyStructure(zookeeper)`，后者在 `applyStructureVersion()`（`SharedMergeTreeMutations.cpp:957`）再去抢 `storage.lockForShare(RWLockImpl::NO_QUERY, timeout)` 和 `lockForAlter`。一旦并发有 `DROP TABLE` / `DETACH` / `RENAME` 排队等待 `lockExclusively()`，即触发必然的 **AB-BA 死锁**（`SELECT` 等 `NO_QUERY` 读锁 → 排在 `DROP` 写锁之后 → `DROP` 等 `SELECT` 释放 `query_id` 读锁）直到 `DEADLOCK_AVOIDED` 超时。
  2. 即使无并发 `DROP`，Planner 在进入 `read()` 前已按旧 `storage_snapshot->metadata` 解析完列与类型；`read()` 中途调用 `applyStructure()` 切换内存结构并用新 `metadata_handle` 重取 `snapshot`（`StorageSharedMergeTree.cpp:1090-1092`），会造成 `MergeTreeDataSelectExecutor` 产出块结构与 Planner 预期列头/类型不匹配。
- **建议改法**：
  1. `syncForSequentialConsistency()` 删除 `mutations.applyStructure(zookeeper)` 调用，仅保留 `mutations.update(zookeeper, {})` 与 `parts_updater.updateFromKeeper(true)`（结构应用只留在后台 `parts_updater` / `RestartingThread` / `ALTER` 等待线程）；
  2. `StorageSharedMergeTree::read()` 重取快照时沿用 Planner 传入的 `storage_snapshot->metadata`（即 `getStorageSnapshot(storage_snapshot->metadata, local_context)`），不在 `read()` 中途更换查询元数据版本。
- **严重度**：**必须改**

---

### L2：第 9 步补丁分片击穿第 5–7 步 L4 的删除范围跨步防线（`partCoveredByDropRange` 与 `MergeCoordinator::filter` 对补丁失效）

- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1940-1960`、`src/Storages/SharedMergeTree/MergeCoordinator.cpp:428-460`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:566, 580`
- **官方怎么做（出处）**：`src/Storages/MergeTree/PatchParts/PatchPartsUtils.h` 与 `src/Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h` 中，补丁分片无独立删除范围，其有效边界与原分区 `getOriginalPartitionId()` 的删除范围绑定；被原分区删除范围覆盖或已失效的补丁不得被选入/派发/认领。
- **我们怎么做**：
  1. 第 5–7 步偏离修正 L4 新增的 `StorageSharedMergeTree::partCoveredByDropRange(const MergeTreePartInfo & part_info)`（`StorageSharedMergeTree.cpp:1940-1953`）只查 `parts_updater.getVirtualPartition(part_info.getPartitionId())` 中的 `isFakeDropRangePart()`。第 9 步引入补丁分片后，补丁分片的 `partition_id` 为 `patch-<hash>-<orig>`，该目录下**永不写 drop range**，导致 `partCoveredByDropRange()` 对所有补丁分片恒返回 `false`。方式 B worker 的 `claimAssigned()`（`SharedMergeTreeMergeSelectingTask.cpp:566, 580`）和 `partIsAssignedToBackgroundOperation()` 对被原分区删除范围覆盖的补丁互并完全失去防护。
  2. 第 6 步 `MergeCoordinator::filter()`（`MergeCoordinator.cpp:428-460`）：(a) `covered_by_drop_range(info)` 直接用 `range.contains(info)`，同样因分区名不同对补丁互并恒返回 `false`；(b) 对带 `apply_patches_on_merge` 的普通合并，完全不核查 `merge.patch_parts` 是否仍本地 Active 或已被原分区删除范围覆盖，导致已失效的 `prepared` 合并被反复下发给 worker 失败。
- **建议改法**：
  1. `StorageSharedMergeTree::partCoveredByDropRange()` 对 `part_info.isPatch()` 改查 `part_info.getOriginalPartitionId()` 的 `isFakeDropRangePart()`，以 `part_info.getDataVersion() <= range.max_block` 判覆盖；
  2. `MergeCoordinator::filter()` 统一复用该判定覆盖补丁互并的源/结果，并核查 `merge.patch_parts` 全部仍为本地 Active 且未被原分区删除范围覆盖。
- **严重度**：**必须改**

---

### L3：第 9 步 `OutdatedPartsQuorumThread::cleanupUnusedPatches()` 删除补丁前未检查 `PartRecord.locked_by`，可与在途补丁互并意图撕裂

- **位置**：`src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:212-290`
- **官方怎么做（出处）**：`src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp`（`isDropOfPatchPartBlocked`）与第 4/5 步意图来源锁协议要求：凡被活跃合并意图锁定（`PartRecord.locked_by` 非空）的源分片，在意图结束或释放前不得被后台清理线程从 `parts/` 删除并移入 `outdated_parts`。
- **我们怎么做**：`cleanupUnusedPatches()`（`:217-221`）只检查了 `storage.patchesReferencedByActiveMerges()`——该函数仅扫描普通合并意图记录里的 `intention.patch_parts`，**不含补丁互并意图的 `intention.sources`**。随后 `:271-284` 仅用 `zookeeper->exists()` 拿 `stat` 就直接 `CheckStat + Remove` 并创建 `OutdatedPartsBatch`，**从未读取 `PartRecord` 验证 `locked_by.empty()`**。当原分区基分片刚合并越过 `P1.max_data_version`、同时另一副本正在执行 `P1 + P2` 的补丁互并时，`cleanupUnusedPatches()` 会带锁强删 `P1`，不仅违背意图来源锁协议，还把 `.min_metadata_version = {}` 写进 `OutdatedPartsBatch`（`:277`），顺带卡住第 8 步 `SharedMergeTreeMutations::truncate()`（`SharedMergeTreeMutations.cpp:823` 的 `value_or(-1)` 保守挡截断）。
- **建议改法**：`cleanupUnusedPatches()` 删除前改用 `tryGet` 读取 `PartRecord` 与 `stat`，若 `!record.locked_by.empty()` 则跳过本轮；删除时将 `record.metadata_version` 写入 `OutdatedPartsBatch.min_metadata_version`。
- **严重度**：**必须改**

---

### L4：第 10 步 `RESTART REPLICA` 与 `flushAndPrepareForShutdown()` 停机交错，关机返回后在途 `restart()` 可重拉后台任务与端点

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:60-75, 291-298`、`src/Storages/StorageSharedMergeTree.cpp:785-813`
- **官方怎么做（出处）**：`src/Storages/StorageReplicatedMergeTree.cpp:6057-6080` 与 `ReplicatedMergeTreeRestartingThread::shutdown()` 保证 `flushAndPrepareForShutdown()` 返回后，不再有任何重启/激活路径继续执行 `tryStartup()`、启动后台任务或注册 HTTP 端点（也是第 5–7 步偏离修正 M3 确立的核心关机不变量）。
- **我们怎么做**：第 10 步 `SharedMergeTreeRestartingThread::restart()` 直接在客户端查询线程运行，用 `restart_mutex` 与后台 `run()` 互斥，但 `SharedMergeTreeRestartingThread::shutdown()`（`:291-298`）只调 `task->deactivate()`（仅等待后台池中的 `run()`），**未等待客户端查询线程里正在运行的 `restart()`**。若 `flushAndPrepareForShutdown()` 恰好在 `restart()` 越过 `runImpl()` `:138` 的 `if (need_stop)` 检查之后返回，在途 `restart()` 会继续执行 `tryStartup()`（重新注册 3 个 HTTP 端点）和 `:146-153`（重新 `start()` 8 个后台任务），与 `StorageSharedMergeTree::shutdown()` 的摘除与停机并发冲突，甚至在 `shutdown()` 结束后把后台任务和端点重新拉活。
- **建议改法**：在 `SharedMergeTreeRestartingThread::shutdown()` 中 `need_stop = part_of_full_shutdown; task->deactivate();` 之后增加 `{ std::lock_guard lock(restart_mutex); }`，确保关停时排空所有在途 `restart()`；并在 `restart()` 内对 `partialShutdown()`/`runImpl()` 加 `try/catch`（同 `run()`），确保任何异常都正确调度后台重试。
- **严重度**：**必须改**

---

### L5：`StorageSharedMergeTree` 职责继续膨胀，且第 10 步留下未使用的 `waitForAppliedViewZxid` 死代码与多处轮询

- **位置**：`src/Storages/StorageSharedMergeTree.h:264-480`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:369-373`、`src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:368-382`、`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:229-246, 281-290`
- **官方怎么做（出处）**：官方 RMT 将队列/变更/拉取/端点/意图等职责拆分在独立子对象内，表主类只保留门面；异步通知走条件变量或事件唤醒而非固定 `sleep` 忙等。
- **我们怎么做**：
  1. `StorageSharedMergeTree` 已膨胀至 **11 个 `friend class`**、**12 个直接子组件成员**、**4 个 `mutable` 成员**（`replica_set`、`mutations`、`parts_updater`、`partial_shutdown_event` 只为迁就 `const` 读/计数接口），合并意图相关的 3 组互斥锁状态（`claimed_merges`、`pending_intention_releases`、`live_intentions`）仍散落在表主类中。
  2. `SharedMergeTreePartsUpdater::waitForAppliedViewZxid()`（`:369-373`）没有任何调用者（第 10 步第 2 轮改造后成为死代码），而 `SharedMergeTreeWaitForPartsEndpoint::processQuery()`（`:371-381`）和 `waitLoadingParts()`（`SharedMergeTreeConsistency.cpp:281-290`）各自手写 10ms/50ms `sleep` 轮询，白白维护 `applied_view_cv`；`waitForReplicasToSeeParts()`（`SharedMergeTreeConsistency.cpp:230-246`）仍串行遍历目标副本且内层循环未检查取消/关机。
- **建议改法**：
  1. 删除死代码 `waitForAppliedViewZxid()` 或让 `processQuery()`/`waitLoadingParts()` 改用 `applied_view_cv.wait_for`（配合 `noteApplied()` 唤醒）；`waitForReplicasToSeeParts()` 内层循环检查取消/关机（多副本场景改并发发送）；
  2. 择机将合并意图状态收口到独立管理对象，给 `StorageSharedMergeTree` 瘦身。
- **严重度**：**建议**

---

## 二、结构偏离（自造组织/挂接/类划分/协议，或为少改官方文件而绕路）

### D1：3 个跨副本 HTTP 端点样板继续三份复制、锁名仍混用 `outdated_parts_endpoint_mutex`、全无反序列化上限（原第 5–7 步 D4 恶化）

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:65-78, 98-151, 164-172, 222-296, 321-334, 353-431`、`src/Storages/StorageSharedMergeTree.h:383-395`、`src/Storages/StorageSharedMergeTree.cpp:864-975`
- **官方怎么做（出处）**：`src/Interpreters/InterserverIOHandler.h:35-53`、`src/Storages/MergeTree/DataPartsExchange.cpp:510-529` 统一封装 interserver HTTP 客户端构造、认证与端点生命周期；第 11 步（从 leader 读 virtual parts 与元数据提示拉取）还会继续新增端点。
- **我们怎么做**：第 5–7 步 D4 已指出的重复代码在第 10 步新增 `SharedMergeTreeWaitForPartsEndpoint` 时被完整复制到了第 3 份（3 份相同的 URI/timeouts/credentials/BuilderRWBufferFromHTTP 构造、3 对 `register*/unregister*Endpoint`、共用仍叫 `outdated_parts_endpoint_mutex` 的锁、3 处按对端 `count` 无上限 `resize`/`reserve` 的纯文本解析），且第 10 步第 1 轮正因手工逐个列举端点而漏掉了在 `flushAndPrepareForShutdown()` 取消第 3 个端点。
- **建议改法**：在**第 11 步新增端点前**一次收口：(1) 抽出公共 `postInterserverRequest()` helper；(2) 将全部端点收入统一的 `interserver_endpoints` 容器与 `interserver_endpoints_mutex`，`flushAndPrepareForShutdown()` / `shutdown()` / `~StorageSharedMergeTree()` 统一遍历取消与摘除；(3) 所有反序列化 `count` 加上限校验（如 `100000`）。
- **严重度**：**建议**（强烈建议在第 11 步前完成）

---

### D2：`SharedMergeTreeReplicaSet` 已抽出，但缺官方后台任务、200ms 节流与副本数指标（原第 8 步遗留 D1）

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.{h,cpp}`
- **官方怎么做（出处）**：
  - `src/Storages/MergeTree/MergeTreeSettings.cpp:1680-1684`：`shared_merge_tree_replica_set_max_lifetime_seconds`（默认 1800s，设为 0 时按 [0, 200ms] 刷新）；
  - `src/Common/ProfileEvents.cpp:1397, 1432-1434`：`SharedMergeTreeReplicaSetUpdateTaskRuns`（后台刷新任务）与 `SharedMergeTreeReplicaSetUpdatesFromZooKeeper*`；
  - `src/Common/CurrentMetrics.cpp:469-474`：`SharedMergeTree{Max,Min}{Active,Inactive,}Replicas`。
- **我们怎么做**：第 8 步已抽出 `SharedMergeTreeReplicaSet` 并统一了表内所有 `replicas/` 读取（解决了第 5–7 步 L6 的 5 处分散直读），接入了 3 个 `UpdatesFromZooKeeper*` 事件；但当前仍是纯惰性同步读，设为 0 秒时无 200ms 节流，缺 `SharedMergeTreeReplicaSetUpdateTaskRuns` 与 6 个副本数 `CurrentMetrics`。
- **建议改法**：按既定规划在第 11 步（leader 步需持续维护副本与 AZ 拓扑）补齐后台更新任务 / 200ms 节流、官方事件与指标。
- **严重度**：**建议**（归第 11 步）

---

### D3：方式 B 变更与合并共用 `target - have` 准备配额，缺少互不饿死隔离（原第 8 步遗留 D2）

- **位置**：`src/Storages/SharedMergeTree/MergeCoordinator.cpp:507-625`
- **官方怎么做（出处）**：官方 RMT 通过 `number_of_free_entries_in_pool_to_execute_mutation` 将变更与常规合并的槽位隔离，防止持续写入的常规合并饿死变更（或反之）；SMT 协调器设置见 `src/Storages/MergeTree/MergeTreeSettings.cpp` 的 `shared_merge_tree_merge_coordinator_*`。
- **我们怎么做**：`MergeCoordinator::selectMerges()` 在同一循环中共享 `target - have` 配额，常规合并与变更未分拆配额。
- **建议改法**：按原规划在第 11 步（leader/协调深化）拆分合并与变更的准备配额。
- **严重度**：**建议**（归第 11 步）

---

### D4：官方文件改动克制且挂接准确，无“为少改官方文件而绕路别扭”的新增点

- **位置**：`src/Storages/MergeTree/MergeTreeData.cpp:6256-6263, 6304-6310`、`src/Interpreters/InterpreterSystemQuery.cpp:1477-1485, 1668-1672, 2289-2296`
- **官方怎么做（出处）**：`src/Storages/MergeTree/MergeTreeSettings.cpp:3200-3211` 官方专门提供 `isSMTReadonlySetting`；`InterpreterSystemQuery.cpp` 本就按表类型分派 `SYSTEM` 命令。
- **我们怎么做**：第 8–10 步仅改动 2 个官方文件共 5 处 `#if CLICKHOUSE_CLOUD` 极简挂接；第 9 步轻量更新零官方文件改动，直接复用官方 `PatchPartsLock`、`PatchPartsUtils`、`DistributedMergePredicate`、`MergeTreeData::updateLightweightImpl`、`PartitionIdToMaxBlock` 与官方设置/故障点。
- **建议改法**：保持现状。
- **严重度**：**不是必须改**

---

### D5：远端 HTTP 等待接口与跨副本变更失败降级合同的【推断】边界清晰

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:664-670`、`src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:305-431`
- **官方怎么做（出处）**：开源代码与 `docs/official-sources/web/04-docs-sharedmergetree.md:142-150` 无 SMT 远端进度节点或跨副本变更失败节点痕迹。
- **我们怎么做**：严格遵守用户 2026-12-16 决议，不自造伪官方 Keeper 进度节点、不用 `mutations_pointer` 作完成凭证，并在代码注释与报告中明文写清跨副本失败的降级合同。
- **建议改法**：维持现状，若后续获得官方进度/错误机制证据再替换。
- **严重度**：**不是必须改**

---

## 三、前轮偏离审查“不改”项与遗留项复核

### 1. 前轮修正保持情况与“不改”项复核

| 项目 | 当前状态与复核判断 |
|---|---|
| 第 5–7 步 L1/L2/L3/D1/L5/L7/D3 修正 | **全部保持良好**；仅 L4（删除范围防线）在第 9 步新增补丁分片后未同步覆盖 `isPatch()` / `patch_parts`（见本次 **L2**），L3 的端点管理因三份复制需按 **D1** 收口 |
| 不改 `DiskObjectStorageTransaction.cpp`，私有盘层保留 `_transactions` 与无上限等待 + 重放日志（第 0–4 步 / 5–7 步 D2） | **仍然合理**。第 8–10 步零改动盘层，未触碰既定红线 |
| 每表一个 `SharedMergeTreeMergeSelectingTask` | **仍然合理**。第 8 步变更选择与第 9 步补丁互并自然复用 |
| `SharedMergeTreeMergePredicate` 第 3 步直读候选分区 Keeper | **仍然合理**。第 9 步双向补读原分区/补丁分区后仍保持一致性且尊重 `STOP VIRTUAL PARTS UPDATE` |
| 26.8 基线不强造 26.12 设置（原 5–7 步 D5） | **仍然合理** |

### 2. 当前全项目仍待办清单汇总

| 优先级 | 编号 | 摘要 | 建议时机 |
|---|---|---|---|
| **必须改** | **L1** | `syncForSequentialConsistency()` 移除 `applyStructure()` 防 `RWLock` AB-BA 死锁与中途换结构，`read()` 沿用 `storage_snapshot->metadata` | **第 11 步前** |
| **必须改** | **L2** | `partCoveredByDropRange()` 与 `MergeCoordinator::filter()` 覆盖补丁分片（原分区 drop range）与 `merge.patch_parts` | **第 11 步前** |
| **必须改** | **L3** | `OutdatedPartsQuorumThread::cleanupUnusedPatches()` 删除前核 `PartRecord.locked_by.empty()` 并填 `min_metadata_version` | **第 11 步前** |
| **必须改** | **L4** | `SharedMergeTreeRestartingThread::shutdown()` 加 `restart_mutex` 排空在途 `restart()`，`restart()` 补异常兜底重调 | **第 11 步前** |
| **建议** | **D1**（原 5–7 步 D4） | 收口 3 个 interserver HTTP 端点：公共发送 helper、统一端点容器与 `interserver_endpoints_mutex`、反序列化 `count` 上限 | **第 11 步前（新端点动工前）** |
| **建议** | **L5** | 清死代码 `waitForAppliedViewZxid` 或接入 `applied_view_cv`；远端等待内层查取消/并发化；评估收口 `StorageSharedMergeTree` 合并意图状态 | 第 11 步前/中 |
| **建议** | **D2**（原 8 步 D1） | `SharedMergeTreeReplicaSet` 补后台刷新任务 / 200ms 节流、`SharedMergeTreeReplicaSetUpdateTaskRuns`、6 个副本数 `CurrentMetrics` | 第 11 步 |
| **建议** | **D3**（原 8 步 D2） | 方式 B 合并与变更准备配额拆分 | 第 11 步 |
| 低优/测试债 | 遗留 | 第 10 步未覆盖边界用例（`=2` 失活 `0/>0` 报 `UNFINISHED`、只读一致读报错、官方 3 个 `pauseFailPoint`、空表 `MODIFY COLUMN`）；第 5–7 步 L7 多副本收尾错峰、L8 跳过失败副本；`*Cloud.cpp` 归并待用户定 | 后续里程碑 |
