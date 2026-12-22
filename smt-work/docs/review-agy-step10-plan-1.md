# 第 10 步（一致读、OPTIMIZE、等待语义表、RESTART REPLICA、WAIT LOADING PARTS）实施计划审查

对照设计稿 [2026-12-16-smt-core-official-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-smt-core-official-design.md)（5.7、5.11、5.13、7.1、第 11 步表第 10 行）及官方源码/测试，审查 [2026-12-18-step10-consistency-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-18-step10-consistency-report.md) 第一节计划。发现 **5 处必须修改的设计缺口**，需在动工前补清。

---

## 一、逻辑漏洞、边界与并发

### 必须改

#### M1. 一致读 `select_sequential_consistency = 1` 的快照时机、覆盖范围与只读边界有重大缺口
- **位置**：计划第 1 条；对照官方 `src/Planner/PlannerJoinTree.cpp:515, 642, 740`、`src/Interpreters/InterpreterSelectQuery.cpp:711`、`src/Storages/MergeTree/MergeTreeData.cpp:13077-13146`、`src/Storages/StorageReplicatedMergeTree.cpp:6410-6440`、`src/Storages/MergeTree/MergeTreeData.h:847`
- **问题**：
  1. **快照获取早于 `read()`**：Planner 与 `InterpreterSelectQuery` 在调用 `Storage::read()` **之前**就已经调了 `getStorageSnapshot(metadata_snapshot, query_context)`，并在 `MergeTreeData::createStorageSnapshot` 中把活跃分片、补丁分片与变更快照一次性固化（且 `enable_shared_storage_snapshot_in_query = 1` 时缓存在 `QueryMetadataCache`）。如果只在 `read()` 里同步而不刷新快照，查询读的仍是同步前的旧分片和旧补丁！应在 `read()` 同步完成后显式 `discardSharedStorageSnapshot(local_context)` 并以最新元数据重新取 `StorageSnapshot` 再传给 `MergeTreeDataSelectExecutor::read()`（或者将一致读同步前置到 `getStorageSnapshot` 并在单条查询内去重，避免重复访问 Keeper）。
  2. **只读受影响分区的 `parts/<p>` stat 会漏掉新分区、补丁分区与变更**：另一副本刚插入一个**本机尚未见过的分区**、刚 `UPDATE` 创建了**首个补丁分区 `parts/patch-…`**、或刚提交了尚未产出新分片的变更/结构 ALTER 时，只查本机已知的 `parts/<p>` 根本看不到它们。应在 `zookeeper->sync(zookeeper_path)`（故障点 `smt_select_sequential_consistency_before_keeper_fence`）后，直接读 `virtual_parts` 的 `mzxid`（以及相关 `parts/<p>` stat，故障点 `smt_select_sequential_consistency_after_keeper_get`），同时刷新 `mutations.update()`，追平判定需同时覆盖新分区/补丁分区（以 `applied_view_zxid >= target_virtual_parts_mzxid` 兜底，不能仅逐个比旧 `parts/<p>`）。
  3. **快速路径漏项与只读副本行为**：除 `totalRows`、`totalBytes`、`totalRowsByPartitionPredicate` 外，官方 `MergeTreeData.h:847` 与 `StorageReplicatedMergeTree.cpp:6427-6434` 明确要求 `getActivePartsForColumnDefaultnessStats`（以及 `totalBytesUncompressed` 若适用）同样遵守 `select_sequential_consistency`；另按设计稿 5.11 第 3 条，只读/失联副本开启 `select_sequential_consistency = 1` 必须直接报错，不可回退到本地旧视图；重试循环需响应查询取消/超时与表关机。

#### M2. 远端等待接口的发布点口径、分区消失/空变更、HTTP 长阻塞与非纯元数据 ALTER 有 4 处漏洞
- **位置**：计划第 2 条、第 3 条；对照 `SharedMergeTreeAlterMutations.cpp:566-578`、`StorageSharedMergeTree.cpp:992-1011`
- **问题**：
  1. **发布点不能只用 `Set parts/<p>` 的 `mzxid`**：
     - 变更（`mutations_sync` / `lightweight_deletes_sync` / 非纯元数据 ALTER）可能是空分区/未改写任何分片，或由**其它副本**执行提交，发起副本并不掌握每个分区的 `Set` 回包；且 `DROP`/`TRUNCATE` 后并发 `FORGET` 可能把 `parts/<p>` 删掉，若对端只比 `applied_partitions[p].mzxid >= target` 会永远卡死。
     - 应在第一步证明全局完成**之后**，发起方从 Keeper 读 `virtual_parts` 的 `mzxid` 作为全局水位 `target_view_zxid`（可附带受影响分区列表及各自 `parts/<p>.mzxid`）；对端只要满足“所有受影响分区本地已应用状态 `mzxid >= target`（或分区已删除且 `applied_view_zxid >= target_view_zxid`）”即答复就绪。
  2. **非纯元数据 ALTER（如 `MODIFY COLUMN`）的 `alter_sync = 2/3` 漏等远端结构版本**：现有 `SharedMergeTreeAlterMutations.cpp:570` 是 `if (alter_sync >= 2 && !mutation_znode)`，带 `mutation_znode` 时跳过了 `waitForReplicasMetadataVersion`。对空表或零匹配分片的 `MODIFY COLUMN`，数据层无需改写分片，但远端结构 `metadata_version` 可能尚未追上！必须同时执行 `waitForReplicasMetadataVersion`（等结构）+ 远端等待接口（等重写数据）。
  3. **HTTP handler 不能无限长阻塞**：单次 HTTP 请求若长时间挂在条件变量上，既可能耗尽 HTTP server 线程，也会在超时断连时被误判为“HTTP 不通”。应采用**有界长轮询**（单次等待上限明显小于 `shared_merge_tree_interserver_http_timeout_ms`，如 2～3 秒，并显式返回 `READY` / `WAITING` 状态），收到未就绪请求时主动 `parts_updater.trigger()`，并在 `parts_updater` 每次 `noteApplied` / `finishCatchUp` 及表 `partialShutdown` / `shutdown` / 端点 `blocker` 取消时 `notify_all` 立刻唤醒。
  4. **并发等待与失活计时口径**：目标副本应并发发送（不可串行等 100 台），每轮检查关停与 `checkTimeLimit()`；已就绪副本记入完成集（副本中途重启再上线时因激活必先完整更新，或按 `host.mzxid` 重检，需在计划里定死）；`= 2` 对失活副本的 `replication_wait_for_inactive_replica_timeout` 计时照官方 `StorageReplicatedMergeTree.cpp:7810-7835`（`0` 不等立即报 `UNFINISHED`，`< 0` 一直等，`> 0` 超时仍无 `is_active` 报 `UNFINISHED`）。

#### M3. 等待语义表 2/3 遗漏单表分区命令的 `alter_sync` 接线，且变更跨副本失败与 `OPTIMIZE` 发布点未闭环
- **位置**：计划第 3 条、第 4 条；对照 `SharedMergeTreePartitionCommands.cpp:668-690, 772, 840, 916`、`SharedMergeTreeMutations.cpp:624-648`、`StorageSharedMergeTree.cpp:1737-1797`
- **问题**：
  1. **分区命令 `alter_sync` 接线与 `= 0` 语义**：目前 `dropPartitionById`（DROP/DETACH PARTITION）、`truncate`、`dropPart`（DROP/DETACH PART）只调 `syncPartsAfterPartitionCommand(false)`，完全未读取 `alter_sync`（硬编码 `sync = true`）。需按设计稿 5.7 表格明确：`alter_sync = 0` 不等（不强同步本地）、`= 1` 等本副本、`= 2/3` 等本副本 + 远端等待；并明确 `DROP PART` / `DETACH PART` / 本地 `ATTACH PARTITION` 的 `alter_sync` 归属（仅跨表三命令 `ATTACH FROM` / `REPLACE FROM` / `MOVE TO TABLE` 不看 `alter_sync`）。
  2. **变更失败上报与 KILL 监听的矛盾**：设计稿 5.7（656 行）要求“watch 变更条目：被 KILL 立即报 `UNFINISHED`；执行失败在这一步就返回错误”，但现有 `SharedMergeTreeMutations::waitForMutation`（`:624-648`）是 200ms 轮询且只读**本机内存**的 `status.latest_fail_reason`——当方式 B 或另一副本执行变更失败时，发起副本内存里 `latest_fail_reason` 始终为空，会死等到超时！计划必须明确：第一步如何 watch 变更条目/目录（如 `getWatch` + `Poco::Event` 唤醒）以及跨副本执行失败如何处理（要么明确定位跨副本失败的传达路径，要么明确单机立返与跨副本限制，不能留静默死等）。
  3. **`OPTIMIZE` 的多分区汇总与 `NOTHING_TO_MERGE`**：`OPTIMIZE FINAL` 可能合并多个分区，应在全部受影响分区本地提交完后，把所有合并过的分区（及本副本确认可见后的发布水位）汇总做一次远端等待；同时核对 `SharedMergeTreeMergeMutateTask` 提交完成后结果分片已立即进入本副本活跃集合（保证 `alter_sync = 1` 本副本可见），且遇 `NOTHING_TO_MERGE` 时若 `alter_sync >= 2` 仍应对受影响分区当前水位做远端可见性等待（避免前一次后台合并刚提交、远端尚未拉到时 `OPTIMIZE FINAL` 提前返回）。

#### M4. `RESTART REPLICA` 必须补官方挂接点，且不应套用 RMT 的 detach+attach
- **位置**：计划第 5 条；对照官方 `src/Interpreters/InterpreterSystemQuery.cpp:1479, 1658`、`tests/queries/0_stateless/02524_fuzz_and_fuss.sql`
- **问题**：
  1. **官方未覆盖 SMT**：官方 `InterpreterSystemQuery::doRestartReplica`（`:1479`）与 `restartReplicas`（`:1658`）均硬编码 `castStorage<StorageReplicatedMergeTree>`，对 SMT 会直接报 `table is not replicated`（或被 `RESTART REPLICAS` 静默跳过）。必须在两处分别加 `#if CLICKHOUSE_CLOUD` 挂接分派（同 `SYNC REPLICA` 在 `:2239-2242` 的做法）。
  2. **不要走 detach+attach**：设计稿 5.11 第 8 条明确要求 `SYSTEM RESTART REPLICA = partialShutdown + 重新激活 + 完整更新`。强走 `doRestartReplica` 的 detach+attach 既会 `lockExclusively` 阻塞表对象销毁、牵扯 `DatabaseReplicated` digest 保护、重建失败还会把表永久摘除，反而更危险；直接做 SMT 私有 `restartReplica(query_context)`（`partialShutdown()` → 唤醒 `RestartingThread` 重新激活、重建 `is_active` + `Set host` + 完整更新 → 同步等待此次重启完成，期间查取消/关机）最贴合设计与 SMT 生命周期。
  3. **测试编号有误**：官方仓库中的 `02524_fuzz_and_fuss.sql` 仅是一条 `sumMap` 模糊查询，与 `RESTART REPLICA` 无关，计划不要拿它作为验收依据。

#### M5. `WAIT LOADING PARTS` 缺少官方挂接点，且 `getCompleteViewZxid() > 0` 存在严重提前返回竞态
- **位置**：计划第 6 条；对照官方 `src/Interpreters/InterpreterSystemQuery.cpp:2270-2286`、`src/Storages/MergeTree/MergeTreeData.h:1535`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h:71-73`
- **问题**：
  1. **缺少挂接点**：官方 `InterpreterSystemQuery::waitLoadingParts()` 直接调用非虚函数 `MergeTreeData::waitForOutdatedPartsToBeLoaded()`，不加 `#if CLICKHOUSE_CLOUD` 分派就根本进不到 SMT 私有等待逻辑。
  2. **判定条件存在竞态**：`getCompleteViewZxid()` 是**第一阶段**（从 Keeper 读完虚拟分片列表）的完成信号，而非**第二阶段**（`catchUpLocally` 把分片拉进本地集合并置 `parts_loaded_once = true`）的完成信号！第一阶段刚置完 `complete_view_zxid > 0` 时，第二阶段可能尚未开始（此时 `fetches` 为空），计划的条件会误判已完成并提前返回，紧随其后的 `SELECT` 仍会在 `getStorageSnapshot` 报 `NOT_INITIALIZED`。
  3. **改法**：在 `InterpreterSystemQuery.cpp:2275` 加 `#if CLICKHOUSE_CLOUD` 分派到 `StorageSharedMergeTree::waitLoadingParts(getContext())`；等待条件改为：等待 `parts_loaded_once == true`（且有完整视图切换 `applied_view_zxid > 0`、无 in-flight 拉取），再叠加调用基类 `waitForOutdatedPartsToBeLoaded()`，同时响应查询取消与表关机。

---

### 建议

1. **S1（复用官方变更等待故障点）**：官方 `src/Common/FailPoint.cpp:228` 与 `tests/queries/0_stateless/01168_mutations_isolation_3.sh:117` 已有 `storage_shared_merge_tree_mutate_pause_before_wait`，可在 SMT 变更提交后、进入等待前挂接，便于后续复跑官方变更隔离测试。
2. **S2（测试清单补强）**：
   - 补 `alter_sync = 3` / `mutations_sync = 3`（含失活副本直接跳过返回）与 `= 2`（含失活副本 `replication_wait_for_inactive_replica_timeout = 0` 立即报 `UNFINISHED`、`> 0` 超时报 `UNFINISHED`）对照测试；
   - 补 `select_sequential_consistency = 1` 的快速计数（`SELECT count()` 与带分区谓词 `count()`）、两个官方故障点 `smt_select_sequential_consistency_{before_keeper_fence,after_keeper_get}` 的确定性并发测试，以及只读副本下报错测试；
   - 补空表与非空表 `ALTER MODIFY COLUMN` 的 `alter_sync = 2`（核远端结构+数据均可见）、`DETACH PARTITION` / `DROP PART` 的 `alter_sync = 2`、`SYSTEM RESTART REPLICAS`（复数）与重启后完整数据校验、`WAIT LOADING PARTS` 刚启动阻塞后立即可读测试。
3. **S3（D1/D2 归属）**：D1、D2 留到第 11 步（leader/协调）合理。

---

## 二、官方做法接续 vs 自造（含 3 个【推断】点逐条审查）

1. **【推断 1】一致读退避数值与追平判定口径（计划第 1 条）**
   - **退避数值不是【推断】——官方已有 3 个现成会话设置**：`src/Core/Settings.cpp:8788-8796` 与 `src/Core/SettingsChangesHistory.cpp:305-307` 已完整定义：
     - `shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms`（默认 `50`）
     - `shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms`（默认 `1000`）
     - `shared_merge_tree_sequential_consistency_parts_update_max_retries`（默认 `10`）
     **必须直接读取这三个官方设置**，不要硬编码常数。
   - **追平判定口径**属于合理【推断】（闭源无公开细节），但需按 M1 修正为覆盖 `virtual_parts` 全局 `mzxid` + 新分区/补丁分区 + `mutations.update()`，且在 `StorageSnapshot` 固化前（或显式刷新快照后）生效，同时对齐官方 `StorageReplicatedMergeTree.cpp:6410-6440` 的 `totalRows` / `totalBytes` / `totalRowsByPartitionPredicate` / `getActivePartsForColumnDefaultnessStats`。

2. **【推断 2】远端等待 HTTP 接口名与报文（计划第 2 条）**
   - 属于【推断】（官方无公开节点/接口痕迹），符合设计稿 5.7 用户已定方向（不轮询 Keeper、不写进度节点、不用 `mutations_pointer`、复用 `shared_merge_tree_interserver_http_*`）；需按 M2 补上 `protocol_version`、全局 `target_view_zxid` 与有界长轮询（`READY`/`WAITING`），不把 HTTP 线程无限挂死。

3. **【推断 3】`RESTART REPLICA` 是否走 detach+attach（计划第 5 条）**
   - **不建议走 detach+attach**，见 M4：官方 `InterpreterSystemQuery.cpp:1479, 1658` 不覆盖 SMT，按设计稿 5.11 第 8 条直接挂接 `#if CLICKHOUSE_CLOUD` 分派到 SMT 私有 `partialShutdown` + 重新激活 + 完整更新，更干净、无销毁重建风险；另删掉误引的 `02524`。

4. **官方文件改动范围**
   - 仅需在 `src/Interpreters/InterpreterSystemQuery.cpp` 增加 3 处极简 `#if CLICKHOUSE_CLOUD` 分派（`doRestartReplica`、`restartReplicas`、`waitLoadingParts`），其余全部在 SMT 私有代码内完成，符合“尽量不改官方文件、只用挂接点”原则。
