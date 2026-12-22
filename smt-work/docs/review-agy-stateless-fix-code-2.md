# Stateless 修复代码审查（第 1 批第 2 轮 + 第 2、3 批第 1 轮）

- 审查对象：
  - `docs/2026-12-19-stateless-fix-plan.md` “第 1 批代码审查第 1 轮处理”及第十三节（第 2、3 批实现结果）
  - `/home/ham/work-clickhouse-smt/ClickHouse-official` 工作区 `git diff`（只读，未改代码）
- **总体结论：必须改**
  - **第 1 批第 2 轮：放行**（M1 与 `applyStructureVersion` 持锁通知均已严密收口）。
  - **第 2、3 批：仅第 19 条有 1 处必须改（4 行逻辑漏判 `partition_instance`）**；其余 12 条及全部 7 处偏离计划均**放行/可接受**。

---

## 一、第 1 批第 2 轮复审（全部放行）

### 1. M1（第 4 条偏离 1 收口）— **放行**
- **核查位置**：`src/Interpreters/Context.h:1257-1259`、`src/Interpreters/Context.cpp:5825-5843`、`src/Storages/StorageSharedMergeTree.cpp:940-971, 976-990`
- **核查结果**：
  - `getPartsKillerThread()` 与 `getSnapshotCleanerThread()` 已在既有 `#if CLICKHOUSE_CLOUD` 块内改为返回 `std::shared_ptr<SharedMergeTreeServerThread>`（锁内拷贝返回，与 `unregisterSharedMergeTreeTable` 对称，全仓唯一调用点为 `startup()`），彻底消除裸引用 UAF。
  - `startup()` 开头持 `shared_ptr`（已停机则先抛 `ABORTED`，零半启动），首次激活后先判 `shutdown_called || shutdown_prepared_called`；登记后置 `registered_in_server_threads = true` 再复核 `if (shutdown_prepared_called && registered_in_server_threads.exchange(false))` 调 `unregisterSharedMergeTreeTable(*this)`。与 `flushAndPrepareForShutdown()` 的 `shutdown_prepared_called.exchange(true)` → `registered_in_server_threads.exchange(false)` 构成标准顺序一致（seq-cst）Dekker 配对：先注册再置标志，不会出现“先注销后注册”或“两边都跳过注销”。

### 2. openai 必须改（`applyStructureVersion` 持锁通知）— **放行**
- **核查位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1069-1073`
- **核查结果**：`changed.notify_all()` 已移入 `std::lock_guard lock(mutex)` 作用域内，与 `waitForStructureChange` 及注释完全一致。

### 3. 上轮附带 4 条建议（S1–S4）是否必须
| 建议 | 是否必须 | 理由与处理建议 |
|---|---|---|
| **S1**（第 8 条，`SharedMergeTreeMergeMutateTask.cpp` 补丁分片版本检查） | **非必须**（建议） | 官方 RMT `MergeFromLogEntryTask.cpp:201-220` 同样未核 `patch_parts` 版本，当前无已知触发路径；但补 3 行成本极低，可顺手带入 |
| **S2**（第 8 条，`SharedMergeTreeMutations.cpp:835` `tryGetChildren` `ZNONODE` 设 `parts_changing`） | **非必须**（建议） | `parts/<p>` 仅在 `FORGET PARTITION` 删空分区时消失，不会掩盖合并产出的活分片 `R(v2)`，不破坏 O4-4 |
| **S3**（第 1 条，`SharedMergeTreeSink.cpp:157` `~SharedMergeTreeSink()` 补组件名） | **非必须，但强烈建议顺手补**（1 行） | `~SharedMergeTreeSink()` 异常退栈时会调 `undoTransaction()` 访问 Keeper 盘元数据；在开着 `enforce_component_tracking` + `abort_on_logical_error` 时，若在组件名已清空的线程析构会直接令服务器退出（与本批实测踩出的 `~SharedMergeTreeSinkPatch` 完全同类）。修 M1 时建议一并加 1 行 |
| **S4**（第 7 条，`SharedMergeTreeConsistency.cpp:269` `restartReplica` 查 `shutdown_prepared_called`） | **非必须**（建议） | 仅影响停机瞬间交错时的返回方式（多打一条 Info 日志正常返回 vs 抛 `ABORTED`），不挂死、不破坏正确性 |

---

## 二、第 2、3 批逐条结论总览

| 条目 | 结论 | 核查摘要（文件:行号） |
|---|---|---|
| **第 2 条**（非 FINAL OPTIMIZE 刷新与重试） | **放行** | `StorageSharedMergeTree.cpp:2360-2459`：与第 14 条合并进 `merge_one`；同步模式选前刷新、非 FINAL 最多 10 次重试、FINAL 维持 `lock_acquire_timeout`、轮间等本副本合并完成（上限 `receive_timeout/10`，下限 200ms），查停机与 `checkTimeLimit` |
| **第 3 条**（CHECK TABLE） | **放行** | `StorageSharedMergeTree.h:109-112, 552-575`、`StorageSharedMergeTree.cpp:2499-2562`：照 RMT `StorageReplicatedMergeTree.cpp:10437-10466` 实现单分片迭代、强引用、`check_table_inject_retryable_zk_error`、两处 `pauseFailPoint`（标【推断】）、`isRetryableException` 重抛 |
| **第 5 条**（混合 ALTER 注释与设置） | **放行** | `SharedMergeTreeAlterMutations.cpp:464-483`：与官方 RMT `StorageReplicatedMergeTree.cpp:7051-7081` 逐行对齐；多副本与重启实测通过 |
| **第 9 条**（RESTART 降日志级别） | **放行** | `SharedMergeTreeRestartingThread.{h,cpp}:80, 137, 153-154`：仅 `user_restart=true` 且只读激活分支降为 Debug，会话丢失/过期仍 Warning，不静默失败 |
| **第 11 条**（ADD STATISTICS） | **放行** | `SharedMergeTreeAlterMutations.cpp:145-146`：在 `commands.apply` 前加 `removeImplicitStatistics`，照官方 `MergeTreeData.cpp:5494` |
| **第 12 条**（变更视图同步） | **放行** | `SharedMergeTreeAlterMutations.cpp:353, 368`、`StorageSharedMergeTree.cpp:2492`：`mutate`/`killMutation`/`syncReplica` 三模式均同步调 `mutations.update`，不碰 `STOP MERGES` 分配语义 |
| **第 13a 条**（REPLACE/MOVE 逐分片粒度检查） | **放行** | `SharedMergeTreePartitionCommands.cpp:1282-1287, 1380-1400, 1446-1451`：删弱退路，缺失时刷新一次源表视图，仍缺失报 `ABORTED`，逐分片调 `dest.canReplacePartition` 不过报 `BAD_ARGUMENTS`，均在盘事务与发布之前 |
| **第 13b 条**（MOVE 目标表反压） | **放行** | `SharedMergeTreePartitionCommands.cpp:1416-1418`：在 `checkStructureAndGetMergeTreeData` 后、硬链与发布前调 `delayInsertOrThrowIfNeeded`，照 RMT `:9592` |
| **第 13c 条**（带投影 OPTIMIZE DEDUPLICATE） | **放行** | `StorageSharedMergeTree.cpp:2302-2311`：逐行照官方 RMT `StorageReplicatedMergeTree.cpp:6524-6532`（已核官方对 `THROW` 与 `IGNORE` 均抛 `SUPPORT_IS_DISABLED`） |
| **第 14 条**（同步 OPTIMIZE 并发中止重选） | **放行**（含微建议） | `SharedMergeTreeMergeMutateTask.{h,cpp}:219, 316, 341, 517, 541-542`、`StorageSharedMergeTree.cpp:2364-2459`：四处确定未提交出口设 `NotCommittedReason`，`Outcome::Unknown` 不设不重试，仅按本次任务枚举重选且旧任务/意图出作用域释放，覆盖两条 `optimize` 分支与 `alter_sync >= 2` 远端等待 |
| **第 15 条**（detached 分片保留结构版本） | **放行** | `SharedMergeTreePartitionCommands.cpp:270-310, 438-473, 543-607, 748-812, 938-945, 1076-1082`：DETACH 硬链跳过 `metadata_version.txt` 同事务 `writeInlineDataToFile`；ATTACH 严格解析（防负数/溢出/尾随/`> 表版本`）非法报 `CORRUPTED_DATA` 且保留目录，无文件走官方回退（兼容老分片与 RESTORE），同事务 `unlinkFile(if_exists=true, should_remove_objects=false)`；仅对现存 `(v_attach, 表版本]` ALTER 条目加 `CheckStat(版本, czxid)` 且通过 `commitCommand` 的 `failed_op` 显式区分并报 `ABORTED` |
| **第 16 条**（`system.part_log` 补齐） | **放行** | `SharedMergeTreeMergeMutateTask.{h,cpp}:114-181, 288-289`：`ProfileEventsScope(&profile_counters)` 在 `ThreadGroupSwitcher` 前（与官方 `MergePlainMergeTreeTask.cpp:43-50` 顺序一致），带 `grabProjectionsMergeTime()`，`part_log_written` 保证每任务至多写一条，失败记录在 `noteFailure` 与重抛前入队 |
| **第 17 条**（`resetSerializationHints` 与统计缓存） | **放行** | `StorageSharedMergeTree.cpp:272-275, 947, 1047-1051`：构造末尾无条件 `resetSerializationHints`（含空表，照 `MergeTreeData.cpp:3159`）；`startup()` 在取服务器线程后调 `startStatisticsCache()`，`shutdown()` 照 RMT `:6127-6131` 设 `refresh_stats_cancelled` 并 `deactivate()` |
| **第 18 条**（ATTACH TABLE 只读日志级别） | **放行** | `StorageSharedMergeTree.cpp:261-262, 582-638`、`SharedMergeTreeRestartingThread.cpp:218-221`：`loadReplicaFromKeeper` 改返回 `std::optional<String>`，两调用点显式处理 `nullopt` 不调 `initializeSharedDirectory`，仅明确只读情形降 Warning，Keeper 错误仍抛 Error |
| **第 19 条**（`parts_in_progress_names`） | **必须改（M1）** | `SharedMergeTreeMutations.cpp:576-582` 漏核 `partition_instance`，违背 SMT 旧变更不作用新分区实例及 `parts_in_progress_names ⊆ parts_to_do_names` 不变式（4 行修复） |

---

## 三、十三.4 七处偏离计划逐条裁定（全部可接受）

1. **偏离 1（第 15 条用 `CORRUPTED_DATA` 替代 `BAD_DATA_PART`）**：**可接受**。官方 `ErrorCodes.cpp` 确无 `BAD_DATA_PART`；`CORRUPTED_DATA` 语义最贴切，且 `attachSharedPart` 的 `catch (...)` 在源目录仍存在时原样重抛、保留 `detached/` 目录。
2. **偏离 2（第 15 条 DETACH 不先删目标 `metadata_version.txt`）**：**可接受**。目标目录经 `freeDirectoryName` 保证新建，且 `hardlinkPart` 已跳过该文件，不可能存在指向源分片的硬链，`writeInlineDataToFile` 不会改写共享源。
3. **偏离 3（第 2 条非 FINAL 限 10 次，FINAL 沿用 `lock_acquire_timeout`，轮间等本副本合并最多 `receive_timeout/10`、最少 200ms）**：**可接受**。避免 FINAL 退化成 2 秒放弃，同时保持无队列下的有界等待。
4. **偏离 4（第 2 条仅同步 `alter_sync != 0` 刷新视图）**：**可接受**。与既有 FINAL 分支条件一致，契合 `alter_sync = 0` 异步语义。
5. **偏离 5（第 5 条未用 `ScopedJemallocThreadArena`）**：**可接受**。与 SMT 现有三个本地元数据分支一致，无行为差异。
6. **偏离 6（为第 15 条扩展共用函数 `readSourceParts` 改 `tryGet`、`commitCommand` 加默认为空 `failed_op`）**：**可接受**。单次 RPC 同时取 stat 与 record，且精确落实第 3 轮计划审查对区分 ALTER `CheckStat` 失败的提醒。
7. **偏离 7（第 19 条在 `prepare()` 末尾 `mutatePartToTemporaryPart` 后登记）**：**可接受**。即 `prepare` 成功、执行开始的精确边界，且析构/`cancel`/`commit` 保证精确注销一次。

---

## 四、逻辑漏洞与边界

### M1（第 19 条，必须改）：`SharedMergeTreeMutations::getStatus()` 填 `parts_in_progress_names` 漏核 `partition_instance`

- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.h:117, 198-204`
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:575-593, 617-624`
  - `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:238, 249-251`
- **漏洞分析**：
  - 在 `SharedMergeTreeMutations::getStatus()` 中，紧邻其下的 `parts_to_do`（`:588-591`）严格核对 `entry.partition_instances` 与当前 `partition_instances`（`block_numbers/<p>` 的 `czxid`），确保一个因其它分区未完成而滞留的旧变更条目不会把“经 `FORGET PARTITION` 重建后的新分区实例”里的分片算作待变更分片。
  - 但 `:576-582` 归属 `parts_in_progress` 时**没有核对 `partition_instance`**。若分区 `p` 在旧实例 `czxid=100` 上有未完成变更 `m1`（卡在另一分区 `q`），随后 `FORGET PARTITION p` 并重建 `p`（`czxid=200`）再触发新变更 `m2` 变更 `p_0_0_0`，`m1` 的 `parts_to_do_names` 不含 `p_0_0_0`，`parts_in_progress_names` 却会错把 `p_0_0_0` 算进 `m1`，破坏 `parts_in_progress_names ⊆ parts_to_do_names` 与“旧变更不作用新分区实例”不变式。
- **必须改法（约 5 行）**：
  1. `PartInProgress` 增加 `int64_t partition_instance = 0;`，`addPartInProgress` 增加 `int64_t partition_instance` 参数；
  2. `SharedMergeTreeMergeMutateTask::prepare()`（`:250-251`）传入已保存的 `mutation_partition_instance`（`:238`）；
  3. `SharedMergeTreeMutations::getStatus()`（`:576-582`）在推入 `parts_in_progress_names` 前补 3 行实例检查（同 `:588-591`）：
     ```cpp
     auto instance = entry.partition_instances.find(in_progress.partition_id);
     if (instance != entry.partition_instances.end() && instance->second != in_progress.partition_instance)
         continue;
     ```

---

## 五、官方依据、自造评估与附带事项

1. **官方文件改动**：第 2、3 批零官方文件改动；第 1 批第 2 轮仅动既有的 `Context.{h,cpp}` CLOUD 块（改返回 `shared_ptr`），无新增侵入点。
2. **与官方 RMT/MergeTree 对齐度**：第 2、3、5、9、11、12、13a/b/c、15、16、17、18、19 条均严格接续了对应官方实现（`StorageReplicatedMergeTree.cpp`、`MergePlainMergeTreeTask.cpp`、`MergeTreeData.cpp`、`IMergeTreeDataPart.cpp`），没有自造替代机制。
3. **`03823_optimize_dry_run` 及 CHECK 改写参考分片名（十三.5）**：根因核实扎实（Keeper 顺序号从 0 编号 vs 普通 MergeTree 从 1 编号，上次全量偶过是 1% 随机故障注入跳到 1），**同意**登记为改写局限。
4. **`03526_columns_substreams_in_wide_parts`（十三.3）**：已证实是 SMT 独立的数据正确性 bug（`UPDATE` 后 `RENAME COLUMN nested.a TO nested.aa` 读出 `[0,0]`，与第 15 条 DETACH/ATTACH 无关），不阻塞本批代码放行，但**必须在 stateless 修复收尾前单独建项排查修复**。
5. **非阻塞小建议**（改 M1 时可顺手带入）：
   - **A1（第 14 条，`StorageSharedMergeTree.cpp:2416-2424, 2431`）**：同步 `OPTIMIZE` 捕获 `NotCommittedReason::StructureChanged` 时建议调一次 `parts_updater.trigger()`（因 `updateFromKeeper(true)` 不调 `applyStructure()`，仅 `PartsUpdater::run()` 调）；`:2431` 顺手加判 `shutdown_prepared_called`。
   - **A2（第 3 条，`StorageSharedMergeTree.cpp:2530, 2545`）**：`checkDataNext` 入口加判 `shutdown_prepared_called`，且 `checkDataPart` 的 `is_cancelled` 回调建议传 `[this] { return shutdown_called.load() || shutdown_prepared_called.load() || partial_shutdown_event.tryWait(0); }` 以便大 `CHECK TABLE` 在 `DETACH` 时中途退出。
   - **A3（第 19 条，`SharedMergeTreeMergeMutateTask.cpp:161-181`）**：`executeStep()` 的 `catch` 块里顺手调一次 `unregisterPartInProgress()`，失败时无需等到任务析构即刻清 `parts_in_progress_names`；另建议在最终回归前把 `b2_repro.sh` 第 19 条未触发的 `smt_commit_merge_mutate_zk_fail_after_op` 场景调通补验。
   - **A4（第 1 批 M1 细节，`StorageSharedMergeTree.cpp:953-960`）**：`if (shutdown_called || shutdown_prepared_called) return;` 挪到 `session_expired_callback_handler = ...` 之前，停机竞态时不必再多订阅一次回调。
