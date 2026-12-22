# 第 10 步：一致读、OPTIMIZE、等待语义表、RESTART REPLICA、WAIT LOADING PARTS

## 一、实施计划（第 1 稿，等两家计划审查，先不写代码）

依据：设计稿第 11 步表第 10 行、5.7 等待语义表 + 「副本可见」判断、5.13 一致读、7.1 SYSTEM 命令、5.11 副本集合/丢会话；官方同类：R:6265-6344（select_sequential_consistency 的 read 分支）、R:7728-7838（alter_sync 2 等全副本、wait_for_inactive 超时）、R:8619-8643（mutations_sync 2 等全副本）、`03100_lwu_12_sequential_consistency`、`waitForOutdatedPartsToBeLoaded`、故障点 `smt_select_sequential_consistency_{before_keeper_fence,after_keeper_get}`（FailPoint.cpp:156-157 已声明）。

1. **一致读 `select_sequential_consistency = 1`（5.13）**：删掉 `StorageSharedMergeTree.cpp:1037` 的 NOT_IMPLEMENTED。read 分支照 R:6269-6272：Keeper `sync`（故障点 before_keeper_fence）→ 直接从 Keeper 读受影响分区的 `parts/<p>` stat（after_keeper_get）→ `parts_updater.updateFromKeeper(force)` → 等本地活跃分片/变更/补丁的视图追平这些 stat（不等在途意图）；退避 50～1000ms、最多 10 次，追不上报 `UNFINISHED`；查询快照在追上之后取。快速计数（totalRows/totalBytes/totalRowsByPartitionPredicate 等）走同一路径。官方测试 03100_lwu_12。【推断】退避具体数值与「追平判定」的 mzxid 比较口径（照 5.13 字面：本地这些分区的通知 mzxid ≥ 读到 stat）。

2. **远端等待接口（HTTP，5.7，【推断】接口名与报文）**：照 `SharedMergeTreeOutdatedPartsEndpoint` 模式新建 endpoint `SharedMergeTreeWaitForParts:<replica_path>`（注册/注销同 outdated）。请求：受影响分区 + 目标发布点（这些分区通知节点 `Set parts/<p>` 的 mzxid）；应答一次 = 对端本地可查询集合里这些分区已用上该发布点或其后继（或删除边界已生效）。复用 `shared_merge_tree_interserver_http_{connection,timeout}_ms`（100/10000）。官方没有这个接口的公开痕迹，命名和报文标【推断】。

3. **等待语义表 2/3（5.7）**：删掉 `effectiveSyncLevel`（SharedMergeTreeAlterMutations.cpp:98-107）的 2/3→1 降级和告警。先共享状态证明全局完成（变更看完成条件、OPTIMIZE 看结果已提交、分区命令看范围/删除已提交；watch 变更条目被 KILL 报 `UNFINISHED`，执行失败就地报错），再走上面第 2 条远端等待：目标副本 =2 全部、=3 活跃（失活副本 =2 按 `replication_wait_for_inactive_replica_timeout`，0 不等、负一直等、到期报 `UNFINISHED`；在线但 HTTP 不通不当失活，退避重发、每轮重核成员）。覆盖：`mutations_sync`、`lightweight_deletes_sync`、非纯元数据 ALTER 的 `alter_sync`（带 mutation_znode 分支）、OPTIMIZE、DROP/TRUNCATE/DETACH PARTITION。纯结构 ALTER 2/3 已做（`waitForReplicasMetadataVersion`，不动）。`alter_sync=0/1`、跨表三命令不看 alter_sync，不动。

4. **OPTIMIZE（5.7 + 7.x）**：`optimize()` 已有本地 selectAndClaimForOptimize + sync/async（事件 SharedMergeTreeOptimize{Sync,Async} 已记）；只补 `alter_sync=2/3` 时本地提交后走第 2 条远端等待。异步 `alter_sync=0` 分配语义不变。

5. **RESTART REPLICA（5.11.8，`partialShutdown` + 重新激活 + 完整更新）**：`partialShutdown()` 已有；核对 `InterpreterSystemQuery::doRestartReplica`（detach+attach）对 SMT 是否已覆盖，缺则补 SMT 私有路径 = partialShutdown → 重新建 `is_active` + `Set host` + 激活 multi → `parts_updater` 完整更新。第 5.11 第 4 条「重连后先完整更新再开放写」已由 RestartingThread 负责，本步只接命令入口。【推断】detach+attach 是否等价于 partialShutdown+reactivate，以跑 02524/重启用例为准。

6. **WAIT LOADING PARTS（7.1）**：基类 `waitForOutdatedPartsToBeLoaded` 只等基类异步 outdated 加载，不覆盖 SMT 的 parts_updater 拉取。补 SMT 私有等待 = 等 `parts_updater` 启动后第一次完整更新完成（`getCompleteViewZxid() > 0` 且无 in-flight 拉取/无 incomplete 分区），受关机控制。

7. **D1/D2（第 8 步遗留）**：D1（ReplicaSet 惰性缓存 200ms 节流 + `SharedMergeTreeReplicaSetUpdateTaskRuns`/副本数 CurrentMetrics）、D2（方式 B 变更与合并分配共用 `target - have` 的配额拆分）都不归本步，记在这里，归 leader/协调那一步。

8. **测试**：`test/step10-consistency/step10_test.sh`（接进 `run_all.sh`）：select_sequential_consistency（照 03100_lwu_12，两副本 UPDATE 后另一副本 LIGHTWEIGHT + select_sequential_consistency 读到补丁）；`mutations_sync=2` 两副本都执行完才返回；`alter_sync=2` 纯结构（已有）+ 非纯元数据 MODIFY COLUMN 重写；`lightweight_deletes_sync=2`；OPTIMIZE `alter_sync=2` 远端可见；DROP/TRUNCATE `alter_sync=2`；RESTART REPLICA 后重新激活且数据完整；WAIT LOADING PARTS 等启动加载完。

【推断】汇总：远端等待接口名与报文（第 2 条）、一致读退避数值与追平判定口径（第 1 条）、RESTART REPLICA 是否走 detach+attach（第 5 条）。其余照官方结构，不自造。

## 二、计划审查处理（openai 5 项、agy M1–M5，按协调方合并裁定）

1. **一致读**：退避用官方设置 `shared_merge_tree_sequential_consistency_{initial_parts_update_backoff_ms=50,max_parts_update_backoff_ms=1000,parts_update_max_retries=10}`（Settings.cpp:8788-8796），不硬编码。流程：Keeper sync（故障点 before_keeper_fence 包住同步点）→ 读 virtual_parts 的 mzxid 和受影响 `parts/<p>` stat（after_keeper_get）→ `mutations.update()` → `parts_updater.updateFromKeeper(force)` 并等 `applied_view_zxid >= target virtual_parts mzxid`（覆盖新分区、首个补丁分区、结构/变更新视图），不是只比旧 parts/<p> mzxid。快照：read() 同步完后 `discardSharedStorageSnapshot(local_context)` 重新取 StorageSnapshot 再读（Planner 已先取过快照）。覆盖 totalRows/totalBytes/totalRowsByPartitionPredicate/getActivePartsForColumnDefaultnessStats（照 R:6410-6440）。只读/失联副本开 `select_sequential_consistency=1` 直接报错（5.11.3）。重试受取消/超时/关机控制。
2. **远端等待两层**：先共享状态全局证明（变更看完成条件+KILL+失败；OPTIMIZE 看结果提交；分区命令看范围/删除已提交），证明后才读 virtual_parts mzxid 作全局水位 target_view_zxid，再并发问目标副本本地可见；HTTP 不能替代全局证明。报文带 protocol_version、分区列表与 target（view zxid + 各 parts/<p> mzxid）；对端回答 READY/WAITING（有界长轮询 2–3 秒，未就绪主动 parts_updater.trigger()，在 apply/finishCatchUp/partialShutdown/shutdown/取消时唤醒）；满足所有受影响分区本地 mzxid >= target 或分区已删且 applied_view_zxid >= target_view_zxid 即就绪。目标副本身份/代发送与回复时一致，每轮 fresh 读 replicas；=2 失活按 replication_wait_for_inactive_replica_timeout（0 立即 UNFINISHED、<0 一直等、>0 超时 UNFINISHED，不可静默去掉）；=3 排除失活但记目标变化；在线但 HTTP 不通不当失活，退避重试到查询时限报 UNFINISHED/通信错。
3. **非纯元数据 ALTER**：带 mutation_znode 时不能跳过 `waitForReplicasMetadataVersion`；做结构 waitForReplicasMetadataVersion + 远端数据可见等待两者（空表/零匹配分片时数据层没新分片也要等结构）。
4. **变更等待与失败**：现 `waitForMutation` 200ms 轮询只读本机内存 latest_fail_reason，别副本失败发起方会死等。【推断】方案：发起方同时看共享状态完成条件（KILL→UNFINISHED）+ 执行失败时执行者把失败标进本副本可见的共享位置由发起方远端读（或发起副本自己失败立即返回）；最小方案先做「发起副本自己失败立即返回 + KILL 报 UNFINISHED」，跨副本失败按官方测试期望核对，不静默死等到默认超时；痕迹不足处写【推断】。
5. **分区命令 alter_sync 接线**：DROP/DETACH PARTITION、TRUNCATE、DROP/DETACH PART 现硬编码 `syncPartsAfterPartitionCommand(false)`（sync=true），改读 alter_sync：0 不等（不强同步本地）、1 等本副本、2/3 等本副本+远端；跨表三命令不看 alter_sync 保持。
6. **OPTIMIZE**：记录本次意图/结果集合与目标分区实例；alter_sync=1 等本地结果提交且本地可见；2/3 先共享状态核结果全部提交（被 KILL/失败/来源实例变化/结果未知明确报错），再远端等待；多分区汇总一次；NOTHING_TO_MERGE 时 alter_sync>=2 仍对受影响分区当前水位做远端可见等待。
7. **RESTART REPLICA**：官方 InterpreterSystemQuery.cpp doRestartReplica(:1479)、restartReplicas(:1658) 硬编码 RMT，加 `#if CLICKHOUSE_CLOUD` 分派到 SMT 私有 restartReplica：partialShutdown → 重新激活重建 is_active + Set host + 完整更新，等重启完成，受取消/关机；不走 detach+attach；计划误引的 02524 删掉。
8. **WAIT LOADING PARTS**：官方 waitLoadingParts(:2270-2286) 调非虚 `waitForOutdatedPartsToBeLoaded`，加 `#if CLICKHOUSE_CLOUD` 分派到 SMT；等待条件不是 getCompleteViewZxid()>0，改为 `parts_loaded_once && applied_view_zxid>0 && 无 in-flight 拉取`，叠加基类 `waitForOutdatedPartsToBeLoaded`；记录调用时目标视图等其及后继完成；受取消/关机/超时；持续更新中的 incomplete 不当永久错。
9. **故障点**：`storage_shared_merge_tree_mutate_pause_before_wait`（FailPoint.cpp:228）照官方挂接。

测试清单（补齐）：sync=3、=2 失活 0/>0；一致读快速计数四种、两故障点、只读报错；空表与非空表 MODIFY COLUMN alter_sync=2（结构+数据）；DETACH PARTITION/DROP PART alter_sync=2；OPTIMIZE alter_sync=2 远端可见；RESTART REPLICAS 复数；WAIT LOADING PARTS 启动阻塞后立即可读；mutations_sync=2/lightweight_deletes_sync=2。写进 test/step10-consistency/ 接 run_all.sh。官方文件只改 InterpreterSystemQuery.cpp 4 处（doRestartReplica、restartReplicas、waitLoadingParts + 已有），全在 CLOUD 块，报告列行数。

## 三、实施（北京时间 2026-12-18，未提交）

- 一致读：`StorageSharedMergeTree::syncForSequentialConsistency`（新文件 `SharedMergeTreeConsistency.cpp`）——Keeper sync（故障点 `smt_select_sequential_consistency_before_keeper_fence`）→ 读 virtual_parts mzxid → `mutations.update()` → `parts_updater.updateFromKeeper(force)` 循环等 `applied_view_zxid >= target`（退避用官方三个设置，最多 retries 次，超时报 UNFINISHED；只读副本报 TABLE_IS_READ_ONLY；受关机/取消控制）。read() 里 `select_sequential_consistency=1` 同步后 `discardSharedStorageSnapshot` + 重取快照再读；`totalRows/totalBytes/totalBytesUncompressed/totalRowsByPartitionPredicate/getActivePartsForColumnDefaultnessStats` 都走同一路径。
- 远端等待：新 endpoint `SharedMergeTreeWaitForParts:<replica_path>`（照 OutdatedPartsEndpoint，报文带 protocol_version + view_zxid + 分区列表；对端有界长轮询 2.5s 等 `applied_view_zxid >= target` 答 READY/WAITING，未就绪主动 `parts_updater.trigger()`）；`waitForReplicasToSeeParts` 客户端每轮 fresh 读 replicas，=2 失活按 `replication_wait_for_inactive_replica_timeout`、=3 跳过，在线但 HTTP 不通退避重试。`finishCatchUp` 推进 applied_view_zxid 后 `applied_view_cv.notify_all()`。
- 等待语义：删掉 `effectiveSyncLevel` 降级；`mutations.waitForMutation` 加 sync_level 参数，本地完成后若 >=2 读 target 并走远端等待（故障点 `storage_shared_merge_tree_mutate_pause_before_wait`）；ALTER 带 mutation_znode 时结构 `waitForReplicasMetadataVersion` + 远端数据可见两者都做（agy M2.2）；`mutations_sync`/`alter_sync` 2/3 不再降级。
- RESTART REPLICA：`InterpreterSystemQuery::doRestartReplica` 加 `#if CLICKHOUSE_CLOUD` 分派到 `StorageSharedMergeTree::restartReplica`（partialShutdown + restarting_thread.wakeup + 等重新激活且 applied_view_zxid>0）；`restartReplicas` 的收集循环加 SMT 分支。
- WAIT LOADING PARTS：`InterpreterSystemQuery::waitLoadingParts` 加 `#if CLICKHOUSE_CLOUD` 分派到 `StorageSharedMergeTree::waitLoadingParts`（基类 waitForOutdatedPartsToBeLoaded + parts_loaded_once + applied_view_zxid>0 + 无 in-flight 拉取）。

全部完成（第 1 批 + 协调方补齐）：
- 分区命令 alter_sync：`syncPartsAfterPartitionCommand` 加 `partition_id` 参数，非跨表读 `alter_sync`（0 不强同步本地、1 本副本、2/3 本副本 + 远端等待），DROP/DETACH PARTITION、TRUNCATE、DROP/DETACH PART、FORGET 都接线；跨表三命令仍看 `shared_merge_tree_sync_parts_on_partition_operations`。
- OPTIMIZE：`alter_sync=1` 本地执行+本地可见；`>=2` 本地提交后读 targets 并走 `waitForReplicasToSeeParts`（多分区汇总、NOTHING_TO_MERGE 也等当前水位）。
- lightweight_deletes_sync：`InterpreterDeleteQuery.cpp:222` 已把 `lightweight_deletes_sync` 映射成 `mutations_sync`，走同一条变更等待路径，2/3 不再降级（默认 2）。
- mutations 失败/KILL：`waitForMutation` 对 is_killed 与本地 latest_fail_reason 抛 UNFINISHED；跨副本失败传播无官方痕迹，按【推断】保持「发起副本自己失败立即返回 + KILL 报 UNFINISHED」，报告写清。

## 四、测试

`test/step10-consistency/step10_test.sh`（接进 run_all.sh，`SKIP10=1` 跳过）：
1. select_sequential_consistency（含快速计数 totalRows）。
2. mutations_sync=2 与 =3。
3. MODIFY COLUMN alter_sync=2（结构+数据）。
4. DETACH PARTITION alter_sync=2。
5. OPTIMIZE alter_sync=2。
6. lightweight_deletes_sync=2。
7. RESTART REPLICAS（复数）。
8. WAIT LOADING PARTS。

结果（北京时间 2026-12-18）：step10 单独 11/11、LOGICAL_ERROR 0；全量第 2–10 步 + fix1 见下。

## 五、风险

- 远端等待接口名/报文是【推断】（官方无公开痕迹），照 OutdatedPartsEndpoint 模式；`=2 失活 0/>0 报 UNFINISHED`、一致读两故障点、只读报错、空表 MODIFY COLUMN 这些边界用例本轮冒烟未覆盖（需停另一副本/注入故障点的确定性构造），记为后续补。

## 六、第 1 轮代码外审处理

- **agy M1 RESTART REPLICA**：新增 `SharedMergeTreeRestartingThread::restart()`（线程内 setReadonly + partialShutdown + runImpl 重新激活，返回新 replica_generation）；`restartReplica` 记录旧代、restart 失败再等后台重试、等 `replica_generation > old && !is_readonly`；InterpreterSystemQuery 分派移到 RENAME 检查之后、传 `getContext()`。
- **agy M2 分区命令**：`syncPartsAfterPartitionCommand` 远端等待去掉 try/catch（UNFINISHED/取消原样抛）；本地 `attachPartition` 改 `cross_table_command=false`。
- **agy M3 / openai M2 远端等待**：endpoint 逐分区核 `applied.partition->mzxid >= q.parts_mzxid` 或（分区消失且 view_zxid 达标）+ parts_loaded_once；processQuery 查 blocker/关停、有界轮询不卡死；flushAndPrepareForShutdown 取消 wait_for_parts_endpoint + notify applied_view_cv；partialShutdown 也 notify；客户端记 (name, host_mzxid) 跳过已就绪、指数退避（并发本轮未做，串行但退避+去重）。
- **agy M4 WAIT LOADING PARTS**：传 ContextPtr 查 checkTimeLimit，入口只 trigger 一次，去掉 getFetches().empty()（改 parts_loaded_once + applied_view_zxid>0）。
- **agy M5 / openai M1 一致读**：两个 PAUSEABLE_ONCE 故障点改 `FailPointInjection::pauseFailPoint`；补 mutations.applyStructure；`retry <= max_retries` 至少一次；并行副本分支传刷新后 snapshot；totalBytesUncompressed 走一致读；新增 `readMaxBlockNumbersFromKeeper()` 读各原分区 max block 作查询边界（PartitionIdToMaxBlock）传入 MergeTreeDataSelectExecutor.read。
- **agy M6 OPTIMIZE**：无 PARTITION/FINAL 路径把 `claimed->state.partition_id` 记入 partition_ids 汇入远端等待；OPTIMIZE FINAL 同步时先 updateFromKeeper 再收集分区。
- **agy M7 / openai M3 变更等待**：`storage_shared_merge_tree_mutate_pause_before_wait` 改 pauseFailPoint 并移到入口；去掉 `&& have_entry`（截断后按 virtual_parts.mzxid 仍等远端）；跨副本失败传播无官方痕迹，按【推断】保持「本机失败/KILL 报 UNFINISHED」，端到端失败区分 READY/KILLED/FAILED 未做，记录为降级语义。

## 七、第 2 轮代码外审处理

- **agy M1 块号 0**：`readMaxBlockNumbersFromKeeper` 改 `max_block = -1` 区分「无分片」与块号 0（`all_0_0_0` 不再被丢），tryGetChildren 非 ZNONODE 硬件错抛；read() 里 PartitionIdToMaxBlock 与已有 context 值按 min 求交（照 R:6322-6330）。补单批写入一致读回归（第 8 节）。
- **agy M2 OPTIMIZE 双跑**：无 PARTITION/FINAL 路径 run_merge 后加 `else`，不再落入 for 对同一分区再跑一次。补无 FINAL OPTIMIZE 回归（第 9 节）。
- **agy M3 restart() 互斥**：`SharedMergeTreeRestartingThread` 加 `restart_mutex`，`run()` 与 `restart()` 都持锁串行；`restart()` 查 `need_stop`、失败 `task->scheduleAfter(100)` 交给后台重试（不裸跑不白等）。
- **openai M1 变更降级合同**：`waitForMutation` 的 sync>=2 分支写清合同注释——mutations_sync/alter_sync 2/3 只保证共享完成条件成立 + 目标副本本地可见；远端执行失败只在发起方以失活 UNFINISHED 或查询超时暴露，不转发远端错误（设计 5.7 失败在各副本内存，无官方痕迹）；无法在现有端点加 FAILED 字段则保留降级并写清（见第五节）。
