# F9 第 4 轮代码复审报告（agy）

- **审查时间**：2026-12-22
- **代码基准**：`/home/ham/work-clickhouse-smt/ClickHouse-official`，分支 `f9-r2`，`HEAD = 8f586b7f5`（`git diff 889d49023 HEAD`：5 文件 `+42/-7`，`git diff --check` 通过）；修改记录 `docs/2026-12-20-full-project-fix-plan.md` 第二十节；测试 `test/fix-full/fixfull_test.sh`（`rd`、`pm9` 段）与 `test/step2-engine/run_parallel.sh`。
- **审查方式**：纯源码与脚本静态核查（未改源码、未提交、未推送），按“仅会造成错误结果、丢数据/丢变更、卡死、崩溃/`LOGICAL_ERROR` 或明显偏离官方的才列为必须改”的尺度裁定。

---

## 总结论：**放行（0 项必须改，1 项建议）**

- **第 3 轮 2 条必须改全部修对并放行**：
  - `SharedMergeTreePartsUpdater::run()` 对 `applyStructure()` 返回 `false` 或异常改走 `shared_merge_tree_max_parts_update_backoff_ms`（默认 5s），不再丢重试也不空转；`applyStructure` 循环 100 次仍不稳定改返回 `false`；两函数加 `[[nodiscard]]`，`waitForMetadataVersion` 补 `#include <tuple>` + `std::ignore`。
  - `fixfull_test.sh` 的 `rd`、`pm9` 段全部修对并放行；`run_parallel.sh` 端口与路径隔离核实可用（附 1 条小建议）。
  - 第二十节 4 条“不改项”理由均认可，无异议。
- **`SharedMergeTreeAlterMutations.cpp` 并入库事务核查放行**：全部出口（`ZOK`、`ZBADVERSION`、硬件错误已提交/未提交/仍未知）状态正确；经重新核实 `InterpreterAlterQuery.cpp:325-340, 672`、`AlterCommands.cpp` 与全仓 `->alter(` 调用方，`DatabaseReplicated` 下混合设置/注释与结构变更的 ALTER 无法绕过 `validateReplicatedDatabaseSegments`，到达 `:545` 再到 `:578` `txn->moveOpsTo(ops)` 的路径**不可达**（撤销初版误判）。

---

## 一、重点核查结果（均放行）

### 1. `SharedMergeTreeAlterMutations.cpp` 并入库事务后的全部出口与混合 ALTER 不可达证明

#### (a) 混合设置/注释 + 结构变更的 ALTER（已核实：不可达）
- **拦截入口**：`src/Interpreters/InterpreterAlterQuery.cpp:325-340`（`validateReplicatedDatabaseSegments`，在 `:672` 调用，早于 `:439` `table->alter(...)`）对 `DatabaseReplicated` 强制检查：
  - `segments.size() != 1` → 抛 `QUERY_IS_PROHIBITED`；
  - `alter_commands->hasNonReplicatedAlterCommand() && !alter_commands->areNonReplicatedAlterCommands()` → 抛 `QUERY_IS_PROHIBITED`。
- **`AlterCommands::apply()` 不会隐式修改 `settings_changes` / `comment`**：已核 `src/Storages/AlterCommands.cpp` 全部写点：
  - 表级 `metadata.comment` 仅在 `type == COMMENT_TABLE`（`:873`）修改，对应 `isCommentAlter() == true`（`:1598`）；
  - 表级 `metadata.settings_changes` 仅在 `type == MODIFY_SETTING`（`:1169-1225`）与 `type == RESET_SETTING`（`:1227-1248`）修改，对应 `isSettingsAlter() == true`（`:1553`）；
  - `MODIFY COLUMN ... COMMENT ... SETTINGS (...)` 只改列级 `column.comment` / `column.settings`，不改表级 `metadata.comment` 或 `metadata.settings_changes`。
  - 纯设置/注释（`areNonReplicatedAlterCommands() == true`）在 `SharedMergeTreeAlterMutations.cpp:400-423` 提前返回，不进入 `:534-547` 与 `:578`。
- **全仓无绕过 `InterpreterAlterQuery` 的 `->alter(` 入口**：已搜全仓 `->alter(` / `.alter(`，除 `InterpreterAlterQuery.cpp:439` 外仅有 `StorageAlias.cpp:313`（跨库指向 `DatabaseReplicated` 在 `:302-310` 被禁，同库经 `InterpreterAlterQuery` 受同一校验）与 `StorageProxy.h:137`（非 `DatabaseReplicated` SMT 路径）。
- **结论**：`DatabaseReplicated` 下带 `txn` 执行 `StorageSharedMergeTree::alter()` 时，`:534` 的 `if (settings_are_changed || comment_is_changed)` 严格不可达，不会出现先 `txn->commit()` 再 `txn->moveOpsTo(ops)` 抛 `LOGICAL_ERROR` 的情况；与官方 RMT（`StorageReplicatedMergeTree.cpp:7051-7081, 7140-7150`）一致。**放行**。

#### (b) 各出口后的 `txn` 与 `DDLWorker` 状态（均放行）

| 出口 | 代码位置 | `txn` 与 DDL 任务状态 | 结论 |
|---|---|---|---|
| **成功 (`ZOK`)** | `SharedMergeTreeAlterMutations.cpp:607-615` | `moveOpsTo` 将 `txn->state` 置 `COMMITTED` 且 `ops` 原子提交了 `{table}/metadata`、`{db}/metadata/<table>`、`/committed`、`max_log_ptr`、`log_ptr`、`finished=0`、`shards/<s>/executed`。回到 `DDLWorker::tryExecuteQuery:597` 见 `txn->isExecuted() == true` 不重复提交；`processTask:804` 见 `task.ops.empty()` 标记完成。 | **放行** |
| **`ZBADVERSION`** | `:616-625` | `results[0]` 失败直接抛 `CANNOT_ASSIGN_ALTER`；`mutations` 版本冲突走 `throw_if_cannot_retry()` 抛 `CANNOT_ASSIGN_ALTER`。Keeper 中 `txn` 任何操作均未生效。**`DDLWorker` 处理**：`is_initial_query == true` 时 `tryExecuteQuery:604` 直接重抛给 `tryEnqueueReplicatedDDL` 清理 `/try` 并回报客户端重试；`is_initial_query == false` 时 `tryExecuteQuery:620` 将 `CANNOT_ASSIGN_ALTER` 归为可重试错误返回 `false`，`processTask:781` 因 `is_replicated_database_task` 抛 `UNFINISHED` 交外层 `DatabaseReplicatedDDLWorker` 重新加载任务重试（与 RMT `:7196` 完全一致）。 | **放行** |
| **硬件错误 · 确认已提交** | `:632-637, 645-646` | 带 mutation 按 `decideEntryCreated` 确认创建；纯结构经 `getZooKeeperAfterFence()` 确认 `metadata`/`columns` 为本次新值 → `break` 正常返回。因 multi 原子生效，`txn` 全部操作已在 Keeper 提交，`txn->isExecuted() == true`，`DDLWorker` 正常收尾。 | **放行** |
| **硬件错误 · 确认未提交** | `:639-640, 647-651` | 均走 `throw_if_cannot_retry()` → 带 `txn` 时抛 `CANNOT_ASSIGN_ALTER`（不再本地用空 `txn` 空转或丢 DDL 提交），交 `DDLWorker` / 发起端重试；无 `txn` 时照常 `continue` 本地重试。 | **放行** |
| **硬件错误 · 仍未知 / 其它错误** | `:652, 654` | 抛 `UNKNOWN_STATUS_OF_TRANSACTION` 或 `Coordination::Exception`；`is_initial_query` 报给客户端，从节点在 `processTask:781` 因 `is_replicated_database_task` 抛 `UNFINISHED` 由外层 DDLWorker 按 Keeper 实际状态重新判定。 | **放行** |

### 2. `applyStructure()` 返回 `false` 后的重试（不丢也不空转）
- **`SharedMergeTreePartsUpdater::run()`**（`SharedMergeTreePartsUpdater.cpp:172-210`）：`update()` 或 `applyStructure()` 抛异常，或 `applyStructure()` 返回 `false`（含 `canExecuteReplicatedMetadataAlter() == false` 以及 `SharedMergeTreeMutations.cpp:1297` 100 轮仍不稳定），均将 `structure_updated` 置 `false`，`:206` 按 `shared_merge_tree_max_parts_update_backoff_ms`（`MergeTreeSettings.cpp:1590`，默认 **5000 ms**）重新调度，不再休眠 3600s 丢重试，也不会高频空转。
- **其余 3 个调用方**：`restoreMetadataVersionAfterRestart:1135` 与 `RestartingThread::tryStartup:263` 返回 `Failed` 走重启线程指数退避（100ms–10s）；`waitForMetadataVersion:832` 显式 `std::ignore = applyStructure(zookeeper)`（`8f586b7f5` 已补 `#include <tuple>`），受 `WAIT_POLL_MS = 200ms` 和中断检查控制。全部 **放行**。

### 3. 第二十节“不改的”四条核对
1. **辅助 Keeper 的库（openai 3）**：已核 `StorageReplicatedMergeTree.cpp:6757-6775` 确无检查，同意按“不比官方保守”登记限制、不列必须改。
2. **补丁重算时列被删报 `NO_SUCH_COLUMN_IN_TABLE`（openai 4）**：不会产生错误发布，用户重试同句亦得同错，同意不改。
3. **桶重选次数上限（agy S2）**：`chooseBucket` 检查当前分钟桶必须为 `open`，已关桶立即报错退出，不会原地空转，同意不改。
4. **openai 其它建议（异常锁按实例释放、非 Coordination 异常、L>H）**：同意不扩大 F9 范围，登记总账即可。

### 4. 测试脚本复核
- **`fixfull_test.sh` 的 `rd` 段（`:492-522`）**：**放行**。已核实 `DatabaseReplicatedDDLWorker` 日志名为 `DDLWorker(rd)`（`DatabaseReplicatedWorker.cpp:69`），`Finishing replica initialization` 为 `LOG_INFO`（`:301`），且先通过 `rd_active r1` / `rd_active r2`（`:314`）等待初始化完成后再查日志，两端 `debug`/`trace` 级别均可稳定通过；新增的 `{db}/metadata/t` 校验（`` `z` UInt32 ``）、digest 数值及变化校验、新副本 `r3` 从公共定义建表校验均扎实有效。
- **`fixfull_test.sh` 的 `pm9` 段（`:524-545`）**：**放行**。已禁用后台 merge（`max_bytes_to_merge_at_max_space_in_pool = 1`），`injected()` 精确匹配 `ZooKeeperWithFaultInjection.cpp:100,118` 的日志格式，对象集合改为精确 `arraySort(groupArray(name))` 相等比对，并核 `patch_locks == 0`。
- **`test/step2-engine/run_parallel.sh`**：**放行（附 S1 小建议）**。已实测 `:19` 的 `sed` 规则可正确重写 `9601..9684`、`960$1`、`960$i`、`961${L#s}`、`19181`，端口区间 `10001..12484` 与 `30000..30024` 均低于 Linux 临时端口段（`32768+`），25 组各自拥有独立工作目录、端口段与 `SMT_RUN` S3/Keeper 前缀；已核全部 19 个脚本无误伤的非端口 `96xx` 常量，且 `step2-engine/common.sh` 为 `step3`/`step9` `common.sh` 的严格超集。

---

## 二、建议（1 项，非阻塞）

- **S1（`run_parallel.sh:24` 超时清理）**：若 `fixfull_test.sh` 在中段（`:163-246` Python TCP 转发器存活期间）触发 `timeout 3000`，`:24` 的 `stop_all` 只杀 `s1..s6` 和 `keeper`，不会清理该组残留的 Python 转发子进程；可在 `fixfull_test.sh` 记录 `fwd.pid` 或用 `trap` 回收。

---

## 三、三方面汇总

1. **① 逻辑漏洞和边界**：`SharedMergeTreeAlterMutations.cpp` 各事务出口、`applyStructure` 返回 `false` 后的重试、`patch_locks.clear()` 均严密无漏洞；混合 ALTER 经 `InterpreterAlterQuery.cpp:325-340, 672` 与 `AlterCommands.cpp` 核实不可达。
2. **② 官方路径 vs 自造**：`SharedMergeTreeAlterMutations.cpp:575-591` 复用了官方 `ZooKeeperMetadataTransaction::moveOpsTo` 和 `applyMetadataChangesToCreateQuery`，无自造接口。
3. **③ 照搬 RMT 是否不合 SMT**：并入 `DatabaseReplicated` 事务的方式贴合官方 RMT（`StorageReplicatedMergeTree.cpp:7140-7151, 7195`），且后台 `applyStructureVersion` 保持了“本地落盘后再发布 `replicas/<r>/metadata_version`”的 SMT F9 不变量，无不合 SMT 之处。
