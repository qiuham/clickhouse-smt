# F9 第 5 轮代码复审报告（agy）

- **审查时间**：2026-12-22
- **代码基准**：`/home/ham/work-clickhouse-smt/ClickHouse-official`，分支 `f9-r2`，`HEAD = 6ca726778`（`git diff 8f586b7f5 HEAD`：1 文件 `src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp`，`+7/-15`，`git diff --check` 通过）；修改说明 `docs/2026-12-20-full-project-fix-plan.md` 第二十节末尾；测试 `test/fix-full/fixfull_test.sh` 的 `rd`、`re`、`pm9` 段。
- **审查方式**：只读静态核查，未改源码、未提交、未推送。

---

## 总结论：**放行（0 项必须改，0 项建议）**

`SharedMergeTreeAlterMutations.cpp` 改为一次取出 `database_ops` 并在确认未提交的重试中复用是安全的；三条重试出口均严格证明前次 multi 未生效；`rd`、`re`、`pm9` 三段测试断言均已逐项核实无误报。

---

## 一、代码逐项核查

### 1. 重发 `database_ops` 是否安全 — **放行**
- **请求对象不被污染（已核实）**：
  - `ZooKeeper::multiImpl`（`src/Common/ZooKeeper/ZooKeeper.cpp:956-965`）将 `ops` 传入 `asyncTryMultiNoThrow`，`ZooKeeperMultiRequest` 构造（`src/Common/ZooKeeper/ZooKeeperCommon.cpp:1195-1214`）在任何 `addRootPath` / `xid` 修改前，对每个子请求调用 `zk_request->cloneForMulti(default_acls)` 深拷贝。
  - 因此 `database_ops` 中保留的 `Coordination::RequestPtr` 在多次 `tryMulti` 间保持不可变，不会重复加 chroot 前缀或污染状态。
- **事务状态与会话变化边界（已核实）**：
  - `if (!txn->isExecuted()) txn->moveOpsTo(database_ops);`（`SharedMergeTreeAlterMutations.cpp:580-581`）确保只在首次构造 multi 时从 `txn` 取出操作并将 `txn->state` 置 `COMMITTED`。
  - 成功退出后 `DDLWorker::tryExecuteQuery:597` 见 `txn->isExecuted() == true` 不再重复提交。
  - 若重试期间发生会话失效导致 `active_node_path` 消失，或另一副本抢占 shard lock 已执行完任务，`database_ops` 中的 `Remove(active_node_path, -1)` 或 `Create(shard/executed)` 会分别返回 `ZNONODE` / `ZNODEEXISTS`，走 `:647` 抛出 `Coordination::Exception`，既不会重复应用 ALTER，也不会伪造完成状态。
  - 若重发期间发生异常退出（如 `results[0]` 的 `ZBADVERSION` 抛 `CANNOT_ASSIGN_ALTER`、`UNKNOWN_STATUS_OF_TRANSACTION`、`ABORTED`），`DDLWorker::tryExecuteQuery` 走 `catch` 分支跳过 `:597`，`processTask:781` 因 `is_replicated_database_task` 抛 `UNFINISHED` 交外层重载，与第 4 轮及官方 RMT 一致。
  - 正常在 SMT 内部循环重发成功时，`database_ops` 中完整的 `Remove(active)` / `Create(finished/<host>)` / `Create(shard/executed)` 与 `{table}/metadata`、`{db}/metadata/<table>` 同批原子提交，彻底规避了官方 `DDLWorker::tryExecuteQueryOnSingleReplica` 重试时因 `task.ops` 已被清空而漏写 `finished/<host>` 的问题。

### 2. 三种重试出口是否都确定未提交 — **放行**
1. **`rc == Coordination::Error::ZBADVERSION`（`SharedMergeTreeAlterMutations.cpp:614-621`）**：
   - `ZBADVERSION` 为 Keeper 用户错误，multi 原子拒收，0 条操作生效。
   - 已核 `ZooKeeper::multiImpl`（`ZooKeeper.cpp:960,994`）：`check_session_valid` 的检查追加在末尾且返回前 `pop_back()`，因此 `results[0]` 始终对应 `ops[0]`（`Set({table}/metadata, ..., current_metadata->getMetadataVersion())`）；`results[0]->error != ZOK` 仍抛 `CANNOT_ASSIGN_ALTER`，其余 `ZBADVERSION` 必为 `mutations` 版本冲突（`database_ops` 中无带版本号的 Set/Remove/Check），`continue` 安全。
2. **`Coordination::isHardwareError(rc)` 且 `have_mutation == true`（`:629-637`）**：
   - 调用 `decideEntryCreated(entry.operation_id, mutations_version, max_sequence)`（`:225-280`）：先经 `getZooKeeperAfterFence()` 做会话栅栏，仅当 `version == mutations_version_before`（`Set(mutations, "", mutations_version_before)` 未生效）或 `!scan_unsure && min_after != -1 && min_after <= max_sequence_before + 1`（全量扫描无本 `operation_id` 且截断前缀未触及新序号）时才返回 `created == false`，其余情况均抛 `UNKNOWN_STATUS_OF_TRANSACTION`。确定未提交才 `continue`。
3. **`Coordination::isHardwareError(rc)` 且 `have_mutation == false`（`:638-644`）**：
   - 先经 `getZooKeeperAfterFence()` 读取 `{table}/metadata` 与 `{table}/columns`；因 `ops[0]` 生效必使 `metadata` 版本号递增 1，仅当 `values[0].stat.version == current_metadata->getMetadataVersion()` 时才 `continue`，版本号一致即严格证明 multi 未应用；其余未匹配版本均抛 `UNKNOWN_STATUS_OF_TRANSACTION`。

---

## 二、测试复核（`test/fix-full/fixfull_test.sh:492-560`）

- **`rd` 段（`:506, 520-521`）**：**放行**。新增 `MODIFY COMMENT 'x', ADD COLUMN y` 断言返回 `QUERY_IS_PROHIBITED` 且无列 `y`；`DROP DATABASE rd SYNC` 与重建 `r3` 均核退出码 `0`、空输出及 `rd_active r3 == 1`，无误报。
- **`re` 段（`:524-536`）**：**放行**。建双分片 `s1|r1`、`s2|r1`，后台循环通过 `INSERT INTO system.zookeeper ... VALUES ('mutations', '$REZ', '')` 持续推进 `s2` 的 `mutations` 版本（同脚本 `:57` 与 `step5:177` 已验证该写法用于更新已有节点），同时从 `s1` 连续发 6 条 `ALTER TABLE re.t ADD COLUMN c1..c6 ... distributed_ddl_task_timeout = 40, alter_sync = 1`，验证非初始分片在 `mutations` 冲突重试后仍完整写回 `finished/<host>` 且两端均有 6 列。逻辑清晰、无误报（注：60 次后台推进与 6 条 ALTER 属时间窗口交错，未做故障点硬同步，作为集成并发测试合理）。
- **`pm9` 段（`:538-560`）**：**放行**。已核 `src/Common/FailPoint.cpp:55-56` 两故障点均为 `ONCE(...)`，且 `src/Storages/System/StorageSystemFailPoints.cpp:30,46` 的 `enabled` 列（`UInt8`）启用为 `1`、触发一次后自动归 `0`。`armed` 断言从 `1 -> 0` 比日志 grep 更准确、不受日志级别影响，无误报。
