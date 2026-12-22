# Stateless 修复第 2、3 批代码审查（第 2 轮）

- 审查对象：`docs/2026-12-19-stateless-fix-plan.md` 第十四节及 `/home/ham/work-clickhouse-smt/ClickHouse-official` 工作区 `git diff`（只读，未改代码）
- 审查范围：第 2、3 批第 1 轮外审处理（第 2 条 `alter_sync = 0` 补刷新、第 19 条 M1 分区实例核对、S1–S4 取舍、01443 上限裁定）
- **总体结论：放行**（无新的必须改项，第 1–3 批全部改动均可放行）

---

## 一、逻辑漏洞与边界复核

| 项 | 代码位置 | 核查结果 | 结论 |
|---|---|---|---|
| **第 2 条**（`alter_sync = 0` 补 `pullVirtualParts()` 刷新） | `src/Storages/StorageSharedMergeTree.cpp:2322-2341, 2382-2384` | `refresh_view` 按 `alter_sync != 0` 调 `updateFromKeeper(true)`、`alter_sync == 0` 调 `pullVirtualParts()`，覆盖无 PARTITION/FINAL、带 PARTITION、FINAL 三种路径；仅刷第一阶段虚拟视图、不阻塞加载分片，不破坏异步语义，也不影响 `optimize` 末尾 `alter_sync >= 2` 远端等待 | **放行** |
| **第 19 条 M1**（登记带 `partition_instance`、`getStatus` 核实例） | `SharedMergeTreeMutations.h:117-118, 205`、`SharedMergeTreeMutations.cpp:576-586, 622-629`、`SharedMergeTreeMergeMutateTask.cpp:238, 250-252` | `PartInProgress` 记录任务的 `mutation_partition_instance`，`getStatus()` 归属 `parts_in_progress_names` 时按 `entry.partition_instances` 过滤，与紧邻的 `parts_to_do`（`:593-596`）完全一致，闭合 `FORGET PARTITION` 重建后的旧变更不作用新分区实例不变式 | **放行** |
| **S2**（`truncate` 遇分区 `ZNONODE`） | `SharedMergeTreeMutations.cpp:866-870` | `tryGetChildren(parts/<p>)` 遇 `ZNONODE` 同步置 `parts_changing = true`，本轮推迟截断 ALTER 条目，与记录 `ZNONODE` 处理一致 | **放行** |
| **S3**（`~SharedMergeTreeSink` 组件名） | `SharedMergeTreeSink.cpp:159-160` | 析构开头加 `Coordination::setCurrentComponent("SharedMergeTreeSink::~SharedMergeTreeSink")`，消除异常退栈 `undoTransaction()` 触发空组件 `LOGICAL_ERROR` 隐患 | **放行** |
| **S4**（`restartReplica` 停机标志） | `SharedMergeTreeConsistency.cpp:270` | 改为 `if (shutdown_called || shutdown_prepared_called)`，与第 8 条偏离 3 一致 | **放行** |

---

## 二、官方依据、自造评估与取舍裁定

1. **第 2 条 `alter_sync = 0` 补刷新**：接续官方 RMT `ReplicatedMergeTreeMergePredicate.cpp:93`（无论 `alter_sync` 取值，选合并前一律 `pullLogsToQueue`），用 `pullVirtualParts()` 对应“拉日志不拉数据”，比上一轮更贴近官方。
2. **S1 不做（不额外核 `patch_parts` 结构版本）**：**同意**。官方 RMT `MergeFromLogEntryTask.cpp:201-220` 本身不核补丁分片版本，不额外引入比官方更保守的自造规则合理。
3. **01443 偶发 `ABORTED`（10 次上限）**：**同意不放宽**。官方 RMT `StorageReplicatedMergeTree.cpp:6557` 同样设 `constexpr size_t max_retries = 10`；在持续并发 `INSERT + TRUNCATE` 下耗尽 10 轮有界退出是预期合同。
4. **官方文件改动**：本轮增量为零（6 个改动文件全在 SMT 自有目录），无自造替代机制。
5. **非阻塞跟踪提醒**：`b23-b` 中 `04238_alter_rename_column_merge_race` 偶现一次 `statistics.packed` `NoSuchKey`（单独重跑通过），大概率同前期测试 S3 404 抖动；建议在三批合完跑全量 `smt-full` 时顺带留意是否复现。
