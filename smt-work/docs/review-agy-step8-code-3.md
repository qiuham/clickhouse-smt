# 第 8 步代码外审（第 3 轮增量复审，AGY）

- 审查基线：`ClickHouse-official` 分支 `smt-official`（基于 `8fcdf46e7` 的未提交增量改动）
- 对照材料：`docs/2026-12-18-step8-alter-mutation-report.md`（第八节）、`docs/review-agy-step8-code-2.md`、`docs/review-openai-step8-code-2.md`、`test/step8-alter/step8_test.sh`（第 25 节）
- 结论：**放行**

---

## 一、逻辑漏洞、边界与并发核验

1. **agy M1（合并谓词刷新顺序）：通过**
   - `src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:110-111`：在 `getCommittingBlocks()` 之后、取 `getMergeState()` 之前先调 `storage.mutations.update(zookeeper, {})` 从 Keeper 刷新变更视图，与 fresh `virtual_parts` 同阶段，符合 `DistributedMergePredicate.h:58-75` 的顺序证明，且不触及 `applyStructure()` 与 `parts_updater` 缓存。
2. **agy M2（`applyStructure` 并发串行与进锁复核）：通过**
   - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:820, 903-911`：新增独立 `apply_structure_mutex` 串行化所有调用方（同步保护了 `published_replica_metadata_version` 补写），并在 `applyStructureVersion()` 持有 `lockForAlter` 后重读 `current_metadata` 复核 `getMetadataVersion() >= version` 早退。
   - **锁序核验无死锁**：全路径持锁拓扑序为 `apply_structure_mutex` → `lockForAlter` → `update_mutex` → `mutex`（无环：`alter()` 只在 `lockForAlter` 内调 `update()`、解锁后才进 `applyStructure()`；`applyStructure()` 在 `apply_structure_mutex` 内先后分别调 `update()` 与 `lockForAlter`）。
3. **agy M3（读 `metadata` 后先刷 `mutations` 防跳版本）：通过**
   - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:850-854`：确认一对一致的 `metadata`/`columns` 且 `latest_version > local_version` 后，先执行 `update(zookeeper, {})` 再查 `by_znode`，由 Keeper 线性一致性保证所有 `alter_version <= latest_version` 的未截断 ALTER 条目必已入内存，消除跳过未完成 ALTER 数据阶段的窗口。
4. **agy M4（`ReplicaSet` 异步 exists 硬件错）：通过**
   - `src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp:101-102`：对 `active_response.error != ZOK && != ZNONODE` 抛出 `KeeperException`，不再将硬件错误误判为副本失活或写入缓存。
5. **openai M1（`tryStartup()` 不再吞异常）：通过**
   - `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:164-165`：去掉吞异常的 `try/catch`。首次激活时 `applyStructure()` 因 `!parts_loaded_once` 空返（规避 `DatabaseOrdinary::alterTable -> waitDatabaseStarted` 死锁），但 `mutations.update()` 异常会中止激活；会话过期后再次激活时 `applyStructure()` 在装分片前执行，任何失败均中止激活、副本保持只读并由重启任务重试。
6. **建议项 S1–S3 与回归测试：全部通过**
   - S1：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:262` 改为 `values[i].error != ZOK` 即置 `scan_unsure = true`。
   - S2：`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:216` 对 `DROP_COLUMN` 补齐 `!command.clear`。
   - S3：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:145, 151-154` 删除成功时 `erase` 并每轮按 `virtual_parts` 清理已消失分区键。
   - 测试：`test/step8-alter/step8_test.sh:259-275` 第 25 节覆盖连发数据/纯结构 ALTER + 双副本持续写入，验证类型、最终版本不回退与数据正确；全量第 2–8 步 + fix1（112/39/72/57/48/111/79/33）全过，`LOGICAL_ERROR = 0`。

---

## 二、官方做法接续 vs 自造

- 本轮增量未改动任何官方文件，仍仅保留 `src/Storages/MergeTree/MergeTreeData.cpp` 两处 `#if CLICKHOUSE_CLOUD`（`isSMTReadonlySetting`）；盘层零改动，未重跑第 1 步理由成立。
- 遗留的非阻塞建议项 D1（`SharedMergeTreeReplicaSet` 200ms 最小节流、后台刷新事件 `SharedMergeTreeReplicaSetUpdateTaskRuns` 及副本数 `CurrentMetrics`）与 D2（方式 B 变更分配配额独立限制）已如实登记于报告第八节，留后续步处理。

综上，第 8 步增量改动无新漏洞与结构偏离，**放行**。
