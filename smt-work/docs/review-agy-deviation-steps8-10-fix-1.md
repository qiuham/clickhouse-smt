# 第 8–10 步整段偏离修正复审报告（第 1 轮）

**结论：放行**

逐行核对基于 `c0f5aadec` 的全部未提交改动（6 个文件，零官方文件新增修改），第 8–10 步偏离审查提出的 **L1–L4 全部 4 项必须改** 已准确落地，全量回归第 2–10 步 + fix1（112/39/72/57/48/111/79/33/36/14）全过且 `LOGICAL_ERROR = 0`（未动盘层不跑第 1 步合理）。

---

## 一、逻辑漏洞、边界与并发（逐项复核）

1. **L1（一致读移除 `applyStructure()` 与沿用 Planner 元数据）——通过**
   - [SharedMergeTreeConsistency.cpp:55-56](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp#L55-L56)：已删除 `mutations.applyStructure(zookeeper)`，彻底消除 `SELECT` 持 `lockForShare(query_id)` 时再抢 `NO_QUERY` 读锁与并发 DDL 写锁的 AB-BA 死锁。
   - [StorageSharedMergeTree.cpp:1089-1093](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L1089-L1093)：重取快照改为 `getStorageSnapshot(storage_snapshot->metadata, local_context)`，与 Planner 已解析的列/类型保持一致。
   - **核查报告第 6 行的“旧结构一致读安全论证”**：代码做法本身完全正确且与官方 RMT（`StorageReplicatedMergeTree.cpp:6311-6344` 不在读路径应用 ALTER）一致；但报告中“一致读只读到目标水位为止的同结构分片”表述略偏乐观——若另一副本刚完成 `ALTER` 并写入了新 `metadata_version` 的分片，`updateFromKeeper(true)` 仍会拉取该新分片。其真正安全依据是：(a) Planner 已固化本次查询元数据，读路径绝不能中途切换；(b) 结构变更由 `PartsUpdater` 后台 `metadata` watch 在查询锁外应用；(c) 跨副本强一致读新结构走 `ALTER ... SETTINGS alter_sync = 2/3`（等待 `replicas/<r>/metadata_version`）。无需改代码，知悉边界即可。

2. **L2（补丁分片沿用原分区删除范围 + `MergeCoordinator::filter` 核 `patch_parts`）——通过**
   - [StorageSharedMergeTree.cpp:1941-1956](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L1941-L1956)：`partCoveredByDropRange()` 对 `isPatch()` 改查 `getOriginalPartitionId()` 的删除范围并以 `part_info.getDataVersion() <= info->max_block` 判覆盖（补丁互并的 `claimAssigned` 与 `partIsAssignedToBackgroundOperation` 同步受保护）。
   - [MergeCoordinator.cpp:428-451](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/MergeCoordinator.cpp#L428-L451)：`usable` 已改调 `storage.partCoveredByDropRange(info)`，并新增对 `merge.patch_parts` 逐项校验本地 Active 且未被原分区删除范围覆盖。

3. **L3（`cleanupUnusedPatches` 核 `locked_by` 与保留 `min_metadata_version`）——通过**
   - [OutdatedPartsQuorumThread.cpp:268-282](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp#L268-L282)：改用单次 `tryGet(path, patch_value, &patch_stat)` 读 `PartRecord`，`!patch_record.locked_by.empty()` 跳过（配合 multi 的 `CheckStat` 阻断并发加锁撕裂），并将 `patch_record.metadata_version` 写入 `OutdatedPartsBatch.min_metadata_version`。

4. **L4（`shutdown()` 排空在途 `restart()` 与异常兜底）——通过**
   - [SharedMergeTreeRestartingThread.cpp:63-84, 304-310](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp#L63-L84)：`shutdown()` 在 `task->deactivate()` 后加 `std::lock_guard lock(restart_mutex)` 排空在途 `restart()`（无死锁）；`restart()` 检查 `need_stop` 并在 `try/catch` 异常或失败时调用 `task->scheduleAfter(100)` 兜底。

5. **不阻塞的小顺手项（留第 11 步一并清理）**：
   - [SharedMergeTreeRestartingThread.cpp:306-309](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp#L306-L309)：`std::lock_guard lock(restart_mutex)` 放到 `setReadonly(part_of_full_shutdown)` 之前更严谨（避免在途 `restart()` 恰在两行间调用 `setNotReadonly()`）；
   - [MergeCoordinator.cpp:409, 424-425](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/MergeCoordinator.cpp#L409-L425)：局部变量 `drop_ranges` 现已不再使用，可删除；
   - [SharedMergeTreeInterserverEndpoints.cpp:235-237](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp#L235-L237)：`readResponse()` 的 `assignments` 数量 `count` 漏了 `MAX_ENDPOINT_ITEMS` 检查，第 11 步收口 D1 时顺手补上。

---

## 二、官方做法接续与 D1 推迟评估

1. **官方文件零新增改动**：本次修正全部在 `SharedMergeTree/` 私有文件与 `StorageSharedMergeTree.cpp` 内完成，L1 移除读路径 `applyStructure()` 后与官方 RMT 一致读生命周期完全对齐。
2. **D1 其余部分（公共 HTTP helper / 统一端点容器与锁）推迟到第 11 步开头的判断**：**完全可接受**。D1 中有安全/稳定性风险的反序列化数量上限（`MAX_ENDPOINT_ITEMS = 100000`）已在本轮落入三个端点；公共发送 helper 与统一端点容器属纯结构重构，留到第 11 步新增 leader/元数据提示端点**动工前第一步**顺手完成，可避免二次重构并防止出现第 4 份复制样板。
