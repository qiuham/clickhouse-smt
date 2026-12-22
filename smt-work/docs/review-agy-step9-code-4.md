# 第 9 步（轻量更新 / 补丁分片）第 4 轮代码审查（增量）

**结论：放行**

逐行核对本轮相对第 3 轮的增量改动（对照报告第八节），M1–M3 及建议 S1 均已完整准确落地，未引入新缺陷，官方文件继续保持零改动。

---

## 一、逻辑漏洞、边界与并发（增量核查）

1. **M1（`clearCoveredPatches` 两阶段与干净重读）——通过**
   - [ReduceBlockingPartsTask.cpp:187-307](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp#L187-L307)：已拆为两阶段——先收集并清理全部覆盖的 `intention-*`（同一 multi 内 `CheckStat` + 清源补丁 `locked_by` + 删意图，不写 `OutdatedPartsBatch`），有覆盖意图即 `return true` 交外层 `reduceRange` 下一轮重读；无覆盖意图后才处理覆盖补丁记录，删前核 `PartRecord::parse(value).locked_by.empty()` 且带 `CheckStat`（与 `tryGet` 之间任意并发加/解锁都会触发 `ZBADVERSION`），只要本轮见过覆盖补丁亦 `return true`；仅当干净重读零覆盖意图、零覆盖补丁时才 `return false` 放行删范围。
   - 注：原分区覆盖的普通合并意图已在外层 `reduceRange` 步骤 1 清除、未被覆盖的普通合并只作用 `data_version > range.max_block` 的分片不会引用被覆盖补丁，而在途读文件由 `outdated_parts` 多数派与 `old_parts_lifetime` 兜底，本轮去掉冗余的 `patchesReferencedByActiveMerges()` 局部视图依赖合理。
2. **M2（重试顺序与 `setAlterPartitionVersion` 时机）——通过**
   - [SharedMergeTreeLightweightUpdate.cpp:233-301](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp#L233-L301)：`retryLightweightUpdateOnce()` 已与 `updateLightweight()` 顺序对齐（拿新块号并刷新 `orig_parts_czxids` → 若 `update_sequential_consistency` 则 `waitForCommittingOpsToFinish` → 读 `target_version` 并同步 `updateFromKeeper(true)` + `mutations.update` → 取 `applied_alter_partition_version.load()` 与 `metadata_version` → 同步后再校验 `updatable.empty()` → 重算）。
   - [SharedMergeTreePartsUpdater.cpp:357-365](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp#L357-L365)：`virtual_parts.setAlterPartitionVersion(alter_version_before)` 已移入 `if (complete)` 块内（所有 `absent` 与 `changed` 分区 `apply` 之后），消除并发 `catchUpLocally` 提前推进版本的窗口。
3. **M3（`onFinish` 步骤 1 异常清理）——通过**
   - [SharedMergeTreeSinkPatch.cpp:149-166](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L149-L166)：`catch (...)` 仅遍历已 `commitTransaction()` 入队的 `published` 分片，逐个包 `try/catch`（失败记日志）调 `removeSharedRecursive(false)`；未提交分片交由 `temp_part` 析构走 `undoTransaction()`。
4. **S1 加固项——通过**
   - [SharedMergeTreeSinkPatch.cpp:249-266, 280-301, 393](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L249-L301)：`ZNODEEXISTS` 重试已改为最多 `published.size()` 次的有界循环；已提交分支读 `patch_partition_czxid` 已包 `try/catch` 失败告警回退 0；结果未知已提交分支已补 `merge_selecting_task.trigger()`。
5. **测试验证**：最终二进制 `step9` 单独 36/36 全过，全量第 2–9 步 + fix1 仅第 6 步既有 `OPTIMIZE FINAL` 与方式 B 协调者时序断言 `"one part in the end"` 偶发失败（单独重跑 48/0），非本步引入。

---

## 二、官方做法接续 vs 自造

- `git status` 确认官方文件保持零改动；增量修复仅调整内部时序与异常清理，未引入自造节点或偏离官方接口，与第 3 轮评估一致。
