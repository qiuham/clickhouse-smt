# 第 9 步（轻量更新 / 补丁分片）第 3 轮代码审查

**结论：不放行**

逐行核对本轮代码改动后，第 2 轮提出的绝大多数问题均已真正落到代码（特别是此前“报告与代码不符”的 `assertNoPatchesForSources` 多命令 Check、`TRUNCATE` 补丁锁、`canUsePart` 补丁互并过滤、`claim()` 统一变更前补丁检查、结果未知三分判定、`ZNODEEXISTS` 失败下标分类均已落地且逻辑正确，官方文件继续零改动）。但核查中仍有 **3 处必须改的并发/异常缺陷**（其中 1 处为第 2 轮 M7.3 遗漏未改，2 处为本轮实现细节中的因果/收尾漏洞），修完即可放行。

---

## 一、逻辑漏洞、边界与并发

### 第 2 轮问题落地核查摘要
- **openai M1（结果未知三分判定）**：[SharedMergeTreeSinkPatch.cpp:318-389](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L318-L389) 已改对（全匹配→已提交；全 `ZNONODE`→证未提交清理盘对象；不同 attempt / 混合 / 读错→保留盘对象抛 `UNKNOWN_STATUS_OF_TRANSACTION`）。
- **openai M2（`ZNODEEXISTS` 失败点分类）**：[SharedMergeTreeSinkPatch.cpp:163, 193, 260-282](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L260-L282) 已改对。
- **agy M1（`assertNoPatchesForSources` 与 multi Check）**：[SharedMergeTreePartitionCommands.cpp:463-516, 738-745, 889-902, 1156-1186, 1289-1301](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L463-L516) **本次已真正改落地**，4 个命令均加入 `Check(parts)` 与 `Check(parts/<orig>)`，`tryGetChildren` 非 `ZNONODE` 抛异常，重复调用已删除。
- **agy M3（补丁互并过滤）**：[SharedMergeTreeMergeSelectingTask.cpp:133-190](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp#L133-L190) 已改对。
- **agy M5（`TRUNCATE` 补丁锁）**：[SharedMergeTreePartitionCommands.cpp:810-818](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L810-L818) 已改对，第 19 节测试已覆盖。
- **agy M6（方式 A/B 变更前补丁检查）**：[SharedMergeTreeMergeSelectingTask.cpp:673-707](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp#L673-L707) 已改对。
- **agy M2 / M4 / M7**：主体已改，但仍存在下列 **M1–M3**。

---

### 必须改

#### M1. `ReduceBlockingPartsTask::clearCoveredPatches()` 删完补丁意图后不强制重读即放行删范围，且普通补丁分支未检 `locked_by`
- **位置**：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:186-300, 519-520`
- **现象**：
  1. **不重读就放行删除原分区 drop range（`:214-275, :519-520`）**：注释 `:218` 写“its sources are removed by the record branch in the next round”，但意图 `tryMulti` 返回 `ZOK` 时 `blocked` 仍为 `false`；同时若遍历期间一个在途补丁互并刚好提交生成新覆盖补丁（导致旧源补丁与意图在 `exists()` 中均返回 `false` 而 `continue`），`clearCoveredPatches()` 同样返回 `false`。外层 `reduceRange()`（`:519-525`）拿到 `false` 后会**立刻删除原分区 drop range**，导致未删尽或刚提交的覆盖补丁永久残留并污染后续新写入行。
  2. **无序遍历下带锁强删源补丁（`:203-297`）**：Keeper `getChildren` 顺序不固定，意图与补丁记录在同一循环内处理，且普通补丁分支（`:281-296`）**未检查 `record.locked_by`**。若源补丁排在 `intention-<patch>` 之前，会被在意图仍存在时带锁删除并写入 `OutdatedPartsBatch`。
- **改法**：对照主分区 `reduceRange()` 的两阶段 + 净空复核不变量：
  1. 分离两阶段：先扫完所有覆盖的 `intention-*`，若本轮存在任何覆盖意图（无论删除成功、失败或已消失），处理后直接返回 `true`（让外层下一轮重读，此时源补丁已解锁或新结果补丁已可见）；
  2. 确认无覆盖意图后，再删覆盖的普通补丁记录（删除前读值检查 `record.locked_by.empty()`，非空置 `blocked = true`）；同样，只要本轮见过/处理过任何覆盖补丁记录就返回 `true`，直到外层 `reduceRange()` 在一次干净重读中看到**零覆盖意图、零覆盖补丁**才返回 `false` 放行删除 drop range。

#### M2. `retryLightweightUpdateOnce()` 等待顺序颠倒导致重试破坏顺序一致性；`PartsUpdater` 提前写入 `alter_partition_version` 留并发窗口
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:233-287`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:269, 358`
- **现象**：
  1. **`retryLightweightUpdateOnce()` 顺序颠倒（`SharedMergeTreeLightweightUpdate.cpp:237-281`）**：当前先 `parts_updater.updateFromKeeper(true)`（`:237`）→ 再拿新块号（`:246`）→ 再查本地分片 `updatable.empty()`（`:260-271`）→ 最后才 `waitForCommittingOpsToFinish()`（`:273-274`），**等完在途写/变更后既未再调 `updateFromKeeper(true)` 也未调 `mutations.update(zookeeper, {})`**。当 `update_sequential_consistency = 1` 触发重试时：(a) 等待期间刚提交的 INSERT/变更不会进入本地视图，重试后的 `UPDATE` 静默漏行；(b) 若分区当前仅有在途 INSERT，`:269` 会在等待前误判 `updatable.empty()` 直接 `ABORTED`。
  2. **`PartsUpdater` 提前推进快照版本号（`SharedMergeTreePartsUpdater.cpp:269`）**：`virtual_parts.setAlterPartitionVersion(alter_version_before)` 位于 `updateVirtualParts()` **开头**（早于 `:292-356` 检查变更分区并读取 `parts/<p>`）。因为 `catchUpLocally()` 不持 `update_mutex`，并发 `catchUpLocally()` 若在 `:269` 与 `:348` 之间执行 `virtual_parts.get()`，可能拿到“已有分区的旧状态（不含 `alter_version_before` 的新 drop range）、`incomplete` 为空、但 `alter_partition_version == alter_version_before`”的快照，并在 `finishCatchUp`（`:583-586`）提前推高 `applied_alter_partition_version`，击穿 M2 的因果保护。
- **改法**：
  1. 将 `retryLightweightUpdateOnce()` 改为与 `updateLightweight()` 一致的顺序：拿新块号并刷新 `orig_parts_czxids` → 若 `update_sequential_consistency` 则 `waitForCommittingOpsToFinish` → 读 `target_version` 并同步 `parts_updater.updateFromKeeper(true)`（`=0` 循环追到 `applied >= target_version`）+ `mutations.update(zookeeper, {})` → 取 `applied_alter_partition_version.load()` 与 `metadata_version` → 校验 `updatable.empty()` → 执行重算。
  2. 将 `SharedMergeTreePartsUpdater.cpp:269` 的 `virtual_parts.setAlterPartitionVersion(alter_version_before);` 移至 `:358` 的 `if (complete)` 块内（所有 `absent` 与 `changed` 分区全部 `apply` 之后）。

#### M3. `SharedMergeTreeSinkPatch::onFinish()` 步骤 1 异常清理仍对未提交分片调 `removeSharedRecursive`（第 2 轮 M7.3 遗漏）
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:149-157`
- **现象**：第 2 轮 M7.3 已指出该处问题，但本轮代码未修改：步骤 1 循环（`:114-147`）若在第 `k` 个分片（`k > 0`）的 `finalize()` / `allocatePatchBlockNumber()` / `renameTo()` 抛异常，`catch (...)`（`:153-155`）遍历全部 `parts_to_commit` 并调用 `removeSharedRecursive(false)`——其中包括**尚未调用 `commitTransaction()` 的分片**（仍处于未提交临时事务状态）。对未提交分片调 `removeSharedRecursive` 可能因临时目录尚未落 Keeper 而抛二次异常，吞掉原始异常并中断前面已提交分片的清理。
- **改法**：`catch (...)` 改为仅遍历已成功 `commitTransaction()` 并入队的 `published` 分片，逐个包 `try/catch`（失败 `tryLogCurrentException`）调 `removeSharedRecursive(false)`；未提交分片交由 `temp_part` 析构走 `undoTransaction()`。

---

### 建议

1. **S1（`SharedMergeTreeSinkPatch.cpp` 细节加固）**：
   - `:260-282` 的 `ZNODEEXISTS` 重试目前仅 `if` 重试一次，单次 `UPDATE` 跨多个新建补丁分区且遇连环并发建目录时仍可能失败，改为有界循环（例如最多 `published.size()` 次）更稳妥；
   - `:296` 与 `:358` 的 `patch_partition_czxid(...)` 在 Keeper multi **已提交成功**之后发起 `exists()`，建议包 `try/catch`（失败告警并回退 0），避免已提交成功却向客户端抛错；`:373` 可补 `storage.merge_selecting_task.trigger()` 与 `:315` 对齐。
2. **S2（测试与偶发失败判断）**：
   - **全量两项偶发失败**：`step6` 的 `"one part in the end"`（[step6_test.sh:134](file:///home/ham/work-clickhouse-smt/test/step6-merge-b/step6_test.sh#L134)，`OPTIMIZE FINAL` 与方式 B 协调者后台合并的既有并发时序）和 `fix1` 的 `"s2 advances while writing"`（[fix1_test.sh:103](file:///home/ham/work-clickhouse-smt/test/fix-batch/fix1_test.sh#L103)，高负载/S3 读抖动，前序步骤曾出现）均与第 9 步轻量更新无关，单独重跑 48/0 与 33/0 全过，**同意子代理判断非本步引入**。
   - **S3(b)** 无法确定性构造、靠 `canUsePart` 过滤防御的理由成立；第 11 节已改为多批写入触发方式 B 协调者后台合并，第 19–21 节覆盖针对性强。修完 M1–M3 后建议重跑 `step9` 并核对无回归。

---

## 二、官方做法接续 vs 自造

1. **官方文件零改动与既有接口复用**：继续保持零官方文件改动，无自造替代机制；`PartitionIdToMaxBlock`、`PatchPartsLock`、`DistributedMergePredicate`、`PartLog`、官方设置/故障点均按官方路径接续。
2. **协议一致性**：本轮 `assertNoPatchesForSources`、`claim()` 变更前补丁核对、结果未知三分判定均未发明新节点或偏离官方结构；按 M1–M3 修完收尾重读与重试顺序后，整体与官方 RMT/SMT 语义一致。
