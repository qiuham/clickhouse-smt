# Stateless 失败修复代码审查（第 4 轮：第 21 条与第二十二节）

- 审查对象：`/home/ham/work-clickhouse-smt/ClickHouse-official` 工作区 `git diff`（`SharedMergeTreeAlterMutations.cpp`、`SharedMergeTreeMutations.{h,cpp}`、`StorageSharedMergeTree.{h,cpp}`、`SharedMergeTreePartitionCommands.cpp`），对照 `docs/2026-12-19-stateless-fix-plan.md` 的“第 21 条实现结果”与“二十二节实现结果”。
- 总体结论：**必须改**（仅 1 处必须改 `M1`，集中于第 21 条的 `wait_target` / `wait_target_chosen`；第二十二节 6 项及第 21 条其余改法全部通过）。

---

## 一、逻辑漏洞与边界（兼含照搬 MergeTree 不合 SMT 逻辑）

### 必须改

#### M1：`SharedMergeTreeAlterMutations.cpp:433-434, 487-492` 的单次 `wait_target` / `wait_target_chosen` 在 SMT 下存在两处逻辑漏洞，会导致 03526 同类数据丢失

- **代码位置**：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:431-434, 440-441, 486-492, 542-543, 559, 595`，配合 `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:561-568, 686-704`。
- **问题 A（照搬 `StorageMergeTree::alter` 失配 SMT 的按分区块号模型 → 多分区乱序完成或末尾变更被 KILL 时漏等更早未完成变更）**：
  - 官方 `StorageMergeTree::alter`（`src/Storages/StorageMergeTree.cpp:547-586`）只挑最后一个 `prev_mutation` 是因为单机 MergeTree 的 `mutation_version` 是**全表单调版本号**，`StorageMergeTree::getIncompleteMutationsStatusUnlocked`（`src/Storages/StorageMergeTree.cpp:1343-1347`）会扫描**所有分区的全部可见分片**检查 `data_version < mutation_version`——等待最后一个版本号在语义上覆盖了所有分区上更早的变更。
  - 而在 **SMT** 中，变更块号是**按分区独立分配**的（`entry.block_numbers` 只记录受影响分区），`SharedMergeTreeMutations::waitForMutation(znode_name)`（`SharedMergeTreeMutations.cpp:686-704`）只检查**单个 `znode_name`** 的 `is_done` / `is_killed`。
  - **反例 1（常态多分区，无需 KILL）**：表有分区 `p0`、`p1`。进入 `RENAME` 前已有两个未完成变更：`0000000000` 为 `UPDATE ... IN PARTITION 'p0'`（大数据慢），`0000000001` 为 `UPDATE ... IN PARTITION 'p1'`（小数据快）。`RENAME` 首轮 `getLastUnfinished(false)` 选中 `0000000001` 并置 `wait_target_chosen = true`；`0000000001` 很快在 `p1` 完成并返回第 2 轮，因 `wait_target_chosen == true` 不再等待仍在 `p0` 执行的 `0000000000`，`RENAME` 直接发布新结构 → `0000000000` 在新结构下执行并排除更新的 `RENAME` 变更，`p0` 被改名列数据静默丢失为默认值。
  - **反例 2（末尾变更被 KILL）**：`0000000000`（慢 `UPDATE`）与 `0000000001`（另一 `UPDATE`）同时未完成，`RENAME` 选中 `0000000001` 后该变更被 `KILL MUTATION`，`waitForMutation(..., true)` 按 `:701-702` 直接返回，第 2 轮因 `wait_target_chosen == true` 跳过 `0000000000`，同样触发数据丢失。
- **问题 B（首轮无未完成变更时就置 `wait_target_chosen = true`，破坏 `:440-441` 与 `Check/Set(mutations, mutations_version)` 的并发保护）**：
  - 副本 1 执行 `RENAME`：第 1 轮读 `mutations_version = V`、`mutations.update` 看到 0 个未完成变更 → `wait_target = std::nullopt`，但 `:490` 仍将 `wait_target_chosen` 设为 `true`。
  - 在副本 1 发 `tryMulti` 前，副本 2 提交异步 `UPDATE 0000000000`（`UPDATE` 不改 `metadata` 版本，仅将 `mutations` 推至 `V+1`）。
  - 副本 1 的 `tryMulti` 在 `mutations` 上返回 `ZBADVERSION`，按 `:595` `continue;` 重试第 2 轮；第 2 轮虽已读到 `0000000000`，却因 `wait_target_chosen == true` 跳过 `:487-491`，直接发布新结构覆盖正在跑的 `0000000000`。这与 `:440-441` 自身注释（*“a mutation created after this read makes the multi below fail ... and the wait is decided again”*）直接矛盾。
- **建议改法（约 8 行，同时修掉问题 A/B 且不破坏 `01415`）**：
  - 把 `wait_target` + `wait_target_chosen` 改为**上界截止号** `std::optional<String> wait_cutoff;`：
    1. `SharedMergeTreeMutations::getLastUnfinished(bool barrier_only, const std::optional<String> & max_znode = std::nullopt)`：当 `max_znode` 有值时跳过 `name > *max_znode` 的条目（按 `by_znode` 倒序取满足 `name <= *max_znode` 且未完成、未 kill 的最后一条）。
    2. `SharedMergeTreeAlterMutations.cpp:487-492` 改为：
       ```cpp
       if (!wait_cutoff)
           wait_cutoff = mutations.getLastUnfinished(/*barrier_only=*/ !is_barrier);
       if (auto to_wait = wait_cutoff ? mutations.getLastUnfinished(/*barrier_only=*/ !is_barrier, wait_cutoff) : std::nullopt)
       ```
  - **效果核验**：
    - `01415`：首轮选中 `DELETE 0` 定下 `wait_cutoff = "0000000000"`；等待期间新创建的 `DELETE 1`（`"0000000001" > *wait_cutoff`）绝不会再被等待，仍不饿死。
    - 问题 A：`wait_cutoff = "0000000001"` 等完（或被 KILL）`0000000001` 后，第 2 轮查 `<= "0000000001"` 会继续命中并等待 `0000000000`，直到 `<= *wait_cutoff` 的匹配变更全部完成或被 KILL，完整还原 `StorageMergeTree` 全表版本号语义。
    - 问题 B：首轮无未完成变更时 `wait_cutoff` 保持 `std::nullopt`；遇并发 `UPDATE` 致 `mutations` `ZBADVERSION` 重试时，第 2 轮重新决定 `wait_cutoff` 并等待，`:440-441` 注释成立。

---

### 其余项核验（均通过）

1. **第 21 条 M1–M3 落实（除上述 M1 外）**：**放行**
   - `SharedMergeTreeAlterMutations.cpp:437` 与 `SharedMergeTreeMutations.cpp:665` 均检查 `shutdown_called || shutdown_prepared_called || partial_shutdown_event.tryWait(0)`，DETACH 停表及时中断。
   - `SharedMergeTreeMutations.cpp:676-677, 692-707`：`wait_for_another_mutation == true` 跳过 `mutate` 暂停故障点；判断顺序严格为 `is_done` → `is_killed`（`wait_for_another_mutation` 直接返回，否则抛 `UNFINISHED`）→ `latest_fail_reason`，逻辑闭合。
   - `SharedMergeTreeAlterMutations.cpp:444-448, 542-543`：`readMutationsVersion` 先于 `mutations.update` 先于 `checkDropOrRename`，无变更分支带 `Check(mutations, mutations_version)`（待 M1 修完后闭环）。
   - `SharedMergeTreeAlterMutations.cpp:430, 477-486, 494-515, 521-537`：`getMutationCommands` 和 `is_barrier` 提前；放锁前先读 Keeper `metadata` 核对版本；放锁等待后重取 `lockForAlter`、`assertWritableForAlter()` 并核对 `metadata_after_wait->getMetadataVersion() != entry_metadata_version`；混合 ALTER 的本机 settings/comment 移至等待之后。
   - 混合 ALTER 在首轮改完本机 settings/comment 后若遇 `mutations` `ZBADVERSION` 重试，第 2 轮因 `current_metadata` 已含新 settings/comment，`settings_are_changed` / `comment_is_changed` 为 `false`，幂等不重复写库。
2. **第二十二节 22.1（撤掉 13a `assertSourcePartsCanReplace`）**：**放行**
   - `SharedMergeTreePartitionCommands.cpp` 与 `StorageSharedMergeTree.h` 已彻底移除 `assertSourcePartsCanReplace`，13b（`movePartitionToTable:1390` 目标表 `delayInsertOrThrowIfNeeded`）完好保留。
3. **第二十二节 22.2（第 2 条 OPTIMIZE 刷新、FINAL 列分区、轮间等待）**：**放行**
   - `StorageSharedMergeTree.cpp:2324-2328`：`refresh_view` 统一走 `parts_updater.updateFromKeeper(true)` 并计 `SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus`。
   - `StorageSharedMergeTree.cpp:2338-2341, 2639-2656`：FINAL 无 PARTITION 改按刷新后虚拟视图枚举分区，过滤 `isPatchPartitionId`，并通过公共 helper `countVirtualPartRecords` 排除意图、删除范围及被未收尾删除范围覆盖的记录；`getMaxPartsCountAndSizeForPartition` 复用同一 helper，无逻辑重复。
   - `StorageSharedMergeTree.cpp:2445-2474`：`busy()` 检查本机 `getClaimedAndRunningMerges() > 0` 或目标分区（无 PARTITION 时所有非 patch 分区）内任一副本的合并意图，循环中按 1s 节流 `pullVirtualParts()` 且检查停机（含 `shutdown_prepared_called`）和查询时限。
4. **第二十二节 22.3（第 14 条执行期中止重选与 `StructureChanged`）**：**放行**
   - `StorageSharedMergeTree.cpp:2424-2439`：取消 `aborted_merges` 10 次硬上限，仅由 `deadline_ms`（`lock_acquire_timeout`）、查询时限和停机兜底；`StructureChanged` 时触发 `parts_updater.trigger()` 并借随后的 `do...while` 至少等待 200ms 让后台更新器生效，不会忙等空转。
5. **第二十二节 22.4（第 21 条 `merge_worker.triggerFast()`）**：**放行**
   - `SharedMergeTreeAlterMutations.cpp:356`（`mutate`）和 `:640`（`alter`）提交变更后均补上 `merge_worker.triggerFast()`，方式 B 及时唤醒。
6. **第二十二节 22.5（第 3 条 `CHECK TABLE` 刷新与组件名）**：**放行**
   - `StorageSharedMergeTree.cpp:2539-2544`：入口补 `Coordination::setCurrentComponent("StorageSharedMergeTree::getCheckTaskList")`，非只读时先 `parts_updater.updateFromKeeper(true)`，只读时保持不访问 Keeper。
7. **第二十二节 22.6（第 19 条多副本登记）**：**放行**（维持登记为后续项，本次无改动）。

---

## 二、官方痕迹可接续性

- 本轮改动未修改任何官方文件，全部在自建 `SharedMergeTree/` 与 `StorageSharedMergeTree.cpp` 中完成。
- `SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus`、`storage_shared_merge_tree_mutate_pause_before_wait`、`Coordination::setCurrentComponent` 等官方事件、故障点与组件守卫接入均准确无自造。

---

## 三、照搬 RMT / MergeTree 与 SMT 逻辑契合度

- 第二十二节的 6 项改动已较好消除此前的 RMT 照搬失配（撤 13a、按 Keeper 意图等待而非只看本机队列、用刷新后虚拟视图列分区、执行期中止重选取消 10 次硬上限、方式 B 补 `triggerFast`、`CHECK TABLE` 前同步 Keeper 视图）。
- 唯一残留的照搬失配即 **M1**：把 `StorageMergeTree::alter` 的“选一次最后一个版本号”（依赖单机全表单调 `mutation_version`）直接照搬成 SMT 的“选一次最后一个 znode”（SMT 是按分区独立 `block_numbers`、单 znode 等待），改用上界截止号 `wait_cutoff` 即可对齐 SMT 语义。

---

## 四、建议（非阻塞）

- **S1**：按 M1 改为 `wait_cutoff` 后，建议在多分区场景补测一条最小回归（`p0` 上慢 `UPDATE` + `p1` 上快 `UPDATE` 后立即 `RENAME COLUMN`，确认 `p0` 数据不丢）以及一条 `01415` 重复回归，验证两者同时成立。
