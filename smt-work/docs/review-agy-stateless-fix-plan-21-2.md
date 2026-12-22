# SMT Stateless 修复计划审查：第 21 条（第 2 轮）

- 审查对象：`docs/2026-12-19-stateless-fix-plan.md` 第 21 条第 5–7 节（`:989-1072`，按第 1 轮 M1–M3 修订）
- 审查范围：增量核查 M1–M3 是否收口、有无引入新漏洞（只读，未改代码）
- **总体结论：放行**（无新的必须改项，可按修订后的计划进入实现）

---

## 一、逻辑漏洞与边界复核（M1–M3 逐条收口）

| 项 | 第 1 轮问题 | 本轮修订核查 | 结论 |
|---|---|---|---|
| **M1** | 持 `table_lock_holder`（`lockForAlter`）等待会与 `applyStructureVersion` 死锁；等待后 `future_metadata` 与 `commands.prepare` 会过期 | 第 5 节第 3 点第 4 小步（`:1011-1018`）已闭环：<br>1. 等前先核 Keeper `metadata` 版本，不等直接抛 `CANNOT_ASSIGN_ALTER` 不白等；<br>2. 等前 `table_lock_holder.unlock()`，等完重取 `lockForAlter` 并调 `assertWritableForAlter()`（等待中途抛错时已解锁，与 `:577` 原路径的异常析构合同一致）；<br>3. 重取本机版本若已变则抛 `CANNOT_ASSIGN_ALTER` 令调用方重试，未变再 `continue`。 | **放行** |
| **M2** | 等待在 `if (have_mutation)` 内漏掉纯结构 ALTER 的 `else` 分支且无 `mutations` 版本保护；等待在 `:466-483` 之后导致失败/取消时本地设置与注释已落盘 | 第 5 节第 3 点第 1–5 小步（`:1008-1022`）已闭环：<br>1. `readMutationsVersion` 挪至循环开头 `mutations.update` 之前，`checkDropOrRenameCommandDoesntAffectInProgressMutations` 仍留在等待之前（保 `03541` 立刻报 `BAD_ARGUMENTS`）；<br>2. `commands.getMutationCommands` 提前，等待挪到 `if (have_mutation)` 之外且在 `:466-483` 之前；<br>3. `!have_mutation` 分支的 multi 补 `Check(mutations, mutations_version)`：遇并发 `ZBADVERSION` 时 `results[0]` 为 `ZOK` 自动走 `:541-548` 重试，且不破坏 `:566-573` 的硬件错误结果判定。 | **放行** |
| **M3** | `waitForMutation(..., wait_for_another_mutation=true)` 误触发 `:665` 暂停故障点、先查 `latest_fail_reason` 误伤已完成变更、`checkWaitInterrupted` 漏 `shutdown_prepared_called` | 第 5 节第 2 点（`:999-1005`）已闭环：<br>1. `wait_for_another_mutation == true` 跳过 `:665` 暂停点；<br>2. 改为先 `is_done`、再 `is_killed`（参数为真时直接 `return`）、最后 `latest_fail_reason`；<br>3. `checkWaitInterrupted` 补判 `storage.shutdown_prepared_called`，`DETACH TABLE` 不挂住。 | **放行** |

---

## 二、官方依据与自造评估

- 改法继续严格接续官方 `StorageMergeTree.cpp:547-588` 与 `StorageMergeTree::waitForMutation` 的屏障等待语义，仅改 3 个 SMT 文件约 60 行，零官方文件改动，无自造替代机制。
- “注意”小节（`:1024-1030`）已诚实说明停合并下的两种阻塞边界，并补查了官方测试 `02555`、`04660` 的 `no-shared-merge-tree` 旁证；第 6 节验证覆盖了 M1、M2（纯结构 `ADD COLUMN`）、M3（`KILL QUERY` / 超时 / `DETACH`）和多副本场景。

---

## 三、实现阶段小提醒（不阻塞放行）

- **1 行防御**：判断 `is_barrier` 时照 `StorageMergeTree.cpp:547` 写 `!mutation_commands.empty() && mutation_commands.containBarrierCommand()`（与计划第 5 节第 1 点语义一致），并在 `while (true)` 入口 `:429` 顺手一并判 `shutdown_prepared_called`。
- 另注：第 6 节第 9 点列出的 `01168` 属事务类（第六节已定 SMT 不支持事务），验证 `storage_shared_merge_tree_mutate_pause_before_wait` 行为时注意区分。
