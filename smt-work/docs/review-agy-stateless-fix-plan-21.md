# SMT Stateless 修复计划审查：第 21 条（03526）

- 审查对象：`docs/2026-12-19-stateless-fix-plan.md` 末尾“第 21 条：普通变更后改名嵌套子列读出默认值（03526）”（`:934-1023`）
- 对照代码：`/home/ham/work-clickhouse-smt/ClickHouse-official`（只读，未改代码）
- **总体结论：必须改**（根因定位精准、实测证据扎实、选择照 `StorageMergeTree::alter` 等待的方向正确；但当前计划在 SMT 异步结构生效与锁模型下存在 **3 处必须改的逻辑/死锁漏洞**，补齐后即可放行实现）

---

## 一、逻辑漏洞与边界（3 处必须改）

### M1（必须改）：持 `table_lock_holder`（`lockForAlter`）调用 `waitForMutation` 会与 `applyStructureVersion` 死锁，且等待后 `future_metadata` 会过期

- **位置**：`SharedMergeTreeAlterMutations.cpp:373, 382-390, 427-516, 577`、`SharedMergeTreeMutations.cpp:958`、`SharedMergeTreeMergeMutateTask.cpp:229`、`InterpreterAlterQuery.cpp:430-439`
- **漏洞分析**：
  1. **真实死锁**：普通 `StorageMergeTree` 没有异步 `applyStructureVersion()`，前一个 ALTER 在释放 `lockForAlter` 前已同步更新本机内存结构；但 **SMT 不一样**。若前一个未完成变更是带数据的 ALTER（如 `ALTER TABLE t MODIFY COLUMN a String SETTINGS alter_sync=0`，写 Keeper `v1` + 变更 `0000000000` 后立刻返回，本副本尚在 `v0`；或多副本中他副本刚写了 `v1` ALTER），紧接着本副本执行 `ALTER TABLE t RENAME COLUMN b TO c`：
     - `RENAME` 带着 `InterpreterAlterQuery` 持有的 `table_lock_holder`（`lockForAlter`）进入 `waitForMutation("0000000000")`；
     - 变更 `0000000000`（`alter_version = 1`）要求本副本达到 `v1` 才能执行（`SharedMergeTreeMergeMutateTask.cpp:229`）；
     - 后台 `PartsUpdater` 调 `applyStructureVersion()`（`SharedMergeTreeMutations.cpp:958`）申请 `lockForAlter` 被 `RENAME` 阻塞，形成 **锁闭环死锁**（后台每 120s 超时重试、`RENAME` 永不返回）。
  2. **过期 `future_metadata`**：即便没有死锁，等待期间若有并发 ALTER 推进了本机结构版本，在 `while (true)` 之前算好的 `future_metadata`（`:382-390`）以及 `InterpreterAlterQuery.cpp:437` 按旧结构 `prepare` 过的 `commands` 都已过期，不能继续拿去写 Keeper。
- **必须改法**：
  1. 等待前先读 Keeper `metadata` stat 版本（`zookeeper->exists(table_path / "metadata", &stat)`），若已不等于 `current_metadata->getMetadataVersion()`，直接抛 `CANNOT_ASSIGN_ALTER`（与 `:544` 一致），不必白等；
  2. 进入 `waitForMutation(...)` 前**必须先 `table_lock_holder.unlock()`**（与 `:577` 同样原则）；等待返回后重新 `table_lock_holder = lockForAlter(query_settings[Setting::lock_acquire_timeout])` 并 `assertWritableForAlter()`；
  3. 重取本机版本，若已不等于进入 `alter()` 时的 `initial_metadata_version`，抛 `CANNOT_ASSIGN_ALTER` 请调用方重试（杜绝沿用过期 `future_metadata` 与 `prepare` 状态）；版本未变（如前序为普通 `UPDATE`/`DELETE`）则 `continue` 进入下一轮检查并提交。

---

### M2（必须改）：等待放在 `if (have_mutation)` 内且在 `:470-483`（混合 ALTER 本地设置/注释）之后，造成两处漏洞

- **位置**：`SharedMergeTreeAlterMutations.cpp:467-516, 541-549`、`StorageMergeTree.cpp:547-588`
- **漏洞分析**：
  1. **漏掉全部纯结构 ALTER 的 `else` 分支**：计划 `:1000-1003` 把等待写在 `if (have_mutation)` 里（`:495`）。而纯结构 ALTER（`ADD COLUMN`、`ADD INDEX`、`MODIFY DEFAULT`、`MODIFY ORDER BY` 等）`have_mutation == false`，会直接跳过 `else` 分支的 `getLastUnfinished(true)`，无法像官方 `StorageMergeTree.cpp:566-587` 那样等待前面未完成的改名屏障变更。同时，纯结构 ALTER 的 multi 目前不检查 `mutations` 版本，多副本并发 `RENAME` + `ADD COLUMN` 时仍可能漏等。
  2. **等待失败/取消时本地设置与注释已提前落盘**：计划把等待放在 `:499`，位于第 5 条混合 ALTER 本地生效代码（`:470-483`）**之后**。若混合 `ALTER TABLE t MODIFY SETTING ..., RENAME COLUMN ...` 在等待前序变更时因 `UNFINISHED` 失败或被 `KILL QUERY` 取消，本地设置与注释已被 `changeSettings` / `alterTable` 提前改写持久化。
- **必须改法**：
  1. 先计算 `mutation_commands` 与 `have_mutation`，将 **`readMutationsVersion` + `mutations.update(zookeeper, {})` + 屏障等待** 整体移到 `if (have_mutation)` **之外**、且在 `:470-483`（本地设置/注释生效）**之前**；同时仍保持在 `checkDropOrRenameCommandDoesntAffectInProgressMutations`（`:433-435`）**之后**，确保 `03541`（`STOP MERGES` → `UPDATE b` → `RENAME b TO c`）仍立刻报 `BAD_ARGUMENTS` 不卡等。
  2. 仅在确认无须等待后，再执行 `:470-483`、分配块号并拼 multi：`have_mutation == true` 照旧加 `Set(mutations, "", mutations_version)`；**`have_mutation == false` 加 1 行 `Check(mutations, mutations_version)`**——多副本并发新建了变更时，`tryMulti` 返回 `ZBADVERSION` 且 `results[0]->error == ZOK`，现有 `:541-548` 自动 `continue` 重进等待，两侧完全对称无竞态。

---

### M3（必须改）：`waitForMutation(..., wait_for_another_mutation = true)` 的三处边界细节

- **位置**：`SharedMergeTreeMutations.cpp:653-695`
- **具体问题与改法**：
  1. **跳过 `mutate()` 专用故障点（`:665`）**：`wait_for_another_mutation == true` 时不应触发 `FailPoints::storage_shared_merge_tree_mutate_pause_before_wait`，避免误暂停 `alter()` 的前序等待。
  2. **先判 `is_done` 再判 `latest_fail_reason`，且 KILL 时直接返回（`:678-688`）**：当前代码先查 `!status.latest_fail_reason.empty()` 再查 `status.is_done`。因为 `latest_fail_reason` 仅存在本副本内存且成功后不清空，若前序变更曾在本副本偶发失败一次、随后重试或由他副本完成，`status.is_done` 已为真时仍会误抛 `UNFINISHED`。应调整为：**先 `if (status.is_done) { ... break; }`**；再处理 `status.entry->is_killed`（`wait_for_another_mutation` 为真时直接 `return;`，不抛错也无需额外 `updateFromKeeper`）；最后再判 `!status.latest_fail_reason.empty()` 抛 `UNFINISHED`。
  3. **`checkWaitInterrupted` 补判 `shutdown_prepared_called`（`:655`）**：若 `STOP MERGES` 下 `RENAME` 正在 `waitForMutation` 中等待，并发 `DETACH TABLE` 会先调 `flushAndPrepareForShutdown()` 置 `shutdown_prepared_called = true` 再等排他锁（被 `RENAME` 的查询读锁挡住）。`checkWaitInterrupted` 补上 `storage.shutdown_prepared_called` 即可避免 `DETACH` 挂住。

---

## 二、其余边界核查（已成立）

- **跨分区乱序完成**：虽然 `getLastUnfinished(false)` 只取最后一个未完成变更，但等完后循环 `continue` 重扫 `mutations`，若较早分区上的变更仍未完成会继续等它，直至全部前序变更完成或被 KILL，无漏等。
- **多副本并发 `UPDATE` 与 `RENAME`**：
  - `UPDATE` 先提交 → `RENAME` 的 `Set(mutations, "", mutations_version)` 遇 `ZBADVERSION` 重试并等待 `UPDATE`；
  - `RENAME` 先提交 → `UPDATE` 重试拿到更大块号 `B2 > B1`，而 `getExpectedMutationVersion`（`SharedMergeTreeMutations.cpp:418-424`）把 `RENAME` 当屏障，分片必先做 `B1`（`RENAME`）再做 `B2`（`UPDATE`），无丢数据窗口。
- **`03541` 关系**：`checkDropOrRenameCommandDoesntAffectInProgressMutations` 保持在等待之前，同列冲突直接报 `BAD_ARGUMENTS`，不被 `STOP MERGES` 卡住。

---

## 三、官方依据与自造评估

1. **根因与官方实测**：根因分析完全成立，且通过强制顺序在官方 RMT 上复现了普通列（`c → cc` 丢成 0）和嵌套列双丢数据，直接证明 `03526` 不是 SMT 独有缺陷而是 RMT 缺失屏障等待仅凭调度快 15ms 碰巧通过。
2. **推荐改法（照 `StorageMergeTree::alter` 等待）vs 备选（改 `MutateTask`）**：
   - **明确支持推荐改法**。`StorageMergeTree.cpp:547-588` 是官方 ClickHouse 现成的屏障等待机制（复用 `MutationCommand::isBarrierCommand` 与 `waitForMutation(..., /*from_another_mutation=*/ true)` 语义），属于直接接续官方同类引擎做法，且零官方文件改动、不波及普通 MergeTree/RMT。
   - 备选改 `MutateTask.cpp` 共用代码缺乏官方依据且影响面过大，不推荐。
3. **建议补充登记（非阻塞）**：在计划中标明一处行为取舍——在 `SYSTEM STOP MERGES` 下先发异步 `UPDATE a` 再发 `RENAME b TO c`（不同列、带 `alter_sync=0`）时，SMT 与普通 `MergeTree` 一致会阻塞 `RENAME` 直到开启合并（可被 `KILL QUERY`/超时/`DETACH` 打断），不再像有丢数据竞态的 RMT 那样立即放行。另建议验证用例补一条“本机 `MODIFY COLUMN (alter_sync=0)` 后紧接 `RENAME COLUMN`”和一条“等待中 `DETACH TABLE`”，专门覆盖 M1 与 M3.3。
