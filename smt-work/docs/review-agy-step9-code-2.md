# 第 9 步（轻量更新 / 补丁分片）第 2 轮代码审查

**结论：不放行**

本轮按第 1 轮两家意见完成了大部分修复（方式 B `MergeAssignment.patch_parts` 闭环、谓词双向读、清理无用补丁的硬件错处理、`VirtualParts::Snapshot` 携带 `alter_partition_version`、`PartRecord.metadata_version` 与 `PartLog` 补齐、官方文件零改动、`step9` 扩充至 32 项）。但逐行核对当前工作树代码后，发现 **7 处必须改的逻辑/并发缺陷**（包含 1 处报告称已做但代码实际未落地、以及本轮修改新引入的因果顺序与锁泄漏 bug）。

---

## 一、逻辑漏洞、边界与并发

### 必须改

#### M1. 报告与代码不符：`DETACH / MOVE / REPLACE` 仍未在提交 multi 中加补丁检查，且继续吞硬件错、重复调用
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:464-495, 718-719, 862, 1125, 1254`
- **现象**：报告第六节第 8 项写“DETACH/MOVE/REPLACE 的最终 multi 加 `parts` 根版本和 `parts/<orig>` stat Check（同一切点），非 ZNONODE 硬件错不再静默跳过”，但代码实际未改：
  1. `assertNoPatchesForSources()`（`:464-495`）仍返回 `void`，`:480-481` 依然对 `tryGetChildren(...) != ZOK` 直接 `continue`（非 `ZNONODE` 硬件错静默跳过，会把带未应用补丁的分区误放行）。
  2. `dropPartitionById`（`:718-719`）、`dropPart`（`:862`）、`replacePartitionFromById`（`:1125`）、`movePartitionToTable`（`:1254`）的提交 `ops` 里均未加入 `Check(parts)` 和 `Check(parts/<orig>)`。由于并发 `UPDATE` 不改 `alter_partition_version`，在 `assertNoPatchesForSources` 之后、`commitCommand` 之前发布的补丁仍会绕过检查，把未打补丁的旧基分片 DETACH/MOVE/REPLACE 出去。
  3. `dropPartitionById`（`:718-719`）仍残留两行完全相同的重复调用。
- **改法**：在 `assertNoPatchesForSources` 同一切点读取 `parts` 根与 `parts/<orig>` 的 `stat`（非 `ZNONODE` 错误直接抛异常），将两项 Check 返回并加入 DETACH/MOVE/REPLACE 的最终 `ops`（冲突触发 `ZBADVERSION` 重试再重查）；删除 `:718` 重复行。

#### M2. `updateLightweight()` 与 `retryLightweightUpdateOnce()` 把后读的 `alter_partition_version` 贴在旧视图上，且首次路径比较了未初始化的 `0`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:201-215, 224-258`
- **现象**：
  1. `:201-203` 判断 `applied_alter_partition_version.load() < holder.alter_partition_version` 时，**`holder.alter_partition_version` 尚未读取，仍是默认值 `0`**。当 `update_sequential_consistency = 0` 时，该条件恒假，完全跳过 `parts_updater.updateFromKeeper(true)`。
  2. `:208-215` 在 `updateFromKeeper(true)` **之后**才去 Keeper 读最新的 `alter_partition_version` 写入 `holder.alter_partition_version`，与因果保护完全相反：若跳过了同步，或同步列完 `parts` 之后、`:210` 读版本之前恰好提交了 `DETACH / REPLACE`，就会把**命令之后的新版本 `V_new`** 贴到**命令之前的旧视图**上，发布时 `Check(alter_partition_version, V_new)` 误通过，补丁发到已分离分区。
  3. `retryLightweightUpdateOnce()`（`:228-235, 238-243`）同样在 `updateFromKeeper(true)` 之后才读 `alter_partition_version`；且重拿块号后**没有刷新 `holder.orig_parts_czxids`**（保留首轮旧 map，新分区缺实例 Check、重建分区用旧 czxid），也去掉了原分区/原分片消失的判定（并发 `DETACH PARTITION` 清空分区后重试会默默算出 0 行并返回成功）。
- **改法**：
  - 改为先读 Keeper 目标版本 `V_target`：当 `update_sequential_consistency = 1` 时无条件 `updateFromKeeper(true)`，否则循环同步直到 `applied_alter_partition_version.load() >= V_target`；随后**把本机视图实际应用到的 `applied_alter_partition_version.load()`**（它在 `VirtualParts::Snapshot` 中早于列 `parts` 读取）赋给 `holder.alter_partition_version`（`retryLightweightUpdateOnce` 同理）。
  - `retryLightweightUpdateOnce` 重拿块号后清空并重填 `holder.orig_parts_czxids`，并校验首轮涉及的源分区是否仍存在可更新基分片，若已全部消失则返回 `false` 报 `ABORTED`。

#### M3. 补丁互并仍可吃掉“在途普通合并正在引用的补丁”以及“被删除范围覆盖的补丁”
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:133-170`
- **现象**：`:148-158` 用 `std::erase_if(patch_infos, ...)` 过滤了 `referenced` 和被 `drop_ranges` 覆盖的补丁，但这**只影响 `patches_by_partition`**（普通分片合并挑补丁的 `getPatchesToApplyOnMerge`）。
  - 对于**补丁分片之间的互并**，`SharedMergeTreePartsCollector` 调用 `predicate->canUsePart(part)` -> `DistributedMergePredicate::canUsePartInMerges()`（`:167-170`），该函数根本不查 `patches_by_partition`、`referenced` 或原分区的 `drop_ranges`。
  - 后果：(1) 被在途普通合并引用的补丁仍会被选入补丁互并，合并后被移进 `outdated_parts`；(2) 被原分区 `drop_range` 覆盖的旧补丁仍能和范围之后的新补丁合并成一个跨删除范围的补丁。
  - 同时，从 `patches_by_partition` 里剔除 `referenced` 本身也是反向的：补丁分片只读不可变，多个并发普通合并可以安全共享同一个补丁；`referenced` 应当只禁止它作为**补丁互并的源分片**被合并/删除。
- **改法**：在 `SharedMergeTreeMergePredicate` 中保存 `referenced_patches` 与原分区 `drop_ranges`；在 `canUsePart(part)`（`:167-170`）中，若 `part->info.isPatch()` 且命中 `referenced_patches` 或 `data_version <= orig_drop_range.max_block`，返回 `std::unexpected(...)` 拒绝参与合并；`patches_by_partition` 仅过滤被 `drop_ranges` 覆盖的补丁。

#### M4. `ReduceBlockingPartsTask::clearCoveredPatches()` 把 `intention-<patch>` 当普通分片删除，不解锁源补丁且把 `"intention-..."` 写入 `outdated_parts`
- **位置**：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:203-236`
- **现象**：`:205` 判断了 `const bool intention = MergeMutateIntention::isIntention(name);`，但 `:222-235` 对 `intention == true` 未作分支处理：
  1. 把 `.name = "intention-patch-..."` 写入 `OutdatedPartsBatch`（`:226`），导致 `PartsKiller` 尝试删除不存在的 `intention-patch-...` 目录；
  2. 直接删掉意图节点而不遵循意图/来源锁协议清理其源补丁上的 `locked_by`（残留永久锁）；
  3. 删完意图后未置 `blocked = true` 等待下一轮确认底层补丁记录全部清空。
- **改法**：遇到 `intention == true` 时走与主分区 `reduceRange` 相同的意图清理协议（解析 `MergeMutateIntention`，同一 multi 内核意图实例、清源补丁 `locked_by`、删意图，**不写 `OutdatedPartsBatch`**，并置 `blocked = true` 让下一轮重读后再删范围）。

#### M5. `truncate()` 跳过 `patch-` 分区时未释放其临时块号锁，随后又 `assumeUnlocked()` 导致永久锁泄漏
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:775-814`
- **现象**：`:775-776` 的 `EphemeralLocksInAllPartitions all_locks` 在每个分区（包括 `block_numbers/patch-…`）都建了临时锁 `block-N`。`:786-787` 对 `isPatchPartitionId(lock.partition_id)` 在 `removeLock(ops, lock_ref)` **之前** `continue`，未在 multi 中删除该锁；提交成功后 `:813` 又调 `all_locks.assumeUnlocked()` 禁止析构器释放。
- **后果**：只要表存在补丁分区，每次 `TRUNCATE TABLE` 都会在 `block_numbers/patch-…` 永久泄漏一个临时 `block-N` 直到会话过期，同时卡死空补丁分区清理和跨越该块号的补丁互并。
- **改法**：将 `if (isPatchPartitionId(lock.partition_id)) continue;` 移到 `statLock` + `check.locks.push_back` + `removeLock(ops, lock_ref)` **之后**（紧接 `:791` 的 `if (lock.number == 0) continue;`）。

#### M6. 方式 A 变更未校验“已提交未加载的补丁”，仍会永久丢失补丁
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:479-541, 588-615`
- **现象**：
  1. 本轮新增的“校验 `(current_data_version, mutation_version)` 内已提交补丁已本地 Active”只写在方式 B 专属的 `claimAssigned()`（`:588-615`）；方式 A 走 `selectAndClaimMutations()` -> `claim()`（`:521-541`），完全跳过该检查。副本 1 提交完补丁释放 `Op::Update` 锁后、副本 2 尚未拉取该补丁时，方式 A 下副本 2 仍会直接执行更高版本的变更并永久跳过该补丁。
  2. `:595, 599` 直接调 `zookeeper->getChildren(...)` 而不是 `tryGetChildren(...)`，若补丁分区刚被后台清空会直接抛 `ZNONODE`。
- **改法**：把该检查（改用 `tryGetChildren`，仅忽略 `ZNONODE`、其余错误抛出）统一放进 `claim()` 的 `mutation.has_value()` 路径，同时保护方式 A 和方式 B。

#### M7. `SharedMergeTreeSinkPatch::onFinish()` 的 4 处边界与异常路径缺陷
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:132-157, 242-289, 305-320, 342-343`
- **现象**：
  1. **首次建补丁目录 `noteLocalCommit` 仍传 `czxid = 0`（`:133, :138, :268, :309`）**：目录首次创建前 `exists()` 返回 `false`，`patch_partition_stat.czxid` 为 `0`，提交成功后未重读新建目录的 `czxid` 就直接传给了 `noteLocalCommit`。
  2. **`ZNODEEXISTS` 重试在多分区首次建目录时误跳过未建分区（`:242-259`）**：`:252` 调 `holder.zookeeper->exists(...)` 未检查返回值，无条件把所有 `!p.patch_partition_exists` 都改成 `true`（`:254`）再 `build_ops(false)`。若本次 `UPDATE` 跨 2 个新建补丁分区 A、B，并发只建了 A 而 B 仍不存在，重试必报 `ZNONODE`。应仅在 `exists()` 返回 `true` 时才置 `patch_partition_exists = true`，并让 `build_ops` 始终按 `!p.patch_partition_exists` 生成 `Create`。
  3. **已提交分支 `loadSharedPartFromKeeper` 抛错在解锁标记之前，且把已成功的提交报成失败（`:275-289, :305-320`）**：`:275-285` 若第 1 个补丁加载抛异常，会跳过 `:287-289` 的 `markUpdateBlockNumbersUnlocked` / `assumeUnlocked` 与后续补丁加载，并向客户端抛出异常让调用方误以为 `UPDATE` 未提交（`:313` 的硬件错已提交分支亦无异常保护）。此外 `:149-156` 的 `catch` 对**尚未 `commitTransaction()` 的分片**也调了 `removeSharedRecursive(false)`，应仅清理已 `commitTransaction()` 的 `published` 分片，未提交分片交给 `temp_part` 析构走 `undoTransaction()`。
  4. **`:342` 无条件调用 `zkutil::getFailedOpIndex(code, responses)`**：官方 `src/Common/ZooKeeper/ZooKeeper.cpp:2009-2024` 在 `responses.empty()` 时会直接抛 `LOGICAL_ERROR`；需先判断 `!responses.empty()` 再调用。

---

### 建议

1. **S1. `step9_test.sh` 第 11 节并未真正测到方式 B 的 `apply_patches_on_merge`**
   - **位置**：`test/step9-lwu/step9_test.sh:101-108`、`src/Storages/StorageSharedMergeTree.cpp:1767, 1781`
   - `StorageSharedMergeTree::optimize()` 直接调用本地 `merge_selecting_task.selectAndClaimForOptimize()`（走方式 A），不经过 `MergeCoordinator::selectMerges()` -> `MergeAssignment.patch_parts` -> `claimAssigned()`。建议第 11 节去掉 `OPTIMIZE FINAL`，通过多批写入触发协调者后台合并并核对日志/结果。
2. **S2. 用最终二进制跑全量回归**
   - 本轮全量 2–9 步使用的是加 `PartLog`/`read-your-writes` 之前的二进制；修完 M1–M7（涉及分区命令、合并选择、阻塞清理、补丁提交）后，请用最终二进制重跑第 2–9 步 + fix1 全量。
3. **S3. 补充回归测试覆盖本轮缺陷**
   - 建议补：(a) `update_sequential_consistency = 0` 下并发 `DETACH`；(b) 在途合并引用补丁时补丁互并不吃掉该补丁；(c) `TRUNCATE` 后核查 `block_numbers/patch-…` 无残留临时锁且空补丁分区可清理；(d) 跨多分区首次并发建补丁目录。

---

## 二、官方做法接续 vs 自造

1. **官方文件零改动与既有接口复用良好**：继续保持官方文件零修改；本轮补齐的 `setPartitionIdToMaxBlock`（对齐 `src/Storages/StorageReplicatedMergeTree.cpp:8773-8778`）、`PartLog::addNewPart`（对齐 `src/Storages/MergeTree/ReplicatedMergeTreeSinkPatch.cpp`）、`MergeTreeData::throwLightweightUpdateIfNeeded` 均直接接续官方机制，未另造轮子。
2. **`FORGET` 后旧 `UPDATE` 无法确定性构造的理由合理**：`UPDATE` 持有的 `Op::Update` 临时锁在 Keeper 侧挡住了 `FORGET` 删除分区，因此常规并发下确实无法确定性构造，依靠 `block_numbers/<orig>` 与 `parts/<orig>` 的实例 Checkstat 做纵深防御合理（需配合 M2 修复重试时刷新 `orig_parts_czxids`）。
3. **轻微细节（非必须改）**：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:126` 分配补丁分区块号时写入 `CommittingBlock::Op::Unknown`；写补丁分片在补丁分区本身属于新分片写入，使用官方 `CommittingBlock::Op::NewPart` 语义更清晰。
