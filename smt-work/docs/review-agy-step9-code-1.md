# 第 9 步（轻量更新 / 补丁分片）代码外审（第 1 轮，AGY）

- 审查基线：`ClickHouse-official` 分支 `smt-official`（基于 `418eaffc3` 的未提交改动；3 个新文件 + 16 个修改文件；无官方文件改动）
- 对照材料：`docs/2026-12-18-step9-lwu-report.md`、`docs/review-{agy,openai}-step9-plan-1.md`、`docs/2026-12-16-smt-core-official-design.md`（5.9 节）、`test/step9-lwu/step9_test.sh`
- 结论：**不放行**

本轮检出 **8 处必须改（M1–M8）**，涵盖方式 B `apply_patches_on_merge` 与意图接管完全失效（M1）、`updateLightweight` 漏设 `PartitionIdToMaxBlock` 及 `update_sequential_consistency` 漏同步本机视图（M2）、补丁发布 multi 跨会话/盘层目录永久泄漏/竞态误判（M3）、合并谓词漏读原分区致补丁互并跨数据版本且未过滤被引用补丁（M4）、原分区删除范围唯一可见边界在 `PartsUpdater` 与收尾未闭环致旧补丁复活（M5）、`DETACH PART` 漏检未应用补丁与 `TRUNCATE` 污染补丁分区及跨表命令缺切点校验（M6）、无用补丁清理吞硬件错与执行变更前未等在途 `Op::Update` 致补丁丢失（M7）、`applied_alter_partition_version` 数据竞争与版本错配（M8）。

---

## 一、代码逻辑漏洞、边界与并发

### 必须改

#### M1 [方式 B `apply_patches_on_merge` 与接管意图完全失效] `MergeCoordinator` 未填 `patch_parts`，且 `claimAssigned`/`takeOverIntentions` 在 `assign()` 之后才填 `patch_parts` 导致结果名必然不匹配
- **位置**：`src/Storages/SharedMergeTree/MergeCoordinator.cpp:574-585`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:547-554, 771-780`
- **问题**：
  1. `MergeCoordinator.cpp` **根本未改动**：`selectMerges()` 在 `:574-580` 构造 `MergeAssignment` 时未拷贝 `future_part->patch_parts`，方式 B 发给 worker 的 `assignment.patch_parts` 恒为空。
  2. `claimAssigned()`（`:547-554`）和 `takeOverIntentions()`（`:771-780`）均先调用 `future_part->assign(std::move(parts), {}, nullptr)`（传空 `patch_parts`），再 `future_part->patch_parts.push_back(patch)`。但 `FutureMergedMutatedPart::assign()`（`src/Storages/MergeTree/FutureMergedMutatedPart.cpp:66-77`）正是在 `assign()` 内依据 `patch_parts` 计算 `part_info.mutation = max_patch_version` 和 `future_part->name`；后追加导致 `future_part->name` 不带补丁版本后缀，紧接的 `future_part->name != assignment.result_name`（`:553` / `:779`）**必然失败**。
  3. 若某个 `patch_name` 尚未加载到本副本内存，当前 `if (auto patch = ...)` 静默跳过而不是拒绝认领并触发 `parts_updater`，会漏应用补丁。
  4. 报告第五节称“方式 B 由 step9 表默认 coordinated 下同一条路径走协调者”不实：`test/step9-lwu/step9_test.sh` 全部 10 节均传入 `$WAYA`（`shared_merge_tree_enable_coordinated_merges = 0`），完全未跑方式 B。
- **改法**：`MergeCoordinator::selectMerges()` 将 `future_part->patch_parts` 填入 `merge.patch_parts`；`claimAssigned()` 和 `takeOverIntentions()` 先收集齐全部活跃 `patch_parts`（任一缺失即放弃并触发 `parts_updater`），再一起传给 `future_part->assign(std::move(parts), std::move(patch_parts), nullptr)`。

#### M2 [数据损坏 / 违反顺序一致性] `updateLightweight()` 漏设 `PartitionIdToMaxBlock`、漏同步 `update_sequential_consistency` 本机视图，且 `retryLightweightUpdateOnce()` 未核具体来源分片
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:172-214, 216-252`
- **问题**：
  1. **漏设 `PartitionIdToMaxBlock` 与 `max_parallel_replicas = 1`**（对比官方 `src/Storages/StorageReplicatedMergeTree.cpp:8773-8778`）：`updateLightweight()` 和 `retryLightweightUpdateOnce()` 均未调用 `context_copy->setPartitionIdToMaxBlock(getStorageID().uuid, ...)`。`MergeTreeData::updateLightweightImpl` 会把块号 `> N` 的后写入行也读进来并打上版本号 `N` 的补丁，直接违背设计 5.9 第 3 条与官方测试 `03100_lwu_13_block_number.sh`。
  2. **`update_sequential_consistency = 1` 漏掉本副本分片同步**：`:180-181` 等完 Keeper 中 `< N` 的非 `Update` 锁后，`:200` 仅当 `applied_alter_partition_version < holder.alter_partition_version` 时才调 `parts_updater.updateFromKeeper(true)`。但普通 `INSERT` **不改 `alter_partition_version`**！副本 1 刚提交写入并释放锁，副本 2 立刻执行 `UPDATE` 时 `applied == V`，跳过 `updateFromKeeper(true)`，导致刚写入的新分片未进入本地集合、整片漏更新（官方 `StorageReplicatedMergeTree.cpp:8753` 每次都无条件同步本地队列）。
  3. **`:200-206` 存在版本覆盖竞态**：`updateFromKeeper(true)` 之后 `:204-205` 直接重读最新 `alter_partition_version` 覆盖 `holder.alter_partition_version`，未再核对 `applied_alter_partition_version >= 新 V`，若 `updateFromKeeper(true)` 读 `parts` 后紧接着发生 `DETACH`，会把新 `V'` 盖章给不含该 `DETACH` 的旧快照。应循环直到 `applied >= V` 或直接取 `applied_alter_partition_version` 作为 `Check` 的目标版本。
  4. **`retryLightweightUpdateOnce()`（`:216-252`）存在 4 处缺陷**：
     - `:231-235` 只检查每个分区是否仍有任意活跃分片（`empty()`），未核对原 UPDATE 命中的来源分片是否被 `DETACH PART` 移走；
     - 重拿块号在读 `alter_partition_version`（`:223`）之后，且未重走 `waitForCommittingOpsToFinish` 与 `setPartitionIdToMaxBlock`；
     - `:247` 硬编码 `allow_retry = false`，与 `SharedMergeTreeSinkPatch.cpp:223` 的 `version_retries >= 3` 矛盾（实际最多只重试 1 次）；
     - `:221` 改用 `storage.getZooKeeper()` 而非持有 `PatchPartsLock` 的 `holder.zookeeper`。

#### M3 [补丁发布 multi 多处严重缺陷] 跨会话丢锁、盘层已提交目录 `undoTransaction()` 永久泄漏、并发 `async` 误冲突、未 Check 原分区实例
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:100-230`
- **问题**：
  1. **未与 `PatchPartsLock` 共用同一会话**：`:112, 120, 175` 均调 `storage.getZooKeeper()` 而非 `holder.zookeeper`。若期间 Keeper 会话重连，`PatchPartsLock` 和 `Op::Update` 锁早已失效，却拿新会话继续提交或误入重试分支。
  2. **盘层提交后调 `undoTransaction()` 实为空操作，造成目录/对象永久泄漏**：`:130` 调 `part->getDataPartStorage().commitTransaction()` 后事务已提交清空；`:140, 213, 221` 失败/冲突时调 `undoTransaction()` 不会删除共享盘目录和 S3 对象，每次冲突重算或失败都会永久泄漏补丁目录。应显式发盘层删除事务清除已提交目录。
  3. **首次建目录与 `CheckStat(parts/patch-...)` 冲突逻辑错误**：
     - `:111` 在盘层提交前调 `allocateBlockNumber(patch_partition_id)`，会提前在 Keeper 建好空的 `parts/patch-…` 目录（发布失败也会残留，且首次建目录未与 `Set parts/<orig>` 同笔原子完成）；
     - `:158-159` 在 multi 中带 `CheckStat(parts/patch-..., version, czxid)`，而任意并发 `async`/`auto` 更新发布到同一补丁分区都会 `Set parts/patch-…` 推高 `version`，导致正常并发更新无谓 `ZBADVERSION` 失败；
     - `:219-229` 对**所有**用户错误（包括 `Check(metadata)`、`CheckStat(parts/patch-...)`、`ZBADARGUMENTS` 超单笔大小上限等）一概盲目当成 `alter_partition_version` 冲突去重试，而不是检查 `responses` 失败下标分类处理（超大小上限应立刻清理并报错，不重试）；
     - 发布 multi **从未 Check `holder.instances`（原分区 `block_numbers/<orig>` 的 `czxid`）**，若原分区在拿号后被 `DROP + FORGET + 重建`，补丁会发布到新分区实例上。
  4. **`noteLocalCommit` 传 `czxid = 0` 且本副本不立即切入本地活跃集合**：`:183` 传 `partition_czxid = 0` 令 `isLocalCommitProtected` 中 `known.stat.czxid > 0` 恒真、保护失效；且未立即把新补丁切入本副本本地集合，本副本紧随 `UPDATE` 的 `SELECT` 存在读不到自己刚提交更新的竞态窗口。

#### M4 [合并谓词数据损坏与补丁保护落空] 补丁互并漏读 `parts/<orig>` 致 `data_versions_by_partition` 为空，`patchesReferencedByActiveMerges()` 未接入合并选择，`selectMutations` 误纳补丁
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:89-135, 190, 441`
- **问题**：
  1. **补丁互并漏读原分区 `parts/<orig>`**：`:89-98` 只对 `partition_ids_hint` 中的原分区补充了 `patch-*-<orig>`，**没有反向对 `partition_ids_hint` 中的 `patch-<hash>-<orig>` 补充 `<orig>`**！当 `OPTIMIZE PARTITION ID 'patch-...'` 或随机选区仅选中补丁分区时，`:102` 不读 `parts/<orig>`，`:126` 算出的 `data_versions_by_partition` 对 `<orig>` 为空，`DistributedMergePredicate.h:135-150` 的“禁止补丁合并跨越原分区已有基片 `data_version`”完全失效，会产出非法合并补丁。
  2. **合并谓词未排除被 `<orig>` 删除范围覆盖的补丁，也未防止补丁互并跨原分区删除范围**：`:109-114` 把 `parts/<p>` 所有子节点直接塞进 `virtual_parts`，未按 `<orig>` 的 `drop_ranges` 过滤 `patch_infos`，也未拦住跨越 `<orig>` 删除范围的补丁互并。
  3. **`patchesReferencedByActiveMerges()` 未接入补丁互并**：报告第五节第 4 项声称“补丁互并跳过被活跃意图 `patch_parts` 引用的补丁”，但全仓 grep 显示 `SharedMergeTreeMergeSelectingTask.cpp` 从未调用 `patchesReferencedByActiveMerges()`，普通合并读取补丁期间仍可能被并发补丁互并删掉。
  4. **`selectMutations()`（`:441`）不应纳入 `DataPartKind::Patch`**：补丁分片不执行 `MUTATE_PART`，只应遍历 `DataPartKind::Regular`。

#### M5 [原分区删除范围唯一可见边界未闭环，旧补丁仍会残留或复活]
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:453-503`、`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:164-208, 442-446`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:242-248`
- **问题**：
  1. **`PartsUpdater::makePlan()` 未按 `<orig>` 的 `drop_ranges` 过滤补丁分片**：`SharedMergeTreePartsUpdater.cpp:454-495` 只查当前 `partition_id` 自己的 `drop_ranges`。补丁分区本身无 `drop_range`，导致 `DROP PARTITION` / `TRUNCATE` / `REPLACE` 写入原分区删除范围后、在收尾完成前（或 `SYSTEM STOP REDUCE BLOCKING PARTS` 期间），旧补丁仍留在本地活跃集合及 `getMutationsSnapshot()` 中继续参与查询，违背设计 5.9 第 8 条“原分区删除范围是唯一可见边界”。
  2. **`ReduceBlockingPartsTask::clearCoveredPatches()` 返回值被丢弃且忽略补丁意图，删范围后旧补丁会复活**：
     - `:445` 调 `clearCoveredPatches()` 后不检查是否仍有覆盖补丁残留，直接删掉原分区的 drop range！只要有一个补丁因被活跃合并引用（`:180`）、`tryMulti` 冲突或 `tryGetChildren` 失败而被跳过，drop range 一删该补丁立刻复活；
     - `:180` 直接跳过 `MergeMutateIntention::isIntention(name)`，若 `parts/patch-*-<orig>` 正有在途补丁互并意图，删完原分区 drop range 后该意图提交出的新补丁同样会永久复活。
- **改法**：`makePlan()` 对 `isPatchPartitionId(partition_id)` 查阅其 `<orig>` 的 `drop_ranges` 过滤 `wanted` 和移出本地活跃集合；`clearCoveredPatches()` 须确认所有 `<= range.max_block` 的补丁记录和补丁意图均已清空（有任一残留/冲突/引用均不得删原分区 drop range，直接返回等下一轮）。

#### M6 [`DETACH PART` 漏检未应用补丁、跨表命令缺“同一切点”版本 Check、`TRUNCATE` 误给补丁分区挂删除范围]
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:258-289, 718-719, 775-805, 827-875, 1117-1135, 1246-1260`
- **问题**：
  1. **`DETACH PART` 完全未检补丁**：`dropPart(..., bool detach, ...)`（`:827-875`）在 `detach == true` 时未调用 `assertNoPatchesForSources`，官方测试 `03100_lwu_22_detach_attach_patches.sql:49` 与 `03100_lwu_51_replace_partition_pending_patch.sql:54` 均会失败。
  2. **DETACH/MOVE/REPLACE 缺“同一切点”版本校验**：`assertNoPatchesForSources`（`:258-289`）读完 Keeper 后未把 `parts` 根版本和 `parts/<orig>` stat 纳入最终 multi 的 `Check`！若在 `assertNoPatchesForSources` 之后、提交 `Set(alter_partition_version, V)` 之前，另一副本用旧 `V` 成功发布了新补丁（它只 `Set parts` 和 `Set parts/<orig>`、不改 `alter_partition_version`），DETACH/MOVE/REPLACE 仍会成功，直接把已有未应用补丁的基片分离/搬走。且 `:274` 遇到非 `ZNONODE` 硬件错静默 `continue` 跳过。
  3. **`TRUNCATE` 污染补丁分区**：`:775-805` 通过 `EphemeralLocksInAllPartitions(block_numbers)` 锁定全部分区，**未跳过 `isPatchPartitionId(lock.partition_id)`**，不仅给补丁分区发了锁，还在 `:799-801` 直接往 `parts/patch-…/` 下创建了 fake drop range，破坏“原分区删除范围为唯一可见边界”的架构约定。

#### M7 [无用补丁清理吞硬件错，且执行变更/`APPLY PATCHES` 前未等在途 `Op::Update` 致补丁永久丢失]
- **位置**：`src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:212-284`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:436-465`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:160-185`
- **问题**：
  1. **执行变更 / `APPLY PATCHES` 前漏等 `< mutation_version` 的 `Op::Update` 锁与补丁加载**（计划裁定第 7 条未落地）：副本 A 正在执行块号为 `3` 的 `UPDATE`（尚未发布补丁），副本 B 发起块号为 `4` 的 `APPLY PATCHES` 或 `ALTER UPDATE` 并立刻在本地执行 `MutateTask`（`MutateTask.cpp:4090-4104` 只读本地已有补丁），直接把基片升到 `data_version = 4`。随后块号 `3` 的补丁发布后因 `3 < 4` 被所有基片忽略，**更新永久静默丢失**！必须在选/认/执行变更前检查 `block_numbers/<orig>` 无 `< mutation_version` 的 `Op::Update` 锁，且本地视图已刷新包含所有 `< mutation_version` 的已提交补丁。
  2. **`OutdatedPartsQuorumThread::cleanupUnusedPatches()` 错误处理与孤儿补丁边界**：
     - `:227` 读 `block_numbers/<orig>` 遇非 `ZOK`（如硬件错）直接往下走，**把硬件错当成“无提交中锁”继续删补丁**（应仅在 `ZNONODE` 时继续、硬件错抛出）；
     - `:245` 读 `parts/<orig>` 遇 `ZNONODE`（原分区已 `FORGET`）直接 `continue`，导致孤儿补丁永不清理（此时应允许清理该补丁）；
     - `:217` 只读本地 `patchesReferencedByActiveMerges()`，若另一副本刚在 Keeper 建了引用该补丁的合并意图但本副本尚未拉入 `virtual_parts`，存在并发窗口，应同时检查 `:243` 已直读到的 `parts/<orig>` 中的意图节点（或由意图锁定来源保证）。

#### M8 [`applied_alter_partition_version` 数据竞争与版本错配]
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h:165`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:256-262, 560-568`
- **问题**：
  1. `last_seen_alter_version` 是普通 `Int32` 成员变量，由 `updateVirtualParts()`（持 `update_mutex`）写、由 `finishCatchUp()`（不持 `update_mutex`）读，构成 **C++ 数据竞争（UB）**。
  2. **逻辑错配**：线程 B 正在切换旧快照 `plan`（对应 `v1`），期间线程 A 开始新一轮 `updateVirtualParts()` 先把 `last_seen_alter_version` 覆写成 `v2`（新一轮还没读完/切换），线程 B 结束旧快照的 `finishCatchUp()` 却把 `v2` 写入了 `storage.applied_alter_partition_version`，令 `updateLightweight()` 误判本地视图已含 `v2` 的 `DETACH`。
- **改法**：将 `alter_partition_version` 随 `listing_zxid` 一并存入 `VirtualParts::Snapshot`（在 `applyListing` 写入），`finishCatchUp()` 只推进到 `plan.snapshot.alter_partition_version`。

---

### 建议

1. **S1 [重复调用]** `src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:718-719`：`dropPartitionById` 中 `assertNoPatchesForSources` 误粘贴了两遍，删去重复行。
2. **S2 [补丁互并的 `PartRecord.metadata_version` 变 0]** `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:293`：补丁互并时 `MergeTreeDataMergerMutator.cpp:456` 会把 `MergeTask` 内部 `metadata_snapshot` 换成合成补丁元数据（版本为 `0`），导致 `part->getMetadataVersion()` 为 `0`；合并提交写入 `PartRecord.metadata_version = 0` 后，会阻塞 `SharedMergeTreeMutations::truncate()` 截断全部 `alter_version >= 1` 的 ALTER 条目，且加载后 `getOnFlyMutationCommandsForPart` 会对新补丁重套旧 ALTER。应在 `future_part->isResultPatch()` 提交时写表 `metadata_snapshot->getMetadataVersion()`（或源补丁的最小版本）。
3. **S3 [`SharedMergeTreeSinkPatch` 对齐官方保护与可观测性]** 对照 `src/Storages/MergeTree/ReplicatedMergeTreeSinkPatch.cpp:65-67, 82`：补上 `storage.throwLightweightUpdateIfNeeded(block->bytes())` 限流/配额检查、`PartLog::addNewPart` 和 `incrementInsertedPartsProfileEvent` 统计，并显式校验发布 multi 大小不超 `max_request_size`（超限清理已提交目录并报错）。
4. **S4 [测试大幅补齐]** 当前 `test/step9-lwu/step9_test.sh` 仅测 10 节且全用 `$WAYA` + `v2`，需补：
   - 方式 B（`$WAYB`）的 `apply_patches_on_merge` 与补丁互并（覆盖 M1）；
   - `patch_parts_version = 'v1'` 用例；
   - `DETACH PART` / `MOVE PARTITION` 拒绝与 `APPLY PATCHES` 后放行（`03100_lwu_22_detach_attach_patches`、`03100_lwu_51_replace_partition_pending_patch`）；
   - 跨副本 `update_sequential_consistency`（s1 刚写、s2 立刻 UPDATE）及后写行 `block_number > N` 不被旧号 UPDATE 覆盖（`03100_lwu_13_block_number`，覆盖 M2）；
   - `SYSTEM STOP REDUCE BLOCKING PARTS` 下 `DROP PARTITION` 后旧补丁立即可见性消失（覆盖 M5）；
   - `TRUNCATE` 在有补丁时不往 `parts/patch-…` 写 drop range（覆盖 M6）；
   - `APPLY PATCHES` 与在途 `Op::Update` 并发（可用官方 `smt_lightweight_update_sleep_after_block_allocation` 确定性构造！覆盖 M7）；
   - 并发 `ALTER` + 轻更新、冲突重算（通过延长计算或停另一副本构造窗口）及丢回包（`smt_commit_write_zk_fail_after_op`）。

---

## 二、官方做法接续 vs 自造

1. **官方接续得当之处**：
   - 官方文件零改动；
   - 直接复用 `InterpreterAlterQuery::tryRewriteToLightweightUpdate`、`PatchPartsLock`（`getLockForLightweightUpdateInKeeper`）、`MergeTreeData::updateLightweightImpl`、`MergeTreeDataWriter::writeTempPatchPart`、`PatchPartsUtils`、`FailPoints::smt_lightweight_update_sleep_after_block_allocation`、`DistributedMergePredicate` 的 `patches_by_partition`/`data_versions_by_partition`。
2. **与官方偏离或未接齐之处**：
   - `updateLightweight()` 漏接官方 `StorageReplicatedMergeTree.cpp:8753, 8773-8787` 的 `setPartitionIdToMaxBlock`、`max_parallel_replicas = 1` 与等待后本机视图同步（M2）；
   - `SharedMergeTreeSinkPatch` 直接继承 `SinkToStorage` 时漏掉了官方 `ReplicatedMergeTreeSinkPatch.cpp:65-67, 82` 的 `throwLightweightUpdateIfNeeded` 与 `PartLog` 记账（S3）；
   - `MergeMutateIntention` 新增字段用 `patch_parts:` 而非官方 `ReplicatedMergeTreeLogEntry.cpp:129-134` 的 `apply_patches:`（轻微命名偏离，非阻塞）；
   - 盘层零改动，未重跑第 1 步理由成立；但报告第五节“方式 B 已覆盖”的说法与脚本实际配置不符，须补齐方式 B 实测。
