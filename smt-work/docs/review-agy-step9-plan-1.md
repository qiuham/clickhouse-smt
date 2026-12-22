# 第 9 步（轻量更新 / 补丁分片）实施计划审查（第 1 轮，AGY）

- 审查对象：`docs/2026-12-18-step9-lwu-report.md` 第一节（基于 `418eaffc3`，未写代码）
- 对照依据：`docs/2026-12-16-smt-core-official-design.md`（5.9 节、第 11 节第 9 行）、官方源码（`StorageReplicatedMergeTree.cpp`、`PatchPartsLock.cpp`、`PatchPartsUtils.cpp`、`ReplicatedMergeTreeSinkPatch.cpp`、`DistributedMergePredicate.{h,cpp}`、`ReplicatedMergeTreeMergePredicate.cpp`、`ReplicatedMergeTreeQueue.cpp`、`MergeTreeData.cpp`、`MergeTreeDataMergerMutator.cpp`、`InterpreterAlterQuery.cpp`、`03100_lwu_*`）

总体判断：计划主干方向与设计稿 5.9 节一致，但篇幅过简，**有 8 处必须先补齐再写代码的逻辑/协议/并发缺口（M1–M8）**，另含 4 条建议（S1–S4）以及对末尾 3 个【推断】点的逐条核定。

---

## 一、逻辑漏洞、边界与并发

### 必须改

#### M1 [补丁块号命名空间缺失] 计划漏掉了 `block_numbers/patch-…`，会直接导致补丁互并被 `DistributedMergePredicate` 永久拒绝
- **问题**：计划第 2、5 块只提到在原分区 `block_numbers/<原分区>` 拿 `Op::Update` 块号并在首次出现时建 `parts/patch-…`，未说明补丁分片自身的 `min_block`/`max_block` 如何分配，也未建 `block_numbers/patch-…`。
- **官方机制与后果**：
  - 官方 `ReplicatedMergeTreeSinkPatch`（`src/Storages/MergeTree/ReplicatedMergeTreeSinkPatch.cpp:80-89`）对补丁分片使用**两套块号**：从 `block_numbers/<orig>` 拿 `Op::Update` 作为 `part->info.mutation`（即 `data_version`）；再经父类 `ReplicatedMergeTreeSink::commitPart` 从 **`block_numbers/patch-<hash>-<orig>`** 拿补丁分区自己的 `min_block`/`max_block`，得到形如 `patch-<hash>-<orig>_M_M_0_<data_version>` 的分片名（见 `03100_lwu_07_merge_patches.sql:21`）。
  - 官方 `getCommittingBlocks()`（`src/Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.cpp:29-65`）当 `partition_ids_hint` 含补丁分区 `patch-…` 时，会同时读取 `block_numbers/patch-…` 和 `block_numbers/<orig>`；一旦 `block_numbers/patch-…` 返回 `ZNONODE`，第 63 行会直接执行 **`partition_ids_hint->erase("patch-…")`**，导致 `DistributedMergePredicate.h:29` 拒绝所有补丁分片参与合并，补丁互并完全失效！
  - 此外，并发 `async`/`auto` 轻量更新落在同一列集补丁分区时，各自拥有 `block_numbers/patch-…` 的独立块号也能保证 `min_block` 唯一且不与 `DistributedMergePredicate.h:92-103` 的块号间隙检查冲突。
- **必须补齐**：明确补丁分片的双块号分配与 `block_numbers/patch-…` 节点创建/清理规则（若在首次建 `parts/patch-…` 同笔建 `block_numbers/patch-…` 并从其中拿 `min_block`/`max_block`，或说明等价无碰撞机制并确认与 `DistributedMergePredicate.cpp:60-65` 兼容）。

#### M2 [合并应用补丁与无用补丁清理两大主流程缺失] 计划混淆了“补丁互并”与 `apply_patches_on_merge`，缺失意图/协调者协议与无用补丁清理
- **问题 1（普通合并应用补丁 `apply_patches_on_merge` 全链路缺失）**：
  - 计划第 7 块把 `apply_patches_on_merge` 写在“补丁之间互相合并”括号里，混淆了两条不同路径：
    - **补丁互并**：合并同一个 `patch-<hash>-<orig>` 分区内的补丁分片。须先把 `SharedMergeTreePartsCollector` 和 `pickWeightedRandomPartitions`（当前仅取 `DataPartKind::Regular`，见 `SharedMergeTreeMergeSelectingTask.cpp:174, 287`）改为同官方 `ReplicatedMergeTreePartsCollector.cpp:14` 一样收集 `{DataPartKind::Regular, DataPartKind::Patch}`。
    - **普通合并应用补丁（`apply_patches_on_merge = 1`）**：官方 `MergeTreeDataMergerMutator.cpp:427-431` + `ConstructFuturePart.cpp:28-35` 会把 `choice.range_patches` 放进 `future_part->patch_parts`，产出分片名自动带 `mutation = max_patch_version`（`FutureMergedMutatedPart.cpp:66-77`）。但目前 `MergeMutateIntention`、方式 B `MergeAssignment` 协议、`claimAssigned()`、`takeOverIntentions()` **均无 `patch_parts` 字段**！不补上就会导致：方式 B 协调者分配带补丁的合并在 worker 端因结果名不匹配全部被拒（`03100_lwu_10_apply_on_merges.sql` 必败），接管意图也无法还原 `patch_parts`。
  - **补丁被合并引用期间的删除保护**：普通合并引用补丁分片 `P` 期间，若后台补丁互并或无用补丁清理同时把 `P` 移走，合并读 `P` 会失败（官方 `ReplicatedMergeTreeQueue.cpp:323-332` 用 `isDropOfPatchPartBlocked` 专门挡住此竞态）。必须在 `MergeMutateIntention`（照官方 `ReplicatedMergeTreeLogEntry.cpp:129-134` 的 `apply_patches:`）和 `MergeAssignment` 中持久化 `patch_parts`，并在补丁互并/无用补丁清理的过滤逻辑中跳过被活跃合并意图引用的补丁。
- **问题 2（无用补丁清理 `remove_unused_patch_parts` 完全遗漏）**：
  - 官方 `MergeTreeData.cpp:4765-4805`（`clearUnusedPatchParts()`）由 `ReplicatedMergeTreeCleanupThread.cpp:94` 定期清理已无任何活跃基片 `data_version < patch.max_data_version` 的旧补丁（官方测试 `03100_lwu_17_cleanup.sh` 明确验收 `OPTIMIZE FINAL` 后补丁归零）。
  - SMT 必须明确由谁（如 `OutdatedPartsQuorumThread` 或 `ReduceBlockingPartsTask`）、按何种 Keeper 校验清理无用补丁：**必须先查 `block_numbers/<orig>` 无 `< patch.max_data_version` 的提交中锁、再直读 Keeper `parts/<orig>`（含意图）无 `data_version < patch.max_data_version` 的基片、且无活跃合并意图在 `apply_patches` 中引用该补丁**，才把该补丁记录移入 `outdated_parts`（不能只照基类 `clearUnusedPatchParts()` 删本机或直接调 `dropPartNoWaitNoThrow`）。

#### M3 [多补丁一笔发布] 盘层多事务提交、全量块号锁删除、结果未知判定、`Check(metadata)` 均未写实
- **问题 1（多个补丁分片的盘层事务如何合成“一笔发布”）**：
  - SMT 普通写入是通过 `part->getDataPartStorage().commitTransaction(DiskCommitTransactionOptions{table_ops})` 把单分片盘层提交与表层记录合成一笔 multi。但一次跨分区 `UPDATE` 会产生 K 个 `temp_part`（各自持有独立盘层事务），计划说“多个补丁分片一笔发布”，却未说明 K 个盘层事务怎么落：
    - 方案 A（推荐，与第 1 步盘层一致且接近 `ReplicatedMergeTreeSinkPatch.cpp:51-61`）：先逐片将每个补丁分片的盘层文件/目录提交到共享盘（独立无冲突名），再用**一笔表层 Keeper multi**原子完成：首次建 `parts/patch-…`（及 `block_numbers/patch-…`）+ `Set parts/<orig>` + `Set parts` + 创建全部 K 条补丁记录 + 删除本次拿的全部块号锁 + `Check(alter_partition_version, V)` + `Check(metadata, M)` + 通知 `Set virtual_parts`。表层 multi 失败/取消时清理已提交的补丁目录（崩溃残余由孤儿清理兜底）；表层 multi 超 Keeper `max_request_size` 直接报错并清理，不拆笔破坏原子性。
    - 方案 B：若要把盘层和表层都塞进一笔 multi，须先明确 `MetadataStorageFromKeeperTransaction` 如何跨多 `temp_part` 共享并处理单笔大小上限。
- **问题 2（结果未知判定缺失）**：
  - 设计 5.9 第 8 条要求“多个补丁一笔发布也计入大小上限和结果未知处理”，但计划未写判定规则。必须明确：丢回包后经 `getZooKeeperAfterFence()` 栅栏，查首个补丁分片记录是否存在且 `attempt` 匹配（一笔 multi 全成或全败）→ 已提交；否则旧会话已死、块号锁已随会话消失，**证明未提交**，但**不可**带旧会话锁重发，只能清理临时目录后报错或整次重新拿锁重算。
- **问题 3（未命中分区的块号锁与首次建目录并发 `ZNODEEXISTS`）**：
  - 无 `IN PARTITION` 时 `allocateBlockNumbersInAffectedPartitions` 会锁全表所有分区，实际可能仅 1 个分区有更新行；必须把**全部已拿块号锁**（含未产出补丁的分区锁及若建了 `block_numbers/patch-…` 锁）一并放进该笔发布 multi 删除，并标记 holder 已释放避免析构重复删。
  - 并发 `async`/`auto` 更新首次同建一个 `parts/patch-…` 目录时，一方的 `Create parts/patch-…` 会报 `ZNODEEXISTS`；计划必须明确区分“目录已存在（去掉 `Create 目录` 重试同一笔发布）”与“分片记录冲突”。
- **问题 4（漏掉 `Check(<表>/metadata, M)` 与 `PartRecord.metadata_version`）**：
  - 补丁发布 multi 必须带 `Check(<表>/metadata, table_metadata_version)`（设计 5.7 第 6 条），防止并发 `ALTER DROP/MODIFY/RENAME COLUMN` 后把旧结构补丁发到新结构表；且 `PartRecord.metadata_version` 须填**表的 `metadata_version`**，不可填合成补丁元数据的 `0`（否则会触发 `SharedMergeTreeMutations::truncate()` 永久卡死 ALTER 截断，且 `getOnFlyMutationCommandsForPart` 会误把旧 ALTER 重复套到新补丁上）。

#### M4 [与 DETACH/MOVE/REPLACE 的反向竞态] `alter_partition_version` 记账因果顺序与 `QueryPipeline` 下如何“重算”均不闭环
- **问题 1（`alter_partition_version` 本地记账不能事后盖章）**：
  - 当前 `SharedMergeTreePartsUpdater` 只读 `virtual_parts` 和 `parts/<p>`，不读 `alter_partition_version`。记账必须遵守严格因果顺序：**在读 `parts` 列表和各 `parts/<p>` 之前先读 `alter_partition_version` 得到 `V_before`**，只有当本轮受影响的每个原分区都完成 `switchPartition` 切换（或无变化确认）后，才记该原分区“已应用视图包含 `alter_partition_version <= V_before`”。绝不能在读取或切换之后再读 `alter_partition_version` 盖章给旧快照。
- **问题 2（`QueryPipeline` 架构下 `Check(alter_partition_version, V)` 失败如何“重算”）**：
  - 官方 `StorageReplicatedMergeTree::updateLightweight()`（`StorageReplicatedMergeTree.cpp:8757-8808`）返回 `QueryPipeline`，由外部 `InterpreterUpdateQuery` / `CompletedPipelineExecutor` 驱动执行；直到 `sink::onFinish()` 时才执行发布 multi 并发现 `Check(alter_partition_version, V)` 冲突。此时 `updateLightweight()` 早已返回！
  - 计划写“版本变了就按新视图重算；来源已退出就丢弃报失败”，**未说明代码层面在哪里重算**：
    - 方案 A：在 `sink::onFinish()` 检测到 `Check(alter_partition_version, V)` 失败后，记录来源分片清单与新版本 `V'`，强制同步受影响原分区视图到 `>= V'`，核对之前命中的来源分片是否仍在活跃集合：若任一来源已退出（如被 DETACH/DROP/MOVE），直接清理补丁并抛错（不重发）；若来源仍在（例如别的无关分区被 DETACH 推高了全表 `alter_partition_version`），释放旧锁与临时补丁后，在 `sink` 内部用新 `V'` 重新调 `updateLightweightImpl` + `CompletedPipelineExecutor` 重算并发布（需设重试上限、注意避免重复释放 `PatchPartsLock` 和块号锁）。
    - 方案 B：若不想在 `sink` 内嵌二次 `CompletedPipelineExecutor`，须明确把 `alter_partition_version` 冲突收敛为“仅当受影响原分区无变化时才重发”或直接报错让调用方重试（但后者不满足设计 5.9 第 5 条“来源都还在，按新视图重算后再发”的要求，必须二选一讲清楚）。

#### M5 [原分区删除范围为唯一可见边界] 漏掉 `PartsUpdater`、`ReduceBlockingPartsTask`、补丁互并、跨表命令“同一切点”四处联动
- **联动 1（`SharedMergeTreePartsUpdater::makePlan()`）**：
  - 当前 `SharedMergeTreePartsUpdater.cpp:421` 仅收集 `DataPartKind::Regular`，未收集 `DataPartKind::Patch`，本地加载的补丁分片永远不会被卸载。必须同时收集 `{DataPartKind::Regular, DataPartKind::Patch}`。
  - `makePlan()` 处理 `patch-<hash>-<orig>` 分区时，必须同时查阅 **`<orig>` 分区的 `drop_ranges`**，把其中被 `<orig>` 删除范围覆盖（`patch.max_block / data_version <= drop_range.max_block`）的补丁移出本地活跃集合（且加载阶段 `wanted` 同样过滤掉已被 `<orig>` 删除范围覆盖的补丁）。
- **联动 2（`ReduceBlockingPartsTask::reduceRange()`）**：
  - 当前 `reduceRange()` 只删 `parts/<orig>` 下的覆盖记录，不扫 `parts/patch-*-<orig>`。在删掉 `<orig>` 的 drop range 节点**之前**，必须扫描 `parts` 下所有属于 `<orig>` 的 `patch-*-<orig>` 目录，把其中被该范围覆盖的补丁记录（及意图）分批移入 `outdated_parts` 并删除；**否则 drop range 一删，残留的旧补丁记录会立刻复活**！
- **联动 3（补丁互并禁止跨越原分区删除范围）**：
  - 若 `<orig>` 存在未收尾的 drop range `0..R`，禁止补丁互并将 `<= R` 的旧补丁与 `> R` 的新补丁合并成单个横跨 `R` 的补丁分片（否则无法按 `<= R` 判定该补丁是否被删除范围覆盖）。
- **联动 4（DETACH/MOVE/REPLACE 的“同一切点”不能只查本副本内存）**：
  - 计划第 8 块仅写“用 `assertNoPatchesForParts` 拒绝”，但 SMT 中另一副本刚发到 Keeper 的补丁可能尚未被本副本 `parts_updater` 拉到本地。必须按设计 5.9 第 8 条：在 `DETACH`/`MOVE`/`REPLACE` 的 Keeper 读取阶段，**直读 Keeper `parts` 列表找出所有 `patch-*-<orig>` 及其补丁记录**（核对是否存在 `data_version > min_source_data_version` 的未应用补丁，对应 `MergeTreeData.cpp:10296-10308`），并在最终 multi 里 `Check` `parts` 根版本 + `parts/<orig>` stat（与首次建补丁目录同笔 `Set parts/<orig>` + `Set parts` 形成严格闭环）+ `Set alter_partition_version`（挡住同期在途 UPDATE）。

#### M6 [变更与补丁交互的 3 处并发约束缺失]
- **位置**：计划第 8 块“快照和完成条件补上补丁分片（第 5.7 节第 4 条）”。
- **必须补齐**：
  1. **禁止跨补丁合并执行多个变更**（官方 `ReplicatedMergeTreeMergePredicate.cpp:192-233`）：在 `SharedMergeTreeMutations::getExpectedMutationVersion()` 中引入该分区所有补丁的 `versions_of_patches`，若两条待执行变更 `m1 < m2` 之间存在补丁版本，必须在 `m1` 处截断，严禁把 `m1` 和 `m2` 合在一次 `MUTATE_PART` 里执行（官方测试 `03100_lwu_11_with_mutations.sh`、`03100_lwu_10_apply_on_merges.sql:31-36` 直接验证）。
  2. **执行变更（含 `APPLY PATCHES`）前确保 `< mutation_version` 的补丁已到位**：`MutateTask.cpp:4090-4104` 通过 `getMutationsSnapshot({.need_patch_parts = true})` 读取本副本内存中的补丁分片并物化进基片。若存在块号 `< mutation_version` 的在途 `Op::Update` 锁，或已提交的 `< mutation_version` 补丁尚未加载到执行副本内存，`MutateTask` 会直接把基片 `data_version` 升到 `mutation_version` 而**永久丢失该补丁的更新**！因此在选择/认领变更前须核对 `committing_blocks` 无 `< mutation_version` 的 `Op::Update` 锁且本地视图已包含对应补丁（同理 `selectMutations` 对 `APPLY PATCHES` 不可跳过）。
  3. **`SharedMergeTreeMutations::getSnapshot()` 过滤已删除补丁**：按 `ReplicatedMergeTreeQueue.cpp:2404-2405` 在 `params.need_patch_parts` 为真时取补丁分片，同时确保已被 `<orig>` 删除范围覆盖的补丁不在返回集合中（若 M5 联动 1 已在 `parts_updater` 移出本地活跃集合，还需考虑 `parts_updater` 尚未切换的极短窗口或 `DROP` 同步生效路径）。

#### M7 [`waitForCommittingOpsToFinish` 的 SMT 落地与锁类型一致性未明确]
- **位置**：计划第 3 块。
- **问题**：
  1. RMT 的 `waitForCommittingOpsToFinish`（`StorageReplicatedMergeTree.cpp:8736-8755`）末尾调 `waitForProcessingQueue(..., SyncReplicaMode::LIGHTWEIGHT)`，SMT 无复制日志队列。计划必须明确 SMT 的等价步骤：轮询 `getCommittingBlocks(..., /*with_data=*/ true)`，等待所有受影响分区中不再存在 `< allocated_block` 的 `NewPart`、`Mutation`、`Unknown` 锁（**绝不等 `Op::Update` 锁**，否则 `auto`/`async` 并发更新会互等死锁），且检查本副本 `parts_updater` 中正在加载的 `< allocated_block` 分片（对应 `StorageReplicatedMergeTree.cpp:8721-8731`），再调 `parts_updater.updateFromKeeper(/*force=*/ true)` 与 `mutations.update`，最后 `discardSharedStorageSnapshot(context_copy)`。
  2. 需核实 SMT 中所有 `allocateBlockNumber` 调用方（写入 `NewPart`、变更 `Mutation`、分区命令 `ATTACH`/`DROP`/`REPLACE`/`MOVE`）写入锁节点的数据，避免分区命令或其他路径误把非更新锁留空成 `Unknown` 或反之导致不必要的等待/跳过。

#### M8 [空分区清理与 `PARTITION ALL` 命令对 `patch-` 分区的处理未对齐]
- **位置**：计划第 5、8 块；现有代码 `ReduceBlockingPartsTask.cpp:104, 132-141`。
- **问题**：
  1. 设计 5.9 第 5 条明确“空分区清理也核对这两个版本（`parts/<orig>` 和 `parts` 根版本），挡住并发首次建补丁”。当前 `ReduceBlockingPartsTask::cleanupEmptyPartitions()` 只 Check 了 `parts/<p>`，未 Check `parts` 根版本；且直接跳过所有 `patch-` 分区，导致无用补丁清空后空的 `parts/patch-…`（及 `block_numbers/patch-…`）永久残留在 Keeper。须补齐空补丁目录清理规则（同样满足 `empty_partition_lifetime` 且确认无在途锁/无记录）。
  2. `ATTACH/DROP/DETACH PARTITION ALL`、`TRUNCATE`、`FORGET PARTITION` 遍历分区列表时，需照官方 `StorageReplicatedMergeTree.cpp:9233`（`std::erase_if(partitions, isPatchPartitionId)`）排除 `patch-` 分区，防止把补丁分区当成普通分区做跨表操作或重复挂删除范围。

---

### 建议

1. **S1 [纠正第 1 块误记] `ALTER UPDATE ... alter_update_mode = lightweight` 无需改 `StorageSharedMergeTree::alter()`**
   - 官方 `src/Interpreters/InterpreterAlterQuery.cpp:342-389`（`tryRewriteToLightweightUpdate`）已在解释器层统一检查 `alter_update_mode`、`enable_lightweight_update` 与 `table->supportsLightweightUpdate()`，并直接分派到 `table->updateLightweight()`；`StorageReplicatedMergeTree::alter()` 里并没有另写分支。计划第 1 块应删除“照 RMT alter 里的分支”，只需覆盖 `updateLightweight()` 并确认基类 `supportsLightweightUpdate()` / `supportsPatchParts()` 对 SMT 放行。
2. **S2 [同会话一致性] `PatchPartsLock` 与发布 multi 必须共用同一 Keeper 会话**
   - `PatchPartsLock.cpp:68, 157` 返回的 `EphemeralNodeHolder` 绑定获取锁时的 `zookeeper` 会话。若更新执行期间会话过期，`PatchPartsLock` 和块号锁同时失效，发布 multi 必须使用同一 `zookeeper` 实例并开 `check_session_valid = true`，禁止自动切到新会话后直接发布无锁保护的补丁。
3. **S3 [读取 `loadSharedPartObject` 验证] 确认补丁分片加载与元数据版本不冲突**
   - `StorageSharedMergeTree.cpp:1281-1293` 加载分片后会调 `part->setColumns(..., PartRecord::parse(record).metadata_version)`；需验证对 `part_info.isPatch() == true` 的补丁分片调用 `loadColumnsChecksumsIndexes` 和 `setColumns` 时不会破坏其 `PatchPartIndex` 和补丁专用 `metadata_snapshot`（且 `MergeTreeDataMergerMutator.cpp:453-457` 已在补丁互并时自动切到 `getMergingParamsForPatchParts()` 和补丁自身的 `metadata_snapshot`，无需重复造逻辑，但提交时 `PartRecord.metadata_version` 仍要写表的 `metadata_version`）。
4. **S4 [测试清单补全]**
   - 建议在计划测试清单中显式补上：
     - `03100_lwu_07_merge_patches`（含 `_v1`）、`03100_lwu_10_apply_on_merges`（方式 A 和方式 B 均测）、`03100_lwu_11_with_mutations`、`03100_lwu_14_parallel`（`sync`/`auto`/`async` 三模式）、`03100_lwu_17_cleanup`（无用补丁自动归零）；
     - 并发 `ALTER`（如 `ADD`/`MODIFY`/`DROP COLUMN`）与轻量更新交叉；
     - `DROP PARTITION` 收尾删范围后再向同一分区插入数据，验证旧补丁不会复活；
     - 补丁发布遇 `smt_commit_write_zk_fail_after_op`（丢回包结果未知验证）及 `smt_lightweight_update_sleep_after_block_allocation`（顺序一致性验证）。

---

## 二、官方做法接续 vs 自造（含末尾 3 个【推断】点逐条审查）

### 1. 官方可接续组件核验
- **直接复用官方、无须自造**：
  - 入口改写：`InterpreterAlterQuery.cpp:342-389`（`tryRewriteToLightweightUpdate`）；
  - 锁协议：`PatchPartsLock.cpp`（`getLockForLightweightUpdateInKeeper`，`sync`/`auto`/`async`）；
  - 读改计算与格式：`MergeTreeData::updateLightweightImpl`、`PatchPartsUtils.cpp`（v1/v2 写入器与索引）、`MergeTreeData::supportsLightweightUpdate` / `supportsPatchParts`；
  - 合并引擎：`MergeTreeDataMergerMutator.cpp:427-431, 453-457`（`apply_patches_on_merge` 与 `getMergingParamsForPatchParts`）、`ConstructFuturePart.cpp:28-35`、`FutureMergedMutatedPart.cpp:66-77`、`DistributedMergePredicate.h:135-150, 170-203`；
  - 分区命令校验：`MergeTreeData.cpp:10275-10334`（`assertNoPatchesForParts`）；
  - 故障点与设置：`FailPoints::smt_lightweight_update_sleep_after_block_allocation`（`FailPoint.cpp:74`，官方专为 SMT 预留）、`update_sequential_consistency`、`apply_patches_on_merge`、`remove_unused_patch_parts`、`patch_parts_version`。
- **注意避免自造偏差**：
  - 不要按计划第 1 块误记在 `StorageSharedMergeTree::alter()` 里自造 `alter_update_mode` 分支（S1）；
  - 不要省略 `block_numbers/patch-…` 另造一套与 `DistributedMergePredicate.cpp:29-65` 冲突的补丁块号规则（M1）；
  - 意图序列化新增 `patch_parts` 字段应贴近官方 `ReplicatedMergeTreeLogEntry.cpp:129-134` 的 `apply_patches:` 命名与语义（M2）。

### 2. 末尾 3 个【推断】点逐条审查

1. **【推断 1】`alter_partition_version` 的用法和“本地已应用视图含版本 V 边界”的本地记账方式**
   - **判断**：目标与节点名合理（节点名同 RMT，设计 5.9 第 5 条已定方案），但计划把关键实现细节留白了，落地时必须满足两条硬约束（详见 M4）：
     - 本地记账必须在 `parts_updater` 读取 `parts` 与各 `parts/<p>` **之前**先读 `alter_partition_version` 得 `V_before`，待受影响原分区切换完毕后才标记已覆盖 `<= V_before`（不能在读取后盖章）；
     - 必须正面解决 `updateLightweight()` 返回 `QueryPipeline` 后、`sink::onFinish()` 才发现 `Check(alter_partition_version, V)` 冲突时的重算落点。

2. **【推断 2】`parts_updater` 对补丁分区的加载和切换（和普通分区的差异点）**
   - **判断**：不能只当作“普通分区多一个 `patch-` 前缀”处理，至少有 4 处实质差异必须在实现前写清（详见 M5、S3）：
     1. `makePlan()` 获取本地活跃分片必须带 `{DataPartKind::Regular, DataPartKind::Patch}`；
     2. 补丁分区的可见边界不由 `patch-…` 自身的删除范围决定，而由**对应原分区 `<orig>` 的 `drop_ranges`**决定；
     3. 补丁分片的 `PartRecord.metadata_version` 需承载表结构版本（非合成补丁元数据的 `0`），加载时不能破坏其 `PatchPartIndex` 和补丁专用 `metadata_snapshot`；
     4. 补丁分片本地集合切换（`switchSharedParts`、`getActiveContainingPart`、`forgetOldOutdatedParts`、`answerOutdatedParts`）均需核实对 `DataPartKind::Patch` 索引的兼容。

3. **【推断 3】合并谓词从哪里取 `patches_by_partition`（倾向 fresh 读 + 先刷新 mutations 同一阶段）**
   - **判断**：**同意“fresh 读 + 与刷新 mutations 同阶段”的倾向，必须放弃 `virtual_parts` 缓存**，并补全两点官方要求：
     1. 按 `DistributedMergePredicate.h:58-75` 与 `ReplicatedMergeTreeMergePredicate.cpp:91-131` 的顺序：先拷贝 `prev_virtual_parts`，再调 `getCommittingBlocks(..., /*with_data=*/ true)`（注意要传 `with_data = true` 以区分 `Op::Update` 与其它锁，供 `PatchPartsUtils.cpp:521-529, 573-583` 使用），再从 Keeper 新鲜读候选分区的 `parts/<p>`，**同时读候选原分区对应的全部 `parts/patch-*-<orig>` 子节点**（填 `patches_by_partition`）和**候选补丁分区对应的 `parts/<orig>` 子节点**（填 `data_versions_by_partition`，防止补丁互并跨越原分区已有基片的 `data_version`，见 `DistributedMergePredicate.h:135-150`），并在同阶段刷新 `mutations.update()`。
     2. `patches_by_partition` 须过滤掉被 `<orig>` 的 `drop_ranges` 覆盖的补丁，且 `getPatchPartsByPartition(patch_infos, *committing_blocks_ptr)` 照官方直接复用 `PatchPartsUtils.cpp:573-583`。
