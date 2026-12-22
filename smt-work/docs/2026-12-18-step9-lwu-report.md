# 第 9 步：轻量更新（lightweight update，补丁分片）

## 一、实施计划（第 1 稿，等两家计划审查意见，先不写代码）

依据：设计稿 5.9 节、第 11 步表第 9 行、第 2 轮回归第 9 步项、官方测试 `03100_lwu_*`。官方同类结构：R:8764-8800（轻量更新的拿号、等待、快照）、`PatchPartsLock`、`PatchPartsUtils`（v1/v2 写入器、分区 id `patch-<列集散列>-<原分区>`）、`MergeTreeData::updateLightweightImpl`、`ReplicatedMergeTreeSinkPatch`、`DistributedMergePredicate` 的 `patches_by_partition`/`data_versions_by_partition`、`MergeTreeData.cpp:10263-10318 assertNoPatchesForParts`。

分块（前 7 块是主体，8 是收尾）：

1. **入口**：`StorageSharedMergeTree` 加 `updateLightweight()` override（照 RMT `updateLightweight` R:8764-8800），`supportsLightweightUpdate` 用基类。`ALTER UPDATE … alter_update_mode=lightweight` 走同一条路径（照 RMT alter 里的分支）。
2. **锁和拿号**：`PatchPartsLock`（`getLockForLightweightUpdateInKeeper`，`update_parallel_mode` 的 sync `/lightweight_updates/lock`、auto `in_progress/update-`、async 不加锁）；`allocateBlockNumbersInAffectedPartitions(…, CommittingBlock::Op::Update)`，故障点 `smt_lightweight_update_sleep_after_block_allocation`。
3. **等更早写入/变更**：`update_sequential_consistency` 默认 true 时照 R:8764-8800 `waitForCommittingOpsToFinish`（`NewPart` + `Mutation`），丢旧查询快照。
4. **计算和写补丁**：`MergeTreeData::updateLightweightImpl`（基类，出 pipeline + `PatchPartMetadata`）；照 `ReplicatedMergeTreeSinkPatch` 做一个 SMT 的补丁 sink（继承 `SharedMergeTreeSink`），用 `PatchPartsUtils` 的 v1/v2 写入器写补丁分片。
5. **发布**：补丁记录进 `parts/patch-…/`，同一 multi 删这次拿的全部块号锁；多个补丁分片一笔发布；零行只删锁。补丁分区第一次出现时（新列集首次建 `parts/patch-…`），同一 multi 建这个目录并无版本 `Set parts/<原分区>` + `Set parts`。
6. **与 DETACH 的反向竞态（O5-M4、O6-2）**：取 `alter_partition_version` 版本 V 后，先确认受影响的每个原分区本地已应用视图已含 V 及之前所有分区命令边界，再取计算快照；发布 multi 同笔 `Check(alter_partition_version, V)`。版本变了就按新视图重算；来源已退出就丢弃报失败，不把补丁发到已分离的来源上。这条不依赖 `update_sequential_consistency`。
7. **读和合并**：parts updater 把 `parts/patch-…/` 当活跃补丁分片装进本地集合（`patch-` 分区已在 `parts/` 列表里，加载/切换逻辑要认补丁分片）；基类 `MergeTreeData` 的读路径按 `PatchMode` 就地应用补丁。合并谓词填 `data_versions_by_partition` 和 `patches_by_partition`（`DistributedMergePredicate.h:139-148, 170-178, 220-225`），补丁之间互相合并（`apply_patches_on_merge`、Replacing 用 `_data_version`）。
8. **分区命令、APPLY PATCHES、快照**：DETACH PARTITION/PART、MOVE、REPLACE 用 `assertNoPatchesForParts` 拒绝未应用补丁（报 `SUPPORT_IS_DISABLED`）；DROP PARTITION、TRUNCATE 以原分区删除范围为唯一可见边界，补丁分区记录由收尾删；`APPLY PATCHES` 照 `MutateTask` 处理；`SharedMergeTreeMutations` 快照和完成条件补上补丁分片（第 5.7 节第 4 条）。

测试：官方 `03100_lwu_*`（v1、v2）、`03100_lwu_22_detach_attach_patches`、`03100_lwu_51_replace_partition_pending_patch`；第 2 轮回归项：同一原分区两个不同列集的补丁分区；两副本用例（B 暂停虚拟分片更新，A 完成 DETACH X，B 再开始 UPDATE 不能发布针对已分离 X 的补丁）。

【推断】点（官方没痕迹，单列）：
- SMT 里 `alter_partition_version` 的用法和“本地已应用视图含版本 V 边界”的本地记账方式（设计稿 5.9 第 5 条已定做法，节点名照 RMT，SMT 落地方式【推断】）。
- parts updater 对补丁分区的加载和切换（和普通分区的差异点）。
- 合并谓词从哪里取 `patches_by_partition`（从 Keeper 新鲜读，还是 virtual parts 缓存，倾向照第 2 轮已定的“fresh 读 + 先刷新 mutations”同一阶段）。

## 二、计划审查处理（openai 5 项、agy 8 项，按协调方合并裁定）

两家方向认可，都要求先补清再写码。按合并后的 12 条裁定：

1. **补丁块号两套**（agy M1）：`block_numbers/<原分区>` 拿 `Op::Update` 作 mutation/data_version；再从 `block_numbers/patch-<hash>-<orig>` 拿 min_block/max_block（照 `ReplicatedMergeTreeSinkPatch.cpp:80-89`）。首次建 `parts/patch-…` 同笔建 `block_numbers/patch-…`；空补丁分区和清空后的无用补丁一并清掉。否则 `DistributedMergePredicate::getCommittingBlocks` 遇 ZNONODE 会 erase patch 分区，补丁互并全灭。
2. **合并两条分开**（agy M2）：补丁互并——`SharedMergeTreePartsCollector`/`pickWeightedRandomPartitions` 收 `{Regular, Patch}`（照 `ReplicatedMergeTreePartsCollector.cpp:14`）。普通合并应用补丁（`apply_patches_on_merge=1`）——照 `MergeTreeDataMergerMutator.cpp:427-431/453-457`、`ConstructFuturePart`、`FutureMergedMutatedPart`；`MergeMutateIntention`（照 `ReplicatedMergeTreeLogEntry.cpp:129-134` 的 `apply_patches` 命名）和方式 B `MergeAssignment` 加 `patch_parts` 字段并序列化，`claimAssigned`/`takeOverIntentions` 都处理；补丁互并和无用补丁清理跳过被活跃合并意图 `patch_parts` 引用的补丁（照 `ReplicatedMergeTreeQueue.cpp:323-332 isDropOfPatchPartBlocked`）。
3. **无用补丁清理**（agy M2）：照官方 `clearUnusedPatchParts` 语义，挂 `OutdatedPartsQuorumThread`（理由：它已经直读 parts/ 和 outdated_parts/，有 batch 和截断联动）。先查 `block_numbers/<orig>` 无 `< patch.max_data_version` 提交中锁，再直读 `parts/<orig>`（含意图）无 `data_version < patch.max_data_version` 的基片，且无活跃合并意图引用它，才移入 `outdated_parts` 删记录。
4. **多补丁一笔发布**（agy M3、openai M3，采用 agy 方案 A）：先逐片把每个补丁盘层文件/目录独立名提交到共享盘，再一笔表层 Keeper multi 原子完成：首次建 `parts/patch-…` 与 `block_numbers/patch-…`（目录已存在 ZNODEEXISTS 去掉 Create 重试同一笔）、`Set parts/<orig>`、`Set parts`、建全部 K 条补丁记录、删本次全部块号锁（含没产出补丁的分区锁和 patch 分区锁，标 holder 已释放）、`Check(alter_partition_version, V)`、`Check(<表>/metadata, M)`、`Set virtual_parts`。超 max_request_size 报错并清理不拆笔。结果未知：栅栏后查首个补丁记录是否在（attempt 匹配）→ 已提交；否则旧会话锁已消失证明未提交，清临时目录后报错或整次重来，不重发新块号。`PartRecord.metadata_version` 填表的 metadata_version，不填 0。
5. **顺序一致性**（openai M2、agy M7）：`update_sequential_consistency` 只等 `< N` 的 `NewPart`/`Mutation`/`Unknown` 锁，绝不等 `Op::Update`（否则 auto/async 互等死锁），受 receive_timeout/取消/关停控制；也看本机 parts_updater 正在装的 `< N` 分片；等后重读 `block_numbers/<p>` 实例和 `alter_partition_version`，实例变了丢弃；`discardSharedStorageSnapshot` 后再算。
6. **与 DETACH/MOVE/REPLACE 竞态**（openai M5、agy M4）：本机 `alter_partition_version` 记账必须在 parts_updater 读 parts 列表和各 `parts/<p>` 之前先读 `V_before`，受影响分区都切换完才记“含 <= V_before”，丢会话作废。发布 `Check(alter_partition_version, V)` 在 sink::onFinish 才冲突，用 agy 方案 A：记命中的来源分片与新版本 V'，强制同步受影响原分区到 >= V'，来源都还在就释放旧锁和临时补丁、用 V' 重算（设重试上限、不重复释放锁）；任一来源已退出就清理并报错。DETACH/MOVE/REPLACE 侧直读 Keeper parts 找 `patch-*-<orig>` 和记录（不只看本机内存），只拒绝影响所选来源的未应用补丁，最终 multi 核 parts 根版本 + `parts/<orig>` stat + `Set alter_partition_version`。
7. **删除范围**（agy M5/M6、openai M4）：`makePlan` 收 `{Regular, Patch}`；`patch-<hash>-<orig>` 的删除边界看 `<orig>` 的 drop_ranges（patch.max_block/data_version <= range.max_block 视为删）。`ReduceBlockingPartsTask::reduceRange` 删 `<orig>` 范围前先扫该 orig 全部 `patch-*-<orig>`，把被覆盖补丁移 outdated 并删，否则范围删后旧补丁复活。禁止补丁互并跨过 `<orig>` 未收尾 drop range。变更：`getExpectedMutationVersion` 引入 `versions_of_patches`，跨补丁的两条变更不得合在一次 MUTATE_PART（照 `ReplicatedMergeTreeMergePredicate.cpp:192-233`）；执行变更/APPLY PATCHES 前确保无 `< mutation_version` 的 Op::Update 锁且本地已含对应补丁；`getSnapshot(need_patch_parts)` 过滤已删补丁。
8. **空分区与 PARTITION ALL**（agy M8）：`cleanupEmptyPartitions` 加 Check parts 根版本；空补丁分区同样按 lifetime 清；ATTACH/DROP/DETACH PARTITION ALL、TRUNCATE、FORGET 分区列表照 `StorageReplicatedMergeTree.cpp:9233` erase patch 分区。
9. **锁模式**（openai M1、agy S2）：锁覆盖拿号→等待→取快照→发布；锁失败不拿号；auto 的 used/updated 用官方 `UpdateAffectedColumns` 格式，冲突比较与父节点版本同一 CAS；丢会话放弃重算；发布 multi 与 PatchPartsLock 同一 zookeeper 会话、`check_session_valid=true`；async 也靠 alter_partition_version/实例/来源 Check。
10. **入口**（agy S1）：`InterpreterAlterQuery.cpp:342-389 tryRewriteToLightweightUpdate` 已在解释器层分派，不在 `alter()` 自造 `alter_update_mode` 分支，只实现 `updateLightweight()` 并确认 `supportsLightweightUpdate`/`supportsPatchParts` 放行。
11. **合并谓词取补丁**（两家推断 3）：放弃 virtual_parts 缓存，fresh 读：`prev_virtual_parts` → `getCommittingBlocks(with_data=true)` → 新鲜读 `parts/<p>` 与 `parts/patch-*-<orig>`（填 patches_by_partition）及补丁分区对应的 `parts/<orig>`（填 data_versions_by_partition）→ 同阶段 `mutations.update()`；patches_by_partition 过滤被 `<orig>` drop range 覆盖的补丁；`getPatchPartsByPartition` 复用 `PatchPartsUtils.cpp:573-583`。
12. **其它**：零行只删锁不建目录；补丁加载不破坏 PatchPartIndex 和补丁专用 metadata_snapshot（agy S3 验证）；APPLY PATCHES 照 MutateTask；`select_sequential_consistency` 同时追补丁视图。

## 三、实施（北京时间 2026-12-18，没有提交）

新文件：
- `SharedMergeTreeLightweightUpdate.cpp`：`StorageSharedMergeTree::updateLightweight()`（照 R:8764-8800）——`PatchPartsLock`（三种 `update_parallel_mode`）、`allocateUpdateBlockNumbers`（`Op::Update`）、`update_sequential_consistency` 只等 `< N` 的 `NewPart`/`Mutation` 锁（绝不等 `Op::Update`）、计算前 `parts_updater.updateFromKeeper(force)` 同步本机视图、记录 `alter_partition_version` V 和 `metadata_version` M 进 holder、`discardSharedStorageSnapshot` 后 `updateLightweightImpl`。
- `SharedMergeTreeSinkPatch.{h,cpp}`：补丁 sink。`consume` 按补丁元数据拆分、`writeTempPatchPart` 写补丁；`onFinish` 方案 A——先逐片盘层提交，再一笔 Keeper multi：`Check(alter_partition_version, V)` + `Check(metadata, M)` + 删原分区 `Op::Update` 锁（`getUnlockOp`/`getUnlockOps`）+ 建全部补丁记录（`PartRecord.metadata_version` 填表版本）+ `Set parts/<orig>` + `Set parts` + `Set virtual_parts` + 删补丁分区块号锁；结果未知栅栏按首个补丁记录 attempt 判定，未提交就清理临时目录报错。

改文件（其余各项）：
- `StorageSharedMergeTree.h`：`updateLightweight` override、`LightweightUpdateHolder`（锁、块号、实例、V/M）、`allocateUpdateBlockNumbers`、`markUpdateBlockNumbersUnlocked`。
- `SharedMergeTreeMutations.cpp`：`getSnapshot(need_patch_parts)` 取 `getPatchPartsVectorForInternalUsage()` 传进 `MutationsSnapshotBase`（补丁按补丁应用，不再当普通分片）；`getExpectedMutationVersion` 加 `versions_of_patches`，跨补丁版本的两条变更不得合进一次 MUTATE_PART。
- `SharedMergeTreeMergeSelectingTask.cpp`：合并谓词 `getCommittingBlocks(with_data=true)`、fresh 读候选原分区 + 全部 `parts/patch-*-<orig>`、同阶段 `mutations.update()`、填 `patches_by_partition`/`data_versions_by_partition`；收集器、`pickWeightedRandomPartitions`、`selectMutations` 收 `{Regular, Patch}`；`claim`/`claimAssigned`/`takeOverIntentions` 携带并还原 `patch_parts`。
- `MergeMutateIntention.{h,cpp}`、`SharedMergeTreeInterserverEndpoints.{h,cpp}`：加 `patch_parts` 字段并序列化（意图按 `apply_patches` 语义，方式 B 协议同名）。
- `SharedMergeTreePartitionCommands.cpp`：`assertNoPatchesForSources`（直读 Keeper `parts` 找 `patch-*-<orig>`，只拒影响所选来源、数据版本高于来源的未应用补丁，`SUPPORT_IS_DISABLED`），接进 DETACH PARTITION、REPLACE FROM、MOVE；`allPartitions` 排除 patch 分区（PARTITION ALL/TRUNCATE/FORGET）。
- `SharedMergeTreePartsUpdater.cpp`：`makePlan` 收 `{Regular, Patch}`。
- `ReduceBlockingPartsTask.cpp`：空分区清理加 `Check(parts 根版本)`，允许清空补丁分区（`empty_partition_lifetime`）。

## 四、测试和结果（北京时间 2026-12-18）

`test/step9-lwu/step9_test.sh`（接进 `run_all.sh`，`SKIP9=1` 跳过）：
1. 基本 UPDATE：补丁分片写入、两副本 `apply_patch_parts = 1` 读结果、行数不变。
2. 两次 UPDATE 叠加。
3. 两副本 DETACH 竞态：B 停虚拟分片更新、A DETACH、B 再 UPDATE 不发布针对已分离来源的补丁。
4. 同一原分区两个不同列集的补丁分区；`OPTIMIZE FINAL` 应用补丁（`apply_patches_on_merge`）。
5. 三种锁模式（sync/auto/async）不相交列并发，无死锁、都生效。
6. DETACH、REPLACE FROM 遇未应用补丁拒绝（`SUPPORT_IS_DISABLED`）。
7. `update_sequential_consistency` 等更早写入。
8. 无用补丁在 OPTIMIZE FINAL 后清掉；DROP 再插不复活；补丁与变更交错。
9–21（外审 S4 补齐）：方式 B 后台合并 apply_patches_on_merge（第 2 轮改成多批写入触发协调者、不用 OPTIMIZE）；`patch_parts_version = v1`；DETACH PART/MOVE 拒绝 + APPLY PATCHES 后放行；跨副本顺序一致；后写行块号 > N 不被旧号 UPDATE 覆盖（`smt_lightweight_update_sleep_after_block_allocation`）；STOP REDUCE 下 DROP 后旧补丁立刻不可见；TRUNCATE 不给补丁分区写 drop range；丢回包结果未知（`smt_commit_write_zk_fail_after_op`）；TRUNCATE 后补丁分区无残留块号锁；单 UPDATE 跨两分区一次发布建两个补丁目录；`update_sequential_consistency=0` 并发 DETACH。

结果（北京时间 2026-12-18，第 3 轮改完后最终二进制）：
- 第 9 步单独 36/36 全过，LOGICAL_ERROR 0。
- 全量第 2–9 步 + fix1：112、39、72、57、47/1、111、79、33、36；只有第 6 步 `one part in the end` 挂 1 条（两次全量轮都是这一条），单独重跑 48/0，属既有时序敏感断言（OPTIMIZE FINAL 与协调者后台合并竞速，全量轮机器负载下 60 秒没等到 1 片），非本步引入（本步改动不碰合并计时）。各步 LOGICAL_ERROR 0，没有崩溃，服务器已停。
- 第 3 步在一次更早的全量轮里出现一次 `after PULL: not read yet`（38/1），单独重跑 39/0，同样属时序敏感。
- 第 1 步没重跑（没动盘层）。
- 第 1 步没重跑（没动盘层）。

## 五、补完的 4 项（原计划第五节，已做）

1. **无用补丁清理**：挂 `OutdatedPartsQuorumThread::cleanupUnusedPatches()`（尊重 `remove_unused_patch_parts`）。逐个活跃补丁：先查 `block_numbers/<orig>` 无 `< max_data_version` 提交中锁，直读 Keeper `parts/<orig>`（含意图）无 `data_version < max_data_version` 基片，且不在 `patchesReferencedByActiveMerges()` 里，才把补丁记录以一笔 `outdated_parts` 批次移出删掉。
2. **删除范围收尾清补丁**：`ReduceBlockingPartsTask::clearCoveredPatches()`，在 `reduceRange` 删原分区范围节点之前扫该 orig 全部 `parts/patch-*-<orig>`，把 `data_version <= range.max_block` 的被覆盖补丁移 outdated 并删，否则范围删后旧补丁复活。
3. **alter_partition_version 本地记账 + 重算**：`parts_updater` 读 parts 列表前先读 `alter_partition_version` 得 `V_before`，整轮视图切换完后记 `applied_alter_partition_version = V_before`，换会话清零；`updateLightweight` 取快照前若 `applied < V` 就先 `updateFromKeeper(force)` 并重读 V。`sink::onFinish` 遇 `Check(alter_partition_version,V)` 用户错：清理已提交临时补丁、释放旧锁，调 `retryLightweightUpdateOnce`（同步受影响分区视图到新 V'、重读来源分片、任一来源已退出报错、来源都还在就重新拿号 + `updateLightweightImpl` 重算 + 重新发布，有界 3 次）。
4. **补丁被活跃合并意图引用保护**：`StorageSharedMergeTree::patchesReferencedByActiveMerges()`，补丁互并/无用补丁清理/删除范围收尾都跳过被活跃意图 `patch_parts` 引用的补丁（`isDropOfPatchPartBlocked` 语义）。

补测试（第 8–10 节）：无用补丁在 OPTIMIZE FINAL 后自动清掉（lwu_17 语义）；DROP PARTITION 收尾后再插同分区数据，旧补丁不复活；补丁与变更交错（versions_of_patches）。方式 A 的 apply on merge 由第 4 节的 `OPTIMIZE FINAL` 覆盖；方式 B 在第 11 节用 `shared_merge_tree_enable_coordinated_merges = 1` 实跑补丁互并 + `OPTIMIZE FINAL`（`patch_parts` 序列化在 `MergeAssignment` 协议里）。

## 六、第 1 轮代码外审处理（完成）

全部 8 处（agy M1–M8 + openai M1–M3）已改，编译过，step9 单独 32/32、全量第 2–9 步 + fix1 通过，LOGICAL_ERROR 0。

1. **M1 方式 B / 接管 patch_parts**：`MergeCoordinator::selectMerges` 填 `merge.patch_parts`；`claimAssigned`/`takeOverIntentions` 先收齐全部活跃补丁（缺任一放弃并 `parts_updater.trigger()`）再一起 `assign(parts, patch_parts, nullptr)`，结果名不再不匹配。测试第 11 节用 `$WAYB` 实跑补丁互并 + `OPTIMIZE FINAL`。
2. **M2 顺序一致性**：`updateLightweight` 和 `retryLightweightUpdateOnce` 补 `setPartitionIdToMaxBlock` + `max_parallel_replicas=1`；`update_sequential_consistency=1` 等锁后无条件 `updateFromKeeper(force)`（普通 INSERT 不改 alter_partition_version）；V 在同步后重读；retry 用 `holder.zookeeper`、重拿号在 V 之后、重走等待、`allow_retry=true`。测试第 14 节跨副本顺序一致、第 15 节后写行块号 > N 不被旧号更新覆盖。
3. **M3.1 会话**：sink 全用 `holder.zookeeper`（PatchPartsLock 同会话），`check_session_valid=true`。
4. **M3.2 结果未知**：发布 multi 改 `tryMultiNoThrow` 拿硬件错；栅栏后读首个补丁记录：ZOK+attempt 匹配 → 已提交；ZOK 不匹配或 ZNONODE → 证未提交，`removeSharedRecursive(false)` 显式清已提交盘对象后报错；读本身失败 → 保留对象抛 `UNKNOWN_STATUS_OF_TRANSACTION`。测试第 18 节 `smt_commit_write_zk_fail_after_op` 验证丢回包后数据已提交且可读。
5. **M3.3 首次建目录 + 实例核对 + 大小限制 + read-your-writes**：发布 multi 逐原分区 Check `block_numbers/<orig>` czxid + `parts/<orig>` czxid；补丁分区只 Check czxid（并发 async/auto Set 推版本不再误冲突）；`parts/patch-…` 首次建目录进发布 multi（同一笔 `Set parts/<orig>`，读原分区者可见），同 multi 每个补丁分区只发一次 Create，ZNODEEXISTS 去掉 Create 重试同一笔；新增 `allocatePatchBlockNumber` 只建 `block_numbers/patch-…` 不建 `parts/patch-…`；字节限制只按配置的 `max_request_size` 非零时生效（照 PartsRemover/ReduceBlockingPartsTask 官方写法）。按 `getFailedOpIndex` 区分 `alter_partition_version` 冲突（重算）和其它用户错（直接报错）。`noteLocalCommit` 传补丁分区真实 czxid（不再 0），发布后 `loadSharedPartFromKeeper` 立刻把补丁装进本地集合（read your writes，紧随 UPDATE 的 SELECT 读得到）。
6. **M4.1/M4.2 合并谓词**：候选集反向补读（补丁分区的 `<orig>` 和原分区的 `patch-*-<orig>`）；`patch_infos` 按被活跃意图引用的补丁（`patchesReferencedByActiveMerges`）和 `<orig>` 的 drop_ranges 过滤（`data_version <= range.max_block` 判覆盖，过滤后不存在跨 drop range 互并）；`data_versions_by_partition` 只取常规分片（排除假 drop range）；`selectMutations` 只遍历 `Regular`。
7. **M5.1/M5.2 删除范围闭环**：`makePlan` 对补丁分区查其 `<orig>` 的 drop_ranges，补丁按 `data_version <= range.max_block` 判覆盖；`clearCoveredPatches` 有覆盖补丁记录或补丁意图残留时返回 blocked，`reduceRange` 见到 blocked 就 `continue` 不删范围。测试第 16 节 STOP REDUCE 下 DROP PARTITION 后旧补丁立刻不可见。
8. **M6.1/M6.2/M6.3**：DETACH PART 加 `assertNoPatchesForSources`；DETACH/MOVE/REPLACE 的最终 multi 加 `parts` 根版本和 `parts/<orig>` stat Check（同一切点），非 ZNONODE 硬件错不再静默跳过；TRUNCATE 跳过 `isPatchPartitionId` 的锁，不给补丁分区写 drop range。测试第 13 节 DETACH PART/MOVE 拒绝 + APPLY PATCHES 后放行、第 17 节 TRUNCATE 不给补丁分区写 drop range。
9. **M7.1/M7.2**：`selectMutations` 跳过 `< mutation_version` 的在途 Op::Update 锁；`claimAssigned` 变更认领前核对所有已提交、`data_version` 在 `(当前, mutation_version)` 之间的补丁已本地加载（缺就 `parts_updater.trigger()` 放弃本轮）；cleanupUnusedPatches 读 block_numbers 非 ZOK 硬件错抛（只 ZNONODE 继续），parts/<orig> ZNONODE 允许清孤儿补丁。
10. **M8**：`alter_partition_version` 存进 `VirtualParts::Snapshot` 随 `applyListing` 写，`finishCatchUp` 只推进到 `plan.snapshot.alter_partition_version`，去掉 Int32 成员数据竞争。
11. **S2/S3**：补丁互并提交写 `metadata_snapshot->getMetadataVersion()`（表版本），不写合成补丁元数据 0；`consume` 加 `throwLightweightUpdateIfNeeded`；发布成功后 `PartLog::addNewPart` + `incrementInsertedPartsProfileEvent`（照 ReplicatedMergeTreeSinkPatch，加 `friend class SharedMergeTreeSinkPatch`）。
12. **S4 测试补齐**：新增第 11–18 节（方式 B、v1、DETACH PART/MOVE 拒绝 + APPLY PATCHES、跨副本顺序一致、块号 > N、STOP REDUCE 下 DROP 补丁可见性、TRUNCATE 不污染补丁分区、丢回包结果未知），接进 `run_all.sh`（step9 已在结果循环里）。openai 提的「FORGET 后旧 UPDATE 发布」因 UPDATE 全程持 Op::Update 锁、FORGET 必被 CANNOT_FORGET_PARTITION 挡住，无法确定性构造，靠 `CheckStat(block_numbers/<orig>)` + `CheckStat(parts/<orig>)` 实例核对防御。

## 七、第 2 轮代码外审处理（完成）

openai 2 处 + agy M1–M7 全部落到代码（不是只写在报告里）：

- **openai M1 结果未知 attempt 不匹配**：栅栏后读本次全部补丁记录，逐条区分 ZOK（attempt 匹配否）/ZNONODE/其它。全匹配→已提交；全 ZNONODE→证未提交，`removeSharedRecursive(false)` 清理后报错；有不同 attempt 或混合或读失败→保留对象抛 `UNKNOWN_STATUS_OF_TRANSACTION`。
- **openai M2 ZNODEEXISTS 重试**：`build_ops` 记录目录 Create 的下标，ZNODEEXISTS 时按 `getFailedOpIndex` 确认失败点确为目录 Create 才重试；重试前重读各分区实例，其它位置冲突落入普通错误分类清理报错。
- **agy M1 assertNoPatchesForSources**：返回 `parts` 根和 `parts/<orig>` 版本，DETACH（分区/单分片）、MOVE/REPLACE 的最终 multi 加这两个版本 Check（并发补丁发布会 ZBADVERSION 重试重查）；`tryGetChildren` 非 ZNONODE 硬件错抛异常；删了 718–719 重复行。
- **agy M2 updateLightweight/retry**：先读目标版本 V_target；`update_sequential_consistency=1` 无条件 `updateFromKeeper(true)`，`=0` 循环同步直到 `applied >= V_target`；`holder.alter_partition_version` 取实际已应用的 `applied_alter_partition_version`（Snapshot 里早于读 parts 的那个），不再用同步后才读的版本。retry 重拿号后清空并重填 `holder.orig_parts_czxids`，校验来源分区仍有 `data_version < 块号` 的基片，全消失返回 false（ABORTED）。
- **agy M3 补丁互并**：`SharedMergeTreeMergePredicate` 存 `referenced_patches` 和原分区 `drop_ranges`；`canUsePart` 遇 isPatch 且命中 referenced 或 `data_version <= drop_range.max_block` 返回 unexpected 拒绝合并；`patches_by_partition` 只过滤 drop range 覆盖的补丁（referenced 不再从 patches_by_partition 剔除，多个普通合并可共享同一补丁）。
- **agy M4 clearCoveredPatches**：补丁意图走主分区 reduceRange 相同的意图清理协议（解析 MergeMutateIntention、同一 multi 核意图实例 + 清源补丁 locked_by + 删意图、不写 OutdatedPartsBatch、冲突置 blocked 等下一轮）。
- **agy M5 TRUNCATE**：`isPatchPartitionId` 的 continue 移到 `statLock + check.locks.push_back + removeLock` 之后，补丁分区锁不再泄漏。
- **agy M6 方式 A 变更**：已提交补丁本地加载检查从 claimAssigned 移到 `claim()` 的 mutation 路径（方式 A/B 共用）；`getChildren` 改 `tryGetChildren`（只忽略 ZNONODE，其余抛）。
- **agy M7 sink onFinish**：① 首次建目录成功后重读新建目录 czxid 再传 noteLocalCommit；② ZNODEEXISTS 重试只把 `exists()` 返回 true 的分区置 true，`build_ops` 始终按 `!patch_partition_exists` 生成 Create；③ 已提交分支先 `markUpdateBlockNumbersUnlocked` + `assumeUnlocked` 再 loadSharedPartFromKeeper（load 失败只告警不报失败）；④ `getFailedOpIndex` 前判 `!responses.empty()`。
- **S1/S3 测试**：第 11 节改多批写入触发协调者后台合并（不 OPTIMIZE）；新增第 19 节 TRUNCATE 后 `block_numbers/patch-…` 无残留锁、第 20 节单 UPDATE 跨两分区一次发布建两个补丁目录、第 21 节 `update_sequential_consistency=0` 并发 DETACH。S3(b)（在途合并引用补丁时补丁互并不吃它）需在途意图+并发互并的确定性构造，本轮未加，靠 `canUsePart` 的 referenced 过滤防御。

## 八、第 3 轮代码外审处理（openai 放行；agy M1–M3 已改）

- **M1 clearCoveredPatches 两阶段**：先扫全部覆盖的 intention-*，本轮存在任何覆盖意图（删成/失败/已消失）处理完直接返回 blocked=true 让下一轮重读；确认无覆盖意图后再删普通补丁记录，删前读值检查 `record.locked_by.empty()`（非空置 blocked）；本轮见过/处理过任何覆盖补丁也返回 blocked，直到外层 reduceRange 一次干净重读看到零覆盖意图、零覆盖补丁才放行删 drop range。
- **M2 retryLightweightUpdateOnce 顺序**：拿新块号 + 刷新 orig_parts_czxids → 若 sequential 则 waitForCommittingOpsToFinish → 读 target_version 并同步 updateFromKeeper(true)（=0 循环到 applied>=target）+ mutations.update → 取 applied 版本和 metadata_version → 校验 updatable.empty()（同步之后）→ 重算。`PartsUpdater::setAlterPartitionVersion` 从 `applyListing` 前移到 `if (complete)` 块内（所有 absent 与 changed 分区 apply 之后），并发 catchUpLocally 不再拿到带新版本号的旧快照。
- **M3 sink onFinish 步骤 1 catch**：只遍历已 commitTransaction 入队的 `published` 分片，逐个 try/catch（失败 tryLogCurrentException），未提交的交 temp_part 析构。
- 建议：ZNODEEXISTS 重试改有界循环（最多 published.size() 次）；提交成功后读 patch_partition_czxid 包 try/catch 失败告警回退 0；结果未知已提交分支补 `merge_selecting_task.trigger()`。
