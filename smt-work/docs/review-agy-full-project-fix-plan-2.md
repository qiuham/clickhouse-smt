# 全项目审查修复计划评审（第 2 轮）

- 评审对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 第五节、`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan-detail.md`。
- 核实方式：只读对照 `ClickHouse-official`（`smt-official` 分支 `HEAD 66c851b3b`）源码。
- **总体结论：不放行（2 项阻塞点必须先写清才能开写：F12 补丁处理口径、F9 方案 2 护栏 a 的 3 处关键闭环细节；其余 F1、F2、F3a/F3b、F5、F10、F11 全部放行，附 2 处 `plan.md` 与 `detail.md` 口径同步建议）。**

---

## 一、必须改的阻塞项（2 项）

### B1（对应 F12 / M17.1 补丁半条）：不能在 `forgetPartition` / `cleanupEmptyPartitions` 中直接“清理” `parts/patch-*-<p>` 记录，否则会泄漏 S3 对象或破坏在途补丁合并
- **位置**：`plan.md:53`；对照 `src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:1128-1160`、`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:104-156`、`src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:236-318`、`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:215-228`。
- **方面**：1（逻辑漏洞 / S3 对象泄漏 / 并发边界）
- **问题**：`plan.md:53` 写的是“删 `block_numbers/<p>` 前**检查并清理** `parts/patch-*-<p>`”，未限定清理方式。`parts/patch-*-<p>` 里的补丁分片记录对应 S3 活对象，且可能正被补丁互并意图加了 `locked_by` 或被 `SELECT` 读取。如果 `forgetPartition` 或 `cleanupEmptyPartitions` 直接 `Remove` 补丁节点而不经 `OutdatedPartsBatch` 与 `locked_by` 检查，会**泄漏 S3 对象**或与补丁合并/读端竞态。
- **必须改法（明确为“阻挡而非裸删 + `Check(parts)` 防并发”）**：
  1. **`ReduceBlockingPartsTask::cleanupEmptyPartitions()`**（`ReduceBlockingPartsTask.cpp:104-147`）：
     - 已有 `parts_root_stat`（`:105`）和 `Check(table_path / "parts", parts_root_stat.version)`（`:139`）。
     - 对 `!isPatchPartitionId(partition_id)` 的空分区，在 `:125` 之前列 `table_path / "parts"`（顺手拿到 `parts_root_stat`），对每个属于该分区的 `patch_p`（`isPatchPartitionId(child) && getOriginalPartitionIdOfPatch(child) == partition_id`），检查 `parts/<patch_p>` 和 `block_numbers/<patch_p>`：
       - 若任一非空（存在补丁分片、补丁意图或块号锁），**直接 `continue` 本轮跳过清理原分区 `p`**，交由已有的 `OutdatedPartsQuorumThread::cleanupUnusedPatches` 安全转入 `outdated_parts/`（含 `locked_by` 检查与 S3 回收）；
       - 等所有 `parts/<patch_p>` 均为空后，再删原分区 `p`，且已有 `Check(table_path / "parts", parts_root_stat.version)` 保证提交期间不会有新补丁写入（`SharedMergeTreeSinkPatch.cpp:228` 每次发布均 `Set(parts)` 推高版本）。
  2. **`StorageSharedMergeTree::forgetPartition()`**（`SharedMergeTreePartitionCommands.cpp:1128-1155`）：
     - 同样先读 `table_path / "parts"` 的子节点和 `parts_root_stat`，检查所有归属 `partition_id` 的 `patch_p`：
       - 若任一 `parts/<patch_p>` 或 `block_numbers/<patch_p>` 非空，**绝不裸删记录**，直接抛 `CANNOT_FORGET_PARTITION`（与 `:1136` 原分区非空一致；如需便捷性，可在报错前调用一次与 `cleanupUnusedPatches` 同逻辑的“经 `outdated_parts` + 核 `locked_by`”安全移除，但移除不净仍须抛 `CANNOT_FORGET_PARTITION`）；
       - 在 `forgetPartition` 的删除 multi（`:1145-1152`）中补上 `Check(table_path / "parts", parts_root_stat.version)`，防止并发 `LightweightUpdate` 在检查与删除之间建新补丁目录或发新补丁（遇 `ZBADVERSION` 计重试并重检）。

### B2（对应第五节第 6 点 F9 方案 2）：护栏 a 吸收时漏了 3 处关键闭环细节，按现稿实现会留洞
- **位置**：`plan.md:54-61`；对照 `review-agy-f9-options.md` 第一节、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:119-128, 1089-1096`、`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:184, 219`。
- **方面**：1（逻辑漏洞 / 并发与截断闭环）
- **逐处缺口与必须改法**：
  1. **缺口 1（快路径判据写死 `==` 会造成假失败，应为 `<=`）**：
     - `plan.md:56` 写“核对该节点值 **==** 分片结构版本”，紧接着慢路径又写“值 **≤** 分片版本则重读重发”，前后矛盾。
     - `applyStructureVersion` 先改本机内存（`:1089`）、后写 Keeper `replicas/<r>/metadata_version`（`:1096`）。此空档内新启动的 INSERT 分片已是 `v1`，而 Keeper 节点仍是 `"0"`（`val < part_v`）。此时 `truncate()` 看到的 `min_replica = 0 <= 1` 绝不可能截断 `> 1` 的 ALTER，因此快路径条件必须是 **`val <= part_v`**（携带 `Check(replicas/<r>/metadata_version, stat.version)`）。
  2. **缺口 2（慢路径漏了 `max_truncated_alter_version`，无法区分“纯结构 ALTER 无条目”与“RENAME/DROP 条目已被提前截断”）**：
     - `plan.md:56` 只写“更大则核对 `alter_version > 分片版本` 的 ALTER 记录还在、带 CheckStat 提交，已截断报 ABORTED”，没有写**如何证明“已截断”**。
     - 反例：一个在 `v0` 打开的长流式 INSERT，期间发生 `v0 -> v1` 的 `RENAME COLUMN`（`M1`），随后 `replicas/<r>/metadata_version` 推进到 `v1` 且 `truncate()`（如 `finished_mutations_to_keep = 0` 或后续又过了 100 条变更）把 `M1` 删掉，此时 `mutations/` 下没有任何 `alter_version > 0` 的条目。慢路径列 `mutations/` 看到空集合，若无截断水位记录，就会误以为 `v0 -> v1` 是纯结构 `ADD COLUMN` 并直接提交 `P(v0)`，导致 `RENAME` 历史静默丢失！
     - **必须补入**：`truncate()` 每次删除任一 `entry.isAlterMutation()` 时，在同一 multi 中原子更新单调递增的 **`max_truncated_alter_version`**（例如独立节点 `{table}/mutations_truncated_alter_version` 以保持 `{table}/mutations` 节点数据同 RMT 为空，或存入 `{table}/mutations` 数据，标 `【推断】`）。慢路径严格按 **① 先列 `mutations/` 读取所有 `alter_version > part_v` 的条目与 stat → ② 再读 `max_truncated_alter_version`** 的顺序执行：若 `max_truncated_alter_version > part_v`，立刻 fail-closed 报 `ABORTED`；否则把步骤 ① 读到的条目全带 `CheckStat` 提交。
  3. **缺口 3（轻量更新补丁的发布 Check 方式未定清）**：
     - `plan.md:58` 把 `patch/轻量更新` 排在“后三者（ATTACH/REPLACE/MOVE）”之外，`plan.md:60` 仅说把 `PartRecord.metadata_version` 改成本地版本，但没有说明 `SharedMergeTreeSinkPatch.cpp:184` 现存的 `Check(table_path / "metadata", holder.metadata_version)` 怎么改：
       - 若删掉 `:184` 的 `Check({table}/metadata)` 并改为走与 INSERT 相同的**护栏 a**（`Check(replicas/<r>/metadata_version)` + 慢路径 `CheckStat`），则 M12 窗口内轻量更新也能正常工作且受截断保护（与 `:58` 分组一致）；
       - 若保留 `:184` 为 `Check({table}/metadata, local_v)`（并在生成补丁前核对 `local == keeper`），则轻量更新同 ATTACH/REPLACE/MOVE 一样在 M12 期间拒绝，也安全，但 `:58` 应改写为“后四者”。
     - 计划须明确二选一（推荐改走护栏 a，与 `:58` 一致）。
  - **附带实现提醒（窗口 1）**：`SharedMergeTreeMutations::Snapshot::getColumnsChangedOnFly()`（`SharedMergeTreeMutations.cpp:119-128`）也要一并遍历新的表级 `alter_mutations_by_version`，且 `alter_mutations_by_version` 须排除 `is_killed` 条目。

---

## 二、其余第 1 轮阻塞项与改动复核（均放行）

### 1. B1（F1 热重载连接池）：**放行**（1 处文档口径同步）
- 已核对 `Context.cpp` 全部 17 处 `zookeeper_mutex` / `zookeeper_pool_mutex` 加锁点（`:1270/:1278`、`:6283/:6287`、`:6631`、`:8645/:8657`），全仓不存在先锁 `zookeeper_pool_mutex` 再锁 `zookeeper_mutex` 的路径，因此 `detail.md:41,53` 与 `detail.md:76-79` 的“先 `zookeeper_mutex` 再 `zookeeper_pool_mutex`”无死锁，且比放锁后再取更好地堵住了“复制旧配置后热重载清槽、随后按旧配置重建”的 TOCTOU 窗口。
- 用主会话 `!shared->zookeeper || shared->zookeeper->configChanged(*config, config_name)` 判断彻底解决 `/pool_<N>` 误判；`generation` 仅在建出新会话时 `++`；失败不改代号、旧会话锁外 `finalize`；测试用例覆盖换地址、改无关配置（`ReadonlyReplica == 0`）、错地址恢复。
- **文档小修正**：`plan.md:47` 仍写着“先放 `zookeeper_mutex` 再取 `zookeeper_pool_mutex`”，与 `detail.md:53, 76-79` 不一致，请同步改为“先 `zookeeper_mutex` 再 `zookeeper_pool_mutex`（取完配置立刻放 `zookeeper_mutex`）”。

### 2. B2（F3a `deduplication_hashes` 与 F3b `memo_ids`）：**放行**（2 处细节同步）
- **执行位置改进很好**：放进已有的 `OutdatedPartsQuorumThread::runImpl()`（复用 `cleanup_delay_period` 与 `SYSTEM STOP CLEANUP`、避开 leader 选举 watch 风暴）并以 `storage.parts_update_leader.isLeader()` 门控，比挂在 `PartsUpdateLeader::run()` 更干净。
- **F3a**：直接调官方 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`，布局与语义逐项对齐。
  - **小遗漏同步**：`plan.md:48` 写了“leader 失效时清空节点缓存”，但 `detail.md:187-206` 伪代码漏了 `else cached_stats_for_deduplication_hashes.clear();`（及 `stop()` 时清空），实现时补上即可。
- **F3b**：纯 Keeper `ctime` 取所有桶中最大 `ctime` 当“现在”，无本机时钟偏差风险，测试（`detail.md:351`）已配套在过期后再插 1 行推进时间；关桶 `CheckStat(version, czxid) + Set("closed", version)`、分批删子节点校验 `closed_version + czxid`（删除子节点只改 `cversion`/`pzxid` 不改 `version`，实查可用）、删桶带 `closed_version + czxid`，与 `SharedMergeTreeSink.cpp:586-617` 的先读 M 后读 B 核对协议完全自洽。
  - **文档小修正**：`plan.md:48` 写“ctime / mtime”，实际 `detail.md:246` 统一只用桶的最大 `ctime`（不用 `mtime`），顺手对齐文字即可。

### 3. F2、F5、F10、F11：**全部放行**
- **F2**：补齐 `SharedMergeTreePartitionCommands.cpp:1232, 1377` 一并改 `castStorage`，完整对齐 RMT。
- **F5**：已更正字段名为 `is_readonly_metric_set`（`StorageSharedMergeTree.h:524`）。
- **F10**：已补齐 `:451` 与 `:508` 两处 `bypass_metadata_cache = true`。
- **F11**：`detail.md:359-484` 完整覆盖全部 3 个调用方（`dropPartitionById`、`replacePartitionFromById`、`movePartitionToTable`），`std::optional` 返回值在编译期强制处理 `ZNONODE`、区分分区不存在与记录不存在、沿用 `MAX_RETRIES = 1000` 和 `ABORTED`，压力测试加日志/事件计数断言验证窗口真被命中，非常扎实。
