# 第 8 步代码外审（第 1 轮，AGY）

- 审查基线：`ClickHouse-official` 分支 `smt-official`（基于 `8fcdf46e7` 的未提交改动；6 个新文件 + 22 个修改文件）
- 对照材料：`docs/2026-12-18-step8-alter-mutation-report.md`、`docs/2026-12-16-smt-core-official-design.md`（5.7、5.8、5.12 节）、`docs/review-{agy,openai}-step8-plan-1.md`、`test/step8-alter/step8_test.sh`
- 结论：**不放行**

本轮检出 **8 处必须改（M1–M8）**，涵盖跨变更版本合并致数据损坏（M1）、连续两次 ALTER 永久死锁（M2）、漏挂 `<表>/metadata` watch 致纯结构 ALTER 延迟 1 小时（M3）、落后副本执行 ALTER 自死锁（M4）、写副本版本号失败后永久卡死（M5）、结果未知误判致变更重复执行（M6）、ReplicaSet 缓存竞态与串行 N 次 RTT（M7）、写时结构转换遇 `DROP + ADD`/`DROP + RENAME` 数据错乱（M8）。已知留到第 10 步的变更类 `sync = 2/3` 远端等待及缺官方故障点的丢回包测试不作放行阻塞项。

---

## 一、代码逻辑漏洞、边界与并发

### 必须改

#### M1 [数据损坏] `SharedMergeTreeMergePredicate` 仍挂占位 `NoMutations`，普通合并会跨变更版本合并分片
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:58-82, 114-117`
- **问题**：`SharedMergeTreeMergePredicate` 仍继承 `DistributedMergePredicate<ActiveDataPartSet, NoMutations>`，且基类成员 `mutations_state_ptr` 从未赋值（恒为 `nullptr`），导致 `DistributedMergePredicate::canMergeParts()`（`src/Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h:121-133`）完全跳过变更版本一致性检查。
- **后果**：
  1. 变更 `v = 2` 尚未完成时，变更前分片 `0_1_1_0` 与变更后新写入分片 `0_3_3_0` 可被合并为 `0_1_3_1`（`data_version = min_block = 1 < 2`），随后变更 `v = 2` 会错误作用于原本在变更后插入的 `0_3_3_0` 行（如 `DELETE` 误删新行、`UPDATE x = x + 1` 误改新行）。
  2. 已变更分片 `0_1_1_0_2` 与未变更分片 `0_0_0_0` 合并为 `0_0_1_1`（`data_version = 0 < 2`）后，`v = 2` 会对 `0_1_1_0_2` 的行重复执行第二次。
- **改法**：在 `SharedMergeTreeMutations` 补齐 `getCurrentMutationVersion` / `getNextMutationVersion`（照 `src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp:2012-2039`），替换 `NoMutations` 并正确设置 `mutations_state_ptr`。须严格遵循 `DistributedMergePredicate.h:58-75` 的读取顺序证明：在读 `committing_blocks` **之后**再同步/快照变更视图（与 fresh `virtual_parts` 同阶段），防止在途变更漏检。

#### M2 [永久死锁/活锁] 前一个带数据变更的 ALTER 未完成时发起第二个 ALTER，整表变更/合并/写入永久卡死
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:163-165, 318-319`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:832-851`、`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:415, 510-525`
- **复现路径**：
  1. `ALTER 1`（如 `MODIFY COLUMN n UInt32`，`alter_version = 1`）把 Keeper `metadata` 推进到 `v1` 并创建变更 `M1`，在 `:510` 释放 `table_lock_holder`、装好本地 `v1` 后等待 `M1` 完成（或使用 `alter_sync = 0` 直接返回）。
  2. 在 `M1` 尚未改完所有分片前，任意已在 `v1` 的副本执行 `ALTER 2`（例如纯元数据 `ADD COLUMN w` 或另一个 `MODIFY COLUMN`），将 Keeper `metadata` 推进到 `v2`。
  3. 所有副本的 `applyStructure()`（`SharedMergeTreeMutations.cpp:840`）见 `entry.alter_version == local_version (1)` 且 `!is_done`，按 `AltersSequence` 停在 `local_version = 1`。
  4. 此时 `M1` 执行分片变更：`prepare()`（`SharedMergeTreeMergeMutateTask.cpp:163`）要求本地结构必须为 `v1`，但 `commit()`（`:319`）带了 **`Check(<表>/metadata, 1)`**；而 Keeper `metadata` 已是 **`v2`**，提交**每次必报 `ZBADVERSION` 失败**！
  5. `M1` 永远提交不了 → 永远不 `is_done` → `applyStructure()` 永远不推进到 `v2` → `ALTER 2` 永不生效，且所有后续 `INSERT` 遇 `Check(metadata, 1)` 失败进入 `convertToCurrentStructure()` 死等 `local_version != 1` 直至超时，整表锁死。
- **改法**：对 `is_mutation && intention.alter_version != -1` 的 ALTER 数据变更提交，不应再带 `Check(<表>/metadata, local_version)`——提交 multi 已有 `Check(entry_path, entry_version)` 保护 `M1` 本身（`M1` 未完成时连续前缀截断不可能截掉 `M1` 及后续任何 ALTER 条目），产出分片带 `metadata_version = alter_version` 亦符合设计（与 RMT 一致）。同时需核对被 `M1` 停在 `v1` 期间的普通合并与普通数据变更不会与 `Check(metadata)` 冲突（或同样不跨越未完成的 ALTER 推进）。

#### M3 [漏挂 watch] `<表>/metadata` 未注册 watch，纯结构 ALTER 在其他副本上会被拖到空闲周期（默认 1 小时）
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:224-226, 825`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:163, 184`
- **问题**：`updateImpl()` 只在 `{table}/mutations` 挂了 `getWatch`（`:225`）；`applyStructure()`（`:825`）使用普通 `zookeeper->get({metadata, columns})`，**全程没有在 `{table}/metadata` 上挂任何 watch**。纯元数据 ALTER（如 `ADD COLUMN`）只改 `metadata` 和 `columns`，不碰 `mutations` 与 `virtual_parts`。
- **测试为何漏检**：`test/step8-alter/step8_test.sh:13` 的 `$FAST` 设置了 `cleanup_delay_period = 1`，让 `OutdatedPartsQuorumThread` 每秒调用 `mutations.truncate()` → `mutations.update()`（`OutdatedPartsQuorumThread.cpp:272`、`SharedMergeTreeMutations.cpp:704`），巧合掩盖了漏挂 watch。在默认配置（`cleanup_delay_period = 30s`）、`finished_mutations_to_keep = 0`（`truncate()` 第 700 行提前返回）或存在 cutoff 内失活副本（`OutdatedPartsQuorumThread.cpp:268` 跳过 `truncate()`）时，其他副本最长会卡满 `shared_merge_tree_idle_parts_update_seconds`（默认 **3600 秒**）才看到纯结构 ALTER。
- **改法**：在 `updateImpl()` 头部与 `mutations` 一起在 `{table}/metadata` 上挂 watch（在读取 `metadata`/`columns` 之前调用 `getWatch` / `existsWatch`）。

#### M4 [自死锁] `StorageSharedMergeTree::alter()` 持有非递归 `table_lock_holder` 时调用 `mutations.update()`，落后副本执行 ALTER 必自死锁
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:327, 386, 510`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:340, 869`
- **问题**：`InterpreterAlterQuery` 持 `IStorage::AlterLockHolder`（`std::unique_lock<std::timed_mutex>`，非递归，`src/Storages/IStorage.h:359`）进入 `alter()`；在 `:510` 释放前，`:386` 调用 `mutations.update(zookeeper, {})` → `:340` `applyStructure()` → 若本副本结构落后于 Keeper，`:869` 在**同一线程**再次调用 `storage.lockForAlter(timeout)`。
- **后果**：落后哪怕 1 个版本的副本收到任意 ALTER，都会在本线程自死锁卡满 `lock_acquire_timeout_for_background_operations`（默认 60 秒），报 `DEADLOCK_AVOIDED` 被 `updateImpl:342` 吞掉后再走一轮 `tryMulti` 才返 `CANNOT_ASSIGN_ALTER`。
- **改法**：将 `applyStructure()` 从 `mutations.update()` 中拆出（见第二节结构审查），或给 `update()` 增加 `bool apply_structure` 控制开关，在 `alter()` 持锁期间只拉变更条目、不调 `applyStructure()`。

#### M5 [状态永久落后] `applyStructureVersion()` 改完本地结构后若更新 `replicas/<r>/metadata_version` 失败，Keeper 中版本号将永久卡在旧值
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:827, 874-889`
- **问题**：`applyStructureVersion()` 先在 `:874` 调用 `storage.setTableStructure(..., version)` 升级本地 `InMemoryMetadata` 到 `version`，再在 `:888` 发 `zookeeper->multi(ops)` 更新 `replicas/<r>/metadata_version`。若 `:888` 因 Keeper 断线/超时失败，下一轮 `applyStructure()` 在 `:827` 看到 `latest_version <= local_version` 直接 `return`，再也不会补写 `replicas/<r>/metadata_version`。
- **后果**：其他副本的 `alter_sync = 2/3` 及 `mutations.truncate()` 会一直认为该副本落后，永久阻塞直到下次 ALTER 或本副本重启。
- **改法**：记录已成功写入 Keeper 的 `published_replica_metadata_version`（Keeper 会话重建时重置）；每次 `applyStructure()` 即使 `latest_version <= local_version`，只要 `published_replica_metadata_version < local_version` 也补写 `replicas/<r>/metadata_version`（及按需写 `metadata`/`columns`）。

#### M6 [结果未知误判致变更重复执行] `decideEntryCreated()` 存在 TOCTOU 竞态，且误信本地 `finished_mutations_to_keep == 0`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:209-236`
- **问题**：
  1. **TOCTOU 窗口**：`:212` 的 `readMutationsVersion()` 先读出 `min_sequence`，`:214` 重新 `getChildren()`，`:224` `tryGet()`。若在 `:212` 与 `:224` 之间发生截断、将刚创建的条目连同前缀删掉（`:226` 静默忽略 `ZNONODE`），`:232` 仍拿 `:212` 过期的 `min_sequence <= max_sequence_before + 1` **误判 `created = false` 并重发**，导致非幂等变更（如 `UPDATE x = x + 1`）执行两次。
  2. **本地设置误用**：`:231` 用本副本的 `finished_mutations_to_keep == 0` 推导 `nothing_truncated = true`。但 `finished_mutations_to_keep` 是**本地设置**（`:350` 不复制），其他副本可能保持默认值 `100` 并已完成截断，同样会误判 `created = false` 并重复执行。
- **改法**：
  - 删除 `nothing_truncated` 对本地 `finished_mutations_to_keep == 0` 的判断；
  - 扫描 `candidates` 时若任一 `values[i].error == ZNONODE`（或硬件错）不得判“未建”；且在**扫描完所有 `candidates` 之后**再做一次 `getChildren` 核对当前最小序号仍 `<= max_sequence_before + 1`（前缀截断单调递增，扫描后再满足该不等式才能证明扫描前至扫描结束均未截断到新序号），否则抛 `UNKNOWN_STATUS_OF_TRANSACTION`。

#### M7 [并发竞态与性能退化] `SharedMergeTreeReplicaSet::get()` 拆锁导致 `cached`/`changed` 错配与死会话回填，且按副本数发 N 次串行 RTT
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp:44-62, 87-113`
- **问题**：
  1. `read()` 在 `:110-111` 持锁更新 `changed = new_changed` 后放锁，`get()` 在 `:59-60` 再次拿锁更新 `cached = snapshot`。并发两个 `get()` 交错完成时，旧 `snapshot` 可能覆写 `cached` 而搭配新 `changed = false`，导致过期快照持续命中缓存。
  2. 若 `SharedMergeTreeRestartingThread` 在 `read()` 放锁与 `get()` 拿锁之间调用 `invalidate()`（`SharedMergeTreeRestartingThread.cpp:155`），基于已失效旧会话的快照与旧 watch 会被回填进 `cached`。
  3. `:89-95` 在循环内同步逐个调 `zookeeper->existsWatch(active_paths[i], ...)`，将原先 1 次批量异步 `exists(paths)` 退化为 **N 次串行 Keeper RTT**（集群副本增多时放大 `OutdatedPartsQuorumThread`、`MergeCoordinator`、`waitForReplicasMetadataVersion` 延迟）。
- **改法**：在 `read()` 末尾同一把锁内原子更新 `cached` 与 `changed`，并引入单调 `generation`（`invalidate()` 递增，`read()` 发现 `generation` 变化则不回写 `cached`）；`existsWatch` 改为先批量发出异步请求（`asyncTryExists` 等）再统一收集结果。

#### M8 [写时结构转换数据错乱] `SharedMergeTreeSink::convertToCurrentStructure()` 遇 `DROP + ADD` 同名列或 `DROP + RENAME` 保留已删旧列，且先填默认后强转会冲突
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:236-269`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:158-171`
- **问题**：
  1. `convertToCurrentStructure()` 只按 `getRenames()` 做重命名，**不按版本顺序处理中间的 `DROP COLUMN`**：
     - 若版本间发生 `DROP COLUMN a` + `ADD COLUMN a Int32 DEFAULT 42`，`:249-251` 会保留旧 `a`（写入旧数据或强转失败，而非新列默认值）。
     - 若发生 `DROP COLUMN a` + `RENAME COLUMN b TO a`，`:239` 因 `block.has("a")` 为真直接跳过重命名，静默保留已删的 `a` 而丢弃 `b` 的数据。
  2. `:253-254` 先跑 `addMissingDefaults()` 再在 `:259-263` `castColumn()`：若新列 `DEFAULT` 表达式引用了同期被 `MODIFY COLUMN` 改型的已有列，会因类型不匹配报错。
  3. 若本副本在 `:222` 刚推进到 `current` 并写完 `replicas/<r>/metadata_version`，另一线程随后刷新掉已被截断的 ALTER 条目，`:238` 的 `getRenames()` 可能漏掉重命名。
- **改法**：按 `alter_version` 顺序收集区间内所有 ALTER 变更命令（至少同时涵盖 `DROP_COLUMN` 与 `RENAME_COLUMN`），先按序执行 `DROP`/`RENAME`，再对保留下来的已有列先 `castColumn` 到新类型，最后 `addMissingDefaults`；若发现期间存在 `alter_version` 间隙且对应 ALTER 条目已不可见，应拒绝静默继续（或直接报错让客户端重试）。

---

### 建议

1. **S1 [逻辑缺陷] `takeOverIntentions()` 未适配 `mutate` 意图，接管后总是白做一次 multi 再释放**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:705-720`
   - 问题：`future_part->assign(std::move(parts), {}, nullptr)` 算出的是普通合并结果名（无 `mutation` 后缀），对 `intention.isMutation()` 永远不等于 `intention.result_name`，导致接管变更意图必然走放弃释放路径，还打印误导日志 `"its sources are not all here or not all locked by it"`。
   - 建议：`if (intention.isMutation())` 分支复用 `makeMutationFuturePart`（并检查 `alter_version == local_metadata_version` 及 `getExpectedMutationVersion`），不满足则不发起无意义的接管 multi、直接按死亡执行者释放。

2. **S2 [方式 B 并发边界] `claimAssigned()` 未核对 `alter_version` 与本副本结构版本一致**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:507-518`
   - 问题：协调者在 `selectMutations()`（`:438`）只核对了协调者自己的 `local_metadata_version`；工作副本在 `claimAssigned()` 只核对 `expected->mutation_version`，未核对 `expected->alter_version == assignment.alter_version` 及 `assignment.alter_version == local_metadata_version`，落后工作副本抢下意图后会在 `prepare()`（`SharedMergeTreeMergeMutateTask.cpp:163`）立刻 `ABORTED` 释放，徒增 Keeper 冲突。

3. **S3 [错误处理边界] `truncate()` 与 `waitForReplicasMetadataVersion()` 对非 `ZOK` 错误静默跳过**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:748-758, 768-776, 786-790`、`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:555-558, 574-577`
   - 问题：`truncate()` 读 `replicas/<r>/metadata_version` 遇 `ZNONODE` 或硬件错时跳过（等效当作 `INT32_MAX`），可能过早截断 ALTER 条目；读 `parts/`、`outdated_parts/` 遇硬件错也被 `continue` 吞掉；`waitForReplicasMetadataVersion()` 遇非 `ZOK` 错误直接当作“未落后”返回成功。
   - 建议：硬件错误一律抛出；`truncate()` 读不到活跃副本版本号时保守置 `-1`；`waitForReplicasMetadataVersion()` 遇 `ZNONODE` 复核副本状态而非直接放行。

4. **S4 [重启上线顺序] `tryStartup()` 先加载新结构分片、后异步 `applyStructure()`，存在短暂用旧结构读新分片窗口**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:160-165`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:817`
   - 问题：离线期间发生过 ALTER 的副本重启时，`loadReplicaFromKeeper` 把内存结构标为旧 `replica_version`，`tryStartup()` 先 `updateFromKeeper(true)` 装入新结构分片并置 `parts_loaded_once = true` 对外可读，之后才异步 `parts_updater.trigger()` 去追结构。
   - 建议：`applyStructure()` 的守卫改用 `startup()` 完成标志（而非 `parts_loaded_once`），在 `tryStartup()` 中先同步追结构再加载分片或至少在 `parts_loaded_once = true` 前追完结构。

5. **S5 [跨机时钟风险] 空分区自动清理用本机墙钟减 Keeper 节点 `mtime`/`ctime`**
   - 位置：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:117-121`
   - 问题：`parts_stat.mtime` / `ctime` 来自 Keeper 时钟，`time(nullptr) * 1000` 是本机墙钟；时钟偏移超过 `lifetime` 会误删或滞后。
   - 建议：参考 `OutdatedPartsQuorumThread.cpp:190-198` 的失活计时做法，按分区 `(czxid, version, cversion, pzxid)` 在本地记首次观察为空的单调时钟时间。

6. **S6 [计划兑现遗漏] `IN PARTITION <expr>` 未按设计 5.7 第 4 条和报告第二节第 4 条改写为 `IN PARTITION ID`**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:248, 435`
   - 问题：报告第二节第 4 条写明“同意：`IN PARTITION` 先换分区 ID 再存，在 SMT 私有代码里做”，但实际代码直接存了原 `commands`，未将分区表达式改写为 `PARTITION ID`。若表达式依赖发起端会话设置或时区，后台 `MutateTask.cpp:3791` 重算 `getPartitionIDFromQuery` 可能与发起端不一致。

7. **S7 [官方行为对齐] `StorageSharedMergeTree::alter()` 未像 RMT 一样拦截 `MODIFY SETTING table_readonly`**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:348-374`
   - 官方依据：`src/Storages/StorageReplicatedMergeTree.cpp:467-468, 6879-6886`、`src/Storages/MergeTree/MergeTreeSettings.cpp:2417-2432`。若 SMT 同样不支持 `table_readonly`，应在建表和 `alter()` 统一拒绝，避免混在普通 ALTER 中绕过；若要支持，则写/合并/分区命令均需接上检查（目前未接）。

8. **S8 [测试缺口] `test/step8-alter/step8_test.sh` 需补齐关键回归**
   - 默认 `cleanup_delay_period`（或 `finished_mutations_to_keep = 0`）下的纯结构 ALTER 跨副本传播（覆盖 M3）；
   - 未完成变更期间并发普通合并（覆盖 M1）；
   - `ALTER 1`（带数据变更未完成）+ `ALTER 2` 连续下发（覆盖 M2）；
   - 落后副本发起 ALTER（覆盖 M4）；
   - 并发写入期间 `DROP + ADD` 同名列与 `DROP + RENAME`（覆盖 M8）；
   - `IN PARTITION` 作用域变更、变更失败展示于 `system.mutations` 及 `mutations_sync = 1` 报错、接管变更意图（覆盖 S1/S6）。

---

## 二、官方做法接续 vs 自造（含 ReplicaSet 与 metadata watch 专项结构审查）

### 1. 官方代码接续得当之处
- **官方文件最小挂接**：仅在 `src/Storages/MergeTree/MergeTreeData.cpp:6256-6263, 6304-6310` 增两处 `#if CLICKHOUSE_CLOUD` 接入官方已有的 `MergeTreeSettings::isSMTReadonlySetting`（`src/Storages/MergeTree/MergeTreeSettings.cpp:3185-3200`），克制准确。
- **核心机制复用**：直接复用官方 `AlterCommands`、`ReplicatedMergeTreeTableMetadata`、`MutateTask`、`IMutationsSnapshot`、`EphemeralLocksInAllPartitions`、`CompactionStatistics::getMaxSourcePartBytesForMutation`，并按官方 `StorageReplicatedMergeTree.cpp:7760-7836` 对齐了 `alter_sync = 2` 下 `replication_wait_for_inactive_replica_timeout = 0` 报 `UNFINISHED` 的语义。

### 2. 专项结构审查：`SharedMergeTreeReplicaSet`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.{h,cpp}`
- **官方依据**：
  - `src/Storages/MergeTree/MergeTreeSettings.cpp:1680-1684`：`shared_merge_tree_replica_set_max_lifetime_seconds`（默认 1800s）明确约定：“*How often replicas will try to update replica set in background. Next run is jittered uniformly in [0, value] seconds. Exception: value = 0 does not follow that contract; the implementation applies a minimum of 200 ms, so the next run is jittered in [0, 200] ms.*”
  - `src/Common/ProfileEvents.cpp:1397, 1432-1434`：`SharedMergeTreeReplicaSetUpdateTaskRuns`（明确对应后台任务 `updateReplicaSetTask`）、`SharedMergeTreeReplicaSetUpdatesFromZooKeeper{,Requests,Microseconds}`。
  - `src/Common/CurrentMetrics.cpp:469-474`：`SharedMergeTree{Max,Min}{Active,Inactive,}Replicas`。
- **结构评价**：
  - **合理之处**：将散落各处的 `{table}/replicas` 读取收口到表级 `SharedMergeTreeReplicaSet`，并清晰区分缓存读 `get()`（`getStatus`、`takeOverIntentions`、`getActiveReplicas`）与强一致直读 `get(zk, true)`（`OutdatedPartsQuorumThread`、`MergeCoordinator::startFetch`、`truncate`、`waitForReplicasMetadataVersion`），边界正确。
  - **必须改（见 M7）**：两把锁竞态、死会话回写与循环同步 `existsWatch` 致 N 次串行 RTT。
  - **建议（偏离 D1）**：当前做成纯惰性按需刷新，导致 `shared_merge_tree_replica_set_max_lifetime_seconds = 0` 退化为每次直打 Keeper（违背官方 200ms 最小节流契约），且 `SharedMergeTreeReplicaSetUpdateTaskRuns` 及 6 个副本数 `CurrentMetrics` 均未接上；同时 `getChildrenWatch` 不监听 `replicas` 节点自身数据变化（建议补 `lifetime == 0` 节流保护，并按需接入后台刷新任务与指标）。

### 3. 专项结构审查：`metadata` watch 与 `SharedMergeTreeMutations`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.{h,cpp}`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:161-168`、`src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:268-278`
- **官方依据**：`DatabaseReplicated::shouldReplicateQuery` 对 `supportsReplication()` 单分片表不在库层复制 ALTER（协调方裁定由 SMT 自己 watch `<表>/metadata` 传播），`ReplicatedMergeTreeAltersSequence.h` 约束带数据变更的 ALTER 严格串行，官方 PR #117365 证实纯结构 ALTER 等待 `replicas/<r>/metadata_version`。
- **结构评价**：
  - **挂载方向合理**：将 `mutations` 与 `metadata` 的 watch 复用在 `SharedMergeTreePartsUpdater` 的现有 watch 循环中，不额外增开后台线程。
  - **必须改（见 M3、M4）**：
    1. `updateImpl()` 漏挂 `{table}/metadata` watch，协调方裁定实际未落地；
    2. `applyStructure()` 耦死在 `updateImpl()` 尾部，不仅引起 `alter()` 持锁自死锁（M4），还让 `OutdatedPartsQuorumThread::runImpl()` 调 `truncate()` → `update()` 时在无关的后台清理线程里拿 `lockForAlter` 改表结构（职责串位，且掩盖了 M3）。
  - **建议改法（结构解耦，建议随 M3/M4 一并调整）**：`mutations.update(zk, watch)` 仅负责挂 `mutations` + `metadata` watch 并刷新内存中的变更集合与完成状态；将 `applyStructure(zk)` 独立出来，仅由 `SharedMergeTreePartsUpdater::run()`、`waitForMetadataVersion()`、`convertToCurrentStructure()`、`tryStartup()` 等明确需要推进本地结构的路径显式调用，`alter()` 与 `OutdatedPartsQuorumThread::truncate()` 不再触发改结构。

### 4. 其他官方接续与偏离点（建议）
- **D2 [建议] 方式 B 变更分配预算与官方池/队列限制未区分**：`MergeCoordinator.cpp:580-600` 将 `selectMutations` 直接塞进合并配额 `target - have`，未像 RMT 那样按变更队列/后台池余量单独限制；方式 A 的 `selectAndClaimMutations()`（`SharedMergeTreeMergeSelectingTask.cpp:454-473`）漏记 `ProfileEvents::SharedMergeTreeMergeMutationAssignmentAttempt`（该事件在 `ProfileEvents.cpp:1376` 明确同时涵盖 merge 和 mutation）。
- **D3 [可接受，仅说明] `ReduceBlockingPartsTask::reduceRange()` 未填 `OutdatedPartsBatch::min_metadata_version`**：`ReduceBlockingPartsTask.cpp:303` 留空使 `truncate()` 保守视为 `-1`、直到删除批次移出 `outdated_parts` 才截断 ALTER 条目，安全保守，可保留并补一句注释。
- **D4 [可接受，注意饥饿] 空分区清理挂在 `ReduceBlockingPartsTask::run()` 末尾**：公开源码仅见设置 `shared_merge_tree_enable_automatic_empty_partitions_cleanup` 与 `shared_merge_tree_empty_partition_lifetime`（`MergeTreeSettings.cpp:2275-2280`），挂在 `ReduceBlockingPartsTask` 省线程可接受；但仅在 `!progress` 时执行（`ReduceBlockingPartsTask.cpp:65`）在持续有阻塞范围收尾时会饿死空分区清理，且受 `SYSTEM STOP REDUCE BLOCKING PARTS` 联动暂停，时钟问题见 S5。
