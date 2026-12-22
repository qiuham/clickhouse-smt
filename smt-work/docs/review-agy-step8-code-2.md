# 第 8 步代码外审（第 2 轮，AGY）

- 审查基线：`ClickHouse-official` 分支 `smt-official`（基于 `8fcdf46e7` 的未提交改动）
- 对照材料：`docs/2026-12-18-step8-alter-mutation-report.md`（第七节）、`docs/review-agy-step8-code-1.md`、`docs/review-openai-step8-code-1.md`、`test/step8-alter/step8_test.sh`（第 16–24 节）
- 结论：**不放行**

第 1 轮两家指出的大部分问题（`metadata` watch、`applyStructure` 与 `update` 解耦、连续 ALTER 去 `Check(metadata)`、方式 B `filter()` 与 `claim()` CAS、写时按序转换、ReplicaSet 单锁与批量异步、`IN PARTITION ID`、`table_readonly` 等）均已落地且 74/74 测试通过。但本轮对新改代码的深查仍发现 **4 处必须改（M1–M4）**，集中在合并谓词刷新顺序缺漏、并发 `applyStructure()` 竞态与因果倒置、以及 `ReplicaSet` 吞掉异步硬件错误。

---

## 一、代码逻辑漏洞、边界与并发

### 必须改

#### M1 [数据损坏，合并谓词刷新顺序未闭环] `SharedMergeTreeMergePredicate` 第 4 步取了过期内存 `getMergeState()`，未在 `committing_blocks` 之后从 Keeper 刷新变更
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:81-114`
- **问题**：构造函数第 1 步拷贝 `prev_virtual_parts`（`:82`），第 2 步直读 `committing_blocks`（`:84`），第 3 步直读 Keeper 新鲜 `virtual_parts`（`:88-105`），第 4 步（`:108`）注释写明“read after the committing blocks, in the same phase as the fresh virtual parts”，实际却只调 `storage.mutations.getMergeState()` 拷贝了**上一轮 `parts_updater` 留在内存里的旧 `by_partition`**，并未向 Keeper 刷新。
- **反例（击穿 `DistributedMergePredicate.h:58-75` 证明）**：
  1. 副本 1 已有 `0_1_1_0`；副本 2 发起变更 `v = 2`（写完 `mutations/0000000000` 即释放 `block-2` 锁），随即写入 `0_3_3_0`；副本 1 通过 `virtual_parts` 加载了 `0_3_3_0`，但尚未将 `mutations/0000000000` 拉入内存。
  2. 副本 1 构造 `SharedMergeTreeMergePredicate`：`prev_virtual_parts` 含两片；`committing_blocks` 无 `block-2`（锁已释放）；`virtual_parts` 含两片；`merge_state` 拷贝旧内存不含 `v = 2`。
  3. `canMergeParts(0_1_1_0, 0_3_3_0)` 判定两边当前变更版本均为 `0`，允许合并为 `0_1_3_1`（`data_version = 1 < 2`），随后变更 `v = 2` 错误作用于变更后插入的 `0_3_3_0` 行。
- **改法**：在 `:108` 之前（`getCommittingBlocks()` 之后）先调用 `storage.mutations.update(zookeeper, {})` 刷新变更视图，再取 `storage.mutations.getMergeState()`。由于 `update()` 已与 `applyStructure()` 解耦且不改 `parts_updater` 缓存，既满足 `DistributedMergePredicate.h:60-66` 证明顺序，也不违背 `SYSTEM STOP VIRTUAL PARTS UPDATE`。

#### M2 [并发回退表结构 / 脏 diff] `applyStructure()` 缺少互斥串行，且 `applyStructureVersion()` 在 `lockForAlter` 外读 `current_metadata`、进锁后不复核版本
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:812-879, 881-911`
- **问题**：`applyStructure()` 现由 4 条路径并发调用：`SharedMergeTreePartsUpdater::run()`、`waitForMetadataVersion()`、`SharedMergeTreeSink::convertToCurrentStructure()`（多个并发写入线程）、`SharedMergeTreeRestartingThread::tryStartup()`，但函数本身没有任何互斥锁（也不持有 `update_mutex`）。同时，`applyStructureVersion()` 在 `:886`（获取 `lockForAlter` 之前）就读取 `current_metadata`，进入 `:896` 的 `lockForAlter` 后不再重读或复核 `current_metadata->getMetadataVersion() < version`。
- **后果**：并发写入重做与 `parts_updater` 同时读到 `local_version = 0` 时，线程 A 先将结构从 `v0 -> v1 -> v2`，线程 B 随后拿着已过期的 `version = 1` 和 `current_metadata = v0` 进入 `lockForAlter`，计算 `v0 -> v1` 的 diff 并调用 `setTableStructure(..., 1)` 与 `publishReplicaMetadataVersion(..., 1)`，直接**把表结构与 Keeper 副本版本号从 `v2` 倒退回 `v1`** 或因旧 diff 报错。
- **改法**：为 `applyStructure()` 增加独立互斥锁 `apply_structure_mutex`（与 `update_mutex` 分离，保证 `alter()` 持 `lockForAlter` 调 `update()` 仍不会死锁），并在 `applyStructureVersion()` 持有 `lockForAlter` 之后重读 `current_metadata`、复核 `current_metadata->getMetadataVersion() < version`。

#### M3 [跳过未完成 ALTER 数据阶段] `applyStructure()` 读新鲜 `metadata` 在 `update()` 之后，因果倒置会导致跳版本
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:838-878`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:163-175`
- **问题**：当前顺序是先 `update()` 读 `mutations/` 到内存 `by_znode`，再进 `applyStructure()` 从 Keeper 读新鲜 `metadata`。若在 `update()` 读完 `mutations/` 与 `applyStructure()` 读 `metadata` 之间，其他副本先后提交了 `ALTER 1`（带数据变更 `M1`，`v1`）和 `ALTER 2`（`v2`）：
  1. `applyStructure()` 读到 `latest_version = 2`；
  2. 查内存 `by_znode`（是 `ALTER 1` 之前的快照），看不到 `M1`，`next_alter` 为空；
  3. `:877` 直接将本副本从 `v0` **跳到 `v2`**，绕过未完成的 `M1`（`v1`）。此后本副本版本为 `2 != 1` 再无法执行 `M1`（若其余副本同理或原发起副本宕机，`M1` 永久卡死）。
- **改法**：在 `applyStructure()` 中（持有 `apply_structure_mutex`），当读到 `latest_version > local_version` 时，**先调用一次 `update(zookeeper, {})` 再查 `by_znode`**。由于 `ALTER k` 的 `Set metadata` 与建 `mutations` 条目在同一 multi 内，先观测到 `metadata` 达到 `latest_version` 再读 `mutations/`，Keeper 线性一致性保证所有 `alter_version <= latest_version` 且未截断的 ALTER 条目必已进入 `by_znode`。

#### M4 [Keeper 硬件错被静默当成“全副本失活”] `SharedMergeTreeReplicaSet::read()` 未校验 `asyncTryExistsNoThrow` 错误码
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp:94-103`
- **问题**：批量异步改造使用不抛异常的 `zookeeper->asyncTryExistsNoThrow(active_path, watch)`，`:100-101` 仅判断 `active_response.error == Coordination::Error::ZOK`，**漏掉对非 `ZOK` 且非 `ZNONODE` 错误（如 `ZCONNECTIONLOSS`、`ZOPERATIONTIMEOUT`、`ZSESSIONEXPIRED`）的抛错处理**（下方 `:110-111` 对 `hosts[i]` 已做校验，此处遗漏）。
- **后果**：一旦 `is_active` 查询遇瞬时 Keeper 硬件错误，受影响副本会被静默标为 `active = false` 并写入缓存，进而导致：
  - `waitForReplicasMetadataVersion(only_active = true)`（`alter_sync = 3`）误判无活跃副本而提前返回成功；
  - `mutations.truncate()` 误判无活跃副本，将活跃副本仍需要的 ALTER 条目提前截断；
  - `takeOverIntentions()` 误判所有存活同僚已死，大规模抢占在途意图。
- **改法**：在 `:101` 前补 `if (active_response.error != Coordination::Error::ZOK && active_response.error != Coordination::Error::ZNONODE) throw zkutil::KeeperException::fromPath(active_response.error, active_paths[i]);`。

---

### 建议（含 S4 专项裁定）

1. **S1 [实现与报告不符 / 防御性补全] `decideEntryCreated()` 的 `scan_unsure` 条件排除了 `ZNONODE` 且漏检非硬件错误**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:256-264`
   - 说明：`:275-283` 扫描后重读 `names_after` 核 `min_after <= max_sequence_before + 1` 的改动已经修补了连续前缀截断的 TOCTOU 漏洞，并去掉了本地 `finished_mutations_to_keep == 0` 误判，主逻辑成立。但 `:262` 写成 `if (values[i].error != Coordination::Error::ZNONODE && Coordination::isHardwareError(values[i].error))`，与报告第七节第 8 项“扫候选时遇到 ZNONODE 或硬件错不算‘没建’”不符，也漏了非硬件的非 `ZOK` 错误。由于 `candidates` 全部满足 `seq > max_sequence_before`，直接改为 `if (values[i].error != Coordination::Error::ZOK) scan_unsure = true;` 更简洁严格。

2. **S2 [写时转换边界] `SharedMergeTreeSink::convertToCurrentStructure()` 应排除 `CLEAR COLUMN`**
   - 位置：`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:213-225`
   - 说明：M8 的按序 `DROP/RENAME -> castColumn -> addMissingDefaults` 及未知旧列报 `INCOMPATIBLE_COLUMNS` 整体正确。细节上 `:216` 对 `MutationCommand::DROP_COLUMN` 未判 `&& !command.clear`——若 `CLEAR COLUMN` 与元数据变更混在同一次 ALTER 中形成 `alter_version != -1` 的条目，`clear = true` 不代表列从结构删除，不应把该列整列抹掉重填默认值。

3. **S3 [微小内存泄漏] `ReduceBlockingPartsTask::empty_partitions` 未清理已删除或消失的分区键**
   - 位置：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:134-159`
   - 说明：S5 改为单调时钟 + 分区 stat 校验的方向正确；建议删除成功（`:155`）后 `empty_partitions.erase(partition_id)`，并每轮按当前 `virtual_parts` 清理已消失的分区键，避免长期运行的表 map 持续增长。

4. **S4 专项判断（首次激活不先追结构，改由 `parts_updater` 紧接着追；重连激活先追结构再装分片）：理由成立，实现合理**
   - 经核官方源码 `src/Databases/DatabaseOrdinary.cpp:789-799, 883` 与 `src/Storages/StorageSharedMergeTree.cpp:760-768`：首次启动时 `DatabaseOrdinary::startupTables()` 调 `StorageSharedMergeTree::startup()` 阻塞等 `startup_event`（由 `restarting_thread` 首次 `tryStartup()` 完成后触发）；若首次 `tryStartup()` 内调 `applyStructure()` → `DatabaseOrdinary::alterTable()` → `waitDatabaseStarted()`，确会形成 `startup_database_task -> startup() -> tryStartup() -> waitDatabaseStarted()` 死锁环。
   - 现有拆分（首次激活因 `!parts_loaded_once` 跳过，随后 `parts_updater.start()` 在后台线程等库启动完成后立即追结构，与 RMT `startup()` + 后台 `executeMetadataAlter` 模式一致；会话过期后的再次激活 `parts_loaded_once` 已为 `true`，在 `updateFromKeeper(true)` 前追完结构）**合理可接受**。

---

## 二、官方做法接续 vs 自造

1. **接续评估**：
   - 第 1 轮两家指出的核心偏离与缺口本轮处理到位：`{table}/metadata` watch 挂入现有 `PartsUpdater` 循环；`applyStructure()` 从 `update()` 拆出，不再在 `alter()` / `OutdatedPartsQuorumThread` 越权改结构；`SharedMergeTreeMergePredicate` 接入 `DistributedMergePredicate` 的 `MutationsState` 槽位（待补 M1 的 Keeper 刷新）；`IN PARTITION <expr>` 按设计 5.7 第 4 条使用官方 `ASTPartition::setPartitionID` 改写为 `IN PARTITION ID`；`table_readonly` 照 `StorageReplicatedMergeTree.cpp:467-468, 6879-6886` 拒绝；方式 A `selectAndClaimMutations()` 已补记 `SharedMergeTreeMergeMutationAssignmentAttempt`。
   - 官方文件仍仅改动 `src/Storages/MergeTree/MergeTreeData.cpp` 两处 `#if CLICKHOUSE_CLOUD`（`isSMTReadonlySetting`），克制合理；第 1 步未重跑（盘层零改动）理由成立。
2. **维持建议项（非本轮阻塞）**：
   - `SharedMergeTreeReplicaSet` 仍为纯惰性缓存，`shared_merge_tree_replica_set_max_lifetime_seconds = 0` 未按官方注释（`src/Storages/MergeTree/MergeTreeSettings.cpp:1680-1684`）做 200ms 最小节流，也未接 `SharedMergeTreeReplicaSetUpdateTaskRuns` 及 6 个副本数 `CurrentMetrics`（第 1 轮 D1）；方式 B 变更分配配额仍与合并共用 `target - have`（第 1 轮 D2）。两项均非本步放行阻塞，可在后续步或修 M1–M4 时按需补齐。
