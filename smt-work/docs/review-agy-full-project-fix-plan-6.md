# 全项目审查修复计划评审（第 6 轮：第九节 F14–F20 与第十一节）

- 评审对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 第九节、第十一节，及 `/home/ham/work-clickhouse-smt/docs/2026-12-20-stateless-unregistered-triage.md`。
- 核实方式：只读对照 `ClickHouse-official`（`smt-official` 分支 `HEAD 66c851b3b`、官方基线 `6e37833a4`）源码与测试。
- **总体结论：不放行（第十一节 3 条与 F14–F17 全部放行；第九节 F18、F19、F20 各有 1 处真实阻塞缺陷 B1–B3，补清即可放行）。**

---

## 一、必须改的阻塞项（3 项，均在第九节 F18–F20）

### B1（F18）：`plan.md:129` 写错调用点，放进 `switchSharedParts` 会直接死锁
- **位置**：`plan.md:129`；对照 `src/Storages/StorageSharedMergeTree.cpp:1903-1923`、`src/Storages/MergeTree/MergeTreeData.cpp:13395-13420`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:793`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:288-293, 309, 560-595`。
- **方面**：1（死锁 / 缓存污染边界）
- **依据**：
  1. `plan.md:129` 写的是“后者在 **`switchSharedParts`（:1921 前）** 调 `unloadPrimaryKeysAndClearCachesOfOutdatedParts()`”。但 `StorageSharedMergeTree.cpp:1921` 在 **`forgetOldOutdatedParts()`** 内，`switchSharedParts()` 已于 `:1916` 结束且持有 `parts_lock` 写锁；官方 `MergeTreeData::unloadPrimaryKeysAndClearCachesOfOutdatedParts()`（`MergeTreeData.cpp:13400`）内部会再取 `readLockParts()`，若放进 `switchSharedParts()` 会**立刻死锁**。
  2. 前半段（合并/变更后放缓存）：`SharedMergeTreeMergeMutateTask::commit()` 在 `:309` 才把临时目录改名为最终 `part->name`，在 `:560` 之后才确认 Keeper 提交成功。必须在 `merge_task.reset()`/`mutate_task.reset()` 之前取出 cached marks/index，且**仅在 Keeper 提交成功（`outcome == Committed || CommittedByRead`）并改名为最终名之后**才调 `addMarksToCache` / `moveIndexToCache`；未提交或结果未知时不得写入全局缓存。
- **必须改法**：
  1. 将后半段调用点明确更正为 **`forgetOldOutdatedParts()`（`StorageSharedMergeTree.cpp:1921` 前）**（由 `SharedMergeTreePartsUpdater.cpp:793` 无锁调用，与 `triage.md:84` 一致）；
  2. 明确前半段 mark/index 进缓存仅在 Keeper 提交成功（`:560` 后）执行。

### B2（F19，`03305_rename`）：若在 `rebuildLocked()` 里按本副本分片计数，计数会永久过时且存在锁序风险
- **位置**：`plan.md:130`；对照 `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:146-150, 174-202, 490-545`、`src/Storages/MergeTree/MergeTreeData.cpp:7510-7541`、`src/Storages/System/StorageSystemTables.cpp:1014`。
- **方面**：1（逻辑漏洞 / 过时状态与锁序）+ 3（SMT 异步加载视图与 RMT 同步队列的差异）
- **依据**：
  1. `SharedMergeTreeMutations::rebuildLocked()`（`:174-202`）只在 `mutations.update()` 时执行。在 SMT 中，`mutations.update()` 发现 `M1 (RENAME b TO c)` 在 Keeper 全局完成（`is_done = 1`）完全可能发生在 `parts_updater` 将新分片切换进本副本工作集**之前**。如果此时在 `rebuildLocked()` 中查本副本工作集，仍看到 `v0` 分片而记 `num_metadata = 1`；几毫秒后 `parts_updater` 换入 `v1` 分片却**不再触发 `rebuildLocked()`**，导致 `active_on_fly_metadata_mutations` 永远停在 `1`，`03305_rename_mutations_counter_replicated` 仍失败。
  2. 此外在 `rebuildLocked()`（持 `mutations.mutex`）内调用 `storage.getDataPartsVectorForInternalUsage`（取 `parts_lock`）存在跨锁序风险。
  3. 顺带纠偏 `triage.md:93` 的顾虑：已核 `SharedMergeTreeMutations::getSnapshot()`（`:490-545`）**根本不读 `counters`**，而是直接按 `params.min_part_metadata_version < entry->alter_version <= params.metadata_version` 构快照；真正读 `getMutationCounters()` 的全仓只有 `StorageSystemTables.cpp:1014` 和 `MergeTreeData.cpp:7522`（`getColumnDefaultnessStatsUnavailableReason`，检查 `num_data` / `num_alter`）。
- **必须改法**：
  - `rebuildLocked()` 中 `counters` 只计未完成且未杀的条目（`!status->is_done && !entry.is_killed`，同 RMT `ReplicatedMergeTreeQueue.cpp:2568,2632`），不访问 `storage` 分片集合；
  - 在 `StorageSharedMergeTree::getMutationCounters()` 中，**先**取本副本当前 Active 分片的最小 `metadata_version`（放掉 `parts_lock`），**再**传入 `mutations.getCounters(min_local_part_metadata_version)`，在 `mutations.mutex` 内把满足 `status->is_done && !entry.is_killed && entry.isAlterMutation() && entry.alter_version > min_local_part_metadata_version` 的条目动态累加到返回的 `MutationCounters` 中（无过时窗口、无锁序反转、既让 `03305` 在换入新分片后立刻归零，又让 `MergeTreeData.cpp:7522` 对滞留旧分片或 F9 落后分片保持准确）。

### B3（F20，`01593`）：给被 KILL 变更设 `is_done = 1` 会让 `waitForMutation()` 把被杀变更误判为成功！且缺本地取消后唤醒机制
- **位置**：`plan.md:131`；对照 `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:310-338, 690-708`、`src/Storages/System/StorageSystemMutations.cpp:107-112`。
- **方面**：1（严重逻辑漏洞 / 语义破坏与唤醒缺失）+ 2（官方 `is_killed` 列说明对齐）
- **依据**：
  1. **误判成功漏洞**：`SharedMergeTreeMutations::waitForMutation()`（`SharedMergeTreeMutations.cpp:692-704`）当前的判断顺序是 **先 `if (status.is_done) { break; }`（`:692-697`），后 `if (status.entry->is_killed) { throw UNFINISHED("Mutation ... was killed"); }`（`:698-704`）**！一旦 F20 将被 KILL 的变更标为 `is_done = 1`，正在 `mutations_sync = 1/2` 或 `alter_sync = 1/2` 中等待的 `ALTER` 查询会命中 `:692` 直接 `break` 并**返回成功**，而不是按官方语义抛 `UNFINISHED ("Mutation ... was killed")`！
  2. **唤醒缺失**：`updateImpl()` 先做完成判断（`:311-325`），到 `:336-338` 才调 `cancelPartMutations()` 取消本副本正在跑的分片变更。如果本轮因“本副本正在跑该变更”未标 `is_done = 1`，几毫秒后本地任务被取消退出，没有事件再唤醒 `updateImpl()`，该被杀变更会卡在 `is_done = 0` 直到下一轮 `cleanup_delay_period`（30s）或 `idle_update`（3600s）。
- **必须改法**：
  1. **必改**：将 `SharedMergeTreeMutations::waitForMutation()`（`:692-704`）中 `if (status.entry->is_killed)` 挪到 `if (status.is_done)` **之前**（`wait_for_another_mutation == true` 时仍直接 `return`，否则必抛 `UNFINISHED`）；
  2. **必补**：在 `SharedMergeTreeMergeMutateTask`（变更任务取消/异常退出释放 `MergeList` 之后）触发 `storage.parts_updater.trigger()`（或在 `updateImpl()` 发现某被杀条目仅因本副本在途任务卡住时，在 `:338` 取消之后调度一次短延迟重查），保证被杀变更在本地任务取消后立刻转为 `is_done = 1`。
  3. 其余部分认可：结合 `StorageSystemMutations.cpp:107-112` 的官方说明，按 `by_znode` 序检查“前面无 `is_done == false` 变更且本副本无在途分片变更”时置 `is_done = 1` + `finish_time = now`，逻辑合理且与 `applyStructure()` / `truncate()` 完全兼容。

---

## 二、第九节其余条目与第十一节复核（均放行）

### 1. F14–F17 与未登记分类
- **F14（`01148`，`rename` 限制）**：**放行**。照 `StorageReplicatedMergeTree.cpp:7585-7619` 在 `StorageSharedMergeTree::rename` 复用 `zookeeper_info.renaming_restrictions` 检查即可（不必修改官方 `StorageReplicatedMergeTree.cpp` 去抽公共成员，保持官方文件零新增改动）。
- **F15（`03234`，`dropAncestorZnodesIfNeeded`）**：**放行**。直接调官方公开方法 `zookeeper_info.dropAncestorZnodesIfNeeded(zookeeper)`，最贴官方。
- **F16（`03254_attach_part_order`，`ATTACH PARTITION` 排序与去覆盖）**：**放行（补清 1 处实现约定）**。
  - 对照 `MergeTreeData.cpp:10170-10225` 与 `triage.md:70` 留下的问题：除用 `ActiveDataPartSet` 过滤并按 `MergeTreePartInfo` 排序、只挂 `containing_part == name` 的活跃分片外，建议对被覆盖分片改名 `inactive_<name>`、相交分片改名 `ignored_<name>`（与官方一致，且用 `try/catch` 容忍并发 ATTACH 已移走的情况，避免下次 `ATTACH PARTITION` 再次尝试挂被覆盖分片）。
- **F17（`03254_prewarm`、`03272`，启动预热）**：**放行**。在 `SharedMergeTreeRestartingThread.cpp:243-245` 首次载入分片（`parts_loaded_once` 由 `false` 变 `true` 时）调 `prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0))`，避免会话过期重连时重复全表预热，与 RMT 构造期单次预热一致。
- **B/C/D 分类（`triage.md` 其余 14 项）**：经核均合理（`03100_lwu` 为全量改写后 `zookeeper_log` 超 2000 万行限制；`02888` 为官方公开代码仅对 RMT 生效；`04413` 为 1% 随机 Keeper 故障注入跳块号；其余为共享盘/无拉取/原地重启/单盘特性）。

### 2. 第十一节（openai 第 5 轮 3 项）：**全部放行**
1. **重启贴错版本（`plan.md:137`）**：完整吸收我第 4 轮 B2 的比对法用于现存的 `.sql` 与节点双写崩溃窗口，在开放写入前完成并同步补写 `replicas/<r>/metadata_version`（若表开启 `shared_merge_tree_create_per_replica_metadata_nodes`，顺手复用 `publishReplicaMetadataVersion` 同步刷新 per-replica 节点），完全闭环。
2. **`ABORTED` 语义收窄与 `step8` 第 14、25 节断言（`plan.md:138`）**：文案准确反映单分片未提交、多分区已提交不回滚的 RMT/SMT 语义；断言要求精确匹配文案、零其它错误、同去重 token 重试一次、最终两副本行数精确等于预期且无重复、`LOGICAL_ERROR == 0`，非常严谨。
3. **补丁遇结构前进直接 `ABORTED`（`plan.md:139`）**：撤对象直接报 `ABORTED`（重读仍 `<= patch_v` 仍用新 stat 重发不删对象），简洁且彻底规避重算缓存复杂度。
