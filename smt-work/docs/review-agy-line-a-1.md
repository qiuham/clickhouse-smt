# 线 A 设计稿审查报告（`2026-12-16-line-a-alter-mutations-design.md`）

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-line-a-alter-mutations-design.md`
对照基线：`ClickHouse-v1`（26.8 LTS + 第一版 `StorageSharedMergeTree`）、第一版设计 `r3`/`r4-delta`/`summary`、SRMT 最新源码（`srmt-pr136245-c88c9d9`）、官方 SMT 公开资料（`official-sources/`、`2026-12-15-smt-official-parity.md`）。

总评：核心方向正确——协调层照 SRMT、变更执行走第一版“分配-单服务产出-CAS 发布-接管”、硬链接走 `/pins/<owner>/ref-<borrower>` 对象借用，整体架构简洁一致。但在**轻量更新/补丁块与变更、合并、清理的交互**、**`/mutation_errors` 与清理/KILL 的竞态**、**元数据版本启动恢复与推迟加载时机**、以及**26.8 基础代码接口细节**上存在 **7 处必须改的实质性缺陷**（含 3 处可导致静默丢数据/读回滚、2 处死锁或永久锁死、2 处功能直接失效），建议先修正方案再动工。

---

## 一、必须改

### M1. A4 变更与合并可能跳过“已提交但尚未加载”的补丁块 → 静默永久丢失轻量更新
- **涉及**：第 7.3、7.4、7.6、10.3、10.6 节。
- **问题**：
  1. **变更路径**：第 7.3/10.3 节只挡了“在途更新 `N < V`”。若轻量更新 `N = 50` 已通过 T9 提交（`/updates/50` 已删，补丁块写入 `/parts/patch-*-p/`），随后变更 `V = 51` 在服务 B 上分配执行（或由服务 C 接管），但 B/C 尚未同步并加载该补丁块。`MutateTask`（`ClickHouse-v1/src/Storages/MergeTree/MutateTask.cpp:4101`）通过 `getMutationsSnapshot(.need_patch_parts = true)` 只读本地工作集里的补丁块，因此会在**没有应用补丁 50** 的情况下产出 `all_1_5_1_51`；发布后数据版本升至 51，补丁 50 既不再读时应用也会被 `clearUnusedPatchParts` 删掉，**更新永久丢失**（对照 RMT `ReplicatedMergeTreeQueue.cpp:397-409`：明确阻止执行任何变更直到所有 `< data_version` 的补丁拉取完成）。
  2. **合并路径**：同理，若补丁 40（在 `patch-aaaa-all`）和补丁 50（在 `patch-bbbb-all`）都已提交，服务 C 同步了 `patch-bbbb-all` 但尚未列出新分区 `patch-aaaa-all`，执行带补丁合并产出 `all_1_2_1_50` 会永久跳过补丁 40（`hasPartsToLoad()` 对尚未列出的分区无效，且 `OPTIMIZE` 入口根本不查 `hasPartsToLoad()`）。
- **改法**：
  1. `syncWithKeeper` 中每当 `/updates` 版本前进，必须完成一次 `/parts` 分区列表（`list_of_partitions`）及所有 `patch-*` 分区列表，完成后更新 `parts_synced_after_updates_version = updates_node_version`（因 T9 在同一事务里删 `/updates/<N>`、升 `/updates` 版本并建补丁节点，此后列出的 `/parts` 必然包含截至该版本的所有补丁）。
  2. `Mutate` 条目新增 `updates_version` 字段（同 `mutations_version`）。T4 分配与带补丁的合并分配前，均要求 `parts_synced_after_updates_version == updates_node_version` 且目标原分区对应的所有 `< 目标版本` 补丁块均已加载进本地工作集，事务内带 `check /updates` 版本。
  3. `Mutate` 执行与接管时，同样要求本地 `parts_synced_after_updates_version >= entry.updates_version` 且目标分区 `< V` 的补丁块全部已加载，否则 `ABORTED` 并触发同步。

### M2. A4 `clearUnusedPatchParts` 发 Drop 标记会导致落后副本读到“更新回滚”
- **涉及**：第 10.5 节；对照 `SharedMergeTreeSync.cpp:234-247, 725-808`。
- **问题**：
  1. 清理负责人见公共集合里所有普通块数据版本已 ≥ 50，便走 `DROP PART` 删补丁 50 并写补丁分区的 Drop 标记。此时落后副本 B 本地工作集仍持有老普通块（版本 1，尚未加载版本 55 的新块）。
  2. B 同步时 `processDropMarkers` 在 `loadMissingParts` 之前运行（`SharedMergeTreeSync.cpp:236` vs `:245`）；即使调换顺序，分批加载（每批 32 块）或加载临时失败也会让新普通块晚于 Drop 标记到位。Drop 标记会立刻把补丁 50 从 B 工作集摘除，B 上随后发起的 `SELECT` 读到老普通块且没有补丁 50，**已提交的轻量更新凭空回滚**。
  3. 另外，清理负责人判定“原分区无普通块或最小版本 ≥ 补丁版本”前，若原分区尚未同步或 `!allEntriesAreKnown(orig_partition)`，会误把在用补丁当无用删掉。
- **改法**：
  1. `processDropMarkers` 先处理普通分区的 Drop 标记，再处理补丁分区的 Drop 标记；遇到补丁分区的 Drop 标记时，若本服务原分区活跃工作集里仍有普通块的 `data_version < 该补丁的 max_data_version`，则**暂不摘除该补丁、不向 Keeper 登记已处理**，直到新普通块加载替换老块后下一轮再处理（补丁继续保持 pin，对象不会被误删）。
  2. `clearUnusedPatchParts` 必须基于最新全量同步且确认 `allEntriesAreKnown(orig_partition)`，同时核对所有未产出 `Merge`/`Mutate` 的 `source_parts` 与 `patch_parts`。

### M3. A4 补丁块命名、多 chunk 提交、锁节点与 `/updates/<N>` 清理存在 3 处直接失效/锁死缺陷
- **涉及**：第 1、3、5（T8/T9）、10.2 节。
- **问题**：
  1. **补丁块名与多 chunk 冲突**：第 1 节举 `patch-ab12-all_57_57_0`、第 10.2 节写“每个来源分区一个补丁块，块号 `[N, N]`”均与 26.8 机制不符。核实 `MergeTreeDataWriter.cpp:741-744`、`MergeTreePartInfo.h:81`、`StorageMergeTree.cpp:3747-3756`：补丁块的数据版本 `N` 存在**第 5 段 `info.mutation`**（形如 `patch-ab12-all_<K>_<K>_0_<N>`，`getDataVersion()` 返回 `mutation`），而 `updateLightweightImpl` 的 `SimpleSquashingChunksTransform` 按 `min_insert_block_size_*` 切分，单次 `UPDATE` 改单分区超过 100 万行会向 `SinkPatch::consume` 投递**多个 chunk**。若全用 `[N, N]`，第 2 个 chunk 必报 `ZNODEEXISTS`。
  2. **漏建 `/lightweight_updates` 父节点**：第 10.2 节第 2 步复用 `getLockForLightweightUpdateInKeeper`，核实 `PatchPartsLock.cpp:55, 90` 要求 `/lightweight_updates` 与 `/lightweight_updates/in_progress` 预先存在（不自动建父节点，见 `StorageReplicatedMergeTree.cpp:1027-1028`），第 3 节漏建，默认 `update_parallel_mode = auto` 会直接 `ZNONODE`。
  3. **`/updates/<N>` 在 T8 断线未过期或 T9 确定失败时永久泄漏 → 锁死全表**：
     - T8 发生 `ZCONNECTIONLOSS`（如网络抖动或 Keeper 切主，**会话并未过期**）且 `resolveCommit` 判 `Committed` 时，`/updates/<N>` 仍挂在服务器共享长会话下。按第 5 节 T8 直接抛“可重试”而不删 `/updates/<N>`，该节点会存活到进程重启，**永久阻塞全表的变更分配、补丁合并和 `DROP PARTITION`**。
     - 第 10.2 节第 8 步只写了“没发 T9 → 删 `/updates/<N>`”；若 T9 已发出但因 `METADATA_MISMATCH` 等确定失败，`/updates/<N>` 同样未删除而泄漏。
- **改法**：
  1. `SharedMergeTreeSinkPatch` 缓存整个 `UPDATE` 所有 chunk 写出的临时补丁块（每个块 `info.mutation = N`），在 `onFinish()` 用一次 T9 原子提交：从 `/block_number` 分配 `parts.size()` 个块号作各补丁块的 `min_block = max_block = K`（与 `StorageMergeTree` 一致，允许 `K > N`），并同事务 `remove /updates/<N>`（若命中 0 行则在 `onFinish()` 直接删 `/updates/<N>`）。
  2. 建表事务补建 `/lightweight_updates` 和 `/lightweight_updates/in_progress` 两个持久节点。
  3. `/updates/<N>` 用 RAII `EphemeralNodeHolder` 托管：仅在 T9 明确提交成功（含断线判 `Committed`）时 `setAlreadyRemoved()`，其余任何取消、异常、T9 确定失败均自动 `tryRemove`；T8 断线后 `resolveCommit` 判 `Committed`（或 `NotCommittedOrCollected`）时，用新 client 显式 `tryRemove("/updates/<N>")` 再抛可重试。

### M4. 第一版已有代码与 A4 补丁块交互的 5 处必须修补点（漏改即崩溃/丢数据/死锁）
- **涉及**：第 7.7、10.3–10.6 节；对照 `SharedMergeTreeSync.cpp`、`StorageSharedMergeTree.cpp`、`SharedMergeTreeMerges.cpp`、`SharedMergeTreePartitions.cpp`。
- **问题与改法**：
  1. **`pinWorkingSetParts` 漏掉补丁块**（`SharedMergeTreeSync.cpp:1304, 1367`）：现有代码调 `getDataPartsVectorForInternalUsage({Active}, parts_lock)`，26.8 `MergeTreeData.cpp:9757` 中该重载**默认只返回 `DataPartKind::Regular`**！会话重建时已被 `condemned` 并删对象的补丁块不会从工作集摘除，查询必报 S3 对象不存在。必须显式传 `{DataPartKind::Regular, DataPartKind::Patch}`。
  2. **`OPTIMIZE TABLE t FINAL` 误扫补丁分区**（`StorageSharedMergeTree.cpp:1730`）：遍历 `common_parts` 未排除 `isPatchPartitionId(partition_id)`，存在补丁块时会对补丁分区调 `assignMerge` 并等超时失败。必须跳过补丁分区。
  3. **`mutation_pointer` 漏排补丁块**（设计稿第 7.7 节）：第 7.7 节只写了“不含删除标记”，没写不含补丁块（第 7.2/7.11/7.12 节写了）。若表里有版本 `< v` 的未清理补丁块（如 `remove_unused_patch_parts = 0`），`updateMutationsState` 会把变更 `v` 永远判为未完成，卡死 `mutations_sync` 和 `APPLY PATCHES`。遍历 `common_parts` 必须跳过 `info.isPatch()`。
  4. **带补丁合并与跨设置合并保护**：
     - 合并分配事务必须对 `entry.patch_parts` 每个补丁节点加 `check` 存在性（防止并发 `DROP PART` 退役补丁），接管/同步的 `updateMissingParts` 与 `loadMissingParts` 须把未产出 `Merge` 的 `patch_parts` 也纳入缺失来源加载。
     - 当 `apply_patches_on_merge = 0`（或两副本设置不一致，见 Q1）时，若 `all_0_1_1_50`（已应用补丁 50）与 `all_2_2_0`（未应用补丁 50）被不带补丁地合并，结果块 `all_0_2_2_50` 会使 `all_2_2_0` 静默丢失补丁 50。`SharedMergeTreeMergePredicate::canMergeParts` 必须禁止在 `(min_data_version, max_mutation]` 之间存在未应用补丁且不准备应用它们时合并。
  5. **`DROP PARTITION`（T11）等在途更新不能持 `commit_mutex`**：现有 `dropPartitionsByIds` 在 `commitTransaction`（持 `commit_mutex`）内调用 `make_requests`。若在 `make_requests` 里等 `/updates` 清空，同副本上的 `UPDATE` 提交 T9 也要拿 `commit_mutex`，**立即死锁**。等待 `/updates` 清空必须放在 `commitTransaction` 外层重试循环中，事务内只做 `check /updates` 版本；并且 `dropPartitionsByIds` 即使 `all_partitions == false` 也要列 `/parts` 找出对应的 `patch-*-<p>` 分区同事务退役。

### M5. `/mutation_errors` 过期判断必失效、无监听且未随 KILL 清理
- **涉及**：第 3、4、7.8、7.9 节。
- **问题**：
  1. **过期判断逻辑反了**：第 7.9 节写“记录的块已经不在公共集合 → 视为过期，等待不再报它”。但在我们的“分配即替换”模型中，T4 分配 `Mutate` 时已经把来源块 `all_1_5_1` 从 `common_parts` 移出、换成了未产出条目 `all_1_5_1_42`！失败记录写 `latest_failed_part = all_1_5_1` 后，别的服务查 `common_parts` 永远找不到 `all_1_5_1`，永远判成过期、**`waitForMutation` 永远不会报出失败原因**（SRMT `U:630` 查的是本地活跃工作集，不是 `common_parts`）。
  2. **没有监听或主动轮询**：第 4 节只监听 `/mutations`、`/metadata`、`/updates`。执行服务写 `/mutation_errors/<v>` 不改 `/mutations`，等待服务不会收到通知，可能干等到接管超时（30 分钟）或定期同步周期。
  3. **KILL 后残留连坐错误**：批量执行多个变更失败时会写进每个版本的 `/mutation_errors/<v>`；KILL 坏变更后，其余版本的 `/mutation_errors` 仍残留旧错，导致 `waitForMutation` 立刻误报（对照 SRMT `U:233-243`）。另外第 3 节漏写了建表时创建 `/mutation_errors` 父节点。
- **改法**：
  1. `/mutation_errors/<v>` 同时记录 `source_part`、`target_part`（即 `Mutate` 条目名）与本次批量应用的 `applied_mutation_ids`。
  2. 过期判断改为：检查 `target_part` 在 `common_entries` 中是否仍为未产出的 `Mutate`（或 `source_part` 仍是本地活跃块），且 `applied_mutation_ids` 中没有已被 KILL 的版本。
  3. 建表创建 `/mutation_errors`；增加 `/mutation_errors` 监听，并在 `waitForMutation` 循环中定期（如每 1 秒）直接查 Keeper 上 `<= version` 的 `/mutation_errors/<v>`。

### M6. 不活跃截止时间清理与 KILL 判定存在竞态，会误判 KILL 或读时误用被 KILL 变更
- **涉及**：第 4、7.2、7.8、7.12 节。
- **问题**：
  1. **同步顺序导致重连必误判 KILL**：第 4 节同步顺序是先 `syncMutationsWithKeeper`、最后 `listPartitions`。服务断线重连（未重启进程，内存里留着旧 `mutations` 与旧 `common_parts`）时，若某变更在断线期间因超过截止时间被清理删掉，第 7.2 节在 `syncMutationsWithKeeper` 中用**尚未刷新的旧 `common_parts`** 检查“所有块数据版本 ≥ v”，必然为假，误将正常完成的变更判进 `killed_mutations`。
  2. **反向误判导致读时误用被 KILL 变更**：若变更 `v` 确实被 KILL，而后续变更 `v+1` 完成使 `common_parts` 全部 ≥ `v+1`，用 `common_parts` 反推会把被 KILL 的 `v` 当成“已清理”放进 `removed_mutations`，持有老块的查询读时即时应用 `v` 会直接报错（例如除零）。
  3. **`waitForMutation` 误报 KILL**：SRMT `U:697-703` 把“`/mutations/<v>` 消失且仍有副本 `mutation_pointer < v`”直接当 KILL 抛错；引入第 7.12 节的截止时间清理后，清理删掉已对活跃副本完成的变更会导致 `mutations_sync = 3` 误报 `Mutation was killed`。
- **改法**：新增持久节点 `/mutations_cleaned_up`（初值 `0`），T7 清理删 `/mutations/<v>` 时在同一事务里把它单调更新为 `v`。任何路径看到 `v` 从 `/mutations` 消失时：
  - `v <= cleaned_up` → 必为清理完成（归 `removed_mutations`，`waitForMutation` 视为非 KILL）；
  - `v > cleaned_up` → 必为被 KILL（归 `killed_mutations`）。
  彻底消除同步顺序竞态与两类误判。

### M7. 元数据版本恢复、推迟加载时机、`commitTransaction` 扩展与 26.8 接口差异（4 处缺口）
- **涉及**：第 5（T1–T4、T8）、6.2、6.5、6.7、14 节。
- **问题与改法**：
  1. **启动与新副本加入漏掉恢复内存 `metadata_version`**：本地 `.sql` 不存元数据版本，重启后内存 `metadata_version` 默认为 0。第 6.7 节漏了 SRMT `C:1349-1360`（启动时从 `replicas/<r>/metadata_version` 恢复内存版本与 `reported_metadata_version`）和 `C:594-606`（新副本加入已 ALTER 过的表时，在 `replica_ops` 里 `check /metadata` 版本并设置内存版本）。漏做会导致重启后 `loadIncompatibleAlterVersion` 拒绝更新、新写入错写版本 0。
  2. **第 6.5 节推迟加载新元数据版本块的时机太晚**：若调用 `loadPartFromManifest` → `loadColumnsChecksumsIndexes` 读完 `metadata_version.txt` 才发现块版本比本服务新，此时它已经用旧表元数据解析了列/索引/投影，可能直接抛错或构造损坏内存结构。应把 `metadata_version` 写入 `SharedPartEntry`（或清单格式 2 头部），在 `loadMissingParts` **pin / `loadPartFromManifest` 之前**直接判断推迟；同时在 `applyMetadataFromKeeper` 成功后立刻清推迟并触发 `sync_task`（不能等指数退避到 60s），在 `startup()` 持 `DDLGuard` 导致首次 100ms 拿锁失败时让 `restarting_task` 短间隔（如 1s）重试而非等 10s。
  3. **`commitTransaction` 现有行为不支撑第 5 节的断线判定**：
     - v1 `SharedMergeTreeCommit.cpp:536` 在 `NotCommittedOrCollected` 时直接抛 `UNKNOWN_STATUS_OF_INSERT`，未把 outcome 返给调用方，T1/T2 查 `/metadata`、T3 查 `/mutations/<N>` 无法直接挂接，需扩展 `commitTransaction` 返回或回调判定结果。
     - `SharedMergeTreeCommit.cpp:366` 对所有非 `MergeAssignment` 的 `TransactionKind` 都注入 `smt_commit_write_zk_fail_*` 故障点，新增 `Alter`、`MutationCreation`、`MutationAssignment`、`UpdateAllocation`、`PatchCommit` 时必须按种类精确分流。
     - T2/T3 断线判定 `Committed` 后调用 `loadCreatedMutation`/`applyMetadataFromKeeper` 必须重新 `getZooKeeper()`，不能复用断线前的旧连接对象。
  4. **26.8 `IStorage::alter` 没有 `ddl_guard` 参数**：第 6.2 节引 SRMT `U:1316`（`ddl_guard.reset()`）而第 14 节称“不改官方文件”。核实 26.8 `IStorage.h:557` 和 `InterpreterAlterQuery.cpp:439`，`alter` 签名仅 3 个参数，无 `ddl_guard`。应照 26.8 `StorageReplicatedMergeTree::alter` 实现（不改官方文件），并在方案中删去 `ddl_guard.reset()` 的前提假设（因发起者在等 `alter_sync` 前已以 `alter_lock_is_held = true` 完成本地应用，不会自锁）。

---

## 二、建议

### S1. 对象借用方案（第 8.2 节）的 6 处工程加固
核心机制严谨且优于逐 blob 引用计数，但落地时建议补齐：
1. **主人去重**：多列借自同一主人时，T5（`create /pins/<owner>/ref-<id>`）和 `killCondemnedParts`（`remove`）必须先用 `NameSet` 对 `owners` 去重，否则 `ZNODEEXISTS` / `ZNONODE`。
2. **文件多对象归属校验**：清单把 `owner` 写在 `file` 行而非 `object` 行；`buildManifest` 须校验同一文件下的所有 `StoredObjects` 要么全属于同一主人、要么全为私有（不一致直接报 `LOGICAL_ERROR`），或直接把 `owner` 放在 `object` 行更彻底。
3. **只对 `Mutate` 读来源清单**：已核实 26.8 `src/Storages/MergeTree/` 全部 5 处 `createHardLinkFrom` 均在 `MutateTask.cpp`（`MergeTask` 从不硬链接）。不对多来源 `Merge` 批量读来源清单可避免每次大合并多出数十/上百次 Keeper GET（`Mutate` 永远只有 1 个来源，1 次 GET）。
4. **`DROP TABLE` 只删 `ownObjects()`**：`StorageSharedMergeTree.cpp:729` 目前删 `allObjects()`；改为只删 `ownObjects()` 同样保证无泄漏（任何主人清单总在删完自身对象后才移除，即便上次删表中断也成立），同时避免大量轻量删除后删表产生 O(变更次数 × 列数) 倍重复 S3 删除请求。
5. **防止借用主人占满 `condemnOutdatedParts` 扫描配额**：大量轻量删除后，老主人会长期留在 `/outdated` 且 `ctime >= old_parts_lifetime`、`numChildren > 0`。按 v1 `SharedMergeTreeCleanup.cpp:438, 486` 逻辑，连续扫到 1000 个被 `ref-*` 占用的主人会导致 `num_examined >= max_parts && num_condemned == 0`，中断快追并每 30 秒白跑 1000 次 `exists`。建议将 `numChildren > 0` 的跳过项不计入 `max_parts` 终止条件（或在清理负责人内存对借用主人做短周期跳过缓存）。
6. **0 私有对象的 `PendingCommit`**：全跳过或全被 KILL 的变更会做整块硬链接克隆，`ownObjects()` 为空；写入 `PendingCommit` 时仍须保留 `(part_id, {})`，确保断线后 `resolveCommit` 第 3 步仍能查 `/manifests/<part_id>`。

### S2. 轻量更新 T9 改为 `check /metadata` 版本（而不只是 `/incompatible_alter`）
- **原因**：`MODIFY COLUMN` 改类型、`MODIFY ORDER BY` 改排序键（v2 补丁嵌入了 `sorting_key_desc`）都不会改 `/incompatible_alter`。若 T8 到 T9 之间发生这类 ALTER，T9 用旧元数据写出的补丁块可能类型或排序键已过时。
- **建议**：T9 直接带 `check /metadata` 版本（失败则删 `/updates/<N>`、删私有对象并报 `METADATA_MISMATCH` 可重试）。仅多 1 行代码，可一次性杜绝所有结构变更与轻量更新的并发竞态。

### S3. 投影与清单格式 2（第 11 节）的实现细节补齐
1. `SharedPartManifest::parse` 对带子目录文件名做严格校验（最多一级 `/`、禁止 `..` 和前导 `/`、子目录须为 `*.proj`）；`SharedPartManifest::build` 跳过 `*.tmp_proj`（对齐 `MutateTask.cpp:3237`）。
2. `SharedPartManifest::materialize` 须先为每个唯一投影子目录调用 `transaction->createDirectoryRecursive(part_path / subdir)`，再 `createMetadataFile`。
3. **补改 `SharedMergeTreeSink.cpp:312-317`**：`finalizePartitions` 的异常兜底路径直接对目录项调 `disk->getStorageObjects(it->path())`，开启投影后遇到 `p.proj/` 目录会抛错，需改为递归文件遍历。
4. `StorageSharedMergeTree::optimize` 补上 SRMT `M:737-743` 的 `deduplicate_merge_projection_mode` 检查。

### S4. 现有代码 `Type::Merge` 扩展清单与后台调度细节
1. 现有第一版代码至少有 7 处显式判断 `Type::Merge`，实现 A2 时须逐一补上 `Type::Mutate`：`SharedMergeTreeSync.cpp`（:517 数据监听、:615 `has_all_sources`、:700 `hasPartsToLoad`、:996 `loadMissingParts`）、`SharedMergeTreeMerges.cpp`（:577/:582/:629 接管选择）、`SharedMergeTreeMergeTask.cpp`（:421 重试类型校验）、`SharedMergeTreePartitions.cpp`（:171 退役 `switch`）。
2. `MutateTask` 执行统一传 `entry.create_time` 作为 `time_of_mutation`（对齐 SRMT `T:339` 和 v1 R11），保证接管时 `MATERIALIZE TTL` 一致。
3. `scheduleDataProcessingJob`（`SharedMergeTreeMerges.cpp:779`）目前只抓 `Coordination::Exception`，若分配事务断线抛 `UNKNOWN_STATUS_OF_INSERT` 会逃逸到调度池记错误日志；建议分配类事务断线不抛该错或统一捕获。
4. `dropPartByName` 清理无用补丁块时跳过 `/updates` 等待与检查，避免持续 `UPDATE` 负载饿死补丁回收。

### S5. 已知差异与运维边界的文档补充
1. **全局 `block_number` 对 `IN PARTITION` 变更的放大**：官方 SMT 按分区分配变更号（`allocateBlockNumbersInAffectedPartitions`），我们照 SRMT 用全局号，且 SRMT 选块逻辑会给未受影响分区的块也分配 `Mutate` 条目并做整块硬链接克隆，增加 Keeper 条目与对象借用数；建议记为已知限制，后续有需要再优化。
2. **长期离线副本与补丁 Drop 标记**：虽然旧变更清理已加 `inactive_replica_cutoff_seconds`，但第一版的 `removeProcessedDropMarkers` 仍等全部登记副本，包括 A4 清理补丁产生的补丁分区 Drop 标记；建议在文档写明长期下线副本需 `SYSTEM DROP REPLICA`，或后续统一评估 Drop 标记的截止时间。
3. **第 16 节“未核实点”核查结果**（已从 26.8 源码核实，可直接定论）：
   - 补丁块是否会被变更选中：否，26.8 `getDataPartsVectorForInternalUsage()` 默认只返回 `Regular`，不返回 `Patch`。
   - 合并是否会做硬链接：否，26.8 `MergeTask` 无 `createHardLinkFrom` 调用，全部 5 处均在 `MutateTask.cpp`。
   - `always_use_copy_instead_of_hardlinks` 是否覆盖全部硬链接：**否**，`MutateTask.cpp:2913, 2927, 3195`（部分列变更、投影硬链接、列重命名硬链接）均无条件硬链接，未看此设置。
   - 26.8 删分区是否删补丁：RMT 走 `block_numbers` 所有分区含补丁分区（`TRUNCATE`），单分区 `DROP PARTITION` 靠 `clearUnusedPatchParts` 异步清；我们同事务给 `patch-*-p` 写 Drop 标记比 RMT 更及时，注意按 M2/M4 处理即可。

---

## 三、无问题

1. **元数据与变更核心协议**：元数据版本取 `/metadata` znode 版本、变更版本取全局 `block_number`、T2 原子修改 `/metadata` + `/columns` + `/incompatible_alter` + `/mutations/<N>`、条目内保存 `previous_metadata`/`previous_columns` 供 `getMetadataAsOfDataVersion` 重建历史元数据、读时即时应用快照，均完整对齐 SRMT，无协议漏洞。
2. **变更执行模型（分配 → 单服务产出 → CAS 发布 → 接管）**：沿用第一版 R1（发布前来源不进 `/outdated`，未产出条目可从零恢复）、R2（未产出条目数据监听）、R3（`last_commit` + `resolveCommit`）、R8（副本代 `CHECK_STAT`），避免了 SRMT 多副本重复算和校验不一致重拉，同时天然支持非确定性变更（对标官方 SMT）。
3. **对象借用核心设计**：`/pins/<owner>/ref-<borrower>` 扁平化记最初主人（无借用链）、持久子节点复用 `/pins` 的 `ZNOTEMPTY` 保护、删除借用者时同事务摘除 `ref-*`、私有对象只含本块新写对象，不会因会话过期或并发接管误删主人对象，复杂度远低于逐 blob 引用计数。
4. **合并与变更、删除标记、去重的交互规则**：相邻块当前变更版本一致检查、合并分配带 `check /mutations` 版本、空隙过期块同时检查层级与变更号、带去重合并要求当前元数据、删除标记只按块号覆盖、停合并同时停变更分配，均完整正确。
5. **轻量删除（A3）方案**：复用 26.8 默认 `alter_update` 路径走 A2 变更与对象借用，兼顾 `lightweight_update` 模式和 `lightweight_mutation_projection_mode`，简洁无问题。
6. **对标官方 SMT 覆盖度**：非确定性变更、`mutations_sync`/`alter_sync = 3`、不活跃副本清理截止时间、停合并停变更、`SYNC REPLICA LIGHTWEIGHT`、轻量删除与补丁块、投影均与官方公开能力对齐。

---

## 四、第 16 节待定问题倾向与理由

| 编号 | 倾向 | 理由 |
|---|---|---|
| **Q1** 表设置/注释 | **只改本服务（照 SRMT）**，全集群改靠 Replicated 库或 `ON CLUSTER` | 避免引擎层与库层两套设置真相源冲突，且单节点 stateless 测试直接通过。**注意**：设计稿低估了跨副本设置不一致的风险——`apply_patches_on_merge` 不一致会丢补丁，须按 **M4.4** 在合并谓词里兜底，不能依赖各副本设置一致。 |
| **Q2** 硬链接处理 | **对象借用（第 8.2 节）**，否决强制复制 | 已核实 26.8 `MutateTask.cpp:2913, 2927, 3195` 不看 `always_use_copy_instead_of_hardlinks`（选备选也得改官方文件）；且强制复制让轻量删除和投影物化失去意义。借用方案补齐 **S1** 后非常干净。 |
| **Q3** 补丁块间合不合并 | **A4 不合并补丁块** | 官方补丁合并的跨数据版本/跨在途版本竞态复杂（#119312、#120277），A4 靠合并应用补丁 + 清理无用补丁 + `APPLY PATCHES` 即可控量；需要时再作为后续独立优化加，不影响现有格式。 |
| **Q4** A5 是否排在 A4 前 | **强烈赞同先 A5（投影），再 A4（轻量更新）** | A5 仅 ~200 行、复用 A2 借用且几乎无新协调协议，就能解锁 ~195 个测试并尽早定型清单格式 2；A4 分布式竞态最集中（本次审查 M1–M4 全在 A4），放最后独立攻坚更稳妥。 |
| **Q5** 兼容第一版旧表 | **不兼容，删了重建** | 第一版未上线，没必要引入启动补建 6+ 个 Keeper 节点和旧清单兼容代码；在 `SharedPartManifest::parse` 和启动检查里明确报格式版本不匹配即可。 |
| **Q6** `IN PARTITION` 解析 | **先照 26.8 现状，不改官方文件**（文档标明已知限制） | 保持“不改官方文件”能大幅降低跟进 26.8 LTS 小版本的成本；且 26.8 本身的测试集不含 26.12 才合入的 PR #118500 回归测试。若后续实跑发现核心测试卡在这里，再最小范围回移植。 |
| **Q7** `/mutation_errors` | **必须保留**（按 **M5** 修正设计） | 共享存储只有一台执行变更，没有它其他副本的 `mutations_sync = 1/2/3` 和 `system.mutations` 全是盲的，坏变更会卡死 30 分钟。修好 M5 的 3 个缺陷后价值很大。 |
| **Q8** 不活跃副本截止时间 | **照官方 `shared_merge_tree_inactive_replica_cutoff_seconds`**（配合 **M6** 的 `/mutations_cleaned_up`） | 防止下线计算节点让 `/mutations` 无限膨胀，且官方已有现成表设置；配合 M6 水位节点后重连和 `waitForMutation` 均不会误判 KILL。 |
