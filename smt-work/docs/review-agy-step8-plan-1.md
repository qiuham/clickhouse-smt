# 第 8 步（ALTER、变更、KILL MUTATION、轻量删除、TTL）实施计划审查报告

- **审查对象**：`docs/2026-12-18-step8-alter-mutation-report.md` 第一节（基于 `8fcdf46e7`），对照设计稿 `docs/2026-12-16-smt-core-official-design.md` 第 5.7/5.8/5.9/5.12 节及官方开源代码。
- **审查范围与约束**：尊重协调方已定裁定（其它副本靠 watch `<表>/metadata` 传播 ALTER、本步开头抽表级 `ReplicaSet`、不做模拟 Keeper 单测、变更类 `2/3` 远端等待放第 10 步本步降为 `1` 并告警）。只读审查，未改代码。
- **总评**：方向与模块拆分（新建 `SharedMergeTreeMutations` 不再往表类塞协议、开头抽 `ReplicaSet`）正确，但计划有 **7 处必须改**（6 处逻辑/并发/边界缺口 M1–M6 + 1 处官方挂接点冲突 D1）需要在编码落定前补齐设计，另有 **4 条建议** 与对末尾 **7 个【推断】** 的逐条评审。

---

## 一、逻辑漏洞、边界与并发交互

### 必须改

#### M1：watch `<表>/metadata` 与 `ReplicatedMergeTreeAltersSequence` 结构错配、双节点读撕裂及 `lockForAlter()` 自死锁
- **计划位置**：第 1 节、第 3 节（照 `executeMetadataAlter` + `ReplicatedMergeTreeAltersSequence`）。
- **问题**：
  1. **跳版本死锁 / 错用新结构执行旧 ALTER 变更**：RMT 的 `ReplicatedMergeTreeAltersSequence`（`src/Storages/MergeTree/ReplicatedMergeTreeAltersSequence.h`）依赖 `/log` 中每条 `ALTER_METADATA` 各自携带**该版本的完整 `metadata_str` + `columns_str`**，因此能严格逐版 `meta(v) → data(v) → meta(v+1)` 串行推进。SMT 没有 `/log`，`<表>/metadata` 与 `<表>/columns` 只有最新覆盖值：当主副本连续提交 ALTER v1（带数据变更）和 ALTER v2 时，滞后/重连副本 watch `<表>/metadata` 只看到 v2、永远收不到 v1 快照。机械套用 `ReplicatedMergeTreeAltersSequence` 会直接死锁（`canExecuteMetaAlter(2)` 等 `data_finished(1)`，而 `canExecuteDataAlter(1)` 等 `metadata_finished(1)`）；若直接跳升本地结构到 v2 再跑 v1 的变更，当 v1/v2 触及同一列（如先 `MODIFY COLUMN x` 再 `DROP/RENAME COLUMN x`）时会用错结构导致失败或列损坏。
  2. **`metadata` 与 `columns` 两节点读撕裂**：ALTER 在一个 multi 里同时 `Set metadata` 和 `Set columns`；若其它副本分两次单点 `get(metadata)` 和 `get(columns)`，中间夹进下一次 ALTER 会读到 v1 的 `metadata` 配 v2 的 `columns`。
  3. **发起方 `alter()` 持有 `AlterLockHolder` 时的自死锁**：`InterpreterAlterQuery` 调 `storage->alter(commands, ctx, table_lock_holder)` 时已持有 `AlterLockHolder`；若 `alter()` 在释放它之前就等待后台 watch 任务执行 `executeMetadataAlter()`（照 `StorageReplicatedMergeTree.cpp:6788` 会再次调用 `lockForAlter()`），**必然自死锁**！官方 `StorageReplicatedMergeTree.cpp:7208` 在提交后显式调用 `table_lock_holder.unlock()` 再进入等待。
- **改法**：
  1. 解决跳版本问题（二选一，推荐其一明确落定）：
     - **方案 A（推荐）**：在 `SharedMergeTreeMutationEntry` 中对 `alter_version != -1` 的条目同时保存该 `alter_version` 对应的 `metadata_str` 与 `columns_str`（仅带数据变更的 ALTER 才会建条目，体积很小），滞后副本便可按 `alter_version` 逐版精确重放，真正匹配 `ReplicatedMergeTreeAltersSequence`；纯结构 ALTER 没有数据变更，可直接快进到最新 `metadata` 版本。
     - **方案 B**：严格禁止在存在未完成 ALTER mutation 时发起下一个带结构变更的 ALTER（扩充 RMT `StorageReplicatedMergeTree.cpp:6980-6997` 的 `checkDropOrRenameCommandDoesntAffectInProgressMutations` 检查），确保任意时刻最多只有一个未完成 ALTER mutation。
  2. 读 `<表>/metadata` 与 `<表>/columns` 必须走单次 `zookeeper->tryGet({metadata_path, columns_path})`（Keeper 单个 `MultiRead` 原子快照）。
  3. `alter()` 提交成功后必须先 `table_lock_holder.unlock()`（照 `StorageReplicatedMergeTree.cpp:7208`）再等待本机应用与远端 `alter_sync = 2/3`；并处理 `ZBADVERSION` 区分：`metadata` 冲突抛 `CANNOT_ASSIGN_ALTER`（R:7187-7193），仅 `mutations` 冲突则放锁重试（R:7202）。

---

#### M2：结果未知判定缺纯/混合 ALTER 分支，且独立变更“未截断证明”条件缺失
- **计划位置**：第 2 节第 3 条、第 3 节。
- **问题**：
  1. **纯结构 ALTER 与混合 ALTER 的结果未知完全未覆盖**：纯 ALTER 不创建变更条目，没有操作 ID；若 `Set(metadata, V)` + `Set(columns)` 返回硬件错误，不能盲目重试或吞掉，必须在栅栏后读 `metadata` 的 `(version, data)`：仍为 `V` 则确定未提交；变为 `> V` 则核对内容或报结果未知。混合 ALTER 若条目已快速截断，也需联合 `metadata` 版本判定。
  2. **独立变更（`mutate`）缺少“什么情况才能安全重发”的判定条件**：计划只写“找不到但可能已被截断 → 报结果未知、不重发”，未定义**未截断的充分条件**。
  3. **硬件错误时块号锁释放**：必须明确在 `tryMulti` 返回硬件错误时同样立即释放 `partition_block_numbers_holder`（不带锁进入等待/报错），防止残留的临时块号锁永久卡死后续 DROP 与变更完成判定。
- **改法**：
  1. 发起第 1 步同时记录 `mutations` 节点的 `(version V, czxid)` 与当前已有子节点的最大序号 `max_seq_before`；
  2. 硬件错误 → 先放本地块号锁 → 过验证域栅栏（`getZooKeeperAfterFence()`）→ 读 `mutations` 当前 stat 与子节点：
     - `version == V && czxid == orig_czxid`：**确定未提交**，可安全重试；
     - `version > V` 且在序号 `> max_seq_before` 的条目中按操作 ID 找到自己：**确定已提交**，取出 `znode_name` 继续等待；
     - `version > V` 且未找到自己：仅当 `finished_mutations_to_keep == 0`（全保留）或**现有最小序号 `<= max_seq_before + 1`（或 `max_seq_before` 节点仍在）且无前缀截断**时可确定未提交并重试；否则说明 `V` 之后可能发生过截断，**必须报结果未知、绝不重发**。
  3. 补齐纯/混合 ALTER 遇硬件错误的栅栏后 `metadata` 版本核对逻辑。

---

#### M3：发布核对 `Check(metadata, V)` 漏了第 7 步分区命令，且写入按新结构重写的边界未闭环
- **计划位置**：第 3 节第 3 条。
- **问题**：
  1. **漏掉分区命令**：现有 `SharedMergeTreePartitionCommands.cpp:973-982, 1103-1111, 1202-1210`（`ATTACH PART/PARTITION`、`ATTACH FROM`、`REPLACE FROM`、`MOVE TO TABLE`）写入新分片记录时都带了 `record.metadata_version = metadata_snapshot->getMetadataVersion()`，**但提交 multi 均未加 `Check(table_path / "metadata", metadata_snapshot->getMetadataVersion())`**。并发 ALTER 推进到 `V+1` 并截断后，分区命令会把标着旧 `metadata_version = V` 的分片越过新 ALTER 发布进表，打破截断端“旧结构分片不可能越过新 ALTER 发布”的不变量。
  2. **写入（`SharedMergeTreeSink`）按新结构重写存在死循环与不兼容列边界**：当前 `SharedMergeTreeSink.cpp:834-837` 遇 `metadata_check_idx` 冲突直接抛 `INCOMPATIBLE_COLUMNS`。若改为“按新结构重写”，**重写前必须先同步把本副本本地 `InMemoryMetadata` 追平到 Keeper 新版本**，否则 `getInMemoryMetadataPtr()` 仍是旧版本 V，重写再提交会立刻再撞 `ZBADVERSION` 空转；同时必须释放旧块号锁、撤销旧临时分片、设重试上限，且遇到不兼容列（如已 `DROP COLUMN` 或类型转换失败）时应立即报错给客户端。
  3. **合并/变更撞 `Check(metadata)`**：同样应在放弃当前意图前主动触发本副本刷新 `metadata`，避免下一轮立刻用旧结构再抢同一批源分片反复撞墙。
- **改法**：
  1. 为 `ATTACH` / `ATTACH FROM` / `REPLACE FROM` / `MOVE TO TABLE`（源与目标表）的提交 multi 统一补上 `Check(metadata, snapshot->getMetadataVersion())`，冲突时刷新结构、重新做结构兼容性检查后再重试；
  2. 明确写入重写闭环：释放旧锁/临时对象 → 同步拉齐本地 `metadata` 到 Keeper 最新版本 → 按新 `metadata_snapshot` 校验/转换块并重新写片与拿号（有界重试，不兼容直接抛异常）。

---

#### M4：ALTER 条目截断未覆盖 `outdated_parts/` 旧分片与未追平活跃副本，且未定义连续前缀截断
- **计划位置**：第 5 节第 4 条。
- **问题**：
  1. **`outdated_parts/` 里的旧 `metadata_version` 分片看不见**：设计稿 5.7 明确“还有分片（**含仍可读的 outdated 分片**）的元数据版本早于某个 ALTER 条目时，这个 ALTER 条目不截断”。但第 5 步实现的 `OutdatedPartsBatch` 只存了 `(name, record_czxid)`，**没有 `metadata_version`**！如果只扫描 Keeper `parts/`，当最后一个旧版本分片被变更替换进 `outdated_parts/`、而某台远端副本上还有长查询正在读该 Outdated 分片时，截断会误删它所需的 ALTER 转换条目！
  2. **未追平新结构的活跃副本**：若某活跃副本 `replicas/<r>/metadata_version < alter_version`，截断该 ALTER 条目会让它来不及补齐转换。
  3. **跳删会制造序号空洞**：若条目 1（旧 ALTER）被钉住不能删，而直接删掉后面已完成的条目 2..105，会在 `mutations/` 产生序号空洞，导致 M2 结果未知的“按最小序号判断是否截断”失效。
- **改法**：
  1. 在 `OutdatedPartsBatch::Part` 中增设可选字段 `metadata_version`（向后兼容旧批次无该字段时保守视为版本 0），或当 `outdated_parts/` 存在无版本号旧批次时保守阻断旧 ALTER 截断；
  2. 截断条件同时要求：所有 Keeper `parts/` 活跃记录、所有 `outdated_parts/` 批次分片、所有在途 `intention-*` 来源分片的 `metadata_version >= alter_version`，且所有非失活（或 cutoff 内）副本的 `replicas/<r>/metadata_version >= alter_version`；
  3. 截断采用**严格连续已完成且可截断前缀**（照 RMT `ReplicatedMergeTreeCleanupThread.cpp:583` 的 `min_pointer` 前缀模型），遇首个不可截断条目即停止，不制造序号空洞。

---

#### M5：方式 B（默认开启）如何派发变更未定义；多变更屏障、ALTER 被 KILL 拆分及本机在途任务取消缺失
- **计划位置**：第 4 节、第 5 节第 3 条。
- **问题**：
  1. **方式 B 默认开启，但协调协议目前不支持变更**：当前 `shared_merge_tree_enable_coordinated_merges = true`，`SharedMergeTreeMergeSelectingTask::run()`（`:257`）在方式 B 下跳过 `selectAndClaim()`；而 `MergeCoordinator` 与 `SharedMergeTreeInterserverEndpoints` 的 `MergeAssignment` 协议完全没有 `mutation_version` / `alter_version` / 任务类型字段。计划只写了一句“方式 A、方式 B 都要”，没有说明方式 B 下变更是扩展 `MergeCoordinator` 协议派发，还是由 `SharedMergeTreeMergeSelectingTask` 独立选变更（只让方式 B 管合并）。
  2. **多变更合并执行的屏障与 `is_killed` 细节**：
     - 参照 `ReplicatedMergeTreeMergePredicate.cpp:202-255`：`containBarrierCommand()` 的变更不能与前后变更合并到同一任务；ALTER 变更必须作为单次执行的上限截断（不能跨过未完成 ALTER 打包后续变更）；单次最多打包 `replicated_max_mutations_in_one_entry` 条。
     - **ALTER 变更被 KILL 的特殊语义**：设计稿 5.7 规定“KILL 跳过的是数据命令，结构转换照留”，计划第 5 节未说明被 KILL 的 ALTER 条目如何区分“跳过数据重写、保留 `getOnFlyMutationCommandsForPart` 的列结构转换”。
  3. **KILL 未取消本机及对端正在运行的 `MutateTask`**：官方 `StorageReplicatedMergeTree.cpp:8667-8673` 在 KILL 后会立即调 `getContext()->getMergeList().cancelPartMutations(getStorageID(), partition_id, block_number)` 终止在途大变更；计划只等提交时 `Check` 版本失败才放弃，会白白浪费整个重写 IO 与 CPU。
- **改法**：
  1. 明确方式 B 下变更的分配归属：若进 `MergeCoordinator`，需补全 `MergeAssignment` 协议字段（兼容版本）、`selectMerges()` 中合并与变更的配额/选择顺序、`filter()` 中对 `is_killed` 与已被变更覆盖的过滤；若本步让 `SharedMergeTreeMergeSelectingTask` 在方式 A/B 下统一负责变更选择（带 rendezvous hash 错峰）并在第 10/11 步再并入协调者，也需在计划里显式写清，绝不能留白。
  2. 明确 `getExpectedMutationVersion` 的 barrier、ALTER 截断、`replicated_max_mutations_in_one_entry` 规则，以及 `is_killed = 1` 的 ALTER 条目在读时转换与数据执行上的分离处理。
  3. KILL 写 Keeper 后立即调 `getContext()->getMergeList().cancelPartMutations(...)`；其它副本 watch 到条目变为 `is_killed = 1` 时同样调用 `cancelPartMutations(...)`。

---

#### M6：“旧变更不作用新分区实例”缺少读路径 `block_numbers/<p>.czxid` 缓存，且空分区自动清理遗漏官方 `lifetime` 与开关
- **计划位置**：第 5 节第 2 条、第 8 节第 2 条。
- **问题**：
  1. **`getMutationsSnapshot()` 在 `SELECT` 热路径无法直读 Keeper**：计划用 `entry.czxid >= block_numbers/<p>.czxid` 判断旧变更是否作用于分区实例，但 `SELECT` 每次构快照都会调 `getMutationsSnapshot()`。若不在内存中随分区变更同步缓存每个分区的 `block_numbers/<p>.czxid`，要么热路径打 Keeper，要么用过期缓存把旧 `ALTER DELETE` 在读时误作用到重建的新分区实例分片上！还要注意 `StorageSharedMergeTree.cpp:1171-1181` 只重建 `parts/<p>` 而不重建 `block_numbers/<p>` 的分支，不能混用 `parts/<p>.czxid` 代替 `block_numbers/<p>.czxid`。
  2. **空分区自动清理遗漏官方开关和等待时长**：官方 `MergeTreeSettings.cpp:2275-2278` 明确定义了 `shared_merge_tree_enable_automatic_empty_partitions_cleanup`（默认 `true`）与 `shared_merge_tree_empty_partition_lifetime`（默认 `86400` 秒）。计划第 8 节说“放 `ReduceBlockingPartsTask` 收尾之后做”，未提这两个设置和满 `lifetime` 秒（按 Keeper 节点 `mtime` 与 Keeper 当前时间判定，不能刚空就立刻删），也未写“存在未完成变更涉及该分区、或无法证明旧变更已隔离时不得清理”（设计稿 5.12 第 743 行）。
- **改法**：
  1. 在 `SharedMergeTreePartsUpdater` / `SharedMergeTreeMutations` 中维护 `partition_id -> block_numbers_czxid` 内存映射（在 `updateVirtualParts()` 首次发现新分区或分区 `czxid` 变化、以及加载/更新 `mutations` 时批量刷新），确保 `getMutationsSnapshot()` 纯内存 O(1) 判定且与当前分区实例一致。
  2. 空分区自动清理严格接入 `shared_merge_tree_enable_automatic_empty_partitions_cleanup` 与 `shared_merge_tree_empty_partition_lifetime`（用 Keeper `mtime` 计时，测试可通过改小 setting 加速验证）；且仅当该分区在 `mutations/` 中无未完成条目、无活跃分片/意图/范围、无 `block_numbers/<p>` 锁时执行原子删除。

---

### 建议

#### S1：变更完成条件与 `system.mutations` 一致性细节
- 计划第 5 节的完成条件应明确：**同时对 `parts/<p>` 中被 drop range 覆盖但尚未收尾的旧记录视作已删除**（否则 `SYSTEM STOP REDUCE BLOCKING PARTS` 期间，DROP 掉的旧分片会让先前的变更永久无法完成）；并且 `getMutationsStatus()` 应正确填充 `is_killed`（`StorageSystemMutations.cpp:107-112`）、`parts_to_do_names`、`parts_in_progress_names`、`latest_fail_*`（仅内存）。

#### S2：轻量删除默认 `lightweight_deletes_sync = 2` 的兼容确认
- `src/Interpreters/InterpreterDeleteQuery.cpp:221-224` 在 `lightweight_delete_mode = ALTER_UPDATE` 时会自动把 `mutations_sync` 设为 `lightweight_deletes_sync`（`src/Core/Settings.cpp:5094` 默认值为 **2**）。计划第 6/7 节应显式确认：`DELETE FROM` 触发 `mutations_sync = 2` 时按协调方裁定降级为 `1` + 日志告警，**绝不报错拒绝**，同时 `test/step8-alter/step8_test.sh` 应覆盖默认设置下的 `DELETE FROM`。

---

## 二、官方做法接续、自造检查与 7 个【推断】逐条审查

### 必须改

#### D1：`MergeTreeData::checkAlterIsPossible()` 硬编码调用 `isReadonlySetting`，未接 `isSMTReadonlySetting`
- **计划位置**：第 3 节第 5 条（“`MODIFY/RESET SETTING`：本地建表语句；可改项用 `isSMTReadonlySetting`（MTS:3202）”）。
- **官方代码核实**：
  - `src/Storages/MergeTree/MergeTreeSettings.cpp:3202-3212` 提供了官方云版专用函数 `MergeTreeSettings::isSMTReadonlySetting(name)`（允许修改 `index_granularity` 和 `index_granularity_bytes`）。
  - 但开源 `src/Storages/MergeTree/MergeTreeData.cpp:6257, 6298` 的 `MergeTreeData::checkAlterIsPossible()` 直接硬编码调用了静态函数 `MergeTreeSettings::isReadonlySetting(setting_name)`，**不是虚函数，也没有 `#if CLICKHOUSE_CLOUD` 分支**。
  - `InterpreterAlterQuery` 在调用 `storage->alter()` 前会先调用 `table->checkAlterIsPossible()`，若不处理，`ALTER TABLE t MODIFY SETTING index_granularity = 4096` 根本进不到 `StorageSharedMergeTree::alter()` 就会直接抛 `READONLY_SETTING`。
- **改法**：不要在 `StorageSharedMergeTree` 里复制上千行 `MergeTreeData::checkAlterIsPossible()`；推荐在 `MergeTreeData.cpp:6257, 6298` 用 `#if CLICKHOUSE_CLOUD` 挂接 2 行（`isSharedStorage() ? MergeTreeSettings::isSMTReadonlySetting(setting_name) : MergeTreeSettings::isReadonlySetting(setting_name)`），与官方 `isSMTReadonlySetting` 注释（`MergeTreeData.cpp:13471`）完全呼应。

---

### 建议

#### S3：接齐官方已有故障点、设置与事件，不另起私名
- 故障点（`src/Common/FailPoint.cpp`）：`smt_mutate_task_pause_in_prepare`（`:302`）、`smt_mutate_only_second_part`（`:130`）、`smt_wait_next_mutation`（`:155`）、`smt_commit_merge_mutate_zk_fail_before_op` / `_after_op`（`:53-54`）。
- 表级 `ReplicaSet`（本步开头抽取）：严格接上 `shared_merge_tree_replica_set_max_lifetime_seconds`（`MergeTreeSettings.cpp:1680-1684`，含 `0` → `[0, 200ms]` 特例）、`ProfileEvents::SharedMergeTreeReplicaSetUpdateTaskRuns` / `SharedMergeTreeReplicaSetUpdatesFromZooKeeper*`（`ProfileEvents.cpp:1397, 1432-1434`）以及 `CurrentMetrics::SharedMergeTree{Max,Min}{Active,Inactive,}Replicas`（`CurrentMetrics.cpp:469-474`）。
- 变更选片与限制：接上 `max_replicated_mutations_in_queue`、`replicated_max_mutations_in_one_entry`、`CompactionStatistics::getMaxSourcePartBytesForMutation`、`shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations`（`MergeTreeSettings.cpp:1558`）。
- `alter_sync = 2/3` 等待失活副本：接上官方 `replication_wait_for_inactive_replica_timeout`（`Core/Settings.cpp:1018-1026`，照 `StorageReplicatedMergeTree.cpp:7731-7786`）。
- 禁止修改的设置：同 `StorageReplicatedMergeTree.cpp:6882-6886`，拒绝 `MODIFY SETTING table_readonly`（含混合 ALTER）；混合 settings+comment 照 `StorageReplicatedMergeTree.cpp:6927-6949` 走 `areNonReplicatedAlterCommands()`。

#### S4：测试补充建议（`step8_test.sh`）
- 在计划第 10 节的 6 组用例基础上，建议增补 3 个高价值回归：
  1. 连续两次带数据变更的 ALTER（如 `MODIFY COLUMN` 后接 `RENAME/ADD COLUMN`）+ 滞后/重启副本恢复（验证 M1 跳版本不死锁、不损坏列）；
  2. `ALTER MODIFY SETTING index_granularity = 4096` 与新旧粒度分片共存可读（验证 D1）；
  3. 方式 B 默认开启下 `ALTER UPDATE` / `DELETE FROM` / `KILL MUTATION`（验证 M5 方式 B 派发、在途任务立即取消、以及默认 `lightweight_deletes_sync = 2` 降级为 1 正常返回）。

---

### 计划末尾 7 个【推断】逐条核查

| # | 计划【推断】 | 核查结论 | 依据与修改要求 |
|---|---|---|---|
| 1 | 条目文本格式和字段（`SharedMergeTreeMutationEntry`） | **合理（需微调）** | 官方 `src/Backups/BackupCoordinationReplicatedTables.cpp:5` 证实路径 `Storages/SharedMergeTree/SharedMergeTreeMutationEntry.h`，`StorageSystemMutations.cpp:107` 证实 `is_killed`。文本格式应沿用 `ReplicatedMergeTreeMutationEntry::writeText/readText`；若采用 M1 方案 A，ALTER 变更条目需顺带存该版本的 `metadata` + `columns`。 |
| 2 | 按操作 ID 判定结果未知 | **方向合理，条件不全（见 M2）** | 顺序节点同 multi 内不可互引（`KeeperStorageImpl.cpp:318-331`），写入条目内反查合理；但必须补上发起前 `mutations` 版本 `V` + `max_seq_before` 的未截断证明，及纯/混合 ALTER 的结果未知分支。 |
| 3 | 其它副本靠 watch `metadata` 应用 ALTER | **符合裁定，但不能硬套 `AltersSequence`（见 M1）** | `DatabaseReplicated::shouldReplicateQuery` 证实 SMT 必须自己传播 ALTER；但 watch 覆盖节点会跳版本，必须按 M1 解决与 `ReplicatedMergeTreeAltersSequence` 的错配、用单次 `MultiRead` 读 `metadata`+`columns`，并在 `alter()` 等待前 `table_lock_holder.unlock()`。 |
| 4 | 条目与分区实例按 czxid 比较 | **合理，需补读路径缓存（见 M6）** | 用 `entry.czxid >= block_numbers/<p>.czxid` 无需自造实例号；但 `getMutationsSnapshot()` 必须在内存中维护同步的 `partition_id -> block_numbers_czxid` 映射，不可每次 `SELECT` 查 Keeper。 |
| 5 | ALTER 条目截断看旧 `metadata_version` 分片 | **方向对但漏了 `outdated_parts` 与前缀截断（见 M4）** | 必须覆盖 Keeper `parts/`、`outdated_parts/`（需补 `metadata_version` 或保守阻断）、在途意图与活跃副本 `metadata_version`，且必须严格按连续前缀截断，不留序号空洞。 |
| 6 | 空分区清理挂在 `ReduceBlockingPartsTask` 之后 | **挂点可接受，缺官方设置与计时（见 M6）** | 必须接入官方 `shared_merge_tree_enable_automatic_empty_partitions_cleanup` 与 `shared_merge_tree_empty_partition_lifetime`（按 Keeper `mtime` 计时），且有未完成变更涉及该分区时禁止清理。 |
| 7 | 变更 `2/3` 远端等待放第 10 步 | **符合裁定（注意 `DELETE FROM` 默认值，见 S2）** | 本步按 `1` 处理并打告警日志，绝不对默认 `lightweight_deletes_sync = 2` 报错；纯结构 ALTER 的 `2/3` 按 PR #117365 走 `replicas/<r>/metadata_version` + `replication_wait_for_inactive_replica_timeout`。 |
