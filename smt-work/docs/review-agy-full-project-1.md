# 全项目官方路径审查报告（第 1–13 步 + Stateless 修复全量）

- **审查基线**：`/home/ham/work-clickhouse-smt/ClickHouse-official`，分支 `smt-official`，`HEAD = 66c851b3b`，官方起点 `6e37833a4`（ClickHouse 26.8 antalya）。
- **变更规模**：`git diff --stat 6e37833a4 HEAD` 共 132 个文件（+26701 -11），其中修改官方原有文件 **32 个**（+957 -11），新增文件 **100 个**。
- **独立审查声明**：未查阅任何 `docs/review-openai-*` 报告。
- **总体结论**：**不放行（必须改 17 项，建议 6 组，只登记 4 项）**。32 个官方文件总体克制、绝大多数属于恢复被剥离的 `CLICKHOUSE_CLOUD` 声明/挂接点，但存在 2 处官方文件内真实缺陷（`Context.cpp` 池会话漏接重连/热重载、`InterpreterSystemQuery.cpp` 用裸 `typeid_cast` 替代官方 `castStorage`）；机械对账与 7 个核心文件深审另发现 15 处实质性并发、异常安全、数据损坏/泄漏及 RMT 照搬失配问题。

---

## 一、机械对账汇总（A1–A5、B、C 命令与条数）

每项均给出实际执行的命令与精确条数：

| 项目 | 实际执行命令 | 精确结果条数 | 关键缺口摘要 |
|---|---|---|---|
| **A1 设置** | 扫描 `6e37833a4:src/Core/{Settings,ServerSettings}.cpp` 与 `src/Storages/MergeTree/MergeTreeSettings.cpp` 的 `DECLARE(...)` 并在 `HEAD` 全部 132 个改动/新增文件中 `git grep`；另对照 `03999_settings_history_baseline.tsv` 中全部 57 个 `shared_merge_tree*` 设置 | `Settings.cpp` 匹配 27 项（已用 13、基线已接 3、未用 11）；`ServerSettings.cpp` 匹配 12 项（已用 9、未用 3）；`MergeTreeSettings.cpp` 匹配 54 项（含 `03999` 全部 51 项：已用 42、未用 9） | **真实泄漏**：`shared_merge_tree_memo_ids_remove_timeout_seconds` 0 引用，`memo_ids/` 永不清理；`replicated_deduplication_window` 仅作布尔检查，`deduplication_hashes/` 永不按窗口淘汰（见 **M3**）。另 6 项调优设置未用、2 项属已登记的 `PartCheckThread`（见第五节）。 |
| **A2 故障点** | 扫描 `6e37833a4:src/Common/FailPoint.cpp` 中含 `smt` / `shared_merge_tree` / `shared_` 的定义，在 132 文件与基线 `src/` 分别 `git grep` | 共 **46** 个故障点：我方已接 **24** 个（31 处触发点）、未接 **22** 个（其中 2 个属 `shared_set_*`、2 个属轻量快照桩、1 个属 `system_log_pipeline`、1 个属已登记的 `smt_detach_part_replica_set_change_before_commit`，其余 16 个属可补测试点） | 已接 24 个中触发位置与 `ONCE`/`REGULAR`/`PAUSEABLE_ONCE` 类型均核实正确；未接项中核心路径故障点记为 **S6**。 |
| **A3 指标/事件/错误码** | 扫描 `6e37833a4:src/Common/{ProfileEvents,CurrentMetrics,ErrorCodes}.cpp` 中 SMT/Keeper 盘相关项并在 132 文件 `git grep` | `ProfileEvents` 共 **159** 项（除去基线自用的 40 项 `KeeperLSMT*` 与 15 项 `BlobKiller/Copier` 后，SMT+Keeper 盘共 **104** 项：已用 **81**、未用 **23**）；`CurrentMetrics` 共 **27** 项（除去基线 6 项 `BlobKiller/Copier` 后 **21** 项：已用 **17**、未用 **4**）；`ErrorCodes` 副本相关 **18** 项（已用 3） | **17 个 `MetadataFromKeeper*` ProfileEvents**（`ProfileEvents.cpp:1014-1030`）及 **`MetadataFromKeeperCacheObjects`**（`CurrentMetrics.cpp:557`）全部为 0 引用；另有 `SharedMergeTreeAssignedCurrentParts`、`SharedMergeTree{Min,Max}Partitions`、`SharedMergeTreeSelectPartsForFullFetchMicroseconds` 未接（见 **S1**）。 |
| **A4 官方测试断言** | `git grep -F "<pat>" 6e37833a4 -- tests/queries tests/integration`（6 个模式） | `SharedMergeTree`：**33 行 / 31 文件**；`shared_merge_tree`：**85 行 / 20 文件**；`system.virtual_parts` / `shared_merge_tree_{fetches,outdated_parts,condemned_parts}`：各 **0 行**（英文文档仅 5 处，无列定义） | 核出：`system.virtual_parts.mutation_version` 硬编码 0（**M4**）；两张 Keeper 系统表缺 `setCurrentComponent`（**M5**）；`04758:22-23` 证实官方 `SYNC REPLICA` 确实不刷新表结构（避免误报），但 `STRICT` 模式未实现（**S4**）；`02491:4`/`02950:5` 证实官方 SMT **不**实现 `ActionLocks::Cleanup`（记入第五节复议）；4 张系统表缺 `REGISTER_SYSTEM_TABLE_SOURCE`（**S6**）。 |
| **A5 官方 CLOUD 块调用** | 扫描 `6e37833a4` 中所有 `#include` 我方 100 个新增头文件的官方文件 | 共 **20 个新增头文件**被 **38 处**官方基线文件 include（含 `SharedDatabaseCatalog.h` 14 处、`BackupsHelper.h` 3 处、`MetadataStorageFromKeeper.h` / `StorageSharedMergeTree.h` / `MergeMutateIntention.h` / `SharedMergeTreeMutationEntry.h` 等） | 全部真实接入与桩接口均已核验：`AsyncBlockIDsCache<StorageSharedMergeTree>` 已接；`BackupCoordinationReplicatedTables.cpp:5`、`FunctionsMergeTreePartInfo.cpp:5`、`ServerAsynchronousMetrics.cpp:42` 在基线里仅留 `#include` 无调用；`SharedDatabaseCatalog::initialized() == false`、`ReadFromMergeTreeAtWorker::canCreateFrom() == false`、`EnabledMaskingPolicies` 返回空均安全不崩。 |
| **B 32 个官方文件** | `git diff --diff-filter=M 6e37833a4 HEAD`（1649 行，逐行全读） | **32** 文件（+957 -11）：推断补回/编译修复 **21** 处、新挂接 **9** 处、自造/需修正 **5** 处 | 详见第二节完整逐 hunk 分类表与 **M1 / M2 / S2 / S3**。 |
| **C RMT/MergeTree 照搬** | `git grep -n -i "ReplicatedMergeTree\|RMT\|StorageMergeTree\|As R:\|like MergeTree" -- src/Storages/SharedMergeTree/ src/Storages/StorageSharedMergeTree.{h,cpp}` | **204** 处匹配（跨 27 个文件） | 甄别出 5 处实质性 SMT 失配（并入 **M10 / M12 / M13 / M15 / M17**），其余均适配 SMT 或已有官方依据/已登记。 |

---

## 二、32 个官方原有文件逐 hunk 分类（Task B）

| # | 文件（改动量） | 分类 | 依据出处（官方基线 `6e37833a4`） | 审查结论 |
|---|---|---|---|---|
| 1 | `CMakeLists.txt` (+1 -1) | 新挂接 | `:26` `set(CLICKHOUSE_CLOUD 1)` | 通过 |
| 2 | `programs/CMakeLists.txt` (+14) | 推断补回 | `programs/main.cpp` 在 `#if CLICKHOUSE_CLOUD` 下已分派这 4 个子程序 | 通过 |
| 3 | `src/CMakeLists.txt` (+6) | 推断补回 | `MetadataStorageFactory.cpp:5`、`AsyncBlockIDsCache.cpp:5` 等已 include 这两个目录 | 通过 |
| 4 | `src/Access/AccessControl.h` (+10) | 推断补回 | `ContextAccess.cpp:485` 已在 `#if CLICKHOUSE_CLOUD` 下调 `access_control->getEnabledMaskingPolicies` | 通过 |
| 5 | `src/Access/ContextAccess.h` (+3) | 推断补回 | 同上，前置声明 `EnabledMaskingPolicies` | 通过 |
| 6 | `src/Backups/BackupEntryWithChecksumCalculation.cpp` (+9 -1) | **自造【推断】** | 内联 `blobs.list` 文件无远端对象导致 `calculateChecksumFromRemotePath` 报 `size decreased`；用户已批 | 通过（仅在 `getStorageObjects().empty()` 退回 `FromReading`，不吞截断） |
| 7 | `src/Backups/BackupImpl.cpp` (+2) | 编译修复 | 基线 `:1689-1695` `if (use_archive)` 缺大括号，开 `CLICKHOUSE_CLOUD && USE_SSL` 无法编译 | 通过 |
| 8 | `src/Backups/BackupImpl.h` (+4) | 推断补回 | `IBackup.h:127` 在 `CLOUD` 下为 `virtual`，需 `override` | 通过 |
| 9 | `src/Backups/RestorerFromBackup.h` (+7) | 推断补回 | `RestorerFromBackup.cpp:839` 在 `CLOUD` 下已引用 `backup_info_for_restore` | 通过 |
| 10 | `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp` (+6 -1) | **自造【推断】** | 基线 `:419` 仅读 `WriteSettings::inline_file_max_bytes`；已核实 `MergeTreeDataWriter`/`MergeTask`/`MutateTask` 等 25 处均传 `context->getWriteSettings()` 不知表配置，盘层补查最小 | 通过（仅 5 行 CLOUD 块，已标【推断】） |
| 11 | `src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h` (+8) | **自造【推断】** | 配合 #10 新增虚方法 `getInlineFileMaxBytes` | 通过（已标【推断】） |
| 12 | `src/Interpreters/Context.cpp` (+171) | 混合：推断补回（3 个 CLOUD 桩方法）+ **新挂接**（`PartsKiller`/`SnapshotCleaner` 生命周期、`getPooledZooKeeper` 对应 `ServerSettings.cpp:1553` `max_zookeeper_pooled_connections`） | 3 个桩见 `RestorerFromBackup.cpp:926`、`DatabasesCommon.cpp:428`、`DistributedPlanExecutor.cpp:1225`；线程/池名见 `ServerSettings.cpp:1362-1377, 1553` | **必须改（M1）**：`reconnectZooKeeper` 与 `reloadZooKeeperIfChanged` 漏掉 `zookeeper_pool` |
| 13 | `src/Interpreters/Context.h` (+28) | 同 #12 | 同 #12 | 随 M1 |
| 14 | `src/Interpreters/InterpreterCreateQuery.cpp` (+304) | 混合：推断补回（`convertTableEngineForCloud`/`allowPreserveEngine` 声明已在基线 `InterpreterCreateQuery.h:152,221`，语义在 `Settings.cpp:6547-6557`；3 处 Shared 族识别）+ **自造【推断】**（`isRemoteInlineDisk` 手写 90 行 AST/盘类型表） | `InterpreterCreateQuery.h:152,221`、`Settings.cpp:6547-6557` | **建议（S3）**：`isRemoteInlineDisk` 可复用官方 `getDiskConfigurationFromAST`；其余逻辑与权限核对无误 |
| 15 | `src/Interpreters/InterpreterSystemQuery.cpp` (+56) | 推断补回 / 新挂接 | `ActionLocksManager.cpp:23-24`、`ASTSystemQuery` 已有 `STOP/START VIRTUAL_PARTS_UPDATE`/`REDUCE_BLOCKING_PARTS`；`RESTART REPLICA`/`SYNC REPLICA`/`WAIT LOADING PARTS` 为 SMT 分派 | **必须改（M2）**：`:1480, 2291` 用裸 `typeid_cast` 漏掉代理/延迟表；另 **S2** 缺 `DROP REPLICA`/`RESTORE REPLICA` |
| 16 | `src/Planner/CollectSets.cpp` (+1 -1) | 编译/空指针修复 | 基线 `:121` `if (storage_set->getName() == "SharedSet")` 漏判空指针 | 通过 |
| 17 | `src/Processors/QueryPlan/ReadFromMergeTree.cpp` (+32) | 新挂接【推断】+ 修复 | `:2422, 5011` 副本缺块即时加载（用户已定方案）；`:6604` 修复 `supportsBucketedRead` 误放行（检查 `ReadFromMergeTreeAtWorker::canCreateFrom`） | 通过 |
| 18 | `src/Processors/QueryPlan/ReadFromObjectStorageStep.cpp` (+38) | 推断补回（桩） | 基线 `ReadFromObjectStorageStep.h:46-55` 与 `makeDistributed.cpp` 在 `CLOUD` 下已声明/调用 | 通过 |
| 19 | `src/Processors/QueryPlan/ReadFromObjectStorageStep.h` (+1) | 推断补回 | `makeDistributed.cpp` 在 `CLOUD` 下已调 `totalRows()` | 通过 |
| 20 | `src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp` (+75) | 混合：`:261-290` 推断补回（`tryCommitTransaction`/`undoTransaction`，基线 `.h:51-52` 已声明 `override`）+ `:295-334` **自造【推断】**（`freeze` 覆盖，经官方 `ClonePartParams.external_transaction`，用户已批） | `DataPartStorageOnDiskFull.h:51-54`、`DataPartStorageOnDiskPacked.cpp:570` | 通过 |
| 21 | `src/Storages/MergeTree/DataPartStorageOnDiskFull.h` (+11) | 同 #20（`freeze` 覆盖声明） | 同 #20 | 通过 |
| 22 | `src/Storages/MergeTree/IDataPartStorage.h` (+10) | 推断补回 | `DataPartStorageOnDiskFull.h:51-54` 与 `Packed.h:91,115-116` 已标 `override` | 通过 |
| 23 | `src/Storages/MergeTree/IMergeTreeDataPart.h` (+5) | 推断补回 | `MergeFromLogEntryTask.cpp:412`、`MutateFromLogEntryTask.cpp:308`、`ReplicatedMergeTreeSink.cpp:747` 已写 `part->is_prewarmed = true` | 通过 |
| 24 | `src/Storages/MergeTree/MergeTreeData.cpp` (+18 -2) | 推断补回 | `MergeTreeSettings.cpp:3202` `isSMTReadonlySetting` + `MergeTreeData.cpp:13471` 注释已写明 | 通过 |
| 25 | `src/Storages/MergeTree/MergeTreeData.h` (+14 -1) | 混合：`:48, 1355` 推断补回（`EnabledMaskingPolicies.h`、`= nullptr`）+ `:1145` 新挂接【推断】（`tryLoadMissingPartForDistributedRead` 虚钩子） | `MergeTreeData.cpp:12333` + 用户已定方案 E | 通过 |
| 26 | `src/Storages/MergeTree/registerStorageMergeTree.cpp` (+47) | 推断补回 | `docs/.../shared-merge-tree.mdx` 与 `registerStorageMergeTree.cpp:4489` 注册全部 8 个 `Shared*MergeTree` 变体 | 通过 |
| 27 | `src/Storages/ObjectStorage/DataLakes/Iceberg/Compaction.cpp` (+34) | 推断补回（桩） | `IcebergMetadata.cpp:529` 在 `CLOUD` 下已调 `compactIcebergManifests` | 通过 |
| 28 | `src/Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h` (+7) | 推断补回 | `IcebergMetadata.cpp:474+` 在 `CLOUD` 下已引用 `compaction_enabled` 等成员 | 通过 |
| 29 | `src/Storages/StorageSet.h` (+5) | 推断补回 | `CollectSets.cpp:120` 将 `StorageSet *` 强转为 `StorageSharedSet *`，需去 `final` | 通过 |
| 30 | `src/Storages/StorageTimeSeries.cpp` (+15) | 推断补回 | `StorageTimeSeries.h:113` 在 `CLOUD` 下已声明 `getInnerStorageIDs() const override` | 通过 |
| 31 | `src/Storages/System/StorageSystemReplicas.cpp` (+10 -1) | 推断补回 | `StorageSystemReplicas.h:15,24` 基线已有 `StatusRequestsPools<StorageReplicatedMergeTree, StorageSharedMergeTree>` | 通过 |
| 32 | `src/Storages/System/attachSystemTables.cpp` (+12) | 推断补回 | 官方文档/变更日志中 `virtual_parts`、`shared_merge_tree_{fetches,outdated_parts,condemned_parts}` 4 张表 | 通过 |

---

## 三、必须改项（共 17 条）

### M1. `Context::reconnectZooKeeper` 与 `reloadZooKeeperIfChanged` 遗漏 `zookeeper_pool`
- **位置**：`src/Interpreters/Context.cpp:6388-6396, 6629-6645`（对比 `:6271-6315, 8652-8658`）
- **方面**：1（逻辑漏洞）+ 2（官方路径）
- **依据**：官方 `ServerSettings.cpp:1553` 定义 `max_zookeeper_pooled_connections`，`InterpreterSystemQuery.cpp:917` 通过 `system_context->reconnectZooKeeper(...)` 响应 `SYSTEM RECONNECT ZOOKEEPER`，`Context::reloadZooKeeperIfChanged` 负责配置热重载。当前两处只处理 `shared->zookeeper`，完全未触及 `shared->zookeeper_pool`：执行 `SYSTEM RECONNECT ZOOKEEPER` 不会重连任何 SMT 池会话；Keeper 集群配置变更重载后，已有池槽位永久停留在旧集群（即使会话过期后 `startNewSession()` 也沿用旧 `args`）；动态调小 `max_zookeeper_pooled_connections` 时尾部旧槽位常驻泄漏。
- **建议改法**：`reconnectZooKeeper` 在 `zookeeper_pool_mutex` 下遍历 `zookeeper_pool` 调用 `finalize(reason)`；`reloadZooKeeperIfChanged` 检查每个非空槽位 `configChanged(*config, config_name)`（或关闭并置空，递增 `generation`），并按新 `max_connections` 收缩/清理多余槽位。
- **严重度**：**必须改**

### M2. `InterpreterSystemQuery` 两处 SMT 分派使用裸 `typeid_cast`，跳过代理与延迟加载表
- **位置**：`src/Interpreters/InterpreterSystemQuery.cpp:1480`（`doRestartReplica`）、`:2291`（`waitLoadingParts`）
- **方面**：1（逻辑边界）+ 2（官方挂接点）
- **依据**：同文件紧邻的 `:1487`（`doRestartReplica` RMT 分支）、`:1670`（`restartReplicas`）、`:2254`（`trySyncReplica`）、`:2299`（`waitLoadingParts` MergeTree 分支）以及 `StorageSystemReplicas.cpp:204` 全部使用官方统一模板 `castStorage<T>(table, DeferredTable::Load/Skip)`。当表经 `StorageAlias`（例如 `cloud_mode_engine = 4` 把 `Distributed` 改写为 `Alias`）或延迟加载表（`async_load_databases = 1`）访问时，裸 `typeid_cast<StorageSharedMergeTree *>(table.get())` 返回 `nullptr`：`SYSTEM RESTART REPLICA` 误报 `BAD_ARGUMENTS`（非复制表），`SYSTEM WAIT LOADING PARTS` 错落基类 `MergeTreeData::waitForOutdatedPartsToBeLoaded()` 而不是 SMT 的 `waitLoadingParts()`。
- **建议改法**：两处均改为 `if (auto shared = castStorage<StorageSharedMergeTree>(table, DeferredTable::Load))`。
- **严重度**：**必须改**

### M3. `memo_ids/` 永不清理且 `deduplication_hashes/` 永不按窗口淘汰，Keeper 无界泄漏且去重窗口设置失效
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:142, 645, 812`
- **方面**：1（资源泄漏/语义缺陷）+ 2（官方设置未生效）
- **依据**：
  1. 官方 `MergeTreeSettings.cpp:1613` 定义 `shared_merge_tree_memo_ids_remove_timeout_seconds`（默认 1800s，*"How long we store insert memoization ids to avoid wrong actions during insert retries"*）。全仓库 `git grep memo_ids` 证实：`SharedMergeTreeSink.cpp:645, 812` 为每次写入创建持久化节点 `memo_ids/<bucket>/<memo_id>`（并写了 `MEMO_BUCKET_OPEN` 关闭检查），但**全项目没有任何线程关闭或删除旧 `memo_ids` 桶**。
  2. `SharedMergeTreeSink.cpp:142` 仅将 `replicated_deduplication_window`（默认 1000）当作 `!= 0` 布尔开关，全项目未读 `replicated_deduplication_window_seconds`，除 `DROP/TRUNCATE PARTITION` 外从不淘汰 `deduplication_hashes/`。长期写入表会导致 Keeper 节点与内存 `AsyncBlockIDsCache` 无限增长，且超出 `replicated_deduplication_window` 后的重插仍被误判重复而静默丢弃。
- **建议改法**：在后台清理任务（如 `OutdatedPartsQuorumThread` 或表级清理轮次，按 rendezvous 选单/少数副本）按 `shared_merge_tree_memo_ids_remove_timeout_seconds` 先置旧桶关闭态再删空/过期 `memo_ids/<bucket>`；同时按 `replicated_deduplication_window` 与 `replicated_deduplication_window_seconds` 淘汰过期 `deduplication_hashes/` 节点（参考 RMT `clearOldBlocks`）。
- **严重度**：**必须改**

### M4. `system.virtual_parts.mutation_version` 硬编码为 `0`
- **位置**：`src/Storages/System/StorageSystemVirtualParts.cpp:61, 81`
- **方面**：1（逻辑缺陷）
- **依据**：`:32` 声明列 `mutation_version Int64`，`:61` 已经调用 `auto intention = MergeMutateIntention::parse(record.value)`（`MergeMutateIntention.h:51` 已解析出 `mutation_version`），但 `:81` 写入字面量 `Int64(0)`，导致该列永远为 0。
- **建议改法**：保存 `Int64 mutation_version = intention.mutation_version;` 并在 `:81` 插入该变量。
- **严重度**：**必须改**

### M5. 两张自建 Keeper 系统表缺少 `Coordination::setCurrentComponent`
- **位置**：`src/Storages/System/StorageSystemSharedMergeTreeOutdatedParts.cpp:36`、`src/Storages/System/StorageSystemSharedMergeTreeCondemnedParts.cpp:37`
- **方面**：1（异常崩溃）+ 2（官方组件追踪合同）
- **依据**：官方 `ServerSettings.cpp:1563` `enforce_keeper_component_tracking` 开启后，无组件名的 Keeper 请求直接抛 `LOGICAL_ERROR`。官方所有读 Keeper 的系统表（如 `StorageSystemClusters.cpp:59`、`StorageSystemDDLWorkerQueue.cpp:270`、`StorageSystemObjectStorageQueueMetadata.cpp:311`）都在 `fillData()` 入口加了 `Coordination::setCurrentComponent(...)`。上述两张表未加，查 `system.shared_merge_tree_outdated_parts` / `system.shared_merge_tree_condemned_parts` 在开启追踪时直接报 `LOGICAL_ERROR`。
- **建议改法**：在两处 `fillData()` 开头分别补 `auto component_guard = Coordination::setCurrentComponent("StorageSystemSharedMergeTreeOutdatedParts::fillData");` 与 `"StorageSystemSharedMergeTreeCondemnedParts::fillData"`。
- **严重度**：**必须改**

### M6. `MetadataStorageFromKeeper` 两处可靠性漏洞：`waitForTransactionOutcome` 永久死循环 & `updateCache` 吞 `tryGetChildren` 硬件错误
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:558-586, 1141-1175`
- **方面**：1（死循环/缓存损坏与栅栏击穿）
- **依据**：
  1. `waitForTransactionOutcome()`（`:561-585`）虽按 `2026-12-16-deviation-fix-list.md` 第 6 条对普通断连不设上限，但存在两个无法恢复的死循环出口：① 当 `transactions_path` 的 `czxid` 变化（`:575` `parent_stat.czxid != transactions_path_czxid`）时，Keeper `czxid` 单调不可逆，该条件**永不可能再为真**，线程每 5 秒打 Error 永久卡死；② 服务器关机且 Keeper 不可达时无停机标志，卡死关机流程。
  2. `updateCache()`（`:1144`）写 `if (zookeeper->tryGetChildren(keeper_path, children) != ZOK) return;`。`ZooKeeper::tryGetChildren()` 对 `ZCONNECTIONLOSS`/`ZOPERATIONTIMEOUT`/`ZSESSIONEXPIRED` 返回错误码而不抛异常（`ZooKeeper.cpp:427-449`，同文件 `:726, 887` 均显式抛错）。因此 `tryGetChildren` 遇硬件错误时会正常返回，绕过 `:1164` 的 `invalidateSubtree` 回滚，留下半棵树残缺缓存，并执行 `:1175` `cache.unblockHints()` 击穿会话丢失后的提示缓存屏障。
- **建议改法**：
  1. `waitForTransactionOutcome` 接入盘层停机原子标志并区分 `Committed / NotCommitted / Unknown`，在 `czxid` 失配或停机时安全退出（且对 `Unknown` 不触发 S3 对象回滚）；
  2. `:1144` 区分 `ZNONODE`（正常返回）与其他非 `ZOK` 错误（抛 `KeeperException::fromPath`），让 `:1164` 回滚子树且不执行 `unblockHints()`。
- **严重度**：**必须改**

### M7. `setZooKeeper` 拆锁导致池会话切代误重启风暴 + `is_readonly_metric_set` 数据竞争
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:323-329, 353-363, 380-399`；`src/Storages/StorageSharedMergeTree.h:516-524`
- **方面**：1（并发数据竞争）
- **依据**：
  1. `setZooKeeper()` 先持 `current_zookeeper_mutex` 写 `current_zookeeper`（`:324-326`），释放后再持 `pooled_session_mutex` 写 `pooled_zookeeper_generation`（`:327-328`）。池会话刷新由 `g -> g+1` 期间，并发线程在 `:326` 和 `:328` 之间调 `getZooKeeper()`（`:383-393`）或 `getZooKeeperAfterFence()`（`:353-362`）读到新 `pooled.generation == g+1` 对旧 `pooled_zookeeper_generation == g`，触发 `restarting_thread.noteSessionLost()`，把刚激活的表重新置只读并再次触发 `partialShutdown()`。
  2. `noteSessionLost()` 在任意业务线程调 `setReadonly(false)`，与 `SharedMergeTreeRestartingThread` 对非原子成员 `bool is_readonly_metric_set`（`StorageSharedMergeTree.h:524`）无锁并发读写，构成 C++ 数据竞争（UB）与 `CurrentMetrics::ReadonlyReplica` 计数漂移。
- **建议改法**：合并 `current_zookeeper` 与 `pooled_zookeeper_generation` 到同一把 `current_zookeeper_mutex` 下原子更新/读取；用互斥锁或 `std::atomic<bool>`（配合 CAS）保护 `is_readonly_metric_set` 与 `setReadonly`/`setNotReadonly`。
- **严重度**：**必须改**

### M8. `startup()` 与 `flushAndPrepareForShutdown()` 对 `session_expired_callback_handler` 存在数据竞争与悬垂回调
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:955-962, 978-988`
- **方面**：1（启停并发 UB / 悬垂 `[this]`）
- **依据**：`startup()` 不持 `flush_and_shutdown_mutex`，在 `:955` 赋值 `session_expired_callback_handler = EventNotifier::instance().subscribe(..., [this]{ restarting_thread.start(true); })`，而 `flushAndPrepareForShutdown()` 在 `:983` 持 `flush_and_shutdown_mutex` 调用 `session_expired_callback_handler.reset()`，两者构成对 `std::shared_ptr` 的未同步并发写（UB）。此外若 `flushAndPrepareForShutdown()` 在 `:952` 与 `:955` 之间跑完，`:955` 仍订阅回调后在 `:961-962` 直接 `return` 未取消订阅，停机后收到 `ZSESSIONEXPIRED` 会回调已关闭甚至析构中的表。
- **建议改法**：在 `startup()` `:955` 前获取 `flush_and_shutdown_mutex`，先查 `if (shutdown_called || shutdown_prepared_called) return;`，再订阅 `session_expired_callback_handler`。
- **严重度**：**必须改**

### M9. `answerOutdatedPart()` 锁顺序 TOCTOU 可导致正在被 SELECT 引用的分片提前删 S3 对象
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1228-1284`
- **方面**：1（TOCTOU 数据安全漏洞）
- **依据**：`answerOutdatedPart()` 先持 `parts_lock` 查 `data_parts_by_info`（`:1236-1257`），**释放 `parts_lock` 后**才查 `parts_updater.isFetching(question.name)`（`:1268`）和 `parts_updater.getAppliedState(question.partition_id)`（`:1270`）。竞态链：
  1. 线程 A 持 `parts_lock` 时分片 `P` 正在加载尚未进 `data_parts_by_info`，释放锁；
  2. `parts_updater` 加载完 `P` 切换为 `Active` 并移出 `fetches`；
  3. 某 `SELECT` 持快照引用 `P`（refcount > 1）；
  4. 下一轮更新将 `P` 切为 `Outdated` 且把 `applied.partition->mzxid` 推进到 `>= moved_zxid`；
  5. 线程 A 恢复执行 `:1268-1279`，见 `isFetching == false`、`records_in_view` 不含 `P` 且 `mzxid >= moved_zxid`，返回 **`NotUsed`**！`OutdatedPartsQuorumThread` + `PartsKillerThread` 随即删除在读分片 `P` 的 S3 对象。
- **建议改法**：先检查 `parts_loaded_once`、`!parts_updater.isFetching(question.name)` 和 `getAppliedState()`（证明本副本视图已越过 `moved_zxid` 且 `P` 不可能再新进入本地集合），**再**获取 `parts_lock` 检查/遗忘 `data_parts_by_info` 中的 `P`。
- **严重度**：**必须改**

### M10. `dropReplica()` 照搬 RMT 吞掉 `tryGetChildren` 硬件错误，导致末副本删表永久泄漏整表 S3 与 Keeper 数据
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:785-788`
- **方面**：1（数据泄漏）+ 3（照搬 RMT 不合 SMT 共享存储模型）
- **依据**：`:787` 写 `if (Coordination::Error::ZOK != zookeeper->tryGetChildren(table_path / "replicas", replicas) || !replicas.empty()) return false;`（注释 `From here as StorageReplicatedMergeTree::dropReplica`）。RMT 每个副本各自管理本地目录，而 SMT 整张表的共享 S3 目录 `shared_merge_tree/<uuid>/` 和 Keeper 树**仅靠最后一个副本的 `removeTableNodesFromZooKeeper()` 清理**。`tryGetChildren()` 对 `ZCONNECTIONLOSS`/`ZOPERATIONTIMEOUT`/`ZSESSIONEXPIRED` 返回错误码不抛错，若最后一个副本在 `:779` 刚删掉自己后 `:787` 遇到短暂 Keeper 错误，直接返回 `false` 使 `DROP TABLE` 表面成功，整表 S3 对象与 Keeper 子树永久孤儿化且再无副本清理。
- **建议改法**：显式判断返回码：仅 `ZNONODE`（并发已被另一副本删表）或 `ZOK && !replicas.empty()` 返回 `false`；其他硬件/异常错误抛 `KeeperException::fromPath`（或先重试）。
- **严重度**：**必须改**

### M11. `SharedMergeTreeMutations::updateImpl()` 无锁读共享 `StatusPtr` 失败字段，与 `noteFailure()` 构成数据竞争（UB）
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:225-229, 273-284, 315-326, 647-660`
- **方面**：1（C++ 数据竞争 / UB / 丢失败状态）
- **依据**：`updateImpl()` 在 `:227-228` 锁内浅拷贝 `old = by_znode`（共享同一批 `Status` 对象），解锁后若某条目版本变化（如并发 `KILL`），在 `:276-281` **无锁**拷贝 `it->second->latest_failed_part` / `latest_fail_reason` / `latest_fail_error_code_name`（均为 `std::string`）；与此同时变更执行线程可随时持 `mutex` 在 `noteFailure()`（`:647-660`）中原地改写这些 `std::string`，构成 UB（可能崩溃），且 `:229` 至 `:316` 期间新写入的失败信息会被 `:317` `by_znode = std::move(fresh)` 覆盖丢失。
- **建议改法**：将 `is_done`、`finish_time`、`latest_fail_*` 的继承挪到 `:316` `std::lock_guard lock(mutex)` 临界区内、从当前活的 `by_znode` 拷贝后再替换 `by_znode`。
- **严重度**：**必须改**

### M12. 照搬 `ReplicatedMergeTreeAltersSequence` 与 SMT 写入端 `Check(metadata)` 冲突，纯元数据 ALTER 跟在未完成 ALTER 变更后卡死全集群写入
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1029-1057` 与 `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:801`
- **方面**：3（照搬 RMT 不合 SMT 协议）+ 1（全集群写入可用性故障）
- **依据**：在 RMT 中，`ReplicatedMergeTreeAltersSequence` 在 `v1` ALTER 变更未完成时卡住本地结构停在 `v1`，之所以不影响写入是因为 `ReplicatedMergeTreeSink` 不校验 Keeper `{table}/metadata` 版本。但在 SMT 中，`SharedMergeTreeSink.cpp:801` 硬要求 `makeCheckRequest(table_path / "metadata", part->getMetadataVersion())` 等于 Keeper 最新版本：
  - 场景：执行 `ALTER TABLE t MODIFY COLUMN x Int64 SETTINGS alter_sync=0`（`v0→v1`，数据变更 `M1` 正在跑或暂停），紧接着执行纯结构 `ALTER TABLE t ADD COLUMN y Int32 SETTINGS alter_sync=0`（非 barrier，允许提交，Keeper `metadata` 变为 `v2`）。所有副本的 `applyStructure()` 命中 `:1042-1043`（`alter_version(1) <= local_version(1) && !is_done -> return`）拒绝推进到 `v2`；所有副本的 `INSERT` 全部撞上 `Check(metadata, 1)` 失败 → 进 `waitForStructureChange(1, deadline)` 全部超时失败，全表写入彻底瘫痪直到 `M1` 完成或被 KILL。
- **建议改法**：二选一收口合同——（推荐）让 `alter()` 在有未完成 ALTER 变更时也等待其完成再推进 `metadata`（仅纯结构版本不允许越过未完成 ALTER 变更发布），或放开 `SharedMergeTreeSink` 允许以当前 `AltersSequence` 活动版本写入（并确认读取/截断语义闭合）。
- **严重度**：**必须改**

### M13. `alter()` 放锁等待后读取过期 `QueryMetadataCache` 绕过并发 ALTER 检测并可能回滚本机表结构；混合 ALTER 失败前泄漏本机设置/注释
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:384, 451, 508-535`（对比 `MergeTreeData.cpp:13050-13066`）
- **方面**：1（状态损坏/并发漏洞）+ 3（照搬 RMT 写入顺序进重试循环）
- **依据**：
  1. `MergeTreeData::getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false)`（`MergeTreeData.cpp:13059-13065`）在首次调用（`:384`）时将 `this -> v0` 写入 `query_context->getQueryMetadataCache()`。当 `alter()` 在 `:503` 放锁等前序变更期间，另一条 ALTER 将本机结构推进到 `v1`；`:508` 再次传 `false` 会直接拿到**缓存里的旧 `v0`**，彻底绕过 `:509` 的 `metadata_after_wait->getMetadataVersion() != entry_metadata_version` 校验！进入下一轮 `:451` 仍读到旧 `v0`，若是混合 ALTER，`:524-534` 会拿着旧 `v0` 的拷贝调 `setInMemoryMetadata` 和 `Database::alterTable()`，**把本机内存与磁盘元数据从 `v1` 回滚覆盖回 `v0`**。
  2. 另：`:522-535` 照搬 RMT（`R:7051-7080`）在 `delayMutationOrThrowIfNeeded`（`:544`）、`allocateMutationBlockNumbers`（`:553`）、`tryMulti`（`:566`）之前落盘本机 settings/comment 且无回滚，Keeper 拒提交后本地设置/注释永久脏改。
- **建议改法**：`:451` 和 `:508` 均改为 `getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true)`（同 `:415`）；将混合 ALTER 的本机 settings/comment 应用移到 `tryMulti` 确认提交之后（`table_lock_holder.unlock()` 之前），或加异常回滚守卫。
- **严重度**：**必须改**

### M14. `mutate`/`alter` 硬件错误栅栏后继续复用过期 `current_zookeeper`；`waitForReplicasMetadataVersion` 与分区命令等待漏查 `shutdown_prepared_called` 致 `DETACH TABLE` 死锁
- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:298, 300, 339-360, 440, 595-641, 653`
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:672-752`
  - `src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:391-433, 1265, 1397`
- **方面**：1（会话恢复缺陷 + 停表死锁）
- **依据**：
  1. `mutate()`（`:339-348`）与 `alter()`（`:595-618`）在 `tryMulti` 遇硬件错误后用 `getZooKeeperAfterFence()` 判定结果，但判为 `NotCreated`（`continue`）或 `Created`（`break`）后，下一行 `:300 / :354 / :360 / :440 / :628` 仍调 `getZooKeeper()`，拿到尚未被 `RestartingThread` 替换的已过期 `current_zookeeper` 立即再抛 `ZSESSIONEXPIRED`（连已确认提交的变更/ALTER 也向客户端报错）；`waitForMutation` / `waitForMetadataVersion` 整段长等待也固定用入口传入的旧 `zookeeper` 句柄，会话一旦过期无法续等。
  2. `DETACH TABLE` 在 `flushAndPrepareForShutdown()` 仅置 `shutdown_prepared_called = true` 再抢表独占锁；而 `waitForReplicasMetadataVersion()`（`:653`，持 `lockForShare`）与 `makeCheckInterrupted()`（`SharedMergeTreePartitionCommands.cpp:399`，`DROP/TRUNCATE/REPLACE/MOVE` 均持 `lockForShare`）均漏查 `shutdown_prepared_called`（后者还漏查 `partial_shutdown_event` 且跨表命令未查对端表停机），当 `replication_wait_for_inactive_replica_timeout < 0` 或 `waitForInRangeLocks` 等待时可致 `DETACH TABLE` 永久死锁或卡满 `lock_acquire_timeout`。另 `waitForInRangeLocks` `:420` 将 `tryGetChildren` 硬件错误误报为 `"Partition was removed"`。
- **建议改法**：已确认提交后的只读 `update`/等待改用可用会话（且 `waitForMutation`/`waitForMetadataVersion` 每轮刷新会话或感知停机）；硬件错误判 `NotCreated` 后若旧会话已过期则报错中止等待重启线程恢复；所有等待入口统一查 `shutdown_called || shutdown_prepared_called || partial_shutdown_event.tryWait(0)`（跨表命令同时查源/目标表），`waitForInRangeLocks` 区分 `ZNONODE` 与硬件错误。
- **严重度**：**必须改**

### M15. `tryCommitTransaction()` 发送前抛错误标已发送（S3 泄漏 + 中断重试）、合并提交缺异常清理守卫、`SharedMergeTreeSink` 照搬 RMT 误取消 INSERT
- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:325-448, 481-490, 521`
  - `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:829-832, 896-907, 948`
  - 参照：`src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:696-719`
- **方面**：1（S3 对象泄漏/异常安全）+ 3（照搬 RMT 锁取消语义失配 SMT）
- **依据**：
  1. `DiskObjectStorageTransaction::tryCommit()`（`:696-719`）先回放 `operations_to_execute`（其中 `moveDirectory` 遇目标已存在会抛 `DIRECTORY_ALREADY_EXISTS`），`need_rollback_blobs = false` 时直接重抛且未发送 multi；而 `MetadataStorageFromKeeperTransaction::tryCommit()` 自身不抛异常。`SharedMergeTreeMergeMutateTask.cpp:481` 在调用前就置 `may_be_sent = true`，`:484` 吞进 `Outcome::Unknown` → 最终走 `:552` 置 `part->is_temp = false` **永久泄漏所有 S3 对象**并抛 `UNKNOWN_STATUS_OF_INSERT`（`not_committed_reason = None`），导致 `optimize()` 无法按 `AlreadyCovered` 重选。同理 `SharedMergeTreeSink.cpp:830` 预置 `MaybeSent`，`moveDirectory` 抛 `DIRECTORY_ALREADY_EXISTS` 时直接中止 INSERT 而不走 `need_rewrite = true`。
  2. `SharedMergeTreeMergeMutateTask.cpp:346-448`（`addPartUnderFinalName` 之后）缺少异常清理守卫，且 `:521` `ops.at(failed_additional)` 未检查 `failed_additional < ops.size()`；一旦抛异常，`~Transaction()` 仅走 `rollback()` 而不调 `undoTransaction()`，泄漏 S3 对象。
  3. `SharedMergeTreeSink.cpp:900-903` 照搬 RMT（`R:9033-9103`）将 `lock_check_idx` `ZNONODE` 抛 `QUERY_WAS_CANCELLED`（称“分区命令删了旧锁”），但 SMT 的 `waitForInRangeLocks()`（`SharedMergeTreePartitionCommands.cpp:408-434`）从不删他人锁；若 `state.prepared` 状态下经历 `NotSent` 重连新会话导致旧会话临时锁过期消失，会被错误取消而不是换新块号重提交。
- **建议改法**：`tryCommitTransaction()` 抛出的异常明确归类为发送前失败（`MergeMutateTask` 不置 `may_be_sent`，遇 `DIRECTORY_ALREADY_EXISTS` 走 `NotCommitted + AlreadyCovered` 并 `undoTransaction()`；`Sink` 遇 `DIRECTORY_ALREADY_EXISTS` 置 `NotSent + need_rewrite = true`）；给 `MergeMutateTask::commit()` `:346-528` 加异常守卫并校验 `failed_additional < ops.size()`；`Sink` `:900-903` 对 `lock_check_idx` `ZNONODE` 改走 `state.need_rewrite = true`（并在重连换会话时主动置 `need_rewrite = true`）。
- **严重度**：**必须改**

### M16. 分区命令三处核心缺陷：`readSourceParts` 吞错静默丢分片、`clearDeduplicationHashes` 早于提交、`commitCommand` 用栅栏会话发写请求
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:276-344, 446-473, 948, 1009, 1344, 1453`
- **方面**：1（数据丢失 / 去重失效 / 违反会话栅栏合同）
- **依据**：
  1. `readSourceParts()`（`:452`）对 `tryGetChildren` 非 `ZOK` 一律返回空集合（硬件错误被当成空分区）；`:470` 对 `tryGet(paths)` 返回 `ZNONODE` 或硬件错误静默跳过。若 `DETACH`/`MOVE`/`REPLACE PARTITION` 列表后并发发生合并将 `p_0_0_0 + p_1_1_0 → p_0_1_1`，两源分片 `ZNONODE` 被静默跳过、新分片未入列表，最终范围覆盖并**永久删除 `p_0_1_1`** 却从未 detach/move 它。
  2. `ReduceBlockingPartsTask::clearDeduplicationHashes()` 在 `dropPartitionById`（`:948`）、`truncate`（`:1009`，甚至在后续分区等待锁之前）、`replacePartitionFromById`（`:1344`）、`movePartitionToTable`（`:1453`）中都在 `commitCommand()` **之前**执行破坏性删节点。若 `commitCommand()` 或后续等待失败，旧分片仍在表里，其去重哈希已被永久删除，重试写入将静默产生重复数据。
  3. `commitCommand()`（`:282`）在 `attempt >= 1` 用 `storage.getZooKeeperAfterFence()` **发送写事务**，直接违反 `StorageSharedMergeTree.cpp:350-352` 合同（栅栏会话仅供读，未重新激活禁止写）。`DROP/DETACH PART` 无块号锁（`locksStillOurs` 恒真），或硬件超时后旧会话临时锁尚未过期时，未激活的新会话可在副本变只读或已被 `DROP REPLICA` 后继续修改共享树。
- **建议改法**：① `readSourceParts()` 同时读 `parts/<p>` `Stat`，区分 `ZNONODE` 与硬件错误，遇到任何记录 `ZNONODE` 触发外层重试而非返回残缺列表，并将列表时读到的 `parts/<p>` 版本带入提交 multi 的 `Check`；② 将 `clearDeduplicationHashes()` 移到 `commitCommand() == ZOK` **之后**（崩溃兜底已有 `ReduceBlockingPartsTask::reduceRange:529`）；③ `commitCommand()` 禁止拿 `getZooKeeperAfterFence()` 发写请求，硬件错误判 `NotCommitted` 后放弃锁抛 `ABORTED`（或仅在 `storage.getZooKeeper()` 仍有效且 `!is_readonly` 时重试）。
- **严重度**：**必须改**

### M17. `forgetPartition` 遗留补丁污染后续写入；`replacePartitionFrom`/`movePartitionToTable` 照搬 RMT 不核源表与源分片结构版本
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:1117-1171, 1280-1341, 1408-1450`
- **方面**：1（静默数据损坏）+ 3（照搬 RMT 本地克隆假设不合 SMT 共享硬链）
- **依据**：
  1. `forgetPartition()`（`:1117-1171`）删除 `parts/<p>` 与 `block_numbers/<p>` 时**不检查 `parts/patch-*-<p>` 补丁分区**（对比 `ReduceBlockingPartsTask::cleanupEmptyPartitions:104-140` 有检查）。若分区曾做轻量更新生成 `patch-...-p_1_1_0`，随后 `DROP PART` 清空原分区并 `FORGET PARTITION`，新写入从 block 0 重启（`data_version = 0 < 1`），读取时残留旧补丁将**静默污染新写入的行**！另 `:1133/1140` 将硬件错误误报为 `Partition does not exist`，`:1155` 未处理硬件错误/结果未知。
  2. `replacePartitionFromById`（`:1280-1341`）与 `movePartitionToTable`（`:1408-1450`）照搬 RMT（`:1330-1331`）直接把目标表最新 `metadata_version` 写入新记录，但 RMT 是本地加载校验分片，而 SMT 是跨表裸硬链且 `source->lockForShare` 挡不住远端副本对 `source` 执行 ALTER：① 若 `source` 存在未物化的 ALTER（如 `MODIFY COLUMN x String` 未跑完），旧 `Int32` 分片被硬链进新表并盖上目标最新版本号，目标表无对应变更条目，读取损坏；② 提交 multi 未对 `source` 加 `checkStructureVersion`，并发 ALTER `source` 产生的新结构分片可被错误硬链进目标表。
- **建议改法**：① `forgetPartition()` 核查并要求无残留 `parts/patch-*-<p>`（带 `Check(parts, version)` 互斥并发首次建补丁目录），区分 `ZNONODE` 与硬件错误，补停机检查与硬件错误栅栏判定；② `replacePartitionFromById`/`movePartitionToTable` 对 `source` 也做 `assertStructureVersion` + `checkStructureVersion`（进提交 multi），并拒绝（或要求先物化）`PartRecord::parse(source_part.record).metadata_version != source_metadata_snapshot->getMetadataVersion()` 的未物化源分片。
- **严重度**：**必须改**

---

## 四、建议项（非阻塞，共 6 组）

1. **S1（可观测性指标补齐，方面 2）**：
   - `MetadataStorageFromKeeper.{h,cpp}` 与 `MetadataStorageFromKeeperCache.{h,cpp}`：接入官方已定义的 17 个 `MetadataFromKeeper*` ProfileEvents（`ProfileEvents.cpp:1014-1030`）与 `CurrentMetrics::MetadataFromKeeperCacheObjects`（`CurrentMetrics.cpp:557`）。
   - `SharedMergeTree` 补齐 `CurrentMetrics::SharedMergeTreeAssignedCurrentParts`（`CurrentMetrics.cpp:465`）、`SharedMergeTree{Min,Max}Partitions`（`:475-476`）和 `ProfileEvents::SharedMergeTreeSelectPartsForFullFetchMicroseconds`（`ProfileEvents.cpp:1413`）。
2. **S2（`SYSTEM DROP/RESTORE REPLICA` 接入 SMT，方面 2）**：
   - `src/Interpreters/InterpreterSystemQuery.cpp:1404, 1709, 1814, 1822` 当前仅认 `StorageReplicatedMergeTree`，`SYSTEM DROP REPLICA 'r2' FROM TABLE db.smt` 报非复制表、`FROM DATABASE` 静默跳过 SMT。
3. **S3（`isRemoteInlineDisk` 复用官方盘配置解析，方面 2）**：
   - `src/Interpreters/InterpreterCreateQuery.cpp:592-679` 手写 90 行 AST 解析与 4 张硬编码盘类型表（不支持命名集合或 `include`），可评估复用官方 `getDiskConfigurationFromAST`（`src/Disks/getDiskConfigurationFromAST.cpp:483`）。
4. **S4（`SYSTEM SYNC REPLICA ... STRICT`，方面 1 + 3）**：
   - `src/Storages/StorageSharedMergeTree.cpp:2517-2534`：官方基线测试 `04758_alter_modify_projection_settings_replicated.sql:22-23` 证实 SMT `SYNC REPLICA` **不**刷新表结构是对的，无需改结构刷新；但 `:2521` 残留过时注释 `"none before design step 4"`，`SyncReplicaMode::STRICT` 当前退化为 `LIGHTWEIGHT` 未等意图，建议补全等待或明确报错/文档化。
5. **S5（其余边界与代码加固，方面 1 + 3）**：
   - `StorageSharedMergeTree.cpp:925-936`：`retryPendingLockReleases()` 持 `pending_lock_releases_mutex` 发同步 Keeper RPC，建议改为锁内 swap 到局部变量、锁外发送（同 `retryPendingIntentionReleases:2259`）。
   - `StorageSharedMergeTree.cpp:1474-1479`：`system.replicas` 的 `part_mutations_in_queue` 恒为 0，建议按运行/排队的变更任务数填充。
   - `StorageSharedMergeTree.cpp:2587`：`checkDataNext()` 传 `/*is_cancelled=*/ []{ return false; }` 忽略查询取消（对应官方 `05457`）。
   - `StorageSharedMergeTree.cpp:2717-2731`：`applyMetadataChangesToCreateQueryForBackup()` 两次独立 `get(columns)`/`get(metadata)` 无一致版本复核，并发 ALTER 下可能撕裂回退旧定义，建议复用 `applyStructure()` 的 `exists(metadata)` 重试循环。
   - `SharedMergeTreeAlterMutations.cpp:325-326, 574-575`：`mutate`/`alter` 在硬件错误后对已失效会话调 `block_numbers.release()` 而不进 `pending_lock_releases`，建议接 `storage.releaseBlockNumberLock`。
   - `MetadataStorageFromKeeper.cpp:1702, 1722`：`stagedChildren()` 仅判断 `error == ZOK`，建议对非 `ZOK` 且非 `ZNONODE` 抛 `KeeperException`。
   - `SharedMergeTreePartitionCommands.cpp:791`：`attachSharedPart()` 查 ALTER 条目遇 `ZNONODE` 静默跳过，建议报 `ABORTED` 防并发 `truncate()` 窗口。
   - `SharedMergeTreeMergeMutateTask.cpp:261-264`：`bookMergeWithTTL()` 紧后 `getMergeList().insert()` 抛异常时缺 `cancelMergeWithTTL()` 回滚。
6. **S6（系统表注册与未接官方故障点，方面 2）**：
   - 4 张自建系统表补 `REGISTER_SYSTEM_TABLE_SOURCE(...)`（`StorageSystemSharedMergeTreeFetches.cpp:45` 另 `progress` 恒 0.0）。
   - A2 中 16 个核心路径未接的官方故障点（如 `smt_restore_attach_retry`、`smt_get_status_pause_before_keeper_read`、`smt_mutate_task_pause_in_prepare`、`smt_merge_selecting_task_pause_when_scheduled`、`smt_simulate_part_removed_during_load` 等）可按需补接以增强确定性测试覆盖。

---

## 五、只登记项与前序已登记偏离复核

1. **前序已登记偏离复核（均维持合理，不重复报为必须改）**：
   - `2026-12-19-step13-final-report.md` 第三节与 `2026-12-19-stateless-fix-plan.md` 第七节所列的无状态工人（`ReadFromMergeTreeAtWorker`）、轻量快照（`BackupLightweightSnapshot`）、Packed 分片拒绝、A 跨格式孤儿范围、后台 `SharedMergeTreePartCheckThread`、`mutations_sync=2/3` 跨副本失败不传播、`wait_cutoff` 等待窗口（为保 `01415` 不饿死且与 `StorageMergeTree` 一致）、`parts_in_progress_names` 跨副本为空、事务/local/02422 官方跳过等，登记理由均成立。
2. **1 处需更正登记的官方行为差异（`ActionLocks::Cleanup`）**：
   - 位置：`src/Storages/StorageSharedMergeTree.cpp:2017-2018, 2033-2034`（源自第 5–7 步偏离修复 D3）。
   - 官方依据：基线测试 `tests/queries/0_stateless/02491_part_log_has_table_uuid.sh:4` 与 `02950_part_log_bytes_uncompressed.sh:5` 均明确写明 *"`StorageSharedMergeTree` does not implement `ActionLocks::Cleanup`. It removes parts from `PartsKillerThread` on the server-wide `parts_kill_delay_period` instead."*
   - 结论：当前实现支持 `SYSTEM STOP/START CLEANUP` 暂停 `OutdatedPartsQuorumThread`，无破坏性但比官方多实现了一项动作锁，建议更新登记表注明此差异。
3. **未接入的 6 项官方 SMT 调优设置（A1）**：
   - `shared_merge_tree_enable_keeper_parts_extra_data`、`shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations`、`shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms`、`shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold`、`shared_merge_tree_update_replica_flags_delay_ms`、`shared_merge_tree_virtual_parts_partition_atomic_discovery`（均属性能优化/内部调优开关，不影响正确性；另 `shared_merge_tree_max_suspicious_broken_parts*` 2 项归已登记的 `PartCheckThread`）。
4. **`InterpreterInsertQuery.cpp:905-909` 对 `insert_quorum` 的线程序列化**：
   - 官方文档 `docs/products/cloud/features/infrastructure/shared-merge-tree.mdx` 说明 SMT 无需 `insert_quorum`；当前 `SharedMergeTreeSink` 已忽略之，仅官方 `InterpreterInsertQuery.cpp:905-909` 未判 `isSharedStorage()` 会将 `insert_threads` 置 1，属轻微性能边界，只登记不改官方文件。
