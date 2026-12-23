# SharedMergeTree 痕迹三方面独立审查报告

> 基线对照：官方 ClickHouse 26.8 (`a6aeb2cf4`) vs 当前 `main` (`5b642f227`，已核对上一轮设计原则审查已批 6 项及台账 `2026-12-23-smt-v1-ledger.md`，不重复申报)。  
> 审查顺序：留白 → 注释 → 测试。全部 8 份痕迹材料及 `a6aeb2cf4` 声明全表均已完成核查。

---

## 1. 总判断

本次三方面痕迹审查共新发现 **11 条**未在上一轮审查或台账中登记的偏离/缺口：
- **必须改 3 条**（均来自测试方面，有官方直接依据且造成真实语义错误或原版 Replicated 用例失败）：
  - `T1`：`max_replicated_merges_in_queue` 错误限制 SMT 并发合并数
  - `T2`：`ATTACH / REPLACE / MOVE PARTITION` 硬编码 `level = 0`，丢弃原 part 等级（导致 `03283_optimize_on_insert_level` 失败）
  - `T3`：`OPTIMIZE ... optimize_throw_if_noop = 1` 缺少 `"Cannot select parts for optimization"` 异常前缀（导致 `00029_test_zookeeper_optimize_exception` 失败）
- **建议 5 条**：建表未拒绝非 minimalistic header 与旧 MergeTree 语法（`T4`）、`cloud_mode = 1` 缺两条建表参数校验（`T5`）、绕开官方无锁 `AggregatedMetrics::GlobalQuantile` 且漏接 `Min/MaxPartitions`（`T6`）、Keeper 元数据盘 19 项遥测/故障点全为 0 引用（`T7`）、SMT 3 项核心遥测与 5 项设置 0 引用（`T8`）。
- **只登记 3 条**：`<shared_merge_tree>` 段除 `disk` 外未作默认设置加载（`T9`）、已登记 packed/peer-fetch 缺口的官方代码钩子证据（`T10`）、Cloud 性能优化及外围组件未接（`T11`）。

总体结论：SMT 核心协议与官方在绝大多数 `no-shared-merge-tree` 标签语义上已保持一致，但仍存在 3 处明确的语义/兼容性漏洞及若干建表校验与可观测性留白。

---

## 2. 新偏离清单

| 编号 | 方面 | 官方依据（文件:行、原文）和证据等级 | 我们的代码（文件:行） | 后果 | 改法 | 严重度 |
|---|---|---|---|---|---|---|
| T1 | 测试（标签理由） | [01451_replicated_detach_drop_and_quorum_long.sql](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/01451_replicated_detach_drop_and_quorum_long.sql#L2) 与 [01451_replicated_detach_drop_part_long.sql](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/01451_replicated_detach_drop_part_long.sql#L3)：`-- no-shared-merge-tree: depends on max_replicated_merges_in_queue`；[01155_old_mutation_parts_to_do.sh](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/01155_old_mutation_parts_to_do.sh#L4)：`# no-shared-merge-tree: doesn't rely on max_replicated_mutations_in_queue`。【官方直接写明】 | [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L2189-L2193) 的 `getMaxMergeTasks()` 用 `(*getSettings())[MergeTreeSetting::max_replicated_merges_in_queue]` 截断 SMT 最大并发合并数。 | 把 RMT 队列参数 `max_replicated_merges_in_queue` 设为 0 或较小值会静默停掉或限流 SMT 合并，违背官方 SMT 不依赖 RMT 队列上限的语义。 | `getMaxMergeTasks()` 移除对 `max_replicated_merges_in_queue` 的截断，改为按 `MergeMutateExecutor` 池容量及 SMT/通用合并池并发设置计算上限。 | 必须改 |
| T2 | 测试（失败用例） | 原版 Replicated 用例 [03283_optimize_on_insert_level.sql](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/03283_optimize_on_insert_level.sql#L26-L41)（无 `no-shared-merge-tree` 标签）及 [03283_optimize_on_insert_level.reference](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/03283_optimize_on_insert_level.reference#L13-L14)：`DETACH`/`ATTACH PARTITION` 后 `all_0_0_1`、`all_1_1_1` 必须保持 `level = 1`（输出 `all_3_3_1`、`all_4_4_1`）。官方代码 [StorageReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageReplicatedMergeTree.cpp#L9411)、[L9699](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageReplicatedMergeTree.cpp#L9699) 与 [StorageMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageMergeTree.cpp#L3188)、[L3381](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageMergeTree.cpp#L3381) 均通过 `getLevelForAdoptedPart(src_data, src_part->info.level)` 保留等级。【官方直接写明】 | [SharedMergeTreePartitionCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L645) 的 `allocateNewPart` 硬编码 `MergeTreePartInfo(partition_id, n, n, 0, 0)`；`attachSharedPart`（[L756](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L756)）、`replacePartitionFromById`（[L1409](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L1409)）、`movePartitionToTable`（[L1519](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L1519)）全部调用它。 | `03283_optimize_on_insert_level` 直接失败；对 `SharedReplacingMergeTree` 等引擎，`optimize_on_insert = 1` 或已合并的 `level >= 1` part 经 `ATTACH`/`REPLACE`/`MOVE` 后被强制归零，破坏 `FINAL` 跳过合并优化及 Adopted Part 等级语义。 | 给 `allocateNewPart` 增加 `UInt32 level` 参数：`attachSharedPart` 传入原 detached part 的 `info.level`；`replacePartitionFromById` 传入 `getLevelForAdoptedPart(source, src_info.level)`；`movePartitionToTable` 传入 `dest->getLevelForAdoptedPart(*this, src_info.level)`。 | 必须改 |
| T3 | 测试（失败用例） | 原版 Replicated 用例 [00029_test_zookeeper_optimize_exception.sh](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/00029_test_zookeeper_optimize_exception.sh#L25)（无 `no-shared-merge-tree` 标签）：`grep -c 'Code: 388. DB::Exception: .* DB::Exception:.* Cannot select parts for optimization'`；官方 [StorageReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageReplicatedMergeTree.cpp#L6573)、[L6653](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageReplicatedMergeTree.cpp#L6653) 均以 `"Cannot select parts for optimization: {}"` 抛出 `CANNOT_ASSIGN_OPTIMIZE`。【官方直接写明】 | [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L2507) 直接 `throw Exception(failure.explanation, ErrorCodes::CANNOT_ASSIGN_OPTIMIZE)`，未包裹前缀。 | `00029_test_zookeeper_optimize_exception` 失败；依赖标准异常文案的客户端与测试不匹配。 | 将 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L2507) 改为 `throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot select parts for optimization: {}", failure.explanation.text)`。 | 必须改 |
| T4 | 测试（标签理由） | ① [00814_replicated_minimalistic_part_header_zookeeper.sh](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/00814_replicated_minimalistic_part_header_zookeeper.sh#L3)：`# no-shared-merge-tree -- non minimalistic header is not supported`；② [00446_clear_column_in_partition_concurrent_zookeeper.sh](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/00446_clear_column_in_partition_concurrent_zookeeper.sh#L2)、[00754_alter_modify_order_by_replicated_zookeeper.sql](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/00754_alter_modify_order_by_replicated_zookeeper.sql#L2) 等 5 个用例及 [clickhouse-test](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/clickhouse-test#L3105)：`no-shared-merge-tree -- old syntax not supported`。【官方直接写明】 | [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L200-L240) 未拒绝 `use_minimalistic_part_header_in_zookeeper = 0`；[registerStorageMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/registerStorageMergeTree.cpp#L1205-L1215) 允许旧 MergeTree 语法并透传 `date_column_name`。 | 允许建出官方 SMT 明确不支持的非 minimalistic header 或旧语法表，可能导致未测试路径或云端迁移不兼容。 | 在 `registerStorageMergeTree.cpp` 的 `isShared` 分支及 `StorageSharedMergeTree` 构造函数中显式拒绝 `!use_minimalistic_part_header_in_zookeeper` 与 `!date_column_name.empty()`（抛出 `BAD_ARGUMENTS` / `SUPPORT_IS_DISABLED`）。 | 建议 |
| T5 | 注释 | [clickhouse-test](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/clickhouse-test#L6504-L6516) 明确列出 `cloud_mode = 1` 下的两条报错原文：`# SMT arguments restricted` → `"Explicit replica_name is specified in SharedMergeTree arguments"`；`# cloud_mode=1 restricts index_granularity=0` → `"table cannot have index granularity (bytes) equals zero"`。【官方直接写明】 | [registerStorageMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/registerStorageMergeTree.cpp#L750-L820) 与 [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp) 在 `cloud_mode = 1` 时未实现这两条建表参数限制。 | `cloud_mode = 1` 时未拦截显式 `replica_name` 与 `index_granularity = 0` / `index_granularity_bytes = 0`，缺少云模式护栏。 | 在 `cloud_mode` 开启且非 `ATTACH` 时：对 `Shared*MergeTree` 显式传入 `replica_name` 报 `BAD_ARGUMENTS`；对 `index_granularity == 0` 或 `index_granularity_bytes == 0` 报 `BAD_ARGUMENTS`。 | 建议 |
| T6 | 留白 | [AggregatedMetrics.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/AggregatedMetrics.cpp#L13-L18)、[L154-L173](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/AggregatedMetrics.cpp#L154-L173) 专供 6 个 `SharedMergeTree{Min,Max}{,Active,Inactive}Replicas` 指标的无锁桶线段树；[CurrentMetrics.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/CurrentMetrics.cpp#L475-L476) 另声明 `SharedMergeTree{Min,Max}Partitions`。【官方直接写明】 | [SharedMergeTreeReplicaSet.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp#L45-L95) 绕开 `AggregatedMetrics::GlobalQuantile`，自造全局 `std::mutex` + `std::map` 每次 O(N_tables) 全扫；`SharedMergeTree{Min,Max}Partitions` 为 0 引用。 | 多表高频副本集刷新引入全局互斥锁争用与 O(N_tables) 扫描；表级分区数极值监控恒为 0。 | 将 6 个副本数指标改用 `AggregatedMetrics::GlobalQuantile` 成员托管并删除 `ReplicaMetricsRegistry`；在虚拟分区集合变化处补齐 `SharedMergeTree{Min,Max}Partitions`。 | 建议 |
| T7 | 留白 | [ProfileEvents.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/ProfileEvents.cpp#L1014-L1030) 声明 17 个 `MetadataFromKeeper*` 事件；[CurrentMetrics.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/CurrentMetrics.cpp#L557) 声明 `MetadataFromKeeperCacheObjects`；[FailPoint.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/FailPoint.cpp#L66) 声明 `meta_in_keeper_create_metadata_failure`。【官方直接写明】 | [MetadataStorageFromKeeper.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp)、[MetadataStorageFromKeeperCache.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp)、[KeeperBlobManager.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.cpp) 对这 19 项全为 0 引用（注：XML 配置键已在 `L239-246` 完全对齐 `casa_del_dolor/properties.py:672-683`）。 | Keeper 元数据盘的缓存命中率、Keeper 放大倍数、事务重试与后台清理全黑盒；该 failpoint 故障注入无效。 | 在 `MetadataStorageFromKeeper`、`MetadataStorageFromKeeperCache`、`KeeperBlobManager` 对应路径补齐 17 个事件、1 个指标和 1 个 failpoint。 | 建议 |
| T8 | 留白 | [CurrentMetrics.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/CurrentMetrics.cpp#L465) `SharedMergeTreeAssignedCurrentParts`；[ProfileEvents.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/ProfileEvents.cpp#L1413) `SharedMergeTreeSelectPartsForFullFetchMicroseconds`（成对 `...Parts` 已接）、[L1426](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/ProfileEvents.cpp#L1426) `SharedMergeTreeSnapshotDeadLocksReclaimed`；[MergeTreeSettings.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeSettings.cpp#L1419-L1424)、[L1558](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeSettings.cpp#L1558)、[L1677](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeSettings.cpp#L1677)、[L2142](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeSettings.cpp#L2142) 共 5 项 SMT 表设置。【官方直接写明】 | 全仓 0 引用（[SharedMergeTreePartsUpdater.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp#L1038) 漏埋耗时；[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L764) 建了空 `replicas/<r>/flags` 但从不读/重载；坏 part 检查未校验 `shared_merge_tree_max_suspicious_broken_parts*`；`PartRecord` 无条件写属性）。 | 3 项核心监控恒为 0；大面积损坏时无自动 detach 熔断；`replicas/<r>/flags` 动态标志与扩展属性开关不生效。 | 补齐 3 项遥测；接入 `shared_merge_tree_max_suspicious_broken_parts/_bytes` 熔断与 `shared_merge_tree_enable_keeper_parts_extra_data` 开关；其余按需接入或在文档明示。 | 建议 |
| T9 | 留白 / 注释 | [ServerSettings.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Core/ServerSettings.cpp#L2254-L2256) 注册 `"shared_merge_tree"` 配置段；[casa_del_dolor/properties.py](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/casa_del_dolor/properties.py#L1242-L1245) 在 `<shared_merge_tree>` 下仅配置了 `<disk>`（是否还在该段承载其他 MergeTreeSettings 属【推断】）。 | [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L166) 已读取 `shared_merge_tree.disk`（与官方配置一致）；[Context.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Interpreters/Context.cpp#L7611-L7625) 仅加载 `<merge_tree>` 与 `<replicated_merge_tree>`，未把 `<shared_merge_tree>` 当全局默认表设置叠加。 | `shared_merge_tree.disk` 正常工作；但若在 `<shared_merge_tree>` 下配其他 MergeTreeSettings 会被静默忽略。 | 仅作登记，若需支持 `<shared_merge_tree>` 覆盖全局表设置再在 `Context` 叠加加载。 | 只登记 |
| T10 | 留白 | [DataPartStorageOnDiskPacked.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/DataPartStorageOnDiskPacked.cpp#L1145-L1168)（`#if CLICKHOUSE_CLOUD` `serializeAuxiliaryInfo`/`deserializeAuxiliaryInfo`）；[MergeTreeData.h](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.h#L1233-L1239)（`cloneAndLoadDataPartOnSameDiskTransacitonal`）。【官方直接写明】 | 均 0 调用/未定义；[SharedMergeTreeInterserverEndpoints.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp#L640-L745) 读盘传输，[SharedMergeTreePartitionCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L583) 拒绝 `data.packed` hardlink。 | 为台账已登记的"peer fetch 读盘"与"packed part 不支持 hardlink（`02835`/`04402`）"提供官方直接入口证据。 | 后续补齐 peer 内存拉取或 packed part 克隆时直接接入这两组预留钩子。 | 只登记 |
| T11 | 留白 / 注释 | [MergeTreeSettings.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeSettings.cpp#L238-L256)、[L2210-L2269](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeSettings.cpp#L2210-L2269)；[Settings.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Core/Settings.cpp#L7233)、[L8116-L8135](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Core/Settings.cpp#L8116-L8135)；[ProfileEvents.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/ProfileEvents.cpp#L525-L526)、[L714-L717](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/ProfileEvents.cpp#L714-L717)、[L1409-L1412](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Common/ProfileEvents.cpp#L1409-L1412)；[shared-merge-tree.mdx](file:///home/ham/work-clickhouse-smt/ClickHouse-official/docs/en/products/cloud/features/infrastructure/shared-merge-tree.mdx)。【官方直接写明】 | 仅置了 `part->is_prewarmed = true`（无读取方），无 CacheWarmer / 冷热 part 选择 / 合并预热 / Rendezvous&Coordinated Fetch / Compact 条带缓冲 / `notify_newest_block_number` / 系统日志 SMT 管道。 | 纯 Cloud 性能优化或外围子系统，不影响 SMT 语义正确性。 | 只登记，按性能路线排期。 | 只登记 |

---

## 3. 0 引用的设置、指标、事件、故障点全表

统计口径：基线 `a6aeb2cf4` 中声明的所有与 SMT / Keeper 元数据盘 / ClickHouse Cloud 相关的设置、指标、事件、故障点、错误码，在 `main` 除声明文件、`SettingsChangesHistory.cpp`、`BuzzHouse` 外引用数为 0 的全部条目（SMT 与 Keeper 盘相关逐项列出；纯非 SMT 云外围组件按子系统合并并注明数量）。

### 3.1 MergeTreeSettings（SMT/Cloud 0 引用共 14 项）

| 名字 | 官方说明 | 属于什么功能 | 该不该接 |
|---|---|---|---|
| `shared_merge_tree_max_suspicious_broken_parts` | Max broken parts for SMT, if more - deny automatic detach. | SMT 损坏 part 自动 detach 熔断 | 该接（建议，T8） |
| `shared_merge_tree_max_suspicious_broken_parts_bytes` | Max size of all broken parts for SMT, if more - deny automatic detach. | SMT 损坏 part 自动 detach 字节熔断 | 该接（建议，T8） |
| `shared_merge_tree_enable_keeper_parts_extra_data` | Enables writing attributes into virtual parts and committing blocks in keeper（默认 `true`） | SMT Keeper 虚拟 part 扩展属性开关 | 该接（建议，T8） |
| `shared_merge_tree_update_replica_flags_delay_ms` | How often replica will try to reload it's flags according to background schedule. | SMT `replicas/<r>/flags` 定时刷新 | 该接（建议，T8） |
| `shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations` | Will reload merge predicate in merge/mutate selecting task when ratio is higher | SMT 合并/变更选区谓词重载优化 | 可选（T8） |
| `shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold` | Minimum size of part (in rows) to postpone assigning a next merge just after merging locally | SMT 本地合并后延迟再合并（台账已登记） | 不必急接（已登记） |
| `shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms` | Time to keep a locally merged part without starting a new merge | SMT 本地合并后延迟再合并（台账已登记） | 不必急接（已登记） |
| `cache_populated_by_fetch`（代码 0 生效） | Cause all nodes to load new data parts into filesystem cache proactively | Cloud CacheWarmer 预热 | 不接（T11） |
| `cache_populated_by_fetch_filename_regexp` | Only files matching regex will be prewarmed into cache after fetch | Cloud CacheWarmer 预热过滤 | 不接（T11） |
| `compact_parts_max_bytes_to_buffer` | Maximal number of bytes to write in a single stripe in compact parts | Cloud Compact Part 条带写优化 | 不接（T11） |
| `compact_parts_max_granules_to_buffer` | Maximal number of granules to write in a single stripe in compact parts | Cloud Compact Part 条带写优化 | 不接（T11） |
| `compact_parts_merge_max_bytes_to_prefetch_part` | Maximal size of compact part to read in a whole to memory during merge | Cloud Compact Part 合并预读优化 | 不接（T11） |
| `merge_max_bytes_to_prewarm_cache` | Maximal size of part (compact or packed) to prewarm cache during merge | Cloud 合并阶段缓存预热 | 不接（T11） |
| `merge_total_max_bytes_to_prewarm_cache` | Maximal size of parts in total to prewarm cache during merge | Cloud 合并阶段缓存预热上限 | 不接（T11） |
| `notify_newest_block_number` | Notify newest block number to SharedJoin or SharedSet | Cloud SharedJoin/SharedSet 联动 | 不接（T11） |

### 3.2 Session Settings & ServerSettings（SMT/Cloud 0 引用）

| 类别 | 名字 | 官方说明 | 属于什么功能 | 该不该接 |
|---|---|---|---|---|
| Settings | `cache_warmer_threads` | Background threads for speculatively downloading new parts into cache | Cloud CacheWarmer | 不接（T11） |
| Settings | `ignore_cold_parts_seconds`（仅注释/BuzzHouse引用） | Exclude new parts from SELECT until pre-warmed or N seconds old | Cloud CacheWarmer 读冷 part 跳过 | 不接（T11） |
| Settings | `prefer_warmed_unmerged_parts_seconds`（仅注释引用） | Read pre-warmed outdated source parts instead of cold merged part | Cloud CacheWarmer 优先读热旧 part | 不接（T11） |
| Settings | `merge_tree_compact_parts_min_granules_to_multibuffer_read` | Number of granules in stripe of compact part to use multibuffer reader | Cloud Compact Part 多缓冲读 | 不接（T11） |
| Settings | `database_shared_drop_table_delay_seconds` | Delay before dropped table is removed from Shared database | Shared Catalog（台账已登记不做） | 不接 |
| Settings | `distributed_plan_workers_provisioning_timeout_ms` | Timeout waiting for stateless workers provisioning | Stateless Workers | 不接 |
| Settings | `distributed_cache_*` / `write_through_distributed_cache_buffer_size`（30 项） | Distributed Cache 客户端连接/读写/重试参数 | Distributed Cache | 不接 |
| ServerSettings | `use_shared_merge_tree_log_pipeline` | `system.*_log` backed by SharedMergeTree via S3 pipeline | Cloud 系统日志 SMT 管道 | 不接（T11） |
| ServerSettings | `max_outdated_parts_loading_thread_pool_size` | Threads to load Outdated parts at startup（主线已改用 `MergeTreeOutdatedPartsLoaderThreads`） | 旧/冗余 Outdated 加载池配置 | 不接 |
| ServerSettings | `temporary_data_in_distributed_cache` 及 6 项 `distributed_cache_*` / `drop_distributed_cache_*` | Distributed Cache 服务端/临时数据配置 | Distributed Cache | 不接 |

### 3.3 CurrentMetrics（SMT/Keeper/Cloud 0 引用）

| 名字 | 官方说明 | 属于什么功能 | 该不该接 |
|---|---|---|---|
| `SharedMergeTreeAssignedCurrentParts` | Number of parts locked by merge or mutation | SMT 合并/变更锁观测 | 该接（建议，T8） |
| `SharedMergeTreeMinPartitions` | Minimum number of partitions registered in Keeper across all SMT tables | SMT 跨表最小分区数 | 该接（建议，T6） |
| `SharedMergeTreeMaxPartitions` | Maximum number of partitions registered in Keeper across all SMT tables | SMT 跨表最大分区数 | 该接（建议，T6） |
| `MetadataFromKeeperCacheObjects` | Number of objects in disk metadata cache | Keeper 元数据盘缓存大小 | 该接（建议，T7） |
| `CacheWarmerBytesInProgress` | Total size of remote file segments waiting to be loaded into cache | Cloud CacheWarmer | 不接（T11） |
| `SharedCatalog*` / `SharedDatabaseCatalogTablesInLocalDropDetachQueue`（11 项） | Shared Catalog 线程池与状态对象指标 | Shared Catalog | 不接 |
| `StatelessWorker*`（7 项） | Stateless Worker 租约/空闲/活跃任务指标 | Stateless Workers | 不接 |
| `DistrCache*` / `DropDistributedCacheThreads*`（16 项） | Distributed Cache 连接/缓冲/服务端指标 | Distributed Cache | 不接 |
| `LicenseRemainingSeconds` / `ReplicaReady` / `StartupScriptsExecutionState`（3 项） | Cloud 授权/就绪探针/启动脚本状态 | Cloud 管控面 | 不接 |

### 3.4 ProfileEvents（SMT/Keeper/Cloud 0 引用）

| 名字 | 官方说明 | 属于什么功能 | 该不该接 |
|---|---|---|---|
| `MetadataFromKeeperCacheHit` / `CacheMiss` / `CacheTooManyInvalidated` / `CacheUpdateMicroseconds` / `UpdateCacheOneLevel`（5 项） | Keeper 元数据盘缓存命中、未命中、大面积失效、更新耗时、单层刷新 | `MetadataStorageFromKeeperCache` | 该接（建议，T7） |
| `MetadataFromKeeperTransactionCommit` / `TransactionCommitRetry` / `CleanupTransactionCommit` / `CleanupTransactionCommitRetry`（4 项） | 元数据事务提交与重试、清理事务提交与重试 | `MetadataStorageFromKeeper` 事务 | 该接（建议，T7） |
| `MetadataFromKeeperOperations` / `IndividualOperations` / `IndividualOperationsMicroseconds` / `Reconnects`（4 项） | Keeper 请求数、单路径操作数及耗时、重连次数 | `MetadataStorageFromKeeper` ZK 调用 | 该接（建议，T7） |
| `MetadataFromKeeperBackgroundCleanupObjects` / `Transactions` / `Blobs` / `Errors`（4 项） | 后台清理旧删除对象、事务幂等令牌、空 blob 布局及错误数 | `MetadataStorageFromKeeper` / `KeeperBlobManager` 后台清理 | 该接（建议，T7） |
| `SharedMergeTreeSelectPartsForFullFetchMicroseconds` | Time of `selectPartsForFullFetch`（`...Parts` 已接） | SMT 拉取选 part 耗时 | 该接（建议，T8） |
| `SharedMergeTreeSnapshotDeadLocksReclaimed` | How many Keeper nodes/subtrees of no longer live lightweight snapshots were reclaimed | SMT 僵死轻量快照锁回收 | 该接（建议，T8） |
| `SharedMergeTreeSelectPartsForRendezvousFetchMicroseconds` / `Parts`（2 项） | Time & count of `selectPartsForRendezvousFetch` | SMT Rendezvous 拉取策略 | 不接（T11） |
| `SharedMergeTreeSelectPartsForCoordinatedFetchMicroseconds` / `Parts`（2 项） | Time & count of `selectPartsForCoordinatedFetch` | SMT 协调拉取策略 | 不接（T11） |
| `MergePrewarmStageTotalMilliseconds` / `ExecuteMilliseconds`（2 项） | Time spent for prewarm stage of background merges | Cloud 合并预热 | 不接（T11） |
| `CacheWarmerBytesDownloaded` / `DataPartsDownloaded` / `IgnoredColdParts` / `PreferredWarmedUnmergedParts`（4 项） | CacheWarmer 下载量与冷热 part 读替换计数 | Cloud CacheWarmer | 不接（T11） |
| `SharedDatabaseCatalogFailedToApplyState` / `StateApplicationMicroseconds` / `SharedCatalogStateFetchFullFallback`（3 项） | Shared Catalog 状态应用与回退计数 | Shared Catalog | 不接 |
| `StatelessWorker*`（57 项） | Stateless Worker 租约/心跳/发现服务请求与耗时 | Stateless Workers | 不接 |
| `DistrCache*`（100 项） | Distributed Cache 客户端/服务端读写、seek、连接池、限流事件 | Distributed Cache | 不接 |

### 3.5 FailPoints（SMT/Keeper/Cloud 0 引用）

| 名字 | 官方说明/类型 | 属于什么功能 | 该不该接 |
|---|---|---|---|
| `meta_in_keeper_create_metadata_failure` | `ONCE` | `MetadataStorageFromKeeper` 创建元数据失败注入 | 该接（建议，T7） |
| `smt_restore_attach_retry` | `ONCE` | SMT RESTORE attach 重试路径 | 可接（按测试需要） |
| `smt_commit_tweaks_gate_open` / `smt_commit_tweaks_gate_close` | `PAUSEABLE_ONCE` | SMT 提交前微调/门控并发测试 | 可接（按测试需要） |
| `smt_get_status_pause_before_keeper_read` | `PAUSEABLE_ONCE` | SMT `getStatus` 读 Keeper 前暂停 | 可接（按测试需要） |
| `smt_detach_part_replica_set_change_before_commit` | `ONCE` | SMT DETACH PART 提交前副本集变更竞争 | 可接（按测试需要） |
| `smt_backup_keeper_session_expired_always` | `REGULAR` | SMT 备份期间 Keeper 会话过期 | 可接（按测试需要） |
| `smt_lightweight_snapshot_fail` / `smt_lightweight_snapshot_table_path_session_expired` | `ONCE` | SMT 轻量快照失败/会话过期 | 不接（轻量快照未实现） |
| `smt_dont_merge_first_part` / `smt_mutate_only_second_part` | `REGULAR` | SMT 选合并/变更定向测试 | 可接（按测试需要） |
| `smt_simulate_part_removed_during_load` | `REGULAR` | SMT 加载 part 途中被删 | 可接（按测试需要） |
| `smt_wait_next_mutation` | `PAUSEABLE_ONCE` | SMT 等待下一条 mutation | 可接（按测试需要） |
| `smt_mutate_task_pause_in_prepare` | `PAUSEABLE` | SMT mutation prepare 暂停 | 可接（按测试需要） |
| `smt_merge_selecting_task_pause_when_scheduled` / `reach_memory_limit` / `max_part_size` | `PAUSEABLE` / `REGULAR` | SMT 合并选择任务并发与限额测试 | 可接（按测试需要） |
| `smt_part_update_duplicated_part` | `REGULAR` | SMT part 更新遇到重复 part | 可接（按测试需要） |
| `system_log_pipeline_fail_after_smt_restore` | `ONCE` | Cloud 系统日志 SMT 管道 | 不接 |
| `cache_warmer_stall` | `REGULAR` | Cloud CacheWarmer | 不接 |
| `shared_set_*`（2 项） / `sc_*`（5 项） / `backup_from_snapshot_*`（11 项） / `distributed_cache_*`（19 项） | Cloud 其他子系统故障点 | SharedSet / SharedCatalog / BackupFromSnapshot / DistributedCache | 不接 |

### 3.6 ErrorCodes（Cloud 0 引用共 8 项，SMT 核心错误码均已接入）

- `GOOGLE_CLOUD_ERROR`、`LICENSING_EXCEPTION`、`STATELESS_WORKER_DISCOVERY_ERROR`、`SW_SERVER_NO_WORKERS_AVAILABLE`、`DISTRIBUTED_CACHE_ERROR`、`CANNOT_USE_DISTRIBUTED_CACHE`、`DISTRIBUTED_CACHE_REGISTRY_SHUTDOWN`、`DISTRIBUTED_CACHE_SERVER_IN_BACKOFF` 均属非 SMT 云外围组件，不接。SMT 核心错误码（`PART_IS_LOCKED`、`POTENTIALLY_BROKEN_DATA_PART`、`TABLE_UUID_MISMATCH`、`TABLE_IS_BEING_RESTARTED`、`DEDUPLICATION_IS_NOT_POSSIBLE` 等）均已接入。

---

## 4. 标签理由对照表

全量梳理 `test-tags.txt`（408 行，**243 个**独立 `no-shared-merge-tree` 测试文件，其中 209 个有头注释说明、34 个无文字说明）与 `test-tag-reasons.txt`（94 行），按行为语义合并同类逐项对照：

| 理由（合并同类与代表用例） | 官方行为 | 我们 | 是否一致 |
|---|---|---|---|
| **RMT 专属表/路径/队列/日志**（`system.replication_queue`、`system.replicated_fetches`、ZK `log`/`queue`/`replicas/<r>/parts`、`SYSTEM FLUSH/PULL REPLICATION LOG`、`RESTART REPLICA` 触发 queue 重放；代表：`01018`、`01292`、`01413`、`01532`、`02293`、`02475`、`02944` 等约 75 例） | SMT 无 replication queue、无副本间 fetch queue、Keeper 目录结构与 RMT 不同。 | 同样无 `replication_queue` / `replicated_fetches`，采用 `parts/<p>` + `virtual_parts` 共享模型。 | 一致 |
| **依赖 `max_replicated_merges_in_queue` / `max_replicated_mutations_in_queue`**（代表：`01451_replicated_detach_drop_and_quorum_long`、`01451_replicated_detach_drop_part_long`、`01155_old_mutation_parts_to_do`） | SMT 不依赖 RMT 队列并发上限控制合并/变更。 | `StorageSharedMergeTree.cpp:2189-2193` 错误用 `max_replicated_merges_in_queue` 截断并发合并上限。 | **不一致（新发现 T1，必须改）** |
| **不支持非 minimalistic part header**（`use_minimalistic_part_header_in_zookeeper = 0`；代表：`00814_replicated_minimalistic_part_header_zookeeper`） | SMT 拒绝非 minimalistic header。 | 构造函数未校验，静默接受 `use_minimalistic_part_header_in_zookeeper = 0`。 | **不一致（新发现 T4，建议）** |
| **不支持旧 MergeTree 建表语法**（带 `date_column_name` 参数；代表：`00446`、`00754`、`01062`、`04035`、`04907`、`clickhouse-test:3105`） | SMT 拒绝旧语法。 | `registerStorageMergeTree.cpp:1205` 直接接受并透传 `date_column_name`。 | **不一致（新发现 T4，建议）** |
| **不支持 `SYSTEM STOP CLEANUP` / `STOP FETCHES` / 建表 `table_readonly = 1`**（代表：`02491`、`02950`、`01013`、`04062`） | SMT 不实现 `ActionLocks::Cleanup` / `ActionLocks::PartsFetch`，且构造拒绝 `table_readonly = 1`。 | `main` (`5b642f227`) 曾实现/放行。 | **已批待修**（上一轮设计原则审查已批准并在 `design-r1` 修复） |
| **不支持 `SYSTEM STOP REPLICATED SENDS`**（代表：`01319`） | SMT 无副本发送队列，不支持 `ActionLocks::PartsSend`。 | `StorageSharedMergeTree.cpp:2155` 未实现 `ActionLocks::PartsSend`。 | 一致 |
| **`SYSTEM STOP MERGES` 同时停止 mutations**（代表：`02440`） | SMT 中 `merges_blocker` 同时阻断合并与变更选择。 | `SharedMergeTreeMergeSelectingTask.cpp:314, 561` 均检查 `merges_blocker.isCancelled()`。 | 一致 |
| **不支持多盘 / storage_policy / TTL TO DISK / 本地盘路径操作**（代表：`01035`、`01048`、`01150`、`01516`、`02124`、`02344`、`03152` 等约 45 例） | SMT 固定使用单个共享对象存储盘（`s3_with_keeper`），不支持多盘移动、本地文件篡改、zero-copy 复制参数。 | 同样仅支持单 `s3_with_keeper` 共享盘，拒绝 `TTL ... TO DISK/VOLUME` 及非 Keeper 盘。 | 一致 |
| **不支持事务（`BEGIN TRANSACTION`）**（代表：`02149`、`02242`、`02263`、`02267` 等约 18 例） | SMT `supportsTransactions() == false`。 | 同样 `supportsTransactions() == false`。 | 一致 |
| **不支持无 UUID 的数据库（`Ordinary` 等）**（代表：`01164`、`01192`、`01320`、`03229`、`04628`） | SMT 强依赖表 UUID，拒绝无 UUID 数据库。 | `StorageSharedMergeTree.cpp:220` 检查 `!table_id_.hasUUID()` 并报错。 | 一致 |
| **不支持辅助 ZooKeeper（auxiliary_zookeepers）**（代表：`02442`、`02735`） | SMT 仅支持默认 Keeper。 | `StorageSharedMergeTree.cpp:218` 拒绝 `zookeeper_name != DEFAULT_ZOOKEEPER_NAME`。 | 一致 |
| **不支持 `REPLACE PARTITION FROM MergeTree`**（源非 SMT；代表：`02731`、`04338`） | SMT 仅支持 SMT → SMT 的跨表分区替换。 | `SharedMergeTreePartitionCommands.cpp:1308-1310` 拒绝非 SMT 源表。 | 一致 |
| **跨表 `MOVE/REPLACE PARTITION` 不走 `canReplacePartition` 粒度一致性校验**（代表：`04150_move_partition_inconsistent_granularity`） | SMT 分区移动代码不经过 `canReplacePartition` 校验。 | `SharedMergeTreePartitionCommands.cpp` 同样未调用 `canReplacePartition`。 | 一致 |
| **不支持 `MOVE PART TO SHARD`**（代表：`05842`） | SMT 未实现跨分片移动 part。 | 未覆写，抛出 `NOT_IMPLEMENTED`。 | 一致 |
| **允许非确定性 mutation（无需 `allow_nondeterministic_mutations`）**（代表：`01017`、`02842`） | SMT 合并/变更只在一个副本执行，结果共享，故允许非确定性表达式。 | `MutationsInterpreter.cpp:2653` 按 `!startsWith(storage->getName(), "Replicated")` 放行 SMT。 | 一致 |
| **禁止 `ALTER MODIFY SETTING index_granularity`**（只读设置集合不同；代表：`00980`） | SMT 将 `index_granularity` 等列为只读设置。 | `MergeTreeData.cpp:6258` 使用 `isSMTReadonlySetting` 拦截。 | 一致 |
| **不支持 `insert_quorum` / `select_sequential_consistency` / `check_delay_period` / `data_part_checksums` 校验差异 / 副本本地磁盘损坏恢复（`DETACH`/`ATTACH` 本地目录）**（代表：`00950`、`01148`、`01414`、`01509`、`02125`、`02521` 等约 35 例） | SMT 写入单点提交即全局可见，无 quorum 写语义；part 位于共享对象存储而非各副本独立本地盘。 | 同样无 quorum 写，part 存于共享盘。 | 一致 |
| **不支持 `STREAM` 实时流式读 / 并发插入与合并时序依赖本地单机行为 / `SHOW CREATE` 引擎名或 part 名（0-based）差异**（代表：`04235`、`04658`、`01037`、`02020`、`03254` 等约 35 例） | SMT 不支持 `STREAM`，block number 从 0 开始，后台任务异步协调。 | 同样不支持 `STREAM`（`ILLEGAL_STREAM`），block number 从 0 开始。 | 一致 |
| **测试未写文字理由**（34 个用例，经检查主要为 RMT 专属 ZK 路径、多盘、本地文件篡改或 Cloud 私有替换差异） | 同上各类差异。 | 无新增不一致发现。 | 一致 / 已覆盖 |

---

## 5. 失败用例里判断为真偏离的

对 `our-smt-only-failures.tsv` 全量 **881 条**失败记录做分类并交叉核对 `tests/queries/0_stateless/` 源码、官方标签与 `main` 代码后，结果如下：

### 5.1 确认为**新发现真偏离**的失败用例（2 例，对应 T2、T3）

| 用例名 | 失败现象 | 判定依据与根因 | 对应编号 |
|---|---|---|---|
| [03283_optimize_on_insert_level.sql](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/03283_optimize_on_insert_level.sql) | `result differs with reference` | 原版含 `ReplicatedReplacingMergeTree` 且**无** `no-shared-merge-tree` 标签。`DETACH`/`ATTACH PARTITION` 后，我们的 `allocateNewPart`（`SharedMergeTreePartitionCommands.cpp:645`）硬编码 `level = 0`，把 `optimize_on_insert = 1` 产生的 `level = 1` part 错改为 `all_3_3_0`/`all_4_4_0`（期望 `all_3_3_1`/`all_4_4_1`）。旧分诊报告未捕获此例。 | **T2（必须改）** |
| [00029_test_zookeeper_optimize_exception.sh](file:///home/ham/work-clickhouse-smt/ClickHouse-official/tests/queries/0_stateless/00029_test_zookeeper_optimize_exception.sh) | `result differs with reference` | 原版含 `ReplicatedMergeTree` 且**无** `no-shared-merge-tree` 标签。`L25` 检查 `OPTIMIZE ... optimize_throw_if_noop=1` 报错含 `"Cannot select parts for optimization"`，我们的 `StorageSharedMergeTree.cpp:2507` 直接抛 `failure.explanation` 缺该前缀。旧分诊报告未捕获此例。 | **T3（必须改）** |

### 5.2 失败用例中的**已知/已修/已登记**真偏离（不重复计入新发现）

- **上一轮设计原则审查已批 F9**（`CheckStat(replicas/<r>/metadata_version)` 破坏并发 `ALTER + INSERT`，报 `Code 236`）：`04161`、`04329`、`04538`、`04935` 等。
- **上一轮设计原则审查已批 `ActionLocks::Cleanup`/`PartsFetch`/`table_readonly`**：`02340`、`04063` 等（已于 `design-r1` 修复）。
- **台账已登记缺口**：
  - `data.packed` 不支持 hardlink（`Code 48`）：`02835_packed_parts_metadata_version`、`04402_packed_replace_partition_metadata_version`（见 T10 官方钩子）。
  - 不支持 `STREAM`（`Code 1007: ILLEGAL_STREAM`）：`04235`、`04658_streaming_queries_*` 等。
  - 不支持事务（`Code 48: does not support transactions`）：`01168`、`01170` 等。
  - 不支持非 `s3_with_keeper` 盘（`Code 36`）：`05507` 及多盘/本地盘用例。
- **`main` 相对旧分诊运行已修复**（已核对 `main` 源码确认存在修复）：`01148`（`checkTableCanBeRenamed`）、`03234`（`dropAncestorZnodesIfNeeded`）、`03254`/`03272`/`03277`（`prewarmCaches`/`addMarksToCache`/`unloadPrimaryKeysAndClearCachesOfOutdatedParts`）、`02515`（`clearOldBlocks`）。

### 5.3 881 条失败用例全量去向汇总（核实非 SMT 偏离项说明）

| 归类 | 说明与典型代表 | 数量（约） |
|---|---|---|
| **新发现真偏离** | `03283_optimize_on_insert_level`（T2）、`00029_test_zookeeper_optimize_exception`（T3） | 2 |
| **已知/已批/已登记/已修真偏离** | F9（`Code 236`）、packed hardlink（`02835`/`04402`）、`STREAM`（`Code 1007`）、事务（`Code 48`）、多盘/非 keeper 盘（`Code 36`）、`ActionLocks`、`main` 已修的 prewarm/rename/cleanup 等 | ~95 |
| **纯测试改写器局限 & 云 CI 已跳过用例** | ① **89 条**带有官方 Cloud 跳过标签（`no-replicated-database` 74 例、`zookeeper` 19 例、`replica` 4 例，含 `00623`/`03403`/`04070` `TRUNCATE ALL TABLES`——经核实 `InterpreterDropQuery.cpp:549-572` 在上游 `a6aeb2cf4` 本身即对所有表调 `flushAndPrepareForShutdown()`，RMT 与 SMT 行为一致，官方云 CI 通过 `no-replicated-database` 跳过；以及 `04278_json_minmax_index_mixed_type_array`——同样带 `no-replicated-database` 且上游 RMT 行为一致）；② 改写器语法/ZK 路径注入冲突（`Code 62` 语法错、`Code 80` Replicated DB 显式 ZK 参数、`Code 253` Replica already exists、`Code 342`/`Code 47` 多表共用同一 ZK 路径如 `00836`/`03636`/`03305_parallel_with`）；③ 纯普通 `MergeTree` 语义测试被强改为 SMT 导致的 `result_differs`（part 编号从 0 起如 `01037`/`01149`/`03254`、mutation 名 `mutation_N.txt` vs `0000000000` 如 `03305_mutations_counters`/`03307_alter_mutations_counter`、`SHOW CREATE`/引擎名输出如 `02020`/`03662`、`alter_sync = 0` 立即查如 `04165`/`04869`、`non_replicated_deduplication_window = 0` 如 `04621`/`04645`、`max_parts_to_move` 仅普通 MT 支持如 `03248`）；④ 偶发 S3 抖动（`Code 499 S3_ERROR` 如 `03460_normal_projection_index`） | ~784 |

---

## 6. 覆盖统计和没看的范围

| 材料 / 检查项 | 总条数 | 已看条数 | 没看的是哪些（及理由） |
|---|---|---|---|
| `cloud-blocks.txt` | 202 行 | 202 / 202（100%） | 无（另对 `a6aeb2cf4` 全部 87 个含 `#if CLICKHOUSE_CLOUD` 的 `src/` 文件及 `a6aeb2cf4..main` 92 个非 SMT 修改文件、RMT/SMT 虚函数覆盖做了全量核对） |
| `src-mentions.txt` | 657 行 | 657 / 657（100%） | 无 |
| 官方声明全表 0 引用扫描（`a6aeb2cf4` vs `main`） | 5,050 项（MergeTreeSettings 335 + Settings 1,313 + ServerSettings 454 + ProfileEvents 1,562 + CurrentMetrics 559 + FailPoints 356 + ErrorCodes 671） | 5,050 / 5,050（100%） | 仅排除与 SMT/Cloud 无关的常规 ClickHouse 声明；全部 SMT/Keeper 盘/Cloud 0 引用项已入 §3 |
| `cloud-comments.txt` | 311 行 | 311 / 311（100%） | 少数超长内嵌 HTML/curl 行在确认来源文件与上下文无关后截断跳过全文 |
| `docs-mentions.txt` | 1,106 行（118 个文件） | 1,106 / 1,106 分组核查（全部 590 行英文非翻译正文已读） | `docs/snippets/{ar,es,fr,ja,ko,pt-BR,ru,zh}/` 多语翻译副本（516 行）与二进制图片匹配仅按路径确认为英文正文副本，未逐字精读 |
| 官方工具与历史注释补充核查 | `SettingsChangesHistory.cpp`、`BuzzHouse` 5 文件、`tests/casa_del_dolor/{generators,properties,oracles}.py`、`tests/clickhouse-test` 全量 Cloud/SMT 逻辑、`03999_stateless_settings_history.sh` | 全部已核查 | 无 |
| `test-tag-reasons.txt` | 94 行 | 94 / 94（100%） | 无 |
| `test-tags.txt` | 408 行（243 个独立用例） | 408 / 408（100%，并批量提取全部 243 个用例头注释） | 无 |
| `test-mentions.txt` | 654 行 | 654 / 654（100%） | 无 |
| `our-smt-only-failures.tsv` | 881 行 | 881 / 881 全量分类核查；全部 50 个含 `Replicated` 且无 `no-shared-merge-tree` 的用例、全部 85 个非 Replicated `OTHER` 报错及代表性 `result_differs` 逐一验代码 | 392 条 `result_differs` 中纯普通 `MergeTree` 改写类（part 名 0/1 起始、`SHOW CREATE` 引擎名、`EXPLAIN` 格式、`alter_sync = 0` 时序等）按脚本特征批量归类后抽查高疑点用例，未对这 ~300 条逐一手工复现 diff（仅依赖静态脚本与代码核对） |
