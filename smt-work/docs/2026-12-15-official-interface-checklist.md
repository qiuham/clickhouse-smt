# 官方 SharedMergeTree 接口对照清单（2026-12-15）

用途：每做完一块，对照这里检查有没有偏离官方。来源全部是开源代码（Altinity antalya-26.8，`ce48c5289`，和上游同步）
里的挂钩、设置项、运行指标说明。官方实现本身闭源，看不到。

## 1. 命名和代码位置（照抄）

| 项目 | 官方 | 出处 |
|---|---|---|
| 引擎名 | `SharedMergeTree`（`DefaultTableEngine::SharedMergeTree`） | `src/Core/SettingsEnums.h` |
| 引擎类 | `StorageSharedMergeTree`，头文件 `src/Storages/StorageSharedMergeTree.h` | `ServerAsynchronousMetrics.cpp`、`AsyncBlockIDsCache.cpp` |
| 专用目录 | `src/Storages/SharedMergeTree/`（如 `SharedMergeTreeMutationEntry.h`、`MergeMutateIntention.h`） | `BackupCoordinationReplicatedTables.cpp`、`FunctionsMergeTreePartInfo.cpp` |
| 设置项前缀 | `shared_merge_tree_*`（55 个 MergeTree 级，另有服务器级和查询级） | `MergeTreeSettings.cpp`、`ServerSettings.cpp`、`Settings.cpp` |
| 运行指标前缀 | `SharedMergeTree*`（89 个 CurrentMetrics / ProfileEvents） | `CurrentMetrics.cpp`、`ProfileEvents.cpp` |

## 2. 编译期接口（我们的实现必须能编过）

1. `AsyncBlockIDsCache<StorageSharedMergeTree>`：引擎要有 `getZooKeeper()`、`getZooKeeperPath()`、`getSettings()`、`getStorageID()`、`getContext()`。
   含义：有自己的 Keeper 路径；异步写入去重沿用原版。
2. `StatusRequestsPools<StorageReplicatedMergeTree, StorageSharedMergeTree>`（`system.replicas`）：状态查询接口和多副本引擎相同。
   含义：在 `system.replicas` 里和多副本表一起显示。

## 3. 行为（从设置项、指标说明推出）

| 行为 | 官方 | 我们的对应 | 出处 |
|---|---|---|---|
| 数据块清单 | Keeper 里按表一份，“虚拟数据块”；可选每块一个合并的 `blobs.list` 节点，小文件内联 | `/parts/` 一块一条，内联小文件 | `shared_merge_tree_use_blobs_list_for_parts`、`..._inline_file_max_bytes` |
| 写入提交 | 块编号 + 在 Keeper 提交块；写入记忆编号保留 1800 秒防重试 | 照原版块编号和去重 | `..._enable_keeper_parts_extra_data`、`..._memo_ids_remove_timeout_seconds` |
| 合并分配 | 分配制，在 Keeper 冲突即失败重试；可选协调者按 Sainte-Laguë 分给工作节点；同一段最多 5 个节点抢；按块编号窗口（10）分组 | 先做领取制（冲突即失败） | `SharedMergeTreeMergeMutationAssignment*`、`..._enable_coordinated_merges` |
| 合并判定 | 有 merge predicate（沿用原版概念） | 照搬原版三步读 | `..._partitions_hint_ratio_to_reload_merge_pred_for_mutations` |
| 旧数据块生命周期 | 合并后进 outdated → 确认没人用后进 condemned → parts killer 删；确认走 Keeper + 节点间 HTTP；最多 10 个节点参与删除 | 先 `/removed/` + 宽限期；验收前改成确认机制 | `SharedMergeTreeMergePartsMovedToOudated/Condemned`、`SharedMergeTreePartsKiller*`、`SharedMergeTreeOutdatedPartsConfirmation*` |
| 共享文件 | 多个数据块共用文件时，`_blob_manager/refcount` 下记引用计数，随提交原子更新 | 原型不共享文件；做数据修改时加 | `SharedMergeTreeBlobRefCounter*` |
| 元数据拉取（fetch） | 指拉数据块元数据，来源 S3 或其它节点；同一块并发拉取去重 | 原型从 Keeper + 对象存储拉 | `SharedMergeTreeDataPartsFetch*` |
| 清单同步 | 监听 Keeper；更新负责人（最多 6 个）；每 3600 秒兜底全量 | 原型每节点直接监听 | `SharedMergeTreeVirtualPartsUpdates*` |
| 分区操作 | DROP/MOVE/REPLACE/CLONE/TRUNCATE PARTITION 直接 Keeper 多写，冲突重试 | 同 | `SharedMergeTreePartitionOperationRetries` |
| 副本集合 | Keeper 里登记活跃、不活跃副本；定期更新 | `/nodes/` 临时节点 | `SharedMergeTreeReplicaSetUpdates*`、`..._inactive_replica_cutoff_seconds` |
| 一致性 | 写入不用法定多数；`SYSTEM SYNC REPLICA ... LIGHTWEIGHT` 拉最新清单；`select_sequential_consistency` 有专门的重试设置；`mutations_sync=3` 只等活跃副本 | 同 | `Settings.cpp` |
| 空分区 | Keeper 记录保留 86400 秒后清 | 同 | `..._empty_partition_lifetime` |

## 4. 每完成一块的检查方法

1. 名字、目录、设置项名和第 1 节一致。
2. 第 2 节两个模板在我们代码里实例化，能编译通过。
3. 行为和第 3 节一致；不一致的写明原因（例如原型简化）。
4. 有对应运行指标的，用同名指标。
