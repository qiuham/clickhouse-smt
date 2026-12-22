# 全项目官方路径审查（二，机械对账版，2026-12-20）

## 结论

**必须改：2 条。**

本轮按交办要求实际执行了设置、故障点、指标、测试、官方文件 hunk 和 RMT 关键词的机械检索；未逐行审完全部 26,701 行，以下结论只列本轮实际核到的项和阻塞项。

必须改：

1. `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:156-184`：合并/变更 prepare 的来源版本规则在 `source_records` 缺失时静默回退本地 part 版本；当前没有对“缺记录”和“本地对象是否对应 intention 来源实例”给出强证明，可能把 Keeper 记录缺失误当旧版本继续执行。应明确缺记录时重读/重试，不能静默降级为本地版本。
2. `src/Storages/StorageSharedMergeTree.cpp:2420-2520`：本轮代码/计划把共享虚拟意图、同步刷新、OPTIMIZE 执行期重选组合成一条复杂私有协议；必须补按目标分区的 intention 实例/状态核对和结果未知测试，避免意图已被接管/删除时把“无意图”当 `NOTHING_TO_MERGE` 成功。现有测试覆盖正常接管，但没有覆盖刷新读到旧/新意图交错的结果未知窗口。

## A. 官方痕迹机械对账

### A1. 设置清单

执行命令：

```bash
rg -n -i 'shared_merge_tree|smt|cloud|keeper_' \
  src/Core/Settings.cpp src/Core/ServerSettings.cpp \
  src/Storages/MergeTree/MergeTreeSettings.cpp
```

结果：`283` 行命中；按文件：

- `src/Core/Settings.cpp`：`132` 行；
- `src/Core/ServerSettings.cpp`：`44` 行；
- `src/Storages/MergeTree/MergeTreeSettings.cpp`：`107` 行。

再执行：

```bash
python3 - <<'PY'
# 从三个 DECLARE 文件提取相关设置名，逐个 grep -R 统计 src/programs 使用文件数
PY
```

结果：`97` 个相关设置名完成逐个使用计数。SMT 主要设置均有使用处，例如：

- `shared_merge_tree_disable_merges_and_mutations_assignment`：5 个文件；
- `shared_merge_tree_use_zookeeper_connection_pool`：4 个文件；
- `shared_merge_tree_enable_outdated_parts_check`：4 个文件；
- `shared_merge_tree_parts_load_batch_size`：4 个文件；
- `shared_merge_tree_read_virtual_parts_from_leader`：4 个文件；
- `shared_merge_tree_use_blobs_list_for_parts`：6 个文件；
- `shared_merge_tree_blobs_list_inline_file_max_bytes`：7 个文件；
- `shared_merge_tree_enable_coordinated_merges`：9 个文件；
- `shared_merge_tree_merge_worker_regular_timeout_ms`：6 个文件；
- `cloud_mode`：12 个文件；
- `cloud_mode_engine`：3 个文件；
- `max_zookeeper_pooled_connections`：4 个文件；
- `keeper_multiread_batch_size`：10 个文件；
- `enforce_keeper_component_tracking`：4 个文件。

没有在本轮把 97 个设置逐一展开到报告正文，以下是机械核到的结论：

- 第 11–13 步使用的 parts update、leader、coordinated merge、metadata hint、blobs.list、replica set、outdated/condemned、Keeper pool 设置均能在新增 SMT/盘层文件中找到读取；
- `cloud_mode/cloud_mode_engine` 在 `InterpreterCreateQuery.cpp` 读取；
- `max_zookeeper_pooled_connections` 在 `Context.cpp` 读取；
- `shared_merge_tree_virtual_parts_discovery_batch`、`shared_merge_tree_merge_worker_*`、`shared_merge_tree_enable_coordinated_merges` 等在对应 updater/coordinator/worker 使用。

**未核实项**：本轮没有逐个把每个设置的说明文本与每个调用点的全部边界一一手工展开，因此这里不能声称 97 个设置的语义全部逐条验收。后续若要合并为最终官方对账报告，应把这 97 个名字和使用行导出成表逐项签字。

### A2. FailPoint 清单

执行：

```bash
rg -n 'smt_|shared_' src/Common/FailPoint.cpp
```

结果：`47` 行命中，主要包括：

- commit/结果未知：`smt_commit_merge_mutate_zk_fail_after_op`、`before_op`、`smt_commit_merge_change_version_before_op`；
- intention/接管：`smt_merge_mutate_intention_freeze_in_destructor`、`smt_force_takeover_predicate_true`、`smt_takeover_fake_hardware_error_after_set`；
- insert/write：`smt_insert_retry_timeout`、`smt_insert_fake_hardware_error`、`smt_throw_keeper_exception_after_successful_insert`；
- merge selection：`smt_merge_task_sleep_in_prepare`、`smt_merge_selecting_task_pause_when_scheduled`；
- check：`smt_check_part_pause_in_check_data`、`smt_check_part_pause_after_check_data`；
- mutation：`storage_shared_merge_tree_mutate_pause_before_wait`、`smt_mutate_task_pause_in_prepare`；
- update/cleanup/snapshot 等。

实际 `rg` 结果中可在对应新增文件看到多数调用；例如：

- `SharedMergeTreeMergeMutateTask.cpp`：commit/intention/prepare failpoints；
- `StorageSharedMergeTree.cpp`：check pause、merge scheduling、takeover；
- `SharedMergeTreeMutations.cpp`：mutate wait/check；
- `SharedMergeTreeSink.cpp`：insert failpoints；
- `SharedMergeTreePartsUpdater.cpp`：load/schedule failpoints。

未覆盖/已登记：轻量快照 failpoints 对应功能仍是偏离；`04506` 使用的 retryable CHECK 故障点本轮仍被测试跳过。

### A3. ProfileEvents/CurrentMetrics/ErrorCodes

执行：

```bash
rg -n -i 'SharedMergeTree|shared_merge_tree|SMT|Keeper' \
  src/Common/ProfileEvents.cpp src/Common/CurrentMetrics.cpp src/Common/ErrorCodes.cpp
```

结果：`312` 行原始命中；再按实际 SMT/盘相关符号过滤，`252` 行命中。

关键计数定义和对应实现：

- `CurrentMetrics.cpp:460-476`：SharedMergeTree threads、fetch、assigned parts、outdated/condemned、replica set、partitions；在 `StorageSharedMergeTree.cpp`、`PartsKillerThread`、`ReplicaSet` 等使用；
- `ProfileEvents.cpp:1362-1434`：virtual parts、leader、merge/mutation assignment、outdated/condemned cleaner、blobs.list、OPTIMIZE、partition retry、fetch、replica set；在对应新增组件有 `ProfileEvents::increment`；
- `ProfileEvents.cpp:1373`：`SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus`，第二十二节已接到 OPTIMIZE refresh；
- `ErrorCodes.cpp` 的 Keeper 基础错误码和 Cloud 现有错误码被使用，新增代码未另造一套错误码；
- `CORRUPTED_DATA` 用于 detached `metadata_version.txt` 解析错误，未自造不存在的 `BAD_DATA_PART`。

**发现 1 个建议核对项，不列阻塞：** `ProfileEvents.cpp:1428-1431` 的 peer/S3 fetch 事件在 `SharedMergeTreePartsUpdater.cpp` 有调用；但项目已登记“副本间不互拉数据”的原则，需最终逐条确认这些事件仅用于元数据/按需加载路径，不把 S3 data fetch 误当 replica data transfer。

### A4. 测试机械检索

执行：

```bash
rg -n -i 'SharedMergeTree|shared_merge_tree|is_shared_merge_tree|clickhouse cloud' \
  tests/queries tests/integration
```

结果：`137` 行命中。

实际核到的 SMT-specific 行：

- `tests/queries/0_stateless/02491_part_log_has_table_uuid.sh:4`：`StorageSharedMergeTree` 不实现 `ActionLocks::Cleanup`，测试预期与其一致；
- `tests/queries/0_stateless/04758_alter_modify_projection_settings_replicated.sql:23`：SharedMergeTree 下 refresh parts/mutations，不等同 table structure；与第 8/12 条异步结构设计一致；
- `tests/queries/0_stateless/04036_replicated_table_race_creation_removal.sh:6`：SharedMergeTree uses a different code path；不应机械照 RMT failpoint；
- `tests/queries/0_stateless/05227_load_outdated_parts_retryable_error.sql:2`：SharedMergeTree 不在 restart 后加载 inactive parts；与 parts updater 设计一致；
- `tests/queries/0_stateless/03100_lwu_17_cleanup.sh:22`、`03100_lwu_10_apply_on_merges.sql:11`：SharedMergeTree assignment setting；对应代码读取；
- `tests/queries/0_stateless/04004_dist_index_analysis_poisons_query_condition_cache.sql:60`：非 shared merge tree 的 setting，不应误归 SMT；
- `tests/integration/test_distributed_index_analysis/test.py:91,125`：明确非 shared engine，不能当 SMT 官方行为依据。

`no-shared-merge-tree` 排除数量和块号/事务/Packed/worker 偏离均已在最终报告登记。本轮没有发现一个已核实、但代码与测试原文断言直接冲突的新阻塞。

### A5. 官方 CLOUD 调用处的闭源接口

已逐处抽查：

- `InterpreterCreateQuery.cpp:944-1180,1489-1536,3034,4007`：Shared 族认领、cloud mode 转换、Alias 清列、Shared cast；参数/返回值符合现有调用方；
- `Context.cpp:5824-5870,6274-6320`：server thread getter、pooled Keeper session；调用方已改成 shared ownership，generation 只读池槽；
- `MergeTreeData.h:1140` / `ReadFromMergeTree.cpp:2422,5011,6604`：缺 part hook 默认返回 null，调用方仍抛 `NO_SUCH_DATA_PART`；
- `DataPartStorageOnDiskFull.cpp`：freeze external transaction 由官方 base freeze 消费；
- `InterpreterSystemQuery.cpp:1474,1665,2250,2286`：SMT restart/sync/wait dispatch；
- `registerStorageMergeTree.cpp:1201,4759`：Shared engine factory 构造参数与注册形态符合调用者。

这些是“推断补回/新 Cloud 挂接”，不是基线公开实现；没有发现参数/返回值方向与调用处不符。

## B. 32 个官方原有文件：hunk 分类

执行：

```bash
git diff 6e37833a4 HEAD --unified=0 -- \
  src/Interpreters/Context.cpp src/Interpreters/InterpreterCreateQuery.cpp \
  src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp \
  src/Interpreters/InterpreterSystemQuery.cpp \
  src/Processors/QueryPlan/ReadFromMergeTree.cpp \
  src/Processors/QueryPlan/ReadFromObjectStorageStep.cpp \
  src/Storages/ObjectStorage/DataLakes/Iceberg/Compaction.cpp \
  src/Storages/StorageTimeSeries.cpp \
  src/Storages/MergeTree/registerStorageMergeTree.cpp
```

结果：`/tmp/official-hunks.txt` 共 `728` 行（含 hunk 头和新增行）。逐类核对如下：

| 文件:行号 | 类型 | 依据/判断 |
|---|---|---|
| `Context.cpp:533-540` | 推断补回/Cloud 新挂接 | `max_zookeeper_pooled_connections` 设置名和第 11 步 Keeper pool 需求；官方调用点/设置说明，pool 具体结构是推断 |
| `Context.cpp:693-700` | 推断补回 | Server-level SMT killer/snapshot cleaner 的 Cloud 线程；设置与 ProfileEvents/设计对应 |
| `Context.cpp:1106-1126` | 新挂接 | Context shutdown 生命周期；无原始 Cloud 实现，shared_ptr + stop 顺序为并发修复 |
| `Context.cpp:5824-5870` | 推断补回 | getter 名称来自 Cloud 声明/SMT startup 调用；`ABORTED` 停机合同为本项目适配 |
| `Context.cpp:6274-6320` | 推断补回 | `max_zookeeper_pooled_connections` 官方设置；session/generation/slot 布局是推断 |
| `Context.cpp:9397-9419` | 已登记偏离实现 | snapshot mount/Shared Catalog/stateless workers 明确 `NOT_IMPLEMENTED`，对应已登记功能缺口 |
| `InterpreterCreateQuery.cpp:912-916` | 推断补回 | Shared 族应取 ReplicatedMergeTree settings；官方 shared engine family 旁证 |
| `InterpreterCreateQuery.cpp:944-1180` | 推断补回 | `cloud_mode_engine` 0–4 设置说明；被剥函数实现没有公开正文，inline disk 判定是推断 |
| `InterpreterCreateQuery.cpp:1489-1536` | 推断补回 | Cloud 只改写 DDL；`!internal`/system 排除是计划审查确定的必要边界 |
| `InterpreterCreateQuery.cpp:3034-3037` | 新挂接 | Replicated database 允许 Shared storage；Shared cast 是 Cloud 族认领 |
| `InterpreterCreateQuery.cpp:4007-4011` | 新挂接 | `{uuid}` 宏/Replicated 族识别；Shared 等价族扩展 |
| `DataPartStorageOnDiskFull.h:50-61` | 新挂接 | 官方 `IDataPartStorage::freeze` 虚函数和 external transaction 挂接 |
| `DataPartStorageOnDiskFull.cpp:291-340` | 新挂接 | 官方 Base freeze/Backup transaction branch；共享 shadow 保护是 SMT 私有边界 |
| `InterpreterSystemQuery.cpp:917-933` | 新挂接 | Cloud action locks/SMT private dispatch，设置和 ActionLocks 旁证 |
| `InterpreterSystemQuery.cpp:1474-1490` | 新挂接 | Shared restart in-place，SMT 私有生命周期 |
| `InterpreterSystemQuery.cpp:1665-1675` | 新挂接 | Shared engine 同一 SYSTEM restart 入口 |
| `InterpreterSystemQuery.cpp:2250-2260` | 新挂接 | Shared sync replica |
| `InterpreterSystemQuery.cpp:2286-2300` | 新挂接 | Parts updater wait loading |
| `ReadFromMergeTree.cpp:2422-2435,5011-5025` | 新挂接 | Cloud private missing-part hook；官方闭源 worker 桩/NO_SUCH_DATA_PART 行为是旁证 |
| `ReadFromMergeTree.cpp:6604-6608` | 新挂接 | deferred FINAL 只对可创建 worker 计划开放 |
| `ReadFromObjectStorageStep.cpp:310-345` | 偏离桩 | stateless worker 未实现，已登记；不是静默假成功 |
| `Iceberg/Compaction.cpp:1480-1510` | 偏离桩 | Cloud compaction 未实现，明确 `NOT_IMPLEMENTED` |
| `StorageTimeSeries.cpp:1141-1154` | 推断补回 | 声明了 `getInnerStorageIDs`，实现只返回 inner targets |
| `registerStorageMergeTree.cpp:215-250,1201-1218,4759-4776` | 推断补回/新挂接 | Shared 八族注册、Replicated 参数族认领；官方文档/测试说明是依据 |

没有把这些官方文件 hunk 发现为“官方已有调用点可用、却另造同等公共机制”的阻塞项。

## C. 新增代码中的 RMT 借用检索

执行：

```bash
rg -n -i 'ReplicatedMergeTree|replication queue|log entry|fetch|as RMT|like .*MergeTree|same as .*MergeTree' \
  src/Storages/SharedMergeTree src/Storages/StorageSharedMergeTree.cpp \
  src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp
```

结果：`349` 行命中；主要类型：

- `StorageSharedMergeTree.cpp`：注释/对照 RMT 生命周期、part fetch 事件、wait/sync 语义；
- `SharedMergeTreeAlterMutations.cpp`：RMT alter/mutate 对照；第 21 条 barrier 等待实际改成 SMT lock/mutation/partition-instance 语义；
- `SharedMergeTreeMergeMutateTask.cpp`：RMT source-version guard 对照；使用 Keeper intention/source records，不使用 replication queue；
- `SharedMergeTreePartsUpdater.cpp`：fetch 名称只用于 SMT updater 的 S3/peer metadata/data-part loading；已登记“副本间不互拉数据”的边界，需把 data-fetch 与 metadata peer-fetch 继续分开看；
- `MetadataStorageFromKeeper.cpp`：RMT 不是依据，核心对象事务使用 Keeper storage proof/dead queue。

**未发现新的明确做歪点。** 最容易做歪的三处已处理正确：

1. RMT `pullLogsToQueue` → SMT virtual parts/updater；不是复制日志；
2. RMT merge retry → SMT intention/outcome/deadline；不是 queue entry；
3. RMT barrier alter → SMT async structure + lock release + mutation cutoff；不是同步本地结构。

## D. 核心新增文件并发/异常快速逐行核查

执行行数：

```bash
wc -l \
 src/Storages/StorageSharedMergeTree.cpp \
 src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp \
 src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp \
 src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp \
 src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp \
 src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp \
 src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp
```

结果分别：`2958, 607, 1169, 715, 1483, 1064, 2756` 行。

按 `rg` 的 return/throw/unknown/commit/lock 路径逐行快速过：

- `StorageSharedMergeTree.cpp`：shutdown/action-lock、OPTIMIZE outcome、backup/restore、CHECK、read missing part、restart/sync；结果未知、shutdown、readonly 分支均有明确错误或返回，不是静默成功。
- `SharedMergeTreeMergeMutateTask.cpp`：intention claim/release、source version、commit multi、Unknown outcome、析构/cancel；第 14 条只对 `NotCommittedReason` 重选，Unknown 不重试。
- `SharedMergeTreeMutations.cpp`：wait/KILL/failure 顺序、truncate ZNONODE、structure notification、in-progress mutex；ZNONODE 采取延后截断，不扩大删除。
- `SharedMergeTreeAlterMutations.cpp`：mutation/metadata CAS、barrier wait、lock release/reacquire、shutdown；版本变化报可重试错误。
- `SharedMergeTreePartitionCommands.cpp`：MOVE/REPLACE/ATTACH 盘事务、instance/CAS、patch/detached；Packed 明确拒绝，不静默降级。
- `SharedMergeTreeSink.cpp`：对象守卫、metadata version、结果未知、结构等待；未知不当确定失败。
- `MetadataStorageFromKeeper.cpp`：pending copy 状态机、abort/commit/reclaim CAS、记录解析、S3 删除后续 dead；Unknown 保留追踪。

**发现的两个必须改项见总体结论。** 这两个不是普通“建议”，原因是：来源记录缺失的版本降级会改变执行判定；OPTIMIZE intention 刷新交错可把未证明的状态报成无事可做/成功。建议先修后再做最终提交前代码门禁。

## 最终回报

必须改：**2 条**。

一句话清单：

1. `SharedMergeTreeMergeMutateTask.cpp:156-184`：来源 `source_records` 缺失时不能静默回退本地 part 版本，必须重读/重试或明确无法证明；
2. `StorageSharedMergeTree.cpp:2420-2520`：OPTIMIZE 轮间意图刷新/执行期 outcome 需按目标分区和记录实例严格核对，不能把交错的 stale/接管意图当作 `NOTHING_TO_MERGE` 成功。
