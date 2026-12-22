# 第 2 步引擎骨架代码复审（agy，第 3 轮）

复审对象：`src/Storages/StorageSharedMergeTree.{h,cpp}`、`src/Storages/SharedMergeTree/{SharedMergeTreeSink,SharedMergeTreeRestartingThread,SharedMergeTreePartsUpdater}.{h,cpp}`（仅第 2 步范围），对照实现报告第十节处理表。

---

## 一、第 2 轮意见（agy N1–N3、openai 1–7）逐条核查

| 来源 | 状态 | 核实位置与说明 |
|---|---|---|
| agy N1、openai 1（一对象只改名一次、`CommitOutcome::Rewrite`、`state.prepared`） | **已解决，但新引入 1 处 bug** | `SharedMergeTreeSink.cpp:543-619, 642-653, 735-782, 815-820, 895-905` 彻底消除了重放旧改名与半准备状态；但 `CommitOutcome::Rewrite` 重写分支漏还原被 `std::move` 走的 `partition`，见 **R3-M1** |
| openai 2（已交收尾、本地提交失败转共享装载、仅本机已交才 prewarm） | **已改对** | `SharedMergeTreeSink.cpp:286-287, 448-463, 875-893`（装载失败明确报错不静默、绝不 undo） |
| agy N2、openai 3（`dropReplica` 绑 `table_czxid`/`replica_czxid`、锁令牌认领、`removeRecursiveWithLimit`、CREATE 千次退出报错） | **已改对** | `StorageSharedMergeTree.cpp:246-255, 285-287, 443-602` |
| agy N3（`dropReplica` 删子节点跳过 `is_active`） | **已改对** | `StorageSharedMergeTree.cpp:477-479` |
| openai 4（首次加载前拒读、整轮批量切入、排他锁初始化共享目录、激活核表/副本 czxid） | **已改对** | `StorageSharedMergeTree.cpp:197-213, 711-713, 908-921`、`SharedMergeTreeRestartingThread.cpp:147-155, 205-206`、`SharedMergeTreePartsUpdater.cpp:109-121` |
| openai 5（待释锁重试队列、读 stat 失败按 `path + owner` 释放、M 命中直接放弃锁） | **已改对** | `StorageSharedMergeTree.cpp:604-651`、`SharedMergeTreeSink.cpp:578-588, 808-810, 860-862`、`SharedMergeTreePartsUpdater.cpp:53` |
| openai 6（分区不存在时忽略缓存命中） | **已改对** | `SharedMergeTreeSink.cpp:376-382` |
| openai 7（`ZBADARGUMENTS` 按 `NotSent` 立即失败不重试、`commitPart` 全程 `try` 接管） | **已改对** | `SharedMergeTreeSink.cpp:500, 715-722`（已核 `ZooKeeperRetries.h:83-85` 对非硬件错直接重抛） |

---

## 二、新的必须改（仅 1 项）

### R3-M1（新引入）. `SharedMergeTreeSink.cpp:291-301`：`CommitOutcome::Rewrite` 重写分片前漏还原 `block_with_partition.partition`，分区表上必抛 `LOGICAL_ERROR`
- **问题链路**：
  1. `consume()` 首次调用 `storage.writer.writeTempPart(current_block, ...)` 时，`MergeTreeDataWriter::writeTempPartImpl`（`MergeTreeDataWriter.cpp:969`）执行 `new_data_part->partition = std::move(partition);`，把 `block_with_partition.partition.value` 移空。
  2. 因此 `Duplicate` 分支在 `SharedMergeTreeSink.cpp:331` 显式写有 `partition.block_with_partition.partition = MergeTreePartition(partition.temp_part->part->partition.value);`。
  3. 本轮新增的 `CommitOutcome::Rewrite` 分支（`L291-301`）在 `L296` 直接调 `storage.writer.writeTempPart(partition.block_with_partition, ...)`，漏了上述还原。
  4. 只要表带 `PARTITION BY`（分区键非空），一旦触发换块号重写（如硬件错判 `NotSent`、盘请求冲突、锁实例已换），`MergeTreePartition::getID`（`MergeTreePartition.cpp:252-253`）立即抛 **`LOGICAL_ERROR: Invalid partition key size: 0`**（现有测试表无 `PARTITION BY`，未覆盖到）。
- **改法**：在 `L296` 调用 `writeTempPart` 之前补回：
  ```cpp
  partition.block_with_partition.partition = MergeTreePartition(partition.temp_part->part->partition.value);
  ```
  并建议顺手给第 2 步回归补一条带 `PARTITION BY` 的表测 `smt_commit_write_zk_fail_before_op`。

*(无其它未解决项。非阻塞小注：`SharedMergeTreeSink.cpp:457-460` 装载已交分片失败抛错前可顺手 `storage.parts_updater.trigger()` 加速后台补载。)*
