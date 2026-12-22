# 第 10 步（一致读、OPTIMIZE、等待语义表、RESTART REPLICA、WAIT LOADING PARTS）第 3 轮代码审查（增量）

**结论：放行**

逐行核对本轮相对第 2 轮的增量改动（对照报告第七节），agy M1–M3 与 openai M1 均已完整准确落地，未引入新缺陷，全量回归第 2–10 步 + fix1 全部通过且 `LOGICAL_ERROR = 0`。

---

## 一、逻辑漏洞、边界与并发（增量核查）

1. **agy M1（一致读块号 0、硬件错与 `PartitionIdToMaxBlock` 求交）——通过**
   - [SharedMergeTreeConsistency.cpp:91-108](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp#L91-L108)：`max_block` 初值改为 `-1`、判断改为 `max_block >= 0`，首分片 `all_0_0_0` 不再被丢弃；`tryGetChildren` 仅忽略 `ZNONODE`，其它非 `ZOK` 错误抛出 `KeeperException`。
   - [StorageSharedMergeTree.cpp:1078-1088](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L1078-L1088)：与 `local_context->getPartitionIdToMaxBlock(getStorageID().uuid)` 按 `std::min` 求交，与官方 `StorageReplicatedMergeTree.cpp:6322-6330` 对齐。
   - [step10_test.sh:57-61](file:///home/ham/work-clickhouse-smt/test/step10-consistency/step10_test.sh#L57-L61) 新增第 8 节单批写入（仅 `all_0_0_0`）一致读回归并通过。
2. **agy M2（`OPTIMIZE` 无 `PARTITION`/无 `FINAL` 路径双跑）——通过**
   - [StorageSharedMergeTree.cpp:1824-1858](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L1824-L1858)：在 `:1834` 补上 `else`，不再对同一分区重复执行第二次合并，且仍汇入 `:1862` 远端等待；[step10_test.sh:63-65](file:///home/ham/work-clickhouse-smt/test/step10-consistency/step10_test.sh#L63-L65) 新增第 9 节无 `FINAL` `OPTIMIZE` 回归并通过。
3. **agy M3（`SharedMergeTreeRestartingThread::restart()` 互斥与重试）——通过**
   - [SharedMergeTreeRestartingThread.h:57](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.h#L57)、[SharedMergeTreeRestartingThread.cpp:60-116](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp#L60-L116)：新增 `restart_mutex` 串行化 `restart()` 与后台 `run()`，检查 `need_stop`，`runImpl()` 失败时调用 `task->scheduleAfter(100)` 立即安排后台重试；`shutdown()` 不持 `restart_mutex`，无死锁。
4. **openai M1（变更等待跨副本失败降级合同）——通过**
   - [SharedMergeTreeMutations.cpp:664-670](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L664-L670) 与报告第七节已明确写清合同：`mutations_sync` / `alter_sync` 2/3 证明共享完成条件成立 + 目标副本本地可见，远端执行失败不转发，仅以失活 `UNFINISHED` 或查询超时暴露。
5. **非阻塞小建议（留后续）**：
   - `SharedMergeTreeRestartingThread::shutdown()` 在 `task->deactivate()` 后可加一把空 `std::lock_guard lock(restart_mutex);` 等待正在执行的 `restart()` 退出；
   - 报告第五节记下的未覆盖边界（`=2` 失活 `0/>0` 报 `UNFINISHED`、只读副本一致读报错、官方 3 个 `pauseFailPoint`、空表 `MODIFY COLUMN`）建议在后续里程碑回归中补齐。

---

## 二、官方做法接续 vs 自造

- `git status` 确认官方文件仍仅修改 `src/Interpreters/InterpreterSystemQuery.cpp` 3 处 `#if CLICKHOUSE_CLOUD` 挂接；`PartitionIdToMaxBlock` 交集逻辑直接对齐官方 `StorageReplicatedMergeTree.cpp:6322-6330`，无新增自造协议或偏差。
