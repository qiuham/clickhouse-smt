# 第 10 步（一致读、OPTIMIZE、等待语义表、RESTART REPLICA、WAIT LOADING PARTS）第 2 轮代码审查

**结论：不放行**

本轮按第 1 轮两家意见修好了大量实质问题（分区命令不再吞 `UNFINISHED` 异常、本地 `attachPartition` 改走单表 `alter_sync`、`WAIT LOADING PARTS` 支持取消且不再忙触发、`flushAndPrepareForShutdown` 补齐端点取消、远端等待端点开始按 `questions` 逐分区核对、官方 3 个 `PAUSEABLE_ONCE` 故障点改回 `pauseFailPoint`、变更截断后不再跳过远端等待、`InterpreterSystemQuery.cpp` 挂接移至 `RENAME` 检查后并传 `getContext()`）。

但逐行复核代码后，本轮新引入了 **3 处必须改的硬缺陷**（包括一致读对块号 0 首分片返回 0 行、`OPTIMIZE` 漏 `else` 连续合并两次、`restart()` 无互斥裸跑竞态），修完即可放行。

---

## 一、逻辑漏洞、边界与并发

### 必须改

#### M1. [严重，返回 0 行] `readMaxBlockNumbersFromKeeper()` 丢弃块号为 0 的首分片（`all_0_0_0`），且吞硬件错、覆盖已有 `PartitionIdToMaxBlock`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:78-106`、`src/Storages/StorageSharedMergeTree.cpp:1070-1082`
- **现象**：
  1. **首分片 `all_0_0_0` 直接返回 0 行（`SharedMergeTreeConsistency.cpp:93, 102-103`）**：SMT 每个分区的首个块号是 **`0`**（如 `all_0_0_0`）。代码写 `Int64 max_block = 0; ... if (max_block > 0) (*max_added_blocks)[partition_id] = max_block;`，当分区只有 `all_0_0_0`（`max_block == 0`）时，`if (max_block > 0)` 为假，该分区完全不写入 `max_added_blocks`，随后 `MergeTreeDataSelectExecutor::read()` 跳过整分区，**对非空表返回 0 行**！（`step10_test.sh` 因 `fill` 写了 10 个单行分片使 `max_block = 9 > 0` 而漏检，跑官方 `03100_lwu_12_sequential_consistency.sql` 单批写入必挂。）
  2. **静默吞硬件错（`:91-92`）**：`tryGetChildren(...) != Coordination::Error::ZOK` 直接 `continue`，遇到 Keeper 硬件错误时该分区不会抛异常而是被静默从 `max_added_blocks` 漏掉，同样返回 0 行。
  3. **覆盖调用方已设的更严边界（`StorageSharedMergeTree.cpp:1070-1077`）**：若 `local_context->getPartitionIdToMaxBlock(...)` 已有更严格上限（例如 `updateLightweight` 设置的块号边界），`:1077` 直接覆盖而未照官方 `StorageReplicatedMergeTree.cpp:6322-6330` 取 `std::min` 交集。
- **改法**：
  1. 将 `max_block` 初值改为 `-1`，判断改为 `if (max_block >= 0)`；
  2. `:91-92` 仅忽略 `ZNONODE`，其它非 `ZOK` 错误抛出 `KeeperException`；
  3. 与 `local_context->getPartitionIdToMaxBlock(getStorageID().uuid)` 按官方 `StorageReplicatedMergeTree.cpp:6322-6330` 取 `std::min` 合并。

#### M2. `optimize()` 无 `PARTITION`/无 `FINAL` 路径漏 `else`，同一分区连续合并两次
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1813-1845`
- **现象**：`:1813-1822` 处理无 `PARTITION` 且无 `FINAL` 的 `OPTIMIZE TABLE t` 时，把 `(*claimed)->state.partition_id` 压入 `partition_ids` 并执行完 `run_merge` 后，**`:1824` 前没有 `else`**，直接落入 `for (const auto & partition_id : partition_ids)` 循环对刚合并完的同一分区**再调一次 `selectAndClaimForOptimize` 和 `run_merge`**！若无剩余可并分片且 `optimize_throw_if_noop = 1` 会报假错，若仍有分片会多跑一次合并，若第二次返回 `false` 还会跳过 `:1849` 的远端等待。
- **改法**：在 `:1824` 的 `for` 前加 `else`。

#### M3. `SharedMergeTreeRestartingThread::restart()` 在查询线程裸跑，与后台 `run()`、并发重启及关机均无互斥，且失败不重调后台重试
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:60-68, 70-108`、`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:254-272`
- **现象**：
  1. **无互斥并发竞争**：`:60-68` 的 `restart()` 注释称“runs on the restarting thread”，实际直接在客户端查询线程里调用 `partialShutdown()` 和 `runImpl()`，与后台调度池的 `run()`（`:70-108`）以及另一并发 `SYSTEM RESTART REPLICA` 毫无互斥，并发执行会同时操作 `setZooKeeper()`、`replica_is_active_node`、`first_time` 和各后台任务的 `start()/stop()`。
  2. **竞态关机复活**：`restart()` 未检查 `need_stop`，若与 `flushAndPrepareForShutdown()` 并发，可能在 `restarting_thread.shutdown()` 返回后重新拉起后台任务。
  3. **失败不重调重试**：若 `runImpl()` 返回 `false` 或抛异常，`restart()` 直接返回 `0`（或抛错泄漏）而未调用 `task->scheduleAfter(100)`，导致 `restartReplica()`（`SharedMergeTreeConsistency.cpp:262-271`）可能空等长达 `check_period_ms`（默认 120 秒）才等到后台下次重试。
- **改法**：
  - 在 `SharedMergeTreeRestartingThread` 增加 `std::mutex run_mutex` 保护 `run()` 与 `restart()`（`shutdown()` 置 `need_stop = true` 并通过 `task->deactivate()` 等 `run()` 退出；`restart()` 持 `run_mutex` 先判 `if (need_stop) return 0;`）。
  - `restart()` 内部 `try/catch` 兜底（同 `run()` `:93-99`），当 `runImpl()` 返回 `false` 或抛错时调 `partialShutdown()` 并 `task->scheduleAfter(100)` 立即触发后台重试。

---

### 建议

1. **S1（跨副本变更失败降级语义判断）**：
   - **同意接受为本步的降级边界**。官方闭源 SMT 的 `mutations/` 节点不存失败原因（避免与 KILL 版本检查冲突），开源代码与文档中亦无跨副本失败共享节点痕迹；当前本机执行失败与 KILL 均已立即抛 `UNFINISHED`，且报告第六节已透明记录“端到端失败区分未做、降级为本机失败/KILL 立返”，未夸大实现能力。后续若跨副本变更失败测试需要，可在现有 HTTP 端点扩展回报。
2. **S2（远端等待细节加固）**：
   - `SharedMergeTreeInterserverEndpoints.cpp:324-326` 的 `parseQuestions` 应对 `count` 加上限（如 100000）防异常报文大额 `reserve`；`:371-381` 可利用已建好的 `applied_view_cv`（并在 `noteApplied` 里 `notify_all`）替代 10ms 定时轮询。
   - `SharedMergeTreeConsistency.cpp:230-246` 串行循环内每台副本请求前建议检查 `shutdown_called || partial_shutdown_event.tryWait(0)` 与 `checkTimeLimit()`，避免多副本场景下取消/关机延迟。
3. **S3（测试补齐）**：
   - 补 2 个针对 M1/M2 的必测回归：(a) 单批写入（仅 `all_0_0_0` 块号 0）+ `UPDATE` + `SELECT ... SETTINGS select_sequential_consistency = 1, apply_patch_parts = 1`（对齐官方 `03100_lwu_12_sequential_consistency.sql`）；(b) 无 `FINAL`/无 `PARTITION` 的 `OPTIMIZE TABLE t SETTINGS alter_sync = 2`。
   - 尽快补齐报告第五节记录的未覆盖边界（停 `s2` 测 `alter_sync = 2` 失活 `0/>0` 报 `UNFINISHED` 与 `= 3` 跳过、只读副本一致读报错、空表 `MODIFY COLUMN`、官方故障点 `pauseFailPoint`）。

---

## 二、官方做法接续 vs 自造

1. **官方文件改动克制且准确**：仅改 `src/Interpreters/InterpreterSystemQuery.cpp` 3 处 `#if CLICKHOUSE_CLOUD` 挂接点，本轮已把 `doRestartReplica` 移至并发 `RENAME` 检查后并正确传 `getContext()`，结构干净。
2. **官方故障点与边界接续到位**：3 个官方 `PAUSEABLE_ONCE` 故障点（`smt_select_sequential_consistency_{before_keeper_fence,after_keeper_get}`、`storage_shared_merge_tree_mutate_pause_before_wait`）均已改回 `FailPointInjection::pauseFailPoint` 且位置对齐官方；`PartitionIdToMaxBlock` 边界已接入（按 M1 修掉块号 0 与 `std::min` 交集即完全对齐 `StorageReplicatedMergeTree.cpp:6322-6330`）。
3. **远端等待接口与跨副本失败降级**：均按设计稿与【推断】原则处理，未自造伪官方 Keeper 节点。
