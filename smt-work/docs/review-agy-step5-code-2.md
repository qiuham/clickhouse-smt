# 第 5 步（删除链）第 2 轮代码复审报告

**结论：不放行**（第 1 轮全部 M1–M6 及 openai 1–3 已按方向改对，但 M3 改成分片级入池时新引入 1 项必须改 **N1**：`ThreadPool` 默认 `queue_size == max_threads` 配合 `trySchedule` 会直接丢弃超出 `pool_size` 的全部分片任务；另有 2 项建议）。

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，相对 `9f02851e0` 的未提交改动），对照 [2026-12-16-step5-deletion-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-step5-deletion-report.md) 第七节、本方第 1 轮报告 [review-agy-step5-code-1.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-step5-code-1.md) 与 [review-openai-step5-code-1.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-step5-code-1.md)。

---

## 一、第 1 轮问题核对

| 编号 | 核对结果 | 说明 |
|---|---|---|
| agy M1（自死锁、全服阻塞） | **已改对** | `PartsKillerThread.cpp:170-247` 锁内仅收割到期表并置 `running`，Keeper 读、入池和 `shared_ptr` 释放均在锁外，且 `state->table.reset()` 早于 `finishRound(key)`；`unregisterTable()`（`L93-118`）等待 `round_finished` 不持 `lifecycle_mutex`，仅末表注销时加锁并二次判空再 `stopLocked()`，无锁序反转。 |
| agy M2 / openai 3（周期为 0 卡死） | **已改对** | `PartsKillerThread.cpp:163-167`：`config.period() == 0` 时照常 `task->scheduleAfter(SCHEDULE_INTERVAL_MS)` 再返回，多表及周期切回非零均不会停摆。 |
| agy M3（分片级入池并行） | **方向改对，引入 N1** | `PartsKillerThread.cpp:186-247` 与 `SharedMergeTreePartsRemover.cpp:136-241` 已拆成主线程 `collect` + 分片级进线程池，`ProfileEvents` 主线程/多线程计时对齐官方说明；但新建 `ThreadPool` 漏设队列长度导致超 `pool_size` 的分片直接被丢弃（见下 **N1**）。 |
| agy M4（`ContextSharedPart` 归属） | **已改对** | `ContextCloud.cpp` 恢复原样；`Context.h` (+5) 与 `Context.cpp` (+49) 全部在 `#if CLICKHOUSE_CLOUD` 内，按 `message_broker_schedule_pool` 同构放进 `ContextSharedPart`，在 `ContextSharedPart::shutdown()` 中于 `DatabaseCatalog::shutdown()` 之后、调度池 join 之前停止并销毁。 |
| agy M5（分批删缓存失效） | **已改对** | `SharedMergeTreePartsRemover.cpp:85-126, 369-445` 改为 `listPostOrder` 直读 Keeper（并按 `max_request_size` 分段）区分文件与目录，分批删前逐条失效缓存，子目录走 `removeRecursive`（不存在则空返回），文件走 `unlinkFile(if_exists=true)`。 |
| agy M6 / openai 1（`condemned_parts` 同名冲突） | **已改对** | `OutdatedPartsQuorumThread.cpp:344-444` `moveToCondemned()` 每次重读批节点（核 `batch_czxid`）并一次 `tryGet` 全部候选 `condemned_parts/<name>`：不存在的进 `to_create + leave`，同实例已存在的仅进 `leave`，异实例或坏记录留在批里；同笔 multi 核 `replicas_version` 与 `batch_stat.version`，冲突一次消解、失败零生效。 |
| openai 2（分批回包未知） | **已改对** | `SharedMergeTreePartsRemover.cpp:349-351, 402-445` 每批 multi 均核记录/锁（含会话）/快照锁/目录 `czxid` 及每个被删节点 stat；除 `ZOK` 外一律结束本轮并由下轮从 Keeper 重列余项，已删文件不会重复删或重复入死对象队列；`smt_insert_fake_hardware_error` 仅在 `ZOK` 时消费。 |

---

## 二、新引入的必须改（1 项）

### N1. `PartsKillerThread.cpp:59-61, 229-246`：`ThreadPool` 默认 `queue_size == max_threads` 导致每轮超出 `pool_size` 的已拉取分片被直接丢弃
- **问题**：
  - `PartsKillerThread.cpp:59-61` 调用了 4 参构造 `ThreadPool(metric_threads, metric_active, metric_scheduled, max_threads)`。在 `src/Common/ThreadPool.cpp:289-296` 中，该构造函数把 `queue_size` 默认设为 **`max_threads`**（而非 `0` 不限）。
  - `PartsKillerThread.cpp:244-245` 用 `pool->trySchedule(std::move(job))`（`wait_microseconds = 0`）不等待地入池；当 `scheduled_jobs == queue_size` 时（`ThreadPool.cpp:469-475`）立即返回 `false` 并调 `end_part(round)` 丢弃任务。
- **后果**：
  - 单张表积压 `10,000` 个 condemned 分片（远低于 `parts_killer_max_condemned_parts_per_batch = 100,000`）时，`collect()` 从 Keeper 拉全 10,000 条并把 `SharedMergeTreePartsKillerParts` 计满 10,000，但 `schedule()` 只提交前 128 个，**当场丢弃其余 9,872 个**，随后休眠 `parts_kill_delay_period`（30–40s），下轮再重复从 Keeper 全量拉取、再丢 98%（吞吐被锁死在 ~3.6 片/秒；若 `parts_killer_pool_size` 配为 4/8 或多表同秒到期更严重）。
  - 同时 `SharedMergeTreePartsKillerParts` 统计值（`SharedMergeTreePartsRemover.cpp:218`）虚报了大量根本未入池执行的分片。
- **改法**：
  - `PartsKillerThread.cpp:59-61` 改用 6 参构造，将队列设为不限（每表批大小已由 `parts_killer_max_condemned_parts_per_batch` 上限控制，工作线程并发度仍严格受 `max_threads` 限制）：
    ```cpp
    const size_t threads = std::max<UInt64>(1, config.pool_size());
    pool = std::make_unique<ThreadPool>(
        CurrentMetrics::SharedMergeTreeThreads, CurrentMetrics::SharedMergeTreeThreadsActive, CurrentMetrics::SharedMergeTreeThreadsScheduled,
        threads, threads, /*queue_size=*/ 0);
    ```
  - 若 `trySchedule` 因极端异常（如线程分配故障注入）仍返回 `false`，仅在实际入池成功后再增加 `SharedMergeTreePartsKillerParts` / `SharedMergeTreeSnapshotPartsCleanerParts`（或留在 `collect` 但配合 `queue_size = 0` 基本不丢）。

---

## 三、建议（2 项，不阻断放行）

- **S1. `SharedMergeTreePartsRemover.cpp:370-400`（省掉常规小分片一倍 Keeper 读）**：当前在 `try_whole()` 之前对**每个分片**无条件执行了 `listPostOrder()`（`tryGetChildren` + 分段 `tryGet`），但 `try_whole()` 里的 `MetadataStorageFromKeeperTransaction::removeRecursive()` 本身就直读 Keeper（不走盘缓存），且提交成功时盘事务已自动失效被删节点缓存。将 `listPostOrder()` 移到 `if (*code != Coordination::Error::ZBADARGUMENTS) return Result::Failed;` 之后，仅在超限分批路径执行，可让 99.9% 的常规分片删除少做一倍 Keeper 读。
- **S2. `SharedMergeTreePartsRemover.cpp:92-116`（`listPostOrder` 区分不存在与 Keeper 错误）**：`L95` `tryGetChildren` 与 `L112` `tryGet` 对非 `ZOK` 错误一律当作不存在跳过；建议仅跳过 `ZNONODE`，遇到 `ZCONNECTIONLOSS`/`ZOPERATIONTIMEOUT`/`ZBADARGUMENTS` 等错误直接抛 `KeeperException` 结束本轮（与 `collect()` `L201` 一致），避免网络抖动时漏列条目、白删前几批再回退。
