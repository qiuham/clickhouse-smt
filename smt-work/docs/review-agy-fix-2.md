# 结构修正批第 2 轮复审报告

**结论：放行**（第 1 轮 agy M1–M6 与 openai M1、M3 均已正确修复，未发现新的必须改；另有 4 项非阻断建议）。

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`），对照 [2026-12-17-deviation-fix-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-deviation-fix-report.md) 第六节、`SharedMergeTreePartsUpdater.{h,cpp}`、`StorageSharedMergeTree.{h,cpp}`（本轮无新增官方文件改动）。

---

## 一、基础逻辑、边界、并发、异常与断线

### 第 1 轮问题核对

| 编号 | 核对结果 | 说明 |
|---|---|---|
| agy M1 / openai M3（`fetches` 取消泄漏、空窗、双路径所有权） | **已改对** | `SharedMergeTreePartsUpdater.cpp:509-567` 统一使用 `fetches` 登记表 + `acquire()` + RAII `FetchGuard`：`finish()` 在 `fetches_mutex` 下原子转 `loading = false` 并写入 `part`、唤醒等待者（无空窗）；`~FetchGuard()` 在提交失败、装载异常、执行器撤回 pending 任务三条路径均清理登记并唤醒；`stop()` 调 `clearLoaded()`（`L122`）清除断线前已装好的分片对象。 |
| agy M2（`BackgroundJobsAssignee` 返回值契约） | **已改对** | `StorageSharedMergeTree.cpp:1356, 1375-1383` 仅在确实向执行器提交了拉取或合并任务时返回 `true`；仅完成分区切换未交任务时返回 `false`，由 `BackgroundJobsAssignee::threadFunc()` 调 `postpone()` 保持后台调度存活。 |
| agy M3（`catchUpLocally` 复用不擦除阻挡删除链） | **已改对** | `SharedMergeTreePartsUpdater.cpp:695-696` 在 `switchPartition()` 成功后立即 `forgetLoaded(partition.to_load)`，不再残留额外 `shared_ptr` 破坏 `isSharedPtrUnique()`。 |
| agy M4（`incomplete`/延后误清与同名实例） | **已改对** | `Fetch` 记录 `record_czxid`，`acquire()` 按 `(name, record_czxid)` 校验（`L548-556`）；`switchPartition()` 延后时保留已装对象，`finishCatchUp()`（`L488-500`）跳过 `loading` 项、当前 `wanted` 项及 `plan.snapshot.incomplete` 对应分区，不再误清。 |
| agy M5（`TOO_MANY_PARTS` 混用分区大小） | **已改对** | `StorageSharedMergeTree.cpp:1656-1688` 记录虚拟分片活跃数最大的 `max_partition`，再汇总本地该同一分区的活跃分片总字节数（本地无此分区时为 0，保守不豁免）。 |
| openai M1（去掉 `catch_up_mutex`） | **已改对** | 改为短锁 `fetches_mutex`（登记）与 `switch_mutex`（`isSame` + 切换），装载全程无锁；并发双路径命中同一分区状态时 `switchSharedParts` 幂等，`noteApplied` 与 `applied_view_zxid` 单调推进。 |

### 必须改
无。

### 建议（基础逻辑与性能）
- **S1（`SharedMergeTreePartsUpdater.cpp:608-626` — 拉取池满时提前停止本轮调度）**：当 `fetches_executor` 已满（`assignee.scheduleFetchTask` 返回 `false`）且 `plan` 里有大量待装分片（例如单线程池 + 300 个分片）时，`result.scheduled_loads` 始终 `< load_batch`，循环会对剩余全部分片逐个执行 `acquire()` → `SharedMergeTreeSelectPartsForFullFetchParts++` → `scheduleFetchTask()` 失败调 `assignee.postpone()`（快速打满退避）→ `~FetchGuard()`。建议一旦 `scheduleFetchTask()` 返回 `false` 即标记 `pool_full = true`，本轮不再尝试提交新拉取（仍继续扫描后续分区，确保已装完的分区可以切换），且 `SharedMergeTreeSelectPartsForFullFetchParts` 只在真正入队成功后计数。
- **S2（`SharedMergeTreePartsUpdater.cpp:662-684` — 新推断“同步路径等后台装载不设总上限，每 1 秒重查”）**：
  - **结论：方向可接受**。后台任务成功、失败或被执行器撤回都会更新/删除 `fetches` 并 `notify_all()`，且对异 `record_czxid` 加载中条目亦会先等旧任务退出再接管，不会死循环。
  - **建议**：在 `wait_for(1s)` 醒来后顺带检查表是否正在关闭（`shutdown_called` / 取消信号），避免关停或 `KILL QUERY` 取消 `SYSTEM SYNC REPLICA` 时还要再多等一次慢拉取或关停中再发起 `loadPart`。
- **S3（`SharedMergeTreePartsUpdater.cpp:611` — 移入 `guard`）**：`auto job = [this, part, guard = std::move(acquired.guard)]()` 用 `std::move` 替代拷贝，避免在 `scheduleFetchTask` 返回与 `L626` 离开作用域之间多持一份 `FetchGuard` 引用。

---

## 二、官方 Cloud 做法 / RMT 同类结构对齐核查

### 第 1 轮问题核对
- **agy M6（事件对齐）— 已改对**：
  - `SharedMergeTreeScheduleDataProcessingJob`、`...Microseconds`、`...NothingToScheduled` 已迁至 `StorageSharedMergeTree::scheduleDataProcessingJob()`（`StorageSharedMergeTree.cpp:1335-1383`），统一覆盖拉取与合并两条路径；
  - `SharedMergeTreeFetchDeduplicated` 在 `PreActive`（`L436`）和并发 `loading`（`L562`）两处均正确计数（对齐 `ProfileEvents.cpp:1415`）；
  - 同时补齐了 `SharedMergeTreeHandleFetchPartsMicroseconds`（`SharedMergeTreePartsUpdater.cpp:633`，对齐 `ProfileEvents.cpp:1406` `"in scheduleDataProcessingJob"`）、`SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds`（`StorageSharedMergeTree.cpp:1171`）和 `SharedMergeTreeLoadChecksumAndIndexesMicroseconds`（`StorageSharedMergeTree.cpp:1181`）。

### 必须改
无（未发现新的相对官方结构/事件/设置的自造偏离）。

### 建议（官方对齐）
- **S4**：`StorageSharedMergeTree.cpp:1335-1340` 当触发 `FailPoints::smt_sleep_in_schedule_data_processing_job` 提前 `return false` 时，`SharedMergeTreeScheduleDataProcessingJob` 已 +1 而 `NothingToScheduled` 未计（仅故障点路径，无影响，提一句备忘）。

---

## 三、结论

- **必须改**：无。
- **建议**：S1–S4（后续顺手优化即可，不阻断本批提交）。
- **结论**：**放行**。
