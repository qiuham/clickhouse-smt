# 结构修正批第 3 轮复审报告

**结论：放行**（无新的必须改；本轮对 `SharedMergeTreePartsUpdater.{h,cpp}` 的增量修复正确且未引入新问题）。

核对提交：`HEAD`（`acdfc48af`）相对第 2 轮的增量改动，对照 [2026-12-17-deviation-fix-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-deviation-fix-report.md) 第七节及 [review-openai-fix-3.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-fix-3.md)。

## 一、逻辑漏洞与边界核查
- **openai M1（旧计划清掉新实例已装分片）— 已改对**：`makePlan()`（`SharedMergeTreePartsUpdater.cpp:374-378`）在 `plan_mutex` 下原子取快照与递增 `plan.id`；`acquire()`（`L553-572`）在 `take` 判空之前更新 `it->second.plan_id = std::max(..., plan_id)`（因此即便池满/超批 `take == false`，已有已装分片仍受当前计划保护），遇更新的 `record_czxid` 返回 `Stale` 不删不改，同步路径遇 `Stale` 置 `complete = false` 交下一轮重读；`finishCatchUp()`（`L498-504`）仅清理 `plan_id < plan.id` 的非加载中项且跳过 `incomplete` 分区，旧计划无法误删新计划对象。
- **agy S1（池满止损）— 已改对**：`L601-642` 在 `scheduleFetchTask()` 返回 `false` 后置 `executor_full = true`，后续缺片传 `take = false` 不再反复登记/退避，已装齐分区仍照常切换；`SharedMergeTreeSelectPartsForFullFetchParts` 仅在真正入队成功后递增。
- **agy S2（同步等待可中断）— 已改对**：`L675-688, 727, 735-736` 每秒醒来检查 `storage.shutdown_called` 与 `process_list_element->checkTimeLimit()`；`interrupted = true` 置于检查之前，无论 `checkTimeLimit()` 内部抛错还是主动抛 `ABORTED` 都会穿透 `catch` 立即退出，不会误当成装载失败重试。
- **agy S3（守卫移入任务）— 已改对**：`L622` 改为 `guard = std::move(acquired.guard)`。

## 二、官方 Cloud 做法对齐
- 同步等待退出沿用 RMT `waitForReplicaToProcessLogEntry`（`shutdown_called` + `checkTimeLimit`）；`SharedMergeTreeSelectPartsForFullFetchParts` 仅计真实入队任务，对齐事件语义；未新增官方文件改动或自造挂接点。

## 三、结论
- **必须改**：无。
- **建议**：无新增（测试局限已如实记录，不阻断）。
- **结论**：**放行**。
