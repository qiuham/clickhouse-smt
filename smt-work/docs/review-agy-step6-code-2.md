# 第 6 步（合并方式 B：协调合并）第 2 轮代码复审报告

**结论：放行**（第 1 轮 agy M1–M3、S1–S4 与 openai M1–M2 均已正确修复，未引入新的必须改；对 openai M1 的分析和裁定成立；仅有 2 条非阻断小建议）。

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，相对 `acdfc48af` 的未提交改动），对照 [2026-12-17-step6-merge-b-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-step6-merge-b-report.md) 第五节、[review-agy-step6-code-1.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-step6-code-1.md) 与 [review-openai-step6-code-1.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-step6-code-1.md)。

---

## 一、基础正确性：第 1 轮问题核对与边界复查

| 编号 | 核对结果 | 说明 |
|---|---|---|
| agy M1（选举节点缺 `czxid` 占坑） | **已改对** | `MergeCoordinator.cpp:158-165` 先建入局部 `node`，校验 `exists() && stat.czxid > 0` 后再赋给成员；失败抛错由局部 `EphemeralNodeHolder` 清理，不会留下无任期占坑节点。 |
| agy M2（换代、迟到旧代请求、`accepts=0`） | **已改对** | `MergeCoordinator.cpp:651-690` 拒绝小于 `worker.generation` 或小于 `active_replicas` 的旧代请求；遇到 `replica_generation > worker.generation` 立即清空该副本旧代 `assigned`；`!request.accepts || !assigning` 时回收 `!sent` 分配（仍在分配时退回 `prepared` 队首）不再下发。 |
| agy M3（回报丢失、单条认领异常） | **已改对** | `MergeWorker.cpp:103-112, 136-190` 改为复制发送 `claimed`/`failed`，仅在收到同任期应答后擦除已发项，网络瞬时失败下一轮重发；每条 `claimAssigned()` 独立 `try/catch`，异常记入 `now_failed`，不漏调 `background_operations_assignee.trigger()` 且不丢已认领项回报。 |
| agy S1–S4 | **均已改对** | S1（`MergeCoordinator.cpp:530-546`）改调 3 参 `CompactionStatistics::getMaxSourcePartsBytesForMerge` 按全集群总槽位与负载计算字节上限；S2（`L450-478`）把 `prepared` 与 `!sent` `assigned` 的 `usable()` 全部移到写锁外；S3（`L705-706`）收紧 `wake_up` 条件；S4 补齐 `MergeAssignment::final` 序列化与透传。 |
| openai M2（新鲜元数据完成边界） | **已改对** | `SharedMergeTreePartsUpdater.cpp:317-322` 在第一段完整读一致后单调更新 `complete_view_zxid`；`MergeCoordinator.cpp:275-331, 347-408` 的 `startFetch()` 记录 `virtual_parts` `mzxid` 并触发更新，`finishFetch()` 等 `getCompleteViewZxid() >= view_zxid` 才置 `last_fetch` 并放行过滤与挑选；等待期间不重复打 Keeper，且 `last_fetch = pending_fetch->started` 保证长暂停恢复后下轮立即再刷活跃副本集。 |
| openai M1（旧协调者迟到分配） | **同意分析，已改对** | 详见下方核验。 |

### 对 openai M1 分析的核验
- **结论：报告第五节的分析完全成立，同意裁定。**
  1. **正确性由 `claim()` multi 保证**：`SharedMergeTreeMergeSelectingTask::claim()` 同笔核对分区实例 `czxid`、所有来源分片记录的版本且 `locked_by` 为空、并 `Create` 意图节点（同名必冲突）。任何与新协调者/方式 A/`OPTIMIZE`/接管重叠的迟到分配必然在 Keeper 冲突失败；无冲突时该范围本就是合法可合并范围（挑选时经 `DistributedMergePredicate` 排除了区间内提交中块号，新写入块号只会更大，结果合并与方式 A 等价）。
  2. **收敛与窗口收窄**：`MergeWorker.cpp:148-180` 在收到回复后再次 `findLeader()` 核对任期，变了就整批丢弃并 `fast = true` 立刻重问新协调者，已把极窄窗口压到最低；即便极端情况下在复查后才切主，新协调者也会从 Keeper 虚拟分片数到该意图并计入 worker 的 `running` 负载，账目自然收敛。
  3. 不在 `claim()` multi 里硬加“协调者任期检查”符合设计稿 5.5“协调者分配不是写权限，以 Keeper 为准”，也避免了无官方痕迹的额外协议耦合。

### 必须改
无。

### 建议（非阻断）
- **S1（`MergeCoordinator.h:132`）**：`waiting_for_view` 只在单次 `runCoordinator()` 内置位并在返回前复位，可改成 `runCoordinator()` 内的局部变量而非成员变量。
- **S2（前次 13:52 第 5 步偶发失败备忘）**：本次 14:17–14:43 全量（第 2–6 步 + fix1）全部通过；因上次覆盖的日志未保留、无法归因，建议后续合入前或第 7 步回归时留意第 5 步在方式 B 默认开启下的稳定性（第 5 步表未显式关方式 B，现已默认走协调合并）。

---

## 二、官方 Cloud 做法对齐核查

- **必须改**：无。
- 本轮新增改动全部在本项目自有文件内，未改动任何官方文件；`CompactionStatistics::getMaxSourcePartsBytesForMerge(storage, total_slots, ...)` 直接复用了官方 3 参公开重载（`CompactionStatistics.h:28`）；`complete_view_zxid` 复用第 3 步虚拟分片第一段的 `virtual_parts` `mzxid` 完成信号；其余设置、事件、指标和端点结构均与官方痕迹一致，无新增自造机制。

---

## 三、结论

- **必须改**：无。
- **建议**：S1–S2（不阻断提交）。
- **结论**：**放行**。
