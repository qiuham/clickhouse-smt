# 第 6 步（合并方式 B：协调合并）第 1 轮代码审查报告

**结论：不放行**（3 项必须改，均在基础逻辑/边界/异常路径；官方结构对齐无必须改；另有 4 项建议）。

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，相对 `acdfc48af` 的未提交改动：`MergeCoordinator.{h,cpp}`、`MergeWorker.{h,cpp}`、`SharedMergeTreeInterserverEndpoints.{h,cpp}`、`SharedMergeTreeMergeSelectingTask.{h,cpp}`、`SharedMergeTreeRestartingThread.cpp`、`StorageSharedMergeTree.{h,cpp}`），对照 [2026-12-17-step6-merge-b-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-step6-merge-b-report.md) 与两家计划审查报告。

---

## 一、基础正确性：逻辑漏洞、边界、并发、异常与关停

### 必须改（3 项）

#### M1. `MergeCoordinator.cpp:148-167`：`createSequential` 后未校验 `exists()` 成功且 `czxid > 0`，异常时可导致选举节点占坑但协调者永不启动
- **问题**：`L150-154` 先把 `election_node` 和 `election_zookeeper` 赋给了成员变量，再去调 `zookeeper->exists(election_node->getPath(), &stat)`，且**未检查 `exists()` 返回值与 `stat.czxid > 0`**。
  - 若 `exists()` 返回 `false` 或抛异常，`election_node` 已非空而 `election_node_czxid` 仍为 `0`。
  - 下一轮 `runElection()` 跳过 `if (!election_node)`；一旦该节点仍是 `children.front()`，`L170` `if (term.load() != election_node_czxid)` 为 `0 != 0`（假），该副本霸占最小序号节点使别的副本无法当选，自己却永远不激活 `coordinator_task` 且 `term` 恒为 `0`，全表后台合并彻底停摆。
- **改法**：先把 `createSequential` 结果放进局部变量 `node`，要求 `zookeeper->exists(node->getPath(), &stat) && stat.czxid > 0`（否则抛错或直接返回让局部 `node` 自动清理），校验通过后再一并写入 `election_node`、`election_zookeeper`、`election_node_czxid`。

#### M2. `MergeCoordinator.cpp:566-596`：`handleRequest()` 对重启换代副本与 `accepts == false` 副本处理有漏洞
- **问题 1（换代遗留分配不回收 + 旧代请求倒灌）**：
  - 若某 worker（代 `G1`）崩溃后在 10s `fetch_fresh_metadata_period_ms` 内重启为新代 `G2` 并发来 `handleRequest()`，`L566-567` 直接覆写 `worker.generation = G2`，**既未清理 `G1` 遗留在 `assigned` 里的记录，又让随后的 `fetchMetadata()`（`L346`）看到 `active_replicas[r] == G2 == worker.generation` 而漏判换代**，导致 `G1` 遗留的分配白白锁住源分片并占槽直到 20s 超时。
  - 反过来，若迟到的旧代请求（`request.replica_generation < worker.generation`）到达，`L567` 会把 `worker.generation` 倒写回旧代，导致下次 `fetchMetadata()` 把活着的 `G2` 副本误踢出 `workers`。
- **问题 2（`request.accepts == false` 仍下发未送出分配）**：
  - 当 worker 报 `request.accepts == false`（如 `SYSTEM STOP MERGES` 或禁分配）时，`L584-591` 仍会把队列里 `entry.worker == request.replica && !entry.sent` 的旧分配发出去并标 `sent = true`，白白占住源分片等下一轮报错回收。
- **改法**：
  1. 在 `handleRequest()` 写锁内：若 `workers` 已有 `request.replica`：
     - `request.replica_generation < worker.generation`：忽略过期请求（直接返回空分配，不改写 `worker`）；
     - `request.replica_generation > worker.generation`：立即擦除 `assigned` 中归属 `request.replica` 的全部旧代记录；
  2. 当 `!request.accepts`（或 `!enable_coordinated_merges` / `disable_merges_and_mutations_assignment`）时，立即擦除（或退回 `prepared`）归属 `request.replica` 且 `!entry.sent` 的记录，不再下发。

#### M3. `MergeWorker.cpp:100-158`：HTTP 请求失败前即清空 `claimed`/`failed` 回报，且逐条 `claimAssigned()` 未捕获单条异常导致已认领任务漏触发与结果丢失
- **问题 1（HTTP 瞬时失败丢失回报）**：`L102-111` 在调用 `ask()` 之前就 `std::move` 并清空了 `claimed` 与 `failed`。若本次 `ask()` 因 100ms 连接超时或短暂网络波动抛异常，这些结果永久丢失，下一轮连回同一任期协调者时不再补报，导致协调者侧对应 `assigned` 一直锁着源分片并占槽直到 20s 超时。
- **问题 2（单条 `claimAssigned` 异常打断整批）**：`L137-143` 逐条调 `storage.merge_selecting_task.claimAssigned(assignment)`，但该函数内部调用 `claim()`（Keeper RPC）与 `checkAndGetMergeType()` 均可能抛异常。若第 1 条已认领成功入队、第 2 条抛异常，直接跳到 `L160`：
  1. `L145` `storage.background_operations_assignee.trigger()` 被跳过，已入队的第 1 条合并延迟启动；
  2. `L147-153` 被跳过，第 1 条的 `claimed` 和第 2–N 条的 `failed` 全部丢失未记入下一轮回报。
- **改法**：
  1. `L102-111` 改为**拷贝** `claimed`/`failed` 到 `request`（仅当 `outcomes_term != leader->term` 时清旧任期残留）；等 `ask()` 成功返回后再清空本次已发送的 `claimed`/`failed`；
  2. `L137-143` 对每条 `claimAssigned(assignment)` 包独立 `try / catch`，异常记日志并计入 `now_failed`，确保已认领项必然触发 `background_operations_assignee.trigger()` 且整批结果完整落入 `outcomes_mutex`。

### 建议（基础逻辑，4 项）
- **S1（`SharedMergeTreeMergeSelectingTask.cpp:293-297`）**：`selectForCoordinator()` 复用 `CompactionStatistics::getMaxSourcePartsBytesForMerge(storage)` 时按协调者本机的 `BackgroundMergesAndMutationsPoolTask` 计算最大源分片字节数。协调者本机较忙时会把全集群所有空闲 worker 的合并字节上限一并压低到 `max_bytes_to_merge_at_min_space_in_pool`（默认 1 MB）。建议协调者路径改调已有 3 参重载 `CompactionStatistics::getMaxSourcePartsBytesForMerge(storage, total_capacity, total_running)`（`CompactionStatistics.cpp:80`），按集群总槽位与总运行数计算。
- **S2（`MergeCoordinator.cpp:401-414`）**：`filter()` 中 `prepared` 已在 `state_mutex` 锁外执行 `usable()`，而 `L413` 对 `!assignment.sent` 的 `assigned` 仍在 `lockExclusively()` 内调 `usable()`（会触碰 `data_parts_mutex`），建议一并移到写锁外预判以缩短写锁持有时间。
- **S3（`MergeCoordinator.cpp:593-595`）**：`wake_up` 建议加上 `enable_coordinated_merges && !disable_merges_and_mutations_assignment && active_replicas.contains(request.replica)`，避免禁分配或新副本尚未进入 `active_replicas` 时无意义地反复把 `period_ms` 清零唤醒协调者。
- **S4（`SharedMergeTreeInterserverEndpoints.h:167-173`）**：`MergeAssignment` 可补 `bool final = false`，避免 `min_age_to_force_merge_on_partition_only` 等场景下 `choice.final` 在 worker 侧丢失。

---

## 二、官方 Cloud 做法对齐与推断点核查

### 官方结构对齐（无必须改）
- 未改动任何官方文件；只使用官方已声明的 13 项表设置、15 个 `CoordinatedMerges*` 事件、3 个 `CoordinatedMerges*` 指标与 `isCoordinatedMergesTasksActivated` 符号。
- 协调者选举/更新与 worker 作为表级 `BackgroundSchedulePool` 任务、`SharedMergeTreeMergeCoordinatorEndpoint` 挂入 `InterserverIOHandler`（复用 `ReplicatedMergeTreeAddress`、凭据与超时）、批量多约束调用 `MergeSelectorApplier`（且 26.8 `Trivial` 限 1）、`enable = 1` 仅停方式 A 自主挑选而保留 `releaseOwnLeftIntentions` / `takeOverIntentions` / `OPTIMIZE`、失主与关停清指标，均与官方同类结构及两家计划审查对齐。

### 7 个推断点逐条确认

1. **选举节点路径和值（`merge_coordinator/leader-`，值写副本名，任期 = `czxid`）** — **同意（须修 M1）**
   - 核查：无 SMT 路径痕迹，`LeaderElection.h:21-34` 证实 RMT 旧选举用临时顺序节点；用 `czxid` 当任期简洁无自造编号，修完 M1 即可。
2. **HTTP 报文（`SharedMergeTreeMergeCoordinator:<replica_path>`，`protocol_version=1`）** — **同意（须修 M2、M3）**
   - 核查：`ProfileEvents.cpp:1569-1572` 证实请求-响应 RPC，无格式痕迹；字段覆盖任期、副本代、容量、运行数、接收开关与上轮认领/失败结果，修完 M2/M3 后状态闭环完整。
3. **两种分配算法公式（`sainte_lague`: `capacity / (2 * load + 1)`；`water_filling`: 最小 `load`，`load = running + assigned < capacity`）** — **同意**
   - 核查：`SettingsEnums.h:571-577` 与 PR #113442 只证实枚举名与默认值；两套公式符合公开定义且正确计入运行中合并与容量约束。
4. **单副本上限（`min(getMergeMutateExecutor()->getMaxTasksCount(), max_replicated_merges_in_queue)`）** — **同意**
   - 核查：`MergeTreeSettings.cpp:2153-2156` 证实 `auto = 单副本上限 × 活跃副本数`；`getMaxMergeTasks()` 统一了 `canClaimMoreMerges()`、worker 上报容量和协调者 `auto` 计算三处口径。
5. **回收超时 `2 × shared_merge_tree_merge_worker_regular_timeout_ms`** — **同意**
   - 核查：无痕迹；2 倍常规周期兼顾偶发抖动与及时回收，修完 M2/M3 后仅作真正失联/丢包兜底。
6. **周期变化（有进展回 `min_period_ms`，否则 `ceil(period * factor)` 至 `max_period_ms`）** — **同意**
   - 核查：`MergeTreeSettings.cpp:2166-2174` 与 `web/30:479` 证实三参数含义；下限防零（`min >= 1`、`factor >= 1`、`period_ms + 1` 保底递增）处理妥当。
7. **worker 指标 `CoordinatedMergesWorkerAssignedMerges` 含义（上次回复带来的分配数，停表/关开关归零）** — **同意**
   - 核查：`CurrentMetrics.cpp:549` 仅写 `"Number of assigned merges in merge worker state."`；由于本实现 worker 收到分配当轮同步认领完毕、不在内存长期排队，记录本轮收到的分配数合理（如希望反映实时待认领数，也可在认领前后更新，属非阻断细节）。
