# 第 6 步协调合并代码审查（一，2026-12-17）

## 结论：不放行

计划里的设置、事件和 HTTP 结构基本落地，三副本测试覆盖了基本分布、协调者切换和旧任期请求；但仍有两处必须改：协调者任期没有进入 assignment 本身，且协调者元数据刷新是异步触发后立即读旧缓存。

## 一、逻辑漏洞、并发、异常

### M1. assignment 没有携带/绑定任期，旧协调者迟到的分配不能被可靠拒绝

`MergeCoordinator.cpp:497–545` 把 `prepared` merge 放进 `assigned`，`SharedMergeTreeInterserverEndpoints.cpp:207–235` 的 response 只带一个 response term，assignment 自身只有 result/partition/type/sources；`MergeWorker.cpp:127–143` 只比较 response term 与本次查询到的 leader term，随后 `claimAssigned()` 继续走第 4 步普通 claim。若 worker 请求在旧 coordinator 任期内已经发出，期间 Keeper 选出新 coordinator，旧 response 仍可在 worker 侧返回且 term 与请求前读到的旧 leader 相等；worker 会把 assignment 交给 claim。claim multi 没有 coordinator term/assignment epoch 的 Check，若来源尚未被其它操作占用，旧任期分配仍可能成功写意图。

这不一定马上造成数据错误，因为第 4 步来源版本锁和结果名仍会挡住大多数冲突，但它违反计划要求的旧任期迟到分配作废，且使新旧协调者同时派发成为可达路径。assignment 记录必须带 coordinator term/assignment ID；worker 在 claim 前核当前 leader/term，claim 的意图/或 coordinator assignment 状态要能证明仍属当前 term。测试“旧任期请求被拒”应覆盖 response 已生成后再切换 leader、然后迟到返回的时间窗，不能只测直接向已失效端点请求。

### M2. coordinator 刷新 Keeper 后没有等待第一段更新完成，选择使用旧虚拟分片

`MergeCoordinator.cpp:315–341` 的 `fetchMetadata()` 调 `storage.parts_updater.trigger()` 后立即读取 `getVirtualParts()`。`trigger()` 只是调度后台第一段，不等待新 `VirtualParts` 视图；因此 coordinator 的 `last_fetch` 可能标记为“新鲜”，但 `active_replicas/intention_count` 与虚拟分片仍是上一轮状态。随后 `selectMerges()` 基于旧候选准备 assignment；worker claim 会在 Keeper 重新核来源，通常冲突后回收，但在旧状态仍与 Keeper 兼容的窗口会产生额外错误分配和 coordinator 状态漂移。

官方设置把 `fetch_fresh_metadata_period_ms` 定义为 coordinator 从 Keeper 同步 fresh metadata 的周期（`MergeTreeSettings.cpp:2157–2159`），不能只触发异步更新就盖时间戳。应让 coordinator 自己读取本轮需要的 Keeper 状态，或等待/取得第一段完成标记后再更新 `last_fetch`；未知/不完整状态不能用于 prepare。此项不是要求 coordinator 改动第 3 步缓存，而是要有明确的 fresh-view 成功边界。

## 二、官方 Cloud 结构与自造检查

### 已找到痕迹、实现方向正确

- `MergeTreeSettings.cpp:2145–2188` 的 enable/activate、prepare count、fresh metadata、max request、election/周期、分配算法和 worker timeout 均已对应使用。
- `ProfileEvents.cpp:1558–1572`、`CurrentMetrics.cpp:547–549` 的 coordinator/worker 指标已按对应路径计数；默认 enable/activate 的三种组合与设置说明一致。
- HTTP 复用现有 interserver credentials、`ReplicatedMergeTreeAddress`、`DataPartsExchange` 风格、protocol version 和 timeout；HTTP 具体报文虽无官方公开格式，当前版本化、未知版本拒绝、槽位/运行数/结果回报的设计可接受，但任期绑定需补（M1）。
- `water_filling`/`sainte_lague` 的名字、默认与用途有官方痕迹：`SettingsEnums.h:571–577`、`SettingsEnums.cpp:508–511`、`MergeTreeSettings.cpp:2175–2182`、`docs/official-sources/local/00-index.md:63`。具体公式仍是推断，当前实现可作为占位，需明确并列稳定排序。
- `auto` prepare count 取单副本最大任务数乘活跃副本数有直接设置说明（`MergeTreeSettings.cpp:2153–2156`）；worker timeout、coordinator 周期变化也有设置痕迹，具体回退公式仍标推断。
- `MergeCoordinator`/`MergeWorker` 文件名没有官方源码痕迹，属于项目命名推断，不应称官方文件；本步不要求改名。

### 建议

1. `MergeCoordinator::filter()` 的 assigned 回收超时使用 `2 * regular_timeout_ms`，是计划推断；应在报告中保持标记，并把 worker 最后心跳、请求发送、assignment ack 的时间口径分开，避免一个超时误回收另一个状态。
2. `CoordinatorRunningMerges` 统计 Keeper 意图数、`CoordinatorAssignedMerges` 统计 coordinator 内 assigned 数，语义合理；应在任期切换、disable/activate 切换时一起清零并避免旧 worker 回报重新增加旧任期状态。
3. `OPTIMIZE` 仍走方式 A 的直接 claim、`STOP MERGES` 只拒绝本 worker、方式 A takeover 仍可运行，方向正确；建议补同一分区 coordinator assignment 与 OPTIMIZE 同时竞争测试。
4. 副本增减的 active 快照和 worker `generation` 已参与过滤，但需要与 M1 的 assignment term 一起绑定；否则副本重启与旧任期迟到交叉时仍只能靠普通 claim 冲突兜底。
5. 关停会停 coordinator/worker task 并清状态；应确认 HTTP handler 的 blocker 在任务停止前先拒新请求、正在处理的 handler 能完成或安全返回，避免 shutdown 中访问已清 coordinator 状态。

## 三、Coordinated fetch 待定

**同意本步不做，留第 11 步。** 官方公开痕迹只证明它存在：`docs/official-sources/local/docs.md:2747–2755` 有 `SharedMergeTreeSelectPartsForCoordinatedFetch{Microseconds,Parts}`，并且与 Rendezvous/Full fetch 分开列出；没有证据要求和 merge B 同一阶段发布。第 6 步保留 Full fetch、把 Coordinated fetch 留到第 11 步是合理拆分，但第 11 步必须补事件和 worker/coordinator 的接口关系。

## 必须改清单

1. assignment/claim 绑定 coordinator term 或 assignment epoch，拒绝旧协调者迟到分配，并补真正的切换时间窗测试。
2. coordinator 的 fresh metadata 必须有完成/一致性边界，不能 `trigger()` 后立即读旧虚拟分片并更新 `last_fetch`。
