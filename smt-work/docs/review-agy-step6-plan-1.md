# 第 6 步（合并方式 B：协调合并）实施计划审查报告

审查对象：[2026-12-17-step6-merge-b-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-step6-merge-b-report.md) 第一节。  
依据：`ClickHouse-official`（`acdfc48af`）开源源码/设置/事件/文档与 `docs/official-sources/`，以及核心设计稿第 5.4、5.5、11 节。

总体评价：主干架构（选举单协调者 + 读写锁缓存状态 + `MergeSelectorApplier` 批量选合并 + 节点间 HTTP 分配 + worker 走第 4 步 `claim()` 以 Keeper 为准）符合官方痕迹与设计稿 5.5 节；但在实施前有 **6 处逻辑/边界漏洞** 必须先在计划中补清，并有几处【推断】需按官方痕迹或算法定义修正。

---

## 一、设计逻辑漏洞与边界问题（实施前须补清）

### 1. 方式 B 开启时，死副本遗留意图的接管与本副本遗留意图释放不能停
- **漏洞**：计划第 5 条写“`enable = 1` 时，第 4 步的选择任务不自己挑后台合并，只留 `OPTIMIZE` 路径”。但当前 `SharedMergeTreeMergeSelectingTask.cpp:475-595` 承担的不仅是选合并，还包括**接管崩溃/失活副本遗留的意图**（`takeOverIntentions`）和**释放本副本上一代遗留意图**（`releaseOwnLeftIntentions`）。若直接停掉选择任务的后台循环，worker 写完意图后崩溃会导致源分片永久被锁死。
- **改法**：`enable_coordinated_merges = 1` 时，仅跳过方式 A 的自主挑合并，`releaseOwnLeftIntentions()` 与 `takeOverIntentions()` 仍照常运行（或明确归属 `MergeWorker`）；同时 worker 调共用 `claim()` 时必须保持 `registerLiveIntention` 在 `select_mutex` 保护下早于写 Keeper（满足 `SharedMergeTreeMergeSelectingTask.cpp:582` 的并发不变量，避免 `releaseOwnLeftIntentions` 误释放 worker 刚写出的意图）。

### 2. 26.8 LTS 的 `TrivialMergeSelector` 仍带 `chassert(merge_constraints.size() == 1)`
- **漏洞**：计划第 3b 条引用 PR #141195，打算传最多 `max_merge_request_size`（默认 20）个 `MergeConstraint` 给 `MergeSelectorApplier`。但核对本地 26.8 源码：`src/Storages/MergeTree/Compaction/MergeSelectors/TrivialMergeSelector.cpp:15` 与 `AllMergeSelector.cpp:11` **仍有** `chassert(merge_constraints.size() == 1, "Multi Select is not supported for TrivialMergeSelector")`（PR #141195 合入的是 26.12，不在 26.8 LTS）。表设置 `merge_selector_algorithm = 'Trivial'` 时，Debug/ASan 构建会直接断言崩溃。
- **改法**：不改官方文件的前提下，协调者在调用 `MergeSelectorApplier` 前判断若 `merge_selector_algorithm == MergeSelectorAlgorithm::TRIVIAL`，将 `merge_constraints` 长度限制为 1。

### 3. 反复调用 `MergeSelectorApplier` 与 10s 缓存窗口内，缺少“排除已选/已分配分片”及“分配超时回收”会死循环或锁死源分片
- **漏洞 1（反复选出同一批）**：`SimpleMergeSelector::select()`（`SimpleMergeSelector.cpp:344-354`）单次返回最多 `merge_constraints.size()` 个不重叠范围；但计划第 3b 条写“反复调用，攒到 `merges_prepare_count` 个”，如果不在每次调用前把已选入 `prepared` 和已分配给 worker（`assigned`，尚未写成 Keeper 意图）的源分片从 `parts_ranges`/谓词中排除，下一轮会原样返回同一范围，直接重复分配甚至死循环。
- **漏洞 2（worker 丢分配后源分片被协调者永久屏蔽）**：如果某 worker 拿到分配后崩溃、网络丢包、`claim()` 冲突失败，或者在 10s `fetch_fresh_metadata_period_ms` 缓存期内迟迟未写入意图，协调者若不给 `assigned` 条目设**超时回收**（如超 `2 × merge_worker_regular_timeout_ms` 或对应 worker 失活/下一次 HTTP 请求不再携带该分配时释放），这些源分片会被协调者一直排除在外。
- **改法**：协调者状态显式维护 `assigned` 的源分片集合与分配时间戳；循环调用 `MergeSelectorApplier` 时排除已选 + `assigned` + Keeper 意图覆盖的分片，单次返回空即终止循环；每次更新时清理超时或归属已失活副本的 `assigned` 条目。

### 4. 协调者切换、脑裂迟到分配、worker 缺源分片与限流口径
- **脑裂与切换**：
  1. 协调者 HTTP 端点处理请求前须核对“当前自己仍是协调者”，若已失主则明确返回“非协调者”错误，worker 收到后立即重查选举节点，而非傻等 10s `regular_timeout_ms`；
  2. 失主、`partialShutdown()`、`shutdown()` 时必须清空内存中的 `assigned` 并把 `CoordinatedMergesCoordinatorRunningMerges` / `CoordinatedMergesCoordinatorAssignedMerges`（以及 worker 侧 `CoordinatedMergesWorkerAssignedMerges`）指标归零，防止指标泄漏；
  3. 协调者向自己分配时（worker 与 coordinator 在同一副本）走本地直调，不绕回环 HTTP（并按需计请求/响应事件或明确约定）。
- **worker 侧边界**：
  1. worker 拿到分配准备 `claim()` 前，须逐条再核 `storage.canClaimMoreMerges()`（避免与 `OPTIMIZE` / `takeOverIntentions` 并发超槽）和 `shared_merge_tree_disable_merges_and_mutations_assignment`（为 1 时不再 `claim` 旧分配）；
  2. worker 可能本机尚未加载分配里的某个源分片（源分片刚被其它副本写入、第二段还在拉取），`claim()` 构造 `FutureMergedMutatedPart` 需要本地 `Active` `DataPartPtr`。计划须明确：缺源分片时放弃该条分配并 `parts_updater.trigger()`（或先尝试 `loadSharedPartFromKeeper`），避免空指针或卡死；
  3. 协调者在 `fetch_fresh_metadata_period_ms`（10s）内收到同一 worker 以 `fast_timeout_ms`（100ms）发来的连续请求时，须把 worker 请求里上报的“正在执行/已 claim 意图”与协调者本地 `assigned` 对账，否则会在 10s 缓存期内反复给同一 worker 超额塞任务。
- **副本增减**：新加入副本在首次通过 HTTP 报上 `free_slots` 之前，协调者不应盲目按满槽硬分配（它可能处于只读、`SYSTEM STOP MERGES` 或尚未启用方式 B）；失活副本从活跃集消失后，立即回收其 `assigned`。

### 5. 协调者选合并的数据来源（本地 `DataPartPtr` + `DistributedMergePredicate`）须说清
- 计划 3a 步只写“读 Keeper 虚拟分片、意图、活跃副本”。但当前 `PartRecord` 不含分片字节数、行数、TTL（官方是通过 `shared_merge_tree_enable_keeper_parts_extra_data` 把扩展属性写进 Keeper，详见 `SettingsChangesHistory.cpp:1503-1504` 在 26.6 与方式 B 同步默认开启），本步复用第 4 步的 `PartsCollector` 和 `SharedMergeTreeMergePredicate` 时，分片大小/行数/TTL 仍来自协调者本机已加载的 `Active` `DataPartPtr`，且谓词仍须按 `DistributedMergePredicate` 顺序读 `committing_blocks`（否则会跨提交中块号选出非法范围）。建议在计划 3a/3b 中明确写出此前提，不留误解。

### 6. `ALTER TABLE ... MODIFY SETTING` 动态开关与 `OPTIMIZE` 并存
- 计划第 2 条写“激活时建选举节点，`partialShutdown` 时删节点”。若建表时 `enable = 0, activate = 0`，运行期 `ALTER TABLE MODIFY SETTING shared_merge_tree_enable_coordinated_merges = 1`（或改回 0），仅在激活时建节点会导致动态切换不生效。建议选举检查任务常驻（每 `election_check_period_ms` 极轻量检查一次 `isCoordinatedMergesTasksActivated()`，或在 `alter` 变更设置后 `trigger()`），按当前开关动态建/删临时节点并启停协调者/worker 任务。
- `OPTIMIZE` 与方式 B 并存：手动 `OPTIMIZE` 继续直走 `claim()` 不经过协调者（符合 PR #120085 语义）；若与协调者分配撞车，后写意图者冲突退避，安全。

---

## 二、官方 Cloud 做法与【推断】点逐条核查

| 编号 | 计划项 | 结论 | 官方痕迹与意见 |
|---|---|---|---|
| 1 | 选举节点位置和值（`merge_coordinator/leader-NNNN`，值写副本名） | **同意（未找到路径痕迹，照 RMT 旧选举合理）** | `MergeTreeSettings.cpp:2163-2165` 仅证实存在 `merge_coordinator_election_check_period_ms`（30s）；`src/Storages/MergeTree/LeaderElection.h:21-25` 证实 RMT 曾用临时顺序节点 + 最小序号当选 + watch 前驱。`StorageSharedMergeTree.cpp:353` 建表时已建 `merge_coordinator` 父节点。建议节点值带上 `replica_name`（及可选 `replica_generation`），`partialShutdown` 主动删节点加速切主。 |
| 2 | HTTP 接口和报文 | **找到部分痕迹 / 同意方向** | `ProfileEvents.cpp:1569-1572` 证实存在客户端/服务端 RPC（`CoordinatedMergesMergeAssignmentRequest/Response` 及耗时）；`MergeTreeSettings.cpp:1593-1599` 有 `interserver_http_*_timeout_ms`。无端点名和报文格式痕迹。同意复用 `InterserverIOEndpoint` + `<replica_path>` 端点键 + `protocol_version=1` + `ReplicatedMergeTreeAddress`；请求须带 `replica_name`、`free_slots` 与本副本已 claim/运行中的合并用于 10s 缓存期对账，响应须带“是否仍是协调者”状态。 |
| 3 | `water_filling` / `sainte_lague` 具体算法 | **找到枚举痕迹 / 部分不同意计划公式** | `SettingsEnums.h:571-577`、`MergeTreeSettings.cpp:2175-2182`、`web/36-changelogs-smt-mentions.md:82`（PR #113442）证实算法名及 26.8 默认 `sainte_lague`，无公式痕迹。**不同意**计划将 `sainte_lague` 写为 `空闲槽数 / (2 × 已分配数 + 1)`：空闲槽数本身已减过负载，再除以 `2 × 已分配数 + 1` 会重复惩罚且漏算运行中合并。应按标准 Sainte-Laguë 比例分配：在仍有空闲槽（`current_load < max_tasks`）的 worker 中，按 **`capacity / (2 × current_load + 1)`** 取最大者，其中 `current_load = running + assigned`；`water_filling` 亦应按 `current_load`（或同容量下最小总负载，异容量下最小负载率）在 `current_load < max_tasks` 内注水。 |
| 4 | “每副本最大合并任务数” | **找到痕迹 / 同意** | `MergeTreeSettings.cpp:2153-2156` 明确 `auto` = 单副本最大合并任务数 × 活跃副本数；`StorageReplicatedMergeTree.cpp:4467` 用 `max_replicated_merges_in_queue`，`MergeTreeDataMergerMutator.cpp:644` 与 `StorageSharedMergeTree.cpp:1319` 用 `getMergeMutateExecutor()->getMaxTasksCount()`。同意取两者较小值，但须保证 `canClaimMoreMerges()`、worker 上报的 `free_slots` 与协调者 `auto` 计算三处口径完全一致。 |
| 5 | 协调者周期变化 | **找到部分痕迹 / 同意** | `MergeTreeSettings.cpp:2166-2174` 与 `web/30:479`（25.10 `"Lower coordinator sleep time after load"`）证实周期受 `min_period_ms`（1）、`max_period_ms`（10000）与 `factor`（1.1）控制。同意“挑出/分配合并回 `min_period_ms`，否则乘以 `factor` 上限 `max_period_ms`”；注意防 `min_period_ms == 0` 乘 `factor` 恒为 0 及 `factor <= 1` 边界（取 `std::max<UInt64>(1, period)` 与 `std::max(1.0f, factor)` 并 clamp）。 |
| 6 | `activate_coordinated_merges_tasks` 作用范围与 `enable = 1` 行为 | **找到痕迹 / 部分不同意（补 2 处）** | `MergeTreeSettings.cpp:2145-2152` 证实 `activate = 1, enable = 0` 时协调者任务运行以攒统计、助冷启，合并走方式 A；`tests/casa_del_dolor/dolor.py:425` 证实符号 `isCoordinatedMergesTasksActivated`。须补清：(1) `enable = 1` 时仅停方式 A 自主选合并，**不停** `takeOverIntentions` / `releaseOwnLeftIntentions` / `OPTIMIZE`；(2) 支持运行期 `ALTER TABLE MODIFY SETTING` 动态切开关（见一.6）。 |
| 7 | 文件名 `MergeCoordinator.{h,cpp}`、`MergeWorker.{h,cpp}` | **找到强符号旁证 / 同意** | 无直接源文件名痕迹，但 `ProfileEvents.cpp:1558-1568` 全系列前缀为 `CoordinatedMergesMergeCoordinator*` / `CoordinatedMergesMergeWorker*`，`SettingsEnums.h:571` 为 `MergeCoordinatorDistributionAlgorithm`。与官方命名最贴合，同意。 |

---

## 三、待定项结论

### 1. 待定项 7：`selectPartsForCoordinatedFetch` 是否在本步实现
- **结论：同意子代理建议，本步不做，留到第 11 步。**
- **官方痕迹核查**：
  - `ProfileEvents.cpp:1409-1414` 与 `docs/official-sources/web/60-github-keeper-layout-and-metadata.md:351`（PR #99074，26.3 合入）仅说明官方把拉取分片挑选计时拆成了 `selectPartsForRendezvousFetch`、`selectPartsForCoordinatedFetch`、`selectPartsForFullFetch` 三个事件。
  - PR #99074（26.3）早于合并方式 B 默认启用（26.6），**没有任何官方痕迹表明 `selectPartsForCoordinatedFetch` 与合并方式 B 存在强耦合或必须同时上线**。
  - 当前所有副本全量加载全部活跃分片元数据（Full fetch），本身已满足方式 B 要求；在没有第 11 步对端拉取/元数据提示前，硬造一个无实际挑选动作的 `CoordinatedFetch` 属于过度自造。

### 2. 待定项 8：第 3 台测试服务器端口
- 同意 3 副本测试需要第 3 组独立端口（可延用 `96xx` 段如 `9621/9622`，避开其它线 `95xx` 段），由主会话统一分配即可。
