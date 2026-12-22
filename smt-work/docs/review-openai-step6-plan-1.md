# 第 6 步协调合并计划审查（2026-12-17）

## 结论

**不同意按当前计划直接动手。** 计划的大方向与官方设置/事件痕迹高度一致，但选举、协调状态、worker 分配和旧协调者切换的关键安全边界还没有定死；需先补下列必须改/明确项。第 5 步未提交自有文件不能作为官方依据，以下官方依据均来自官方源码、设置、文档或 `docs/official-sources`。

## 一、设计正确性

### 必须先补的边界

1. **协调者切换必须有版本化 epoch/状态实例。** 旧协调者已经分配但尚未被 worker claim 的请求，不能仅靠 HTTP 失败后丢弃；回复必须带协调状态版本/epoch，worker claim 需要把 assignment epoch 或分配 ID 带入意图，并在 Keeper multi 中核对协调者状态仍属于该 epoch。新协调者不能把旧分配当新分配重复发；旧 worker 的迟到 claim 要变成明确冲突而不是可能重复合并。
2. **worker claim 与方式 A/OPTIMIZE 的冲突要有统一边界。** worker、方式 A 的 selector、OPTIMIZE 都会对同一 `parts/<p>` 来源写意图/`locked_by`。计划只说冲突就丢，但协调者的 assignment 状态也必须在 claim 失败后被确认/释放；否则协调者仍把该任务算 assigned，容量长期被占。`SYSTEM STOP MERGES` 只停本副本 worker，不应阻止其它副本接管；禁分配设置应明确只影响 coordinator 分配，还是也影响 takeover，不能沿用方式 A 的语义而未说明。
3. **副本增减要和一次协调轮快照绑定。** 活跃副本列表、每副本槽位、rendezvous 分配必须用同一份副本集合和 epoch。副本下线后，旧 assignment 不能继续算该副本负载；副本上线不能在旧轮中突然获得任务。协调者本身下线时，worker 应在新 epoch 下重新请求，Keeper 意图仍按第 4 步接管规则处理。
4. **OPTIMIZE 与 B 并存必须保留方式 A 的直接 claim 路径。** 计划允许 OPTIMIZE 照常，但没有说明 coordinator 正在为同一分区准备/分配时，OPTIMIZE 如何等待或跳过；应复用 `selectAndClaimForOptimize` 的 `parts/<p>` 版本/意图冲突，不能绕 coordinator 直接使用过期虚拟视图。`alter_sync` 等待仍是结果发布后的统一接口，不应把 coordinator assignment 当完成。

## 二、官方痕迹与计划逐条判断

### 1. 选举节点位置和值

**找到部分痕迹；不同意“照 RMT 旧选举即可”作为结论。** 官方 `LeaderElection.h:21–34` 证明 RMT 使用临时顺序 leader 节点和前驱 watch，但不证明 SMT 协调者节点必须位于 `merge_coordinator/`，也不证明值写副本名。官方设置/事件只证明有 coordinator election check period。计划可复用临时顺序/前驱 watch，但节点路径、值和 epoch 语义标推断，并需将 coordinator 状态版本纳入 assignment。

### 2. worker–coordinator HTTP 接口

**找到部分痕迹；同意用 interserver endpoint，但不同意当前无版本报文就开工。** `ProfileEvents.cpp:1567–1572` 证明 assignment request/response 及其耗时；`MergeTreeSettings.cpp:2183–2188` 证明 worker fast/regular timeout；第 5 步已有 interserver credentials/address/timeout 的官方同类使用方式，RMT `DataPartsExchange` 是结构旁证。没有官方端点名、URL、请求字段、响应格式。报文至少要有 protocol version、coordinator epoch、worker replica/generation、空闲槽位、已执行/已完成 assignment ID，以及分配列表；未知版本/epoch 必须拒绝并重试。

### 3. `water_filling` / `sainte_lague`

**找到痕迹（算法名和用途），具体实现仍是推断。** `SettingsEnums.h:571–577`、`SettingsEnums.cpp:508–511` 定义两个枚举；`MergeTreeSettings.cpp:2175–2182` 定义用途和默认 `SAINTE_LAGUE`；`docs/official-sources/local/00-index.md:63` 说明 26.8 起默认 Sainte-Laguë、此前 water_filling；PR #141195 (`docs/official-sources/web/61-github-merges-coordination.md`)只支持 coordinator 批量请求交给 selector，不给分配算法伪代码。公开定义可以作为推荐，但必须处理并列、槽位为零、已分配数、epoch 重算和副本增减，不能称已复原官方精确公式。

### 4. 每副本最大合并任务数

**找到痕迹（auto 公式），同意计划公式但需绑定真实执行上限。** `MergeTreeSettings.cpp:2153–2156` 明确 `auto = max merge tasks allowed on a single replica × active replicas`；计划取执行器任务上限和 `max_replicated_merges_in_queue` 较小值只有在两个设置实际都是官方约束时才成立。应查当前 RMT/SMT merge executor 的 max tasks、队列和 `merges_in_queue` 口径，统一一个“单副本 coordinator capacity”；不能让 worker 报槽位和 coordinator 指标用两套上限。

### 5. 周期变化

**找到痕迹（设置含义），同意计划的 min/max/factor 方向。** `MergeTreeSettings.cpp:2166–2174` 定义 min period、max period、factor；`2163–2165` 定义 election check period；`2157–2159` 定义 fresh metadata period。具体“有结果回最小、无结果乘 factor”未在公开源码找到算法细节，标推断；要保证新 leader/副本变化/worker 请求到达时重置或立即唤醒，不能让 max period 阻塞新分配。

### 6. `enable` / `activate` 作用范围

**找到痕迹，计划方向基本同意但需拆开两种开关。** `MergeTreeSettings.cpp:2145–2152` 明确：activate 即使 enable=0 也 reschedule coordinated tasks、填 coordinator statistics、帮助 cold start；enable 才开启 coordinated strategy。`docs/official-sources/local/docs.md:1475–1512` 同义。计划“enable=1 时方式 A 后台 selector 不自行挑、OPTIMIZE 保留”和“enable=0、activate=1 只统计不分配”符合设计，但应明确：activate 起 coordinator/worker 的哪些任务、是否允许 coordinator 读/缓存元数据；不能让 enable=0 时 coordinator 仍产生 assignment。禁分配设置、STOP MERGES、只读和 takeover 的交互要写成状态表。

### 7. 文件名 MergeCoordinator/MergeWorker

**无直接类名痕迹；不同意把设计稿文件名当官方证据。** 官方痕迹是设置、事件和符号 `isCoordinatedMergesTasksActivated`（`tests/casa_del_dolor/dolor.py:425`），没有源码类名。可以采用这两个名字作为项目实现命名，但报告应标推断，不要说官方已有这两个文件。

### 8. Coordinated fetch 是否与 merge B 同步实现

**同意本步暂不做，留第 11 步；找到官方痕迹说明它是独立第二段能力。** `docs/official-sources/local/docs.md:2747–2755` 明确存在 `SharedMergeTreeSelectPartsForCoordinatedFetchMicroseconds/Parts`，同时还有独立的 `RendezvousFetch` 和 `FullFetch` 事件；这证明官方最终有 coordinated fetch 选择，但没有找到“必须和 merge coordinator 同一发布步上线”的痕迹。设计 5.4 只说方式 B 下 fetch 使用 Coordinated 选择，属于最终架构约束，不证明第 6 步必须同时实现。当前第 3 步已有 Full fetch；本步先实现 merge B，保留 Full fetch，不伪造 Coordinated fetch 事件，是更小且可验证的拆分。需在第 11 步接入时把 worker assignment 与 fetch 选择接口重新核对，不能永久留下“B + Full fetch”最终形态。

## 三、建议

- coordinator 状态读写锁和事件有直接设置/事件痕迹，保留；但状态中至少拆 `metadata epoch`、`assignment epoch`、`assigned`、`claimed/running`，不要一个 map 兼容所有含义。
- PR #141195 的 `max_merge_request_size` 是 selector 一次请求约束，不等于 coordinator 最终 assignments 数量；计划应分别限制 selector 请求、prepare count、worker capacity。
- `auto = 单副本上限 × 活跃副本数` 有官方文字依据，但 coordinator 必须处理活跃副本少于/多于窗口、槽位为 0、同一范围已被方式 A 锁住的情况。
- 先写三副本的 coordinator epoch/旧 worker 迟到 claim 故障测试，再实现副本增减和 OPTIMIZE 竞争；当前计划测试清单还缺同一分区 OPTIMIZE vs coordinator assignment。

## 最终裁定

- **找到痕迹并同意**：设置、事件、指标、auto prepare count、周期参数、enable/activate 两开关、算法枚举、coordinated fetch 事件存在。
- **同意但必须标推断**：选举节点具体路径和值、HTTP endpoint/报文、算法具体公式、worker capacity 取值、周期具体退避算法、类文件名。
- **必须先补设计**：协调 epoch/迟到分配、assignment 释放、worker claim 与方式 A/OPTIMIZE/副本增减的冲突状态机。
- **Coordinated fetch**：同意留第 11 步，官方只有独立事件/选择函数痕迹，没有要求与 merge B 同步上线。
