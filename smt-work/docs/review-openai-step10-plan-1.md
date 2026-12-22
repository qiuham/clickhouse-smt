# 第 10 步计划审查（一，2026-12-18）

审查范围：`docs/2026-12-18-step10-consistency-report.md` 第一节。依据官方 RMT `StorageReplicatedMergeTree.cpp:6265–6344, 7728–7838, 8619–8643`、`MergeTreeData::waitForOutdatedPartsToBeLoaded`、官方测试 03100_lwu_12、02524 和设计稿 5.7/5.11/5.13。只读审查，未改代码。

## 结论

计划方向可以接续官方，但当前有 5 项必须补清，另有 6 项建议。主要风险是把“全局完成证明”和“某副本已经可读”混成一个 HTTP 等待接口，以及一致读用通知 `mzxid` 直接代替本地数据/变更/补丁实际追平判断。

## 一、必须改

### M1. 一致读不能只用通知 `mzxid` 判断本地可读集合已追平

- **官方做法**：RMT `select_sequential_consistency` 先同步 Keeper，再以每个受影响分区的最大块号限制本地读集合；`readLocalSequentialConsistencyImpl` 将 `PartitionIdToMaxBlock` 传给读取器。`foreachActiveParts`/快速统计也走同一边界。官方不是简单比较通知节点 `mzxid`。
- **计划做法**：读 `parts/<p>` stat 后，要求本地通知 `mzxid >= 该 stat`，再认为活跃分片、变更、补丁追平。
- **问题**：通知已经触发不等于本地已经完成加载；`mzxid` 只能说明 Keeper 变更发生，不说明 fetch、切换、变更应用或补丁加载完成。若本地快照正好更新了通知但仍缺分片，查询会漏读。
- **必须补**：同步后保存每个原分区的目标 stat/块号和补丁视图；`Context` 设置本次查询的分区最大块号，读取器只读 `data_version/block_number <= target` 的本地集合。另等 PartsUpdater 的完整视图、Mutation/patch snapshot 达到目标，不能用 mzxid 单项替代。
- **严重度：必须改**。

### M2. 远端等待必须拆成“全局完成证明”和“本地可见等待”两层

- **官方做法**：RMT `alter_sync=2` 等日志条目在各副本处理完成，逐副本检查副本指针、错误、失活超时和取消；`mutations_sync=2` 同样按 mutation 完成状态等待。`waitForOutdatedPartsToBeLoaded` 只负责本副本加载，不是全局证明。
- **计划做法**：一个自造 HTTP endpoint 收“分区 + 发布点”，对端回答“本地可查询集合已达到发布点”，调用方以此覆盖变更、OPTIMIZE、DROP/TRUNCATE/DETACH、轻量删除等所有 `2/3`。
- **问题**：全局完成条件不同：mutation 需检查条目完成/KILL/失败；OPTIMIZE 需检查具体结果或意图；删除需检查范围/记录已提交；HTTP 本地可见只说明对端加载，不证明共享 Keeper 状态已经完成。先发 HTTP 可能因对端本地旧视图而长期等，或错误把“本地看到删除”当全局删除已完成。
- **必须补**：每种命令先在 Keeper 共享状态建立不可变的发布点/完成条件，并 watch KILL、失败和实例变化；全局条件满足后，才按目标副本并发调用本地可见等待。两层都要处理查询取消、关停、在线副本 HTTP 不通、成员变化和失活超时。HTTP endpoint 不能替代共享状态证明。
- **严重度：必须改**。

### M3. 成员变化和失活语义必须定义为每轮快照，不能只复用缓存副本集合

- **官方做法**：RMT 每轮读取 replicas，区分活跃/失活；`replication_wait_for_inactive_replica_timeout` 为 0、不等，负数一直等，正数超时后报 `UNFINISHED`。等待过程中要处理副本删除、会话重启和 watch 事件。
- **计划做法**：目标为全部/活跃副本，失活按 timeout；在线但 HTTP 不通重试，每轮重核成员。
- **必须补**：明确副本在等待开始、HTTP 发出、HTTP 返回三个时点的 generation/身份；副本被删除或重建不能把旧响应算给新实例。`=2` 的失活副本到正 timeout 必须报未完成，不可静默从目标集合删除；`=3` 可排除失活，但要记录目标集合变化。缓存 ReplicaSet 只能给候选，最终版本和 active generation 必须 fresh 读。
- **严重度：必须改**。

### M4. `OPTIMIZE alter_sync=2/3` 必须有具体结果发布点和失败/KILL证明

- **官方做法**：RMT OPTIMIZE 的同步等待围绕具体 merge/queue 结果；不能只等待表的一个通用通知节点。变更失败、意图被接管或结果被 DROP 时，等待应返回错误或重新确定结果。
- **计划做法**：OPTIMIZE 本地提交后直接走第 2 条 HTTP 远端等待，没有说明如何生成目标发布点、如何区分异步分配、多个分片结果和失败。
- **必须补**：`OPTIMIZE` 请求记录本次意图/结果集合和目标分区实例；`alter_sync=1` 等本地结果提交且本地可见，`2/3` 先核共享结果集合全部完成，再等待目标副本各自可见。结果未知、被 KILL、来源实例变化或失败必须有明确错误。
- **严重度：必须改**。

### M5. RESTART REPLICA 和 WAIT LOADING PARTS 不能只复用“启动完成”一个布尔条件

- **官方做法**：RESTART REPLICA 通过官方 `InterpreterSystemQuery::doRestartReplica` 的 detach/attach/restart 生命周期，等表重新激活；`waitForOutdatedPartsToBeLoaded` 有明确的后台加载任务、取消和超时边界。
- **计划做法**：RESTART 可能私有 partialShutdown + activate；WAIT 只等 `getCompleteViewZxid()>0`、无 in-flight、无 incomplete。
- **问题**：`getCompleteViewZxid()>0` 只说明有过一次完整列表，不一定覆盖调用时的新目标；无 in-flight 也不等于本地 active 集合已切换、变更和补丁已可读。RESTART 若绕开官方 detach/attach 还要保证端点、锁、只读和失败重试完全一致。
- **必须补**：WAIT 保存调用时的目标视图/分区集合，等待该目标及其后继完成，并受查询取消、关停和超时控制；RESTART 明确复用官方系统命令入口或证明私有路径等价，失败保持只读、端点和任务不泄漏。
- **严重度：必须改**。

## 二、建议

1. `smt_select_sequential_consistency_before_keeper_fence/after_keeper_get` 应分别包住同步前后关键点，不能只作为日志故障点；测试补断线、旧快照和补丁加载慢。
2. 远端 HTTP 报文不要传模糊 `mzxid`；建议传表/副本、原分区实例、目标 `data_version`/mutation id、删除边界和请求 generation，响应带实际 applied generation 与错误。
3. 对在线但 HTTP 不通使用连接/接收超时和退避；不能把网络失败转换成副本失活。错误持续到查询时限应报 `UNFINISHED` 或原始通信错误。
4. `mutations_sync=2`、`lightweight_deletes_sync=2`、非纯 ALTER `alter_sync=2` 必须复用同一全局完成判定，但各自的 KILL/失败/补丁条件不同，不能只写一个通用 `waitForParts`。
5. 快速统计和普通 SELECT 必须共用一致读目标，不能只在 QueryPlan read 分支处理而遗漏 `totalRows/totalBytes`。
6. `WAIT LOADING PARTS` 应与官方 `waitForOutdatedPartsToBeLoaded` 的 wait/timeout 语义对照，不能把整个表持续更新时的 incomplete 视为永久错误。

## 三、计划末尾 3 个【推断】逐条核查

1. **远端等待接口名与报文：接受为必要私有补足，但当前不能直接定稿。** 官方没有 SMT HTTP 等待协议；必须先定义全局发布点、实例/generation、错误和取消语义，再决定 endpoint 名称。不要把 mzxid 单独作为完成证明。
2. **一致读退避数值与追平口径：退避可推断，mzxid 单独判定不接受。** 50–1000 毫秒和最多 10 轮可沿 RMT/设计作为实现参数，但必须配合分区最大块号、本地 active、mutation/patch snapshot 追平。
3. **RESTART REPLICA 是否 detach+attach：接受作为待核实项，但优先复用官方 `doRestartReplica`。** 如果 SMT 走私有 partialShutdown+reactivate，必须逐项证明和官方 endpoint、is_active、只读、后台任务和失败重试等价；不能只凭测试通过替代生命周期证明。

## 四、官方接续结论

一致读应复用 RMT 的分区最大块号和本地读取边界；副本等待应复用 RMT 的 active/inactive、错误、watch、超时和取消语义；RESTART/WAIT 应优先接官方系统命令和 `waitForOutdatedPartsToBeLoaded` 的生命周期。HTTP 远端等待属于闭源缺口可以自建，但必须放在共享状态全局证明之后。结论：**补完 M1–M5 后再进入代码实现**。
