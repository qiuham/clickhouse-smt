# 第 10 步代码审查（一，2026-12-18）

审查范围：`ClickHouse-official` 基于 `29e458732` 的未提交改动；对照第 10 步报告第二至五节及两家计划审查。官方文件只改 `InterpreterSystemQuery.cpp` Cloud 分派。测试：第 2–10 步及 fix1 `112/39/72/57/48/111/79/33/36/11` 全过，`LOGICAL_ERROR=0`。

## 结论：不放行

主干已接上 RMT 一致读、全局完成后远端等待、失活副本语义、OPTIMIZE、RESTART REPLICA 和 WAIT LOADING PARTS。但有 3 项必须改：一致读没有真正把目标视图转成 RMT 的查询块号边界；远端 endpoint 只按表级 view zxid 回复，完全忽略请求中的分区水位；等待变更失败只看本机错误，跨副本失败会被静默等待。

## 必须改

### M1. 一致读只等 applied view zxid，没有设置 `PartitionIdToMaxBlock` 查询边界

**位置**：`SharedMergeTreeConsistency.cpp:40–73`。

当前流程同步 `virtual_parts`、读取表级 `mzxid`、刷新 PartsUpdater，并等待 `applied_view_zxid >= target_view_zxid`。但 RMT 的 `select_sequential_consistency` 关键不是等待一个通知序号，而是用 Keeper 读到的分区最大块号设置 `PartitionIdToMaxBlock`，让本次读取只看 `<= N` 的本地分片。

当前代码没有把目标分区的块号边界放入 query context。一个分片在目标 view 之后已提交但本地先完成加载，或本地旧/新集合混合时，读取器仍按普通 active 集合读取，可能读入目标之后的行，破坏一致读的边界语义。快速计数同样只遍历 active parts，没有块号过滤。

必须照官方 `StorageReplicatedMergeTree::readLocalSequentialConsistencyImpl`：同步后读取每个受影响原分区的目标 block number/视图，设置 `context->setPartitionIdToMaxBlock`，再刷新本地集合和重新取得快照。补丁、变更和新分区要使用同一目标视图，不可只比较 mzxid。

### M2. 远端等待 endpoint 忽略每个分区的 `parts_mzxid`

**位置**：`SharedMergeTreeInterserverEndpoints.cpp:311–350`。

请求序列化了 `partitions` 和每个 `question.parts_mzxid`，但服务端 `processQuery()` 只读取 `view_zxid` 后解析并丢弃 questions，随后只调用 `waitForAppliedViewZxid(target_view_zxid, 2500)`。因此对端即使还没有完成某个受影响分区的 `parts/<p>` 切换，只要表级 applied view zxid 达标，就会回复 READY。

这直接违反计划中“所有受影响分区达到目标或删除边界已生效”的协议。DROP/DETACH/UPDATE/OPTIMIZE 的全局证明点可能不同，表级 zxid不能替代分区水位。必须在服务端保存并检查每个请求分区目标：分区实例未变时 `parts/<p>`/本地可见水位达到目标；分区已消失时确认删除边界已应用；实例重建则不能把旧实例 READY 当新实例 READY。请求 count 也应有上限和协议错误处理。

### M3. 变更等待没有跨副本失败传播

**位置**：`SharedMergeTreeMutations.cpp:619–680` 及远端等待调用。

当前 `waitForMutation()` 先等待本机 `is_done/latest_fail_reason`，本机成功后才调用远端可见等待。其它副本执行同一 mutation 失败时，失败信息只在该副本内存，发起副本既看不到，也没有远端 mutation 状态/错误接口；若失败副本仍 active 或永远没有达到 view，调用方只能一直等待到查询超时，不能按官方 RMT 的失败语义及时返回有效错误。

计划裁定允许“执行失败就地报错”，但必须落实等待边界：要么把失败状态放入可读共享状态，要么远端等待 endpoint 返回目标副本的 mutation 失败/KILL 状态。至少要让远端等待区分 `READY`、`KILLED`、`FAILED`、`WAITING`；失败或 KILL 立即映射 `UNFINISHED`，而不是只回 READY/WAITING。若官方痕迹不足，需明确记录这是当前降级语义及其查询超时边界，不能声称全局等待已完成。

## 建议

1. `waitForReplicasToSeeParts()` 对在线副本逐个串行 HTTP 请求；可在一轮并发发送，避免副本数放大等待时间。保留在线但 HTTP 不通不当失活的语义。
2. `WAIT LOADING PARTS` 只检查 `parts_loaded_once`、`applied_view_zxid` 和 fetches 为空；应保存调用时目标 view，避免持续变化期间返回一个更早的完整 view。
3. RESTART REPLICA 的 `partialShutdown()` 后只等待非只读和 applied view，建议也核 session generation/完整启动事件，避免旧会话状态满足条件。
4. 未覆盖的 `=2` 失活 0/>0、只读、故障点和空表 MODIFY COLUMN 是重要测试缺口。现有 11 项通过不能覆盖这些边界。

## 官方接续结论

RMT 的同步读边界、inactive timeout、取消/关停、`waitForOutdatedPartsToBeLoaded` 生命周期和 `doRestartReplica` 的挂接方向正确；HTTP 等待属于私有补足，但当前实现没有消费分区水位，也未传播远端 mutation 失败，仍需修正。结论：**不放行**。