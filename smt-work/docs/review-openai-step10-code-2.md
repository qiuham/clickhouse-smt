# 第 10 步代码审查（二，2026-12-18）

审查范围：仅核对第 1 轮外审后的增量；对照第六节、openai 第 1 轮报告和 agy 第 1 轮报告。测试：第 2–10 步及 fix1 `112/39/72/57/48/111/79/33/36/12` 全过，`LOGICAL_ERROR=0`。

## 结论：不放行

第 1 轮的 M1、M2 以及大部分生命周期和 OPTIMIZE 问题已修复。当前仍有 1 项必须改，另有 2 项重要建议：`mutations_sync=2/3` 的跨副本失败仍只有本机错误可见，远端协议只能回答 READY/WAITING，无法及时传播其它副本失败；一致读边界虽然已设置 `PartitionIdToMaxBlock`，但快速统计和边界来源仍需进一步核对。

## 必须改

### M1. 变更等待的降级语义不能宣称覆盖全局失败

**位置**：`SharedMergeTreeMutations.cpp:630–678`、`SharedMergeTreeConsistency.cpp:167–250`。

当前 `waitForMutation()` 对本机 KILL/失败会报 `UNFINISHED`，本机完成后调用远端可见等待；但 `SharedMergeTreeWaitForPartsEndpoint` 只返回 `READY/WAITING`，不携带目标副本的 mutation 失败或 KILL。若另一副本执行同一变更失败但仍 active，发起方只能持续轮询到查询超时，不能及时返回有效错误。

报告已经如实把跨副本失败传播标为【推断】降级语义，这个理由可以接受为当前阶段裁定，但必须在代码/用户语义上明确：`mutations_sync=2/3` 当前只保证共享状态完成和目标副本可见，不保证远端执行错误及时传播；远端失败只能以等待超时/`UNFINISHED` 返回，不能对外描述为完整复刻 RMT 的失败语义。若本步要求“全局完成证明”，则必须扩展 endpoint 返回 `FAILED/KILLED` 及错误信息，不能保持现状。

建议本步至少保留明确日志和错误码，区分通信超时、失活超时与远端执行失败；否则这是语义错误而非单纯测试缺口。

## 已修复项核验

1. **一致读 M1：通过主体。** 已使用 Keeper 目标分区最大块号设置 `PartitionIdToMaxBlock`，重取 snapshot 后传给读取器；故障点改为 `pauseFailPoint`，补了结构应用和至少一次重试，并行副本使用刷新后的 snapshot。`totalBytesUncompressed` 也走同步。
2. **远端等待 M2/M3：通过主体。** endpoint 逐分区检查 `parts_mzxid`、分区消失边界和 `parts_loaded_once`；客户端记录 `(name, host_mzxid)`，处理成员代、退避、取消和关停唤醒。在线 HTTP 不通不当作失活。
3. **分区命令和 OPTIMIZE：通过。** 分区命令不再吞远端异常，本地 ATTACH 不再错误按跨表命令处理；OPTIMIZE 无分区/非 FINAL 路径也进入远端等待，FINAL 同步前刷新本地视图。
4. **RESTART/WAIT：通过主体。** RESTART 使用新 generation，等待重新激活且非只读；WAIT 传 Context 检查取消，去掉持续 `getFetches().empty()` 限制。

## 建议和未覆盖边界

1. 一致读的块号边界只读取普通原分区，补丁/删除边界依赖同一 view；建议补一条后写行和补丁混合时的快速统计回归。
2. 补齐 `=2` 失活 0/>0、只读、一致读两个故障点、空表 `MODIFY COLUMN`。现有 12 项不能覆盖这些语义。

## 官方对齐结论

RMT 的分区最大块号、snapshot 重取、失活超时、取消/关停、OPTIMIZE 路径、RESTART 私有 Cloud 分派和 WAIT 生命周期均已接续；HTTP 等待接口属于私有补足。跨副本 mutation 失败传播仍是明确降级语义，需在进入后续阶段前固定合同或补协议。结论：**不放行**。