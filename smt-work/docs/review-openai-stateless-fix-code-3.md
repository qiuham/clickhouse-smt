# stateless 修复第 2、3 批代码审查（二，2026-12-20）

## 结论

**放行。**

第 1 轮唯一阻塞项已经处理：`alter_sync = 0` 的 OPTIMIZE 现在照 RMT 在选合并前刷新虚拟分片，且不加载数据分片；同步 OPTIMIZE 仍用完整 `updateFromKeeper(true)`。第 19 条登记增加分区实例核对，S1–S4 的取舍也符合“照官方、不比官方保守”的原则。

本轮没有新的必须改项。

## 一、第 2 条：`alter_sync = 0` 刷新

**放行。**

当前实现将刷新分成两种：

- `alter_sync != 0`：`updateFromKeeper(true)`，刷新并加载将要等待的分片；
- `alter_sync == 0`：`pullVirtualParts()`，只刷新第一阶段虚拟分片视图，不等待本地加载。

这正好补上第 1 轮指出的缺口，也接续 RMT 的实际层次：RMT 在构造 merge predicate 前拉日志/刷新队列，`alter_sync` 只影响提交后是否等待日志项处理，不决定是否先刷新选择视图。当前没有把异步 OPTIMIZE 错误地解释成“可以永远使用旧视图”。

保留 FINAL 按 `lock_acquire_timeout` 的时间上限而不是硬改成 10 次，也可以接受：RMT 的 retry 上限是 10，但 FINAL 在持续合并时若只等待 10 × 200ms 会比当前语义更保守。实现说明已明确这是有意偏离，并且每轮重新选择、重新领意图、检查 shutdown/query timeout；没有发现新的逻辑漏洞。

测试上新旧二进制都通过 20 次，不能单独证明刷新生效，但代码路径和 RMT 对照已经足够；后续可用延迟虚拟分片的确定性故障点补一次差异测试，不构成阻塞。

## 二、第 19 条：`parts_in_progress_names` 分区实例

**放行。**

登记从任务/源分片/源数据版本/目标 mutation 版本扩展到 `mutation_partition_instance`，`getStatus` 只有在分区实例一致时才把源分片计入 `parts_in_progress_names`。这和 `parts_to_do` 使用 `entry.partition_instances` 的边界一致，避免 FORGET/空分区重建后把旧实例的任务显示到新实例上。

S1 不核补丁分片版本是正确的取舍：公开 RMT 的 `MergeFromLogEntryTask` 对补丁分片没有这条额外版本检查，SMT 不应自造比官方更保守的拒绝规则。补丁专项仍可另审，但不应把该建议硬塞进本批。

结果未知和双副本接管在本轮仍未确定性构造，属于测试债；代码的任务编号、mutex、作用域清理和实例过滤合同没有新问题。

## 三、S2–S4

### S2：truncate 扫描分区子节点遇 ZNONODE

**放行。**

`tryGetChildren(parts/<partition>)` 遇到 `ZNONODE` 记为 `parts_changing`，本轮不推进 ALTER 截断，和记录/意图读到 ZNONODE 的处理一致。它只会延后清理，不会因路径暂时消失而提前删除 ALTER 记录。该处理继续依赖下一轮重扫，符合安全方向。

### S3：`~SharedMergeTreeSink` 组件名

**放行。**

析构中的 `undoTransaction()` 会访问 Keeper 盘，补组件名与 `SharedMergeTreeSinkPatch` 和官方析构路径一致；没有扩大组件追踪机制。

### S4：`restartReplica` 检查 `shutdown_prepared_called`

**放行。**

`flushAndPrepareForShutdown()` 先停止重启线程、后设置 `shutdown_called`，只查后者会漏停机窗口。当前同时检查 `shutdown_called || shutdown_prepared_called`，与第 8 条等待路径一致，能避免停机时再发起/等待一次无意义的 restart。

## 四、官方接续与偏离判断

- `alter_sync = 0` 使用 `pullVirtualParts()`、同步路径使用 `updateFromKeeper(true)`，接续 RMT“先拉日志再选、是否等待另由 alter_sync 决定”的分层；不是自造异步特例。
- FINAL 保留时间上限而非固定十次，是有意保留的 SMT/RMT 行为边界；RMT 有十次 retry 的对照已记录，当前实现仍逐轮检查取消、停机和总 deadline。
- 分区实例登记接续 SMT 自身已有 `partition_instances` 保护和 `parts_to_do` 语义；没有引入新的兼容格式。
- S1 不做补丁版本检查是正确的减法，避免偏离官方公开 RMT 行为。
- S2–S4 均为已有 Keeper/C++ 生命周期合同的补齐，不是新的后台协议。

## 五、测试与剩余边界

- 第 2、3 批计划测试和 step8/9/10/12/13 回归均通过；01443 曾偶发一次因十次重选用尽而 `ABORTED`，RMT 自身也有 `max_retries = 10`，保留该上限合理，不应为消除偶发而无界重试。
- 01443 的偶发失败仍应在最终报告中如实记录，不宣称同步 OPTIMIZE 在高并发 TRUNCATE 下必然成功。
- 第 19 条结果未知、跨副本接管的专项测试仍建议补；这是验收债，不构成当前代码阻塞。
- `alter_sync = 0` 的新测试无法仅靠随机时序区分新旧二进制，但实现路径已核对，不能据此判定修复无效。

## 最终裁定

**放行。**

第 1 轮指出的 `alter_sync = 0` 刷新缺口已按 RMT 补上；第 19 条分区实例已接入；S1 不做、S2/S3/S4 的处理均符合官方接续和项目“不比官方保守”的要求。本轮没有新的必须改项。
