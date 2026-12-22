# stateless 修复第 2 条边界与第 21 条等待代码审查（二，2026-12-20）

## 结论

**放行。**

第 4 轮指出的第 2 条边界已经补齐并通过针对性测试：patch 分区、删除范围全覆盖/部分覆盖、意图与真实分片混合、带 PARTITION 不被其它分区意图拖住、不带 PARTITION 等任一非 patch 分区意图，均有验证。

第 21 条按 agy M1 改为 `wait_cutoff` 后，解决了 SMT 分区独立完成时“只等最后一个变更会漏掉更早分区变更”的问题；复测中两个分区的慢变更都完成后才写结构，结果正确。

本轮没有新的必须改项。

## 一、第 2 条边界测试

### FINAL 分区枚举

**放行。**

当前实现：

- `refresh_view` 统一调用 `updateFromKeeper(true)`；
- 从虚拟视图列分区；
- 排除 patch 分区；
- 通过 `countVirtualPartRecords` 排除纯意图/删除范围/完全覆盖分区；
- 保留仍有未覆盖 Regular part 的分区；
- `getMaxPartsCountAndSizeForPartition` 复用同一 helper，避免两套统计语义。

边界测试已覆盖：

- patch 分区不参与 FINAL，但普通 part 正常合并；
- 删除范围全覆盖分区被排除；
- 同一分区新写入未被覆盖的 part 后重新进入枚举；
- intention 与真实 part 混合时仍能枚举并等待；
- 不带 PARTITION 时分区筛选和计数符合预期。

这些测试直接命中了第 4 轮担心的“部分覆盖时误删整个分区”的风险，当前没有新逻辑问题。

### 轮间等待目标分区过滤

**放行。**

测试确认：

- 带 PARTITION 的 OPTIMIZE 只等待目标分区的意图；
- 其它分区在别的副本上有长变更时，不拖住目标分区；
- 不带 PARTITION 时，会等待任一非 patch 分区的意图；
- 意图结束后再重选，最终行为正确。

这符合 SMT 共享 Keeper intention 的语义，也没有把 RMT 的本副本队列机械搬过来。

## 二、本副本 `getClaimedAndRunningMerges()` 不按分区过滤

**放行当前定论。**

计划/实现保留本副本 `getClaimedAndRunningMerges() > 0` 作为轮间等待条件，不按分区过滤。这个选择有两个合理依据：

1. 它是本副本已经真实领到、正在运行的 merge，不能只依赖虚拟视图是否已经刷新；
2. RMT `waitForProcessingQueue` 也等待本副本整条处理队列，而不是只等待目标分区。

代价是：本副本在其它分区跑一个长 merge 时，带 PARTITION 的 OPTIMIZE 仍可能每轮额外等待 `receive_timeout / 10`。这是已知性能/等待偏差，不是错误结果或数据安全问题；当前用户已明确接受该定论，不要求再造按分区任务登记机制。

如果后续发现这导致实际超时，再单独设计按分区的本地运行任务集合；当前不应为了消除这点等待而引入第二套任务索引。

## 三、第 21 条：`wait_cutoff` 修订

**放行。**

原先只等待第一次选出的一个 mutation，在 SMT 分区独立推进下不安全：p1 的较新 mutation 先完成，不代表 p0 的较老 mutation 已完成。当前改法：

- 首次看到未完成变更时记住 cutoff；
- 后续每轮只等待名字不大于 cutoff 的变更；
- 逐个等待直到 cutoff 范围内没有未完成变更；
- 等待期间新建、名字大于 cutoff 的变更不纳入本次等待，保持与普通 MergeTree 的已知窗口一致；
- 仍保留释放 ALTER 锁、重取锁、版本核对、KILL/失败/shutdown 语义。

两个分区一慢一快的测试证明 RENAME 等到旧分区变更完成后才写结构，两个分区数据都正确；KILL 最后一个 mutation 后仍等待更早 mutation 完成，符合 cutoff 语义。

这不是把全表变更重新强制串行化，而是只等进入本次 barrier 判断时已经存在且不晚于 cutoff 的那组 mutation，适配 SMT 的按分区独立完成。

## 四、官方接续与三方面判断

- `wait_cutoff` 的基本等待/锁/中断语义接普通 MergeTree，但截止点改法是 SMT 分区独立完成所必需的适配；没有照搬错误的单 mutation 假设。
- FINAL 分区枚举使用 SMT 虚拟视图、patch/drop range 过滤和共享 S3 元数据加载，不是 RMT 队列复制。
- 轮间等待使用共享 intention；本副本运行任务保留整队列等待，是按 RMT waitForProcessingQueue 的明确用户定论，不属于未授权自造。
- CHECK、13a 等先前结论未被本轮改动破坏。

## 五、剩余测试债

- `StructureChanged` 触发 updater 的专门复现仍未稳定构造，当前由代码审查保证；不构成本轮阻塞。
- 01443 计划要求 20 次，实际 13 次；4 次失败均为 S3 环境 404，0 次 `ABORTED`。应如实记录，不影响当前代码放行，但最终完整门禁仍应按计划补足次数。
- step13 回归在本次修改前后通过；第 21 条和第二十二节核心专项通过。

## 最终裁定

**放行。**

第 2 条边界测试已覆盖第 4 轮要求；本副本整队列等待是已确认并接受的 RMT 对照定论；第 21 条 `wait_cutoff` 修订解决了 SMT 分区独立完成下的真实等待漏洞。本轮没有新的必须改项。
