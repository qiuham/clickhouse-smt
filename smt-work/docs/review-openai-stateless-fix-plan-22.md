# RMT 契合度专项审查（二，2026-12-20）

## 总体结论

**放行。**

第 22 节已经采纳 agy 对第 13a、2、14 的关键修正，并且没有把 RMT 的复制日志/队列机制硬搬到 SMT：

- 第 13a 依据官方 04150 注释撤掉粒度检查；
- 第 2 条轮间等待改看共享 Keeper 虚拟视图中的目标分区合并意图，FINAL 按虚拟视图列分区；
- 第 14 条区分 RMT 的“选分片/写日志项”重试与 SMT 的“意图已执行但提交期被接管/覆盖”，执行期重选改用时间、取消、停机边界，并在结构版本原因下触发 updater；
- 第 21 条补方式 B `MergeWorker::triggerFast()`；
- 第 3 条先用现有 `updateFromKeeper(true)` 追平本机再 CHECK；
- 第 19 条跨副本 `parts_in_progress_names` 明确登记后续，不自造官方没有的跨副本显示规则。

本轮没有新的必须改项。下面列出的都是实现验收边界，不改变“放行”结论。

## 一、第 13a：撤掉 `canReplacePartition` 粒度检查

**合适。**

这是本轮最明确的官方 SMT 证据：04150 的测试注释直接写明，Cloud/private CI 中 ReplicatedMergeTree 被 SharedMergeTree 替换后，分区移动代码不走 `canReplacePartition` 粒度检查，因此原测试的 `BAD_ARGUMENTS` 断言不适用于 SMT。基线 `isSMTReadonlySetting` 对 `index_granularity` 的说明也支持 SharedMergeTree 允许各分片使用自己的粒度。

因此此前 `assertSourcePartsCanReplace` 同时做的两件事中：

- `canReplacePartition` 的粒度检查必须删，保留它会比官方 SMT 更保守；
- “必须本机加载，缺失就强刷并 ABORT”只是为了拿对象做这项检查，粒度检查删掉后也应一起删，不能留下没有用途的本机加载门槛。

目标表结构检查、共享盘检查、可写检查、版本/补丁/目标反压等其他已有检查不属于这项粒度检查，保留正确。

02422 改写成 SMT 后预期不再报 `BAD_ARGUMENTS`，依据 04150 登记为官方私有跳过是合理的；应在最终报告中标“依据测试注释的推断”，不要称公开测试明确列出私有跳过名单。

## 二、第 2 条：OPTIMIZE 轮间等待与 FINAL 分区枚举

**合适，且比原先只看本机运行任务更符合 SMT。**

### 1. 轮间等待看共享虚拟视图的合并意图

原实现只看 `getClaimedAndRunningMerges()`，这在 RMT 中合理，因为每个副本自己执行自己的复制队列；在 SMT 中不够：任意副本都可以通过 Keeper intention 认领目标分区的合并，本副本计数为零并不代表全局没有正在进行的合并。

改为读取 `parts_updater.getVirtualParts()`，按目标分区查找合并 intention，同时保留本副本本地正在执行的任务，符合 SMT 的 Keeper-intention 逻辑。等待条件不应看别的副本的本地进程，而应看共享虚拟视图中的意图记录；这不是自造“全局任务表”，而是复用 SMT 已有的虚拟分片状态。

实现验收时要保持：

- 只把合并 intention 算入等待，不把 mutation intention、drop range 或已完成/过期意图误算为合并；
- 意图被接管、删除或结果已发布后，下一轮刷新能退出；
- 目标分区有限定时只看该分区；不带 PARTITION 时看所有候选分区；
- Keeper 读失败不能被当作“没有合并”，应沿 OPTIMIZE 原有错误路径处理。

### 2. FINAL 不带 PARTITION 按虚拟视图列分区

**合适。**

原实现从本机 Active parts 列分区，在 `alter_sync=0` 下又只刷新虚拟视图、不加载数据，因此别的副本刚建的新分区可能不在本机 Active 集合里。使用 refreshed virtual parts 的真实分片记录列分区，符合 SMT 的“共享 Keeper 视图先于本地加载集合”的逻辑。

应过滤：只有真实 part 记录的分区进入 FINAL；纯 intention、删除范围、空分区记录不能变成可合并分区。计划已写明这一点。

官方 `SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus` 事件只能证明官方有“为合并/状态刷新虚拟视图”的路径，具体用法仍属推断；以现有 `pullVirtualParts`/`getVirtualParts` 实现，不另造新的分区索引，合适。

## 三、第 14 条：执行期重选不再受 10 次限制

**合适，接受对上一轮意见的推翻。**

上一轮保留 10 次，是按 RMT `max_retries=10` 的表面规则判断；第 22 节进一步读了 RMT 代码后，区分出了两类重试：

1. 选分片失败、日志项尚未成功写入时的 retry，受 RMT 10 次上限；
2. 日志项已经写入后的执行/等待，不由这 10 次限制，最终受查询/超时合同约束。

SMT 同步 OPTIMIZE 在查询线程中直接执行任务，意图已经被领取后，可能在执行期被 TRUNCATE 收走、被另一副本接管、或因结构版本较新而放回。把这类执行期确定未提交重选也限制为 10 次，确实不是 RMT 10 次 retry 的等价物；在持续写入/TRUNCATE 下会把内部竞争暴露成 `ABORTED`。改为只受 `lock_acquire_timeout`、查询取消、停机和 partial shutdown 约束，更贴近 RMT“日志项写成后的等待”合同，也没有变成无界等待。

`StructureChanged` 时触发 `parts_updater.trigger()` 也符合 SMT：`updateFromKeeper(true)` 只追虚拟分片/加载，结构应用是在 updater run 中调用 `mutations.applyStructure`；不触发后台更新时，下一轮会继续撞同一个旧结构。该触发不等于直接在查询线程执行 `applyStructure`，没有重新引入第 8 条的嵌套锁环。

实现验收：

- 仍只对 `NotCommittedReason != None` 的确定未提交路径重选；结果未知绝不能进入这个无限（但有 deadline）循环；
- 选分片失败仍保留非 FINAL 10 次、FINAL 时间上限的 RMT 区分；
- 每轮释放旧 intention/锁/临时对象，使用新来源和新 intention；
- `shutdown_prepared_called`、partial shutdown、query timeout 都能终止等待；
- `last_abort` 只用于诊断，不能把连续内部竞争吞成成功。

## 四、第 21 条：方式 B `triggerFast`

**合适。**

SMT 有方式 A 的本地选择和方式 B 的协调 `MergeWorker`。ALTER/mutation 建立后只触发 `merge_selecting_task`，方式 B 只能等 regular timeout，说明两种调度路径没有都被唤醒。现有 `onActionLockRemove` 和合并完成路径已经同时触发 A/B，新增的两个 `triggerFast()` 是同一约定的补齐，不是自造协调协议。

它只保证本副本的 worker 尽快向协调者请求；若协调者在别的副本，仍需等该副本的 Keeper 视图刷新，这是正确边界，不应再在这里加跨副本 RPC 或强制等待。

## 五、第 3 条：CHECK 前同步刷新

**合适，范围应保持现有登记。**

SMT 的 CHECK 如果直接从本机可见分片收集任务，会漏掉共享 Keeper 中刚由别的副本发布、但本机尚未追平的分片。入口先 `updateFromKeeper(true)`，使用已有同步 OPTIMIZE/显式同步的追平路径，是最小且自然的 SMT 改法；不需要另造“直接按 Keeper parts 检查但绕过本地加载”的 CHECK 实现。

这也意味着 CHECK 期间可能加载新分片，和当前登记的同步追平不受 `SYSTEM STOP FETCHES` 影响保持一致。后台 `SharedMergeTreePartCheckThread`、自动修复和完全以 Keeper 集合为准的检查仍是后续线，不能因为入口刷新就宣称完整 CHECK 能力完成。

若 `updateFromKeeper(true)` 失败，应报错而不是把刷新失败当作空检查集；按分片名检查刷新后仍不存在才报 `NO_SUCH_DATA_PART`。

## 六、第 19 条：跨副本 `parts_in_progress_names`

**登记后续是正确的。**

当前登记表只记录本副本真正开始执行的 mutation。用虚拟意图推导全局 in-progress 会遇到：意图已领取但领取副本下线、接管尚未发生、意图比本机视图新、同一意图被重试等语义，没有公开 SMT 证据规定这些状态在 `system.mutations.parts_in_progress_names` 中如何显示。

03716 带 `no-shared-merge-tree`，官方没有跨副本 SMT 显示契约；不自造全局推导规则符合“不比官方复杂”。应在最终偏离表保留“SMT 该列只显示本副本执行中的分片，跨副本为空”的登记，不把本轮单副本通过写成全局观测已对齐。

## 七、RMT 契合度总表

| 条目 | 结论 | SMT 适配是否成立 |
|---|---|---|
| 13a 粒度检查 | 合适 | 04150 直接证明 SMT 不走该检查，撤掉正确 |
| 2 轮间等待 | 合适 | 看 Keeper 虚拟意图，不看本副本队列，符合共享意图 |
| 2 FINAL 分区枚举 | 合适 | 看虚拟视图真实 parts，不看本机 Active 缓存 |
| 14 执行期重选 | 合适 | 区分 RMT 选分片 retry 与已写日志项后的等待，deadline 替代次数 |
| 21 triggerFast | 合适 | 补齐 SMT A/B 调度唤醒，不造跨副本 RPC |
| 3 CHECK 刷新 | 合适 | 先追平共享视图，复用现有加载路径 |
| 19 跨副本登记 | 合适登记后续 | 无官方契约，不自造全局意图推导 |

## 最终裁定

**放行。**

第 22 节已经把上一轮专项指出的三个“照 RMT 做歪”问题改回 SMT 自身逻辑：粒度检查撤掉、OPTIMIZE 看共享意图/虚拟视图、执行期重选改用 deadline 而不是误套 10 次选分片上限。第 21 条方式 B 唤醒和第 3 条 CHECK 刷新也符合现有 SMT 结构。没有新的必须改项。