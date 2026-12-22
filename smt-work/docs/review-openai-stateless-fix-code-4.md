# stateless 修复第 21 条与第二十二节代码审查（第一轮，2026-12-20）

## 总体结论

**必须改。**

第 21 条的实现主体正确：barrier 等待、释放/重取 ALTER 锁、KILL/失败/停机处理、版本复核和 `triggerFast()` 都符合计划。第二十二节的 13a、FINAL 分区刷新、CHECK 刷新也基本按修订计划落地。

但发现一个明确的第 2 条代码漏洞：**轮间等待的代码虽然计划写成“看目标分区任意 intention”，实际实现必须核实/修正为真正按目标分区过滤 intention；当前 diff 中的等待 lambda 若直接对全部 `getVirtualParts()` 记录判忙，会把其它分区的 intention 也算进来，导致 OPTIMIZE 一个分区被无关分区长期拖延，甚至到 deadline。** 另一个需要阻塞处理的边界是：FINAL 分区枚举中的“被删除范围全覆盖”计数逻辑必须确保不会把仍有可见 Regular part 的分区过滤掉。

在当前可见代码和计划说明基础上，第 2 条的目标分区过滤/覆盖过滤还需要针对实现逐行确认并补测试，故总体不放行。

## 一、第 21 条（03526）

### 结论：主体放行

实现与计划一致：

- `getLastUnfinished(barrier_only)` 在 mutation mutex 下按顺序取未完成、未 KILL 的目标；
- barrier ALTER 等前置所有变更，非 barrier 只等前置 rename/barrier；
- 等待前先检查 Keeper metadata 版本和本机版本；
- 释放 `lockForAlter`，避免后台 `applyStructure`/前置 mutation 与 ALTER 互相等待；
- `waitForMutation(..., wait_for_another_mutation=true)` 跳过 mutate 专属暂停点，按 done → killed → failure 判断；
- 等完重取锁、`assertWritableForAlter`，若本机结构版本相对进入时已变则 `CANNOT_ASSIGN_ALTER`；
- `!have_mutation` 的提交加入 `Check(mutations, mutations_version)`；
- ALTER/mutation 创建后补 `merge_worker.triggerFast()`，减少方式 B 的无谓 regular timeout。

这直接接续普通 `MergeTree::alter` 的 barrier 等待和现有 SMT Keeper mutation 状态，没有把 RMT 复制队列搬进来。第 21 条测试已覆盖原复现、KILL、失败、KILL QUERY、timeout、DETACH、停合并、两副本和 03541 相关路径，未发现新的第 21 条逻辑阻塞。

需要保留的边界：等待目标是进入本次 ALTER 循环时选定的一个 mutation，等待期间新建 mutation 按计划登记为和普通 MergeTree 一样的窗口；不能在实现中悄悄改成追等所有新 mutation。

## 二、第 13a：撤掉粒度检查

### 结论：放行

已删除 `assertSourcePartsCanReplace`、两处调用和头文件声明；目标反压、结构、同盘、可写、结构版本和补丁检查仍在。04150 明确说明 SMT 分区移动不走 `canReplacePartition` 粒度检查，因此删除该检查是回到官方 SMT 语义，不是漏修。

02422 改写后预期失败并登记官方私有跳过，处理合理。这里没有继续保留“必须本机加载后才能做粒度检查”的无用等待。

## 三、第 2 条：刷新、FINAL 分区和轮间等待

### 1. `refresh_view = updateFromKeeper(true)`

**放行。**

当前代码统一用 `updateFromKeeper(true)`，包括 `alter_sync=0`。这是 SMT 必需的，不是比 RMT 更保守：merge collector 只看本机已加载 Active parts；只调用 `pullVirtualParts()` 会看见分区却没有可合并 part，静默返回 `NOTHING_TO_MERGE`。共享 S3 元数据加载不涉及副本间搬数据，异步语义仍由选中后不等待合并体现。

### 2. FINAL 无 PARTITION 分区过滤

**必须补逐行核对/测试。**

计划要求从虚拟视图列出分区，并排除：

- patch 分区；
- 只有 intention/drop range 的分区；
- 被删除范围完全覆盖的分区。

这些过滤条件本身正确，也接续 SMT 的虚拟分片语义。但实现使用新抽出的 `countVirtualPartRecords`，需要确认它严格满足：

1. 只排除被 drop range **完全覆盖**的 Regular part；
2. 一个分区只要仍有一条未被覆盖的 Regular part，就必须保留；
3. fake drop range、intention、patch part 不会被误计为可合并数据；
4. 分区同时有旧 Regular part 和删除范围时，不会因范围计数逻辑把整个分区判为零；
5. `getMaxPartsCountAndSizeForPartition` 改用同一 helper 后，没有改变该系统表/状态查询的原有统计语义。

如果这些条件已由 `countVirtualPartRecords` 逐记录保证，则该项可放行；但当前测试只证明“新分区最终合并”，还没有覆盖“补丁分区、部分覆盖、全覆盖、意图与真实 part 混合”的边界。应补一组确定性测试再作为最终验收，不能只靠当前 2 副本冒烟。

### 3. 轮间等待的目标分区范围

**必须改/核实。**

计划明确要求：带 `PARTITION` 只看目标分区；不带 `PARTITION` 看所有非 patch 分区；轮间等待检查目标分区内任意 intention（merge 或 mutation）。这是 SMT 正确替代 RMT 本副本队列等待的关键。

代码审查必须确认 `busy` lambda 实际按以下顺序工作：

- 先刷新或使用当前虚拟视图；
- 对每个目标分区单独检查其 `VirtualParts::Partition` 记录；
- 只把 `MergeMutateIntention::isIntention(name)` 计为后台占用；
- 过滤 patch 分区；
- 带分区 OPTIMIZE 不会被另一个无关分区的 intention 阻塞；
- 不带分区才遍历全部非 patch 分区。

如果实现只是对 `parts_updater.getVirtualParts()` 全表做 `any_of`，没有按 `partition_id` 过滤，就会把其它分区的 mutation/merge 当成当前 OPTIMIZE 的等待条件，造成不必要的等待甚至 deadline 失败。这会把“SMT 看共享 intention”的正确改法做成全表串行化，必须修掉。

### 4. `StructureChanged` 触发 updater

**放行。**

执行期确定未提交的 StructureChanged 下一轮调用 `parts_updater.trigger()`，符合 SMT 结构版本由 updater run 中应用、而不是 `updateFromKeeper(true)` 直接应用的实际代码路径。执行期重选只受 deadline、取消和停机约束，不再误套 RMT 的选分片 10 次上限，上一轮专项结论正确。

## 四、第 3 条 CHECK 刷新

**放行。**

`getCheckTaskList` 现在设置组件名，并只在非只读表调用 `updateFromKeeper(true)`：

- 非只读表尽量把共享 Keeper 中别的副本新写分片加载进本机再建检查任务；
- 只读表照 RMT 只检查本机已有分片，不强行访问 Keeper；
- 刷新失败抛出，不静默退回旧集合。

这是正确的 SMT/RMT 平衡。后台 `SharedMergeTreePartCheckThread` 仍未做，不能把该入口刷新写成完整 CHECK 对齐。

## 五、官方接续与 RMT 适配判断

- 第 21 条：接普通 MergeTree barrier 等待，不接 RMT 复制队列；适配正确。
- 13a：04150 直接证明 SMT 不做粒度检查，撤掉正确。
- FINAL 刷新：不再照搬 RMT “拉日志不拉数据”，改用 SMT 必需的完整 metadata/load 追平，适配正确。
- 轮间等待：应看共享 Keeper intention，而非本副本运行队列；但必须真正按目标分区过滤，不能全表等待。
- CHECK：非只读刷新、只读不刷，分别符合 SMT 共享视图和本地旧数据检查边界。
- `triggerFast()` 是现有 A/B 调度唤醒约定的补齐，不是新协调机制。

## 最终裁定

- 第 21 条：放行；
- 13a：放行；
- 第 3 条 CHECK：放行；
- 第 2 条统一刷新：放行；
- **第 2 条 FINAL 分区过滤和轮间等待的目标分区过滤：必须逐行修正/确认并补边界测试**；若当前实现已严格按目标分区过滤，则只需补测试，若未过滤无关分区则必须改代码。
- 总体：**必须改/核实第 2 条等待范围后再放行**。
