# RMT 契合度专项审查（二，修订复审，2026-12-20）

## 结论

**放行。**

第 22 节按 agy M1–M3 的修订解决了三个真实问题：

- FINAL 无 PARTITION 的刷新统一改为 `updateFromKeeper(true)`，不再在 `alter_sync=0` 时只刷虚拟视图却不加载分片；
- 轮间等待改看目标分区任意 intention，覆盖别的副本正在执行的 mutation/merge；
- CHECK 只在非只读表刷新，避免只读表 CHECK 因无必要 Keeper 访问变成失败。

本轮没有新的必须改项。

## 一、M1：FINAL 刷新必须加载分片

**放行。**

这是必要修正，不是保守化：

- SMT 的 merge collector 最终只从本机 Active parts 收集可合并分片；
- `pullVirtualParts()` 只刷新虚拟视图，不把别的副本新分区对应的 part metadata 加入本机 Active 集合；
- 原实现会把该分区看成 `NOTHING_TO_MERGE` 并返回成功，属于静默漏合并；
- `updateFromKeeper(true)` 复用 SMT 已有的追平/加载路径，且共享 S3 只读加载元数据，不涉及副本间拉取。

因此推翻“`alter_sync=0` 使用 `pullVirtualParts()`”是正确的。这里不能照 RMT 的 pull-log / 不加载队列语义，因为 SMT 选合并的输入是本机已加载的共享 part 集合，不是 RMT 的本地复制队列条目。

### 分区过滤

计划新增的过滤也合理：

- 排除 patch 分区；
- 排除只有 intention/drop range 的分区；
- 排除被同分区删除范围完全覆盖的分区；
- 复用现有 `getMaxPartsCountAndSizeForPartition` 的逻辑，不复制第二套覆盖判断。

实现时要保持“只排除完全无可合并 Regular parts 的分区”，不能把有一部分仍活跃分片的分区整体过滤掉。

## 二、M2：轮间等待看任意 intention

**放行。**

SMT 的 Keeper intention 不只表示 merge；另一个副本正在执行 mutation 时，也会让相应分片处于后台操作状态，当前副本不应在意图未收尾时把同一目标分区当成可安全重选/完成。

因此等待目标分区中任意 intention，比上一版只看 merge intention 更符合 SMT 的共享状态。它不需要解析意图内容：

- merge/mutation 都是后台操作；
- 目标分区没有 intention 后才允许下一轮选择；
- 本副本刚领取但虚拟视图尚未刷新时，保留本地 `getClaimedAndRunningMerges()` 作为补充；
- 仍受 `receive_timeout / 10`、总 deadline、取消、shutdown 限制，不变成无界等待。

这不是把 RMT 的队列等待硬搬过来，而是利用 SMT 已有 `partIsAssignedToBackgroundOperation`/虚拟分片状态，适配共享 Keeper intention。

## 三、M3：CHECK 只在非只读表刷新

**放行。**

RMT `getCheckTaskList` 本身不访问 Keeper，readonly 表仍可检查本地持有分片。SMT 如果无条件 `updateFromKeeper(true)`，只读表可能因为不能访问/刷新 Keeper 而让原本可执行的本地 CHECK 失败。

因此：

- 非只读表先 `updateFromKeeper(true)`，尽量纳入共享树中新分片；
- 只读表照 RMT 只检查本地已有分片；
- 非只读刷新失败按 Keeper 错误抛出，不静默退回旧本地集合；
- 刷新后按分片名仍找不到才报 `NO_SUCH_DATA_PART`。

这在“共享 Keeper 状态优先”与“只读副本仍能检查本地数据”之间取了正确边界，没有自造只读表专用检查协议。

## 四、三方面复核

### 逻辑漏洞/边界

没有发现新的确定性漏洞。实现时保留以下验收点即可：

1. `updateFromKeeper(true)` 失败不能变成空分区集合并报 OPTIMIZE 成功；
2. FINAL 分区过滤不能误排有 Regular active parts 的分区；
3. 任意 intention 等待不能把已失效/已接管但未清理的陈旧记录永久算作活跃，刷新后应按现有意图/实例收尾逻辑处理；
4. 只读 CHECK 不刷新意味着它仍可能漏掉别的副本刚发布的分片，这是计划原本的已知边界，不能把只读 CHECK 结果写成共享 Keeper 全集检查。

### 官方痕迹

- M1 由实际 SMT collector 的本机 Active parts 行为核实；使用 `updateFromKeeper(true)` 是接续 SMT 现成路径，不是 RMT API 的机械移植。
- M2 使用 SMT 现有 intention/虚拟分片后台操作判断，比只解析 merge intention 更贴合 Keeper 协议。
- M3 参考 RMT 的只读 CHECK 不碰 Keeper 行为，避免对 SMT 只读表增加不必要的 Keeper 依赖。
- 补丁/删除范围过滤复用现有 SMT 计数逻辑，未另造过滤器。

### 是否把 RMT 做法搬歪

没有。相反，本次修订正是把此前过于照搬 RMT 的两处改回 SMT 自身逻辑：

- RMT 的 pull-log 不加载，与 SMT 的“选择器只看本机已加载 part”不等价，故 M1 改为完整追平/加载；
- RMT 只读 CHECK 不碰 Keeper，SMT 只读表保持该语义，故 M3 不强制刷新；
- RMT 每副本自己的队列等待不适用于 SMT，M2 继续看共享 Keeper 任意 intention。

## 最终裁定

**放行。**

M1–M3 修订均成立，未发现新的必须改项。