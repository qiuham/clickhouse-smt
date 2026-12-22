# Stateless 修复中的 RMT/MergeTree 复用适配审查（2026-12-20）

## 总体结论

本轮不是普通代码放行审查，而是专门检查“照 RMT/普通 MergeTree 复用，是否把 SMT 逻辑做歪”。结论如下：

- **合适**：第 2、5、7、9、11、12、14、15、16、17、18、19、21 条的主要复用方向；第 8 条的“来源版本新则推迟”部分。
- **存疑**：第 13a 的“取本地分片对象再做 `canReplacePartition`”、第 21 条把普通 MergeTree 的 barrier 等待搬到 SMT 异步结构应用上；两者目前有合理适配，但需要保持计划里写的重试/版本边界，不能把本地视图当共享真值。
- **没有发现新的明确‘做歪了’必须改项。** 现有报告中已登记的偏离（INSERT 仍等本副本结构、后台 CHECK 线程未做、同步 STOP FETCHES 等）不能被本轮重新包装成官方对齐。

## 逐条判断

### 第 2 条：OPTIMIZE 刷新视图、重试

**合适。**

RMT 的 `pullLogsToQueue` 不是 SMT 的复制日志队列，但本次复用的不是“拉复制日志”，而是“在 merge predicate 前刷新可见候选”。SMT 的对应物是 `pullVirtualParts()`/`updateFromKeeper(true)`：前者刷新 Keeper 虚拟分片视图，后者连同按需加载一起做。当前 `alter_sync=0` 使用 `pullVirtualParts()`、同步路径使用 `updateFromKeeper(true)`，比直接照搬 RMT 的 queue API 更符合 SMT 的结构。

10 次重试和等待本副本正在运行的合并，是对 RMT `OPTIMIZE` 重试合同的适配，不是复制队列。必须继续只重试视图未更新/本次任务确定未提交的情形，不能把 Keeper 错误或结果未知吞掉。

### 第 5 条：混合 ALTER 保留 comment/settings

**合适。**

RMT 这段代码的原因是 comment/settings 不进入复制的结构 metadata；SMT 同样把结构放 `<table>/metadata`/`columns`，本地 comment/settings 仍属于本地建表元数据。代码审查结果也已证明结构 watch 生效不会覆盖本地 comment/settings，且两副本的非复制行为与 RMT 一致。

没有照搬 `ScopedJemallocThreadArena` 是合理的：它是 RMT 本地内存 arena 管理，不是 SMT 结构语义；SMT 其它 metadata 更新路径也没有使用它。不要为了“逐字照搬”引入无行为依据的 arena 变化。

### 第 7 条：RESTART REPLICA 不等激活

**合适。**

RMT 返回的是“一次重启/启动尝试完成”，不是“副本已经激活”；SMT 也应该保持只读并交给后台 restarting thread。SMT 没有 RMT 的复制队列重建，但它本来是 Keeper 虚拟视图/后台更新器，不能为了模仿 RMT 的 detach/attach 机制而再造一套。

当前补 `shutdown_prepared_called` 也符合 SMT 的停机顺序：后台线程先停、`shutdown_called` 后置。没有引入额外等待。

### 第 9 条：主动 RESTART 的日志级别

**合适。**

这是 RMT 行为差异的观测层适配，不是改变只读/激活语义。主动用户重启不应把“原地先变 readonly”打成误导性的 Warning；后台会话失效仍应 Warning。SMT 特有的 `system.replicas` 只读状态保留，没有照搬 RMT 的实例重建。

### 第 11 条：自动统计信息

**合适。**

`removeImplicitStatistics` 是公共 `MergeTreeData::checkAlterIsPossible` 的既有前置步骤，和 SMT 的 ALTER 结构检查完全同层。没有共享存储特有理由跳过它，也没有复制日志/队列依赖。

### 第 12 条：mutation 视图刷新

**合适。**

RMT 的 `pullLogsToQueue → updateMutations` 在 SMT 中不能照搬；当前改为直接 `mutations.update()`，正是共享 Keeper mutation 树的自然对应。`SYSTEM SYNC REPLICA` 的 PULL/LIGHTWEIGHT/STRICT 也应刷新 mutations，即使它没有 RMT 的 queue。

注意范围：这只解决本地 mutation 状态可见性，不等于 STOP MERGES 已经阻止后台分配；计划已区分，判断正确。

### 第 13a：REPLACE/ATTACH FROM/MOVE 的 `canReplacePartition`

**存疑，但当前适配可接受。**

RMT 逐本地 part 调 `canReplacePartition` 的原因，是本地 part 集合就是其来源真值。SMT 的来源真值在 Keeper `parts/<partition>`，而本地 loaded parts 只是异步缓存；因此“取本地对象，取不到强刷一次，再取不到就 ABORT 重试”是安全的，但它比 RMT 更容易把“本机未加载”误当成不可操作。

当前没有更直接的公开 SMT API 可证明 `canReplacePartition` 所需全部来源 part 属性，且不能让命令只按 Keeper 记录绕过粒度/结构检查。因此当前做法可接受，前提是：

- 强刷必须走虚拟分片更新/按需加载，而不是复制副本间拉取；
- 取不到不能只在本地静默跳过；
- `ABORTED` 是重试提示，不是永久拒绝；
- 检查发生在对象复制和发布前。

这是“SMT 异步本地视图导致的保守等待”，建议保留为适配说明，不称为完全照搬 RMT。

### 第 13b：MOVE 目标反压

**合适。**

`delayInsertOrThrowIfNeeded(..., true)` 保护的是目标表容量/part 数，不依赖 RMT 复制日志。SMT 跨表 MOVE 仍会向目标共享 Keeper 集合发布新 part，目标反压同样成立，位置在复制和发布前正确。

### 第 13c：OPTIMIZE DEDUPLICATE 与投影

**合适。**

这是 MergeTree 语义检查，不是本地盘或复制队列行为。SMT 使用共享对象/虚拟分片不改变“带投影时 DEDUPLICATE 的 THROW/IGNORE 规则”。照搬检查而不造 SMT 特殊例外正确。

### 第 14 条：同步 OPTIMIZE 重选、10 次上限

**合适。**

RMT 的 10 次上限是防止用户查询无限重试；SMT 的 intention 被接管、来源被覆盖、虚拟分片刷新后 `NOTHING_TO_MERGE` 也有同样的有限重选需求。当前实现每轮使用新的 Keeper intention、新来源和新对象，不复用旧本地 part，因此不是把 RMT queue 机制硬搬过来。

`Unknown` 不重试、不当成功是 SMT 结果未知合同的必要加强。持续 INSERT/TRUNCATE 下偶发 10 次耗尽而 `ABORTED` 可接受，不能为了减少偶发把上限改成无界。

### 第 15 条：detached 版本文件、ALTER 记录截断

**合适，但必须理解为“官方文件格式 + SMT 共享盘适配”，不是直接照 RMT 目录语义。**

官方注释支持 detached part 不能被当前表版本覆盖；`METADATA_VERSION_FILE_NAME` 和 `writeMetadataVersion` 是正确复用。SMT 的 detached 目录在共享 S3/ Keeper metadata 盘上，必须跳过源硬链接中的版本文件，再在目标 detached 目录写入原记录版本；当前计划正是按这个差异适配。

只核现存 ALTER 条目的 `CheckStat(version, czxid)`、撤回“缺任何历史条目就 BAD_DATA_PART”，也是正确的 SMT/RMT 边界：纯结构 ALTER 可能根本没有 mutation 条目，不能把“本来不存在”和“已截断”混淆。超过 `finished_mutations_to_keep` 的旧 detached 已登记为已知边界，不应自造一套 manifests/永久 ALTER 历史。

### 第 16 条：part_log/ProfileEvents

**合适。**

RMT/MergeTree 的 `ProfileEventsScope`、计数快照、projection duration、失败 part_log 是执行任务的观测合同，不依赖复制日志。SMT merge/mutate task 也有自己的 Keeper intention，但不改变 part_log 需要在失败返回前写入的要求。

### 第 17 条：serialization hints/statistics cache

**合适。**

serialization hints 是 MergeTreeData 级别的本地 part 元数据统计；Shared 表虽不走普通 `loadDataParts`，也应在首次完整 part 视图建立后初始化。statistics cache 的启动/关闭则有 RMT/MergeTree 生命周期参考，和 SMT Keeper/虚拟分片没有冲突。

不要把它们改成按每个 Keeper watch 重置；当前计划的“一次初始化、后续增量更新”更合适。

### 第 18 条：副本不在 Keeper 时 Warning/readonly

**合适。**

RMT 的语义是“副本被移除/代不匹配时表保持 readonly”，SMT 共享 Keeper 副本注册也有同样事实。差异只在 SMT 不应初始化共享目录或用空路径继续激活；当前 `optional` 返回并保持 readonly 的做法比直接吞异常更安全。

Keeper 连接错误不能照搬成 Warning，当前保留 Error 正确。

### 第 19 条：`parts_in_progress_names` 按 RMT 登记源分片

**合适，且已经做了 SMT 必需适配。**

RMT 登记源 part 的原因是系统表要报告 mutation 当前作用对象；SMT 也有 mutation intention/任务，但其 part 集合存在分区实例重建问题。当前额外保存 `mutation_partition_instance`，输出时和 `entry.partition_instances` 比较，避免 FORGET/自动空分区重建后把旧任务显示到新实例，不能算过度复杂，反而是共享 Keeper 语义必需。

登记单位带任务 ID、源 part、源数据版本、目标 mutation 版本，且 mutex/守卫清理，适配方向正确。结果未知/接管专项测试仍需最终补，但不是“照 RMT 做歪了”。

### 第 8 条：来源版本高于本副本就推迟合并/变更

**合适，但这是 RMT 规则的 SMT Keeper-intention 适配。**

RMT 规则的本质不是“有复制日志”，而是避免本副本在尚未应用结构时处理来自更高结构版本的来源 part。SMT 虽没有复制日志/队列，但 intention 里的 `source_records`、part metadata version 和本地 `metadata_snapshot` 提供了等价输入。

当前实现没有照搬 `pullLogsToQueue` 或远端 fetch，而是：

- 在 intention 任务准备时比较来源记录版本；
- 来源记录在提交 multi 中做版本/czxid 检查；
- 来源被接管/替换时整笔提交失败；
- 结果进入 `outdated_parts`，truncate 以 Keeper 记录和 ZNONODE 补洞保护。

这符合 SMT 的自然逻辑。需要持续保持：不能把“来源版本新”当永久错误，应放回 intention/让本副本结构应用后重试；不能因没有复制日志而删除这条规则。

### 第 21 条：RENAME 前等待前置变更

**合适，且不能直接说“RMT 也这样”。**

真正的官方依据是普通 `MergeTree::alter` 的 barrier 等待，不是 RMT；RMT 在强制时序下也能丢数据。SMT 结构版本异步应用，反而更需要把等待放在结构写 Keeper 之前。

当前方案的 SMT 适配是关键：

- 先做 `checkDropOrRenameCommandDoesntAffectInProgressMutations`，保留 03541 立即拒绝；
- 释放 `lockForAlter`，避免后台 `applyStructure` 与 ALTER 等待环；
- `waitForMutation` 处理 KILL/失败/旧失败原因；
- 等完重取锁、核本机结构版本，过期就重试/报 `CANNOT_ASSIGN_ALTER`；
- `!have_mutation` 加 mutation version Check，防并发新增 mutation 后按旧列表发布。

这不是把本地 MergeTree 的同步结构等待生搬，而是用 SMT 的 Keeper mutation 状态和异步结构生命周期重建同一安全屏障。停合并时等待、KILL QUERY/timeout/DETACH 打断也是官方普通 MergeTree 行为，当前不算不必要限制。

## 结论汇总

| 条目 | 判断 | 说明 |
|---|---|---|
| 2 OPTIMIZE 刷新/重试 | 合适 | `pullVirtualParts` 对应 SMT 虚拟视图，不是伪造复制日志 |
| 5 混合 ALTER comment/settings | 合适 | 结构 metadata 与本地元数据边界仍成立 |
| 7 RESTART REPLICA | 合适 | 只完成尝试，不等待激活 |
| 9 RESTART 日志 | 合适 | 只改观测，不改 readonly 语义 |
| 11 统计信息 | 合适 | 公共 MergeTree 前置步骤 |
| 12 mutation 刷新 | 合适 | 直接更新 Keeper mutation 视图，不造 queue |
| 13a 来源粒度检查 | 存疑 | 本地异步视图导致保守重试；当前安全，需保持不把本地缺失当永久拒绝 |
| 13b MOVE 反压 | 合适 | 目标容量语义与复制机制无关 |
| 13c 投影 DEDUPLICATE | 合适 | MergeTree 语义检查 |
| 14 OPTIMIZE 重试 | 合适 | intention/虚拟视图适配 RMT 有限重试 |
| 15 detached 版本 | 合适 | 官方文件格式 + SMT 共享盘适配 |
| 16 part_log | 合适 | 任务观测合同，不依赖复制队列 |
| 17 系统统计 | 合适 | 本地 part/生命周期语义 |
| 18 readonly 副本 | 合适 | Keeper 注册事实相同，初始化路径不同 |
| 19 in-progress | 合适 | 额外分区实例是 SMT 必需适配 |
| 8 来源版本推迟 | 合适 | intention/metadata version 等价承载，不依赖复制日志 |
| 21 RENAME barrier | 合适 | 依据普通 MergeTree，按 SMT 异步结构重建，不照搬 RMT |

## 最终裁定

**没有发现“照 RMT/普通 MergeTree 导致 SMT 做歪了”的新必须改项。**

第 13a 是唯一存疑项，但当前“强刷一次、仍缺则可重试失败”是安全的 SMT 适配，不是确定错误。其余复用均有对应的 SMT 逻辑承载：虚拟分片视图、Keeper intention、metadata version、分区实例和按需加载。