# 全项目修复计划第 3 版复审｜第六节

**结论：F9 尚未闭环。阻塞两处：新副本注册可带入过期结构；旧块重写时所需的转换历史可能已经截断。** 补丁的发布条件可用，但要明确冲突处理，不能套用普通 INSERT 的块重写。F1、F12 按下文的锁和版本条件可以实施；F3a 按已决定的官方行为登记，不再阻塞。基于 `66c851b3b` 只读核对，未改源码、未编译、未跑测试。并发序列均为代码推演。

## 一、F9：哪些证明成立

主稿:73-76、83-85。撤回第 2 轮针对普通 INSERT 旧慢路径的反例：新方案不再让 `val > part_v` 的旧分片靠只读 Check 直接发布。对于**已登记、节点实例不变、版本单调**的副本，`replicas → parts → outdated_parts` 的证明成立。若截断读到 R 的值 `< N`，就保留 vN；若读到 `>= N`，之后不能再发布 `< N` 的原分片，之前发布的由下一步扫描覆盖。保留 `SharedMergeTreeMutations.cpp:873-940` 的 `parts_changing`、意图和旧批次最小版本保护。`val <= part_v` 可接受，因为 `:1089-1096` 先改内存后写节点。首次读到 `>` 也直接走慢路径，不能只在 ZBADVERSION 后比较。读值与 stat 取自同一个 get，multi 验 version **及 czxid**，不能把另一个实例的同版本当本次证明。

**已登记的离线副本和首次重启**：删掉 `:949` 的 active 过滤，保留 `:958-959` 节点缺失时不截断，确实覆盖 R 长期离线后首轮 `parts_loaded_once=false` 跳过应用、先开放写的窗口（`StorageSharedMergeTree.cpp:619-630`，`SharedMergeTreeRestartingThread.cpp:222-250,196-199`）。`StorageSharedMergeTree.cpp:706-715` 的 metadata_version 不受 per-replica metadata/columns 开关影响。只改 ALTER 保留条件，不要让离线者永久阻塞 outdated 删除。官方 `MergeTreeSettings.cpp:1685-1690` 明示 inactive cutoff 也涉及 finished mutations；长期保留旧 ALTER 及其后的连续前缀是本实现的安全取舍，不是已证实的官方 SMT 做法。应登记 Keeper 占用代价。

## 二、F9 阻塞 1：首次 CREATE 注册不在“所有副本”证明里（方面 1、2、3）

`StorageSharedMergeTree.cpp:576-579` 先检查公共结构，随后 `createReplica`。`:701-720` 的 multi 只核表根 czxid，没有核刚读到的公共 metadata 版本；它把传入快照版本写到新副本节点，并 Set replicas。`SharedMergeTreeMutations.cpp:963-978` 删除历史目前也不检查副本集合。

具体序列：空表或无旧分片，`finished_mutations_to_keep=1`。新副本 R 校验 v0 后暂停，尚未注册。别人完成 RENAME v1 和足够多后继 mutation，所有已登记副本均已升版，截断删掉 v1。R 恢复，表根未重建，注册 v0 成功。`loadReplicaFromKeeper` 发现 0 落后，首次激活先跳过 apply；在 `setNotReadonly` 后、追上前，INSERT(v0) 对 R 节点的 `0 <= 0` 与 CheckStat 都成立，已无 v1 可供读取转换。可用暂停更新器扩大窗口。即便截断最后检查 replicas，**先截断、后注册**也不受该检查保护。

最小改法：给 `createReplica` 的同一 multi 追加 `Check({table}/metadata, 注册所用快照版本)`，冲突重新校验或明确拒绝重试，不改变已有 `failedOpIndex == 1` 的判断；不要拿更高版本给旧结构贴标签。截断删除 multi 对扫描前所取 `replicas_version` 做 Check，照官方 `ReplicatedMergeTreeCleanupThread.cpp:565-566,601`，现成值见 `SharedMergeTreeReplicaSet.cpp:272-273`。如能证明注册 Check 已保证所有后来注册者版本不低于本轮候选 ALTER，后者可作为额外防线，不替代前者。另测已有空 host 注册重试分支 `:731-744`。无需新 Keeper 节点。

## 三、F9 阻塞 2：不发布旧 P，不等于新 P 的内容正确（方面 1、3）

`SharedMergeTreeSink.cpp:197-246` 的转换取查询上下文中的当前结构，再从 `getAlterCommands` 拿 DROP/RENAME；`SharedMergeTreeMutations.cpp:1156-1166` 只返回当前 `by_znode` 还在的条目，`:251-260,316` 刷新会丢掉已截断项。副本版本保护的是已发布数据，不是 INSERT 管道手里的旧 Block。

具体序列：v0 有 `id,a`，长 INSERT 已取得旧快照，尚未申请块号（Sink:326 在 :680 前）。期间 RENAME `a→b`，再 ADD 同名 `a DEFAULT 0`，各副本应用完成；无旧分片，补足后继已完成变更使 v1 超过保留窗口，截断并刷新本地条目。INSERT 恢复，节点值 > 0，按计划撤对象重写。此时 `getAlterCommands` 缺 RENAME，`:222-226` 只检查旧名字是否仍在新表，`a` 仍在，检查通过；旧值被写回新 `a`，`b` 补默认值。重写后版本与节点完全匹配，查询成功但值错。DROP 后同名 ADD 同理。`lockForShare` 不阻挡 `applyStructureVersion` 的 share + alter 锁（`:1075-1076`）。

建议不新增 Keeper 节点：让旧输入从取快照起能证明转换历史完整，或在不能证明时拒绝旧块重写。一个可验证的方向是沿用表内已有结构应用/快照生命周期，在本地为仍在用的旧输入保留按版本排序的转换信息，覆盖取快照到 Sink 建立之间，不能仅在发现冲突后才抓历史；若不愿增加状态，明确允许无法证明时返回可重试错误，不能按同名猜测。另将 `:197` 改为绕过查询缓存，确认新版本确实前进。已确定拒绝的 multi 才撤对象，硬件错误仍先查 memo。验收必须查 `a,b` 两个值，不只查行数；0 表示不截断，测试用 1。

## 四、补丁、读取转换及其余发布路径

- **补丁（:76、85）：护栏本身通过，冲突处理需明确。** `MergeTreeData.cpp:12547,12597-12600` 传给 interpreter 的基表快照才是版本来源，`:12619-12633` 是合成 patch 结构。初次和重算 `SharedMergeTreeLightweightUpdate.cpp:219-228,271-296` 都带回这一个版本；不要用另一次读、公共版本或合成结构的版本。在 `SharedMergeTreeSinkPatch.cpp:183-231` 的整批发布 multi 中替换公共 metadata 检查，不丢 `alter_partition_version`、锁、原分区实例。旧证明失效而新值仍 ≤ 则重取 stat；值 > 时禁止给旧 patch 改标签或用普通 INSERT 的 `convertToCurrentStructure`（含系统列、索引及旧行定位）。沿用明确失败时的清理并报可重试错误，或从新快照重算整个 UPDATE；`:420-432` 目前仅第 0 项冲突触发重算，不能把新护栏误归为分区冲突。结果未知仍按 attempt 核对。若采用明确拒绝，这一路没有新增旧版本发布窗口。
- **表级 ALTER（:77）：** KILL 终止数据阶段，不回退结构。`Mutations.cpp:190-195,519-534,1048-1049` 明确保留 killed ALTER 的读转换。不要把 `!is_killed` 下推到全表 ALTER 索引、计数或 `getOnFlyMutationCommandsForPart`；`getColumnsChangedOnFly` 也应与实际转换一致，不能仅凭 killed 排除仍需的 RENAME/DROP。只过滤已杀的普通数据变更。保留原先的操作顺序，不把结构号等同于分区块号。官方依据 `ReplicatedMergeTreeQueue.cpp:2350-2376`。
- **旧 ATTACH 例外仍在。** 本轮取消的是 INSERT 慢路径，不是 `SharedMergeTreePartitionCommands.cpp:752-754,770-802`。后者保留 detached 版本，核的是目标当前版本和现存 ALTER 条目。截断先扫完、旧 ATTACH 先提交、截断随后删条目的反例仍可发生。若第五节:58 保留这条既有 DDL 边界，不算本轮新增阻塞，但不能把 :83 的论证写成所有发布都满足；可用旧 ATTACH 发布时推进 `/mutations` 版本、截断扫描前取版本并在删除时 CAS 来关闭并发一半。已缺历史、跨表克隆不物化转换仍按原登记。合并/变更保留源版本下界和 outdated 同批发布，不照搬 INSERT 重写。

## 五、其余第六节条目

- **F1（:78、80）：采纳方向放行，锁顺序文字仍反了。** detail:41-58、73-82 是持主锁取池锁，拿到池锁后再释放主锁；不是先放主锁再取池锁。清池要与发布新配置同一临界区，锁外 finalize，主 create 抛出也执行。按 `Context.cpp:6602-6613,6246` 注意主句柄仍可能留旧参数；测试主创建失败和恢复，不能用跨独立 Keeper 集群的 session fence 作证明。
- **F12（:69-71、82）：按第 1 点保留根 data version 检查放行。** `SinkPatch.cpp:224-229` 每次 Set 根，已有 patch 目录新增记录不会改变根 cversion。故第 4 点的 cversion 只能补充，不能替换第 1 点的 version；`StorageSharedMergeTree.cpp:487-494` 当前 helper 也未设 cversion。先取根版本再列目录，检查两个树下相关 patch 非空、原分区及块号实例，手工拒绝、自动跳过，回收走 quorum。不要把每个无关分区的 block 锁变化都作为全表失败条件。
- **F3a、F3b（:78、81）：放行。** 尊重照官方 `clearOldBlocks` 的决定，同名重建竞态按官方一致登记。清缓存与运行任务串行，stop 在 deactivate 后清。F3b 的 detail:246 是“所有桶节点自身 ctime 的最大值”，不是“某桶内子节点最大 ctime”；按详细稿实施，未出现新桶时不会推进。

**最终：不放行 F9。** 对固定已注册副本的发布与截断次序已认可；仍须补首次注册时的公共版本校验和重写输入的完整历史证明。其余项按以上边界实施。
