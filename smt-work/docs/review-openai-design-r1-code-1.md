# design-r1 代码独立审查（第 1 轮）

**不放行。** 范围 5b642f227 → fe9a0455c，src 下 41 个文件。按 F9 v4 第 11、12 节的最终口径；不要求跨表/恢复补转换史，也不重提已登记的跨整次离线拼快照。仅静态代码审查，未编译、跑测试、连 pod 或改动代码及 Git 状态。

下文 S = src/Storages/StorageSharedMergeTree.cpp，MT = src/Storages/MergeTree/，其余表文件在 src/Storages/SharedMergeTree/，`~X` 展开为 `SharedMergeTreeX.cpp`。盘 = src/Disks/DiskObjectStorage/MetadataStorages/Keeper/。行号均对分支。

## 必须改

### M1 恢复前只读一次 removed，截断在读完与更新历史之间仍能穿过

`~RestartingThread:245–252,269–287`，S:1486–1492,639–647,2175–2181；`~Mutations:434,1108–1143,1182`。

1. B 已知 v1 的 a→b 转换，仍有 v0 本地活跃件 X。B 离线超过 cutoff，A 已重写 X，原件已从 outdated 转为 condemned，先不执行物理删除。A 已封 `closed=1`，二扫通过，停在最终删除 multi 前，`removed=0`。
2. B 重连，读取 removed=0，与 X 比较后没打标志；B 尚未激活。A 提交删除 E1 和 removed=1。此调度不需要过期读，哪怕恢复前强制 sync 也成立。
3. B 在 `loadReplicaFromKeeper` 内执行 `restoreMetadataVersionAfterRestart→update`，换掉 E1。现在才开始一个全新的 SELECT，旧 X 还在、结构 v1，`getMutationsSnapshot` 不拦，X 的 a 不能再映射成 b。与已登记“旧查询跨过恢复”不同。

**改法**：最小可证办法是每次重激活在第一次改可读状态前关门，成功完整追上后再开。若要优化短断线，必须让免关门的证明持续有效到当前集合切换，不能只采样一次。例中只改看 closed 也不够，首个采样可移到封门前。

### M2 任何旧 catch-up 都能替恢复线程或另一次分区替换开门

`~PartsUpdater:277–285,678–692,817–860,1137–1144,1225–1233`；S:1098–1123,2077–2100,2175–2181；`~RestartingThread:247–252`。

1. B 的前台 SYNC 已拿到旧的完整 plan，旧集合不需变化，停在 finishCatchUp 前。暂停该线程，不暂停 Keeper 客户端。partialShutdown 停后台，不等这个前台调用。
2. B 经历长离线。此次已正确发现本地件过旧并打标，`mutations.update` 已移走 E1，恢复加载还没完成。恢复旧 SYNC 线程，它没有新的 Keeper IO，:858 无条件清全表标志。之后才开始的查询可读半恢复视图。若本轮新加载再失败，窗口不只是一瞬。
3. 不需要断线也有同类问题：两个并行 plan，一个停在 :853，另一个在 S:2081 设标、移出旧件后，尚未到 S:2025 重新取锁加入新件。旧 plan 无需 `switch_mutex` 就清标志。若新 plan 已换好这个分区但另一个无关分区始终有加载错误，反过来 :858 一直不会清，整表查询持续被拒。

**改法**：恢复有自己的代和所有者，只允许该次恢复成功路径在完整刷新成功后解除，失败保持关闭；旧代不能发布本地状态。分区换代用一次 parts 锁内的原子替换或独立的短临界区，不复用全表恢复位等其它分区。不能只把标志改成计数而仍让任意 plan 清。

### M3 分区换代只认 applied_partitions，缺记录时会把同名旧件认成新件

`~PartsUpdater:176–179,627–638,761–810,823–826,890–892`；S:2021–2038,2077–2100；`~Sink:985–986`；MT/MergeTreeData.cpp:7942–7955。

1. B 的新分区 p 第一次 INSERT 直接本地提交，尚未执行任何 `noteApplied(p)`，只有 local_commits 记了旧分区 czxid。可先停虚拟视图更新再插入，随后断线。A 确认 B 超 cutoff 后删除分区、清目录、FORGET，再写 p 的首件，重用原名和 info。
2. B 重连拿到新分区。:767 要求 applied 里已有 p 才会置 another_instance；这里为 false。:785 的 wanted 同名直接跳过，甚至没有比较手上已有的 local_commit.partition_czxid。:802 通过旧 Active 的 info 又跳过新加载。:825 把新代记成已应用，:892 可把唯一的旧代证据删掉。之后即使不断 SYNC，也不再发现这个旧件。
3. 另一种时序是恢复先看见 p 已不存在，:637 擦除 applied，旧件留在 Outdated；新代同名件随后加载，S:2034–2035 见同名 Outdated 直接跳过，:849 仍 noteApplied。会在旧对象离开前漏件，强制同步也可假成功。分布式按需装入（:986–1007）同样不保证已有 applied 记录。

**改法**：绑定本地对象实际来源实例；有 local_commit 时先比较分区 czxid，缺代不能靠名字宣布命中。失联恢复时无法证明实例一致就重新加载；同名 Outdated 也必须在原子替换内处理。成功条件要核目标代对象确已进入 Active，不能以 `switchSharedParts` 返回即认定成功。

### M4 已在 Keeper 提交但未本地提交的旧 INSERT 可以在恢复后复活

`~Sink:679–682,774–787,975–989`；S:1098–1123,1486–1492；`~PartsUpdater:689–692,804–808`；MT/MergeTreeData.cpp:10822–10865。

1. B 的 W 已经收到 Keeper 成功，停在 :985 之前，本地件为 PreActive。B 丢会话。A 等 cutoff 后 DROP 该件（没有本地覆盖结果的情形），清掉旧记录和所需历史；可以保持物理文件尚未删除。
2. B 恢复检查及构造 plan 均只枚举 Active，Keeper 无该件，恢复成功。W 继续，给旧件记**新轮次**保护并直接 `transaction.commit()`，没有覆盖件时转 Active。新查询短暂看到已 DROP 的行，若同时缺失转换还可读错列。这不是发送旧 multi，`alter_history` 无法管住纯本地提交，也不是旧查询跨恢复。

**改法**：捕捉发布所属的激活代。在本地转 Active 与重激活切代之间建立互斥；过代时撤掉 PreActive，只按已提交处理，依当前记录/后继重新加载，不可重发或撤销已提交对象。检查后再无锁调用 commit 仍有同一窗口。

### M5 `table_readonly` 仍能通过 RESTORE 往已有表写入

S:3043–3055,3098–3117，`~PartitionCommands:108–111,739–740`，StorageSharedMergeTree.h:139–145；对照 MT/MergeTreeData.cpp:9000–9007 和 src/Backups/RestorerFromBackup.cpp:1118。

1. 建一张空的 `table_readonly=1` SMT 表，副本正常在线。用兼容备份 RESTORE 到此已有表，选择不新建目标、允许表定义差别。
2. SMT 覆盖了基类 restoreDataFromBackup，未复用基类只读检查。空表过了非空判断，attachRestoredParts 直接调 attachSharedPart，不经过 MT:8723 的分区命令检查；assertWritable 只看会话只读和共享路径。结果普通插入被拒，RESTORE 却发布新件。

**改法**：在抢恢复协调权之前共用 MT:9002–9007 的条件，只有 `create_table='create'` 可填充新只读表。06134 是 plain MT 测试，故这里只把它当输入模板，不把标签当成闭源行为证明。这是新开放设置造成的内部语义矛盾，和已登记的跨表历史不是一件事。

### M6 只读 worker 仍上报可接单，可饿死有写权限的副本

`MergeWorker.cpp:86–94,155–187`，`MergeCoordinator.h:128`、`MergeCoordinator.cpp:651–698,732–776`，`~MergeSelectingTask:577–584`。

1. 同表 A、B 容量相同，空闲；A 名字排前且只在 A 开 table_readonly（设置 ALTER 在本副本执行）。每次只有一个候选合并，A、B 都持续上报 accepts=true。
2. 两种算法平分时都只在严格更优时换人。workers 是 map，第一单固定发 A。A 在 claimAssigned 才因设置拒单，下一轮把它作为 failed 报回；协调者擦掉 assigned，却仍认为 A 可接。重新挑到相同任务又给 A。一直只有这一个任务时 B 可一直闲着；若全部只读则空转。

**改法**：`request.accepts` 也使用同一可认领条件，让 :747 退回未发任务。保留接收端复查以挡状态变化。并明确已认领未启动的任务在设置切换时怎么办（S:2286 只看 merges_blocker）。
