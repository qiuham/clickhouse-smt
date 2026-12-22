# 第 7 轮复审：第十二、十三节

**结论：仅 F9 阻塞。** F15、F16、F20 上轮阻塞解除；F14、F18、F19 按本轮说明可实施。只读核对主稿:141-153、HEAD `66c851b3b` 和相关工作树代码；未改源码、未编译、未跑测试。下文是静态推演。

## F9（主稿:150，方面 1、3，必须改）

**从低到高查找仍然跳过 v1。原因是区间 `(节点值, Keeper 版本]` 不含节点值，而且“第一个结构相等的版本”不是“第一个必须执行的版本”。**

直接把上一轮反例代入新算法：

| 版本 | 结构 | 是否匹配 R2 本地 | 新算法 |
|---|---|---|---|
| v0，R2 离线时的节点值 | n UInt64 | 是 | 不在候选区间 |
| v1，M1 未完成 | n UInt32 | 否 | 跳过 |
| v2，M2 | n UInt64 | 是 | 首次命中，标 v2 并补写 |

非空表，R2 在 v0 离线，R1 STOP MERGES 后提交 MODIFY 到 UInt32，确认本地已应用 v1，再异步 MODIFY 回 UInt64。两条都不是 RENAME；`SharedMergeTreeAlterMutations.cpp:475-490,538-559` 没要求第二条等 M1 完成。此时让 R1 下线、R2 启动。即使 v2 没有可比历史，算法最后比公共最新结构仍会命中 v2。

`SharedMergeTreeMutations.cpp:1020-1057` 不回退，R2 已标 v2 就不会回到 v1。`:441-447` 为旧分片选出 v1，`SharedMergeTreeMergeSelectingTask.cpp:504-506,595-600` 和 `SharedMergeTreeMergeMutateTask.cpp:228-231` 要求本机版本恰好等于 v1，唯一在线副本无法推进 M1。这里不是“标低再幂等应用”，而是**标高了**。这些检查是异步结构/数据阶段的约束，不能通过放宽执行器版本检查来绕过。

**建议最小修正**：恢复匹配前，按 `applyStructure()` 同一规则算出本轮可达上界。设节点值为 L，公共版本为 H。先一致读取 metadata/columns，再刷新变更（`:1010-1027`）。若有未完成且未 KILL 的 ALTER 版本 ≤ L，不得越过 L；否则上界为 `(L,H]` 内最早未完成且未 KILL 的 ALTER 版本，没有才是 H。只在上界内匹配，**最新结构兜底也不得越界**。本例上界为 1，不能标 2；R2 保持 0，按正常流程推进至 1，完成 M1 后再到 2。建议复用同一选版逻辑，不另写一份容易漂移的判断。

另一个边界：未匹配不等于已证明本地就是 L。纯结构 ALTER 在 `SharedMergeTreeAlterMutations.cpp:540-541` 不建条目，本地 `.sql` 已落盘但节点未补写、公共结构又前进时，中间结构可能根本不在候选集中。若不能确认布局归属，应先完成受上述顺序约束的恢复再允许该布局用于写入，而非无条件用 L 给它贴标签。首次启动不能在数据库加载线程同步等待 `alterTable`（`Mutations.cpp:985-992`）。

**验收**：上述结构往返必须实测 R2 是唯一在线副本，观测 M1 未完成时节点不超过 1，恢复合并后 M1、M2 均完成且值正确；保留单次 RENAME 落盘后崩溃、纯结构中间版无历史、补丁恢复版本测试。

## 其余项

- **F15（:151，方面 1/2）：放行。** 只有正常 DROP 且末副本完整删表后清祖先。注意当前工作树 `StorageSharedMergeTree.cpp:817-821` 调 `removeTableNodesFromZooKeeper` 后无条件返回 true，`:1451` 也没用返回值。直接在 DROP 专属分支按该删除函数真实返回值执行 helper，或透传真实结果；不要把入口到达当作成功。CREATE 清残留不调用，祖先清理异常照 RMT `:1792-1799` 只告警。
- **F16（:146,153，方面 1/2/3）：放行。** `MergeTreeData.cpp:10183-10229` 的 `ignored_`（相交）和 `inactive_`（被覆盖）都已纳入。先隔离再挂覆盖者；若改名失败且原目录仍是候选，不能吞错后继续挂覆盖者。用共享盘目录事务，重复 ATTACH 不得重复出行。
- **F20（:145,153，方面 1/3）：放行，移动完整 killed 分支。** `SharedMergeTreeMutations.cpp:698-704` 中 `wait_for_another_mutation` 为真要照旧返回，不能改成一律抛错；`SharedMergeTreeAlterMutations.cpp:504` 的屏障 ALTER 等的是前序任务，和 `:360,640` 等自己的变更不同。普通等待先识别 killed，再 done，再旧失败信息。退出时先注销在途分片再 trigger，覆盖 cancel 和析构。测试同步 UPDATE 被 KILL 返回 UNFINISHED、前序被杀后屏障可继续、01593 最终收尾。注意 `kill()`（`:817-825`）也可标记已完成记录，先判 killed 会使事后 KILL 在仍等待的客户端上表现为取消；这是第十二节明确采用的优先级，不代表数据被回滚。
- **F14（:152，方面 2）：放行。** override `checkTableCanBeRenamed` 覆盖 `DatabaseAtomic.cpp:349,359` 的双侧预检，普通 `rename()` 入口也调用，保持宏与 UUID 限制。
- **F18（:143，方面 1/2）：放行。** `forgetOldOutdatedParts()` 在 `grabOldParts()` 前调用，避开 `switchSharedParts` 写锁。合并只给成功发布且实际保留的本地对象填缓存，结果未知不填；经重新加载恢复的对象不使用废弃临时对象的缓存。
- **F19（:144，方面 1/3）：放行。** 分开取锁，扫描本地 Active 普通及 patch 的实际结构版本，空集用最大版本。按官方 `MergeTreeData.cpp:13607-13610` 的 `incrementMutationsCounters` 分类累加，不直接把每条 ALTER 都加到同一字段。仅改变统计，不从读转换快照删除仍生效的 killed ALTER，亦不把数据块号当结构号。

**最终：F9 仍需加“未完成 ALTER 可达上界”；只换匹配顺序未消除原反例。**

**第十三节第 5 点复核：原 F9 结构往返反例已解除，计划放行；编码时须保留 `applyStructure()`（`SharedMergeTreeMutations.cpp:1039-1044`）对节点值及以下仍有未完成且未被杀 ALTER 时不得前推的判断，再对开区间执行 `v_stop` 规则。**
