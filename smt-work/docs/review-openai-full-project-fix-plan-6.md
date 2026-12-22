# 全项目修复计划第 6 轮复审（第九、十一节）

**暂不放行：F9 恢复时可能跳过未完成的 ALTER；F15、F16、F20 各有一处必须修正。** F14、F17、F18、F19 按下述官方入口和锁边界可实施；第十一节第 2、3 点放行。核对 `66c851b3b`、主稿:119-139、`2026-12-20-stateless-unregistered-triage.md`。以下为代码推演，没有改代码、编译或跑测试；未独立复跑排查报告的 23 个案例。

## 一、F9：激活前比对是对的，但“最新结构相等”不等于“可以跳到最新版本”（方面 1、3，阻塞）

主稿:137 的顺序能处理上轮单次 RENAME 落盘后崩溃的例子。新反例不需要崩溃，只要有离线副本：

1. 非空表 `n UInt64`，R2 在 v0 离线，R1 停合并，执行 `MODIFY n UInt32 SETTINGS alter_sync=0`，等 R1 本地应用 v1，但数据阶段 M1 未完。随后 R1 执行 `MODIFY n UInt64 SETTINGS alter_sync=0`，公共结构 v2 与 v0 相同。用都能转 UInt32 的小整数；若类型往返的具体表含额外差异，可使用无附加属性的普通列。`SharedMergeTreeAlterMutations.cpp:475-490,538-559` 允许非 RENAME 的后续 ALTER 在 v1 发布，和 step8 的 d.m2 同一时序。
2. R1 停服，R2 启动。第十一节先匹配最新结构，命中 v2，标 v2 并补写节点。实际上 R2 应先应用 v1 并执行 M1。`SharedMergeTreeMutations.cpp:1020-1057` 只向前，`latest <= local` 直接返回；`:441-447` 对旧分片选出的首个待做 ALTER 仍是 v1，`SharedMergeTreeMergeSelectingTask.cpp:504-506,595-600` 要求本地恰好为 1，`SharedMergeTreeMergeMutateTask.cpp:228-231` 再次核对。R2 作为唯一在线副本做不了 M1；R1 若也按相同旧布局恢复，或一直离线，就无人推进。`alter_sync=2/3` 还可能先看见不实的结构确认。
3. 即使未命中最新，多个中间版本也可能同形。反过来，`:137` 的“都不一致就标节点值”不是正向证明：纯结构 ALTER 在 `:540-541` 不建条目，本地已落盘的中间版本未必有可供比较的历史。不能把不匹配直接宣布为旧版并放写。

**建议**：恢复时先按已有 `applyStructure` 的同一规则求可达版本上限（最早未完成且未被 KILL 的 ALTER 数据阶段；节点已在该阶段则不再前跳），再在可达范围内核实本地结构。不要先写高节点再回退。公共 metadata/columns 取同一代，照 `Mutations.cpp:1010-1027` 复核 stat 并刷新 mutation；不能用 `StorageSharedMergeTree.cpp:684-687` 的非严格模式返回值判相等（不匹配也返回版本）。有歧义且无法证明安全时，先完成正常结构追赶再开放相应读写；不要在数据库启动线程同步等待 `alterTable`（`Mutations.cpp:985-992`）。若靠后台追赶，明确首轮只读与激活如何分开，不能让负责追赶的任务也不启动。已登记离线者参与截断、首次注册 Check、INSERT/patch 的节点值和实例护栏继续保留。验收增加上述 A→B→A、单次 RENAME 崩溃、纯结构中间版本无条目三组，验证具体列值、版本顺序及 M1 最终完成。

**第十一节:138-139 放行。** 只承诺冲突 part 未提交，允许前序分区保留；step8 对指定文案有界重试，保持相同 token、启用去重、同分块且在窗口内，验证唯一键和具体值。补丁只在确定未发或明确被结构护栏拒绝时撤整批报 ABORTED；`SinkPatch.cpp:344-415` 丢回复仍先按 attempt 核实，`:420-432` 原有分区命令冲突重算不受影响。普通 INSERT 同理先处理 MaybeSent。没有引回登记或块转换。

## 二、第九节逐项

### F14（:125，方面 2）放行，必须走虚函数入口

`StorageReplicatedMergeTree.h:209`、`.cpp:7585-7626` 的做法是 override `IStorage::checkTableCanBeRenamed` 并在 rename 调它，不是只在 SMT `rename()` 内写判断。`DatabaseAtomic.cpp:349,359,363-384` 在移动元数据前对两边调虚函数，之后直接 `renameInMemory`，只改 rename 会漏掉 Atomic/EXCHANGE。保留 UUID 限制和启动期 Ordinary→Atomic 例外；无需搬 RMT 的物理目录改名。

### F15（:126，方面 1、2、3）阻塞：清理残留表也是同一函数的调用者

按稿在 `StorageSharedMergeTree.cpp:879` 后无条件清祖先，会让 `:501` 已创建祖先的 CREATE 在 `:530` 清完上次 DROP 残留时，自己删掉唯一的空父节点。`:544` 随即创建 `<uuid>/<shard>`，父 `<uuid>` 已无，`:562-563` 对 ZNONODE 抛错而非重试。`TableZnodeInfo.cpp:260-278` 确实逐级 tryRemove。**只在真正末副本 DROP 的 `:818` 调用成功后**执行官方 helper，异常照 RMT `:1792-1799` 记 warning；或让 CREATE 在清完残留后重建祖先。补测残留 dropped 节点后原路径重建、其他 shard 仍在两种情况。

### F16（:127，方面 1、2、3）阻塞：只过滤本次名单会导致第二次 ATTACH 重复挂入

`SharedMergeTreePartitionCommands.cpp:1193-1221` 只排除有前缀、try 后缀等目录。若 detached 有 A、B 和覆盖它们的 C，本次只挂 C，C 被 `attachSharedPart` 移走；下次扫描只剩 A、B，重新分配块号后两者又生效。官方 `MergeTreeData.cpp:10183-10200,10218-10229` 对相交项改 `ignored_`，被覆盖项在挂入前改 `inactive_`，正是避免重复 ATTACH。计划需明确采纳这一步，不能止于 `:10216`。用共享盘已有目录事务，重名/并发消费时不得覆盖别的目录或误处理新实例，失败不得留下 C 已挂、A/B 仍可挂的状态。单 PART 指定名语义不扩大。测重复 ATTACH、ALL 多分区和 Replacing FINAL。

### F17（:128，方面 2）放行

`SharedMergeTreeRestartingThread.cpp:243-245` 首次完整加载后调用 `MergeTreeData::prewarmCaches`，照 RMT `:594`，不是每次换会话都重热。`MergeTreeData.cpp:3905-3944` 已有开关、比例和列选择；复用即可。不要给 SMT 增加 RMT 副本间下载路径。

### F18（:129，方面 1、2）放行，按排查报告函数位置，不按主稿函数名

`StorageSharedMergeTree.cpp:1921` 实际在 `forgetOldOutdatedParts()`，应在这里、`grabOldParts` 前调。**不能放进 `switchSharedParts`**：`:1866` 已持 parts 写锁，`MergeTreeData.cpp:13403-13432` 内部再取读锁且仅清无外部引用者。新结果按 `MergeFromLogEntryTask.cpp:408-409,497-508` 在 merge_task.reset 前取 marks、正常提交成功后给实际使用的本地对象填缓存；拒绝、未知、改走重新加载不能给废弃对象填缓存。`MutateFromLogEntryTask.cpp:308` 只有 `is_prewarmed` 标志，未找到同样的 releaseCachedMarks 调用，不应把 merge 接口套给 mutate。检查 03277 的清理时刻及仍有 SELECT 引用时不卸索引。

### F19（:130，方面 1、3）放行，限定统计层

以主稿“结构版本”为准，不是排查稿:92 的数据块号。`SharedMergeTreeMutations.cpp:174-201,316-326` 的统计和 `:490-548` 的读快照不是一回事；完成不等于旧布局消失。按本地 Active 普通及 patch 的实际最低结构版本判断，不能因分区索引无条目就漏掉新建/FORGET 分区的转换，也不能删除读转换历史。考虑先取分片快照再进入 mutation 临界区，避免在 `rebuildLocked` 新增锁反序；分片切换后应能刷新计数。`MergeTreeData.cpp:7522-7533` 还用计数决定默认值统计能否用，不能为过测试恒置零。测落后副本、追上后归零、旧版新分片再次进入。

### F20（:131，方面 1、2、3）阻塞：结束清理不能让同步等待者收到执行成功

`StorageSystemMutations.cpp:107-111` 支持 killed 和 done 是两个状态，但不证明被杀等于执行成功。若直接在 `updateImpl` 把第一条被杀且没有运行任务的记录设 `is_done=true`，`SharedMergeTreeMutations.cpp:688-704` **先判 done，再判 killed**。例：STOP MERGES，A 发同步 UPDATE，B KILL 首条未执行 mutation，A 下一轮刷新同时看见 killed+done，直接 break，`:711-733` 刷新后成功返回，行却没有被更新。原路径应报 `UNFINISHED`，只有等待前序变更的 ALTER 可以继续。

建议将“被杀已收尾”只用于 `getStatus` 展示及相应 finish_time，或保留状态字段但对同步等待明确优先识别被取消的未完成任务，保留已真正完成后再 KILL 的语义。不能影响第 21 条屏障等待。进度判断在 mutex 下按原分区实例与版本区间核实；同时测 01593 最终收尾、同步 UPDATE 被杀不报成功、前一长变更挡住时仍未收尾。不要照搬 RMT 直接丢弃 Cloud 的 killed 行。

## 结论清单

必须处理：**F9 恢复版本选择受 ALTER 顺序约束；F15 只在最终 DROP 清祖先；F16 处理被覆盖和相交目录防重挂；F20 区分取消收尾与同步执行成功。** F14/F18 的函数定位以本报告引用的官方入口为准。02515 归已定 F3a，其他 B/C/D 没有在本轮重新实测，不将排查推断提升为已证实的官方 SMT 行为。
