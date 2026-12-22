# F9 第 6 轮：01114、全表 ALTER 读转换及其调用方（2026-12-22，北京时间）

**不放行。`27bfa79c6` 修对了 01114 的单命令、非目标分区，但 `block_numbers.contains(p)` 只能回答“整条变更是否给 p 分配过块号”，不能回答“其中这条 CLEAR 是否应作用于这个分片”。** 最直接的反例是 `CLEAR COLUMN y IN PARTITION 1, DROP COLUMN z`：全表 DROP 让所有已有分区都命中 contains，分区 2 又会把 y 读成 0。上一轮我把 `alter_version != -1` 当成“每条都是全表结构操作”，漏了命令级作用域，也没有把快照上界跟到 `MutateTask`。这两点都应撤回放行。

核对 `f9-r2` HEAD `27bfa79c6`（最后一次提交 1 文件 +11/−2），以及 `git diff f9-base HEAD`（20 文件 +992/−577）。`git diff --check HEAD^ HEAD`、`bash -n test/fix-full/fixfull_test.sh` 通过。未编译、未跑 SQL。已核实指源码的分支和字段传递；下面给的是可验证的触发序列，不把推演写成实测。`M/A/P/I/L/SP/X/Q` 分别指 `src/Storages/SharedMergeTree/SharedMergeTree{Mutations,AlterMutations,PartitionCommands,Sink,LightweightUpdate,SinkPatch,MergeMutateTask,MergeSelectingTask}.cpp`；`S`=`src/Storages/StorageSharedMergeTree.cpp`；`D`=`src/Storages/MergeTree/MergeTreeData.cpp`；`R`=`src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp`；`T`=`test/fix-full/fixfull_test.sh`。其余按文件名定位。

## 必须改：CLEAR 的可见范围

### 1. 混合 ALTER、一次清不同分区的两列：非目标分区仍会被清（已核实，部分是既有问题）

- **证据**：`InterpreterAlterQuery.cpp:194–210` 连续的 ALTER 命令同段；`AlterCommands.cpp:1654–1715,2576–2582` 生成一组命令；`A:73–90,555–572` 已把每条命令的分区写成固定 ID，整组只取一次块号。`D:9699–9718` 对多个限定分区取并集，遇任一无限定命令直接清空集合表示全部；`A:179–199` 因而会给所有现存分区取号。`M:131–132` 只要整组有该分区，就整组交给 `D:724–738`。`AlterConversions.cpp:166–169,214–217` 把 CLEAR COLUMN 当 DROP_COLUMN，直接登记物理列名，不会再读分区 AST。
- **触发**：沿 `T:479–480` 的表和哨兵，两台先 STOP MERGES，再发 `ALTER TABLE d.cl9 CLEAR COLUMN y IN PARTITION 1, DROP COLUMN z SETTINGS alter_sync=0`，等两台结构已升、z 已消失且旧分片还在。预期 `p=2` 两行 y 仍为 21、22；现在两行都会收到针对 y 的 DROP。第二例用 `CLEAR COLUMN y IN PARTITION 1, CLEAR COLUMN z IN PARTITION 2`，两分区都能看到两条 CLEAR。不要用同一列连清两次作为唯一用例，`AlterCommands.cpp:2322` 的验证会移除已验证的列名。
- **后果**：`IMergeTreeReader.cpp:76–82,97–109`、`MergeTreeReaderCompact.cpp:78–86`、`MergeTreeReaderWide.cpp:74–78` 不再读原列。`MutateTask.cpp:3787–3794,4122–4126` 虽按每条 AST 过滤真正要执行的命令，却在 `:4090–4109` 已单独取得错误的源转换。Compact 对 p=2 执行 DROP z 时还要读 y（`:828–862,4328–4339`），可把默认值写进新分片。普通合并同样经过 `MergeTask.cpp:960–973,1974–1979,3322–3327`。RMT `:1255–1266,2332–2367` 也按整条 entry 分区，不能把此处当成官方已完成的逐命令过滤。`f9-base:M:77–105` 已有混合命令缺口；本次修复没有封住。
- **最小改法**：不要再对有块号的 entry 无条件整组放行。逐条核 `command.clear` 的 `command.ast()->partition`；没有限定才属该条涉及的所有实例，有限定只接受已固化的 `ASTPartition::id` 与 `part->info.getOriginalPartitionId()` 相同。复用 `A:73–90` 的固定 ID 和 `D:9391–9402` 的处理语义，最好载入时取一次而非每个分片反复解析。保留同条中的真 DROP、RENAME 和需要的类型转换；不要拆成两次 Keeper 提交。`docs/2026-12-16-line-a-alter-mutations-design-r2.md:379–398`、`docs/review-openai-line-a-2.md:74–76` 早已给出这种组合；它们是旁证，结论来自当前代码。

### 2. 同名新实例、界线后写入、KILL：旧 CLEAR 会覆盖不属于它的数据（已核实）

- **FORGET 后旧版 ATTACH，F9 回归**：按 `T:268–282` 的 w1 模式，先让 p=1 有 `y=77` 的 v0 分片，DETACH 后保证该分区块号父节点仍在；对空的 p=1 做 `CLEAR COLUMN y IN PARTITION 1`，核条目确有 p=1 的块号，再 FORGET、ATTACH，保留历史（如 `finished_mutations_to_keep=0`）。`P:591–596,645–665,754–784,1174–1178` 保留 v0、重建块号节点并分新号。`M:233–248` **先**入全表 ALTER 索引，后面的 czxid 检查只保护按分区执行的索引；`:131` 又只比字符串。新实例的 77 被隐藏，随合并可永久清掉。`f9-base:M:192–203` 曾先过滤实例。同样适用于自动清理重建。真正从未出现过的新分区没有该键，本提交已修；普通新版本分片因 `M:129` 也不会中招。
- **同实例但新块，F9 扩大可达面**：同一分区里保留一条活动记录，另把带哨兵的 v0 分片 DETACH，做 CLEAR 后再 ATTACH。新分片的数据版本大于 CLEAR 的界线，`M:429–475,559–574` 不会为它执行旧 CLEAR，读却仍把它当待清列。另一条不依赖 ATTACH 的路径：s1 发 CLEAR，s2 本副本版本还低，**在 CLEAR 取号之后**向该分区取新号并成功写入旧结构。`I:613–614,656–658,725–747` 只核本副本，允许这个顺序。等 s2 升版后新值丢失。旧基线会检查公共结构且 `convertToCurrentStructure` 明确不把 `clear` 当真 DROP。`MergeTreePartInfo.h:79–81` 的数据界线与结构版本不是一回事。RMT `:2350–2367` 同实例也只看结构版本，不能据此推论 CLEAR 是结构转换。
- **KILL，既有**：两端 STOP MERGES，发 CLEAR `alter_sync=0`，确认结构已推进但尚未重写；KILL 对应未完成 mutation，等 `is_killed=1` 后新查。`M:849–879,231–248` 取消数据执行却继续给快照整条 entry；普通合并可继续把 y 清零。`X:417–423` 只核实际 mutation 的条目，不能保护读时夹带的 CLEAR。这里不是要回滚已重写分片，而是不能再清尚未执行的分片。RMT `StorageReplicatedMergeTree.cpp:8651–8674 → R:1317–1338` 移除对应索引；SMT 要留下真正的结构历史，不应连 CLEAR 一起留。见当前设计 `docs/2026-12-16-smt-core-official-design.md:621–626`。
- **最小改法**：如果仍要把 CLEAR 暴露给读时转换，除第 1 项外，必须同时满足未 KILL、同一分区实例、该分区有真实块号 B、`part.data_version < B` 且 B 未越过本次操作上界。实例信息应取快照同一代，不能把重建后的块号和旧 B 比，也不要对所有 ALTER 一刀切过滤。**更小的统一方案**见下节。

### 3. 快照忽略 `max_mutation_versions`，会把未来 CLEAR 提前用在旧操作上（F9 回归）

- `f9-base:M:545–566` 与 `R:2416–2435` 在区分 ALTER 前检查分区上界；现在 `M:592–604` 完全不读这个参数，只在 `:606–617` 的普通 mutation 循环读。上界不是只有 SELECT 才用：`MutateTask.cpp:4090–4109` 传目标 mutation 版本，`L:171–196,215–221,283–294 → D:13096–13108` 传轻量 UPDATE 预留块号。`D:677–679,724–738` 即使 `need_data_mutations=false` 也会纳入 DROP_COLUMN。
- **触发序列（时序推断，路径已核）**：Compact 表设 `replicated_max_mutations_in_one_entry=1`，暂停两端合并。先建较早的 `ALTER UPDATE x=x+1 WHERE 1`，再 `CLEAR COLUMN y`（x 与 y 无依赖，避免 `D:12231–12307` 的同列保护），等 CLEAR 结构已应用，恢复调度。`M:487–547` 首轮只到 UPDATE 的块号，`X:238–259` 普通 UPDATE 可以在当前较高的结构版执行。`MutateTask.cpp:828–862` 重读未改的 y 时却吃进未来 CLEAR；若在首轮执行中 KILL 后一条，首轮提交只检查 UPDATE，仍可永久写入 0。可用 `mt_mutate_task_pause_in_prepare` 配合目标版本和分片日志确认分批，不能只以同步全部完成后的 0 为验收。
- 更直接的读序验证：轻量 UPDATE 先分号、停在 `L:184`，之后 CLEAR y 分号并应用结构；关闭查询共享结构缓存，让 UPDATE 用到较新结构，计算 `x=y`。旧 UPDATE 应读 CLEAR 前的 y；当前可把 0 写入不应清除的 x。`Q:487–518` 只让后面的物理变更等待前面补丁结束，不会保护补丁读取的值。此例要核快照实际版本和补丁确已发布，若被写护栏拒绝则未命中。
- **最小改法**：恢复数据操作的上界，不把 `max_mutation_versions` 的过滤错误扩大到跨实例仍然需要的真 DROP/RENAME。保留原本 znode 全局顺序，块号只和本分区的数据界线比。`READ_COLUMN` 另见下表，不能凭“是 ALTER”就绕过所有执行边界。

**对 1–3 的首选修复**：在 SMT 的读快照统一只把真正的结构命令送入 `AlterConversions`，**不把 `clear=true` 作为读时 DROP**；实际 CLEAR 保留在 `by_partition`、`getCommandsForPart` 和 `MutateTask`，保留现有 ALTER 顺序、锁、完成判定、同步等待。这样物理执行前旧行仍是旧值，物理执行后才是新值，符合异步数据变更；也同步解决下述旧索引与 KILL 问题。先验证 Compact/Wide、依赖物化列和投影的真正 CLEAR 确实由 `MutateTask.cpp:710–732,953–958`、`MutationsInterpreter.cpp:1553–1597` 完成。**若产品要求待执行时就读到清零结果，这个方案有可见时机差异**，则用上面逐命令＋实例＋块号＋取消＋上界的完整门，并让索引/投影和普通合并遵守同一规则。不要仅把 `contains` 换成一次 `partition` 比较，也不要整条从结构索引删除。纯 CLEAR 当前在 `A:475–488,555–572` 仍建有 alter_version 的条目，和设计表 `:634` 的分类不完全相同；本轮不要求更改节点格式。

## 必须改：同类漏转换及数据复活

### 4. 旧分片跨多次同名变化，RENAME 与 DROP 的列身份没串起来

- `M:100–151` 排序是正确的，但 `AlterConversions.cpp:197–217,291–309` 把 RENAME 记映射、DROP 仅记命令当时的名字。`IMergeTreeReader.cpp:79–82,97–109,355–362` 和 `MergeTreeBlockReadUtils.cpp:103–117` 先把当前名映回旧物理名，再按物理名查 dropped 集合。
- **触发（静态可推导）**：v0 `a=77` DETACH；依次 `RENAME a TO b`、`DROP b`、`ADD b UInt32 DEFAULT 9`，留住历史后 ATTACH。快照得到 `b→a`、`dropped={b}`。读 b 找到物理 a，a 不在 dropped 集合，旧 77 复活而不是 9。更简单的 `RENAME a TO b` 后重新 ADD a 也要验：不能让新 a 和 b 都读同一物理 a。`T:273–282` 测的是重命名 v、删除另一个 a，不覆盖同一列。属于共用转换模型已有边界，F9 把它带到无块号和重建实例的旧分片。
- **最小改法**：对单个旧 part 的结构历史按顺序合成**当前列到原始物理列**的映射，真 DROP 要终止该次列身份，不能让后续同名 ADD 继承已死的映射；或遇到无法无歧义表达的旧历史先拒绝 ATTACH/转写后发布。不能简单把所有 rename_from 加入 dropped，否则正常读取目标列也会丢。用上述值在两端、合并、重启后复验。

### 5. 普通 mutation 克隆或只改部分列，就把未转换的旧分片标成当前版（既有共用路径，SMT 可确定触发）

- **最短序列**：复用 `T:268–282` 的 w1，确认旧 v0 ATTACH 后 `v2='sentinel'`。不要合并；在该分区只保留这个分片，发针对其他列且无匹配的 `ALTER TABLE … UPDATE x=x+1 WHERE k=999`（额外准备普通 x 列，保持 WHERE 非常量），等 mutation 确实产出新版本。`MutateTask.cpp:4194–4243` 对零命中克隆，`.keep_metadata_version=true` 只保留现有文件。`StorageSharedMergeTree.h:88`、`MergedBlockOutputStream.cpp:473–479` 表明 SMT 根本不写该文件；`P:767–770` ATTACH 时也把它删掉了。`D:11467–11481,11541–11545 → IMergeTreeDataPart.cpp:2544–2561` 克隆加载时回退到当前表版。`X:300,383–389` 直接用结果版本发布，`S:2002–2005` 另一端也按此版加载。此时物理列仍为 v，`M:129,596` 不再补 RENAME，v2 变默认值。RMT 通常有文件，不能把 keep 标志当 SMT 也已保版的证据。
- **另一条**：Wide、Full 存储，DETACH 旧 `a=77`，DROP a、ADD 同类型 a DEFAULT 9、ATTACH，读回 9 后只 UPDATE x。`MutateTask.cpp:896–969,1001–1058` 只从本次文件命令收集 DROP，额外补的是 rename map，不是历史 dropped 集；`:518–532,1270–1338,3201–3235,4393–4400` 可原样硬链 a，结果却标当前版，旧 77 重现。此分支要求确属部分列改写，不能用 Compact 全重写代替。
- **最小改法**：未改内容的 clone 显式传递源分片的 metadata_version，内存对象和 Keeper 一致；部分改写若仍有结构差异，必须物化相应 DROP/RENAME 或改走完整规范化重写再抬版本。不能一概把部分改写也标旧版，已落实的转换不能重复。用 `system.parts` 名称/版本及 Keeper PartRecord 证明真发生了克隆或部分重写。

### 6. ATTACH 的历史检查只能挡“先删后挂”，挡不住“先挂后删”（既有截断竞态）

- `M:914–951,967–989,1012–1030` 先扫副本、active、outdated，删除时检查 entry 和 replicas；`P:788–817` ATTACH 只 Check 历史条目，不改它的 version，却会 Set `alter_partition_version`。两边没有互斥。`OutdatedPartsQuorumThread.cpp:380–389` 也没有跨副本串行锁。
- **触发（并发推断）**：v0 DETACH，RENAME v1 已完成，再有足够后继条目使 v1 可截断；所有副本已升、旧 outdated 已清。截断扫过该分区时为空，随后 ATTACH 检查 v1 成功并放入 v0，最后截断仍按未变的 entry version 删除 v1。下次刷新/重启后旧列找不到。这里不是“挂之前历史已清”的已知限制，而是挂时已确认存在的历史在发布后被错误截断。
- **最小改法**：沿用 `P:155–165,788` 现有 `alter_partition_version`，在扫分片前取 stat，截断删除 multi 加相同实例和版本检查，变化放弃本轮；ATTACH 先查到名字、再取值时遇 ZNONODE（`P:804–805`）也不能直接当不需要该历史。已经在列举前截掉的历史另列已知限制，不宣称这个检查能找回它。

### 7. 跨表复制、MOVE、备份恢复直接搬旧物理内容，目标表没有源表的转换历史（既有，F9 旧结构写入扩大场景）

- **确定性的验证序列**：源表 v0 `a=77` DETACH，DROP a，ADD 同类型 a DEFAULT 9，ATTACH，留住历史并先确认源 SELECT 为 9、PartRecord 仍为 v0。目标表按当前结构建空表。`P:1310–1322,1352–1361,1405–1416` 的 ATTACH FROM/REPLACE 和 `:1461–1473,1522–1532` 的 MOVE 只检查两张表当前元数据是否相容（`D:11324–11380`），硬链旧文件后直接贴目标表当前版本；目标旧值 77 会复活。MOVE 还会移除来源。`StorageReplicatedMergeTree.cpp:9416,9708` 也指定目标版，不证明 SMT 可丢弃源表尚依赖的读转换。
- **备份同一例**：`S:2907–2916,2927–2970,3002–3007` 和 `D:8876–8928` 备份分片文件并另外收集变更，不执行 SELECT 转换。`D:9114–9117,9202–9208` RESTORE 排除 mutations 和版本文件，`S:3069–3088 → P:602–606,767–784` 无文件时取目标当前版。新表没有旧 DROP，恢复会读到 77。也可用旧 RENAME 哨兵验证漏列。这不是要求重放未完成的普通 UPDATE；`test/step13-backup-restore/step13_backup_restore_test.sh:139–154` 对普通 mutation 的原有预期不变。
- **最小改法**：这些出口在把源记录改贴目标版本之前，按源表历史确认没有未落实的结构转换；有则先规范化分片，短期可明确拒绝并要求先物化。不要把源版本数字直接复制到另一张表，也不要仅检查两表 schema 相同。不需要新增 Keeper 节点。

## 其余命令及调用点复核

| 路径 | 判定、依据 |
|---|---|
| 单条 CLEAR COLUMN | `tests/queries/0_stateless/01114_clear_column_compact_parts.sql:4–9` 的 p2 没有 p1 的 B，`M:131–140` 会排掉 CLEAR；后续全表 CLEAR 仍有号，升版后新写的分片不再重放。**只放行该窄场景**。 |
| CLEAR INDEX / PROJECTION / STATISTICS | `AlterCommands.cpp:1566–1574,1681–1702`、`MutationCommands.cpp:227–260,336–350` 保留 clear 和命令类型。`AlterConversions.cpp:156–170` 不支持这三类读时转换，`D:667–682,724–738` 不会添加它们；物理路径 `MutateTask.cpp:3787–3794,4122–4126,699–703,933–938,1618–1653,1789` 逐命令核分区。即使仅作混合条目的另一命令，也会扩大整条的块号集合，不能以此给同条 CLEAR COLUMN 放行。未发现这三种本身通过新快照跨分区删文件。 |
| 普通 UPDATE/DELETE、MATERIALIZE、TTL、APPLY、REWRITE | `InterpreterAlterQuery.cpp:194–268` 分段；`A:283–316` 普通条目非 ALTER，`M:236–249,606–624,143–149` 仍按实例、数据版本、上界；`MutationsInterpreter.cpp:337–368` 还拼分区谓词。`AlterCommands.cpp:2594–2604` 附加 MATERIALIZE_TTL 本身不在读时支持列表，但会使同批按全分区取号。没有把普通数据命令改成全表按结构版本执行。 |
| RENAME、真正 DROP、MODIFY | 仍必须按 `part_metadata_version < alter_version <= snapshot.metadata_version` 跨新分区转换。`M:100–118,151` 按顺序节点排序、反转恢复命令顺序，不把块号与结构版本直接比。`READ_COLUMN` 仅 `need_alter_mutations` 时进入；`AlterConversions.cpp:218–222,261–264,418–432` 用 mutation_version 决定 UPDATE/补丁先后，无分区时 `M:104` 用 0，同名旧实例却会拿旧块号。**推断**：旧实例大块号可能把新实例的补丁放在 MODIFY 之前；跨实例应按已过历史而非旧 B 排序。没有独立确认可返回错值的类型组合，不另列必须改。 |
| 查询、裁剪和计数 | `S:1383–1390,2140–2143 → D:13088–13108,12350–12378 → MergeTreeReadPoolBase.cpp:220–268`，基础 part 和 patch 都取同一快照。`ReadFromMergeTree.cpp:1438–1489` 是估读，`WhatIfEmpiricalEstimator.cpp:136` 是估算。`M:157–167 → D:740–749` 只收更新列名，不执行 CLEAR。**若保留读时 CLEAR**，`AlterConversions.cpp:172–191,214–217` 不把 y 加入更新列，`MergeTreeDataSelectExecutor.cpp:786–792,1179–1189,1242–1254` 的旧 minmax `[21,22]` 可剪掉 `WHERE y=0`，而全扫得 0；`projectionsCommon.cpp:108–116`、`D:13578–13605` 也不把 CLEAR 当 data。建议用 `04051_clear_column_rebuild_dependencies.sql:52–90` 的索引对比加 STOP MERGES 窗口；首选方案不再对未重写分片虚拟清列，可避开该不一致。 |
| 普通合并、变更、接管 | `Q:124–129,480–518,588–600,659–728,857–870`、`MergeCoordinator.cpp:451–460`、`M:1400–1428`、`DistributedMergePredicate.h:121–144,201–202` 仍按分区界线选择，不会靠选块修复错误的源转换。`X:211–259` 防来源版本超前，`:373–425` 核来源和实际 mutation 条目，不核普通合并快照中的数据命令。`MergeTask.cpp:664–676,728,960–973` 即使 `need_data_mutations=false` 也会消费元数据 DROP。`MutateTask.cpp:4090–4126` 的两个命令来源必须分开看。 |
| 补丁 | `L:171–221,283–297` 设原分区上界，`SP:85–100,137–146,242–264,283–287` 记录原分区数据版本和实际基表结构版。`M:86–90` 的 isPatch 只关闭普通数据分支，不会屏蔽 CLEAR；`D:12360–12375` 再取 patch 命令。`PatchPartsUtils.cpp:482–509,542–554` 有补丁上界，不等于有 ALTER 上界。另有**推断**：`MergeTreeDataMergerMutator.cpp:453–456` patch-patch 用合成元数据，`X:384–386` 却记当前表版；若旧列补丁在 RENAME 后、基表重写前合并，`AlterConversions.cpp:464–478` 可能不再映回旧列。需验证是否能排到该次合并，未列确定缺陷。 |
| 追赶、完成与截断 | `M:1042–1069,1090–1104,1182–1204,1272–1306` 仍按结构版本及首个未完成阶段推进；`SharedMergeTreeRestartingThread.cpp:245–282`、`SharedMergeTreePartsUpdater.cpp:172–211`、`SharedMergeTreeConsistency.cpp:47–67` 负责刷新，`S:2002–2005` 从 Keeper 还原版本，均不替读快照过滤。`M:429–475,660–675,699–708,781–827` 按真实分区实例、锁和数据版本判定；新分区无须执行历史数据阶段。`M:187–196,252–263` 及 `S:1549–1559` 是统计，不是执行凭证。`M:884–1030` 保留所有注册副本、active/outdated 最低结构版本；普通写依靠 `I:725–747`，ATTACH 例外见第 6 项。未发现本次过滤本身使完成条件永久等待。 |
| CHECK | `S:2688–2742` 直接检查物理 part、校验和及投影，未走 ALTER 读转换；可以在逻辑读错或已把错误默认值合法写盘时仍通过。不能用 CHECK OK 替代逐行比对。 |

## cl9 测试意见

`T:478–487` 两副本非零哨兵和最终全表 CLEAR 后新写 23 的预期正确。`:481` 实际由 `A:654–667` 的 alter_sync 等待，不应以 mutations_sync 证明命中待做窗口。`:483–484` 未核 OPTIMIZE rc、源 part 数和结果身份；后台可能在 CLEAR 前已把两个 p2 part 合成一个，`count()=1` 不能证明本次合并使用过该快照。建议先限制自动合并、核两源及版本，再执行显式合并，核结果名称/level 或合并日志，双端及重启后比值。每个 ALTER/INSERT/OPTIMIZE 独立验 rc。

优先新增四组：① STOP MERGES 下混合 CLEAR+DROP、两条不同分区 CLEAR，读旧分片后放开并核 Compact/Wide；② 未执行的 CLEAR 被 KILL 后应保留非默认值；③ DETACH→CLEAR→可选 FORGET→ATTACH，另测旧版晚写块号在 B 之后；④ 在 w1 上接零命中 UPDATE、Wide 局部 UPDATE、跨表复制、备份恢复，核 `sentinel`、同名新列默认值和物理 part 确有切换。与 `01114` 一并复跑 `00446`、`04049`、`04051`、`01281`、`03305`、`03526`。最后一提交只动了 M 的取命令分支，不应把上面所有既有问题都记作它新引入。
