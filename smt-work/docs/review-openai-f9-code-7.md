# F9 第 7 轮复审：CLEAR、旧结构分片与截断（2026-12-22，北京时间）

**不放行。最新 HEAD 已修掉两处提前返回；不是这两个判断还漏 CLEAR。** 仍有可构造的错误结果：待执行 CLEAR 与旧跳数索引不一致；FORGET 后的旧分片在同名列复用时能读回已删除的值；跨表 REPLACE 在未加载源分片的副本上能把旧物理列当新列复制。另有 ATTACH 列举历史与读值之间的截断窗口。下面把本轮改动、共用代码已有边界和 SMT 独有触发条件分开。

## 范围与证据

开始检查时 `f9-r2` 为 `3fdf09e0a`，过程中新增 `4375f7584` 和 `cv0`，已补审，**以下按 `27bfa79c6..4375f7584`**（3 文件 +101/−30）。`git diff --check`、`bash -n test/fix-full/fixfull_test.sh` 通过。25 组全过、fixfull 162/0 是交办给出的 r5 结果，不是本轮重跑，也不能据此认定新提交和 cv0 跑过。未编译、未跑 SQL。已核实指代码控制流，下述对照结果是静态推演，不冒充 SMT/RMT 实测。

缩写：M=`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp`，P、A、X、Q 分别为同目录 `SharedMergeTreePartitionCommands.cpp`、`SharedMergeTreeAlterMutations.cpp`、`SharedMergeTreeMergeMutateTask.cpp`、`SharedMergeTreeMergeSelectingTask.cpp`。D=`src/Storages/MergeTree/MergeTreeData.cpp`，RQ=`src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp`，R=`src/Storages/StorageReplicatedMergeTree.cpp`，S=`src/Storages/StorageSharedMergeTree.cpp`，T=`test/fix-full/fixfull_test.sh`。

## 必须改

### 1. 待执行 CLEAR 已经改变读值，但 `WHERE y=0` 仍可被旧 minmax 排掉

**已核实**：`M:655–675` 按块号纳入 CLEAR，`:167–171` 交给 `D:724–738`，`AlterConversions.cpp:214–217` 只写 `dropped_columns`，不写 `all_updated_columns`。`D:13589–13607` 只增 `num_metadata`。`M:199–208` 对纯 CLEAR 也直接返回空更新列集。跳数索引实际用的是另一处 `MergeTreeDataSelectExecutor.cpp:1176–1189,1242–1259` 的逐分片 `getAllUpdatedColumns()`，`:786–792` 集合空即允许使用。**只修计数或只修 `getColumnsChangedOnFly()` 均不够。**

**触发**：按官方 `04051_clear_column_rebuild_dependencies.sql:52–90` 建有 `INDEX iy y TYPE minmax GRANULARITY 1` 的表，y 为无显式默认值的 UInt32，已有数据全是 11、21，确认索引已写。两端 STOP MERGES，`CLEAR COLUMN y SETTINGS alter_sync=0`，等本地结构版本已推进且未物化。比较 `SELECT count() FROM t WHERE y=0 SETTINGS use_skip_indexes=0` 与同一查询设置 `use_skip_indexes=1,use_skip_indexes_on_data_read=0`，禁用查询条件缓存并看 EXPLAIN 确认使用 iy。全扫由 `IMergeTreeReader.cpp:97–109` 跳过原值，应为 2，旧索引区间排除 0 则为 0。`MergeTreeData.cpp:5843–5857` 与 `MergeTreeSettings.cpp:2370–2379` 默认 REBUILD 允许该 CLEAR，数据阶段尚未运行，不能靠事后重建修复此时的查询。

**本轮差异**：初始 v0 源的这个问题共用层也有；另可用下文 cv0 的分批办法，Wide、Full、只 UPDATE z、保留原 y 索引。待第一批把物理结构版抬到 CLEAR 版，而数据版仍在 B 以下，SMT 本轮显式继续隐藏 y，RQ:2345–2367 对同版分片不再给 CLEAR。SMT 此时要保证两种计划都看到 0，不能把 RMT 的结构早退和新的数据可见性各用一半。此项是同一快照两种执行计划返回不同行数，不是建议改异步可见时机。

**最小改法**：保留 CLEAR 读时可见，在实际收到 `DROP_COLUMN && clear` 的转换对象中同步登记被改列，让读索引走已有失效判断；SMT 快照的变更列集合也要包含筛过分区的 CLEAR。检查统计裁剪、投影、Top-K 等按 `hasDataMutations` 短路的入口（`MergeTreeDataSelectExecutor.cpp:858–863,944–961`、`projectionsCommon.cpp:108–116`），不要把真 DROP 全算成数据 UPDATE。若动共用层需先按官方文件规则审批。

### 2. 上轮第 4 项有 SMT 与 RMT 结果不同的序列：先 FORGET，再 RENAME → DROP → 同名 ADD

**触发**：单副本即可；保留历史，关闭自动空分区清理。建 `(p UInt32,k UInt32,a UInt32)`，分区 p、排序 k，写 `(1,1,77)`。DETACH 分区 1，等本地包括 outdated 在内的分片清空，**在所有 ALTER 之前** FORGET 1，确认 `block_numbers/1` 不存在。依次做 `RENAME COLUMN a TO b`、`DROP COLUMN b`、`ADD COLUMN b UInt32 DEFAULT 9`，确认 RENAME/DROP 条目都没有分区 1 的块号，最后 ATTACH 原分片。用 `SELECT k,b`，避免只读缺失列的特殊路径。目标是 `(1,9)`。

- **RMT**：`R:8458–8475,6814–6854,7128–7137`、`EphemeralLockInZooKeeper.cpp:182–193` 表级操作只给当时存在的分区分号。`RQ:1261–1266,2332–2336` 对此分区没有两条命令。旧 part 只有物理 a，现有 b 不存在，按默认表达式补 9（`MergeTreeBlockReadUtils.cpp:100–117,140–155`）。这里不是说 RMT 对所有旧 ATTACH 都正确，只对这个无号序列作对照。
- **SMT**：`P:765–784` 保留 v0；`M:138–151,175–182,640–653` 无号仍返回两条结构转换，只把比较用块号置 0。`AlterConversions.cpp:197–217` 产生 `b→a` 和 `dropped={b}`，`IMergeTreeReader.cpp:79–82,355–362,97–109` 先把 b 还原为 a，再问 a 是否被删；答案为否，读出 77。`MergeTask.cpp:960–973` 还会将其按新版落盘。这正是全表结构索引扩大触发面的例子；`T:268–282` 操作的是两列，不会撞到。

**最小改法**：在 SMT 汇总当前 part 的结构历史时，真 DROP 要终止此前以该列为目标的重命名映射，按原始物理列身份处理，不能沿用已被删除的 b→a；不要在 DROP 之前失去正常链式重命名，也不能把所有 RENAME 源统一标成 dropped。若暂不能表达该链，先对确需该链的旧 ATTACH 显式拒绝，不要默默读旧值。验收加 `k,b` 双端、合并及重启，保留单纯 RENAME 正例。

### 3. 上轮第 7 项中 REPLACE 有 SMT 独有入口：本机源为空，RMT 拒绝，SMT 覆盖目标并复活旧值

**触发**：参照 `test/step7-partition/step7_test.sh:191–202`。两台先建空源和有哨兵行的目标。s2 `SYSTEM STOP FETCHES src`，确认 s2 本地源分区一直无 active part；s1 写源 `a=77`、DETACH，DROP a 后 ADD 同类型 a DEFAULT 9，再 ATTACH v0，历史保留；等 s2 当前结构也已是新版，核 s1 读 a=9、Keeper 记录仍为 v0、s2 本地源为空。两表当前结构一致，目标无补丁，执行 `ALTER TABLE dst REPLACE PARTITION 1 FROM src`，**不要**打开 `allow_replace_partition_from_empty_source`。RMT 对照可在 s2 尚无该分区时停 FETCHES，确保本地源确为空、结构已追平再执行；s1 用本地 DETACH 目录 ATTACH。

- `R:9290–9315` 从本地 `getVisibleDataPartsVectorInPartition` 取空集合，默认 `Core/Settings.cpp:4717` 为 false，报 BAD_ARGUMENTS，目标不变。`R:9416` 的目标版本克隆根本没执行。
- SMT 的 STOP FETCHES 只挡新 part 加载（`S:2155–2161`、`SharedMergeTreePartsUpdater.cpp:1004–1007`），不挡结构更新。`P:1312–1322` 只核曾加载过及当前 schema，`:450–485,1352–1367` 直接从 Keeper 取到未加载的源，`:1392–1416` 同一事务覆盖目标、硬链旧文件、标目标当前版本。没有源表 DROP 历史，目标可读到 77 而非 9，同时原目标行已移除。这个差异在于**取源集合**，不是共用克隆函数本身。

**最小改法**：保留 SMT 允许远端取源的能力；在构造目标发布前，对来源 PartRecord 落后于源 schema 的记录核实未物化的结构转换，涉及 DROP/RENAME 等不能直接换标时要求先物化或拒绝，复用现有来源记录 CheckStat，别把源表版本号搬到目标表。MOVE/ATTACH FROM 复用该判断。对相同旧文件已在两端加载时，以及单纯备份恢复，我未证明 RMT 比 SMT 更正确，不另列必须改。

### 4. 上轮第 6 项只修了一种顺序：ATTACH 已列到历史却在取值时忽略 ZNONODE

`M:975–977,1092–1097` 已修“截断扫过空分区，ATTACH 先提交，然后截断再删”。反过来，`P:754,788–810` 先读分区命令版本并列到 RENAME v1；在 `getChildren` 和 `tryGet` 之间，另一副本执行 `M:1084–1097` 删除 v1。截断只 **Check** `alter_partition_version`，没有 Set 它；`P:804–805` 收到 ZNONODE 直接跳过，因此没有为 v1 加 Check，随后 ATTACH 的 Set 仍能成功。表已从 v0 的 v 改为 v2，旧分片挂回后下一轮刷新不再有映射，哨兵变默认值。这不是列举之前就缺历史的既有使用限制。**并发交错为推断，检查方向及漏项已核实。**

**最小改法**：`P:804–805` 对已列到、随后消失的记录按 `:821–824` 同样中止此次旧版 ATTACH，不能在内部重新列举后默许缺项；或在列举前读 mutations 根 stat 并在发布时核对（截断会 Set 根）。后者会扩大冲突范围，优先前者。无需新增节点。

## 本轮重点核对：放行的部分

1. **提前返回已修。** `3fdf09e0a` 的 `M:127` 和 `:631` 确实会漏；`4375f7584` 已改。`M:268,281–295` 计算 `has_clear_for_reads`，`M:635–638` 两个 need 都关、所有 part 都是当前结构版也必须在没有 CLEAR 时才快退。`M:127–129` 还要当前原分区无候选才快退；`:167–174` 先处理 CLEAR 再看两个 seen，循环不再提前 break。**结构已是当前版、数据版 d<B、结构快照已见该 ALTER、未越上界且实例和范围匹配时，普通全扫会读缺列默认值，UInt32 无 DEFAULT 才是 0。** d≥B 不清。无需回退到“读时完全不体现 CLEAR”。`04329_array_tuple_fill_missing_column_bad_cast.sql:14–32` 和 `.reference:3–5` 支持这个方向，但它实际是普通 MergeTree、开启 `apply_mutations_on_fly`，不是同版 SMT 窗口的直接测试。
2. **筛选与计数。** `M:79–100,275–294,640–682` 分别对结构子集和对应分区 CLEAR 子集调用 `needIncludeMutationToSnapshot` 并计数；`D:667–682,724–738` 对 DROP_COLUMN 不依赖两个 need，`AlterConversions.cpp:156–170` 对其它 CLEAR INDEX/PROJECTION/STATISTICS 不加入读转换。混合命令全表 DROP 不再让另一分区取得 CLEAR。`M:657–674` 先看 B≤max、B>分区最小数据版，单 part 再比 d<B。`num_metadata` 可按分区重复计，但快照接口 `MergeTreeData.h:654–657` 主要判非零，和 `M:230–239` 表级统计不同，没发现因此重复执行。优化器看不到清列的问题另见 1。
3. **补丁。** `SharedMergeTreeSinkPatch.cpp:137–145,283–287` 存原分区 UPDATE 号及实际基表版；`D:12353–12367` 对基础和补丁分别取命令。`M:122,125,153–174` 用原分区，isPatch 不会把 CLEAR 跳过。旧补丁 d<B 清掉，晚补丁 d>B 保留，`PatchPartIndex.cpp:82–86` 只把比基表数据版新的 patch 提供给读者，因此有效的旧补丁 d<B 必有对应基础分片 data_version 更低，`M:663` 的分区最小值裁剪不会仅因没把补丁算进最小值而漏它。`M:144–150,685–687` 换实例后结构命令不再用旧 B 与新补丁排序。`M:399–413` 是最近一次刷新时的实例，不等于每个本地 part 的永久身份；`P:1174–1186,841–870` 与 `SharedMergeTreePartsUpdater.cpp:175–200,248–261` 的刷新并非同一次原子切换。建议补 FORGET 后立刻 ATTACH 的首读及下一轮对照，未实证旧索引能持续写坏，不另列阻塞。
4. **clone。** `MutateTask.cpp:4203–4243 → D:11543–11546` 在加载回退之后显式覆盖源版本，`X:383–389` 再发布，零命中不再伪装转换完毕。`R:5651–5673` 也会用 keep，正常有版本文件时同值。若只想修 SMT，建议加 `storesMetadataVersionInPartAttributes()` 条件，避免改变 RMT 无版本文件旧 part 的内存回退；未发现本轮正常路径因此丢值。
5. **上轮 5 后半、7 备份**：Wide 只改 x 的 `MutateTask.cpp:896–969,1270–1338,3201–3235,4393–4400`、`R:12000–12041` 与 `S:3069–3088` 调用的 `D:9114–9117,9202–9208` 仍有共用语义限制；对同样输入没有找到“RMT 正确、SMT 错”的独立证据，不在本轮要求修改。第 2、3 项分别有无分区历史和无本地来源的明确区别。

## 新测试

- `T:491–501 cm9` 正确覆盖混合和旧补丁。结构版到达不证明 s2 已加载 patch，先确认两端补丁可见、未完成变更存在。OPTIMIZE 要验 rc 和结果分片确实换代。`T:511–519 ck9` 建议先断言清零再 KILL，核 is_killed、两端值。`T:520–525 ca9` 是同实例晚 ATTACH，不是 FORGET；建议另设高 B、重建后小块号的用例。`T:528–533 cv9` 若 UPDATE 失败，原 v0 也会满足最后断言；核 rc、名字改变和数据版推进。
- **`T:502–510 cv0` 还没证明命中关键窗口**。STOP MERGES 时查的仍是 v0；恢复后 `M:533–586` 默认可将 UPDATE 和 CLEAR 放同一批（`MergeTreeSettings.cpp:823` 默认 10000）。200 次轮询可能从未看到中间产物。建议 `replicated_max_mutations_in_one_entry=1`，用 `SharedMergeTreeMergeSelectingTask.cpp:507–518` 的较早 UPDATE 锁或可控调度暂停第二批，核同一 active part 已带结构 v1、数据版恰为第一批、CLEAR 仍未完成，再比 `apply_patch_parts=0/1` 和索引开关。也可在第一批提交前停第二批分配。若没有窗口证据，只记正常完成，不记早退回归已覆盖。

优先验收：先做第 1 项两个查询计划对比、第 2 项无号旧列复用、第 3 项未加载源 REPLACE。均不需改官方文件即可先验证。第 4 项需控制列举与读值之间的时序。
