# 第 5.7 节分歧裁决（2026-12-16）

**最终立场：折中。** 对第一点，坚持不把 DROP、TRUNCATE、DETACH、OPTIMIZE 四类的 `alter_sync=2/3` 一概降成 1。对第二点，同意 agy：把 `mutations_pointer` 定为本副本已应用的连续完成进度，变更成功等待用 Keeper watch，不做逐副本 HTTP 轮询。这是我们选的实现，不是已证实的官方协议。

已对照 `review-agy-replica-visible-2.md:11–32,48–89` 和 `review-openai-replica-visible-2.md`。以下 R 为 `src/Storages/StorageReplicatedMergeTree.cpp`，测试编号位于 `tests/queries/0_stateless`，`web/NN` 位于 `docs/official-sources/web`。只读核验公开源码和资料，未运行测试，未取得私有 CI 名单或执行报告。

## 1. 跳过说明是官方痕迹，但要按它实际说的范围使用

- **00623 是强烈且具体的反向痕迹。** `00623_replicated_truncate_table_zookeeper_long.sql:1–2,12–28` 写 `require sync replica, added new test`。前后 INSERT 都有 SYNC，唯独 `TRUNCATE ... replication_alter_partitions_sync=2` 后直接查两台；`.reference:4–5` 要求两台均空。足以否定“我们已经证实官方 SMT 在此场景一定等到第二台立即可读”的说法。**不足以证明**现在 26.8 将 1/2/3 全部合流，或返回条件恰好是“提交并刷本机”。替代测试未公开，标签也没有说明等待的是哪个内部阶段。它更不能外推到 OPTIMIZE。
- **00502 是同步行为有差别的直接痕迹，不是每条命令行为的直接证明。** `00502_custom_partitioning_replicated_zookeeper_long.sql:1–4,19–29,47–57,102–112` 一份测试既查 OPTIMIZE 后第二台的 `system.parts`，又查 DETACH、DROP 后的聚合。`different synchronization` 没指出是哪条断言失败。不能将一次整文件跳过拆成三份独立反证。`00446_clear_column_in_partition_zookeeper_long.sql:1–6,36–57` 也有类似说明，却涉及变更；按同样推法会连 `mutations_sync` 的语义一起误判。
- **01581：有标签 `long, replica`，没有 `no-shared-merge-tree`，也没有 `no-object-storage`。** `01581_deduplicate_by_columns_replicated_long.sql:1,11,14–20,28–51` 的两张表是可替换的新语法 RMT。仅 OPTIMIZE 之前同步，随后副本 1 执行 FINAL DEDUPLICATE，副本 2 直接查，`.reference:10,27,42` 同一键计数 3→2→1。它比 00502 更单一，但检查的是**数据去重结果**，不是两台 `system.parts` 瞬间完全同构。两种断言不是同一个命题。00502、00623 不能推翻这一正向旁证；反过来，即使 01581 跑过，没故意卡住副本 2，也不能凭一次读到新值证明存在等待屏障。
- **是否真的跑过 SMT？不能确认。** `tests/clickhouse-test:2868–2882` 的 `--cloud` 因 `replica` 跳过 01581；`:270–272,321–322,520–530,2996–3002,3921–3939` 的 `--replace-replicated-with-shared` 是另一条路径，有 Keeper、允许 long 且未被名单排除时可以替换；`:2932–2937,2952–2958,6204–6209,6477–6478` 还有过滤，公开仓没有 `queries-no-private-tests.txt` 可核实。故“没有 no-shared 标签＝在 SMT 跑过”不成立。agy 列的 `01532_execute_merges_on_single_replica_long.sql:1` 反而有 `no-object-storage`，替换模式会开启 S3，因 `tests/clickhouse-test:3036–3041,7635–7636` 被过滤。`00721:19–23` 主动加 SYNC 只证明测试主动同步，不证明必须如此。

**取舍**：26.8 `src/Core/Settings.cpp:1002–1017` 明列 ALTER、OPTIMIZE、TRUNCATE，2 等所有、3 等活跃，并确认旧名是别名。后版 `web/31:48–63` 仍明确 SMT 2/3 等副本，明确免等的只有 REPLACE PARTITION、ATTACH PARTITION FROM、MOVE PARTITION TO TABLE（`web/04:150`）。`ProfileEvents.cpp:1398–1399` 只有同步/异步两个计数器，不能据此推出同步内部不分等待对象。R:6720–6726,7461,7496–7525,7730–7786 是同类依据，不把 RMT 队列移植给 SMT。

因此，**实现按公开设置保留 2/3 的目标范围，副本应用点标推断**：OPTIMIZE 等本次结果或已覆盖它的后继可查，不要求物理布局相同；DROP、DETACH、TRUNCATE 等本次删除边界已应用于新查询，不等物理清理。TRUNCATE 的官方实际行为最不确定，对用户明确说不能保证私有版跨副本立即读空；需要官方环境强读时仍建议在读端 SYNC 或顺序读。若只取“提交＋本机刷新”，必须承认这是选择了特定跳过标签的解释，而不是另有源码证明，尤其没有证据把 OPTIMIZE 也改为 1。

## 2. 变更等待：同意改用 `mutations_pointer`，但不是看到任意已完成序号就推进

`web/60:167,175,186,196` 是旧实例的 Get/Create 痕迹，只证复数节点名，不证内容、推进时点或该目录只有两种进度。第七稿 L612 “只表示装载”与 agy 的“已经应用”都是推断。**后者更贴近公开同类代码，也更简单。** `ReplicatedMergeTreeQueue.cpp:2534–2557,2570–2616` 复核在途块、完成后才 Set 单数 `mutation_pointer`；R:809–855,8619–8643 用 watch 等目标副本指针，同时复核本地状态。`Settings.cpp:5071–5081,5094–5104` 的 2/3 要区分全部与活跃，`01090_zookeeper_mutations_and_insert_quorum_long.sql:16–21` 和 `.reference:1–3` 的预期是两台都读到 9、未完成数 0。无需 HTTP 问同一事实。

建议替换 L612、654–657 的变更部分：

1. 条目加载进度只在内存保存。对外 `mutations_pointer` 表示**从头到该条目没有尚未满足条件的变更**。每个副本只在共享执行完成，且自己对受影响分区已实际切换到结果、覆盖后继或后续删除边界后推进。没加载过来源的滞后副本也可能“没有旧片”，不能用这一条单独确认。一次 Set 可跨过一批连续完成的条目；不同分区 M2 先完成不能越过仍未完成的 M1。代价是后续不相干变更可能多等，不能宣称每个目标都能独立立即返回。
2. 等待方先查目标是否失败或被 KILL，再按 1 本地、2 全部、3 活跃等指针。KILL 结束可以让进度前移，但被杀的目标不能因指针越过就报成功。启动、重连时先确保恢复的本地视图不早于已公告进度，再把该副本当作已应用；旧会话不能覆盖新进度。截断不能让仍需等待的目标失去判定依据。`StorageSystemMutations.cpp:100–112` 明说 KILL 不等于立即完成。
3. **修正 agy:57**：R:809–816 的 warning 是记入失活集合，不是跳过后返回成功；`:913–917` 最终抛 `UNFINISHED`，后台继续。模式 3 才排除失活。带重写的结构 ALTER 按 R:7210–7221 先等结构、再按 `alter_sync` 等对应变更。
4. **零 HTTP 能解决的是成功等待，不是全部故障信息。** 第七稿 L597 把失败仅存 worker 内存，单个进度值无法传递远端失败原因。R:749–763 还明确指出不执行任务的副本无法从本机观察远端失败。不要把停滞当成功或伪造失败；保留取消、关机和未完成路径。若要求同步等待者及时收到该次远端失败详情，这件事仍需另有依据，不能声称一个指针已等价替换所有错误传播。

**最小变更范围**：纯结构和变更成功等待走现有 Keeper 节点，不再通用 HTTP 巡问；三种跨表命令不等远端。普通 OPTIMIZE、DROP、DETACH、TRUNCATE 没有对应变更条目，不能借 `mutations_pointer` 假装确认。保留其 2/3 等待语义与一个可替换的应用确认接口；若当前只能用已有 interserver 通道，按目标副本一次等待本次操作，不做逐片反复轮询。该通道不是官方实证。要推翻这一取舍，最有价值的是找到 `00623` 替代测试或官方 SMT 在副本 2 停止虚拟更新时的结果，而不是继续按跳过标签数量投票。
