# 第 8 步：ALTER、变更、KILL MUTATION、轻量删除、TTL（北京时间 2026-12-18）

## 一、实施计划（第 1 稿，等协调方批准后再写代码）

依据：设计稿 5.7 全节、5.8、5.9 轻量删除段、5.4/5.6/5.12 与变更交互处、第 11 步表第 8 行、第 2/3 轮回归第 8 步项。R = `StorageReplicatedMergeTree.cpp`，Q = `ReplicatedMergeTreeQueue.cpp`。

**1. 结构：变更状态不塞进表类**
- 新建表级对象 `SharedMergeTreeMutations`（照 Q 里的变更部分和 `ReplicatedMergeTreeAltersSequence`）：持有已知条目、按分区的块号、ALTER 版本序列、本副本失败信息；对外给 `getMutationsSnapshot`/`getMutationsStatus`/`getUnfinishedMutationCommands`/`getMutationCounters`。官方痕迹只有函数名 `Mutations::applySharedData`（设计 5.7 传播），类内部划分【推断】。
- 条目格式 `SharedMergeTreeMutationEntry`：照 `ReplicatedMergeTreeMutationEntry` 字段，加 `is_killed`、`alter_version`、操作 ID（设计 5.7）。文本格式【推断】。

**2. 发起变更（照 R:8479-8618 `mutate`）**
1. 读 `mutations` 版本 V；`allocateBlockNumbersInAffectedPartitions`（R:6808，`CommittingBlock::Op::Mutation`）。
2. 一个 multi（带会话检查）：`Set(mutations, V)` + 建 `mutations/<顺序号>`；版本冲突放锁重来；multi 之后再放块号锁（R 的 `partition_block_numbers_holder.reset()`）。
3. 结果未知：栅栏后按操作 ID 在新条目里找自己，找到就是已建；找不到但可能已被截断 → 报结果未知、不重发（设计 5.7 第 3 条）【推断：按操作 ID 找】。
4. `IN PARTITION` 先换分区 ID 再存，在 SMT 私有代码里做（26.8 无 `rewritePartitionScopeToIds`）。

**3. ALTER（照 R:6858 `alter`、`MergeTreeData::checkAlterIsPossible`）**
- 只改元数据：带版本 `Set metadata` + `Set columns`；元数据 + 变更：同一 multi 再建变更条目（R:7129）。
- 其它副本应用新结构：watch `metadata` 节点版本，装好后写 `replicas/<r>/metadata_version`。RMT 走复制日志条目，SMT 没有日志，用 watch 的做法【推断】。
- 发布核对（设计 5.7 第 6 条）：写入、合并、变更的发布 multi 都加 `Check(metadata, 制片时读到的版本)`；冲突时写入按新结构重写、合并/变更重做。
- 分片 `metadata_version` 写在分片记录里（已有字段）；读、合并、变更按它加 `alter_version` 补转换（照 Q:2338-2366）。
- `MODIFY/RESET SETTING`：本地建表语句；可改项用 `isSMTReadonlySetting`（MTS:3202）。

**4. 执行**：走现有合并分配器（方式 A、方式 B 都要），意图类型 `mutate`，`mutation_version` = 条目在该分区的块号；选片照 `MergeTreeDataMergerMutator` 与 `ReplicatedMergeTreeMergePredicate` 的变更判定。提交 multi 对用到的每个条目 `Check` 版本。

**5. 完成、KILL、截断**
- 完成条件照设计 5.7 四条（先读提交中锁，再直接读 Keeper 的分区记录，再看未提交意图；补丁项留第 9 步）。
- 条目只作用于 `block_numbers/<p>` czxid 不晚于条目 czxid 的分区实例（第 7 步留下的“旧变更不作用新实例”）【推断：用 czxid 比较】。
- KILL：带版本 `Set` 条目 `is_killed = 1` + `Set mutations(-1)`；在途意图提交时核对条目版本。
- 截断放 `OutdatedPartsQuorumThread`，保留 `finished_mutations_to_keep`（MTS:1796，0 为全保留）；不活跃副本在 cutoff 内挡截断；还有旧 `metadata_version` 分片时不截断对应 ALTER 条目【推断】。
- 失败信息只在各副本内存（设计 5.7）。

**6. 等待**：`mutations_sync`、`alter_sync`、`lightweight_deletes_sync` 的 0 和 1 本步做；纯结构 ALTER 的 2/3 本步做（watch 各副本 `metadata_version`，官方 PR #117365）。变更的 2/3 远端等待（节点间 HTTP，设计 5.7，本身就是【推断】）按第 11 步表放第 10 步；本步遇到 2/3 先按 1 处理并在日志写明，报告列为待做。

**7. 轻量删除、TTL**：轻量删除默认 `lightweight_delete_mode = ALTER_UPDATE`，走变更，不另写路径。`MATERIALIZE TTL`、`MODIFY TTL` 走变更和 `ttl` 意图；`TTL … TO DISK/VOLUME` 拒绝（只有一个共享盘）。

**8. 前几步留下的**
- 第 4 步 S3：写入去重冲突时，散列指向的分片已被删除范围覆盖，就当散列不存在（照 RMT 去重遇 DROP 后可再写的行为）。
- 第 7 步：空分区自动清理（设计 5.12：分区无记录、无锁时删 `parts/<p>` 和 `block_numbers/<p>`，同笔核对两个节点实例和补丁目录版本）。放 `ReduceBlockingPartsTask` 收尾之后做【推断：挂在哪个任务】。

**9. 两项待办的评估**
- L6 表级 `ReplicaSet`：**建议本步开头做**。理由：本步的截断、`alter_sync = 2/3`、变更完成都要读副本集合，不抽就会出现第 6、7 处手写读 `replicas/`。官方有设置 `shared_merge_tree_replica_set_max_lifetime_seconds` 和事件 `SharedMergeTreeReplicaSetUpdate*`，可以照着做。只抽读和缓存，不改现有协议。
- “范围内出现新记录不删范围”的模拟 Keeper 单元测试：**建议不做**。理由：要为它单独编 `unit_tests_dbms` 并造一个能跑的 `StorageSharedMergeTree`，代价大；同一逻辑已有 step7 第 30 节（注入意图后范围最后才删）覆盖。

**10. 测试**：新建 `test/step8-alter/step8_test.sh`，接进 `run_all.sh`（第 7 步后、fix1 前）。用例：
1. 先拿号后建条目的顺序冲突：两个变更并发，序号大的块号也大。
2. 在途写入挡变更完成：写入暂停在拿号后，变更不能算完成。
3. 线 A 用例改写（`line-a-alter-mutations-design-r2.md` 第 6、7 节的 ALTER/变更/KILL/`system.mutations` 场景）。
4. 第 2/3 轮回归：空分区自动清理重建后旧 `ALTER DELETE` 不作用新实例；变更条目建好后很快被截断且回包丢失；旧结构写入暂停到转换条目被截断。
5. 结构变化下的发布核对：ALTER 提交时在途写入、合并被挡并按新结构重做。
6. 官方 stateless：挑没有 `no-shared-merge-tree` 标签的 ALTER/mutation 测试，跑法同第 1 步。

**【推断】汇总**：条目文本格式和字段；按操作 ID 判定结果未知；其它副本靠 watch `metadata` 应用 ALTER；条目与分区实例按 czxid 比较；ALTER 条目截断要看旧 `metadata_version` 分片；空分区清理挂在哪个任务；变更 2/3 的远端等待（放第 10 步）。

## 二、计划审查处理（openai `review-openai-step8-plan-1.md` 4 项、agy `review-agy-step8-plan-1.md` 7 项，按协调方裁定）

| 条 | 落实 |
|---|---|
| openai M1 / agy M2 ALTER、建条目的结果未知 | 同一 multi：带读到版本的 `Set metadata` + `Set columns`（照 RMT 不单独 CAS）+ 需要时建条目（R:7129）。丢回包后在栅栏后判定：带变更的按条目里的操作 ID 找；找不到时，`mutations` 版本没变、或能证明没被截断（截断只删连续已完成前缀，最小现存序号 ≤ 发起前最大序号 + 1，或 `finished_mutations_to_keep = 0`）才判“没建”并重发；否则报 `UNKNOWN_STATUS_OF_TRANSACTION`，不建第二条。纯结构 ALTER 读 `metadata`、`columns`：版本 = 原版本 + 1 且内容就是本次写的 → 已提交；版本没动 → 重发；其它 → 结果未知。块号锁在 multi 之后（含丢回包）立刻释放。 |
| openai M2 / agy M1 其它副本应用 ALTER | 挂在分片更新器第一段（不受 STOP VIRTUAL PARTS UPDATE 影响），先挂 `mutations` 的 watch 再读；`metadata`、`columns` 用一次多路读。带变更的 ALTER 条目里存该版本完整的 `metadata` 和 `columns`。规则照 `ReplicatedMergeTreeAltersSequence`：本地版本 v；有未完成（未完成且未 KILL）的 ALTER 条目 k > v，先装条目 k 的结构；本地处在 k 且 k 的数据变更没全局完成，就不往上装；只有纯元数据版本时直接跳到最新。在内存里构造、校验新结构（`checkAndFindDiff`），一次替换本地结构，最后才 `Set replicas/<r>/metadata_version`；版本 ≤ 本地的忽略；失败不推进，下一轮重试（照 `executeMetadataAlter`）。离线期间发生 ALTER 的副本，启动后按 `replicas/<r>/metadata_version` 从旧版本追（首次装载后由后台轮次做，库还在加载时不碰 `alterTable`）。ALTER 提交后、等待前照 R:7208 先 `table_lock_holder.unlock()`。 |
| openai M3 / agy M4 完成、KILL、截断 | 完成按设计 5.7：每个受影响分区，先读 `block_numbers/<p>`（实例必须是条目记的那个，否则该分区算完成；有 < v 的提交中锁就没完成），再直读 `parts/<p>`：删除范围覆盖的旧记录当已删；没有数据版本 < v 的分片记录和意图结果。KILL 幂等：带版本 `Set is_killed = 1` + `Set mutations`，结果未知就重读条目看 `is_killed`。截断：同一轮先重读完成状态；只截连续已完成（完成或已 KILL）前缀，保留 `finished_mutations_to_keep`；每条带版本 `Check` + `Remove`，冲突整轮放弃；ALTER 条目在 `parts/`（本机视图）或 `outdated_parts/`（`OutdatedPartsBatch` 新加可选 `metadata_version`，缺就保守不截）里还有更旧结构版本的分片、活跃副本的 `metadata_version` 还没追上、或有在途变更意图时都不截。截断由 `OutdatedPartsQuorumThread` 做，只在没有 cutoff 内失活副本挡住时。 |
| openai M4 / agy M6 旧变更不作用新分区实例 | 条目里按分区记建条目时 `block_numbers/<p>` 的 czxid。内存里维护分区 → 当前实例映射（每轮读），选择、读时转换、状态都只用实例相符的条目；认领 multi 和发布 multi 都 `CheckStat(block_numbers/<p>, czxid)`。 |
| agy M3 发布核对结构版本 | 写入、合并、变更原本就核 `metadata` 版本；第 7 步的 ATTACH、ATTACH FROM、REPLACE FROM、MOVE TO TABLE 的发布 multi 也加 `Check(metadata, V)`，每轮重试前先核，结构变了就报 `ABORTED`（“重跑”），不拿旧版本重发。写入遇结构变化“按新结构重写”没做，见“没做的”。 |
| agy M5 方式 B 下的变更 | 协调者也分配变更：分配协议的 `MergeAssignment` 加 `mutation_version`、`alter_version`，意图类型 `mutate`；方式 A、B 共用同一个选择判定（`selectMutations`，拒绝意图或删除范围覆盖的来源、实例不符的条目）。照 RMT 补 `containBarrierCommand()`、`replicated_max_mutations_in_one_entry`。被 KILL 的 ALTER 条目不再执行数据重写，但保留读时结构转换。KILL 后本机和 watch 到的其它副本都调 `cancelPartMutations()`（R:8667-8673）。官方 `CoordinatedMerges*` 事件和设置里没找到变更专用的名字，没有自造。 |
| agy M6 空分区自动清理 | 接官方 `shared_merge_tree_enable_automatic_empty_partitions_cleanup`、`shared_merge_tree_empty_partition_lifetime`（MTS:2275-2278），挂 `ReduceBlockingPartsTask` 收尾之后；按 `parts/<p>` 的 Keeper mtime 计时【推断：与本机时钟比】；有未完成变更涉及的分区不清；一个 multi 核两个实例、删两个节点（同 FORGET）。 |
| agy D1 可改设置 | `MergeTreeData.cpp` 两处（原 6257、6298 行附近）加 `#if CLICKHOUSE_CLOUD`：SMT 表用官方已声明的 `MergeTreeSettings::isSMTReadonlySetting`，其它表照旧。 |
| openai S1–S5、agy 建议 | ReplicaSet 缓存只给候选；完成、KILL、截断的最终判断直读 Keeper（截断读 `parts/` 用本机视图，见“没做的”）。方式 A、B 共用选择。2/3 降级为 1 并写 `LOG_WARNING`。TTL `TO DISK/VOLUME` 报 `NOT_IMPLEMENTED`。轻量删除默认 `lightweight_deletes_sync = 2` 按 1 等并告警。 |

模拟 Keeper 的单元测试按裁定不做：要单独编 `unit_tests_dbms` 并构造能跑的 `StorageSharedMergeTree`，同一逻辑已由 step7 第 30 节覆盖。

## 三、实施（北京时间 2026-12-18，没有提交）

新文件（都在 `src/Storages/SharedMergeTree/`）：

| 文件 | 内容 |
|---|---|
| `SharedMergeTreeReplicaSet.{h,cpp}` | L6：表级副本集合。缓存一份快照，`replicas` 版本和各 `is_active` 上挂 watch，变了或超过 `shared_merge_tree_replica_set_max_lifetime_seconds` 才重读；要据此发 multi 的（确认 outdated、协调者取新元数据、ALTER 等副本、截断）要求直读。事件用官方 `SharedMergeTreeReplicaSetUpdatesFromZooKeeper*`。原来 5 处手写读 `replicas/`（system.replicas、`getActiveReplicas`、协调者、接管、确认 outdated）都改走它。 |
| `SharedMergeTreeMutationEntry.{h,cpp}` | 条目：RMT `ReplicatedMergeTreeMutationEntry` 的文本 + `is killed`、`operation id`、各分区实例、ALTER 条目的整份 `metadata`/`columns`【推断：字段名和格式】。 |
| `SharedMergeTreeMutations.{h,cpp}` | 变更和结构版本的表级对象（不塞进表类）：装条目、按分区和版本索引、完成判定、选择用的预期版本（照 `getExpectedMutationVersion`）、执行用的命令（照 `getMutationCommands`）、读时转换快照（照 RMT 的 `MutationsSnapshot`）、`system.mutations`、等待、KILL、截断、按 AltersSequence 装新结构。 |
| `SharedMergeTreeAlterMutations.cpp` | 表的 `alter`、`mutate`、`killMutation`、`checkAlterIsPossible`、`setTableStructure`（照 R:1872），拿块号（照 R:6808，加分区实例），结果未知判定，纯结构 ALTER 的 2/3 等待。 |

改动的已有文件：分片更新器第一段调变更轮次；选择任务加变更选择（方式 A）、`claim` 写 `mutate` 意图并核分区实例；协调者也准备变更（方式 B），分配协议加两个字段；`SharedMergeTreeMergeMutateTask` 加 `MutateTask` 分支，发布 multi 核条目版本和分区实例，失败记进本副本内存；`OutdatedPartsQuorumThread` 截断条目，`OutdatedPartsBatch` 加可选结构版本；`ReduceBlockingPartsTask` 空分区清理；写入去重冲突忽略删除范围覆盖的散列（第 4 步 S3）；第 7 步四个跨表/挂回命令核结构版本；激活时结构落后就从旧版本追；`getDefaultSettings` 带上共享盘（否则 `MODIFY SETTING` 会把表的盘设置重置成本地盘——测试中发现的缺陷）。

官方文件：`src/Storages/MergeTree/MergeTreeData.cpp` 两处 `#if CLICKHOUSE_CLOUD`（`changeSettings` 前的两段只读设置检查，约 6255–6265 行、6302–6312 行），SMT 表用官方已声明、没有调用点的 `MergeTreeSettings::isSMTReadonlySetting`。

方式 A 由各副本的选择任务选变更；方式 B（默认）由协调者选、worker 认领，两边用同一个 `selectMutations`。

## 四、测试和结果（北京时间 2026-12-18）

新脚本 `test/step8-alter/step8_test.sh`（47 项），已接进 `test/step2-engine/run_all.sh`（第 7 步之后、fix1 之前，`SKIP8` 可跳过）：

1. 纯结构 ALTER：两台都装上，`alter_sync = 2` 等到两台 `metadata_version = 1`；注释改动只在本地。
2. 方式 A 的 `UPDATE`、`DELETE`：`mutations_sync = 1`，两台读到结果，`system.mutations` 两台都 `is_done`。
3. 方式 B（默认协调合并）的 `MODIFY COLUMN` 改类型和 `UPDATE`：结构、数据都改，两台一致。
4. 连续 ALTER（ADD、RENAME、DROP）：另一台按版本跟到最后。
5. 轻量删除（`DELETE FROM`，默认 `lightweight_deletes_sync = 2` 按 1 等并告警）。
6. KILL MUTATION：条目里 `is killed: 1`，两台都显示 killed，恢复合并后数据没被改；再 KILL 一次不报错。
7. 两台并发建变更：序号大的条目在两个分区的块号都更大，两条都执行。
8. 分区里有块号 < 版本的提交中锁：分片都改完了，变更仍不算完成；锁删掉后完成。
9. 旧变更不作用新分区实例：条目未完成时 DROP + FORGET 分区 0，等旧目录删掉后再写，新分片块号 < 旧条目版本，没被改、行还在。
10. 截断：`finished_mutations_to_keep = 2`，4 个变更后 Keeper 里最多剩 2 条。
11. 副本离线时连续 ALTER（加列、改类型）：重启后追到版本 2，列类型正确。
12. `MODIFY SETTING index_granularity` 允许；`TTL … TO DISK` 报 `NOT_IMPLEMENTED`；`MODIFY TTL` 物化后过期行删掉（两台）。
13. 空分区清理（寿命 1 秒）：DROP 后分区节点被删，另一个分区不受影响。

结果：

- 第 8 步单独（北京 01:16 至 01:18）：47/47。
- 全量第 2–8 步 + fix1（北京 01:19 至 01:40，同一个最终二进制）：112、39、72、57、48、111、**47**、33，全过；各步 LOGICAL_ERROR 0 次，没有崩溃，服务器已停。
- 补两处缺口后（见第六节）：第 8 步单独（北京 01:47）54/54；全量第 2–8 步 + fix1（北京 01:50 至 02:11，同一个二进制）：112、39、72、57、48、111、**54**、33，全过；有统计的各步 LOGICAL_ERROR 0 次，服务器已停。
- 第 1 轮代码外审处理后（见第七节）：第 8 步单独（北京 03:02 至 03:05）74/74；全量第 2–8 步 + fix1（北京 03:05 至 03:25，同一个二进制）：112、39、72、57、48、111、**74**、33，全过；各步 LOGICAL_ERROR 0 次，没有崩溃，服务器已停。
- 第 2 轮代码外审处理后（见第八节）：第 8 步单独（北京 03:37 至 03:40）79/79；全量第 2–8 步 + fix1（北京 03:40 至 04:00，同一个二进制）：112、39、72、57、48、111、**79**、33，全过；各步 LOGICAL_ERROR 0 次，没有崩溃，服务器已停。
- 第 1 步没重跑：本步没动盘层（`MetadataStorageFromKeeper`、`DiskObjectStorage*` 都没改）。
- 测试中发现并修掉的两个缺陷：① `MODIFY SETTING` 会把表的盘设置重置成本地盘（`getDefaultSettings` 没带共享盘）；② 副本重启时在激活线程里装新结构会在库还在加载时调用 `alterTable`（报 `LOGICAL_ERROR`），改为首次装载后由后台轮次装。

## 五、没做的

1. ~~写入遇结构版本冲突时按新结构重写~~：已补（见第六节）。
2. **变更的 2/3 远端等待**：`mutations_sync`、`lightweight_deletes_sync`、非纯元数据 `alter_sync` 的 2/3 按 1 处理并写 `LOG_WARNING`，放第 10 步（远端等待接口）。
3. ~~截断读 `parts/` 用本机视图~~：已改成直读 Keeper（见第六节）。
4. **openai S6 的几组测试没加**：ALTER/建条目丢回包只出现一个操作 ID、KILL 与 worker 提交并发、条目已截断时丢回包报未知、`metadata` 与 `columns` 分两次变化只应用成对版本。原因：建条目和 ALTER 的 multi 上没有官方故障点（`smt_commit_write_zk_fail_*` 官方只挂写入和分区命令），不自造；代码路径已按上面的规则写。
5. ~~方式 B 下的 `DELETE`、`KILL` 没单独测~~：已补第 15 节。
6. 补丁分片相关（完成条件第 4 条、`APPLY PATCHES` 等）随第 9 步。
7. 官方 stateless 里 ALTER/变更类用例没挑出来跑。

## 六、送审前补的两处（北京时间 2026-12-18，没有提交）

1. **写入遇结构版本冲突就按新结构重写**（`SharedMergeTreeSink`）。
   - 发布的 multi 里 `Check(metadata)` 用分片自己的结构版本。如果这条 Check 失败，提交结果记为“结构变了”，不再报错。
   - 写入先释放本次的块号锁和临时分片，再追本机结构：反复调一次变更更新，直到本机结构版本变了。等待受查询时限约束，最长 10 分钟，超时报 `TIMEOUT_EXCEEDED`。
   - 用当前结构转换原始块：先按改名表改列名，再补缺的列（按默认值），再把类型转成新类型，然后重写分片再发布。列不能转换时，转换函数直接报错。
   - 重写和去重冲突重写共用一个计数，上限是 `insert_keeper_max_retries`。日志写“The structure of the table changed (a -> b): the part of partition p is written again”。
2. **截断读 `parts/` 改成直读 Keeper**：按分区列出 `parts/<p>`，按 `keeper_multiread_batch_size` 分批读记录的结构版本。`outdated_parts/` 批次和副本版本本来就是直读。
3. **新增测试**：第 14 节，两个写入方持续只写 `k`，同时做 `ADD COLUMN`、`MODIFY COLUMN`、`RENAME COLUMN`；写入全部成功，两台行数相同，按新结构可读，两台日志都出现“is written again”。第 15 节，方式 B 下单独测 `DELETE` 和 `KILL MUTATION`（没用故障点）。

## 七、第 1 轮代码外审处理（北京时间 2026-12-18，没有提交）

两家都不放行（`review-openai-step8-code-1.md`、`review-agy-step8-code-1.md`）。逐条改：

### 1. 漏挂 `{table}/metadata` watch（M3）
`updateImpl()` 头部现在和 `mutations` 一起对 `{table}/metadata` 挂 watch。纯结构 ALTER 只改 `metadata` 和 `columns`，这个 watch 让别的副本立刻醒过来，不再靠清理轮询（默认 `cleanup_delay_period` 30 秒）或空闲轮询掩盖。`applyStructure()` 读 `metadata` 和 `columns` 后，再核 `metadata` 的版本没变（它们在同一 multi 里一起改），变了就重读。

### 2. `applyStructure()` 按 AltersSequence 一版一版走，不跳过未完成 ALTER 的数据阶段（openai M2）
重写了状态机。本机版本 v：
- 有一个未完成（没 done、没 kill）的 ALTER 条目其 `alter_version <= v`：停住，不跳；
- 否则，取 v 之上最小未完成 ALTER，按它条目里存的整份结构装到那一版；
- 都没有时，才一次装到最新 `metadata` 版本（跳过纯元数据版本）。

done 标记和条目在同一次加锁里读，完成判断和应用用同一轮快照。

### 3. `applyStructure()` 从 `update()` 里拆出来（M4）
`update()` 现在只挂 watch、刷新变更集合、算完成、取消被 KILL 的执行，不再改结构。`applyStructure()` 只由这几处显式调用：parts updater 每轮、ALTER 的等待、写入重做、启动。这样 `alter()` 持 alter 锁时调 `update()` 不会自死锁，OutdatedPartsQuorumThread 的截断也不会在清理线程里改结构。另外：`update()` 发现有变更刚完成时，主动触发 parts updater 去推进结构（否则完成在截断轮里被察觉、结构没人推进）。

### 4. 连续两次 ALTER 的死锁（agy M2）
带数据的 ALTER 变更（`is_mutation && alter_version != -1`）提交不再带 `Check(<表>/metadata, 本机版本)`，改靠已有的 `Check(条目路径, 条目版本)` 保护（未完成的 ALTER 条目不会被连续前缀截断）。产出分片的 `metadata_version = alter_version`（本来就如此，和 RMT 一致）。普通合并和普通变更的 `Check(metadata)` 保持不变，被停住的版本期间它们只会在结构变了时报错重试，不会死等。

### 5. 合并谓词不再用 `NoMutations`（agy M1，数据损坏）
`SharedMergeTreeMutations::MergeState` 提供 `getCurrentMutationVersion` / `getNextMutationVersion`（照 `ReplicatedMergeTreeQueue.cpp:2012-2039`）。合并谓词改用它并设好 `mutations_state_ptr`，读取顺序照 `DistributedMergePredicate.h:58-75`：committing blocks 之后、和 fresh virtual parts 同阶段取变更快照。两个分片当前变更版本不同就不能合并，普通合并不再跨变更版本。

### 6. 写入重做按 ALTER 版本顺序（agy M8）
`convertToCurrentStructure()` 不再只做重命名。它取区间内全部 ALTER 命令，先按序做 DROP 和 RENAME，再对保留列 `castColumn`，最后 `addMissingDefaults`。`DROP + ADD` 同名、`DROP + RENAME` 都不会错乱。如果重做完还有旧结构列对不上当前结构，说明区间的 ALTER 条目已经没了（被截断），直接报错让客户端重试，不静默继续。

### 7. 副本集合 `ReplicaSet`（agy M7）
`read()` 末尾在同一把锁里原子替换 `cached` 和 `changed`，加单调 `generation`（`invalidate()` 递增，读到一半失效就不回写）。`is_active` 的存在性检查先批量发异步 `asyncTryExistsNoThrow` 再统一收，从每副本一次串行 RTT 变成一次。

### 8. 结果未知 `decideEntryCreated`（agy M6）
删掉对本地 `finished_mutations_to_keep == 0` 的判断。扫候选时遇到 ZNONODE 或硬件错不算“没建”。扫完所有候选后重新 `getChildren`，当前最小序号仍 `<= 建前的最大序号 + 1` 才能证明没被截断，否则抛 `UNKNOWN_STATUS_OF_TRANSACTION`。

### 9. 其余（照建议）
- M5：记 `published_replica_metadata_version`（换会话重置），每轮即使本机版本没长也补写 `replicas/<r>/metadata_version`。
- S1：接管 `mutate` 意图时复用 `makeMutationFuturePart`，不再总是放弃。
- S2、openai M3：`claim()`/`claimAssigned()` 在同一个 multi 里 Check 条目版本、`block_numbers/<p>` czxid、分区记录实例；`claimAssigned()` 核 `alter_version == assignment.alter_version == 本机版本`；协调者的 `filter()` 重核删除范围、分区实例、最新条目版本。
- S3：`truncate()` 和 `waitForReplicasMetadataVersion()` 对非 ZOK 不再静默：硬件错抛，读不到活跃副本版本保守置 -1 / 继续等。
- S5：空分区清理不再用本机墙钟减 Keeper mtime，改本地单调时钟记“首次看到为空”，分区 stat 变了就重新计时。
- S6：`IN PARTITION <expr>` 存条目前改写为 `IN PARTITION ID <id>`。
- S7：`table_readonly` 照 RMT 在建表和 `alter()` 里拒绝（`NOT_IMPLEMENTED`）。
- S4：启动时先追结构再装分片。实现上 `applyStructure()` 的守卫仍是 `parts_loaded_once`（首次激活时数据库还在启动，`DatabaseOrdinary::alterTable` 会 `waitDatabaseStarted()` 等启动任务，而在激活线程里等它会自锁；这是实测出来的死锁），所以首次激活由 parts updater 紧接着追结构，会话过期后的再次激活则能在装分片前追完。

### 10. 补的测试（第 16–24 节）
- 16：默认 `cleanup_delay_period` + `finished_mutations_to_keep = 0` 下纯结构 ALTER 靠 watch 传播。
- 17：未完成变更期间普通合并不能跨版本。
- 18、24：带数据 ALTER 未完成时再下一个 ALTER，两种分配方式（A/B）都不死锁、都到最后一版。
- 19：落后副本发自己的 ALTER 快速报 `CANNOT_ASSIGN_ALTER`，不 60 秒自死锁。
- 20：`DROP + ADD` 同名、`DROP + RENAME` 时并发持续写入，写入都成功、按新结构可读。
- 21：`IN PARTITION <expr>` 只改那一分区、条目存的是 `IN PARTITION ID`。
- 22：失败的变更 `mutations_sync = 1` 报错、`system.mutations` 有失败原因。
- 23：`MODIFY SETTING table_readonly` 拒绝。

没补：方式 B 的“KILL 后已发 assignment 不执行”“DROP/FORGET 后旧 mutation 不 claim”这类需要官方故障点或严格时序的交叉测试（缺故障点不自造）；“接管变更意图”需要杀死执行副本的严格时序，暂不做。

## 八、第 2 轮代码外审处理（北京时间 2026-12-18，没有提交）

两家第 1 轮的问题都确认改对了。本轮 5 处：

1. **启动时结构追平失败不再吞异常继续加载**（openai M1）：`tryStartup()` 不再把 `applyStructure()` 的异常全接住。首次激活（`parts_loaded_once` 还没置位）`applyStructure()` 本身是空操作，靠 parts updater 在库启动后紧接着追（agy S4 裁定接受这个拆分）；会话过期后的再次激活在装分片前追结构，追失败就让激活失败，副本保持只读、重启任务重试，不会用旧结构装新结构分片再对外可读。
2. **合并谓词先刷新变更再取快照**（agy M1）：`SharedMergeTreeMergePredicate` 在 `getCommittingBlocks()` 之后、`getMergeState()` 之前调 `storage.mutations.update(zookeeper, {})` 从 Keeper 刷新变更（`update` 已与 `applyStructure` 拆开，不改 parts updater 缓存），符合 `DistributedMergePredicate.h:60-66` 的顺序证明。
3. **applyStructure 串行 + 进锁复核版本**（agy M2）：加独立的 `apply_structure_mutex`（和 `update_mutex` 分开，`alter()` 持 alter 锁调 `update()` 不死锁）。`applyStructureVersion()` 在 `lockForAlter` 之后重读本机结构，版本已到（或更高）就直接返回，不再拿旧快照算 diff 把表倒退回旧版本。
4. **读完 metadata 再刷新变更，防跳版本**（agy M3）：`applyStructure()` 读到 `latest_version > local_version` 后先 `update(zookeeper, {})` 一次再查 `by_znode`。ALTER 的 `Set metadata` 和建条目在同一 multi 里，先看 metadata 再看 mutations（Keeper 线性一致）保证不跳过未完成的 ALTER 数据阶段。
5. **ReplicaSet 异步 exists 的硬件错抛出来**（agy M4）：`asyncTryExistsNoThrow` 结果不是 `ZOK` 也不是 `ZNONODE` 就抛 `KeeperException`，不再把硬件错当成“副本失活”写进缓存。

建议也做了：S1 `decideEntryCreated` 的 `scan_unsure` 改成 `error != ZOK` 就算不确定；S2 写时转换对 `DROP_COLUMN` 加 `!command.clear`（CLEAR COLUMN 不是删列）；S3 空分区删除成功后 `erase`，每轮清掉消失的分区键。

补回归：第 25 节，带数据 ALTER + 纯结构 ALTER 连发且两边持续写入，核最后类型、结构版本不回退、数据正确。

没补（需要官方故障点或严格时序，不自造故障点）：结构追平失败保持只读的反例（要注入 applyStructure 失败）、合并谓词在 mutation 尚未入内存时不跨版本的精确反例（要精确卡在“加载了分片、没拉到条目”）、ReplicaSet 硬件错抛错（要注入 is_active 读错）。这三处的代码路径已按上面的规则写好。

D1（ReplicaSet 惰性缓存没做 200ms 节流、没接 `SharedMergeTreeReplicaSetUpdateTaskRuns` 和副本数 CurrentMetrics）、D2（方式 B 变更分配和合并共用 `target - have`）两家都说不挡本步，记这里，留后续。
