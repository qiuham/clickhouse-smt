# 官方 SMT 表级协调还原（2026-12-16）

只读调研。没有改代码，没有动 git，没有编译，没有跑测试。
源码：`/home/ham/work-clickhouse-smt/ClickHouse-cloud`，标签 `v26.8.65.19-lts`（下文简称“官方 26.8”）。行号都按 `git show v26.8.65.19-lts:<文件>`。
资料：`docs/official-sources/`（下文简称 `os/`；`os/web/NN` 指 `web/NN-*.md`）。
盘、文件元数据、对象删除、outdated → condemned → PartsKiller、快照锁，已写在 `2026-12-16-official-smt-reconstruction-disk.md`（下文简称“盘层文档”）。本文只写表这一层，那几项只引用，不重复。

证据等级：
- **直接看到**：官方代码、设置说明、测试注释、官方文档写明了。
- **从符号推出**：只看到名字、签名、指标说明，行为是按名字推的。
- **推断**：拼出来的，没有直接证据。

缩写：
- `MTS` = `src/Storages/MergeTree/MergeTreeSettings.cpp`
- `PE` = `src/Common/ProfileEvents.cpp`
- `FP` = `src/Common/FailPoint.cpp`
- `CT` = `tests/clickhouse-test`
- `0s/` = `tests/queries/0_stateless/`
- RMT = ReplicatedMergeTree；SRMT = SimpleReplicatedMergeTree（公开 PR #136245）。

---

## 一、结论

1. **官方 SMT 的表协调是“RMT 去掉复制日志”。** 它不是 SRMT 那种全表一个计数器。没有 `log`、没有 `replication_queue`。保留了 RMT 的这些东西：
   - 每分区的 `block_numbers/<分区>/block-NNNNNNNNNN` 临时顺序锁；
   - `CommittingBlock`；
   - `DistributedMergePredicate`；
   - `replicas/<r>/is_active`；
   - `mutations`；
   - 去重块 ID 缓存。

   公共分片集合叫“虚拟分片”（virtual parts），按分区存在 Keeper 里。（块号部分直接看到；集合按分区存是从符号推出）
2. **块号按分区分配，从 0 开始，插入、轻量更新、变更共用一个序列。** 方法是在 `block_numbers/<分区>/` 下用 Keeper 顺序节点创建 `block-`。分配完要提交时，才把锁去掉。变更用 `allocateBlockNumbersInAffectedPartitions`，一次锁住所有受影响分区。（直接看到）
3. **一次写入 = 一个 Keeper multi。** 这个 multi 里有：
   - 盘的文件元数据；
   - 表的附加请求：分片记录、去重块、释放块号锁、记忆 ID 等。

   结果未知时，用“插入记忆 ID”判断上次是否成功（盘层文档第 4、5 节）。表层附加请求的具体内容是推断。
4. **每个副本内存里有一份“虚拟分片”。** 虚拟分片 = 当前分片 + 进行中的合并、变更、删分区。更新方式：
   - 靠 watch 触发；
   - 空闲时 3600 秒兜底一次；
   - 失败退避 50 毫秒到 5 秒；
   - 按分区发现，用分区节点的 stat 做缓存。

   最多 6 个“分片更新 leader”（每个可用区最多 2 个）读 Keeper，其它副本优先用节点间 HTTP 向 leader 拿。（设置和指标直接看到；流程从符号推出）
5. **合并有两种分配方式。**
   - 默认是协调式（26.6 起）：选出一个协调者，协调者每 10 秒读一次 Keeper，算好一批合并，按 Sainte-Laguë 算法分给各副本的 worker。
   - 老方式：各副本自己选，再到 Keeper 抢“合并意图”（`MergeMutateIntention`），冲突就失败。为了少冲突，按 10 个块号一个窗口，每段只让最多 5 个副本去抢。

   两种方式都是谁领到谁执行。结果写进共享存储，其它副本只把元数据拉进内存。（设置、指标直接看到；协调者和 Keeper 意图的交互是推断）
6. **变更和轻量更新是 Keeper 事务。** 变更条目写在 `<表>/mutations`。各副本更新元数据时用 `Mutations::applySharedData` 装进内存。变更和合并走同一个分配器。轻量更新写补丁分片，也要在受影响分区分块号。（直接看到私有符号名；细节推断）
7. **`SYSTEM SYNC REPLICA` 在 SMT 上默认是 LIGHTWEIGHT。** 它只刷新分片和变更，不应用表结构。`select_sequential_consistency=1` 的做法是：先在 Keeper 做栅栏（sync），再刷新分片，退避 50 毫秒到 1 秒，最多试 10 次。（直接看到）
8. **我们第一版的协调协议要整体换掉。** 要换的有：
   - 全表 `/block_number` 计数器、提交事务内 CAS 分配、`replicas/<r>/last_commit`；
   - 先分配后执行的合并条目、接管 1800 秒；
   - `/parts/<分区>/<名>` 小记录、`cleanup_leader`。

   换成上面第 2～7 条。盘和清理那一半按盘层文档换（第十六节）。

---

## 二、Keeper 布局

### 2.1 还原

表根是 `/clickhouse/tables/{uuid}/{shard}`。引擎参数和 RMT 写法一样，副本名是 `{replica}`。

| 节点 | 内容 | 等级 | 证据 |
|---|---|---|---|
| `<表>/metadata`、`<表>/columns` | 表结构，全表一份 | 直接看到 | `os/web/60:157-159`（ApsaraDB 24.2 的 Keeper 日志）；`MTS:1647`：每副本 `/metadata`、`/columns` 默认不建（25.11 改成 false，`os/web/60:259`） |
| `<表>/path_on_disk` | 共享盘上的表目录 | 直接看到名字 | `os/web/60:199`；用法见盘层文档 |
| `<表>/replicas` | 副本集合。激活时一个 multi 里对它做空 `Set`，把版本加 1，当作“副本集合变了”的信号 | 直接看到 | `src/Coordination/tests/gtest_coordination.cpp:1463-1484`（“`Set(<table>/replicas, "")` in SharedMergeTree's activateReplica”）；`os/web/60:188,509-511` |
| `<表>/replicas/<r>/is_active` | 临时节点，副本在线标记 | 直接看到 | `os/web/60:509`（代码引自 `SharedMergeTreeRestartingThread.cpp:257`） |
| `<表>/replicas/<r>/{host, flags, creator_info, metadata_version, mutations_pointer}`；可选 `metadata`、`columns` | 副本信息。`flags` 每 30 秒重读一次；注意是 `mutations_pointer`，不是 RMT 的 `mutation_pointer` | 直接看到（24.2 日志） | `os/web/60:180-187`；`MTS` 的 `shared_merge_tree_update_replica_flags_delay_ms`=30000 |
| `<表>/mutations/<条目>` | 变更条目（`SharedMergeTreeMutationEntry`） | 直接看到目录名 | `os/web/60:157-199`（CREATE 时读到 `mutations`）；私有头 `Storages/SharedMergeTree/SharedMergeTreeMutationEntry.h` 被 `src/Backups/BackupCoordinationReplicatedTables.cpp:5` 引用 |
| `<表>/block_numbers/<分区 ID>` | 每分区一个持久节点；子节点是 `block-NNNNNNNNNN` 临时顺序锁，节点数据是 `CommittingBlock{op, ...}` | 直接看到 | `0s/03100_lwu_13_block_number.sh:18-21,52` + `parts.lib:51`（SMT 分支查 `Create .../block_numbers/all/block-` 得到 `block-0000000001`）；`0s/02995_forget_partition.sh:23,39-47`（注释提到 SMT，列 `block_numbers` 子节点 = 分区 ID）；`DistributedMergePredicate.cpp:14` `getCommittingBlocks`；`MergeTreeCommittingBlock.h:12-20` |
| 虚拟分片记录（每分区一个容器，下面是分片） | 当前分片 + 进行中的操作；带“属性”（例如元数据版本）；有“正在提交的块”记录 | 从符号推出；**节点名不知道** | `PE` `SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitions*`（按分区发现、按 stat 缓存）；`MTS:2142` `enable_keeper_parts_extra_data`（“writing attributes into virtual parts and committing blocks in keeper”）；`MTS:2272` `virtual_parts_discovery_batch` |
| 去重块 | 块 ID 子节点，`AsyncBlockIDsCache<StorageSharedMergeTree>` 读它 | 直接看到实例化；**目录名和格式不知道**。测试说和 RMT 的 `blocks/`、`async_blocks/`、`deduplication_hashes/` 布局不同 | `AsyncBlockIDsCache.cpp:160-163`；`0s/4061_truncate_many_dedup_blocks.sh:3`、`05480…cleanup_batches.sh:4`、`05025:4` |
| 插入记忆 ID（memo id） | 插入重试时判断上次是否已成功；保留 1800 秒 | 从符号推出；**位置不知道** | `MTS:1613`；`os/web/34:279-283`（`SharedMergeTreeSink::commitPart` 的注释，master 代码） |
| outdated、condemned 记录 | 见盘层文档第十节 | — | — |
| 合并协调者选举节点、parts 更新 leader 选举节点 | 选举用 | 推断；**名字不知道** | `PE` `...LeaderSuccessfulElection`；`MTS` `merge_coordinator_election_check_period_ms` |
| `<表>/virtual_parts` | 事务提交后“碰一下”它，触发其它副本的 watch | 直接看到，但只在 master 的实验事务代码里，26.8 没有 | `os/web/34:259-263`（`MergeTreeTransaction.cpp`） |

### 2.2 不知道的

- 虚拟分片记录的节点名、编码，以及“紧凑格式”具体长什么样。
- 去重块目录名、记忆 ID 目录名。
- 选举节点名。
- 有没有一个全表的“版本节点”供 watch 用。我们只看到每分区 stat 缓存，加上 master 里的 `virtual_parts`。

**要我们自己定**：节点名尽量沿用 RMT 的同名节点（`block_numbers`、`mutations`、`replicas`、`metadata`、`columns`）。上表标“不知道”的，由我们命名，并在文档里写明是自定的。

---

## 三、块号

### 3.1 还原

1. **按分区。** 每个分区在 `block_numbers/<分区 ID>/` 下用 Keeper 顺序节点 `block-` 拿号。拿到的就是这个分区的下一个块号。（直接看到：`03100_lwu_13:52`、`parts.lib:51`）
2. **从 0 开始。** 每个分区第一个分片叫 `<分区>_0_0_0`。（直接看到）
   - `CT:3552-3554`：“starting from all_0_0_0 instead of all_1_1_0”。
   - 11 个测试的标签理由写着 “RMT/SMT allocate block numbers starting from 0”，例如 `0s/04145_minmax_block_number_offset_part_pruning.sql:2`。
3. **插入、轻量更新、变更共用一个序列。** `03100_lwu_13`：先 INSERT 拿到 0，UPDATE 拿到 `block-0000000001`。（直接看到）
4. **锁一直挂到提交。** 锁节点的数据是 `CommittingBlock::Op{NewPart, Update, Mutation}`。合并选择用 `getCommittingBlocks(zk, zookeeper_path, partition_ids_hint, with_data)` 读出“已拿号还没提交”的块，挡住跨这些块的合并。（`getCommittingBlocks` 直接看到；SMT 用它是从符号推出：`DistributedMergePredicate.h:46-65` 注释原话 “Inserted parts get their block numbers by acquiring an ephemeral lock … monotonically increasing in a partition”）
5. **变更一次锁多个分区。** `StorageSharedMergeTree::allocateBlockNumbersInAffectedPartitions` 的步骤：
   - 在重试循环里 `getAllPartitionIds`；
   - 按命令裁掉不受影响的分区；
   - `getChildren(block_numbers)`；
   - 带版本检查地加锁。裁剪后集合为空，也要走带版本检查的 `check`。

   这样能挡住“建锁时有人插进新分区”。官方 26.8 公开的同类实现是 `EphemeralLocksInAllPartitions`（`EphemeralLockInZooKeeper.cpp:170-250`）。（私有名字直接看到：`os/web/62:54-56,65,79`；细节从符号推出）
6. **空分区清理会删 `block_numbers/<分区>`。** 默认开，分区没有分片 86400 秒以后删。`ALTER ... FORGET PARTITION` 也删这个节点；分区还有数据时报 `CANNOT_FORGET_PARTITION`。（直接看到：`MTS:2275-2280`；`0s/02995_forget_partition.sh` + `.reference`）

   **推断**：节点删了再建，这个分区的块号又从 0 开始。这在 RMT 也一样。前提是分区里已经没有分片，所以分片名不会冲突。去重块要一起清，否则可能误判重复（没核实）。
7. **还有“阻塞分片”（blocking parts）。** 后台任务会删 Keeper 里过时的阻塞分片：`allow_reduce_blocking_parts_task`=true（`MTS:1692`）、`reduce_blocking_parts_sleep_ms`；`SYSTEM STOP/START REDUCE BLOCKING PARTS`；`PE` `SharedMergeTreeHandleBlockingParts`。（直接看到名字）

   **推断**：“阻塞分片”是挡住合并的半途记录，例如死掉的插入留下的提交中块。具体是什么不知道。

### 3.2 冲突的证据

`0s/02539_vertical_merge_compact_parts.sql` 用 `min_block = 1` 过滤。它的 PR（`os/web/62:590-606`，自动账号写的）说这个测试“keeps exercising SharedMergeTree”。

这和上面的 11 处标签、`CT:3552` 矛盾。按证据强弱取“从 0 开始”。推断这个测试在私有跳过名单里，没核实。

---

## 四、写入和去重

### 4.1 还原（提交细节和盘层文档第四、五节对齐）

1. 分片按块写进 S3。（直接看到：`os/web/01:132`）
2. 在 `block_numbers/<分区>/` 拿块号，锁数据写 `NewPart`。（推断，依据第三节）
3. 去重：默认开（`0s/02981:17-18`）。块 ID 进 Keeper。`AsyncBlockIDsCache` 读这个目录，用来提前发现重复（异步插入）。（直接看到实例化）
4. 提交：分片存储 `tryCommitTransaction(MetaInKeeperCommitOptions{additional_requests})`，一个 multi 里同时做下面几件事。（盘层文档第四节直接看到接口；表层请求是推断）
   - 盘的文件元数据；
   - 创建虚拟分片记录；
   - 创建去重块节点；
   - 删块号锁；
   - 写记忆 ID。
5. 结果判断：
   - **成功**：本地加入分片。
   - **去重冲突**：按去重节点里的分片名找原分片。分片名找不到也有专门处理（故障点 `smt_dedup_conflict_part_name_missing`，`FP:42`）。
   - **明确失败**：删掉上传的对象。
   - **结果未知**：不删对象。用 `ZooKeeperRetries::unconditional_retry` 整段再试一次（`src/Common/ZooKeeper/ZooKeeperRetries.h:299-301`，注释 “This is used in SharedMergeTree”）。重试时按记忆 ID 判断第一次是否已成功。没成功的分片由 `processPartsUpdate` 回收（`os/web/34:279-284`）。
6. 插入在 Keeper 提交后即返回，等同法定多数写入。`insert_quorum`、`insert_quorum_parallel` 不适用。（直接看到：`os/web/04:126-132`；`Settings.cpp` `insert_quorum` 说明）

### 4.2 证据（故障点，`FP`）

- `smt_commit_write_zk_fail_before_op` / `_after_op`
- `smt_insert_fake_hardware_error`（`DiskObjectStorageTransaction.cpp:729-733`：提交后把结果改成超时）
- `smt_throw_keeper_exception_after_successful_insert`
- `smt_insert_retry_timeout`
- `smt_sleep_after_hardware_in_insert`
- `smt_add_part_sleep_after_add_before_commit`
- `smt_commit_tweaks_gate_open` / `_close`

SMT 不走 RMT 的 `ReplicatedMergeTreeSink`（`0s/04327:3`、`04403:6`）。

### 4.3 不知道的

- 记忆 ID 存哪、什么格式。它是不是就是去重块（推断不是：一个按“插入请求”，一个按“数据内容”）。
- `insert_deduplication_token`、异步插入去重在 SMT 上的节点格式。
- 去重保留窗口是按条数（RMT 的 `replicated_deduplication_window`）还是按时间。

---

## 五、虚拟分片更新和 leader

### 5.1 还原

1. **虚拟分片是什么。** 当前分片 + 进行中的合并、变更、删分区。这个名字来自 RMT 的 `virtual_parts = current_parts + queue`。`system.virtual_parts` 代替 `system.replication_queue`。（直接看到：`os/web/04:62-64`；`ReplicatedMergeTreeQueue.h`）
2. **触发。** Keeper watch 触发；没有触发时每 3600 秒兜底一次（`MTS:1617`）。失败退避：50 毫秒起，最多 5000 毫秒（`MTS:1586-1591`）。（直接看到）
3. **从 Keeper 读。** 按分区发现。分区节点 stat 没变，就用缓存。可以按批打包，默认 1 个分区一批（`MTS:2272`）。（从符号推出）

   相关指标（`PE:1362-1375`）：`VirtualPartsUpdatesFromZooKeeperPartitionsFromCache`、`...Partitions`、`...FullyCached`。

   旧设置 `virtual_parts_partition_atomic_discovery` 已废弃（`os/local/settings-history.md`）。推断现在每个分区的读取本身是原子的。
4. **leader。**
   - 每张表最多 6 个“分片更新 leader”，每个可用区最多 2 个。每 30 秒加 0～10 秒随机，重查一次自己是否还是 leader。（`MTS:1568-1582`，直接看到）
   - leader 从 Keeper 读。其它副本 `read_virtual_parts_from_leader`=true（`MTS:1583`）：通过节点间 HTTP 向 leader 拿虚拟分片；找不到 leader 就自己读 Keeper。
   - 节点间 HTTP 超时：连接 100 毫秒，通信 10000 毫秒。
   - 相关指标：`...FromPeer`、`...PeerNotFound`、`...ByLeader`、`...LeaderSuccessfulElection`、`...LeaderFailedElection`。（从符号推出）
5. **非默认的更新。** 合并选择、查状态（`getStatus`）也会触发更新，计数 `VirtualPartsUpdatesForMergesOrStatus`。Cloud 25.12 改成 `getStatus` 只用内存里的虚拟分片（`os/web/36:55`）。
6. **本地跟上：`scheduleDataProcessingJob`。** 拿虚拟分片和本地分片比，分三件事做（`PE:1401-1418`，从符号推出）：
   - 新分片：只把主键、校验和等拉进内存，不拷数据。挑选策略有三种：
     - `selectPartsForRendezvousFetch`；
     - `selectPartsForCoordinatedFetch`；
     - `selectPartsForFullFetch`。

     来源：
     - 别的副本的内存：`try_fetch_part_in_memory_data_from_replicas`，默认关；
     - S3；
     - 别的副本的文件缓存提示：`use_metadata_hints_cache`=true。

     每批 32 个分片（`parts_load_batch_size`）。在途的拉取记在 `system.shared_merge_tree_fetches`。同一分片同时有人在拉就跳过（`FetchDeduplicated`）。
   - outdated 分片：见盘层文档。
   - 阻塞分片：见第三节第 7 条。
7. **暂停。** `SYSTEM STOP/START VIRTUAL PARTS UPDATE` 按表暂停这个循环（`ASTSystemQuery.h:148-149`；`ActionLocks::VirtualPartsUpdate = 11`，`ActionLocksManager.cpp:23`）。官方 26.8 的 `InterpreterSystemQuery::execute` 里没有这个 case，执行代码被剥离了。（直接看到）
8. **“分片太多”的判断。** 默认看本地；`use_too_many_parts_count_from_virtual_parts` 打开后看 Keeper 里的共享数据（`MTS`，默认 0）。

### 5.2 不知道的

- leader 怎么选：Keeper 临时顺序节点，还是按可用区的 rendezvous 哈希。
- 从 leader 拿的是全量还是增量，格式是什么。
- “rendezvous / coordinated / full”三种策略各在什么条件下用。
- watch 挂在哪个节点上。

**推荐的取舍**：leader 和对端拉取只是“少读 Keeper”的优化，不改变语义。可以先做“每台直读 Keeper + 按分区 stat 缓存”，把 leader 留成第二步。但接口要照官方拆开：虚拟分片的更新 和 本地数据处理（`scheduleDataProcessingJob`）分成两步。

---

## 六、合并：选择、分配、执行

### 6.1 合并判定（两种方式共用）

`DistributedMergePredicate<VirtualPartsT, MutationsStateT>`（`src/Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h:21`）是官方公开的模板，RMT 用 `<ActiveDataPartSet, ReplicatedMergeTreeQueue>` 实例化。SMT 用自己的虚拟分片和变更状态实例化。（从符号推出：`os/web/63:57`）

它对类型参数的要求（直接看到）：
- VirtualPartsT 要有 `getContainingPart`、`getPartsCoveredBy`。
- MutationsStateT 要有 `getCurrentMutationVersion`、`getNextMutationVersion`。
- 另外用到 `prev_virtual_parts`、`committing_blocks`、`patches_by_partition`、`partition_ids_hint`。

这就是“上一轮虚拟分片 + 提交中块号”的 RMT 不变式，搬到 SMT。

### 6.2 方式 A：各副本自己选、在 Keeper 抢（老方式）

1. 合并选择任务：先挑分区，按可合并分片数加权随机（`number_of_partitions_to_consider_for_merge`=10；私有 `pickWeightedRandomPartitions`，`os/web/62:150`），再用合并选择器挑范围。
2. 少冲突的办法：
   - 按块号窗口分，窗口 10 个块号（`MTS:1638`），同一窗口给同一组副本；
   - 每段最多 5 个副本去抢（`MTS` `max_replicas_to_merge_parts_for_each_parts_range`）；
   - 本地刚合完、行数 ≥ 100 万的分片，可推迟 `..._ms`（默认 0）再参与下一次合并，给别的副本时间拉取。
3. 分配：在 Keeper 写“合并意图”（`MergeMutateIntention`）。它把来源分片锁住，变成虚拟分片里的未来分片。冲突就失败（`PE` `SharedMergeTreeMergeMutationAssignment{Attempt,FailedWithNothingToDo,FailedWithConflict,Successful}`）。意图对象析构时释放（`FP` `smt_merge_mutate_intention_freeze_in_destructor`）。（名字直接看到；“意图节点锁住来源”从 `os/web/21:325` 推出：“uses a Keeper transaction for marking the to-be-merged parts as locked”）
4. 执行：领到的副本执行，读共享对象，写新分片进 S3。故障点 `smt_merge_task_sleep_in_prepare`。
5. 提交：一个 multi。（推断）
   - 盘元数据；
   - 新分片进虚拟分片；
   - 来源分片移进 outdated；
   - 删意图。

   专门测了“提交前有人改了版本”（`smt_commit_merge_change_version_before_op`），说明提交带版本检查。
6. 接管：故障点 `smt_force_takeover_predicate_true`、`smt_takeover_fake_hardware_error_after_set`。master 的事务代码里有分片锁种类 `BG_MERGE=1, OPTIMIZE_FINAL=2, MUTATION=3, REMOVAL=4, TRUNCATE=5, DROP=6, OPTIMIZE=7`，接管规则在 `PartLock.cpp::canTakeOverLock`（`os/web/34:347-362`，只在 master，26.8 没有）。（推断：意图带种类，按“判定条件”决定别人能不能接管；具体条件不知道）

### 6.3 方式 B：协调式合并（26.6 起默认）

| 设置（`MTS:2145-2188`） | 默认 |
|---|---|
| `shared_merge_tree_enable_coordinated_merges` | true |
| `shared_merge_tree_activate_coordinated_merges_tasks` | false |
| `..._merge_coordinator_election_check_period_ms` | 30000 |
| `..._merge_coordinator_fetch_fresh_metadata_period_ms` | 10000 |
| `..._merge_coordinator_merges_prepare_count` | auto = 单副本最大合并任务数 × 活跃副本数 |
| `..._merge_coordinator_max_merge_request_size` | 20 |
| `..._merge_coordinator_{min,max}_period_ms`、`_factor` | 1、10000、1.1 |
| `..._merge_coordinator_distribution_algorithm` | `sainte_lague`（另一个是 `water_filling`，`SettingsEnums.h:571`） |
| `shared_merge_tree_merge_worker_fast_timeout_ms` / `regular_timeout_ms` | 100 / 10000 |

还原（结构直接看到，交互推断）：
1. 每 30 秒检查一次选举，选出一个协调者。
2. 协调者每 10 秒从 Keeper 读一次最新元数据，然后：
   - 过滤；
   - 按批（每批最多 20 个请求）经公开的 `MergeSelectorApplier` 选合并；
   - 准备 N 个合并；
   - 按 Sainte-Laguë 分给各 worker。

   相关指标：`PE:1558-1572` `CoordinatedMergesMergeCoordinator{Update,FetchMetadata,Filter,SelectMerges,LockState*}`；`CurrentMetrics` `CoordinatedMerges{CoordinatorRunningMerges,CoordinatorAssignedMerges,WorkerAssignedMerges}`。
3. worker 用 RPC 向协调者要分到的合并：平时每 10 秒一次，刚做完动作后 100 毫秒再要。指标 `CoordinatedMergesMergeAssignment{Request,Response}`。
4. worker 领到后**推断**仍走方式 A 的第 3～5 步：在 Keeper 写意图、执行、提交。理由：Keeper 才是唯一事实，协调者只是减少冲突。
5. `activate_coordinated_merges_tasks` 的说明是“重新调度协调任务，即使 `enable=0` 也有用，可以攒统计”。它和 `enable` 的确切关系不知道。

### 6.4 共通规则（直接看到）

- 只有读写服务合并；`shared_merge_tree_disable_merges_and_mutations_assignment`=1 时整张表不分配合并和变更。
- `SYSTEM STOP MERGES` 只停本副本，别的副本照样合并（`CT:3166-3169`；`0s/03047_on_fly_mutations_skip_index.sql:2`）。
- 合并停着时，本副本也不分配变更（`0s/02440:3`）。
- 打开 `disable_merges_and_mutations_assignment` 后，手动 `OPTIMIZE ... FINAL` 仍然执行（`0s/03100_lwu_10:11,21`，推断）。指标 `SharedMergeTreeOptimize{Async,Sync}`。
- 合并、变更产出的分片标记为已预热（`MergeFromLogEntryTask.cpp:411-413` 的 Cloud 块）。
- 不受 `max_replicated_merges_in_queue` 限制（`0s/01451:3`）。

### 6.5 不知道的

- 意图节点的名字、位置，和虚拟分片记录是不是同一个节点。
- 协调者和 worker 之间 RPC 的格式。
- 协调者死了以后，已分出去的合并怎么办。
- 接管的确切条件和时间。

---

## 七、变更、轻量更新、轻量删除

### 7.1 还原

1. **发起。** `StorageSharedMergeTree::mutate` 和 `alter` 依次做：
   - `rewritePartitionScopeToIds`；
   - `allocateBlockNumbersInAffectedPartitions`；
   - 把条目写进 `<表>/mutations`，条目里带每个分区的块号。

   这三步同一个 Keeper 事务。（直接看到：`os/web/62:149,314`）`system.mutations` 的 `block_numbers.partition_id`、`block_numbers.number` 两列就是这个。
2. **传播。** 各副本更新元数据时，用 `Mutations::applySharedData`（私有文件 `src/Storages/SharedMergeTree/Mutations.cpp`）把条目装进内存。（直接看到：`os/web/62:261`）

   注意：它在元数据更新路径里跑，慢的分区表达式会拖住更新。旧条目加载时还要过 `pinPartitionScopeOfLegacyCommands`，用的规则和 `ReplicatedMergeTreeQueue` 一样（`os/web/62:139,149`）。
3. **执行。** 走合并的分配器。变更版本 = 条目在该分区的块号。故障点：
   - `smt_mutate_task_pause_in_prepare`；
   - `smt_mutate_only_second_part`；
   - `smt_wait_next_mutation`；
   - `smt_commit_merge_mutate_zk_fail_*`。

   候选分区里“只能变更、不能合并”的占比超过 0.5 时，重新加载合并判定（`MTS:1558`）。
4. **规则差异。**
   - 允许非确定性变更（`0s/02842:2`、`01017:3`）。
   - 没有 RMT 的每副本 `mutationsUpdatingTask` 和收尾流程（`0s/04146:2`、`04658:4`）。
   - KILL MUTATION 行为不同（`0s/00834:4`）。
5. **收尾。** 已完成变更的截断，要等不活跃副本超过 `inactive_replica_cutoff_seconds`（0 = 两个 Keeper 会话超时）。这件事由 `OutdatedPartsQuorumThread` 做（`MTS:1685-1691`）。（直接看到）
6. **等待。** `mutations_sync` / `lightweight_deletes_sync` / `alter_sync`：
   - 2 = 等所有副本；
   - 3 = 只等活跃副本，只有 SMT 支持（`os/web/64:24`）。

   Cloud 文档写 `alter_sync` 默认 0（`os/web/04:148`）。
7. **轻量更新（补丁分片）。**
   - UPDATE 在受影响分区分块号，和插入共用序列。故障点 `smt_lightweight_update_sleep_after_block_allocation`（`0s/03100_lwu_13:21`）。
   - 然后写补丁分片：只含改动的列，再加 `_part, _part_offset, _block_number, _block_offset, _data_version`。
   - `select_sequential_consistency=1` 时，UPDATE 只读拿到块号的那些分区（`os/web/63:337`）。
   - 补丁合并不能跨过在途合并或变更要用的数据版本（`os/web/63`）。
   - 补丁可以互相合并（`0s/03100_lwu_09_different_structure.reference:21-23`）。
8. **轻量删除。** 写 `_row_exists=0` 的补丁（`os/web/11`）。

### 7.2 不知道的

- 条目的序列化格式和节点名（RMT 是 `0000000001` 这样的顺序号）。
- `mutations_pointer` 的含义（推断：副本已装载到哪个条目）。
- `Mutations` 类的其它接口。

---

## 八、ALTER 和元数据版本

还原：
1. 表结构全表一份：`<表>/metadata`、`<表>/columns`，节点版本就是元数据版本。（推断：沿用 RMT）
2. 每个分片的元数据版本写在虚拟分片的属性里，不写 `metadata_version.txt`（`os/web/62:800`；`MergeTreeData.h:1256` 的虚函数 `storesMetadataVersionInPartAttributes()`；`MTS:2142`）。（直接看到）
3. 各副本异步拉新结构（`os/web/04:144`）。启动时私有类 `MetadataUpdater::doUpdate` 跑一遍（`os/web/66:591`）。副本把装好的版本写进 `replicas/<r>/metadata_version`。（推断）
4. `alter_sync=2` 等所有副本报告新版本（`os/web/64:199`）。`SYNC REPLICA` 不应用结构（`0s/04758:22-23`、`02319:3`）。
5. 和 RMT 不同的可改设置：`index_granularity` 等可以改（`MTS:3200-3211` `isSMTReadonlySetting`）。`ON LOCAL GROUP` 按副本组覆盖设置（`os/web/34:417,487-492`，master）。
6. 库级 DDL 走 Shared Catalog，不在本文范围。

**不知道的**：结构变更和数据变更怎么排序（RMT 用 `alter_version` + 日志）。

---

## 九、分区操作

| 操作 | 还原 | 等级、证据 |
|---|---|---|
| DROP PARTITION / TRUNCATE | 在虚拟分片里放一个“删除范围”未来分片，再在 Keeper 提交；其它副本通过分片集合看到（`os/web/61:255`：“through RMT log or SMT parts list”） | 推断（`os/web/04:64` 说虚拟分片含“dropped partitions”） |
| DETACH PARTITION | 对所有副本一起生效 | 直接看到：`0s/03822:3` |
| REPLACE / ATTACH FROM / MOVE TO TABLE | 1～2 个 Keeper 事务，不等别的副本；提交后返回，不看 `alter_sync`；发起副本立即同步（`shared_merge_tree_sync_parts_on_partition_operations`=true，`Settings.cpp:8550`）；冲突就重试（`PE` `SharedMergeTreePartitionOperationRetries`）；故障点 `smt_clone_partition_pause_before_commit` | 直接看到：`os/web/04:150`、`os/web/61:242` |
| 来源限制 | 不能从普通 MergeTree 或临时表 REPLACE（`0s/02731:2`）；不做 `canReplacePartition` 的粒度检查（`0s/04150:1-5`） | 直接看到 |
| FORGET PARTITION、空分区清理 | 见第三节第 6 条 | 直接看到 |
| FETCH PARTITION、MOVE PART TO SHARD | 不支持 | 直接看到：`0s/00715:3`、`05842:4` |
| DROP PART + 故障点 | `smt_detach_part_replica_set_change_before_commit`：提交前副本集合变了要处理 | 从符号推出 |

**不知道的**：

- “删除范围”在 Keeper 里怎么表示。
- REPLACE 的两个事务各做什么。推断：第一个分块号，第二个替换。

---

## 十、副本集合、不活跃副本、重启、只读

1. **激活。** 一个 multi 里做三件事（直接看到：`gtest_coordination.cpp:1463-1484`；`os/web/60:509-514`）：
   - 建临时节点 `is_active`；
   - `Set host`；
   - `Set replicas`（版本加 1）。
2. **`SharedMergeTreeRestartingThread`**（私有文件 `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp`）：
   - `runImpl` → `tryStartup` → `activateReplica` → `setNotReadonly`；
   - 丢会话时 `partialShutdown`：清掉 `replica_is_active_node`，表变只读；
   - Keeper 拒绝写时一直只读。真实事故是只读了约 2 小时（`os/web/60:418,459,506-514`）。（直接看到）
3. **副本集合缓存。** 后台更新，间隔在 [0, 1800 秒] 里随机（`MTS:1680`）。指标 `ReplicaSetUpdate*`、`Min/Max{Active,Inactive}Replicas`。（直接看到）
4. **不活跃副本。** 在 `inactive_replica_cutoff_seconds` 内仍算数：挡住旧分片删除和变更截断（`MTS:1685`）。（直接看到）
5. **启动。**
   - 不加载不活跃分片（`0s/05227:2`、`02482:3`）；
   - 同步预热 mark 缓存（`os/web/62:536`）；
   - 可以从对端拉内存数据（`_on_startup`，默认关）。
6. **下线。** 正常下线就是把自己从 Keeper 注销（`os/web/01:136`）。
7. **其它规则。**
   - SMT 不会“丢分片”（`0s/01165:2`）；
   - 坏分片上限默认 0，也就是一有坏分片就报错（`MTS` `shared_merge_tree_max_suspicious_broken_parts`）；
   - 检查分片走自己的路径（`0s/04506:8`）。
8. **连接。** `shared_merge_tree_use_zookeeper_connection_pool`（默认关）：可以用服务器级的 Keeper 会话池。不支持辅助 ZooKeeper（`0s/02442:2`）。

**不知道的**：

- `flags` 的内容。只知道有 `snapshot_cleaner_enabled` 一类。
- 只读期间正在跑的查询怎么处理。

---

## 十一、SYNC REPLICA 和读一致性

1. `SyncReplicaMode{DEFAULT, STRICT, LIGHTWEIGHT, PULL}`（`src/Parsers/SyncReplicaMode.h`）。官方 26.8 的 `trySyncReplica`（`InterpreterSystemQuery.cpp:2179`）只处理 RMT，SMT 分支被剥离。（直接看到）
2. SMT 上默认就是 LIGHTWEIGHT（`0s/02438:3`）：从 Keeper 刷新分片和变更，等本地处理完。它不等别的查询（`os/web/36:44`），也不应用结构（`0s/04758:22-23`）。（直接看到）
3. `STRICT`、`PULL` 能用（`0s/replication.lib:106-109` 对 Shared 表执行）。各自含义没看到。推断：PULL = 只更新虚拟分片；STRICT = 也等合并、变更在本地生效。
4. `select_sequential_consistency=1`（直接看到设置和故障点；做法推断）：
   - 先在 Keeper 做栅栏：故障点 `smt_select_sequential_consistency_before_keeper_fence`，推断是 `sync`；
   - 读：故障点 `..._after_keeper_get`；
   - 刷新虚拟分片，直到本地追上。退避 50 毫秒到 1000 毫秒，最多 10 次（`Settings.cpp:8794` 一带）；追不上报 `UNFINISHED`。
5. 读到旧数据是允许的（`os/web/44:165`）。同一节点、同一会话总能读到自己写的（`os/web/04`）。

---

## 十二、系统表和 SYSTEM 命令

| 项 | 还原 | 等级、证据 |
|---|---|---|
| `system.replicas` | 用 `StatusRequestsPools<StorageReplicatedMergeTree, StorageSharedMergeTree>`；SMT 要有 `using ReplicatedStatus = ReplicatedTableStatus` 和 `getStatus(ReplicatedStatus &, bool with_zk_fields)`；列和 RMT 一样；Cloud 另有 `virtual_parts_last_update_delay_from_last_change` | 直接看到：`StorageSystemReplicas.h:23-27`、`StatusRequestsPool.h:66,88`；新列见 `os/web/60:680`；`log_pointer`、`queue_size` 等对 SMT 取什么值不知道 |
| `system.mutations` | 走 `getMutationsStatus()`；列照官方 | 直接看到 |
| `system.virtual_parts` | 当前分片 + 未来分片 | 直接看到描述（`os/web/04:62-64`）；**列不知道**（官方文档页 404） |
| `system.shared_merge_tree_fetches` | 在途的元数据拉取 | 同上 |
| `system.shared_merge_tree_outdated_parts` / `_condemned_parts` | 见盘层文档 | `os/web/36:40` |
| `system.replication_queue` | SMT 没有队列 | 直接看到 |
| `SYSTEM STOP/START VIRTUAL PARTS UPDATE` | ActionLock 11；权限 `SYSTEM_VIRTUAL_PARTS_UPDATE`（`AccessType.h:380`） | 直接看到 |
| `SYSTEM STOP/START REDUCE BLOCKING PARTS` | ActionLock 12；权限 `SYSTEM_REDUCE_BLOCKING_PARTS` | 直接看到 |
| `SYSTEM STOP MERGES` | 只停本副本 | 直接看到 |
| `SYSTEM START/STOP CLEANUP` | SMT 不实现 `ActionLocks::Cleanup` | 直接看到：`0s/02491:3-6` |
| `STOP FETCHES` / `STOP REPLICATED SENDS` | 没有意义 | 直接看到：`0s/01013:3`、`01319:2` |
| `SYSTEM SCHEDULE MERGE` / `SYNC MERGES` | 要 `Manual` 选择器，SMT 下不可用 | 直接看到：`0s/04492:3` |

---

## 十三、设置总表（表协调相关；清理、盘相关见盘层文档）

| 设置 | 默认 | 作用 |
|---|---|---|
| `shared_merge_tree_max_parts_update_leaders_in_total` / `_per_az` | 6 / 2 | 分片更新 leader 数 |
| `shared_merge_tree_leader_update_period_seconds` / `_random_add_seconds` | 30 / 10 | 重查 leader |
| `shared_merge_tree_read_virtual_parts_from_leader` | true | 优先向 leader 拿 |
| `shared_merge_tree_initial_parts_update_backoff_ms` / `max_` | 50 / 5000 | 更新退避 |
| `shared_merge_tree_idle_parts_update_seconds` | 3600 | 兜底更新 |
| `shared_merge_tree_virtual_parts_discovery_batch` | 1 | 每批分区数 |
| `shared_merge_tree_parts_load_batch_size` | 32 | 每批拉多少分片 |
| `shared_merge_tree_interserver_http_connection_timeout_ms` / `_timeout_ms` | 100 / 10000 | 节点间 HTTP |
| `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas`（`_on_startup`） | false | 从对端拉内存数据 |
| `shared_merge_tree_use_metadata_hints_cache` | true | 对端缓存提示 |
| `shared_merge_tree_enable_keeper_parts_extra_data` | true | 虚拟分片带属性、提交中块 |
| `shared_merge_tree_use_too_many_parts_count_from_virtual_parts` | 0 | 分片太多看共享数据 |
| `shared_merge_tree_memo_ids_remove_timeout_seconds` | 1800 | 记忆 ID 保留 |
| `shared_merge_tree_enable_automatic_empty_partitions_cleanup` / `empty_partition_lifetime` | true / 86400 | 空分区清理 |
| `shared_merge_tree_create_per_replica_metadata_nodes` | false | 每副本结构节点 |
| `shared_merge_tree_update_replica_flags_delay_ms` | 30000 | 重读 flags |
| `shared_merge_tree_replica_set_max_lifetime_seconds` | 1800 | 副本集合刷新 |
| `shared_merge_tree_inactive_replica_cutoff_seconds` | 0（= 2 个会话超时） | 不活跃副本宽限 |
| `shared_merge_tree_disable_merges_and_mutations_assignment` | false | 停分配 |
| `shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range` | 5 | 每段抢合并的副本数 |
| `shared_merge_tree_range_for_merge_window_size` | 10 | 块号窗口 |
| `shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold` / `_ms` | 1000000 / 0 | 推迟下次合并 |
| `shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations` | 0.5 | 重载判定 |
| 协调式合并 11 项 | 见 6.3 | — |
| `allow_reduce_blocking_parts_task` / `reduce_blocking_parts_sleep_ms` | true / 5000 | 阻塞分片清理 |
| `shared_merge_tree_use_zookeeper_connection_pool` | false | 会话池 |
| `shared_merge_tree_max_suspicious_broken_parts`（`_bytes`） | 0 | 坏分片 |
| 会话级 `shared_merge_tree_sync_parts_on_partition_operations` | true | 分区操作后同步 |
| 会话级 `shared_merge_tree_sequential_consistency_{initial,max}_parts_update_backoff_ms`、`_parts_update_max_retries` | 50 / 1000 / 10 | 一致读 |
| 会话级 `mutations_sync` / `alter_sync` 取值 3 | — | 只等活跃副本 |
| `notify_newest_block_number` | false | 把最新块号通知 SharedJoin / SharedSet（不做） |

---

## 十四、我们要实现什么（官方路径和类名）

有出处的名字照用。“名字我们定”的，按官方目录放。

| 官方路径 / 类 | 内容 | 名字出处 |
|---|---|---|
| `src/Storages/StorageSharedMergeTree.{h,cpp}`，类 `StorageSharedMergeTree` | 引擎本体，要有这些成员：`getZooKeeperPath`、`getStatus`、`allocateBlockNumbersInAffectedPartitions`、`mutate`、`alter`、`getMutationsStatus`、`isSharedStorage()=true`、`storesMetadataVersionInPartAttributes()=true` | `AsyncBlockIDsCache.cpp:5`、`StorageSystemReplicas.h:23-27`、`os/web/62:65`；`os/web/62:472`（zlareb1 引用私有 `StorageSharedMergeTree.cpp:8917`） |
| `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.{h,cpp}` | 激活、只读、重连 | `os/web/60:459` |
| `src/Storages/SharedMergeTree/MergeMutateIntention.h`，类 `MergeMutateIntention` | 合并、变更意图，析构时释放 | `FunctionsMergeTreePartInfo.cpp:5`；`FP` |
| `src/Storages/SharedMergeTree/SharedMergeTreeMutationEntry.h` | 变更条目，带每分区块号 | `BackupCoordinationReplicatedTables.cpp:5` |
| `src/Storages/SharedMergeTree/Mutations.cpp`，类 `Mutations`（`applySharedData`） | 变更状态，实现 `getCurrent/NextMutationVersion` | `os/web/62:261` |
| `SharedMergeTreeSink`（`commitPart`） | 写入、去重、记忆 ID | `os/web/34:279`（文件名我们定：`SharedMergeTree/SharedMergeTreeSink.{h,cpp}`） |
| `MetadataUpdater`（`doUpdate`） | 结构和变更的装载 | `os/web/66:591`（文件名我们定） |
| 虚拟分片类 + 更新任务 | 按分区发现、stat 缓存、退避、watch；实现 `getContainingPart`、`getPartsCoveredBy` | 指标名（类名我们定） |
| `scheduleDataProcessingJob` + `selectPartsFor{Rendezvous,Coordinated,Full}Fetch` | 本地跟上：拉元数据、处理 outdated、阻塞分片 | `PE`、`os/web/60:351` |
| 合并选择任务 + `DistributedMergePredicate<虚拟分片, Mutations>` | 方式 A | `PE` `SharedMergeTreeMergeSelectingTaskMicroseconds` |
| 合并协调者、worker（`CoordinatedMerges*`） | 方式 B | `PE`、`MTS`（类名我们定） |
| 分片更新 leader 选举 | 第二步 | `PE` |
| `OutdatedPartsQuorumThread`、`PartsKillerThread`、`SnapshotCleanerThread` | 见盘层文档第十五节 | — |
| `system.virtual_parts`、`system.shared_merge_tree_fetches` | 系统表（列我们定） | `os/web/04` |
| `InterpreterSystemQuery` 里补回被剥离的分支 | `trySyncReplica` 的 SMT 分支、`VIRTUAL PARTS UPDATE` / `REDUCE BLOCKING PARTS` 两个 case；`StorageSystemReplicas::readImpl` 收集 SMT 表；`ServerAsynchronousMetrics` 的 SMT 分支 | 剥离痕迹见上文；补回要有依据（按“官方文件只补回被删内容”） |

---

## 十五、怎么替换我们的第一版协议

| 第一版（照 SRMT） | 官方 | 怎么换 |
|---|---|---|
| 全表 `/block_number`，初值 0、先加 1，提交事务里 CAS 分配 | 每分区 `block_numbers/<分区>/block-` 临时顺序锁，从 0 开始，锁挂到提交 | 改成 RMT 的 `EphemeralLockInZooKeeper` 写法；提交 multi 里删锁；合并判定读 `getCommittingBlocks` |
| 提交里没有“提交中块”，合并不必挡 | 合并要挡住提交中块号 | 合并判定用官方 `DistributedMergePredicate` 的完整不变式（上一轮虚拟分片 + 提交中块） |
| `replicas/<r>/last_commit` 判定断线结果 | 记忆 ID（1800 秒）+ `unconditional_retry` | 删掉 `last_commit`；加记忆 ID 节点 |
| `/parts/<分区>/<名>` 小记录 + `/manifests` | 虚拟分片记录（带属性）+ 盘元数据 | 记录改成虚拟分片格式；`/manifests` 按盘层文档删掉 |
| 每台直读 Keeper，全表监听 | 按分区发现、stat 缓存、退避、兜底 3600 秒；leader 第二步 | 改写 `SharedMergeTreeSync.cpp` 成“虚拟分片更新 + 数据处理任务”两段 |
| 合并：本机选、Keeper 分配、接管 1800 秒（自造设置） | 方式 A（窗口 10、每段 5 个副本、意图）或方式 B（协调者，默认） | 先做方式 A 的官方参数；删掉自造的 `merge_takeover_seconds`；接管条件另查 |
| `cleanup_leader` 单表清理负责人 | `OutdatedPartsQuorumThread`（rendezvous 分组）+ 服务器级 PartsKiller | 按盘层文档 |
| 删分区写删除标记 | 虚拟分片里的删除范围；空分区 86400 秒后清理；FORGET PARTITION | 删除标记改成删除范围；补空分区清理 |
| 不支持变更、ALTER（线 A 方案用全表 N、`/updates/N`） | `mutations` + 每分区块号 + `Mutations::applySharedData` | 线 A 改为每分区块号；条目放 `<表>/mutations` |
| `SYNC REPLICA` 三种模式自定 | 默认 LIGHTWEIGHT，只刷新分片和变更 | 照官方语义改 |
| 没有 `system.virtual_parts` | 有 | 加 |

---

## 十六、还查不到、要我们自己定的

1. 虚拟分片、去重块、记忆 ID、意图、选举的 Keeper 节点名和编码。
2. 协调者和 worker 的 RPC，以及协调者死了以后怎么办。
3. 接管条件。
4. `SYNC REPLICA` 的 STRICT、PULL 在 SMT 上的确切含义。
5. `activate_coordinated_merges_tasks` 和 `enable_coordinated_merges` 的关系。
6. “阻塞分片”到底是什么。
7. `system.virtual_parts`、`shared_merge_tree_fetches` 的列。
8. 分片更新 leader 的选举方式、对端拉取的格式。

---

## 十七、需要你定的一件事

**合并先做哪种分配。**

- **推荐：先做方式 A**（各副本自己选，Keeper 意图，窗口 10，每段最多 5 个副本）。理由：
  - 它是方式 B 的底子：worker 领到后仍要在 Keeper 写意图、执行、提交；
  - 参数全有官方默认值；
  - 我们副本少，冲突不多。
- **备选：直接做方式 B**（协调者，官方 26.6 起默认）。好处是和官方当前默认一致。代价是：
  - 选举、RPC、分配算法全靠猜；
  - 协调者故障时的行为不知道；
  - 底下的意图提交仍然要做。

先做方式 A、把方式 B 列为第二步，可以吗？
