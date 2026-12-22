# SharedMergeTree 核心设计：照官方 SMT 重写（第三稿，2026-12-16）

状态：第八稿。第二至七稿分别按第 1-6 轮审查改（处理表第 16-21 节）；第八稿按用户 2026-12-16 对“副本可见”和 `_transactions` 的决定改（第 22 节）。第 4.3 节 `_transactions` 方案三家一致（O5、A5 同意）。没有改代码，没有动 git，没有编译，没有跑测试。
官方基线：`v26.8.65.19-lts`（下称“官方 26.8”）。文中 `文件:行` 都按这个标签。
新代码：在**新分支**上从官方原版重写引擎。v1（`ClickHouse-v1`）和第 0 步（`ClickHouse-cloud` 的 `smt-cloud`）的引擎代码只当反面参考和测试资产。

用户方向（2026-12-16）：
1. 完全照官方 SMT 的大设计做；闭源的部分我们自己实现。
2. 不加我们自己的保守限制，也不另造机制。
3. **只要找得到官方痕迹，就按痕迹定，不再问用户。** 只有没有任何痕迹的才问。
4. SRMT（SimpleReplicatedMergeTree，PR #136245）的设计全部不要。借用的点单列在第 13 节。
5. 第一稿第 15 节的 4 问已按推荐定（第 15.1 节）。

依据（下文简称）：
- 盘层文档：`2026-12-16-official-smt-reconstruction-disk.md`。表层文档：`2026-12-16-official-smt-reconstruction-table.md`。清单文档：`2026-12-16-official-cloud-components-inventory.md`。
- 两份偏离审查：`review-openai-official-deviation-1.md`（编号“简n”“n”）、`review-agy-official-deviation-1.md`（“C-Sn”“C-n”“B-n”）。
- 两份核心审查：`review-openai-core-1.md`（下称 O1-n）、`review-agy-core-1.md`（下称 A1-Mn、A1-Sn）。
- `os/` = `docs/official-sources/`。缩写：MTS = `src/Storages/MergeTree/MergeTreeSettings.cpp`；R = `src/Storages/StorageReplicatedMergeTree.cpp`；D = `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp`。

证据标记：
- **【官方】**：官方 26.8 代码、云块、设置说明、测试标签、官方文档里直接写着。
- **【旁证】**：第三方运行日志、后续版本的公开 PR、讨论帖。能说明方向，不当 26.8 契约。
- **【符号】**：只有名字（类名、指标名、故障点名），行为按名字推。
- **【推断】**：没有直接证据，按上面几类拼出来；都写了理由。

---

## 0. 结论

1. **分两层，照官方分工。**
   - 盘层：`s3_with_keeper` 盘。文件元数据放 Keeper，所有副本共用一棵文件树。对象删除归盘（死对象队列 + `BlobKillerThread`）。
   - 表层：“RMT 去掉复制日志”。每分区块号从 0 开始，公共分片集合（虚拟分片）按分区存在 Keeper。
2. **发布用一个 Keeper multi。** 一次发布 = 盘的文件元数据请求在前，表的请求放进 `additional_requests` 在后（【官方】`DiskCommitTransactionOptions.h`）。拿块号、写对象是发布之前的另几步，不在这个 multi 里。
3. **结果未知时绝不删可能已提交的对象。** 迟到的旧请求用官方的 `check_session_valid` 挡住（`ZooKeeper.h:622-636`）；之后用记忆 ID 或意图的尝试 ID 判定；判不出就不删对象（第 4.3、5.3、5.5 节）。
4. **删除范围（官方叫“阻塞分片”）管 DROP、TRUNCATE、REPLACE、MOVE、DETACH。** 写范围前照 RMT 处理范围内的在途块号锁（26.8 的现代锁是**等待**它消失，只有旧版插入锁才删，R:9033-9103），同步清范围内的去重散列；分区命令之间用 `alter_partition_version` 互斥（照 R:9325-9345）。被覆盖的分片再分批移走（第 5.6 节）。
5. **删除三步加两道检查。** 活跃 → outdated（HTTP 问所有活跃副本，含自己）→ condemned → 服务器级 `PartsKillerThread` 删文件元数据 → 盘的 `BlobKillerThread` 删对象。副本集合版本、快照锁、自己的临时锁都在最后的 multi 里核对（第 6 节）。
6. **合并两种分配都做，B 是默认。** 先做 A（意图写进 Keeper），它是 B 的底子；再做 B（协调者），`shared_merge_tree_enable_coordinated_merges` 默认 true。
7. **变更、ALTER、轻量更新直接复用 RMT 26.8 的公开做法**：`allocateBlockNumbersInAffectedPartitions`、`mutations` 版本号保证顺序、补丁默认 v2、统一去重散列 `deduplication_hashes`。
8. **v1 和第 0 步的表层协议全部删掉**；线 A、B、C 只留正确性教训（第 9 节）。
9. **Keeper 容量给了估算和压测条件**（第 12.3 节）。按默认 `old_parts_lifetime` = 480 秒估，outdated 分片的文件树是最大项（例子里约 88 万个节点），记忆 ID 约 18 万。
10. **第二稿的两个“无痕迹”问题都找到了痕迹**（第 15.2 节）。第三稿 15.3 的三处都已三家一致：第 2、3 处见第 15.2 节；第 1 处（`_transactions`）见第 4.3 节（O5、A5 同意）。

---

## 1. 依据和规矩

### 1.1 推测闭源部分时用的官方痕迹

| 痕迹 | 用来定什么 | 例子 | 标记 |
|---|---|---|---|
| 云块里的 include、调用、构造参数 | 文件路径、类名、接口 | `MetadataStorageFactory.cpp:151-177` 构造 `MetadataStorageFromKeeper` | 【官方】 |
| 公开接口里专为云写的类型 | 提交协议 | `DiskCommitTransactionOptions.h:16-114` | 【官方】 |
| RMT 26.8 的公开实现 | 块号、变更顺序、轻量更新、去重 | R:6808、8558-8583、8764-8800；`InsertDeduplication.cpp` | 【官方】 |
| 设置名和说明 | 行为和默认值 | MTS:1226-1231、1262-1291、1548-1695、2142-2280；`ServerSettings.cpp:1362-1380` | 【官方】 |
| 指标、事件名 | 组件划分、流程步骤 | `CurrentMetrics.cpp:460-476`；`ProfileEvents.cpp:1362-1431` | 【符号】 |
| 故障点名 | 流程里的关键时刻 | `FailPoint.cpp` 的 42 个 `smt_*` | 【符号】 |
| 测试标签理由、注释、参考输出 | 用户可见的行为 | `02438` 默认 LIGHTWEIGHT；`02995:23` “Same with old_parts_lifetime for SMT” | 【官方】 |
| 官方文档 | 用户可见的行为 | `os/web/04`、`os/web/19` | 【官方】 |
| `tests/casa_del_dolor/properties.py` | 盘、服务器配置写法和取值范围 | `:672-683`、`:1241-1245` | 【官方】 |
| 第三方实例日志 | Keeper 节点名 | `os/web/60:150-210`（ApsaraDB 24.2） | 【旁证】 |
| Alexey 的评论 | 大方向 | `os/web/67:147`：SMT 与 RFC #13978 “uses the same principle”，“with only shared storage support” | 【旁证】：同原则，不是同布局 |
| 后续上游 PR、master 代码 | 方向 | `os/web/62`（`rewritePartitionScopeToIds` 等，26.8 公开树里没有） | 【旁证】 |

RFC #13978 给的方向（只取原则）：所有副本共用一个分片集合；没有 `log` 和 `queue`；合并意图持久化（`os/web/67:56-67`）。

### 1.2 直接复用的官方公开代码

| 代码 | 用在哪 |
|---|---|
| `EphemeralLockInZooKeeper`、`EphemeralLocksInAllPartitions`（`EphemeralLockInZooKeeper.cpp:170-250`） | 块号锁 |
| R:7697-7710 建分区节点的写法（同一 multi 里 `Set block_numbers`） | 新分区 |
| R:6808 `allocateBlockNumbersInAffectedPartitions` | 变更、轻量更新拿号 |
| R:8558-8583（以及 7129） | 变更条目顺序：先读 `mutations` 版本，带版本 `Set` + 建顺序节点 |
| R:8764-8800 | 轻量更新的拿号、等待、快照处理 |
| `MergeTreeCommittingBlock`（`.h:12-20`、`.cpp:47-81`） | 块号锁数据的序列化 |
| `DistributedMergePredicate`（`Compaction/MergePredicates/DistributedMergePredicate.h`） | 合并判定，含证明里的读取顺序 |
| `ReplicatedMergeTreeMutationEntry` 格式 | 变更条目写法参照 |
| `ReplicatedMergeTreeTableMetadata` | `<表>/metadata` 的格式和比对（粒度比较传 `check_index_granularity = false`） |
| `InsertDeduplication.cpp`、`DeduplicationInfo`、`ReplicatedMergeTreeSink.cpp:352-357, 479-517` | 统一去重散列、部分重复的筛选 |
| `AsyncBlockIDsCache<StorageSharedMergeTree>`（云块已实例化），目录名 `deduplication_hashes` | 去重缓存（R:457 同样用法） |
| `ZooKeeperRetries::unconditional_retry`（`.h:299-301`，注释 “This is used in SharedMergeTree”） | 写入重试 |
| `ZooKeeper::multi/tryMulti/tryMultiNoThrow(…, check_session_valid = true)`、`addCheckSessionOp`、`initSession`（`ZooKeeper.h:437-444, 622-636`；`ZooKeeper.cpp:1546-1565`）；`ReplicatedMergeTreeSink.cpp:1021, 1031-1046, 1090-1107` 的用法 | 挡住旧会话迟到的请求：新会话启动时把 `/clickhouse/sessions/<zookeeper_name>/<server_uuid>` 的版本加 1，带检查的 multi 尾部核对这个版本 |
| R:9033-9103 `clearLockedBlockNumbersInPartition`、`clearBlocksInPartition`（R:9761、10282 的调用） | 写删除范围前处理范围内在途锁（**闭区间**；旧版 `LEGACY_LOCK_INSERT` 锁删掉，其它锁等它消失，受 `lock_acquire_timeout` 和关机控制）、清去重散列 |
| `ReplicatedMergeTreeSink.cpp:1182-1185` | 插入的锁被取消时报 `QUERY_WAS_CANCELLED`，不换号重试 |
| R:9325-9345、9501、10330-10351 `alter_partition_version` | 分区命令之间互斥 |
| `MergeTreeData.cpp:10263-10318` `assertNoPatchesForParts`（R:9300、9645、10209、10286-10301 调用） | 来源分片有未应用的补丁时拒绝 DETACH、MOVE、REPLACE |
| R:7241-7288 | 删除范围的假分片：`level = MAX_LEVEL`、`mutation = MAX_BLOCK_NUMBER` |
| `Core/Settings.cpp:1018-1026` `replication_wait_for_inactive_replica_timeout`（默认 120 秒）；R:7731-7786、7811-7838、809-816 | 等失活副本的时限和报错 |
| `src/Disks/tests/gtest_metadata_local_disk.cpp:92-132` | 硬链接计数语义：单个文件为 0，建一个链接后两边都是 1，改写一边两边都可见 |
| `CheckStat`（`KeeperStorageImpl.cpp:1210-1235`；字段填 -1 表示不比较，`gtest_coordination_storage.cpp:1653-1668`） | 按 czxid、ephemeralOwner 核对节点实例 |
| `ReplicatedMergeMutateTaskBase.cpp:130-145`、MTS:1754-1756 `max_postpone_time_for_failed_mutations_ms` = 5 分钟 | 变更失败的记录和退避 |
| `PatchPartsLock`、`PatchParts/PatchPartsUtils.cpp` | 轻量更新的锁和补丁格式 |
| `BackupCoordinationReplicatedTables` | 备份协调（用户已定 Q14） |
| `BlobKillerThread`（`Replication/BlobKillerThread.cpp`） | 删对象（它要求 `getBlobsToRemove` 加锁，事件 `BlobKillerThreadLockedBlobs`） |
| `DataPartStorageOnDiskPacked::tryCommitTransaction`（`.cpp:569-613`） | `Full` 存储照它写 |
| `MetadataStorageFromMemory`（`wrapWithMemoryMetadata`） | `blobs.list` 模式 |

### 1.3 官方文件改动的规矩

- 官方文件只“补回被剥离的私有内容”，每处有出处，包在 `#if CLICKHOUSE_CLOUD` 里。
- 功能代码全部放在我们按官方路径新建的文件里。
- 不把后续上游的公开功能当成“被剥离的私有代码”塞进公共文件（O1-10）。需要同样效果时，写在 SMT 私有代码里。

---

## 2. 组件清单

### 2.1 盘层

| 官方路径 / 类 | 职责 | 名字证据 |
|---|---|---|
| `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.{h,cpp}`，类 `MetadataStorageFromKeeper : IMetadataStorage` | Keeper 文件树、读、缓存、`refresh`、死对象队列四个函数、后台清理 | 【官方】`MetadataStorageFactory.cpp:6, 173` |
| 同文件，类 `MetadataStorageFromKeeperTransaction : IMetadataTransaction` | 收集请求；`commit`、`tryCommit` 拼 multi；折叠链式改名 | 类名【推断】；接口【官方】`IMetadataStorage.h:36-160` |
| 同目录 `KeeperBlobManager.{h,cpp}` | `_blob_manager`：引用计数、死对象队列和租约 | 子树名【官方】`CurrentMetrics.cpp:463`；文件名【推断】 |
| 同目录 `MetadataStorageFromKeeperCache.{h,cpp}` | 每副本内存缓存；序列化成“元数据提示” | 配置名【官方】casa_del_dolor；文件名【推断】 |
| `src/Storages/MergeTree/DataPartStorageOnDiskFullCloud.cpp` | `DataPartStorageOnDiskFull::tryCommitTransaction`、`undoTransaction` | 声明【官方】`DataPartStorageOnDiskFull.h:50-55` |
| 盘类型 `s3_with_keeper` | 开源已注册 | 【官方】`RegisterDiskObjectStorage.cpp:73-74, 120` |

### 2.2 表层（在 `src/Storages/` 下）

| 官方路径 / 类 | 职责 | 名字证据 |
|---|---|---|
| `StorageSharedMergeTree.{h,cpp}` | 引擎本体：建表、读、写入口、ALTER、分区命令、`getStatus`、`getZooKeeperPath`、`isSharedStorage() = true`、`storesMetadataVersionInPartAttributes() = true` | 【官方】`AsyncBlockIDsCache.cpp:5`、`StorageSystemReplicas.h:23-27`、`MergeTreeData.h:1256` |
| `SharedMergeTree/SharedMergeTreeRestartingThread.{h,cpp}` | 激活、只读、丢会话、重连 | 【旁证】`os/web/60:506` |
| `SharedMergeTree/SharedMergeTreeSink.{h,cpp}`（`commitPart`） | 写入、去重、记忆 ID、结果未知判定 | 函数名【旁证】`os/web/34:279`；文件名【推断】 |
| `SharedMergeTree/MergeMutateIntention.h` | 合并、变更意图 | 【官方】云块 include `FunctionsMergeTreePartInfo.cpp:5` |
| `SharedMergeTree/SharedMergeTreeMutationEntry.h` | 变更条目 | 【官方】云块 include `BackupCoordinationReplicatedTables.cpp:5` |
| `SharedMergeTree/Mutations.{h,cpp}`（`applySharedData`） | 变更状态 | 【旁证】`os/web/62:261, 267`；其它方法【推断】 |
| `SharedMergeTree/MetadataUpdater.{h,cpp}`（`doUpdate`） | 装载表结构 | 类名【旁证】`os/web/66:591` |
| `SharedMergeTree/VirtualParts.{h,cpp}` | 虚拟分片：分区缓存、`getContainingPart`、`getPartsCoveredBy` | 指标【符号】；类名【推断】 |
| `SharedMergeTree/SharedMergeTreePartsUpdater.{h,cpp}` | 更新任务、watch、退避、leader | 【符号】`SharedMergeTreeVirtualPartsUpdates*` |
| 同上，`scheduleDataProcessingJob` | 本地跟上：拉取、处理 outdated、处理阻塞分片 | 【符号】同名事件 |
| `SharedMergeTree/SharedMergeTreeMergeSelectingTask.{h,cpp}` | 方式 A | 【符号】 |
| `SharedMergeTree/MergeCoordinator.{h,cpp}`、`MergeWorker.{h,cpp}` | 方式 B | 【符号】`CoordinatedMerges*` |
| `SharedMergeTree/SharedMergeTreeMergeMutateTask.{h,cpp}` | 执行合并、变更，提交 | 【推断】 |
| `SharedMergeTree/OutdatedPartsQuorumThread.{h,cpp}` | outdated 确认、变更截断、记忆 ID 和去重散列清理 | 【官方】MTS:1685-1691 说明原文 |
| `SharedMergeTree/ReduceBlockingPartsTask.{h,cpp}` | 删除范围的收尾和移除 | 【官方】MTS:1226-1231、1692；文件名【推断】 |
| `SharedMergeTree/SharedMergeTreeInterserverEndpoints.{h,cpp}` | 节点间 HTTP | 设置【官方】；文件名【推断】 |
| `SharedMergeTree/SharedMergeTreePartCheckThread.{h,cpp}` | 检查分片 | 【官方】`stress_tests.lib:406-408` |
| `System/StorageSystemVirtualParts` 等四张表 | 见 7.2 | 表名【官方】`os/web/04:58-68`、`os/web/36:40` |

### 2.3 服务器级

| 组件 | 职责 | 证据 |
|---|---|---|
| `PartsKillerThread` | 每张表每 30 + 随机 0～10 秒一轮；线程池 128；每轮最多取 100000 条 | 【官方】`ServerSettings.cpp:1362-1373`；`02491` |
| `SnapshotCleanerThread` | 每 120 秒；线程池 128 | 【官方】`ServerSettings.cpp:1374-1379` |
| 配置段 `<shared_merge_tree><disk>` | SMT 表默认盘 | 【官方】`ServerSettings.cpp:2256`；casa_del_dolor `:1241-1245` |

### 2.4 要补回的官方文件分派（新分支上重做）

| 位置 | 补回什么 | 出处 |
|---|---|---|
| 第 0 步第二节第 1-15、17-20 条 | 开关、CMake、`IDataPartStorage` 四个虚函数、`is_prewarmed`、桩需要的声明、引擎注册、`system.replicas` 收 SMT | 第 0 步计划 |
| `InterpreterSystemQuery.cpp` | `SYNC REPLICA`、`DROP REPLICA`（含 `FROM ZKPATH`，见 7.1）、`RESTART REPLICA(S)`、`STOP/START VIRTUAL PARTS UPDATE`、`REDUCE BLOCKING PARTS`、`WAIT LOADING PARTS` 的 SMT 分派。只放分派，不放判断逻辑 | `ActionLocksManager.cpp:23`；`AccessType.h:380-381` |
| `InterpreterCreateQuery.cpp:904, 2737, 3710` | 按每处原来的语义认 SMT：904 是设置来源（读 `<replicated_merge_tree>`，和 `registerStorageMergeTree.cpp:707` 一致），2737 是“Replicated 库只许复制引擎”，3710 是 `{uuid}` 宏检查 | 审查 C-8；`:1918`、`DatabaseReplicated.cpp:1258` |
| `InterpreterCreateQuery::convertTableEngineForCloud`、`allowPreserveEngine` 的定义和调用点 | `cloud_mode_engine` 0-4 全部五种（2：改成 Shared；3：显式给了远端盘的保留；4：3 + Distributed 改 Alias） | 【官方】`Settings.cpp:6547-6559`、`InterpreterCreateQuery.h:150-153, 220-221` |
| `ServerAsynchronousMetrics.cpp` | SMT 指标分支 | 【官方】`:42` |
| `registerStorageMergeTree.cpp` 云块 | 8 个变体 | 【官方】`os/web/04:22, 97` |

`convertTableEngineForCloud` 第 0 步只做分派和空实现（保持 `cloud_mode_engine = 1` 的开源行为）；第 13 步写完整实现后才对外可用（O1 两份 (c) 回查）。

---

## 3. Keeper 布局

### 3.1 表

表根 `/clickhouse/tables/{uuid}/{shard}`（下称 `<表>`）。第三方日志里 `{shard}` 是 `default`（【旁证】）。

| 节点 | 类型 | 内容 | 证据 |
|---|---|---|---|
| `metadata`、`columns` | 持久 | 表结构；`metadata` 的数据版本 = 元数据版本（照 RMT） | 名字【旁证】`os/web/60:157-159`；版本关系【推断】 |
| `path_on_disk` | 持久 | 共享盘上的表目录：建表时随机生成一个 UUID，值 = `shared_merge_tree/<随机 UUID>/`；所有副本从 Keeper 读它，和本机的 `store/<表 UUID>/` 分开 | 节点名【旁证】`os/web/60:199-200`；值的格式【推断】，用户 2026-12-16 定 |
| `replicas` | 持久 | 激活副本的 multi 里 `Set` 一次，版本加 1 | 【官方】`gtest_coordination.cpp:1463-1484` |
| `replicas/<r>/{host, flags, metadata_version, mutations_pointer, creator_info}` | 持久 | 副本信息；`metadata`、`columns` 只在 `shared_merge_tree_create_per_replica_metadata_nodes = 1` 时建 | 【旁证】`os/web/60:180-187`；【官方】MTS:1647 |
| `replicas/<r>/is_active` | 临时 | 在线标记；它的 `czxid` 当“副本代” | 名字【旁证】；用作代【推断】 |
| `block_numbers/<分区>` | 持久 | 子节点 `block-NNNNNNNNNN` 临时顺序锁，数据 `CommittingBlock` | 【官方】`03100_lwu_13:52`、`02995` |
| `mutations/<NNNNNNNNNN>` | 持久顺序 | `SharedMergeTreeMutationEntry` | 目录【旁证】；顺序节点【推断】，照 RMT |
| `lightweight_updates`、`lightweight_updates/in_progress` | 持久 | 轻量更新锁的父节点（sync 用 `/lock`，auto 用 `in_progress/update-`，async 不加锁） | 【官方】`PatchPartsLock.cpp:55, 90, 140-141, 361-369` |
| `parts` | 持久 | 分区集合；建删分区时 `Set` 它 | 【推断】 |
| `virtual_parts` | 持久 | 表级通知节点：任何改虚拟分片的 multi 都无版本 `Set` 它一次，非 leader 副本只挂它的数据 watch | 【旁证】master 的 `bumpVirtualPartsForStorages`（`os/web/34:184-190, 259-263`）；26.8 用法【推断】 |
| `parts/<分区>` | 持久 | 一个分区的虚拟分片；记录有任何变化都 `Set` 它一次 | 【推断】（第 3.4 节） |
| `parts/<分区>/<名>` | 持久 | 一条虚拟分片记录：活跃分片、意图、删除范围 | 【推断】 |
| `deduplication_hashes` | 持久 | 统一去重散列，平铺 | 【官方】MTS:1262-1291、R:457、`InsertDeduplication.cpp:75-89` |
| `memo_ids/<分桶>/<记忆 ID>` | 持久 | 插入记忆，按 60 秒分桶；值 = 分片名 | 设置【官方】MTS:1613；位置、分桶【推断】（A1-M8） |
| `alter_partition_version` | 持久 | 分区命令之间互斥：每个分区命令读它的版本，提交时带版本 `Set` | 【官方】RMT 同名节点（R:9325-9345）；SMT 用法【推断】 |
| `outdated_parts/<批>` | 持久 | outdated 记录，紧凑格式（一个节点存一批） | 事件【符号】；格式【推断】 |
| `condemned_parts/<名>`、`condemned_parts/<名>/lock` | 持久、临时 | condemned 记录；`lock` 是删除者的临时锁 | 【推断】（A1-S1） |
| `snapshot_parts/<名>`、`snapshot_parts/<名>/lock` | 持久、临时 | 被快照锁住、已移出 condemned 的分片；`lock` 是 SnapshotCleaner 的临时锁 | 【推断】（A1-M8 第 3 条、A2-S1） |
| `parts_update_leaders`、`parts_update_leaders/<可用区>/leader-NNNN` | 持久、临时顺序 | 分片更新 leader 选举；父节点建表时建，可用区子目录首次选举时 `createIfNotExists` | 【推断】 |
| `merge_coordinator`、`merge_coordinator/leader-NNNN` | 持久、临时顺序 | 合并协调者选举；父节点建表时建 | 【推断】 |

**带临时 `lock` 子节点的父节点**（`condemned_parts/<名>`、`snapshot_parts/<名>`、`_blob_manager/dead/<n>`）：删父节点的 multi 一律是 `CheckStat(<父>, version, czxid)`（拿锁后读到的实际父记录，必须和拿锁前列到的一致）+ `CheckStat(<父>/lock, ephemeralOwner = 自己的会话, czxid = 自己建的那把)` + `Remove(<父>/lock)` + `Remove(<父>, 版本)`。成功后锁对象 `setAlreadyRemoved()`（`ZooKeeper.h:804-826`），不让析构按路径再删。部分失败、全失败释放锁时也核对锁的 czxid，回写抛错不能让活会话一直占锁（O3-7）。非空节点直接 `Remove` 会 `ZNOTEMPTY`（【官方】`KeeperStorageImpl.cpp:626`）；核对 czxid 防止会话抖动后删掉别人的锁。中间批只核对锁，不删锁（A2-N3、O2-7）。

### 3.2 盘

`<盘>` = 盘的 Keeper 前缀 = 对象键前缀（【官方】`MetadataStorageFactory.cpp:169-171`）。

| 节点 | 内容 | 证据 |
|---|---|---|
| `<盘>/<盘内路径>` | 目录节点、文件节点。文件节点 = 标准 `DiskObjectStorageMetadata` 记录（版本 5），或者指向一个共享“链接记录”的引用（见下一行） | 【推断】 |
| `<盘>/_blob_manager/links/<链接 ID>` | **硬链接**：第一次给文件建硬链接时，把它的记录挪到这里，两个路径节点都只存“链接 ID”。值 = 记录 + 引用数 n。`getHardlinkCount(path)` = n - 1（单个文件为 0，建一个链接后两边都是 1；改写一边，两边都可见），照 `gtest_metadata_local_disk.cpp:92-132` 的语义（O3-7）。空文件、内联文件同样可以链接 | 结构【推断】；语义【官方】单测 |
| `<盘>/_transactions/<ServerUUID>/<盘名编码>/<事务 ID>` | 只给普通 `commit()` 用的提交证据，按服务器实例和盘名归属；见 4.3（三家一致；按盘名细分：2026-12-17 偏离修正第 5 条） | 【推断】 |
| `<盘>/_blob_manager/refcount/<对象键>` | 被 2 个以上 `blobs.list` 分片共用的对象的计数（只为这种情况建，照指标说明原文） | 【官方】`CurrentMetrics.cpp:463` |
| `<盘>/_blob_manager/dead/<顺序号>` | 死对象队列：一批对象（序列化格式复用 `StoredObject`：键、大小、位置）+ 进队时间 | 接口【官方】`IMetadataStorage.h:128, 156-160, 327-331`；节点【推断】 |
| `<盘>/_blob_manager/dead/<顺序号>/lock` | 临时：某台 `BlobKillerThread` 正在删这一批 | 【推断】，依据 `BlobKillerThreadLockedBlobs` |
| `<盘>/<分片目录>/blobs.list` | `blobs.list` 模式 | 设置【官方】；位置、格式【推断】 |

第一稿的 `_blob_manager/transactions`（每次写入、上传前就建的进行中记录）**删掉**（第 4.4 节）。上表的 `_transactions` 不同：它在提交 multi 里才建，只证明“这笔已提交”，不登记上传中的对象。

### 3.3 服务器

| 节点 | 内容 | 证据 |
|---|---|---|
| `/clickhouse/snapshot/<表 UUID>/<分片名>` | 快照锁 | 【官方】`os/web/19` |
| `/clickhouse/snapshot/committed/<快照名>` | 快照已提交 | 【官方】`BackupsWorker.cpp:724-731, 813-819` |

### 3.4 虚拟分片记录

**记录类型**（字段格式【推断】）：

| 类型 | 名字 | 字段 |
|---|---|---|
| 活跃分片 | 分片名，如 `all_0_5_1` | 属性：`metadata_version`（一律写，第 5.7 节）；其它可选属性（`shared_merge_tree_enable_keeper_parts_extra_data` = 1 时写，= 0 时不写）；`locked_by`（锁住它的意图 ID，可空） |
| 意图 | `intention-<结果分片名>` | 意图 ID（随机 UUID）、类型、来源分片名和读到的版本、领取副本、领取副本的 `is_active` czxid、`mutation_version`、合并参数 |
| 删除范围 | 假分片名：`level = MAX_LEVEL`、`mutation = MAX_BLOCK_NUMBER`（照 R:7241-7288；只有 MAX_LEVEL 会因 `contains` 比较 mutation 而漏掉有变更版本的分片，`MergeTreePartInfo.h:84-98`，O3-4） | 范围、来源命令（DROP PARTITION、TRUNCATE、REPLACE、MOVE、DETACH PARTITION）。单个分片的 DROP PART、DETACH PART 不用假范围，见第 5.6 节 |

**为什么这样选：**
- 虚拟分片 = 当前分片 + 进行中的合并、变更、删分区（【官方】`os/web/04:62-64`）。三类记录放同一个分区目录，读一次就完整。
- 意图要“把来源标记为锁住”（【旁证】`os/web/21:325`）。来源记录上带版本 `Set locked_by`，两个意图抢同一来源时后者 `ZBADVERSION`。指标 `SharedMergeTreeAssignedCurrentParts`（“parts locked by merge or mutation”）与此一致。
- 删除范围用假分片名：官方公开代码已有 `isFakeDropRangePart()`（`MergeTreePartInfo.h:125-129`）、`FutureMergedMutatedPart::blocking_parts_to_remove`（`.h:27`）。

**变化怎么让别人看见**（O1-8、A1-M5）：
- ClickHouse Keeper 26.8 里，子节点 `Set` 会加父节点 `cversion`，但只触发子节点自己的 CHANGED 事件，**不触发父节点的子节点列表 watch**（【官方】`KeeperStorageImpl.cpp:880-886, 916-930`）。父节点 stat 也不含各子节点的 `mzxid`。
- 所以：任何改 `parts/<分区>/*` 的 multi，都同时 `Set parts/<分区>` 和 `Set virtual_parts`（空数据）。这和官方激活副本时 `Set replicas` 是同一个手法。
- **这两个 `Set` 一律不带版本（版本 -1）**，只用来通知，不做 CAS（A2-N1）。带版本会让热分区里每次写入都把合并提交打成 `ZBADVERSION`，合并要反复重做。正确性靠各条记录自己的版本检查，不靠分区节点版本。
- 分区缓存的键 = `parts/<分区>` 的 `(czxid, version, cversion, pzxid)`。
- leader 给每个分区挂数据 watch；`parts` 挂子节点 watch 发现新建、删除的分区；所有副本挂 `virtual_parts` 的数据 watch（O2-5：非 leader 只挂 `parts` 会收不到已有分区里的新分片）。
- 分区删了再建：用 `czxid` 区分新旧实例，旧实例的缓存、迟到的拉取结果、旧 leader 的回复一律丢弃。“版本不同”不等于“更新”：只接受同一实例里版本更大的结果（O2-5）。

---

## 4. 盘元数据层和提交协议

### 4.1 文件树

1. 盘内每个目录、文件对应一个 Keeper 节点。
2. 对象键随机（【官方】`ObjectStorageKeyGenerator.cpp:12-43`），改名、硬链接只改 Keeper。
3. `isTransactional() = true`；`appliesOperationsEagerly() = false`。
4. `supportsInlineData() = true`（只对覆盖写；按 `WriteSettings::inline_file_max_bytes`）。`supportsEmptyFilesWithoutBlobs() = true`。
5. 目录并发创建沿用 D 里的重试（`DiskObjectStorage.cpp:453-472`）。
6. 缓存：`refresh`、`updateCache`、`invalidateCache`。
7. 不支持零拷贝；RMT 拒绝这种盘；普通 MergeTree 可以用（casa_del_dolor 随机给存储策略配它）。

**事务折叠**（A1-M6 第 2 条，O1 建议 9）：D 在提交时才按 `operations_to_execute` 逐个回放到元数据事务（D:112-119, 368-421, 645-651）。`MetadataStorageFromKeeperTransaction` 在回放时把链式 `moveDirectory`、`setLastModified`、写后改名折叠成对**最终路径**的建节点请求。没发布过的临时路径（`tmp_insert_*` 等）永远不出现在 Keeper，所以不需要另加随机后缀。

第二稿“事务内的读走叠加视图”**撤回**：事务接口没有读操作（`IMetadataStorage.h:30-40`），写入器提交前也不经过它读排队的操作（O2-2）。写入器提交前读自己写的文件，走的是 26.8 现有的写入器内存状态，实现时按真实调用点核对。

### 4.2 两种提交入口

| 入口 | 谁用 | 失败时 D 做什么 |
|---|---|---|
| `tryCommit(MetaInKeeperCommitOptions)` | 分片存储 `tryCommitTransaction`（SMT 的写入、合并、分区命令） | 失败时换新元数据事务，下次按 `operations_to_execute` 重放；`canRollbackBlobs` 为假（硬件错误或 `need_rollback_blobs = false`）就不删对象（D:688-760） |
| `commit(NoCommitOptions)` | 普通 MergeTree、FREEZE、盘的其它普通写 | **任何异常都 `undo()`，直接删 `written_blobs`**（D:665-678、765-781） |

发布 multi（【官方】接口，内容【推断】）：
```
multi = [盘请求 …] + [additional_requests …]
盘请求 = 建/改/删文件、目录节点；refcount 的检查和加减；死对象入队
返回 MetaInKeeperCommitOutcome{code, responses, first_additional_request_idx}
```
拿块号、上传对象是发布之前的步骤，不在这个 multi 里（O1-1）。

`may_retry` 和 `need_rollback_blobs` 分开用（O1-1、O2-2）：
- D 决定删不删对象**只看** `needRollbackBlobs` / `canRollbackBlobs`，**不看 `may_retry`**（`DiskCommitTransactionOptions.h:68-105`；D:695-712, 736-754）。
- 所以：一次提交里的对象要在下一次尝试复用、或要等判明结果的（写入、合并重发、分区命令重试），一律传 **`may_retry = true` 和 `need_rollback_blobs = false`**（O3-1：`may_retry` 默认 false，Packed 的 `tryCommitTransaction` 在 `mayRetryCommit` 为假时会清掉事务，`DataPartStorageOnDiskPacked.cpp:569-613`，之后既不能重发，`undoTransaction()` 也可能空返）。`may_retry = true` 只表示“保留事务”，不等于无条件重试。预提交异常、查询取消、丢回包分开测。
- 只有表层**证明**这批对象终局未提交、也不再复用时，才显式调分片存储的 `undoTransaction()` 删对象。判不出就不删，留给垃圾清理程序。
- `check_session_valid = true` 不是 `MetaInKeeperCommitOptions` 的字段：由私有元数据事务在调 `tryMultiNoThrow(…, true)` 时传（O3-1）。上文和第 5 节示例里的写法是简记。
- 盘内请求失败时 `getFirstFailedPath` 只给统一占位符 `"<in disk transaction>"`，Keeper 的错误子响应也不含路径（`IKeeper.h:161-171`）。所以**盘内冲突由私有盘层分类**：它持有原请求数组，按失败下标找到原请求（同 `ZooKeeper.cpp:2009-2043` 的做法），分出“分片目录已存在”“refcount 或链接记录变了”“父目录”等，用于私有层自己能重算的冲突。返回给表层时**只用现有的 outcome**，不抛私有异常（直接抛会跳过 D:739 的事务重置，O5）；表层需要知道是不是“目标目录已存在”时自己另读核实（第 5.3 节）。表层只定位自己的附加请求。没有子响应的错误不调 `getFailedOpIndex`（O2-2、O3-1）。

### 4.3 三种结果

| 结果 | `tryCommit` 路径 | `commit` 路径 |
|---|---|---|
| 成功 | 清事务 | 清事务 |
| 明确失败（Keeper 用户错误） | 表层按 4.2 分类；证明终局未提交才 `undoTransaction()` | 抛出 → D 删对象（这时删是对的） |
| 结果未知（硬件错误） | 不删对象，返回给表层判定（第 5.3、5.5 节） | **私有 `commit` 在内部判定，不把未知抛出**（下面） |

**所有提交 multi 都带 `check_session_valid = true`**（O2-1、A2-N4）。新会话初始化时 `initSession` 把本服务器的会话节点 `/clickhouse/sessions/<zookeeper_name>/<ServerUUID>` 版本加 1；旧会话迟到的带检查 multi 会因版本不符失败（转 `ZSESSIONMOVED`）。

**验证域**（A3-M2、O3-1，核对 `ZooKeeper.cpp:968-977, 1511-1565`、`ZooKeeper.h:228-236`）：
- 会话节点按 `zookeeper_name` + `ServerUUID` 一个，同一服务器同一 `zookeeper_name` 只有一个“经过 `initSession` 的会话”能安全使用这个检查。
- **所有带会话检查的提交，都用服务器的主会话**（`Context::getZooKeeper()`，换会话时会 `initSession`）。盘的元数据事务和表共用这一个会话。
- `shared_merge_tree_use_zookeeper_connection_pool = 1` 时，池里的连接（不经过 `initSession`、不推进版本）**只用于读**，不用于带会话检查的提交（【推断】：否则要么每次新连接都踢掉同机其它会话的在途提交，要么池连接的检查形同虚设）。
- 真实的 `ZOPERATIONTIMEOUT`、断线：`multiImpl` 会 `finalize` 这个会话（`ZooKeeper.cpp:968-977`），之后一定换新会话，新会话的 `initSession` 完成栅栏。第三稿说的“超时但会话仍有效、同一会话顺序读”只在故障注入（例如 `smt_insert_fake_hardware_error`，会话没被 finalize）时出现；那时同一会话的请求按顺序处理，之后在同一会话上读是安全的。
- `ZSESSIONMOVED`（会话检查失败）按结果未知处理，走核实。
- 栅栏只保证“原请求不会再迟到成功”，不证明它成功过。成功与否另用证据判（记忆 ID、意图尝试 ID、`_transactions` 记录）。

**`commit()` 的结果未知怎么判定**（【推断】，**用户 2026-12-16 定**：办法 B，依据官方 `DiskObjectStorageTransaction.cpp` 没有 CLOUD 块、`tests/integration/test_scheduler_io/test.py:245`；三家一致（O5、A5 同意）；按 O4“可接受的具体方案”1-5 条写，含 A4-S1 两处微调）：

1. **证据和归属**：带新对象的普通提交，在同一 multi 里建 `<盘>/_transactions/<ServerUUID>/<盘名编码>/<事务 ID>`（事务 ID 随机；盘名按 `escapeForFileName` 编码）。发起前，这个盘的元数据实例把事务 ID 放进自己的“未决集合”。**只有这个盘名的这个实例能清自己命名空间里、自己未决集合以外的记录**（2026-12-17 偏离修正第 5 条：未决集合从进程级静态对象移进 `MetadataStorageFromKeeper` 实例，命名空间按盘名细分，别名盘、同前缀的另一个盘各有各的命名空间，互不清对方的记录；出处 `docs/2026-12-16-deviation-fix-list.md` 第 5 条、`review-agy-deviation-3.md` 第 2 条）；其它服务器从不清别人的记录（退役服务器可能留下少量记录，代价可接受）。`ServerUUID` 持久（`ServerUUID.cpp:31-45`），要求同一 `ServerUUID` 同时只有一个进程。
   - 只删、只改名、只建目录的提交不建证据。它们结果未知时照常抛出：D 的 `undo()` 没有新对象可删，不会误删；但调用方看到的是“结果未知”一类错误，不盲目重做（O3-1）。
2. **主动确认后立即清**：确认成功（收到成功，或下面第 3 条核实已提交）后，提交方立即尽力删自己的记录，并从未决集合移出。**删记录失败只记日志、交给后台，绝不向 D 抛出**（D:665-678 在成功路径上抛错也会 `undo()` 删掉活对象，O4-2）。
3. **结果未知的判定，不靠时间**：先按 4.3 验证域做会话栅栏，再用完成栅栏的主会话读记录：
   - 在 → 已提交，返回成功，按第 2 条清。
   - **确定不在** → 已证实没提交，抛出，D 的 `undo()` 删对象是对的。依据：这笔记录在本进程的未决集合里，本进程从没允许清它，别的服务器也不会清它；原请求又已被栅栏挡住。所以即使断线很久，恢复后读到“不在”也能正确失败、有限结束（O4 第 3 条；A4-S1 第 1 条同一意思）。第四稿“超过清理下限就不能断定、转去一直等”撤回。
   - 读失败、盘或命名空间被重建、证据的保护不成立（例如本进程未决集合丢了）→ 不能凭“不在”撤销，继续等能读为止。
4. **后台兜底清理**：只清本 `ServerUUID`、本盘名命名空间下、不在本实例未决集合里的记录，并且年龄超过 `max(old_transactions_delay_sec, 2 × 会话超时)`（这只是调度下限，不参与提交判定）。
   - 进程启动时：主会话完成栅栏之后、放行新提交之前，把本 `ServerUUID` 下已有的记录全部认作“上一进程留下的”（它们不在新进程的未决集合里），交给后台按上面的年龄下限异步清，不阻塞放行（A4-S1 第 2 条）。年龄按记录节点的 `ctime` 和 Keeper 时间比，不拿上一进程的单调时间比。
   - 主会话重连、盘重载不是进程重启：不按同一 `ServerUUID` 全扫当遗留（O4 第 1 条）。
5. **Keeper 一直不可用、服务关机**：不报成功，也不向会 `undo()` 的 `catch` 抛未知。带新对象、判不出的 `commit()` 一直等。沿用服务器现有的退出策略：`programs/server/Server.cpp:3952-3997` 在等完备份之后，对没结束的连接、刷新任务、后台查询按 `shutdown_wait_unfinished` 等，再 `safeExit`。**这不是所有盘任务的倒计时**：没被这套策略覆盖的后台路径，可能一直等到 Keeper 恢复（O4 第 4 条）。不在盘层自己强退。若以后要求所有调用者都能有界地返回“未知”，现有 `void commit()` 加 D:665-678 的 `catch` 做不到，要另找有官方依据的调用路径，不用“静默返回”或“盘内强退”代替。
6. **要改官方文件才能做的更好办法**（单列，不做）：在 D 的 `catch` 里加 `if (metadata_transaction->canRollbackBlobs()) undo();`。要给公共接口加方法、改公共逻辑，不属于“补回被剥离的私有内容”，没有依据。
7. **实现要求**（O5 建议，不改方案）：清理线程先取候选记录，再同步检查本进程**当前**的未决集合，不用扫描前的旧快照；所有已知失败也要移出未决集合；盘重载期间沿用同一个元数据实例（`DiskSelector.cpp:178-180` 重载复用盘实例），所有权不断；保护连续性一旦不可恢复（未决集合丢失），再次读到“不在”也不能恢复否定证明。
8. **验收**（O4 第 5 条）：长断线后恢复，分别测“提交成功但丢回包”和“确定没提交”；正常成功后删证明失败；活进程重连、盘重载期间的清理；进程重启时存在未满年龄下限的旧证明；Keeper 不可用时分别从普通查询、备份、后台任务发起关机。核查：已提交对象都在，已知没提交的能结束，未知的不假报成功，没有按时间误删。

第 1 步单测要注入**提交后**断线。`smt_insert_fake_hardware_error` 只在 `tryCommit` 里（D:729-735），不经过普通 `commit()`；普通路径用 Keeper 网络故障测。

### 4.4 崩溃留下的孤儿对象

第一稿“每次写入上传前建进行中记录、60 秒后清”**撤回**（O1-2、A1-M1）。理由：
- D 在重试时重建元数据事务、在 `undo()` 时不通知元数据事务，记录没法和事务生命周期对上（A1-M1）。
- 慢写、长合并会超过 60 秒；casa_del_dolor 里 `old_transactions_delay_sec` 可以是 0（`properties.py:678-683`），说明它不是“上传中事务的保护期”。
- 清理和提交并发时有误删活对象的路径（O1-2）。

现在的做法：
- 明确失败、证明终局未提交：删对象。
- 进程在上传后、发布前被杀：对象没人记。交给官方程序 `shared-merge-tree-garbage-cleaner`（【官方】`programs/main.cpp:105, 189` 有入口），归程序线。程序入口只证明有这个工具，不证明它覆盖了所有孤儿（O2-1 无问题节）。

### 4.5 硬链接和共享对象（O1-2、A1-M2、O2-7、O3-7）

两件事分开（O3-7：对象共享次数不等于文件链接数）：
- **文件硬链接**：按文件算，照本地元数据盘的语义（`gtest_metadata_local_disk.cpp:92-132`：单个文件计数 0；建一个链接后两个路径都是 1；改写一边，两边都看到）。实现成“链接记录”`_blob_manager/links/<链接 ID>`（3.2 节）。对象归链接记录所有，只算一份。
- **对象共享**（`blobs.list` 分片借用别的分片的对象，第 4.7 节）：用官方的 `_blob_manager/refcount/<对象键>`（只为被 2 个以上 `blobs.list` 分片共享的对象建）。

| 操作 | multi 里必须有 |
|---|---|
| 链接 F → G，F 还是普通文件节点 | `CheckStat(F, version, czxid)`；`Create(links/L, 记录 + n = 2)`；`Set(F, "→ L")`；`Create(G, "→ L")` |
| 链接 F → G，F 已指向 L | `CheckStat(F, version, czxid)`、`CheckStat(links/L, version, czxid)`；`Set(links/L, n + 1)`；`Create(G, "→ L")` |
| 改写 F（F 指向 L） | `CheckStat(F, version, czxid)`（F 仍指向 L，A4、O4-6）、`CheckStat(links/L, version, czxid)`；`Set(links/L, 新记录)`；旧对象按最后所有者规则（下面）入队 |
| 删除 F，F 是普通文件节点 | `CheckStat(F, version, czxid)`；`Remove(F)`；对象按最后所有者规则入队 |
| 删除 F，F 指向 L，n > 2 | `CheckStat(F, …)`、`CheckStat(links/L, …)`；`Remove(F)`；`Set(links/L, n - 1)` |
| 删除 F，F 指向 L，n = 2 | 同上：`Set(links/L, n = 1)`。**保留 L 直到最后一条路径删除**；剩下的 G 的 `getHardlinkCount` = 1 - 1 = 0，符合单测（A4-M2：链接记录不存反向路径，不能“挪回 G”） |
| 删除最后一个指向 L 的路径（n = 1） | `CheckStat(F, version, czxid)`、`CheckStat(links/L, version, czxid)`；`Remove(F)`、`Remove(links/L)`；对象按最后所有者规则入队（A4-M2） |

- **最后所有者规则**（O4-6）：一个对象的所有者 = 一条链接记录（普通文件算它自己的一条），或一个 `blobs.list` 分片。只有最后一个所有者释放时才入队。
  - 普通文件之间共享靠链接记录，算一个所有者；`blobs.list` 分片之间共享靠 `refcount`。
  - **不允许跨格式共享对象**（没有官方痕迹证明混用安全，`CurrentMetrics.cpp:463` 只讲 `blobs.list`）：`blobs.list` 分片要借用普通文件的对象、或普通文件要硬链接到 `blobs.list` 分片里的文件时，物化一份独立副本（S3 复制成新键）。所以普通文件释放时只看链接记录，`blobs.list` 释放时只看 `refcount`，两边不会误删对方仍在用的对象（【推断】）。
  - `unlinkFile(…, should_remove_objects = false)`、`removeRecursive` 的谓词为假：只删文件节点、减计数，不入队。
- 删除、覆盖、替换都核对原文件和链接记录的**实例**（version + czxid），不只 version：旧 F 删后同路径新建的 F 版本又是 0（O3-7；`os/web/34:362-371` 后版 SMT 删除锁也用 `(version, czxid)`，【旁证】）。
- 同一事务里对同一个链接记录或对象的多次加减先合并成净变化，再生成请求。
- 任何检查失败 → 整个 multi 失败 → 重读、重算。
- 不按“同表”“同代”限制硬链接（撤回线 A K4、线 B K5、线 C C3）。

### 4.6 删对象

1. 删文件时没人引用的对象，入队请求和删文件节点在同一个 multi。
2. `BlobKillerThread`（集群每台都跑）调 `getBlobsToRemove(max_count)`：
   - 挑没有 `lock` 的队列节点，建临时 `dead/<n>/lock` 抢到它（事件 `BlobKillerThreadLockedBlobs`，冲突记 `...LockBlobsErrors`）；
   - 只挑进队超过 `deleted_objects_delay_sec` 的；
   - `max_count = 0` 表示**不限**（【官方】`InMemoryRemovalQueue.h:17` “0 means unlimited”，本地元数据实现一致）。关机时 `BlobKillerThread::shutdown()` 会再做一轮（`BlobKillerThread.cpp:319-327`），照官方语义处理，不另加“关机返回空”的规则。关机这一轮可能很长（队列常态约 9 万个对象）：照官方，本机只处理它抢到锁的批，按批检查关机信号；没处理的批锁随会话消失，由别的副本接手，不承诺关机前清空（A3-S4）。
3. 批量删 S3。`BlobKillerThread` 只把**所有位置都删成功**的对象交给 `recordAsRemoved`（`BlobKillerThread.cpp:212-233`），可能是空列表。`recordAsRemoved` 按批改写：删掉已删成功的项；全删完就按 3.1 的锁规则同一 multi 删锁和批节点；剩下的项留在批里，删掉自己的锁，让下一轮能再领（O2-7）。抢到锁的进程死了，临时锁随会话消失。
4. 写入背压：`dead_blobs_to_delay_insert` = 10 万、`dead_blobs_to_throw_insert` = 100 万（【官方】MTS:990-1015）。按盘统计对象数，不是节点数。

### 4.7 `blobs.list` 模式（第 12 步）

- `shared_merge_tree_use_blobs_list_for_parts`（默认 false）；`..._inline_file_max_bytes`（默认 0）。
- 写法照公开 `MetadataStorageFromMemory`：`wrapWithMemoryMetadata()` 写；`getSerializedMetadata` 合成；借来的对象走 `refcount`；提交前同时取走 `takePendingOwnRemovals()` 和 `takeReplicationRecords()`（`MetadataStorageFromMemory.cpp:190-201, 222-237`）。
- `blobs.list` 的值直接用 `getSerializedMetadata` 返回的“路径 → 标准记录”表（`:137-148`），只有外层编码是我们定的（【推断】）。多对象、内联、只读标志都保留。
- 读取按分片判断格式，两种并存。

---

## 5. 主要流程

### 5.1 建表、激活

1. 建表 multi：`<表>`、`metadata`、`columns`、`path_on_disk`、`replicas`、`block_numbers`、`mutations`、`lightweight_updates`、`lightweight_updates/in_progress`、`parts`、`virtual_parts`、`deduplication_hashes`、`memo_ids`、`alter_partition_version`、`outdated_parts`、`condemned_parts`、`snapshot_parts`、`parts_update_leaders`、`merge_coordinator`（A3-M1、O3-6：父节点先建，子节点后建）。分区节点 `parts/<p>`、`block_numbers/<p>` 在该分区第一次拿块号时建（第 5.2 节）；`memo_ids/<桶>` 在第一次往这个桶发布前 `createIfNotExists`。已存在就按 `ReplicatedMergeTreeTableMetadata` 比对（粒度不强比，`check_index_granularity = false`，O1-10）。
2. 第一个建表的副本在建表 multi 里写 `path_on_disk` = `shared_merge_tree/<随机 UUID>/`（UUID 新生成，不由表 UUID 推导：若能推导，官方就不必存这个节点，【推断】）；所有副本读它，共享数据放在这个目录。本机的 `store/<表 UUID>/` 只放本机的东西，和共享目录分开，所以本机 `DROP` 时 `DatabaseCatalog.cpp:1747-1756` 删本机 `store/<uuid>` 不会碰到共享数据（用户 2026-12-16 定，三家一致）。
3. 盘：表没写存储策略时用 `<shared_merge_tree><disk>`。盘元数据类型必须是 `keeper`。
4. 登记副本 multi：建 `replicas/<r>` 和子节点；`Set replicas`（【旁证】日志的顺序）。
5. 激活 multi：建 `is_active`；`Set host`；`Set replicas`（【官方】gtest）。
6. 启动只加载活跃分片（【官方】`02482`、`05227`）。预热按 `prewarm_mark_cache`、`prewarm_primary_key_cache` 设置（MTS:2317-2325），不默认预热（O1-10）。
7. 只认默认 Keeper（【官方】`02442`、`02735`）。不支持 Ordinary 库（【官方】`01320`）。

### 5.2 块号

1. 每分区在 `block_numbers/<分区>/` 下建临时顺序节点 `block-`；首块 `<分区>_0_0_0`。
2. **新分区照 R:7697-7710**：一个 multi 里 `Check(replicas/<r>/host)` + `Create(block_numbers/<p>)` + `Set(block_numbers)`。这样 `block_numbers` 的数据版本代表“分区集合”，`EphemeralLocksInAllPartitions` 才能核对（`EphemeralLockInZooKeeper.cpp:182-199` 查的是父节点数据版本，O1-5）。删分区节点（FORGET、空分区清理）同样 `Set(block_numbers)`。
3. 锁数据 `CommittingBlock{NewPart | Update | Mutation}`，用官方序列化（含 Unknown）。
4. 变更、轻量更新照 R:6808 `allocateBlockNumbersInAffectedPartitions`。
5. 锁一直挂到发布 multi 里删掉。

### 5.3 写入和去重

**去重**（O1-4，【官方】MTS:1262-1291、`InsertDeduplication.cpp:75-89, 429-449, 503-519`）：
- 新写入走统一散列，目录 `deduplication_hashes`。每个 offset 一个散列，含用户令牌。同步、异步插入共用。
- 异步合批 `[已见 A, 新 B]`：只去掉 A，B 照常写（照 `ReplicatedMergeTreeSink.cpp:352-357, 479-517`）。
- `AsyncBlockIDsCache`（目录 `deduplication_hashes`）只用来提前发现重复，不是提交凭证。
- 冲突后去重节点已消失：按“未知”重读一次，不断言、不重新插入（故障点 `smt_dedup_conflict_part_name_missing`、`04327:5-11`）。
- 窗口：`replicated_deduplication_window` = 10000、`_seconds`（相对**最新一条**记录的时间，不是当前时间）。`_for_async_inserts` 两项只管旧版 `async_blocks`，新表不建这个目录。
- 清理：`OutdatedPartsQuorumThread` 中按 rendezvous 排第一的副本负责（【推断】，RMT 是 leader 清）。

- 去重散列和删除范围（O2-4）：DROP、TRUNCATE、REPLACE、MOVE、DETACH 写范围前**同步**清掉范围内的散列（照 R:9761、10282 的 `clearBlocksInPartition`，分批）。所以 DROP 返回后立即重插相同数据不会被旧散列挡住。散列值里记分片名。判重遇到已存在的散列节点时，先看它指向的分片：被删除范围覆盖、或散列节点的 czxid 早于当前 `block_numbers/<p>` 的 czxid（旧分区实例，从现有 stat 推导，不另存实例号），就按这个节点的实例（version + czxid）先删掉它，再重建；缓存不能先判它重复（O3-4）。窗口说明：清散列之后、范围提交失败时，旧数据还在但已没有去重保护；会因补丁或结构被拒的命令，先做这些检查、再清散列（O3-4）。

**发布**：
```
0  每个可独立发布的 multi 生成一个记忆 M（O2-1）。一个 INSERT 写多个分区就有多个 M
1  写分片：对象上传 S3（盘事务）
2  拿块号：block_numbers/<p>/block-N（EphemeralLockInZooKeeper，锁数据 CommittingBlock{NewPart}）；
   需要核锁实例的路径（结果未知、分界锁）在拿到锁后立即读一次 stat，记下 czxid，并核对 ephemeralOwner 是本会话（公开锁对象只存路径和号，`EphemeralLockInZooKeeper.cpp:103-108`，O5 建议）
3  上传完成、第一次发布之前才选分桶 B（当前正在写入的桶），createIfNotExists memo_ids/B（值 = "open"）；
   再用一次 get 同时读 B 的内容和 stat：内容是 "open" 才接受，记下同一次读到的 (czxid, version)；
   内容是 "closed" 就换当前时间对应的新桶重选（O5-M1：createIfNotExists 遇到已有节点直接返回，
   CheckStat 只比版本不比内容，所以必须在这里核内容）。同一 multi 的所有重试共用这个 (B, M)；
   已有结果未知的尝试时不换桶
4  tryCommitTransaction（may_retry = true，need_rollback_blobs = false；会话检查由私有元数据事务带上），additional_requests =
       create parts/<p>/<分片名>           （活跃，带属性）
       set    parts/<p>、set virtual_parts （版本 -1）
       CheckStat replicas/<本副本>/metadata_version （提交前读到的 stat.version；节点值必须 ≤ 分片结构版本，第 5.7 节）
       create deduplication_hashes/<散列> …（去重开着时）
       remove block_numbers/<p>/block-N
       CheckStat memo_ids/B (czxid, version) （桶仍是第 3 步看到的那个“开放”实例，O4-2）
       create memo_ids/B/M = <分片名>
5  按结果处理
```

**块号锁怎么收尾**（O4-1，照 `EphemeralLockInZooKeeper.h:81-86`、`.cpp:112-139` 和 `ReplicatedMergeTreeSink.cpp:1029, 1124, 1182-1185`）：
- 确认发布成功，或确认原锁已经不在：`assumeUnlocked()`，放弃持有。
- 确认没提交、要放弃或换号：先释放仍属本次的锁（锁对象正常解锁），再放弃持有。复用原号重发就保留锁。
- 结果未知：先按 4.3 验证域挡住旧请求，再核原锁实例（`CheckStat` 的 czxid、ephemeralOwner）：还是自己那一把，按实例条件解除；已换代或不在，不动。不按路径删锁，也不按“删锁结果”判定提交与否。

| 结果 | 处理 |
|---|---|
| 成功 | `assumeUnlocked()`；本地加入分片，再返回（同机读己写，审查 4） |
| 去重冲突 | 按上面去重规则；确认没提交：释放锁，`undoTransaction()` |
| 删锁子请求失败（`ZNONODE`，按 `responses` 确认失败的正是这个子请求） | 锁被分区命令取消了（只有旧版插入锁会被取消）。照 RMT 报 `QUERY_WAS_CANCELLED`（`ReplicatedMergeTreeSink.cpp:1182-1185`），不换号重试；`assumeUnlocked()`（锁已不在）；`undoTransaction()`。别的子请求 `ZNONODE` 不报这个错（O4-1） |
| 桶检查失败 | 桶已关闭或重建：确认没提交。保留锁和对象，换当前开放的桶重发（这是“已证明未提交”才换桶） |
| 本副本 `metadata_version` 的 CheckStat 冲突 | 确认没提交。重读节点：值仍 ≤ 分片版本，用新 stat.version 重发同一 multi，不重写分片；值 > 分片版本，释放锁、`undoTransaction()`，报可重试 `ABORTED`（“The structure of the table changed during the insert; this part was not committed and the insert can be retried”） |
| 盘请求失败 | 表层只知道是盘内子请求失败。另读目标分片目录节点：确实已存在（例如空分区自动清理后块号重来，旧 `all_0_0_0` 还没被删）→ 释放锁、换新块号重试，对象复用；不存在 → 重读后重试或报错（O4-2：D 在 `tryCommit` 外没有重置用的 `catch`，私有层不能抛异常绕过它，只能返回现有的 outcome） |
| 其它明确失败 | 按错误重试或报错；放弃时释放锁、`undoTransaction()` |
| 结果未知 | 见下 |

**结果未知时**（用途【官方】MTS:1613、`ZooKeeperRetries.h:299-301`、`ReplicatedMergeTreeSink.cpp:1021-1107`；组合【推断】）：
1. 按 4.3 的验证域：真实超时、断线后一定是新会话，新会话的 `initSession` 已让原请求不会再成功；故障注入时会话没换，同一会话顺序读。
2. 一致地读 `memo_ids/B` 的 stat 和 `memo_ids/B/M`：
   - M 在 → 已提交。不删对象；丢掉本地盘事务对象（Packed 的 `reader` 这时是空的）；按共享树重新装载；仍在虚拟分片里才加入本地，已被合并或删除就做一次虚拟分片更新；锁按“已确认成功”收尾。返回成功。
   - M 不在，**且 B 仍是第 3 步看到的同一个开放实例**（czxid、version 都没变）→ 没提交（原请求已被挡住，桶又没被关过，证据不可能被清）。按“确认没提交”收尾，从“拿块号”重来（新块号、同一个盘事务）。
   - B 已关闭、已重建、读不完整、读失败、表已重建，而 M 不在 → 结果未知，不撤销也不重发。不用当前设置倒推“桶从没清过”（O4-2）。
3. 故障点：`smt_commit_write_zk_fail_before_op/after_op`、`smt_insert_fake_hardware_error`、`smt_throw_keeper_exception_after_successful_insert`、`smt_insert_retry_timeout`、`smt_sleep_after_hardware_in_insert`、`smt_add_part_sleep_after_add_before_commit`、`smt_commit_exception_before_op`。

**记忆桶的关闭和清理**（O4-2；`KeeperStorageImpl.cpp:621-629, 721-742`：非空节点不能直接删、递归删超限整笔失败、不自动分页）：
1. 一个桶在“桶结束时刻 + 表的实际保留期 + 会话超时”之后才能关闭。
2. **先关闭**：在现有桶节点上带版本 `Set(memo_ids/B, "closed")`。从此任何带着旧 (czxid, version) 的发布都会失败（明确失败），不会再往这个桶写。
3. 再分批删子节点（每批一个 multi，大小受限，每批都 `CheckStat` 桶节点是自己关闭的那个实例）；某个子节点删失败不挡后面的。
4. 子节点删完，核对同一关闭实例（czxid、关闭后的版本）再删桶节点；旧的清理者不会删到重建后的同名桶（O5-M1）。
5. 发布方的 `createIfNotExists` 遇到已关闭的桶不重用它，改用当前时间对应的新桶；关闭了的桶名不会被重新打开（桶名含时间，过期的桶不会再被选中）。

其它：
- 插入不看 `insert_quorum`（【官方】`os/web/04:126-132`）。

### 5.4 虚拟分片更新和本地跟上

**第一段：更新虚拟分片**
1. 触发：`parts` 的子节点 watch、每个分区的数据 watch（第 3.4 节）；`mutations` 的子节点 watch 和数据 watch（KILL 用 `Set` 条目，所以条目也要数据 watch，或 KILL 同时 `Set mutations`，本文取后者）；`metadata` 的数据 watch。没触发时每 3600 秒兜底。
2. 失败退避 50～5000 毫秒。
3. 分区 stat 没变用缓存；变了就读这个分区的全部记录；每批 `virtual_parts_discovery_batch` = 1 个分区；用 MultiRead（`keeper_multiread_batch_size`）。读前读后 stat 一致才采用。
4. **单调**：新结果的分区版本比内存里旧，就丢弃（旧 leader 的迟到回复、旧拉取任务）。分区 `czxid` 不同时只接受更新的实例（与第 5.4 节第二段第 7 条、第 5.10 节统一，O5 建议）。
5. 只有 leader（第 5.10 节）挂每个分区的 watch；非 leader 挂 `virtual_parts`（表级通知节点）和 `parts` 的 watch，被触发后向 leader 拿（A1-S5、O2-5）。watch 不是“已应用”的凭证（O3-6）：触发时先读 `virtual_parts` 的 `mzxid` 当下界，向 leader 要时带上；leader 回的状态没达到下界，就直接读 Keeper 补拉。重新挂 watch 和读取一起做（先挂再读），不漏掉中间的变化。变更、KILL、结构变化另有 `mutations`、`metadata` 的 watch；leader 换人时非 leader 重新找 leader。
6. `SYSTEM STOP VIRTUAL PARTS UPDATE` 停这一段。

**第二段：本地跟上**（`scheduleDataProcessingJob`）
1. 新分片：读主键、校验和、索引进内存（拉取），每批 32 个；在途记在 `system.shared_merge_tree_fetches`。
2. 阻塞分片（删除范围）：本地被覆盖的分片移出活跃集合（事件 `SharedMergeTreeHandleBlockingParts`，第 5.6 节）。
3. outdated：本地被覆盖的分片变 outdated，按 `old_parts_lifetime` 在内存里保留（【官方】`02995:23`）。
4. 拉取的三种挑选：只知道三种都存在（【符号】），条件不知道。实现时启动用 Full；方式 B 下按协调者分配用 Coordinated；其余用 Rendezvous（【推断】）。启动时从对端拿内存数据另有开关 `..._on_startup`。
5. **一个原分区的切换是原子的**：要加的分片都拉好后，一次持锁“加新、去旧”；删除范围、REPLACE 的新分片、这个原分区对应的**全部补丁分区**同一次生效（O2-4）。原分区和各补丁分区要来自同一个有效切点：一次 MultiRead 读这些分区节点的 stat 和记录，读后再核对 stat 没变，变了就重读（含新列集首次创建补丁分区的情况，O3-5）。失败就放弃这次切换、旧集合不动、下轮重算，不封表（审查简13）。
7. 拉取进行中、被删除范围覆盖或属于旧分区实例的分片，拉完也不加入（防止旧拉取把已删的分片复活，O2-4）。分区 czxid 不同时，只接受**更新**的实例；旧根列表里的“分区不存在”不能删掉新实例（O3-6）。
6. 新分片可见后调盘的 `updateCache`（事件 `SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds`）。元数据提示按分片向对端要（A1-S4）。

### 5.5 合并

**判定**照 `DistributedMergePredicate` 证明里的读取顺序（O1-5）：
1. 把当前虚拟分片复制成 `prev_virtual_parts`；
2. 读提交中块号 `getCommittingBlocks`（只读候选分区，`partition_ids_hint`）；
3. 再刷新虚拟分片和变更；
4. 只有 `prev_virtual_parts` 里已有的分片能当来源；区间内不能有提交中块号；变更版本相同；补丁按 `data_versions_by_partition` 和 `patches_by_partition`（第 5.9 节）。
第 3 步的“刷新”对候选分区**直接读 Keeper**，不用比第 2 步更早的 leader 缓存（O2-5）。

**意图**：
```
领到一个合并 → 一个 multi（带会话检查）：
    create parts/<p>/intention-<结果名>   （意图 ID U、来源名和来源 czxid、领取副本、副本代、类型、参数）
    每个来源 s：set parts/<p>/<s>  locked_by = U （带读到的版本；只锁 locked_by 为空的来源）
    set parts/<p>、set virtual_parts      （版本 -1）
冲突 → ZBADVERSION → 失败（SharedMergeTreeMergeMutationAssignmentFailedWithConflict）
```
- 成功后从 `Set` 的回包里记下每个来源**锁后**的版本，意图节点的版本也记下（O2-3）。后面的提交、析构、接管都核对这些锁后版本和 czxid，不核对锁前版本。Keeper 的 `Check` 不能比较数据里的 U，所以先读出来确认 U，再在 multi 里核对 czxid + 版本。

**提交**（O1-3、A1-M6 第 3 条、O2-3）：每次提交尝试生成一个尝试 ID T（接管者生成自己的 T）。
```
tryCommitTransaction（may_retry = true，need_rollback_blobs = false；会话检查由私有元数据事务带上，O4-2）
盘：新分片的文件元数据
表：remove parts/<p>/intention-<结果名>    （带锁后版本）
    remove 每个来源记录                    （带锁后版本）
    create parts/<p>/<实际结果名>          （带 merged_by = U、attempt = T）
    来源写进 outdated_parts
    （合并、普通变更不核对公共结构版本；靠来源版本规则和 outdated_parts 批次，第 5.7 节）
    set parts/<p>、set virtual_parts      （版本 -1，A2-N1）
```
- 合并的来源必须和意图里的范围一致；来源跨过一个尚未收尾的删除范围边界时，意图不能提交（见第 5.6 节“跨界”）。
- 实际结果名按 `new_part->info`。`ttl_only_drop_parts = 1` 时层级可能加 1，名字和意图不同也照样提交；只要求覆盖的范围和变更版本与意图一致（撤回线 A 的禁令，审查简1）。
- 结果为 0 行时照 `MutateTask` 产出**真实的空分片**（`MutateTask.cpp:3591-3593, 3630-3640, 4254-4274`），走同样的发布；第二稿“不建结果记录”撤回（O2-3）。
- 明确失败（版本冲突）：意图被接管、被删除范围收尾删掉，或来源变了。只在**此前同一批对象的每次尝试都已确定没提交**时，才按这次明确失败 `undoTransaction()`（O3-2）。否则不删，留给垃圾清理。核对意图时核**同一个创建实例**（czxid）、领取者和锁后版本，不只看同名同版本。
- 写意图本身结果未知（O3-2、O4）：按验证域栅栏后读意图节点；意图 ID 是自己的 U，**且**领取副本、副本代是自己、版本是写入时的版本（没被接管过）→ 接回，继续执行；被接管过就不接回；不在 → 没写成，可重新选。领取者仍在线，别的副本不会接管，所以不能把它丢下不管。
- 提交结果未知：先按 4.3 的验证域挡住迟到，再读：
  - 有 `attempt = T` 的结果记录 → 本次对象已发布；
  - 意图还在、锁后版本没变 → 没提交，同一批对象重发；
  - 其它（意图不在、没有 T 的结果；可能被 DROP 收尾，或别人接管后提交了）→ “任务不用再做”，但**不能断定本次对象没发布**（结果可能已被合并掉）。不删对象，留给垃圾清理；同步 `OPTIMIZE` 不报成功，报“结果未知”。
- 第二稿“提交时带版本 `Set parts/<p>` 挡删除范围”撤回（A2-N1）。删除范围的正确性靠：范围收尾会删掉范围内的意图，此后提交的 `remove intention`（带版本）失败；收尾前提交的结果落在范围内，照样被收尾移走。
- `MergeMutateIntention` 析构：没提交时用一个 multi 删意图、解锁来源，核对锁后版本；失败就重读：意图仍是自己的就再试，已被接管就不动。析构本身结果未知时，按同样规则重读再定（O2-3）。析构不在断网时阻塞：放弃动作交给后台任务重试；接管后不凭同一副本名接回（O3-2）。故障点 `smt_merge_mutate_intention_freeze_in_destructor`。
- 合并、变更产出的分片标记已预热（【官方】`MergeFromLogEntryTask.cpp:411-413` 云块）。

**接管**（O1 建议 14、A1-M6 第 4 条）：
- 领取副本的 `is_active` 不存在，或它的 `czxid` 和意图里记的副本代不同（重启过）→ 别的副本可以接管：带锁后版本 `Set` 意图的领取副本和副本代（故障点 `smt_takeover_fake_hardware_error_after_set`）。接管本身结果未知：重读意图，领取者是自己就继续，否则放弃。
- 不加等待时间：旧领取者的提交会因意图版本变了而失败，所以立即接管是安全的。
- 副本重启后先清理自己前世留下的意图（领取副本 = 自己、副本代不是当前的）。

**方式 A：各副本自己选**
1. 按可合并分片数加权随机挑 `number_of_partitions_to_consider_for_merge` = 10 个分区（`pickWeightedRandomPartitions`【旁证】）。
2. 合并选择器挑范围。
3. 块号按 `shared_merge_tree_range_for_merge_window_size` = 10 分窗口；每窗口按 rendezvous 哈希只让 `..._max_replicas_to_merge_parts_for_each_parts_range` = 5 个副本抢。
4. 本地刚合完、行数 ≥ 100 万的分片推迟 `..._postpone_next_merge_for_locally_merged_parts_ms`（默认 0）。
5. 写意图。

**方式 B：协调式（默认）**

| 步 | 做什么 | 设置（MTS:2142-2189，共 13 项） |
|---|---|---|
| 1 | 每 30 秒检查选举 | `merge_coordinator_election_check_period_ms` = 30000 |
| 2 | 协调者每 10 秒从 Keeper 读一次 | `merge_coordinator_fetch_fresh_metadata_period_ms` = 10000 |
| 3 | 每次向 `MergerMutator` 要最多 20 个合并（【官方】说明原文），准备 N 个 | `max_merge_request_size` = 20；`merges_prepare_count` = auto = 单副本最大合并任务数 × 活跃副本数 |
| 4 | 分给各 worker | `distribution_algorithm` = `sainte_lague`（另有 `water_filling`） |
| 5 | worker 用 HTTP 向协调者要；平时 10 秒，刚做完 100 毫秒 | `merge_worker_regular_timeout_ms`、`fast_timeout_ms` |
| 6 | worker 写意图、执行、提交 | 同方式 A |

- 协调者的分配不是写权限；worker 写意图时以 Keeper 为准（O1 建议 13）。
- 协调者死了：已写意图的照常做完；没写意图的分配作废；新协调者从 Keeper 重建。
- `enable_coordinated_merges` = true：worker 不自己选（【推断】）。= false 且 `activate_coordinated_merges_tasks` = true：只跑协调者任务攒统计，合并走方式 A（【官方】说明原文）。两者都 false：方式 A。
- 协调者周期在 1～10000 毫秒间按 1.1 倍变化（【推断】）。

**共通规则**（【官方】）：
- `SYSTEM STOP MERGES` 只停本副本；停合并时本副本也不分配变更（`02440`）。
- `shared_merge_tree_disable_merges_and_mutations_assignment` = 1：不分配；接管也不做（【推断】）；手动 `OPTIMIZE FINAL` 仍执行。
- `OPTIMIZE` 同步、异步按 `alter_sync`（事件 `SharedMergeTreeOptimize{Async,Sync}`）。
- `optimize_skip_merged_partitions` 照通用实现（R:6607，审查 C-10⑤）。
- 单个 multi 的大小上限按 `ZooKeeperImpl.h:246-252` 的实际值算（默认客户端、服务端都是 0 = 不限，`ZooKeeperArgs.h:52`、`CoordinationSettings.cpp:57`）。超限时客户端只拒绝这一个请求，返回 `ZBADARGUMENTS`，会话不断（`ZooKeeperImpl.cpp:876-882, 980-998, 1730-1735`）。后台选择按估计大小缩小范围；`OPTIMIZE FINAL` 放不下时报错（这是我们的处理，不是官方语义）。单片变更放不下见第 15.2 节第 2 条。

### 5.6 删除范围（官方叫“阻塞分片”）

依据（【官方】）：
- MTS:1226-1231 `reduce_blocking_parts_sleep_ms` 说明：“Minimum time to wait before trying to reduce blocking parts again **after no ranges were dropped/replaced**”。
- `SettingsChangesHistory.cpp:1684`：“Now SMT will remove stale blocking parts from ZooKeeper by default”。
- `ProfileEvents.cpp:1404-1405`：`scheduleDataProcessingJob` 里单独处理阻塞分片。
- 公开代码已有 `blocking_parts_to_remove`、`isFakeDropRangePart()`。

所以本文把“阻塞分片”定为 DROP PARTITION、TRUNCATE、REPLACE、MOVE、DETACH PARTITION 写进虚拟分片的删除范围（【推断】；MTS:1226-1231 的“ranges were dropped/replaced”是强线索，不是这五种命令共用同一布局的证明，O4 建议）。

**写入删除范围**（以 `DROP PARTITION p` 为例；顺序照 RMT 的分区命令，R:9617-9656、9761、10282）：
1. 读 `alter_partition_version` 的版本 Va（分区命令之间互斥，照 R:9325-9345）。
2. 拿 `p` 的块号 N（锁）。范围是闭区间 `[0, N-1]`：不包括自己的锁（O3-3）。**N = 0**（空分区第一次拿号）时没有可删的东西：DROP PARTITION 直接结束，不造 `[0, -1]`（照 R:7241-7289 对 0 返回 false，O4-3）。
3. **处理范围内的在途锁**（照 R:9033-9103）：块号在 `[0, N-1]` 的锁，数据以 `LEGACY_LOCK_OTHER` 结尾的跳过（R:9070-9072）；旧版 `LEGACY_LOCK_INSERT` 锁删掉；其它锁（26.8 现代锁的数据是 `operation: …`，`MergeTreeCommittingBlock.cpp:47-81`）**等它消失**，受 `lock_acquire_timeout`（超时报 `TIMEOUT_EXCEEDED`）和关机控制。不主动删变更、轻量更新、另一笔分区命令的锁（O3-3）。等待超时就是本次命令失败：释放自己的锁，不写范围（R:9097-9102，O4-1）。**不会形成等待环**：每个命令只等块号比自己分界号小的锁，等待总是从大号指向小号（O4-3）。REPLACE 持有分界号和若干新号时也只等比分界号小的锁。
4. 做完会拒绝本命令的检查（补丁、结构）之后，**同步清范围内的去重散列**：`clearBlocksInPartition`，分批（O2-4、O3-4）。
5. 一个 multi：`Set(alter_partition_version, 版本 = Va)`（带版本的 Set，同时完成核对和推进，O4-3）；`CheckStat(block_numbers/<p>, czxid)`；`create parts/<p>/<p>_0_{N-1}_MAX_LEVEL_MAX_BLOCK_NUMBER`（删除范围，`mutation = MAX_BLOCK_NUMBER`，照 R:7241-7288）；删自己的块号锁；`set parts/<p>`、`set virtual_parts`（版本 -1）。`alter_partition_version` 冲突 → 有别的分区命令先提交了，重读重来。DROP、TRUNCATE 结果未知时（O5-M2）：栅栏后在**同一分区实例**（`block_numbers/<p>` 的 czxid 没变）里看范围记录在不在，在就是成功（不能只看同名范围：自动清空后块号会从头开始）。不在、且 `alter_partition_version` 仍是同一实例和版本 Va（证明没提交）时，再看原分界锁：**原锁实例还在**（会话检查之外另核 czxid、ephemeralOwner）→ 按原 N 重发，同笔核锁并删锁；**原锁已消失**（旧会话到期，锁随之没了，期间别人可能已经跨原边界合并）→ 这次尝试结束，明确返回失败，不把旧 N 当仍受保护，也不悄悄换更大的号重做（R:7249-7268、10315-10320；`DistributedMergePredicate.h:92-103` 只看仍在的提交中块号）。判不出 → 结果未知。
6. 范围内的意图：不在这个 multi 里删（可能很多），由收尾删。

**范围只覆盖确定的集合**（A2-N2、O2-4、O3-4）：
- DROP PARTITION、TRUNCATE、REPLACE 的语义就是丢掉范围内全部数据；第 3 步之后范围内不会再有新写入。
- DETACH PARTITION、MOVE 不能丢数据，见第 5.12 节：第 3 步之后**直接从 Keeper** 读来源分区里块号 ≤ N-1 的记录（A3-S2），只取**当前有效集合**：排除已被现有、尚未收尾的删除范围覆盖的旧记录（O4-3）。multi 里核对每条来源记录的版本和 `alter_partition_version`，再写范围。
- **DROP PART、DETACH PART 不写假范围**（照 R:10148-10190、10214-10235：单个分片要求它活跃、没被占用）。做法：一个 multi 里核对目标记录的实例和版本、`locked_by` 为空，直接删目标记录（写进 outdated，DETACH 同时硬链接到 `detached/`），**同笔删掉目标分片对应的去重散列**（照 R:10214-10235，O4-3），并带版本 `Set(alter_partition_version)`。DETACH PART 同笔核对目标所在原分区和它的补丁分区的通知节点版本，挡住校验之后才发布的并发 UPDATE（O4-5）。目标被意图锁着就报错（照 RMT“正在参与后台操作”）；目标已被合并进更大的分片就报“分片不存在”，不去删含其它行的大分片（O3-4）。删掉记录后，任何想锁它的意图都会因来源不在而失败。

**跨界**（O3-4）：合并 A+B 已领取，B 被 DROP PART：因为 B 被锁着，DROP PART 报错，不会出现 B 先删、合并后把 B 复活。分区范围（DROP PARTITION 等）覆盖整个分区的 `[0, N-1]`，范围外的分片块号都 ≥ N，合并的来源要么全在范围内、要么全在范围外（区间内不能有提交中块号，第 5.5 节），不会跨界；全在范围内的合并结果也被范围覆盖，收尾时移走。

**各副本**：看到删除范围后，本地范围内的分片立即移出活跃集合（第 5.4 节第二段第 2 条）。查询从这一刻起看不到它们。

**`ReduceBlockingPartsTask`**（`allow_reduce_blocking_parts_task` = true）：
1. 分批把范围内的活跃记录删掉、写进 outdated；范围内的意图删掉；范围内的去重散列删掉（散列值里有分片名）。每批一个 multi，大小受限（A1-M8 第 2 条）。批里某条已不在（`ZNONODE`）会让整个 multi 回滚：重读后去掉已处理的再发，区分“这批已删过”和“锁、根、条件变了”（O3-4）。
2. 迟到的写入：只有旧版插入锁被取消的情况会出现（锁被删后它的发布必失败）。等待现代锁超时时，**本次范围命令失败**、不写范围（R:9097-9102 超时抛 `TIMEOUT_EXCEEDED`，O4-1），所以不会有“等待超时后仍发布范围”的情况。万一出现块号 ≤ N-1 的记录，收尾照样移走。
3. 删范围记录：先直接从 Keeper 读 `block_numbers/<p>`，没有块号 ≤ N-1 的提交中锁；再直接从 Keeper 完整读分区（含它的补丁分区），没有被它覆盖的记录、意图、补丁记录。然后一个 multi：`CheckStat(block_numbers/<p>, czxid)`（同一个分区实例）+ `Remove(范围, 版本)` + `set parts/<p>`、`set virtual_parts`（版本 -1）。不核对 `parts/<p>` 的 `cversion`：热分区里块号 > N 的写入会不断改它，删范围会一直失败（A3-S1；`cversion` 只能用 `CheckStat` 核，普通 `Check` 只核数据版本）。读完以后不会再出现 ≤ N-1 的新写入，所以不需要它。
4. 范围之间互相覆盖：大范围收尾时连同被它覆盖的小范围一起删。范围未收尾时，新合并不能选范围内的分片当来源。
5. 一轮什么都没做，下一轮至少隔 `reduce_blocking_parts_sleep_ms` = 5000 毫秒。
6. 收尾停着（`SYSTEM STOP REDUCE BLOCKING PARTS`）也不影响正确性：范围已在虚拟分片里，查询看不到被覆盖的分片；去重散列已在写范围前同步清掉。
7. `SYSTEM STOP/START REDUCE BLOCKING PARTS` 控制它（A3-S5 编号重复已改）。

### 5.7 变更、ALTER

**变更条目**：命令、创建时间、来源副本、`alter_version`、每分区块号、`is_killed`、操作 ID。失败信息不写进条目（只在各副本内存，给 `system.mutations`），这样 KILL 的版本检查不会被失败记录误触（A1-S3）。

**发起**（照 R:8558-8583）：
1. 读 `mutations` 的数据版本 V。
2. `allocateBlockNumbersInAffectedPartitions`（R:6808）。
3. 一个 multi（带会话检查）：`Set(mutations, V)` + 建 `mutations/<顺序号>`（条目里带操作 ID）。版本冲突就放掉锁、整次重来。这保证“序号大的变更在每个分区的块号也大”（R:8574-8576 注释原文）。
   - 块号锁在这个 multi **之后**另行释放（RMT 在 multi 后 `partition_block_numbers_holder.reset()`）；写入则是在发布 multi 里同笔删锁，两者时点不同（O4-4 更正）。
   - 结果未知：按 4.3 验证域栅栏后，列出 `mutations` 里序号 ≥ 第 1 步时最大序号的条目，按条目里的操作 ID 找自己；找到就是已建好，不再建第二条（否则 `x = x + 1` 会执行两次，O2-5）。第三稿的 `mutation_ops/<操作 ID>` 撤回：顺序节点名由 Keeper 执行时才分配，同一 multi 里别的子请求引用不到它（`KeeperStorageImpl.cpp:318-331`，O3-2）。找不到、但新条目可能已被截断（`finished_mutations_to_keep` 很小，注意它为 0 时是全保留，MTS:1796-1799）→ 结果未知，不重发。
4. 分区作用域：`IN PARTITION` 先换成分区 ID 再存。26.8 公开树里没有 `rewritePartitionScopeToIds`（后续上游，【旁证】`os/web/62`），我们在 SMT 私有代码里做，不改公共文件（O1-10）。
5. ALTER 带变更时，`Set metadata`、`Set columns` 和上面的 multi 合成一个（照 R:7129）。
6. **结构版本和块号**（O2-5；2026-12-20 F9 方案 2 改）：照 RMT，结构转换按**分片自己的元数据版本**定，不按块号定（`ReplicatedMergeTreeQueue.cpp:2338-2366` 把数据版本和结构版本分开算）。ALTER 之前已经发布的旧结构分片，读、合并、变更都按它的 `metadata_version` 属性加上 `alter_version` 补转换。读时 ALTER 索引是全表按 `alter_version` 建的，不依赖原分区或块号，所以 ALTER 后新建、FORGET 后重建的分区也能补 RENAME、DROP、类型转换；普通数据 mutation 仍按分区实例和块号。Killed ALTER 的结构转换照留。
   - **普通 INSERT 的发布护栏**（O4-4 新形态）：写入端不转换块、不等待结构变化，也不核对公共 `<表>/metadata`。提交前读 `replicas/<本副本>/metadata_version` 的值和 stat：值必须 ≤ 分片结构版本，发布 multi 带 `CheckStat(该节点, stat.version)`。CheckStat 冲突后重读：仍 ≤ 分片版本就用新版本重发同一 multi；已 > 分片版本则撤掉这个未提交分片，直接报可重试 `ABORTED`，文案为 “The structure of the table changed during the insert; this part was not committed and the insert can be retried”。一条 INSERT 已提交的其它分区不回滚，和 RMT 一样；同一去重 token 重试不会重复。
   - 合并、普通变更不核对公共结构版本，靠来源版本规则（来源分片版本高于本副本就不执行，照 RMT `MergeFromLogEntryTask.cpp:186-190`）和 `outdated_parts` 批次保证截断安全，截断端扫描时遇到记录读到 ZNONODE 就本轮不截 ALTER 条目。ATTACH / REPLACE / MOVE 保持原有目标结构检查，不套普通 INSERT 的新护栏。
   - `metadata_version` 一律写在分片记录里（SMT 不写 `metadata_version.txt`：`MergedBlockOutputStream.cpp:473-479`、`MutateTask.cpp:1960-1962`、`os/web/62:800`）。`shared_merge_tree_enable_keeper_parts_extra_data` = 0 只关掉其它可选属性，不关这一个（【推断】，O3-6 指出第三稿两处说法矛盾）。
7. 第 4 步的裁剪（只锁受影响分区）照 R:6808-6855 现有做法；后续上游对裁剪竞态的修复（`os/web/62:55-56`）在私有代码里一起做。

**传播**：更新虚拟分片时 `Mutations::applySharedData` 装新条目。`replicas/<r>/mutations_pointer` 只按已知的节点树保留（`os/web/60:167-196` 只证明节点存在，没有内容和更新时点的证据），**不用作任何完成凭证**（用户 2026-12-16 定）。

**执行**：走合并分配器，意图类型 `mutate`，`mutation_version` = 条目在该分区的块号。一次执行多个变更时，提交 multi 里 `Check` 用到的每个条目版本（KILL 会改版本）。

**完成条件**（O1-5 第 4 条）：变更 v 在分区 p 完成，要同时满足：
1. 先读提交中块号：p 里没有块号 < v 的提交中锁；
2. 再直接从 Keeper 读 p 的虚拟分片：没有数据版本 < v 的活跃分片；
3. 没有来源数据版本 < v、还没提交的意图；
4. 相关补丁已按规则处理（第 5.9 节）。
`is_done` = 所有受影响分区完成。条目只作用于“条目节点 czxid 不早于当前 `block_numbers/<p>` czxid”的分区实例；分区被自动清理重建后，新实例不受旧条目影响（第 5.12 节，A4-M3）。

**KILL**：带版本 `Set` 条目 `is_killed = 1`，同时 `Set mutations`（版本 -1，触发 watch）。在途意图提交时核对条目版本，变了就放弃。结构不回退（用户已定 Q10）。被 KILL 的条目：后面的变更和合并把它当“不用执行”；没有意图还在用它时它就算结束，可以截断（`StorageSystemMutations.cpp:100-112` 允许已 KILL 暂时未完成，O2-5）。

**截断**：`OutdatedPartsQuorumThread` 截断已完成或已结束的条目，保留 `finished_mutations_to_keep` = 100 个；不活跃副本在 cutoff 内挡截断（【官方】MTS:1685-1691）。严格按 **全部已注册副本（含离线和超过 cutoff 者）的 `metadata_version` → `parts/` → `outdated_parts/`** 的顺序读；副本集合在扫描期间变化则删除 multi 的 `Check(replicas, replicas_version)` 失败，本轮放弃。还有分片（含仍可读的 outdated 分片）或任一副本的元数据版本早于某个 ALTER 条目时，这个 ALTER 条目不截断（读还需要它的转换）。普通 INSERT 的本副本 CheckStat 与这个读序共同挡住“旧分片发布时所需 ALTER 已被截断”的窗口。超过 cutoff 后回来的副本先完整重建视图，不拿旧分片配已截断的命令。KILL 跳过的是数据命令，结构转换照留。

**ALTER**：

| 类 | 例子 | 做法 |
|---|---|---|
| 只改元数据 | `ADD COLUMN`、改默认值、`ADD INDEX`、`ADD PROJECTION`、`MODIFY COMMENT` | 带版本 `Set metadata`、`Set columns` |
| 元数据 + 变更 | `DROP/RENAME/MODIFY COLUMN`、`DROP INDEX`、`DROP/MODIFY PROJECTION` | 同一 multi 里建变更条目 |
| 只有变更 | `UPDATE/DELETE`、`MATERIALIZE …`、`CLEAR … IN PARTITION`、`APPLY PATCHES`、`APPLY DELETED MASK`、`REWRITE PARTS` | 同上，不改元数据 |
| 表设置 | `MODIFY/RESET SETTING` | 本地建表语句；多副本靠 Replicated 库 DDL（第 15.1 节第 2 条） |

- 分片元数据版本存在属性里（【官方】`storesMetadataVersionInPartAttributes()`）。
- 可改设置用 `isSMTReadonlySetting`（MTS:3200-3211）；绕开 `MergeTreeData.cpp:6257, 6298` 的普通只读判断。
- `MODIFY SAMPLE BY`、`REMOVE TTL`、`STATISTIC` 照通用实现。

**等待语义**（O1-5 第 5 条，A1-S2；依据 `Settings.cpp:1002-1016`、`os/web/04:146-150`）：

| 命令 | 0 | 1 | 2 | 3 |
|---|---|---|---|---|
| ALTER 只改元数据（`alter_sync`） | 不等 | 等本副本装好结构 | 等所有副本 `metadata_version` | 只等活跃副本 |
| ALTER 非纯元数据（如 `MODIFY COLUMN` 改类型，`alter_sync`，`os/web/04:148`） | 不等 | 等本副本装好结构且本副本可查询集合已应用重写结果 | 等所有副本 | 只等活跃副本 |
| `ALTER UPDATE/DELETE`、`MATERIALIZE …`（`mutations_sync`） | 不等 | 等完成条件成立且本副本可查询集合已应用结果 | 等所有副本 | 只等活跃副本 |
| 轻量删除（`lightweight_deletes_sync`） | 同上一行 | | | |
| OPTIMIZE（`alter_sync`） | 异步分配 | 等本次合并提交并在本副本可见 | 等所有副本可见 | 只等活跃副本 |
| DROP/TRUNCATE PARTITION（`alter_sync`） | 不等 | 等删除范围在本副本生效 | 等所有副本生效 | 只等活跃副本 |
| ATTACH FROM、REPLACE、MOVE TO TABLE | 不看 `alter_sync`，只看 `shared_merge_tree_sync_parts_on_partition_operations` | | | |

**“副本可见”的判断**（**用户 2026-12-16 定**；依据 `review-{agy,openai}-replica-visible-{2,3}.md`、`review-openai-replica-visible-4.md`）：两套机制，不另加第三套。

1. **纯结构 ALTER**（`alter_sync = 2/3`）：watch 各副本的 `replicas/<r>/metadata_version`，等它达到新版本。【官方】PR #117365（`os/web/64:195-201`）、`04758_alter_modify_projection_settings_replicated.sql:22-29`、`00988`。不走 HTTP。
2. **其余要等远端的 `= 2/3`**：变更（`mutations_sync`）、轻量删除（`lightweight_deletes_sync`）、非纯元数据 `MODIFY COLUMN` 的重写（`alter_sync`）、`OPTIMIZE`、`DROP/TRUNCATE/DETACH PARTITION`（`alter_sync`）。共用**一个远端等待接口**（节点间 HTTP，【推断】，不是官方实证；以后找到官方的进度节点再换）：
   - 第一步，**先在共享状态（Keeper）证明全局完成**：变更看第 5.7 节的完成条件；OPTIMIZE 看结果已提交；DROP/TRUNCATE/DETACH 看删除范围或删除已提交。同时 watch 变更条目：被 KILL 立即报 `UNFINISHED`；**执行失败在这一步就返回错误**（用本次任务的有效错误，不汇总各副本历史上的 `latest_fail_reason`）。
   - 第二步，按目标副本（`= 2` 全部副本，`= 3` 活跃副本）**并发各发一次**等待请求。请求带受影响分区和目标发布点（这些分区通知节点 `Set parts/<p>` 的 `mzxid`）。对端在本地虚拟分片的更新完成通知上等，直到它**本地可查询集合**里这些分区已用上目标结果或它的后继（或删除边界已生效），才答复一次。
   - 不逐片问，不轮询全部副本，不在 Keeper 写进度，不用 `mutations_pointer`。
   - 失活副本（`is_active` 不存在）：`= 3` 不等；`= 2` 按 `replication_wait_for_inactive_replica_timeout`（默认 120 秒；0 不等；负数一直等），到期仍失活报 `UNFINISHED`（`Core/Settings.cpp:1018-1026`、R:7731-7786、7811-7838、809-816）。
   - 在线（`is_active` 在）但 HTTP 不通：**不当失活**，也不当成功；退避重发，每轮重新核对成员。查询取消、`max_execution_time`、表关机时退出。单次 HTTP 超时用 `shared_merge_tree_interserver_http_*`（100 / 10000 毫秒）。
   - 等待中副本失活、重启、副本集合变化时重新确定要等谁。
3. **不等远端**：`= 0`；跨表三命令 `REPLACE … FROM`、`ATTACH … FROM`、`MOVE … TO TABLE` 只看 `shared_merge_tree_sync_parts_on_partition_operations`，不看 `alter_sync`（【官方】`os/web/04:150`）。`SYNC REPLICA` 只**调度**结构任务、不等（【官方】`os/web/64:197`）。

**证据如实写**：

| 证据 | 方向 | 说明 |
|---|---|---|
| `01581_deduplicate_by_columns_replicated_long.sql` | 正向旁证 | 标签 `long, replica`，没有 `no-shared-merge-tree`；替换成 SMT 的模式能跑：`replication_alter_partitions_sync = 2` 下在 r1 `OPTIMIZE … FINAL DEDUPLICATE` 后不 SYNC 直接查 r2 |
| `00623_replicated_truncate_table_zookeeper_long.sql` | 反向线索 | 标 `no-shared-merge-tree: require sync replica`：TRUNCATE 后远端立即可读，在 SMT 上**没有被证实** |
| `00502_custom_partitioning_replicated_zookeeper_long.sql` | 反向线索 | 同一文件混了 OPTIMIZE、DETACH、DROP，不能单独归因 |
| `Settings.cpp:1002-1017`、`os/web/31:48-63`、`os/web/04:150` | 官方 | 只把跨表三命令列为 SMT 不等远端的例外，没有豁免 OPTIMIZE、DROP、TRUNCATE |

结论：按 `2 = 全部副本、3 = 活跃副本` 等目标副本的本地可查询集合；“远端立即可读”是否就是官方私有实现的行为，没有证实。

### 5.8 TTL

- TTL 合并、`MATERIALIZE TTL` 走同一个分配器，意图类型 `ttl`。
- `ttl_only_drop_parts = 1` 允许（第 5.5 节提交规则）。
- `TTL … TO DISK/VOLUME` 不支持：只有一个共享盘。

### 5.9 轻量删除和轻量更新

**轻量删除**：默认 `lightweight_delete_mode = ALTER_UPDATE`，走变更（【官方】`os/web/11`）。

**轻量更新**（照 R:8764-8800，O1-6）：
1. 锁：`PatchPartsLock`，按 `update_parallel_mode` 分 sync（`/lock`）、auto（`in_progress/update-`）、async（不加锁）。
2. `allocateBlockNumbersInAffectedPartitions(..., CommittingBlock::Op::Update)`。故障点 `smt_lightweight_update_sleep_after_block_allocation`。
3. `update_sequential_consistency` 默认 true：照 R:8764-8800 等较早的写入、变更在本副本可见，丢弃旧查询快照，再执行。它和 `select_sequential_consistency` 无关（【官方】`03100_lwu_12:22-33`）。原分区里块号 > 本次号的行不更新（`03100_lwu_13:46-60`）。
4. 补丁格式按 `patch_parts_version`，默认 **v2**（MTS:924），用 `PatchPartsUtils.cpp:156-192, 263-288` 的写入器。v1、v2 都测。
5. 发布同写入：补丁分片记录进 `parts/patch-…/`，同一 multi 删这次拿的全部块号锁。多个补丁分片在同一个 multi 里发布；零行时只删锁。 补丁分区第一次出现时（新列集首次建 `parts/patch-…`），同一 multi 建这个目录，并无版本 `Set parts/<原分区>` 和 `Set parts`：这样读原分区和补丁分区的一方，只要前后核对原分区通知节点和 `parts` 根的版本，就能发现“补丁目录集合变了”。空分区清理也核对这两个版本，挡住并发首次建补丁（O4-5）。 **挡住和 DETACH PART 的反向竞态**（O5-M4、O6-2）：UPDATE 用的来源视图必须和它校验的 `alter_partition_version` 版本对应，不能把刚从 Keeper 读到的最新版本配给旧的本地快照。做法：取版本 V 之后，先确认受影响的每个原分区，本地已应用视图里已经包含版本 V 及之前所有分区命令的边界（分离、替换、删除范围都已切换；本地记下每次切换时对应的 `alter_partition_version` 版本），**再**取计算用的快照；本地落后就先更新虚拟分片，赶不上就报失败。发布 multi 同笔 `Check(alter_partition_version, V)`。版本变了 → 重新核对受影响的来源：来源都还在，按新视图重算后再发；来源已退出，丢弃旧结果、报失败，不把补丁发到已分离的来源上。这条不依赖 `update_sequential_consistency`（它可以关）。
   - **补丁结构护栏（F9）**：`PartRecord.metadata_version` 填 `updateLightweightImpl` 实际使用的基表结构版本，不读公共最新版本，也不用合成的 patch metadata 版本。发布前读本副本 `metadata_version` 的值和 stat，值必须 ≤ 补丁版本，multi 带同一 CheckStat。冲突重读仍允许就重发原 multi；本副本已前进则删除本次未提交补丁对象，直接报与普通 INSERT 相同的可重试 `ABORTED`，不走 `retryLightweightUpdateOnce` 重算。`alter_partition_version` 冲突重算、整批原子发布和结果未知的 attempt 判定不变。
6. 合并判定填 `data_versions_by_partition` 和 `patches_by_partition`（`DistributedMergePredicate.h:139-148, 170-178, 220-225`）。
7. 补丁之间可以合并（【官方】`03100_lwu_07_merge_patches`、`_v1`、`03100_lwu_09` 参考输出）。
8. 补丁和分区命令（O2-4、O3-5，照官方测试和 RMT 代码）：
   - **DETACH PARTITION/PART、MOVE、REPLACE：来源分片有未应用的补丁就拒绝**，报 `SUPPORT_IS_DISABLED`，提示先 `APPLY PATCHES`。照 `MergeTreeData.cpp:10263-10318` 的 `assertNoPatchesForParts`（R:9300、9645、10209、10286-10301 调用；`StorageMergeTree.cpp:3125-3146` 对 FROM 来源同样检查）。只拒绝**影响所选来源分片、且还没应用**的补丁，不因整张表有补丁就拒绝，也不扩到普通 DROP、备份恢复。验收用 `03100_lwu_22_detach_attach_patches`、`03100_lwu_51_replace_partition_pending_patch`（都没有 `no-shared-merge-tree` 标签）。第二、三稿“把补丁一起搬走”撤回。
   - DROP PARTITION、TRUNCATE：一个原分区可以对应**多个**补丁分区（`PatchPartsUtils.cpp:156-170` 按列集、类型、排序键散列分）。**原分区的删除范围是唯一的可见边界**：查询看到原分区范围，就按原分区数据版本 ≤ N-1 把相关补丁一起视为删除。各补丁分区的记录由收尾删，不各自提前写可见范围（O3-5、A3-S3）。在途 UPDATE 的块号锁在原分区里，按第 5.6 节第 3 步等它。 REPLACE 清掉目标旧基片时，目标的旧补丁受同一个可见边界约束（O4-5）。检查“未应用补丁”所用的基片、补丁和实际搬移的来源，来自同一个切点（同一次核对过版本的读取）。
   - 恢复追加不无条件清旧补丁。多个补丁一笔发布也计入大小上限和结果未知处理。

### 5.10 分片更新 leader、元数据提示

- 每张表最多 6 个 leader，每个可用区最多 2 个；每 30 + 随机 0～10 秒重查。
- 选举【推断】：每可用区在 `parts_update_leaders/<可用区>/` 建临时顺序节点，序号前 2 名是 leader；总数超 6 时轮流取。
- 其它副本用 HTTP 向 leader 拿（连接 100 毫秒，通信 10000 毫秒）；回复按分区带 `(czxid, version, cversion, mzxid, pzxid)`，另带一个表级“已处理到”的下界：leader 这一轮**读分区之前**读到的 `virtual_parts` 的 `mzxid`（只能报告这一轮实际覆盖的进度，不能事后读一个最新值给旧集合盖章，O4-5）。接收方要求的下界没达到就直接读 Keeper 补拉；只接受同一分区实例里更新的结果（czxid 不同时只接受更新的实例）。找不到 leader 自己读 Keeper。用连接池做普通读时也遵守这个下界。
- 一致读（第 5.13 节）不用 leader 缓存，直接读 Keeper。

### 5.11 副本集合、丢会话、只读

1. `SharedMergeTreeRestartingThread`：`runImpl` → `tryStartup` → `activateReplica` → `setNotReadonly`。
2. 丢会话：`partialShutdown`，表变只读：拒绝写入、合并、变更、分区命令。
3. 读：会话丢失后继续接受普通 SELECT，用本地分片（照 RMT：`read()` 不查 `is_readonly`，R:6252-6375、6451-6486；只读模式“will reject writes”，`os/web/26:67`）。`select_sequential_consistency = 1` 要访问 Keeper，报错。cutoff 只约束后台清理（MTS:1685-1691）。超过 cutoff 后对象可能被删，见第 15.2 节第 1 条。
4. 重连：新会话激活后先完整更新虚拟分片，再开放写，再参与 outdated 确认。
5. 副本集合缓存：后台刷新，间隔在 [0, 1800 秒] 随机；设为 0 时是 [0, 200 毫秒]（【官方】MTS:1680-1684）。`replicas` 版本变了立即刷新。
6. `flags` 每 30 秒重读；内容不知道，不自造用途。
7. 坏分片：`shared_merge_tree_max_suspicious_broken_parts`（`_bytes`）= 0：坏分片数（或总大小）超过它就**不自动 DETACH**（【官方】MTS:1419-1424）。超过后表怎么加载，照 RMT 的坏分片处理，不另定（O2 证据节）。
8. `SYSTEM RESTART REPLICA` = `partialShutdown` + 重新激活 + 完整更新。
9. 只读或重连后还没完成第一次完整更新时，读到对象不存在**不触发** `SharedMergeTreePartCheckThread`（不报 “it is lost forever”、不自动 DETACH）：这是本地视图旧了，重连更新后自然消失（两家无痕迹检索一致）。
10. 新副本注册 multi 带 `Check(<表>/metadata, 本次严格校验的版本)`；冲突后有界重试，每轮重新 `checkTableStructure(..., true)`，不兼容就失败，不能把校验后的并发 ALTER 跳过去注册旧结构。
11. 崩溃可能发生在本地 .sql 已换、`replicas/<r>/metadata_version` 尚未推进之间。重启开放写入前，若节点版本 L 小于公共版本 H：先刷新变更状态；L 及以下有未完成 ALTER 时不能前进；否则按 `alter_version` 升序比对 `(L,H]`，取最低匹配版本，第一条未完成且未 KILL 的 ALTER 比对完即停；无截停才比一致读取的公共最新 metadata + columns。**无匹配时不再标 L**：目标 T 是未完成 ALTER 自身（缺历史则失败重试）或最新 H；构造/首次激活不允许替换时先延后，后续仅在 Atomic/Replicated 库的最终启动任务为 OK 时用原 `applyStructureVersion` 落盘到 T，允许 T=L 修复但不许倒退。补写 multi 核 `replica czxid + metadata_version 的 version/czxid`，冲突不激活。等库 PENDING 时固定 100 ms 重调、0 次 Keeper I/O、不计失败；失败/取消/空任务/非白名单走原退避。证明或替换到 T 后即可激活并执行其数据阶段，不等全表数据变更完成。

### 5.12 分区操作

| 操作 | 做法 |
|---|---|
| DROP PARTITION | 第 5.6 节 |
| TRUNCATE | 读 `alter_partition_version` → `EphemeralLocksInAllPartitions` 一次锁所有分区（核对 `block_numbers` 版本，挡住并发新建分区）→ 每个分区按第 5.6 节处理在途锁、清散列（清散列可以分批）→ **一个** multi：给 N > 0 的分区写删除范围，**对全部已取得的锁（包括 N = 0 的空分区）一次用 `getUnlockOps()` 生成删除**，加一次带版本 `Set alter_partition_version`；成功后对整个锁持有者调**一次** `assumeUnlocked()`（`EphemeralLocksInAllPartitions` 是一个持有者管全部分区的锁，`EphemeralLockInZooKeeper.cpp:182-204, 239-252`；R:10339-10366 用的是多个独立锁，不能照搬“逐个”，O6-1）。全部分区都是 N = 0 时不发范围，正常释放全部锁后返回。结果未知后重发时，原锁核对覆盖**全部**原锁，不只有范围的那些。先核算拿锁和最终发布各自的大小上限；发布放不下就明确失败、释放本次的锁，**不拆成多批可见发布**（O5-M3，撤回第五稿的分批特例）。结果未知时按整笔和原表实例判定，不拿任何一个已存在的范围当整笔成功的证明 |
| DROP PART | 照第 5.6 节“DROP PART、DETACH PART 不写假范围”：核对目标实例、版本、未被锁；同笔删目标记录（进 outdated）、删它的去重散列、带版本 `Set alter_partition_version`（A4-M1、O4-3） |
| DETACH PARTITION | 照第 5.6 节：读 `alter_partition_version` → 拿块号 N → 处理范围内在途锁 → 检查补丁（第 5.9 节第 8 条）→ **直接从 Keeper** 读来源分区里块号 ≤ N-1 的记录和版本（A3-S2）→ 一个盘事务：把这些分片目录**硬链接**到共享树 `detached/`，`additional_requests` = 核对每条来源记录的版本 + `Check/Set alter_partition_version` + `CheckStat(block_numbers/<p>, czxid)` + 删除范围 + 删锁。来源分片走正常回收，远端慢读不受影响。版本冲突就重读重做。一笔放不下：按第 15.2 节第 2 条报超限，不分步（第三稿“先建不可见临时目录、最后改名”撤回：Keeper 不能原子改名整棵有子节点的目录，最后仍要逐个文件迁移，O3-4）。故障点 `smt_detach_part_replica_set_change_before_commit`：提交时核对 `replicas` 版本（【符号】） |
| DETACH PART | 照第 5.6 节“DROP PART、DETACH PART 不写假范围”：核对目标实例、版本、未被锁；一个盘事务里硬链接到 `detached/`，同笔删目标记录（进 outdated）、删它的去重散列、带版本 `Set alter_partition_version`、核对原分区与补丁分区通知节点的版本（A5 字面齐平）。反向时序（UPDATE 先算、后发布）由第 5.9 节第 5 条的版本核对挡住 |
| ATTACH PARTITION/PART | 读共享 `detached/` 里任何合法目录（审查 C-S7）；读 `alter_partition_version`、拿块号；一个盘事务：在同一 multi 里按文件**重建**目标目录及其文件节点（指向原对象，按第 4.5 节链接记录或所有权转移）并删掉 `detached/` 里的原节点（同时消费入口），加发布记录、去重、带版本 `Set alter_partition_version`；受单次 multi 上限约束，超限报错（A4-S2）。两台同时 ATTACH 同一个目录，只有一个成功（`02443_detach_attach_partition.sh:35-49, 91-107` 测重复和并发） |
| DROP DETACHED | 删共享树里的目录；对象按第 4.5 节的链接记录和最后所有者规则处理（A4-S2） |
| ATTACH … FROM | 照 R:9290-9300 先做来源检查（含未应用补丁，第 5.9 节）；读目标 `alter_partition_version`、拿目标块号；一个 multi：盘硬链接 + 新分片记录 + 删锁 + 带版本 `Set alter_partition_version`（O4-3、O4-5） |
| REPLACE … FROM | 照 R:7241-7288、9617-9656：读 `alter_partition_version` → 检查来源补丁 → 目标分区拿块号：1 个给删除范围的分界，k 个给新分片（都在范围外，照 RMT `replacePartitionFrom` 的分号方式和范围类型）→ 处理范围内在途锁 → 一个 multi：硬链接 + 新记录 + 删除范围 + `Check/Set alter_partition_version` + 删锁。**来源为空**（来源分区没有分片）默认报 `BAD_ARGUMENTS`，只有 `allow_replace_partition_from_empty_source = 1`（或对应的 compatibility）才允许，等于清空目标分区；这个检查在清目标散列、写范围之前做（R:9303-9316、`Core/Settings.cpp:4717-4723`、`04238_replace_partition_from_empty_source_23727.sql`，O4-3）。目标分区为空（分界号为 0）照 R:9344-9352 按 ATTACH 处理，不造 `[0, -1]` |
| MOVE PARTITION TO TABLE | 照 R:9617-9656、9761、9779：来源表读 `alter_partition_version`、拿块号 N、处理范围内在途锁、检查补丁 → **直接从 Keeper** 读来源分区里块号 ≤ N-1 的记录和版本（来源只限界内，不复制 N 之后的新写入，O3-4）→ 目标表读 `alter_partition_version`、拿块号 → 一个 multi 改两张表（同一个 Keeper）：盘硬链接 + 目标表新记录 + 核对每条来源记录版本 + 两张表各自 `Check/Set alter_partition_version` + 来源表删除范围 + 删两边的锁。两笔 MOVE 或 MOVE 与 REPLACE 对撞时，`alter_partition_version` 保证只有一笔成功（O3-4）。来源分片走 outdated |
| 跨表命令的共同规则 | 1～2 个 Keeper 事务（【旁证】`os/web/61:242` 原文带 “IIRC”）；不看 `alter_sync`；`shared_merge_tree_sync_parts_on_partition_operations` = 1 时发起副本立即同步；冲突重试（事件 `SharedMergeTreePartitionOperationRetries`）；故障点 `smt_clone_partition_pause_before_commit`；两边都是 Shared 引擎（Q12）；不做 `canReplacePartition` 粒度检查（【官方】`04150`），但做结构兼容检查；只要求同一个 Keeper 元数据盘，不要求盘名相同 |
| Packed 分片的跨表操作 | Packed 不能按文件硬链接，整包克隆（`cloneCopiesWholeArchive`，A1-S4） |
| REPLACE PARTITION ALL | 拒绝，照 RMT（【官方】`00753:82`） |
| FORGET PARTITION | 照 R:8458 和官方文档（`docs/reference/statements/alter/partition.mdx:80-86`：“Make sure to execute only for partitions that will never be used again”）：只用于**以后不再使用**的空分区。分区没有活跃分片（含它的补丁分区）时，先同步做完这个分区的删除范围收尾（第 5.6 节），再一个 multi：`Check(parts/<p>` 无活跃记录) + 删 `parts/<p>`（和空的补丁分区目录，A3-S3）+ 删 `block_numbers/<p>`（删不掉说明刚有新锁，报错重试）+ `Set block_numbers`。有活跃分片、不存在都报 `CANNOT_FORGET_PARTITION`。**不等 PartsKiller**（`02995` 只等 `system.parts` 清空）。不为手动 FORGET 承诺“以后复用安全” |
| 空分区清理 | 分区空 86400 秒后做同样的事。它没有“永不复用”的承诺，所以另外防旧变更：见下 |
| FREEZE、UNFREEZE | 照基类：硬链接到 `shadow/`。`shadow/` 在共享树里，所有副本共用；名字按基类规则（`03612` 的并行冻结语义照基类） |
| FETCH PARTITION、MOVE PART TO SHARD、MOVE TO DISK/VOLUME | 不支持（【官方】`00715`、`05842`） |

**分区命令的结果未知**（O3-2、O4-3）：MOVE、DETACH、ATTACH、REPLACE、ATTACH FROM 的提交回包丢了，先按 4.3 验证域栅栏。这些命令都在同一笔里带版本 `Set alter_partition_version`，所以判定靠这个节点：栅栏后读它，**同一实例（czxid）且版本仍是发起时的 Va** → 一定没提交（本次的 Set 没生效，别的命令也没提交过）→ 可以重做；版本已变 → 可能是自己、也可能是别的命令，不能凭“新记录不在”判没提交（新分片可能已被合并或删除），报结果未知，保留可能已提交的对象和引用。不拿新快照再做一次 MOVE（会把之后写进来的行也搬走），也不把已被 ATTACH 消费的 `detached/` 入口当成原操作失败；ATTACH FROM 结果未知时不重做，避免重复导入。

**块号重来以后**（O1-7、A1-M4）：
- 空分区自动清理后块号从 0 重来。共享树里可能还有旧的 `all_0_0_0` 目录（outdated 或 condemned 还没删）。新写入发布时私有盘层报“目录已存在”，按第 5.3 节换新块号重试。
- **旧变更只作用于原分区实例**（三家一致，第三稿 15.3 第 3 处结案）。分区实例从现有 stat 推导，不另存实例号：变更条目节点的 czxid 早于当前 `block_numbers/<p>` 的 czxid，就不作用于这个分区（例：DROP 后空分区被自动清理，新写入拿 0，旧 `ALTER DELETE` 在这个分区的版本 5 不作用于新的 0）。前提是建变更时原实例有效、分区清理和旧请求互斥、读取来自同一切点。删除范围在 `parts/<p>` 被删之前已同步收尾，不会留到新实例；去重散列按第 5.3 节用 czxid 判断。如果自动清理不能证明旧变更已经隔离（例如判断所需的条目已读不到），就先不清理这个分区，不让历史命令改新数据（O3 15.3③）。
- 本地检查：`MergeTreeData.cpp:8423-8429` 检查本地分区所有已有分片（不只活跃），FORGET 前的检查照它。

### 5.13 一致读和 SYNC REPLICA

- `select_sequential_consistency = 1`：Keeper `sync`（故障点 `..._before_keeper_fence`）→ 直接从 Keeper 读需要的分区 stat（`..._after_keeper_get`）→ 刷新虚拟分片，等本地的活跃分片、变更、补丁追上这些 stat；不等进行中的意图（A1-S2）。退避 50～1000 毫秒，最多 10 次；追不上报 `UNFINISHED`。查询快照在追上之后取，保证不早于栅栏。快速计数同样处理。
- `SYSTEM SYNC REPLICA` 默认 = LIGHTWEIGHT（【官方】`02438`）：刷新分片和变更，等本地处理完；调度结构任务但不等（【官方】`os/web/64:197`）。
- `STRICT`、`PULL`：只确认能用（`replication.lib:106-109`）。按 RMT 的同名语义实现：STRICT 再等本副本已知的意图提交；PULL 只更新虚拟分片（【推断】）。
- `SYNC REPLICA … FROM`：照 RMT 实现（只有跳过标签 `02962`，不能推出必须拒绝，O1-10）。

### 5.14 备份恢复（核心只管和协调有关的部分）

- BACKUP 照 RMT 协调（Q14）。备份持有分片指针，副本对 outdated 确认回答“在用”。
- RESTORE：`allow_non_empty_tables = 1` 追加恢复；`restore_broken_parts_as_detached = 1` 照基类进共享 `detached/`；投影、补丁照常。
- `restore_replicated_merge_tree_to_shared_merge_tree` 照官方分支。
- 轻量快照备份侧归快照线；核心提供第 6.4 节的锁检查和清理。

### 5.15 并行副本

- `read()` 照 `StorageReplicatedMergeTree::read`；自定义键、采样键、计划式都不拒绝。
- `make_distributed_plan` 归无状态工人线。

---

## 6. 删除：outdated → condemned → PartsKiller → BlobKiller，快照锁

### 6.1 进 outdated

合并、变更、删除范围收尾时写进 `outdated_parts`（紧凑格式：一个节点一批，带移入的 zxid）。事件 `SharedMergeTreeMergePartsMovedToOudated`（官方拼写）。

### 6.2 确认没人在读（`OutdatedPartsQuorumThread`）

**谁负责**：副本按 rendezvous 哈希分组，每组 `shared_merge_tree_outdated_parts_group_size` = 2 个；每个 outdated 批归一组。设置说明称负责者为 “leader”（MTS:1621-1624）。

**一次确认**（O1-8、A1-M3）：
1. 读 `replicas` 的版本 Vr 和活跃副本列表（直接读 Keeper，不用 1800 秒缓存）。
2. 用 HTTP 问**所有活跃副本，包括自己**。一次最多 1000 个分片（`..._max_outdated_parts_to_process_at_once`）。
3. 被问的副本回答“在用”的条件，满足任意一条：
   - 分片还在本地活跃或预活跃集合里（本地虚拟分片还没更新到）；
   - 本地 outdated 分片还被查询、备份、合并、变更、拉取、并行读持有；
   - 本地 outdated 分片还在 `old_parts_lifetime` 内（【官方】`02995:23`）；
   - 本副本还没完成启动后的第一次完整更新。
   回答“不用”就表示：这个分片已退出本地可读集合，旧任务（含旧拉取、旧 leader 回复）也不能再把它加回来（第 5.4 节第二段第 7 条）。回答后本地不再把它交给新查询。
   - 请求带上分片名、分片记录的 czxid 和移入 outdated 时的 zxid；被问的副本对“没见过这个名字”的情况，只有本地虚拟分片已更新到不早于这个 zxid 时才答“不用”，否则答“在用”（O2-6）。
4. 不活跃副本：在 `shared_merge_tree_inactive_replica_cutoff_seconds`（0 = 两个会话超时）内仍挡删除。失活起点 = 本机第一次发现它 `is_active` 缺失的时刻；本机刚启动或重连时，已缺失的副本起点 = 本机启动或重连时刻（A1-M3 第 3 条）。每次激活都会 `Set host`，所以按 `replicas/<r>/host` 的 `mzxid` 区分“哪一次失活”：`mzxid` 变了（中间上线过）就作废旧的失活起点、重新计时（O2-6）。新激活但还没完成第一次完整更新的副本，按“在用”算。
5. 移进 condemned 的 multi：`Check(replicas, Vr)` + 改写 outdated 批（带版本：删已确认的，剩下的留在批里）+ 建 `condemned_parts/<名>`。版本冲突就重查（O1-8、A1-M3 第 2 条）。批的移入点用这个批节点的 `czxid`（普通 Create 的回包没有 stat，`IKeeper.h:450-457`；之后读节点 stat 即可）；部分改写后不能把 `mzxid` 当移入点；来源实例在移入前取好、写进批数据（O3-6）。
6. `shared_merge_tree_enable_outdated_parts_check` = 0：**未确认的 outdated 记录不推进**（不移进 condemned）；已经确认、已在 condemned 的照常由 PartsKiller 删除（三家一致）。痕迹：上游设置说明 “Enables the SharedMergeTree background check that detects data parts which are no longer current and passes them to the parts-update process”（`os/web/30:108-112, 644-649`，【旁证】master）；BuzzHouse 把它随机设成 false（`src/Client/BuzzHouse/Generator/TableSettings.cpp:581`）。这两条只证明它停的是“后台发现并交给更新流程”这一步，不直接证明内部怎么转 condemned；BuzzHouse 随机设置也不是安全证明。所以“未确认不推进”仍是【推断】，取它是因为它对多副本读安全（O4 建议）。第三稿“关掉就不发 HTTP、按副本状态推进”撤回。代价：关掉期间空间不回收。
7. 故障点 `smt_outdated_parts_exception_response`：对端报错就不移。

接口【推断】：endpoint `SharedMergeTreeOutdatedParts:<表 UUID>`，请求是分片名列表，回答是“在用”的子集。

### 6.3 删分片（服务器级 `PartsKillerThread`）

1. 每张表每 30 秒 + 随机 0～10 秒一轮（“多久跑一轮”，不是最小年龄）。
2. 每张表最多 `shared_merge_tree_max_replicas_for_parts_deletion` = 10 个副本参与删除（【官方】MTS:1600-1603 说明 “(killer thread)”，A1-M7）。按 rendezvous 哈希选。
3. 线程池 128；每轮最多取 100000 条（O1-9）。Keeper 普通列表没有分页游标：按 `keeper_multiread_batch_size` 分批读取记录；读不懂的坏记录计数后跳过，不占住后面的（O3 建议）。
4. 每个分片：
   - 抢锁：建临时节点 `condemned_parts/<名>/lock`，记下它的 czxid。已存在记 `SharedMergeTreeCondemnedPartsLockConflict`。持锁的进程死了，锁随会话消失，别人接手（A1-S1）。
   - 查快照锁：有锁 → 一个 multi：`Check(/clickhouse/snapshot/<uuid>/<名> 存在)` + 第 3.1 节的“删自己的 lock + 删父节点”（删 condemned 记录）+ 建 `snapshot_parts/<名>`。分片交给 SnapshotCleaner（A1-M8 第 3 条）。
   - 没锁 → 一个盘事务删目录，`additional_requests` = `CheckNotExists(/clickhouse/snapshot/<uuid>/<名>)` + `CheckStat(condemned 记录的 czxid)` + 删自己的 lock + 删 condemned 记录（O1-8、A2-N3、O2-7）。
   - 文件很多、一个 multi 放不下：分批删文件节点。**每一批**都核对 condemned 记录实例（czxid）、自己的锁（czxid）、分片根目录节点实例和快照锁不存在；中间批不删锁、不删根目录；最后一批同时删根目录、锁和 condemned 记录（O2-7）。删除对已不存在的文件节点跳过，不因 `ZNONODE` 中断（A2-S2）。这样 A 丢会话后 B 接手删完、FORGET 后同名新目录出现，A 恢复后的旧批次也会因实例不符而失败。
5. 读不懂的记录计 `SharedMergeTreeBrokenCondemnedPartsInKeeper`，不删。
6. SMT 不实现 `ActionLocks::Cleanup`（【官方】`02491`）。

### 6.4 快照锁和 `SnapshotCleanerThread`

- 建快照锁（快照线做）：备份持有分片指针时建锁，multi 里核对分片记录仍在虚拟分片或 outdated 里。分片被备份持有，outdated 确认会回答“在用”，所以正常情况下建锁时分片不会已进 condemned；但超过 cutoff 的失活副本不受保护，最终靠建锁 multi 对具体记录的实例和版本检查（O3-7）。
- 一个分片可以被几个快照同时锁（`snapshots_size`）；释放一个不删分片。
- `SnapshotCleanerThread` 每 120 秒扫 `snapshot_parts`：锁已不在 → 建临时 `snapshot_parts/<名>/lock`（多台互斥，A2-S1）→ 一个盘事务删目录，`additional_requests` = `CheckNotExists(快照锁)` + 删自己的 lock + 删 `snapshot_parts/<名>`。放不下时照 6.3 分批。它只处理已经过 condemned 的分片，不绕过 outdated 确认（O1-8）。
- 建快照锁时要核对**具体的**活跃记录或确实含这个分片的 outdated 批（带版本），不只看批节点还在（O2-7）。
- 回收死锁节点（事件 `SharedMergeTreeSnapshotDeadLocksReclaimed`）：锁对应的快照既没有 `committed/<名>`、也已不在准备中（准备中的判断归快照线）才回收。

### 6.5 例子

按默认 `old_parts_lifetime` = 480 秒（O2-6 指出第二稿时间和默认值冲突）：
1. 10:00:00 副本 A 提交合并 `all_0_5_1`；6 个来源进 outdated。各副本本地把它们留在内存 480 秒。
2. 10:08:20 负责的 B 读 `replicas` 版本，问 A、B 自己、C；C 说 `all_3_3_0` 还被一个长查询读着。B 用一个 multi 移另外 5 个进 condemned，批里留下 `all_3_3_0`。
3. 10:08:35 PartsKiller 删 5 个分片的文件节点；约 60 个对象入死对象队列。
4. `deleted_objects_delay_sec` 到期后，某台的 BlobKiller 抢到这批、批量删掉。

---

## 7. SYSTEM 命令、系统表、设置

### 7.1 SYSTEM 命令

| 命令 | 行为 | 证据 |
|---|---|---|
| `SYNC REPLICA t [LIGHTWEIGHT/STRICT/PULL/FROM]` | 第 5.13 节 | 【官方】`02438` |
| `STOP/START VIRTUAL PARTS UPDATE` | 停、开虚拟分片更新 | 【官方】ActionLock 11 |
| `STOP/START REDUCE BLOCKING PARTS` | 停、开删除范围收尾 | 【官方】ActionLock 12 |
| `STOP/START MERGES`、`TTL MERGES` | 只停本副本 | 【官方】`02440` |
| `STOP/START CLEANUP` | 无效 | 【官方】`02491` |
| `STOP/START FETCHES` | 无效（`01013`：不能停取数） | 【官方】 |
| `STOP/START REPLICATED SENDS` | 无效（`01319`） | 【官方】 |
| `RESTART REPLICA(S)` | 第 5.11 节 | 审查 C-3 |
| `DROP REPLICA 'r' FROM TABLE/DATABASE` | 删 `replicas/<r>`；不能删本机和活跃副本 | — |
| `DROP REPLICA 'r' FROM ZKPATH '路径'` | 见下 | 第 15.1 节第 4 条 |
| `WAIT LOADING PARTS t` | 等启动加载完 | 审查 C-10 |
| `SCHEDULE MERGE`、`SYNC MERGES` | 不可用 | 【官方】`04492` |

`FROM ZKPATH` 的识别和删除（O1 第 15 节第 4 条）：
- 识别分三路（O2 证据节）：
  - 确定是 RMT（有 `log`、`replicas/<r>/queue` 等 RMT 节点）→ 走 `InterpreterSystemQuery.cpp:1718-1776` 原有 RMT 逻辑，不改它的语义；
  - 确定是 SMT（同时有 `path_on_disk`、`parts`、`block_numbers`、`replicas`，没有 `log`）→ 走 SMT 私有逻辑；
  - 都不是 → 报“不认识的布局”，不删任何东西。
- 删除：一个 multi：`CheckNotExists(replicas/<r>/is_active)` + 删 `replicas/<r>` 子树 + `Set replicas`。只删副本，不删共享数据。
- 本机已加载的表优先按表处理。
- 判断逻辑在 SMT 私有代码里，官方文件只放分派。

### 7.2 系统表

| 表 | 内容 | 列 |
|---|---|---|
| `system.virtual_parts` | 活跃分片 + 意图 + 删除范围 | 【推断】`database, table, partition_id, name, type, state, source_parts, assigned_replica, mutation_version, metadata_version, create_time` |
| `system.shared_merge_tree_fetches` | 在途元数据拉取 | 【推断】`database, table, part_name, source, elapsed, progress` |
| `system.shared_merge_tree_outdated_parts` | outdated 记录 | 【推断】`database, table, part_name, moved_zxid` |
| `system.shared_merge_tree_condemned_parts` | condemned 记录 | 【推断】同上 + `lock_holder` |
| `system.replicas` | RMT 的列；队列类取 0；`future_parts` = 意图数；`readonly_start_time` 照实 | 审查 C-9。第三方日志里的 `virtual_parts_last_update_delay_from_last_change` 在开源 26.8 的表里没有，不加（A1-S4） |
| `system.mutations` | 官方列；`block_numbers.*` 取每分区块号 | 【官方】 |
| `system.replication_queue` | SMT 没有 | 【官方】 |

列只是起点，不锁死（O1 建议 23）。

### 7.3 指标、事件、故障点

只用官方已声明的名字：`CurrentMetrics.cpp:460-476, 547-549`；`ProfileEvents.cpp` 的 `SharedMergeTree*`、`CoordinatedMerges*`、`BlobKillerThread*`；`FailPoint.cpp` 的 42 个 `smt_*`。不新增。

### 7.4 表设置（官方默认）

| 设置 | 默认 | 用在 |
|---|---|---|
| `shared_merge_tree_disable_merges_and_mutations_assignment` | false | 5.5 |
| `shared_merge_tree_use_zookeeper_connection_pool` | false | 5.11 |
| `shared_merge_tree_enable_outdated_parts_check` | true | 6.2 |
| `shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations` | 0.5 | 5.7 |
| `shared_merge_tree_parts_load_batch_size` | 32 | 5.4 |
| `shared_merge_tree_max_parts_update_leaders_in_total` / `_per_az` | 6 / 2 | 5.10 |
| `shared_merge_tree_leader_update_period_seconds` / `_random_add_seconds` | 30 / 10 | 5.10 |
| `shared_merge_tree_read_virtual_parts_from_leader` | true | 5.10 |
| `shared_merge_tree_initial_parts_update_backoff_ms` / `max_` | 50 / 5000 | 5.4 |
| `shared_merge_tree_interserver_http_connection_timeout_ms` / `_timeout_ms` | 100 / 10000 | 5.10、6.2 |
| `shared_merge_tree_max_replicas_for_parts_deletion` | 10 | **6.3**（PartsKiller） |
| `shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range` | 5 | 5.5 |
| `shared_merge_tree_use_outdated_parts_compact_format` | true | 6.1 |
| `shared_merge_tree_memo_ids_remove_timeout_seconds` | 1800 | 5.3 |
| `shared_merge_tree_idle_parts_update_seconds` | 3600 | 5.4 |
| `shared_merge_tree_max_outdated_parts_to_process_at_once` | 1000 | 6.2 |
| `shared_merge_tree_outdated_parts_group_size` | 2 | 6.2 |
| `shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold` / `_ms` | 1000000 / 0 | 5.5 |
| `shared_merge_tree_range_for_merge_window_size` | 10 | 5.5 |
| `shared_merge_tree_use_too_many_parts_count_from_virtual_parts` | 0（默认看本地分区计数） | 写入限流 |
| `shared_merge_tree_create_per_replica_metadata_nodes` | false | 5.1 |
| `shared_merge_tree_use_metadata_hints_cache` | true | 5.4 |
| `shared_merge_tree_use_blobs_list_for_parts` / `_blobs_list_inline_file_max_bytes` | false / 0 | 4.7 |
| `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas`（`_on_startup`） | false | 5.4 |
| `shared_merge_tree_update_replica_flags_delay_ms` | 30000 | 5.11 |
| `shared_merge_tree_replica_set_max_lifetime_seconds` | 1800 | 5.11 |
| `shared_merge_tree_inactive_replica_cutoff_seconds` | 0（= 两个会话超时） | 6.2、5.7 |
| `allow_reduce_blocking_parts_task` / `reduce_blocking_parts_sleep_ms` | true / 5000 | 5.6 |
| `shared_merge_tree_max_suspicious_broken_parts`（`_bytes`） | 0 | 5.11 |
| `shared_merge_tree_enable_keeper_parts_extra_data` | true | 3.4 |
| 协调式合并 13 项 | 见 5.5 | 5.5 |
| `shared_merge_tree_virtual_parts_discovery_batch` | 1 | 5.4 |
| `shared_merge_tree_enable_automatic_empty_partitions_cleanup` / `_empty_partition_lifetime` | true / 86400 | 5.12 |
| `replicated_deduplication_window` / `_seconds` | 10000 / 见 MTS | 5.3 |
| `patch_parts_version` | v2 | 5.9 |
| `finished_mutations_to_keep` | 100 | 5.7 |
| `old_parts_lifetime` | 480 秒 | 5.4、6.2 |
| `min_bytes/rows/level_for_full_part_storage` | 0 / 0 / 0（默认不用 Packed） | 12.3 |

### 7.5 服务器设置和会话设置

| 设置 | 默认 | 用在 |
|---|---|---|
| `parts_kill_delay_period` / `_random_add` | 30 / 10 | 6.3 |
| `parts_killer_pool_size` | 128 | 6.3 |
| `parts_killer_max_condemned_parts_per_batch` | 100000 | 6.3 |
| `snapshot_cleaner_period` / `_pool_size` | 120 / 128 | 6.4 |
| `keeper_multiread_batch_size` | 10000 | 5.4 |
| 会话 `shared_merge_tree_sync_parts_on_partition_operations` | true | 5.12 |
| 会话 `shared_merge_tree_sequential_consistency_*` | 50 / 1000 / 10 | 5.13 |
| 会话 `select_sequential_consistency`、`update_sequential_consistency` | 0 / true | 5.13、5.9 |
| 会话 `mutations_sync` / `alter_sync` / `lightweight_deletes_sync` | 0 / 1 / 2 | 5.7 |

Cloud 部署默认（`alter_sync` 0、`cloud_mode_engine` 2 等）是部署配置，不改 `Settings.cpp`；测试另设一组“云默认”对照。

---

## 8. 盘配置样子

```xml
<storage_configuration><disks>
  <smt_disk>
    <type>s3_with_keeper</type>
    <endpoint>http://s3.example/bucket/data/</endpoint>
    <access_key_id>…</access_key_id>
    <secret_access_key>…</secret_access_key>
    <zookeeper_name>default</zookeeper_name>
    <metadata_cache_enabled>1</metadata_cache_enabled>
    <metadata_background_cleanup>
      <enabled>1</enabled>
      <interval_sec>30</interval_sec>
      <deleted_objects_delay_sec>60</deleted_objects_delay_sec>
      <old_transactions_delay_sec>60</old_transactions_delay_sec>
    </metadata_background_cleanup>
    <data_background_cleanup><enabled>1</enabled></data_background_cleanup>
  </smt_disk>
</disks>
<policies><s3_with_keeper><volumes><main><disk>smt_disk</disk></main></volumes></s3_with_keeper></policies>
</storage_configuration>
<shared_merge_tree><disk>smt_disk</disk></shared_merge_tree>
```

- 配置项名有出处（casa_del_dolor、`DiskObjectStorage.cpp`）；数值是我们挑的。
- 存储策略名用 `s3_with_keeper`：`03100_lwu_13:17-22` 按这个**策略名字符串**选故障点（O1 两份 (c) 回查）。

---

## 9. 删掉什么、留下什么

### 9.1 v1 和第 0 步：删掉的东西

| 东西 | 换成 |
|---|---|
| 全表 `/block_number`、提交里 CAS、从 1 开始 | 每分区 `block_numbers`，从 0 开始 |
| `/parts/<分区>/<名>` 的 `SharedPartEntry` | 虚拟分片记录（3.4） |
| `/manifests`、`SharedPartManifest`、`part_id`、`<zk>/storage` | 盘的 Keeper 文件树、`path_on_disk` |
| `/pins`、丢会话立即停读 | HTTP 确认 + 不活跃 cutoff |
| `last_commit`、本机 `pending` 待定记录 | 官方 `check_session_valid` 栅栏 + 记忆 ID |
| `commitTransaction`、`CHECK_STAT` 副本代 | `tryCommitTransaction` + `additional_requests` |
| 先分配后执行的 `Merge` 条目、1800 秒接管 | 意图 + 方式 A/B + 按副本代接管 |
| `cleanup_leader`、v1 的 `/outdated`、`/condemned` | `OutdatedPartsQuorumThread` + 服务器级 PartsKiller |
| `SharedObjectRemover` | 盘的死对象队列 + `BlobKillerThread` |
| 包着本地元数据的 `MetadataStorageFromKeeper` | 真 Keeper 元数据 |
| `Drop` 删除标记条目 | 删除范围（阻塞分片） |
| `/blocks` 去重 | `deduplication_hashes` 统一散列 |
| 每台直读、全表监听 | 两段式更新 + leader + 单调规则 |
| 自造常量和自创拒绝 | 官方设置；照官方支持 |
| 官方文件里查 `/manifests` 的 `FROM ZKPATH` 检查 | SMT 私有识别（7.1） |
| `SharedMergeTreeHelpers` | 按需重写 |

留下：第 0 步有出处的官方文件补回；非 SMT 桩；测试脚本；v1 的经验（9.2）。

### 9.2 v1 的经验（只当检查清单）

| 经验 | 本文对应 |
|---|---|
| 结果未知时不能删对象 | 4.3、5.3 |
| 清理串行跟不上 | PartsKiller 批量 + 线程池 + 分批读；12.3 量清理净速度 |
| 检查脚本要 `FORMAT TSVRaw` | 测试 |
| S3 把 `NoSuchBucket` 当“不存在” | BlobKiller 用官方判断，不改；规模测试观察 |
| 本机时钟和 Keeper 时间混比 | 时间判断都用 Keeper 的 zxid 顺序或本机单调时钟各自比较，不混比（`mzxid` 不是时间，O1-2） |

### 9.3 线 A、B、C

| 线 | 留下 | 必须改 |
|---|---|---|
| A | KILL 允许取消 ALTER 变更、结构不回退（Q10）；`IN PARTITION` 先换分区 ID 再存；`MutateTask` 产出为空也走它；读时转换按本副本的变更状态；测试用例（PR #118500 四个测试等）。**删掉**旧期望“KILL 改名变更被拒”，增加“ALTER/KILL 后旧分片读时转换”的验证（O1 两份 (c) 回查） | 全表 N、`/updates`、`/incompatible_alter`、`/mutations_cleaned_up`、`/protocol`、`/pins/…/ref-*`、`produce_settings`、`too_large`、弱取消界、补丁栅栏、`ttl_only_drop_parts` 禁令、补丁不互相合并 |
| B | 8 个变体（Q13）；两边 Shared（Q12）；备份照 RMT（Q14）；REPLACE 每副本一次切换、查询看不到半个分区；REPLACE ALL 拒绝；`sync_parts_on_partition_operations` 语义 | `part_id`、复制对象、对象守卫、本机分离登记和对账、`/restore_lock`、`/table_uuid`、`/protocol_version`、`/replacements`、禁硬链接、封表、同盘名、拒 FREEZE/FORGET/非空恢复/投影 |
| C | 并行副本照官方全开；`make_distributed_plan` 归后续线 | `/storage` 存储代、按表前缀生成键、`/gc/*`、写入令牌 |

---

## 10. 两份偏离审查的 (c) 项

### 10.1 openai 审查

| 编号 | 落在 | 状态 |
|---|---|---|
| 简1 `ttl_only_drop_parts` | 5.5 提交规则 | 设计已定 |
| 简2 补丁互相合并 | 5.9 第 7 条 | 设计已定 |
| 简3 不做粒度检查 | 5.12 | 设计已定 |
| 简4 FREEZE | 5.12 | 设计已定 |
| 简5 FORGET、空分区 | 5.12 | 设计已定 |
| 简6 非空恢复 | 5.14 | 设计已定 |
| 简7-9 并行副本 | 5.15 | 设计已定 |
| 简10 投影、补丁的跨表和恢复；硬链接统一 | 4.5、5.9 第 8 条、5.14 | 设计已定 |
| 简11 超限不永久卡死 | 5.5 共通规则 | 合并已定；单片变更超限见 15.2 第 2 问 |
| 简12 运行中不拒绝改设置 | 5.7 | 设计已定 |
| 简13 REPLACE 失败不封表 | 5.4 第二段第 5 条 | 设计已定 |
| 简14 不要求同盘名 | 5.12 | 设计已定 |
| 简15 垃圾清理程序档位 | 程序线 | 未定（用户未定档位） |
| 1 每分区块号从 0 | 5.2 | 设计已定 |
| 2 变更 ID 和块号分开、顺序 | 5.7 | 设计已定 |
| 3 一致读 | 5.13 | 设计已定 |
| 4 提交确认后可见 | 5.3 | 设计已定 |
| 5 SYNC 默认 LIGHTWEIGHT | 5.13 | 设计已定 |
| 6 OPTIMIZE/TRUNCATE/DROP 等待 | 5.7 等待语义表 | 设计已定 |
| 7 ALTER 全覆盖 | 5.7 | 设计已定 |
| 8 `isSMTReadonlySetting` | 5.7、5.1 | 设计已定 |
| 9 变体、分区、备份 | 2.4、5.12、5.14 | 设计已定 |
| 10 轻量快照 | 6.4；备份侧快照线 | 核心已定 |
| 11 RESTART REPLICA | 5.11 | 设计已定 |
| 12 只认默认 Keeper | 5.1 | 设计已定 |
| 13 两张专表 | 7.2 | 列待实现时定 |
| 14 盘元数据在 Keeper | 第 4 节 | 设计已定 |
| 15 引用计数在盘层 | 4.5 | 设计已定 |
| 16 PartsKiller 语义 | 6.3 | 设计已定 |
| 17 leader、提示、协调者 | 5.5、5.10 | 设计已定 |
| 18 记忆 ID | 5.3 | 设计已定 |
| 19 `convertTableEngineForCloud` | 2.4 | 第 0 步分派，第 13 步实现 |
| 20 Replicated 库认 Shared | 2.4 | 设计已定 |
| 21 官方文件里的自创检查 | 7.1 | 设计已定 |
| 22 两个文件路径 | 2.2 | 设计已定 |

### 10.2 agy 审查

| 编号 | 落在 |
|---|---|
| C-S1…C-S6、C-S8 | 同 openai 对应项 |
| C-S7 任意合法 detached 可 ATTACH | 5.12 |
| C-S9 垃圾清理 | 程序线（未定） |
| C-S10 设置 | 5.7、15.1 第 2 条 |
| C-1…C-9 | 5.2、5.13、7.1、5.12、2.4、7.2 |
| C-10 九条 | ① 6.3 ② 7.4（默认看本地） ③ 5.4 ④ 5.5 共通规则（推断） ⑤ 5.5 共通规则 ⑥ 5.3 去重（统一散列，`_for_async_inserts` 只管旧目录） ⑦ 5.11 第 7 条 ⑧ MOVE 不造新设置：用会话 `lock_acquire_timeout` 和 `SharedMergeTreePartitionOperationRetries` 的冲突重试，取消随查询取消 ⑨ 7.1 |
| C-11 | 4.5、5.7、9.3 |
| B-1、B-2、B-3、B-5、B-7、B-8 | 改成官方：第 4 节、5.5/5.10/6.2、5.2、6.4、7.1、2.4 |
| B-10 | 保留（官方也是） |

### 10.3 交给后续线的

| 后续线 | 内容 |
|---|---|
| 快照线 | 轻量快照的备份侧、两张快照系统表、`UNLOCK SNAPSHOT`、挂载恢复、可续传备份 |
| 共享库目录线 | `Shared` 库引擎、Shared Catalog、`ON LOCAL GROUP` |
| 无状态工人线 | `make_distributed_plan` |
| 程序线 | `shared-merge-tree-garbage-cleaner`（崩溃留下的孤儿对象，4.4）、`clear-zookeeper-locks` |
| SharedSet/Join、日志走 SMT | — |

---

## 11. 实施步骤

| 步 | 内容 | 怎么测 |
|---|---|---|
| 0 | 新分支；搬第 0 步有出处的补回和桩；2.4 节的分派（`convertTableEngineForCloud` 只分派） | 编译；官方 stateless 对照组 |
| 1 | `MetadataStorageFromKeeper` 每文件模式：文件树、事务折叠、两种提交入口、`commit()` 未知判定、内联、引用计数协议、死对象队列和租约、缓存；`DataPartStorageOnDiskFull::tryCommitTransaction` | 普通 MergeTree 放在这种盘上跑官方 stateless；两台挂同一盘；**提交后断线**（不只提交前）；硬链接与删除并发；部分删除失败；Wide、Compact、大 multi 的节点数和字节数 |
| 2 | 引擎骨架：建表、登记、激活、`RestartingThread`、只读、块号、写入（记忆 ID、统一去重、结果未知栅栏）、读 | 首块 `all_0_0_0`；`smt_insert_fake_hardware_error` 后已提交的分片被合并或 DROP 再恢复；同步与异步互相去重；部分重复；关闭去重时结果未知 |
| 3 | 虚拟分片两段更新：watch、`Set parts/<p>`、单调规则、原子切换；两张系统表；`VIRTUAL PARTS UPDATE`；`SYNC REPLICA` | 纯 `Set` 变化（接管、KILL）能被发现；停更新后看不到新写入 |
| 4 | 合并方式 A：判定顺序、意图、提交、接管、析构 | 两台抢合并；旧 worker 在被接管后提交失败；TTL 改名的结果；`smt_force_takeover_predicate_true` |
| 5 | outdated → condemned、PartsKiller、BlobKiller、快照锁检查、SnapshotCleaner | 慢查询；停顿超过 cutoff；新副本中途激活；批内部分确认；快照锁和删除并发 |
| 6 | 合并方式 B，设为默认 | 3 台合并分布；杀协调者 |
| 7 | 删除范围和 `ReduceBlockingPartsTask`；分区操作；FORGET；空分区清理；FREEZE | 删除范围生效后迟到的写入被移走；FORGET 后同名旧目录冲突；REPLACE 时查询看不到半个分区；大分区 DROP 分批 |
| 8 | ALTER、变更、KILL、轻量删除、TTL | 先拿号后建条目的顺序冲突；在途写入挡变更完成；线 A 用例改写 |
| 9 | 轻量更新 | `03100_lwu_*`，v1、v2 两种补丁 |
| 10 | 一致读、OPTIMIZE、等待语义表、`RESTART REPLICA`、`WAIT LOADING PARTS` | `03100_lwu_12`、`02524` |
| 11 | leader、元数据提示、对端拉取、会话池 | 6 台以上看 Keeper 读量下降；旧 leader 迟到回复被丢弃 |
| 12 | `blobs.list`、紧凑 outdated 格式 | 两种模式各跑一遍；节点数对比 |
| 13 | 变体、备份恢复、`convertTableEngineForCloud` 实现、并行副本 | 线 B、C 用例改写；官方 stateless 全量 |


**第 2 轮加的回归用例**（O2 证据节，各放进对应步）：
- 第 1 步：普通盘提交成功丢包后，另一笔把文件改名；盘请求碰撞后不重传对象；有锁的父节点删除；删到一半重启；BlobKiller 全部位置失败和部分失败；关机时 `max_count = 0`。
- 第 2 步：原请求在空分区自动清理重建分区、新锁出现之后才迟到；M 跨桶、清桶时并发、查询取消；同步与异步写入同令牌在 TRUNCATE 前后（扩写 `05024_sync_async_insert_cross_deduplication.sql`）。
- 第 3 步：只在已有分区里写入时，非 leader 能及时看到。
- 第 4 步：合并被接管后旧 worker 的回包；热分区持续写入时合并能提交（不活锁）。
- 第 5 步：关闭确认时远端长读；副本两次失活中间短暂上线；两个快照交错锁同一分片。第 5 步的清理测试在第 7、9、11 步后再跑一遍。
- 第 7 步：停范围收尾后用同一令牌再写；DETACH、MOVE 与并发写入（不丢已返回成功的写入）；空分区自动清理重建后旧 `ALTER DELETE`（手动 FORGET 只用于永不复用的分区，不测复用）；等待在途锁超时时命令失败、不写范围。
- 第 9 步：同一原分区两个不同列集的补丁分区；两副本用例：B 暂停虚拟分片更新，A 完成 DETACH X，B 再开始 UPDATE，不能成功发布针对已分离 X 的补丁（O6-2）。
- 第 7 步补：TRUNCATE 时有 N = 0 的空分区，全部锁都被释放（O6-1）。

**第 3 轮加的回归用例**（O3 建议）：停收尾时 DROP PART 与 A+B 合并；MOVE 对撞另一 MOVE 或 REPLACE；现代锁等待与旧版插入锁取消（报 `QUERY_WAS_CANCELLED`）；大上传跨桶；健康会话下旧析构遇到同名新锁；变更条目建好后很快被截断、回包丢失；旧结构写入暂停到转换条目被截断；HTTP 收到比通知旧的 leader 回复；关闭确认时非 leader 不刷新；临时锁丢失后同名重领；普通盘关机时 Keeper 不可用；连接池开着时的会话检查；`03100_lwu_22`、`03100_lwu_51` 作补丁验收（期望是拒绝，不是“带补丁都可搬”）；硬链接计数照本地盘单测（0 → 1）。

---

## 12. 测试计划

### 12.1 `v1_test.sh`（89 项）改编

| 类 | 处理 |
|---|---|
| 建表、写入、合并、并发、重启、抢合并、提交故障、去重、DROP、TRUNCATE、SYNC、最终一致性 | 留场景，改期望（首块 `_0_0_0`、SYNC 默认轻量、官方故障点） |
| 慢查询保护 | 留；机制换成 HTTP 确认 |
| `/pins`、`/manifests`、`last_commit`、待定记录、删除标记回收、按清单核对 | 删；换成“文件树引用的对象都在 S3；S3 多出的对象都在死对象队列里，或能归到已知的崩溃窗口” |
| 拒绝类 | 只留 FETCH、MOVE TO SHARD/DISK、REPLACE ALL |
| 新增 | 第 11 节每步“怎么测”一栏 |

### 12.2 官方 stateless

- `test/stateless/`（3276 个），`SharedEngineReplacer` 换引擎，存储策略名用 `s3_with_keeper`。
- 带 `no-shared-merge-tree` 标签的测试不跑；标签理由里的行为另写等价断言，不算“已通过”（O1 两份 (c) 回查）。
- 失败分三类：我们的错、依赖后续线、官方私有跳过名单（推断）。
- 另跑一组云默认值配置。

### 12.3 Keeper 容量估算和压测条件（O1-9、A1-M8）

**估算**（按默认设置；都是条件估算，不是官方容量；O2-8 指出第二稿混用了不同负载，按统一记号重算）。

记号：i = 每秒插入发布的分片数（不含合并结果）；d = 每秒退出（变 outdated）的分片数；f = 每个分片的文件数；b = 每个退出分片里真正要删的对象数；A = 活跃分片数；T_out = 分片在 outdated 的时间（至少 `old_parts_lifetime` = 480 秒，再加确认）；T_cond = 在 condemned 等 PartsKiller 的时间。

例子：i = 100，d = 100，f = 15，b = 15，A = 3000，T_out = 480 秒，T_cond = 40 秒（假设值，不是平均值，O3 建议）。

| 项 | 稳态节点数 | 例子 |
|---|---|---|
| 盘文件树 | (A + d × (T_out + T_cond)) × (f + 1) | (3000 + 100 × 520) × 16 ≈ **88 万**（第三稿的 81.6 万只算了 480 秒，是下界） |
| 记忆 ID | i × 1800 + 桶尾和清理滞后 | ≈ 18 万 |
| 去重散列 | 按窗口 `replicated_deduplication_window` = 10000 清理（是清理目标，不是硬上限） | ≈ 1 万 |
| 虚拟分片记录 | A + 意图数 + 删除范围数 | ≈ 3000 |
| outdated 批 | d × T_out / 实际平均批大小 | 例：批大小 100 时 ≈ 480 |
| condemned + 锁 | d × T_cond + 锁 | ≈ 4000 |
| 快照滞留 | `snapshot_parts` 数 | 按快照负载另算 |
| 链接记录、refcount | 被硬链接的文件数；被 2 个以上 `blobs.list` 分片共用的对象数 | 变更、跨表命令多时增长 |
| `_transactions` | 普通盘每秒成功提交 q 次、每条记录平均留 D 秒时约 q × D（正常路径确认后立即删，D 很小；删失败时 D 至少是后台年龄下限） | 按普通盘负载另算，不一概称“少”（O4 建议） |
| 其它 | `alter_partition_version`、选举、通知节点 | 少 |
| 死对象队列 | d × b × 实际停留秒数（第 8 节示例 `deleted_objects_delay_sec` = 60，不是官方默认）个**对象**，节点数按批 | 100 × 15 × 60 = **9 万个对象**，接近写入背压阈值 10 万（MTS:990-1015）；b = 20 时 12 万，超过 |

所以第二稿“记忆 ID 最大”撤回：默认保留时间下，outdated 和 condemned 分片的文件树最大。负载不同要另算。

- 默认 `min_*_for_full_part_storage` 都是 0，即默认不用 Packed（MTS:229-237；`MergeTreeData.cpp:6509-6532`）。Cloud 部署值不知道。
- f：Compact 约 10，Wide 约 2 × 列数 + 6。宽表（500 列）一个分片约 1000 个节点。

**每次操作的子请求**（O2-8、A2-S6）：
- 写入（1 个散列）：拿锁 1 个请求；建桶 `createIfNotExists` 和读桶 stat（每桶一次）；发布 multi ≈ 1 个目录 + f 个文件 + 1 个分片记录 + 2 个通知 `Set` + 1 个 `metadata` 检查 + 1 个删锁 + 1 个桶检查 + 1 个记忆 + 1 个散列 + 1 个会话检查 ≈ **f + 10**。散列预查、读锁 stat、链接记录、锁清理、证明清理另计（O4 建议）。
- 合并 k 个来源、结果 g 个文件（按第 4 步实现更正，见 `2026-12-16-step4-merge-a-report.md` 第八、九节，两家外审认可）：
  - 意图 = 1 建意图 + k 锁来源 + 1 分区实例检查（`CheckStat(parts/<p>, czxid)`）+ 2 通知 + 1 会话检查 = **k + 5**。
  - 提交 = (g + 1)（结果目录和文件）+ 2k（每个来源先 `CheckStat` 核 czxid、再 `Remove`）+ 1（核意图 czxid）+ 1（删意图）+ 1（写 outdated 批）+ 1（结果记录）+ 2（通知）+ 1（`metadata` 检查）+ 1（会话检查）= **g + 2k + 9**。每个来源多一个 `CheckStat` 的理由：`block_numbers/<p>` 和 `parts/<p>` 是两个独立实例，块号归零后，同一个 `parts/<p>` 实例里可能重建同名、同版本的分片，`Remove` 只能带版本，核不了 czxid。
  - 来源文件在 PartsKiller 删，另计。
  - **单个 multi 上限下最多能合并多少个来源**（条件估算，不是官方数）：上限按字节算（`ZooKeeperImpl.h:246-252`；ClickHouse Keeper 默认 0 = 只受协议硬上限约 2 GiB 约束，ZooKeeper 常见 1 MiB）。按每个文件子请求约 300 字节、每个来源相关子请求约 150 字节、其余固定项约 150 字节估，在 1 MiB 上限下：提交约 300 (g + 1) + 300k + 1350 字节，意图约 190k + 800 字节，提交先到上限。Compact（g ≈ 15）最多约 3470 个来源；500 列宽表（g ≈ 1006）最多约 2480 个来源。按旧算式（每个来源 1 个子请求）分别约 6900 和 5000，新算式大约减半。默认 `max_parts_to_merge_at_once` = 100，远小于这两个数，所以正常合并不会碰到上限；只有调大这个设置或 `OPTIMIZE FINAL` 合并整个大分区时才要按上面的数缩小范围。
- 删除范围收尾、PartsKiller、BlobKiller 按批计，每批大小受单个 multi 上限约束。

**读**：每个读 Keeper 的 leader 每轮读 P 个分区的 stat + 变化分区的全部记录 H。热点分区 3 万条、每秒 10 轮、6 个 leader：约 180 万条记录/秒（不是往返次数）。持续写入的同一个热点分区一直在变，“只读变化分区”优化不了它（O2-8）。Keeper 普通列表没有分页游标（`ZooKeeper.h:354-369, 466-468`）；`LIST_WITH_STAT_AND_DATA`（`IKeeper.h:569-613`）能一次带回数据。热点分区要靠：批量读带数据、leader 数受设置限制、协调者 10 秒一次。这是需要压测确认的风险，不是已解决。

**压测条件**：
- Keeper：**3 节点**集群（单节点测不出新会话读旧值）。另跑一组“断开一个 Keeper 节点”。
- 服务：2 台（对比 v1）、3 台（方式 B）、6 台以上（leader）。
- 场景：多表；多冷分区；单热点分区（持续写入，看整分区读前后 stat 能否一致）；宽表（500 列）；大分区 DROP（1 万个分片）；旧记录积压（停 PartsKiller 再开）；持续写入 100、1000 个分片/秒；`old_parts_lifetime` 默认 480 秒和调小两组。
- 记录：各子树节点数和字节数（稳态、峰值、回落）；子请求数、请求数、传输字节、watch 通知数；重试次数（分开会话检查失败、版本冲突）；写入 p50/p99；另一台可见延迟；清理净速度；死对象队列长度；最后核对对象引用一致。

---

## 13. 借用 SRMT 的点

**没有借用。** 考虑过、没借的：

| SRMT 做法 | 不借的理由 | 官方痕迹 |
|---|---|---|
| 全表一个 `block_number` | 和官方冲突 | 每分区 `block_numbers` |
| `last_commit` 判结果 | 官方有记忆 ID | MTS:1613 |
| 先分配后执行的合并条目 | 官方有意图和协调者 | `MergeMutateIntention`、`CoordinatedMerges*` |
| 每副本自己执行变更 | 官方一处执行 | `04146` 标签 |
| 删除标记条目 | 官方是删除范围（阻塞分片） | MTS:1226-1231 |
| `CHECK_STAT` 副本代挡提交 | 官方用 `is_active`、副本集合版本 | `smt_detach_part_replica_set_change_before_commit` |
| `mutation_pointer` | 官方是 `mutations_pointer` | `os/web/60:180-187` |

需要的通用做法都从 RMT 26.8 公开代码拿（1.2 节），不从 SRMT 拿。测试场景可以参考 SRMT PR 的并发、断线用例，改写到新协议。

---

## 14. 还不知道、本文推断的点

| # | 点 | 本文的选择 | 依据 |
|---|---|---|---|
| 1 | 虚拟分片记录的节点名和格式 | `parts/<分区>/<名>`，三类记录（3.4） | RFC 原则【旁证】；按分区 stat 缓存【符号】 |
| 2 | 意图怎么锁来源、怎么防旧 worker | 来源带版本 `Set locked_by = U`；提交、析构、接管核对锁后版本和 czxid；结果记录带尝试 ID T | `os/web/21:325`【旁证】 |
| 3 | 记忆 ID 位置、分桶 | `memo_ids/<60 秒桶>/<ID>` | 设置说明 |
| 4 | 结果未知的判定 | 栅栏用官方 `check_session_valid`（这部分【官方】）；之后读记忆 ID（组合【推断】） | `ZooKeeper.h:622-636`；`unconditional_retry` 注释 |
| 5 | `commit()` 结果未知 | 提交 multi 里建 `_transactions/<ServerUUID>/<盘名编码>/<事务 ID>`；本盘实例的未决集合保护；栅栏后读，确定不在即未提交 | 无痕迹；三家一致（4.3） |
| 6 | 普通文件的硬链接 | 链接记录 `_blob_manager/links/<ID>`，语义照本地盘单测（4.5） | `gtest_metadata_local_disk.cpp:92-132` |
| 7 | 死对象队列位置、租约 | `_blob_manager/dead/<n>` + 临时 `lock` | `BlobKillerThreadLockedBlobs` |
| 8 | `old_transactions_delay_sec` 的含义 | `_transactions` 后台兜底清理的年龄下限的一部分（只作调度，不参与判定） | casa 取值 0～60；三家一致 |
| 9 | outdated、condemned 路径和紧凑格式 | `outdated_parts/<批>`、`condemned_parts/<名>/lock` | 事件名 |
| 10 | HTTP 确认的接口和报文 | 6.2 | 事件名 |
| 11 | 删除范围的 Keeper 表示和收尾条件 | 假分片名记录；无 ≤ N 的提交中锁、无被覆盖记录时删 | MTS:1226-1231 |
| 12 | 删除范围生效时范围内意图怎么办 | 收尾删意图，之后提交失败；收尾前提交的结果被收尾移走 | 【推断】 |
| 13 | REPLACE、MOVE 的事务分工 | 5.12 | `os/web/61:242`（IIRC）【旁证】 |
| 14 | DETACH 的 `detached/` 位置 | 共享树，硬链接过去 | `03822` 标签 |
| 15 | leader 选举、回复格式 | 5.10 | 设置名 |
| 16 | 三种拉取挑选的条件 | 5.4 | 事件名 |
| 17 | 协调者 RPC、协调者死后 | worker 拉取式；以 Keeper 意图为准 | 设置、指标 |
| 18 | `enable_coordinated_merges` = true 时 worker 不自己选 | 是 | 【推断】 |
| 19 | 停分配时不接管 | 是 | 【推断】 |
| 20 | STRICT、PULL 的确切含义 | 照 RMT 同名语义 | 只证明能用 |
| 21 | 等待语义里“副本可见”怎么判断 | 纯结构 ALTER watch `metadata_version`；其余共用一个节点间 HTTP 等待接口（先证全局完成，再并发一次等待） | 用户 2026-12-16 定；接口【推断】 |
| 22 | 变更条目序列化 | 参照 `ReplicatedMergeTreeMutationEntry` + `is_killed` | 系统表有 `is_killed` 列 |
| 23 | `flags` 内容 | 不知道，不用 | 只有刷新周期 |
| 24 | 四张系统表的列 | 7.2 | 文档页 404 |
| 25 | `blobs.list` 外层编码 | 4.7 | 内层复用标准记录 |
| 26 | `deleted_objects_delay_sec` | 进队后至少等这么久，只作调度，不作读保护 | 配置名 |
| 27 | `enable_outdated_parts_check` = 0 | 未确认的不推进，已确认的照常删 | 三家一致；上游说明【旁证】、BuzzHouse |
| 28 | 去重散列由谁清 | outdated 组第一副本 | RMT 由 leader 清 |
| 29 | 一次 multi 的大小上限 | 按客户端和服务端配置取小（`ZooKeeperImpl.h:246-252`），默认都不限 | 【官方】 |
| 30 | 表级通知节点 | `<表>/virtual_parts`，无版本 `Set` | master 的 `bumpVirtualPartsForStorages`【旁证】 |
| 31 | 分区实例 | 从现有 stat 推导：变更节点 czxid、散列节点 czxid 与 `block_numbers/<p>` czxid 比较；手动 FORGET 照文档不承诺复用 | 三家一致 |
| 32 | 建变更条目的结果未知 | 条目里带操作 ID，恢复时按 ID 查 | 【推断】 |
| 33 | 连接池和会话检查 | 带会话检查的提交只用主会话；池连接只读 | 【推断】（A3-M2） |

---

## 15. 用户决定和还要定的事

### 15.1 已定（用户 2026-12-16 按推荐定）

1. 盘元数据先做每文件节点模式，`blobs.list` 放第 12 步。
2. `ALTER … MODIFY SETTING` 照 RMT 存本地建表语句，多副本靠 Replicated 库 DDL；`MODIFY COMMENT` 不算表设置，按表元数据走 `metadata`；以后由 Shared Catalog 接。
3. v1 的表不迁移；新引擎遇到旧布局（有 `/manifests` 或没有 `path_on_disk`）拒绝加载，不删旧数据。
4. `SYSTEM DROP REPLICA … FROM ZKPATH`：在 SMT 私有代码里做，官方文件只放分派；识别和删除按第 7.1 节（不只看 `path_on_disk`）。

### 15.2 第二稿的两个“无痕迹”问题：找到了痕迹，按痕迹定

依据：`review-agy-core-noevidence-1.md`、`review-openai-core-noevidence-1.md`，三家结论一致。

**第 1 条：副本丢会话超过 cutoff 以后，本机的查询**（第 5.11 节第 3、9 条）
- 普通 SELECT 继续接受，用本地分片。痕迹：RMT 的 `read()` 不查 `is_readonly`（R:6252-6375、6451-6486）；官方说只读模式“will reject writes”（`os/web/26:67`）；cutoff 设置说明只讲后台清理（MTS:1685-1691）；官方允许读到旧数据（`os/web/04:134`）。
- `select_sequential_consistency = 1` 报错（要访问 Keeper）。
- 读到已被删的对象：透传官方盘和 S3 的错误（`S3_ERROR`、`FILE_DOESNT_EXIST`，`ReadBufferFromS3.cpp:375-380, 656-667` 是缺对象的直接依据，`:61, 146` 是错误码），不另造错误码。**这不是可重试错误**：官方 `S3Common.cpp:26-39` 把 `NO_SUCH_KEY` 列为不可重试。错误信息提示到健康副本上整条重查。第二稿推荐里“可重试错误”的说法撤回。
- 只读或重连未完成第一次完整更新时，这类错误不触发 `SharedMergeTreePartCheckThread`（不报 “it is lost forever”）。
- 语义说明如实写：cutoff 只规定后台清理什么时候不再等失活副本，**不保证**本地旧查询一直受保护。不承诺“超过 cutoff 后旧读一定成功”（O2 建议节）：旧读可能失败，但不会读到错数据；旧读只用已持有的分片视图，不混用重连后的元数据；备份不能把不完整内容报成功。

**第 2 条：单个变更结果的元数据超过 Keeper 单次请求上限**
- 超限时客户端只拒绝这一个请求，返回 `ZBADARGUMENTS`，会话不断（`ZooKeeperImpl.cpp:876-882, 980-998, 1730-1735`）。默认客户端、服务端上限都是 0（不限），服务端的可热加载（`CoordinationSettings.cpp:57`、`ZooKeeperArgs.h:52`）。
- 照 RMT：失败写进 `system.mutations` 的 `latest_fail_reason`、`latest_fail_error_code_name`、`latest_fail_time`（`StorageSystemMutations.cpp:113-115`）；来源不动、可读；释放这次的意图；按 `max_postpone_time_for_failed_mutations_ms`（默认 5 分钟）退避（`ReplicatedMergeMutateTaskBase.cpp:130-145`、MTS:1754-1756）；可以 `KILL MUTATION`。
- 错误信息同时提示两条官方路子：调大 Keeper 的 `max_request_size`；或打开 `shared_merge_tree_use_blobs_list_for_parts`（第 12 步后）。`blobs.list` 只减节点数，不保证单次请求的字节不超限，所以调大 `max_request_size` 一定要写在提示里。
- 退避是后台指数退避，上限默认 5 分钟。
- 不拆 multi，不写永久失败状态。
- `ZBADARGUMENTS` 不一律当超限：先按实际序列化大小判断，是超限才给上面的提示（O2 建议节）。
- 本次对象：只有**已证实客户端本地拒绝**（`ZooKeeperImpl.cpp:980-998, 1730-1735` 返回 `ZBADARGUMENTS`）且之前没有结果未知的尝试时，才算明确失败，`undoTransaction()` 删掉。服务端热改上限后客户端只看到断线（`KeeperTCPHandler.cpp:808-824`）是另一条路径，按结果未知处理（O5 建议）。

### 15.3 第三稿 15.3 三处的结论

1. **普通 `commit()` 结果未知的证据、清理和关机**：**用户 2026-12-16 定**（办法 B；依据：官方 `DiskObjectStorageTransaction.cpp` 没有 CLOUD 块，私有实现只能在元数据事务里做；`tests/integration/test_scheduler_io/test.py:245`），三家也一致（O5、A5 同意）。方案见第 4.3 节：只有归属进程清；确认后立即尽力清、失败只记日志；判定不靠时间，靠“未决集合里的证据从没被允许清”；后台兜底清理的年龄下限只是调度条件；关机沿用服务器现有策略、不报成功、不抛给会 `undo` 的 `catch`，未覆盖的后台路径可能等到 Keeper 恢复。
2. **等待语义里的“副本可见”**：**用户 2026-12-16 定**（第 5.7 节）。纯结构 ALTER watch `metadata_version`；其余 `= 2/3` 共用一个远端等待接口（节点间 HTTP，【推断】）：先在共享状态证明全局完成，再按目标副本并发一次等待请求；不用 `mutations_pointer`；跨表三命令不等远端。
3. **分区实例**：**用户 2026-12-16 定**（第 5.12 节）。用 `block_numbers/<p>` 的 czxid 区分新旧实例（这个做法本身【推断】），不另存代号；手动 FORGET 照官方文档“永不复用”；自动空分区清理另防旧变更。官方痕迹：`MergeTreeSettings.cpp:2275-2280`（`shared_merge_tree_enable_automatic_empty_partitions_cleanup` 默认 true、`shared_merge_tree_empty_partition_lifetime` = 86400）；`os/web/67-github-design-history-and-statements.md:128`（“Delete old empty partitions from ZK in background thread. Partitions will be recreated implicitly on next INSERT”），说明分区节点会被删掉后重建，需要区分新旧实例。

## 16. 第 1 轮审查处理

来源：O1 = `review-openai-core-1.md`，A1 = `review-agy-core-1.md`。“改在”指本稿的节号。

| 来源 | 要点 | 核实 | 结论 | 改在 |
|---|---|---|---|---|
| O1-1 | 发布 multi 之外还有拿号、上传等步；`may_retry` 和 `need_rollback_blobs` 要分开 | D:688-760、`DiskCommitTransactionOptions.h` | 成立 | 0、4.2 |
| O1-1 | Packed 在结果未知后 `reader` 为空，不能直接加入，也不能 `undo` | `DataPartStorageOnDiskPacked.cpp:569-613` | 成立 | 5.3 结果未知第 3 步 |
| O1-1 | 普通 `commit()` 异常一律 `undo()` 删对象 | D:665-678、765-781 | 成立 | 4.2、4.3 |
| O1-2、A1-M1 | 进行中事务记录和 D 的重试/`undo` 对不上；60 秒清理会误删；`old_transactions_delay_sec` 可为 0 | D:705、739、765；casa `:678-683` | 成立。撤回 4.4 的记录方案；崩溃孤儿交程序线 | 3.2、4.4 |
| O1-2、A1-M2 | 硬链接 1→2 与删除 1→0 的竞态 | 推演 | 成立 | 4.5 |
| O1-2 | `mzxid` 不是时间 | `KeeperStorageImpl.cpp:916-930` | 成立 | 9.2 |
| O1-2、A1-M8④ | BlobKiller 多机抢锁、部分失败、关机 `max_count = 0`；`takeReplicationRecords` | `BlobKillerThread.cpp:90-151, 190`；`MetadataStorageFromMemory.cpp:190-237` | 成立 | 4.6、4.7 |
| O1-3、A1-M6① | 记忆 ID 要整次写入不变；1800 秒外判不出就返回未知；查到已提交要按共享树重新装载、不能复活被覆盖的分片 | MTS:1613 | 成立 | 5.3 |
| O1-3 | FORGET 后同名锁是新实例，按版本删会误删 | 推演 | 成立。删锁核对 czxid | 5.3 第 2 步 |
| O1-3、A1-M6③ | 合并提交、接管、析构要核对同一意图；结果名可能不同 | 推演 | 成立 | 5.5 |
| A1-M6② | 换块号重试时链式改名要折叠 | `DataPartStorageOnDiskBase.cpp:720-765` | 成立 | 4.1 事务折叠 |
| A1-M6④ | 原副本快速重启后意图永远不能接管 | 推演 | 成立。按 `is_active` 的 czxid 判断换代 | 5.5 接管 |
| O1-4 | 26.8 已统一去重，目录 `deduplication_hashes` | MTS:1262-1291；R:457、1122-1127；`InsertDeduplication.cpp` | 成立 | 3.1、5.3 |
| O1-5① | 新分区要同 multi `Set block_numbers` | R:7697-7710；`EphemeralLockInZooKeeper.cpp:182-199` | 成立 | 5.2 |
| O1-5② | 变更顺序要按 `mutations` 版本 | R:8558-8583 | 成立 | 5.7 |
| O1-5③ | 合并判定的读取顺序 | `DistributedMergePredicate.h:26-75` 注释 | 成立 | 5.5 |
| O1-5④ | 在途写入挡变更完成；`mutations_pointer` ≠ 执行 | 推演；`ReplicatedMergeTreeQueue.cpp:2338-2362` | 成立 | 5.7 完成条件 |
| O1-5⑤、A1-S2 | 等待语义要按命令分 0-3 | `Settings.cpp:1002-1016` | 成立 | 5.7 等待语义表 |
| O1-6 | 补丁默认 v2；轻量更新照 R:8764-8800；`update_sequential_consistency` 默认 true；`data_versions_by_partition` | MTS:924；R:8764-8800；`03100_lwu_12/13` | 成立 | 5.9 |
| O1-6 | `lightweight_updates` 父节点和三种锁模式 | `PatchPartsLock.cpp:55-369` | 成立 | 3.1、5.9 |
| O1-7、A1-M4 | 阻塞分片 = 删除、替换范围 | MTS:1226-1231；`SettingsChangesHistory.cpp:1684`；`ProfileEvents.cpp:1404` | 成立。按痕迹重写 | 3.4、5.6 |
| O1-7、A1-M4 | DROP 和迟到提交的切点 | 推演 | 成立。删除范围覆盖迟到分片，收尾条件写明 | 5.6 |
| O1-7 | DETACH 移动目录会破坏远端慢读 | 推演 | 成立。改成硬链接 | 5.12 |
| O1-7 | FORGET 不等 PartsKiller；同名复用；旧变更 | `02995:22-45`；R:8458 | 成立。照 RMT；同名冲突换号 | 5.12 |
| O1-8、A1-M5 | 子节点 `Set` 不触发父节点列表 watch；父 stat 不含子 `mzxid` | `KeeperStorageImpl.cpp:880-886, 916-930`、`KeeperStorage.cpp:151-163` | 成立。核实结果：26.8 Keeper 里子 `Set` **会**加父 `cversion`（A1-M5 说不会，这点不成立），但不触发列表 watch（两家一致）。改为同 multi `Set parts/<p>` | 3.4、5.4 |
| O1-8、A1-M3 | 确认要包括“仍在活跃集合”、问自己、核对 `replicas` 版本、失活起点、批内部分确认 | 推演；`02995:23` | 成立 | 6.2 |
| O1-8 | 超过 cutoff 后的长读 | MTS:1685-1691 只说后台 | 成立，但官方无痕迹 → 15.2 第 1 问 | 5.11、15.2 |
| O1-8 | 快照锁检查和删除要同 multi；SnapshotCleaner 不绕过确认 | `os/web/19` | 成立 | 6.3、6.4 |
| O1-8、A1-S1 | condemned 锁持久 `Set` 不独占、崩溃不可接管 | 推演 | 成立。改临时 `lock` 子节点 | 3.1、6.3 |
| A1-M7 | `max_replicas_for_parts_deletion` 属于 killer | MTS:1600-1603 原文 | 成立 | 6.3、7.4 |
| A1-M8① | 记忆 ID 平铺太大 | 推演 | 成立。60 秒分桶 | 3.1、5.3 |
| A1-M8② | 大分区 DROP 一个 multi 放不下；去重清理 | 推演 | 成立。删除范围 + 分批收尾 | 5.6 |
| A1-M8③ | 快照锁住的分片饿死 PartsKiller；双删 | 推演 | 成立。移进 `snapshot_parts` 交给 SnapshotCleaner | 6.3、6.4 |
| O1-9 | Keeper 容量估算和压测条件 | MTS:990-1015、229-237；`ServerSettings.cpp:1371-1373` | 成立 | 12.3 |
| O1-10 | 第三方日志、RFC 降为旁证；`rewritePartitionScopeToIds` 不在 26.8 | `git grep` 无结果 | 成立 | 1.1、5.7 |
| O1-10 | 故障点 42 个 | `FailPoint.cpp` | 成立 | 1.1、7.3 |
| O1-10 | 坏分片设置是“拒绝自动 DETACH” | MTS:1419-1424 | 成立 | 5.11 |
| O1-10 | `replica_set_max_lifetime_seconds = 0` 特例 | MTS:1680-1684 | 成立 | 5.11 |
| O1-10 | `max_merge_request_size` 是向 MergerMutator 要的数；协调 13 项；`water_filling` | MTS:2142-2189 | 成立 | 5.5 |
| O1-10 | `cloud_mode_engine` 0-4 | `Settings.cpp:6547-6559` | 成立 | 2.4 |
| O1-10 | 启动预热按设置，不默认 | MTS:2317-2325 | 成立 | 5.1 |
| O1-10 | 粒度比较、只读设置判断会再拦一次 | `ReplicatedMergeTreeTableMetadata.h:99-118`；`MergeTreeData.cpp:6257, 6298` | 成立 | 5.1、5.7 |
| O1-10 | `02962` 只有跳过标签，不能推出拒绝 `FROM` | — | 成立。照 RMT 实现 | 5.13 |
| O1 建议 14 | 接管不加自造定时 | — | 成立 | 5.5 |
| O1 两份 (c) 回查 | `convertTableEngineForCloud` 分两步；故障点按策略名选；标签测试不算通过；线 A 旧期望 | `03100_lwu_13:17-22` | 成立 | 2.4、8、12.2、9.3 |
| O1 第 15 节第 4 问 | 不能只认 `path_on_disk` | — | 成立 | 7.1 |
| A1-S3 | 失败信息别写进变更条目 | 推演 | 成立 | 5.7 |
| A1-S4 | 元数据提示按分片要；Packed 整包克隆；投影 ALTER；`system.replicas` 云列开源没有 | `ProfileEvents`；`DataPartStorageOnDiskPacked.cpp:509-511` | 成立 | 5.4、5.12、5.7、7.2 |
| A1-S5 | 非 leader 不挂每分区 watch；宽表删除分批 | 推演 | 成立 | 5.4、6.3 |
| A1-S6 | `shadow/` 在共享树里 | — | 成立。照基类 | 5.12 |
| O1-8 | `enable_outdated_parts_check = 0` 不推进 | 设置说明只有 “Enable outdated parts check” | **不改**：按字面理解为不做 HTTP 检查，仍按副本状态判断；两家无更强痕迹 | 6.2 第 6 条 |
| O1-9 | “OPTIMIZE FINAL 报错”不能说成官方语义 | — | 成立，已注明是我们的处理 | 5.5 |
| O1-7 | `web/04:64` 不证明独立持久墓碑 | — | 成立。删除范围的依据改用 MTS:1226-1231 | 5.6 |

不改的：
- O1-8 中“关闭确认就不推进”：见上表倒数第 3 行。
- A1-M1 方案 1（会话绑定的事务记录）：仍要逐写 Keeper 写入，并且和 D 的重建、`undo` 对不上，官方痕迹也指向独立清理程序。取方案 2。

---

## 17. 第 2 轮审查处理

来源：A2 = `review-agy-core-2.md`，O2 = `review-openai-core-2.md`；无痕迹检索 = `review-agy-core-noevidence-1.md`、`review-openai-core-noevidence-1.md`。“改在”指本稿节号。

| 来源 | 要点 | 核实 | 结论 | 改在 |
|---|---|---|---|---|
| A2-N1 | 合并提交带版本 `Set parts/<p>`，热分区活锁，且 D 对用户错误 `undo()` 删合并对象 | D:736-754；推演 | 成立。通知用 `Set` 一律版本 -1；删除范围的正确性改靠收尾删意图 | 3.4、5.5、5.6 |
| A2-N2、O2-4 | MOVE、DETACH 盲写 `[0,N]` 会吞掉并发写入 | R:9761、10282 调 `clearLockedBlockNumbersInPartition`（R:9033） | 成立。所有范围先取消范围内在途锁；MOVE、DETACH 再核对每条来源记录版本 | 5.6、5.12 |
| A2-N3、O2-7 | 带临时 `lock` 子节点的父节点直接 `Remove` 会 `ZNOTEMPTY` | `KeeperStorageImpl.cpp:626` | 成立。统一规则：同一 multi `CheckStat(lock)` + 删 lock + 删父 | 3.1、4.6、6.3、6.4 |
| A2-N4①、O2-1 | 没有“查旧会话是否还在”的接口；官方有 `check_session_valid` | `ZooKeeper.h:437-444, 622-636`；`ZooKeeper.cpp:1546-1565`；`ReplicatedMergeTreeSink.cpp:1021-1107` | 成立。所有提交 multi 带会话检查；区分同会话顺序和换会话 | 1.2、4.3、5.3 |
| O2-1 | 第二稿“删旧块号锁”栅栏：原发布按路径删锁，FORGET 后可能删到新锁 | `EphemeralLockInZooKeeper.cpp:126-153, 244-257` | 成立。撤回删锁栅栏；成功后 `assumeUnlocked()` | 5.3 |
| O2-1 | 记忆 ID 要绑定每个可独立发布的 multi；分桶固定；保留期从第一次未知算；清桶条件 | MTS:1613 | 成立 | 5.3 |
| A2-N4②、O2-2 | 读回第一个文件不能证明提交（可能内联、空、被改名） | 推演；`ZooKeeper.h:176-184` | 成立。改用提交 multi 里建的 `_transactions/<事务 ID>`；清理与关机的取舍列入三家讨论 | 3.2、4.3、15.3 |
| A2-N4③ | Keeper 宕机时无限重试卡死关机 | — | 成立。关机时退出方式列入三家讨论（第 15.3 节第 1 件），本稿写了当前做法和代价 | 4.3 |
| O2-2 | `may_retry` 不阻止 `undo()` | `DiskCommitTransactionOptions.h:68-105`；D:695-754 | 成立。复用对象的提交一律 `need_rollback_blobs = false`，证明终局未提交才显式 `undoTransaction()` | 4.2、5.3、5.5 |
| O2-2 | `"<in disk transaction>"` 不能断定是同名碰撞 | `DiskCommitTransactionOptions.h:35-41` | 成立。按 `responses` 定位子请求 | 4.2、5.3 |
| O2-2 | 事务接口没有读操作，“叠加视图读”无依据 | `IMetadataStorage.h:30-40`；D:112-119 | 成立。撤回，只在回放时折叠 | 4.1 |
| O2-3 | 合并结果未知：意图不在也不证明自己提交；锁后版本；接管和析构本身结果未知 | 推演 | 成立。结果记录带尝试 ID T；判不出不删对象；同步 OPTIMIZE 报未知 | 5.5 |
| O2-3 | 0 行结果要产出真实空分片 | `MutateTask.cpp:3591-3593, 3630-3640, 4254-4274` | 成立 | 5.5 |
| O2-4 | DROP 后旧去重散列挡住重插 | R:9105-9111、10215、10284 | 成立。写范围前同步清散列；判重忽略被覆盖和旧实例的散列 | 5.3、5.6 |
| O2-4 | 收尾顺序：先看锁、再看分区，再带版本删范围；范围互相覆盖、跨界意图 | 推演 | 成立 | 5.6 |
| O2-4 | FORGET 后旧范围、旧变更作用到新数据 | `MergeTreeData.cpp:8423-8429`；R:8458 | 成立。撤回“照 RMT 套旧变更”；改为分区实例（czxid），列入三家讨论 | 5.12、15.3 |
| O2-4 | DROP PART 要核对目标还在；DETACH 硬链接和范围要同笔；ATTACH 要原子消费 | `02443` | 成立 | 5.6、5.12 |
| O2-4 | 一个原分区对应多个补丁分区；MOVE/REPLACE 的补丁处理；基片和补丁同次切换 | `PatchPartsUtils.cpp:156-170` | 成立 | 5.4、5.9 |
| O2-5 | 非 leader 收不到已有分区里的新分片 | `KeeperStorage.cpp:151-163` | 成立。加表级通知节点 `virtual_parts`（旁证：master 的 `bumpVirtualPartsForStorages`） | 3.1、3.4、5.4 |
| O2-5 | 判定第 3 步不能用比锁更早的 leader 缓存；版本不同不等于更新 | 推演 | 成立 | 3.4、5.5 |
| O2-5 | 结构版本和块号：照 RMT 按分片自己的元数据版本转换；有旧版本分片时不截断 ALTER 条目 | `ReplicatedMergeTreeQueue.cpp:2338-2366` | 成立 | 5.7 |
| O2-5 | 等待语义：非纯元数据 MODIFY 看 `alter_sync`；轻量删除看 `lightweight_deletes_sync`；等的是本地可查询集合 | `os/web/04:148` | 成立 | 5.7 |
| O2-5 | KILL 后怎么结束；建条目结果未知不能再建一条 | `StorageSystemMutations.cpp:100-112` | 成立。加 `mutation_ops/<操作 ID>` | 3.1、5.7 |
| O2-6 | 失活两次中间上线；新激活未完成更新；请求带足够信息；批 zxid 取返回值 | 推演 | 成立。按 `host` 的 `mzxid` 区分失活 | 6.2 |
| O2-6 | 例子时间和 `old_parts_lifetime` = 480 秒冲突 | MTS:583 | 成立 | 6.5 |
| O2-7 | 分批删每批都核对实例和锁；建快照锁要核对具体记录 | 推演 | 成立 | 6.3、6.4 |
| O2-7 | refcount 表 n ≥ 2 漏 `Remove(F)`；2 → 0 净变化；`getHardlinkCount` | `IMetadataStorage.h:247`；`DiskObjectStorage.cpp:405-408` | 成立 | 3.2、4.5 |
| O2-7、A1 第 2 稿处理 | BlobKiller 关机 `max_count = 0` 是“不限”；只交全部位置成功的对象；剩余项可再领 | `InMemoryRemovalQueue.h:17`；`BlobKillerThread.cpp:212-233, 319-327` | 成立。A2 曾主张“关机返回空”，按源码不采纳 | 4.6 |
| O2-8、A2-S6 | 容量估算混用负载；盘树约 81.6 万；死队列 9 万；子请求数 | MTS:583、990-1015 | 成立。重算 | 0、12.3 |
| O2 证据节 | `FROM ZKPATH` 分三路；`optimize_skip_merged_partitions`；坏分片 `_bytes`；不推出“坏片报错其它照常” | `InterpreterSystemQuery.cpp:1718-1776`；R:6607；MTS:1419-1424 | 成立 | 7.1、5.5、5.11 |
| O2 证据节 | 回归用例清单 | — | 成立 | 11 |
| A2-S1 | SnapshotCleaner 多机互斥 | — | 成立 | 3.1、6.4 |
| A2-S2 | 分批删幂等 | — | 成立 | 6.3 |
| A2-S3 | 记忆 ID 直接带分桶名读 | — | 成立 | 5.3 |
| A2-S4 | DETACH 分步时的崩溃清理 | — | 成立 | 5.12 |
| A2-S5 | 关闭确认只用于排障，文档写明 | — | 成立 | 6.2 |
| 无痕迹检索 Q1 | 失联超 cutoff 继续接受普通 SELECT；`select_sequential_consistency = 1` 报错；读到已删对象透传 `S3_ERROR`/`FILE_DOESNT_EXIST`，**不可重试**（`S3Common.cpp:26-39`）；只读或重连未完成不触发 lost forever；cutoff 不保证旧读 | R:6252-6375；`os/web/26:67`；MTS:1685-1691；`ReadBufferFromS3.cpp:61, 146` | 三家一致，按痕迹定，不再问用户 | 5.11、15.2 |
| 无痕迹检索 Q2 | 超限返回 `ZBADARGUMENTS`、会话不断；记失败、指数退避（上限 5 分钟）；提示调大 `max_request_size` 和 `blobs.list` | `ZooKeeperImpl.cpp:876-882, 980-998, 1730-1735`；`ReplicatedMergeMutateTaskBase.cpp:130-145`；MTS:1754-1756 | 三家一致，按痕迹定 | 5.5、15.2 |

不改的：

| 来源 | 要点 | 不改的理由 |
|---|---|---|
| O2-6 | `enable_outdated_parts_check = 0` 时不应推进未确认的记录 | 两家冲突，按痕迹定：设置说明只有 “Enable outdated parts check”，字面意思是开关这道检查本身。A2 同意字面读法。关掉后仍按副本状态和本机判断，并在文档写明只用于排障和测试（6.2 第 6 条） |
| A2-N2 改法二 | DETACH、MOVE 改成只删确切搬走的来源记录、不写范围 | 官方 RMT 写范围并先取消在途锁（R:9761、10282），照官方 |
| A2-N4① 备选 | 在盘下维护每会话临时节点探测旧会话 | 官方已有 `check_session_valid`，不另造 |


---

## 18. 第 3 轮审查处理

来源：A3 = `review-agy-core-3.md`，O3 = `review-openai-core-3.md`。“改在”指本稿节号。

| 来源 | 要点 | 核实 | 结论 | 改在 |
|---|---|---|---|---|
| A3-M1、O3-6 | 建表 multi 漏建 `virtual_parts`、选举父节点等；父先子后 | — | 成立。补齐；`mutation_ops` 已撤 | 5.1、3.1 |
| A3-M2、O3-1 | 会话检查的验证域：会话节点按 `zookeeper_name` + `ServerUUID` 一个；池连接不推进版本；真实超时会 `finalize` 换会话 | `ZooKeeper.cpp:968-977, 1511-1565`；`ZooKeeper.h:228-236` | 成立。带会话检查的提交只用主会话，池连接只读；“同会话顺序读”只在故障注入时 | 4.3、5.3 |
| O3-1 | 示例漏 `may_retry = true`；Packed 在 `mayRetryCommit` 为假时清事务 | `DataPartStorageOnDiskPacked.cpp:569-613` | 成立 | 4.2、5.3、5.5 |
| O3-1 | 会话检查不是 options 的字段 | `DiskCommitTransactionOptions.h:18-24` | 成立。由私有元数据事务传 | 4.2 |
| O3-1 | 表层拿不到盘内失败路径 | `IKeeper.h:161-171`；`ZooKeeper.cpp:2009-2043` | 成立。盘内冲突由私有盘层分类 | 4.2、5.3 |
| O3-1 | 纯删、纯改名的普通提交不能按“没记录”判失败 | 推演 | 成立。透传结果未知 | 4.3 |
| O3-2 | 桶在上传前选、跨桶长暂停会被清 | 推演 | 成立。上传后才选桶；发布带 `check memo_ids/B 存在`；时限按桶算 | 5.3 |
| O3-2 | 顺序节点名不能在同 multi 里被引用 | `KeeperStorageImpl.cpp:318-331` | 成立。撤 `mutation_ops`，按条目里的操作 ID 查 | 3.1、5.7 |
| O3-2 | 合并明确失败时删对象的条件；写意图本身丢包要接回；析构不阻塞 | 推演 | 成立 | 5.5 |
| O3-2 | 分区命令回包丢失的终点 | `ProfileEvents.cpp:1400` | 成立 | 5.12 |
| O3-3 | **在途锁：26.8 现代锁是等待，不是删除**；范围是闭区间；插入锁被取消报 `QUERY_WAS_CANCELLED` | R:9033-9103；`ReplicatedMergeTreeSink.cpp:1182-1185`；`MergeTreeCommittingBlock.cpp:47-81` | 成立（已核源码）。第三稿“删 < N 的锁、写入换号重试”撤回 | 0、1.2、5.3、5.6 |
| O3-3 | 健康会话的旧写删新锁 | 推演 | 成立。改成等待后，锁只会随会话失效消失，旧会话的请求被会话检查挡住；所有发出过发布的分支都 `assumeUnlocked()` | 5.3 |
| O3-3 | 分区命令之间要互斥 | R:9325-9345、9501、10330-10351 | 成立。照 RMT 加 `alter_partition_version` | 3.1、5.6、5.12 |
| O3-4 | 跨界合并：DROP PART 后 A+B 合并把 B 复活 | R:10148-10190、10214-10235 | 成立。单片 DROP/DETACH PART 不写假范围，要求目标活跃、未被锁 | 5.6 |
| O3-4 | MOVE 与 DROP/REPLACE、两次 MOVE 对撞；来源只限界内 | 推演 | 成立。`alter_partition_version` + 只读 ≤ N-1 | 5.12 |
| O3-4 | 假范围要带 `mutation = MAX_BLOCK_NUMBER` | R:7241-7288；`MergeTreePartInfo.h:84-98` | 成立 | 3.4、5.6 |
| O3-4、A3-S1 | 删范围不能核 `parts/<p>` 的 `cversion`（自己 Remove 会改它；热分区饿死） | `KeeperStorageImpl.cpp:629, 1222, 1278` | 成立。改核 `block_numbers/<p>` 的 czxid | 5.6 |
| O3-4 | 散列“忽略旧的”与无条件 Create 冲突；清散列后失败的窗口 | R:9154-9164 | 成立 | 5.3、5.6 |
| O3-4 | “先建不可见临时目录、最后改名”没解决超限 | 推演 | 成立。撤回，超限按 15.2 第 2 条报错 | 5.12 |
| O3-5 | 有未应用补丁时拒绝 DETACH、MOVE、REPLACE | `03100_lwu_22`、`03100_lwu_51`（无 `no-shared-merge-tree`）；`assertNoPatchesForParts` | 成立（已核测试）。撤回“补丁一起搬” | 5.9 |
| O3-5、A3-S3 | 补丁分区范围：原分区范围是唯一可见边界；同一切点读 | `PatchPartsUtils.cpp:156-170` | 成立 | 5.4、5.9 |
| O3-6 | watch 不是已应用凭证；leader 回复要达到下界 | 推演 | 成立 | 5.4 |
| O3-6 | 普通 Create 回包没有 stat；移入点用批节点 czxid | `IKeeper.h:450-457` | 成立 | 6.2 |
| O3-6 | `extra_data = 0` 与 `metadata_version.txt` 矛盾 | `MergedBlockOutputStream.cpp:473-479`；`MutateTask.cpp:1960-1962` | 成立。`metadata_version` 一律写记录 | 5.7 |
| O3-6 | 旧结构写入暂停到转换被截断 | 推演 | 成立。发布时核对所需 ALTER 条目还在 | 5.7 |
| O3-7 | 硬链接计数与官方单测差一；对象共享 ≠ 文件链接 | `gtest_metadata_local_disk.cpp:92-132` | 成立（已核单测）。改成链接记录；`refcount` 只给 `blobs.list` | 3.2、4.5 |
| O3-7 | 删除要核实例；锁 `setAlreadyRemoved()`；释放锁核原持有者 | `ZooKeeper.h:804-826` | 成立 | 3.1、4.5 |
| A3-S2 | DETACH、MOVE 明写直读 Keeper | — | 成立 | 5.6、5.12 |
| A3-S4 | BlobKiller 关机一轮可能很长 | `BlobKillerThread.cpp:319-327` | 成立。只处理抢到的批，按批查关机信号 | 4.6 |
| A3-S5 | 表格被拆断、引用写错节号、编号重复 | — | 成立 | 3.1、6.3、5.6 |
| O3 建议 | 容量：T_out、T_cond 分开（88 万）；意图 k + 4、合并 g + k + 7、写入 f + 9；分页说法 | — | 成立 | 12.3、6.3 |
| O3 建议 | 读到已删对象：`ReadBufferFromS3.cpp:375-380, 656-667` 更直接；重连后仍活跃的缺失要复核；服务端热改上限后只见断线仍是未知 | `KeeperTCPHandler.cpp:808-824` | 成立，记入实现说明（第 15.2 节两条结论不变） | 15.2 |
| 分歧（A3-M3、O3） | `enable_outdated_parts_check = 0` | `os/web/30:108-112, 644-649`；BuzzHouse `TableSettings.cpp:581` | 三家一致：未确认的不推进，已确认的照常删 | 6.2 |
| 15.3 第 2 处 | 副本可见 | `Core/Settings.cpp:1018-1026`；R:809-816、7731-7838 | 三家一致，已定 | 5.7 |
| 15.3 第 3 处 | 分区实例 | `docs/reference/statements/alter/partition.mdx:80-86` | 三家一致，已定 | 5.12 |
| 15.3 第 1 处 | `_transactions` 清理与关机 | 无痕迹；旁证 `TransactionLog.h:69-79`、`Server.cpp:3960-3997` | 写了同时满足两家的方案，待三家确认 | 4.3、15.3 |

不改的：

| 来源 | 要点 | 不改的理由 |
|---|---|---|
| A3 15.3① 可选方案 | 在 D 的 `catch` 里加 `canRollbackBlobs()` 判断 | 要给公共接口加方法、改公共逻辑，不是补回被剥离的内容，没有依据（4.3 第 6 条） |
| A3 15.3① | 关机短等 5-10 秒后静默退出 | 静默退出 = 正常返回 = 调用方以为成功（O3）。改为沿用服务器已有的 `shutdown_wait_unfinished` 强退，不报成功 |


---

## 19. 第 4 轮审查处理

来源：A4 = `review-agy-core-4.md`，O4 = `review-openai-core-4.md`。“改在”指本稿节号。

| 来源 | 要点 | 核实 | 结论 | 改在 |
|---|---|---|---|---|
| A4-M1 | 5.12 DROP PART 行还写旧假范围 | — | 成立 | 5.12 |
| A4-M2、O4-6 | 链接记录 n = 2 “挪回 G”不可实现；最后一条路径删除漏核实例 | 链接记录不存反向路径 | 成立。保留 L 到最后一条路径，n = 1 时 `getHardlinkCount` = 0；末行补 `CheckStat` | 4.5 |
| A4-M3、O4-4 | 5.7 残留“条目存分区 czxid” | — | 成立。统一按“条目 czxid 不早于 `block_numbers/<p>` czxid” | 5.7 |
| O4-1 | `assumeUnlocked()` 只用于确认成功或原锁已不在；确认没提交时先释放；未知时先栅栏再核锁实例 | `EphemeralLockInZooKeeper.h:81-86`、`.cpp:112-139`；`ReplicatedMergeTreeSink.cpp:1029, 1124, 1182-1185` | 成立 | 5.3 |
| O4-1 | `QUERY_WAS_CANCELLED` 只在确认解锁子请求失败时报 | `ReplicatedMergeTreeSink.cpp:1182-1185` | 成立 | 5.3 |
| O4-1 | 补 `LEGACY_LOCK_OTHER` 跳过；等待超时是命令失败，不是“超时后仍发布” | R:9070-9072、9097-9102 | 成立 | 5.6 |
| O4-2 | 桶“存在”不等于可写：先带版本 `Set` 关闭再分批删；发布核对开放实例 `czxid + version` | `KeeperStorageImpl.cpp:621-629, 721-742, 1210-1235` | 成立 | 5.3 |
| O4-2 | 合并示例漏 `may_retry`、误把会话检查写进 options | — | 成立 | 5.5 |
| O4-2 | 私有异常不能绕过 D:726-754；只能返回现有 outcome，表层另核目标目录 | D:726-754；`DiskCommitTransactionOptions.h:41-52` | 成立 | 5.3 |
| O4-2 | 成功路径上删证明失败绝不能抛给 D | D:665-678 | 成立 | 4.3 |
| O4-3 | 空来源 REPLACE 默认 `BAD_ARGUMENTS` | R:9303-9316；`Core/Settings.cpp:4717-4723`；`04238` | 成立 | 5.12 |
| O4-3 | N = 0 不造 `[0, -1]`；REPLACE 空目标按 ATTACH | R:7241-7289、9344-9352 | 成立 | 5.6、5.12 |
| O4-3 | 单片 DROP 同笔删去重散列 | R:10214-10235 | 成立 | 5.6、5.12 |
| O4-3 | 所有分区命令同笔带版本推进 `alter_partition_version`；未知时按它判定；DROP/TRUNCATE 未知用同一 N 重发 | R:9325-9345 | 成立 | 5.6、5.12 |
| O4-3 | 来源取当前有效集合，排除已被未收尾范围覆盖的旧记录 | — | 成立 | 5.6 |
| O4-3 | 等待环 | 推演 | 成立。只等比自己分界号小的锁，等待从大号指向小号，不成环；超时即失败 | 5.6 |
| O4-4 | 旧结构写入与截断仍竞争 | 推演；F9 方案 2 定稿 | 成立。旧的公共 `metadata` 检查、等待和转换重写撤销；改为本副本 `metadata_version` 值 + CheckStat 护栏，越界分片不发布并报可重试 ABORTED；截断先读全部副本再读分片 | 5.3、5.5、5.7、5.9 |
| O4-4 | `extra_data` 说法、锁释放时点说法矛盾 | — | 成立 | 3.4、5.7 |
| O4-5 | 首次建补丁目录要能被发现 | 推演 | 成立。首次建补丁目录同笔推进原分区通知和 `parts` 根 | 5.9 |
| O4-5 | leader 回复要带表级“已处理到”的下界 | 推演 | 成立 | 5.10 |
| O4-5 | ATTACH FROM 走来源检查；DETACH PART 挡并发 UPDATE | R:9290-9300 | 成立 | 5.6、5.12 |
| O4-6 | 跨格式最后引用：普通文件和 `blobs.list` 共用对象 | `CurrentMetrics.cpp:463` 只讲 `blobs.list` | 成立。不允许跨格式共享，需要时物化副本；加“最后所有者规则” | 4.5 |
| O4-6 | 改写 F 要同笔核对 F 仍指向 L；`should_remove_objects = false` | — | 成立 | 4.5 |
| A4-S1 | 证明记录：长断网后读不到也能判未提交；启动清理不阻塞 | — | 成立，并入 O4 方案 | 4.3 |
| A4-S2 | TRUNCATE 补版本；DROP DETACHED 按链接记录；ATTACH 同 multi 重建目录 | — | 成立 | 5.12 |
| A4-S3 | 4.6 引用应为 3.1 | — | 成立 | 4.6 |
| O4 建议 | 容量：L40 改 88 万；写入 f + 10；`_transactions` 按 q × D 算 | — | 成立 | 0、12.3 |
| O4 建议 | 缺对象依据用 `ReadBufferFromS3.cpp:375-380, 656-667` | — | 成立 | 15.2 |
| O4 建议 | D 对用户错误自动删对象的旧说法；“阻塞分片就是五种命令共用布局”过强；第 14 节重复项；测试里的旧期望 | — | 成立 | 3.4、5.6、14、11 |
| O4 建议 | 关闭检查的依据只证明停止后台发现，BuzzHouse 不是安全证明 | `os/web/30:108-112, 644-649` | 成立。行为不变，依据等级保持【旁证】/【推断】 | 6.2 |
| 三家确认项 | `_transactions` | 无痕迹；旁证 `TransactionLog.h:69-79`、`Server.cpp:3952-3997` | 按 O4 可接受方案 1-5 条重写，agy 同意方向；待三家最终确认 | 4.3、15.3 |

不改的：

| 来源 | 要点 | 不改的理由 |
|---|---|---|
| 无 | — | 本轮意见全部采纳 |


---

## 20. 第 5 轮审查处理

来源：A5 = `review-agy-core-5.md`，O5 = `review-openai-core-5.md`。

| 来源 | 要点 | 核实 | 结论 | 改在 |
|---|---|---|---|---|
| O5、A5 三家确认 | `_transactions` 方案 | — | 两家同意，三家一致 | 4.3、15.3 |
| O5 旧表述 1 | 4.2 还写“以私有异常或结果码告诉表层” | D:726-754、739 | 成立。只用现有 outcome | 4.2 |
| O5 旧表述 2 | 5.7 还用“旧结构分片在 ALTER 后才拿号、按属性转换”当例子 | — | 成立。改成“已发布的按版本转换，在途的不能跨版本发布” | 5.7 |
| O5-M1 | `createIfNotExists` 后只读 stat，可能把已关闭桶当开放桶 | `ZooKeeper.cpp:559-568`；`KeeperStorageImpl.cpp:1210-1235, 1271-1279` | 成立。同一次 get 读内容和 stat，只接受 open；清理方每步核同一关闭实例 | 5.3 |
| O5-M2 | 分界锁失效后不能按原 N 重发 | R:7249-7268、10315-10320；`DistributedMergePredicate.h:92-103`；`EphemeralLockInZooKeeper.cpp:59-65, 103-108` | 成立。原锁实例还在才重发；锁已消失且证明没提交就明确失败；成功判定核同一分区实例 | 5.6 |
| O5-M3 | TRUNCATE 分批可见发布与整笔判定冲突 | `EphemeralLockInZooKeeper.cpp:182-204, 239-252`；R:7496-7525、10330-10372 | 成立。一个 multi 发布，放不下就失败；撤回分批特例 | 5.12 |
| O5-M4 | DETACH PART 与 UPDATE 的反向时序 | `03100_lwu_51`；R:10209 | 成立。UPDATE 发布同笔核对 `alter_partition_version` | 5.9、5.12 |
| O5 建议 | 合并提交子请求应为 g + k + 8 | — | 成立 | 12.3 |
| O5 建议 | 记下锁 czxid 的时机和会话归属 | `EphemeralLockInZooKeeper.cpp:103-108` | 成立 | 5.3 |
| O5 建议 | 不同实例只接受更新的实例，统一说法 | — | 成立 | 5.4 |
| O5 建议 | 超限明确失败只限客户端本地拒绝且无更早未知尝试 | `ZooKeeperImpl.cpp:980-998, 1730-1735`；`KeeperTCPHandler.cpp:808-824` | 成立 | 15.2 |
| O5 建议 | `_transactions` 实现要求（清理时看当前未决集合等） | — | 成立，写进实现要求，不改方案 | 4.3 |
| A5 润色 1 | `metadata` 冲突行写明先释放锁 | — | 成立 | 5.3 |
| A5 润色 2 | DETACH PART 行与 5.6 字面齐平；5.11 编号 | — | 成立 | 5.12、5.11 |

不改的：无。


---

## 21. 第 6 轮审查处理

来源：O6 = `review-openai-core-6.md`，A6 = `review-agy-core-6.md`。

| 来源 | 要点 | 核实 | 结论 | 改在 |
|---|---|---|---|---|
| O6 七处核对 | 第五轮指定的两处旧表述、M1、M2、M3 单笔发布、M4 两种顺序、`g + k + 8` | — | 已改对 | — |
| A6 | 核实第六稿的改动全部正确 | — | 无新的必须改 | — |
| O6-1 | TRUNCATE 用 `EphemeralLocksInAllPartitions`，要对全部已取得的锁（含 N = 0）一次 `getUnlockOps()`，成功后整体 `assumeUnlocked()` 一次；全部 N = 0 时正常释放；重发核全部原锁 | `EphemeralLockInZooKeeper.cpp:182-204, 239-252`；R:10339-10366 | 成立 | 5.12、11 |
| O6-2 | UPDATE 不能拿新版本给旧本地快照作证：先确认本地已应用到版本 V，再取快照；提交 `Check(V)` | R:8780-8797；`03100_lwu_51:4-8` | 成立 | 5.9、11 |

不改的：无。


---

## 22. 用户决定处理（2026-12-16）

| 决定 | 依据 | 改在 |
|---|---|---|
| 纯结构 ALTER 等 `replicas/<r>/metadata_version`（watch） | PR #117365（`os/web/64:195-201`）、`04758`、`00988` | 5.7 |
| 其余 `= 2/3`（变更、轻量删除、非纯元数据 MODIFY COLUMN 重写、OPTIMIZE、DROP/TRUNCATE/DETACH PARTITION）共用一个远端等待接口（节点间 HTTP，【推断】）：先在共享状态证明全局完成（失败此时返回），再按目标副本并发一次等待；不逐片、不轮询全部副本、不在 Keeper 写进度、不汇总历史 `latest_fail_reason`；失活按 `replication_wait_for_inactive_replica_timeout` / `UNFINISHED`；HTTP 不通不当失活；取消、关机退出 | `review-{agy,openai}-replica-visible-{2,3}.md`、`review-openai-replica-visible-4.md` | 5.7 |
| 不用 `mutations_pointer` 作完成凭证 | `os/web/60:167-196` 只证明节点存在 | 5.7 |
| REPLACE / ATTACH FROM / MOVE TO TABLE 不等远端 | `os/web/04:150` | 5.7 |
| 证据表：`01581` 正向旁证；`00623`、`00502` 反向线索；远端立即可读未证实 | 测试标签和内容 | 5.7 |
| 第三稿 15.3 第 2 处标“用户 2026-12-16 定” | — | 15.3 |
| 分区实例：用 `block_numbers/<p>` 的 czxid 区分新旧实例（做法【推断】），不另存代号；手动 FORGET 照官方文档“永不复用” | `MergeTreeSettings.cpp:2275-2280`；`os/web/67-github-design-history-and-statements.md:128`；`docs/reference/statements/alter/partition.mdx:80-86` | 5.12、15.3 |
| `path_on_disk` 存建表时随机生成的 UUID，共享目录 `shared_merge_tree/<随机 UUID>/`，所有副本从 Keeper 读，和本机 `store/<表 UUID>` 分开（值的格式【推断】） | `os/web/60:199-200`（节点存在）；`DatabaseCatalog.cpp:1747-1756`（DROP 删本机 `store/<uuid>`）；三家一致 | 3.1、5.1 |
| 第 4.3 节 `_transactions` 标“用户 2026-12-16 定（办法 B）” | 官方 `DiskObjectStorageTransaction.cpp` 无 CLOUD 块；`tests/integration/test_scheduler_io/test.py:245` | 4.3、15.3 |
