# 核实 agy 全项目审查第 1 轮 M1–M6

- 日期：2026-12-19（北京时间）
- 仓库：`/home/ham/work-clickhouse-smt/ClickHouse-official`，分支 `smt-official`，HEAD `66c851b3b`，官方起点 `6e37833a4`
- 被核实的报告：`docs/review-agy-full-project-1.md` 第 67–114 行
- 做法：只读代码。没有改代码，没有编译，没有跑测试。

## 结论

| 条目 | 判定 | 关键证据 文件:行号 | 建议严重度 |
|---|---|---|---|
| M1 池会话漏接重连、热重载 | 部分成立：热重载这半条成立；“调小池大小会泄漏”不成立；重连这半条只是功能缺口 | `src/Interpreters/Context.cpp:6294-6315`（槽位只在空时按新配置建，过期时 `startNewSession` 沿用旧参数）、`:6626-6645`（热重载只换主会话）、`src/Common/ZooKeeper/ZooKeeper.cpp:1524-1543`（新会话复制旧 `args`）；反证：`Context.cpp:9339-9342` 服务器设置不热重载 | 热重载：必须改；重连：建议 |
| M2 裸 `typeid_cast` 漏掉代理表 | 成立，但触发路径和报告写的不同（是 `lazy_load_tables` 的代理表，不是 `StorageAlias`，也不是 `async_load_databases`） | `src/Interpreters/InterpreterSystemQuery.cpp:1480, 2291`；`src/Storages/StorageProxy.h:239-257`（官方注释写明 `castStorage` 是唯一的转换方式）；`src/Databases/DatabaseOrdinary.cpp:518-585` | 必须改（改动 2 行） |
| M3 `memo_ids/` 不清理，`deduplication_hashes/` 不按窗口淘汰 | 成立（两半都成立） | `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:642-656, 812`（只建不删）；全仓库没有关桶或删桶的代码；`SharedMergeTreeSink.cpp:142` 只把窗口当开关；`src/Storages/MergeTree/ReplicatedMergeTreeCleanupThread.cpp:66-77`（RMT 做法） | 必须改 |
| M4 `virtual_parts.mutation_version` 恒为 0 | 成立 | `src/Storages/System/StorageSystemVirtualParts.cpp:61-64, 81`；`src/Storages/SharedMergeTree/MergeMutateIntention.cpp:97` 已解析该值 | 建议 |
| M5 两张系统表缺 `setCurrentComponent` | 成立 | `src/Storages/System/StorageSystemSharedMergeTreeOutdatedParts.cpp:34-55`、`StorageSystemSharedMergeTreeCondemnedParts.cpp:35-61`；`src/Common/ZooKeeper/ZooKeeperImpl.cpp:1740-1747`；`tests/config/config.d/zookeeper_enforce_component_name.yaml:1` | 必须改 |
| M6-1 `waitForTransactionOutcome` 死循环 | 部分成立：循环确实不退出，但只有外部删 Keeper 节点或 Keeper 长期不可达时才会进；不封顶是有意的，三家已同意 | `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:558-586`；`docs/2026-12-16-deviation-fix-list.md:12`；官方 `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:648-683` | 只登记 |
| M6-2 `updateCache` 吞硬件错误 | 不成立 | `src/Common/ZooKeeper/ZooKeeper.cpp:477-492`：`tryGetChildren` 遇到 ZOK、ZNONODE 以外的错误会抛异常 | 不改 |

下面逐条写证据。

---

## M1 池会话漏接重连、热重载

### 判定：部分成立

报告说了 3 件事。逐件核：

| 报告的说法 | 判定 | 证据 |
|---|---|---|
| Keeper 配置热重载后，已有池槽位一直连旧集群 | 成立 | 见下面触发序列 |
| `SYSTEM RECONNECT ZOOKEEPER` 不重连池会话 | 成立，但只是功能缺口 | 官方这条命令也不重连辅助 Keeper（`auxiliary_zookeepers`），只断主会话：`Context.cpp:6394-6401`、`InterpreterSystemQuery.cpp:914-919` |
| 动态调小 `max_zookeeper_pooled_connections` 后尾部槽位泄漏 | 不成立 | 这个设置不能热改。`Context::getServerSettings()` 返回启动时装好的 `shared->server_settings`（`Context.cpp:9339-9342`）；热重载路径 `programs/server/Server.cpp:2773-2793` 只临时读出新设置做校验，不写回 `shared->server_settings`。所以槽位数在进程内不变。 |

### 热重载的触发序列

1. 服务器配了 `max_zookeeper_pooled_connections = 4`。表 `t`（SMT，`shared_merge_tree_use_zookeeper_connection_pool = 1`）绑在池里第 2 号槽位。
2. 运维把 `<zookeeper>` 节点从旧集群 A 改到新集群 B，配置热重载。
3. `Server.cpp:3093` 调 `reloadZooKeeperIfChanged`。它只处理 `shared->zookeeper`（`Context.cpp:6626-6645`）。主会话换到 B。
4. `shared->zookeeper_config` 已是新配置，但只在槽位为空时才用它建会话（`Context.cpp:6294-6306`）。第 2 号槽位不空，继续连 A。
5. 表 `t` 继续把分片记录、盘元数据请求发到 A。同一台服务器上走主会话的东西（例如盘的 `MetadataStorageFromKeeper::getZooKeeper`，`MetadataStorageFromKeeper.cpp:249-252`）已经去 B。
6. A 下线后，第 2 号槽位会话过期。`getPooledZooKeeper` 走 `startNewSession()`（`Context.cpp:6309-6315`）。`startNewSession` 复制旧 `args`（`ZooKeeper.cpp:1538-1543`），还是连 A，每次都失败。
7. 结果：表 `t` 一直只读，重启服务器前不会恢复。

### 最小改法

在 `reloadZooKeeperIfChanged` 里，持 `zookeeper_pool_mutex`，对每个非空槽位调 `configChanged(*config, config_name)`。配置变了就 `finalize`，然后按新配置重建（照 `reloadZooKeeperIfChangedImpl`，加上本槽位的 `sessions_path` 后缀）。

注意：重建时 `generation` 必须在原值上加 1，不能像 `Context.cpp:6305` 那样重置为 1。如果重置为 1，原来记着 `generation = 1` 的表会认为会话没换（`StorageSharedMergeTree.cpp:383-397`），不会走只读、重新激活这一步，继续用丢了临时节点和 watch 的新会话写。

`reconnectZooKeeper` 可以顺带对每个槽位 `finalize`。之后表的下一次 `getPooledZooKeeper` 会走 `startNewSession`，`generation` 加 1，表按现有逻辑恢复。这半条按“建议”。

---

## M2 裸 `typeid_cast` 漏掉代理表

### 判定：成立；报告举的触发例子不对

报告说经 `StorageAlias` 或 `async_load_databases = 1` 会触发。这两个例子都不对：

- `StorageAlias` 继承 `IStorage`，不继承 `StorageProxy`（`src/Storages/StorageAlias.h:12`）。`castStorage` 也穿不过它，所以换成 `castStorage` 对它没有区别。
- `async_load_databases` 不加代理层，`getTable` 会等表装好再返回真表。

真正的触发条件是数据库开了 `lazy_load_tables`：

- `DatabaseOrdinary::shouldLazyLoad`（`src/Databases/DatabaseOrdinary.cpp:518-543`）不排除 `SharedMergeTree`。
- 这时目录里放的是 `StorageTableProxy`（`DatabaseOrdinary.cpp:585-588`）。
- 官方 `castStorage` 的注释写明：“The single way to cast a catalog pointer to a concrete engine type. A lazily loaded table is reached through `StorageTableProxy`, so a direct cast fails even once the table is loaded.”（`src/Storages/StorageProxy.h:239-241`）

### 触发序列

1. 数据库 `db` 设了 `lazy_load_tables = 1`，里面有 SMT 表 `db.t`。服务器启动后 `db.t` 是代理表。
2. 用户执行 `SYSTEM RESTART REPLICA db.t`。
3. `InterpreterSystemQuery.cpp:1480` 的 `typeid_cast<StorageSharedMergeTree *>` 对代理返回空。
4. 落到 `:1489` `castStorage<StorageReplicatedMergeTree>`，也是空。用户收到 `BAD_ARGUMENTS`（“不是复制表”）。
5. `SYSTEM RESTART REPLICAS`（复数）更隐蔽：`:1668-1670` 用 `castStorage<StorageSharedMergeTree>(…, Skip)` 把已装好的 `db.t` 收进列表，再调 `doRestartReplica(…, throw_on_error = false)`（`:1693`）。`db.t` 在 `:1480` 失败，只记一条警告，静默跳过。
6. `SYSTEM WAIT LOADING PARTS db.t`：`:2291` 失败，落到 `:2298` 基类 `MergeTreeData::waitForOutdatedPartsToBeLoaded()`，不等 SMT 自己的 `waitLoadingParts()`，提前返回。

### 最小改法

两处都改成 `castStorage<StorageSharedMergeTree>(table, DeferredTable::Load)`。同文件 `:2254` 的 `trySyncReplica` 已经这样写。

另外顺带看到：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:1232, 1377` 对源表、目标表用的是 `std::dynamic_pointer_cast<StorageSharedMergeTree>`，同样穿不过代理（推断，没逐行核调用方）。可以一起改。

---

## M3 `memo_ids/` 不清理，`deduplication_hashes/` 不按窗口淘汰

### 判定：成立（两半都成立）

### 第 1 半：`memo_ids/` 只建不删

- 每次写入在 `memo_ids/<60 秒桶>/` 下建一个持久节点（`SharedMergeTreeSink.cpp:642-656` 建桶，`:812` 在提交 multi 里建记忆节点）。
- `git grep -n "memo"` 查 `src/Storages/SharedMergeTree` 和 `StorageSharedMergeTree.*`：除写入方（Sink）和建表时建父节点（`StorageSharedMergeTree.cpp:551`）外，没有任何代码把桶改成关闭、删子节点或删桶。
- 设置 `shared_merge_tree_memo_ids_remove_timeout_seconds` 只在 `MergeTreeSettings.cpp:1613` 声明，项目代码 0 引用。官方说明原文：“How long we store insert memoization ids to avoid wrong actions during insert retries.”
- 我们自己的设计稿已经写了关桶和清理步骤（`docs/2026-12-16-smt-core-official-design.md:452-457`：先带版本 `Set(memo_ids/B, "closed")`，再分批删子节点，最后核对同一实例删桶），代码没有做。

触发序列：一张表每秒写 10 次。1 天后 Keeper 里多出约 86 万个记忆节点、1440 个桶，而且一直涨。官方的意思是只留 1800 秒，也就是约 1.8 万个节点。

### 第 2 半：`deduplication_hashes/` 不按窗口淘汰

- `SharedMergeTreeSink.cpp:142` 只把 `replicated_deduplication_window` 当成“是否去重”的开关。
- `replicated_deduplication_window_seconds` 在 SMT 代码里 0 引用。
- 只有 2 处会删散列：`ReduceBlockingPartsTask.cpp:309-`（只删落在被删分区范围里的散列）、`SharedMergeTreePartitionCommands.cpp:688-`（DROP PART 等命令）。正常写入的散列一直留着。
- 官方说明原文：`replicated_deduplication_window`（默认 10000）“The number of most recently inserted blocks for which ClickHouse Keeper stores hash sums to check for duplicates.”；`replicated_deduplication_window_seconds`（默认 3600）“The number of seconds after which the hash sums of the inserted blocks are removed from ClickHouse Keeper.”（`MergeTreeSettings.cpp:1234-1260`）。
- 官方 RMT：leader 在清理线程里对 `deduplication_hashes` 调 `clearOldBlocks`（`ReplicatedMergeTreeCleanupThread.cpp:66-70`）。

触发序列（会静默丢数据）：

1. 2026-12-18 10:00，用户执行 `INSERT INTO t VALUES (1, 'a')`，默认 `insert_deduplicate = 1`。散列 H 写进 `deduplication_hashes/`。
2. 2026-12-19 10:00，用户又插入完全相同的一行，这是一笔新的合法写入。
3. RMT 的做法：H 在 1 小时后已被 `clearOldBlocks` 删掉，第二次写入成功。
4. SMT 的做法：H 还在。`resolveConflicts`（`SharedMergeTreeSink.cpp:444-489`）判定重复，写入被当成重复丢掉。用户收到成功，数据没进表。

另外，`deduplication_hashes_cache`（`AsyncBlockIDsCache`，`StorageSharedMergeTree.h:299`）每次刷新都读全部子节点，内存也跟着无界增长。

### 最小改法

1. 散列：直接复用官方的公开静态函数 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`（`ReplicatedMergeTreeCleanupThread.h:34`），参数照 RMT 传 `replicated_deduplication_window_seconds` 和 `replicated_deduplication_window`。由一个副本周期性执行，例如分片更新 leader（`SharedMergeTreePartsUpdateLeader::isLeader()`）。
2. 记忆桶：照设计稿 5.3 节已写的 5 步实现，保留期用 `shared_merge_tree_memo_ids_remove_timeout_seconds`。时间以 Keeper 的 `ctime` 为准，不用本机时钟。

---

## M4 `virtual_parts.mutation_version` 恒为 0

### 判定：成立

- 列声明：`StorageSystemVirtualParts.cpp:32`。
- `:61` 已经解析出意图，`MergeMutateIntention::parse` 会读出 `mutation_version`（`MergeMutateIntention.cpp:97`）。
- `:81` 写的是字面量 `Int64(0)`。

触发序列：执行 `ALTER TABLE t UPDATE …` 后，变更意图在 `system.virtual_parts` 里的 `mutation_version` 显示 0，应为该次变更的块号。

影响只在诊断显示，不影响数据。

### 最小改法

在 `:59-64` 的意图分支里记下 `mutation_version = intention.mutation_version`，`:81` 写这个变量。

---

## M5 两张系统表缺 `setCurrentComponent`

### 判定：成立

- `system.shared_merge_tree_outdated_parts` 的 `fillData`（`StorageSystemSharedMergeTreeOutdatedParts.cpp:34-55`）和 `system.shared_merge_tree_condemned_parts` 的 `fillData`（`StorageSystemSharedMergeTreeCondemnedParts.cpp:35-61`）直接发 Keeper 请求，入口没有组件名。
- `storage.getZooKeeper()` 走到 `getPooledZooKeeper` 时会临时设组件名（`Context.cpp:6276`），但这个守卫在函数返回时就失效。后面的 `tryGetChildren`、`tryGet`、`exists` 都没有组件名。
- `forEachSharedMergeTree`（`src/Storages/System/forEachSharedMergeTree.h`）和外层查询执行都不设组件名。
- 开了 `enforce_keeper_component_tracking` 时，没有组件名的请求抛 `LOGICAL_ERROR`（`ZooKeeperImpl.cpp:1740-1747`）。官方设置原文（`ServerSettings.cpp:1565-1566`）：“If enabled, every ZooKeeper request must have a component name set via `Coordination::setCurrentComponent`. Throws a `LOGICAL_ERROR` exception if the component is missing.”
- 官方测试配置默认打开它：`tests/config/config.d/zookeeper_enforce_component_name.yaml:1`、`tests/integration/helpers/0_common_enforce_zookeeper_component_name.xml:2`。
- 官方修过同一类问题，并加了回归测试：`tests/queries/0_stateless/04077_part_moves_between_shards_keeper_component.sql:3-6`。官方其它读 Keeper 的系统表都在入口设了组件名，例如 `StorageSystemClusters.cpp:59`、`StorageSystemDDLWorkerQueue.cpp:270`。

触发序列：在用官方测试配置的服务器上建一张 SMT 表，执行 `SELECT * FROM system.shared_merge_tree_outdated_parts`。查询收到 `LOGICAL_ERROR`。在 debug 或开了 `abort_on_logical_error` 的构建里，服务器进程直接中止。

### 最小改法

两个 `fillData` 第一行各加 `auto component_guard = Coordination::setCurrentComponent("StorageSystemSharedMergeTreeOutdatedParts::fillData");`（另一个换成对应名字）。

---

## M6 `MetadataStorageFromKeeper` 两处

### M6-1 `waitForTransactionOutcome` 死循环：部分成立，只登记

代码事实：`MetadataStorageFromKeeper.cpp:558-586` 是 `noexcept` 的无限循环，没有停止标志。

报告说的两个出口逐个核：

1. **`transactions_path` 的 `czxid` 变了**。`transactions_path` 是“本服务器 UUID + 盘名”的命名空间（`docs/2026-12-16-deviation-fix-list.md:11`）。项目里只有本进程启动时建它（`MetadataStorageFromKeeper.cpp:263-271`），没有代码删它。所以进程运行中 `czxid` 变化，只可能是有人在外部手动删了这个 Keeper 路径。这时提交结果确实无法判定。循环不退出是实情，但触发要靠外部破坏。
2. **关机时 Keeper 不可达**。线程会一直等，关机卡住。这是有意的取舍：
   - 官方 `DiskObjectStorageTransaction::commit()` 对任何异常都无条件 `undo()`（`DiskObjectStorageTransaction.cpp:648-683`）。
   - 如果在结果未知时抛异常，`undo()` 会删掉可能已提交的对象，造成数据丢失。
   - 三家已同意不封顶：`docs/2026-12-16-deviation-fix-list.md:12`。
   - 关机卡住后被强杀，只会留下孤儿对象，由清理收回，不丢数据。

报告的改法写“对 `Unknown` 不触发 S3 对象回滚”。走官方 `commit()` 路径时做不到：异常一出去，官方就会 `undo()`。要做到只能改官方文件，与已定方针冲突。

建议：只登记。如果想减少噪声，可以在 `czxid` 不一致这个分支把日志级别和间隔放宽，不改语义。

### M6-2 `updateCache` 吞硬件错误：不成立

报告说 `tryGetChildren` 遇到连接丢失、超时、会话过期时只返回错误码、不抛异常。这是错的：

- `ZooKeeper::tryGetChildren` 直接调 `tryGetChildrenWatch`（`ZooKeeper.cpp:465-475`）。
- `tryGetChildrenWatch` 对 ZOK、ZNONODE 以外的错误一律 `throw KeeperException::fromPath(code, path)`（`ZooKeeper.cpp:486-489`）。
- 同一函数里的 `tryGet` 也一样（`ZooKeeper.cpp:851-854`）。

所以硬件错误一定以异常抛出，被 `MetadataStorageFromKeeper.cpp:1159-1168` 的 `catch` 接住，执行 `invalidateSubtree` 回滚，再继续抛出，走不到 `:1175` 的 `unblockHints()`。

`:1144` 的提前返回只对应 ZNONODE，也就是这个目录在读完节点、读子节点之前被删了。这时缓存里这个目录还留着“存在”的旧记录，属于普通的读取竞争，不是报告说的“硬件错误击穿屏障”。不改。

---

## 附：核对时顺带发现的事（不在 M1–M6 范围内）

- M2 同类：`SharedMergeTreePartitionCommands.cpp:1232, 1377` 用 `std::dynamic_pointer_cast`，在 `lazy_load_tables` 下对源表、目标表同样会失败（推断，没核调用方是否先解过代理）。
