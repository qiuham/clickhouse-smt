# SharedMergeTree 第一版正式引擎方案 第二稿（2026-12-16）

状态：第二稿，待第二轮外审（openai、agy）。第一稿 `2026-12-15-smt-v1-design.md` 作废，只留作记录。
分支 `smt-v1`（起点官方 `v26.8.65.19-lts`），目录 `~/work-clickhouse-smt/ClickHouse-v1`。

本稿依据：
- 对标表 `2026-12-15-smt-official-parity.md`（官方 SharedMergeTree 的公开线索，M1–M21）；
- 第一轮外审 `review-openai-v1.md`（O-1…O-33）、`review-agy-v1.md`（A-1…，按“必须改”第 n 条编号；A-二-n 指“建议改”）；
- 官方源码阅读笔记 `notes-insert-path.md`、`notes-merge-path.md`；
- 官方资料汇编 `official-sources/`（搜集中，回来后补进第 15 节）。

每条设计决定后面括号里写依据。

---

## 1. 范围

和第一稿相同（第一版做：建删表、写入含去重、查询、合并、TTL 删除、DROP PARTITION/PART、TRUNCATE、OPTIMIZE、STOP/START MERGES、
SYNC REPLICA LIGHTWEIGHT、`select_sequential_consistency`、旧数据块回收、故障不丢不重）。

新增明确做：`select_sequential_consistency`（M13，复用 SYNC 的函数，成本很小）。

第一版**明确拒绝**（引擎入口抛 `NOT_IMPLEMENTED`，不靠“没实现”；O-17、A-9）：
- 所有 ALTER（改表结构、改设置、注释除外）；数据变更（`ALTER UPDATE/DELETE`、`MATERIALIZE …`）；轻量删除和更新（`supportsLightweightDelete/Update` 返回 false）；
- 分区命令里除 `DROP PARTITION`、`DROP PART`（且 `detach=false`）以外的全部：DETACH、ATTACH、REPLACE、MOVE（含 TO DISK/VOLUME）、FREEZE、UNFREEZE、FETCH、FORGET、DROP DETACHED；
- BACKUP/RESTORE；事务（基类已拒绝）；投影；
- 建表时：存储策略必须正好一个盘，且是对象存储盘、开了第 6 节的 `keep_objects_on_remove`；不能有 TTL MOVE/RECOMPRESS 到别的盘；
  `allow_remote_fs_zero_copy_replication` 必须为 0。
- 变体：第一版只注册 `SharedMergeTree` 和 `SharedReplacingMergeTree`（O-33）；其它变体等故障测试通过后逐个打开。

## 2. 继承和接口（不变，补漏项）

`class StorageSharedMergeTree final : public MergeTreeData`；`isSharedStorage()=true`、`supportsReplication()=true`。

补上第一稿漏的（A-9）：
- `supportsParallelInsert()=true`、`supportsDeduplication()=true`，注册时 `supports_deduplication=true`；
- 首次同步完成后置 `data_parts_loading_finished=true`；
- `getActionLock`/`onActionLockRemove` 支持 `PartsMerge`、`PartsTTLMerge`、`Cleanup`；
- Keeper 调用前设 `Coordination::setCurrentComponent("SharedMergeTree::…")`（A-二-6）。

## 3. 四种身份（O 第五节第一步）

| 身份 | 是什么 | 在哪 |
|---|---|---|
| 表身份 `table_id` | 建表时生成的 UUID，永不复用 | `/table_id`；所有清单里写 |
| 数据块身份 `part_id` | 每次提交生成的 UUID，永不复用 | `/parts/<名>` 的值、`/manifests/<part_id>` |
| 提交操作身份 `op_id` | 每次写入或合并生成的 UUID | 清单里写；结果不确定时用来认领 |
| 服务会话 | Keeper 会话（session id） | 占用、领取、块编号锁都是这个会话的临时节点 |

数据块名照官方格式，只表示分区、块编号范围、层级，**不再用来证明对象归谁**（O-4）。

## 4. Keeper 布局（每张表一个目录 `<zookeeper_path>`）

| 节点 | 类型 | 值 | 说明 / 依据 |
|---|---|---|---|
| `/table_id` | 持久 | UUID | 表身份 |
| `/state` | 持久 | `active` 或 `dropping` | 删表时改；建表登记时检查（O-13、A-2） |
| `/metadata`、`/columns` | 持久 | 官方 `ReplicatedMergeTreeTableMetadata` 格式 | 第一个服务写，其它服务比对（A-二-6） |
| `/replicas/<服务>` | 持久 | 服务信息 | **登记**：CREATE 建、DROP 删；重启、DETACH 不删（M1、O-13、A-2） |
| `/replicas/<服务>/alive` | 临时 | 空 | 在线标记；建时遇到旧会话留下的，比对 `ephemeralOwner` 后删旧建新 |
| `/block_numbers/<分区>/block-<序号>` | 父持久、子临时顺序 | `serializeCommittingBlockOpToString` | 照官方；**父节点永不删除**，块编号不会重复（O-8、A-4） |
| `/deduplication_hashes/<编号>` | 持久 | 数据块名 | 照官方 26.8 |
| `/parts/<数据块名>` | 持久 | `part_id`、`op_id` | 当前活跃数据块，值很小（O-24） |
| `/manifests/<part_id>` | 持久 | 清单（第 5 节） | 只在提交时写一次，回收完才删。**存在 = 这次提交成功过** |
| `/pins/<part_id>` | 持久 | 空 | 父节点在提交时建；进待删时删 |
| `/pins/<part_id>/<服务>` | 临时 | 空 | 占用：这个服务内存里有这个块 |
| `/claims/<数据块名>` | 临时 | `op_id`、结果名 | 合并领取 |
| `/outdated/<part_id>` | 持久 | 移入时间、数据块名 | 过期（M11 第 1 阶段） |
| `/condemned/<part_id>` | 持久 | 移入时间 | 待删（M11 第 3 阶段） |
| `/cleanup_leader` | 临时 | 服务名 | 清理负责人，抢到后一直持有到会话结束（A-二-6） |

## 5. 清单（`SharedPartManifest`）

文本，带版本号。内容：表身份、数据块身份、提交操作身份、数据块名、写入服务、对象存储身份（端点、桶、前缀）、
每个文件：名字、大小、对象列表（键、字节数）；最后一行是前面内容的校验和（O-25）。
- 文件名、对象键用长度前缀编码，不靠制表符分隔（O-25）。
- 加载时校验：表身份一致、对象存储身份和本服务的盘一致、文件大小 = 对象字节数之和、校验和正确。不一致就拒绝加载并报错。
- 第一版每个对象只属于一个数据块（M12 不做）。
- 小文件内联不做（O-30；A-9 指出本地元数据算文件大小时漏算内联内容）。

## 6. 共享对象只能由一处删除（O-12、O-14、A-1）

**问题**：官方有多条删除路径会连对象一起删：数据库目录的兜底删除（`DatabaseCatalog.cpp:1721-1756`）、
`dropAllData` 的残留处理（`MergeTreeData.cpp:4990-5011`）、临时目录清理（`MergeTreeData.cpp:4126-4138`）、数据块析构。
一条条拦不全。

**做法**：本地元数据存储加一个盘设置 `keep_objects_on_remove`（默认 false）。为 true 时，本地元数据事务提交时
**不把被删文件的对象交给删除队列**（`MetadataStorageFromDisk.cpp:351-368` 一处），只删元数据。
共享引擎要求它的盘打开这个设置（建表时检查）。

于是对象只有两种删法，都由我们的代码直接调对象存储接口：
1. **删除线程**删待删数据块（第 10 节）：对象来自 Keeper 里的清单。
2. **私有对象**：写入或合并**确认没提交**时，由该任务删自己的对象（对象键从本地元数据读出）。

已知遗漏（写明，不在第一版解决）：服务的本地盘整个丢了，它上面没提交的私有对象就没人知道了，成为孤儿对象。
以后做“按桶扫描、和全部清单比对”的孤儿清理。

## 7. 提交（写入和合并共用一套，`SharedMergeTreeCommitter`）

### 7.1 提交前

1. 数据写完，`finalize`，**提交数据块的存储事务**（`commitTransaction`），对象此时都已可读（O-20）。
2. 生成 `part_id`、`op_id`、清单。
3. 在本地“待定提交记录”里写一条：数据块名、`part_id`、`op_id`、本次用的块编号锁或领取路径、会话 id。
   记录放在服务本地普通文件系统（`<服务路径>/shared_merge_tree/<表 uuid>/pending/`），进程重启后还在。

### 7.2 提交的多操作

写入：
- 建 `/parts/<名>`（值 `part_id`、`op_id`）、建 `/manifests/<part_id>`、建 `/pins/<part_id>` 和 `/pins/<part_id>/<本服务>`；
- 建各去重编号；
- 删块编号锁（带版本）。锁是本会话的临时节点：会话没了，这一步必失败（会话隔离）。

合并：
- 对每个来源：删 `/parts/<来源>`（带版本）、建 `/outdated/<来源 part_id>`、删 `/claims/<来源>`（带版本）；
- 建结果的 `/parts`、`/manifests`、`/pins` 父子节点。
- 多操作**必须用领取时的同一个 Keeper 会话对象**发出（第 9 节），会话过期就发不出去（O-3、A-8）。

### 7.3 提交结果（O-18）

| 结果 | 怎么判断 | 本地怎么做 | 对象 |
|---|---|---|---|
| 成功 | 多操作返回 ZOK | `transaction.commit()`，数据块可见；删待定记录 | 保留 |
| 确认没提交 | 返回了业务错误码（节点已存在、节点不存在、版本不对） | 回滚 | 删（私有） |
| 去重冲突 | 出错的是去重路径 | 回滚到临时状态，过滤重复行后重试（官方流程） | 删本次的 |
| 结果不确定 | 连接断开、超时、会话过期 | 数据块保持不可见；交给 7.4 | **不删** |
| Keeper 成功、本地提交失败 | `commit()` 抛异常 | 不回滚 Keeper；数据块交给同步按 Keeper 重新加载 | 保留 |

**所有路径都不能让 `MergeTreeData::Transaction` 的析构自动回滚去删文件**（A-3）：结果不确定时用 `transaction.clear()`
并把数据块标成“保留对象”。

### 7.4 结果不确定时的认领（A-3 的“主动隔离”，比等时间可靠）

用新会话：
1. 先 `sync`，保证读到最新（Keeper 默认读可能落后，O-12）。
2. **隔离旧请求**：旧的块编号锁（或领取节点）如果还在、且 `ephemeralOwner` 是旧会话 → 新会话把它删掉。
   删掉后，旧会话还在路上的提交多操作一定失败（它要删这个锁）。如果锁已经不在：要么提交过了，要么旧会话已过期，都不会再有新提交。
3. 看 `/manifests/<part_id>`：
   - 存在 → 提交成功过。在新会话里补占用 `/pins/<part_id>/<本服务>`；父节点还在就让数据块可见（它可能已被别人合并掉，那就交给同步处理）；父节点不在说明已进待删，不让它可见。
   - 不存在 → 没提交（或者提交过、又被合并、又已被删除线程删完，此时对象早已删掉，再删一次无害）→ 删私有对象。
4. Keeper 一直连不上：待定记录留着，后台每隔一段时间重试；数据块不可见、对象不删。
5. 进程重启后：启动时先处理全部待定记录，再做第一次同步。

因为认领只看 `part_id`，合并结果同名不同身份的问题（O-4）不存在。

## 8. 写入（`SharedMergeTreeSink`）

照官方 `MergeTreeSink` 的流水线和 `ReplicatedMergeTreeSink` 的状态机，提交走第 7 节。
- 块编号：`createEphemeralLockInZooKeeper`，路径 `/block_numbers/<分区>/block-`，值 `serializeCommittingBlockOpToString(NewPart)`，
  同一次多操作检查去重编号不存在。编号直接用 `getNumber()`，不加 1（A-4）。
- 去重：官方 `DeduplicationInfo`。保留窗口照官方 SMT：按时间 `shared_merge_tree_memo_ids_remove_timeout_seconds`（1800 秒），
  数量上限沿用 `replicated_deduplication_window`；文档写明保证是“同一去重编号在窗口内重复提交不会重复写入”（O-21、M3）。
- 冲突编号指向的数据块已经不在了（被删分区）→ 按不重复处理（官方故障点 `smt_dedup_conflict_part_name_missing`，M3）。
- 限流：`delayInsertOrThrowIfNeeded`；数据块数取“本地已加载数”和“最近一次 Keeper 列表数”中较大的（覆盖 `getMaxPartsCountAndSizeForPartition`，O-28）。

## 9. 合并（M7、M9）

### 9.1 选择（`scheduleDataProcessingJob`）

1. 停合并了、没有 Keeper 会话、表在关闭或删除 → 不选。
2. 取一个 Keeper 会话对象 `zk`，本次选择全程只用它（A-8）。先 `zk->sync()`。
3. 三步读（照官方 `ReplicatedMergeTreeMergePredicate` 的顺序，O-22）：
   a. 列 `/parts`（旧快照）；如果和上次的 `cversion` 相同，直接用缓存的解析结果；
   b. `getCommittingBlocks(zk, …, 分区提示)`：读取失败当作“不能合并”，不当作“没有锁”；
   c. 列 `/parts`（新快照）和 `/claims`。
4. 候选 = 本地已加载、且在旧快照里的数据块。合并判定 `SharedMergeTreeMergePredicate`（继承官方 `DistributedMergePredicate`）：
   两块之间有提交中的编号、新快照里空隙有数据块、候选已被领取、空隙里有本地仍存在的更高层级数据块（照官方 `MergeTreeMergePredicate`，O-9）→ 不能合并。
5. 官方 `selectPartsToMerge` 选（TTL 合并优先）。
6. 领取：`MergeMutateIntention`，用同一个 `zk` 发多操作：每个来源 `check /parts/<来源>`（带版本）+ 建 `/claims/<来源>`（值 `op_id`、结果名）。
   冲突：本轮把这些来源排除，再选；每轮最多 3 次；然后随机退避（O-27）。指标照官方 `MergeMutationAssignment*` 计数。
7. 领取成功：本地登记“正在合并”、预留空间、TTL 名额（照 `CurrentlyMergingPartsTagger`）；任何失败路径都释放（O-27）。

### 9.2 执行和提交（`SharedMergeTreeMergeTask`，照 `MergePlainMergeTreeTask`）

执行 `MergeTask` → 提交走第 7 节（合并多操作）。
`MergeMutateIntention` 持有领取时的 `zk` 和领取节点的版本：
- 提交只能用这个 `zk`；它过期了，按“结果不确定”处理（第 7.4 节）。
- 释放（失败、取消、析构）：`zk` 没过期才删，用领取时记下的版本删；过期了什么都不做（临时节点已自动消失，绝不用新会话删，避免删掉别人的领取，O-3、A-8）。

### 9.3 OPTIMIZE、STOP MERGES、TTL

- `OPTIMIZE [FINAL]`：照官方，在查询线程同步执行同一个任务。被别的服务领取了：等它们的领取消失，再同步一次本服务的数据块集合，然后重选；
  超过 `lock_acquire_timeout` 报错（A-二-5）。
- `SYSTEM STOP/START MERGES`：本服务的 `merges_blocker`（和官方一样只管本服务）。
- TTL：官方选择逻辑原样用；整块过期 → 0 行数据块 → 空块删除（第 11 节）。

## 10. 旧数据块生命周期（M11；O-1、O-2、A-6）

```
活跃 /parts ──合并或删除提交──▶ 过期 /outdated ──确认没人用──▶ 待删 /condemned ──删除线程──▶ 删完
```

1. **过期**：合并提交、DROP 时，来源从 `/parts` 移到 `/outdated/<part_id>`（同一次多操作）。
2. **本地释放**：各服务按官方 `old_parts_lifetime`（默认 480 秒）和本地引用计数删本地元数据（只删元数据），然后删自己的占用 `/pins/<part_id>/<本服务>`。
   删占用失败就放进本地重试队列（A-6）。
3. **确认**（清理负责人做）：`/outdated/<part_id>` 移入时间超过 `old_parts_lifetime`，且 `/pins/<part_id>` 没有子节点 →
   一次多操作：**删 `/pins/<part_id>` 父节点**（有子节点就整体失败，ZNOTEMPTY）+ 删 `/outdated/<part_id>`（带版本）+ 建 `/condemned/<part_id>`（时间）。
   父节点删掉后，谁也不能再占用这个块（建子节点会失败），所以“确认”和“禁止再占用”是原子的（O-2、A-6）。
4. **删除**（清理负责人做，照官方 parts killer）：`/condemned/<part_id>` 移入时间超过 `parts_kill_delay_period`（默认 300 秒，名字照官方服务器设置）→
   按 `/manifests/<part_id>` 删对象 → 一次多操作删 `/condemned/<part_id>` 和 `/manifests/<part_id>`。
   每轮最多取 `parts_killer_max_condemned_parts_per_batch` 个（照官方名）。中途被杀，下一任负责人接着做，删两次无害。
5. **扫描量**（O-23）：负责人只扫 `/outdated` 和 `/condemned`，用批量 `exists`（看 `numChildren`）和批量读；不再每轮对每个块单独读和列。

**会话过期时的保证**（O-1、A-6，写进文档）：
- 服务丢了 Keeper 会话：这张表立刻对本服务“暂停”：新的读查询报错（`TABLE_IS_READ_ONLY`），后台合并、写入停止。
- 重连后：重建在线标记，批量重新占用内存里的全部数据块（异步批量发出，A-二-2）；占用失败（父节点已没）的数据块立即从内存移除；再完整同步一次，恢复。
- 保证：一个服务的查询读到的对象，在“该服务失去会话 + `parts_kill_delay_period`”之前不会被删。
  查询在会话丢失后还继续读超过 300 秒，可能读到已删除的对象而失败。这是有意的取舍：不做节点间 HTTP 确认（M21）。

## 11. 分区操作和空块（M14；O-5、O-6、O-7、A-5）

`DROP PARTITION p`（照官方 `StorageReplicatedMergeTree` 的做法）：
1. 在分区 p 分配一个块编号 N（拿锁，`Op::Update` 以外的类型照官方选）；锁一直持有到结束，挡住跨 N 的合并。
2. **取消还没提交的写入**：删掉 p 下编号 < N 的全部块编号锁（照官方 `clearLockedBlockNumbersInPartition`）。那些写入提交时删锁失败，按“确认没提交”处理，报 `QUERY_WAS_CANCELLED`。
3. 列 `/parts`，取 p 里最大块编号 < N 的数据块，分批（每批最多 1000 个，值很小）一次多操作：删 `/parts/<名>`（带版本）+ 建 `/outdated/<part_id>`。
   某批失败（刚好有合并提交）→ 重列重做。指标 `PartitionOperationRetries`。
4. 删 p 的去重编号（编号以分区 ID 开头）（O-7、A-5）。
5. 释放锁 N；立即同步本服务（照官方 `shared_merge_tree_sync_parts_on_partition_operations`）。

- 分区里超过 1000 个块时，删除分几批完成，期间别的服务可能看到“删了一半”。文档写明；第二版评估“表代数、分区代数”（O-6）。
- `TRUNCATE`：对每个分区做一遍（分区列表 = `/block_numbers` 的子节点 ∪ `/parts` 里出现的分区）。不提供全表原子性，文档写明（O-6）。
- `DROP PART`：同上，只针对一个块，**不取消**该分区别的写入（O-5 细节）。
- 空块（TTL 删光）：官方 `clearEmptyParts` → `dropPartNoWaitNoThrow` → 清理负责人才做（A-二-5）；多操作里加“没有领取”的检查。

## 12. 让本服务跟上 Keeper（`SharedMergeTreePartsSync`，M4；O-10、O-11、A-7）

- 同一张表同一时间只跑一轮（互斥锁）；监听触发和兜底定时只设“需要再跑”标记；退避照官方 50 毫秒到 5 秒；空闲时 3600 秒兜底全量。
- 每一轮：
  1. 用一个 `zk`，`sync` 后列 `/parts`（`cversion` 没变就跳过）。
  2. 差异：新增（Keeper 有、本地没有、没被本地覆盖）；被删（本地 Active、Keeper 没有、也没有 Keeper 的块覆盖它）。
     本服务自己正在提交的数据块（PreActive、在待定提交记录里）**不处理**（O-10）。
  3. 新增：批量建占用（异步批量）→ 批量读 `/manifests`（`/parts` 的值给出 `part_id`）→ 用加载线程池并行加载，每批 `parts_load_batch_size`（32）。
     正在加载的块登记在“加载中”名单，清理不碰。加载失败的不加入，不解除它的占用以外的任何东西，下一轮重试（M16）。
  4. **在一次本地数据块锁里统一发布**：先把“被删的”改成 Outdated，再加入新块（替换被它覆盖的）。不出现 Keeper 里从没有过的集合（O-11），
     也避免落后服务加入低层级结果时和高层级旧块相交（O-9）。
- `SYSTEM SYNC REPLICA t LIGHTWEIGHT` 和 `select_sequential_consistency`：`sync` 后记下 `/parts` 的版本，等本地追到这个版本；
  加载中途出现变化就再来一轮，有超时（官方 `shared_merge_tree_sequential_consistency_*` 三个设置：50 毫秒起、最多 1 秒、最多 10 次）。
- 首次启动：同样要追到版本才对外提供查询（O-11）。

## 13. 表的生命周期（M19；O-13、A-2）

- **建表**：建 Keeper 节点（已存在跳过）→ 写或比对 `/metadata`、`/columns` → 一次多操作：检查 `/state` 是 `active`（带版本）+ 建 `/replicas/<本服务>`
  （已存在说明是本服务重启或 ATTACH，跳过）→ 建在线标记 → 处理待定提交记录 → 第一次同步 → 启动后台任务。
- **重启、DETACH**：不删登记；DETACH 停后台任务、删在线标记、解除全部占用、保留本地元数据。
- **删表**：
  - 删自己的在线标记和登记；如果 `/replicas` 下还有别的登记 → 只清本地元数据（对象不会被删，第 6 节）。
  - 自己是最后一个登记：一次多操作 = 删 `/replicas`（还有子节点就失败）+ 把 `/state` 改成 `dropping`。成功后：按 `/manifests` 删全部对象 → 删整个 Keeper 目录。
    中途被杀：下一个在这个路径建表的服务看到 `dropping`，报错；由 `SYSTEM DROP REPLICA`/重试删表接着删（第一版提供“重试删表”）。
- 下线了的服务一直不删表，它的登记会挡住最终删除，数据不会被删。这是安全的失败方式；第一版提供 `SYSTEM DROP REPLICA '<服务>' FROM TABLE t` 删别人的登记。

## 14. 官方文件改动（最终清单）

| 文件 | 改动 | 依据 |
|---|---|---|
| `src/Storages/MergeTree/registerStorageMergeTree.cpp` | 注册 `SharedMergeTree`、`SharedReplacingMergeTree` | |
| `src/CMakeLists.txt` | 加 `Storages/SharedMergeTree` | |
| `src/Storages/MergeTree/AsyncBlockIDsCache.cpp` | 实例化 `AsyncBlockIDsCache<StorageSharedMergeTree>` | |
| `src/Interpreters/InterpreterSystemQuery.cpp` | `SYSTEM SYNC REPLICA`、`SYSTEM DROP REPLICA` 分发到共享表 | O-16、A-7 |
| `src/Interpreters/InterpreterCreateQuery.cpp` | `database_replicated_allow_only_replicated_engine` 的判断改用 `supportsReplication()` | A-9 |
| `src/Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.*` + 工厂 | 盘设置 `keep_objects_on_remove` | 第 6 节 |

故障点、指标都用官方已有的名字，不改 `FailPoint.cpp`、`ProfileEvents.cpp`（官方已无条件声明）。

## 15. 代码结构

| 文件（`src/Storages/` 下） | 职责 |
|---|---|
| `StorageSharedMergeTree.{h,cpp}` | 官方接口、表生命周期、入口的拒绝清单；只组装和转发 |
| `SharedMergeTree/SharedMergeTreeKeeper.{h,cpp}` | Keeper 布局和全部 Keeper 操作；唯一知道路径的地方 |
| `SharedMergeTree/SharedPartManifest.{h,cpp}` | 清单编解码、校验、重建本地元数据 |
| `SharedMergeTree/SharedMergeTreeCommitter.{h,cpp}` | 第 7 节：提交、结果判断、认领、待定提交记录、私有对象删除。写入和合并共用 |
| `SharedMergeTree/SharedMergeTreeSink.{h,cpp}` | 写入流水线、去重过滤 |
| `SharedMergeTree/SharedMergeTreeMergePredicate.{h,cpp}` | 合并判定和候选收集 |
| `SharedMergeTree/MergeMutateIntention.{h,cpp}` | 合并领取，持有会话和本地资源 |
| `SharedMergeTree/SharedMergeTreeMergeTask.{h,cpp}` | 合并任务 |
| `SharedMergeTree/SharedMergeTreePartsSync.{h,cpp}` | 第 12 节 |
| `SharedMergeTree/SharedMergeTreeCleanupThread.{h,cpp}` | 继承官方 `IMergeTreeCleanupThread`：本地清理、临时目录、空块、负责人的回收和去重窗口（A-二-6，一个清理循环） |

边界：**只有 Keeper 原子操作能授予删除权；只有 Committer（私有对象）和清理线程（待删数据块）调用对象存储删除接口**（O-29）。

## 16. 测试和验收

原型 38 项全部搬过来，加上 openai 第四节的 16 个故障场景（P0 12 个、P1 4 个），测试尽量用官方 `smt_*` 故障点名。
核对不只看行数：每台服务的活跃块身份、每块的清单和对象、Keeper 引用的对象都存在、没有残留的领取和占用（O 第四节）。
规模测试：同一脚本，原型、ReplicatedMergeTree、MergeTree、第一版四个对比。

## 17. 第一轮外审意见的处理

| 意见 | 处理 |
|---|---|
| O-1、A-6 会话过期误删 | 第 10 节：会话丢失即暂停 + 待删延迟；写明保证范围 |
| O-2、A-6 先看占用再删的竞争 | 第 10 节第 3 步：删占用父节点和进待删同一次多操作 |
| O-3、A-8 领取归属 | 第 9.2 节：领取绑定会话对象，绝不用新会话删 |
| O-4 同名不同结果 | 第 3、7.4 节：按 `part_id` 认领 |
| O-5、A-5 删分区漏在途写入 | 第 11 节第 2 步 |
| O-6 TRUNCATE 边界 | 第 11 节：逐分区，写明不原子；代数留第二版 |
| O-7、A-5 去重记录 | 第 11 节第 4 步 |
| O-8、A-4 块编号父节点 | 第 4 节：永不删 |
| O-9 层级相交 | 第 9.1、12 节 |
| O-10、O-11、A-7 同步竞争和发布 | 第 12 节 |
| O-12、A-3 残留和不确定 | 第 6、7 节：对象删除权收拢 + 主动隔离认领 + 待定提交记录 |
| O-13、A-2 删表 | 第 13 节 |
| O-14、A-1 官方删除路径 | 第 6 节 |
| O-15 并行查询 | 第一版不对外承诺并行副本；测试后再开（第 1 节可加入拒绝清单：分布式计划 `enable_distributed_plan` 读共享表时报错） |
| O-16、A-7 SYNC REPLICA | 第 14 节 |
| O-17、A-9 拒绝清单 | 第 1、2 节 |
| O-18 提交结果 | 第 7.3 节 |
| O-19 布局矛盾 | 第 4、8 节统一 |
| O-20 存储事务 | 第 7.1 节 |
| O-21 去重保证 | 第 8 节 |
| O-22 合并判定前提 | 第 9.1 节 |
| O-23 请求量 | 第 10、12 节 |
| O-24 清单重复写 | 第 4 节：清单只写一次 |
| O-25 清单格式 | 第 5 节 |
| O-26 本地清理 | 第 10 节第 2 步、第 15 节清理线程 |
| O-27 冲突退避 | 第 9.1 节 |
| O-28 限流 | 第 8 节 |
| O-29 结构 | 第 15 节加 Committer |
| O-30 内联 | 不做 |
| O-31 协调者 | 不做 |
| O-32 可观测 | 指标照官方名；系统表第二版 |
| O-33 变体 | 第 1 节只开两个 |
| A-二-1 大合并多操作 | 第 4 节：`/outdated` 只存时间和名字 |
| A-二-2 性能（防抖、增量、批量重占用） | 第 10、12 节 |
| A-二-5 空块、OPTIMIZE | 第 9.3、11 节 |
| A-二-6 复用官方元数据、单一清理循环、负责人粘性、组件追踪、动作锁 | 第 2、4、15 节 |
| A-三 以后再说 | 记录；`max_replica_delay_for_distributed_queries`、`/replicas_status` 第二版接 |
