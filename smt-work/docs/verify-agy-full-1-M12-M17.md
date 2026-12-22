# 核实 agy 全项目审查第 1 轮 M12–M17（2026-12-19 北京时间）

- 对象：`docs/review-agy-full-project-1.md` 第 157–219 行，M12–M17。
- 代码：`ClickHouse-official`，分支 `smt-official`，HEAD `66c851b3b`。下文行号都是这个版本的。
- 做法：只读代码。没改代码，没编译，没跑测试。“推断”表示只推到代码这一层，没复现。
- 先读了 `docs/2026-12-19-stateless-fix-plan.md` 第 8 条（第 124–228 行）和第 21 条（第 937–1315 行）。

## 一、结论

| 条 | 结论 | 建议严重度 |
|---|---|---|
| M12 | 成立。第 8 条的登记把后果说轻了 | 必须改 |
| M13.1 | 成立，是第 21 条“等待时放锁”带进来的新洞；agy 给的改法不够 | 必须改 |
| M13.2 | 现象成立，但和官方 RMT 完全一样 | 只登记 |
| M14.1 | 现象成立，后果只是向客户端报错，和 RMT 遇到硬件错误时一样 | 只登记 |
| M14.2 | 不成立。DETACH 先 `shutdown()` 置 `shutdown_called`，再取锁 | 只登记（可顺手补判） |
| M14.3（`:420` 误报） | 不成立。`tryGetChildren` 遇硬件错误会抛 | 不改 |
| M15.1 合并 | 部分成立。只在被接管的窄窗口里漏对象 | 建议 |
| M15.1 写入 | 不成立。到不了；到了也会按备忘编号判定并撤对象 | 不改 |
| M15.2 | 基本不成立。能抛的地方前面已经抛过；`ops.at` 下标由构造保证 | 只登记 |
| M15.3 | 部分成立。窄窗口里报错不对、写入失败，不丢数据 | 建议 |
| M16.1 | 成立（ZNONODE 部分）。硬件错误部分不成立 | 必须改 |
| M16.2 | 部分成立。REPLACE/MOVE 的顺序和 RMT 一样；DROP/TRUNCATE 是我们自己的 | 建议 |
| M16.3 | 安全上不成立，只是注释里的约定和代码不一致 | 只登记 |
| M17.1 补丁 | 部分成立。缺检查属实；agy 拿来对比的 `cleanupEmptyPartitions` 也没有这个检查；官方 RMT 的 FORGET 也不查 | 建议 |
| M17.1 硬件错误 | 不成立 | 不改 |
| M17.2(1) | 现象成立，和 RMT 一样 | 只登记 |
| M17.2(2) | 部分成立。agy 的改法太严，会挡掉几乎所有 REPLACE | 建议 |

需要立即改的只有 3 处：M12、M13.1、M16.1。

---

## 二、M12：纯结构 ALTER 跟在没做完的带数据 ALTER 后面，全表写入失败

### 判定：成立

### 触发序列（推断，没复现；第 8 条的 repro B 已经实测过同一状态）

1. 副本 R1 执行 `ALTER t MODIFY COLUMN x Int64 SETTINGS alter_sync=0`。Keeper `metadata` 变成版本 1，带数据变更 M1（`alter_version = 1`）。
2. R1 的分片更新器应用版本 1，本机结构版本 = 1。M1 开始改写数据。表很大时，M1 可能要几十分钟。
3. 任一副本执行 `ALTER t ADD COLUMN y Int32`。
   - 它不是屏障命令（屏障命令只指改名），`getLastUnfinished(barrier_only=true)` 只找没做完的改名（`SharedMergeTreeMutations.cpp:561-567`），所以不等 M1（`SharedMergeTreeAlterMutations.cpp:488-490`）。
   - multi 带 `Set(metadata, 1)`（`:475`），本机是 1，Keeper 是 1，提交成功。Keeper 变成版本 2。
4. 所有副本的 `applyStructure` 看到 M1 的 `alter_version 1 <= 本机 1` 且没做完，直接返回（`SharedMergeTreeMutations.cpp:1040-1044`）。本机一直停在版本 1。
5. 所有副本的 INSERT 写出版本 1 的分片。提交时 `Check(metadata, 1)`（`SharedMergeTreeSink.cpp:801`）失败，进 `convertToCurrentStructure` 等本机升版本（`:186-197`），最多等 `lock_acquire_timeout`（默认 120 秒），然后报 `TIMEOUT_EXCEEDED`。
6. 后果：M1 做完或被 KILL 之前，全表所有副本的 INSERT 都失败。同一时段 ATTACH/REPLACE/MOVE PARTITION 的 `checkStructureVersion`（`SharedMergeTreePartitionCommands.cpp:169-171`）也会失败。

### 和第 8 条的关系

- 第 8 条已经知道这个状态：repro B（计划文档第 224 行）实测 INSERT 5 秒报 `TIMEOUT_EXCEEDED`。
- 第 8 条把它登记成“只有 ALTER 数据阶段真的做不完（例如 `SYSTEM STOP MERGES`）时才会超时”（计划文档第 218 行）。这句话不对：数据阶段正常地跑超过 120 秒，也会超时。大表上的 MODIFY COLUMN 很容易超过 120 秒。
- 所以这不是已处理的问题，是登记时把后果说轻了。

### 对照官方

- RMT 也是一次升一个版本：`ReplicatedMergeTreeAltersSequence` 让 v2 的结构等 M1 做完才应用。
- 但 RMT 的 INSERT 不核对 Keeper `metadata` 版本（第 8 条已核实），旧结构分片照常提交。所以 RMT 只是结构晚生效，写入不受影响。
- 我们照搬了“一次升一个版本”，又加了自己的“INSERT 核对结构版本”（设计 O4-4）。两条放在一起，就成了写入停摆。这是照搬后做歪了。

### 最小改法

推荐沿用第 21 条已有的等待：不带改名的 ALTER，除了等没做完的改名，也等没做完的 ALTER 数据变更（`isAlterMutation()` 且没做完），等完再写 Keeper。

- 只改 `getLastUnfinished` 的过滤条件，约 3 行。放锁、重取锁、核版本这套已经有了。
- 代价：`alter_sync=0` 的第二个 ALTER 原来立刻返回，改后要等 M1 做完。`alter_sync>=1` 时 RMT 的第二个 ALTER 本来就要等本副本应用 v2，也就是等 M1，所以用户看到的等待时间和 RMT 一样。
- agy 的备选（放开 INSERT 用旧版本写入）要重新设计截断协议，第 8 条已经否决过，不推荐。

---

## 三、M13：`alter()` 放锁等待后读到查询级缓存里的旧结构

### M13.1 判定：成立（第 21 条带进来的新洞）

**依据：**

- `MergeTreeData::getInMemoryMetadataPtr(ctx, false)` 优先读查询级的结构缓存（`MergeTreeData.cpp:13046-13066`）。设置 `enable_shared_storage_snapshot_in_query` 默认开（`Settings.cpp:6249`）。
- 这个缓存在 `executeQueryImpl` 里创建（`executeQuery.cpp:2639`、`:3103-3104`），`interpreter->execute()` 也在这个函数里（`:3184`）。所以 `alter()` 整个执行期间缓存都有效。
- 解释器拿到 ALTER 锁后清一次缓存，再读一次（`InterpreterAlterQuery.cpp:421-429`）。缓存里从此是 v0。
- 循环里两处都读缓存：`:451` 的 `current_metadata`、`:508` 的 `metadata_after_wait`。

**触发序列（推断，没复现）：**

1. 连接 A：`SYSTEM STOP MERGES t`；`ALTER t UPDATE x = 1 WHERE 1`（变更 M0，不等）。
2. 连接 A：`ALTER t RENAME COLUMN c TO cc, MODIFY COMMENT 'n'`。它是屏障命令，等 M0，等之前放掉 ALTER 锁（`:503`）。
3. 连接 B（同一副本或别的副本）：`ALTER t ADD COLUMN d Int32`。不带改名，不等，提交 Keeper v1。本副本应用 v1，本机结构有 `d`。
4. `SYSTEM START MERGES t`，M0 做完。A 重新取锁（`:506`）。
5. `:508` 从缓存读到 v0，版本等于进入时的 0，核对通过，`continue`（本该报 `CANNOT_ASSIGN_ALTER`）。
6. 下一轮 `:451` 仍从缓存读到 v0。混合 ALTER 改了注释，于是 `metadata_copy = v0 的拷贝 + 新注释`，`setInMemoryMetadata(metadata_copy)`（`:533`），再 `alterTable` 写本地 `.sql`。**本机内存结构和本地元数据文件从 v1 退回 v0，列 `d` 没了。**
7. multi 带 `Set(metadata, 0)`，Keeper 已是 1，返回 `ZBADVERSION`，`results[0]` 失败，抛 “Metadata on replica is not up to date”（`:588`）。
8. 直到分片更新器下一次跑 `applyStructure` 重新应用 v1 之前：本副本 `SELECT d`、带 `d` 的 INSERT 报错；本副本写入的分片按 v0 写，提交时被拒、等待。

**另一种情形（agy 没提，同样成立）：** 等待期间同一副本有人执行只改设置或只改注释的 ALTER（`:395-409` 的分支，版本不变）。A 醒来后版本没变，照常往下走，再用 A 进入时的设置和注释覆盖回去，别人刚改的设置或注释丢失。这种情形即使按 agy 说的改成不读缓存，也照样发生：`future_metadata` 是进入时算的（`:385-390`），`comment_is_changed` 会把别人的新注释当成“要改回”。

**对照官方：**

- RMT 循环里同样读缓存（`StorageReplicatedMergeTree.cpp:7003`），但 RMT 整个循环一直持 ALTER 锁，本机结构不会变，缓存不会过期。
- 普通 MergeTree 等变更时也一直持锁（`StorageMergeTree.cpp:547-586`）。
- 我们为了避免和后台应用结构互相等住（第 21 条第 7 节 agy M1.1）而放锁。放锁是对的，但放锁后缓存和 `future_metadata` 都可能过期。

**最小改法：**

1. 重新取锁后，照解释器的做法清一次查询级缓存（`InterpreterAlterQuery.cpp:425-428`），或者循环里两处改成 `bypass_metadata_cache = true`。
2. 等待后的核对不能只比版本号，还要比注释和 `settings_changes`。任一不同就抛 `CANNOT_ASSIGN_ALTER`，让调用方重试。
3. 只做第 1 步（agy 的改法）不够，盖不住上面的“另一种情形”。

### M13.2 判定：现象成立，和官方 RMT 一样，只登记

- 混合 ALTER 先落本机设置和注释（`:516-535`），之后 `allocateMutationBlockNumbers`、`tryMulti` 失败时不回滚。
- RMT 完全一样：`StorageReplicatedMergeTree.cpp:7051-7080` 在 multi 之前落设置和注释，没有回滚。
- 官方普通 MergeTree 有回滚（`StorageMergeTree.cpp:588-620`，#80648），RMT 没跟进。
- 第 21 条已经把这段挪到等待之后，等待失败不会落盘。剩下的是 multi 失败的情形，和 RMT 一样。
- 建议：登记为“和官方 RMT 一致”。以后要改，照 `StorageMergeTree.cpp:594-620` 的 try/catch 回滚设置。

---

## 四、M14：会话恢复和停机等待

### M14.1 判定：现象成立，后果和 RMT 一样，只登记

- **现象属实：** `mutate()` 遇硬件错误后用新会话判定（`SharedMergeTreeAlterMutations.cpp:339-348`）。判成“已创建”后，`:354` 的 `mutations.update(getZooKeeper())` 拿到的还是旧会话。`getZooKeeper()` 只返回 `current_zookeeper`，只有重启线程能换（`StorageSharedMergeTree.cpp:343-352`、`:371-399`）。ClickHouse 的客户端在断连后不能再用，于是抛 `ZSESSIONEXPIRED`，变更其实已经建好，客户端却收到错误。`alter()` 走到 `:628-630` 同理。
- **后果：** 只是向客户端报错，Keeper 里没有重复、没有半截状态。判成“没创建”时，`continue` 后 `:300`/`:440` 抛错，同样什么都没写。
- **对照 RMT：** RMT 的 `mutate`/`alter` 遇硬件错误直接把异常抛给客户端，连判定都不做，结果同样是“可能已提交，但报错”。RMT 的等待每轮调 `getZooKeeper()`（`StorageReplicatedMergeTree.cpp:800`、`:808`），但会话断了的那一轮照样抛错，实际效果和我们一样。
- `waitForMutation`/`waitForMetadataVersion` 用入口传入的句柄（`SharedMergeTreeMutations.cpp:683`、`:746`）：会话过期时等待抛错退出，不会卡住。和 RMT 实际表现一样。
- 建议：只登记。以后可以做的小改进：判成“已创建”后，后续的刷新和等待失败时，报错文字写明“变更已创建”。

### M14.2 判定：不成立

- agy 说 DETACH 只置 `shutdown_prepared_called` 就去抢独占锁，等待循环看不到，于是死锁。
- **反证：** DETACH 调的是 `table->flushAndShutdown()`（`InterpreterDropQuery.cpp:301`），它依次调 `flushAndPrepareForShutdown()` 和 `shutdown()`（`IStorage.h:638-642`）。`shutdown()` 第一步置 `shutdown_called`（`StorageSharedMergeTree.cpp:1045`），再 `partialShutdown()` 置 `partial_shutdown_event`（`:1012`）。这些都在取独占锁（`InterpreterDropQuery.cpp:305`）之前，`shutdown()` 里也没有要等 ALTER 持有的锁的地方。
- 所以 `waitForReplicasMetadataVersion`（`SharedMergeTreeAlterMutations.cpp:653`）和 `makeCheckInterrupted`（`SharedMergeTreePartitionCommands.cpp:399`）查 `shutdown_called` 就够，最多 200 毫秒退出。
- 实测佐证：第 21 条第 3 节第 5 项，等待中 DETACH 用 0.23 秒，RENAME 收到 `ABORTED`。
- 另外，Atomic 库的 DETACH 根本不取独占锁（`:304` 只在库 UUID 为空时取）；就算取，也有 `lock_acquire_timeout` 上限，不会“永久死锁”。
- 跨表命令只查本表停机：对端表 DETACH 时，对端表的 `shutdown()` 照样先跑完；本命令的等待有 `lock_acquire_timeout` 上限（`:410-411`）。不会卡死。
- 建议：只登记。想和 RMT 写法一致（`StorageReplicatedMergeTree.cpp:7829` 也看 `shutdown_prepared_called`），可以在 `:653` 和 `:399` 顺手补判，不影响正确性。

### M14.3（`waitForInRangeLocks` 把硬件错误误报成“分区已删”）判定：不成立

- `ZooKeeper::tryGetChildren` 只在 `ZOK` 和 `ZNONODE` 时返回，其他错误码（含硬件错误）直接抛 `KeeperException`（`ZooKeeper.cpp:486-489`）。
- 所以 `SharedMergeTreePartitionCommands.cpp:420` 的非 `ZOK` 只可能是 `ZNONODE`，报“分区已删”是对的。

---

## 五、M15：提交时的异常归类

### M15.1（合并）判定：部分成立，窄窗口，建议

- **机制属实：** 共享盘（元数据放在 Keeper）的事务不是立即生效型（`IMetadataStorage.h:309-312` 默认 false，Keeper 实现没覆盖）。所以 `moveDirectory` 等操作在 `tryCommit` 里才重放（`DiskObjectStorageTransaction.cpp:696-719`），重放时目标目录已存在会抛 `DIRECTORY_ALREADY_EXISTS`（`MetadataStorageFromKeeper.cpp:2160-2162`），异常直接抛出，不经过 `MetadataStorageFromKeeperTransaction::tryCommit` 的“发送前失败”归类（`:2622-2650`）。
- 合并在调用前就置 `may_be_sent = true`（`SharedMergeTreeMergeMutateTask.cpp:481`），异常被当成结果未知（`:484-489`）。
- **能触发的序列（推断）：**
  1. 执行者 E1 做完合并，`renameTo` 时结果目录还不存在（`:309`）。
  2. E1 太慢，意图被 E2 接管，E2 先发布同名结果目录。
  3. E1 的 `tryCommit` 重放 `moveDirectory`，抛 `DIRECTORY_ALREADY_EXISTS`，结果记成未知。
  4. 下一轮 `decide_by_read` 看到意图已变，返回未知并带原因（`:438-441`），跳出循环。
  5. 走 `:552`，`is_temp = false`，E1 写的对象不撤。我们没有回收孤儿对象的后台任务（grep `orphan`/`unreferenced` 没有结果），这些对象就漏掉了。
- 如果没有这次异常，multi 会因为意图核对失败而整笔被拒，归成“没提交”，撤对象（`:534-545`）。所以确实是异常归类让结果从“没提交”变成“未知”。
- **窗口很窄：** 要在 `renameTo` 和发送之间被接管并被对方发布。
- 另有一个更一般的小问题：最后一轮如果是发送前失败（例如会话一直没恢复），上一轮已证明“没提交”，这一轮仍记成“未知”，对象也漏掉。这是“20 次用完就当未知”的设计，和异常归类无关。
- 最小改法：`tryCommitTransaction` 抛的 `DB::Exception`（非 Keeper 硬件错误）不置 `may_be_sent`；遇 `DIRECTORY_ALREADY_EXISTS` 照 `:310-318` 的写法走 `AlreadyCovered` 并 `undoTransaction()`。

### M15.1（写入）判定：不成立

- **到不了：** 写入持有本分区的块号锁，块号是顺序节点，不会被别人复用；目录名就是块号。`renameTo` 前已经失效缓存、确认目录不存在（`SharedMergeTreeSink.cpp:726-744`）。持锁期间分区不能被 FORGET（FORGET 要求没有锁，`SharedMergeTreePartitionCommands.cpp:1138-1141`）。旧目录只会消失，不会出现。所以重放时目标目录不会突然出现。
- **就算到了也不漏：** 异常带着 `MaybeSent` 进 `catch`，先按备忘编号判定（`SharedMergeTreeSink.cpp:983-1013`）。判定“没提交”就放锁、撤对象（`:1017-1019`）；判定失败才保留对象并报 `UNKNOWN_STATUS_OF_INSERT`。agy 说的“永久泄漏”不成立。

### M15.2 判定：基本不成立，只登记

- `addPartUnderFinalName` 之后到发送循环之前（`SharedMergeTreeMergeMutateTask.cpp:331-415`），可能抛的地方：
  - `PartRecord::parse(source_record)`（`:384`）：同样的记录在 `prepare` 已经解析过（`:209-210`），坏记录在那里就抛了。
  - 故障点 `smt_commit_merge_change_version_before_op`（`:407-414`）：只在测试里开。
  - 内存分配失败：理论上可能。
- 发送循环有 try/catch（`:478-490`）。
- `ops.at(failed_additional)`（`:521`）：`failed` 是 multi 应答里的下标，应答条数 = 盘的请求数 + `ops.size()`，所以 `failed_additional < ops.size()` 由构造保证。就算越界，`at()` 也是抛异常，不是未定义行为。
- 建议：只登记。想要更稳，可以在 `:331` 之后加一个 `SCOPE_EXIT` 式的守卫，异常时 `unregister()` + `undoTransaction()`。

### M15.3 判定：部分成立，建议

- `SharedMergeTreeSink.cpp:896-903`：块号锁核对返回 `ZNONODE` 时抛 `QUERY_WAS_CANCELLED`，说是分区命令删了锁。
- SMT 的分区命令只等锁、不删别人的锁（`waitForInRangeLocks`，`SharedMergeTreePartitionCommands.cpp:408-434`）。所以 `ZNONODE` 只可能是锁所属的会话过期了。
- **能触发的序列（推断）：**
  1. 写入已经准备好（会话 S1 下拿到锁，`state.prepared = true`）。
  2. 第一次发送时备忘桶刚好被关，走 `continue`（`:888-894`）重选桶（`choose_memo_bucket`，`:642` 起）；这时 S1 断开，重选桶时抛硬件错误，或者表变只读走 `setUserError`（`:760-767`）。状态仍是 `NotSent`。
  3. 重试时换成新会话 S2，`state.prepared` 为真，直接拼 multi。锁节点随 S1 消失，核对返回 `ZNONODE`。
  4. 写入报 `QUERY_WAS_CANCELLED`。正确的做法是换块号重写，这次写入本来能成功。
- 后果：只是写入失败、报错文字不对，不丢数据。客户端重试时有去重保护。
- 对照 RMT：RMT 的分区命令会删写入的锁（`clearLockedBlockNumbersInPartition`，`StorageReplicatedMergeTree.cpp:9479`、`:9761`），所以 RMT 这句报错是对的；照搬到 SMT 就不对了。
- 最小改法：`ZNONODE` 也走 `state.need_rewrite = true`，和下面“另一个实例”的分支一样。multi 整笔被拒，什么都没写，换块号重写是安全的。

---

## 六、M16：分区命令

### M16.1 判定：ZNONODE 部分成立（必须改）；硬件错误部分不成立

**硬件错误部分不成立：**

- `tryGetChildren` 遇硬件错误会抛（`ZooKeeper.cpp:486-489`）。
- 批量 `tryGet(paths)` 走 `tryMulti`（硬件错误抛，`ZooKeeper.cpp:1022-1032`），或逐个 `asyncTryGet`（非 `ZOK`/`ZNONODE` 抛，`ZooKeeper.cpp:1664-1665`）。
- 所以 `readSourceParts`（`SharedMergeTreePartitionCommands.cpp:446-473`）里的非 `ZOK` 只可能是 `ZNONODE`。

**ZNONODE 部分成立。触发序列（推断，没复现）：**

1. 分区 `p` 有 `p_0_0_0`、`p_1_1_0`，后台有合并意图把它们合成 `p_0_1_1`。
2. `DETACH PARTITION p`：分配块号 N=2，范围是 `[0, 1]`；`readSourceParts` 先 `tryGetChildren` 列出两个来源（`:452`）。
3. 合并在这时提交：删掉两个来源，建出 `p_0_1_1`，并 `Set(parts/p)`（`SharedMergeTreeMergeMutateTask.cpp:404`）。
4. `readSourceParts` 的 `tryGet` 读两个来源都是 `ZNONODE`，跳过（`:470-472`）。`p_0_1_1` 不在列表里。
5. 来源列表为空，`assertNoPatchesForSources` 直接返回（`:488-489`），multi 里没有 `Check(parts/p)`。如果列表不空，`parts/p` 的版本也是在合并之后才读的（`:497-502`），同样拦不住。
6. multi 建出范围节点 `[0, 1]`，没有任何核对失败。`p_0_1_1` 被范围覆盖，从表里消失，却没有 detach 到 `detached/`。**数据丢失。**

同一个毛病的另外两个后果：

- `MOVE PARTITION TO TABLE`（`:1416`）：源表里 `p_0_1_1` 被范围删掉，又没搬到目标表。**数据丢失。**
- `REPLACE/ATTACH PARTITION FROM`（`:1280`）：目标表少了 `p_0_1_1` 的数据，源表还在。结果静默不完整。

窗口是两次 Keeper 请求之间，但合并很频繁，大表上不算罕见。

**对照 RMT：** RMT 的 DETACH/MOVE/REPLACE 走复制队列，执行前先取消范围内产出分片的操作，并按本机分片处理，没有这种“列表时刻和读记录时刻之间合并”的窗口。这是 SMT 自己的读法造成的。

**最小改法：** `readSourceParts` 里，列出的任一记录读到 `ZNONODE`，就让外层这轮重来（外层已有 `continue` 重试，见 `:958-962`）。三种时刻都安全：

- 合并在 `getChildren` 之前提交：结果分片在列表里。
- 合并在两步之间提交：来源读到 `ZNONODE`，重来。
- 合并在 `tryGet` 之后提交：multi 里对来源的 `CheckStat` 失败，重来。

agy 提议把 `parts/<p>` 的版本带进 multi 也能挡住，但这个节点每次写入、合并都会变，忙的分区会把 `MAX_RETRIES` 用完，不推荐。

### M16.2 判定：部分成立，建议

- 现象属实：四个命令都在 `commitCommand` 之前删去重哈希（`:948`、`:1009`、`:1344`、`:1453`）。如果命令最后失败，分片还在，哈希已经没了。之后客户端重试一个早已提交的写入，会写出重复数据。
- 对照 RMT：
  - REPLACE、MOVE：RMT 也是先 `clearBlocksInPartition`，再提交 multi（`StorageReplicatedMergeTree.cpp:9481`、`:9763`）。我们照搬了官方顺序。
  - DROP PARTITION、TRUNCATE：RMT 在命令时不删哈希，这是我们设计 5.6 第 4 条自己加的。TRUNCATE 更明显：前面分区的哈希删了，后面分区的 `waitForInRangeLocks` 超时，命令失败（`:1008-1009`）。
- 触发条件：命令失败 **并且** 客户端在去重窗口内重试一个已经提交的写入。两件事同时发生才出问题，严重度定“建议”。
- 改法要权衡：挪到提交之后，会出现反方向的窗口（提交后、删哈希前，重新写入同样的数据会被当成重复）。这个窗口安不安全，取决于 `resolveConflicts` 会不会把“指向已被范围覆盖的分片”的哈希当作过期，**没核实**。`ReduceBlockingPartsTask::reduceRange` 在删范围前会再删一次（`ReduceBlockingPartsTask.cpp:529`），能兜住崩溃。推荐：DROP、TRUNCATE 改成提交之后再删；REPLACE、MOVE 保持和 RMT 一样的顺序，登记。

### M16.3 判定：安全上不成立，只登记

- 现象：`commitCommand` 第 2 次起用 `getZooKeeperAfterFence()` 发写请求（`SharedMergeTreePartitionCommands.cpp:282`）；`getZooKeeperAfterFence` 的注释说新会话“只给调用方做栅栏读”（`StorageSharedMergeTree.cpp:346-351`）。注释和代码不一致，属实。
- 为什么安全：
  - 重发前，`decideOutcome` 已用新会话证明“没提交”（`:286-337`、`:200-235`）。
  - 有锁的命令先 `locksStillOurs` 核对锁的 czxid 和所属会话（`:328-333`）；multi 里也带同样的 `CheckStat`（`removeLock`）。
  - 所有命令的 multi 都带 `Set(alter_partition_version, 读到的版本)`，是比较并交换，不会重复生效。DROP/DETACH PART 没有锁，但有这一条。
- agy 说的“副本变只读或已被 DROP REPLICA 后继续改共享树”：这是一条已经开始的用户命令把自己做完，改的是表级节点，不是副本级节点。RMT 的命令在同样情况下也会做完。
- 建议：只登记。把 `StorageSharedMergeTree.cpp:346-351` 的注释改成“分区命令在证明没提交后，用它重发比较并交换的 multi”。

---

## 七、M17：FORGET PARTITION 和跨表命令

### M17.1（补丁）判定：部分成立，建议

- **缺检查属实：** `forgetPartition`（`SharedMergeTreePartitionCommands.cpp:1117-1171`）只看 `parts/<p>` 和 `block_numbers/<p>` 是不是空，不看 `parts/patch-*-<p>`。
- **能留下补丁的路径：** `DROP PART`（不带 DETACH）不查补丁（`:1070-1080` 只在 detach 时调 `assertNoPatchesForSources`），把分区里的分片一个个删光后，补丁分区还在。
- **之后的风险（推断，没复现）：** FORGET 后块号从 0 重新开始（设计 5.12，`SharedMergeTreeSink.cpp:726-727`），新写入可能和旧分片同名、同块号。旧补丁的数据版本比新分片高，可能被当成要应用的补丁，改坏新数据。补丁具体按什么匹配行（分片名、块号、行偏移），**没核实**。
- **agy 的对比不对：** `cleanupEmptyPartitions`（`ReduceBlockingPartsTask.cpp:95-145`）也不查已有的补丁分区，它只核对 `parts` 根节点的版本，用来挡“并发第一次建补丁分区”（`:102-105`、`:141`）。所以自动清空分区也有同样的风险。
- **对照官方：** RMT 的 `forgetPartition`（`StorageReplicatedMergeTree.cpp:8458-8476`）只删 `block_numbers/<p>`，连分区是不是空都不查。官方同样有这个窗口。
- 最小改法：`forgetPartition` 和 `cleanupEmptyPartitions` 都要求“`patch-*-<p>` 下没有记录”，multi 里加 `Check(parts, 读到的版本)`，挡住并发新建补丁分区。

### M17.1（硬件错误、结果未知）判定：不成立

- `:1133`、`:1140` 的 `tryGetChildren` 遇硬件错误会抛（`ZooKeeper.cpp:486-489`），非 `ZOK` 只可能是 `ZNONODE`，报“分区不存在”是对的。
- `:1154` 的 `tryMulti` 遇硬件错误会抛（`ZooKeeper.cpp:1026-1032`），客户端收到 Keeper 错误。结果确实未知，重试时会报“分区不存在”。这和 RMT 的 `tryRemove` 一样（`StorageReplicatedMergeTree.cpp:8467-8473`）。

### M17.2(1)（源表有未物化 ALTER）判定：现象成立，和 RMT 一样，只登记

- 新记录的结构版本写成目标表的版本（`SharedMergeTreePartitionCommands.cpp:1333`、`:1442`）。
- RMT 一样：克隆时 `metadata_version_to_write` 写目标表版本（`StorageReplicatedMergeTree.cpp:9416`、`:9708`），也不看源分片自己的版本。
- 改类型的 ALTER 没问题：读的时候按分片里的类型读，再转成表的类型。改名的 ALTER 会丢列：源分片里还是旧列名，盖上目标版本以后不再做改名转换，读出默认值。这个窗口官方也有。
- 建议：登记为“和官方 RMT 一致的窗口”。

### M17.2(2)（远端副本并发改源表结构）判定：部分成立，建议

- 现象属实：multi 只核对目标表的 `metadata`（`:1307`、`:1425`），不核对源表。`source->lockForShare` 只挡本机的 ALTER。
- **触发序列（推断）：**
  1. 本副本的源表结构是 v0（列 `c`），目标表也是 `c`，`checkStructureAndGetMergeTreeData` 通过。
  2. 另一副本对源表做 `RENAME COLUMN c TO cc`（v1），并且已经应用 v1，按 v1 写入了新分片（列 `cc`）。本副本的分片更新器还没跟上。
  3. 本副本 `readSourceParts` 读到这个 v1 分片，硬链到目标表，盖上目标表的版本。
  4. 目标表按 `c` 读这个分片，读不到 `c`，补默认值。**数据错。**
- RMT 也有类似情形（拉来的分片比本机结构新，`ReplicatedMergeTreeQueue.cpp:1930-1931` 的注释），但窗口更窄。SMT 的源分片一进 Keeper 就能被读到，窗口是结构在副本之间传播的延迟。
- **agy 的改法太严：** 要求源分片版本 `!=` 源表快照版本就拒绝。纯结构 ALTER（例如 ADD COLUMN）后，没被合并的老分片会一直停在旧版本，这样几乎每次 REPLACE 都会被拒。
- 最小改法：
  1. multi 里加 `Check(源表 metadata, 源表快照版本)`，挡住命令执行期间的源表 ALTER。
  2. 只拒绝“源分片版本 > 源表快照版本”的分片（比本机新的分片），报错让用户重试。

---

## 八、附带检查（不在 M12–M17 里）

- `SharedMergeTreeSink::convertToCurrentStructure` 也用 `getInMemoryMetadataPtr(context, false)`（`SharedMergeTreeSink.cpp:197`）。看上去会有 M13 同样的问题。
- 查下来**没问题**（推断）：查询级缓存是 `executeQueryImpl` 里的局部 `shared_ptr`，上下文里只存弱引用（`executeQuery.cpp:2639`、`Context.cpp:8153-8157`）。INSERT 的管道在 `executeQueryImpl` 返回之后才执行，那时缓存已经释放，读到的是表的当前结构。第 8 条实测 B-120（插入在开合并后 0.36 秒成功）和这个推断一致。
- 以后如果有人让缓存活得更久，这里会出 M13 一样的问题。建议顺手改成 `bypass_metadata_cache = true`。
