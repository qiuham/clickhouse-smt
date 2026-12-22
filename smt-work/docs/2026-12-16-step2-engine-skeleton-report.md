# 第 2 步实现报告：引擎骨架（2026-12-16）

分支 `smt-official`（工作树 `ClickHouse-official`），只改工作区，没有提交。依据：`2026-12-16-smt-core-official-design.md`（下称“设计稿”）第 0-3、4.2-4.3、5.1-5.3、5.11、11 节。

## 一、结论

1. 第 2 步的骨架做完了：建表、登记副本、激活、`SharedMergeTreeRestartingThread`、只读、块号、写入（记忆 ID、统一去重、结果未知判定）、读。
2. 编译通过（构建机 `/work/build-official`，2026-12-16 北京时间约 19:30）。
3. 自测 61 项全过（第四节，脚本 `test/step2-engine/step2_test.sh`，最后一次运行 `step2-20261216-123705`）。没跑官方 stateless。
4. 盘层文件一行没改。注意：本机工作树里的盘层文件在北京时间 19:02-19:04 被别人改过，和构建机上的不一致（5 个文件），看起来是外审修改正在进行。我**没有**把本机的盘层文件同步到构建机；编译和测试用的是构建机上原来的第 1 步版本。

## 二、文件

新文件（官方位置，设计稿第 2.2 节）：

| 文件 | 行数 | 内容 |
|---|---|---|
| `src/Storages/StorageSharedMergeTree.h` | 约 190 | 引擎类：Keeper 布局注释、成员、给官方云块用的 `getStatus`/`getZooKeeper`/`getZooKeeperPath`/`ReplicatedStatus`（替换原来的桩） |
| `src/Storages/StorageSharedMergeTree.cpp` | 约 690 | 构造、建表 multi、登记副本 multi、结构比对、启动和关机、读、写入口、DROP、`getStatus`、拿块号（含建分区）、从共享树装载分片、后续步骤的命令先报 `NOT_IMPLEMENTED` |
| `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.{h,cpp}` | 54 + 约 290 | `runImpl → tryStartup → activateReplica → setNotReadonly`；丢会话 `partialShutdown` 变只读 |
| `src/Storages/SharedMergeTree/SharedMergeTreeSink.{h,cpp}` | 89 + 约 750 | 写入：去重、块号、记忆桶和记忆 ID、发布 multi、结果分类、结果未知判定 |
| `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.{h,cpp}` | 44 + 118 | 第 2 步的最简读：整表全量读 `parts/*/*`，装载本机没有的分片（第 3 步换成两段更新） |

两个空头文件 `MergeMutateIntention.h`、`SharedMergeTreeMutationEntry.h` 没动（第 4、8 步用）。

## 三、设计稿第 2 步各子项

| 子项 | 做了没有 | 怎么做的 |
|---|---|---|
| 建表（5.1.1） | 做了 | 一个 multi 建表根和 18 个子节点（父先子后）；已存在就用 `ReplicatedMergeTreeTableMetadata::checkEquals(check_index_granularity = false)` 比对。CREATE 严格比，ATTACH 只告警 |
| `path_on_disk`（5.1.2） | 做了，值是待定 | 见第六节第 1 条 |
| 默认盘（5.1.3） | 做了 | 表没写 `storage_policy`/`disk` 时，把 MergeTree 设置 `disk` 设成 `<shared_merge_tree><disk>`；盘的元数据类型不是 `keeper` 就拒绝建表 |
| 登记副本（5.1.4） | 做了 | 一个 multi：`replicas/<r>` + `host, flags, metadata_version, mutations_pointer, creator_info`（`shared_merge_tree_create_per_replica_metadata_nodes` = 1 时加 `metadata, columns`）+ `Set replicas`。顺序同第三方 Keeper 日志 |
| 激活（5.1.5） | 做了 | 一个 multi：建 `is_active` + `Set host` + `Set replicas`。先删本服务器上次会话留下的 `is_active`（按内容 = ServerUUID，照 RMT） |
| 只认默认 Keeper、拒绝 v1 布局 | 做了 | `zookeeper_name` 不是 default 拒绝；有 `manifests` 或没有 `path_on_disk` 拒绝 |
| RestartingThread（5.11.1-4） | 做了 | 照 `ReplicatedMergeTreeRestartingThread`；激活后先做一次完整的分片更新，再开放写入；丢会话 `partialShutdown`；会话过期事件唤醒（`EventNotifier`） |
| 只读（5.11.2-3） | 做了 | 只读时 `write()` 一开始就报 `TABLE_IS_READ_ONLY`，不上传；写到一半变只读的，提交阶段照 RMT 在 `insert_keeper_max_retries` 内等恢复；读不查只读，用本地分片 |
| 块号（5.2） | 做了 | `block_numbers/<p>/block-` 临时顺序锁，数据 `CommittingBlock{NewPart}`；新分区照 R:7697-7710：`Check(host)` + `Create(block_numbers/<p>)` + `Set(block_numbers)`，同一 multi 里 `Create(parts/<p>)` + `Set(parts)` |
| 发布 multi（5.3） | 做了 | `tryCommitTransaction(MetaInKeeperCommitOptions{need_rollback_blobs = false, may_retry = true})`，`additional_requests` = 分片记录 + `Set parts/<p>`、`Set virtual_parts`（版本 -1）+ `Check metadata` + 去重散列 + 删锁 + `CheckStat memo_ids/B (czxid, version)` + `Create memo_ids/B/M` |
| 记忆桶（5.3 第 3 步） | 做了 | 桶名 = 60 秒对齐的 Unix 秒；第一次发布前 `createIfNotExists(…, "open")`，同一次 `get` 读内容和 stat，只接受 "open"；同一分片的所有尝试共用 (B, M) |
| 块号锁收尾 | 做了 | 拿锁后立即读锁的 stat 记 czxid；放弃时只按这个实例删（czxid 相同才删），从不只按路径删 |
| 结果分类 | 做了 | 成功；去重冲突；删锁 `ZNONODE` → `QUERY_WAS_CANCELLED`；桶检查失败 → 换桶重发；`metadata` 检查失败 → 报错（见待定 4）；盘请求失败 → 另读分片目录，存在就换块号；其它 → 重试或报错 |
| 结果未知（5.3） | 做了 | 下一轮重试先用主会话（`Context::getZooKeeper()`）先读 M、再读 B：M 在 → 已提交，丢掉本地盘事务，从共享树重新装载；M 不在且 B 是同一开放实例 → 没提交，换新块号重发（同一个盘事务，对象复用）；其它 → `UNKNOWN_STATUS_OF_INSERT`，不删对象 |
| 故障点 | 接了 7 个 | `smt_commit_write_zk_fail_before_op/after_op`、`smt_insert_fake_hardware_error`（盘层已有）、`smt_throw_keeper_exception_after_successful_insert`、`smt_insert_retry_timeout`、`smt_sleep_after_hardware_in_insert`、`smt_add_part_sleep_after_add_before_commit`、`smt_commit_exception_before_op`、`smt_dedup_conflict_part_name_missing`。位置按名字推（【符号】） |
| 统一去重（5.3） | 做了 | 照 `ReplicatedMergeTreeSink`：`deduplication_hashes`，同步、异步共用；`deduplicateSelf`、`deduplicateBlock` 部分重复只去掉重复的令牌；`AsyncBlockIDsCache<StorageSharedMergeTree>` 只做预查 |
| 散列的旧分区实例（5.3） | 做了 | 冲突散列的 czxid 早于 `block_numbers/<p>` 的 czxid → 按实例删掉再试 |
| 读（5.15） | 做了 | 照 `StorageReplicatedMergeTree::read`（并行副本两支照抄）；`select_sequential_consistency` 报 `NOT_IMPLEMENTED`（第 10 步） |
| 最简加载 | 做了 | 见第六节第 2 条 |
| `system.replicas` | 做了 | 官方 `StorageSystemReplicas.cpp` 补回收 SMT 表；`getStatus` 填只读、会话、路径、副本数、活跃数 |
| 记忆桶关闭和清理、去重散列窗口清理 | 没做 | 归 `OutdatedPartsQuorumThread`（第 5 步） |

## 四、测试

环境：构建机，Keeper 9681（raft 9684），服务 9601、9602（节点间 9611、9612），目录 `/work/test-official-step2`，S3 桶 `clickhouse-smt-test` 下每次一个新前缀。配置在 `test/step2-engine/`。

| 段 | 内容 | 结果 |
|---|---|---|
| 1 | 两台建同一张表：表的 17 个节点、`path_on_disk` 不是本机路径、副本 6 个节点、`replicas` 版本 = 4（2 次登记 + 2 次激活）、`system.replicas` 两台都是 只读 0 / 共 2 / 活跃 2 | 7 过 |
| 2 | s1 写首块 `all_0_0_0`；s2 看到；s2 写 `all_1_1_0`，s1 看到；Keeper 记录、`metadata_version` 属性、锁已删、2 个记忆 ID、2 个散列；同一数据再写被去重 | 14 过 |
| 3 | 05024 的四种情况跨两台：同步先异步后、异步先同步后、同令牌不同数据、关去重不去重 | 2 过 |
| 4 | 部分重复：先写令牌 A，再两条异步并发写 A、B，结果只有 B 的行 | 1 过（11、12 是否真在同一批没核实：`system.part_log` 没配置） |
| 5 | 关去重的表上：`smt_insert_fake_hardware_error`、`smt_commit_write_zk_fail_after_op`、`smt_throw_keeper_exception_after_successful_insert` → 判“已提交”，各一行；`smt_commit_write_zk_fail_before_op` → 判“没提交”，重发，一行；两台都是恰好一行；`smt_commit_exception_before_op` → 报错、没有行；锁不残留 | 18 过 |
| 6 | Keeper 进程 SIGSTOP 12 秒：s1 只读、本地读照常、同步写报 `TABLE_IS_READ_ONLY`；SIGCONT 后两台恢复，写入、对端可见 | 7 过 |
| 7 | 两台重启：激活、行数、新块号接着编（`all_3_3_0`）、对端可见 | 8 过 |
| 8 | s2 DROP：只删 s2 副本，s1 照常读；s1 DROP（最后一个）：表从 Keeper 删掉 | 5 过 |

服务器日志里没有 `LOGICAL_ERROR`。

测试中改过两处：
- 第一次跑：别的副本装载分片时崩溃（`Transaction::rollback` 里 `TransactionLog` 终止）。原因是装载的分片没读版本元数据（`loadAndUpdateMetadata`），提交本地事务时抛错。已修。
- 第 6 段：只读时的写入原来要到提交阶段才检查只读；在那之前盘写临时分片要读 Keeper，会一直等到 Keeper 恢复（客户端 120 秒超时）。改成 `write()` 一开始就检查只读并拒绝（设计稿 5.11.2“拒绝写入”）。和 RMT 不同：RMT 在提交阶段按 `insert_keeper_max_retries` 重试等待。

设计稿第 11 节第 2 步“怎么测”和第 2 轮回归用例里**没测**的：
- `smt_insert_fake_hardware_error` 后已提交的分片被合并或 DROP 再恢复：合并（第 4 步）、DROP PARTITION（第 7 步）还没有。
- 原请求在空分区自动清理重建分区之后才迟到；M 跨桶、清桶时并发：清桶（第 5 步）、空分区清理（第 7 步）还没有。
- 同步与异步写入同令牌在 TRUNCATE 前后：TRUNCATE 是第 7 步。
- 查询取消、真实断线（不是故障注入）时的结果未知：只用故障点测了。

## 五、官方文件改动

| 文件 | 改动 | 依据 |
|---|---|---|
| `src/CMakeLists.txt` | +3 行：`if (CLICKHOUSE_CLOUD)` 收 `Storages/SharedMergeTree` | 第 0 步计划第二节第 3 条（云块 `FunctionsMergeTreePartInfo.cpp:5`、`BackupCoordinationReplicatedTables.cpp:5` 包含这个目录的头文件）。另外 3 行是第 1 步加的 Keeper 盘目录 |
| `registerStorageMergeTree.cpp` | +43 行，全在 `#if CLICKHOUSE_CLOUD`：认 `Shared*MergeTree`（参数、设置来源同 Replicated）、构造 `StorageSharedMergeTree`、注册 8 个变体 | 第 0 步计划第 14 条；用户决定 Q13（补回官方注册）；设计稿 2.4 “8 个变体”；官方文档 web/04 “There is a SharedMergeTree analog for every specific MergeTree engine type” |
| `StorageSystemReplicas.cpp` | +5 行：`#if CLICKHOUSE_CLOUD` 收 SMT 表 | 第 0 步计划第 15 条：`StorageSystemReplicas.h:24` 的状态池已带 `StorageSharedMergeTree` |

`InterpreterCreateQuery.cpp:904/2737/3710`、`InterpreterSystemQuery.cpp`、`ServerAsynchronousMetrics.cpp` 的分派属于第 0 步（设计稿 2.4），第 2 步没用到，没做。

## 六、待定点（设计稿没写清、没有官方痕迹；先用保守、容易改的做法占位）

1. **`path_on_disk` 的值**：取 `shared_merge_tree/<建表时随机 UUID>/`。理由：DROP TABLE 之后 `DatabaseCatalog::dropTableFinally`（`DatabaseCatalog.cpp:1748-1757`）会在每块可写盘上 `removeRecursive(store/<uuid 前三位>/<uuid>/)`。如果共享盘上的表目录就是本机路径，任何一台 DROP 都会删掉所有副本的数据。官方值不知道（第三方日志只有节点名）。
2. **第 2 步的读用最简加载**：`SharedMergeTreePartsUpdater` 挂 `virtual_parts` 的数据 watch，每轮全量读所有分区的记录，只加载本机没有的活跃分片；不移除分片，不做分区缓存、单调规则、原子切换、leader。第 3 步替换。
3. **DROP TABLE**：照 RMT。先删本副本（`CheckNotExists(is_active)` + 删子树 + `Set replicas` 一个 multi）；如果是最后一个副本，递归删表的 Keeper 节点，再 `dropAllData()` 删共享盘上的数据。不是最后一个就不碰共享数据。“最后一个副本删表”和并发 CREATE 不是一个 multi（RMT 用 `dropped` 节点协调，设计稿没写）。
4. **`metadata` 版本检查失败**：设计稿要求用当前结构重做分片（5.7）。第 2 步没有 ALTER，不会发生；现在先报 `INCOMPATIBLE_COLUMNS`，让用户重试。第 8 步实现重做。
5. **ATTACH 时副本不在 Keeper**：照 RMT，表只读，不自动重新登记。
6. **ATTACH 时 Keeper 不可用**：先用本机路径代替 `path_on_disk`，激活时再读；不一致就报错，表保持只读。
7. **分片记录格式**：`format version: 1\nmetadata_version: N\n`（【推断】）。
8. **记忆桶名**：60 秒对齐的 Unix 秒（本机时钟，【推断】）。当前时间对应的桶已被关闭时（只有时钟回拨才会出现）按 Keeper 错误重试。
9. **故障点的位置和等待时长**（`smt_add_part_sleep_after_add_before_commit`、`smt_sleep_after_hardware_in_insert` 各睡 5 秒；`smt_insert_retry_timeout` 让判定的那次读失败一次）：只有名字，位置是推断。
10. **写入不做跨块的流水线**（RMT 的 `delayed_parts` 并行写）：每个块写完立刻提交。行为相同，只少了一个性能优化。

## 七、盘层需要的改动

无。第 2 步只用了盘的公开接口（`tryCommitTransaction`、`undoTransaction`、`updateCache`、`invalidateCache`）。观察到一点（不是改动要求）：Keeper 不可用时，盘上的写（建临时目录、读节点）会一直等 Keeper 恢复，查询自己不会超时退出（只能靠客户端超时）。这和盘层“判不出就一直等”的设计一致，但普通 MergeTree 放在这种盘上时也会这样，请外审时一并看。

## 九、第 1 轮外审处理（agy、openai，2026-12-16）

| 编号 | 问题 | 处理 |
|---|---|---|
| agy M1、openai M6 | `transaction.renameParts()` 用 `remove_new_dir_if_exists = true`，目标目录已存在时会排入删除共享目录；换号重试重放旧改名 | 改用 `part->renameTo(name, false)`（目标存在就报 `DIRECTORY_ALREADY_EXISTS`，先清本机缓存再核），再 `addTempPart`（经 `addPartUnderFinalName`）。放弃块号时把分片改回原临时目录、原名。重放链只经过当时核实不存在的名字。桶关闭时**保留锁、号和对象**只换桶（设计 438 行）。残余：换号后旧目标名在重放时才出现（同一分区实例里号不重复，只在分区重建后可能）会在发送前失败，按“没发出”处理、报错，不会覆盖 |
| openai M1 | 查到 M 后仍可能 undo 或再发 | 发布状态改成三态 `NotSent / MaybeSent / Committed`：调盘提交前就进 `MaybeSent`（抛异常也不当“没发”）；拿到 ZOK 或查到 M 即进 `Committed`，之后不再发、不再 undo；本机装载从发布循环拆出，失败只记日志并唤醒分片更新。退出重试时仍是 `MaybeSent` 先再判一次：已交 → 插入成功；确认没交 → undo；判不出 → `UNKNOWN_STATUS_OF_INSERT`、留对象、唤醒分片更新 |
| agy M2、openai M4 | 锁实例只核 czxid、释放不原子；`assumeUnlocked` 后 `getPath` 抛错；读 stat 异常时析构按路径删 | 拿锁后核 `ephemeralOwner` = 本会话，记路径、czxid、owner；释放用一笔 `CheckStat(czxid, owner) + Remove`；发布 multi 里也用 `CheckStat + Remove` 删锁，`CheckStat` 报 `ZNONODE` 才是 `QUERY_WAS_CANCELLED`，其它是实例已换、换号重来；先存路径再放弃；读 stat 失败时 `assumeUnlocked`，不按路径删 |
| agy M2、openai M5 | 旧分区散列按 version 删有 ABA | 一笔 `CheckStat(version, czxid) + Remove(version)` |
| openai M5 | 缓存命中当成真实重复 | 缓存命中只在 Keeper 里此刻存在才算重复；缓存每个分片只用一次；只有 Keeper 自己报过的冲突才在节点消失后仍按重复（片名未知） |
| agy M6 | `smt_dedup_conflict_part_name_missing` 失效 | 触发时直接按“片名未知的重复”，不再二次读（同 `ReplicatedMergeTreeSink`） |
| agy M3 | 关机时会话过期回调能重新拉起重启线程 | 照 RMT 在 `flushAndPrepareForShutdown` 里先 reset 回调再停线程；`start()` 检查 `need_stop` |
| agy M4、openai M3 | 无 Keeper 或无副本的 ATTACH 用本机路径占位，在共享盘建目录；恢复期 `LOGICAL_ERROR`；结构不符照样开放写 | 不知道 `path_on_disk` 前不碰共享盘（`initializeSharedDirectory` 只在读到后调用一次，之后核对不变）；每次激活都重读副本、核 `creator_info` 属于本表 UUID、核表根 czxid 没换代、结构**严格**比对，不符就保持只读；`has_metadata_in_zookeeper` 改成 `std::optional<bool>`（同 RMT），只有确认副本不在才算“没有” |
| agy M5、openai M8 | 空 responses 调 `getFailedOpIndex` | 只对有子响应的用户错误定位；其余（如 `ZBADARGUMENTS`）保持 `MaybeSent`，下一轮按 M 判定；`createReplica` 同样加守卫 |
| openai M8 | 析构里 `cancel()` 后 part 已空，undo 不可达 | 先取 part 再 cancel；每个分片记 `sent`，只 undo 从没交给 `commitPart` 的 |
| agy M7、openai M7 | 未拒绝 Ordinary；盘和表 Keeper 不一致；多盘 | 表没有 UUID 就拒绝；存储策略必须恰好一块盘，盘的 `getZooKeeperName()` 必须等于表的 Keeper；读写、冲突核实都用这块盘（`getSharedDisk`） |
| agy M8、openai M2 | 最后一个副本 DROP 与并发 CREATE 竞争；无 Keeper ATTACH 后 DROP 漏删副本 | 照 RMT：一笔 `Remove(replicas) + Create(dropped) + Create(dropped/lock, 临时)` 取得删表权（`ZNOTEMPTY` = 有新副本，保留表）；持锁后**先删 `path_on_disk` 指的共享目录，再删其它节点**，最后一笔删锁、`dropped`、表根；CREATE 遇到 `dropped` 就抢锁把残留删完（中断可恢复）。注销副本时核 `creator_info` 属于本表；`has_metadata` 未知时也连 Keeper 注销。登记副本的 multi 带 `CheckStat(表根 czxid)`，表在中间被删再建会失败 |
| openai M9 | CREATE 登记丢回包后不能识别自己的半成品 | 副本已存在时：`creator_info` 是本表、本服务器，`host` 为空（从未激活）且没有 `is_active` → 接着用；否则 `REPLICA_ALREADY_EXISTS` |
| agy S1 | 会话刚换时立即报只读白耗重试 | 未改：照 RMT 在重试预算内等恢复；`write()` 入口早拒保留 |
| agy S2 | 未开缓存时 `updateCache` 多读 Keeper | 未改：在盘层，交给盘层的修改人 |
| agy S3 | 已交后的 `part` 引用 | 已交后旧对象只用于 PartLog；本机装载的是新对象（注释写明） |
| agy S4 | `columns_version`、`active_replicas` | 已改：取元数据版本；计数前置 0 |
| openai 建议 | 注册文档语法、多余成员、空收尾 | 8 个变体的语法写出各自参数；删去 sink 未用的 `storage_snapshot`；CheckStat 构造只留 `StorageSharedMergeTree::makeCheckStatRequest` 一处；没有分片时不取 Keeper |

两家冲突的取舍：
- DROP 协议：openai 说 SMT 是否用同名 `dropped` 没有证据（只证明路径不同），agy 建议直接复用。按协调要求照 RMT 的 `dropped` 锁做，节点名标【推断】；语义（原子取得删表权、可恢复、清理完前保留 `path_on_disk`）两家一致。
- ATTACH 结构不符：agy 未提，openai 要求不得开放写。按设计 5.7（版本只来自自己的结构）改为严格比对。
- `path_on_disk` 随机 UUID、只读早拒：两家都同意，保留（待用户确认）。

新加回归测试（第四节脚本第 9-11 段）：无 Keeper ATTACH 两轮（只读 → 恢复 → 分片在共享目录、写入可见、共享盘上没有 `store/`）；最后 DROP 与并发 CREATE 5 轮；DROP 后同 UUID 再建得到新目录、旧目录已删、无旧行。只读拒写改为必须是 `TABLE_IS_READ_ONLY`。

没补测的：已交后本机装载失败（要注入盘读失败）；旧目录撞号（要造出同名残留目录）；缓存命中但 Keeper 已无（要 TRUNCATE 或清窗，第 5、7 步）；多分区写到一半取消；锁和散列换代的 ABA（要精确并发）。

外审修改后重跑：`step2-20261216-130432`，100 项全过（原 61 项 + 新 39 项），日志无 `LOGICAL_ERROR`；测试服务器已停。第一次重跑有 1 项失败，是测试脚本的期望值没算上第 1 轮写入的行，改脚本后通过。

注意：这次链接 `clickhouse` 时，构建机上第 1 步的测试进程（`/work/test-official` 的 Keeper 和 s2）正在运行。链接器换的是新文件，已运行的进程不受影响；但它们下次启动会用到这次链接的二进制（含构建机上当时的盘层文件）。

## 十、第 2 轮外审处理（agy、openai，2026-12-16）

| 编号 | 问题 | 处理 |
|---|---|---|
| agy N1、openai 1 | 换号重试会重放残留的改名，必然失败；拿锁后、改名完成前的可重试异常会让下一轮把临时目录当正式片发布 | 一个分片对象**只改名一次**。需要换号时（盘请求失败、锁实例已换、结果未知判为没交）不再改回、不再追加改名：证明没交后删掉对象，用同一块数据**重写**分片（`CommitOutcome::Rewrite`，次数受 `insert_keeper_max_retries` 限制）。新增“已准备好”标志：只有改名和 PreActive 都完成才能直接重发；拿了锁没准备完，目录没变就释放锁重取，目录已变就重写。只有关桶这一种情况沿用原锁、原号、原改名 |
| openai 2 | ZOK 后本地 `transaction.commit()` 抛错会走普通回滚；查到 M 后装载失败仍报成功；对旧对象 prewarm | 两个成功入口共用“已交收尾”：本地提交失败只把本地预登记撤成临时态（不写回滚版本），改从共享树装载；装载失败时报错并写明“插入已提交、本机未装载”，不再静默成功；只有本机提交成功的对象才 prewarm |
| agy N2、openai 3 | DROP 没删到本副本或副本不属本表时仍会删整表；抢删表权没核表实例；锁回包丢失卡死；整表一次删除超大 multi | 注销、抢权都绑定**本表和本副本的实例**（`table_czxid`、`replica_czxid`，ATTACH 未连上 Keeper 时只从属于本表 UUID 的副本学到）；副本已是别的实例、表根已换代都直接返回、不删表；抢权 multi 带 `CheckStat(表根 czxid)`；锁带随机令牌，回包丢失时按令牌和会话认领；抢权后清理中断，下次 DROP 也能接着清；共享目录用 `removeRecursiveWithLimit` 分批删，存在性先清缓存再查；CREATE 1000 次仍冲突就报错，不再落到登记 |
| agy N3 | 同一 multi 里 `CheckNotExists(is_active)` 和删 `is_active` | 删子节点时跳过 `is_active` |
| openai 4 | 首次加载完成前能返回空表或半张表；`relative_data_path` 后台首次写有竞争；激活没绑定刚核过的实例 | 第一次完整加载前读报 `NOT_INITIALIZED`；每轮加载先把所有分片装好，再在一把锁里一次加入；ATTACH 时延后设置目录改在表的排他锁下做；激活 multi 加 `CheckStat(表根 czxid)`、`CheckStat(副本 czxid)` |
| openai 5 | 锁释放失败、读锁 stat 失败后锁没人管 | 释放失败的锁记进表的待释放列表，分片更新任务每轮重试；读 stat 失败时按“路径 + 拿锁会话”释放；czxid 和会话都不知道时不按路径删；M 命中时锁已被提交删掉，直接放弃 |
| openai 6 | 分区父节点不在时缓存命中仍算重复 | 父节点不在时缓存命中不算重复，交给真实拿号判断 |
| openai 7 | `ZBADARGUMENTS` 被当成未明重发；`sent` 置真后到 `commitPart` 接管前有空窗 | 客户端本地拒绝（`ZBADARGUMENTS`）= 没发出，带原错误码和 `max_request_size` 提示直接失败、删对象；`commitPart` 从第一行起整体在 try 里，任何准备阶段的异常都删对象 |
| 取舍 | `dropped` 名标推断、ATTACH 结构不符只读、S1 照 RMT | 两家都接受，保持 |

新加回归：无 Keeper ATTACH 时读表必须报 `NOT_INITIALIZED`（不返回空表）。测试改用私有二进制副本 `/work/test-official-step2/clickhouse`。

没补测的（需要精确故障注入）：拿锁后改名前的可重试异常、本地提交抛错、M 命中后装载失败、两个旧 DROP 加新建登记的窗口、抢锁回包丢失、超大表分批删除。

## 十一、第 3 轮外审处理（agy、openai，2026-12-16）

两家对 openai 前 5 组有分歧（agy 认为已改对）。逐条按代码路径核了，openai 指的场景都可达，全部改了：

| 编号 | 场景是否可达（核实） | 处理 |
|---|---|---|
| agy R3-M1、openai 1 | 可达：`MergeTreeDataWriter.cpp:969` 把分区值 move 给分片，`:827-831` 还可能就地合并块；Rewrite 分支直接把已被消耗的输入再交给 writer，带 `PARTITION BY` 时抛 `Invalid partition key size: 0` | 每个分片保存一份**从未交给 writer 的原始输入**（块和分区值）；每次制片都用它的拷贝（`writePart()`，块深拷贝）；部分去重后更新这份输入。原来 Duplicate 分支补分区值的那行随之删掉 |
| openai 2 第 1 点 | 可达：本地 commit 抛错后 catch 里先格式化日志；`rollbackPartsToTemporaryState()` 也会分配；失败时事务析构走普通回滚 | 已交收尾里先撤本地预登记、再写诊断；撤预登记失败就 `transaction.clear()`，绝不走普通回滚；批量装载（`switchSharedParts`）失败时只把本批已预登记的分片撤成临时态，再清空事务后抛出，下一轮重装 |
| openai 2 第 2 点 | 可达：装载失败或记录已不在时不唤醒更新 | 已交后本机装载失败、或记录已不在（被合并或删除），都 `parts_updater.trigger()` |
| openai 3 第 1 点 | 可达：令牌只在本次栈帧，非 Keeper 异常或回读失败后丢失；CREATE 的 1000 次上限没覆盖“撞锁”分支 | 令牌改为表对象的成员（所有尝试同一个）；抢锁前先看锁是不是自己的；multi 抛**任何**异常后都按令牌和会话回读一次，回读失败则下次尝试再认；CREATE 循环结束后统一检查“表是否已建”，否则报错 |
| openai 3 第 2 点 | 可达：续清用的是新 CREATE 的盘，可能不是旧表的盘 | 删完共享目录后把 `path_on_disk` 置空（同一节点实例），表示“数据已删”；之后任何服务器都可删余下节点。数据未删时，只有盘上确有这个目录的服务器（或表自己 DROP）才继续；新盘上查不到目录不当已删，报错并保留 `path_on_disk` |
| openai 4 | 可达：`MergeTreeData::getStorageSnapshot` 在 `read()` 之前取分片快照 | 改为在 `getStorageSnapshot` 里检查首次加载完成（覆盖 `MergeTreeData` 的同名函数），没完成就报 `NOT_INITIALIZED`；`read()` 里的检查删掉 |
| openai 5 第 1 点 | 可达：入队不唤醒、空闲表 3600 秒才重试；DETACH 后列表丢失；换出后再入队失败会丢剩余项 | 入队即唤醒更新任务；有未释放的锁时按失败退避间隔重试；列表改为原地逐项删除（不整体换出）；停表（`partialShutdown`）前再释放一次，仍失败的逐条记错误日志（锁随它的会话消失） |
| openai 5 第 2 点 | 可达：`lock.getPath()` 在接管前复制，抛错时析构按路径删 | 先把锁移交给 `state.lock` 再取路径 |

残余：停表时仍释放不了的锁只能等会话结束（日志可查）；撤预登记时内存分配失败的极端情况下分片留在 PreActive，需要重挂表。

新加回归（脚本第 5b 段）：`PARTITION BY k % 3` 的表和 `SharedReplacingMergeTree` + `optimize_on_insert = 1` 的表，各在 `smt_commit_write_zk_fail_before_op` 下写入（判为没提交、换号重写），核分区、行和对端可见。

重跑：`step2-20261216-133345`，108 项全过。注意：这次编出的二进制已包含第 3 步写到一半的两段式分片更新（替换了第 2 步的最简加载），第 2 步测试用的就是它。

## 十二、第 4 轮外审处理（openai；agy 已放行，2026-12-16）

| 编号 | 场景是否可达（核实） | 处理 |
|---|---|---|
| 1 DROP 完成标记的崩溃窗口 | 可达：最后一批目录删完、`path_on_disk` 置空前进程退出，之后任何 CREATE 都以“非本表”续清，原盘上查不到目录就抛错，路径永久卡住 | 抢删表权时 `dropped` 节点的值写入共享盘的命名空间（盘的 Keeper 根）。续清者的盘与之相同时，“目录不在”就是已删，照常写完成标记、删节点；不同盘仍报错保留 `path_on_disk`。没有把删目录根和写标记放进同一笔（那要改盘层） |
| 2 CREATE 接管时令牌随对象销毁 | 可达：抢锁回包和回读都失败、或持有者构造失败时，构造异常退出，下一个对象令牌不同，认不回锁 | 令牌改为 `ServerUUID + 表路径`（本服务器、本路径固定）：同一服务器的任何表对象都能认回主会话取得的锁，仍要求锁的 `ephemeralOwner` 是本会话（【推断】）。不按会话单独删锁 |
| 3 锁路径复制失败 | 可达：先移交锁再复制路径，复制失败时用空路径或上一把锁的路径释放 | 路径在锁仍是局部对象时复制：失败则局部锁按路径自删（此刻刚由本会话创建，按路径删是安全的）；成功后一次性交接路径、owner 和锁对象。释放失败的诊断再抛异常时被隔离，不影响进入重试列表 |
| 4 重载已发布片漏掉 PreActive | 可达：`addTempPart` 成功后 `added.push_back` 扩容失败，片留在 PreActive 却不在清理名单 | 修改工作集前先 `reserve`，清理不再分配；重载成功的判据改为“本地有覆盖它的 Active 片”，否则返回失败并唤醒更新 |

新加回归（第 2 步脚本第 12 段）：伪造“数据已删、标记未写”的残留（`dropped` 值为原盘命名空间、目录已删、`path_on_disk` 非空），在同一盘上再建同 UUID 的表：续清完成、得到新目录、无残留标记、新表可写。

## 十三、第 5 轮外审处理：按 RMT 原样重做 DROP（2026-12-16）

按协调要求不再在前几轮的 DROP 上加补丁，删掉了自造的概念（锁令牌 `dropLockToken`、`dropped` 里的盘命名空间、`onDataDiskOfRemoval`、`own_table`、抢锁回包丢失时的认领、注销和抢权时的表/副本 czxid 绑定），改为照 `StorageReplicatedMergeTree::dropReplica`、`removeTableNodesFromZooKeeper`、`createTableIfNotExistsAttempt` 逐段写：

- 最后一个副本：读到 `replicas` 为空后，一笔 `Remove(replicas) + Create(dropped) + Create(dropped/lock, 临时)`；`ZNONODE`/`ZNODEEXISTS` = 别人在删，`ZNOTEMPTY` = 有新副本，都保留表；成功后持锁删表。锁的归属就是会话，会话断了锁自动消失。
- 删表：删其余子节点（跳过 `dropped`），最后一笔带会话检查删 `dropped/lock`、`dropped`、表根；`ZNONODE`、`ZNOTEMPTY` 的处理和日志照 RMT。
- CREATE 遇到 `dropped`：`tryCreate(dropped/lock)`，拿到就清残留，清不完就重来；拿不到就当别人在清。之后才建表。
- 注销副本后照 RMT 把 `has_metadata_in_zookeeper` 置为 false，避免重试时删到新表。

和 RMT 的差别及原因：

| # | 差别 | 原因 |
|---|---|---|
| 1 | 删表时多一步：在删 Keeper 节点之前，删 `path_on_disk` 指的共享目录（`removeRecursiveWithLimit` 分批） | RMT 的数据在本地，`drop()` 先 `dropAllData()` 再删节点；SMT 的数据是所有副本共用的，只能由最后一个副本删。放在删节点前，是为了中断时 `path_on_disk` 还在，下一次 CREATE 能接着删 |
| 2 | 表自己 DROP 时，删目录前核对 `path_on_disk` 仍等于本表当初读到的目录，不等就报错 | 协调要求；防止删到同路径新表的目录。CREATE 清残留时没有“本表读到的值”，不核对 |
| 3 | `drop()` 不调 `dropAllData()` | 同第 1 条：本地对象销毁时不碰共享盘，共享目录只在第 1 条处删 |
| 4 | 注销副本用一笔 multi（`CheckNotExists(is_active)` + 删子节点（跳过 `is_active`）+ 删副本 + `Set replicas`），不是 RMT 的先删 `host`、再分步删 | 设计稿 7.1 的 DROP REPLICA 写法；SMT 副本只有 6 个叶子节点 |
| 5 | 没有 RMT 的 `is_lost`、零拷贝锁路径、`lost_part_count` | SMT 没有这些节点 |

残余（照 RMT 原样带来的，记下）：
- 同一 Keeper 上有两块不同前缀的共享盘时，在另一块盘上 CREATE 清残留，查不到目录就会跳过删目录、删掉 `path_on_disk`，原盘目录成为孤儿（由垃圾清理程序处理）。现有配置每个 Keeper 只有一块共享盘。
- 抢锁的回包丢失时，锁留在活会话上，直到会话结束；这期间该路径不能删完、不能重建（RMT 同样）。

重载 PreActive（openai 5 第 3 条）：
- `switchSharedParts` 出错时，直接遍历本次要加的分片对象，凡是 PreActive 的都撤成临时态。这也覆盖 `addTempPart` 内部已放进工作集后才失败的情况。用预先建好的单元素容器调用，不再分配内存。
- 已发布片重载时，Keeper 里有记录、但本机加载后仍没有覆盖它的 Active 片，就报错（`NO_SUCH_DATA_PART`），不报成功。只有记录已不在（被合并或删除）时才返回成功，并唤醒分片更新。

## 十四、第 6 轮外审处理（openai；agy 已放行，2026-12-16）

| 编号 | 处理 |
|---|---|
| 1 注销副本的防重试时点 | 照 `StorageReplicatedMergeTree::dropReplica` 的顺序（R:1588-1632）：先一笔删副本的叶子节点（核 `is_active` 不在）；**再**置 `has_metadata_in_zookeeper = false`（R:1627-1628）；最后 `tryRemove(副本根)`（R:1630-1631），成功后 `Set replicas`。副本根存在期间同名副本不能登记，所以前一步回包丢失后的重试只会删到本副本剩下的叶子。另外：ATTACH 时副本身份不符（`creator_info` 不属本表、副本 czxid 已换）改为确认“不是本表的副本”（置 false），DROP 时不再注销它；从未连上 Keeper 的表 DROP 前先读副本、核身份、取得目录，不符就不碰 Keeper |
| 2 PreActive 未入索引 | 进入异常清理时**先** `transaction.clear()`（解除普通回滚）；再逐个候选：索引里确是同一对象才经索引撤销，否则（状态已改、未入索引）只把状态改回 Temporary |

重跑：`step2-20261216-142343`，112 项全过。
