# 全项目修复计划审查第 1 轮（2026-12-19）

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md`

依据：

- `verify-agy-full-1-M1-M6.md`
- `verify-agy-full-1-M7-M11.md`
- `verify-agy-full-1-M12-M17.md`
- 当前代码 HEAD `66c851b3b`，官方起点 `6e37833a4`
- 只读审查，未修改代码、未编译、未跑测试。

## 结论

**阻塞：2 项。其余计划项可以放行，但 F3 需要拆成两个独立改动分别设计/验收。**

阻塞项：

1. **F3 的 memo_ids 清理没有把“按 Keeper ctime 判定 bucket、关闭 bucket、分批条件删除、并发 unknown-outcome 读取”写成可执行的完整协议；且不能把 memo 清理与 RMT `clearOldBlocks` 简单并列为同一个 leader 回调。**
2. **F1 的池会话重建方案缺少与现有 `zookeeper_pool_mutex`、槽位 generation、正在使用旧会话的并发关系的具体状态机和验收条件；仅写“逐槽 configChanged/finalize/重建”不足以保证不会让表继续使用旧 session 或重复触发恢复。**

`M9/F7` 本次维持“成立、必须改”，撤回我第 6 块原先的放行判断。具体分析见第 7 节。

---

## 1. F1（M1 热重载）：方向正确，但当前计划不足以直接实施

**方面 1/2；结论：阻塞，需补设计后放行。**

核实记录中最关键的事实成立：`Context.cpp:6294-6315` 的池槽位只在空槽位创建新会话，已有槽位的 `startNewSession()` 沿用旧 `ZooKeeperArgs`；`reloadZooKeeperIfChanged`（`:6626-6645`）目前只替换主会话。`ZooKeeper.cpp:1538-1543` 也说明新 session 会复制旧 args。因此 Keeper 地址热重载后，池槽位继续连旧集群是实际功能缺口。

计划要求在 `reloadZooKeeperIfChanged` 中持池锁，对非空槽位调用 `configChanged`，变化后 `finalize` 并按新配置重建，同时 generation 在原值上递增。方向符合官方已有 reload hook，未另造连接管理器；generation 不得重置为 1 这一点尤其正确。

但计划还缺以下必须明确的边界：

- `finalize`/重建时，槽位中正在被表持有的 `ZooKeeperPtr` 如何处理；不能只替换 vector 中的指针就认为旧 session 已停止。需要核对 `ZooKeeper` 的 session holder 生命周期和 `getPooledZooKeeper` 返回对象的共享关系。
- 槽位 generation 的递增必须是每次实际切换一次，不得在 reload 线程和下一次 `startNewSession()` 各自递增，亦不得出现重建失败却提前发布新 generation。
- 重建失败时槽位应保持可重试状态，不能把旧连接和半初始化的新连接混在一个 slot；表看到 generation 变化后必须走既有 readonly/partialShutdown/重新 activation 路径。
- `SYSTEM RECONNECT ZOOKEEPER` 是否只 finalize 池槽位，还是也立即按当前配置重建，计划中仍写成“可以顺带”，没有定义行为和验收。

建议补充一个明确状态机：在 pool mutex 下摘出旧 slot、标记 generation transition、释放/重建；只有新 session 成功后原子发布新 slot generation；失败则保留空槽位并让下一次获取按新配置建立。至少增加“旧 Keeper 地址下线后，池表在不重启 server 的情况下恢复读写”的测试。

---

## 2. F2（M2 lazy-load proxy）：改法符合官方路径，部分范围需落地核实

**方面 1/2；结论：放行。**

`verify-agy-full-1-M1-M6.md` 已修正触发条件：真正路径是 `lazy_load_tables` 返回 `StorageTableProxy`，而不是 `StorageAlias` 或 `async_load_databases`。`StorageProxy.h:239-241` 的官方注释明确 `castStorage` 是 catalog pointer 转具体 storage 的唯一方式，且 lazy table 需穿过 proxy。

`InterpreterSystemQuery.cpp:1480,2291` 改成 `castStorage<StorageSharedMergeTree>(table, DeferredTable::Load)` 是正确的官方路径，覆盖 RESTART REPLICA、RESTART REPLICAS 的静默跳过和 WAIT LOADING PARTS 提前走基类路径。

计划中对 `SharedMergeTreePartitionCommands.cpp:1232,1377` 只写“同时核对”，没有列入确定改动。这里应在实施前逐一核调用方，确认 source/target 是否可能仍是代理；若可能，应同样用 `castStorage(..., DeferredTable::Load)`。这不单独阻塞计划，因为核对项已明确且不应无条件扩大改动。

---

## 3. F3（M3）：问题成立，当前计划拆分不够；memo 部分阻塞

**方面 1/2/3；结论：阻塞。**

两项问题都真实存在：

- `SharedMergeTreeSink.cpp:642-656,812` 创建 `memo_ids/<bucket>/<memo>`，生产代码没有消费 `shared_merge_tree_memo_ids_remove_timeout_seconds` 的路径；
- `SharedMergeTreeSink.cpp:142` 只用 `replicated_deduplication_window` 作为 dedup 开关，`replicated_deduplication_window_seconds` 没有 SMT 正常清理路径；RMT 的 `ReplicatedMergeTreeCleanupThread.cpp:66-77` 会调用 `clearOldBlocks`。

### 3.1 memo_ids

计划引用设计稿的五步协议是正确方向：关闭 bucket、带版本删除 children、核对同一实例再删 bucket。但实施计划至少要明确：

1. 谁是唯一清理执行者；按表 leader、parts-update leader 还是独立后台组件执行；
2. 如何判断 bucket 已经超过 `shared_merge_tree_memo_ids_remove_timeout_seconds`。用户要求以 Keeper ctime 为准，必须使用 bucket stat/child stat，不能用 bucket 名称的本机时间替代；
3. `resolve_unknown_outcome()` 在读 memo 与 cleaner 关闭/删除 bucket 的竞态如何分类。清理只能针对已经超过保护期且不再允许作为当前 attempt 判据的 bucket；
4. `Set(bucket, closed)`、分批删除 child、删除 bucket 的每一步必须带 `CheckStat`，失败后下一轮重新读，不能把 ZNONODE 或 session error 当作清理成功；
5. bucket child 数量/请求大小限制以及“某一批结果未知”时的保守处理；不能在结果未知时继续删除对象或把 bucket 当空；
6. 新 attempt 选桶必须拒绝 closed bucket，即使系统时钟落后或当前时间桶仍是该 bucket。

当前计划只说“照设计稿 5.3 节已写的 5 步”，不足以作为实现验收协议，因此阻塞。

### 3.2 deduplication_hashes

复用 `ReplicatedMergeTreeCleanupThread::clearOldBlocks` 的方向是官方路径，且该函数是 public static（`ReplicatedMergeTreeCleanupThread.h:34-41`）。但不能直接假定参数和 cache 类型可无缝接入：需要确认 SMT 的 `AsyncBlockIDsCache`、Keeper node layout、logger/cache stats 与该静态函数的前置条件一致。调用方应在一个明确的已有周期/leader 上执行，且只允许一个有效 leader；不能在每个 updater round 让所有副本并发清理。

建议把 M3 拆成：

- M3a memo protocol（必须有独立最小测试：closed、分批、并发 unknown outcome、结果未知）；
- M3b dedup window（复用 `clearOldBlocks`，测试窗口外相同 block 可重新插入，窗口内仍去重，cache 不无界增长）。

---

## 4. F4（M5）：两张 system table 补组件名，放行

**方面 1/2；结论：放行。**

`StorageSystemSharedMergeTreeOutdatedParts.cpp:34-55` 和 `StorageSystemSharedMergeTreeCondemnedParts.cpp:35-61` 在 `getZooKeeper()` 之后继续执行 Keeper 请求；`Context.cpp:6276` 的临时 component guard 已经返回，不能覆盖后续请求。`ZooKeeperImpl.cpp:1740-1747` 在 `enforce_keeper_component_tracking` 下会对无 component request 抛 `LOGICAL_ERROR`。计划建议在两个 `fillData()` 入口设置稳定 component 名，正好接续官方 system table 的做法和 04077 测试。

`StorageSystemVirtualParts`、`StorageSystemSharedMergeTreeFetches` 也直接访问 parts updater，但不直接发 Keeper 请求；可一并补 component name 以保持边界统一，但不应把 F4 范围无依据扩大成更多行为改动。

---

## 5. F5（M7 第 2 点）：atomic，放行

**方面 1；结论：放行。**

`session_lost` 由业务线程 `noteSessionLost()` 写，重启线程在 `runImpl()` 读/清；`StorageSharedMergeTree.h:524` 当前普通 bool，核实记录已经证明存在 C++ data race。改成 `std::atomic<bool>` 是最小、直接且不改变状态机的修复。现有 `exchange(false)` 需保持原子操作；其余读写应统一确认没有复制/引用到普通 bool。

---

## 6. F6（M8）：startup 订阅 callback 的锁协议，放行但需照搬 try_lock 细节

**方面 1/2；结论：放行。**

`StorageSharedMergeTree.cpp:955` 无锁写 `session_expired_callback_handler`，而 `flushAndPrepareForShutdown():983` 持 `flush_and_shutdown_mutex` reset，同一 shared_ptr 并发写确实是 UB。RMT `StorageReplicatedMergeTree.cpp:5987-5999` 是直接官方依据。

按 RMT 采用 `try_lock` 循环、检查 `shutdown_prepared_called/shutdown_called`，获得锁后才订阅，不应改成阻塞 lock，以免在停机持锁路径中形成等待环。计划方向足够，实施时需保留当前表的 return/abort 语义。

---

## 7. F7（M9）：维持成立，撤回第 6 块“放行”

**方面 1；结论：必须改，计划方向正确。**

我对第 6 块的原判断不对。对照当前代码：

- `StorageSharedMergeTree.cpp:1236-1257` 先在 `parts_lock` 下查 `data_parts_by_info`；如果 P 尚未进入本地 parts，放锁后才继续；
- 之后 `:1268` 才查 `parts_updater.isFetching(P)`，`:1270` 读 applied state，`:1276-1279` 可能根据 `applied.partition->mzxid >= moved_zxid` 返回 `NotUsed`；
- `SharedMergeTreePartsUpdater.cpp:1044` 的 `switchPartition()` 先把 `to_add` 放入本地 parts，`:1047` 才 `forgetLoaded()` 删除 fetch registration。

存在如下具体序列：

1. P 已离开 shared virtual view，进入 `outdated_parts` batch，`moved_zxid = B`；本副本仍在追赶，P 正在 fetch，尚未进入本地 parts。
2. `answerOutdatedPart(P)` 在 `:1236-1257` 查不到 P，释放 `parts_lock`，线程暂时停顿。
3. updater 在 `:1044` 把 P 切入本地 parts，随后 `:1047` 删除 fetch registration。
4. SELECT 在此时取得 P 的引用。
5. updater 后续应用越过 B 的 view，P 被切为 outdated；applied partition mzxid 已越过 B。
6. 原先停顿的 `answerOutdatedPart()` 恢复：`isFetching=false`，applied view 已越过 B，因本地表仍被查不到而返回 `NotUsed`。
7. 其它副本也确认后，P 进入 condemned；PartsKiller 删除共享对象，正在读 P 的 SELECT 可能失败。

虽然窗口要求一次加载、切换和完整后续 view round 都发生在问答线程停顿期间，概率低，但安全性质要求“删前确认没有引用”，不能以低概率放行。该 bug 不是 PartsRemover 的最后 multi 能补救的：删除线程只能看到 quorum 结论，无法知道被错误回答的本地 SELECT。

计划建议“先查 updater 状态，再查 parts 表”是正确方向，且不应简单把三把锁套在一起。理由是换入顺序为先 `switchPartition()` 放入 parts、后 `forgetLoaded()`；如果 updater 状态检查没看到 fetch，第二步的 parts 检查仍能看到 P，并由 `isSharedPtrUnique/old_parts_lifetime` 返回 `InUse`。如果 P 不在 parts，才使用第一步的 view/fetch 结论。

实施必须验证两个反向边界：

- updater 状态先检查后，P 被放入 parts：第二次 parts 检查必须以本地引用保护为准；
- P 在第二次 parts 检查前被移出本地 parts：第一步必须已经得到足以回答 `InUse/Unknown` 的安全结论，不能把随后消失误判为 NotUsed。

---

## 8. F8（M11）：锁内复制 Status 字段，放行

**方面 1；结论：放行。**

核实记录的 data race 成立：`StatusPtr` 浅拷贝后，`updateImpl()` 无锁读失败字符串，而 `noteFailure()` 持 `mutex` 原地改写同一对象。把 `latest_fail_*`、`finish_time`、`is_done` 的继承移到替换 `by_znode` 的 mutex 临界区，并从当时的 `by_znode[name]` 复制，既消除 UB，也避免失败信息在替换窗口丢失。不要只给字符串加单独锁而继续共享可变 Status。

---

## 9. F9（M12）：ALTER 顺序修复，放行但要限定 barrier 语义

**方面 1/3；结论：放行。**

核实序列成立：前一个带数据 ALTER 未完成时，后一个纯结构 ALTER 可以提交 metadata；SMT `applyStructure()` 按顺序停在前一个 mutation，而 INSERT 又通过 metadata check/等待上限阻塞，造成大 ALTER 正常超过 `lock_acquire_timeout` 时全表写入失败。RMT 的顺序机制可以作为依据，但不能把所有 mutation 无条件变成用户可见的同步等待。

计划“`getLastUnfinished` 也算未完成的 ALTER 数据变更”应限定为结构版本确实依赖的前序 ALTER mutation，并沿用已有 barrier wait、取消、失败、shutdown 处理。需要测试 `alter_sync=0`、`SYSTEM STOP MERGES`、KILL/failure 和大 ALTER 正常运行四种边界。不能只改一个过滤条件而绕过已存在的 mutation failure/done/killed 语义。

---

## 10. F10（M13.1）：放锁后重新获取最新 metadata，放行但计划必须保留三项冲突检测

**方面 1/3；结论：放行。**

核实的查询级 metadata cache 序列成立：第 21 条放锁等待后，如果仍从 query cache 读取旧结构，可能把本机结构/SQL metadata 回退，且等待期间只改 settings/comment 也可能被覆盖。计划要求 bypass cache/清 cache，并比较结构版本、comment、settings changes，冲突时报 `CANNOT_ASSIGN_ALTER`，符合 RMT/普通 MergeTree 的并发 ALTER 边界。

不能只实现“重取锁后读最新结构”，还必须保留三项一致性比较；否则只修版本号仍会覆盖同版本的 comment/settings。建议把比较对象和进入等待前保存的快照明确列出，避免把无关动态字段也纳入导致误拒。

---

## 11. F11（M16.1）：ZNONODE 触发整轮重读，方向正确但必须有明确上限

**方面 1/3；结论：有条件放行。**

`readSourceParts` 在列出 source 后逐个读取；source 被并发 merge 消费时，ZNONODE 被跳过会使 DETACH/MOVE 丢失合并结果，REPLACE 得到不完整来源。让任一已列出的 source 出现 ZNONODE 时整轮重读，符合 SMT virtual-parts/共享 Keeper 逻辑，也比盲目给 multi 增加高频 `Check(parts)` 更贴近现有路径。

计划写“有上限，用尽报 ABORTED”，但没有给上限、重读前如何 refresh virtual view、以及连续并发合并时的失败语义。实施必须明确：

- 重读包括重新获取 source listing 和对应 Keeper records；
- ZNONODE 只对本轮已列出的记录触发重读，不能把初始不存在误当冲突；
- 达到有限次数后报 `ABORTED`/等价明确错误，不能无限循环；
- 其它 Keeper 硬件错误继续抛，不能归类成 source gone；
- 三个调用方 DETACH/MOVE/REPLACE 都使用同一结果，不允许其中一条继续接受空列表。

这些补充写清后放行，否则属于实现前的条件阻塞。

---

## 12. S1–S4 建议项

- **S1 virtual_parts mutation_version：放行。** `StorageSystemVirtualParts.cpp:61-64` 已解析 intention，`:81` 写 0；写入 `intention.mutation_version` 是直接修正列语义。
- **S2 session_lost 清理：放行。** `setZooKeeper()` 成功切代后清理旧 session_lost 可避免一次重复 restart；需确保不会清掉并发期间产生的新一代丢会话信号，最好与 F1/F5 的 generation/atomic 状态一起设计，不单独拍脑袋清 bool。
- **S3 锁 ZNONODE：放行。** SMT 分区命令不会像 RMT 那样删除别人的 INSERT lock；session loss 导致锁消失时走 `need_rewrite` 换 block number，比报 `QUERY_WAS_CANCELLED` 更符合 SMT 语义。不能把真正的 cancellation 重新误分类为 rewrite；当前代码证据表明分区命令不删该 lock。
- **S4 注释：放行。** 只改注释，不改变 commitCommand 行为。

## 13. 只登记项复核

计划中的 M6-1、M13.2、M14.1、M17.2(1)、M15.2 等“官方/RMT 同样行为”登记结论没有发现需要在本计划中强行修复的依据。M15.1 合并异常、M16.2 DROP/TRUNCATE 哈希清理、M17.1 patch partition、M17.2(2) 等保持登记/后续建议，避免在本轮引入比官方更复杂或更保守的协议。

## 最终结论

**阻塞项：**

1. **F1：池会话热重载需要补全槽位重建/发布/generation/失败状态机和并发验收。**
2. **F3：memo_ids 清理需要补全完整 Keeper 协议和 leader 唯一执行语义；dedup hash 清理要与 memo 清理拆分，并验证 `clearOldBlocks` 前置条件。**
3. **F11：计划虽方向正确，但“有上限”必须给出具体上限和三调用方统一失败语义；在计划层补清后放行。**

**维持成立的 M9/F7：** `answerOutdatedPart()` 先查 parts、后查 updater 的 TOCTOU 窗口真实存在；应按计划先取 updater 状态、再查 parts，不能继续放行。

其余项：**放行（按上述实施条件执行）**。
