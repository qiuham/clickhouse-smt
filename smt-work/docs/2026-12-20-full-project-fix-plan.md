# 全项目审查修复计划（2026-12-20）

来源：agy 全项目审查第 1 轮 `review-agy-full-project-1.md`（17 条必须改）；openai 分块审查 chunk 1–6（报的 5 条必须改核实后只有 memo_ids 一条成立，与 agy M3 重合）。
逐条核实：`verify-agy-full-1-M1-M6.md`、`verify-agy-full-1-M7-M11.md`、`verify-agy-full-1-M12-M17.md`（含触发序列、官方对照、反证）。

## 一、必须改（11 处）

| 编号 | 问题 | 改法（优先官方路径） | 依据 |
|---|---|---|---|
| F1（M1 热重载） | 配置热重载改了 Keeper 地址后，连接池里的会话仍按旧参数重建，旧集群下线后表一直只读 | `reloadZooKeeperIfChanged` 同时按新配置重建池会话；`generation` 在原值上 +1（不能重置为 1，否则表认为会话没换）。只改 Context.cpp 已有的 CLOUD 块 | Context.cpp:6294-6315、6626-6645；ZooKeeper.cpp:1538-1543 |
| F2（M2） | `InterpreterSystemQuery` 两处裸 `typeid_cast<StorageSharedMergeTree*>`，延迟加载库里的代理表被跳过：RESTART REPLICA 误报、RESTART REPLICAS 静默跳过、WAIT LOADING PARTS 提前返回 | 改用官方 `castStorage<StorageSharedMergeTree>(table, DeferredTable::Load)`（StorageProxy.h:239-241 注释写明这是唯一方式）。同时核对 `SharedMergeTreePartitionCommands.cpp:1232,1377` 两处 `dynamic_pointer_cast` 是否同样要改（对照 RMT `replacePartitionFrom` / `movePartitionToTable` 的写法，照 RMT） | InterpreterSystemQuery.cpp:1480,2291 |
| F3（M3） | ① `memo_ids/` 只建不删，官方设置 `shared_merge_tree_memo_ids_remove_timeout_seconds` 0 引用；② `deduplication_hashes/` 永不按窗口淘汰：隔天插入同样一行会被判重复、静默丢掉、却返回成功（RMT 1 小时后可以写） | ① 照我们设计稿 5.3 节已写的 5 步（带版本把桶设 closed → 分批删子节点 → 核对同一实例删桶），保留期用该设置，时间以 Keeper ctime 为准；② 直接复用官方公开静态函数 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`（按 `replicated_deduplication_window` / `_seconds` 淘汰）。两者都由已有的分片更新 leader 后台定期执行，不新开线程 | Sink.cpp:142,642-656,812；MergeTreeSettings.cpp:1613；ReplicatedMergeTreeCleanupThread.cpp:66-77；设计稿 docs/2026-12-16-smt-core-official-design.md:452-457 |
| F4（M5） | `system.shared_merge_tree_outdated_parts`、`condemned_parts` 的 `fillData` 访问 Keeper 但没设组件名；官方测试配置开 `enforce_keeper_component_tracking` 时报 LOGICAL_ERROR，debug 版中止 | 两个 `fillData` 第一行加 `Coordination::setCurrentComponent(...)`（官方同类修复：04077） | 两文件 :34-61 |
| F5（M7 第 2 点） | `session_lost` 普通 bool 被业务线程和重启线程同时读写（UB） | 改 `std::atomic<bool>` | RestartingThread.cpp:66,130,368,380；StorageSharedMergeTree.h:524 |
| F6（M8） | `startup()` 不持锁订阅 `session_expired_callback_handler`，与 `flushAndPrepareForShutdown()` 持锁 reset 同一 `shared_ptr` 并发写 | 照官方 RMT（StorageReplicatedMergeTree.cpp:5987-5999）：`try_lock` 循环 + 停机标志检查后再订阅 | StorageSharedMergeTree.cpp:955,983 |
| F7（M9） | `answerOutdatedPart()` 先查分片表（放锁）再查更新器 fetch 状态，空档里换入的分片会被误答 NotUsed，S3 对象可能在被 SELECT 读时删掉 | 对调顺序：先查更新器状态，再查分片表（换入时先进分片表、后删 fetches，对调后无空档） | StorageSharedMergeTree.cpp:1236-1277；PartsUpdater.cpp:1044,1047 |
| F8（M11） | `updateImpl()` 锁外读 `StatusPtr` 的 `std::string` 失败字段，`noteFailure()` 锁内改写同一对象（UB） | 字段继承挪进 :316 那段锁内，从当前 `by_znode` 拷贝 | Mutations.cpp:226-229,277-281,316,652-658 |
| F9（M12） | 先有带数据的 ALTER（M1，未做完）、后来一条纯结构 ALTER：后者不等 M1，所有副本停在旧结构版本，写入端 `Check(metadata)` 加等待上限 → 全表 INSERT 超时失败。第 8 条登记“只有数据阶段做不完才超时”不对：大表 MODIFY 正常跑超过 120 秒就会触发 | 沿用第 21 条已有的等待：`getLastUnfinished` 也算未完成的 ALTER 数据变更（纯结构 ALTER 也先等前序 ALTER 变更做完），和 RMT ALTER 顺序（AltersSequence）一致 | AlterMutations.cpp:488-490；Mutations.cpp:1040-1044；Sink.cpp:194-197,801 |
| F10（M13.1） | 第 21 条放锁等待后，重取锁读的是查询级缓存里的旧结构，绕过并发 ALTER 检测，本机内存结构和 .sql 退回旧版本；等待期间别人只改设置/注释也会被覆盖 | 重取锁后读不走缓存的最新结构，核对结构版本、注释、设置三样，任一变了就抛 `CANNOT_ASSIGN_ALTER`（与 RMT 并发 ALTER 冲突时的错误码一致） | MergeTreeData.cpp:13046-13066；AlterMutations.cpp:451,503-513,533,588 |
| F11（M16.1） | `readSourceParts` 读来源记录时遇 ZNONODE（被并发合并消费）就跳过：DETACH/MOVE 丢掉合并结果，REPLACE 结果不完整 | 任一记录读到 ZNONODE，整轮重新读（虚拟视图刷新后重来），有上限，用尽报 ABORTED | PartitionCommands.cpp:452,469-472,488-502 |

## 二、建议（这次一起做，改动都很小）

| 编号 | 问题 | 改法 |
|---|---|---|
| S1（M4） | `system.virtual_parts.mutation_version` 恒为 0 | 填 `intention.mutation_version` |
| S2（M7 第 1 点） | 池会话切代可能多重启一次 | :165 `setZooKeeper()` 之后清 `session_lost` |
| S3（M15.3） | 锁节点 ZNONODE 时 INSERT 报 `QUERY_WAS_CANCELLED` | 改走 `need_rewrite` 重试 |
| S4（M16.3） | `commitCommand` 注释与代码不一致 | 只改注释 |

## 三、只登记（不改，写进偏离总账）

M1 重连半条（官方 `SYSTEM RECONNECT ZOOKEEPER` 也不重连辅助 Keeper）；M6-1 等待事务结果不封顶（三家已同意的取舍）；M13.2、M14.1、M17.2(1)（和 RMT 一样）；M14.2（不成立，可顺手补判 `shutdown_prepared_called`）；M15.1 合并发送前异常（窄窗口漏 S3 对象，建议级，留到后续）；M15.2；M16.2（REPLACE/MOVE 顺序同 RMT；DROP/TRUNCATE 先清去重哈希是我们加的，留后续）；M17.1（FORGET 不查补丁分区，RMT 也不查）；M17.2(2)（建议在 multi 里加源表 metadata Check，只拒比源表新的分片，留后续）；M10 旁支：末副本 DROP 中途失败留下整表数据（RMT 同样留骨架），孤儿表清理另议。

不成立：M6-2、M10、M14 `:420`、M15.1 写入、M17.1 硬件错误。

## 四、测试

- 每处改动配一个最小复现（能自动化的进 step 测试脚本）：F3 两项（隔天/窗口外重插成功、memo 桶被清）、F9（慢 MODIFY 后纯结构 ALTER，INSERT 不超时）、F10（等待中并发改设置被拒）、F11（DETACH 与合并并发不丢数据）、F2（lazy_load_tables 库里 RESTART REPLICA）、F4（开组件追踪查两张系统表）。
- 全量 `run_all.sh` 24 组 + 官方 stateless 受影响测试复跑。

## 五、第 2 版修改（计划审查第 1 轮处理）

审查：`review-openai-full-project-fix-plan-1.md`（阻塞 F1、F3、F11）、`review-agy-full-project-fix-plan-1.md`（阻塞 B1 F1、B2 F3、B3 F9）。

1. F1、F3、F11 的可实施细节见 `2026-12-20-full-project-fix-plan-detail.md`，要点：
   - F1（含 agy B1）：只用主会话 `configChanged` 判断一次（池槽位路径带 `/pool_N`，逐槽比较会每次热重载都误判）；变了就清空全部槽位，旧会话在锁外关闭，新会话下次取时按新配置建；generation 只在建出新会话时 +1；建失败槽位保持空、generation 不变。锁顺序：先放 `zookeeper_mutex` 再取 `zookeeper_pool_mutex`。更正：池代码不在 `#if CLICKHOUSE_CLOUD` 块内。
   - F3 拆两项。F3a：直接调官方 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`（布局、节点名、ctime 用法一致，无需适配），由已有 `OutdatedPartsQuorumThread` 在本副本为分片更新 leader 时执行，周期 `cleanup_delay_period`；测试按官方语义在过期后再插新块（clearOldBlocks 以最新块 ctime 为“现在”）。F3b（含 agy B2）：照设计 5.3 五步，时间只用 Keeper（ctime / mtime），不用本机时钟；关桶、删子节点、删桶都带 version + czxid 核对；保留期 `shared_merge_tree_memo_ids_remove_timeout_seconds` 必须远大于一次 INSERT 从提交到核对的最长时间（约 230 秒）；按 `cleanup_delay_period` 节流，leader 失效时清空节点缓存。
   - F11：读到 ZNONODE 整轮重读（不需刷新虚拟视图，重读 Keeper），上限沿用本文件已有 1000 次，用尽报 `ABORTED`；区分分区不存在与具体记录不存在。测试用并发压力，不新造故障点。
2. F5 更正字段名：数据竞争的是 `is_readonly_metric_set`（StorageSharedMergeTree.h:524），改 `std::atomic<bool>`。
3. F10 补：`:451` 和 `:508` 两处都 `bypass_metadata_cache = true`。
4. F2 补：`SharedMergeTreePartitionCommands.cpp:1232,1377` 两处 `dynamic_pointer_cast` 一并改 `castStorage`（agy 放行）。
5. 新增 F12（agy 反证升级 M17.1 补丁半条）：`forgetPartition` / 空分区自动清理删 `block_numbers/<p>` 前检查并清理 `parts/patch-*-<p>`，否则同名分区重建后新块 0 会被残留旧补丁改坏。
6. F9 待用户定方案（三家一致推荐方案 2，见 `2026-12-20-f9-options.md`、`review-openai-f9-options.md`、`review-agy-f9-options.md`）。方案 2 的完整内容：
   - 写入端去掉 `Check({table}/metadata)`、`convertToCurrentStructure`、`waitForStructureChange` 调用；
   - 护栏 a：发布新分片的 multi 带 `CheckStat(replicas/<本副本>/metadata_version)`，并核对该节点值 == 分片结构版本；ZBADVERSION 慢路径按 agy 第 2.2 点处理（值 ≤ 分片版本则重读重发；更大则核对 `alter_version > 分片版本` 的 ALTER 记录还在、带 CheckStat 提交，已截断报 ABORTED）；
   - `truncate()` 读序改为 replicas/*/metadata_version → parts/ → outdated_parts/；
   - 覆盖所有发布新分片的路径：普通 INSERT、patch/轻量更新、ATTACH/REPLACE/MOVE（后三者保留现有 `{table}/metadata == local` 检查，登记为和 RMT DDL 一致的边界）；
   - 窗口 1：表级 ALTER 变更（alter_version != -1）不按分区 block_numbers 索引，按 `part_metadata_version < alter_version <= params.metadata_version` 全表生效，防止新建/FORGET 重建分区的旧结构分片漏掉 RENAME/DROP COLUMN；
   - 窗口 2：轻量更新补丁的 `PartRecord.metadata_version` 用实际生成用的本地结构版本，不用 Keeper `{table}/metadata`；
   - 第 8 条“INSERT 等结构版本”和设计 O4-4 撤销，偏离总账同步更新。
7. 新增 F13（官方 stateless 最终复跑 01646，我们的错）：`SYSTEM RESTART REPLICAS` 并行对每张表调 `doRestartReplica(..., throw_on_error=false)`，官方语义是出错只记 Warning、跳过该表（同函数里 “Cannot RESTART REPLICA {}: ...” 的写法）。我们 CLOUD 块里的 SMT 分支（InterpreterSystemQuery.cpp:1478-1484）不看 `throw_on_error`，遇到并发 DROP 正在停的表，`restartReplica` 抛 `ABORTED`（SharedMergeTreeConsistency.cpp:271），`pool.wait()` 把它抛给整条查询。改法：`throw_on_error == false` 时只捕获这一种 `ABORTED`，照官方写法记 Warning 并返回 nullptr；其它异常照旧抛出。和 F2 同一处一起改。
8. stateless 最终复跑里另有约 24 个“只 SMT 失败、未登记”的测试（报告第十二节）：03100_lwu_13/14/15/16/28（读行数超 2000 万上限）、03254/03272/03277（mark 缓存预热数量）、03305_rename、03920_restart_replica_digest_mismatch 等。在实现这批修复的同时逐个查根因，是我们的错就加进本计划（F14 起编号），不是就登记。

## 六、第 3 版修改（计划审查第 2 轮处理）

审查：`review-agy-full-project-fix-plan-2.md`（F1、F2、F3a/b、F5、F10、F11 放行；阻塞 F12、F9 方案 2 三处细节）；openai 第 2 轮未回。

1. F12 改为 agy 第 2 轮 B1 的做法：
   - `cleanupEmptyPartitions`：原分区 `<p>` 下任一 `parts/patch-*-<p>` 或 `block_numbers/patch-*-<p>` 非空时，本轮跳过该分区；补丁由已有的 `OutdatedPartsQuorumThread::cleanupUnusedPatches`（经 `outdated_parts/` + `locked_by` 检查）回收，全空后再删原分区，沿用已有 `Check(parts, parts_root_stat.version)`。
   - `forgetPartition`：先读 `parts` 和 `parts_root_stat`；有非空补丁分区时报 `CANNOT_FORGET_PARTITION`，不裸删；删除 multi 补 `Check(parts, parts_root_stat.version)`。
2. F9 方案 2 细节：
   - 快路径：`replicas/<本副本>/metadata_version` 的值 `<=` 分片结构版本（不是 `==`），并在同一 multi 里 `CheckStat` 该节点 version。`<=` 覆盖 applyStructureVersion 改了内存、还没写节点的空档。
   - 慢路径（CheckStat 失败）：重读节点。值仍 `<=` 分片版本 → 用新 stat 重发。值 `>` 分片版本（本副本已应用更新的结构）→ 不提交这个分片，撤掉它的对象，用本副本当前结构把块转换后重写再提交（沿用现有 `convertToCurrentStructure`，去掉其中的 `waitForStructureChange`：新结构已在本地生效，无需等待）。
     这样不新增 Keeper 节点。agy 提的 `max_truncated_alter_version` 计数节点没有官方痕迹，属自造；本做法只在“本副本结构已前进”时重写，分片永远不会以比本副本节点值更旧的版本发布，截断（读序 replicas → parts → outdated_parts）看到的最小副本版本已覆盖它。请两家确认这个替代是否闭环。
   - 补丁（SinkPatch）发布也走护栏 a（与普通 INSERT 一致）；补丁 `PartRecord.metadata_version` 用生成补丁时的本地结构版本。
   - 窗口 1 实现时，`Snapshot::getColumnsChangedOnFly()`（SharedMergeTreeMutations.cpp:119-128）也遍历表级 ALTER 变更，并排除 `is_killed`。
3. 小同步：F1 锁顺序文字以 detail.md 为准（先放 `zookeeper_mutex` 再取 `zookeeper_pool_mutex`）；F3a 非 leader / `stop()` 时清空 `cached_stats_for_deduplication_hashes`；F3b 时间判据统一为“桶内最大 ctime”（detail.md:246）。
4. openai 第 2 轮（`review-openai-full-project-fix-plan-2.md`）处理：
   - F1：采纳。主会话重建抛异常时也必须清空池槽位：先清池（锁外关旧会话），再重建主会话；或清池放进 SCOPE_EXIT。
   - F3a：不采纳。“clearOldBlocks 只核对 version、分不清删后同名重建的哈希”是官方 RMT 一直的行为，照官方，不比官方保守；登记为和官方一致。
   - F12：采纳。检查补丁和删原分区之间可能有新补丁建出：删除 multi 里对 `parts` 根节点做 CheckStat（cversion 不变 = 子节点集合没变），对 `block_numbers` 下相关节点同理。
   - F9 反例（截断扫完分片后，旧版本分片带 ALTER 条目 CheckStat 发布）：针对的是 agy 第 2 轮的慢路径，第六节第 2 点已不用该做法。当前做法的论证：截断读序 replicas → parts → outdated_parts。截断要删 vN，必须先读到所有副本节点值 ≥ vN；副本 R 发布 v<N 的分片要求提交时 R 节点值 ≤ 分片版本且 version 未变。若 R 的提交在截断读 R 节点之前，分片在截断扫 parts 时可见，挡住截断；若在之后，R 节点值已 ≥ vN，提交的 CheckStat 或值判据失败，走重写。
   - F9 离线副本窗口：采纳，确为漏洞。截断现在只看在线副本（SharedMergeTreeMutations.cpp:946-949 `if (replica.active)`）；离线副本 R 停在 v0 时 v1 可被截断，R 首次激活时结构由更新线程在激活后补（RestartingThread.cpp:222-231 注释），期间可写 v0 分片。改法：截断按全部副本（含离线）的 `metadata_version` 取最小值，删掉 `if (replica.active)` 一行。照 RMT：离线副本一直留住它没处理的日志，直到被标记丢失或删除。代价：坏了但没删的副本让 ALTER 记录一直留在 Keeper，直到 SYSTEM DROP REPLICA。不新增 Keeper 节点。
   - 补丁基表版本：同第六节第 2 点，补丁记录用生成时的本地结构版本，发布走护栏 a。
5. agy 第 3 轮（`review-agy-full-project-fix-plan-3.md`）放行，编码必守：
   - `convertToCurrentStructure` 取当前结构必须 `bypass_metadata_cache = true`（SharedMergeTreeSink.cpp:197），否则默认 `enable_shared_storage_snapshot_in_query = 1` 下反复取到缓存旧版本。
   - SinkPatch 护栏 a 的 ZBADVERSION 分支（SharedMergeTreeSinkPatch.cpp:420-433）：重读值仍 `<=` 补丁版本 → 更新 stat 重发、不删对象；`>` → 删补丁对象，绕过缓存重算（`retryLightweightUpdateOnce`）。
   - 更正第六节第 3 点笔误：F1 锁顺序以 detail.md:53-80 为准——先取 `zookeeper_mutex` 读配置并立刻释放，再取 `zookeeper_pool_mutex`，两锁不同时持有。
   - agy 复核第六节第 4 点放行（F1、F3a、F9 离线副本、F12），另加编码必守：F12 的 `parts` 根 CheckStat 同时核 `version` 和 `cversion`（往已存在的空补丁分区发补丁只改根 version，SharedMergeTreeSinkPatch.cpp:228）；`forgetPartition` 重试条件把 `ZBADVERSION` 也纳入（PartitionCommands.cpp:1161，现只重试 `ZNOTEMPTY`）。

## 七、第 4 版修改（openai 第 3 轮 `review-openai-full-project-fix-plan-3.md`）

openai 撤回旧反例，认可已登记副本（含离线）的截断读序和发布护栏；F1、F12、F3a 放行。新提 2 个 F9 阻塞，核实都成立：

1. 新副本首次注册：读到 v0 后暂停，其它副本做完 ALTER 并截断，新副本仍注册 v0。改法照 RMT `createReplica`：注册 multi 里 `Check({table}/metadata, 读到的 version)`，失败重读重试。
2. 长 INSERT 跨 ALTER 的块转换缺历史：块按 v0 写，期间 RENAME a→b（v1，有记录）、再 ADD a（v2，纯结构无记录）；本副本应用 v1、v2 并把节点推到 v2 后，v1 记录可被截断；慢路径转换只剩 ADD a，旧 a 值被当成新 a 列。现有设计（convertToCurrentStructure）也有这个洞。
   改法（取代第六节第 2 点的慢路径，整段删除块转换）：
   - 本副本“结构版本节点前推”推迟到用更旧结构的写入都结束之后。写入（普通 INSERT、补丁）开始时在内存登记所用结构版本（`std::multiset<Int32>` + mutex，RAII 注销）。`applyStructureVersion` 照常立即应用本地结构，但写 `replicas/<本副本>/metadata_version` 只写到 min(新版本, 仍在登记的最旧写入版本) 为止；登记清空后由 parts updater 下一轮补写到本地版本。
   - 推论：写入登记 v0 期间本副本节点值 ≤ v0，截断删不掉 > v0 的 ALTER 记录；分片以 v0 发布，之后按分片版本补 ALTER（读 AlterConversions、合并和变更），和 RMT 一样写入端不转换块。
   - 发布护栏 a 保留（节点值 ≤ 分片版本 + CheckStat）。CheckStat 失败时重读：值仍 ≤ 分片版本 → 用新 stat 重发；值 > 分片版本（按上面的规则不会发生）→ 撤对象报 `LOGICAL_ERROR`。
   - 删除 `convertToCurrentStructure`、`waitForStructureChange` 在写入端的调用、`getAlterCommands` 若无其它调用方一并删除；补丁（SinkPatch）不再需要“结构前进时重算”。
   - 代价：`alter_sync=2/3` 等副本结构版本时，要等该副本上用旧结构的长写入结束（期间超时照现有 `replication_wait_for_inactive_replica_timeout` 语义报错）。登记为偏离。
   - 依据：RMT 写入端不转换块（ReplicatedMergeTreeSink 用查询开始的结构快照写分片，分片带版本，读和合并时补）；本副本节点推迟前推是为在 SMT 共享截断下保住记录，属推断，无官方痕迹。

## 八、第 5 版修改（openai 第 4 轮、agy 第 4 轮）

两家第 4 轮同指两处真实漏洞：① 写入登记晚于 InterpreterInsertQuery 取结构快照，节点值 > 分片版本是正常并发；② 节点推迟前推时本地 .sql 已是新结构，崩溃重启后 `loadReplicaFromKeeper` 按节点值给新结构标旧版本。agy 给的补法（同锁保护已发布版本、重启比对 .sql 与 mutations 条目）可行但越补越复杂。改为更简单的做法，取代第七节第 2 点：

1. 不推迟节点、不做写入登记、写入端不转换块（`convertToCurrentStructure`、写入端 `waitForStructureChange` 调用删除）。`replicas/<本副本>/metadata_version` 照现有逻辑随 applyStructureVersion 写。
2. 发布护栏 a：发布新分片（普通 INSERT、补丁）的 multi 带 `CheckStat(replicas/<本副本>/metadata_version, 准备时读到的 stat.version)`，并要求准备时读到的节点值 ≤ 分片结构版本。
3. 提交前或 CheckStat 失败后重读节点：值 ≤ 分片版本 → 用新 stat 重发；值 > 分片版本（本副本在这次写入期间应用了更新的结构）→ 撤掉该分片对象，报 `ABORTED`（“The structure of the table changed during the insert; retry”），什么都没提交，客户端可重试（带去重 token 安全）。补丁同样：撤补丁对象，走已有 `retryLightweightUpdateOnce` 重算或报 `ABORTED`。
4. 闭环论证：分片只在“提交时本副本节点值 ≤ 分片版本且节点未变”时发布；截断读序 replicas（含离线）→ parts → outdated_parts，要删 vN 必须先读到所有副本节点 ≥ vN；若发布在读之前，分片在扫 parts 时可见并挡住截断；若在之后，节点已 ≥ vN > 分片版本，CheckStat 或值判据失败。重启无版本错标问题（节点与本地结构同步写，同现状）。第 4 轮两处漏洞都不存在。
5. M12 场景不受影响：长 ALTER 数据阶段期间各副本节点停在 v1，INSERT 快照 v1、分片 v1，节点 v1 ≤ v1，照常成功；只在本副本恰好在一次写入期间应用新结构时，这次写入失败一次。
6. 偏离登记：RMT 这种情况写入成功（分片带旧版本，读时补）；我们报可重试错误。理由：SMT 共享截断下，要成功就得证明转换历史完整（openai 第 3 轮反例），代价是第七节那套机制。step8 第 14、25 节（写入跨 ALTER）改为断言“成功或可重试的 ABORTED，且无部分提交、数据正确”。
7. createReplica（agy B3）：注册 multi 插 `Check({table}/metadata, version)`，`failed_op` 改用具名索引；失败重读后重调 `checkTableStructure(..., true)` 再试，次数上限照文件里已有循环。
8. 文案更正：`alter_sync=2/3` 等在线副本时受 `max_execution_time` / KILL QUERY 约束，`replication_wait_for_inactive_replica_timeout` 只管离线副本（第七节代价一条随第七节作废）。

## 九、stateless 未登记失败排查新增（`2026-12-20-stateless-unregistered-triage.md`）

23 个：A 我们的错 9 个（其中 02515 即 F3a），B 改写局限 12 个，C 官方也一样 1 个（02888），D 偶发 1 个（04413）。B、C、D 进偏离总账。新增：

| 编号 | 测试 | 问题 | 改法（照官方） |
|---|---|---|---|
| F14 | 01148 | SMT RENAME 不查改名限制：路径里展开过 `{database}`/`{table}` 的表 RMT 拒绝改名，SMT 直接改 | 照 StorageReplicatedMergeTree.cpp:7585-7619 加同样检查（StorageSharedMergeTree.cpp:1452-1456） |
| F15 | 03234 | 删表后不删 `/clickhouse/tables/<uuid>` 这一级空祖先节点 | 照 RMT :1792-1799 调 `dropAncestorZnodesIfNeeded`（StorageSharedMergeTree.cpp:879 后） |
| F16 | 03254_attach_part_order | ATTACH PARTITION 按目录列出顺序挂分片，不排序、不去掉被覆盖分片 | 照 MergeTreeData.cpp:10170-10216 的排序和去覆盖（PartitionCommands.cpp:1192-1221） |
| F17 | 03254_prewarm、03272 | 表启动后不预热 mark/主键缓存 | 首次载入分片后调 `prewarmCaches`，同 RMT :594 |
| F18 | 03277 | 合并提交后不把新分片 mark 放进缓存；过时分片缓存到 `old_parts_lifetime` 才清 | 前者照 MergeFromLogEntryTask.cpp:408,497-508；后者在 switchSharedParts（:1921 前）调 `unloadPrimaryKeysAndClearCachesOfOutdatedParts()` |
| F19 | 03305_rename | 完成的 ALTER 变更仍计入 `active_on_fly_metadata_mutations`（Mutations.cpp:192-200） | 完成的 ALTER 只在本副本工作集里还有结构版本低于它的分片时才计数（RMT 按本副本分片计，ReplicatedMergeTreeQueue.cpp:2568,2632） |
| F20 | 01593 | 被 KILL 的变更永远 `is_done=0`（Mutations.cpp:312 跳过被杀记录） | 依据官方 `is_killed` 列说明（StorageSystemMutations.cpp:107-111：“被别的长变更挡着时 is_done 可能长时间为 0”）：被杀记录前面没有未完成变更、本副本也没在跑它的分片变更时标 `is_done=1`；truncate 已把完成或被杀当可截断，不改 |

另记（推断，不改）：每次插入前对 `_blob_manager/dead` 做一次 Exists（占 Keeper 请求 25%），以后可加几秒缓存；SMT RESTORE 不用传入的 Keeper 重试设置（StorageSharedMergeTree.cpp:2920），小偏离登记。

## 十一、第 6 版修改（openai 第 5 轮 `review-openai-full-project-fix-plan-5.md`；agy 第 5 轮已放行）

1. 重启贴错版本（现状就有的窗口）：applyStructureVersion 先写本地 .sql、后写 `replicas/<r>/metadata_version`，两步之间崩溃，重启后 `loadReplicaFromKeeper`（StorageSharedMergeTree.cpp:624-631）按节点值给新结构标旧版本。改法（agy 第 4 轮 B2 的比对法，只在启动时做）：节点值 < `{table}/metadata` 版本时，比对本地结构与 Keeper `{table}/metadata`+`columns`，一致就标 Keeper 版本；否则比对 `mutations/` 里 `alter_version ∈ (节点值, Keeper 版本]` 带 `metadata_str` 的条目，一致就标该版本；都不一致时不再标节点值：选择第一条未完成 ALTER 自身或最新公共结构作为可达目标 T，需要替换 .sql 时延后激活，待库就绪后落盘并按实例 CAS 补写（详见第十八节）。比对在激活（开放写入）之前完成；标出的版本高于节点值时顺手把节点补写成该值。
2. `ABORTED` 语义收窄：一条 INSERT 按分片逐个提交，已提交的分区不回滚（与 RMT 一致）。报错文案改为 “The structure of the table changed during the insert; this part was not committed and the insert can be retried”，不说整条未提交。step8 第 14、25 节断言改为：允许匹配该文案的 ABORTED（其它错误为 0）；失败的那次用同一去重 token 重试一次；最终两副本行数精确等于预期且无重复、列值正确、LOGICAL_ERROR 为 0。
3. 补丁（SinkPatch）遇结构前进：直接撤补丁对象报 `ABORTED`，不走 `retryLightweightUpdateOnce` 重算。

## 十二、第 7 版修改（agy 第 6 轮 `review-agy-full-project-fix-plan-6.md`：第十一节、F14–F17 放行）

1. F18 调用点更正：`unloadPrimaryKeysAndClearCachesOfOutdatedParts()` 放在 `forgetOldOutdatedParts()`（StorageSharedMergeTree.cpp:1918-1923），不放 `switchSharedParts`（后者持 parts 写锁，该函数内部取读锁，会死锁）。`addMarksToCache` / `moveIndexToCache` 只在 Keeper 提交成功、分片改成最终名之后调用。
2. F19 改法更正：`rebuildLocked()` 只计 `!is_done && !is_killed`；`StorageSharedMergeTree::getMutationCounters()` 先在 parts 锁下算本副本 Active 分片最小结构版本、放锁，再调 `mutations.getCounters(min_local_part_metadata_version)`，在 mutations 锁内叠加 `is_done && !is_killed && isAlterMutation() && alter_version > min_local_part_metadata_version` 的条数（不在 mutations 锁内取 parts 锁）。
3. F20 补：`waitForMutation()`（SharedMergeTreeMutations.cpp:692-704）判断顺序改为先 `is_killed`（抛 UNFINISHED “Mutation ... was killed”）再 `is_done`，否则被杀变更标 done 后会被当成功；本地被取消的变更任务退出后调 `parts_updater.trigger()`，避免等下一轮。注意这改动了 stateless 第 21 条定的顺序（is_done → is_killed → latest_fail_reason），理由：F20 之后被杀变更也会 is_done=1。
4. F16 一并照官方对 ATTACH 中被跳过的目录做 `inactive_` / `ignored_` 改名容错（agy 建议）。

## 十三、第 8 版修改（openai 第 6 轮 `review-openai-full-project-fix-plan-6.md`：F14、F17、F18、F19、第十一节 ABORTED 部分放行）

1. F9 重启比对（第十一节第 1 点）更正：不先匹配最新结构。按版本从小到大，在 `alter_version ∈ (节点值, Keeper 版本]` 带 `metadata_str` 的条目里找第一个与本地结构一致的版本；都不一致再比对 Keeper 最新 `{table}/metadata`+`columns`；仍不一致时不再标节点值，而是延后激活到可证明目标 T（未完成 ALTER 自身或最新公共结构），详见第十八节。取最低匹配版本：结构往返（UInt64→UInt32→UInt64）时不会跳过中间未完成的 ALTER；标低了只会让更新线程把后面的版本再应用一遍（幂等）。
2. F15 更正：`dropAncestorZnodesIfNeeded` 只在 DROP 路径调用（照 RMT），CREATE 清理残留表时调用的删除函数不删祖先节点。实现时把调用放在 drop 入口，不放进共用的删除函数。
3. F14：通过官方虚函数 `checkTableCanBeRenamed` 接入（StorageSharedMergeTree 覆盖它），照 RMT 实现。
4. F16、F20：同第十二节第 3、4 点（`inactive_` 改名、waitForMutation 先判 killed）。
5. agy 第 7 轮（`review-agy-full-project-fix-plan-7.md`）整份放行，编码必守：F9 重启比对从小到大扫 `(节点值, Keeper 版本]` 时，遇到第一条未完成且未被杀的 ALTER 变更 `v_stop`，比对完它就停，不再比对更高版本和 Keeper 最新结构；区间内没有未完成 ALTER 变更时才比对 Keeper 最新结构。

## 十、第 1 批实现记录（2026-12-20，北京时间）

工作区 `ClickHouse-official`（分支 smt-official，HEAD 66c851b3b），未提交。F9 没做；`SharedMergeTreeSink.cpp` 的结构版本检查没动。

| 编号 | 改了哪些 文件:函数 | 和计划不同之处及理由 |
|---|---|---|
| F1 | `Context.cpp:Context::reloadZooKeeperIfChanged`：用主会话的 `configChanged` 判断；变了就在 `zookeeper_mutex` 内再取 `zookeeper_pool_mutex`，把全部槽位的会话取出、槽位置空；旧会话由 `SCOPE_EXIT` 在锁外 `finalize`（主会话重建抛异常也执行，openai 第 2 轮）。`Context.cpp:Context::getPooledZooKeeper`：持 `zookeeper_mutex` 复制配置，拿到 `zookeeper_pool_mutex` 后再放主锁；空槽位建会话 `generation = 1` 改 `++generation`。`Context.h` 注释 | 读配置那一行用 `TSA_SUPPRESS_WARNING_FOR_READ`：`std::unique_lock` 不被线程安全分析识别，编译报错。没写自动测试（计划的 TCP 转发测试没做） |
| F2 | `InterpreterSystemQuery.cpp:doRestartReplica`、`waitLoadingParts`：`typeid_cast` 改 `castStorage<StorageSharedMergeTree>(table, DeferredTable::Load)`。`SharedMergeTreePartitionCommands.cpp:replacePartitionFrom`、`movePartitionToTable`：`dynamic_pointer_cast` 改 `castStorage`，加 `StorageProxy.h` | 照 RMT（`:9578`）锁和元数据仍取自原 `source_table`/`dest_table` 指针，没改成解包后的指针（agy 第 1 轮建议传解包指针；RMT 本身不这样做） |
| F13 | `InterpreterSystemQuery.cpp:doRestartReplica` 的 SMT 分支：`restartReplica` 抛 `ABORTED` 且 `throw_on_error == false` 时记 Warning “Cannot RESTART REPLICA …”，返回 nullptr；其它异常照旧抛 | 无 |
| F3a | `OutdatedPartsQuorumThread.cpp:runImpl`：本副本是分片更新 leader 时调官方 `ReplicatedMergeTreeCleanupThread::clearOldBlocks(…, "deduplication_hashes", …)`；不是 leader 时清缓存；`stop()` 在 `deactivate()` 后清缓存。`.h` 加缓存成员 | 位置在截断变更块之后、outdated 检查提前返回之前，和 detail 一致 |
| F3b | `SharedMergeTreeSink.cpp`：加常量 `MEMO_BUCKET_CLOSED`，加 `SharedMergeTreeSink::clearOldMemoIds`（列桶、分批读、最大桶 ctime 当“现在”、`CheckStat(version,czxid)+Set(closed)` 关桶、每批 `CheckStat(关闭版本,czxid)` + 删子节点（支持 TRY_REMOVE 时用它）、最后 `CheckStat + Remove(关闭版本)` 删桶）。`.h` 声明。`OutdatedPartsQuorumThread.cpp:runImpl` 另一个独立 try 调它 | 值既不是 open 也不是 closed 的桶跳过（不认识的值不动）。保留期负数按 0 处理，标 [推断] |
| F4 | `StorageSystemSharedMergeTreeOutdatedParts.cpp:fillData`、`StorageSystemSharedMergeTreeCondemnedParts.cpp:fillData`：第一行 `setCurrentComponent` | 无 |
| F5 | `StorageSharedMergeTree.h:is_readonly_metric_set` 改 `std::atomic<bool>`；`SharedMergeTreeRestartingThread.cpp` 三处 `std::exchange` 改 `.exchange` | 无 |
| F6 | `StorageSharedMergeTree.cpp:startup`：照 RMT `try_lock` 循环 + 停机检查，持 `flush_and_shutdown_mutex` 订阅 | 停机时 `return`（不抛 `TABLE_IS_DROPPED`），保留原语义（agy 第 1 轮同意） |
| F7 | `StorageSharedMergeTree.cpp:answerOutdatedPart`：先算更新器的结论（fetch、已应用视图），再查本地分片表；本地有就按本地，没有就用前者 | 无 |
| F8 | `SharedMergeTreeMutations.cpp:updateImpl`：4 个失败字段的继承挪进替换 `by_znode` 的 `mutex` 临界区，从当时的 `by_znode[name]` 拷贝 | `is_done`、`finish_time` 仍在锁外继承：它们只由 `updateImpl` 写（`update_mutex` 串行），且后面的 `done_now` 判断要用；只挪会被 `noteFailure` 并发写的字符串字段 |
| F10 | `SharedMergeTreeAlterMutations.cpp:alter`：循环头 `current_metadata` 和等待后 `metadata_after_wait` 都 `bypass_metadata_cache = true`；等待后核对结构版本（对进入时版本）、注释、设置（对等待前 `current_metadata`），任一变了抛 `CANNOT_ASSIGN_ALTER` | 注释、设置和“等待前这一轮读到的”比，不和查询开始时的快照比：否则同一条 ALTER 第一轮已在本地改了设置、multi 因变更版本失败重来后又等待，会误报冲突。报错文字改为 “The structure, the settings or the comment … changed” |
| F11 | `SharedMergeTreePartitionCommands.cpp:readSourceParts` 返回 `std::optional`；已列出的记录读到 `ZNONODE` 记日志 “went away while it was read” 并返回空；其它非 ZOK 抛。`dropPartitionById`（DETACH）、`replacePartitionFromById`、`movePartitionToTable` 收到空值 `countRetry(); continue;`；三处用尽报 `ABORTED` “the partition kept changing …” | DROP PARTITION 和 DETACH 共用一个报错句，DROP 也换成新文字 |
| F12 | `ReduceBlockingPartsTask.{h,cpp}`：加静态 `findNonEmptyPatchPartition`（先 `getChildren(parts, &根 stat)`，再列 `block_numbers`，查 `patch-*-<p>` 两处是否非空）。`cleanupEmptyPartitions`：原分区有非空补丁分区就本轮跳过；删除 multi 的 `parts` 根检查改为 `CheckStat(version + cversion)`，根 stat 每个分区重新读。`forgetPartition`：有非空补丁分区报 `CANNOT_FORGET_PARTITION`；multi 加 `CheckStat(parts, version, cversion)`；重试条件加 `ZBADVERSION`。`StorageSharedMergeTree::makeCheckStatRequest` 加可选参数 `cversion` | 无 |
| S1 | `StorageSystemVirtualParts.cpp:fillData`：意图行填 `intention.mutation_version` | 无 |
| S2 | `SharedMergeTreeRestartingThread.cpp:runImpl`：`setZooKeeper()` 后 `session_lost = false` | 无 |
| S3 | `SharedMergeTreeSink.cpp:commitPart`：块号锁核对 `ZNONODE` 改走 `need_rewrite`（记 INFO 日志），删掉不再用的 `QUERY_WAS_CANCELLED` 声明 | 无 |
| S4 | `StorageSharedMergeTree.cpp:getZooKeeperAfterFence`、`.h` 声明处只改注释 | 无 |

测试（smt 工作区，release 构建，第 1 批二进制，`/tmp/smt/work/test-official-step2`，2026-12-20 07:2x–10:xx）：

- 新脚本 `test/fix-full/fixfull_test.sh`：PASS=28 FAIL=0。两台服务器都开 `enforce_keeper_component_tracking`。覆盖 F4、S1、F3a（时间窗口、条数窗口）、F3b（手工关桶后新写入换桶、关闭的桶不再进新记忆、过期桶被删、最新桶保持 open）、F12（有补丁时 FORGET 报 CANNOT_FORGET_PARTITION、块号节点保留；START CLEANUP 后补丁经 outdated 回收、FORGET 成功）、F11（80 轮 DETACH/ATTACH 与两副本不停 OPTIMIZE 并发，行数不丢）、F13（3 轮各 20 张表并发 DROP 时 5 次 RESTART REPLICAS 不报错）、F2（lazy_load_tables 库的代理表上 RESTART REPLICA、WAIT LOADING PARTS、REPLACE FROM、MOVE TO）。
- **F11 的窗口没压到**：两次运行日志里 “went away while it was read” 都是 0 条。所以 F11 这一组只证明“没有回归”，没证明修复本身。要证明需要在 `readSourceParts` 列出和读之间加一个暂停故障点（我们自己的故障点名，按 detail 要用户批），本批没加。
- step4 81/0、step5 58/0、step7 111/0、step8 79/0、step11 50/0、step12 70/0。没有改旧测试的预期。
- 第一次运行 fixfull 有 7 条失败，都是测试脚本本身的错（`merge_selecting_sleep_ms` 超过上限建表失败；目标表分区键不同），改脚本后全过。

## 十四、第 2 批实现记录（2026-12-20，北京时间）

在第 1 批同一工作区继续，未提交。F9 仍没做。

| 编号 | 改了哪些 文件:函数 | 和计划不同之处及理由 |
|---|---|---|
| F14 | `StorageSharedMergeTree.{h,cpp}`：覆盖官方虚函数 `checkTableCanBeRenamed`（照 RMT `:7585-7619` 原样，含 Ordinary→Atomic 启动例外和 UUID 限制）；`rename()` 开头调它 | 报错文字照 RMT 原文（“Cannot rename Replicated table …”），没改成 Shared |
| F15 | `StorageSharedMergeTree.cpp`（DROP 末副本删表的入口，原 `:821`）：`removeTableNodesFromZooKeeper` 返回 true 后调官方 `zookeeper_info.dropAncestorZnodesIfNeeded`，异常照 RMT 只记 Warning。CREATE 清残留共用的删除函数不动 | 无 |
| F16 | `SharedMergeTreePartitionCommands.cpp:attachPartition`（只在 ATTACH PARTITION 分支，单 PART 不变）：照 `MergeTreeData::tryLoadPartsToAttach` 用 `ActiveDataPartSet`：相交的改名 `ignored_`，按覆盖分片的 `MergeTreePartInfo` 排序，被覆盖的改名 `inactive_`，只挂覆盖者。改名用共享盘 `moveDirectory`，目标名经已有 `freeDirectoryName` 取空名（不覆盖别的目录）；改名失败时若原目录已不在（被并发 ATTACH/DROP DETACHED 拿走）就跳过，原目录仍在就抛出，不继续挂覆盖者 | 目标名重名时会是 `inactive_<name>_tryN`（官方直接 move，重名会抛错）。没有单独测“重复 ATTACH 不重挂”（构造 detached 里同时有被覆盖和覆盖者的场景需要手工拷目录，本批没做；03254_attach_part_order 覆盖了排序） |
| F17 | `SharedMergeTreeRestartingThread.cpp:tryStartup`：第一次完整载入（`parts_loaded_once` 由 false 变 true）后调 `prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0))`，换会话不再预热 | 无 |
| F18 | `SharedMergeTreeMergeMutateTask.cpp:commit`：`merge_task.reset()` 前取 `releaseCachedMarks` / `releaseCachedIndexMarks`；只在 Keeper 提交成功（Committed）且本地 `transaction.commit()` 成功（本地对象就是发布结果、已是最终名）后 `addMarksToCache` / `moveIndexToCache`；CommittedByRead、结果未知、改走重新加载都不填。`StorageSharedMergeTree.cpp:forgetOldOutdatedParts`：`grabOldParts()` 前调 `unloadPrimaryKeysAndClearCachesOfOutdatedParts()` | 变更（mutate）路径不填缓存：官方 `MutateFromLogEntryTask` 没有同样的调用（openai 第 6 轮） |
| F19 | `SharedMergeTreeMutations.cpp:rebuildLocked`：计数只算 `!is_done && !is_killed`；完成且未被杀的 ALTER 记进新列表 `finished_alters_for_counters`。`getCounters(min_local_part_metadata_version)`：在 mutations 锁内叠加列表里 `alter_version > 参数` 的条目（用官方 `incrementMutationsCounters` 分类）。`StorageSharedMergeTree.cpp:getMutationCounters`（从头文件内联挪到 .cpp）：先在 parts 读锁下取本副本 Active 分片（含 patch）最小结构版本，放锁后再调 `getCounters`；没有分片时用 Int32 最大值 | 叠加的条目限于当前分区实例里的 ALTER（和原 `counted` 条件一致），被杀的 ALTER 不再计数 |
| F20 | `SharedMergeTreeMutations.cpp:updateImpl`：标完成之后，按 znode 顺序扫：被杀、前面没有未完成条目、本副本没有它在跑的分片变更时标 `is_done = 1`、`finish_time = now`（[推断] 具体条件）。分片变更匹配抽成 `isPartInProgressOf` / `hasPartInProgressLocked`（`getStatus` 也改用它）。`waitForMutation`：顺序改为 `is_killed` → `is_done` → `latest_fail_reason`，`wait_for_another_mutation` 照旧直接返回。`SharedMergeTreeMergeMutateTask.cpp:unregisterPartInProgress`：注销后 `parts_updater.trigger()`（覆盖 cancel 和析构） | trigger 对所有注销都做（包括正常完成），不只被杀的；正常完成本来也会触发一轮，多一次调度代价小 |

测试（第 1+2 批合在一个二进制，release 构建）：

- 官方 stateless（新实例 `/tmp/smt/stateless-fix2`，端口偏移 27000，照 stateless-final 的 setup：官方 install.sh 配置、保留 `zookeeper_enforce_component_name.yaml`、`--replace-replicated-with-shared --replace-non-replicated-with-shared`、`--no-random-settings --no-random-merge-tree-settings`，JOBS=4）：01148、03234、03254_attach_part_order、03254_prewarm_mark_cache_columns、03272、03277、03305_rename_mutations_counter_replicated、01593、另加 02515（F3a）和 01646（F13）共 10 个，全部 OK。服务器错误日志里没有 LOGICAL_ERROR。
- step 测试（`/tmp/smt/work/test-official-step2`，第 2 批二进制）：fixfull 28/0、step4 81/0、step5 58/0、step6 48/0、step7 111/0、step8 79/0、step10 14/0、step11 50/0、step12 70/0。没有改旧测试的预期。
- 没跑：全量 `run_all.sh`（含 blobs 模式）、全量 stateless。

## 十五、代码审查第 1 轮修改记录（2026-12-20，北京时间）

审查：`review-openai-fix-batch12-code-1.md`、`review-agy-fix-batch12-code-1.md`，两家都不放行。按协调者定的 9 条改，F9 仍不做，未提交。

| 条 | 来源 | 改了哪些 文件:函数 | 说明、和要求不同之处 |
|---|---|---|---|
| 1 | agy M1 = openai M3 | `SharedMergeTreeSink.cpp:clearOldMemoIds` | 保留期用 UInt64 算，先判 `timeout > (UInt64 上限 - 会话超时)/1000 - 60`，超出就本轮不清任何桶（判未到期）；每个桶比较 `now - ctime` 的经过时间和保留时长，不再做 `ctime + keep` 的有符号加法 |
| 2 | agy M2 | `SharedMergeTreeMergeMutateTask.cpp:unregisterPartInProgress` | `parts_updater.trigger()` 包 try/catch，记日志 |
| 3 | openai M1 | `Context.cpp:reloadZooKeeperIfChanged` | 官方 `reloadZooKeeperIfChangedImpl` 抛异常时（新主会话建不出），若本次判定配置变了，在主锁内把已 finalize、仍带旧配置的主句柄清空，再抛出；下一次 `getZooKeeper()` 走“句柄为空，按当前配置新建”的官方分支。按 openai 的 A→B 失败→B 恢复建池→回 A→撤 B 序列写了测试，见下 |
| 4 | openai M2 | `SharedMergeTreeMutations.cpp:truncate` | 可截断前缀（is_done 或 is_killed 的连续前缀）在 `mutex` 内算完，只带出不可变的 entry 指针和 node_version；Keeper 读写仍在锁外。用的是 `mutex`，不是要求里写的 `update_mutex`：`is_done` 只在 updateImpl 里写，写时同时持 `update_mutex` 和 `mutex`，所以持其中任一把锁读都没有竞争；`mutex` 是原来复制列表时已经拿着的那把（审查原文“:906 的锁内”），不用再多拿一把锁 |
| 5 | openai 建议 1 | `SharedMergeTreeMutations.{h,cpp}:addPartInProgress`（加参数 `entry_ids`）、`SharedMergeTreeMergeMutateTask.cpp` 调用处传 `mutation_ids` | 在 `mutex` 内核对本次任务用到的每个变更条目仍在、没完成、没被杀，否则抛 `ABORTED` |
| 6 | openai 建议 2 | `StorageSharedMergeTree.cpp:startup` | `try_lock` 成功后、订阅前再查一次停机标志 |
| 7 | openai 建议 3 + agy S3 | `SharedMergeTreeMergeMutateTask.cpp:commit` | 填缓存条件加 `!is_mutation`（与第十四节记录一致）；填缓存包 try/catch，失败只记日志，不影响提交结果和 part log |
| 8 | agy S1、S2 | `Context.cpp:reloadZooKeeperIfChanged` 的 `SCOPE_EXIT`；`SharedMergeTreeSink.cpp:clearOldMemoIds` | finalize 包 try/catch；`getFailedOpIndex` 前判 `responses` 非空 |
| 9 | 补测试 | `test/fix-full/fixfull_test.sh` 新增两节 | 见下 |

不改：openai 建议 4（F5 只读指标在极窄窗口可能漂移），登记，原因是原有窄窗口、不影响 Keeper 授权。F11 暂停故障点仍不加。

新测试（`fixfull_test.sh`；服务器配置加 `max_zookeeper_pooled_connections = 4`）：

- **F16**：STOP MERGES 下写两行（all_0_0_0、all_1_1_0），DETACH PART 两个；等旧目录离开共享树后 FORGET，块号从 0 重新开始，同样两行再写、OPTIMIZE 得 all_0_1_1，DETACH PARTITION。detached 里同时有覆盖者 all_0_1_1 和被覆盖的两个。第一次 ATTACH PARTITION 只挂覆盖者（2 行、和 3），被覆盖者改名 `inactive_all_0_0_0`、`inactive_all_1_1_0`；第二次 ATTACH 不再挂入（仍 2 行）。
- **F1**：A = Keeper 9681 直连，B = 同一 Keeper 经 Python TCP 转发的 19181（按 PID 起停）。池表 `shared_merge_tree_use_zookeeper_connection_pool = 1`。步骤：① 改日志级别（无关配置），池表不重启；② 改到 B 而 B 未起（主会话建不出）；③ 起 B，池表恢复写入、主会话可用；④ 改回 A，池表可写；⑤ 撤掉 B，池表仍可写。
  - 用第 2 批二进制（没有本条修改）跑同一节：第 ⑤ 步失败（INSERT 一直报错），复现了 openai M1；用本轮二进制通过。
  - 没覆盖：“代号增长”没有直接观测（系统表里看不到池槽代号，日志里 “The table session was renewed” 两种二进制都是 0 条，说明表是经会话过期路径而不是代号比较路径发现换会话的）；Keeper 地址真不可达时主会话的连接超时细节没单独测。

本轮测试（本轮二进制 `/tmp/smt/fix3/clickhouse`，release 构建）：

- fixfull 41/0（含新增 F16、F1 两节）。F16+F1 两节单独再用第 2 批二进制跑：F1 第 ⑤ 步 2 条失败（复现 M1），F16 通过（第 2 批已有 F16 实现）。
- step4 81/0、step5 58/0、step7 111/0、step8 79/0、step11 50/0。
- step12：第一次 68/2，失败的是第 3 节 “refcount nodes appeared”（变更后 refcount 节点数 0 → 0）和第 13 节 “s1 loaded parts from the peer”（重启后从对端取分片计数 0 → 0）；单独重跑一次 70/0。第一次的服务器日志已被重跑覆盖，根因没查到。推断是时序偶发（第 2 批二进制两次跑 step12 都是 70/0，本轮改动不碰这两节的路径），**没核实**。
- 官方 stateless 10 个（新实例 `/tmp/smt/stateless-fix2`，同第十四节的参数）全部 OK，错误日志无 LOGICAL_ERROR。
- 没跑：step6、step10（第 2 批跑过，本轮没跑）、全量 run_all（含 blobs 模式）、全量 stateless、TSan。

## 十六、测试加固与全量结果（2026-12-20，北京时间）

代码审查第 2 轮两家放行（`review-{openai,agy}-fix-batch12-code-2.md`）。本节只改测试脚本，产品代码不动；二进制仍是第十五节的 `/tmp/smt/fix3/clickhouse`。

### 1. fixfull 加固（`test/fix-full/fixfull_test.sh`）

F1 节：

- “改无关配置不重启池表”：原来数日志 “The table session was renewed”，两种二进制都恒为 0，空转（agy S1）。改为两条真实信号：改日志级别前后，① server.log 里 `reason: 'Config changed'`（会话被 finalize 的日志）条数不变；② 池表本副本 `replicas/<r>/is_active` 的 czxid 不变（池表一旦被重新激活，这个临时节点必定重建）。
- 配置确实切换了：`setport` 改前后各数一次匹配行，断言恰好替换 1 处；A→B、B→A 后各断言 `Config changed` 条数增加；用 `system.zookeeper_connection.port` 断言主会话开始在 9681、B 起后在 19181、回 A 后在 9681。
- 转发器确实收到连接：转发脚本把“已接受连接数、当前打开连接数”写进 `$T/fwd.state`；B 起后断言两者都大于 0；回 A 后断言打开连接数回到 0（池会话和主会话都离开了 B）。
- 退出码：写入改为看客户端退出码（静默超时不算成功）；B 未起时断言写入失败（退出码非 0）；杀转发器前核对 PID 对应的就是本脚本起的进程，不对就记 FAIL；杀后断言进程已退出。最后断言 k=2 没写入、k=3、4、5 各一行。

F16 节（openai 建议）：两次 ATTACH 都断言退出码 0；第二次后 s2 用 `wait_eq` 等到 2 行、和 3；再核 detached 只剩两个 `inactive_`。

### 2. step12 两节（`test/step12-compact/step12_test.sh`，只改时序，预期含义不变）

- 第 3 节 “refcount nodes appeared”：缺陷是取样太晚（两家报告）。变更返回后脚本又跑了几次 hash 和事件查询才读 refcount；旧分片只活 1 秒、清理周期 1 秒、killer 2 秒，源分片可能已被删、refcount 节点已释放。改法：两张表在两个副本上先 `SYSTEM STOP CLEANUP`，等 3 秒让已开始的那一轮清理结束，再取基线；变更返回后**马上**读 refcount 并断言增加；然后才做数据比对和事件检查，最后 `START CLEANUP`，原有“源分片走后 refcount 回到基线”的检查照旧。
- 第 13 节 “s1 loaded parts from the peer”：两处缺陷。① 表没禁后台合并：s2 自己合并出的分片不在它的元数据缓存里，s1 取不到（agy）；改为建表加 `$NOBG`，并断言重启前 s2 恰有 3 个分片。② 计数跨进程相减：`system.events` 是进程级的，原来用重启前进程的值去减重启后进程的值（openai）；改为直接读重启后进程的计数，并检查查询退出码（失败不当 0）。
- 用本轮二进制单跑：fixfull 57/0，step12 71/0（第 13 节多了一条“重启前 3 个分片”的检查）。

### 3. 全量 run_all.sh（2026-12-20，北京时间）

- 二进制 `/tmp/smt/fix3/clickhouse`（sha256 开头 `634a9a1c153e5fd8`）。本地 20 个改动文件与 smt 上 `/tmp/smt/work/ClickHouse-official` 对应文件 md5 一致（ALL-SAME）；二进制之后没有更新的源码文件。
- 结果 `/tmp/smt/work/test-official-step2/runall-fix3.txt`：24 组全部 FAIL=0，合计 1413 PASS，末尾 ALLDONE（09:57–11:00 跑完）。
- 各组 PASS：112, 39, 81, 58, 48, 111, 79, 33, 36, 14, 50, 71, 45, 17, 64, 71, 18, 51, 81, 58, 111, 79, 36, 50。

### 4. 全量官方 stateless 复跑（2026-12-20，北京时间）

- 实例 `/tmp/smt/stateless-fix2`，结果目录 `results/smt-fix3full`（09:45–12:38）。和 run_all 在 09:57–11:00 重叠同时跑。
- 总数 14831：通过 13002，失败 1301，跳过 528。上次（`stateless-final`）：12993 / 1310 / 528。净增 9 个通过。
- 上次失败、这次通过 39 个。其中对应本轮修复的：01148（F14）、01646（F13）、02515（F3a）、03234（F15）、03254_attach_part_order（F16）、03254_prewarm_mark_cache_columns、03272（F17）、03277（F18）、03305（F19）、01593（F20）。其余 29 个是环境或改写器偶发的上次失败（这次通过）。
- 上次通过、这次失败 30 个，逐个查过，没有一个是回退：
  - S3 偶发 404 / Code 499（16 个）：00857_global_joinsavel_table_alias、00945_bloom_filter_index、01079_parallel_alter_modify_zookeeper_long、01622_byte_size、01824_move_to_prewhere_many_columns、01825_json_type_12、02124_insert_deduplication_token_materialized_views、03100_lwu_18_sequence_v1、03100_lwu_19_nullable、03518_alter_logical_race、03777_runtime_filter_and_merge_table、04005_share_nested_offsets、04753_dynamic_map_buckets_pooled_serialization、05043_merge_prefilter_delegating_children、05081_text_index_fixed_string_constant、05401_subcolumn_size_without_reading_prefixes。
  - 改写器路径撞车（10 个，Code 122 / 253 / 342）：01622_codec_zstd_long、01866_aggregate_function_interval_length_sum、04056_mutation_session_timezone_datetime_literals、04490_protobuf_format_oneof_subset、04544_ie_join_detection_negatives、01871_merge_tree_compile_expressions、04223_hypothetical_index_lifecycle、04516_join_order_estimation_pruned_parts、02346_text_index_postprocessor_in_filter、03755_circular_dictionary。
  - 分片名从 0 开始（3 个，上次碰巧通过）：02235_check_table_sparse_serialization、02581_share_big_sets_between_mutation_tasks_with_storage_set、02668_column_block_number_with_projections。
  - 系统日志刷新超时（1 个）：02122_join_group_by_timeout。
- 服务器错误日志：没有 Fatal；`LOGICAL_ERROR` 42 条，与上次完全相同（都是测试里预期抛出的异常文本）。
- 组件名检查：`components.tsv` 152 行，无 Fatal；`empty-component.tsv` 0 行。
- 两家（agy、openai）意见：全量结果核对无回退后，先本地提交第 1、2 批；F9 单独实现、单独提交。

## 十七、F9 实现记录（2026-12-20，北京时间）

工作区 `ClickHouse-official`（分支 smt-official，HEAD 2221a3d9a），未提交、未推送。按第八、十一、十三节和 `2026-12-20-f9-impl-checklist.md` 实现方案 2，没有采用第五至七节旧稿。

| 范围 | 改了哪些 文件:函数 | 和计划不同之处及理由 |
|---|---|---|
| 普通 INSERT | `SharedMergeTreeSink.{h,cpp}`：删除 `convertToCurrentStructure`、`CommitOutcome::StructureChanged` 和重写分支；`commitPart` 在提交前读 `replicas/<r>/metadata_version` 的值和 stat，要求值 ≤ 分片版本，multi 改带该节点的 `CheckStat`。明确越界时按原未提交清理直接抛指定 ABORTED；CheckStat 的 ZBADVERSION 后重读，仍允许就以新 stat 重发原 multi，重试受 `insert_keeper_max_retries` 限制。去重、块号锁、分区实例和 memo 结果未知协议不变 | 报错集中在 `StorageSharedMergeTree::throwStructureChangedDuringInsert`，普通分片和补丁共用精确文案 |
| 轻量更新补丁 | `MergeTreeData.cpp:updateLightweightImpl` 增加可选的基表版本输出参数；`SharedMergeTreeLightweightUpdate.cpp:updateLightweight / retryLightweightUpdateOnce` 把解释器实际使用的基表版本交给 holder；`SharedMergeTreeSinkPatch.cpp:onFinish` 用该版本填 PartRecord，并加同样的本副本 CheckStat。越界删除本次未提交补丁、直接 ABORTED，不重算 UPDATE；版本读取在发送前失败也按明确未提交清理。alter_partition_version 重算、整批发布和 attempt 结果未知不变 | 可选输出参数而不是改变 `LightweightUpdateResult` 的结构，RMT 和普通 MergeTree 调用不变。新增测试暂停点 `smt_lightweight_update_sleep_before_publish` |
| 表级 ALTER 读索引和 F19 衔接 | `SharedMergeTreeMutations.cpp:Snapshot / getSnapshot / rebuildLocked`：ALTER 按结构版本独立建全表索引，不按分区实例或块号过滤；普通数据 mutation 仍按原规则。命令按全局 mutation znode 顺序合并，不直接比较结构版本和块号。`getColumnsChangedOnFly` 同步遍历；完成的未 KILL ALTER 不再受 counted 门控，空表和新分区也不会漏计。Killed ALTER 的结构转换保留 | 和 agy 清单一处文字差异：读索引保留 killed ALTER，按 openai 清单“数据阶段取消不等于结构回退”和原有行为处理 |
| 截断 | `SharedMergeTreeMutations.cpp:truncate`：严格先读全部已注册副本（含离线、超过 cutoff）的版本，再读 parts、outdated_parts；缺失节点保守处理。保留 parts_changing、mutation intention、outdated 最低版本和 mutex 内前缀计算；删除 multi 增加 `Check(replicas, replicas_version)`，副本集合扫描期间变化就放弃本轮 | 无 |
| 新副本注册 | `StorageSharedMergeTree.cpp:createReplica`：注册 multi 增加公共 metadata 版本 Check，失败下标改具名常量；该 Check 冲突最多 10 轮，每轮重新 `checkTableStructure(..., true)`，不兼容则 CREATE 失败，保留未激活副本恢复逻辑 | 新增测试暂停点 `smt_create_replica_sleep_before_registration` |
| 崩溃恢复 | `StorageSharedMergeTree.cpp:loadReplicaFromKeeper / tableStructureMatches`；`SharedMergeTreeMutations.cpp:restoreMetadataVersionAfterRestart`：一致读取公共 metadata + columns，刷新变更状态；L 及以下有未完成 ALTER 时不前进；按 alter_version 升序找 `(L,H]` 最低匹配，第一条未完成未 KILL ALTER 比对后截停；无截停才比公共最新。标高版本时补写本副本及已有 per-replica 节点，并同步 published_replica_metadata_version；未标高也记住当前值，避免无谓重复 Set | 比对逻辑放在 Mutations 内，直接复用私有条目状态；启动时只标版本，不走 DatabaseOrdinary::alterTable |
| 旧等待协议清理 | `SharedMergeTreeMutations.{h,cpp}` 删除 `waitForStructureChange / notifyShutdown / getAlterCommands` 及 condition_variable；`StorageSharedMergeTree.cpp` 删除关机通知调用；`SharedMergeTreeConsistency.cpp` 清注释 | 无 |
| 测试和文档 | `step8_test.sh` 第 14、20、25 节统一为固定 token、只允许精确 ABORTED，并在连续 ALTER 下同 token 有界重试（最多 4 次；第 14、25 节实际可连续撞多次结构切换），核行数、distinct key、和、列值/类型及 LOGICAL_ERROR；`fixfull_test.sh` 新增 M12、两个窗口、FORGET/ATTACH 读转换、离线截断、多分区 token 重试、首次注册、纯结构和类型往返恢复。设计稿 O4-4/5.3/5.7/5.9/5.11 和偏离总账已更新 | 第 20 节也与 14、25 同类，旧“任何写入都不许失败”同样会误报，所以一并改成新语义。清单写“重试一次”，实测第 20、25 节同一键会连续撞上多次 ALTER；为让最终行数断言确定，改成每次精确 ABORTED 都用同 token 有界重试，其它错误仍为 0 |

测试（最终候选二进制，sha256 开头 `02f16ae4036f64a3`；三个测试目录的二进制一致）：

- 官方 stateless：独立实例 `/tmp/smt/stateless-f9`（没有修改 stateless-fix2），结果 `results/f9b`。25 个 OK、0 FAIL、3 个按官方标签跳过；`04652_mutate_part_ahead_of_table_metadata_version`、`03047_on_fly_mutations_alters`、`03047_on_fly_mutations_events_2` 带 `no-shared-merge-tree`。包括 01148、01593、01646、02515、03234、03254 三个、03272、03277、03305 三个、03526、04652，以及第 21 条关联的 03033、03047、03986、03100_lwu_24、03400、04648、02543。无 hung query、Fatal、LOGICAL_ERROR，empty-component.tsv 为 0。
- fixfull：PASS=90、FAIL=0。覆盖原有用例及新增 M12、普通/补丁窗口、FORGET 后 ATTACH 的 RENAME/DROP 转换、离线截断、多分区 token 重试、首次注册和两种恢复；服务器无 LOGICAL_ERROR。
- step2：PASS=112、FAIL=0（写入 memo 结果未知、会话丢失、重启、ATTACH 等）。step4：PASS=81、FAIL=0。step5：PASS=58、FAIL=0。step6：PASS=48、FAIL=0。step7：PASS=111、FAIL=0。step8：PASS=79、FAIL=0（第 14 节命中 3 次、第 25 节命中 2 次指定 ABORTED；14/20/25 最终行数、distinct key 和值均正确）。step9：PASS=36、FAIL=0（含补丁丢回复）。step10：PASS=14、FAIL=0。step11：PASS=50、FAIL=0。step12：PASS=71、FAIL=0。各组服务器日志均无 LOGICAL_ERROR。
- 未单独确定性覆盖：CheckStat 失败后重读仍 ≤ 分片版本并重发成功的竞态（代码路径已实现，step8 只统计允许错误，不保证每轮命中）；多分区“前一分区已提交、后一分区才拒绝”的确切时点（专项只保证多分区失败后用同一 token 重试无重复）；首次注册遇到兼容结构变化后的重试。恢复测试用停机后把本副本节点写回旧值模拟 .sql 与节点的崩溃窗口，不是故障注入真实 kill 时点。
- 全量 run_all.sh、全量 stateless 按交办未跑。

## 十八、F9 代码审查第 1 轮修改记录（2026-12-20，北京时间）

在第十七节工作区继续，HEAD 2221a3d9a，未提交、未推送。按 `2026-12-20-f9-round1-fix-brief.md` 第 1–9 节修复。

| 项 | 改了哪些 文件:函数 | 和 brief 不同之处及理由 |
|---|---|---|
| M1 延后激活 | `StorageSharedMergeTree.cpp:loadReplicaFromKeeper / getDatabaseStartupState`；`SharedMergeTreeMutations.cpp:restoreMetadataVersionAfterRestart`；`SharedMergeTreeRestartingThread.{h,cpp}:run / runImpl / tryStartup / restart`：统一 Started / WaitDatabaseStartup / Failed；匹配成功只标真实版本，无匹配时选择 v_stop 或最新 H 作为 T，允许同版本修复但不倒退。构造和首次激活不允许替换；需要落盘时才非阻塞查库，PENDING 100 ms 重调且 0 Keeper I/O，失败走原退避。`setSharedPathOnDisk` 移到恢复成功后；跨表来源补 `arePartsLoadedOnce()` | 无 |
| M1 官方只读挂接 | `DatabaseAtomic.{h,cpp}:getDatabaseStartupStatus / getStartupTaskStatus`；`DatabaseReplicated.{h,cpp}:getDatabaseStartupStatus`：只改批准的 4 文件，复用 `std::optional<LoadStatus>`，锁内只取 task 指针、放锁后读状态，全部包 `CLICKHOUSE_CLOUD` | 严格限制 Atomic/Replicated 精确类型；空任务、未知派生、库不存在都不放行 |
| M2/M3 | 恢复更新候选改为 `{entry, is_done}` 值快照；恢复与正常结构应用共用 `apply_structure_mutex`；恢复补写 multi 核副本 czxid 和 metadata_version 的 version/czxid。正常 `applyStructureVersion` 发布也核副本 czxid。普通 INSERT/补丁的 CheckStat 改核节点 czxid，重读换实例即退出旧任务 | `loadReplicaFromKeeper` 改用 `std::expected` 携带三态；公共 metadata/columns 的一致读取放进恢复函数并限 100 轮，替代无界 while |
| M4 | `SharedMergeTreeSink.cpp:commitPart` 预算耗尽时 `stopRetries()`，外层不再发；`SharedMergeTreeSinkPatch.cpp:onFinish` 每次结构 CheckStat 失败都先重读分类，再决定能否重发；分区冲突重算前也复核结构版本，越界直接指定 ABORTED | 无 |
| 故障点 | `src/Common/FailPoint.cpp` 恢复 0 改动。注册测试复用 `smt_sleep_in_constructor`，补丁复用 `smt_add_part_sleep_after_add_before_commit` | 补丁暂停时新增“盘有 patch、表无记录”的命中断言，注册时核 CREATE 确在运行 |
| 测试 | `fixfull_test.sh` 增加纯结构中间版 v2/H3、本地 v0 不匹配 v_stop、L=v_stop 的读写、M4 0/1 预算、kc 退出码与表/本次启动日志限定；窗口 1 的 RENAME 原值改为非默认哨兵。step8 保持第 17 节语义 | 受限调度池、真实 CAS 故障注入和 CheckStat 重读仍 ≤ 的确定性覆盖另列未覆盖，不用固定 sleep 冒充 |

测试（smt pod，二进制 sha256 开头 `56e4f7042a968ec0`，2026-12-21 北京时间下午）：fixfull 116/0，step2 112/0，step11 50/0；官方 stateless 受影响测试 25 OK、0 FAIL。step4–step10、step12 当时在重跑，结果没有取回（之后 coder 连不上），不算通过。全量 run_all.sh、全量 stateless 未跑。

## 十九、F9 代码审查第 2 轮修改记录（2026-12-22）

依据：`review-openai-f9-code-2.md`（7 条必须改）、`review-agy-f9-code-2.md`（2 条必须改，与前者第 2、6、7 条重合）。代码在 GitHub 分支 `f9-r2`，相对 `ae8442fdb` 的改动见 `2026-12-22-f9-impl-r2.diff`。**本节写时还没编译完、没跑测试。**

| 条 | 改法 |
|---|---|
| 1 恢复时读的先后 | 先读稳定的公共结构对，再 `update()` 刷新 ALTER 条目；L ≥ H 分支核对 `checkTableStructure` 返回的版本，和先前读到的不同就 Failed 重试 |
| 2 重连后永久只读 | 恢复替换不再看 `partial_shutdown_event` |
| 3 Replicated 库 | `applyStructureVersion` 照 RMT：先查 `canExecuteReplicatedMetadataAlter`，再带 `ZooKeeperMetadataTransaction(is_initial_query=false)`；副本版本仍在本地落盘后单独发布（与 RMT 不同：RMT 放进同一事务；F9 护栏要求节点值不能早于本地结构） |
| 4 副本实例 | `publishReplicaMetadataVersion` 的 czxid 必填，补发也核对 |
| 5 补丁冲突重算 | 重算前核版本值和节点 czxid；重算取到的快照版本变了也报结构变更的 ABORTED |
| 6 补丁对象清理 | `onFinish` 第 2 阶段用一个 `SCOPE_EXIT`：明确未提交就逐件删除（单件出错不影响其它），已提交或结果未知就不删 |
| 7 补丁结果未知 | 补丁的发布 multi 也带 `CheckStat(桶)` + `Create(memo_ids/<桶>/<memo id>)`，和普通写入共用 `SharedMergeTreePublishMemo`；非用户错误、或没有响应的错误都先 fence 再按 memo 判定；无法判定报 `UNKNOWN_STATUS_OF_TRANSACTION` 并保留对象 |

agy 建议的处理：
- S1：两次紧挨着的库状态查询删掉一次；落盘前的表身份由 `DatabaseOrdinary::alterTable` 的 UUID 校验负责，不另加。
- S2、S3：已含在第 4、5 条。S5：两个官方头文件显式包含 `config.h`（同 `AccessControl.h`）。S6：测试笔误已删。
- S4 不改：每个 ALTER 条目创建时都写入 `metadata_str`，没有“版本等于 L 但结构为空”的写入路径。

openai 另提的“解析失败的变更条目”：`update()` 原来记日志后跳过，等于把未完成的 ALTER 当作不存在。改成照 `ReplicatedMergeTreeQueue::updateMutations`：解析失败直接抛出、下一轮重试；读条目时除 `ZNONODE` 外的错误也抛出。

新增 Keeper 用法登记：`memo_ids/<桶>/` 每个补丁发布多一个节点，清理和普通写入相同，不新增路径。

新增测试（`fixfull_test.sh`）：断线期间别的副本 ALTER、原进程恢复可写（rc9）；Replicated 库两副本 digest 前进、重启不判丢失（rd）；补丁发布“已提交但丢回复”和“没发出去”两种结果（pm9）。
没有测试覆盖的：分区冲突和结构升版同时发生后的补丁重算（现有故障点停在发布前的版本检查之前，触发不到）。

## 二十、F9 代码审查第 3 轮修改记录（2026-12-22）

依据：`review-openai-f9-code-3.md`、`review-agy-f9-code-3.md`。代码在 `f9-r2`，这一轮的改动是 `git diff 889d49023 HEAD`。编译和测试改在 coder 的 smt pod 上做（配置同旧基线：不关 JIT/DWARF/BLAKE3，S3 用 WEKA）。

改了的：
- **分片更新线程丢重试（两家都提）**：`update()` 或 `applyStructure()` 抛错、或返回 false，都按 `shared_merge_tree_max_parts_update_backoff_ms` 重试，不再等 idle 周期。`applyStructure` 循环 100 次仍不稳定改为返回 false。两个函数加 `[[nodiscard]]`。
- **Replicated 库的公共建表定义没跟着 ALTER 更新（openai 2、agy S4，既有问题）**：照 `StorageReplicatedMergeTree.cpp:7140–7151`，把 DDL 任务的操作和 `{db}/metadata/<表>` 放进 ALTER 的同一个 multi；带库事务时确定没提交就照 `:7195` 抛 `CANNOT_ASSIGN_ALTER`，由 DDLWorker 重试。
- **agy S1**：补丁冲突重算前先释放旧的补丁块号锁。
- **测试**：`rd` 改核退出码、digest 是数字且变化、公共定义含新列、两端 `active` 出现、`Finishing replica initialization`、重启后 digest 不变，并加“新库副本从公共定义建表”；`pm9` 核故障真的注入、对象目录名集合不变、没有剩余块号锁，并禁后台合并。

不改的（请复审确认，不同意就说）：
- **辅助 Keeper 的库（openai 3）**：RMT 的 `executeMetadataAlter`（`StorageReplicatedMergeTree.cpp:6757–6775`）同样用表的 Keeper 会话建库事务，没有任何检查。按“不比官方保守”的原则不加拒绝，记入已知限制。
- **补丁重算时列被删，先报 `NO_SUCH_COLUMN_IN_TABLE`（openai 4）**：没有错误发布；用户重试同一条 UPDATE 也是这个错误，报它比报“可重试的 ABORTED”更准确。
- **桶重选次数上限（agy S2）**：每次重选要求当前分钟的桶是开着的，已关的桶不会重开，不会原地空转。
- openai 的其它建议（异常锁按实例释放、非 Coordination 异常、L>H）：没有正常路径能触发，不在 F9 内扩大范围，记入总账。

第 4 轮 agy 提的“混合设置/注释的 ALTER 在 Replicated 库里抛 LOGICAL_ERROR”：触发不了。`InterpreterAlterQuery.cpp:325–340` 的 `validateReplicatedDatabaseSegments`（`:672` 调用）在进表之前就以 `QUERY_IS_PROHIBITED` 拒绝，对所有引擎生效。不改代码，`rd` 段加一条断言守住。

第 4 轮 openai（`review-openai-f9-code-4.md`）的处理：
- 1（DDL 任务重试后可能漏写 `finished`）：不走 DDLWorker 重试。库事务的操作只取出一次、每次发送都带上（`ZooKeeperMultiRequest` 构造时深拷贝请求），SMT 原来的循环照常重试；上文“确定没提交就抛 `CANNOT_ASSIGN_ALTER`”作废。版本落后（`metadata` 的 CheckVersion 失败）仍和 RMT 一样抛出。加两个分片的测试（`re`）。
- 2（辅助 Keeper 的库）：不改，agy 认可。RMT 用同一写法；不同路径时整批失败并报错，只有 default 上恰好有同路径的另一个 Replicated 库才会写错。记入总账的已知限制。
- 3、4（`pm9`、`rd` 的断言）：改用 `system.fail_points` 判断故障是否触发；核 DROP/CREATE 的退出码和 r3 的 `active`。

第 5 轮：agy 放行（`review-agy-f9-code-5.md`）；openai（`review-openai-f9-code-5.md`）确认三条原地重试正确、辅助 Keeper 接受为已知限制，另提两条：
- 非初始分片遇表版本落后，经 DDLWorker 重试会漏写 `finished`：**不改**。抛的错误与 `StorageReplicatedMergeTree.cpp:7185–7193` 相同，消费状态操作的是官方 `DDLWorker`，RMT 一样；要求 Replicated 库有多个分片，SMT 靠共享存储，不分片部署。记入总账（官方已有问题）。
- `re` 的两个分片实际是同一张表：改成单分片两副本，由初始执行者撞 `mutations` 版本，仍覆盖“带库事务的 multi 重发”。

测试（smt pod，代码 `6ca726778`，二进制 sha256 开头 `2eb0b42f186c0984`，2026-12-22 20:20–20:37 北京时间，`run_parallel.sh` 8 组并行）：25 组中 24 组全过，fixfull 148/0（含 rc9、rd、re、pm9）。`step5-blobs` 有 2 条失败，查明是测试竞争：先写待删记录、后写它的锁，中间 PartsKiller 正常删掉了记录，后写的锁又把父节点建成空值。改成一条 INSERT（一个 multi）同时写入后，step5、step5-blobs 各 58/0。官方 stateless 全量 20:43 开始跑（轮名 `smt-r1`，并发 32）。

## 二十一、官方 stateless 抓到的 CLEAR 数据错误和第 6、7 轮修改（2026-12-22）

**现象**：`01114_clear_column_compact_parts`：`CLEAR COLUMN y IN PARTITION 1` 之后分区 2 的 y 也读成 0，合并会写盘。F9 之前的二进制正确，F9 之后每次都错；两家五轮代码审查和我们的测试都没发现，是官方全量测试抓到的。

**根因**：F9 把 ALTER 条目改成按结构版本对全表生效，而 CLEAR 是数据操作。

**改法**：ALTER 条目的命令分两类。结构命令（DROP、RENAME、改类型）按结构版本全表应用；`clear` 命令回到按分区的数据变更索引，受分区实例、块号大于分片数据版本、未 KILL、`max_mutation_versions`、`IN PARTITION` 约束；两处提前返回都要先看有没有待执行的 CLEAR。

一起改的：重建分区不用旧实例的块号排序；`cloneAndLoadDataPart` 在 `keep_metadata_version` 时把源分片结构版本带到内存对象（SMT 分片里没有版本文件）；截断历史时核 `alter_partition_version`；ATTACH 旧结构分片时，列到的历史条目读取时已消失就中止。

**不改、进总账**（RMT 同类输入结果相同）：
1. CLEAR 执行完之前，旧跳数索引按旧值裁剪，`WHERE y = 0` 可能少行。
2. 旧结构分片跨“RENAME a TO b、DROP b、ADD b”再 ATTACH，读到旧值（分区块号节点存在时 RMT 相同；先 FORGET 时 RMT 恰好正确）。
3. 跨表 ATTACH FROM / REPLACE / MOVE、备份恢复直接带走旧结构分片，目标表没有源表的转换历史。
4. Wide 分片局部改写时，删除后重加的同名列会带着旧文件（共用 `MutateTask`）。

## 二十二、最终验证结果和 WEKA 写后读问题（2026-12-23 凌晨，北京时间）

**r6（代码 `f9-r2` 当时的 HEAD，含第 7 轮修改）**：25 组中 24 组全过；fixfull 第一遍 163/1（Keeper 会话断线瞬间报只读），重跑 164/0。`step12` 零星出现“没从同伴取分片”，F9 之前的二进制 5 遍里也出现，属既有现象（加速路径未命中，回退读 S3，数据正确；未命中的具体原因没查）。

**官方 stateless 全量（r1 二进制，同一二进制的 plain 对照）**：主体 SMT 12855 过 / 1255 失败 / 721 跳过，plain 失败 244。SMT 独有失败全部在 F9 之前的二进制（`f9-base`）上复跑对照：除 01114（已修）和已批准的“结构变更 ABORTED”（03518、04161、04329、04538、01079）外，没有稳定的新增失败。单独组（Azure、tpcds/tpch）SMT 失败 39、plain 失败 47。
注意：全量用的是 r1，之后的改动用失败项全集、清列/改名/补丁相关集和 25 组测试覆盖，没有再跑一遍完整全量。

**WEKA S3 写后立即读不一致（环境问题，上生产前必须解决）**：`test/s3-consistency/read_after_write.py`，48 并发、45 秒、2 KB 对象，不经过 ClickHouse。
| 情况 | 200 | 404 |
|---|---|---|
| 同一节点 PUT 后 HEAD | 2162 | 0 |
| 换另一节点 HEAD | 1603 | 534（25%） |
404 之后最长约 1 秒可见。另有 179 次 PUT 返回 500。官方测试里约 25 个随机 404 失败由此而来。
对 SMT 的影响（推断，未实测多机）：一台写完分片并在 Keeper 发布后，另一台可能在 1 秒内读到 404。
