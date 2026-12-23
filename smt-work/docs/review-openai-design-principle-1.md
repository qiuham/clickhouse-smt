# SMT 第一版设计原理独立审查

## 1. 总判断

这是共享数据、共享提交的 SMT，不是换盘的 RMT；但默认视图更新让每个 follower 每轮查遍全体副本，百副本这一架构目标还不能签收。

## 2. 原理对照

先固定官方判据。基线 a6aeb2cf4，下面 D = [官方引擎文档](https://clickhouse.com/docs/cloud/reference/shared-merge-tree)，行号取基线 docs/products/cloud/features/infrastructure/shared-merge-tree.mdx；K = [官方 Keeper 博客](https://clickhouse.com/blog/clickhouse-keeper-a-zookeeper-alternative-written-in-cpp)。两处已在线核原文。M = src/Storages/MergeTree/MergeTreeSettings.cpp；P、C、F = src/Common 下 ProfileEvents.cpp、CurrentMetrics.cpp、FailPoint.cpp。设置说明、指标说明只证明其中明说的行为，不证明内部协议。

- D:26–42、100–112 直接写明：共享对象和 Keeper，异步无主，百副本不搬数据，无复制队列，虚拟视图含未来 part，fetch 主键及校验和；写入不等计算副本，跨副本有显式同步。基线 tests/queries/0_stateless/05053_replicated_max_logs_to_keep_zero.sh:3 明说无 RMT log。
- K 与 src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp:151–176 直接写明：新 part 名、文件及位置通过 Keeper multi 登记，盘有自己的 Keeper 前缀。C:463 指出共享 blob 引用计数。不能据此断言上传临时阶段只能发一个请求。
- M:1564–1628、1669–1690，P:1367–1399、C:465–467 直接说明视图发现有缓存、可取同伴视图、有删除确认 HTTP 和失活宽限期。D 的“不需要通信”不能解成禁止 HTTP。M:1604、1638、2142–2188 说明窗口分工及协调合并并存。F:53–74、156–157 只有名字：提交前后故障、版本竞争、恢复、轻更新分号和读栅栏；不能由名字推出节点路径或失败码。
- M:1647–1650 明确默认关的是每副本 metadata 和 columns；不等于禁用所有每副本进度。P:1400 说明分区操作重试；tests/queries/0_stateless/04652_mutate_part_ahead_of_table_metadata_version.sh:5 排除 RMT 队列专有行为。备份、freeze、ALTER 的具体协议须另证。基线 docs/resources/changelogs/oss/2025.mdx:397 明说关闭副本结构副本是为了节省 Keeper 元数据。[官方 PR 117365](https://github.com/ClickHouse/ClickHouse/pull/117365) 直接说明 SYNC 刷 part 和 mutation，不等结构；alter_sync=2 等各副本报告版本，没给路径。

下表为 main 5b642f227。S = src/Storages/StorageSharedMergeTree.cpp；其余无目录的文件在 src/Storages/SharedMergeTree/，`~` 展开为 SharedMergeTree，省略 .cpp。盘 = src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp。

|原理|官方依据和证据等级|代码（文件:行）|结论|
|---|---|---|---|
|节点只需重建视图，不迁移数据|D:26–30 直接|S:551–566,609–660,1972–2005；~RestartingThread:232；src/Databases/DatabaseShared.cpp:7|表级符合。目录层不能据此声称空机自动恢复表定义。|
|共享集合代替日志；不逐副本重放|D:34–42、05053 直接|S:563–566,772–776；~PartsUpdater:271–293,429–515；~Mutations:331–366|符合。mutation 是共享操作，memo 只裁决未知结果，dead 只回收对象。空指针节点见下。|
|上传后原子发布，去重、解锁同批，不等其他计算节点|K、D:100–106、M:1613 直接；具体去重布局推断|S:1654–1693；~Sink:540–557,734–775,910–919；盘:2538–2552|符合。按 part，不保证整条多 part INSERT 原子。|
|异步虚拟视图、有限 leader、直接回退|M:1568–1599、P:1367–1378 直接|~PartsUpdater:170–200,271–410,459–515；~PartsUpdateLeader:277–321|部分符合。热路径读放大见 A1。|
|按批加载、可取 peer 提示或内存元数据|D:42、M:1651,1669–1676 直接|S:1829–1873,1889–1972,2107–2139；~PartsUpdater:899–909,986–1056,1066–1152|符合。后台也加载，不是每次 SELECT 才取文件；分布式读可补缺。|
|顺序一致性读栅栏，SYNC 不等 DDL|D:102–112、PR 117365 直接；F:156–157 名字|~Consistency:47–70；S:2669–2686|基本符合。STRICT 与 LIGHTWEIGHT 同路，FROM 未实现，官方 SMT 模式差别另证。|
|窗口分工、协调分派，意图认领、接管|M:1604,1638,2145–2188、C:465 直接；F:53–61 名字，接管协议推断|~MergeSelectingTask:318–323,373–403,802–932；MergeWorker:119–178；~MergeMutateTask:380–419,444–499|符合。HTTP 分派不是提交；失联可影响后台进度，不能凭 HTTP 发布。|
|旧 part 确认，转 condemned 后移除文件映射，异步删对象|M:1621–1628,1685–1690、P:1380–1399、C:466–467 直接；细顺序推断|S:1318–1378；OutdatedPartsQuorumThread:194–236,467–504,530–591；~PartsRemover:225–253,311–369；盘:2463,2538–2552,1067–1079|符合主线。活跃副本检查在途 fetch、应用进度、查询持有和寿命；失联过宽限不再等，不能保证无限期离线长查询。|
|结构共享、各自报告进度，数据变更只执行一次|PR 117365、M:1647 直接；F9 协议推断|~AlterMutations:640–695；~Mutations:1404–1458,979–1097；~Sink:723–747；~SinkPatch:213–249；S:504–508|部分符合。F9 本身合理，截断另见 L1。|
|轻量更新分号、patch；跨分区命令重试|F:74 名字、P:1400 直接；[更新博客](https://clickhouse.com/blog/updates-in-clickhouse-2-sql-style-updates) 见 web 索引 11，具体协议推断|~LightweightUpdate:73–98,172–191；~SinkPatch:249–284,388–428；~PartitionCommands:587–618,761–826,1413–1415,1530|主线符合。DETACH 保留源版本，克隆按目标版本。|
|备份、恢复、冻结、轻快照|F:57,71 仅名字；[官方快照文档](https://clickhouse.com/docs/operations/backup/snapshot) 见 web 索引 19|S:2891–3016；src/Storages/MergeTree/MergeTreeData.cpp:8833–8857,11677–11754；src/Backups/BackupLightweightSnapshot.cpp:5–28|部分符合。普通备份协调复用，freeze 走共用路径，快照锁会检查但不能创建轻快照。|

## 3. 偏离清单

### 架构级 A1：默认视图刷新把副本数平方带回 Keeper 热路径

D:30 的目标是数百副本，M:1568–1586,1680–1684 有限 leader 和有寿命的副本集。**推断**这些机制要摊薄发现成本，不是说官方公布过复杂度。~Sink:743 每次发布 bump；~PartsUpdater:200,277–293 每个跟随者醒来找 leader；~PartsUpdateLeader:299–321 无条件 fresh，再逐候选 tryGet（:238–255）；~ReplicaSet:237–251,272–293 绕过缓存，取所有 host，逐个 is_active 发异步 exists。即使 HTTP 一次命中也已付费。

R 个在线注册副本、L 个 leader，一次全体各醒一轮，仅 exists 就 R(R−L)。300、6 即 88,200，另有同量 host 子读。不是 88,200 次串行往返，也不是每条 INSERT 必然唤醒一轮；watch 可合并。不据此虚报实测吞吐。建议选举任务维护候选快照，热路径只核被选 leader 的选举节点和活动代际（已有 ~PartsUpdater:303,321–322），失败直读并异步刷新。以固定表、part 和通知轮数测 3/30/300 副本 Keeper 操作斜率。

### 局部 L1：过宽限的离线副本仍能无限期卡住 ALTER 历史

M:1685–1690 直接说宽限也适用于完成 mutation 的截断。OutdatedPartsQuorumThread:220–236,380–388 放行后，~Mutations:979–999 却重读全部注册副本取最小版本，:1078–1083 遇旧版本便停整个前缀。离线副本停在 v，涉及数据的 v+1 已完成，旧 part 也已清掉，只要副本未注销，保留量仍可持续增长。不是所有普通 mutation 都会被卡。建议统一有效成员判据，先证明过期实例不能再发布旧 part，回归时可从当前结构重建，再解除保留；不能只删版本检查。

### 局部 L2：后台清理先全读，最后才分工

M:1621–1628 有分组；具体分组时机为推断。~RestartingThread:232 和 OutdatedPartsQuorumThread:327–388,435–456 表明每个就绪可写副本都先读全量 outdated 内容，再 fresh 取成员，再截断，最后才按批名选组。B 批、R 副本一轮 O(RB) 内容、O(R²) 成员检查；超保留线还有 ~Mutations:1015–1075 的全表扫描。建议先按批名分工、再读内容，截断由有限清理者执行，保留最终成员版本检查；指标统计不要强迫全员扫描。属周期任务，不与 A1 重复计数。

### 局部 L3：远端可见性等待实际串行轮询，与已定方案相反

PR 117365 证明等待语义，不证明传输。设计:655–659,1268 明定纯结构 watch，其他并发各一次。~AlterMutations:686–738 实为每 200 ms fresh 取集合、批读版本；~Consistency:188–257 每轮 fresh 取集合，串行问未 READY 的副本，已答复且 host 未换代的会跳过。~InterserverEndpoints:307,352–401 对端每 10 ms 检查，最多 2500 ms 就回 WAITING。100 个目标若各耗满，首轮仅远端等待即可约 250 秒，未计网络；不是一般延迟预测。建议结构走版本 watch，其他复用一个端点做有界并发、应用进度通知，重试仅针对未完成或换代者。已批准的是 HTTP 语义，不是此轮询实现。

### 只登记与未定性项

- **F9 已批准。** 上述 PR 证实每副本报告版本；它不是每副本 part 集合或复制位点。~Sink:728–747 读自己一个标量，检查 version 和 czxid，不等全员；~Mutations:979–999 先看副本再看 part，封住旧结构在截断扫描后发布的窗口。检查的是本副本报告版本超过 part，不是任意副本刚提交全局 ALTER 就必败。S:504–508 的 ABORTED 只说本 part 没提交。拒绝可解释，官方是否同样拒绝证据不足。保留这一边界，别改成所有写都查所有副本。
- 六类 HTTP（S:1213–1274）：视图、提示、内存元数据有回退；协调分配、旧件确认有官方痕迹，通信失败影响进度；第六类 ~Consistency:172–257 供 ~Mutations:888、~PartitionCommands:892、S:2664 等待远端可读。在线 peer 断 HTTP 时显式同步不能成功，即使共享提交已完成；结构 ALTER 等版本另走 Keeper。官方是否也用第六类 HTTP 证据不足。建议保留语义、单列连通性要求，不发明每副本队列。
- S:774 创建空 mutations_pointer；在 SMT 本体只找到声明说明和创建，没有消费或推进。不是复制队列。复核设计:613,1541 和 [issue 64874](https://github.com/ClickHouse/ClickHouse/issues/64874) 的现场日志（第三方旁证）后，保留节点有依据；不把名字脑补成完成凭证。该日志也旁证 metadata_version 路径，不能证明 F9 的具体 CheckStat。

### 只登记（续）：总账已有项和实现范围

- 总账二:16–19 已登记 CLEAR 旧索引、脱离后重挂、跨表/恢复丢转换史、Wide 同名旧文件。共享代码能解释相同行为，不能证明符合官方 SMT。尤其中间两项总账自己列了与 RMT 不同的例外。~PartitionCommands:595–618,795–826,1413–1415,1530 和 S:3077–3079 证实版本、历史、目标表的边界。建议把旧值列为结果正确性限制，独立留回归；本轮未复现四例，不另算四个架构偏离。
- 总账二:20–21 已登记辅助 Keeper 组合、跨 shard DDL finished。~AlterMutations:583–586 将数据库写入拼进同一批，同一 Keeper 有原子性理由；跨 shard 的归因未复核，不能当成 SMT 表复制机制。
- 总账三:27–32 已登记事务、STREAM、Ordinary、table_readonly、临时表、单 Keeper 盘、Packed 单文件链接、块号从 0。S:220–237,1499–1500 确认其中的 UUID、盘、设置和事务限制（FORCE 有例外）。单盘简化原子域有理由，不证明官方只能单盘。基线 tests/queries/0_stateless/04146_minmax_block_number_upgrade.sql:2 明说 RMT/SMT 从 0 开始，这项应移出偏离。其余未逐项重验；不因 RMT 不支持就推定官方 SMT 也不支持。
- 总账一:11 已登记对象写后读问题。D:106 的可见性以共享存储可读为前提；换节点 404 会破坏这个前提，作为上线阻塞合理。不是增加副本传输或写入仲裁的理由。总账一:12 仓库权限与本题无关。

## 4. 总账要补或改

1. 增列 A1、L1–L3。A1 是我按百副本目标作的架构验收判断，不是已测出 300 副本跑不动。L1 是设计:626 明写的保守条件，不能把它说成官方 cutoff 本身；L2 的分组仅减少后半段工作。L3 与设计直接不符。把总账:9 的笼统“结构变了”改为本副本版本越界或检查冲突后发现节点换代；同一实例仍允许则内部重试（~Sink:874–890）。~Sink:305–342 逐 part 提交，客户端重试应考虑前面已成功的 part。
2. **容量**：设计:1132–1175 只算 leader 的 P+H，漏 A1、L2 和每副本 mutation 检查。S:1654–1710、~Sink:752–756、ReduceBlockingPartsTask:114–156 表明块号是分区父节点加在途锁，非每插一块永留一节点；~AlterMutations:173–206,308–329、~MutationEntry:19–21 每条变更留受影响分区的号与实例，M 条覆盖 P 分区为 O(MP) 数据，不乘副本。~PartsUpdater:170–200、~Mutations:331–360,475–519 则可让 R 个副本每轮都查 M 条 stat，并为未完成项反复列分区锁、part。共享 part 记录和文件树不乘 R，本地各自物化会乘 R。~PartsUpdater:91–111 热分区仍整分区重读。设计:1159–1162 的写入估算漏分区与锁实例检查，合并仍算公共 metadata 检查而 ~MergeMutateTask:411–419 明确没有。建议按实际请求列表重算。
3. **同步语义**：设计:754–755 与 S:2672–2685 不符。STRICT 没有额外等意图（~PartsUpdater:248–261,692–698），FROM 明拒。基线 02962_system_sync_replica_lightweight_from_modifier.sh:2 仅跳过，不证明官方支持或不支持。登记实现边界，别仅为同名照搬 RMT。
4. **无状态范围**：src/Interpreters/SharedDatabaseCatalog.cpp:39–59 为不支持；S:617–660 需匹配表身份和结构。丢掉计算节点无需复制已发布 part，但新机仍须由库层提供 DDL、UUID、路径和注册，不能把表引擎验收写成整套 Cloud 弹性扩缩验收。设计:711,1254 定的过宽限读可能失败也应登记。
5. **删除与孤儿分开**：正常删除由盘:2463 加入 dead 和 src/Disks/DiskObjectStorage/Replication/BlobKillerThread.cpp:98–190 执行。设计:319–329 将上传成功、未发布即进程退出的孤儿交程序线；实际 programs/shared-merge-tree-garbage-cleaner/SharedMergeTreeGarbageCleaner.cpp:36–40,74–100 只捡 pending copy，盘:1325–1367 是复制路径，普通写 src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:351,772–785 的 written_blobs 在内存。不能据工具名宣称兜底。登记可能泄漏及外部核账需求；官方闭源工具覆盖面未知，不建议无依据按年龄清对象。
6. **盘表边界和备份**：~Sink:767–775 与盘:2538–2552 通过 additional_requests 合成同一事务，表管可见性、盘管引用，未见第二套表提交日志。普通事务证明和 INSERT memo 的调用入口、重试责任不同，不宜见两个 ID 就合并。设计:740 的“照基类”不完整：src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp:305–332 对 Keeper 共享 shadow 特判，包事务后才回调，避免失败清理同伴结果，有实际理由。设计:762 的轻快照分线合理，总账仍应写清锁检查不等于可以备份快照。

## 5. 未核实范围

静态独立审查。按交办先核基线，再读实现，最后按主题核设计及总账；未读其他审查报告。只读 Git 查询，未编译、启动、连 pod 或重跑测试。未全量逐行核完 126 个 src 变动文件和设计历次审查附录。未实测多机延迟、故障恢复、S3 一致性、长读、快照或容量。官方私有源码不可见；索引引用的更新与快照网页未逐段在线重核。系统表核了基线 D 与 src/Storages/System/StorageSystemReplicas.h:15–24、实现 StorageSystemVirtualParts.cpp:41–59 和 ~PartsUpdater:157–159，未校验所有列和事件计数。未知协议不以“看起来像 RMT”定罪。

