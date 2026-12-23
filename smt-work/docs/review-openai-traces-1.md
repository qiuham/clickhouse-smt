# SMT 第二次独立审查：官方痕迹

## 1. 总判断

新增 **19 条：必须改 9、建议 9、只登记 1**。最先处理 C12 的成功返回后读旧值，再处理 C4 的整包传输、B2 的回收停滞和 C1 的重试失效。没有发现第二套持久复制日志；但 RMT 队列设置和故障点确实漏进了 SMT。这里的“新”相对指定合并结果和总账，按独立行为计，不按空符号数计。

官方口径只取 a6aeb2cf4；实现取 5b642f227。S 指 src/Storages/StorageSharedMergeTree.cpp，~X 指 src/Storages/SharedMergeTree/SharedMergeTreeX.cpp，M 指 src/Storages/MergeTree/MergeTreeSettings.cpp，测试短名在 tests/queries/0_stateless 下。前次合并结论的六项不重复计数。

## 2. 新偏离

|编号、方面|官方证据及等级|实现|后果、建议|严重度|
|---|---|---|---|---|
|T1 测试：把 RMT 专属 CHECK 故障点接进 SMT|04506_check_table_retryable_zk_error.sql:6–9 “The failpoint lives only in `StorageReplicatedMergeTree::checkDataNext`”；src/Common/FailPoint.cpp:139 `ONCE`。直接|S:2732–2741 同时埋了 RMT 注入与 SMT 自己的两个暂停点|全局单次注入会被 SMT 抢走。删 RMT 注入，保留 SMT 点和真实瞬时错误上抛。不是拿掉重试语义|必须改|
|B1 留白：绕开官方跨表指标聚合，自建全局表注册表|src/Common/AggregatedMetrics.cpp:145–176 专给六个 `SharedMergeTree*Replicas` 注册 0/1 分位，:181–195,228–244 提供随对象撤销的 GlobalSum/GlobalQuantile；同目录 tests/gtest_aggregated_metrics.cpp:8–9。接口直接，闭源调用方式推断|~ReplicaSet:43–105 每次锁全局 map、遍历全部表；S:1303–1306 又自己实现 exchange 差量|表数 T 时每张表刷新一次共 O(T²)，独立于前次的副本数平方。六项直接持有 GlobalQuantile，和量用 GlobalSum，注意官方桶上界 500、注册和注销时机。分区数不在这六项里，不直接套用|必须改|
|B2 留白：PartsKiller 批量上限没有限制 Keeper 返回的名单，坏前缀会饿死后续记录|src/Core/ServerSettings.cpp:1371–1372 “Bounding the batch keeps the listing and multi-get within the Keeper operation timeout”；src/Common/ZooKeeper/IKeeper.h:607–612 “strict limit for number of listed nodes”。直接；具体 API 推断|~PartsRemover:118–138 先 getChildren 全拉排序再 resize；:145–155 解析失败原地留下；:175–176 broken 只报本批|积压时名单先超时；limit=1、字典序第一条损坏时第二条永不进入。与已批 outdated 分工不是同一阶段。优先核用 ZooKeeper.h:466–468 的有界 listRecursive，注意特性开关、全路径、子锁和坏项隔离；KeeperStorageImpl.cpp:800–835 只限制返回，服务端仍枚举，不宣称解决全部成本。坏项不能当已删|必须改|
|B3 留白：Keeper 盘没有给官方仪表盘提供计数|src/Common/ProfileEvents.cpp:1014–1030 “Number of times a request was made to Keeper”等，CurrentMetrics.cpp:557；src/Storages/System/StorageSystemDashboards.cpp:1410,1429,1448,1467,1486,1505 六条 SQL 直接消费|src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:815–863,2533–2552,2608–2611 有真实缓存和提交，只报另一组 blobs.list 等事件|六个面板可一直为零，容量验证不能用。先在盘读写、缓存、重试共用点接原事件，区分请求和路径数。不为凑计数实现不存在的回收分支|建议|
|B4 留白：三种 fetch 选择与同伴顺序混为一谈，所有后台作业记成 Full|src/Common/ProfileEvents.cpp:1409–1414 “Number of parts selected by selectPartsForRendezvousFetch”等三组；:1428–1431 又单列 peer/S3。直接，算法未知|S:1915–1920 只换同伴排序和种子；~PartsUpdater:998–1038 全部后台成功入队都记 Full，且传 startup=false，强制路径 :1095–1112 没同类记账|按自己定义 Full=startup 也对不上。区分选哪些 part 和从谁取，按真正选择点计时计数；无依据不猜三套调度算法|建议|
|B5 留白：Packed mutation 没接文件顺序提示|src/Storages/MergeTree/MutateFromLogEntryTask.cpp:307–313 和 MutatePlainMergeTreeTask.cpp:120 的 Cloud 路径都有 `setPreferredFileOrder(new_part->getPreferredFileOrder())`；DataPartStorageOnDiskPacked.cpp:774 消费。直接，SMT 沿用为推断|~MergeMutateTask:299–313,326–329,499 只设预热标志；IMergeTreeDataPart.cpp:646 仅 COMMON_METADATA_FILES，普通合并另有 MergeTask.cpp:2397|变更与写入、合并的 Packed 布局优化不同，不是硬链接不支持。统一在 mutation writer finalize 前给具体 part 的顺序，先核 writer 尚未完成|建议|
|T2 测试：用 RMT 队列长度限制 SMT 的任务容量|01451_replicated_detach_drop_part_long.sql:3,10–11,45 “depends on max_replicated_merges_in_queue”，另一个 01451:2 同；M:509–512 “ReplicatedMergeTree queue”。前两句直接，SMT 应忽略为强推断|S:2189–2203、~MergeSelectingTask:406,537,562,808、MergeWorker.cpp:96、MergeCoordinator.cpp:522 把这个值做硬上限|置 0 连变更认领、接管、协调者 auto 都可停。应按执行池真实容量，去掉 RMT queue 上限，用 SMT 停分派开关。反证 replication.lib:20,34–35 也给 Shared 表设 0，但那是共用辅助函数、无 SMT 停合并断言；不如两个明确跳过理由强。01155:4 的 mutations_in_queue 没接是对的|必须改|
|C1 注释：顺序一致读的重试次数和退避被内层固定重试绕过|Q:8788–8795 “Max retries for parts update”；SettingsChangesHistory.cpp:305–307 “reduce sporadic UNFINISHED errors”；BuzzHouse/Generator/SessionSettings.cpp:1680–1690 对三个值分别随机。直接|~Consistency:58–75 外层按设置，~PartsUpdater:83,248–268 内层 10 次，按 100 ms × 次数睡；:91–114 发现中分区变化就不完整|设 max_retries=0 仍可做十轮、等 4.5 秒；设大于 10 内层 UNFINISHED 又直穿，外层末轮还白睡。将一次强制更新与重试策略拆开；一致读由查询设置唯一控制，保留强制直读和真实错误|必须改|
|C2 注释：虚拟分区 discovery_batch 只改变 for 循环外形|M:2272–2274 “How many partition discoveries should be packed into batch”；ZooKeeper.h:409–423 已有按路径向量的 tryGetChildren。直接|~PartsUpdater:417–418,517–546 双循环，:87–115 对一个分区同步取子集、数据、stat，再做下一个|调 1 或 100 的请求序列相同。按批发起列举、读记录与复核，独立采纳每个稳定分区，不改变跨分区原子性|必须改|
|C3 注释：强制同步误用启动期 peer 开关|M:1669–1676 “on startup”；SettingsChangesHistory.cpp:1505 “instead of S3 on startup”；BuzzHouse TableSettings.cpp:628–629 是独立开关。直接|~PartsUpdater:248–260,1100–1111 将 force 当 startup，S:1895–1898 据此选开关。S:2685、~Consistency:65、~LightweightUpdate:208 都传 true|常规关、启动开时，运行期 SYNC/SELECT/更新新认领的加载也会询问 peer；反向设置则错过。只有 ~RestartingThread:280 的激活应标启动，强制刷新另传|必须改|
|C4 注释：peer 接口可以直接传小型 Packed 整包|M:1670–1671 “in memory data (like primary key, partition info…)”；DataPartStorageOnDiskPacked.cpp:633–639 “data.packed shares every file it contains”，:1146–1166 已有索引序列化。直接；官方具体协议推断|~InterserverEndpoints:411–413,656–676,702–736 只排 .bin 和几类 marks，未排 data.packed；Keeper/MetadataStorageFromKeeper.cpp:812–846 只核缓存尺寸。S:1948–1962,1986–2002 接收文件内容|可导出目录且命中缓存、单包≤16 MiB、总量未超限时会读盘并通过 HTTP 带走列数据。前次只登记“传输方式”，实际已越过元数据边界。按可传的元数据类别正向选择；Packed 仅传原有索引，缺失从共享盘取。不是断言所有 Packed 都会传|必须改|
|C5 注释：变更选择绕开候选分区提示和刷新阈值|M:1558–1562 “Will reload merge predicate … ratio is higher”；DistributedMergePredicate.cpp:18–26 “Hint avoids listing partitions that we don't really need”。直接|~MergeSelectingTask:343–355 合并有 hint，:477–492 变更另传空 optional 查全表锁并遍历本地所有活跃件；MergeCoordinator.cpp:639 同用|少量分区 mutation 也按全部分区查。按变更目标构造 hint，按阈值复用或更新谓词，保留 patch/in-flight 检查|建议|
|C6 注释：普通 ATTACH 不读 SMT 同步开关，强制同步失败也返回成功|Q:8550–8551 “after MOVE/REPLACE/ATTACH partition operations”，SettingsChangesHistory.cpp:930 “By default parts are always synchronized”。文字直接，ATTACH 是否只指 FROM 未明|~PartitionCommands:843–877,1290–1301 普通 ATTACH 传 false，仅看 alter_sync；:1443,1557–1558 跨表才看 SMT 开关；强制刷新异常统一记日志|alter_sync=0 且 SMT 开关开，普通 ATTACH 直接返回；即使跨表强制更新失败也可能读旧集。补故障和两开关组合测试，区分已提交但未同步，不要自动重放分区命令|建议|
|C7 注释：冷件读和自动预热整条链缺失|M:2210–2234 “all nodes to load new data parts”；Q:8122 “Exclude new data parts from SELECT”，:8132 “read from those parts instead”；MergeTreeData.h:2249–2250 已留 regexp。直接|~Sink:562、~MergeMutateTask:311 只写 is_prewarmed；S:1403–1439,1972–2005，~Consistency:117–136 无按冷热选择，五个开关无运行读取|显式要求跳过冷件时结果集也不同。用同一选件入口覆盖正常读和快速计数；旧来源替代需有完整覆盖及引用保护。默认关闭，非默认能力不能算已支持|建议|
|C8 注释：坏 part 只重试，缺失自动处置链|M:1419–1423 “deny automatic detach”；tests/docker_scripts/stress_tests.lib:406 “SharedMergeTreePartCheckThread” 和 “it is lost forever”。阈值直接，线程只有名字|~PartsUpdater:1022–1032,1136–1158 失败重试/抛错，S:2737–2752 CHECK 只报告；两阈值零使用|永久坏件可能持续阻塞加载。补能区分瞬时错误、并发移除和永久坏件的检查；两阈值都遵守，不能遇到对象临时 404 就摘除。闭源判坏协议未知|建议|
|C9 注释：协调者无条件留五分之一给变更|M:2153–2156 “Number of merge entries … prepare and distribute”，auto 等于单副本任务数乘活跃数。目标直接，是否允许硬预留未知|MergeCoordinator.cpp:516–533,568,595,637–649。target=10 且无 mutation 也只能准备 8 个普通合并，只有 mutation 时至多 2 个|不是对正在运行数量的硬上限。把公平性保留改为有竞争才生效，空余配额可借用；官方内部调度未知|建议|
|C10 注释：切到附加数据关闭模式没有作用|M:2142–2144 “Enables writing attributes into virtual parts and committing blocks in keeper”；SettingsChangesHistory.cpp:1503 false→true，BuzzHouse TableSettings.cpp:580 仍生成两值。直接|~Sink:613–614,739–743 固定写入操作和记录；~MergeMutateTask:384–389 固定写版本、意图和尝试号；~MergeSelectingTask:84,490–491 固定 with_data=true|关闭无效。具体哪些字段可省证据不足；先登记仅支持开启布局，不能盲删 F9/接管或轻更新所需数据|只登记|
|C11 注释：虚拟视图总耗时漏同伴命中|P:1362–1373 “Virtual parts update microseconds”，另列 Keeper/Peer 子项。直接|~PartsUpdater:273 总数先增，:305–307 记 peer，:391–392 成功即退，:413–414 才同时创建总耗时和 Keeper 计时|命中率越高平均耗时越失真。总计时移到总次数旁，子项各记各的|建议|

|C12 注释：轻量更新已提交但本地没装上，仍向客户端报成功|docs/reference/statements/update.mdx:42–51 “Immediately visible in SELECT queries through patches application”，明确含 Shared；docs/products/cloud/features/infrastructure/shared-merge-tree.mdx:110 同机读。直接|~SinkPatch:336–369,386–388 成功后逐件 load；S:2091–2104 返回 false 或抛错时，前者仅触发后台，后者也只记警告。~Sink:531–535 普通插入异常反而明确上抛|暂停后台视图更新，发布后本副本读取某个 patch 元数据失败，下一条本机 SELECT 可读旧值或只见部分更新。与已批“盘和表同一 multi”不同，是提交后的可见性。优先直接装已发布对象；失败需同步到包含结果或后继的视图，仍失败明确告知已提交、不可盲重试非幂等 UPDATE|必须改|

### 其余留白怎么判

- `CLICKHOUSE_CLOUD` 202 处、102 文件。按基线逐文件提取块及上下文。表直接分派：AsyncBlockIDsCache.cpp:162 显式实例化由 ~Sink:603 使用；StorageSystemReplicas.h:24 双池、MetadataStorageFactory.cpp:151–176、Packed.cpp:570 起的 tryCommit 已有实现对接。Full.h 的声明由 main DataPartStorageOnDiskFull.cpp 补定义。S:2107 的分布式补片与 ReadFromMergeTree.cpp:2428,5019 对接；不能把 main 后加的接口倒推成基线原话。MergeTreeData.cpp:6257–6258,6305 使用 M:3201 的 isSMTReadonlySetting。
- FunctionsMergeTreePartInfo.cpp:5 只有意图头，BackupCoordinationReplicatedTables.cpp:5 只有 SMT 变更头，不能证明要怎么解析。ZooKeeperRetries.h:300 “This is used in SharedMergeTree” 的 unconditional_retry 只有自身消费，无 SMT 赋 true；~Sink:874–890 自行处理检查冲突，有条件重试不等于无条件重试，留证据缺口。官方 Packed.cpp:1145–1168 可传 part header，main IDataPartStorage.h:400–401 有虚接口但无调用；~InterserverEndpoints:673–736 是列缓存文件再读盘。属前次已登记的内存传输问题。
- 目录、权限掩码、SharedSet/Join、轻快照、分布式缓存、无状态 worker、KMS、Iceberg、HTTP 就绪和测试构建开关不等于 SMT 表引擎。仅有注册或 NOT_IMPLEMENTED 不算完成，也不算表内另造一套。src/Common/ErrorCodes.cpp 未命中 SMT 专名。

## 3. 零引用

按基线索引定位设置段，补扫相邻 Keeper 盘、协调合并、预热、快照、SharedSet，查 `5b642f227` 的 src、programs。零指没有运行时使用/生产，剔除声明、历史、文档、测试、BuzzHouse、仅查询指标的 SQL。名字按行内花括号展开，逗号分隔，不含空格。Q = src/Core/Settings.cpp，V = src/Core/ServerSettings.cpp，P/C/F = src/Common/ProfileEvents.cpp、CurrentMetrics.cpp、FailPoint.cpp。故障点只有名字，不宣称知道闭源插点。

|名字（组内数量）|官方说明或名字含义|功能|该不该接|
|---|---|---|---|
|`shared_merge_tree_max_suspicious_broken_parts{,_bytes}` (2)|M:1419–1423 超过数量/字节禁止自动 DETACH|坏件处置|应补完整判坏路径，不能只开自动摘除|
|`shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations` (1)|M:1558 仅变更候选比例过阈值时重载 predicate|选择|应接，见下|
|`shared_merge_tree_postpone_next_merge_for_locally_merged_parts_{rows_threshold,ms}` (2)|M:1629–1636 刚本地合完的大件暂缓再合|公平性|已登记|
|`shared_merge_tree_update_replica_flags_delay_ms` (1)|M:1677 定期重载本副本 flags|成员|有消费者再接，不自创 flag 协议；S:759 仅建空节点|
|`shared_merge_tree_enable_keeper_parts_extra_data` (1)|M:2142 虚拟 part 和提交块附加属性|元数据|应区分可选和正确性必需字段；不能直接关版本保护|
|`cache_populated_by_fetch`、`cache_populated_by_fetch_filename_regexp`、`cache_warmer_threads`、`ignore_cold_parts_seconds`、`prefer_warmed_unmerged_parts_seconds` (5)|M:2210–2234、Q:8116–8132 后台预热、过滤文件、排除冷件或读暖来源|本地文件缓存及可见性|应成组接，与 mark/主键预热不同|
|`compact_parts_max_bytes_to_buffer`、`compact_parts_max_granules_to_buffer`、`compact_parts_merge_max_bytes_to_prefetch_part`、`merge_max_bytes_to_prewarm_cache`、`merge_total_max_bytes_to_prewarm_cache`、`merge_tree_compact_parts_min_granules_to_multibuffer_read` (6)|M:238–257、Q:7233 条带字节/粒度、整件预取、单件/合计预热、多缓冲读阈值|通用 MT IO|不在 SMT 表层另写|
|`notify_newest_block_number`、`use_shared_merge_tree_log_pipeline` (2)|M:2269 通知 SharedJoin/Set；V:1294 日志经 S3 入 SMT|其他 Cloud|另线|
|`distributed_cache_{throw_on_error,log_mode,fetch_metrics_only_from_current_az,connect_max_tries,read_request_max_tries,write_request_max_tries,receive_response_wait_milliseconds,receive_timeout_milliseconds,wait_connection_from_pool_milliseconds,bypass_connection_pool,pool_behaviour_on_limit,alignment}` (12)|Q:7619–7654 抛错、日志、AZ、重试、响应等待、池和对齐测试|分布式缓存|不在 SMT 接|
|`distributed_cache_{max_unacked_inflight_packets,data_packet_ack_window,discard_connection_if_unread_data,min_inflight_bytes_to_discard_connection_on_seek,min_bytes_for_seek,credentials_refresh_period_seconds,read_only_from_current_az}`、`write_through_distributed_cache_buffer_size` (8)|Q:7657–7678 ACK、丢连接、seek、刷新、区域、缓冲|分布式缓存|另线|
|`distributed_cache_{connect_backoff_min_ms,connect_backoff_max_ms,prefer_bigger_buffer_size,connect_timeout_ms,receive_timeout_ms,send_timeout_ms,tcp_keep_alive_timeout_ms,use_clients_cache_for_read,file_cache_name,client_id,registry_show_certificate_and_signature}` (11)|Q:7684–7717 退避、缓冲、超时、客户端、CI、展示|分布式缓存|另线|
|`SharedMergeTree{AssignedCurrentParts,MinPartitions,MaxPartitions}` (3)|C:465,475–476 合并/变更锁定件数，跨表最小/最大分区数|表指标|应接，不应全表扫描|
|`SharedMergeTreeSelectPartsFor{RendezvousFetchMicroseconds,RendezvousFetchParts,CoordinatedFetchMicroseconds,CoordinatedFetchParts,FullFetchMicroseconds}` (5)|P:1409–1413 选择耗时和件数|fetch|应接 B4。FullFetchParts 非零引用但记错|
|`SharedMergeTreeSnapshotDeadLocksReclaimed` (1)|P:1426 已死快照回收节点或子树数|轻快照|另线|
|`CacheWarmerBytesInProgress`、`CacheWarmerBytesDownloaded`、`CacheWarmerDataPartsDownloaded`、`IgnoredColdParts`、`PreferredWarmedUnmergedParts` (5)|C:477、P:714–717 在途、下载、冷件跳过、暖来源选择|预热|随读路径接|
|`MetadataFromKeeperCacheObjects`、`MetadataFromKeeper{CacheHit,CacheMiss,CacheTooManyInvalidated,CacheUpdateMicroseconds,UpdateCacheOneLevel}` (6)|C:557、P:1014–1018 缓存对象、命中、失效、耗时、逐级更新|Keeper 盘|见 B3|
|`MetadataFromKeeper{TransactionCommit,TransactionCommitRetry,CleanupTransactionCommit,CleanupTransactionCommitRetry,Operations,IndividualOperations,IndividualOperationsMicroseconds,Reconnects}` (8)|P:1019–1026 两类提交与重试、请求/路径/耗时、重连|Keeper 盘|见 B3|
|`MetadataFromKeeperBackgroundCleanup{Objects,Transactions,Blobs,Errors}` (4)|P:1027–1030 旧对象、事务令牌、空 blob 布局、失败|Keeper 盘|按实有任务接|
|`SharedCatalog{StateApplication,DropLocal,DropZooKeeper}Threads{,Active,Scheduled}` (9)|C:535–545 应用、删本地和删 Keeper 的线程总数、活跃、排队|Catalog|另线|
|`SharedDatabaseCatalogTablesInLocalDropDetachQueue`、`SharedCatalogDropDetachLocalTablesErrors`、`SharedCatalogNumberOfObjectsInState` (3)|C:551–555 本地删除队列、失败、对象数|Catalog|另线，BuzzHouse 查询非生产|
|`SharedDatabaseCatalog{FailedToApplyState,StateApplicationMicroseconds}`、`SharedCatalogStateFetchFullFallback` (3)|P:1574–1576 应用失败、耗时、回退全量|Catalog|另线|
|`smt_{restore_attach_retry,backup_keeper_session_expired_always,detach_part_replica_set_change_before_commit,get_status_pause_before_keeper_read}` (4)|F:57,71,63,60 恢复、备份失会话、DETACH 换成员、状态暂停|表故障注入|可补有对应语义的点|
|`smt_commit_tweaks_gate_{open,close}` (2)|F:58–59 门开关|提交|目的不明，先不接|
|`smt_{dont_merge_first_part,mutate_only_second_part,wait_next_mutation,mutate_task_pause_in_prepare}` (4)|F:129–130,155,302 限定合并/变更对象及暂停|调度测试|可接|
|`smt_merge_selecting_task_{pause_when_scheduled,reach_memory_limit,max_part_size}` (3)|F:303–305 调度暂停、内存和大小限制|调度测试|可接|
|`smt_{simulate_part_removed_during_load,part_update_duplicated_part}`、`meta_in_keeper_create_metadata_failure` (3)|F:132,319,66 加载时消失、重复件、创建盘元数据失败|表/盘测试|建议补故障覆盖|
|`smt_lightweight_snapshot_{fail,table_path_session_expired}`、`system_log_pipeline_fail_after_smt_restore` (3)|F:72–73,144 轻快照、日志恢复|其它 Cloud|另线|
|`shared_set_{sleep_during_update,full_update_fails_when_initializing}` (2)|F:147,306 更新睡眠、初始化失败|SharedSet|另线|
|`backup_from_snapshot_{fail_after_batch,fail_after_lock_file_creation,fail_before_batch_checkpoint,fail_before_manifest_init,fail_before_progress_cleanup,pause_holding_admin_lock,pause_after_admin_lock_release,pause_before_holder_multi,pause_before_mount_parent_removal}` (9)|F:255–259,265–268 快照备份进度、管理锁、挂载暂停|快照备份|另线|

合计 **128**：设置 51，指标 17，事件 30，故障点 30。设置索引映射 141 个候选（含 56 个有效 `shared_merge_tree_*`，其中 7 个零使用）；两个 obsolete 开关不计。`MergeTreeSnapshotCommitThreads{,Active,Scheduled}` 虽无字面调用，src/IO/SharedThreadPools.h:65 和 .cpp:143–146 宏拼接，已排除。18 个 CoordinatedMerges 指标事件均有调用。`after_snapshot_clean_pause` 也有调用。这里不是把整个 ClickHouse 的无关零引用都列进来。

## 4. 标签对照

按文件合并：243 个查询文件，逐个取基线原文检查标签及相邻续行。94 个有 reasons 索引，另有 67 个有追加行，82 个仅一行标签。按追加行关键词分桶，优先仲裁、结构、块号、控制、加载、变更、RMT 路径；不重复计。标签本身只证明跳过。

|组（文件数）|官方行为|实现|判断|
|---|---|---|---|
|仲裁 16|00732、01513、04337 等不走副本 quorum|~Sink:734–775 共享 multi|一致；不是没有 Keeper 仲裁|
|结构、语法、盘 32|01164 要 UUID，02442/02735 禁辅助 Keeper，05457 要 Keeper 元数据盘，04150:2–6 不经 RMT granularity 检查|S:218–237；~PartitionCommands:1305–1319,1458–1475 只走结构兼容判定，不调 canReplacePartition|主线一致；只读设置见下；旧语法和普通引擎专用能力不据标签外推|
|块号 11|04146_minmax_block_number_upgrade.sql:2 等明确从 0|S:1654–1693 分区分号|一致|
|控制和同步 11|02438 默认 LIGHTWEIGHT、02319 不等结构；01013、02491、02950 不支持停 fetch/cleanup；02440 不在停合并时认领 mutation|S:2155–2170,2669–2685；~MergeSelectingTask:314,561；MergeWorker.cpp:98|两项已批。04403:6 的 RMT 专用 sleep 没接，符合|
|加载与清理 8|02482、05227/8、05618 重启不装 inactive；03673 等不按本地缓存寿命|~PartsUpdater:692–698；S:2058–2075|一致。03822 不能据此做每副本 detached|
|非确定性和变更 10|01017:3、02842 允许非确定变更；02597 只说不同；04658 不按每副本完成|src/Interpreters/MutationsInterpreter.cpp:2653 只限制 Replicated 前缀；~Mutations:475–519 共享完成判据|前后两项一致，细节未知|
|RMT 路径 47|05053 无复制日志；04146_stop_pulling 不用每副本更新任务；05842:4 不跨 shard 搬；故障点、路径、队列专属|S:563–566；~PartitionCommands:1458–1475 是表间 MOVE，不是跨 shard|架构一致，不应为了过这些测试添加 RMT 队列|
|替换、成本和杂项 26|含替代测试、太慢、无具体理由；00814 非精简头不支持，00980 修改设置可行|S:1720–1740 自有 part 记录；~AlterMutations:139–149|无证据需接 RMT 旧头；测试替代不证明功能等价|
|仅一行标签 82|另查 test-mentions。02731、04338:2 明说不从普通 MT REPLACE；02842 见上；其余许多只有跳过|~PartitionCommands:1308–1310 检查源；S:2675–2676 拒绝 FROM|源类型一致；02962 跳过不能证明 FROM 要支持|

**对已批第 6 条的补证**：04062_table_readonly_replicated.sh:3–5 明说替换后 CREATE 成功；但 04357_table_readonly_background_moves.sh:5–6 也明确写 `the table_readonly setting is rejected on ReplicatedMergeTree/SharedMergeTree`。两处冲突。前者描述具体 CI 结果，权重更高；后者是排除非目标引擎的概括。不能从前者推出 ALTER、后台调度也都支持。04063_table_readonly_on_cluster.sql:8–15 实际只建普通 MT、再 ALTER，名称里的 Replicated 是注释。S:236 与 ~AlterMutations:144 是两个入口，建议分开验。

## 5. 失败样本

881 行全部按测试名匹配基线测试文件并扫正文、错误摘要。字面 `Replicated\w*MergeTree` 27 行（含注释、字符串、混合用例，不等于 27 条 RMT 失败），其余含 MergeTree 853，仅其他 1。没有与 243 个精确标签文件同名的失败。按摘要互斥拆分：392 条只有 diff，158 条首错语法，96 条 Keeper 盘要求，余 235 条其它。摘要不是实际输出；不能把 392 条默认算改写问题。

- 有实现对应的已知差异：TSV 04161、04329、04538、**04935_text_index_lazy_alter_conversion** 都明报 F9（S:504–508），04935 应补作回归，不等于已在 main 复现。03924、04063、04321、04490、04491 是 table_readonly 拒绝，其中 ALTER 并非 CREATE。02835、04402 是 Packed 链接；04235_replicated 是 STREAM 超时，只能列待确认。
- 27 个字面命中的 TSV 行逐组：9/164/340 语法；120/157/172/234/306/747/830 建表参数、临时表、路径、库或刷新视图限制；203/532/595/681 见上；621 类型约束。余 12 个 diff：1 OPTIMIZE 异常文本；39 CHECK 分片名；47 同测 MT 和 RMT 的 REPLACE、system.parts 和 mutations；68 强依赖 STOP REPLICATION QUEUES、quorum 及 part_log；111 注释/DDL；130 本地引用计数及停清理；327 插入级别；359 投影；396 异步去重；772/792 并行副本；854 延迟加载。均不足以单凭 diff 判新版错误。尤其 03662 的 reference:1–3 同时检查引擎名和 3/3/2 行，~Sink:270,323,359 已分区过滤；没看到实际三行前不能排除丢行，也不能认定丢行。
- 04621/04645 的 `Cannot filter 1 of 2` 是视图合块后部分去重失败，不是 03662 的跨分区 token 泄漏。04621.sh:5–12 明说经过视图保留每个 token；~Sink:168,352–366 走 replicated 窗口与冲突过滤。普通 MT 的非复制窗口不能当 SMT 规格。备份多例报 `Replica ... already exists`，tests/clickhouse-test:365–386 用文件名、进程号、有限随机数拼路径；这是碰撞线索，不证明每一例。03100 系列另有直接设置禁分派和 SMT 故障点，不能把所有普通表改写失败等同轻更新偏离。
- 官方 runner 本身会改写/跳过：tests/clickhouse-test:379–408,3125–3177,6503–6508。Cloud 限制显式 replica_name，但非 Cloud 替换本来就注入名称。src/Storages/MergeTree/registerStorageMergeTree.cpp:293–338 允许特定上下文传参，不建议全局禁止。无标签仅推断；未从 881 行中单独确认新的 main 数据错误。

## 6. 覆盖统计

测试：test-tags 408/408（404 查询行、3 runner、1 集成）；test-tag-reasons 94/94；test-mentions 654/654 条索引（408 重叠、57 设置基准、93 其它查询、43 其它 runner、49 其余、4 个二进制命中提示，未读二进制内容）；TSV 881/881 机器逐项归组，重点组再读原文。没有 881 份实际 diff，也没逐案复跑。

补核无标签测试：基线 0_stateless 的 .sql/.sh/.py/.j2 按 `Replicated[[:alnum:]_]*MergeTree` 不分大小写匹配 517 文件（排除参考输出及 data_ 路径），156 有精确标签，361 无。后者逐文件读入，按第一命中分备份恢复 7、轻量更新/删除 51、分区 33、mutation 39、其他 ALTER 51、去重 43、system 45、其他 92。与 TSV 交叉 27，其余 334 不在清单，不推定已通过。字符串构造的引擎、模板展开、辅助库间接建表不保证命中。

留白：cloud-blocks **202/202**，102 文件。Backups 53、Storages 51、Interpreters 28、Disks 11、Processors 10、Databases 9、Access/Common/QueryPipeline 各 5、Server 3、Planner 2、Core/Functions/IO 各 1、其它 17。逐行比对基线并提取块上下文；重点核 SMT 接口及相邻符号。非 SMT 组件只判归属，未逐函数追到运行终点。未做全库 AST 调用图，不能保证找全索引之外的匿名留白、动态拼名和宏展开。

注释：src-mentions **657/657**（设置文件 242、Common 218、BuzzHouse 其它 27、SMT 字样 28、其它 Shared 88、噪声 51、其余 3）；cloud-comments **311/311**（设置 129、Common 1、SMT 3、其它 Shared 2、其它 175、二进制提示 1）；docs-mentions **1106/1106**（Explorer 499、指标和事件文档 279、SMT 191、其它 Shared 61、其它设置 3、噪声 2、其余 20、二进制提示 51）。这些是按文件和文本规则互斥的索引组，不是独立功能数。含多语言生成重复、CPU 超线程、Keeper LSMT、SummingMergeTree 表名等误命中。

总计 **4313/4313 行已处理**，其中 881 行 TSV，另 3432 条出处中 3376 条文本逐行与 `git show` 或只读批量取出的基线原文匹配，0 处不符。56 个 `Binary file ... matches` 仅看提示（test 4、cloud 1、docs 51），未读二进制内容。覆盖指程序逐条归组、核出处，按组人工审语义和追关键代码；不是人工完整通读数百个测试及所有引用文件。实现以固定提交为准，工作目录存在后续并行改动，不把它们计入。未编译、启动、连 pod、改代码或 Git 状态，未读另一家本轮报告。

### 注释复核中未单独列偏离的边界

- src/Coordination/tests/gtest_coordination.cpp:1463–1484 指明激活的临时节点、host 和空 Set；~RestartingThread:342–350 符合。src/Backups/BackupUtils.cpp:185–199 说 SMT 只看 Keeper，S:2907–2916、3077–3079 走可见件和 ATTACH 发布，未见扫描孤儿当正常件。Q:4201 的恢复替换在 RestorerFromBackup.cpp:881–892。Q:6547–6558 模式 2/3/4 在 InterpreterCreateQuery.cpp:1052–1064,1113–1164。引擎默认值是部署设置，不能拿 Cloud 默认直接推翻基线默认。
- tests/casa_del_dolor/properties.py:424–429 的批量可小到 1，支持 B2 的输入；:672–683,1036–1054,1242–1244 的 Keeper 盘和清理参数在 S:161–169、MetadataStorageFromKeeper.cpp:239–246 有入口。BuzzHouse SQLTable.cpp:1589–1611 确实生成盘或策略；不证明多盘策略一定成功。TableSettings.cpp:614–618 生成 load_batch=0，~PartsUpdater:991 最小设 1；M:1564 未定义 0 语义，不单报。M:1568–1572 的 leader 上限为 0 同样有歧义，~PartsUpdateLeader:281–282,460–461 夹到 1，建议先找 0 的预期。
- V:1380–1381 `keeper_multiread_batch_size=0` 写的是 “batching is disabled”。~PartsUpdater:361,417 取 1，~PartsRemover:128–130 和 ~Mutations:1035–1040 却取整个集合。前者像停用 MultiRead，后者像不再切批，语义不一致；未找到基线对零值的明确请求形状，不算另一个必须改项。M:2145–2156、SettingsChangesHistory.cpp:1478,1503–1505,1525 的任务激活、协调分配及 auto 可区分，S:2206–2210、MergeCoordinator.cpp:303–312,519–526,660 有分支，不能用 03999 的历史基准 water_filling 指控当前默认错误。
- docs/resources/changelogs/cloud/release-notes/25_12.mdx:70,216 的 condemned 系统表、SYNC 不等别的查询：有表实现，~PartsUpdater:1063–1087 等在途加载而非排空其他查询。docs/guides/clickhouse/performance-and-monitoring/analyzer.mdx:323–329 的 FINAL 指普通 SharedMergeTree，MergeTreeData.cpp:979 起按模式判断，不能推到 SharedReplacing。基线 ReadFromMergeTree.cpp:6573–6579 的无状态 worker 是专门能力，main ReadFromMergeTreeAtWorker.cpp:15–27 显式不可用，不与普通并行副本混算。
- 01451 的 RMT 设置例外按 T2 处理，不能被标签表的“架构一致”覆盖。04506 的单次注入按 T1 处理。前次已列的六项和只登记项均未当新发现；C4 是确认可以传**列数据**，C12 是**已提交后**的本机读语义，均有单独后果。
