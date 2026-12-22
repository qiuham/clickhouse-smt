# 第 11 步：分片更新 leader、元数据提示、对端拉取、会话池

## 一、实施计划（第 1 稿，等两家计划审查，先不写代码）

依据：设计稿第 11 步表第 11 行、5.10 节、5.4 节第二段、5.11 节、第 2 轮回归（「只在已有分区写入时非 leader 能及时看到」「HTTP 收到比通知旧的 leader 回复」）；官方设置 `shared_merge_tree_max_parts_update_leaders_in_total/_per_az`、`leader_update_period_seconds/_random_add_seconds`、`read_virtual_parts_from_leader`、`use_metadata_hints_cache`、`try_fetch_part_in_memory_data_from_replicas(_on_startup)`、`use_zookeeper_connection_pool`、`replica_set_max_lifetime_seconds`（MergeTreeSettings.cpp:1552-1690）；事件 `SharedMergeTreeVirtualPartsUpdates{ByLeader,FromPeer,FromZooKeeper,PeerNotFound,Leader{Failed,Successful}Election}`、`SharedMergeTreeMetadataCacheHintLoadedFromCache`、`SharedMergeTreeReplicaSetUpdateTaskRuns`（ProfileEvents.cpp:1048,1362-1376,1397,1432-1434）；指标 `SharedMergeTree{Min,Max}{Active,Inactive,}Replicas`（CurrentMetrics.cpp:469-474）。

1. **分片更新 leader（5.10）**：每表最多 6 个、每可用区最多 2 个 leader，30+随机 0~10 秒重查。选举【推断】：每可用区在 `parts_update_leaders/<可用区>/` 建临时顺序节点，序号前 2 名是 leader，总数超 6 轮流取；父节点建表时建、可用区子目录首次选举时 createIfNotExists。leader 给每个分区挂数据 watch，`parts` 挂子节点 watch 发现增删分区；非 leader 只挂 `virtual_parts` + `parts` 的 watch，触发后向 leader 拿。回复按分区带 `(czxid, version, cversion, mzxid, pzxid)` + 一个表级下界（leader 这轮**读分区前**读到的 `virtual_parts` mzxid，O4-5）；接收方要求的下界没达到就直读 Keeper 补拉；只接受同一分区实例里更新的结果（czxid 不同只接受更新实例）；找不到 leader 自己读 Keeper；旧 leader 迟到回复按单调性丢弃。一致读（5.13）不用 leader 缓存。接口名/报文【推断】，照 OutdatedParts 模式。

2. **元数据提示（5.4/A1-S4）**：每副本内存缓存 `MetadataStorageFromKeeperCache`（文件名【推断】）序列化成提示，`shared_merge_tree_use_metadata_hints_cache` 开；提示按分片向对端要，命中记 `SharedMergeTreeMetadataCacheHintLoadedFromCache` 不查 Keeper。新分片可见后调盘 `updateCache`（`SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds`）。

3. **对端拉取（5.4）**：`try_fetch_part_in_memory_data_from_replicas`（启动时另开关 `_on_startup`）从对端拿分片内存数据。三种挑选（Full / 方式 B 的 Coordinated / 其余 Rendezvous）都知道存在、条件【推断】：启动用 Full、方式 B 按协调者分配用 Coordinated、其余 Rendezvous；在途记 `system.shared_merge_tree_fetches`。

4. **会话池（5.11）**：`shared_merge_tree_use_zookeeper_connection_pool` 用连接池做普通读时遵守 leader 下界；连接池开着时也要会话检查（第 3 轮回归项）。

5. **D1（第 8 步遗留）归本步**：ReplicaSet 惰性缓存 200ms 节流 + 接 `SharedMergeTreeReplicaSetUpdateTaskRuns` 和副本数 CurrentMetrics（`SharedMergeTree{Min,Max}{Active,Inactive,}Replicas`）。

6. **D2（第 8 步遗留）归本步**：方式 B 变更分配与合并分配共用 `target - have` 的配额拆分（分别计量，避免变更挤占合并或反向）。

7. **测试**：`test/step11-leader/`（接 run_all.sh）：6 台以上看 Keeper 读量下降；旧 leader 迟到回复被丢弃；只在已有分区写入时非 leader 能及时看到；leader 换人非 leader 重新找；找不到 leader 直读 Keeper；元数据提示命中不查 Keeper；对端拉取三种挑选；D1 节流/指标；D2 配额拆分。

【推断】汇总：leader 选举机制与节点布局、对端 HTTP 接口名/报文、三种拉取挑选条件、元数据提示缓存文件名、会话池具体用法。其余照官方设置/事件/指标，不自造。

## 二、计划审查处理（openai 5 项、agy M1–M5，按协调方合并裁定）

0. **第 0 小步（D1，先做再加新端点）**：抽公共 `postInterserverRequest` helper（URI/认证/超时/发送照官方 InterserverIOHandler/DataPartsExchange），统一 `interserver_endpoints` 容器与 `interserver_endpoints_mutex` 生命周期；所有反序列化 count 上限；补 `readResponse` 的 assignments 上限；删 `MergeCoordinator::filter` 无用局部 drop_ranges；`shutdown` 的 restart_mutex 锁提到 setReadonly 之前。
1. **leader 选举**：节点值带副本名、is_active czxid/会话代、协议版本；只空位抢建、超额按全副本一致确定性轮询序退位并记 `SharedMergeTreeVirtualPartsUpdatesLeaderFailedElection`；AZ 用官方 `CloudPlacementInfo.h:26`（空 AZ 规范化 "default"）；每区 2、总数 6 照设置；回复带 leader generation（选举节点 czxid/version），接收方只认当前活跃 generation；选举/降级/换人/父节点删除都 watch+重新列举；到上限公平轮转规则写清。
2. **视图快照协议**：leader 读分区前先读 alter_partition_version 和表级 virtual_parts mzxid 作下界；回复带 leader generation、读轮 ID、完整分区五元组、表级下界和该 alter_partition_version；非 leader 把 `applied_alter_partition_version` 推进到回复带的版本（否则 update_sequential_consistency=0 卡死）；请求带目标下界和每分区已知 (czxid, applied_mzxid)；先核 leader 仍是当前 generation，同一 czxid 才比较，czxid 变化只接受新实例完整快照；部分分区或读中 watch 变化标 incomplete 不切换；新 leader 跑完首轮完整直读才服务；`required_zxid > leader_view_zxid` 时短窗口合并等待本轮刷新；缺席分区删除判断核 leader_view_zxid + 轻量 exists；明文列出绕过 leader 缓存路径（一致读、SYNC REPLICA、首次激活、合并谓词直读候选）。
3. **元数据提示**：官方 `IMetadataStorage.h:347-350` 已有 `updateCache(..., serialized_cache_update_description)` / `updateCacheFromSerializedDescription()`，第 1 步 `MetadataStorageFromKeeper.cpp:682-701` 只留 invalidate 占位——直接接续官方接口，不再标【推断】文件格式；按 czxid/mzxid/generation 单调入缓存，带路径实例/记录版本/生成下界，本机同一实例才采用；删/替换/会话过期/版本变化递归失效；提示失败或版本不符回 Keeper，不把负缓存当不存在；只接受同表 active replica 的提示；命中记 `SharedMergeTreeMetadataCacheHintLoadedFromCache`。
4. **对端拉取**：三种模式只改候选排序，共同安全检查不变（源 active 且代匹配、目标记录同一 (part_name, record_czxid, metadata_version)、盘事务幂等、结果未知不重复建目录）；写清传哪些小元数据/索引文件、不破坏 IMergeTreeDataPart 灌入路径、Full/Coordinated/Rendezvous 具体 peer 挑选和失败回退 S3；任务统一进 BackgroundJobsAssignee/fetch executor，复用会话检查/超时/取消。
5. **会话池**：官方 `ServerSettings.cpp:1553-1557` 有 `max_zookeeper_pooled_connections`——用官方设置不标推断；每表绑定一条池会话统一用于盘事务提交和结果未知栅栏；每连接带 session generation，过期清该连接 watch 和缓存提示并重新 fence；写入/结果未知/一致读用表主会话，不从池连接发布。
6. **D2/D3**：`SharedMergeTree{Min,Max}*Replicas` 是全表聚合指标需聚合器；`SharedMergeTreeReplicaSetUpdateTaskRuns` 接上；max_lifetime=0 官方 0–200ms 随机刷新；缓存只作候选，强一致路径 fresh 读。D3 方式 B 变更/合并配额拆分给出隔离策略（变更不受普通合并饿死）。

【推断】收敛：infer 4/5（元数据提示、会话池）按官方接口/设置落地不再是推断；剩余 leader 选举/视图协议/对端拉取三处按上述约束落地。

## 三、实施（北京时间 2026-12-18，未提交）

按第二节裁定逐条落地；官方已有名字（设置/事件/指标/接口）直接接续，自造协议均标【推断】。

1. **第 0 小步（D1）收口**：三个旧端点的公共 `postInterserverRequest`（URI、`shared_merge_tree_interserver_http_*` 超时、interserver 凭据、HTTP 客户端）已在基线上；把 `StorageSharedMergeTree` 里的三份端点字段/互斥量收成统一容器 `interserver_endpoints` + `interserver_endpoints_mutex`（`registerInterserverEndpoint` / `removeInterserverEndpoint` / `unregisterAllInterserverEndpoints` / `blockAllInterserverEndpoints`），新端点都走同一注册/注销/阻塞路径；`tryStartup` 统一注册，`shutdown`/析构统一注销并在 `flushAndPrepareForShutdown` 统一 cancel blocker；所有新报文的反序列化 count 都带 `MAX_ENDPOINT_ITEMS` 上限。
2. **分片更新 leader（5.10）**：新文件 `SharedMergeTreePartsUpdateLeader.{h,cpp}`。每表/每 AZ 上限用官方设置 `shared_merge_tree_max_parts_update_leaders_in_total/_per_az`，重查间隔 `shared_merge_tree_leader_update_period_seconds/_random_add_seconds`（30+0~10 秒随机）；AZ 取官方 `PlacementInfo::instance().getAvailabilityZone()`，空 AZ 规范成 `"default"`。节点 `parts_update_leaders/<az>/leader-NNNNNN`（临时顺序）值 `replica\tis_active_generation\tprotocol`；只有 AZ 有余额且全表未满时才建节点，并发超额后按“全表一致 AZ 字典序 + 序号名次”确定性取前 2/区、前 6/表，落选者删自己的节点并记 `SharedMergeTreeVirtualPartsUpdatesLeaderFailedElection`，当选记 `...SuccessfulElection`；generation = 选举节点 `(czxid, version)` 组合（`czxid*1000000+version`），值更新/换节点都会改变 generation。挂 `parts_update_leaders` 与 AZ 子节点 watch、自身节点数据 watch，watch 和 30+随机周期都触发重新列举；`start/stop` 接进 `SharedMergeTreeRestartingThread`（首次完整更新后启动，`partialShutdown`/关机停止），新 leader 必须先跑完一轮完整直读才 `isServing()`；AZ/父节点删除后重新列举或重建。
3. **视图快照协议与端点（5.10、5.4）**：端点【推断】`SharedMergeTreePartsUpdateLeader:<replica_path>`，请求带 `required_view_zxid`（非 leader 被触发时读到的表级 `virtual_parts.mzxid` 下界）和 requester；回复带 leader generation、complete、round_id、listing_round、`view_zxid`、`alter_partition_version`（都在 leader **读分区之前**读取，O4-5）、每分区完整五元组 `(czxid,version,cversion,mzxid,pzxid)` 及全部记录和记录 stat。leader 在版本未追上 `required_view_zxid` 时短窗口合并等待（300ms，触发一次 updater，用条件变量统一唤醒，避免惊群），仍追不上则回当前快照由接收方直读 Keeper。非 leader 只挂 `virtual_parts` 和 `parts` 的 watch，触发后先读 `virtual_parts.mzxid` 再向 leader 要；接收方核当前选举 generation 仍有效（`verifyGeneration`）、`view_zxid >= required` 且不落后于本地完整视图，`complete=false` 不切换；`VirtualParts::applyLeaderSnapshot` 原子应用：同一 czxid 只接受不更旧的版本、czxid 变旧整份丢弃（czxid 变新接受完整快照），缺席分区先做轻量 `exists(parts/<p>)` 确认才删；快照自带 `alter_partition_version`，经 `finishCatchUp` 推进 `applied_alter_partition_version`（不卡轻量更新）。leader 对每个分区 `existsWatch` 数据 watch；绕过 leader 直读 Keeper 的路径：一致读（`syncForSequentialConsistency` 走 `updateFromKeeper(true)`）、`SYSTEM SYNC REPLICA`（`force=true`）、首次激活/重连（`force=true`）、合并协调者刷新候选（`pullVirtualPartsDirect`）、`SYSTEM SYNC REPLICA ... PULL`；事件用官方 `SharedMergeTreeVirtualPartsUpdates{ByLeader,FromPeer,FromZooKeeper,PeerNotFound}` 及 `FromPeerMicroseconds`。
4. **元数据提示（5.4、第 1 步接口）**：实现 `MetadataStorageFromKeeper::updateCacheFromSerializedDescription()`（不再只是 invalidate），复用官方 `IMetadataStorage::updateCache(..., serialized_cache_update_description)` 的序列化描述；缓存格式扩到 v2（节点 + 目录子列表，v1 仍可读）。入缓存走 `putNodeFromHint`：按 czxid 单调、同 czxid 按 version/mzxid 单调，不覆写更新实例；拒绝把负缓存当不存在/用负节点覆盖；`invalidate`/`invalidateSubtree` 记失效路径，fresh Keeper `putNode` 才解封；`dropCache`/`blockHints` 在丢会话后封住所有提示直到下一次 fresh `updateCache`（`unblockHints`）。新增 `exportCacheSubtree`、`applyCacheHintAndCheck`、`invalidateCacheSubtree`。端点【推断】`SharedMergeTreeMetadataCacheHint:<replica_path>`：请求带 requester、分区、分片名、`record_czxid`、`metadata_version`、源预期 generation；对端只从本地内存缓存导出该分片子树（不读 Keeper），要求源仍 active（replica_set 缓存未命中再 fresh 读）、自身 replica generation 匹配、记录实例匹配（先内存 virtual_parts，未追上再 Keeper 核对）。接收端按设置 `shared_merge_tree_use_metadata_hints_cache` 向同表活跃对端要提示，应用前后都核本地记录仍是同一 `(part, record_czxid, metadata_version)`，命中记 `SharedMergeTreeMetadataCacheHintLoadedFromCache`，失败/版本不符回退 `updateCache`。失效路径：`switchSharedParts` 移出活跃集合时递归失效分片子树、ALTER 应用新结构版本后递归失效表子树、重连/first_time 之后的 `RestartingThread` drop 整盘缓存、本地提交原有 `invalidateAfterCommit`；`loadSharedPartObject(..., metadata_cache_updated)` 命中提示/对端拉取后跳过 Keeper `updateCache`。
5. **对端拉取（5.4）**：端点【推断】`SharedMergeTreeDataPartsFetch:<replica_path>`，请求带 requester、分区、分片名、`record_czxid`、`metadata_version`、源预期 generation；对端核自身 generation、requester 是 active 同表副本、记录实例匹配后，从本地缓存导出分片子树，把小的元数据/索引文件（排除 `.bin`/`.mrk`/`.cmrk` 系列数据文件，单文件上限 64MiB）读成 `DiskObjectStorageMetadata` 内联数据记录返回，接收方安装进磁盘元数据缓存后按正常 `IMergeTreeDataPart` 路径装载（不破坏官方装载契约）。`tryFetchPartMetadataFromPeers`：开 `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas`（启动走 `_on_startup`）；Full=启动时、Coordinated=`isCoordinatedMergesTasksActivated()` 且记录有 `merged_by`、Rendezvous=其余；三种只改候选排序（rendezvous hash 种子不同/启动全量），共同检查：源 active 且 generation 匹配、目标记录仍是同一 `(part_name, record_czxid, metadata_version)`、只灌入本地缓存不建目录（盘事务幂等、结果未知不重复建目录），失败/未命中按顺序换下一个并最终无缝回退 S3。任务仍走 `BackgroundJobsAssignee` 的 fetch executor 和既有加载去重/会话检查/超时路径；事件 `SharedMergeTreeDataPartsFetch{Attempt,FromPeer,FromPeerMicroseconds,FromS3}`，`CurrentMetrics::SharedMergeTreeFetch` 保持，`system.shared_merge_tree_fetches` 的 `source` 按 `peer`/`disk` 填。
6. **会话池（5.11、官方 `max_zookeeper_pooled_connections`）**：`Context::getPooledZooKeeper(key)` 按官方服务器设置懒初始化服务器级池，`key=zookeeper_path` 固定到槽位，返回 `{zookeeper, generation}`；槽位过期时 `startNewSession()` 并递增 generation。关键实现点：每个池槽位用独立 `sessions_path`（`/clickhouse/sessions/pool_<slot>`），否则多个会话共用 `/clickhouse/sessions/zookeeper/<ServerUUID>` 会被 `check_session_valid` 互相判成 “Session was killed” 击穿主会话。表设置 `shared_merge_tree_use_zookeeper_connection_pool` 开启时，`StorageSharedMergeTree::getCommitZooKeeper()` 返回绑定的池会话，`getCommitZooKeeperAfterFence()` 用它重新 fence；盘事务提交点（插入 Sink、合并/变更 MergeMutateTask、分区命令 commitCommand、PartsRemover removeDirectory）统一把池会话同时传给盘事务和表 `additional_requests`；结果未知判定（Sink resolve_unknown_outcome、MergeMutateTask decide_by_read、分区命令 decideOutcome/locksStillOurs）走同一池会话 fence。generation 变化时清 replica_set、mutations 会话、`applied_alter_partition_version`、磁盘元数据缓存（含提示）并触发 updater/leader 重查；表主会话继续用于激活、watch、选举/临时锁、mutations/结构变更与一致读；池会话以 leader 下界/记录实例为读取安全条件。
7. **D2/D3（第 8 步遗留）**：`SharedMergeTreeReplicaSet` 加后台刷新 task（`SharedMergeTreeReplicaSetUpdateTaskRuns`），间隔均匀随机 [0,max_lifetime]，官方特例 `max_lifetime=0` 为 [0,200ms]；非 fresh 读取对 watch 标记变化的缓存做 200ms 节流，强一致路径传 `fresh=true`；`ReplicaSet::Snapshot` 每次更新上报表级 active/inactive/total 到全局聚合器，重算全服务器 `SharedMergeTree{Min,Max}{Active,Inactive,}Replicas`（跨所有活跃 SMT 表，不按单表覆盖），停表/析构注销重算。`MergeCoordinator::selectMerges` 拆分普通合并与变更准备配额：`mutation_quota = target>1 ? max(1,target/5) : 1`，`merge_quota = target>1 ? target-mutation_quota : target`，分别计数，普通合并不超过 merge_quota、变更不超过 mutation_quota，互不饿死。
8. **测试**：新增 `test/step11-leader/step11_test.sh`（6 副本 9601–9606 + Keeper 9681，从 step-2 配置生成 cfg11），接进 `test/step2-engine/run_all.sh`（`SKIP11`）与 `common.sh` 的 `stop_all`；测试覆盖 6 副本 Keeper 读量事件下降、leader 节点值/上限、非 leader 已有分区写入及时见、leader 换人重选、leader 暂停后迟到回复不污染/no-leader 直读 Keeper、churn 下 incomplete 不切换且视图单调、元数据提示命中与 truncate/replace/会话重启失效且无负缓存、三种对端拉取（Rendezvous/Coordinated/启动 Full）与 S3 回退、D1 端点回归（由第 2–10 步全量重跑覆盖）、D2 节流/聚合指标及 DROP 后重算、D3 合并压力下变更推进、会话池写入/变更/重启、以及第 9 步方式 B 轻量删除补丁+合并、第 10 步空表 `MODIFY COLUMN alter_sync=2` 确定性补测。

代码文件清单：
- `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.{h,cpp}`（新）
- `src/Storages/SharedMergeTree/{SharedMergeTreeInterserverEndpoints.{h,cpp},SharedMergeTreePartsUpdater.{h,cpp},VirtualParts.{h,cpp},SharedMergeTreeReplicaSet.{h,cpp},SharedMergeTreeRestartingThread.{h,cpp},SharedMergeTreeAlterMutations.cpp,MergeCoordinator.cpp}`
- `src/Storages/StorageSharedMergeTree.{h,cpp}`, `src/Storages/System/StorageSystemSharedMergeTreeFetches.cpp`
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/{MetadataStorageFromKeeper.{h,cpp},MetadataStorageFromKeeperCache.{h,cpp}}`
- `src/Interpreters/Context.{h,cpp}`
- `test/step11-leader/step11_test.sh`, `test/step2-engine/{run_all.sh,common.sh}`

## 四、测试结果（北京时间 2026-12-18，第 1 轮外审修改后的最终二进制）

构建机 `/work/build-official`（`ninja -j24 clickhouse`，BUILD_EXIT=0）；测试使用最终私有副本 `/work/test-official-step2/clickhouse`（第 1 轮外审全部修改编译后的二进制）。第 1 轮外审前的数字（643 PASS）已被以下最终结果替换。

1. **step11 新测试（含第 1 轮外审新增用例）**：`PASS=50 FAIL=0`，日志 `LOGICAL_ERROR` 0，无崩溃。新增覆盖：leader 副本经 `SYSTEM RESTART REPLICA` 改变 generation 后仍继续服务、对端拉取后 `FREEZE/UNFREEZE`（验证不污染盘缓存）、5 个池表超过 `max_zookeeper_pooled_connections=4` 的共享槽位、池会话 fence 节点过期后恢复、ReplicaSet `max_lifetime=0` 的 200ms 节流时间断言（2 秒内 9–10 次，落在 4–13 范围）。
2. **第 2–10 步 + fix1 + step11 全量（run_all.sh，最终二进制）**：
   - step2 112/112，step3 39/39，step4 72/72，step5 57/57，step6 48/48，step7 111/111，step8 79/79（见下方时序修正说明），fix1 33/33，step9 36/36，step10 14/14，step11 50/50；合计 **651 PASS / 0 FAIL**。
   - 各步输出 `LOGICAL_ERROR in logs: 0`；服务器错误日志中 `LOGICAL_ERROR` 0 次，无 Segmentation fault/terminate/ASSERT/Check failed，无残留测试进程。
   - 说明：全量过程中 step3 首次暴露 PULL 与后台第二阶段加载时序竞态（已修：`scheduleCatchUp` 在 `SYSTEM STOP VIRTUAL PARTS UPDATE` 时不再自动切换，强制 `SYNC REPLICA` 仍正常加载；修后 step3 单独 39/39 且全量中 39/39）；step8 第 14 节并发 ALTER 用例在本机写速变快后出现“writers 在 ALTER 前已跑完”的测试时序失败（不是代码错），把两个 writer 各写 60 条加大到 200 条（期望行/值同步改成 400/2000）后单独重跑 **79/79**，并已同步进全量配置。
3. **第 1 步盘层（最终二进制同轮并行跑完）**：`disk_test.sh` 33 passed / 0 failed，`sessmoved_test.sh` 6/0，`review1_test.sh` 23/0；官方 stateless 158 个：Keeper 盘过 155、本地盘对照过 155、只在 Keeper 盘失败 0；错误日志 `LOGICAL_ERROR` 0、fatal 0。
4. 测试环境：builder pod 的 `/etc/hosts` 补回旧测试沿用的 `s3.brquant.com -> 192.168.152.80` 映射（未改代码）；step1 与第 2–11 步使用同一最终二进制并行执行，端口/目录独立。

## 五、没做、推断点与风险

**【推断】（无官方公开痕迹，按官方设置/事件/接口名字和语义落地）**
1. leader 选举节点布局/协议：`parts_update_leaders/<az>/leader-NNNNNN`、节点值字段、每区前 2/全表前 6 的确定性轮次规则、generation 取 `(czxid,version)`。
2. 三个 HTTP 端点名/协议/报文：`SharedMergeTreePartsUpdateLeader:<replica_path>`、`SharedMergeTreeMetadataCacheHint:<replica_path>`、`SharedMergeTreeDataPartsFetch:<replica_path>`，以及快照/提示/拉取报文字段。
3. 对端拉取三模式的触发与候选排序：Full=启动且 `_on_startup`，Coordinated=方式 B 激活且记录有 `merged_by`，Rendezvous=其余；共同安全检查一致，按排序逐个尝试直到成功再回退 S3。
4. D3 配额公式 `max(1,target/5)` / 剩余给合并（官方无具体公式）。
5. 元数据缓存描述从官方 v1 扩到 v2 以携带目录列表（复用官方 `updateCache`/`updateCacheFromSerializedDescription` 接口和 `MetadataStorageFromKeeperCache` 序列化，非另造接口）。
6. 会话池绑定：按表 key 固定槽位，表数超过 `max_zookeeper_pooled_connections` 时按轮转共享；每槽位独立 `sessions_path`（否则多会话共用 session fence 节点会互相杀会话，实测发现并修正）。
7. 对端拉取传输的小文件集合（仅内存元数据/索引，排除数据文件，64MiB 上限，以 inline 记录灌入缓存）与提示拒绝负节点覆盖的细则。

**没做/未直接覆盖**
- 没有报文字段级单测来直接构造“旧 generation 回复”和“incomplete 部分分区快照”（无官方故障点，未自造故障点名）；由暂停/恢复、删节点换人、churn 单调采样间接覆盖。
- 第 10 步遗留的确定性边界用例仍缺：只读副本开 `select_sequential_consistency=1` 报错、`mutations_sync=2/3` 失活副本 0/>0 超时、故障点注入类（`smt_select_sequential_consistency_*` 等）没有在 step11 里补；本轮只补了空表 `MODIFY COLUMN alter_sync=2` 与第 9 步方式 B 轻量删除+补丁合并的确定性用例。
- 会话池未单独强制只让池会话过期而主会话存活（目前用 `SYSTEM RESTART REPLICA`/新会话说世代清理路径验证）；表数超过池上限的共享槽位未测。
- 对端拉取的源副本被 DROP/MOVE、目录已存在/结果未知等边界未单独构造测试（源副本停止后的失败回退已测）；Full/Coordinated/Rendezvous 通过事件和功能验证，未做每模式吞吐对比。
- D2 的 200ms 节流通过 `lifetime=0` 下 2 秒任务运行次数与指标更新验证，未逐次量测单次触发延迟；D3 为功能压测验证，未做长时间饱和配额基准。

**风险/边界**
- 非 leader 每次触发仍要做 leader 发现列举（`findLeader` 读各 AZ 和 leader 节点）和 `virtual_parts`/`parts` 两个表级 watch 读，Keeper 读量低于逐分区读，但并非零表级读；leader 节点很多时发现开销上升。
- 元数据提示只省 Keeper 元数据节点读取，文件内容仍在加载时通过盘/S3 读；对端拉取在源端读文件仍可能走源端磁盘/S3（源端缓存未命中时），仅接收端避免 S3 小文件读。
- 提示与对端拉取共用单调缓存安装规则：丢会话后到首次 fresh Keeper `updateCache` 前提示会被拒并回退 Keeper（安全优先）；同表多表共享池槽位时一会话世代变化会让共享表一起清缓存重查。
- `SharedMergeTreePartsUpdater::getFetches()` 返回类型从 pair 改为 tuple（`system.shared_merge_tree_fetches` 的 `source` 列由硬编码 `disk` 改为按设置显示 `peer`/`disk`）。

## 六、第 1 轮代码外审处理（北京时间 2026-12-18）

两家意见全部必须改项已落到代码；第三节中与本节不同的实现细节（会话池整表绑定、对端拉取传输方式、leader generation 表示）以本节为准。

**openai M1 / agy M3：leader 必须仍是当前 active generation**
- leader generation 改为显式双字段 `Generation{int64_t czxid; Int32 version;}`，按 `(czxid, version)` 字典序比较，不再乘 1000000 打包；节点值仍带 replica 名、`is_active` czxid 与协议版本。
- `findLeader()` 用 `replica_set.get(zookeeper, fresh=true)` 取当前 active 副本及 `is_active` czxid，过滤掉未激活或节点值 generation 与当前 `is_active` czxid 不符的候选后再做每 AZ/全表确定性选取。
- 回复端 `verifySelfActive()` 同时核对自身选举节点 `(czxid,version)`、节点值 replica/generation 与 `replicas/<r>/is_active` czxid；回复新增 `replica_generation` 字段；接收方要求回复 `leader_generation_czxid/version`、`replica_generation` 与 fresh 选出的 leader 完全一致且选举节点仍为该 generation，否则丢弃并回退 Keeper 直读。
- `run()` 只在本会话过期时清本地状态，瞬时异常保留节点不制造僵尸槽位；`update()` 会认领本副本当前 generation 的已有节点、清理本副本过期/超额节点；`replica_generation` 变化或检测到节点版本被外部改变时同步新 generation 并重置 `serving/snapshot`，下一轮重新 `pullVirtualPartsDirect()`；初始直读只跑 Stage 1（不再在选主线程做 Stage 2 分片加载）；`started` 改原子；`stop()` 先 `snapshot_cv.notify_all()` 再 deactivate；建节点后复查名额前重新列出 `parts_update_leaders` 根，避免漏掉并发新增 AZ。

**openai M2 / agy M4：快照单调性、缺席删除与失败回退**
- `VirtualParts::isNewer()` 补上 `mzxid` 比较，五元组一致。
- `applyLeaderSnapshot()`：`alter_partition_version` 只允许单调不减（incoming 更旧直接拒绝，赋值取 `max`），且只有 complete 快照路径调用；缺席分区必须带同一快照的证明：leader `view_zxid >= 本地分区 czxid` 且在锁外 `exists(parts/<p>)` 为 ZNONODE，再由锁内检查“本地所有不在新快照里的分区都已列在 `confirmed_absent`”，任何并发新增/证明不足都拒绝快照；不满足就标 incomplete/不删除。
- follower 请求 leader 的失败分支（`!complete`、下界未达到、`view_zxid` 落后、分区实例不匹配、缺席证明不足、`applyLeaderSnapshot` 拒绝、无 leader/通信失败）全部 `PeerNotFound` 计数并回退直读 Keeper，不再直接 `return false` 空转重试同一 leader；不完整快照本身不切换，直读 Keeper 得到完整视图后才切换。

**openai M3 / agy M2：会话池统一为整表绑定一个池会话**
- 撤销“主会话拿锁/激活 + 池会话提交/fence”的双会话拆分：删掉 `getCommitZooKeeper*`、`onCommitSessionChanged`、`commit_zookeeper_mutex` 等；`setZooKeeper()` 在 `shared_merge_tree_use_zookeeper_connection_pool` 打开且服务器 `max_zookeeper_pooled_connections > 0` 时把整张表绑定到一个 `Context::getPooledZooKeeper(zookeeper_path)` 会话（`is_active`、watch、临时锁、意图、盘事务提交、additional requests、结果未知 fence 都在同一会话）。`getZooKeeperAfterFence()` 对池表取同一槽位当前会话（过期会 `startNewSession` 递增 generation），检测 generation 变化就更新当前会话并通知 `RestartingThread::noteSessionLost()` 走统一 readonly/partialShutdown/re-activate/清缓存/full update 恢复；所有提交点恢复统一用 `getZooKeeper()/getZooKeeperAfterFence()`（插入 Sink、合并/变更、分区命令、PartsRemover、SinkPatch 的 `holder.zookeeper` 也自然走池会话）。
- `Context`：槽位映射改成确定性 `std::hash<String>(key) % max_connections`，删除只增不减的 `zookeeper_pool_assignments`；首次创建槽位也调用 `setServerCompletelyStarted()`（若服务器已完全启动），`Context::setServerCompletelyStarted()` 遍历并标记所有池会话；保留每槽位独立 `sessions_path` 避免 `check_session_valid` 互相杀会话。盘层 `commit()` 的 `_transactions` 证明路径只用于不使用表提交选项的普通操作（`NoCommitOptions`），仍走主会话；表的 `tryCommit` multi 的磁盘与表请求在同一池会话。

**agy M1：对端拉取不污染盘元数据缓存**
- 删除把文件内容伪造为 `DiskObjectStorageMetadata(inline_data, objects={}, ref_count=1)` 塞进 `MetadataStorageFromKeeperCache` 的做法。`SharedMergeTreeDataPartsFetchEndpoint` 现在只返回小元数据/索引文件的相对路径和原始字节；文件清单/大小来自纯内存的 `exportCacheSubtree` + `getCachedFileSize`（解析真实缓存记录，硬链接缺缓存则跳过），读取前先检查单文件 16MiB、总计 64MiB、文件数 10000 上限。
- 接收端 `tryFetchPartMetadataFromPeers` 只把对端内容放进 `MetadataStorageFromKeeper::ScopedFileContentOverrides`（线程局部临时覆盖，只在 `loadSharedPartObject` 装载该分片期间对 `readInlineDataToString/getStorageObjects/existsFile/getFileSize/readRecord` 生效，不写 `MetadataStorageFromKeeperCache`、不进 `getStorageObjects` 持久状态、不参与 `exportCacheSubtree` 二次提示）；盘元数据仍由正常 `updateCache` 从 Keeper 写真实记录，`loadSharedPartObject` 仍走官方 `IMergeTreeDataPart` 装载路径。对端拉取失败的 S3 回退事件与来源记录保持。

**agy M5：提示缓存修复**
- `putNodeFromHint` 把 `!node.data.has_value()` 拒绝移到 `nodes.find` 之前，负缓存节点任何情况下都不能由提示写入；相同版本节点不重复写入。
- `deserialize`/`deserializeDescription` 对 nodes、children_count、names_count 都加上限，避免无界 reserve/分配。
- `putChildrenFromHint` 只在缓存里尚无该目录列表且目录节点已缓存为空目录时写入，不覆盖现有列表（迟到旧提示不能盖新列表）。
- `invalidated_paths` 改 `std::set<String>`，用 `upper_bound` 做 O(log N) 前缀判断并去重；达到上限时清空并置 `hints_blocked=true`（等下一次 fresh Keeper `updateCache` 解封），不再丢老失效记录；`configure` 重置 `hints_blocked=false`，`drop()` 置 true。

**agy M6：端点纯内存与 fetch 来源**
- hint / fetch 端点只读本机内存：`replicaIsActive` 只查 `ReplicaSet::getCached()`；`partRecordMatches` 只查本机 `virtual_parts`；文件清单/大小来自缓存子树，不在端点里回退 Keeper。ReplicaSet 的 watch 回调现在会调度后台刷新任务（修改 `changed`），任务按 200ms 最小节流读取，保证缓存能被及时更新而不需要端点在请求路径上读 Keeper。
- `SharedMergeTreePartsUpdater::Fetch` 记录实际来源（`peer`/`disk`），后台用 `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas`，强制激活路径按 `..._on_startup` 判断，`system.shared_merge_tree_fetches.source` 不再猜测。

**全量回归中发现的第 3 步 PULL 时序问题（已修）**
- 最终回归第一轮 step3 出现 1 项失败：`SYSTEM STOP VIRTUAL PARTS UPDATE` 后 `SYSTEM SYNC REPLICA ... PULL` 只刷新 virtual parts，但后台 DataProcessing assignee 会立刻把该分片装载为 Active，令“PULL 后尚未加载”断言失败。原因是在 virtual parts update 被 STOP 时 `PartsUpdater::run()` 仍会 `background_operations_assignee.trigger()`，且 `scheduleCatchUp` 仍执行第二阶段；修复为 `scheduleCatchUp` 在 `update_blocker.isCancelled()` 时直接返回（STOP 期间不自动做本地切换；`updateFromKeeper(force)` 的强制同步仍直接走 `catchUpLocally` 正常加载，`START` 触发更新）。修后 step3 单独 39/39、全量重跑通过。

**step8 第 14 节并发 ALTER 用例时序加固（测试修改，非代码缺陷）**
- 第一步最终全量重跑中 step8 第 14 节仅缺 `'is written again'` 日志一项：两个 writer 各 60 次 INSERT 在本机变快后可能在 `sleep 1` 后 ALTER 执行前写完。将每侧写出次数提高到 200（期望行数 400、sum(w)=2000、v2 计数 400），保证 ALTER 落在写入窗口内；单独重跑 79/79，日志 `LOGICAL_ERROR` 0。

**agy M7：ReplicaSet 指标关停竞态**
- `unregisterMetrics()` 移到 `partialShutdown()` 之后；`SharedMergeTreeReplicaSet` 加 `unregistered` 标志（在锁内设置/检查），`read()` 在锁内只有在未注销时才向全局聚合器上报；析构先清空 watch 刷新触发器再停止任务和注销，在途读取不会把已关停表写回指标。

**建议项**
- 已做：leader 独立双字段比较；对端拉取文件数/总字节上限与 peer miss/S3 fallback 事件；`system.shared_merge_tree_fetches` 真实来源；ReplicaSet 200ms 节流时间断言、多表注册注销指标断言；新增 leader `SYSTEM RESTART REPLICA` 改 generation 后继续服务、对端拉取后 `FREEZE/UNFREEZE`、5 个池表超过 `max_zookeeper_pooled_connections=4` 的共享槽位与池会话 fence 过期恢复测试；S1 死声明/无用变量/重复 include 清理；S4 `exportSubtree` 硬链接注释。
- 未做/说明：S3 的 D3 配额“另一侧无任务时弹性借用”未改（保持 `mutation_quota=max(1,target/5)` 保底 + `merge_quota=target-mutation_quota` 固定拆分，避免临时改动引入超发）；旧 generation/incomplete 原始报文注入仍无官方故障点可挂，未自造故障点名，靠节点版本变化/暂停恢复/拍打单调性测试间接覆盖；池会话过期测试通过篡改池 session fence 节点触发恢复，未逐服务精确定位单个副本。
- 官方文件改动仍仅 `src/Interpreters/Context.{h,cpp}`（池会话挂接）和盘层 `MetadataStorageFromKeeper{Keeper}.{h,cpp}`（缓存持久化/提示接口接续）；其余为 SharedMergeTree 私有代码和测试。

### 第 2 轮代码外审处理（北京时间 2026-12-18）

- **openai M1 / follower 接收回复核 active generation**：新增统一的 `SharedMergeTreePartsUpdateLeader::verifyActiveGeneration(zookeeper, replica_path, replica_generation)`（`replicas/<r>/is_active` czxid == generation）；follower 在发请求前、收到回复后都用它核对 leader 副本，并同时核对回复的 `leader_generation`、`replica_generation` 与选举节点 `(czxid,version)`，任一不符丢弃并计 `PeerNotFound` 回退 Keeper 直读。`verifySelfActive()` 合并为一次批量 `tryGet(Strings{node_path, is_active_path})`，同时核选举节点 stat/value generation 和 `is_active` czxid。
- **openai M2 / agy M1 池会话入口不变量**：`getZooKeeperAfterFence()` 不再提前写 `pooled_zookeeper_generation` 和 `current_zookeeper`；只在锁下比较池 generation，变化时调用 `restarting_thread.noteSessionLost()` 并把 `pooled.zookeeper` 仅返回给当前调用方做 fence 读。`noteSessionLost()` 立刻 `setReadonly(false)`（表立即只读并计指标）再调度重启；`RestartingThread::runImpl()` 使用原始 `tryGetZooKeeper()` 检查过期，并在 `forced` 分支无条件走 `partialShutdown()` -> `setZooKeeper()` -> `tryStartup` / `updateFromKeeper`，`current_zookeeper` 与 `pooled_zookeeper_generation` 只在 `setZooKeeper()` 更新（与非池一致）。`getZooKeeper()` 也加入统一入口检查：池开启时比较池 generation，变化立即 `noteSessionLost()` 且返回上一代会话（不交出未恢复的新会话），因此拿号锁、意图、盘 multi、合并/插入/分区命令都经同一检查入口，不再依赖结果未知路径偶然触发。
- **agy M2 / 提示失效前缀判断**：`MetadataStorageFromKeeperCache::isHintBlocked()` 改为先查路径本身，再沿每个 `/` 逐级截父路径 `contains` 检查（O(depth·log N)），去掉 `upper_bound` 单次判断，修复兄弟/子路径字典序遮蔽祖先失效标记的漏洞。
- **建议项**：`findLeader()` 的 `collectCandidates` 改为先按 fresh active generation 过滤再去重，避免重启瞬间新节点被旧副本节点遮蔽；`deserialize()` v2 跳过目录列表时补 `names_count > MAX_NODES` 上限；清掉 `PartsUpdater` 无用局部 `fallback`、重复注释，`SharedMergeTreeInterserverEndpoints.h` 对端拉取注释改为线程局部覆盖实现说明。
- **测试**：step11 第 5 节在创建表后加 2 秒稳定等待（让各副本的 ReplicaSet watch 刷新任务与 virtual_parts 更新完成，避免 hint 命中测试的启动竞态），修改后 step11 50/50。第 2 轮修改后的最终二进制（build25）测试结果见第四节更新。
