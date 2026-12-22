# SMT 第二稿两项待定问题：补搜官方痕迹（2026-12-16）

**Q1：倾向允许已初始化副本继续接受普通 SELECT，不把 cutoff 当停读开关。删掉“对象没了就报可重试错误”的保证。** 对应 S3 的 `NoSuchKey` 明确不重试同一对象。可以建议调用方在健康副本重新执行整条只读查询。超过 cutoff 后，没找到本机引用仍能阻止其他副本回收的证据，也没找到 SMT 强制停读的直接证据。

**Q2：按已有官方行为决定，不拆发布。** 已确定超限时，本次变更任务失败，原分片不动，公布失败原因，按现有变更退避策略稍后重试。同步等待方可得到 `UNFINISHED`，不是原地无限重发同一请求。`blobs.list` 只在文件节点开销占主因时作为配置建议，不自动切换，不保证能装下。

范围：在本地 `ClickHouse-official`（基线 `v26.8.65.19-lts`）及 `docs/official-sources/{web,local}` 全文多轮检索。先查 SMT 名称、设置、故障点、指标和历史；再查失联、只读、引用、删除、旧读、请求字节、错误码、重试等行为词，并反查调用者、测试和参考输出。覆盖 `tests/casa_del_dolor`、`tests/clickhouse-test`、stateless、integration、官方源码文档及同类引擎。只读查证，未运行测试，未访问线上服务。以下 `MTS` 指 `src/Storages/MergeTree/MergeTreeSettings.cpp`，`R` 指 `src/Storages/StorageReplicatedMergeTree.cpp`。`web/NN` 指资料目录对应编号。没有把 SRMT 当依据。

## Q1：失联超过 cutoff 以后还能不能读

### SMT 直接证据能证明到哪一步

1. `web/60:407–418,445–463,499–514,530–534` 是 #109460 中对 26.4.1 事故的公开分析。两台客户端副本的 SMT 表约 2 小时 readonly。`SharedMergeTreeRestartingThread.cpp:142–169` 的恢复流程拿不到会话，执行不到 `setNotReadonly()`；即使 `initSession` 成功，`:257` 的激活 multi 仍须创建临时 `is_active`，更新 `host` 和 `replicas`。`partialShutdown` 清除活动节点。26.8 `src/Coordination/tests/gtest_coordination.cpp:1463–1484` 独立印证激活请求形状。**事故写的是恢复写入与激活受阻，没有给出在这两台副本上查业务表的 SELECT 结果。** 事故版本也早于设置历史所标的 26.6，不能拿 2 小时事故推导越过 cutoff 的读行为。
2. MTS:1685–1691、`src/Core/SettingsChangesHistory.cpp:1513`、`local/settings-history.md:21`、`web/30:354–360` 的措辞都是后台 `OutdatedPartsQuorumThread` 在失活多久以内还考虑该副本。失活时长小于阈值，阻挡旧分片删除及完成变更截断；0 表示两次 Keeper 会话超时。**该设置不是单次查询期限，不是本机从网络断开那刻起计时的读租约，也不保证到点立即物理删除。** 没找到按这个阈值拒绝 SELECT、取消已开始查询、续期保护或逐查询向 Keeper 登记的痕迹。
3. `web/04:126–140,144` 区分普通异步可见与显式顺序读。`src/Common/FailPoint.cpp:156–157` 有顺序读 Keeper fence/get，`src/Core/Settings.cpp:8788–8796` 有对应的更新退避和重试。`web/44:165` 只说允许读到陈旧元数据，不能推出失联期所有查询都能完成。`web/26:65–71` 讲自管复制环境拒写，`web/08:157–163,215` 讲仓库服务角色，都不是 cutoff 契约。
4. `src/Common/ProfileEvents.cpp:1380–1388,1407–1408` 有旧分片 HTTP/Keeper 确认及移除计数；`CurrentMetrics.cpp:466–474` 有待删记录和活跃/失活副本统计；`FailPoint.cpp:71,73,132,148` 涉及备份/快照会话过期、装载中被删、确认响应异常。没有读者跨会话存活的结论。`web/19:19,157,183` 有**已提交快照**的分片锁，这是另一个明确受保护的场景，不是普通 SELECT 自动持有的锁。

### 只读和引用的同类证据

- `src/Storages/System/StorageSystemReplicas.cpp:57–60` 把会话重建、过期与 `is_readonly` 联系起来。R:6252–6273,6308–6321 的普通读走 `readLocalImpl`，没有 `assertNotReadonly`；顺序读另走 `getMaxAddedBlocks`，R:6209 访问 Keeper。快速计数 R:6382–6417 同样区分。R:6451–6486 是写侧检查。`docs/reference/engines/table-engines/mergetree-family/replication.mdx:114–116,250–252` 同方向。分布式选择延迟副本另受 `src/Core/Settings.cpp:2788–2810` 控制，不等于直连本机读禁令。
- 有正面测试：`tests/integration/test_replication_without_zookeeper/test.py:42–67` 删除 Keeper 表树后 INSERT 失败，重启后 `is_readonly=1` 且 `SELECT COUNT(*)` 仍得 3；`test_force_restore_data_flag_for_keeper_dataloss/test.py:51–56` 也查只读表。`test_max_suspicious_broken_parts_replicated/test.py:249–258` 在 `is_readonly=1` 后 `SELECT sum(key)` 得 145，说明不只是元数据计数可走。**全是 RMT，不是 SMT 失联后能取回共享对象的保证。**
- `src/Storages/MergeTree/MergeTreeData.cpp:4258–4285` 直接写着不能删还有 SELECT 使用的本地旧片，检查共享指针唯一性及 `old_parts_lifetime`。`tests/queries/0_stateless/02995_forget_partition.sh:22–24,32–33` 指明 SMT 的本地保留和并发 SELECT。`tests/integration/test_parts_delete_zookeeper/test.py:26–35,92–110` 验证 RMT 无法从 Keeper 移除记录时本地旧片仍在。**本机持有指针不等于远端能看到它**；远端不再等待失活副本后，旧读可能拿不到后续列文件或对象。`02482`、`05227`、`05618` 的注释只说明 SMT 重启不加载 inactive 片。
- 测试盲区：`02980_dist_insert_readonly_replica.sql.j2:4` 明说 stateless 无法可靠令 SMT 只读；`04062_table_readonly_replicated.sh:3–5` 只是建表设置。`tests/clickhouse-test:912–924` 会在会话过期时重跑测试，不能据此推断服务器重试查询。`tests/casa_del_dolor/dolor.py:765–769` 等会话过期后再启动进程，未断言失联期间 SELECT；`properties.py:1241–1245` 仅配盘。未找到覆盖这项的参考输出。

### 「对象已删」有直接反证，建议改第二稿 L1078

`src/IO/S3Common.cpp:26–39` 将 `NO_SUCH_KEY` 列为不可重试；`src/IO/ReadBufferFromS3.cpp:351–381,656–667` 明说不能反复读同一缺失对象，抛 `S3Exception`。其原始错误为 `S3_ERROR`（`src/IO/S3Common.h:44–50`、`src/Common/ErrorCodes.cpp:408`，499）。`src/Common/CurrentMetrics.cpp:533` 还有 `DiskS3NoSuchKeyErrors`。不要把 `S3Common.cpp:46–51` 对完成分段上传的特殊重试移到 GET。实际错误还可能先出在文件元数据或 Keeper，不能统一承诺某个错误码。

`src/Storages/MergeTree/checkDataPart.cpp:76–87` 同样沿用 S3 的判定；`MergeTreeReaderWide.cpp:81–86`、`MergeTreeReaderCompactSingleBuffer.cpp:98–113` 在此类错误会报告疑似损坏并抛出。SMT 恢复后应先核对该分片是否仍应存在，不能把正常过期的旧查询一律解释成活跃数据损坏，也不能吞掉真损坏。`src/Processors/QueryPlan/ReadFromMergeTree.cpp:2420–2425,4997–5002` 对协调者指定片在本副本不存在，已有 `NO_SUCH_DATA_PART` 并提示重试**整条查询**的先例；这是不同分支，不应把 S3 404 直接改成该错误。

**推荐写入正文（推断）**：已初始化且仍有一致本地视图的只读副本，普通 SELECT 不因越过 cutoff 单独禁用。已持有视图的查询仍按原视图读，不把同名重建后的文件拼进旧查询；若不能再取得该视图所需的元数据或对象，按原错误失败，不跳过分片，不对已输出部分续接另一版。可提示在已同步副本从头重查。显式顺序读若不能满足 Keeper 栅栏就失败，不降级。重连后刷新分片、补丁与变更后再参加确认。只拒绝新查询同样保护不了已经运行很久的查询。若要求“即使无限失联，任何旧读用到的对象都绝不删除”，当前痕迹并不支持这种承诺。

## Q2：单片变更的发布 multi 过大

### Keeper 对超限怎样处理：有代码和自动化测试

- `src/Coordination/CoordinationSettings.cpp:57` 服务端 `max_request_size` 默认 0、可热更新；`src/Common/ZooKeeper/ZooKeeperArgs.h:52` 客户端默认 0。`ZooKeeperImpl.h:246–254` 取客户端、已识别服务端非零限制与协议硬上限的最小值。`ZooKeeperImpl.cpp:1882–1903` 只在 `MAX_REQUEST_SIZE` 能力可用时读 `/keeper/max_request_size`，会过滤不合理值。`ZooKeeperConstants.h:95–103` 请求长度上限为有符号 32 位最大值，单个字符串读取另有 256 MiB 上限（`ZooKeeperIO.cpp:89–95`）。0 不是任意大小都一定可读写。`02735_system_zookeeper_connection.reference:1` 有能力名；`tests/config/config.d/keeper_max_request_size.xml:4` 的 10000000 字节只是测试配置。不要用 Apache ZooKeeper 的 1 MiB 或备份设置套在全体 SMT 上。
- `ZooKeeperImpl.cpp:1730–1735` 提交前先筛下界，`:980–997` 补齐线上的长度前缀、跟踪等再校验。客户端发现超限拒绝**这一个请求**，返回 `ZBADARGUMENTS`（-8），会话保持。`:879–881` 有实际大小、上限和客户端及服务端配置。`tests/integration/test_keeper_max_request_size/test.py:71–117,130–158` 验证不同限制、报 `exceeds limit`、拒绝后 client_id 不变且下一笔成功。该测试写 `system.zookeeper`，不是 SMT 端到端测试。
- `src/Common/ZooKeeper/IKeeper.cpp:115–135` 中 `ZBADARGUMENTS` **既不是硬件错误，也不是 `isUserError`**。`ZooKeeper.cpp:1022–1028,1878–1890` 的 `tryMulti` 可抛异常，`tryMultiNoThrow` 可只返回错误码；`DiskCommitTransactionOptions.h:41–52` 不保证这类错误有逐项响应。不能无条件调用 `getFirstFailedPath`。包装成 `Coordination::Exception` 时外层通常是 `KEEPER_EXCEPTION`（999，`KeeperException.h:19–39`、`ErrorCodes.cpp:673`），不要把所有 -8 或 999 都解释成超限。`ZooKeeperRetries.h:80–92` 非硬件错误直接抛，不走网络故障重试。
- `src/Server/KeeperTCPHandler.cpp:808–824` 接收端仍有独立 `LIMIT_EXCEEDED` 检查。若服务端热改限制或能力未协商，客户端可能只见断线。**仅当能证明本次未发出/未提交时**才走确定失败。只有连接错误时照旧先查发布结果，不能从估算大小推断失败，更不能删可能已提交的对象。#109460 的 `ZOUTOFMEMORY` 是内存准入，非超包。

### 变更失败怎样收尾：有同类公开逻辑

1. `src/Storages/MergeTree/ReplicatedMergeMutateTaskBase.cpp:64–95,109–145` 把变更任务异常写入涉及条目的 `latest_failed_part`、`latest_fail_time`、`latest_fail_reason`、`latest_fail_error_code_name`。R:864–881、`MergeTreeMutationStatus.cpp:16–35` 等待者看到未完成且有失败原因，抛 `UNFINISHED`（341），保留原因并提示不可恢复时可 KILL。不是把异步提交过的 SQL 反向改成失败，也不是自动把整条变更永久取消。
2. `ReplicatedMergeTreeQueue.cpp:1626–1655` 对 `MUTATE_PART` 指数退避，上限 `max_postpone_time_for_failed_mutations_ms`，默认 300000 毫秒，0 不推迟（MTS:1754–1756；`03999_settings_history_baseline.tsv:124`）。普通 `StorageMergeTree.cpp:1038–1076` 也有此策略。`tests/integration/test_postpone_failed_tasks/test.py:74–96,143–150,153–178,232–269` 覆盖开关、依赖恢复和 KILL。**是后台任务稍后重新尝试，不是 Keeper 原样重发已知过大的请求**。SMT 不照搬 RMT 复制队列，复用错误和退避语义；重新分配不能每轮把同一失败当成首试。
3. `src/Disks/DiskCommitTransactionOptions.h:19–52` 约束盘和表请求同一发布；`web/21:320–327` 说明 Keeper 原子发布及合并锁。R:9154–9164、`4061_truncate_many_dedup_blocks.sh:2–8` 的拆批是去重记录清理，不是把一个新片的可见发布拆开。`ProfileEvents.cpp:1099–1102` 的批处理上限、`ServerSettings.cpp:1381` 的 MultiRead、MTS 的协调者一次取多少个合并也都不是这次写入的字节上限。未见 SMT 专属自动分段发布、自动换格式、永久禁重试或特殊错误码。
4. **`blobs.list` 的直接动机是减节点数。** MTS:1655–1668、`src/Core/SettingsChangesHistory.cpp:1471–1472`、`local/settings-history.md:13–14`、`web/30:305–322`、`ProfileEvents.cpp:1393–1395,1419`：Wide、Compact 均可把逐文件记录合成一个节点；默认关闭，内联阈值默认 0。不改变每个非内联文件一个对象的事实。对象路径、文件条目、内联内容、借用对象的引用计数、表请求仍占字节。`web/33:320–322` 后版 `smt_blobs_list_split_file_writes*` 是拆文件写入的故障点名，不能证明拆 Keeper 提交。**不要按“只剩一个节点”推导“必定不超限”。**

**推荐写入正文（按公开行为推断 SMT）**：若单片变更确因发布请求过大而未提交，保留来源和变更条目，撤销本次未发布产物及占用；本次失败可在 `system.mutations` 看到，按现有设置退避。等待方按失败状态及时返回。错误里优先给实际字节数和有效上限；若逐文件路径和请求头占比高，可提示评估 `shared_merge_tree_use_blobs_list_for_parts`，不要静默打开。若大头是内联值、引用计数或表请求，需针对实际占用处理。不要承诺不改条件下重试必能成功。

## 给三方对齐的边界

- Q1 的不确定点是**失联超过阈值的普通读是否仍准入**，不是 `NoSuchKey` 的重试策略。倾向不加额外拒绝；承认旧读会失败。现有材料无法证实官方 SMT 对这个时点的完整实现。若三方仍需问用户，只问是否接受这一失联读失败边界。
- Q2 已有足够公开行为决定实现方向，没必要让用户在“退避”和“非原子拆分”间选。建议做两项验收：限制足够低使单片变更超限，检查会话、来源、失败状态和退避；解除限制并刷新连接后检查可继续完成且不重复应用。Q1 则分别测断联超过 cutoff 的新 SELECT、已开始的冷读、顺序读和同名重建，不能只测 `count()`。
