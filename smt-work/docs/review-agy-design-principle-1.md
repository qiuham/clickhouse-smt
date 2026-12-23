# SMT 第一版整体设计原理审查报告

审查对象：`/home/ham/work-clickhouse-smt/ClickHouse-official`，`main`（`5b642f227`）相对官方基线 `a6aeb2cf4`（ClickHouse 26.8）。
审查顺序：先仅据官方资料与基线 `a6aeb2cf4` 源码整理官方原理，再逐项核对实际代码，最后对照 `docs/2026-12-16-smt-core-official-design.md` 与 `docs/2026-12-23-smt-v1-ledger.md`。

---

## 1. 一句话总判断

**整体骨架是官方 SMT（存算分离、Keeper 盘+表原子提交、无复制日志/每副本队列、虚拟分片、意图认领与协调合并、两级清理），没有做成“换了存储的 RMT”；但在“数百副本扩展性（多处 O(N²) / 全副本全表扫 Keeper）”、“无 Shared Catalog 下用 F9 将 RMT 每副本结构版本带入写入热路径”以及“轻量更新两阶段提交破坏盘表原子性”三处存在架构级偏离，第一版在整体设计原理上还不能算完成。**

---

## 2. 原理对照表

| 原理 | 官方依据与证据等级 | 实际代码（文件:行） | 结论 |
|---|---|---|---|
| **1. 存算分离、盘元数据在 Keeper、关零拷贝**：数据写对象存储，盘元数据放 `s3_with_keeper`（Keeper），禁用零拷贝复制 | **官方直接写明**：`docs/products/cloud/features/infrastructure/shared-merge-tree.mdx:22-30`；`MetadataStorageFactory.cpp:152-177`；`DiskObjectStorage.h:54-59` | `StorageSharedMergeTree.cpp:234-247`（强校验单盘 `MetadataStorageType::Keeper` 同 Keeper）；`MetadataStorageFromKeeper.h:30-45`；`DiskObjectStorage.h:54-59` | **符合** |
| **2. 计算节点无状态与扩缩容不搬数据**：本地盘无不可丢状态；表定义也在 Keeper（Shared Catalog）；新节点订阅 Keeper 接入；DROP 后台延迟 8h 清理 | **官方直接写明**：`docs/official-sources/web/00-index.md` #01/#02/#05；`Settings.cpp:6539-6541` | 分片数据无本地持久状态，新节点只拉元信息（`StorageSharedMergeTree.cpp:1931-1968`）。但**表定义层有状态**：`DatabaseShared.cpp:1-11` 与 `SharedDatabaseCatalog.cpp:1-98` 全是空壳 stub，仍靠本地 `.sql`；DROP 沿用旧规则“最后副本同步删共享目录”（`StorageSharedMergeTree.cpp:851-912`）；`FREEZE` 写本地 `shadow/increment.txt`（`MergeTreeData.cpp:11684-11687`） | **偏离** |
| **3. 副本关系与 HTTP 用途**：元数据只经 Keeper，无数据复制；HTTP 仅用于 leader 读 virtual parts、outdated 确认、协调合并、metadata hints 与 peer 内存元信息 | **官方直接写明**：`shared-merge-tree.mdx:30`；`MergeTreeSettings.cpp:1557-1676, 2150-2188`；`ProfileEvents.cpp:1363-1431, 1558-1572` | 6 个 interserver 端点（`StorageSharedMergeTree.h:458-469`、`SharedMergeTreeInterserverEndpoints.cpp`）。5 个对应官方用途；但自增官方无据的 `WaitForPartsEndpoint`（`:290-377`）作为 `alter_sync/mutations_sync=2/3` 等待路径且串行长轮询；`DataPartsFetchEndpoint` 实际调 `disk->readFile` 读文件而非传内存对象（`:728-731`） | **部分符合** |
| **4. 无复制日志和每副本队列**：无 `log` / `replication_queue`，用 `system.virtual_parts` 和 `system.shared_merge_tree_fetches` 替代；不能停取数、不实现 `ActionLocks::Cleanup` | **官方直接写明**：`shared-merge-tree.mdx:32-44`；基线测试 `05053_replicated_max_logs_to_keep_zero.sh`、`01013_sync_replica_timeout_zookeeper.sh`、`02491_part_log_has_table_uuid.sh` | 无复制日志与每副本队列；有 4 张系统表（`StorageSystemVirtualParts.cpp` 等）。但保留每副本 `replicas/<r>/metadata_version` 参与热路径 CAS、建了全库无用的死节点 `replicas/<r>/mutations_pointer`（`StorageSharedMergeTree.cpp:772-774`），且 `getActionLock` 实现了官方明确不实现的 `PartsFetch` 和 `Cleanup` 锁（`:2083-2090`） | **部分符合** |
| **5. 写入提交、仲裁、去重与块号**：数据写 S3 后，盘元数据与表记录在一个 Keeper multi 原子提交；硬件错误不回滚对象靠 `memo_ids` 判；无需 `insert_quorum`；每分区块号从 0 分配；复用 `AsyncBlockIDsCache` | **官方直接写明**：`DiskCommitTransactionOptions.h:18-89`；`DiskObjectStorageTransaction.cpp:688-760`；`shared-merge-tree.mdx:99-106`；`AsyncBlockIDsCache.cpp:160-163`；`MergeTreeSettings.cpp:1611-1613`；测试 `04145` | 普通 INSERT 遵守单 multi 原子提交、`need_rollback_blobs=false`、`memo_ids`、`AsyncBlockIDsCache`、块号从 0（`SharedMergeTreeSink.cpp:748-840, 910-965`、`StorageSharedMergeTree.cpp:1656-1688`）。**两处重大偏离**：(1) **F9** 把 `replicas/<r>/metadata_version` 读与 `CheckStat` 塞进每次写入/补丁 multi（`SharedMergeTreeSink.cpp:718-751, 868-882`）；(2) **轻量更新 patch 拆成两阶段提交**（先独立 `commitTransaction()` 再发独立表 multi，`SharedMergeTreeSinkPatch.cpp:150-163, 210-375`） | **偏离** |
| **6. 虚拟分片视图、leader/follower、按需加载、读一致性**：watch 驱动 + 3600s 兜底；每 AZ ≤2、总 ≤6 个 leader 替 follower 挡 Keeper 读压；`SYNC REPLICA` 默认 LIGHTWEIGHT；`select_sequential_consistency=1` 走重试退避且不要求 quorum 写 | **官方直接写明**：`MergeTreeSettings.cpp:1557-1618`；`Settings.cpp:8788-8796`；`ProfileEvents.cpp:1361-1375`；`shared-merge-tree.mdx:102-116`；测试 `02438` | `SharedMergeTreePartsUpdater.cpp`、`SharedMergeTreePartsUpdateLeader.cpp`、`SharedMergeTreeConsistency.cpp:40-75`、`tryLoadMissingPartForDistributedRead`（`StorageSharedMergeTree.cpp:2038-2069`）。**致命架构反转**：follower 每次走 leader 都调 `findLeader()` -> `replica_set.get(zookeeper, /*fresh=*/true)`（`SharedMergeTreePartsUpdateLeader.cpp:331`），触发 `1+2*N_replicas` 次 Keeper 请求 + leader HTTP 端每次 `verifySelfActive`（2 次 Keeper 读）+ 传整表全量快照，反成 O(N_replicas²) Keeper 风暴；另缺“16 次无变化回退 Keeper”、per-AZ 预算、`SYNC REPLICA STRICT/FROM` | **偏离** |
| **7. 合并和变更**：方式 A（块号窗口 10、每区间 ≤5 副本）+ 冲突检测；方式 B 协调合并（默认开，Sainte-Laguë/water-filling，选举+RPC）；故障接管；停合并不分配变更；允许非确定性变更 | **官方直接写明**：`MergeTreeSettings.cpp:1544, 1601-1604, 1627-1641, 2145-2189`；`ProfileEvents.cpp:1376-1379, 1558-1572`；`FailPoint.cpp:61-62, 379-380`；测试 `01017`、`02440` | `MergeCoordinator.cpp`、`MergeWorker.cpp`、`SharedMergeTreeMergeSelectingTask.cpp`、`SharedMergeTreeMergeMutateTask.cpp`、`MergeMutateIntention.cpp` 核心逻辑完整对齐。缺 2 个官方调优设置的实现：`postpone_next_merge_for_locally_merged_parts_*` 与 `partitions_hint_ratio_to_reload_merge_pred_for_mutations` | **部分符合** |
| **8. 删除生命周期**：`outdated -> condemned -> 删元数据 -> 删对象`；`OutdatedPartsQuorumThread` 经 HTTP/Keeper 确认且受 `inactive_replica_cutoff` 约束；服务器级 `PartsKillerThread`（30s+10s, 128 线程, ≤10 副本, 每批 10 万）；不响应 `Cleanup` 锁 | **官方直接写明**：`ServerSettings.cpp:1362-1373`；`MergeTreeSettings.cpp:1548, 1598, 1606, 1619-1626, 1685-1691`；`ProfileEvents.cpp:1380-1392`；测试 `02491` | `OutdatedPartsQuorumThread.cpp`、`PartsKillerThread.cpp`、`SharedMergeTreePartsRemover.cpp`、`KeeperBlobManager.cpp` 主流程对齐。但：(1) 实现了 `ActionLocks::Cleanup`（`StorageSharedMergeTree.cpp:2089`）；(2) 所有活跃副本每 30s 都全读 `outdated_parts` + `fresh replica_set`，确认时按单 batch 串行 HTTP 问全副本（`OutdatedPartsQuorumThread.cpp:355-445`）；(3) 快照未实现却每次删分片仍查快照锁（`SharedMergeTreePartsRemover.cpp:193, 224`） | **部分符合** |
| **9. ALTER、表结构版本、轻量更新、分区命令、备份、FREEZE**：表级 `metadata`/`columns`（25.11 起默认不建每副本节点）；part 属性带 `metadata_version`；patch parts；分区命令 1~2 次 Keeper multi；`blocking parts` 后台清理；`index_granularity` 可改；轻量快照备份 | **官方直接写明**：`MergeTreeSettings.cpp:1647, 1692, 3202-3211`；`Settings.cpp:1002-1015, 8550`；`BackupSettings.h:90-92`；`docs/official-sources/web/00-index.md` #11/#19/#67/#69/#70 | 表级 `metadata`/`columns`、part 属性 `metadata_version`、`isSMTReadonlySetting`、分区命令单 multi、`ReduceBlockingPartsTask`、patch 读/合并均已做。**偏离**：(1) F9 把每副本 `metadata_version` 带进写入热路径；(2) `mutations.truncate()` 全副本每 30s 全表扫 Keeper 且被永久离线副本无限卡死（`SharedMergeTreeMutations.cpp:1010-1098`）；(3) 补丁发布拆成两阶段提交；(4) 轻量快照未实现（`BackupLightweightSnapshot.cpp` 全抛 `NOT_IMPLEMENTED`）；(5) `FREEZE` 写本地 `increment.txt`；(6) 跨表命令拒绝 packed 分片 | **偏离** |
| **10. 规模与“几百个副本”目标**：支持数百副本（公开表述 ~300）；`blobs.list` 将每分片节点数压成常数；Keeper 流量不随副本数平方增长 | **官方直接写明**：`shared-merge-tree.mdx:30`；`MergeTreeSettings.cpp:1647, 1655-1667`；`docs/official-sources/web/00-index.md` #04/#21/#44 | `blobs.list` 已实现（`KeeperBlobsList.cpp`），单分片节点数可控。但存在 **3 处 O(N_replicas²) / O(N_replicas × N_parts) 放大**（follower 读 leader、全副本 `mutations.truncate()` 全表扫、全副本 `OutdatedPartsQuorumThread` 全扫），以及多处串行全副本 HTTP 轮询，直接违背数百副本目标 | **偏离** |
| **11. 盘层与表层边界**：盘层是通用 Keeper 盘，经 `MetaInKeeperCommitOptions` 和 `WriteSettings` 对接表层；无重复概念或补丁钩子 | **官方代码挂钩 + 推断**：`DiskCommitTransactionOptions.h:18-56`；`IMetadataStorage.h:194-196`；`MetadataStorageFactory.cpp:152-177` | 盘层反向侵入表层：盘里注册表回调 `registerBlobsListTable`、硬编码表目录规则（`detached`/`moving`/`tmp`/`shadow/`）、新增 `IMetadataStorage::getInlineFileMaxBytes(path)`、加 `thread_local` `ScopedFileContentOverrides`；表层 `dynamic_cast<MetadataStorageFromKeeper*>` 调内部布局方法（`SharedMergeTreePartsRemover.cpp:259`） | **偏离** |

---

## 3. 偏离清单（按严重度）

### 3.1 架构级（第一版不能算完成）

#### 架构级-1：多处按副本数平方 / 全副本全表扫描 Keeper，直接破坏“几百个副本”设计目标
- **官方依据**：官方文档明确 SMT 面向“hundreds of replicas for each table”（`shared-merge-tree.mdx:30`，**官方直接写明**）；官方为此引入 parts-update leaders 替 follower 挡 Keeper 读压（`MergeTreeSettings.cpp:1557-1575`，**官方直接写明**），并默认关闭每副本元数据节点（`MergeTreeSettings.cpp:1647`，**官方直接写明**）。
- **实际代码**：
  1. **Follower 走 Leader 反成 O(N_replicas²) Keeper 风暴**：`SharedMergeTreePartsUpdater.cpp:259-298` + `SharedMergeTreePartsUpdateLeader.cpp:317-350` + `SharedMergeTreeInterserverEndpoints.cpp:454-485`。每个 follower 每次触发 `updateVirtualParts` 时，调 `findLeader()` -> `replica_set.get(zookeeper, /*fresh=*/true)`，对全表所有副本逐一读 `host` 和 `is_active`（`1 + 2 * N_replicas` 次 Keeper 请求）；随后再做 3 次单点 `exists` 校验；leader HTTP 处理还调 `verifySelfActive`（2 次 Keeper 读）并返回**全量**分区快照。300 副本下一次写入触发 follower 更新即产生 ~18 万次 Keeper 请求，比直读 Keeper 更差。
  2. **所有活跃副本每 30 秒全表扫 Keeper 截断变更（O(N_replicas × N_parts)）**：`OutdatedPartsQuorumThread.cpp:394` 无任何选主/分组限制，每个活跃副本都调用 `storage.mutations.truncate(zookeeper)`；`SharedMergeTreeMutations.cpp:1010-1098` 只要 `entries.size() > finished_mutations_to_keep`，每次全量读所有副本（含离线副本）的 `metadata_version`、列举全部分区并 `tryGet` **全表每一个活跃分片节点**、再全量读 `outdated_parts`。只要有一个旧结构分片或一个永久离线副本拦住前缀，300 副本每 30 秒持续对全表做全量扫描。
  3. **`OutdatedPartsQuorumThread` 全副本全扫 + 串行 HTTP**：`OutdatedPartsQuorumThread.cpp:355-391` 每个活跃副本每 30 秒先全量读全部 `outdated_parts` 内容再全量 `replica_set.get(fresh=true)`，之后才按 rendezvous 过滤；命中后按单个 batch 串行 HTTP 问全副本（`:426-445`）。
- **后果**：副本数升到数十至数百时 Keeper 迅速打满，leader 优化起到负效果；大表带历史 ALTER 时每 30 秒形成持续 Keeper 读风暴。
- **建议改法**：
  1. `findLeader` 改为读带 watch 缓存的 `replica_set` 并缓存 leader 信息，仅在 leader HTTP 失败/变更时刷新；leader 端凭本地会话/代号判断活性，不因每个 follower 请求查 Keeper；快照传变更分区而非全表。
  2. `mutations.truncate()` 与 `cleanupUnusedPatches()` 仅由 parts-update leader（或 rendezvous 选出的 1~2 个副本）执行，复用本地虚拟分片并限频；离线副本受 `inactive_replica_cutoff_seconds` 约束。
  3. `OutdatedPartsQuorumThread` 先用缓存副本集做 rendezvous 归属筛选，再读属于本组的 batch 内容，并将 HTTP 确认按副本合并（单次最多 1000 分片）并发发送。

#### 架构级-2：无 Shared Catalog 下，用 F9 把 RMT 的“每副本结构版本 (`replicas/<r>/metadata_version`)”强行带入写入热路径（F9 已登记）
- **官方依据**：官方 25.11 默认关闭每副本 `/metadata` 和 `/columns` 节点以减少 Keeper 元数据（`MergeTreeSettings.cpp:1647`、`SettingsChangesHistory.cpp:1579`，**官方直接写明**）；官方通过 Shared Catalog 将库表定义统一放 Keeper，计算节点本地盘无 `.sql`，新节点只需订阅 Keeper 接入，DROP 异步 8 小时 UNDROP（`docs/official-sources/web/00-index.md` #02/#05，**官方直接写明**）。官方写入 multi 是否核对每副本 `metadata_version` 无公开直接明文（**证据不足/推断**），但 ClickHouse（含 RMT 与 SMT）一贯语义是兼容 ALTER 不应中断并发 INSERT。
- **实际代码**：
  - `DatabaseShared.cpp:1-11`、`SharedDatabaseCatalog.cpp:1-98` 为空壳 stub，表定义留在本地盘 `.sql`；DROP 退回旧规则“最后副本同步删共享目录”（`StorageSharedMergeTree.cpp:851-912`）。
  - **F9**（`SharedMergeTreeSink.cpp:718-751, 868-882`、`SharedMergeTreeSinkPatch.cpp:200-231, 396-404`）：每次 INSERT 和轻量 UPDATE 提交前额外观测 `get(replicas/<r>/metadata_version)`，并把 `CheckStat(replicas/<r>/metadata_version, version, czxid)` 放进 publish multi；一旦本副本 `applyStructure` 推进版本，立即抛 `ABORTED` 回滚对象并要求客户端重试（导致官方测试 `03518, 04161, 04329, 04538, 01079` 失败）。
  - 配套的 `SharedMergeTreeMutations.cpp:1010-1030` 在 `truncate()` 里读**全部已注册副本（含永久离线副本）**的 `replicas/<r>/metadata_version` 取最小值。
- **专项判断 F9（已登记，但登记理由在原理上站不住脚）**：
  - **像不像官方做法？不像，且把 RMT 的每副本概念带进了 SMT 热路径。** F9 的真正根源是：本实现没有 Shared Catalog，沿用了 RMT 式的“每副本异步 `applyStructure` 改本地 `.sql` + 更新 `replicas/<r>/metadata_version`”，同时 `mutations.truncate()` 又没有对进行中的 `committing_blocks` 设防，于是出现“副本 R 拿着旧结构 V0 写完分片、但 ALTER V1 已被截断”的窗口。
  - **登记理由为什么站不住脚？** 在当前代码上用 F9 确实能堵住竞态，但代价是：(1) 把每副本状态锁进表级写入提交事务，每次写入白加 1 次 Keeper 读 + 1 个 CAS；(2) 并发 `ALTER ADD COLUMN` 直接打断正在进行的正常 INSERT 报 `ABORTED`；(3) 强迫 `truncate()` 依赖所有已注册（含永久离线）副本的 `replicas/<r>/metadata_version`，只要有一台宕机未 DROP 的旧副本，全表 ALTER 条目永远无法截断，直接违背无状态计算与 `inactive_replica_cutoff_seconds` 原则。
- **后果**：并发 DDL 打断正常写入；永久离线副本卡死 ALTER 截断；计算节点在表定义层无法无状态扩缩容。
- **建议改法**：短期去掉 F9 对 `replicas/<r>/metadata_version` 的热路径检查，改为在表级 `CommittingBlock` 块号锁数据中记录该写入使用的 `metadata_version`，`truncate()` 取 `min(活跃分片, outdated 分片, 在途 committing_blocks)` 的版本作为截断下界（并在删除 multi 中做对应保护），既彻底消除竞态，又不再中断并发 INSERT、不再受离线副本阻塞；长期补齐 Shared Catalog。

#### 架构级-3：轻量更新（Patch Parts）采用两阶段提交，破坏“盘事务与表记录单 multi 原子提交”核心不变量
- **官方依据**：官方 SMT 的核心提交协议是 `MetaInKeeperCommitOptions::additional_requests` 将盘元数据写入与表记录变更放在**同一个 Keeper multi** 中原子提交（`DiskCommitTransactionOptions.h:18-56`；`docs/official-sources/web/00-index.md` #09/#21，**官方直接写明**）。项目自身设计文档第 5.9 节第 5 条也明确写“发布同写入……多个补丁分片在同一个 multi 里发布”。
- **实际代码**：`SharedMergeTreeSinkPatch.cpp:150-163` 先在循环中对每个 patch part 独立调用 `part->getDataPartStorage().commitTransaction()` 把盘元数据提交到 Keeper；直到 `:210-375` 才发另一个表级 Keeper multi 发布 patch 记录和解块号锁。
- **后果**：第 1 步盘提交成功、第 2 步表提交前或途中发生进程崩溃/OOM/Keeper 断连时，已提交到共享盘的 patch 目录与 S3 对象成为**永久孤儿**——不在 `parts/` 也不在 `outdated_parts/`/`condemned_parts/`，不会被 `PartsKillerThread` 或 `BlobKillerThread` 回收；直接破坏“分片盘元数据与表记录原子共生死”的 SMT 根本不变量。
- **建议改法**：单 patch part 直接走 `tryCommitTransaction(MetaInKeeperCommitOptions)` 与表记录合为一个 multi；多 patch part 共享一个 `MetadataStorageFromKeeperTransaction` 将所有 patch 目录写入与表记录并入同一个 multi 提交，禁止先裸调 `commitTransaction()`。

---

### 3.2 局部偏离（建议改）

#### 局部-1：盘层反向侵入表层，盘表边界不清、补丁钩子多
- **官方依据**：`IMetadataStorage.h:194-196` 通过 `supportsInlineData()` + `WriteSettings::inline_file_max_bytes` 向下传参；`DiskCommitTransactionOptions.h:18-56` 盘层只接收 `additional_requests`（**官方代码挂钩 + 推断**）。
- **实际代码**：
  - `MetadataStorageFromKeeper.h:84-96`、`MetadataStorageFromKeeper.cpp:85-115, 328-386`：盘层维护 `blobs_list_tables` 回调表，硬编码解析表子目录（`detached`/`moving`/`tmp`）及 `shadow/<name>/` 路径；
  - `IMetadataStorage.h:203`、`DiskObjectStorageTransaction.cpp:423`：新增 `getInlineFileMaxBytes(path)` 让盘层反查表设置；
  - `MetadataStorageFromKeeper.h:146-156`、`MetadataStorageFromKeeper.cpp:48, 800-810`：加 `thread_local` 的 `ScopedFileContentOverrides` 给表层 peer fetch 注入伪造内存文件内容；
  - `SharedMergeTreePartsRemover.cpp:259-278`：表层 `dynamic_cast<const MetadataStorageFromKeeper*>` 直接调用内部布局方法 `keeperPath()` / `listSubtreePostOrder()`。
- **后果**：盘层与表层双向紧耦合，路径规则双份硬编码，演进脆弱。
- **建议改法**：`use_blobs_list` 和 `inline_file_max_bytes` 沿 `WriteSettings` / 创建选项向下传递；peer fetch 直接反序列化内存主键/分区结构，移除盘层 `thread_local` 钩子；`PartsRemover` 通过 `IMetadataStorage` 抽象接口做分批删目录。

#### 局部-2：新增非官方 `WaitForPartsEndpoint` 同步 HTTP 端点（且串行长轮询），`DataPartsFetchEndpoint` 实质代读文件而非传内存对象
- **官方依据**：`ProfileEvents.cpp:1361-1434, 1558-1572`、`MergeTreeSettings.cpp:1669-1676` 列出全部官方 HTTP 交互，无 `WaitForParts` 端点；peer fetch 说明为“fetch part in memory data (like primary key, partition info and so on)”（**官方直接写明 + 只有名字**）。
- **实际代码**：
  - `SharedMergeTreeInterserverEndpoints.cpp:290-377`、`SharedMergeTreeConsistency.cpp:173-250`：`alter_sync`/`mutations_sync=2/3` 和 `OPTIMIZE` 依赖自创 `WaitForPartsEndpoint`，且实际为 `for (replica : targets)` **串行**请求 + 2.5s 长轮询循环（连自身设计文档 5.7 节“并发各发一次、不轮询”都未做到）。
  - `SharedMergeTreeInterserverEndpoints.cpp:665-755`：`DataPartsFetchEndpoint` 实际调 `disk->readFile` 读文件字节发回，再靠 `ScopedFileContentOverrides` 重解析；未直接发内存已加载的 `primary_key`/`partition`/`checksums`。
- **后果**：数百副本下 `alter_sync=2/3` 串行长轮询极慢；peer 无本地文件缓存时 `DataPartsFetchEndpoint` 退化为 peer 代读 S3 再转 HTTP。
- **建议改法**：`WaitForParts` 改为并发异步请求（单轮不串行阻塞）；`DataPartsFetchEndpoint` 改为直接序列化 `DataPart` 内存元数据（或仅在本地缓存命中时响应，避免代读 S3）。

#### 局部-3：保留 RMT 遗留行为与死节点，与官方测试明确声明的 SMT 行为相反
- **官方依据**：基线测试 `02491_part_log_has_table_uuid.sh` 明写 `StorageSharedMergeTree does not implement ActionLocks::Cleanup`；`01013_sync_replica_timeout_zookeeper.sh` 明写 `impossible to stop fetches`；`04062_table_readonly_replicated.sh` 表明 SMT 构造不拒 `table_readonly`（**官方直接写明**）。
- **实际代码**：
  - `StorageSharedMergeTree.cpp:2083-2090` 实现了 `ActionLocks::PartsFetch` 和 `ActionLocks::Cleanup`（也违反自身设计文档 6.3/7.1）；
  - `StorageSharedMergeTree.cpp:250` 构造时拒绝 `table_readonly`；
  - `StorageSharedMergeTree.cpp:774` 每副本创建持久节点 `replicas/<r>/mutations_pointer`，全仓库无任何读写。
- **后果**：与官方测试契约冲突；300 副本白占 300 个无用 Keeper 节点。
- **建议改法**：删掉未使用的 `mutations_pointer`；按官方语义移除 `ActionLocks::Cleanup` 与 `PartsFetch`；核对 `table_readonly` 构造行为。

#### 局部-4：`FREEZE` 读写本地盘 `shadow/increment.txt`，与共享盘 `shadow/` 冲突
- **官方依据**：计算节点无状态，共享目录由多副本共享（**官方直接写明**）。
- **实际代码**：`MergeTreeData.cpp:11684-11687` 匿名 `FREEZE` 读写本地盘 `clickhouse_path/shadow/increment.txt`，随后 `DataPartStorageOnDiskFull.cpp` 写入共享 Keeper 盘 `shadow/<increment>/`。
- **后果**：多副本不带 `WITH NAME` 执行 `FREEZE` 时，各自本地计数器均从 1 开始，在共享盘 `shadow/1/` 下碰撞冲突。
- **建议改法**：共享存储引擎的匿名 `FREEZE` 改用 Keeper 序号或唯一前缀。

#### 局部-5：若干官方已声明设置与能力未落地（且与设计文档有缺口）
- **官方依据**：`MergeTreeSettings.cpp:1549-1555, 1627-1636, 1677-1679`；`docs/official-sources/web/00-index.md` #22；`StorageSharedMergeTree.cpp:2690-2703`（**官方直接写明**）。
- **实际代码**：
  - `shared_merge_tree_postpone_next_merge_for_locally_merged_parts_*`、`shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations`、`shared_merge_tree_update_replica_flags_delay_ms`、`SharedMergeTreePartCheckThread` 均未实现（代码 0 引用）；
  - `SYNC REPLICA ... STRICT` 未等已知意图提交（等同 `LIGHTWEIGHT`），`SYNC REPLICA ... FROM` 直接抛 `NOT_IMPLEMENTED`（`StorageSharedMergeTree.cpp:2690-2703`）；
  - leader 在 `SharedMergeTreePartsUpdater.cpp:414` 对每个分区逐个 `existsWatch` 未批处理；follower 缺“16 次无变化回退 Keeper”和 per-AZ 预算控制；
  - `backupData` 读 Keeper `mutations` 时只跳过 `is_killed`，未跳过已 `is_done` 的变更（`StorageSharedMergeTree.cpp:2978`）。
- **后果**：高合并压力、大分区数或特定 `SYNC`/`BACKUP` 场景下表现低于设计预期。
- **建议改法**：补齐 `STRICT`、`postpone_next_merge`、leader 批量 stat/watch 与 `backupData` 过滤已完成变更。

---

### 3.3 只登记（明确裁剪 / 证据不足）

#### 只登记-1：轻量快照备份（Lightweight Snapshot）未实现，但 `PartsRemover` 仍承担每次删分片的快照锁查询开销
- **官方依据**：`BackupSettings.h:90-92`、`ServerSettings.cpp:1374-1379`、`docs/official-sources/web/00-index.md` #19（**官方直接写明**）。
- **实际代码**：`BackupLightweightSnapshot.cpp:1-71` 全抛 `NOT_IMPLEMENTED`，而 `SharedMergeTreePartsRemover.cpp:193, 224` 每次删 condemned part 仍多做 `exists(/clickhouse/snapshot/{uuid}/{part})` 和 `CheckNotExists`。
- **说明**：第一版按计划归后续快照线（设计 10.3），可只登记；但建议在快照未启用时跳过无效 Keeper 探测。

#### 只登记-2：Packed 分片跨表硬链接/整包克隆未实现（已登记）
- **官方依据**：`DataPartStorageOnDiskPacked.cpp:569-613`（**官方直接写明**）；设计 5.12 写“整包克隆 `cloneCopiesWholeArchive`”。
- **实际代码**：`SharedMergeTreePartitionCommands.cpp:579` 拒绝 `data.packed` 硬链接；总账第三节已登记。
- **说明**：默认 `min_*_for_full_part_storage = 0` 不产生 Packed 分片，第一版可只登记；但总账需注明“仅按文件硬链接不支持，连设计 5.12 写的整包克隆也未实现”。

#### 只登记-3：多副本事务与 STREAM 读未实现（已登记）
- **官方依据**：`docs/official-sources/web/00-index.md` #50（官方亦为实验性，**官方直接写明**）。
- **实际代码**：`StorageSharedMergeTree.cpp:1487-1488` 拒绝事务；总账第三节已登记，理由站得住。

---

## 4. 总账与设计文档要补或要改的地方

### 4.1 设计文档（`2026-12-16-smt-core-official-design.md`）与实际代码对不上的地方

1. **轻量更新发布（设计 5.9 第 5 条 vs `SharedMergeTreeSinkPatch.cpp:150-163`）**：设计写“多个补丁分片在同一个 multi 里发布（盘表原子）”；代码改成了先逐个 `commitTransaction()` 再发独立表 multi 的两阶段提交，引入崩溃孤儿泄漏。
2. **ActionLocks（设计 6.3 第 6 条、7.1 vs `StorageSharedMergeTree.cpp:2083-2090`）**：设计按官方 `02491`/`01013` 明确写 `STOP/START CLEANUP` 和 `STOP/START FETCHES` 无效；代码却都实现了。
3. **远端等待（设计 5.7“副本可见”第 2 条 vs `SharedMergeTreeConsistency.cpp:228-246`）**：设计写“并发各发一次，不轮询全部副本”；代码实现为串行循环 + 2.5s 长轮询反复发。
4. **连接池会话（设计 4.3 vs `StorageSharedMergeTree.cpp:290-303`、`Context.cpp:6653`）**：设计写“池连接只用于读，带会话检查的提交只用主会话”；代码改为给每个池槽位分配独立 `sessions_path` 后将整张表（含写、锁、`is_active`）都绑到池会话。此项代码方向更合理，但设计文档未同步更新。
5. **`blobs.list` 与内联阈值传递（设计 4.1/4.7 vs `MetadataStorageFromKeeper.cpp:328-386`、`IMetadataStorage.h:203`）**：设计走 `WriteSettings::inline_file_max_bytes` 和 `MetadataStorageFromMemory`；代码改为盘层注册表回调 + 改公共接口 `IMetadataStorage::getInlineFileMaxBytes`。
6. **`SYNC REPLICA STRICT / FROM`（设计 5.13 vs `StorageSharedMergeTree.cpp:2690-2703`）**：设计写 STRICT 等已知意图、FROM 照 RMT 实现；代码 STRICT 未等意图、FROM 抛 `NOT_IMPLEMENTED`。
7. **清理任务归属（设计 5.3 vs `OutdatedPartsQuorumThread.cpp:394-415`）**：设计写去重散列由 rendezvous 第一副本清；代码改为最多 6 个 parts-update leader 同时清，而 `mutations.truncate()` 与 `cleanupUnusedPatches()` 完全无归属过滤、所有活跃副本每 30 秒全量跑。
8. **Packed 分片跨表（设计 5.12 vs `SharedMergeTreePartitionCommands.cpp:579`）**：设计写整包克隆，代码直接报 `NOT_IMPLEMENTED`。
9. **设计列出但代码未实现的条目**：`SharedMergeTreePartCheckThread`（设计 2.2）、`postpone_next_merge_for_locally_merged_parts_*`（5.5）、`partitions_hint_ratio_to_reload_merge_pred_for_mutations`（7.4）、`flags` 30s 刷新（5.11）。

### 4.2 总账（`2026-12-23-smt-v1-ledger.md`）漏登记或说轻了的地方

**说轻了的：**
1. **第一节第 1 条（F9）**：只写“写入途中表结构变了报 `ABORTED`、已批”，未揭示其原理偏离（把 RMT 每副本 `metadata_version` 带进 SMT 写入热路径），也漏掉配套 `mutations.truncate()` 会被永久离线副本无限卡死、且所有活跃副本每 30 秒全表扫 Keeper 的严重后果。
2. **第五节（验证范围）**：只把“多机、高负载、性能”轻描淡写成“没做”，掩盖了代码里已确定的 **3 处 O(N_replicas²) / O(N_replicas × N_parts) 扩展性硬伤**（架构级-1），这不是“没测”，而是当前代码必然违背“几百副本”目标。
3. **第三节（`table_readonly`）**：列在“和官方不同或不支持的”中但未说明是**偏离官方 SMT**（官方测试 `04062` 明确 SMT 构造不拒 `table_readonly`）。

**漏登记的（需补进总账）：**
1. **轻量更新两阶段提交破坏盘表原子性与孤儿泄漏风险**（架构级-3）。
2. **无 Shared Catalog / `DatabaseShared` 空壳**：第一版表定义仍在本地 `.sql`、非无状态节点、DROP 走旧式同步删除（架构级-2 配套）。
3. **轻量快照备份（Lightweight Snapshot）全部未实现**（`BackupLightweightSnapshot.cpp` 全抛 `NOT_IMPLEMENTED`），且 `PartsRemover` 每次删分片仍查快照锁。
4. **盘层与表层边界破坏**（盘层注册表回调、硬编码表目录和 `shadow/`、改 `IMetadataStorage.h` 加 `getInlineFileMaxBytes`、`thread_local` 覆盖钩子）。
5. **非官方 `WaitForPartsEndpoint` HTTP 等待协议（且实现为串行长轮询）** 与 `DataPartsFetchEndpoint` 实际读盘而非传内存对象。
6. **设计与代码多处背离**：`ActionLocks::Cleanup`/`PartsFetch` 违反官方测试、`SYNC REPLICA STRICT/FROM` 缺口、`FREEZE` 本地 `increment.txt` 冲突、`mutations_pointer` 死节点、4 项未落地的官方设置/组件（`PartCheckThread`、`postpone_next_merge` 等）。

---

## 5. 没核实的、没看到的范围

- **未编译、未运行任何测试或压测**：本次严格只读静态审查，未做编译、单测、stateless 或多机压测。
- **未逐行审查的外围 Cloud 文件**：`src/Storages/StorageSharedSetJoin.*`、`src/Processors/QueryPlan/ReadFromMergeTreeAtWorker.*`、`src/Access/EnabledMaskingPolicies.*`、`src/Backups/BackupEncryptionSidecar.*`、`src/Backups/BackupResumer.*`、`src/Core/KMS.*`、`src/Server/CloudReadinessHandler.*`、`src/Interpreters/DistributedCache*Log.*`。
- **官方闭源细节证据不足处（文中均按推断标注）**：
  1. 官方 SMT `parts/<p>/<part>`、`outdated_parts`、`condemned_parts` 的精确序列化格式与 znode 命名；
  2. 官方写入 multi 与 ALTER 截断之间处理并发竞态的内部精确协议（是否用 `CommittingBlock` 或其它机制）；
  3. 官方 `alter_sync=2/3` / `mutations_sync=2/3` 在数据变更时的远端等待内部实现；
  4. 官方 `MetadataStorageFromKeeper` 获取表级 `shared_merge_tree_blobs_list_inline_file_max_bytes` 的内部接口；
  5. 官方 `shared-merge-tree-garbage-cleaner` 离线工具覆盖范围（本次仓库内未审查该工具）。
