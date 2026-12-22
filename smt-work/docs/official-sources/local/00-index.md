# 官方源码里的 SharedMergeTree（SMT）痕迹：总索引

抽取日期：2026-12-15（北京时间）。
源码：`/home/ham/work-clickhouse-smt/ClickHouse-v1`，官方 v26.8.65.19-lts，HEAD `6e37833a4`。
只读抽取，没有改动任何 git 状态。

**注意：** 抽取过程中发现工作区 `ClickHouse-v1` 不干净：有人改了 6 个文件（`IMetadataStorage.h`、`MetadataStorageFromDisk.*`、`MetadataStorageFactory.cpp`、`InterpreterCreateQuery.cpp`、`registerStorageMergeTree.cpp`），还新建了 `src/Storages/SharedMergeTree/`。这些是我们自己的原型改动，不是官方代码。所以全部抽取改为读 HEAD 的干净副本：`git archive HEAD` 解到临时目录再读。行号都按 HEAD `6e37833a4`。
本目录下的文件都是原文摘录；只有本索引是总结。
已有的 `/home/ham/work-clickhouse-smt/docs/official-smt-raw.md`（设置项、故障点、指标清单）没有重做。

## 一、文件一览

| 文件 | 内容 | 规模 |
|---|---|---|
| `docs.md` | 英文文档里提到 SMT、Shared Catalog、Shared 库引擎、parts killer、virtual parts 的段落（原文，去掉 JSX） | 94 个文档文件，其中 11 个整篇收录；另附生成数据文件的匹配行；246 KB |
| `settings-history.md` | `SettingsChangesHistory.cpp` 里和 SMT、Cloud、Keeper、对象存储相关的条目；再加上说明里写了 Cloud / SMT、但 `official-smt-raw.md` 没收的设置项 | 历史条目：SMT 直接相关 64（表级）+ 8（会话级）；“Cloud sync” 类 6 + 21；Keeper/存储类 19 + 132。新增设置：表级 12、服务器级 7、会话级 71；86 KB |
| `git-history.md` | 本地能拿到的 git 历史；从发布说明重建的 PR 级历史 | 本地只有 11 个提交（浅克隆），官方提交 0 个可查；发布说明里 328 条相关 PR；157 KB |
| `code-comments.md` | `src/` 里的 Cloud 专用代码块、闭源头文件、SMT 注释、Keeper 元数据盘的公开接口 | 闭源头文件 35 个；`#if CLICKHOUSE_CLOUD` 代码块 185 个（87 个文件）；其它提及 350 行（86 个文件）；228 KB |
| `tests.md` | 测试脚本 `clickhouse-test` 的 SMT/Cloud 模式；带 `no-shared-merge-tree` 等标签的测试和理由；ci/、utils/ 里的痕迹 | `no-shared-merge-tree` 243 个测试，`no-shared-catalog` 14 个；内容提到 SMT 的文件 97 个；171 KB |

## 二、先说结论

1. 官方公开树里没有 SMT 的实现。实现放在闭源的 `Storages/StorageSharedMergeTree.h`、`Storages/SharedMergeTree/*` 等文件里（`code-comments.md` 第 1 节）。
2. 公开树里留下的是“挂钩”：用 `#if CLICKHOUSE_CLOUD` 包起来的代码块，以及公开编译、专门给 Keeper 元数据盘用的接口。
3. 本地 git 历史是浅克隆，查不到任何官方提交。要看提交历史，必须联网做 `git fetch --unshallow upstream`（这次没做，因为要求只读）。
4. 最有用的线索在三处：Keeper 元数据盘的提交协议（`src/Disks/DiskCommitTransactionOptions.h`）、测试标签的理由（`tests.md` 第 2 节）、文档和设置项说明。

## 三、Design facts learned（学到的设计事实）

每条带出处。出处路径都相对于 `/home/ham/work-clickhouse-smt/ClickHouse-v1/`。

### 3.1 存储和元数据

1. **元数据放 Keeper，数据放对象存储。** SMT 的盘是“元数据类型 keeper”的对象存储盘，配置里叫 `keeper`，盘类型叫 `s3_with_keeper`。出处：`src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp:152-177`（只在 Cloud 编译，类名 `MetadataStorageFromKeeper`）；`src/Storages/StorageReplicatedMergeTree.cpp:473`（“ReplicatedMergeTree doesn't work with 's3_with_keeper' disk type”）。
2. **Keeper 里的盘元数据，路径前缀用 S3 对象键前缀。** 出处：`MetadataStorageFactory.cpp:169-171`（“we place objects in metadata storage from keeper by prefix from s3 object keys. No reason, it just happened. Now it has to be preserved.”）。盘可以指定 `zookeeper_name`，默认 `default`（同文件 :165）。
3. **一次提交 = 一个 Keeper multi 请求。** 盘事务的提交选项是 `MetaInKeeperCommitOptions{need_rollback_blobs, may_retry, zookeeper, additional_requests}`。表这一层把自己的 Keeper 请求塞进 `additional_requests`，和盘的元数据写在同一个 multi 里原子提交。结果 `MetaInKeeperCommitOutcome` 带出错码、各子请求的响应、`first_additional_request_idx`。出处：`src/Disks/DiskCommitTransactionOptions.h:18-56`。
4. **提交失败时对象怎么处理。** 如果 Keeper 返回的是“硬件错误”（连接丢失、超时，结果未知），就不回滚已写的对象，留着重试；其它失败才删掉已写对象。出处：`DiskCommitTransactionOptions.h:78-89`（`canRollbackBlobs`）；`src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:688-760`（日志 “Commit failed, but rollback of blobs is not needed. Transaction will be retried without rolling back blobs.”）。故障点 `smt_insert_fake_hardware_error` 就是在提交后把结果改成 `ZOPERATIONTIMEOUT`（同文件 :729-733）。
5. **对象由表级的清理流程删，不由盘直接删（推断）。** 分片先变 outdated，再变 condemned，最后由服务器级 PartsKiller 删对象（见第 30 条）。官方源码里没有直接写“盘删除时保留对象”的接口。
   - 注意：工作区 `ClickHouse-v1` 里 `IMetadataStorage.h` 现有的 `keepsObjectsOnRemove()` 和它的 SharedMergeTree 注释是本地改动，不是官方代码，本目录没有收录。
6. **Keeper 元数据盘关掉零拷贝复制。** 出处：`src/Disks/DiskObjectStorage/DiskObjectStorage.h:54-59`（“Keeper metadata replicates itself”）。`MergeTreeData.cpp:4206` 对共享存储也跳过零拷贝的按序删除。
7. **数据分片存储（packed part）支持 Keeper 事务。** `DataPartStorageOnDiskPacked` 在 Cloud 里实现 `tryCommitTransaction`，还能把“part header”（打包文件索引）序列化发给别人（`serializeAuxiliaryInfo`）。出处：`src/Storages/MergeTree/DataPartStorageOnDiskPacked.cpp:569-613, 1145-1168`。
8. **Cloud 里宽格式分片的门槛是 1 GiB**（公开版 10 MiB）。出处：`src/Storages/MergeTree/MergeTreeSettings.cpp:36-40`。
9. **小文件可以内联进元数据。** `IMetadataStorage::supportsInlineData` 和设置 `shared_merge_tree_blobs_list_inline_file_max_bytes`；一个分片的文件清单可以合成一个 `blobs.list` Keeper 节点（`shared_merge_tree_use_blobs_list_for_parts`，26.8 新增，默认关）。出处：`IMetadataStorage.h:194-196`；`settings-history.md` A 表 26.8 行。
10. **多个分片可以共享同一个对象，有引用计数。** 指标说明提到 `_blob_manager/refcount` Keeper 子树，一个被 2 个以上分片共用的对象有一个计数节点。出处：`official-smt-raw.md` D 节 `SharedMergeTreeBlobRefCounterNodes`；`code-comments.md` 第 6 节。

### 3.2 写入、复制和一致性

11. **所有写入都等同法定多数写入**：元数据写进 Keeper 就算成功，`insert_quorum`、`insert_quorum_parallel` 没用。出处：`docs/products/cloud/features/infrastructure/shared-merge-tree.mdx:100-106`。
12. **副本之间不直接通信，异步、无主复制。** 各副本从 Keeper 异步拉新分片清单。出处：同文件 :30、:106。
13. **`select_sequential_consistency` 在 SMT 上不需要法定多数写入，但会给 Keeper 加读压力。** 会话设置 `shared_merge_tree_sequential_consistency_*`（初始退避 50 毫秒，最大 1000 毫秒，最多重试 10 次）用来减少 UNFINISHED 错误。出处：同文件 :102；`settings-history.md` A 表 26.5。
14. **`SYSTEM SYNC REPLICA` 在 SMT 上默认就是 LIGHTWEIGHT**：只从 Keeper 拉元数据。它不等元数据变更（metadata mutation）。出处：`tests/queries/0_stateless/02438_sync_replica_lightweight.sql` 标签理由；`02319_sql_standard_create_drop_index.sql` 标签理由（见 `tests.md` 2b）。
15. **写入去重靠 Keeper 里的块 ID，SMT 复用 `AsyncBlockIDsCache`。** 出处：`src/Storages/MergeTree/AsyncBlockIDsCache.cpp:160-163`（`template class AsyncBlockIDsCache<StorageSharedMergeTree>`）。设置 `shared_merge_tree_memo_ids_remove_timeout_seconds` = 1800 秒保存写入重试的记忆 ID。
16. **块号从 0 开始分配，和 RMT 一样。** 出处：11 个测试的标签理由 “RMT/SMT allocate block numbers starting from 0”，例如 `04145_minmax_block_number_offset_part_pruning.sql`。
17. **Keeper 里的表节点结构（推断自测试注释）：** `<table>/replicas` 节点会被写空值来改版本；副本激活时一个 multi 里建 `<table>/replicas/<r>/is_active`（临时节点）、写 `<table>/replicas/<r>/host`、再写 `<table>/replicas`。出处：`src/Coordination/tests/gtest_coordination.cpp:1463-1484`（“`Set(<table>/replicas, "")` in SharedMergeTree's activateReplica is exactly this shape”）。
18. **“virtual parts” 是 Keeper 里的共享分片集合**，包括当前分片和进行中的合并、变更、删分区。`system.virtual_parts` 代替 `system.replication_queue`；`system.shared_merge_tree_fetches` 代替 `system.replicated_fetches`，只记把主键、校验和拉进内存的过程。出处：`shared-merge-tree.mdx:32-42`。有 `SYSTEM STOP/START VIRTUAL PARTS UPDATE` 命令（`src/Parsers/ASTSystemQuery.h:148-149`，权限 `SYSTEM_VIRTUAL_PARTS_UPDATE` 在 `src/Access/Common/AccessType.h:380`）。
19. **分片清单更新有“领导者”。** 每个可用区最多 2 个、总共最多 6 个更新领导者，其它副本优先从领导者拿 virtual parts，拿不到再读 Keeper；无触发时每 3600 秒刷新一次。出处：`official-smt-raw.md` A 节 `shared_merge_tree_max_parts_update_leaders_*`、`shared_merge_tree_read_virtual_parts_from_leader`、`shared_merge_tree_idle_parts_update_seconds`。
20. **重启时不加载非活动分片到内存。** 出处：`02482_load_parts_refcounts.sh` 标签理由。
21. **没有复制日志**（`replicated_max_logs_to_keep` 对 SMT 无意义），没有 `replication_queue`，不能停止拉取（fetches）和发送。出处：`05053_replicated_max_logs_to_keep_zero.sh` 等标签理由（`tests.md` 2a）。
22. **SMT 在服务器上有一个 Keeper 多读批量设置** `keeper_multiread_batch_size` = 10000（Cloud 专用）。出处：`src/Core/ServerSettings.cpp:1380-1382`。

### 3.3 合并和变更

23. **合并由“协调者”分配（coordinated merges）。** 26.6 起默认开；协调者在副本间选举，按 Sainte-Laguë 算法（26.8 起默认，之前是 water_filling）把合并分给工作副本；一次准备“每副本最大合并任务数 × 活跃副本数”个。出处：`settings-history.md` A 表 26.4、26.6、26.7、26.8。
24. **不用协调者时，合并按块号窗口分给副本**：窗口 10 个块号，同一窗口给同一批副本；每个分片区间最多 5 个副本同时尝试分配，减少 Keeper 冲突。出处：`official-smt-raw.md` A 节 `shared_merge_tree_range_for_merge_window_size`、`shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range`。
25. **本地刚合并的大分片（≥ 100 万行）可以推迟下次合并**，给别的副本时间拉取。出处：同上 `shared_merge_tree_postpone_next_merge_for_locally_merged_parts_*`。
26. **停止合并时，SMT 也不分配变更。** 出处：`02440_mutations_finalization.sh` 标签理由。
27. **SMT 允许非确定性的变更。** 出处：`tests.md` 2a（“with shared merge tree non deterministic mutations are allowed”）。
28. **合并、变更产出的分片标记为已预热**（`is_prewarmed = true`），并按首选顺序写文件。出处：`MergeFromLogEntryTask.cpp:411-413`、`MutateFromLogEntryTask.cpp:307-310`。公开头文件里没有 `is_prewarmed` 的声明，说明 Cloud 版的 `IMergeTreeDataPart` 有额外成员。
29. **“blocking parts” 清理任务**：`allow_reduce_blocking_parts_task` 25.2 起默认开，“SMT will remove stale blocking parts from ZooKeeper by default”。出处：`settings-history.md` A 表 25.2。

### 3.4 删除旧分片（parts killer）

30. **两级清理：outdated → condemned → 删除。** 指标有 “moved to outdated directory”“moved to condemned directory”；outdated 分片由领导者通过 HTTP 向其它副本确认没人在读，每次最多 1000 个，按 rendezvous 哈希分组（每组 2 个副本）；确认后进 condemned；服务器级的 PartsKiller 线程每 30 秒（加 0～10 秒随机）删 condemned 分片，128 个线程，每轮最多取 100000 个。出处：`official-smt-raw.md` A、B、D 节；`src/Core/ServerSettings.cpp:1362-1373`。
31. **SMT 不实现 `ActionLocks::Cleanup`**，`SYSTEM START CLEANUP` 对它无效；删除完全靠 PartsKillerThread。出处：`02491_part_log_has_table_uuid.sh` 标签理由（原文：“StorageSharedMergeTree does not implement ActionLocks::Cleanup. It removes parts from PartsKillerThread on the server-wide parts_kill_delay_period instead”）。
32. **不活跃副本会挡住清理**：不活跃时间小于 `shared_merge_tree_inactive_replica_cutoff_seconds`（0 表示 2 个 Keeper 会话超时）时，仍挡住旧分片删除和已完成变更的截断。线程名 `OutdatedPartsQuorumThread`。出处：`src/Storages/MergeTree/MergeTreeSettings.cpp:1685-1691`。
33. **轻量快照（lightweight snapshot）**：备份只记分片文件的元数据和对象键，不复制数据；在 Keeper `LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH/<backup_id>` 下登记；被快照引用的对象由 SnapshotCleaner（每 120 秒）清。出处：`src/Backups/BackupSettings.h:90-92`、`src/Backups/BackupsWorker.cpp:724-731, 812-820`、`ServerSettings.cpp:1374-1379`。

### 3.5 Shared 库引擎和 Shared Catalog

34. **库和表定义全部放 Keeper，本地盘不存。** 带版本号；节点启动时拉最新状态，算差异再应用；查询时可以等别的副本追到所需版本（`setVersionToWaitSharedCatalog`）。出处：`docs/products/cloud/features/infrastructure/shared-catalog.mdx`；`src/Databases/DatabasesCommon.cpp:396-433`。
35. **DDL 由发起节点写进 Shared Catalog，别的节点重放**；重放时 `is_shared_catalog_internal` 为真、`isInitialQuery` 为假。出处：`src/Interpreters/InterpreterAlterQuery.cpp:632-637, 713-720`；`src/Storages/AlterCommands.cpp:1139-1145`。
36. **DROP TABLE 后保留 8 小时可 UNDROP**（`database_shared_drop_table_delay_seconds` = 28800 秒）；DROP 不需要所有副本在线。出处：`src/Core/Settings.cpp:6539-6541`；`shared-catalog.mdx`。
37. **建表时自动换引擎。** `cloud_mode_engine` Cloud 默认 2：把 `*MergeTree` 改写成 `Shared*MergeTree`；实现在闭源的 `InterpreterCreateQuery::convertTableEngineForCloud`。出处：`src/Core/Settings.cpp:6547-6559`；`src/Interpreters/InterpreterCreateQuery.h:150-153`。改写后的样子：`ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')`（`shared-merge-tree.mdx`）。
38. **恢复备份时，Replicated/Atomic 库换成 Shared 库**；没有 Shared Catalog 时反过来把 Shared 换成 `Replicated('/clickhouse/databases/{uuid}', '{shard}', '{replica}')`。表引擎可用 `restore_replicated_merge_tree_to_shared_merge_tree` 换成 Shared。出处：`src/Backups/RestorerFromBackup.cpp:576-600, 881-884`。

### 3.6 查询

39. **共享存储上所有副本看到同样的数据**，所以分布式执行可以直接把一张表拆给多个工作节点读。打开 `distributed_index_analysis` 后，SMT 直接参与分布式索引分析；非 SMT 表还要再开 `distributed_index_analysis_for_non_shared_merge_tree`。出处：`src/Processors/QueryPlan/Optimizations/Cascades/Rules/ReplicatedReadImplementation.cpp:38-40`；`src/Processors/QueryPlan/ReadFromMergeTree.cpp:3584`。
40. **公开的判断入口是 `IStorage::isSharedStorage()`**，默认 false。SMT 返回 true（推断：公开树里没有 SMT 的实现，`StorageAlias.h:186` 只是转发）。出处：`src/Storages/IStorage.h:230`。

## 四、Behaviour differences vs ReplicatedMergeTree（和 ReplicatedMergeTree 的行为差别）

| 方面 | ReplicatedMergeTree（RMT） | SharedMergeTree（SMT） | 出处 |
|---|---|---|---|
| 元数据位置 | 每个副本本地盘一份，靠复制日志同步 | 只在 Keeper；盘元数据也在 Keeper | `shared-merge-tree.mdx:26-30`；`MetadataStorageFactory.cpp:152-177` |
| 副本间通信 | 副本互相下载分片（interserver） | 不需要；只经共享存储和 Keeper（只有元数据提示、outdated 确认走 HTTP） | `shared-merge-tree.mdx:30`；`shared_merge_tree_interserver_http_*` |
| 写入法定多数 | 要设 `insert_quorum` | 所有写入都是法定多数写入，设置无效 | `shared-merge-tree.mdx:100-101`；9 个测试 “no quorum” |
| 复制日志、队列 | 有 log、replication_queue | 没有；用 `system.virtual_parts` | `shared-merge-tree.mdx:32-38`；`05053_...sh` |
| 拉取 | `system.replicated_fetches`，可停止 | `system.shared_merge_tree_fetches`，只拉主键和校验和进内存；不能停止拉取 | 同上；`tests.md` 2a “impossible to stop fetches” |
| SYNC REPLICA | 默认等队列执行完 | 默认 LIGHTWEIGHT，只拉元数据；不等元数据变更 | `02438_...sql`；`02319_...sql` |
| 零拷贝复制 | 可开 | Keeper 元数据盘上关掉 | `DiskObjectStorage.h:54-59` |
| 删除旧分片 | 表自己的清理线程，可 `SYSTEM START/STOP CLEANUP` | 服务器级 PartsKiller，不响应 CLEANUP 动作锁 | `02491_...sh` 标签理由 |
| 合并分配 | 领导副本写合并日志 | 协调者分配，或按块号窗口分配；停合并时也不分配变更 | `settings-history.md` A；`02440_...sh` |
| 非确定性变更 | 拒绝 | 允许 | `tests.md` 2a |
| 丢分片 | 会出现丢失分片并补空分片 | 不会丢分片 | `01165_lost_part_empty_partition.sql` |
| 重启加载 | 加载全部分片，包括非活动 | 不加载非活动分片 | `02482_...sh` |
| 辅助 ZooKeeper | 支持 | 不支持 | 2 个测试 “smt doesn't support aux zookeepers” |
| 库类型 | 可用 Ordinary、无 UUID 的库 | 必须有 UUID，不支持 Ordinary | `01164_alter_memory_database.sql` 等 |
| `table_readonly` | RMT 构造时拒绝 | 不拒绝 | `04062_table_readonly_replicated.sh` |
| `sleep_before_commit_local_part_in_replicated_table_ms` | 生效 | 不生效 | `tests.md` 2a |
| 分区移动检查 | 走 `canReplacePartition` 粒度检查 | 不走这个检查 | `tests.md` 2b（Cloud/private CI 注释） |
| 可改的表设置 | `index_granularity` 只读 | 允许改 `index_granularity`、`index_granularity_bytes` | `MergeTreeSettings.cpp:3200-3211`（`isSMTReadonlySetting`） |
| 盘 | 不能用 `s3_with_keeper` | 必须用 Keeper 元数据盘 | `StorageReplicatedMergeTree.cpp:473`；`05457_...sh` 标签理由 |
| 测试里的盘名 | — | `s3WithKeeperDisk`、`s3WithKeeperDiskWithCache` | `tests/clickhouse-test:306-312` |
| `max_table_size_to_drop` 默认 | 50 GB | Cloud 默认 0（不限） | `src/Core/Settings.cpp:36-42` |

## 五、没核实、要注意的地方

1. 第 17 条（Keeper 节点结构）是从测试注释推断的，没看到实现。
2. 第 30 条的“两级清理”顺序是从指标名和设置说明拼出来的，没看到实现。
3. `git-history.md` 只有发布说明里的 PR 号，没有提交内容和改动文件。要拿到真实的提交历史，需要用户同意后联网执行 `git -C /home/ham/work-clickhouse-smt/ClickHouse fetch --unshallow upstream`。
4. `tests/queries-no-cloud-tests.txt`、`tests/queries-no-private-tests.txt` 在 `clickhouse-test` 里被引用，但公开树里没有这两个文件。
