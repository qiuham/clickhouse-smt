# SMT 官方 stateless 失败修复计划审查 — 第 1 轮

- **审查对象**：`/home/ham/work-clickhouse-smt/docs/2026-12-19-stateless-fix-plan.md`（对照 `docs/2026-12-19-stateless-official-report.md` 及仓库 `ClickHouse-official` 分支 `smt-official`）
- **总体结论**：**必须改**（整体调研扎实、分类克制、官方依据核查到位，绝大多数条目可直接放行；但第 8、4、14、15 条存在实质逻辑/死锁/数据边界漏洞，第 18 条有误激活隐患，第 6 条有一处源码归属误述，须先修订计划再动代码）

---

## 一、逐条结论总览

| 条目 | 结论 | 关键理由 |
|---|---|---|
| 事务（01168） | **放行** | 5 条官方直接证据确凿，更正为“和官方一致的不支持”完全成立 |
| 第 1 条（组件名） | **放行（附建议）** | 方向与官方一致；建议同时排查 `BlobKillerThread`/`SnapshotCleanerThread`/`MetadataStorageFromKeeper::backgroundCleanup` 与 `PartsKillerThread` 全部回调 |
| 第 2 条（无 FINAL OPTIMIZE） | **放行** | 根因已核实，先刷新视图 + 照 RMT 重试合理 |
| 第 3 条（CHECK TABLE） | **放行（附建议）** | 本批只做查询、后台 `PartCheckThread` 另立后续线的拆分站得住；注意 `PAUSEABLE_ONCE` 故障点与 `isRetryableException` |
| 第 4 条（系统日志转 SMT + 停机） | **必须改** | 改自家 CLOUD 块可接受，但排除 `system` 库必须先 `resolveDatabase()`，且需确认 `startup()` 抛 `ABORTED` 时的资源清理 |
| 第 5 条（混合 ALTER 丢注释） | **放行** | 已核 `SharedMergeTreeAlterMutations.cpp:111` 的 `getNewMetadata` 保留本地 `comment`/`settings`，后续 Keeper 结构生效不会覆盖 |
| 第 6 条（`index_granularity`） | **放行（须更正文案）** | “不修、登记官方行为”成立；但须更正“两个文件我们没改过”的误述（`MergeTreeData.cpp` 两处块为第 8 步自加，仅 `MergeTreeSettings.cpp:3202` 为基线原样） |
| 第 7 条（RESTART 无限等） | **放行** | 照 RMT 同步尝试一次、失败留只读交给后台重试，消除挂死 |
| 第 8 条（并发 ALTER 下 INSERT 等 10 分钟） | **必须改** | **否决方案 A**（`V2` 分片挂进 `V1` 本地表违反 ClickHouse `getAlterConversionsForPart` 前提会读崩）；实查发现 `convertToCurrentStructure → applyStructure` 存在 `lockForShare(NO_QUERY)` 自死锁，须先修死锁并查清 `01079`，再走方案 B 有界等待 |
| 第 9 条（RESTART 打 Warning） | **放行** | 主动重启改 Debug、后台丢会话留 Warning，与第 7 条同改 |
| 第 10 条（clickhouse-local 报 LOGICAL_ERROR） | **放行** | 延迟读可用区至 `start()`/`run()`，44–46 个 local 用例按 `clickhouse-test:3125` 登记官方跳过合理 |
| 第 11 条（ADD STATISTICS 重复） | **放行** | 对齐官方 `MergeTreeData.cpp:5494` 先调 `removeImplicitStatistics` |
| 第 12 条（STOP MERGES 变更不可见） | **放行** | `mutate`/`killMutation`/`syncReplica` 同步 `mutations.update`，代价小且对齐 RMT |
| 第 13a–13d（缺少的 RMT 检查） | **放行（附建议）** | 13a/13b/13c 照 RMT 合理，13d 并入第 12 条核验合理 |
| 第 14 条（OPTIMIZE 抛内部 ABORTED） | **必须改** | 仅判 `partCoveredByDropRange` 会漏掉 `TRUNCATE` 已被 `ReduceBlockingPartsTask` 收尾清掉删除范围的窗口；应刷新视图后重入循环直至 `NOTHING_TO_MERGE` |
| 第 15 条（链式改名 DETACH/ATTACH） | **必须改** | `DETACH` 写 `metadata_version.txt` 前须先拆/跳过原硬链接防改写共享链接记录；须明确 `ATTACH` 后移除或校验 `metadata_version.txt` 及 `RESTORE` 兼容 |
| 第 16 条（`part_log` 缺计数/失败记录） | **放行** | 对齐 `MergePlainMergeTreeTask` / `ReplicatedMergeMutateTaskBase` |
| 第 17 条（系统表少信息） | **建议** | `04518` `startStatisticsCache()` 放行；`03286` `resetSerializationHints` 应在表初始化/空表阶段也执行，不止“第一次装完分片后” |
| 第 18 条（ATTACH 后只读打 Error） | **必须改** | `loadReplicaFromKeeper` 改 `LOG_WARNING` 不抛异常时，须改为返回 `std::optional<String>` / `bool` 并核验所有调用方（构造与 `tryStartup`）绝不把空路径传入 `initializeSharedDirectory("")` 或误激活 |
| 第 19 条（`parts_in_progress_names`） | **放行** | 照 RMT 用作用域守卫登记/注销，确保所有退出路径释放 |
| 第 20 条（04102、04413） | **放行** | 04102 确为改写器路径随机数撞车不修；04413 并入第 2 条复验合理 |

---

## 二、重点必须改项详解（逻辑漏洞、边界与官方依据）

### 1. 第 8 条（并发 ALTER 下 INSERT 挂 10 分钟）：**必须改 — 否决方案 A，先修 RWLock 自死锁并采用方案 B**
- **实查代码发现的真死锁（`01079_parallel_alter_detach_table_zookeeper` 必中）**：
  - `INSERT`（`InterpreterInsertQuery`）在整次写入期间持有 `table_lock = storage->lockForShare(query_id, ...)`；
  - 写入遇 `StructureChanged` 进入 `SharedMergeTreeSink::convertToCurrentStructure`（`SharedMergeTreeSink.cpp:193-194`）调用 `storage.mutations.applyStructure()`；
  - `SharedMergeTreeMutations::applyStructure()`（`SharedMergeTreeMutations.cpp:957`）内部又调用了：
    ```cpp
    auto table_lock_holder = storage.lockForShare(RWLockImpl::NO_QUERY, timeout);
    ```
  - ClickHouse `RWLockImpl` 是公平队列：只要并发的 `DETACH TABLE` / `DROP TABLE` 排在队列里等待 `lockExclusively`，`INSERT` 线程以 `NO_QUERY` 再次申请 `lockForShare` 就会**排在 `DETACH TABLE` 后面，形成必现的 RWLock 自死锁**（一直卡到超时）！
- **为什么方案 A 不能按现状采用**：
  - 方案 A 依赖前提：“本副本内存结构比分片旧时，读和合并都能处理这种分片”。**该前提在 ClickHouse 中不成立**！
  - `MergeTreeData::getAlterConversionsForPart` 只负责将旧分片（`part_version < table_version`）向新表结构转换，**不支持 `part_version > table_version`**。若 `INSERT` 在本副本仍停留在 `V1` 时写出 `V2` 分片（例如 `MODIFY COLUMN` 改类型或 `RENAME COLUMN`）并挂入本副本工作集，本副本用 `V1` 结构执行 `SELECT` 会直接报 `TYPE_MISMATCH` / `NO_SUCH_COLUMN`。
- **要求修改的计划方案**：
  1. **先查清并修真根因**：消除 `convertToCurrentStructure → applyStructure` 的 `lockForShare(NO_QUERY)` 自死锁（例如传调用方已持有的 share lock 或 `query_id`，避免二次阻塞在 `lockExclusively` 后），并在 `01079_parallel_alter_modify_zookeeper_long` 上核实前一个 ALTER 数据阶段迟迟未完成的真实原因；
  2. **选方案 B（有界等待）而非方案 A**：把 6000 × 100ms（10 分钟）改为受 `lock_acquire_timeout`（及查询取消、`storage.shutdown_called`）约束的有界等待，超时抛可重试错；除非同时保证 `part_version > local_table_version` 的分片绝不被 `V1` 副本加载和读取，否则不得上线方案 A。

### 2. 第 4 条（系统日志表转 SMT + 停机 LOGICAL_ERROR）：**必须改（2 处边界）**
- **是否允许改两个官方文件里我们自己的 CLOUD 块**：**可接受**（两处都是我们自己加的 `#if CLICKHOUSE_CLOUD` 块，不改非 Cloud 公共行为），且有 `SystemLog.cpp:1000-1001`（`setInternal(true)`）和 `Settings.cpp:6547`（user DDLs）的旁证支撑。
- **2 处必须补清的边界**：
  1. `InterpreterCreateQuery.cpp:1497` 排除 `system` 库时，**不能**直接判 `create.getDatabase() != DatabaseCatalog::SYSTEM_DATABASE`，必须先 `getContext()->resolveDatabase(create.getDatabase()) != DatabaseCatalog::SYSTEM_DATABASE`（否则 `USE system; CREATE TABLE ...` 时 `create.getDatabase()` 为空会漏判）；同时确认 `!internal` 不误伤普通 `CREATE ... AS SELECT`（`doCreateOrReplaceTable` 复用已转过的 `properties`，且 `RESTORE` 本就不应被 `cloud_mode_engine` 二次改写）。
  2. `Context.cpp:5826/5836` 把 `LOGICAL_ERROR` 改为 `ABORTED` 后，需核对 `StorageSharedMergeTree::startup()`（`StorageSharedMergeTree.cpp:916-930`）：若 `getPartsKillerThread()` 在 `restarting_thread.start()` 和 `session_expired_callback_handler` 订阅之后抛 `ABORTED`，必须确保已启动的重启线程和回调被清理（例如加 `SCOPE_EXIT` 回滚或把线程注册提前/捕获清理），防止停机阶段悬空回调。

### 3. 第 14 条（同步 OPTIMIZE 抛内部 `ABORTED`）：**必须改（漏窗口）**
- 计划写：`IntentionLost` 且 `partCoveredByDropRange` 时当作完成返回，否则照旧抛。
- **漏洞**：并发 `TRUNCATE` 后，`ReduceBlockingPartsTask` 极可能在 `optimize` 捕获 `IntentionLost` 之前就已经把删除范围收尾并删掉（分区已清空，不再存在 drop range），或者另一副本抢先接管并完成了同一批合并。此时 `partCoveredByDropRange` 返回 `false`，`optimize` 依然会把 `ABORTED` 抛给用户！
- **改法**：在同步 `optimize` 中遇到 `IntentionLost` 或 `StructureChanged` 时，统一刷新 `parts_updater.updateFromKeeper(/*force=*/ true)` 并**在 `lock_acquire_timeout` 内重入选择循环**（注意同步检查 `query_context->checkTimeLimit()` / 取消）：若 `TRUNCATE` 已清空分区或已被其它副本合并，下一轮 `selectAndClaimForOptimize` 返回 `NOTHING_TO_MERGE` 自动按成功返回 `true`；若结构变化则以新结构重选合并。比单查 `partCoveredByDropRange` 更稳妥且无竞态。

### 4. 第 15 条（`DETACH`/`ATTACH` `metadata_version.txt`）：**必须改（硬链接覆写风险与 `ATTACH` 清理）**
- 核对官方 `IMergeTreeDataPart.cpp:1841-1842`：`METADATA_VERSION_FILE_NAME` 在 `getFileNamesWithoutChecksums()` 中，写入该文件不会破坏 `checksums.txt`。
- **2 处必须补清的边界**：
  1. **禁止覆盖已有硬链接**：若源分片目录中意外已有 `metadata_version.txt`，`hardlinkPart` 硬链后再直接 `writeInlineDataToFile` 会改写源分片的共享链接记录！须在 `hardlinkPart` 跳过 `metadata_version.txt`（或写前先 `unlinkFile(..., /*if_exists=*/ true)`，同官方 `IMergeTreeDataPart.cpp:2072` 注释），并在同一盘事务中用 `writeInlineDataToFile` 写入原 Keeper 记录的版本（兼容逐文件与 `blobs.list`，零 S3 PUT）。
  2. **`attachSharedPart` 读取与清理**：读取 `metadata_version.txt` 时须安全解析并夹逼到 `[0, metadata_snapshot->getMetadataVersion()]`（防损坏文件）；文件不存在时（含 `RESTORE` 路径，因 `MergeTreeData.cpp:9204` 跳过该文件）回退使用表版本；另建议在 `attachSharedPart` 的 `moveDirectory` 同笔盘事务中删除目标目录下的 `metadata_version.txt`（因为 SMT `storesMetadataVersionInPartAttributes() == true`，活跃分片以 Keeper 记录为准，避免后续变更后残留过期的本地 `metadata_version.txt`）。

### 5. 第 18 条（`loadReplicaFromKeeper` 改 `LOG_WARNING` 不抛）：**必须改（防误激活）**
- 计划写：“`loadReplicaFromKeeper` 遇到副本不在 Keeper（`:569-573`）、UUID 不符时改成 `LOG_WARNING` 并返回，不抛异常”。
- **漏洞**：`loadReplicaFromKeeper` 返回类型为 `String`（`path_on_disk`），被构造函数（`StorageSharedMergeTree.cpp:250`）和 `SharedMergeTreeRestartingThread::tryStartup()` 调用。若不抛异常而仅返回空串，调用方如未显式分支退出，会把空串传进 `initializeSharedDirectory("")` 甚至继续把表激活成非只读！
- **改法**：将 `loadReplicaFromKeeper` 改为返回 `std::optional<String>`（缺失/UUID 不符/实例变化时置 `has_metadata_in_zookeeper = false`、打 `LOG_WARNING` 并返回 `std::nullopt`），所有调用方显式处理 `nullopt` 保持只读返回，不进入后续激活流程。

---

## 三、用户特别关注的其余问题核查

### 1. 事务不支持（01168）与“不修/改登记”清单是否站得住？
- **全部站得住**（核查了官方源码与测试脚本）：
  - **事务（01168）**：`StorageMergeTree.cpp:91, 1185` 确为普通 `MergeTree` 触发；`tests/clickhouse-test:3107-3108` 明确注释 `# Transactions are not supported for SMT`；`IStorage.h:208`、`IInterpreter.cpp:56-60` 佐证一致。更正为“和官方一致的不支持”完全正确。
  - **第 6 条（`index_granularity`）**：基线 `6e37833a4:MergeTreeSettings.cpp:3202` 官方已定义 `isSMTReadonlySetting` 并附注释说明 SMT 允许改 `index_granularity`，`00980_zookeeper` 亦有 `for smt works` 标签，结论“不修、登记官方行为”完全成立。**但须更正计划第 189 行“这两个文件我们没改过”的不实陈述**——`git diff 6e37833a4 HEAD -- src/Storages/MergeTree/MergeTreeData.cpp` 显示 `:6256`、`:6303` 两处 CLOUD 块是第 8 步我们加的（仅 `MergeTreeSettings.cpp:3202` 未动）。
  - **第 10 条 44–46 个 local 测试**（`clickhouse-test:3125-3127`）、**第 18 条 RMT 同样失败的 6 组改写局限**、**第 20 条 04102 随机数撞车**、**`03442_alter_delete_empty_part_rmt` 拼错标签**：均站得住。

### 2. 第 3 条（`CHECK TABLE`）范围与实现建议
- **范围拆分为“本批做 `CHECK TABLE` 查询 + 后台 `SharedMergeTreePartCheckThread` 另立后续线”**：**合理、放行**（官方故障点与 `StorageReplicatedMergeTree.cpp:10409-10465` 清楚区分了查询入口与后台修复线程）。
- **实现时须落实 3 个细节（建议）**：
  1. `FailPoint.cpp:344-345` 中 `smt_check_part_pause_in_check_data` 和 `smt_check_part_pause_after_check_data` 是 **`PAUSEABLE_ONCE`**，必须调 `FailPointInjection::pauseFailPoint(...)`；
  2. 照官方 `StorageReplicatedMergeTree.cpp:10448-10462` 保留 `check_table_inject_retryable_zk_error` 故障点（供 `04506_check_table_retryable_zk_error`）与 `if (isRetryableException(std::current_exception())) throw;` 重抛；
  3. `DataValidationTasks` 持有 `DataPartsVector` 强引用，避免检查过程中分片被 `OutdatedPartsQuorumThread` 回收，并在每步入口检 `shutdown_called || partial_shutdown_called` 抛 `ABORTED` + 设 `setCurrentComponent("StorageSharedMergeTree::checkDataNext")`。

### 3. 其余条目的小建议（不阻断放行）
- **第 1 条（组件名）**：除计划所列约 25 处外，请一并核查 `SnapshotCleanerThread`、`BlobKillerThread`、`MetadataStorageFromKeeper::backgroundCleanup`（含 `cleanupOldTransactions`/`cleanupPendingCopies`/`updateRefcountMetric`）以及 `PartsKillerThread` 所有异步任务，确保 `ENFORCE_COMPONENT=1` 下空组件请求严格归零。
- **第 5 条（混合 ALTER 丢注释）**：已代核 `SharedMergeTreeAlterMutations.cpp:111`，`metadata_diff.getNewMetadata(..., old_metadata)` 保留本地 `comment` 和 `settings_changes`，后续 `applyStructure` 不会覆盖，可安心照 RMT `:7051-7077` 落地。
- **第 13a 条（`canReplacePartition`）**：表级退路除 `canUseAdaptiveGranularity()` 外，若两表均非自适应粒度还可顺手比对 `index_granularity` 设置。
- **第 17 条（`03286` `resetSerializationHints`）**：官方 `MergeTreeData::loadDataParts`（`:3159`）对**空表**启动时也会初始化提示表，建议在 SMT 初始化/首次启动完成时无条件调一次 `resetSerializationHints(parts_lock)`，不只在有分片加载后调。
