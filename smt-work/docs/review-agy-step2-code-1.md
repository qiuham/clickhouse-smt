# 第 2 步引擎骨架代码审查（agy，第 1 轮）

审查对象：`ClickHouse-official`（分支 `smt-official`，未提交工作区）新增的 8 个引擎文件：
- `src/Storages/StorageSharedMergeTree.{h,cpp}`
- `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.{h,cpp}`
- `src/Storages/SharedMergeTree/SharedMergeTreeSink.{h,cpp}`
- `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.{h,cpp}`

以及 3 个官方文件改动：`src/CMakeLists.txt`（+6 行，第 2 步 +3）、`src/Storages/MergeTree/registerStorageMergeTree.cpp`（+43 行）、`src/Storages/System/StorageSystemReplicas.cpp`（+9 行，第 2 步 +5）。

对照依据：设计稿第八稿（`docs/2026-12-16-smt-core-official-design.md`）、第 2 步实现报告（`docs/2026-12-16-step2-engine-skeleton-report.md`）、ClickHouse 26.8 开源基类源码及 `docs/official-sources/`。

---

## 一、必须改

### M1. `SharedMergeTreeSink.cpp:560-572, 629, 641, 661, 681-687, 723-725`：`transaction.renameParts()` 放进重试循环有两个严重 bug（会覆盖已有共享目录，且任何换块号重试在目标冲突时必炸）
1. **死代码 + 误删共享目录（`L560-572`）**：`transaction.renameParts()`（`MergeTreeData.cpp:10724`）调用 `part_need_rename->renameTo(part_need_rename->name, /*remove_new_dir_if_exists=*/ true)`。在 `DataPartStorageOnDiskBase::rename`（`DataPartStorageOnDiskBase.cpp:740-757`）中，当 `remove_new_dir_if_exists == true` 且目标目录 `to` 已存在时，**不会抛 `DIRECTORY_ALREADY_EXISTS`**，而是直接向盘事务追加 `disk.removeSharedRecursive(to, true, {})`。这使 `L564-572` 永远不可达，并且在旧分区实例清理前重名（设计 5.12）时把可能正被其他副本读取的共享目录删掉覆盖。
2. **重试重放脏 `moveDirectory` 导致重试必失败（`L420-425, 562, 611, 645-649, 681-687, 723-725`）**：
   - 第 1 次尝试：`transaction.renameParts()` 把 `setLastModified(tmp_insert)` + `moveDirectory(tmp_insert -> all_0_0_0)` 追加进 `DiskObjectStorageTransaction::operations_to_execute`（`DiskObjectStorageTransaction.cpp:117`），同时把内存中 `DataPartStorageOnDiskBase::part_dir` 改成 `"all_0_0_0"`（`DataPartStorageOnDiskBase.cpp:784`）。
   - 若第 1 次 `tryCommitTransaction` 失败并重试（`L681` 桶关闭、`L645` 目录已出现、`L666` 清旧散列、`L723` 结果未知确证未提交）：因 `may_retry = true`，`DiskObjectStorageTransaction::tryCommit`（`DiskObjectStorageTransaction.cpp:741-754`）重置 `metadata_transaction` 但**保留完整 `operations_to_execute`**；而 `reset_attempt()` 只调 `rollbackPartsToTemporaryState()`，既不还原 `part_dir` / `part->name`，也没撤掉旧的 `moveDirectory(tmp_insert -> all_0_0_0)`。
   - 第 2 次尝试拿到 `all_1_1_0` 再调 `transaction.renameParts()`，就会再追加 `moveDirectory(all_0_0_0 -> all_1_1_0)`。提交重放时，`MetadataStorageFromKeeperTransaction::moveDirectory`（`MetadataStorageFromKeeper.cpp:1038-1040`）先执行第一条 `tmp_insert -> all_0_0_0`：只要 `all_0_0_0` 此刻已存在于共享树（这恰恰是 `L645` 分支或丢会话后对端提交 `all_0_0_0` 的典型场景），`stage(to)` 立刻抛 `DIRECTORY_ALREADY_EXISTS`，逃逸到 `L730 catch (...)` 调 `undoTransaction()` 直接失败，重试形同虚设。
- **改法**：
  - 禁止用 `transaction.renameParts()`（其 `remove_new_dir_if_exists = true` 会覆盖共享目录），改为 `remove_new_dir_if_exists = false` 显式改名（先检查目录存在或捕获 `DIRECTORY_ALREADY_EXISTS` 换块号）。
  - 消除重试时 `operations_to_execute` 中残留的旧 `moveDirectory`：要么在 `#if CLICKHOUSE_CLOUD` 下给盘事务/临时分片提供仅用于最终目录重命名的可重置阶段（如提交前截断恢复 `operations_to_execute` 到写完临时分片后的长度，并在 `reset_attempt` 中复位 `part->setName(initial_part_name)` 与 `part_dir`），要么把目标路径作为本次尝试的参数传入，绝不能把历次失败尝试的 `moveDirectory` 串在一起重放。

### M2. `SharedMergeTreeSink.cpp:357-363, 400-418, 530-540`：块号锁实例校验缺 `ephemeralOwner`；`release_lock` 和旧分区散列清理未做 `CheckStat + Remove` 原子 multi（违反设计 5.3）
- `L532-539` 只记录了 `lock_stat.czxid`，未核对 `lock_stat.ephemeralOwner == zookeeper->getClientID()`（设计 5.3 明确要求核对 `ephemeralOwner` 属于本会话）。
- `L400-418` `release_lock` 拆成两步 `exists(path, &stat)` + `tryRemove(path, stat.version)`：在两步之间若旧会话失效、别的写入在同路径建了新锁（新节点 `version` 同样为 `0`），`tryRemove(path, 0)` 会误删别人的锁。ClickHouse Keeper 与 `TestKeeper` 的 `CheckRequest::stat_to_check` 已原生支持 `czxid` 和 `ephemeralOwner`（`KeeperStorageImpl.cpp:1210-1235`），应改为单笔 `tryMulti({CheckStat(path, czxid, ephemeralOwner), Remove(path, version)})`。
- `L357-363` `resolveConflicts` 删旧分区实例残留散列，同样直接调 `zookeeper->tryRemove(paths[i], stat.version)` 而非 `CheckStat(version, czxid) + Remove` 单笔 multi：若期间旧散列被清且新分区实例在同路径重建（新节点 `version` 也为 `0`），会误删新分区的有效去重散列（违反设计 5.3）。

### M3. `StorageSharedMergeTree.cpp:385-393` & `SharedMergeTreeRestartingThread.cpp:42-48`：停机顺序竞态，会话过期回调可重新激活已停用的 `restarting_thread`
- `StorageSharedMergeTree.cpp:390-391` 先调 `flushAndPrepareForShutdown()`（内部 `restarting_thread.shutdown(true)` 设 `need_stop = true` 并 `task->deactivate()`），之后才 `session_expired_callback_handler.reset()`。
- 若在 `flushAndPrepareForShutdown()` 与 `session_expired_callback_handler.reset()` 之间触发 `ZSESSIONEXPIRED`，`L361-364` 的回调会调 `restarting_thread.start(true)`；而 `SharedMergeTreeRestartingThread::start()` 未检查 `need_stop`，直接 `task->activateAndSchedule()`，把已关闭任务重新拉起，析构时形成 use-after-free。
- **改法**：照官方 `StorageReplicatedMergeTree.cpp:6150-6153`，在 `flushAndPrepareForShutdown()` 中、`restarting_thread.shutdown(true)` **之前**即执行 `session_expired_callback_handler.reset()`，并在 `SharedMergeTreeRestartingThread::start()` 入口检查 `if (need_stop) return;`。

### M4. `StorageSharedMergeTree.cpp:128-156` & `SharedMergeTreeRestartingThread.cpp:144-152`：`ATTACH` 无 Keeper 或无副本路径损坏（构造期直接异常或恢复期永久 `LOGICAL_ERROR`）
- **无 Keeper `ATTACH` 直接崩**：`L128` 以本地 `relative_data_path_`（`store/abc/<uuid>/`）占位，随后 `L155` 无条件调 `initializeDirectoriesAndFormatVersion(path_on_disk, /*attach=*/true, date_column_name)`（默认 `need_create_directories = true`）。`MergeTreeData.cpp:547-553` 会对 `s3_with_keeper` 盘调 `disk->createDirectories(store/abc/<uuid>/)` 与 `disk->readFileIfExists(...)`，直接连 Keeper 抛异常，表根本无法作为只读表完成 `ATTACH`。
- **Keeper 可达但副本不在 Keeper，恢复期必永久 `LOGICAL_ERROR`**：构造期 `L145` 吞掉异常后，仍执行 `L155` 在共享盘建出垃圾目录 `store/abc/<uuid>/` 和 `format_version.txt`；此后无论何时恢复（或无 Keeper 附着后恢复），`SharedMergeTreeRestartingThread.cpp:148` 检查 `if (path_on_disk != storage.getRelativeDataPath()) throw LOGICAL_ERROR`。因为 `path_on_disk` 是 `shared_merge_tree/<随机UUID>/` 而 `relative_data_path` 是 `store/abc/<uuid>/`，两者**永远不可能相等**，重启线程每次重试都抛 `LOGICAL_ERROR`，表永久无法恢复。
- **改法**：当 `!has_metadata_in_zookeeper` 时，构造期不访问共享盘建目录（跳过 `initializeDirectoriesAndFormatVersion` 或延后）；等 `SharedMergeTreeRestartingThread::tryStartup()` 首次从 Keeper 读到真实 `path_on_disk` 后，调用 `initializeDirectoriesAndFormatVersion(path_on_disk, /*attach=*/true, date_column_name)` 并设置 `has_metadata_in_zookeeper = true`。

### M5. `SharedMergeTreeSink.cpp:637`（及 `StorageSharedMergeTree.cpp:318`）：未守卫 `isUserError && !responses.empty()` 即调 `zkutil::getFailedOpIndex`（违反设计 4.2 / 15.2）
- `ZooKeeper.cpp:2009-2023` 在 `responses.empty()` 或 `!Coordination::isUserError(code)` 时抛 `LOGICAL_ERROR`。
- `L629` 只拦截了 `isHardwareError(outcome.code)`。遇到 `ZBADARGUMENTS`（单笔 multi 超 Keeper 请求上限等）、`ZMARSHALLINGERROR`、`ZAPIERROR`、`ZRUNTIMEINCONSISTENCY` 等非硬件且非用户错误时，`outcome.responses` 为空，`L637` 会抛 `LOGICAL_ERROR`。
- **改法**：`L637` 前补 `if (!Coordination::isUserError(outcome.code) || outcome.responses.empty())`，直接记录并返回/抛出对应 `KeeperException`（并在 `ZBADARGUMENTS` / 包过大场景下给出可读诊断，呼应设计 15.2 第 2 条）。`StorageSharedMergeTree.cpp:318` 同样补 `!responses.empty()` 守卫。

### M6. `SharedMergeTreeSink.cpp:341-353`：故障点 `smt_dedup_conflict_part_name_missing` 实际失效
- `L342` 触发后把 `simulate_missing_node` 置为 `true`，但 `L344` 进入 `if` 后立刻又在 `L348` 调 `zookeeper->tryGet(paths[i], part_name, &stat)`；由于节点实际上存在，`tryGet` 成功读出 `part_name`，故障点形同虚设。
- **改法**：对照官方 `ReplicatedMergeTreeSink.cpp:775-780` 与 `04327_replicated_dedup_conflict_part_name_missing.sql`，当 `simulate_missing_node == true` 时直接 `result.push_back(hash); continue;`（不二次 `tryGet`）；仅在真实 `error == ZNONODE` 时按设计 5.3 再读一次确认。

### M7. `StorageSharedMergeTree.cpp:98-112`：未拒绝 Ordinary 数据库（遗漏设计 5.1 第 7 条）
- 设计 5.1 第 7 条依据官方测试 `01320_create_sync_race_condition_zookeeper.sh`（`# no-shared-merge-tree: database ordinary not supported for shared merge tree`）明确要求不支持 Ordinary 库。当前构造函数未校验 `table_id_.hasUUID()`，应补上拒绝检查。

### M8. `StorageSharedMergeTree.cpp:324-350, 470-485`：`DROP TABLE` 两处缺陷（与并发 `CREATE` 竞态误删新表 + 无 Keeper 附着后 `DROP` 泄漏副本）
1. **并发 `CREATE` 竞态（`L342-349`）**：见待定点 #3 详述。当前先 `tryGetChildren(replicas)` 判空，再 `tryRemoveRecursive(zookeeper_path)` 并 `dropAllData()`；若两步之间其他节点并发 `CREATE TABLE` 登记新副本或重建表，`tryRemoveRecursive` 会把新建的副本/表直接删掉。应照 RMT（`StorageReplicatedMergeTree.cpp:1706-1780`）使用 `dropped` 节点 + 临时删表锁（在单笔 multi 里 `Check replicas 为空 + Create dropped` 或删除 `replicas` 节点）把“最后副本删整表”与并发 `CREATE` 互斥开。
2. **无 Keeper 附着后 `DROP` 跳过 Keeper 清理（`L473`）**：`has_metadata_in_zookeeper` 当前为 `bool`（初始 `false`）。若表在 Keeper 断连时完成 `ATTACH`（因此 `has_metadata_in_zookeeper == false`），随后 Keeper 恢复、用户执行 `DROP TABLE`，`L473` 直接跳过 `dropReplica()`，在 Keeper 中永久遗留副本节点并阻止最后一个副本删共享数据。应照官方 `StorageReplicatedMergeTree.cpp:1504` 改为 `std::optional<bool>`：`nullopt`（未知）视作“可能有元数据”，`drop()` 时连 Keeper 尝试删副本；仅确认无元数据时才跳过。

---

## 二、建议

### S1. `SharedMergeTreeSink.cpp:439, 707`：会话过期后 `resolve_unknown_outcome` 与 `attempt` 的会话来源不同步
- `resolve_unknown_outcome()` 用 `storage.getContext()->getZooKeeper()`（新主会话），但 `L707` 用 `storage.getZooKeeper()`（依赖 `RestartingThread` 异步刷新）。会话刚过期时，`resolve_unknown_outcome()` 用新会话判定未提交，随即 `attempt()` 若仍拿到旧 session 或看到 `is_readonly == true`，会立刻 `setUserError(TABLE_IS_READ_ONLY)` 白耗重试次数（直到 `RestartingThread` 完成激活）。建议记录日志或对齐 RMT 重试退避节奏，避免极短会话闪断白白失败。

### S2. `StorageSharedMergeTree.cpp:588`：未开缓存时 `loadSharedPart` 无条件调 `updateCache` 放大 Keeper 读请求
- `MetadataStorageFromKeeper::updateCache`（`MetadataStorageFromKeeper.cpp:556-590`）当前无论缓存是否开启都会递归对 Keeper 发 `tryGet` / `tryGetChildren`。在缓存未启用时，每个分片加载都会白发一整轮多余的 Keeper 读请求。建议在 `MetadataStorageFromKeeper::updateCache` 入口或调用前按缓存启用状态短路。

### S3. `SharedMergeTreeSink.cpp:265-272, 711-722`：结果未知确证已提交后的 `part` 引用与日志/预热
- `L711-722` 确证已提交后回滚了本地 `part` 并调用 `storage.loadSharedPartFromKeeper(part->name)` 加载新 `DataPart` 对象，但 `L268` `prewarmCaches()` 与 `L314` `PartLog` 仍引用旧 `partition.temp_part->part`（对 `Packed` 分片此时 `reader` 未构造）。目前 `prewarmCaches` 仅释放写入流中缓存的 marks 尚无问题，但建议让 `loadSharedPartFromKeeper` 返回加载后的 `DataPartPtr` 或在注释中标明，以免后续步骤误用旧 `part` 读盘。

### S4. `StorageSharedMergeTree.cpp:493-529`：`getStatus` 的 `columns_version` 与 `active_replicas`
- `L503` 将 `res.columns_version` 写死 `-1`，实际上 `getInMemoryMetadataPtr(getContext(), false)->getMetadataVersion()` 已可得；`L521` 累加 `res.active_replicas` 前建议显式置 `0`。

### S5. 官方文件改动与整体结构评估（无问题）
- 3 处官方文件改动（`src/CMakeLists.txt` +3、`registerStorageMergeTree.cpp` +43、`StorageSystemReplicas.cpp` +5）均严格放在 `#if CLICKHOUSE_CLOUD` 下，改动量最小、均有明确官方依据（8 个 `Shared*MergeTree` 变体、复用 RMT 参数与设置、`system.replicas` 挂接点）。
- 整体模块划分（`StorageSharedMergeTree` / `RestartingThread` / `Sink` / `PartsUpdater`）贴合官方目录树与设计稿，未发现 SRMT 残留或重复概念。
- **关于报告第七节“Keeper 不可用时盘层写/读一直等”的观察**：确实存在。`MetadataStorageFromKeeper` 在 Keeper 不可用时没有对单次非提交读/建目录加短超时（沿用主会话重连），对 SMT 的 `write()` 因先检 `is_readonly`（见下）能快速拒掉；但对“写入中途 Keeper 断连正在上传临时分片”以及“普通 MergeTree 建在 `s3_with_keeper` 盘上”仍会卡住直到客户端超时——这是第 1 步盘层 `getZooKeeper()` / `tryGet` 重试策略的已知特性，建议后续给盘层普通读/建目录接入 query cancellation 检查（`ProcessListElement::checkTimeLimit` 或不无限重试），保证 `KILL QUERY` 能及时打断。

---

## 三、第六节 10 条待定点与两项专项评估意见

对官方资料（`docs/official-sources/web/*`、`local/*`）与 `ClickHouse-official` 源码及 `tests/` 做了全面检索，逐条结论如下：

| # | 待定点 | 官方痕迹检索结果 | 结论 / 推荐 |
|---|---|---|---|
| **1** | **`path_on_disk` 的值** | `web/60-github-keeper-layout-and-metadata.md:199-200`（#64874）实证 Keeper 中确实存在 `/clickhouse/tables/<uuid>/default/path_on_disk` 节点，但日志未打印节点值；开源 `src/` 与 `tests/` 中均无 `path_on_disk` 取值痕迹。同时**实证** `DatabaseCatalog::dropTableFinally`（`DatabaseCatalog.cpp:1747-1756`）会遍历所有可写盘并对 `getStoreDirPath(table.table_id.uuid)`（即 `store/<前3位>/<uuid>/`）调用 `disk->removeRecursive(data_path)`！ | **同意当前取值 `shared_merge_tree/<随机UUID>/`**。理由非常扎实：1) 规避 `DatabaseCatalog::dropTableFinally` 在单副本 `DROP TABLE` 时无条件删 `store/<前3位>/<uuid>/` 误伤共享数据（无需侵入改开源 `DatabaseCatalog.cpp`）；2) 比用 `table_id.uuid` 更安全——同一表若以相同 UUID 重建（如 `04327_create_or_replace_shared_uuid_drop_race.sh` 或 `DROP` 后同 UUID 重建），随机 UUID 让新旧实例目录天然隔离。唯一要求：必须同步修掉 **M4**（无 Keeper `ATTACH` 时的占位与恢复）。 |
| **2** | **第 2 步最简 `PartsUpdater`** | 第 3 步有大量官方设置与痕迹（`shared_merge_tree_virtual_parts_discovery_batch`、leader、缓存等），当前为第 2 步占位。 | **可接受（临时占位）**。注意第 3 步替换时按 `keeper_multiread_batch_size` 分批，避免大表一次 multi-read 超限。 |
| **3** | **`DROP TABLE` 两步非原子** | `web/02-blog-no-more-disks-stateless-compute.md:318` 仅说明“最后删掉表的副本负责删共享数据”；`web/60` 与 `tests/` 无 SMT `DROP TABLE` Keeper 协议细节。但开源 `StorageReplicatedMergeTree.cpp:1706-1780` 有成熟的 `dropped` 节点 + 临时锁协调实现。 | **不能留两步非原子（列为 M8）**。两台同时 `DROP` 与 `CREATE` 同路径时，当前实现会误删新表节点和共享数据。推荐直接复用 RMT 模式：在单笔 multi 里 `Check(replicas 子节点数为 0)`（或 `Remove(replicas)`）+ `Create(dropped)` + `Create(dropped/lock, Ephemeral)`，且 `CREATE` 侧遇 `dropped` 等待/重试，锁住后再递归删表与 `dropAllData()`，最后单笔删 `dropped/lock`、`dropped`、表根。 |
| **4** | **`metadata` 版本冲突先报 `INCOMPATIBLE_COLUMNS`** | 官方痕迹见设计 5.7（结构变化应重做分片，属第 8 步 `ALTER`）。 | **第 2 步可接受**，待第 8 步替换。 |
| **5** | **`ATTACH` 时副本不在 Keeper** | 照 RMT 逻辑（`StorageReplicatedMergeTree`），表进入只读不自动重登记；`web/60` 无 SMT 自动重建副本痕迹。 | **同意**，但需与 **M4** 一并修复（不得在共享盘建 `store/abc/<uuid>/`）。 |
| **6** | **`ATTACH` 时 Keeper 不可用** | 无 SMT 专属痕迹，参照 RMT（允许只读挂载，Keeper 恢复后自动激活）。 | **当前实现有 bug（列为 M4）**。思路（先只读挂载，恢复后再读 `path_on_disk` 初始化目录）是对的，但不能在构造期用本地路径去调 `initializeDirectoriesAndFormatVersion`，也不能在恢复期要求 `path_on_disk == relative_data_path`。 |
| **7** | **分片记录格式** | 检索全部 `docs/official-sources/` 与 `src/`：开源里只有 `mutation_*.txt` 有 `format version: 1`（`web/62:379`），无 SMT `parts/<p>/<part>` 节点内容格式痕迹（只知有 `shared_merge_tree_enable_keeper_parts_extra_data` 控制额外元数据）。 | **同意当前自描述文本格式**（`format version: 1\nmetadata_version: N\n`），可扩展性强，后续加字段向后兼容。 |
| **8** | **记忆桶名（60s 对齐本机 Unix 秒）** | 仅见设置 `shared_merge_tree_memo_ids_remove_timeout_seconds = 1800`（`web/30:232`），无桶命名格式痕迹。 | **基本同意，但注意跨节点时钟偏差**：`choose_memo_bucket()`（`L464-474`）用本机 `time(nullptr)` 取 60s 桶，若某节点时钟慢于清理器超过 1800s，其选出的桶可能已被关闭并报 `UNEXPECTED_ZOOKEEPER_ERROR`。60s 桶 + 1800s 保留窗口对正常 NTP 集群余量很大，已足够简洁；也可在第 5 步写桶清理器时按节点 `ctime`（Keeper 时间）而非仅按桶名判断过期，从而彻底免疫客户端时钟偏差。 |
| **9** | **故障点位置与睡 5 秒** | 检索 `src/`、`tests/`、`docs/official-sources/`：4 个名字均来自 `src/Common/FailPoint.cpp:42,64,67,69`，开源测试中没有任何引用（`04327` 用的是 `rmt_dedup_conflict_part_name_missing`）。 | **位置基本合理，两处小修**：1) `smt_dedup_conflict_part_name_missing` 当前失效，需按 **M6** 修复；2) `smt_add_part_sleep_after_add_before_commit` 和 `smt_sleep_after_hardware_in_insert` 睡 5 秒无问题（与 RMT 常见测试等待一致）。 |
| **10** | **写入不做跨块 `delayed_parts` 流水线** | 开源 RMT 有 `delayed_parts` 优化，SMT 无强制要求跨块异步流水线的痕迹。 | **同意第 2 步不做**，保持单块写完即提交最简洁，语义等价。 |

### 专项评估：只读时 `write()` 一开始就拒（`StorageSharedMergeTree.cpp:463-464`）
- **官方痕迹**：
  - `docs/official-sources/web/26-docs-troubleshooting-readonly.md`：只读副本“will reject writes”。
  - `StorageReplicatedMergeTree.cpp:6479-6486`：RMT 在 `write()` 里仅在 `is_readonly && !has_metadata_in_zookeeper` 时立即拒（注释直言：**防止先向 S3 发出无意义的 PUT 上传再在提交期失败**！）；若是短暂 ZK 断连（`has_metadata_in_zookeeper == true`），RMT 进入 `ReplicatedMergeTreeSink` 后在提交阶段按 `insert_keeper_max_retries` 重试等待（见 `ReplicatedMergeTreeSink.cpp:900-912`、`04063_table_readonly_on_cluster.sql:4`）。
  - 检索未发现 SMT 在 `write()` 处必须“等重连”的官方测试或文档痕迹。
- **结论**：**同意当前在 `write()` 入口即拒 `is_readonly`**。在 SMT 下，S3 对象上传和共享盘写临时目录本身就会打远程存储与 Keeper（按报告第七节，Keeper 断连时写临时目录甚至会阻塞到客户端超时），在 `write()` 入口直接抛 `TABLE_IS_READ_ONLY` 与 RMT 注释里“避免向 S3 发无效 PUT”的工程动机完全一致，且 `TABLE_IS_READ_ONLY` 本身就是客户端/Distributed 可识别的重试错误码。只需注意：当表在 `write()` 通过后、写入中途才变只读时，`SharedMergeTreeSink.cpp:487-495` 已保留了 `retries_ctl.setUserError(TABLE_IS_READ_ONLY)` 的重试退避兜底，两段配合合理。
