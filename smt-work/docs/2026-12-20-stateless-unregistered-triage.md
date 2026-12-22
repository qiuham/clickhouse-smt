# stateless 最终复跑：没登记的 23 个测试逐个查根因（2026-12-20）

## 一、结论

1. 查了报告第十二节“还没登记的”23 个测试（01646 已查清，没再查；03662 不在这次范围）。
2. 分类结果：A（我们的错）9 个，B（改写局限）12 个，C（官方也一样）1 个，D（偶发）1 个。
3. A 类里有 4 处是“照 RMT 少做了一步”，改法都是照官方代码补一两行：
   - 01148：改名时不查改名限制。
   - 03234：删表后不删空的上级节点。
   - 03254_attach_part_order：ATTACH PARTITION 不排序。
   - 预热 3 个测试：合并后、表启动后不预热缓存，过时分片的缓存也不清。
4. 02515 已在 `2026-12-20-full-project-fix-plan.md` 的 F3a 里，这次只是确认。
5. 03305 和 01593 标“推断”。这两个是变更状态的设计问题，改之前要先定做法。

做法：读测试和参考结果、读 `fails/<测试>.txt`。04413 查了服务器日志。03100_lwu 把 `system.zookeeper_log` 的分片复制到 `/tmp/smt/triage-zk/`（smt 工作区，约 2 GB），用 clickhouse-local 统计。没有改代码、没有编译、没有重启服务、没有跑测试。

## 二、总表

代码路径都相对 `ClickHouse-official/`（分支 smt-official，HEAD 66c851b3b）。S 表示 `src/Storages/StorageSharedMergeTree.cpp`，R 表示 `src/Storages/StorageReplicatedMergeTree.cpp`。

| 测试 | 类别 | 根因一句话 | 证据 文件:行号 | 建议改法 |
|---|---|---|---|---|
| 03100_lwu_13_block_number、_14_parallel、_15_future_reads、_16_future_reads、_28_mutation_wait_lwu | B | 测试的等待函数全表扫 `system.zookeeper_log`。全量改写后，这张表在 05:41 已有 2860 万行，超过测试用户的读行上限 2000 万行。块号路径和故障点 SMT 都对得上 | `tests/queries/0_stateless/parts.lib:49-52`；`tests/config/users.d/limits.yaml:4`；测试按 SMT 换故障点名 `03100_lwu_13_block_number.sh:17-21`；SMT 块号路径 `SharedMergeTreeLightweightUpdate.cpp:73-84` | 登记为改写局限。另见第四节附注（推断可省 25% 的 Keeper 请求） |
| 01148_zookeeper_path_macros_unfolding | **A** | SMT 改名不查改名限制。Keeper 路径里展开过 `{database}`/`{table}` 的表，RMT 拒绝改名（NOT_IMPLEMENTED），SMT 直接改名成功 | S:1452-1456；R:7585-7619；`TableZnodeInfo.cpp:220-226` | 见 3.1 |
| 01509_parallel_quorum_and_merge_long | B | 期望副本 2 拉取合并后的分片，part_log 里有 `DownloadPart`。SMT 的分片在共享盘上，副本之间不拉取，所以没有这一行 | 参考结果第 2 行；同组 01509_check_parallel_quorum_inserts_long.sh:2-4 带 `no-shared-merge-tree`（“Quorum inserts unsupported for smt”） | 登记 |
| 02015_async_inserts_2 | B | 参考结果的分片名是 `all_1_1_0`（普通 MergeTree 从 1 开始），SMT 是 `all_0_0_0` | fails 差异只这一行 | 已登记类“分片名从 0 开始” |
| 02515_cleanup_async_insert_block_ids | **A** | `deduplication_hashes/` 不按 `replicated_deduplication_window` 淘汰。插 100 次后还剩 100 个，期望 10 个 | `SharedMergeTreeSink.cpp:142`（窗口值只当开关用）；`ReduceBlockingPartsTask.cpp:308-350`（只在删分区范围时删）；R 侧 `ReplicatedMergeTreeCleanupThread.cpp:66-77` | 已在修复计划 F3a，见 3.2 |
| 02888_replicated_merge_tree_creation | C | `create_replicated_merge_tree_fault_injection_probability` 只对 `StorageReplicatedMergeTree` 生效，SMT 建表不注入故障，四次都输出 0 | `src/Interpreters/InterpreterCreateQuery.cpp:3053-3065`（官方公开代码，没改过）；测试带 `zookeeper` 标签，官方 `--cloud` 跑法跳过（`tests/clickhouse-test:2878-2879`） | 登记为官方行为 |
| 02908_many_requests_to_system_replicas | B | `SELECT sum(is_leader)` 期望 150，SMT 是 0。SMT 没有 RMT 那种复制 leader，`is_leader` 固定填 false | S:1463；之前的外审意见“不要把后台协调者当复制 leader”（`docs/review-openai-official-deviation-1.md:111`） | 登记。官方 SMT 填什么没核实（推断） |
| 03234_replicated_table_parent_znode_cleanup | **A** | SMT 删表后不删 `/clickhouse/tables/<uuid>` 这一级空节点。RMT 删表成功后会删 | S:822-881（879 行后缺一步）；R:1790-1799；`TableZnodeInfo.cpp:259-276` | 见 3.3 |
| 03254_attach_part_order | **A** | ATTACH PARTITION 按目录列出的顺序挂分片，不按分片信息排序。ReplacingMergeTree 的 FINAL 结果因此取错行（106 对 115） | `SharedMergeTreePartitionCommands.cpp:1192-1221`；官方 `MergeTreeData.cpp:10170-10216` | 见 3.4 |
| 03254_prewarm_mark_cache_columns | **A** | 表启动（ATTACH TABLE）后不预热 mark 缓存。第二次查询读了 8 个 mark，期望 4 个 | R:594、`StorageMergeTree.cpp:240`；SMT 首次加载 `SharedMergeTreeRestartingThread.cpp:243-245` 后没有预热 | 见 3.5 |
| 03272_prewarm_mark_cache_add_column | **A** | 同上：ATTACH 后不预热，读了 6 个 mark，期望 0 个 | 同上 | 见 3.5 |
| 03277_prewarm_cache_2 | **A** | 两处：(1) 合并提交后不把合并时留在内存的 mark 和主键放进缓存；(2) 过时分片的缓存不清，TRUNCATE 后 MarkCacheFiles 还是 2 | (1) `SharedMergeTreeMergeMutateTask.cpp:288-293` 对照 `MergeFromLogEntryTask.cpp:408-409,497-508`；(2) S:1918-1923 对照 `MergeTreeCleanupThread.cpp:57`、`ReplicatedMergeTreeCleanupThread.cpp:97` | 见 3.5 |
| 03305_rename_mutations_counter_replicated | **A（推断）** | 已完成的 ALTER 变更仍算进 `active_on_fly_metadata_mutations`，计数一直是 1。RMT 在变更完成时就减掉 | `SharedMergeTreeMutations.cpp:192-200`；R 侧 `ReplicatedMergeTreeQueue.cpp:2568,2632` | 见 3.6 |
| 01593_concurrent_alter_mutations_kill_many_replicas_long | **A（推断）** | 被 KILL 的变更永远是 `is_done=0`，`wait_for_all_mutations` 等 180 秒超时。RMT 删掉被杀的变更；官方 Cloud 的说明是“被杀的变更可能长时间 is_done=0，前提是被别的变更挡着”，说明正常情况下会变成完成 | `SharedMergeTreeMutations.cpp:312`；`SharedMergeTreeMutations.cpp:810-843`；R 侧 `ReplicatedMergeTreeQueue.cpp:1297-1337`；`src/Storages/System/StorageSystemMutations.cpp:107-111` | 见 3.7 |
| 03920_restart_replica_digest_mismatch | B | 故障点在 RESTART REPLICA 的“拆下再建表”路径里。SMT 按设计 5.11.8 原地重启，不走这条路径，故障点不触发，没有 TIMEOUT_EXCEEDED | `src/Interpreters/InterpreterSystemQuery.cpp:1477-1484`（我们加的分支）、`:1560-1564`（故障点） | 登记为设计偏离。官方 SMT 走哪条路径没核实（推断）；测试带 `zookeeper` 标签，官方 `--cloud` 跳过 |
| 04218_restore_replicated_attach_uses_restore_keeper_retries | B | 故障点 `replicated_merge_tree_restore_attach_retry` 只在 `ReplicatedMergeTreeSink::commitPart` 里，SMT 的 RESTORE 走 `attachSharedPart`，碰不到 | `src/Storages/MergeTree/ReplicatedMergeTreeSink.cpp:892`；S:2920-2943 | 登记。附带：S:2920 不用传进来的 `zookeeper_retries_info`，RESTORE 的 Keeper 重试设置对 SMT 无效（小偏离，可另议） |
| 04413_merge_sorting_queue_strategy_equal_keys | D | 两张表比较 `_block_number`。batch 表第一次和第三次插入各碰上一次 1% 的插入 Keeper 故障注入，重试后块号跳了一个（合并成 `all_1_3_1`，另一张是 `all_0_2_1`） | 服务器日志 04:05:04.70、04:05:07.18 两条 “ZooKeeperWithFaultInjection call FAILED” | 登记为偶发。改写成 SMT 后才有 Keeper，原测试没有这个风险。上次复跑这个测试通过 |
| 04631_clone_stale_tmp_dir_reclaim | B | 故障点在官方本地克隆路径里，会留下 `tmp_replace_from_` 目录。SMT 的 REPLACE/MOVE PARTITION 在共享盘上一次事务硬链接，没有这种临时目录 | `SharedMergeTreePartitionCommands.cpp:1329`、`:1440`（hardlinkPart） | 登记 |
| 05496_dynamic_disk_wrapper_of_server_credentials_disk | B | 测试的表放在 local/encrypted 动态盘上，SMT 只支持 `s3_with_keeper`，报 NOT_IMPLEMENTED，后面的 `t_policy` 没建出来 | fails 输出前几行全是 NOT_IMPLEMENTED | 已登记类“非 s3_with_keeper 的盘”（设计 5.1） |

## 三、A 类展开

### 3.1 01148：改名不查改名限制

- **现象**：表 `rmt` 的路径是 `'{default_path_test}test_01148'`。这个宏展开后带 `{database}`。RMT 对 `RENAME TABLE rmt TO rmt2` 报 NOT_IMPLEMENTED，SMT 改名成功，后面 `DETACH TABLE rmt` 找不到表。
- **根因**：`StorageSharedMergeTree::rename`（S:1452-1456）只做 `renameInMemory`。它不看 `zookeeper_info.renaming_restrictions`。RMT 在 `rename` 开头调 `checkTableCanBeRenamed`（R:7585-7619、7625）。
- **后果**：元数据里留的是没展开的宏。改名后再 ATTACH 或重启，`{table}` 展开成新名字，表会指到另一个 Keeper 路径，数据看不到。
- **改法**：照 R:7585-7619，在 S:1452 开头加同样的检查。`zookeeper_info` 在 SMT 里已经有（S:207）。可以把 RMT 那个函数挪成 `TableZnodeInfo` 的成员，两边共用，免得写两份。

### 3.2 02515：去重哈希不按窗口淘汰

- **现象**：100 次异步插入后，`deduplication_hashes/` 下还有 100 个节点。表设置是 `replicated_deduplication_window=10`，期望 10 个。
- **根因**：SMT 只在删分区范围时删哈希（`ReduceBlockingPartsTask.cpp:308-350`）。没有 RMT 清理线程里那一步 `clearOldBlocks`（`ReplicatedMergeTreeCleanupThread.cpp:66-77`）。
- **改法**：照修复计划 F3a。由分片更新 leader 按 `cleanup_delay_period` 调官方的 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`。这次只是确认测试失败就是 F3a 这个原因。

### 3.3 03234：删表后不删空的上级节点

- **现象**：Replicated 库里建表，默认路径是 `/clickhouse/tables/{uuid}/{shard}`。删表后 `/clickhouse/tables/<uuid>` 还在。
- **根因**：RMT 删表节点成功后调 `zookeeper_info2.dropAncestorZnodesIfNeeded(zookeeper)`（R:1790-1799）。SMT 的 `removeTableNodesFromZooKeeper`（S:822-881）在 879 行“was successfully removed”之后没有这一步。`path_prefix_for_drop` 已经由 `TableZnodeInfo::resolve` 算好（`TableZnodeInfo.cpp:230-254`）。
- **改法**：在 S:879 之后照 R:1792-1799 加 `try { zookeeper_info.dropAncestorZnodesIfNeeded(zookeeper); } catch (...) { LOG_WARNING(...); }`。

### 3.4 03254_attach_part_order：ATTACH PARTITION 不排序

- **现象**：16 次插入同一个键，DETACH 再 ATTACH 整个分区后，`FINAL` 取到 106，期望 115（最后一次插入的值）。
- **根因**：`attachPartition`（`SharedMergeTreePartitionCommands.cpp:1192-1221`）按 `listDirectory` 的顺序逐个挂分片，每个分片拿一个新块号。顺序乱了，新旧关系就反了。官方 `MergeTreeData::tryLoadPartsToAttach`（`MergeTreeData.cpp:10170-10216`）做两件事：
  1. 用 `ActiveDataPartSet` 去掉被别的 detached 分片覆盖的分片。
  2. 按分片信息（`MergeTreePartInfo`）排序。
- **改法**：照官方，在 1209 行的循环之前，用 `ActiveDataPartSet` 过滤 `names`，再按 `MergeTreePartInfo` 排序。注意：被覆盖的分片，官方会改名成 `inactive_` 前缀。SMT 要不要也改名，改之前要定。

### 3.5 预热缓存三处缺口（03254_prewarm_mark_cache_columns、03272、03277）

这三个测试都没有 `no-shared-merge-tree` 和 `zookeeper` 标签。推断官方 SMT 跑这三个测试并通过（官方私有跳过名单看不到）。同类的 `03254_prewarm_mark_cache_rmt` 测两副本之间拉取后的预热，官方给它加了 `no-shared-merge-tree`。所以“别的副本写的分片要不要预热”不在这次改法里。

1. **表启动后不预热**（03254_prewarm_mark_cache_columns、03272）
   - 根因：RMT 和 MergeTree 加载分片后调 `prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0))`（R:594、`StorageMergeTree.cpp:240`）。SMT 的分片由 `SharedMergeTreeRestartingThread.cpp:243` 第一次 `updateFromKeeper` 载入，之后没有预热。
   - 改法：在 `SharedMergeTreeRestartingThread.cpp:243-245` 第一次完整载入后（`parts_loaded_once` 从 false 变 true 时）调同一句 `prewarmCaches`。
2. **合并后不放缓存**（03277：OPTIMIZE 之后期望 MarkCacheFiles 3、PrimaryIndexCacheFiles 1，实际 2、0）
   - 根因：`SharedMergeTreeMergeMutateTask::commit`（`SharedMergeTreeMergeMutateTask.cpp:288-293`）只设了 `is_prewarmed = true`。它没有取出合并时留在内存的 mark，也没有放进缓存。RMT 的 `MergeFromLogEntryTask.cpp:408-409` 先取 `releaseCachedMarks()`、`releaseCachedIndexMarks()`，提交成功后在 497-508 行调 `addMarksToCache` 和 `moveIndexToCache`。
   - 改法：照 RMT，在 `merge_task.reset()` 之前取出这两组 mark。提交成功后按 `getCachesToPrewarm(part->getBytesUncompressedOnDisk())` 放进缓存。变更路径照 `MutateFromLogEntryTask` 同样处理。
3. **过时分片的缓存不清**（03277：TRUNCATE 后期望 MarkCacheFiles 0，实际 2）
   - 根因：MergeTree 和 RMT 的清理线程每轮调 `unloadPrimaryKeysAndClearCachesOfOutdatedParts()`（`MergeTreeCleanupThread.cpp:57`、`ReplicatedMergeTreeCleanupThread.cpp:97`）。SMT 的 `forgetOldOutdatedParts`（S:1918-1923，由 `SharedMergeTreePartsUpdater.cpp:793` 调）只在 `old_parts_lifetime` 到期后才删分片对象。在那之前，缓存一直占着。
   - 改法：在 S:1921 前加一句 `unloadPrimaryKeysAndClearCachesOfOutdatedParts();`（`MergeTreeData` 的公有函数，直接复用）。

### 3.6 03305_rename_mutations_counter_replicated：完成的 ALTER 变更一直算在计数里（推断）

- **现象**：RENAME COLUMN 变更完成，`system.mutations` 里已没有未完成的变更，但 `active_on_fly_metadata_mutations` 等了 25 秒还是 1。
- **根因**：`SharedMergeTreeMutations::rebuildLocked`（`SharedMergeTreeMutations.cpp:192-200`）对 ALTER 变更用 `!status->is_done || entry.isAlterMutation()`，所以完成的 ALTER 也计数。这个计数一直留到变更记录被截断（`finished_mutations_to_keep`，默认 100 条）。RMT 在变更完成时就减计数（`ReplicatedMergeTreeQueue.cpp:2568,2632`），MergeTree 也一样（`StorageMergeTree.cpp:718,1016`）。
- **为什么标推断**：这样写可能是有意的。SMT 的“完成”按 Keeper 里的全局状态判断，本副本内存里可能还留着没变更过的旧分片，读这些分片时还要现场改名。代码注释只写了“可能还会改变分片或读法的变更”，没写更多理由。
- **改法（需要先定）**：
  - 推荐：完成的 ALTER 只在本副本工作集里还有数据版本低于它的分片时才计数。这样和 RMT 一样，计数按本副本自己的分片判断。
  - 备选：照 RMT 一完成就减。代价是：如果本副本的分片视图落后，读旧分片时可能不做现场改名。

### 3.7 01593：被杀的变更永远不完成（推断）

- **现象**：测试结束时 `KILL MUTATION` 杀掉 0000000000（MODIFY COLUMN），5 个副本上它都是 `parts_to_do=0, is_done=0, is_killed=1`。`wait_for_all_mutations` 等了 180 秒，打出 “Timed out while waiting for mutation to execute!”。
- **根因**：`SharedMergeTreeMutations::kill`（`SharedMergeTreeMutations.cpp:810-843`）只把记录标成 `is_killed`，不删记录。`updateImpl` 判断完成时跳过被杀的记录（`SharedMergeTreeMutations.cpp:312`：`!status->entry->is_killed && checkDone(...)`），所以它永远不会变成 `is_done=1`。RMT 杀变更时直接删 Keeper 节点，`system.mutations` 里就没有这一行了（`ReplicatedMergeTreeQueue.cpp:1297-1337`）。
- **官方依据**：`is_killed` 这一列的说明是“只在 ClickHouse Cloud 有；is_killed=1 时 is_done 可能长时间为 0，原因是有别的长变更挡着它，这是正常的”（`StorageSystemMutations.cpp:107-111`）。推断：官方 SMT 里被杀的变更在没有东西挡着时会变成 `is_done=1`。
- **改法（需要先定）**：在 `updateImpl` 里，被杀的记录前面没有未完成的变更、本副本也没有它正在跑的分片变更时，标成 `is_done=1`，`finish_time` 用当前时间。`truncate`（`SharedMergeTreeMutations.cpp:860-863`）已经把“完成或被杀”当作可截断，不用改。

## 四、附注

1. **03100_lwu 的 Keeper 请求组成**（推断，不是失败原因）：到 05:41:20 为止，`system.zookeeper_log` 有 2859 万行，也就是约 1430 万个请求加同样多的响应。其中 `/_blob_manager/dead` 的 Exists 有 360 万个，占请求的 25%。几乎全部带查询 ID，来自每次插入前 `MergeTreeData.cpp:7765-7776` 调 `getDeadBlobsQueueEstimate`（`KeeperBlobManager.cpp:542-548` 每次读一次 Keeper）。即使去掉这部分，行数还有约 2140 万，仍超过 2000 万。所以 03100_lwu 按 B 登记。如果以后要减 Keeper 负载，可以给这个估计值加几秒的缓存（官方闭源实现怎么做没核实）。
2. **两个没核实的官方行为**：02908 的 `is_leader`、03920 的原地重启。两处都按我们的设计走，测试都带 `zookeeper` 标签（官方 `--cloud` 跑法会跳过）。
3. **留在 smt 工作区的临时数据**：`/tmp/smt/triage-zk/`（zookeeper_log 分片副本，约 2 GB）。用完可以删。
