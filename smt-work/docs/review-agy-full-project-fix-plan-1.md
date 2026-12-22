# 全项目审查修复计划评审（第 1 轮）

- 评审对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 及三份核实文档 `verify-agy-full-1-M1-M6.md`、`verify-agy-full-1-M7-M11.md`、`verify-agy-full-1-M12-M17.md`。
- 核实方式：只读对照 `ClickHouse-official`（`HEAD 66c851b3b`）源码与测试脚本。
- **总体结论：不放行（3 处阻塞项 B1–B3 必须在编码前修订计划；另附 3 处小修正与对全部“不成立/只登记”条目的逐条表态，其中 M17.1 补丁半条给反证建议升回本次一起改）。**

---

## 一、计划本身必须改的阻塞项（B1–B3）

### B1（对应 F1）：对池槽位直接调 `ZooKeeper::configChanged` 会导致每次无关配置重载都拆毁全部池会话
- **位置**：`src/Interpreters/Context.cpp:6299, 6626-6645`；对照 `src/Common/ZooKeeper/ZooKeeper.cpp:381-401`、`src/Common/ZooKeeper/ZooKeeperArgs.h:36, 45`。
- **方面**：1（逻辑漏洞）+ 2（官方接口契约）
- **依据**：`verify-agy-full-1-M1-M6.md:48` 的改法是“对每个非空槽位调 `configChanged(*config, config_name)`”。但官方 `ZooKeeper::configChanged` 使用 `ZooKeeperArgs::operator==`（`= default`），**包含 `sessions_path` 成员比较**（仅排除了 `enforce_component_tracking`、`send_receive_os_threads_nice_value`、`last_zxid_seen`）。而 `getPooledZooKeeper` 在 `Context.cpp:6299` 给池槽位改写了 `args.sessions_path = args.sessions_path / ("pool_" + slot_index)`，它与从 XML 解析出的 `new_args.sessions_path`（`/clickhouse/sessions`）**永远不等**！直接调 `configChanged` 会让**每一次无关的 `SYSTEM RELOAD CONFIG`（改用户、改字典、定时热重载）都误判 Keeper 配置变更**，拆毁全部池会话并把所有使用连接池的 SMT 表打入 `partialShutdown -> readonly -> re-activate`。
- **建议改法**：在 `PooledSlot` 中保存未拼 `/pool_<slot_index>` 前的基准 `ZooKeeperArgs base_args`（或在比对时构造 `new_args` 并同步复制 `enforce_component_tracking` / `send_receive_os_threads_nice_value` / `last_zxid_seen` 与 `testkeeper` 特判后比较），不改官方 `ZooKeeper.cpp`；重建时保留 `generation` 递增 `+1`。同时注意锁顺序：先释放 `shared->zookeeper_mutex`，再锁 `shared->zookeeper_pool_mutex`（与 `getPooledZooKeeper`、`shutdown()` 一致，避免嵌套持锁）。
- **严重度**：**必须改**

### B2（对应 F3）：`memo_ids` 缺少纯 Keeper 当前时间来源；挂载到 `PartsUpdateLeader::run()` 缺少节流与缓存清理约定
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.cpp:405-454`、`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:644-654`、`src/Storages/MergeTree/ReplicatedMergeTreeCleanupThread.cpp:367-420`；设计稿 `docs/2026-12-16-smt-core-official-design.md:452-457`。
- **方面**：1（边界与时钟漏洞）+ 2（官方静态函数 `clearOldBlocks` 语义）
- **依据**：
  1. **官方路径肯定**：复用官方公开静态函数 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`（`ReplicatedMergeTreeCleanupThread.h:34`）直接清理 `deduplication_hashes/` 是最佳官方路径，无需自造。
  2. **`memo_ids` 的“当前 Keeper 时间”未定清**：计划只写“时间以 Keeper `ctime` 为准”，未说明拿什么做减数。若用本机 `time(nullptr) * 1000` 减 Keeper `bucket_stat.ctime`，跨机时钟偏差超过保留期会立刻误关当前活跃桶（触发 `SharedMergeTreeSink.cpp:651` 写入报错）；若只取最新桶 `ctime`，则停写后最后一个非空桶永不关闭，且“插入一次、等过期后桶被清”的测试会失败。
  3. **`PartsUpdateLeader::run()` 唤醒频次与缓存生命周期**：`PartsUpdateLeader::run()` 挂了 `parts_update_leaders` 的 watch（副本上下线都会唤醒，并非只每 30s 跑一次），且最多 6 个副本同时是 leader。不节流会在集群抖动时高频全扫 `deduplication_hashes/` 与 `memo_ids/`；传给 `clearOldBlocks` 的 `NodeCTimeAndVersionCache` 若不在退位/`resetState()`/`stop()` 清空，表退位后会长期占内存。
  4. **测试预期提示**：官方 `clearOldBlocks`（`ReplicatedMergeTreeCleanupThread.cpp:382-386`）以**最新块的 `ctime`**（`timed_blocks.front().ctime`）为“当前时间”，单次插入后只等 `window_seconds` 不会删掉唯一块；测按时间窗口淘汰需在超时后再插入至少一个新块（或测按 `replicated_deduplication_window` 条数淘汰）。
- **建议改法**：
  1. `memo_ids/` 非空时，对 `table_path / "memo_ids"` 做一次 `trySet(..., "", -1, &stat)` 取 `stat.mtime` 作为纯 Keeper 当前时间 `now_keeper_ms`，严格按设计 5.3 要求 `now_keeper_ms > bucket_stat.ctime + (MEMO_BUCKET_SECONDS + retention_sec) * 1000 + session_timeout_ms` 才关桶（纯 Keeper 同源时钟，无时钟偏差风险，停写也能清干净）；
  2. 在 `PartsUpdateLeader` 中仅当 `is_leader_now` 且距上次清理达到 `cleanup_delay_period`（默认 30s）才执行 `clearOldBlocks` + `cleanupMemoIds`，并在 `resetState()`/`stop()` 时 `clear()` `NodeCTimeAndVersionCache`；
  3. 同步更新第四节 F3 测试做法，匹配 `clearOldBlocks` 的官方时间基准。
- **严重度**：**必须改**

### B3（对应 F9）：让纯结构 ALTER 同步等待未完成 ALTER 数据变更会直接挂死现行 `step8_test.sh` 三处测试并改变 `alter_sync = 0` 语义，须先裁定
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:488-490`、`SharedMergeTreeMutations.cpp:561-568, 1029-1057`；对照 `test/step8-alter/step8_test.sh:198-200, 208-214, 252-254`。
- **方面**：1（测试回归/异步语义破坏）+ 3（与 `AltersSequence` 及 `alter_sync = 0` 冲突）
- **依据**：实查 `test/step8-alter/step8_test.sh` 已有 3 处测试明确在 `SYSTEM STOP MERGES` 下连发两句 `alter_sync = 0` 的 ALTER：
  - `:198-200`（`d.m2`）：`SYSTEM STOP MERGES` → `ALTER MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0` → `ALTER ADD COLUMN w UInt8 DEFAULT 9 SETTINGS alter_sync = 0`
  - `:208-214`（`d.m4`）：同上序列（测试后续 `ADD COLUMN z` 报 `CANNOT_ASSIGN_ALTER`）
  - `:252-254`（`d.m2b`）：同上序列
  若直接按 `F9` 实现，第二句 `ALTER ADD COLUMN ... SETTINGS alter_sync = 0` 会同步阻塞等待因 `STOP MERGES` 永远跑不完的 `MODIFY COLUMN`，这 3 处测试立刻挂死超时；同时官方 stateless 测试中若存在 `SYSTEM STOP MERGES` 后连发 `ALTER ... alter_sync = 0` 的用例也会挂死；此外 `applyStructure()` 中一版一版推进的 `AltersSequence` 代码（`:1029-1057`）在正常写路径下几乎不可达。
- **建议改法（写代码前二选一明确裁定）**：
  - **选项 A（坚持 `F9`）**：明确接受“SMT 中任意 ALTER 均须等前序未完成 ALTER 数据变更（即便 `alter_sync = 0`）”的合同并写进偏离总账，同步调整 `step8_test.sh` 上述 3 节（并排查官方 stateless 是否受影响）。
  - **选项 B（保留 `alter_sync = 0` 非阻塞）**：维持非 barrier ALTER 异步提交，改为评估 `applyStructure()` 对无数据阶段的纯结构 ALTER（如与未完成变更无列冲突的 `ADD COLUMN`）放行推进，或由协调者权衡后定案。
  无论选 A 还是选 B，都须在计划中写清对 `step8_test.sh` 与 `alter_sync = 0` 的处理，不能直接照现稿开写。
- **严重度**：**必须改**

---

## 二、其余 F 项与 S 项审核（均放行，附 3 处细节修正）

- **F2（`castStorage`）**：**放行**。已核实 `StorageProxy.h:239-241` 与 `DatabaseOrdinary.cpp:518-588`，`castStorage<StorageSharedMergeTree>(..., DeferredTable::Load)` 是官方唯一路径。`SharedMergeTreePartitionCommands.cpp:1232, 1377` 一并改用 `castStorage` 与 RMT（`StorageReplicatedMergeTree.cpp:3345, 9578`）完全对齐（改后 `:1239, 1241, 1242` / `:1384, 1386` 统一传解包后的 `source`/`dest`）。
- **F4（两张系统表 `setCurrentComponent`）**：**放行**。
- **F5（M7 第 2 点）**：**放行（修正计划笔误）**。计划表 F5 误写成“`session_lost` 普通 bool”，实际依据 `StorageSharedMergeTree.h:524` 和 `verify-agy-full-1-M7-M11.md:57` 指的是 `bool is_readonly_metric_set`（`session_lost` 本已是 `std::atomic<bool>`）。改 `is_readonly_metric_set` 为 `std::atomic<bool>` 并将 `std::exchange` 改为 `.exchange(...)`。
- **F6（`startup()` 照官方 RMT `try_lock` 循环）**：**放行**。已核实 `StorageReplicatedMergeTree.cpp:5986-5999` 确为官方标准做法，保留 `return` 不抛 `TABLE_IS_DROPPED` 与现有停机逻辑一致。
- **F7（`answerOutdatedPart()` 对调检查顺序）**：**放行**。
- **F8（`updateImpl()` 失败字段继承挪进 `:316` 锁内）**：**放行**。
- **F10（`alter()` 放锁后重读不走缓存 + 核 version/comment/settings）**：**放行（必补一处细节）**。核实文档补出的“等待期间仅改设置/注释”场景非常准确；实现时除 `:508` 改 `bypass_metadata_cache = true` 外，**`:451`（循环头 `current_metadata`）也必须改为 `bypass_metadata_cache = true`**（或重取锁后及 `:535` 修改本机设置/注释后清一次 `QueryMetadataCache`），否则混合 ALTER 遇 `mutations` `ZBADVERSION` 重试时 `:451` 仍读到改前的缓存，重复执行 `setInMemoryMetadata` 和 `Database::alterTable()`。
- **F11（`readSourceParts` 遇 `ZNONODE` 重试）**：**放行（修正措辞）**。`readSourceParts` 读的是 Keeper `parts/<p>` 而非虚拟视图；实现上让 `readSourceParts` 区分 `:452` 分区 `ZNONODE`（返回空集合）与 `:470` 具体分片 `ZNONODE`（返回 `std::nullopt` 触发外层 `countRetry(); continue;`，复用现有 `MAX_RETRIES` 上限并在用尽时抛 `ABORTED`），三种合并时序全闭合。
- **S1（M4 `mutation_version`）、S2（M7.1 `setZooKeeper` 后清 `session_lost`）、S3（M15.3 锁 `ZNONODE` 走 `need_rewrite`）、S4（M16.3 改注释）**：**全部放行**。

---

## 三、对“不成立 / 只登记”条目的逐条表态

### 1. 承认原审查有误、同意判“不成立”的条目
- **M6-2、M10、M14.3、M16.1（硬件错误半条）、M17.1（硬件错误半条）**：已亲自复核 `src/Common/ZooKeeper/ZooKeeper.cpp:465-492`，`tryGetChildren` → `tryGetChildrenWatch` 在 `:488-489` 对非 `ZOK`/`ZNONODE` 错误确会直接 `throw KeeperException::fromPath`。原审查误引了 `:427-449`，**完全同意不成立**。
- **M14.2（DETACH 死锁）**：已复核 `src/Interpreters/InterpreterDropQuery.cpp:301-305`，`DETACH` 确先调 `table->flushAndShutdown()`（设 `shutdown_prepared_called` 与 `shutdown_called`）再在必要时取独占锁，**同意不成立**（顺手补判 `shutdown_prepared_called` 与 RMT 一致即可）。
- **M15.1（写入半条）**：块号锁防目标目录撞车，且异常进 `catch` 后按备忘编号判定并回滚，**同意不成立**。
- **M1（动态调小池大小泄漏）**：已核实 `max_zookeeper_pooled_connections` 不支持热重载，**同意不成立**。
- 另致谢：核实文档纠正了 M2 原触发例子（实为 `lazy_load_tables = 1` 的 `StorageTableProxy`，而非 `StorageAlias`/`async_load_databases`）及 M17.2(2) 原判据过严（应拒 `part.metadata_version > source_snapshot_version` 而非 `!=`）。

### 2. 同意判“只登记 / 留后续”的条目
- **M1 重连半条**（官方 `SYSTEM RECONNECT ZOOKEEPER` 也不重连辅助 Keeper）、**M6-1**（三家已同意不封顶，防官方 `commit()` 异常 `undo()` 删活对象）、**M13.2**（混合 ALTER 失败不回滚同 RMT）、**M14.1**（硬件错误后客户端报错同 RMT）、**M15.2**（极窄窗口）、**M16.2**（已复核 `SharedMergeTreeSink.cpp:493`，`resolveConflicts` 只比 `partition_stat.czxid` 不查 drop range，移至提交后确有短暂反向窗口，同意留后续权衡）、**M16.3**（S4 改注释）、**M17.2(1)**（源表未物化 ALTER 同 RMT）、**M10 旁支**（末副本删后断连留骨架/数据）、**M15.1 合并半条**（窄窗口漏对象）、**M17.2(2)**（跨表 REPLACE/MOVE 源表并发 ALTER，留后续按 `Check(源 metadata)` + 拒 `>` 修）。

### 3. 不同意“只登记”、给反证建议升回本次一起改的 1 条
- **M17.1（补丁半条：`forgetPartition` 与 `cleanupEmptyPartitions` 遗留 `parts/patch-*-<p>` 导致静默数据损坏）**：
  - **核实文档理由**：官方 RMT 的 `forgetPartition` 也不查补丁。
  - **反证**：RMT **没有** SMT 的后台自动空分区清理线程（`ReduceBlockingPartsTask::cleanupEmptyPartitions`，默认开启 `shared_merge_tree_enable_automatic_empty_partitions_cleanup = 1`）。在 SMT 中，只要用户对一个做过轻量更新（产生 `parts/patch-*-<p>/..._1_1_0`）的分区执行 `DROP PART` 删空全部数据分片，无论是用户 `FORGET PARTITION` 还是后台自动清理删掉 `block_numbers/<p>`，都会导致该分区再次写入时块号从 `0` 重启（`p_0_0_0`，`data_version = 0`），残留的旧补丁（`data_version = 1 > 0`）仍归属原分区名 `<p>`，读取新写入行时会被**静默应用旧补丁改坏新数据**！
  - **建议**：核实文档自己在 `verify-agy-full-1-M12-M17.md:257` 已给出极简修法（`forgetPartition` 与 `cleanupEmptyPartitions` 均检查无非空 `patch-*-<p>` 且 multi 带 `Check(parts, parts_root_version)`，而 `cleanupEmptyPartitions` 已有 `parts_root_stat` 和该 `Check`），仅约 15 行，涉及**静默数据损坏**，建议升回本次随 S 项一起修掉。
