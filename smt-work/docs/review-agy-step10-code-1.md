# 第 10 步（一致读、OPTIMIZE、等待语义表、RESTART REPLICA、WAIT LOADING PARTS）第 1 轮代码审查

**结论：不放行**

本轮搭起了第 10 步完整主干，官方文件仅修改 `src/Interpreters/InterpreterSystemQuery.cpp` 3 处 `#if CLICKHOUSE_CLOUD` 分派，且基础冒烟测试全过。但逐行核查代码后，发现 **7 处必须改的严重逻辑/并发/协议缺陷**（其中 `RESTART REPLICA` 实际把副本停死且永不重激活、分区命令 `catch(...)` 吞掉 `UNFINISHED` 异常、官方 `PAUSEABLE_ONCE` 故障点误写成 `sleep(3000)` 均为硬缺陷）。

---

## 一、逻辑漏洞、边界与并发

### 必须改

#### M1. [严重] `SYSTEM RESTART REPLICA(S)` 把副本彻底停死且永不重新激活，并立即虚假返回
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:209-225`、`src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:100-103`、`src/Interpreters/InterpreterSystemQuery.cpp:1461-1468`
- **现象**：
  1. `StorageSharedMergeTree::restartReplica()` 调用的是 `StorageSharedMergeTree::partialShutdown()`（不设 `is_readonly = true`；只有 `SharedMergeTreeRestartingThread::partialShutdown()` 才会调用 `setReadonly()`）。
  2. 随后 `restarting_thread.wakeup()` 进入 `runImpl()`（`SharedMergeTreeRestartingThread.cpp:102`），看到 `!storage.is_readonly && !storage.getZooKeeper()->expired()` **直接 `return true` 什么都不做**。
  3. 与此同时 `restartReplica()`（`SharedMergeTreeConsistency.cpp:221`）检查 `!is_readonly && parts_updater.getAppliedViewZxid() > 0`（全是重启前旧状态），**第一轮就立即返回**！结果副本的 `replica_is_active_node` 已被删除、`partial_shutdown_event` 永久置位、所有后台线程全部停掉，彻底变成死副本（`step10_test.sh:51-53` 只跑了读旧分片的 `SELECT count()`，未验 `is_active` 或 `INSERT`，因此漏检）。
  4. 此外，查询线程直接调 `partialShutdown()` 与 `restarting_thread` 并发无互斥；`InterpreterSystemQuery.cpp:1465` 传入了 `system_context` 而非 `getContext()`（导致 `getProcessListElementSafe()` 恒空、无法 `KILL QUERY` 取消），且分派位于 `:1466` 的并发 `RENAME` 校验之前。
- **改法**：
  - 在 `SharedMergeTreeRestartingThread` 增加串行化强制重启机制（记录重启前 `replica_generation` → 在重启线程内执行 `SharedMergeTreeRestartingThread::partialShutdown()` 含 `setReadonly()` → 重建会话 / `tryStartup()` 递增 `replica_generation` + 重建 `is_active` + `Set host` + `parts_updater.updateFromKeeper(true)` → `setNotReadonly()` → 重启全部后台任务）。
  - `restartReplica(getContext())` 等待 `replica_generation > old_generation && !is_readonly && !partial_shutdown_event.tryWait(0)`，并在 `InterpreterSystemQuery.cpp` 放到并发 `RENAME` 检查之后、传入 `getContext()`。
  - 测试第 7 节必须核对重启后 Keeper `is_active` 恢复、能正常 `INSERT` 且另一副本能读到。

#### M2. 分区命令的 `alter_sync >= 2` 远端等待把 `UNFINISHED` 与取消异常全部 `catch (...)` 吞掉
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:704-725, 1135`
- **现象**：
  1. `:707-724` 把 `waitForReplicasToSeeParts(...)` 包进 `try { ... } catch (...) { tryLogCurrentException(...); }`，导致 `alter_sync = 2` 遇失活副本超时报的 `UNFINISHED`、`QUERY_WAS_CANCELLED`、`TIMEOUT_EXCEEDED`、表关机 `ABORTED` **全部被吞掉并向客户端返回成功**，直接违背设计稿 5.7 与官方 RMT（`StorageReplicatedMergeTree.cpp:7765`）。
  2. `:1135` 本表共享 `detached/` 的 `ATTACH PARTITION / PART`（非跨表 `ATTACH ... FROM`）传入了 `cross_table_command = true`，使其绕开了 `alter_sync`；设计稿 5.7/5.12 仅豁免跨表三命令（`ATTACH ... FROM`、`REPLACE ... FROM`、`MOVE ... TO TABLE`）。
- **改法**：删掉 `:707-724` 远端等待外层的 `try/catch`（让 `UNFINISHED` / 取消 / 关机异常原样抛给客户端）；核对并修正 `:1135` 的本地 `ATTACH PARTITION / PART` 走单表 `alter_sync` 路径。

#### M3. 远端等待端点与客户端存在关停卡死、忽略 `questions`、串行阻塞与无退避 4 处缺陷
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:336-351`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:369-373, 596`、`src/Storages/StorageSharedMergeTree.cpp:803-810, 812-845, 936-950`、`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:133-207`
- **现象**：
  1. **关停/重启卡死 2.5 秒**：`flushAndPrepareForShutdown()`（`StorageSharedMergeTree.cpp:803-809`）漏掉了取消 `wait_for_parts_endpoint->blocker`；`processQuery()`（`SharedMergeTreeInterserverEndpoints.cpp:338`）未检查 `blocker.isCancelled()` 与 `shutdown_called`；`waitForAppliedViewZxid()`（`SharedMergeTreePartsUpdater.cpp:369-373`）的 `cv.wait_for` 谓词不检查关停/只读/取消，且 `partialShutdown()` / `shutdown()` / `unregisterWaitForPartsEndpoint()` **从未调用 `applied_view_cv.notify_all()`**。关停或重启时，每个在途等待请求都会硬睡满 2.5 秒卡住 `unregisterWaitForPartsEndpoint()` 的 `rwlock`。
  2. **对端完全忽略了报文中的 `questions`**：`processQuery()`（`:345-350`）解析出 `questions` 后一行未用，只等全局 `applied_view_zxid >= target_view_zxid`。若表上另有热分区持续写入导致 `updateVirtualParts()` 返回 `complete == false`，`applied_view_zxid` 不推进，无关分区的 `alter_sync = 2` 会永久卡死；此外 `target_view_zxid == 0` 时未要求 `parts_loaded_once`。
  3. **客户端串行请求、重复打已就绪副本、无退避、未核成员代**：`SharedMergeTreeConsistency.cpp:188-205` 串行遍历 `targets`（多台副本长轮询或单台超时 10s 时会串行卡死且期间不查取消/关机），每轮重复向已 `READY` 副本发 HTTP，HTTP 失败仅固定 `sleep(50ms)` 无退避，也未记录 `(replica.name, host_mzxid)` 已就绪集合以识别成员重启代。
- **改法**：
  - `flushAndPrepareForShutdown()` 取消 `wait_for_parts_endpoint->blocker`，`partialShutdown()` / `shutdown()` / `unregisterWaitForPartsEndpoint()` 唤醒 `applied_view_cv`；`processQuery` 与 `waitForAppliedViewZxid` 检查 `blocker.isCancelled() || shutdown_called || isTableReadOnly()` 立即退出。
  - `parts_updater` 在 `noteApplied()` 也 `notify_all()`；对端真正校验 `questions`（非空时，所有受影响分区满足 `applied.partition && mzxid >= q.parts_mzxid`，或 `!applied.incomplete && !applied.partition && applied.view_zxid >= target_view_zxid`，且 `parts_loaded_once == true` 即答 `READY`；`questions` 为空时看 `parts_loaded_once && applied_view_zxid >= target_view_zxid`）。
  - 客户端维护已就绪副本表 `done[replica.name] = host_mzxid`，每轮对未就绪的活跃目标**并发**发请求，HTTP 通信失败做指数退避（50ms → 1000ms）。

#### M4. `WAIT LOADING PARTS` 不响应查询取消/超时，只读时永久死循环且 50ms 忙触发
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:227-241`、`src/Interpreters/InterpreterSystemQuery.cpp:2288-2295`
- **现象**：
  1. `waitLoadingParts()` 未传入 `ContextPtr`，完全不检查 `checkTimeLimit()` / `KILL QUERY`。表处于只读或 Keeper 不可达时（`parts_loaded_once` 永为 `false`）会永久死循环，连 `KILL QUERY` 都无法中断。
  2. 循环内每 50ms 无条件 `parts_updater.trigger()` 忙轮询；且要求 `parts_updater.getFetches().empty()`，在持续写入的表上可能被后续新写入拉取一直拖住。
- **改法**：传入 `getContext()` 检查 `checkTimeLimit()`；仅入口触发一次 `parts_updater.trigger()`，改用 `applied_view_cv.wait_for` 等待 `parts_loaded_once.load() && parts_updater.getAppliedViewZxid() > 0`（并叠加 `MergeTreeData::waitForOutdatedPartsToBeLoaded()`），只读无法加载时至少响应取消与超时。

#### M5. 官方 `PAUSEABLE_ONCE` 故障点误写成 `sleep(3000)`，且一致读有 3 处遗漏
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp:40-74, 110-117`、`src/Storages/StorageSharedMergeTree.cpp:1065-1105`
- **现象**：
  1. **故障点用法错误**：官方 `src/Common/FailPoint.cpp:156-157` 声明的 `smt_select_sequential_consistency_before_keeper_fence` 与 `smt_select_sequential_consistency_after_keeper_get` 均为 `PAUSEABLE_ONCE`，代码（`:47, :53`）却写成了 `fiu_do_on(..., { sleepForMilliseconds(3000); })`，而不是官方要求的 `FailPointInjection::pauseFailPoint(...)`，导致 `SYSTEM WAIT FAILPOINT ... PAUSE` 永远卡死且无法构造确定性并发测试。
  2. **缺结构同步、`max_retries == 0` 边界与并行副本旧快照**：`syncForSequentialConsistency()` 只调了 `mutations.update(zookeeper, {})` 未调 `mutations.applyStructure(zookeeper)`（若他机刚做完结构 ALTER 本机元数据版本可能未升）；`max_retries == 0` 时循环 0 次直接报 `UNFINISHED`（应至少尝试 1 次）；`StorageSharedMergeTree.cpp:1099` 自定义键并行副本分支仍传入了旧 `storage_snapshot` 而非刷新后的 `snapshot`。
  3. **`totalBytesUncompressed` 未实现一致读**：`SharedMergeTreeConsistency.cpp:110-117` 直接 `(void)settings;`（与报告第三节“都走同一路径”不符）；当 `settings[Setting::select_sequential_consistency]` 为真时应走一致读同步（可传 `getContext()` 或抽无 `ContextPtr` 重载）。
- **改法**：两处故障点改为 `FailPointInjection::pauseFailPoint(...)`；补 `mutations.applyStructure(zookeeper)`、`retry <= max_retries` 至少执行 1 次、`:1099` 改传 `snapshot`、补齐 `totalBytesUncompressed`。

#### M6. `OPTIMIZE` 无 `PARTITION` / 无 `FINAL` 路径直接 `return`，跳过 `alter_sync >= 2` 远端等待
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1764-1768, 1802-1810, 1837-1850`
- **现象**：
  1. `:1802-1810` 处理 `OPTIMIZE TABLE t SETTINGS alter_sync = 2`（不带 `PARTITION` 且不带 `FINAL`）时，在 `run_merge` 后直接 `return true;`，**完全跳过 `:1837-1850` 的远端等待**。
  2. `:1764-1768` 的 `OPTIMIZE FINAL` 仅从本机当前活跃分片收集 `partition_ids`，若另一副本刚写入新分区且本机尚未同步，会漏掉该分区。
- **改法**：无 `PARTITION`/无 `FINAL` 路径把 `claimed->state.partition_id` 记入 `partition_ids` 后统一汇入 `:1837-1850` 远端等待；`OPTIMIZE FINAL` 且 `sync` 时先刷一次 `parts_updater.updateFromKeeper(true)`（或从 Keeper `parts` 列全部分区）再收集 `partition_ids`。

#### M7. 变更被迅速截断时跳过远端等待，且 `storage_shared_merge_tree_mutate_pause_before_wait` 位置与用法不对
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:630-675`
- **现象**：
  1. 若变更很快完成并在首次轮询前已被截断，`:641-642` `break` 时 `have_entry == false`，导致 `:660`（`if (sync_level >= 2 && have_entry)`）**跳过远端等待**。
  2. `:663` 的 `storage_shared_merge_tree_mutate_pause_before_wait` 同样是官方 `PAUSEABLE_ONCE`（`src/Common/FailPoint.cpp:228`），却写成了 `sleepForMilliseconds(3000)`，且位置放在了本机等完之后、远端等待之前，偏离官方 `StorageMergeTree.cpp:1185`（在进入等待之前暂停）。
- **改法**：去掉 `:660` 的 `&& have_entry` 限制（截断后 `partition_targets` 为空，仍按 `virtual_parts.mzxid` 等远端可见）；将 `FailPointInjection::pauseFailPoint(FailPoints::storage_shared_merge_tree_mutate_pause_before_wait)` 移到 `waitForMutation` 入口循环之前。

---

### 建议

1. **S1（补齐关键边界测试）**：
   - `RESTART REPLICAS` 后必须验证 Keeper `is_active` 存在、新 `INSERT` 成功且另一副本可读（防 M1 回归）；
   - 补停掉 `s2` 后 `alter_sync = 2` / `mutations_sync = 2` 配合 `replication_wait_for_inactive_replica_timeout = 0` 和 `= 2` 均报 `UNFINISHED`、而 `= 3` 跳过失活副本成功的测试（防 M2 回归）；
   - 补只读副本开 `select_sequential_consistency = 1` 报 `TABLE_IS_READ_ONLY`、空表 `MODIFY COLUMN alter_sync = 2`、无 `FINAL` 的 `OPTIMIZE TABLE t SETTINGS alter_sync = 2`、以及用 `SYSTEM WAIT FAILPOINT` 触发官方 3 个故障点的确定性用例。
2. **S2（变更 KILL 响应）**：`waitForMutation` 可对条目节点挂 `getWatch` 唤醒事件以替代纯 200ms 轮询（非必须）。

---

## 二、官方做法接续 vs 自造

1. **官方文件改动克制**：仅在 `src/Interpreters/InterpreterSystemQuery.cpp` 新增 3 处 `#if CLICKHOUSE_CLOUD` 挂接分派（`doRestartReplica`、`restartReplicas`、`waitLoadingParts`），未改其它官方文件，符合规矩（需按 M1/M4 修正 `doRestartReplica` 位置并传 `getContext()`）。
2. **官方设置接续正确，但官方故障点偏离**：一致读已正确读取 `src/Core/Settings.cpp:8788-8796` 的 3 个官方退避/重试设置；但 3 个官方 `PAUSEABLE_ONCE` 故障点（`src/Common/FailPoint.cpp:156-157, 228`、`StorageMergeTree.cpp:1185`）被自造改为 `sleepForMilliseconds(3000)`，必须改回 `FailPointInjection::pauseFailPoint`（见 M5、M7）。
3. **远端等待 HTTP 端点与跨副本变更失败【推断】**：HTTP 端点复用 `SharedMergeTreeOutdatedPartsEndpoint` 与 `shared_merge_tree_interserver_http_*`、跨副本变更失败如实标【推断】，方向合理；按 M3 补齐关停唤醒、真正的分区水位校验、并发请求与退避后即可收口。
