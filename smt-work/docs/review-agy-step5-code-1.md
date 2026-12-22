# 第 5 步（删除链）第 1 轮代码审查报告

**结论：不放行**（6 项必须改，涉及死锁/阻塞、调度卡死、并行模型与官方痕迹不符、结构偏离官方 `Context`、缓存开启时分批删目录失败、`ZNODEEXISTS` 活锁；另有 6 项建议）。

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，基于 `9f02851e0` 的未提交改动），以及报告 [2026-12-16-step5-deletion-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-step5-deletion-report.md)。

---

## 一、必须改（6 项）

### M1. `PartsKillerThread.cpp:137-172, 87-102`：持 `mutex` 期间析构表指针可致自死锁；`unregisterTable()` 持全局 `lifecycle_mutex` 阻塞等待单表任务
- **问题 1（自死锁）**：`schedule()`（`PartsKillerThread.cpp:137-172`）全程持有 `mutex`。`L142` 的局部变量 `auto table = entry.table.lock();` 在 `L146` 以 `[this, key, table]` **按值拷贝**进 lambda（而非 `std::move`）。当 `pool->trySchedule(std::move(job))` 失败（池满），或提交成功且任务在当前循环迭代结束前完成、同时外部正在删表时，局部变量 `table`（或失败的 `job`）会在**持有 `mutex` 期间**触发最后一个 `shared_ptr<StorageSharedMergeTree>` 析构 → `~StorageSharedMergeTree()` → `shutdown()` → `unregisterTable()`，后者锁 `lifecycle_mutex` 再锁 `mutex`，直接自死锁。`L156-158` 的注释已意识到工作线程不能在持锁/通知后析构表，但漏掉了调度线程自身。
- **问题 2（全服阻塞）**：`unregisterTable()`（`L89-101`）持有 `lifecycle_mutex` 期间执行 `job_finished.wait()`。若该表正在分批删宽表分片或停在 `after_snapshot_clean_pause`，所有其它 SMT 表的 `registerTable()`、`unregisterTable()`、`trigger()` 会被一并卡死。
- **改法**：
  1. `schedule()` 在 `mutex` 下仅挑选到期且空闲的 `(key, shared_ptr)` 收集到局部 `vector` 并置 `running = true`，**释放 `mutex` 后再提交 `pool->trySchedule`**（lambda 用 `table = std::move(table)`；若提交失败再加锁还原 `running = false`，且 `shared_ptr` 在锁外析构）。
  2. `unregisterTable()` 等待在途任务完成时不持有 `lifecycle_mutex`，仅在 `tables.empty()` 需要 `stopLocked()` 时协调启停。

### M2. `PartsKillerThread.cpp:132-135, 48-51`：`period == 0` 直接退出不续约调度，多表场景下即使重启表也永久停摆
- **问题**：`schedule()` 在 `period == 0` 时直接 `return`（`L133-134`），不再调用 `task->scheduleAfter(SCHEDULE_INTERVAL_MS)`。而 `startLocked()` 见 `if (task) return;`（`L50-51`）不会重排任务。只要服务器里还有任意一张其它 SMT 表未注销，`stopLocked()` 就不会执行；即使改回 `snapshot_cleaner_period > 0` 并重启某张表或新建表，该线程仍永远不会再运行（与报告声称的“改 0 再改回要表重启才恢复”也不一致）。
- **改法**：`period == 0` 时仍 `task->scheduleAfter(SCHEDULE_INTERVAL_MS); return;`（每秒空检一次，零开销，且动态切回非 0 或多表场景下立刻恢复，无需卸载全服 SMT 表）。

### M3. `PartsKillerThread.cpp:138-184`、`SharedMergeTreePartsRemover.cpp:160-200`：找到官方痕迹——应按分片派发到多线程池并行删除，而非单表串行
- **官方痕迹**：`src/Common/ProfileEvents.cpp:1389-1392`：
  - `SharedMergeTreePartsKillerMicroseconds`: `"How much time does parts killer main thread takes"`
  - `SharedMergeTreePartsKillerParts`: `"How many parts has been scheduled by the killer"`
  - `SharedMergeTreePartsKillerPartsMicroseconds`: `"How many time does it take to remove parts (executed from multiple threads)"`
  - 对应 `ServerSettings.cpp:1368, 1377`：`parts_killer_pool_size = 128`、`snapshot_cleaner_pool_size = 128`；`ProfileEvents.cpp:1421-1426` 对 `SnapshotCleaner` 也有相同的 main thread vs per-part 计时拆分。
- **当前问题**：每张表只占线程池的 1 个槽并在单线程内串行循环 `processPart()`。单张热点表堆积数万 condemned 分片时，128 线程池只用到 1 个线程；且 `SharedMergeTreePartsKillerMicroseconds` 与 `SharedMergeTreePartsKillerPartsMicroseconds` 退化成同一串行线程的重复计时。
- **改法**：表的列表与 `tryGet` 批次拉取完成后，将可删分片提交到 `PartsKillerThread` / `SnapshotCleanerThread` 的 `ThreadPool` 并行执行 `processPart()`（按表维护在途分片计数，供 `unregisterTable()` 精确等待该表所有分片任务结束）。

### M4. `ContextCloud.cpp:49-60`：结构偏离官方 `Context`——仍为进程级泄漏单例，未归属 `ContextSharedPart`
- **官方做法**：`Context::getMessageBrokerSchedulePool()` / `getDistributedSchedulePool()`（`src/Interpreters/Context.cpp:675-676, 1138, 1222, 1276, 5773-5789`）均为 `ContextSharedPart` 成员，由 `ContextSharedPart::shutdown()` 统一停并销毁，生命周期绑定 `ContextSharedPart`。
- **当前问题**：`ContextCloud.cpp:56-60` 仍使用 `static auto * threads = new SharedMergeTreeServerThreads;`，本质仍是前次偏离审查要去掉的进程级全局单例，只是套了一层 `Context::get*` 接口；且 `shutdown()` 将全局 `shut_down` 永久置 `true` 后，同进程内重建 `Context`（单测/重启场景）时线程永远不可用。
- **改法**：将 `parts_killer_thread` 与 `snapshot_cleaner_thread`（或封装结构体的 `std::unique_ptr`）放进 `ContextSharedPart` 的 `#if CLICKHOUSE_CLOUD` 块中，由 `ContextSharedPart::shutdown()` 停止并随 `ContextSharedPart` 释放；`Context::shutdownSharedMergeTreeServerThreads()` 改为非静态成员（或直接在 `ContextSharedPart::shutdown()` 中调用），与其它后台池结构完全一致。

### M5. `SharedMergeTreePartsRemover.cpp:84-93, 353-393`：分批删目录在开启 `metadata_cache_enabled` 时读陈旧缓存，导致 `removeDirectory` 报 `DIRECTORY_DOESNT_EXIST` / `CANNOT_RMDIR`
- **问题**：`MetadataStorageFromKeeper::invalidateCache(path)`（`MetadataStorageFromKeeper.cpp:651-654`）只调用 `cache.invalidate(...)`，**只清 `dir` 自身和直接父/子列表，不清子树**（清子树是 `cache.invalidateSubtree`）。而 `listPostOrder()`（`SharedMergeTreePartsRemover.cpp:84-93`）和 `L375` 的 `metadata->existsDirectory(entries[i])` 均经 `readNode()` / `readChildren()`（`MetadataStorageFromKeeper.cpp:428-461`）走缓存。
- **后果**：当分片含子目录（如 projection `.proj/`）且开启盘元数据缓存时：
  1. `L332`/`L371` 的 `metadata->invalidateCache(dir)` 不清 `dir/proj.proj` 及其子项，`listPostOrder` 可能漏列或读到陈旧条目；
  2. 若某个子目录在崩溃/超时前已被删而缓存未过期，`L375` `existsDirectory(entries[i])` 返回 `true`，随后 `L376` `transaction->removeDirectory(entries[i])`（直读 Keeper）抛出 `DIRECTORY_DOESNT_EXIST`；若缓存漏掉子目录内文件，则抛出 `CANNOT_RMDIR`。整个分片在缓存过期（默认 60s）前反复失败。
- **改法**：`listPostOrder` 直接复用已有的 `zookeeper` 连接从 Keeper 实时遍历 `dir_node` 子树（同时记下每个条目是目录还是文件），不走元数据缓存；分批删除中对文件调 `unlinkFile(path, /*if_exists=*/ true, /*should_remove_objects=*/ true)`，对已清空的子目录调 `removeRecursive(path, {})`（`MetadataStorageFromKeeper.cpp:948` 对已不存在目录安全空返回，不抛 `DIRECTORY_DOESNT_EXIST`）。

### M6. `OutdatedPartsQuorumThread.cpp:60, 338, 371-381`：`ZNODEEXISTS` 退避受 `MAX_MOVE_ATTEMPTS = 5` 截断，超 5 个同名冲突时其余已确认分片被永久饿死
- **问题**：`L338` 循环最多执行 `MAX_MOVE_ATTEMPTS = 5` 次；`L371-380` 每次遇 `ZNODEEXISTS` 只删掉失败的那 1 个分片再 `continue`。若一批中有 `>= 5` 个分片在 `condemned_parts` 中已有残留同名记录，每次循环剔掉前 5 个就达上限退出，后面其余已确认分片永远无法推进；下一轮又重复剔掉前 5 个，形成活锁。
- **改法**：首次遇到 `ZNODEEXISTS` 时，对剩余 `to_move` 对应的 `condemned_parts/<name>` 做一次批量 `zookeeper->exists(paths)`，一次性剔除所有已存在项后重发 multi（既避免 O(N) 次往返，又不会因 5 次上限饿死）。

---

## 二、建议（6 项）

- **S1. `StorageSystemVirtualParts.cpp:161-260`（两张新系统表健壮性与文件拆分）**：
  1. `tryGet(paths)` 和 `exists(lock_paths)` 未按 `keeper_multiread_batch_size` 分批，积压大时易超单次请求上限；
  2. `storage.getZooKeeper()` 及 Keeper 调用未捕获单表异常，任一 SMT 表只读/断连会导致整张 `system.shared_merge_tree_{outdated,condemned}_parts` 查询失败；
  3. 4 张 SMT 系统表现全部堆在 `StorageSystemVirtualParts.{h,cpp}`，建议按官方 `src/Storages/System/` 一表一文件拆分（与前次偏离审查一致）。
- **S2. `SharedMergeTreePartsRemover.cpp:328-339`**：`try_whole` 可直接把 `makeCheckStatRequest(dir_node, -1, dir_stat.czxid)` 放入 `last`，省掉 `L335-336` 额外一次 `exists(dir_node)` RTT，并与分批路径 `middle` 写法统一。
- **S3. `SharedMergeTreePartsRemover.cpp:257-272`**：若 `snapshot_parts/<name>` 已存在（如旧分区实例残留），`tryMulti` 每次返回 `ZNODEEXISTS` 并走 `Result::Failed` 重试（安全，但可专门记录说明，不与一般失败混淆）。
- **S4. `OutdatedPartsQuorumThread.cpp:163-164`**：`readReplicas()` 的 `exists(active_paths)` 与 `tryGet(host_paths)` 未按 `keeper_multiread_batch_size` 分批，可统一复用分批逻辑。
- **S5. `StorageSharedMergeTree.cpp:819-849`（分区 `FORGET` 后重建同名分片的滞留）**：若分区被 `FORGET` 并重建且产生同名新 `Active` 分片，当前 `answerOutdatedPart()` 按名命中 `data_parts_by_info` 会保守返回 `InUse`，使旧 `outdated_parts` 记录滞留至新分片被合并/删除。注意**不可**仅凭 `applied.partition->czxid > question.record_czxid` 放行（第 3 步 `catchUpLocally` 目前按名匹配，可能保留了旧分片对象），后续实现 `FORGET` 时需将 Keeper `record_czxid` 纳入本地分片标识与切换判定。
- **S6. 补充测试覆盖**：除报告自述未测的“拿锁后、multi 前重建同名记录或目录”时间窗外，修复 M1/M2/M3/M5/M6 后建议补单测：并发 `unregisterTable` + 慢任务（防 M1 死锁/阻塞）、`snapshot_cleaner_period` 0→非 0（M2）、同表多分片并发删除（M3）、`metadata_cache_enabled=1` 下带 projection 子目录的大分片分批删除（M5）、同批 >5 个分片命中 `condemned_parts` `ZNODEEXISTS`（M6）。

---

## 三、7 个新“无痕迹点”逐条核查结论

1. **确认任务周期借 RMT `cleanup_delay_period`（+ `cleanup_delay_period_random_add`）** — **同意（无直接痕迹）**
   - 核查：未找到 SMT 专用的 outdated confirmation 周期设置。`MergeTreeSettings.cpp:1706-1713` 定义了通用的 `cleanup_delay_period`（30s）/`cleanup_delay_period_random_add`（10s）/`max_cleanup_delay_period`（300s）；测试 `02916_another_move_partition_inactive_replica.sql:11-26` 在含 SMT 设置的表上也配置了 `cleanup_delay_period=1`（弱旁证）；`parts_kill_delay_period` 专用于 `PartsKillerThread`。复用合理。
2. **`PartsKiller` 池按表并行、表内顺序删** — **不同意（找到官方痕迹，见 M3）**
   - 核查：`ProfileEvents.cpp:1389-1392` 明确写 `SharedMergeTreePartsKillerMicroseconds` 是 `"main thread"`，`SharedMergeTreePartsKillerParts` 是 `"scheduled by the killer"`，`SharedMergeTreePartsKillerPartsMicroseconds` 是 `"executed from multiple threads"`；`ServerSettings.cpp:1368, 1377` 池大小为 128。应改为分片级提交到线程池并行删。
3. **无 `snapshot_cleaner_max_replicas`，`SnapshotCleaner` 所有活跃副本都跑靠 `lock` 互斥** — **同意（26.8 版本痕迹证实）**
   - 核查：本地 26.8 `ServerSettings.cpp:1374-1379` 确实没有 `snapshot_cleaner_max_replicas`（仅 `snapshot_cleaner_period=120`、`snapshot_cleaner_pool_size=128`）；上游 master 后续引入该设置时的说明（`docs/official-sources/web/32-oss-server-settings-parts-killer.md:77-79`）也反证引入前（及设为 0 时）正是所有副本跑全部表、靠锁互斥。
4. **端点 `protocol_version=1`、回答 `0/1/2`** — **同意（无直接痕迹）**
   - 核查：仅证实走 HTTP 批量确认及异常故障点（`MergeTreeSettings.cpp:1593-1599, 1621-1624`、`ProfileEvents.cpp:1384-1385`、`FailPoint.cpp:148`），无协议格式痕迹。三态回答与版本不匹配拒答、异常保守挡删的设计安全简洁。
5. **服务器级线程每 1 秒查到期表，`snapshot_cleaner_period` 改 0 再改回要表重启才恢复** — **部分不同意（见 M2）**
   - 核查：官方文档（`docs/official-sources/local/docs.md:423`、`web/19-docs-snapshot-backup-smt.md:245`）标明 `snapshot_cleaner_period` `changeable_without_restart = No`，`web/32:78` 证实 `0` 表示禁用，无“每秒轮询”或“重启表恢复”痕迹。每秒扫到期表可接受；但 `period == 0` 停掉调度导致多表下重启表也无法恢复是实现缺陷，应保持 `scheduleAfter(1000)`。
6. **快照锁按本机表 UUID 找** — **同意（找到官方痕迹）**
   - 核查：`docs/official-sources/web/19-docs-snapshot-backup-smt.md:183` 明确写明锁节点路径为 `/clickhouse/snapshot/{table_uuid}/{part_name}`。Cloud Shared Catalog 下各副本表 UUID 一致；无 Shared Catalog 测试建表显式指定同一 `UUID` 即可。
7. **`condemned_parts/<名>` 已存在时只把这一个留在 outdated 批里，其余照常推进** — **方向同意，但实现有活锁 bug（见 M6）**
   - 核查：无官方痕迹。保留冲突分片、推进其余已确认分片的策略正确，但必须去掉 `ZNODEEXISTS` 受 `MAX_MOVE_ATTEMPTS = 5` 截断的限制。

---

## 四、官方结构对齐核查

- **已对齐项**：`OutdatedPartsQuorumThread`、`PartsKillerThread`、`SharedMergeTreePartsRemover`、`SharedMergeTreeInterserverEndpoints` 位于 `src/Storages/SharedMergeTree/`；端点复用 `InterserverIOHandler` + `replica_path` + `ReplicatedMergeTreeAddress`（与 `DataPartsExchange` 同构）；`attachSystemTables.cpp` 挂接位置在 `#if CLICKHOUSE_CLOUD` 内且最小（+2 行）；`answerOutdatedPart` 在 `parts_lock` 内检查 `isSharedPtrUnique` + `old_parts_lifetime` 并直接置 `Deleting` 移出内存，与 `grabOldParts` 一致。
- **仍偏离官方结构项**：
  1. **必须改（M4）**：`ContextCloud.cpp:49-60` 仍用 `static auto * threads = new ...` 全局单例，偏离 `ContextSharedPart` 成员池模型；
  2. **必须改（M3）**：`PartsKillerThread` / `SnapshotCleanerThread` 将表串行塞给单线程，偏离 `ProfileEvents.cpp:1390-1392` 体现的“主线程调度 + 多线程并行删分片”模型；
  3. **建议（S1）**：4 张 SMT 系统表合并在 `StorageSystemVirtualParts.{h,cpp}`，偏离 `src/Storages/System/` 一表一文件惯例。
