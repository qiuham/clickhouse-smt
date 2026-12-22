# 第 5–7 步整段偏离修正复审报告（第 1 轮）

- **审查对象**：基于 `8a08884ad` 的未提交改动（15 文件，+212/-107），对照 `docs/2026-12-17-deviation-steps5-7-fix-report.md`、`docs/review-agy-deviation-steps5-7.md`、`docs/review-openai-deviation-steps5-7-2.md` 及 `test/step5-deletion/step5_test.sh`、`test/step7-partition/step7_test.sh`。只读审查，未改代码。
- **结论**：**不放行**（3 处必须改：M1 末表自死锁 + 持全局 `Context` 锁阻塞等待；M2 后台 `PartsRemover` 仍挂全局 `ONCE` 写提交故障点；M3 `flushAndPrepareForShutdown()` 停 `merge_coordinator`/端点早于停 `restarting_thread` 留有竞态。改动很小、边界清晰，修完即可放行）。

---

## 一、逻辑漏洞、边界、并发与关停

### [必须改] M1：`Context::unregisterSharedMergeTreeTable()` 持全局锁阻塞等待 + `PartsKillerThread` 末表工作线程内 `pool->wait()` 自死锁（L1/L2 未彻底闭环）

- **位置**：`src/Interpreters/Context.cpp:5819-5828`、`src/Storages/SharedMergeTree/PartsKillerThread.cpp:77-87, 103-128, 229-233`
- **问题**：
  1. **L2 末表自死锁仍存在**：`PartsKillerThread.cpp:229-233` 把 `state->table` 挪到 `last_table` 并在 `finishRound(key)` 之后析构，消除了 `unregisterTable()` 中 `round_finished.wait()` 的自死锁；但当该表是当前注册的**最后一张表**（`tables.empty() == true`）时，`last_table` 在 `this->pool` 的工作线程内同步析构 → `~StorageSharedMergeTree()` → `unregisterSharedMergeTreeTable(*this)` → `SharedMergeTreeServerThread::unregisterTable()`（`:117-127`）→ `stopLocked()` → **`pool->wait()`（`:83`）**。在线程池自己的工作线程里调用 `pool->wait()` 会永久等待自己退出，必然自死锁。
  2. **L1 引入持全局锁阻塞等待**：`Context::unregisterSharedMergeTreeTable()`（`Context.cpp:5823-5827`）在持有 `shared->shared_merge_tree_threads_mutex` 期间调用 `parts_killer_thread->unregisterTable(&table)` 和 `snapshot_cleaner_thread->unregisterTable(&table)`（二者均会长时间阻塞在 `round_finished.wait()` 与 `stopLocked()` 上）。这会在删表期间卡死所有并发 `CREATE/ATTACH TABLE`（`getPartsKillerThread()`）与服务关机（`ContextSharedPart::shutdown()`）；并且当 `PartsKillerThread` 工作线程释放 `last_table` 持锁等待 `snapshot_cleaner_thread->unregisterTable()`、同时 `SnapshotCleanerThread` 工作线程也释放 `last_table` 抢同一把 `shared_merge_tree_threads_mutex` 时，会形成跨线程死锁。官方 `Context.cpp:1106-1113, 1138-1149` 均在锁内仅拷贝/移出指针，**解锁后再调用阻塞关闭/等待方法**。
- **建议改法**：
  1. 将 `ContextSharedPart::parts_killer_thread` 与 `snapshot_cleaner_thread` 改为 `std::shared_ptr<SharedMergeTreeServerThread>`，`unregisterSharedMergeTreeTable()` 锁内只拷贝两个 `shared_ptr` 到局部变量，**解锁后再调 `unregisterTable(&table)`**；
  2. 去掉 `unregisterTable()` 中 `tables.empty()` 时同步调 `stopLocked()` 的逻辑（服务器级清理线程随 `ContextSharedPart::shutdown()` 统一停机即可，空闲时只按 1 秒周期检查空表 map、不占工作线程，绝不会在 `pool` 工作线程里反向 `pool->wait()`）。

---

### [必须改] M3：`flushAndPrepareForShutdown()` 先停 `merge_coordinator` / 取消端点，再停 `restarting_thread`，存在并发重启竞态（L3）

- **位置**：`src/Storages/StorageSharedMergeTree.cpp:759-771`（对照 `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:133-140, 155-158, 257-264`、`src/Storages/StorageSharedMergeTree.cpp:231-235`）
- **问题**：
  1. `flushAndPrepareForShutdown()` 先调用 `merge_coordinator.stop()`（`:762`）并对 `outdated_parts_endpoint` / `merge_coordinator_endpoint` 调用 `blocker.cancelForever()`（`:764-769`），之后才调用 `restarting_thread.shutdown(true)`（`:770`）。若 `restarting_thread` 正在并发跑 `tryStartup()`/`runImpl()`，它会在 `:762` 之后执行 `storage.merge_coordinator.start()`（`SharedMergeTreeRestartingThread.cpp:137`）把刚停掉的 coordinator 重新拉起，或晚于 `:764` 首次注册未取消的端点。
  2. `~StorageSharedMergeTree()`（`:233-234`）中兜底的 `unregisterOutdatedPartsEndpoint()` / `unregisterMergeCoordinatorEndpoint()` 写在 `try/catch` 之外，若发生异常会触发 `std::terminate`。
- **建议改法**：
  1. 在 `flushAndPrepareForShutdown()` 中把 `restarting_thread.shutdown(/*part_of_full_shutdown=*/ true)` 和 `startup_event.set()` 提前到 `merge_coordinator.stop()` 和端点 `cancelForever()` **之前**（`task->deactivate()` 会等在途 `restarting_thread::run()` 结束，此后不会再有并发激活）；
  2. 将析构函数末尾兜底的两个 `unregister*Endpoint()` 包进 `try/catch`。

---

### [建议] S1：`SharedMergeTreePartsUpdater::makePlan()` 无条件触发 `reduce_blocking_parts_task` 导致稳态空转（L7）

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:428-430`
- **问题**：`makePlan()` 在每次 `scheduleCatchUp()` 和 `updateFromKeeper()` 都会执行。当某分区有一个因长写入持有 block lock 或 `allow_reduce_blocking_parts_task = 0` 而暂时不能收尾的 drop range 时，此后**任意其它分区的每一次 INSERT** 都会经 `makePlan()` 立刻调 `storage.reduce_blocking_parts_task.trigger()`，绕过 `reduce_blocking_parts_sleep_ms` 反复打 Keeper RPC。
- **建议改法**：将 `reduce_blocking_parts_task.trigger()` 移到 `updateVirtualParts()` 中，仅在**本轮 `changed` 分区**读到 `isFakeDropRangePart()` 时触发一次（配合 `syncPartsAfterPartitionCommand()` 已有触发，既保留即时收尾又避免高频空转）。

---

### [建议] S2：`step7_test.sh` 第 31 节未真正覆盖 `MergeCoordinator::filter()` 与 `claimAssigned()`（L4 测试缺口）

- **位置**：`test/step7-partition/step7_test.sh` 第 31 节
- **问题**：第 31 节建表带 `$NOBG`（`shared_merge_tree_disable_merges_and_mutations_assignment = 1`），`MergeCoordinator` 与 `MergeWorker` 根本没有执行派发和领任务；后面的 `OPTIMIZE TABLE d.mr FINAL` 走的是 `selectAndClaimForOptimize()`（且 `s1` 在 `DROP PARTITION 0` 同步完后分区 0 本地已无 Active 分片），并未走通 `MergeCoordinator::filter()` 和 `claimAssigned()`。
- **建议改法**：去掉 `$NOBG`（保持 `shared_merge_tree_enable_coordinated_merges = 1`），停 `REDUCE BLOCKING PARTS` 后执行 `DROP PARTITION 0`，等待分区 1 通过协调合并自然合并（证明方式 B 确实在工作），同时断言分区 0 下无 `intention-*` 且被删记录保持不被合并。

---

## 二、是否接续官方做法 / 有无自造或错位

### [必须改] M2：`SharedMergeTreePartsRemover.cpp:298` 仍把全局 `ONCE` 写提交故障点挂在后台 `PartsKillerThread` 上（D1 未彻底解决）

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsRemover.cpp:49, 297-298`（对照 `src/Common/FailPoint.cpp:55`、`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:725`、`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:263`）
- **问题**：
  - 上一轮两家要求移除 `smt_insert_fake_hardware_error` 的核心原因是：① 它是全局 **`ONCE`** 故障点，挂在后台持续运行的 `PartsKillerThread` 上会在任意写入测试开启该故障点时被后台清理线程**抢先吞掉**，造成跨表/跨测试串扰；② 它在官方属于写入提交路径而非 `PartsKiller`。
  - 本次改成的 `smt_commit_write_zk_fail_after_op` 在 `src/Common/FailPoint.cpp:55` 中**同样是全局 `ONCE` 故障点**（就在 `smt_commit_merge_mutate_zk_fail_after_op` 旁边），且本项目已在 `SharedMergeTreeSink.cpp:725`（INSERT 提交）和 `SharedMergeTreePartitionCommands.cpp:263`（分区命令提交）消费它，官方也未把它挂到 `PartsKiller`。因此后台 `PartsKillerThread` 抢先吞掉写入/分区命令 `ONCE` 故障点的串扰根因与语义错配均未消除。
- **建议改法**：彻底移除 `SharedMergeTreePartsRemover.cpp:297-298` 的故障点消费（后台常驻的 `PartsKillerThread` 不应消费写提交路径的全局 `ONCE` 故障点）。`step5_test.sh` 第 7 节已有同节后半段的 `kill -9` 重启续删覆盖中断恢复；若仍需验证单批答案丢失，应通过 Keeper 侧断连/超时模拟，而非复用写路径 `ONCE` 故障点。

---

### [建议] S3：`MetadataStorageFromKeeper::listSubtreePostOrderImpl` 复用本盘既有工具（D1 收尾）

- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:358-409`
- **说明**：把 `keeperPath()` 公开并把 `listSubtreePostOrder()` 收敛回盘层、删掉表层自造的 `keeperPathOfDisk()` / `listPostOrder()` 方向正确；但搬回来的 `listSubtreePostOrderImpl` 仍直接用 `fs::path(dir_node) / child` 而未复用同文件的 `joinKeeperPath()`，也未结合 `ServerSetting::keeper_multiread_batch_size` 和 `isServiceNode()` 保护。
- **建议改法**：改用 `joinKeeperPath()`、`isServiceNode()` 过滤服务节点，分片大小取 `keeper_multiread_batch_size` 与 `max_request_size` 估算值的较小值。

---

## 三、其余已改项复核确认

- **L1 关机顺序**：`Context.cpp:1094-1114` 已把 `parts_killer_thread` / `snapshot_cleaner_thread` 移至 `DatabaseCatalog::shutdown()` 之前，与官方 `merge_mutate_executor` / `FileCache` 对齐，确认正确。
- **L3 端点注销顺序**：`unregisterOutdatedPartsEndpoint()` 与 `unregisterMergeCoordinatorEndpoint()` 均已改为 RMT 顺序（先 `removeEndpointIfExists`、再 `blocker.cancelForever()`、再写锁排空），`shutdown()` 已先摘端点再 `partialShutdown()`，确认正确。
- **L4 核心逻辑**：`partCoveredByDropRange()`、`MergeCoordinator::filter()`、`claimAssigned()`、`partIsAssignedToBackgroundOperation()` 对 `isFakeDropRangePart()` 的判定正确。
- **L5**：`MergeWorker.cpp:76` 改判 `!storage.isCoordinatedMergesTasksActivated() || storage.is_readonly`，冷启动预热已打通，确认正确。
- **D2 / D3**：`MetadataStorageFromKeeper.h:286-288` 维护契约清晰；`ActionLocks::Cleanup` 已接入 `OutdatedPartsQuorumThread`，确认正确。
- **L6 / D4**：列为后续（进入第 8 步前评估 `ReplicaSet` 与合并意图对象抽离）可接受。
