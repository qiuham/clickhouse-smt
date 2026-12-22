# 第 5–7 步整段偏离修正复审报告（第 2 轮）

- **审查对象**：基于 `8a08884ad` 的未提交改动（对照 `docs/2026-12-17-deviation-steps5-7-fix-report.md` 第六节及 `test/step5-deletion/step5_test.sh`、`test/step7-partition/step7_test.sh`）。只读审查，未改代码。
- **结论**：**放行**（第 1 轮 3 项必须改与 3 条建议均已落实到位，未引入新漏洞或新偏离）。

---

## 一、逻辑漏洞、边界、并发与关停

### 1. M1 专项核查：末表线程生命周期、防死锁与防泄漏（通过）
- **位置**：`src/Interpreters/Context.cpp:681-687, 1100-1116, 5818-5835`、`src/Storages/SharedMergeTree/PartsKillerThread.cpp:103-129, 145-157, 217-222`
- **谁停、何时停**：
  - `SharedMergeTreeServerThread::unregisterTable()`（`PartsKillerThread.cpp:103-117`）只等待本表正在执行的轮次完成并从 `tables` 摘除，**不再**在 `tables.empty()` 时调用 `stopLocked()`。
  - 两个服务器级线程（`parts_killer_thread`、`snapshot_cleaner_thread`）统一由 **`ContextSharedPart::shutdown()`**（`Context.cpp:1100-1116`）在 `DatabaseCatalog::shutdown()` **之前**（与官方 `merge_mutate_executor`、`FileCache` 同步位置）置 `shared_merge_tree_threads_shut_down = true`、移出 `shared_ptr`、解锁后调用 `thread->shutdown()`（执行 `round_finished.wait()` → `tables.clear()` → `task->deactivate()` → `pool->wait()` → 释放 `task`/`pool`）。
- **无死锁验证**：
  1. `PartsKillerThread.cpp:220-221` 先 `auto last_table = std::move(state->table); finishRound(key);`，再在作用域末析构 `last_table`；即使这是最后一张表且在 `pool` 工作线程触发 `~StorageSharedMergeTree()` → `unregisterSharedMergeTreeTable()` → `unregisterTable()`，既不会等自己的 `round_finished`，也不会调用 `stopLocked()` → `pool->wait()`，自死锁已根除。
  2. `Context::unregisterSharedMergeTreeTable()`（`Context.cpp:5826-5835`）在 `shared_merge_tree_threads_mutex` 内仅拷贝两个 `shared_ptr`，解锁后再调用可能阻塞的 `unregisterTable()`，消除锁跨阻塞等待及双清理线程末表释放的跨线程死锁风险；并发关机时即便 `ContextSharedPart::shutdown()` 同时移出成员并调用 `shutdown()`，`shared_ptr` 保活且 `finishRound()` 的 `notify_all()` 会同步唤醒 `unregisterTable()`（随后 `tables.erase()` 幂等），无 UAF 也无永久阻塞。
- **无线程泄漏验证**：
  - 运行期全部 SMT 表都删光后，`tables` 为空，`schedule()` 仅按 1 秒周期在共享 `BackgroundSchedulePool` 空转一次，不派发任何 `pool` 任务；服务关机时由 `ContextSharedPart::shutdown()` 在 `DatabaseCatalog::shutdown()` 与 `GlobalThreadPool` 停机之前确定性回收 `task` 和 `pool`，不会泄漏线程或阻塞关机。

### 2. M3 关停顺序与析构保护（通过）
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:229-242, 762-795`
- `flushAndPrepareForShutdown()` 现已先停 `session_expired_callback_handler` 与 `restarting_thread.shutdown(/*part_of_full_shutdown=*/ true)`（等待在途 `run()` 结束），再注销服务器级清理线程、取消合并 blocker、停 `merge_coordinator`、对两个 HTTP 端点 `cancelForever()`，彻底消除并发 `restarting_thread` 重新拉起 coordinator 或晚注册端点的竞态。
- `~StorageSharedMergeTree()` 末尾兜底调用 `unregisterOutdatedPartsEndpoint()` / `unregisterMergeCoordinatorEndpoint()` 已包进 `try/catch`，避免析构抛异常触发 `std::terminate`。

### 3. S1 / S2 验证（通过）
- **S1（`SharedMergeTreePartsUpdater.cpp:381-395`）**：已从 `makePlan()` 移到 `updateVirtualParts()`，仅对本轮 `changed` 分区中读到 `isFakeDropRangePart()` 时触发 `reduce_blocking_parts_task.trigger()`，消除稳态下其它分区插入造成的高频空转。
- **S2（`test/step7-partition/step7_test.sh` 第 31 节）**：已去掉 `$NOBG`、采用短周期协调合并配置与 `Trivial` 选择器，分区 1 写入 12 个分片并断言实际发生协调合并（`level > 0`），分区 0 在 `DROP PARTITION 0` + 停收尾下保留 3 个被覆盖记录且 `intention-*` 为 0，真实覆盖了方式 B 与 drop range 的并发边界。

### 4. 第 1 步未重跑的理由判断（合理）
- 核对 `git diff src/Disks/`：本轮盘层仅改动新增函数 `MetadataStorageFromKeeper::listSubtreePostOrder()`（及将 `keeperPath` 改为 `public`、补 3 行注释），未触碰任何既有元数据读写、缓存、事务提交/重放或 GC 路径；`listSubtreePostOrder()` 仅被 `SharedMergeTreePartsRemover::removeDirectory()` 的分批删除分支调用，且已被第 5 步第 7 节（大宽表分批删除 + `kill -9` 重启续删）直接覆盖通过。**不重跑第 1 步的理由充分合理。**

---

## 二、是否接续官方做法 / 有无自造或错位

- **M2（`SharedMergeTreePartsRemover.cpp:5-10, 45-50, 284-290`）**：已彻底移除 `#include <Common/FailPoint.h>` 与后台清理线程中对任何写路径 `ONCE` 故障点的消费，不再与 INSERT / 分区命令故障测试串扰，符合官方故障点隔离原则。
- **S3（`MetadataStorageFromKeeper.cpp:358-415`）**：`listSubtreePostOrderImpl()` 已复用同盘的 `joinKeeperPath()`、`isServiceNode()` 与 `KeeperBlobManager::multiReadBatch()`（返回值保证 `>= 1`，`begin += piece` 无死循环风险），封装完整归属盘层。
- **M1 的 `Context` 写法（`Context.cpp:5826-5835`）**：锁内拷贝 `shared_ptr`、锁外调阻塞操作，与官方 `Context.cpp:1138-1149`（`workload_entity_storage`）一致，无自造异构模式。

---

## 三、极小备注（不阻断放行）

1. `PartsKillerThread.cpp:197-198` 上方旧注释仍写着“The table is released before the round ends”，与 `:217-219` 新注释相反，顺手改一下即可。
2. `SharedMergeTreePartsUpdater.cpp:394-395` 若 `!virtual_parts.apply(...)` 丢弃了旧状态也会触发一次 `reduce_blocking_parts_task.trigger()`，无副作用，顺手移到 `else` 即可。
3. 此前记入待做的 **L6（表级 `SharedMergeTreeReplicaSet` 抽离 + 合并意图对象收口）** 仍建议在进入第 8 步（ALTER/Mutations）前评估落地。
