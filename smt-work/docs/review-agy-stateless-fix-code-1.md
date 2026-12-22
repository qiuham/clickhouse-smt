# Stateless 修复第 1 批代码审查（第 1 轮）

- 审查对象：`docs/2026-12-19-stateless-fix-plan.md` 第十二节及 `/home/ham/work-clickhouse-smt/ClickHouse-official` 工作区 diff（第 1 批：第 1、4、7、8、10 条，只读未改代码）
- **总体结论：必须改**（仅 **第 4 条偏离 1** 存在真实 UAF 与半启动竞态，改为返回 `std::shared_ptr` 即可彻底收口；第 1、7、8、10 条均**放行**）

---

## 一、逐条结论总览

| 条目 | 结论 | 简要说明 |
|---|---|---|
| **第 1 条（组件名）** | **放行**（含 1 条微建议） | 覆盖全面，写法照官方 `setCurrentComponent` / `local_component_guard`；`setup.sh` 已恢复官方 `zookeeper_enforce_component_name.yaml`；1461 项宽范围测试空组件 0 行 |
| **第 4 条（system 日志转换 + 停机 ABORTED）** | **必须改（M1）** | `InterpreterCreateQuery.cpp` 转换条件正确；但 **偏离 1（`startup` 取两次裸引用）不安全**——`Context::getPartsKillerThread()` / `getSnapshotCleanerThread()` 解锁后返回裸引用存在 **Use-After-Free**，且第二次取线程抛错仍留半启动窗口 |
| **第 7 条（RESTART REPLICAS）** | **放行**（含 1 条微建议） | 删掉无限循环，照 RMT 尝试一次后留只读返回；建议同步判断 `shutdown_prepared_called` |
| **第 8 条（合并活锁 + 截断补洞 + INSERT 等待）** | **放行**（含 2 条微建议） | 合并/普通变更去 `Check(metadata)`、来源版本规则前置（偏离 2）、`truncate` ZNONODE 补洞、`waitForStructureChange` 锁与唤醒及 `shutdown_prepared_called`（偏离 3）均严密正确 |
| **第 10 条（clickhouse-local）** | **放行** | `availability_zone` 移至首次 `start()` 下持锁初始化，严格早于 `parts_updater.start()`；不改 `CloudPlacementInfo.cpp` |

---

## 二、逻辑漏洞与边界

### M1（第 4 条，必须改）：偏离 1 不安全——`getPartsKillerThread` / `getSnapshotCleanerThread` 返回裸引用存在 Use-After-Free 与半启动竞态

- **位置**：
  - `src/Interpreters/Context.h:1257-1258`
  - `src/Interpreters/Context.cpp:1113-1124, 5825-5843`
  - `src/Storages/StorageSharedMergeTree.cpp:917-941`
  - `src/Storages/SharedMergeTree/PartsKillerThread.cpp:89-129`
- **问题分析**：
  1. **Use-After-Free（哪怕单行调用 `getContext()->getPartsKillerThread().registerTable(self)` 也不安全）**：
     - `Context::getPartsKillerThread()`（`Context.cpp:5825-5833`）和 `getSnapshotCleanerThread()`（`:5835-5843`）在释放 `shared->shared_merge_tree_threads_mutex` **之后**返回裸引用 `SharedMergeTreeServerThread &`。
     - 而 `ContextSharedPart::shutdown()`（`Context.cpp:1113-1124`）在持同一把锁下将 `parts_killer_thread` / `snapshot_cleaner_thread` `std::move` 进局部变量，调用 `thread->shutdown()`，并在**离开 `:1124` 作用域时直接销毁这两个对象**。
     - 若 `startup()` 在 `:939` 刚从 `getPartsKillerThread()` 返回裸引用、`ContextSharedPart::shutdown()` 随即移走并销毁线程，`startup()` 紧接着执行的 `.registerTable(self)` 即解引用已释放内存（UAF）。（对比 `Context.cpp:5845-5862` 的 `unregisterSharedMergeTreeTable`，它正是因为这个原因在锁内拷贝 `std::shared_ptr` 再解锁调用。）
  2. **第二次取线程抛错的半启动窗口与登记状态不一致**：
     - 停机发生在 `startup_event.tryWait` 期间，且 `ContextSharedPart::shutdown()`（`:1117`）早于 `DatabaseCatalog::shutdown()`（`:1128`），此时 `shutdown_called` 仍为 `false`；`:939-940` 第二次取线程在 `restarting_thread` 与 `session_expired_callback_handler` 已启动之后才抛 `ABORTED`（甚至可能 `:939` 注册成功、`:940` 抛 `ABORTED`，而 `registered_in_server_threads` 仍为 `false`）。
- **必须改法（应改返回 `std::shared_ptr`）**：
  1. 将我们既有 `#if CLICKHOUSE_CLOUD` 块内的 `Context::getPartsKillerThread()` / `getSnapshotCleanerThread()`（`Context.h:1257-1258`、`Context.cpp:5825-5843`）返回类型改为 `std::shared_ptr<SharedMergeTreeServerThread>`（锁内拷贝 `shared_ptr` 返回，与相邻的 `unregisterSharedMergeTreeTable` 完全对称；全仓 grep 确认 `StorageSharedMergeTree::startup` 是**唯一调用者**）。
  2. `StorageSharedMergeTree::startup()`（`StorageSharedMergeTree.cpp:917-941`）：
     - 开头先拿两个 `std::shared_ptr` 局部变量（`auto parts_killer = getContext()->getPartsKillerThread(); auto snapshot_cleaner = ...;`）：服务器已停机则立刻抛 `ABORTED`，什么都还没启动；若等待激活期间服务器停机，`shared_ptr` 保活对象，绝不悬空、绝不 UAF。
     - 登记前同时检查 `if (shutdown_called || shutdown_prepared_called) return;`。
     - 先置 `registered_in_server_threads = true;` 再调 `parts_killer->registerTable(self)`、`snapshot_cleaner->registerTable(self)`（`PartsKillerThread.cpp:91-93` 已有 `lifecycle_mutex` + `if (shut_down) return;` 幂等空操作，不会在已停线程上启任务也不会抛错）。
     - 登记后若并发 `flushAndPrepareForShutdown()` 恰好把 `shutdown_prepared_called` 置真（`if (shutdown_prepared_called || shutdown_called)`），补调一次 `if (registered_in_server_threads.exchange(false)) getContext()->unregisterSharedMergeTreeTable(*this);`，彻底封堵并发 `DROP TABLE` 与 `startup()` 交错导致表引用滞留的窗口。

---

### 第 8 条专项核查（全部闭合，放行）

1. **偏离 2（`prepare()` 来源版本规则放在两分支之前，`SharedMergeTreeMergeMutateTask.cpp:164-188`）**：**成立且安全**。
   - 合并、普通变更（`alter_version == -1`）与 ALTER 变更（`alter_version != -1`）统一在构造任务前核对来源记录版本 `<= metadata_snapshot->getMetadataVersion()`；优先读 `claimed->state.source_records[i]`（与 `commit()` 中 `CheckStat` 核对的是同一份记录），缺失时回退到本地 `part->getMetadataVersion()`。
   - 对照官方：RMT `MergeFromLogEntryTask.cpp:186-196`（合并）和 `ReplicatedMergeTreeQueue.cpp:1930-1947`（全部 `MUTATE_PART`）均采用同一规则。
   - `commit()`（`:350-355, 465-480`）删掉 `metadata_check_idx` 后，`intention_check_idx` 与 `mutation_check_idx..mutation_check_end` 偏移计算均正确无误。
2. **`truncate()` ZNONODE 补洞（`SharedMergeTreeMutations.cpp:826, 856-860, 914-916`）**：**成立且闭合 O4-4**。
   - 扫 `parts/` 时任一记录或意图 `tryGet` 遇 `ZNONODE` 即置 `parts_changing = true`，随后截断循环遇首个 ALTER 条目即 `break`（非 ALTER 条目仍可正常截断），与去掉 `Check(metadata)` 同批合入，封堵了“合并并发提交 `R(v2)` + `outdated_parts` 批次被先清导致误截 `v3`”的竞态。
3. **`waitForStructureChange()` 锁 / 唤醒 / 停机 / 超时（`SharedMergeTreeMutations.cpp:704-758, 1044-1048`、`SharedMergeTreeSink.cpp:184-196`、`StorageSharedMergeTree.cpp:969, 984`）**：**成立且安全**。
   - `parts_updater.trigger()` 在加锁前调用；`waitForStructureChange` 持 `mutex` 先判 `local_version() != old_version`、`shutdown_prepared_called`、`checkWaitInterrupted`（已核 `:622-629` 无锁序反转），再以 `min(deadline - now, 200ms)` 进入 `changed.wait_for`。
   - `applyStructureVersion()` 在 `changed.notify_all()` 前加 `std::lock_guard lock(mutex)`，`notifyShutdown()` 在锁内 `notify_all()` 且由 `flushAndPrepareForShutdown` 与 `partialShutdown` 双处调用，无丢唤醒。
   - **偏离 3（增加判断 `shutdown_prepared_called`）**：**完全正确且必要**（`DETACH` 先调 `flushAndPrepareForShutdown` 置 `shutdown_prepared_called` 并通知 `changed`，此时 `shutdown_called` 尚未置位；照官方 RMT `StorageReplicatedMergeTree.cpp:7829`）。
   - 超时先 `lock.unlock()` 再读 Keeper `metadata` stat，打 Warning 并抛 `TIMEOUT_EXCEEDED`（消息准确限定为 `this part of the insert was not committed`）。

---

### 第 1、7、10 条核查（均放行）

- **第 1 条**：已核 `StorageSharedMergeTree.cpp`、`SharedMergeTreeConsistency.cpp`、`SharedMergeTreeInterserverEndpoints.cpp`（6 个 `processQuery` + `ask`）、`PartsKillerThread.cpp`（`schedule` + 线程池 `job`）、`SharedMergeTreePartsUpdater.cpp`（拉取 `loadPart`）、`OutdatedPartsQuorumThread.cpp`、`SharedMergeTreeSinkPatch.cpp`（析构）、`SharedMergeTreeMergeMutateTask.cpp`（析构与 `cancel`）、`SharedMergeTreeGarbageCleaner.cpp` 及 `test/stateless-official/setup.sh`。全部使用官方 `Coordination::setCurrentComponent` 惯用法。
- **第 7 条**：`SharedMergeTreeConsistency.cpp:260-275` 删掉无限等待，调 `restarting_thread.restart()` 一次后未激活则留只读并打 `LOG_INFO`，停机抛 `ABORTED`，契合官方 RMT。
- **第 10 条**：`SharedMergeTreePartsUpdateLeader.cpp:106-119` 首次 `start()` 在 `mutex` 下初始化 `availability_zone`；已核 `SharedMergeTreeRestartingThread.cpp:191-246` 中 `tryStartup()` 先 `parts_update_leader.start()`（`:242`），返回后 `runImpl()` 才 `parts_updater.start()`（`:196`），且 `:238` 为 `force_direct = true` 不调 `findLeader()`，写入严格早于全部读者，无数据竞争。

---

## 三、官方依据与自造评估

- **官方文件改动最小化**：本批仅改动我们既有的两处 `#if CLICKHOUSE_CLOUD` 块（`InterpreterCreateQuery.cpp` `+4/-1`、`Context.cpp` `+5/-2`），未触碰 `CloudPlacementInfo.cpp` 或公共 RMT 逻辑；M1 修复仅涉及同一 `Context.{h,cpp}` CLOUD 块内 2 个函数签名，不引入新官方侵入点。
- **偏离标注诚实**：`InterpreterCreateQuery.cpp:1497` 的系统日志不转换已标 `【推断】`；设计稿 5.7 第 6 条已同步更新；无自造替代官方现成做法的问题。

---

## 四、建议（不阻塞放行，修 M1 时可顺手带入）

1. **S1（第 8 条，`SharedMergeTreeMergeMutateTask.cpp:169-188`）**：合并若带 `future_part->patch_parts`，建议顺手同样检查 `patch->getMetadataVersion() > table_metadata_version`（3 行），防止未来出现 `v3` 补丁在 `v2` 副本合并时因列名尚未应用而读错。
2. **S2（第 8 条，`SharedMergeTreeMutations.cpp:835-836`）**：`tryGetChildren(parts_path / partition_id)` 遇 `ZNONODE` 目前只 `continue`（因只有 `FORGET PARTITION` 删空分区，不影响 O4-4）；顺手补 `parts_changing = true;` 可使保守不变式更直观。
3. **S3（第 1 条，`SharedMergeTreeSink.cpp:157-175`）**：`~SharedMergeTreeSink()` 异常析构时会调 `undoTransaction()` 访问 Keeper 盘元数据，建议像 `~SharedMergeTreeSinkPatch` 一样补 1 行 `Coordination::setCurrentComponent("SharedMergeTreeSink::~SharedMergeTreeSink")`。另建议跟踪 `b1-broad2` 剩余 109 项跑完后的 `empty-component.tsv`，并抽空确认 `03823_optimize_dry_run` 失败原因（避免混入未查回归）。
4. **S4（第 7 条，`SharedMergeTreeConsistency.cpp:269`）**：`if (shutdown_called)` 建议改为 `if (shutdown_called || shutdown_prepared_called)`，与第 8 条偏离 3 一致（`flushAndPrepareForShutdown()` 会先停 `restarting_thread` 使 `restart()` 返回 0，而此时 `shutdown_called` 尚未置位）。
