# F9 M1 方案 A 库级非阻塞就绪判断与最终交办步骤（agy）

- **对照文件**：[review-openai-f9-m1-final.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-f9-m1-final.md)、[review-agy-f9-m1-final.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-f9-m1-final.md)。
- **三点核心回答**：
  1. **同意必须加库级非阻塞就绪判断**（同时撤掉我前稿中单靠 `!first_time` 或 `isServerCompletelyStarted()` 的放行假设）。
  2. **无法在不改官方 `src/Databases/` 的前提下做到**，因为 `startup_*_database_task` 均为 `protected`/`private` 且由各库 `mutex` 保护；需要一个极小的只读虚接口（5 组数据库头文件/源文件合计约 50 行，零行为变更、可包 `#if CLICKHOUSE_CLOUD`）。
  3. 给出合并两家全部边界（含 M2、M3、`T=L` 不倒退、跨表源 `arePartsLoadedOnce`、空等不重扫 Keeper）的**唯一最终 M1 实施步骤**。

---

## 一、是否同意必须加库级非阻塞就绪判断

**完全同意。** 核对源码后，openai 指出的死锁环路成立：
- `src/Core/ServerSettings.cpp:1067-1070` 默认 `async_load_databases = true`；`programs/server/Server.cpp:3730,4040` 在 `setServerCompletelyStarted()` 之前并不等待异步库启动完成；运行中 `ATTACH DATABASE` 也无法用全局 server 标志证明新库启动完成。
- `src/Databases/TablesLoader.cpp:143-163` 把本库所有表的 `startupTableAsync` 作为本库 `startupDatabaseAsync` 的前置依赖；`DatabaseOrdinary.cpp:883` 的 `alterTable()` 会调 `waitDatabaseStarted()` 阻塞等本库启动任务。
- 若本库表 `X1..Xk` 首轮延后并在第 2 轮持 `BackgroundSchedulePool` 槽位进入 `alterTable() -> waitDatabaseStarted()`，而同库表 `Y` 的 `StorageSharedMergeTree::startup()`（`:1025`）正等待 `Y` 自己的 `RestartingThread` 在同一 `BackgroundSchedulePool` 拿到槽位发 `startup_event`，在槽位受限或每类型并发上限下（`BackgroundSchedulePool.cpp:52-55,379-381`）会形成 **X 等库 D → D 等 Y → Y 等重启任务 → 重启任务等池槽位** 的死锁。
- 因此，在进入 `applyStructureVersion()` 落盘替换 `.sql` 之前，**必须非阻塞核对当前数据库最终 startup task 的真实状态**，绝不能用 `!first_time`、`isServerCompletelyStarted()`、固定 sleep 或裸调 `waitDatabaseStarted()` 代替。

---

## 二、最小改法（官方文件精确改动清单与理由）

### 为什么不能不改官方文件做到？
已核 `src/Databases/`：
- `DatabaseOrdinary.h:115`：`LoadTaskPtr startup_database_task TSA_GUARDED_BY(mutex);`（`protected`）
- `DatabaseAtomic.h:107`：`LoadTaskPtr startup_atomic_database_task TSA_GUARDED_BY(mutex);`（`protected`）
- `DatabaseReplicated.h:321`：`LoadTaskPtr startup_replicated_database_task TSA_GUARDED_BY(mutex);`（`private`）
- `IDatabase.h:277` 只暴露了阻塞的 `virtual void waitDatabaseStarted() const {}`，无任何公开只读接口可安全读取上述受锁保护的任务指针或区分“同步库无任务”与“`stopLoading()` 已清空任务”。

### 最小只读挂点（推荐方案：在 `IDatabase` 加 `getDatabaseStartupStatus()`）

按 `DatabaseOrdinary::waitDatabaseStarted` / `DatabaseAtomic::waitDatabaseStarted` / `DatabaseReplicated::waitDatabaseStarted` 同一把 `mutex` 拷贝最终任务指针及停止标志，**解锁后**通过官方现有 `LoadTask::goals()` 与 `LoadJob::status()`（`src/Common/AsyncLoader.h:49-55,89,268`）判定三态，对所有现有调用方零影响：

1. **`src/Databases/IDatabase.h`**（紧挨 `:277` `waitDatabaseStarted()` 下方，约 +10 行）：
   ```cpp
   enum class StartupStatus : uint8_t
   {
       Ready,   /// Synchronous database (no async startup task) or all startup goals finished OK.
       Pending, /// Async startup task has at least one PENDING goal (waitDatabaseStarted() would block).
       Failed,  /// Async startup task FAILED/CANCELED, or stopLoading() was already called.
   };
   virtual StartupStatus getDatabaseStartupStatus() const { return StartupStatus::Ready; }
   ```
2. **`src/Databases/DatabaseOrdinary.h` & `.cpp`**（`h:62,115`、`cpp:789-818`，约 +25 行）：
   - `protected` 新增 `bool loading_stopped TSA_GUARDED_BY(mutex) = false;` 与公共辅助函数 `static StartupStatus getStartupTaskStatus(const LoadTaskPtr & task, bool stopped)`：
     - `if (stopped) return StartupStatus::Failed;`
     - `if (!task) return StartupStatus::Ready;`
     - 遍历 `task->goals()`：任一 `FAILED`/`CANCELED` 立即返回 `Failed`；任一 `PENDING` 记 `has_pending = true`；否则返回 `has_pending ? Pending : Ready`。
   - `stopLoading()`（`:807-811`）在持 `mutex` 清空 `startup_database_task` 的同一临界区内设 `loading_stopped = true;`。
   - `getDatabaseStartupStatus() const override`：持 `mutex` 拷贝 `(startup_database_task, loading_stopped)`，**解锁后**调 `getStartupTaskStatus(task, stopped)`。
3. **`src/Databases/DatabaseAtomic.h` & `.cpp`**（`h:67`、`cpp:607-627`，约 +10 行）：
   - `stopLoading()`（`:622-624`）在持 `mutex` 清空 `startup_atomic_database_task` 时同步设 `loading_stopped = true;`（消除 `DatabaseAtomic` 清空到 `DatabaseOrdinary::stopLoading()` 之间的窗口）。
   - `getDatabaseStartupStatus() const override`：持 `mutex` 拷贝 `(startup_atomic_database_task, loading_stopped)`，解锁后调 `getStartupTaskStatus(task, stopped)`。
4. **`src/Databases/DatabaseReplicated.h` & `.cpp`**（`h:248`、`cpp:1046-1065`，约 +10 行）：
   - `stopLoading()`（`:1061-1063`）在持 `mutex` 清空 `startup_replicated_database_task` 时同步设 `loading_stopped = true;`。
   - `getDatabaseStartupStatus() const override`：持 `mutex` 拷贝 `(startup_replicated_database_task, loading_stopped)`，解锁后调 `getStartupTaskStatus(task, stopped)`。
5. **`src/Databases/DatabaseOverlay.h` & `.cpp`**（`h:99`、`cpp:498-515`，约 +10 行）：
   - `getDatabaseStartupStatus() const override`：照 `waitDatabaseStarted()` 跳过 `isReadOnly()` 子库，委托首个可写子库的 `getDatabaseStartupStatus()`。

> **说明**：① `TablesLoader.cpp:143-163` 在调度任何 `startupTableAsync` 之前已先创建全部 `startupDatabaseAsync` 任务，因此异步启动期间进入任何表恢复逻辑时 `startup_*_database_task` 必非空；② `loading_stopped` 严格区分“同步库从未建异步任务（`Ready`）”与“已 `stopLoading()` 停机/卸载（`Failed`）”；③ 以上 5 组改动均纯只读状态查询，可按项目规则请用户确认后包 `#if CLICKHOUSE_CLOUD` 登记到官方文件改动台账。

---

## 三、给实现者的最终 M1 实施步骤（定稿，整合 M2、M3）

1. **区分启动结果类型，空等库启动时不重连、不重扫 Keeper**（`SharedMergeTreeRestartingThread.{h,cpp}`）：
   - 将 `tryStartup()` 返回值（或成员标志 `waiting_for_database_startup`）明确区分三类结果：`Started`、`WaitDatabaseStartup`（等待首轮退出或当前库异步启动就绪）、`Failed`（真实错误/退避重试），不要把所有 `std::nullopt` 混成同一种 100ms 重试。
   - `runImpl()` / `tryStartup()` 入口：若 `waiting_for_database_startup == true`：
     - 查 `auto db = DatabaseCatalog::instance().tryGetDatabase(storage.getStorageID().database_name);`
     - 若 `!db` 或 `db->getDatabaseStartupStatus() == IDatabase::StartupStatus::Failed`：清 `waiting_for_database_startup`，按 `Failed` 走现有退避/日志（绝不当作 `Ready`）。
     - 若 `db->getDatabaseStartupStatus() == IDatabase::StartupStatus::Pending`：**直接返回 `WaitDatabaseStartup`（0 次 Keeper 读、不重连、不调 `setZooKeeper()`、不推高 `consecutive_check_failures`）**，按 `100ms` 重调。
     - 若 `db->getDatabaseStartupStatus() == IDatabase::StartupStatus::Ready`：清 `waiting_for_database_startup`，继续正常流程重读 Keeper。
   - `run()` 对 `WaitDatabaseStartup` 固定 `task->scheduleAfter(100)`（不计入失败退避），并在 `first_time == true` 时照常在 `:129-135` 置 `ReadonlyReplica` 指标、`startup_event.set(); first_time = false;`。
2. **`loadReplicaFromKeeper(zk, bool allow_structure_replace)`**（`StorageSharedMergeTree.cpp:264,594-658`）：
   - 构造调用（`:264`）传 `allow_structure_replace = false`；`tryStartup()`（`:222`）传 `allow_structure_replace = !first_time`。
   - **推迟 `setSharedPathOnDisk(path_on_disk)` 到恢复验证通过之后**（`:657` 附近），防止首轮延后暴露半就绪的共享路径；同时在 `SharedMergeTreePartitionCommands.cpp:1314-1322` 的跨表来源检查顺手补 `source_smt->arePartsLoadedOnce()`。
   - `:643` 用 `tryGet(..., &version_stat)` 取 `(version, czxid)`，连同 `:603` 的 `replica_stat.czxid` 一起传入 `restoreMetadataVersionAfterRestart`。
   - 若需要落盘替换 `.sql`：
     - 先查 `!allow_structure_replace` → 直接返回 `WaitDatabaseStartup`（不改内存版本、不写 Keeper、不激活、不置 `parts_loaded_once`）；
     - 若 `allow_structure_replace == true`，再非阻塞查 `db->getDatabaseStartupStatus()`：`Pending` 返回 `WaitDatabaseStartup`（并置 `waiting_for_database_startup = true`）；`Failed`（或 `!db`）返回 `Failed`；仅 `Ready` 才允许调用落盘替换。
3. **`restoreMetadataVersionAfterRestart(...)`**（`SharedMergeTreeMutations.cpp:1026-1098`）：
   - 入口加 `std::lock_guard apply_lock(apply_structure_mutex);`（注意被其直接调用的恢复版 `applyStructureVersion` 内部不可再重入 `apply_structure_mutex`）；先 `update(zk, {})`；在 `mutex` 内拷贝值快照 `{SharedMergeTreeMutationEntryPtr entry; bool is_done;}`（**M3**），解锁后绝不读可变 `status->is_done`，不持 `mutex` 做 Keeper I/O。
   - **计算目标版本**：
     - 若存在 `alter_version <= L && !is_done && !is_killed`（`earlier_unfinished`）：若存在 `alter_version == L` 且 `!metadata_str.empty()` 的条目，匹配本地结构则直接证明 `L` 返回 `Resolved`；不匹配则置修复目标 `T = (L, entry.metadata_str, entry.columns_str)` 进替换分支。若仅有 `< L` 的未完成条目，本地不可越过 `L`，以 `L` 返回 `Resolved`（不等 `H`）。
     - 否则按升序比对 `(L, H]`：首个匹配即停；遇首个未完成未 killed 的 `v_stop` 比对自身后截停；未匹配且未截停再比对最新 `H`。
       - **匹配成功**：设内存版本为 `restored_version`，调带 **M2 CAS** 的 `publishReplicaMetadataVersion`（同一 multi 核 `replica_path` 的 `replica_stat.czxid`、`metadata_version` 的 `(version_stat.version, version_stat.czxid)` 及 `is_active` 不存在；冲突抛异常交重启流程重验），返回 `Resolved`。
       - **匹配失败**：目标 `T` 为截停时的 `v_stop`（其 `metadata_str` 缺失时视为缺必要历史、返回 `Failed` 退避重试，绝不越级到 `H`）或最新 `H`。若库已 `Ready` 且 `allow_structure_replace == true`，直接调用恢复版 `applyStructureVersion(zk, T.version, T.metadata_str, T.columns_str, /*allow_equal_version=*/ true, recovery_cas_cond)`：
         - 在 `:1195` **保留 `current_metadata->getMetadataVersion() > version` 的禁止倒退保护**，仅在 `allow_equal_version == true` 时放行 `== version`（用于 `T == L` 或初值 `0` 替换未证实 `.sql`）；
         - 落盘 `.sql` 并 M2 CAS 补写 `replicas/<r>/metadata_version = T.version`，返回 `Resolved`。
         - 若落盘 `.sql` 成功但 Keeper CAS 失败，`tryStartup()` 返回失败保持未激活，下一轮重进时本地 `.sql` 已等于 `T`，自然匹配成功并仅补写 Keeper 节点。
4. **后续激活不变**：`Resolved` 后立即按原顺序走 `activateReplica()` → `parts_updater.updateFromKeeper(true)` → `parts_loaded_once = true` → `setNotReadonly()` → 启动后台任务；**不等 `T`（`v_stop`）的数据阶段完成**，单在线副本即可执行 M1。已加载过分片的重启（`parts_loaded_once == true`）沿用原有可读快照，绝不人为重置 `parts_loaded_once`。
5. **验收**：按 openai 最终稿第 ③.5 条补齐 `async_load_databases=1` + 同库多表 + 受限调度池槽位、运行中 `ATTACH DATABASE` 与停机测试，以及 `L=0`/本地 `v2`/`H=3` 写新 `a=77`、唯一在线 `v_stop`、写盘后 CAS 失败再恢复 3 组场景。
