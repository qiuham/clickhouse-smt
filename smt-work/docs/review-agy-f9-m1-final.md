# F9 M1 最终定案（agy）：选定方案 A（延后激活）

- **对照文件**：[review-openai-f9-m1-converge.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-f9-m1-converge.md)、[review-agy-f9-m1-converge.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-f9-m1-converge.md)。
- **最终决定**：**明确选定方案 A（延后激活，`allow_structure_replace = !first_time`）作为唯一落地做法**，不采纳方案 B（`structure_version_uncertain` 标志 + 全引擎入口拦阻）。

---

## 一、为什么明确选 A 不选 B

读完 openai 的 `review-openai-f9-m1-converge.md` 后，它第三节自己列出的“方案 B 必须拦阻的入口清单”恰恰证明了**方案 A 在安全性、简洁性和官方架构一致性上全面胜出**：

1. **单一根源封口 vs 枚举黑名单漏洞**：
   - 方案 B 在本地布局未证实的情况下强行完成了激活（Keeper 出现 `is_active`、`is_readonly = false`、`parts_loaded_once = true`、启动 `merge_worker`/`merge_coordinator`/全部 HTTP 端点），因此不得不把不确定状态泄漏到 **7+ 个文件、9+ 处业务热路径**（`write`、`assertWritableForAlter`、`getStorageSnapshot` 含预取跨界核对、`backupData`、跨表分区源、`MergeMutateTask`、协调者分配、且仍需持续审计 `totalRows`/对端拉取/未来新入口）；此外还必须特判 `applyStructure` `:1118-1122` 补写出口清标志、防旧会话晚到误清，稍有遗漏就会**永久拒写**。
   - 方案 A 直接复用 SMT/RMT 原生唯一的“未就绪”状态机（`is_readonly = true`、`parts_loaded_once = false`、不发布 `is_active`、不启任何后台写者和端点），**无需改动 `write`、`read`、`backup`、`MergeMutateTask`、`PartitionCommands` 等任何业务入口**，从根源上保证错误布局不可能流入读、写、合并、备份或对端拉取，也不造“已激活且非只读却全面报错拒服务”的第三状态。
2. **补写失败天然自愈**：
   - 在方案 A 中，若 `setTableStructure(T)` 落盘成功而 `publishReplicaMetadataVersion(T)` 遇 Keeper 错误失败，`tryStartup()` 直接返回 `false` 保持未激活；100ms 后下一轮重进 `loadReplicaFromKeeper`，此时本地 `.sql` **已是 `T`**，正常匹配成功并完成 M2 CAS 补写即激活，无需任何清标志特判，绝对不会永久拒写。
3. **代码量小一个量级**：
   - 方案 A 只动 3 个紧邻文件（`StorageSharedMergeTree.cpp`、`SharedMergeTreeMutations.{h,cpp}`、`SharedMergeTreeRestartingThread.cpp`），完全局限在启动恢复路径内。

---

## 二、逐条回应 openai 对方案 A 的两点质疑

### 质疑 1：挂死风险（`M:1106` `!parts_loaded_once` 早退导致死循环）

- **回应**：openai 在写 `review-openai-f9-m1-converge.md` 时尚未看到我上一轮的收敛稿，他反驳的是“下一轮原样调用 `applyStructure()`”。
- **方案 A 根本不走 `applyStructure()`（`SharedMergeTreeMutations.cpp:1106`）**：在 `loadReplicaFromKeeper(zk, allow_structure_replace)` → `restoreMetadataVersionAfterRestart(..., allow_structure_replace)` 中，当未匹配且 `allow_structure_replace == true` 时，**直接调用 `applyStructureVersion(zk, T.version, T.metadata_str, T.columns_str, /*force_replace=*/ true, recovery_cas_cond)`**，不经过 `M:1106` 的 `!parts_loaded_once` 检查，也不提前伪造 `parts_loaded_once = true`。落盘并 CAS 补写成功后，紧接着在同一轮 `tryStartup()` 内按原顺序执行 `activateReplica()` → `parts_updater.updateFromKeeper(true)` → `parts_loaded_once = true` → `setNotReadonly()`，**完全不存在死循环**。

### 质疑 2：锁序风险（`DatabaseOrdinary.cpp:789-799,883` `waitDatabaseStarted`）

- **回应**：逐条核对源码（`SharedMergeTreeRestartingThread.cpp:107-136,202,259`、`DatabaseOrdinary.cpp:789-815,883`、`Server.cpp:3730,4040`），方案 A 的锁序与现有代码（及方案 B）**完全等价，不存在新增死锁**：
  1. **本表启动循环等待已彻底断开**：构造期（`StorageSharedMergeTree.cpp:264`）与首轮激活（`first_time == true`，此时 `StorageSharedMergeTree::startup()` 正卡在 `startup_event.tryWait`）均传 `allow_structure_replace = false`，绝不调用 `DatabaseOrdinary::alterTable`。首轮返回 `false` 后，`RestartingThread::run()`（`:129-135`）立即触发 `startup_event.set(); first_time = false;`，本表 `startup()` 随即返回，且运行时 `ATTACH TABLE` 也会释放外层 DDL 锁。
  2. **第 2 轮（`!first_time`）锁序无环**：第 2 轮运行在 `BackgroundSchedulePool` 上，持本表 `restart_mutex → apply_structure_mutex → table_lock → alter_lock` 调用 `DatabaseOrdinary::alterTable() → waitDatabaseStarted()`：
     - 同库其他表的 `startup()` 绝不会申请本表的 `restart_mutex` / `apply_structure_mutex` / `table_lock` / `alter_lock`，**无跨表锁环**；
     - 若启动中途触发关机，`DatabaseOrdinary::stopLoading()`（`DatabaseOrdinary.cpp:801-815`）先取消 `startup_database_task` 解除 `waitDatabaseStarted()` 阻塞，之后 `DatabaseCatalog::shutdown()` 才调本表 `shutdown()` 申请 `restart_mutex`，**无停机锁环**；
     - 对比方案 B：方案 B 在本表 `startup()` 返回后同样立刻在 `BackgroundSchedulePool`（`SharedMergeTreePartsUpdater.cpp:184`）上调用 `applyStructure() → DatabaseOrdinary::alterTable() → waitDatabaseStarted()`，两者等待 `waitDatabaseStarted()` 的时机和线程池完全相同。
  3. **修正我上一轮收敛稿的一处细节**：核 `programs/server/Server.cpp:4040`，`setServerCompletelyStarted()` 仅在 `clickhouse-server` 入口调用（`clickhouse-local` / 单测不会置位），且 `async_load_databases = true` 时它本就早于后台建库完成，因此**去掉 `isServerCompletelyStarted()` 条件**，放行条件统一简化为纯 **`allow_structure_replace = !first_time`**——既覆盖 `clickhouse-server`、运行时 `ATTACH TABLE`、`SYSTEM RESTART REPLICA`/会话过期（`first_time` 已为 `false`，当轮同步完成），也兼容 `clickhouse-local` 与单测。

---

## 三、方案 A 最终实施清单（定稿，含 M2/M3）

1. **`loadReplicaFromKeeper(zk, bool allow_structure_replace)`**（`StorageSharedMergeTree.cpp:264,594-658`）：
   - 构造调用传 `false`；`SharedMergeTreeRestartingThread::tryStartup()`（`:222`）传 `!first_time`。
   - `:643` 用 `tryGet(..., &version_stat)` 同步取出 `(version, czxid)`，连同 `:603` 的 `replica_stat.czxid` 一起传入 `restoreMetadataVersionAfterRestart`。若其返回 `false`，`loadReplicaFromKeeper` 返回 `std::nullopt`（不赋 `has_metadata_in_zookeeper`、不激活）。
2. **`SharedMergeTreeRestartingThread::run()`**：
   - 首轮延后（或延后恢复等待）保持 `is_readonly = true`、`parts_loaded_once = false`、不发布 `is_active`，正常执行 `:129-135` 的 `startup_event.set(); first_time = false;`，并用固定 `100ms` 调度重试（不把预期首轮延后计入指数退避）。
3. **`restoreMetadataVersionAfterRestart(...) -> bool`**（`SharedMergeTreeMutations.cpp:1026-1098`）：
   - 入口加 `std::lock_guard apply_lock(apply_structure_mutex);`；先 `update(zk, {})`；在 `mutex` 内拷贝值快照 `{SharedMergeTreeMutationEntryPtr entry; bool is_done;}`（**M3**），锁外绝不读 `status->is_done`。
   - **情形 1（`earlier_unfinished`：存在 `alter_version <= L && !is_done && !is_killed`）**：
     - 若存在 `alter_version == L` 且 `!metadata_str.empty()` 的条目：匹配本地结构则返回 `true`（直接以 `L` 激活，不卡写入）；不匹配则设目标 `T = (L, entry.metadata_str, entry.columns_str)` 进替换分支。
     - 若仅有 `< L` 的未完成条目：`.sql` 不可能越过 `L`，以 `L` 返回 `true` 激活（不等 `H`）。
   - **情形 2（`!earlier_unfinished`）**：按升序比对 `(L, H]`，首个匹配即停，遇首个未完成未 killed 的 `v_stop` 比对自身后截停；均不匹配且未截停再比对最新 `H`。
     - **匹配成功**：设内存版本为 `restored_version`，调带 **M2 CAS**（`replica_path` 的 `replica_stat.czxid`、`metadata_version` 的 `(version_stat.version, version_stat.czxid)`，及未激活断言）的 `publishReplicaMetadataVersion`，返回 `true`。
     - **匹配失败**：确定本轮可达目标 `T`（截停则 `T = v_stop`，若其 `metadata_str` 缺失则返回 `false` 退避重试；未截停则 `T = H`）：
       - `allow_structure_replace == false`：不改 `in_memory_metadata`、不写 Keeper，直接返回 `false`。
       - `allow_structure_replace == true`：直接调用 `applyStructureVersion(zk, T.version, T.metadata_str, T.columns_str, /*force_replace=*/ true, recovery_cas_cond)`（`force_replace = true` 绕过 `:1195` 的 `>= version` 早退），落盘本地 `.sql` 并 M2 CAS 补写节点为 `T.version`，返回 `true`（不等 `v_stop` 数据阶段完成即可激活并启动 `merge_worker`）。
4. **验收条件不变**：完整采纳 openai 第四节的 3 组验收场景（`L=0`/本地 `v2`/`H=3` 写新 `a=77` 且旧 `a` 不复活；`setTableStructure` 后首次 publish 失败重试自愈；唯一在线副本 `L < v_stop < H` 与 `L = v_stop < H` 激活并推进数据阶段）。
