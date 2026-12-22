# 全项目审查修复计划评审（第 4 轮）

- 评审对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 第七节（F9 修订）。
- 核实方式：只读对照 `ClickHouse-official`（`smt-official` 分支 `HEAD 66c851b3b`）源码。
- **总体结论：不放行（方向正确、彻底删掉块转换很干净，但第七节新引入了 2 处会直接触发 `LOGICAL_ERROR` 崩溃或崩溃重启后静默丢数据的阻塞漏洞 B1–B2，以及 1 处 `createReplica` 实现细节 B3；补清即可放行）。**

---

## 一、必须改的阻塞项（2 项，另附 1 处实现细节）

### B1（严重：正常并发 `INSERT + ALTER` 会直接触发 `LOGICAL_ERROR` 崩 debug 版）：写入取结构快照与登记之间存在未保护窗口，且 `publishReplicaMetadataVersion` 缺少与登记的锁同步
- **位置**：`plan.md:99-101`；对照 `src/Storages/StorageSharedMergeTree.cpp:1400-1412`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1003-1008, 1089-1117`。
- **方面**：1（并发竞态 / `LOGICAL_ERROR` 崩溃 / 活锁风险）
- **触发序列（两条均可稳定命中）**：
  1. **调用前窗口**：`InterpreterInsertQuery`（以及异步插入、MV）在调用 `StorageSharedMergeTree::write(..., metadata_snapshot, ...)`（`StorageSharedMergeTree.cpp:1400`）**之前**就已经取好 `metadata_snapshot (v0)`。若在此空档内 `applyStructureVersion` 将本地升至 `v1`、见登记表为空并把 `replicas/<r>/metadata_version` 写成 `"1"`，随后 `write()` 才把 `v0` 放进 `std::multiset`——为时已晚！按 `plan.md:101`，提交时读到 `节点值 (1) > 分片版本 (0)` 直接抛 **`LOGICAL_ERROR`**（debug/sanitizer 崩服，release 报内部错误）。
  2. **check-then-act 窗口**：即便 `write()` 在 `applyStructureVersion` 更新内存前取到 `v0`，若 `publishReplicaMetadataVersion` 先读 `multiset`（空）放锁、随后 `write()` 登记 `v0`、再后 `publishReplicaMetadataVersion` 发 `Set("1")` 到 Keeper，同样把节点推过 `v0` 并触发 `LOGICAL_ERROR`。
  3. **空写活锁隐患**：`applyStructure()`（`SharedMergeTreeMutations.cpp:1003-1008`）每轮检查 `published_replica_metadata_version < local_version` 都会调 `publishReplicaMetadataVersion`。若 `min(local_version, min_in_flight) <= published_replica_metadata_version` 时仍发 `Set(replicas/<r>/metadata_version, "0")` 到 Keeper，会每轮推高该节点 `stat.version`，让在途 `v0` 写入的 `CheckStat` 反复 `ZBADVERSION`；且 `published_replica_metadata_version` 启动时若未按 Keeper 实际值初始化（保留 `-1`），首轮同样会空写。
- **必须改法**：
  1. 用同一把 `in_flight_writes_mutex` 保护 `in_flight_write_versions`（`std::multiset<Int32>`）与 `max_target_published_version`（按 Keeper `replicas/<r>/metadata_version` 在 `createReplica`/`loadReplicaFromKeeper` 初始化，并与 `published_replica_metadata_version` 同步）：
     - **`publishReplicaMetadataVersion`**（在 `apply_structure_mutex` 串行下）：先锁 `in_flight_writes_mutex`，算 `target = min(local_version, min_in_flight_or_max)`；**若 `target <= published_replica_metadata_version` 直接放锁返回（不发 Keeper `Set`）**；否则**在放锁前**更新 `max_target_published_version = std::max(max_target_published_version, target)`，放锁后再写 Keeper，成功后更新 `published_replica_metadata_version = target`。
     - **`StorageSharedMergeTree::write()` 构造 `SharedMergeTreeSink` 时**：先锁 `in_flight_writes_mutex`，检查 `v = metadata_snapshot->getMetadataVersion()`；**若 `v < max_target_published_version`**，说明 `InterpreterInsertQuery` 取快照后结构已被发布推进，不能安全登记，放锁直接抛**可重试错误 `ErrorCodes::ABORTED`**（绝不抛 `LOGICAL_ERROR`）；否则插入 `v`（RAII 守卫）后再放锁。登记成功之后再看 `节点值 > 分片版本` 才是真正的 `LOGICAL_ERROR`。
     - **`StorageSharedMergeTree::updateLightweight()`**：在调用 `updateLightweightImpl()` **之前**锁 `in_flight_writes_mutex`，读 `local_v = getInMemoryMetadataPtr(getContext(), true)->getMetadataVersion()` 并登记 `local_v`（因为 `setTableStructure` 永远先于 `publishReplicaMetadataVersion`，`local_v >= max_target_published_version` 恒成立，补丁写入零登记空档），后续补丁 `PartRecord.metadata_version` 用实际产出补丁的 `part->getMetadataVersion()`（必 `>= local_v`）。
  2. **RAII 注销唤醒**：守卫析构移除 `v` 后，若最小在途版本上升（或集合清空）且 `published_replica_metadata_version < local_version`，**立刻调 `storage.parts_updater.trigger()`**，否则 `alter_sync = 2/3` 在写入结束后会白等一整个 `parts_updater` 空闲周期。

### B2（严重：崩溃重启后本地 `.sql` 与 `metadata_version` 错配，导致静默丢数据！）：推迟前推放大了 `loadReplicaFromKeeper` 的旧假设漏洞
- **位置**：`plan.md:99`；对照 `src/Storages/StorageSharedMergeTree.cpp:616-636`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:991`。
- **方面**：1（崩溃恢复 / 静默数据丢失）
- **触发序列**：
  1. 副本 `R` 上有一条长 `v0` 写入在途；其间发生 `ALTER TABLE t RENAME COLUMN a TO b`（`v0 -> v1`）。
  2. `applyStructureVersion` 立即把本地磁盘 `t.sql` 改写成 `v1`（列已是 `b`），但按第七节规则把 Keeper `replicas/R/metadata_version` 留在 `"0"`。
  3. 此时 `R` 崩溃（`kill -9`）或 `SYSTEM RESTART REPLICA` 重启。
  4. 重启走 `loadReplicaFromKeeper()`（`StorageSharedMergeTree.cpp:624-631`）：读到 `replica_version = 0 < keeper_metadata_stat.version = 1`，**盲目把磁盘上已是 `v1`（列 `b`）的 `metadata_snapshot` 标成 `metadata_version = 0`**！
  5. 首次激活时 `applyStructure()` 要等 `parts_loaded_once` 后才由 `parts_updater` 执行（`SharedMergeTreeMutations.cpp:991`）。此前若收到 `INSERT INTO t (k, b) VALUES (1, 42)`，落盘分片物理上是列 **`b`** 却打了 **`metadata_version = 0`**！
  6. 后续 `SELECT b` 套用 `RENAME a TO b`（`alter_version 1 > 0`），去分片里找不存在的 `a`，**静默读出默认值 `0`，数据永久丢失**！
- **必须改法（零新 Keeper 节点）**：
  - 修改 `loadReplicaFromKeeper()`（`StorageSharedMergeTree.cpp:626-636`）：当 `replica_version >= 0 && replica_version < keeper_metadata_stat.version` 时，**不能直接把本地 `.sql` 标成 `replica_version`**，必须先反查本地 `.sql` 实际对应哪个版本：
    1. 先用 `checkTableStructure` 的比对逻辑核对本地 `.sql` 是否已经等于 Keeper `{table}/metadata` + `{table}/columns`；若相等，本地版本就是 `keeper_metadata_stat.version`（崩溃发生在 `.sql` 已升到最新、节点因在途写入未前推期间）。
    2. 若不相等，再读 `mutations/` 中 `alter_version ∈ (replica_version, keeper_metadata_stat.version]` 且含 `metadata_str`/`columns_str` 的条目：若本地 `.sql` 与某条的 `(metadata_str, columns_str)` 匹配（例如 `M1 (v1)` 拦住了 `v2`，本地已升到 `v1`），则本地版本就是该 `alter_version`（按最高匹配或精确匹配）；
    3. 均不匹配时才说明本地 `.sql` 确实仍是 `replica_version`。
  - 随后重启完成后，因为原在途写入已随崩溃消失，`parts_updater` 首轮 `applyStructure()` 会把 `replicas/R/metadata_version` 补推到正确的本地版本。这样任何时刻崩溃重启都不会出现“`.sql` 是 `v1`、内存标 `v0`”的数据损坏。

---

## 二、其余内容复核与小修正

1. **第七节第 1 点（`createReplica` 加 `Check({table}/metadata, 读到的 version)`，`plan.md:96`）**：**方向放行，补 1 条实现约束（B3）**：
   - `StorageSharedMergeTree.cpp:731` 当前硬编码 `zkutil::getFailedOpIndex(code, responses) == 1` 来识别 `Create(replica_path)` 的 `ZNODEEXISTS`。插入 `Check({table}/metadata, version)` 后必须改为具名索引 `create_replica_idx` / `metadata_check_idx`，不可继续用硬编码 `1`。
   - `metadata_check_idx` 遇 `ZBADVERSION` 重读重试时须加次数上限（如 10 次），且每轮重调 `checkTableStructure(..., /*strict=*/ true)`（若并发 ALTER 导致列定义不兼容，立即抛 `INCOMPATIBLE_COLUMNS`，与 RMT 一致）。
   - 该 Check 同时数学闭环堵住了 `createReplica` 与 `truncate()` 的竞态（一旦 `v1` 存在，`{table}/metadata` 必 `>= v1`，绝不可能以 `v0` 注册新副本）。
2. **`plan.md:103` 代价文案小修正**：
   - 经核 `SharedMergeTreeAlterMutations.cpp:649-656`，`replication_wait_for_inactive_replica_timeout` 仅控制**离线**副本；在线副本被旧结构长写入拖住时，`alter_sync = 2/3` 等待受查询 `max_execution_time` / `KILL QUERY` 约束（而 `alter_sync = 1` 走 `waitForMetadataVersion` 检查本机内存版本，不受本机长写入阻塞）。写进偏离总账时请按此准确描述。
3. **整体评价**：只要补齐 B1（锁同步 + 登记前窗口报 `ABORTED` + 禁空写 + 注销触发 `parts_updater`）与 B2（`loadReplicaFromKeeper` 核对本地 `.sql` 真实版本），第七节方案**完全闭环、整段删掉自造的 `convertToCurrentStructure` / `waitForStructureChange` / `getAlterCommands`、零新 Keeper 节点**，是目前最干净、最贴近 RMT 写入语义的方案。
