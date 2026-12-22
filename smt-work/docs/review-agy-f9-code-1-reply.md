# F9 代码审查第 1 轮两家意见对齐回复（agy）

- **对照文件**：[review-agy-f9-code-1.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-f9-code-1.md)、[review-openai-f9-code-1.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-f9-code-1.md)。
- **对齐结论**：**openai 的 M1–M4 全部成立，完全采纳**（我第 1 轮漏查了这 4 处，其中 M2 写入端 `czxid` 之前放成了 S4，现同意一并升级为必须改）。连同我第 1 轮的故障点 M1，本轮共 **5 项必须改**。对故障点替代方案我**维持原推荐**（零改官方 `FailPoint.cpp`），理由和细节见第二节。

---

## 一、对 openai M1–M4 的逐条判定与改法意见

### M1 · 重启恢复 `matched == false` 时无条件标为 `L` 并放写 — **成立（必须改）**

- **核实**：反例完全成立。核 `SharedMergeTreeAlterMutations.cpp`、`SharedMergeTreeMutations.cpp:1058-1097,1106-1107,1163-1172`：
  - `L=0` (`id, a`) → `v1 DROP a`（已完成，有 `mutations/` 记录）→ `v2 ADD a DEFAULT 0`（纯结构无记录），R 在 `applyStructure` 写完 `v2` 本地 `.sql` 后、写 `replicas/R/metadata_version` 前崩溃；
  - 别副本再做纯结构 `v3 ADD z`，离线保护使 `v1 DROP a` 未截断；
  - R 重启后本地 `v2 (id, a)` 既不匹配 `v1 (id)` 也不匹配最新 `v3 (id, a, z)`，`matched == false`，代码直接把 `in_memory_metadata` 标成 `0`；首次启动 `applyStructure` 因 `!parts_loaded_once` 跳过，在首轮 `parts_updater` 追上之前若写入 `a=77`，分片记 `part_metadata_version = 0`（护栏因节点仍为 `0` 放行），后续按 `v3` 读取时会对其重套 `v1 DROP a`，导致新 `a=77` 静默丢失成默认值 `0`。
- **改法意见（简单、无死锁、不卡未完成 ALTER）**：
  1. 在 `SharedMergeTreeMutations` 增加 `std::atomic<bool> structure_version_uncertain{false}`。
  2. 在 `restoreMetadataVersionAfterRestart`（`SharedMergeTreeMutations.cpp:1058-1097`）中区分两种 `!matched`：
     - **`earlier_unfinished == true`**（存在 `alter_version <= replica_version` 且 `!is_done && !is_killed`）：已核全仓 `setTableStructure` 唯一调用点就是 `applyStructureVersion`（`SharedMergeTreeMutations.cpp:1204`），而 `applyStructure` 在 `:1154-1158` 遇到 `<= local_version` 的未完成 ALTER 绝不前进，因此本地 `.sql` 数学上不可能越过 `replica_version`，`structure_version_uncertain = false`，直接按 `replica_version` 正常工作（避免被早于 `L` 的未完成 ALTER 卡死写入）。
     - **`earlier_unfinished == false` 且 `!matched`**：本地 `.sql` 版本无法证明（可能是真 `L`，也可能是未落记录的纯结构中间版）。置 `structure_version_uncertain = true`，保留 `in_memory_metadata` 为 `replica_version` 且不推进节点。
  3. 当 `structure_version_uncertain.load()` 为 `true` 时：
     - 非首次激活（会话过期 / `SYSTEM RESTART REPLICA`，`parts_loaded_once == true`）：`RestartingThread::activate()` 在放写前本来就会调 `applyStructure()`，立即落盘 `v_stop` 或 `latest` 并清除标志，零影响。
     - 首次启动（`parts_loaded_once == false`）：不在激活线程同步 `alterTable`（避免 `waitDatabaseStarted` 死锁）；而在 `StorageSharedMergeTree::write()` 与 `updateLightweight()` 入口检查 `mutations.isStructureVersionUncertain()`，为 `true` 时触发 `parts_updater.trigger()` 并直接抛可重试 `ABORTED`（或 `TABLE_IS_READ_ONLY`）拒写。
     - 在 `applyStructureVersion()` 成功执行 `setTableStructure(...)` 与 `publishReplicaMetadataVersion(...)` 后，立刻 `structure_version_uncertain.store(false)`。核 `applyStructure()`（`:1135-1173`）：只要 `!earlier_unfinished && local_version < latest_version`，首轮必然选出 `next_alter (v_stop)` 或 `latest_version` 并立即落盘（不会等 `v_stop` 的数据阶段跑完），因此绝不挂死。
  4. 补测试：按 openai 所提序列（`L=0`，本地 `v2`，Keeper `H=3`，压住首次追赶），核不确定期间拒绝写入（或追赶完成后写入新 `a=77` 按 `v3` 读出 `77` 而非默认值 `0`）。

### M2 · 恢复补写 `Set(..., -1)` 未核副本实例，及写入端 `CheckStat` 未传 `czxid` — **成立（必须改）**

- **核实**：完全成立。核 `StorageSharedMergeTree.cpp:603,643,648,656` 与 `SharedMergeTreeMutations.cpp:1215-1227`：
  - `loadReplicaFromKeeper` 在创建 `is_active` 之前（且 `replica_czxid` 尚未赋值前）调用恢复补写；此时另一副本可 `DROP REPLICA` 并同名重建新副本（节点升至 `2`），旧恢复者的无版本 `Set(replica_path / "metadata_version", "1", -1)` 会把新副本节点倒退覆写为 `1`（并覆盖其 per-replica `metadata`/`columns` 镜像）。
  - 同时，我第 1 轮的 S4（`SharedMergeTreeSink.cpp:736`、`SharedMergeTreeSinkPatch.cpp:224` 已读到 `stat` 却传 `czxid = -1`）同意升级随本项一并修掉。
- **改法意见**：
  1. `loadReplicaFromKeeper` 在 `:643` 用 `tryGet(..., &replica_version_stat)` 取 `(version, czxid)`，把 `:603` 读到的 `replica_stat.czxid` 与 `replica_version_stat` 传入 `restoreMetadataVersionAfterRestart` → `publishReplicaMetadataVersion`。
  2. `publishReplicaMetadataVersion` 恢复补写 multi 必须同时附带：
     - `makeCheckStatRequest(replica_path, -1, expected_replica_czxid)`（绑定本副本实例）；
     - `makeCheckStatRequest(replica_path / "metadata_version", expected_version_stat.version, expected_version_stat.czxid)`（或把版本直接带在 `makeSetRequest` 上 + `CheckStat` 核 `czxid`）。
     冲突抛异常交重启线程重走验证，绝不无条件覆盖。（正常 `applyStructure` 路径调用 `publishReplicaMetadataVersion` 也顺手带上 `makeCheckStatRequest(replica_path, -1, storage.replica_czxid)`。）
  3. `SharedMergeTreeSink.cpp:736` 和 `SharedMergeTreeSinkPatch.cpp:224` 将 `CheckStat` 的 `czxid` 由 `-1` 改为 `stat.czxid`；并在 `ZBADVERSION` 重读时若 `new_stat.czxid != old_stat.czxid` 直接失败退出，不接纳同名重建的新节点。

### M3 · `restoreMetadataVersionAfterRestart` 锁外读可变 `status->is_done` 且未串行 `apply_structure_mutex` — **成立（必须改）**

- **核实**：完全成立。核 `SharedMergeTreeMutations.cpp:1035-1047,1074`：在 `mutex` 内只拷贝了 `StatusPtr`，解锁后在 `:1074` 直接读普通 `bool status->is_done`，而并发的 `updateImpl`（例如 `partialShutdown` 前已进入 `waitForMetadataVersion` 的查询）可在 `mutex` 下修改同一 `Status` 对象的 `is_done`，构成明确的 C++ 数据竞争（TSan UB），与第 1/2 批修过的 `truncate` 浅拷贝问题完全同类。
- **改法意见**：
  1. 在 `SharedMergeTreeMutations.cpp:1036` 的 `mutex` 锁内，把候选条目拷贝为值快照结构 `struct AlterSnapshot { SharedMergeTreeMutationEntryPtr entry; bool is_done; };`（`*entry` 创建后不可变），锁外只读值拷贝 `item.is_done`，彻底消除数据竞争。
  2. 在 `restoreMetadataVersionAfterRestart` 入口加 `std::lock_guard apply_lock(apply_structure_mutex);`（核锁顺序：与 `applyStructure` 一致均为 `apply_structure_mutex → update_mutex → mutex`，无死锁风险），且不持 `mutex` 做 Keeper I/O。

### M4 · INSERT 重试上限未终止外层 `retryLoop`；补丁最后一次冲突不复核且分区重算前未复核结构 — **成立（必须改）**

- **核实**：两处均经源码核实完全成立：
  1. **普通 INSERT**（`SharedMergeTreeSink.cpp:875-880` + `src/Common/ZooKeeper/ZooKeeperRetries.h:119-132,159,191-226`）：`++structure_guard_retries > insert_keeper_max_retries` 后只调 `retries_ctl.setUserError(...)` + `return`，没有调 `retries_ctl.stopRetries()`。`setUserError` 只让 `total_failures` 加 1，外层 `canTry()` 仅在 `total_failures > max_retries` 时停止，因此 `max_retries = N` 最多会跑 `(N + 1)²` 次发送（如 `N = 1` 发 4 次、默认 `N = 20` 最多发 441 次）。
  2. **补丁发布**（`SharedMergeTreeSinkPatch.cpp:358-370,482-491`）：
     - `while` 条件把 `structure_guard_retries < insert_keeper_max_retries` 写在重读前面，导致 `insert_keeper_max_retries == 0` 或最后一次重发遇 `ZBADVERSION` 时根本不进循环复核新版本，直接落到 `:487` 抛原始 `KeeperMultiException(ZBADVERSION)` 而非指定结构 `ABORTED` 文案。
     - 当分区命令（索引 0：`alter_partition_version`）与 `ALTER`（索引 1：`metadata_version`）同时变化时，Keeper 返回 `failed_idx == 0`，`:483-491` 会直接进入 `retryLightweightUpdateOnce` 按新结构重算，违背“补丁遇结构变化直接 ABORTED 不重算”的合同。
- **改法意见**：
  1. `SharedMergeTreeSink.cpp:877-879`：耗尽预算时同时调用 `retries_ctl.stopRetries();`（或直接 `throw Exception(...)` 穿出 `retryLoop`，外层 `catch` 因 `state.publish == NotSent` 照常清理锁/注册/盘事务）。
  2. `SharedMergeTreeSinkPatch.cpp:358-370`：改为先判 `code == ZBADVERSION && failed_idx == metadata_check_idx` → 必先调 `read_replica_metadata_version()`，若 `> holder.metadata_version`（或 `czxid` 变更）立即 `abort_for_structure_change()` 抛 `ABORTED`；**只有版本仍 `<= holder.metadata_version` 需要重发时**才检查 `++structure_guard_retries > max_retries`（超限则清理对象并抛错跳出），确保预算 `0` 与末次冲突均精确分类。
  3. `SharedMergeTreeSinkPatch.cpp:488`（`remove_uncommitted_parts()` 之后、`retryLightweightUpdateOnce` 之前）：补 2 行复核，若当前 `replicas/<r>/metadata_version > holder.metadata_version` 直接调用 `storage.throwStructureChangedDuringInsert()`，不再进入重算。

---

## 二、对两个新增故障点及替代方案的回复（维持零改 `FailPoint.cpp`）

首先，两家在核心原则上**完全一致**：`src/Common/FailPoint.cpp:75-76` 新增的 `smt_lightweight_update_sleep_before_publish`、`smt_create_replica_sleep_before_registration` 没有官方依据，**未经用户明确批准不得直接合入官方 `FailPoint.cpp`**。

就用户询问的各替代方案逐一说明：

1. **`smt_lightweight_update_sleep_after_block_allocation`（`LightweightUpdate.cpp:184`）**：**同意 openai，不能替代**。它在 `updateLightweightImpl` 取快照前触发，我第 1 轮也没有建议拿它替代。
2. **用官方已注册的 `ONCE(smt_sleep_in_constructor)`（`src/Common/FailPoint.cpp:65`）替换 `smt_create_replica_sleep_before_registration`（`StorageSharedMergeTree.cpp:771`）**：**维持推荐，可直接用**。
   - openai 提到“`smt_sleep_in_constructor` 在本版本 `src/` 只注册未使用、找不到实际调用点”，这是因为官方 `StorageSharedMergeTree` 本身是闭源的——`FailPoint.cpp` 里**所有** `smt_*` 故障点在开源 `src/` 中都只有注册、没有调用点，其调用点本来就在我们复刻的 `StorageSharedMergeTree` 里。
   - 核 `StorageSharedMergeTree.cpp:257 → 589 → 730`：`createReplica()` 的唯一调用链就是 `StorageSharedMergeTree` 构造函数（`CREATE TABLE` 分支），且 `git grep smt_sleep_in_constructor tests/` 为 0 处（无任何官方测试依赖它在构造函数的其他特定行）。因此把 `StorageSharedMergeTree.cpp:771` 直接挂到官方已注册的 `FailPoints::smt_sleep_in_constructor`，既符合名字语义（在 SMT 构造函数内暂停），又保持官方 `src/Common/FailPoint.cpp` **零改动**。
3. **补丁发布前暂停（`SharedMergeTreeSinkPatch.cpp:213`）替换 `smt_lightweight_update_sleep_before_publish`**：**维持推荐（首选 SQL `sleepEachRow`，备选复用官方 `smt_add_part_sleep_after_add_before_commit`）**。
   - **首选（纯 SQL，零代码故障点）**：核 `MergeTreeData.cpp:12548-12620`，`updateLightweightImpl()` 先捕获 `base_metadata_version`（`v0`），再构建 `MutationsInterpreter` 管线执行 `UPDATE ... SET` 表达式，最后才进入 `SharedMergeTreeSinkPatch::onFinish()` 发布。因此测试里只需写 `UPDATE d.p9 SET c1 = c1 + 1 + toUInt64(sleepEachRow(2)) WHERE k = 1`（或单行 `sleep(2)`），即可确定性在“快照 `v0` 已固定后、发布到 Keeper 前”的窗口内并发完成 `ALTER`，完全不需要任何代码故障点。
   - **备选（复用官方已注册故障点）**：官方 `src/Common/FailPoint.cpp:64` 已有 `ONCE(smt_add_part_sleep_after_add_before_commit)`，语义是“分片已写完盘层、提交 Keeper 记录前暂停”，与 `SharedMergeTreeSinkPatch.cpp:213`（盘层 `commitTransaction()` 已完成、发布 Keeper multi 之前）完全同义；且是默认关闭的 `ONCE` 故障点，只在测试里显式开启，不会干扰其他测试。
   - 若用户仍决定批准在 `FailPoint.cpp` 新增两个自定义测试点，则按偏离登记即可；但既然有零改官方文件的干净方案，建议优先撤销 `FailPoint.cpp` 改动。

---

## 三、对测试缺口的补充对齐

同意 openai 第三节第 8 点的测试补强建议，改完 M1–M4 与故障点后建议一并补进 `fixfull_test.sh`：
1. 补 **M1 回归**：`L=0`、本地 `.sql` 处于未记录的纯结构中间版 `v2 (id, a)`（经 `v1 DROP a` + `v2 ADD a`）、Keeper `H=3`，核重启后不会标 `0` 放写把新 `a` 丢成默认值；
2. 补 **M2 回归**（或在现有恢复用例核 `kc set` 退出码、限定表名/本次启动日志、并补测 `v0` 不匹配 `v_stop` 却匹配 `v2` 时不得越过 `v_stop`）；
3. 补 **M4 回归**：`insert_keeper_max_retries=0` 与 `=1` 下，普通 INSERT 与补丁发布遇结构升版时均精确返回指定 `ABORTED` 文案且不超额发送。
