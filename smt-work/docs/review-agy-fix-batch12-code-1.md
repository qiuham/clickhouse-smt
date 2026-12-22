# 全项目修复第 1、2 批代码审查报告（第 1 轮）

- 审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，基于 `66c851b3b` 的 20 个未提交改动文件，同步对照 `/home/ham/work-clickhouse-smt/docs/2026-12-20-fix-batch12.diff`，1430 行；不含 F9）。
- 对照文档：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md`（第一至十四节）、`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan-detail.md`。
- 审查方式：只读逐行核对 diff 与相关官方基线代码，未修改任何源码。
- **总体结论：不放行（2 处必须改 M1–M2，均为 ≤10 行小修，改完即可放行；另附 4 条建议 S1–S4，其余 F1–F8、F10–F20、S1–S4 主体逻辑全部扎实准确）。**

---

## 一、必须改（2 处）

### M1（F3b，`clearOldMemoIds`）：有符号 `Int64` 溢出 UB，大保留期会反向删光所有活跃记忆桶
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:1008-1015`（diff `:1008-1015`）。
- **方面**：1（逻辑漏洞 / 边界情况 / C++ UB）
- **触发场景**：`shared_merge_tree_memo_ids_remove_timeout_seconds` 为无上限的 `MergeTreeSettingsInt64`。当其被设为极大值（例如 fuzzer、`random_merge_tree_settings` 或运维试图用大数关闭清理）时：
  - `(MEMO_BUCKET_SECONDS + std::max<Int64>(0, remove_timeout_seconds)) * 1000` 及后续 `bucket.stat.ctime + keep_ms` 均会发生有符号 `Int64` 溢出（C++ 未定义行为，UBSan 下直接崩服）；
  - 溢出折返为负数后，`bucket.stat.ctime + keep_ms > now` 恒为 `false`，清理器会把**所有当前活跃的 `open` 记忆桶当场全部关闭并删除**，导致正在写入的 INSERT 报 `clock skew?` / `UNKNOWN_STATUS_OF_INSERT`。
- **建议改法**：改用无符号 `UInt64` 与差值比较并做上限早返回：
  ```cpp
  const UInt64 timeout_s = static_cast<UInt64>(std::max<Int64>(0, remove_timeout_seconds));
  const UInt64 session_ms = static_cast<UInt64>(zookeeper->getSessionTimeoutMS());
  if (timeout_s >= (std::numeric_limits<UInt64>::max() - session_ms) / 1000 - MEMO_BUCKET_SECONDS)
      return 0;
  const UInt64 keep_ms = (static_cast<UInt64>(MEMO_BUCKET_SECONDS) + timeout_s) * 1000 + session_ms;
  ...
  if (now <= bucket.stat.ctime || static_cast<UInt64>(now - bucket.stat.ctime) < keep_ms)
      continue;
  ```

### M2（F20，`unregisterPartInProgress`）：`noexcept` 函数内未捕获异常调用 `parts_updater.trigger()`，抛异常会直接 `std::terminate`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:114-122`（diff `:357-368`）。
- **方面**：1（异常路径 / `noexcept` 崩溃风险）
- **触发场景**：`SharedMergeTreeMergeMutateTask::unregisterPartInProgress()` 声明为 `noexcept`（且在 `cancel()` 和析构路径被调用），函数末尾直接调用非 `noexcept` 的 `storage.parts_updater.trigger()` → `BackgroundSchedulePoolTaskInfo::schedule()` → `scheduleImpl()`（已核 `src/Core/BackgroundSchedulePool.cpp:267-271`，内部 `pool_ptr->scheduleTask(*this)` 有可能因 `MEMORY_LIMIT_EXCEEDED` / 内存分配失败抛出异常并向外重抛）。一旦在内存紧张或取消路径中抛出异常，因外层 `noexcept` 会直接触发 `std::terminate()` 杀死整台服务器。
- **建议改法**：在 `unregisterPartInProgress()` 中将 `storage.parts_updater.trigger();` 包在 `try { ... } catch (...) { tryLogCurrentException(storage.log.load(), "Failed to trigger parts updater after unregistering part in progress"); }` 内。

---

## 二、建议（4 处，非阻塞）

### S1（F1，`Context::reloadZooKeeperIfChanged`）：`SCOPE_EXIT` 内 `finalize` 建议包 `try/catch`，并补齐 F1 自动测试
- **位置**：`src/Interpreters/Context.cpp:6633-6640`（diff `:42-45`）；测试见 `plan.md:162`、`detail.md:129-141`。
- **触发场景**：若 `reloadZooKeeperIfChangedImpl` 已抛出异常进入栈展开，此时 `SCOPE_EXIT` 里的 `zk->finalize("Config changed")` 若再抛出异常（如内存不足）会触发 `std::terminate`。另外 F1 目前尚无自动测试覆盖（包括原 B1 “改无关配置不重启池表”与“切 Keeper 地址恢复”）。
- **建议改法**：`SCOPE_EXIT` 内循环体加 `try/catch`；在 `test/step11-leader/` 或 `test/fix-full/` 补齐 F1 最小自动测试（至少覆盖改无关配置不重启池表 + 切地址恢复）。

### S2（F3b，`clearOldMemoIds`）：`getFailedOpIndex` 调用前增加 `!responses.empty()` 防护
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:1051`（diff `:1051`）。
- **触发场景**：已核 `src/Common/ZooKeeper/ZooKeeper.cpp:2011`，`getFailedOpIndex` 遇空 `responses` 会直接抛 `LOGICAL_ERROR`。虽然正常路径下 `tryMulti` 硬件错误会先抛出、用户错误会填 `responses`，加 `!responses.empty() && zkutil::getFailedOpIndex(code, responses) == 0` 成本为零且更稳健。
- **建议改法**：改为 `if (!responses.empty() && zkutil::getFailedOpIndex(code, responses) == 0) break;`。

### S3（F18，`SharedMergeTreeMergeMutateTask::commit`）：已提交合并后的缓存预热建议包 `try/catch`
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:615-626`（diff `:403-413`）。
- **触发场景**：Keeper 提交与本地 `transaction.commit()` 均已成功，合并结果已经进入本地 Active 集合；若随后 `addMarksToCache` 或 `part->moveIndexToCache` 因内存限制等抛异常，会跳过 `:627` 的 `write_part_log({})` 并让上层把一次已提交成功的合并记为失败（虽然官方 `MergeFromLogEntryTask.cpp:497-508` 也未包 `try/catch`）。
- **建议改法**：用 `try/catch` 包住 `:615-626`，失败只记 Warning 日志，不中断成功合并的收尾日志与收尾步骤。

### S4（F11 / F16 测试覆盖与 F19 对接 Batch 3 F9 的提醒）
- **位置**：`plan.md:183, 195`；`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:195-209`（diff `:457-463`）。
- **说明**：
  1. F11 压测中 `"went away while it was read"` 命中 0 次（仅验证无回归），F16 未单独测 `detached/` 同时存在覆盖者与被覆盖者的 `inactive_` 改名，建议后续补最小验证。
  2. 提醒第 3 批做 F9 窗口 1（把表级 ALTER 变更脱离 `entry.block_numbers` 独立建表级列表）时，同步让 F19 的 `finished_alters_for_counters` 改从表级 ALTER 列表取，避免空表/新建分区上的 `RENAME`/`MODIFY` 因 `counted == false` 被漏计。

---

## 三、逐项三方面审查结论（F1–F8、F10–F20、S1–S4）

| 编号 | 文件:行号 | 三方面审查结果（①逻辑/边界 ②官方路径 ③SMT 契合） | 结论 |
|---|---|---|---|
| F1 | `Context.cpp:6281-6308, 6627-6665`、`Context.h:1541-1547` | ① `zookeeper_mutex → zookeeper_pool_mutex` 锁序经核全文件一致无死锁，`unique_lock` 拿到池锁后立刻放主锁堵住 TOCTOU；`SCOPE_EXIT` 声明在 `lock_guard` 之前保证放锁后再 `finalize` 且主会话重建抛异常也清池；`++slot.generation` 严格单调。② 用主会话 `configChanged` 避开 `/pool_N` 误判，不改官方 `reloadZooKeeperIfChangedImpl`。③ 贴合 SMT 连接池语义。附 S1 | **放行（附 S1）** |
| F2 | `InterpreterSystemQuery.cpp:1480, 2304`、`SharedMergeTreePartitionCommands.cpp:1306, 1457` | ①② 改用官方 `castStorage<StorageSharedMergeTree>(..., DeferredTable::Load)`；已核 `MergeTreeData.cpp:11386` 自动解包代理且 RMT `:9592-9597` 同样对原 `StoragePtr` 拿锁取元数据。③ 无问题 | **放行** |
| F3a | `OutdatedPartsQuorumThread.{h,cpp}:145-150, 401-425` | ① 非 leader 与 `stop()`（`deactivate()` 后）均清缓存；独立 `try/catch`，位于 `outdated_parts_check` 早返回前。② 直接复用官方 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`。③ 放进 `OutdatedPartsQuorumThread` 复用 `cleanup_delay_period` 与 `STOP CLEANUP` 很契合 SMT | **放行** |
| F3b | `SharedMergeTreeSink.{h,cpp}:82, 968-1069`、`OutdatedPartsQuorumThread.cpp:416-425` | ① 关桶 `CheckStat(version, czxid) + Set(closed)`、分批删子节点带关闭实例核对、删桶带关闭实例核对，与 `resolve_unknown_outcome` 先 M 后 B 闭环；**但 `:1008-1015` 有有符号 `Int64` 溢出 UB（M1）**。② 纯 Keeper `ctime` 对齐 `clearOldBlocks`。③ 契合 SMT 记忆桶协议 | **必须改（M1，附 S2）** |
| F4 | `StorageSystemSharedMergeTreeOutdatedParts.cpp:35`、`StorageSystemSharedMergeTreeCondemnedParts.cpp:36` | ①②③ `fillData` 首行加 `Coordination::setCurrentComponent`，符合 `enforce_keeper_component_tracking` | **放行** |
| F5 | `StorageSharedMergeTree.h:526`、`SharedMergeTreeRestartingThread.cpp:131, 382, 390` | ①②③ `is_readonly_metric_set` 改为 `std::atomic<bool>`，三处改为 `.exchange(...)`，消除数据竞争 | **放行** |
| F6 | `StorageSharedMergeTree.cpp:971-988` | ①② 照 RMT `StorageReplicatedMergeTree.cpp:5987-5999` 在 `flush_and_shutdown_mutex` 下 `try_lock` 循环 + 停机检查后再订阅，停机返回不抛。③ 契合 SMT | **放行** |
| F7 | `StorageSharedMergeTree.cpp:1256-1315` | ① 先判更新器 fetch/applied 视图、再查本地分片表，与 `switchPartition` 先入本地表后清 fetch 对偶，彻底关闭空档。②③ 契合 SMT 视图切换协议 | **放行** |
| F8 | `SharedMergeTreeMutations.cpp:270, 288-295, 331-340` | ① 4 个被 `noteFailure` 并发写的字符串字段移进 `mutex` 从 `by_znode` 拷贝；`is_done`/`finish_time` 仅由 `update_mutex` 串行写，锁外继承无竞态。②③ 干净 | **放行** |
| F10 | `SharedMergeTreeAlterMutations.cpp:453, 513-521` | ① 两处均 `bypass_metadata_cache = true`，等待后同时核结构版本（对 `entry_metadata_version`）、`comment` 和 `settings_changes`（对 `current_metadata`），冲突抛 `CANNOT_ASSIGN_ALTER`。② 对齐 RMT。③ 契合 SMT | **放行** |
| F11 | `SharedMergeTreePartitionCommands.cpp:445-489, 939-945, 989, 1354-1360, 1451, 1496-1502, 1566` | ① `readSourceParts` 改返回 `std::optional`，区分分区不存在（空 vector）与列出后记录 `ZNONODE`（`nullopt`），硬件错误抛出；全部 3 个调用方在 `clearDeduplicationHashes` 之前 `countRetry(); continue;`，上限 `MAX_RETRIES=1000` 报 `ABORTED`。②③ 契合 SMT | **放行（附 S4）** |
| F12 | `ReduceBlockingPartsTask.{h,cpp}:131-150, 257-276`、`SharedMergeTreePartitionCommands.cpp:1163-1194`、`StorageSharedMergeTree.{h,cpp}:215, 485-496` | ① `findNonEmptyPatchPartition` 一次 `getChildren(parts, &parts_root_stat)` 再扫 `parts/patch-*-<p>` 与 `block_numbers/patch-*-<p>`；`cleanupEmptyPartitions` 跳过非空补丁分区，`forgetPartition` 报 `CANNOT_FORGET_PARTITION`；两处删除 multi 均带 `CheckStat(parts, version, cversion)` 且 `forgetPartition` 把 `ZBADVERSION` 纳入重试。（注：虽未另加 `block_numbers` 根 `cversion` 校验，但 `LightweightUpdate` 必持 `block_numbers/<p>` 锁直到发补丁同时 `Set(parts)`，故 `Remove(block_numbers/<p>)` + `parts` 根 `(version, cversion)` 已数学闭环。）②③ 契合 SMT | **放行** |
| F13 | `InterpreterSystemQuery.cpp:1483-1495` | ①②③ `throw_on_error == false` 时仅捕获 `ABORTED` 记 Warning 返回 `nullptr`，其余异常照抛，匹配官方 `RESTART REPLICAS` 语义 | **放行** |
| F14 | `StorageSharedMergeTree.{h,cpp}:108, 1498-1538` | ①②③ 覆盖官方虚函数 `IStorage::checkTableCanBeRenamed` 并在 `rename()` 开头调用，逻辑与 RMT `:7585-7619` 一致，不改官方 RMT 文件 | **放行** |
| F15 | `StorageSharedMergeTree.cpp:821-832` | ①②③ 仅在 DROP 入口（`removeTableNodesFromZooKeeper` 返回 `true` 后）调官方 `zookeeper_info.dropAncestorZnodesIfNeeded` 并捕获异常记 Warning，不影响 CREATE 清理残留路径 | **放行** |
| F16 | `SharedMergeTreePartitionCommands.cpp:1234-1279` | ① `ActiveDataPartSet` 过滤相交（`ignored_`）与被覆盖（`inactive_`），按 `MergeTreePartInfo` 排序，只挂覆盖者；`move_aside` 异常时重查源目录（已被并发拿走则跳过，仍在则抛出阻断挂载）。② 照官方 `MergeTreeData::tryLoadPartsToAttach`。③ 共享盘用 `freeDirectoryName` 防重名契合 SMT | **放行（附 S4）** |
| F17 | `SharedMergeTreeRestartingThread.cpp:244-252` | ①②③ 仅在 `first_load`（`parts_loaded_once` 由 `false` 变 `true`）后调 `prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0))`，换会话不重复预热，与 RMT 构造期单次预热一致 | **放行** |
| F18 | `SharedMergeTreeMergeMutateTask.cpp:291-301, 604-626`、`StorageSharedMergeTree.cpp:2001-2009` | ① `merge_task.reset()` 前取 cached marks/index，仅在 Keeper 提交成功且本地 `transaction.commit()` 成功（已是最终名）后调 `addMarksToCache`/`moveIndexToCache`；`unloadPrimaryKeysAndClearCachesOfOutdatedParts()` 正确放在无锁的 `forgetOldOutdatedParts()`（不在 `switchSharedParts` 内，无死锁）。② 对齐 `MergeFromLogEntryTask.cpp:408,497-508` 及 RMT 清理线程。③ 契合 SMT。附 S3 | **放行（附 S3）** |
| F19 | `SharedMergeTreeMutations.{h,cpp}:83, 146-157, 182-209`、`StorageSharedMergeTree.{h,cpp}:331, 1484-1495` | ① `rebuildLocked()` 只计 `!is_done && !is_killed`，已完成且未杀 ALTER 存 `finished_alters_for_counters`；`getMutationCounters()` 先在 `readLockParts()` 下算本副本 Active 分片最小 `metadata_version`（无分片取 `INT_MAX`）并放锁，再进 `mutations` 锁动态叠加 `alter_version > min` 的计数，无过时窗口、无锁序反转。②③ 兼顾 `03305` 与 SMT 异步视图（附 S4 对 F9 衔接提醒） | **放行（附 S4）** |
| F20 | `SharedMergeTreeMutations.{h,cpp}:346-365, 623-678, 736-754`、`SharedMergeTreeMergeMutateTask.cpp:114-122` | ① `updateImpl` 按 znode 顺序在前面无未完成且无本地在途分片变更时给被杀条目标 `is_done = 1` + `finish_time`；`waitForMutation` 改为 `is_killed → is_done → latest_fail_reason`；`isPartInProgressOf` 复用一致；**但 `unregisterPartInProgress() noexcept` 内未包 `try/catch` 直接调 `parts_updater.trigger()`（M2）**。② 贴合 `StorageSystemMutations.cpp:107-112`。③ 契合 SMT | **必须改（M2）** |
| S1–S4（原建议项） | `StorageSystemVirtualParts.cpp:53,66,83`、`SharedMergeTreeRestartingThread.cpp:167`、`SharedMergeTreeSink.cpp:900-905`、`StorageSharedMergeTree.{h,cpp}:121,350` | ①②③ 均准确落实计划，无新问题 | **放行** |

---

## 四、对实现记录“和计划不同之处”的逐条表态

（第十节 7 处 + 第十四节 5 处，覆盖全部非“无”条目：）

1. **F1（`TSA_SUPPRESS_WARNING_FOR_READ` 与未写自动测试，`plan.md:162`）**：
   - `TSA_SUPPRESS_WARNING_FOR_READ`：**同意**（确在 `zookeeper_lock` 持锁下读，仅规避 clang TSA 不认 `std::unique_lock`）。
   - 未写 F1 自动测试：**不同意长期省略**（见 S1，建议补齐“改无关配置不重启池表”和“切地址恢复”两个核心断言，避免 B1 回归无护栏）。
2. **F2（`replacePartitionFrom` / `movePartitionToTable` 沿用原 `source_table`/`dest_table` 拿锁和取元数据，`plan.md:163`）**：**同意**。已核 `MergeTreeData.cpp:11386` 与 `StorageReplicatedMergeTree.cpp:9592-9597`，官方原样如此且 `fixfull` 已验证代理表通过。
3. **F3b（非 `open`/`closed` 值的桶跳过、负保留期按 0 标 `[推断]`，`plan.md:166`）**：**同意**。保守跳过未知状态节点安全；负数按 0 合理（需配合 M1 修掉大正数溢出）。
4. **F6（停机时 `return` 不抛 `TABLE_IS_DROPPED`，`plan.md:169`）**：**同意**。与既有停机语义一致，计划第 1 轮已确认。
5. **F8（`is_done` / `finish_time` 留在锁外继承，只把 4 个失败字符串移入 `mutex`，`plan.md:171`）**：**同意**。二者只由 `update_mutex` 串行的 `updateImpl` 写入，且 `done_now` 在锁前需要读取 `is_done`，拆得恰当。
6. **F10（注释和设置与本轮等待前 `current_metadata` 比、更新报错文案，`plan.md:172`）**：**同意**。混合 ALTER 重试时与本轮 `current_metadata` 比较才不会自我冲突，且 `entry_metadata_version` 仍锁住结构版本。
7. **F11（`DROP PARTITION` 共用新报错文字，`plan.md:173`）**：**同意**。文案准确无副作用。
8. **F14（报错文字沿用 RMT 原文 `"Cannot rename Replicated table ..."`，`plan.md:193`）**：**同意**。与官方测试和 RMT 错误文案保持兼容。
9. **F16（重名用 `freeDirectoryName` 生成 `inactive_<name>_tryN`、未单测重复 ATTACH，`plan.md:195`）**：**同意改名做法**（共享盘防目录冲突，`_tryN` 与 `inactive_` 均会被 `DetachedPartInfo` 过滤）；建议后续补 1 条被覆盖目录改名测试（S4）。
10. **F18（变更 `mutate` 路径不填缓存，`plan.md:197`）**：**同意**。官方 `MutateFromLogEntryTask` 确无该调用，不画蛇添足。
11. **F19（叠加限于当前分区实例里的 ALTER、被杀 ALTER 不再计数，`plan.md:198`）**：**同意（附 F9 衔接提醒）**。被杀 ALTER 不计与 RMT `removeMutation` 减计数一致；待 Batch 3 实现 F9 窗口 1 拆出表级 ALTER 列表后，记得同步解除 `finished_alters_for_counters` 对 `counted` 的依赖（S4）。
12. **F20（`unregisterPartInProgress` 对所有注销均 `parts_updater.trigger()`，`plan.md:199`）**：**同意（前提是补齐 M2 的 `try/catch`）**。统一触发逻辑更简明、代价可忽略，但 `noexcept` 内必须防异常逃逸。
