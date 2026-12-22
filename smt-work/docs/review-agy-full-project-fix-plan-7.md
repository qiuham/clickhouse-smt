# 全项目审查修复计划评审（第 7 轮：第十二、十三节确认）

- 评审对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 第十二、十三节。
- 核实方式：只读对照第 6 轮阻塞项 B1–B3 及对应源码。
- **总体结论：放行（B1–B3 及第十三节全部收口，无阻塞项，F1–F20 与 S1–S4 整份修复计划可进入编码；附 1 条第十三节第 1 点实现必守边界）。**

---

## 逐条确认

1. **第 1 点（F18 / B1）**：**放行**。`unloadPrimaryKeysAndClearCachesOfOutdatedParts()` 改在无锁的 `forgetOldOutdatedParts()`（`StorageSharedMergeTree.cpp:1918-1923`）调用，规避 `switchSharedParts` 持 `parts_lock` 写锁重入死锁；`addMarksToCache` / `moveIndexToCache` 限定在 Keeper 提交成功且改名为最终分片名之后执行。
2. **第 2 点（F19 / B2）**：**放行**。`rebuildLocked()` 只计 `!is_done && !is_killed`，`StorageSharedMergeTree::getMutationCounters()` 先取 Active 分片最小 `metadata_version`（无 Active 分片时取 `INT_MAX`）并释放 `parts_lock`，再入 `mutations` 锁动态叠加 `is_done && !is_killed && isAlterMutation() && alter_version > min_local_part_metadata_version`，无过时计数也无跨锁序风险。
3. **第 3 点（F20 / B3）**：**放行**。`waitForMutation()`（`SharedMergeTreeMutations.cpp:692-708`）按 **`is_killed` → `is_done` → `latest_fail_reason`** 顺序检查，同时保住 F20（被杀变更标 `is_done=1` 后仍报 `UNFINISHED`，`wait_for_another_mutation` 直接返回）与 stateless 第 21 条（曾有瞬时失败但最终完成时仍判完成）；本地取消任务退出时调 `parts_updater.trigger()` 补齐唤醒。
4. **第 4 点（F16）**：**放行**。被跳过目录照官方做 `inactive_` / `ignored_` 改名并容忍并发移走。

---

## 补充确认：第十三节（openai 第 6 轮处理）

1. **第 1 点（F9 重启比对改为从小到大取最低匹配，`plan.md:150`）**：**放行，附 1 条编码必守边界**：
   - 按 `alter_version ∈ (节点值, Keeper 版本]` 从小到大比对能避免跨过中间已匹配版本；但请注意一个剩余边界：若 `v0 = UInt64` → `v1 = UInt32`（`M1` 未完成）→ `v2 = UInt64`（Keeper 最新），本副本真停在 `v0`（本地 `.sql` 是 `UInt64`）重启时，`v1`（`UInt32`）不匹配，若继续比对 Keeper 最新 `v2`（`UInt64`）仍会命中 `v2` 并跳过未完成的 `M1`！
   - **编码必守**：因为 `applyStructure()` 绝不会跳过未完成的 ALTER 数据阶段，本地 `.sql` 最高只可能推进到 `(节点值, Keeper 版本]` 中**第一条未完成且未被杀的 ALTER 变更** `v_stop`（含 `v_stop` 本身）；因此从小到大扫描时，比对完 `v_stop` 后立即停止，不再比对 `> v_stop` 的条目和 Keeper 最新 `{table}/metadata`。只有区间内不存在未完成且未被杀的 ALTER 变更时，才在循环结束后比对 Keeper 最新结构。加上这一行截停条件后，结构往返场景 100% 闭环。
2. **第 2 点（F15 `dropAncestorZnodesIfNeeded` 只在 DROP 路径调用，`plan.md:151`）**：**放行**。已核 `StorageSharedMergeTree.cpp:532`（CREATE 清理残留表）与 `:820`（DROP 路径）共用 `removeTableNodesFromZooKeeper`；只在 DROP 入口（`:820` 返回 `true` 后）调用，避免 CREATE 刚清完残留就删掉自身祖先目录，与 RMT 一致。
3. **第 3 点（F14 覆盖官方虚函数 `IStorage::checkTableCanBeRenamed`，`plan.md:152`）**：**放行**。已核 `src/Storages/IStorage.h:535` 为官方虚挂接点，`StorageSharedMergeTree` 覆盖它并在 `rename()` 调用，与 `StorageReplicatedMergeTree.cpp:7585, 7625` 完全一致。
4. **第 4 点（F16、F20）**：同第十二节第 3、4 点，**放行**。
