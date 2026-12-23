# `design-r1` 第 2 轮代码审查报告（agy）

- 审查范围：`git diff fe9a0455c..b1bbaa5d7 -- src`（commit `b1bbaa5d7`，共 16 个文件，+222 / -113 行）
- 审查维度：① 逻辑与边界；② 重造轮子 vs 复用官方设施；③ 照搬 RMT 但不适合 SMT；④ 重点构造轻量更新 `recompute` 反例。
- 审查方式：只读代码与 diff，不改代码、不编译、不动 git。

---

## 一、必须改的问题

### M1：`retryLightweightUpdateOnce` 删掉 `discardSharedStorageSnapshot` 后仅对拷贝调用 `setQueryMetadataCache(nullptr)`，在默认配置下完全无效，导致 `ALTER` 重算必然失败且分区命令重算静默写错数据

- **文件:行**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:283-289`
  - 对照：`src/Interpreters/Context.cpp:8196-8205`、`src/Storages/MergeTree/MergeTreeData.cpp:12551, 13059-13070, 13140-13162`、`src/Core/Settings.cpp:6249`、`src/Storages/MergeTree/Streaming/MergeTreeCommitOrderSource.cpp:53-59`
- **根因**：
  - `b1bbaa5d7` 删掉了原本的 `discardSharedStorageSnapshot(context_copy)`，仿照 `MergeTreeCommitOrderSource.cpp:55-57` 改写成 `context_copy->setQueryMetadataCache(nullptr)`，但**漏掉了 `copy->makeQueryContext()`**。
  - 官方 `Context::getQueryMetadataCache()`（`Context.cpp:8196-8200`）读的是 **`getQueryContext()->query_metadata_cache.lock()`**，而 `Context::setQueryMetadataCache()`（`Context.cpp:8202-8205`）只写 `this->query_metadata_cache`。
  - `context_copy = Context::createCopy(query_context)` 复制出来的 `query_context` 仍指向外层查询根上下文 `Q`（`executeQuery.cpp:3101-3105` 在默认 `enable_shared_storage_snapshot_in_query = true` 下给 `Q` 装了 `QueryMetadataCache`）。
  - 因此 `context_copy->setQueryMetadataCache(nullptr)` 是一个**彻底的空操作**；随后 `updateLightweightImpl(commands, context_copy, &holder.metadata_version)` 调用 `getInMemoryMetadataPtr` 和 `getStorageSnapshot` 时，仍然命中 `Q->query_metadata_cache` 中第 1 次尝试缓存的**旧 `metadata_snapshot` 和旧 `StorageSnapshot`（旧 parts 列表）**！
- **逐步时序（反例 A：结构变化触发 `recompute`，`04538` 场景在默认配置下直接失效）**：
  1. 客户端以默认设置（`enable_shared_storage_snapshot_in_query = 1`）执行 `UPDATE t SET v = 2 WHERE ...`；`executeQuery` 在根上下文 `Q` 上创建并安装 `QueryMetadataCache`。
  2. 第 1 次尝试（`updateLightweight`）运行 `updateLightweightImpl`：`getInMemoryMetadataPtr(context_copy_1, false)` 把 `metadata_v0` 写入 `Q->query_metadata_cache->storage_metadata_cache[this]`，`holder.metadata_version = 0`；`getStorageSnapshot` 把 `snapshot_v0` 写入 `Q->query_metadata_cache->storage_snapshot_cache[this]`。
  3. 并发 `ALTER TABLE t MODIFY COLUMN s String` 提交并应用到本副本，`replicas/<r>/metadata_version` 变为 `1`。
  4. `SharedMergeTreeSinkPatch::onFinish()`（`L231` 或 `L450`）检测到 `read_replica_metadata_version() (1) > holder.metadata_version (0)`，触发 `recompute()` → `retryLightweightUpdateOnce()`。
  5. `L283-288` 创建 `context_copy = Context::createCopy(query_context)` 并调用 `context_copy->setQueryMetadataCache(nullptr)`；`Q->query_metadata_cache` 毫发无损。
  6. `L289` 调用 `updateLightweightImpl(commands, context_copy, &holder.metadata_version)`：
     - `getInMemoryMetadataPtr` 命中 `Q->query_metadata_cache`，返回旧的 **`metadata_v0`**，把 `holder.metadata_version` **重新写回 `0`**！
     - `getStorageSnapshot` 命中 `Q->query_metadata_cache`，返回旧的 **`snapshot_v0`**！
  7. 内层 `SharedMergeTreeSinkPatch::onFinish()` 再次看到 `1 > 0` → 连续浪费全部 3 次重试用旧结构算 3 遍，最终依然抛出 `throwStructureChangedDuringUpdate()`。
- **逐步时序（反例 B：分区命令冲突触发 `recompute`，静默丢更新 / 写错行，属于本轮引入的严重回归）**：
  1. 表 `t` 分区 `p` 有旧 part `p_0_0_0`，`alter_partition_version = 1`，`metadata_version = 0`。
  2. 第 1 次尝试运行 `UPDATE t SET v = 100 WHERE ...`，`Q->query_metadata_cache->storage_snapshot_cache[this]` 缓存了包含旧 `p_0_0_0` 的 `snapshot_1`，`holder.alter_partition_version = 1`。
  3. 并发执行 `ALTER TABLE t REPLACE PARTITION p FROM other`（或 `DROP/FORGET PARTITION p` 后重新 `INSERT`），`alter_partition_version` 变为 `2`，`metadata_version` 仍为 `0`；分区 `p` 的实际数据变为新 part `p_2_2_0`（或同名新内容的 `p_0_0_0`）。
  4. 第 1 次尝试提交在 `Check(alter_partition_version, 1)` 失败（`failed_idx == 0`），触发 `recompute()` → `retryLightweightUpdateOnce()`。
  5. `retryLightweightUpdateOnce()` 同步本地视图（本地 active parts 已更新为新 part），将 `holder.alter_partition_version` 更新为 **`2`**，检查 `updatable` 非空通过。
  6. `L288` 只做了无效的 `context_copy->setQueryMetadataCache(nullptr)`（且原本的 `discardSharedStorageSnapshot` 已被本轮删掉），于是 `L289` 的 `updateLightweightImpl` 从 `Q->query_metadata_cache` 拿到的仍然是**第 1 次尝试缓存的旧 `snapshot_1`（旧 `p_0_0_0`）**！
  7. 内层 `SharedMergeTreeSinkPatch::onFinish()` 用旧 `p_0_0_0` 算出的补丁，携带已更新的 `holder.alter_partition_version = 2` 提交 Keeper：`Check(alter_partition_version, 2)` **通过并提交成功**！
- **后果**：
  - 本轮新增的 `ALTER` 重算在默认配置下完全不可用（必然重算 3 次旧结构后报错）。
  - 本轮把原先的 `discardSharedStorageSnapshot` 替换成无效调用，导致原有的 `alter_partition_version` 冲突重算产生**静默数据错误**：新换入的 `p_2_2_0` 完全漏更新，或在分区重建复用同名 part `p_0_0_0` 时把旧 `_part_offset` / 旧列值补丁打到新 part 上造成行级数据损坏。
- **改法**：
  - 在 `retryLightweightUpdateOnce` 中，不要仅调 `context_copy->setQueryMetadataCache(nullptr)`。推荐二选一：
    1. **首选（保留外层 `QueryContext` 的 `process_list_element` / 权限统计 / throttler，并让重算内的子查询与主查询共享同一新快照）**：清掉 `query_context->getQueryMetadataCache()` 中本表 `this` 的两项缓存（`storage_metadata_cache.erase(this)` 和 `storage_snapshot_cache.erase(this)`，或者给 `MergeTreeData` / `StorageSharedMergeTree` 写一个同时清 `storage_metadata_cache` 与 `storage_snapshot_cache` 的小辅助函数，在 `retryLightweightUpdateOnce` 中先清两项再调 `updateLightweightImpl`）。
    2. **备选**：若按 `MergeTreeCommitOrderSource` 风格走独立 `QueryContext`，则必须先 `context_copy->makeQueryContext()`，并且装一个新的 `QueryMetadataCache`（用局部 `shared_ptr` 保活覆盖 `updateLightweightImpl` + `executor.execute()`，或设 `nullptr`），同时确认不会丢失原查询的取消检查（`process_list_elem`）与审计信息。
- **严重度**：**必须改**

---

### M2：`startRestoring()` 先递增 `restorings_started` 再写 `restoring_until_round`，原子序相反，并发 `SELECT` 可绕过 F9 恢复屏障读到缺少 ALTER 条目的旧 part

- **文件:行**：
  - `src/Storages/StorageSharedMergeTree.cpp:2112-2117`（`startRestoring`）
  - `src/Storages/StorageSharedMergeTree.cpp:1381-1386`（`getStorageSnapshot`）
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:429-451`（`updateImpl`）
- **逐步时序**：
  1. 初始状态：`restorings_started == 0`，`restoring_until_round == 0`；本副本本地仍有旧结构 part `P0`（`metadata_version = 0`），内存 `mutations.by_znode` 仍有 `M1`（`0 -> 1` 的 ALTER 条目）。
  2. 线程 A（`SharedMergeTreeMutations::updateImpl:429-436`）发现 `M1` 已从 Keeper 截断（`alter_gone` 为真且 `getMinMetadataVersionOfLocalParts() (0) < history.removed (1)`），调用 `storage.startRestoring()`。
  3. 线程 A 执行 `L2114`：`++restorings_started`（`0 -> 1`），然后在执行 `L2116`（`restoring_until_round = parts_updater.getLastRound() + 1`）**之前**被调度切走。
  4. 线程 B（并发 `SELECT`）进入 `StorageSharedMergeTree::getStorageSnapshot()`：
     - `L1381`：读取 `restorings = restorings_started` = **`1`**；
     - `L1382`：`assertNotRestoring()` 读取 `restoring_until_round` = **`0`**，**放行**；
     - `L1383`：进入 `MergeTreeData::getStorageSnapshot()` → `createStorageSnapshot()`，先拍下了本地 parts 列表 `[P0 (v0)]`，在调 `getMutationsSnapshot()` 之前停顿。
  5. 线程 A 恢复执行：
     - `L2116` 设置 `restoring_until_round = R + 1`；
     - `SharedMergeTreeMutations.cpp:451` 执行 `by_znode = std::move(fresh)`（**`M1` 从内存中被删掉**）；
     - 触发 `parts_updater`，第 `R + 1` 轮拉回新 part `P1` 替换 `P0`，`finishCatchUp` 调 `finishRestoring(R + 1)` 将 `restoring_until_round` **清回 `0`**。
  6. 线程 B 恢复执行：
     - 进入 `getMutationsSnapshot(params)`，`assertNotRestoring()` 看到 `restoring_until_round == 0`，**再次放行**；
     - 从已更新的 `by_znode` 读取 `alter_mutations`，此时已**不含 `M1`**；
     - 回到 `StorageSharedMergeTree.cpp:1384` 检查 `if (restorings != restorings_started)` → `1 != 1` 为 **false**，**放行**！
- **后果**：并发查询拿到包含旧 part `P0 (v0)` 但缺少 ALTER 条目 `M1` 的不一致 `StorageSnapshot`，直接击穿 F9 的恢复屏障（读旧 part 时缺列转换，导致报错、类型错乱或静默读出错误数据）。此外 `L2116` 是普通赋值而非单调取最大，若将来有并发调用 `startRestoring()`，较慢线程还会把较大的 `restoring_until_round` 写回较小值。
- **改法**：
  - 在 `startRestoring()` 中**先单调抬高 `restoring_until_round`，再 `++restorings_started`**（默认 `memory_order_seq_cst`）：
    ```cpp
    void StorageSharedMergeTree::startRestoring()
    {
        const UInt64 target = parts_updater.getLastRound() + 1;
        UInt64 current = restoring_until_round.load();
        while (current < target && !restoring_until_round.compare_exchange_weak(current, target))
            ;
        ++restorings_started;
    }
    ```
  - 证明：若 `SELECT` 在 `++restorings_started` 之前读 `restorings`，要么它在 `by_znode` 被替换前完成（此时 `M1` 仍在），要么被 `L1384` 的 `restorings != restorings_started` 拦住；若 `SELECT` 在 `++restorings_started` 之后读 `restorings`，则 `restoring_until_round` 在 `L1382` 之前已非零，要么被 `assertNotRestoring()` 拦住，要么 `finishRestoring(>= target)` 已在 `L1382` 之前完成（此时旧 part `P0` 已在 `L1383` 拍 parts 快照之前被换掉）。
- **严重度**：**必须改**

---

### M3：`recompute` 两个反例：`ALTER MODIFY SETTING table_readonly = 1` 可被重算绕过；副本被删重建（`czxid` 变化）被 `structure_changed()` 误导进入重算

- **文件:行**：
  - 反例 3a：`src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:229-294`（`retryLightweightUpdateOnce`）
  - 反例 3b：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:200-204, 448-453`（`structure_changed()` → `recompute()`）
- **逐步时序（反例 3a：绕过 `table_readonly = 1` / `supportsLightweightUpdate()`）**：
  1. `table_readonly = 0` 时客户端发起 `UPDATE t SET v = 1 WHERE ...`；`updateLightweight()`（`L163`）通过 `assertNotReadonly()`，以 `metadata_v0` 计算补丁。
  2. 并发执行 `ALTER TABLE t MODIFY SETTING table_readonly = 1`（属于结构变更，`metadata_version` `0 -> 1`）并应用到本副本（`replicas/<r>/metadata_version` 变为 `1`）。
  3. `SharedMergeTreeSinkPatch::onFinish()`（`L231` 或 `L450`）发现 `read_replica_metadata_version() (1) > holder.metadata_version (0)`，调用 `recompute()` → `retryLightweightUpdateOnce()`。
  4. `retryLightweightUpdateOnce()` 既没有调用 `assertNotReadonly()`，也没有重新检查 `supportsLightweightUpdate()`（同理若 `ALTER MODIFY SETTING` 修改了与轻量更新相关的表设置）。
  5. 修复 M1 后，`retryLightweightUpdateOnce()` 用 `metadata_v1`（此时 `table_readonly` 已为 `1`！）分配新块号、重算并成功发布补丁 part 到只读表中。
- **逐步时序（反例 3b：副本被删重建后继续用旧会话重算）**：
  1. `SharedMergeTreeSinkPatch::onFinish()` 在 `L231` 读到 `replicas/<r>/metadata_version`（`czxid = C1, version = 0`）。
  2. `tryCommit()` 前，副本 `r` 被删掉并重建（`replicas/<r>/metadata_version` 为新实例 `czxid = C2 != C1`，值仍为 `0` 或更高）。
  3. `tryCommit()` 在 `metadata_check_idx` 的 `CheckStat(..., C1)` 返回 `ZBADVERSION`。
  4. `L448` 调用 `structure_changed()`：虽然 `L198-199` 注释明确写着 *"A new node instance belongs to a different replica and is not a refreshed guard"*，但 `structure_changed()` 把 `replica_metadata_stat.czxid != previous_czxid` 合并在同一个 `bool` 返回值里。
  5. `L450` 看到 `structure_changed() == true`，直接调用 `recompute()` → `retryLightweightUpdateOnce()`，带着**旧副本的 `holder.zookeeper`** 给一个已重建的副本分配块号并继续提交！
- **后果**：
  - 3a：已生效的 `ALTER MODIFY SETTING table_readonly = 1` 被并发 `UPDATE` 的自动重算击穿（与本轮在 `MergeWorker` 和 `restoreDataFromBackup` 加固 `table_readonly` 的目标相悖）。
  - 3b：副本实例更换（`czxid` 变化）时本应立即中止，却误触发重算。
- **改法**：
  - 3a：在 `retryLightweightUpdateOnce()` 开头（及 `updateLightweightImpl` 获取新结构之前）调用 `assertNotReadonly()` 并检查 `if (auto supports = supportsLightweightUpdate(); !supports)` 抛出异常。
  - 3b：拆分 `structure_changed()` 的判定：若 `replica_metadata_stat.czxid != previous_czxid`，**直接抛出**（不调 `recompute()`）；仅当 `czxid` 未变且 `read_replica_metadata_version() > holder.metadata_version` 时才允许 `recompute()`。
- **严重度**：**必须改**

---

## 二、建议项

### S1：`switchSharedParts` 替换旧实例 part（`to_replace`）和冲突的 `Outdated` part 时，丢掉了磁盘元数据缓存失效

- **文件:行**：`src/Storages/StorageSharedMergeTree.cpp:2050-2075`（对比 `L2104-2106` 及原 `forgetPartsOfRemovedPartition`）
- **逐步时序**：
  1. 分区 `p` 被 `FORGET PARTITION` 后重建：旧实例有 `p_0_0_0` 和 `p_1_1_0`，新实例只有 `p_0_1_1`。
  2. `switchSharedParts` 把 `old_parts = {p_0_0_0, p_1_1_0}` 移出工作集并调用 `forgetPartUnlocked`（`L2056-2059`），但只对后面的 `still_active`（`to_remove`，`L2104-2106`）调用了 `invalidateMetadataCache(..., /*recursive=*/ true)`，漏掉了 `old_parts`（以及 `L2069` 被 `forgetPartUnlocked` 的同名 `outdated`）。
  3. 旧 `p_0_0_0` / `p_1_1_0` 的目录项残留在磁盘元数据缓存中（虽然以后新加载同名 part 时 `loadSharedPartObject` 会调 `updateCache` 整棵子树失效，但其它直接查盘或走 hint 的路径仍可能看到旧缓存条目）。
- **后果**：旧实例已替换的 part 目录在磁盘元数据缓存中残留，与 `to_remove` 路径行为不一致（原 `forgetPartsOfRemovedPartition` 曾有此失效调用）。
- **改法**：在 `switchSharedParts` 退出 `parts_lock` 后（或与 `still_active` 一起），对 `old_parts` 以及 `L2069` 被遗忘的 `outdated` 也调用 `invalidateMetadataCache(fs::path(relative_data_path) / part->name, /*recursive=*/ true)`。
- **严重度**：**建议**

### S2：跨副本 `ALTER` 已被截断（`alter_history.closed > holder.metadata_version`）但本副本尚未 `applyStructure` 时，`onFinish` 不触发 `recompute`

- **文件:行**：`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:231-237, 448-456`
- **逐步时序**：
  1. 副本 R1 以 `metadata_version = 0` 执行 `UPDATE`。
  2. 副本 R2 执行 `ALTER`（`0 -> 1`）并触发 `mutations.truncate()` 把 `alter_history.closed` 抬到 `1`，此时 R1 尚未运行 `applyStructure()`（`replicas/R1/metadata_version` 仍为 `0`）。
  3. R1 进入 `SharedMergeTreeSinkPatch::onFinish()`：`L231` 读到 `0 == 0` 不触发 `recompute()`，紧接着 `L236` `check_alter_history()` 发现 `history.closed (1) > 0`，直接抛 `throwStructureTooOld`。
- **后果**：不会造成数据错误（安全中止），只是与“本副本先完成 `applyStructure` 时自动重算”的表现略不对称。若希望在多副本 `ALTER` 场景下也能统一自动重算，可在 `history.closed > holder.metadata_version` 时先 `mutations.applyStructure(zookeeper)` 再调 `recompute()`；否则保持现状直接报错也是安全的。
- **严重度**：**建议**

---

## 三、轻量更新 `recompute` 专项反例核查结论

对 `SharedMergeTreeSinkPatch.cpp` + `SharedMergeTreeLightweightUpdate.cpp` 新增的结构变化 `recompute` 逐一构造了以下场景：

| 场景 | 结论 | 说明 |
|---|---|---|
| 1. 默认 `enable_shared_storage_snapshot_in_query = 1` 下并发 `ALTER`（如 `04538`） | **推翻（M1）** | `context_copy->setQueryMetadataCache(nullptr)` 缺 `makeQueryContext()`，仍是空操作，重算 3 次全读旧 `metadata_v0` 后必然失败 |
| 2. 并发 `REPLACE / DETACH / FORGET PARTITION` 触发 `alter_partition_version` 冲突重算 | **推翻（M1）** | 删掉 `discardSharedStorageSnapshot` 后重算读旧 `StorageSnapshot` 却用新 `alter_partition_version` 提交成功，导致静默丢更新 / 错行覆盖 |
| 3. 并发 `ALTER TABLE MODIFY SETTING table_readonly = 1` | **推翻（M3a）** | `retryLightweightUpdateOnce` 未调 `assertNotReadonly()`，重算绕过只读表保护并发布补丁 |
| 4. 副本被删重建（`replicas/<r>/metadata_version` `czxid` 变化） | **推翻（M3b）** | `structure_changed()` 把 `czxid` 变化和版本前进混在一起，误触 `recompute()` 沿用旧会话 |
| 5. 并发 `ALTER DROP / RENAME / MODIFY` 导致列消失或类型不兼容 | 通过 | `commands` 由 SQL AST 构造，重算时 `MutationsInterpreter` 基于新 `metadata_snapshot` 重新校验并按常规报错（前提是 M1 修复） |
| 6. `holder.lock`（`PatchPartsLock`）与 `holder.single` / `holder.all` 释放与重取 / 死锁 | 通过 | `recompute` 在调 `retryLightweightUpdateOnce` 前先释放了 `single`/`all`/`patch_locks`，且 `ALTER`/普通写入不拿 `PatchPartsLock`，无锁环；`holder` move 进内层 sink 生命周期与异常清理正确 |
| 7. `InterpreterUpdateQuery` 的 `table_lock`（`lockForShare`）与重算嵌套 `CompletedPipelineExecutor` | 通过 | 外层 `QueryPlanResourceHolder` 保活 `table_lock`；内层只读，不与 `lockExclusively` 冲突 |
| 8. `update_sequential_consistency = 0` 下并发 `ALTER` | 通过 | 本副本在触发 `recompute` 前已由 `applyStructure` 推进结构；`alter_partition_version` 未变不强刷 parts 与客户端重试语义一致 |
| 9. `recompute` 内 `WHERE` 匹配 0 行（`parts_to_commit.empty()`） | 通过 | `updatable` 检查的是底层活跃 base part，只要分区尚存即正常返回 0 行并由析构释放 `holder` |
| 10. 跨副本 `ALTER` 已截断而本副本未 `applyStructure` | 安全中止（S2） | 走 `check_alter_history()` 抛 `throwStructureTooOld`，不产生脏补丁 |

---

## 四、第 1 轮其余修复核验

| 修改点 | 核验结论 |
|---|---|
| `MetadataStorageFromKeeper.cpp` + `MetadataStorageFromKeeperCache.{h,cpp}`（`eraseNodes` + `std::ranges::max` 批大小） | 通过：`eraseNodes` 不抬 `current_generation`，并发失效仍受 `generation` 保护；批大小取最长路径正确 |
| `SharedMergeTreeReplicaSet.cpp`（单调写回缓存与指标收进守卫内） | 通过：旧并发读不会覆盖 `cached`、`last_read_time`、`has_read` 或 `metrics` |
| `OutdatedPartsQuorumThread.cpp`（`stop()` 归零 `reported_outdated_parts`） | 通过 |
| `MergeWorker.cpp`（`request.accepts` 检查 `!isReadonlyBySetting()`） | 通过 |
| `StorageSharedMergeTree.cpp:3075`（`restoreDataFromBackup` 检查 `table_readonly`） | 通过 |
| `SharedMergeTreePartsUpdater.cpp:462`（`discovery_batch` clamp 到 `[1, read_batch]`） | 通过 |
| `SharedMergeTreeMutations.cpp:654-658`（`getSnapshot` 兼顾 patch part 的 `metadata_version`） | 通过 |
| `SharedMergeTreeSink.cpp:488-492, 984-990` + `SharedMergeTreeRestartingThread.cpp:186-189`（`activation_mutex` / `activation`） | 通过：`RestartingThread` 持 `unique_lock` 仅自增整数不嵌套其他锁，无锁序反转；重激活后安全退回 `loadSharedPartFromKeeper` |
| `SharedMergeTreeSinkPatch.cpp:82-84`（`undoParts` 先置 `is_temp = false`） | 通过 |
| `SharedMergeTreePartsUpdater.cpp` `read_from_leader` 与 `finishRestoring(plan.snapshot.listing_round)` | 通过：`applyLeaderSnapshot` 传入的是本副本 `round`（`++rounds_started`），与 `restoring_until_round` 同域；但 `startRestoring()` 本身存在 M2 原子序漏洞 |
| `StorageSharedMergeTree.cpp:2028-2075`（`switchSharedParts` + `forgetPartUnlocked`） | `Temporary` 状态在 `is_temp == false` 下不会删共享盘文件（`IMergeTreeDataPart.cpp:1112`）；单次 `parts_lock` 原子切换成立，仅缺 `old_parts` 缓存失效（见 S1） |

---

不放行
