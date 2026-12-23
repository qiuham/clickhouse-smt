# 分支 `design-r1` 代码独立审查报告

> 审查范围：`git diff 5b642f227 design-r1 -- src`（3 个提交：`dd3e1fb8b`、`53f61aa8f`、`fe9a0455c`，共 41 个文件，100% 逐行核对）。  
> 审查维度：① 逻辑漏洞与边界；② 能照官方处有无自造；③ 照搬 RMT 是否不合 SMT。  
> 约束：只读，未改代码、未编译、未动 git，未读 `review-openai-design-r1-code-1.md`。

---

## 总结论

整体实现质量较高，设计文第 11、12 节采纳的改动（`alter_history` 两阶段截断、普通写入重发、补丁合并版本、`AggregatedMetrics` 复用、Keeper 盘事件、`max_replicated_merges_in_queue`、adopted part `level`、旧语法拒绝、一致读重试、并发等待副本）大多落地到位。

但对照 8 个重点检查项，代码里存在 **5 项必须改的逻辑/并发漏洞（R1–R5）** 与 **5 项建议（S1–S5）**，其中 `restoring_after_absence` 的 TOCTOU 读错窗口（R4）、`MetadataStorageFromKeeper::updateCache` 的缓存代数被覆盖与全盘活锁（R3）、`SharedMergeTreeReplicaSet` 并发读倒退缓存与指标（R2）、`SharedMergeTreeSinkPatch` 结果未知路径收尾缺陷（R1）和 `table_readonly` 放行轻量更新（R5）均需修复后再合并。

---

## 一、必须改清单（5 条）

### R1（重点 1 · 逻辑漏洞）：`SharedMergeTreeSinkPatch` 结果未知路径未清 `is_temp` 且裸释放锁
- **文件:行**：
  - [SharedMergeTreeSinkPatch.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L75-L87)（`undoParts`）
  - [SharedMergeTreeSinkPatch.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L390-L407)（`UNKNOWN_STATUS_OF_TRANSACTION` 分支）
  - 对照 [SharedMergeTreeSink.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp#L950-L956) 与 [IMergeTreeDataPart.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/IMergeTreeDataPart.cpp#L1112-L1138)
- **逐步时序**：
  1. `consume()` 创建共享 `disk_transaction`，各补丁分片 `joinTransaction` 写入文件，此时每个 `part->is_temp == true`。
  2. `onFinish()` `L175` 将各补丁分片 `renameTo` 改成最终目录名 `patch-...`（不再以 `tmp` 开头）。
  3. `L379` 移出 `disk_transaction` 并调用 `tryCommit()`；实际已在 Keeper 提交成功，但网络超时代回 `ZOPERATIONTIMEOUT`。
  4. `L394-404` 查 `memo.isCommitted(fenced)` 失败或桶已关闭，抛出 `UNKNOWN_STATUS_OF_TRANSACTION`（此时 `disk_transaction == nullptr`）。
  5. 栈展开：
     - 局部变量 `patch_locks` 析构，`~EphemeralLockInZooKeeper` **直接按路径删锁**（未像 `SharedMergeTreeSink.cpp:950-953` 那样先 `assumeUnlocked()` 再按 `(path, czxid, owner)` 释放）；`~SharedMergeTreeSinkPatch` 里的 `holder.reset()` 同理。
     - `~SharedMergeTreeSinkPatch` 调 `undoParts()` → `temp_part->cancel()` → `~IMergeTreeDataPart::removeIfNeeded()`：因 `part->is_temp` 仍为 `true` 且最终目录已存在，命中 `IMergeTreeDataPart.cpp:1131` 触发 `LOG_ERROR("~DataPart() should remove part ... Too suspicious")`（同样地，`L416` 盘事务报 `ZNODEEXISTS` 失败展开时也会命中此报错）。
- **后果**：结果未知时可能按路径误删已换代的块号锁；且在已提交成功或目标目录已存在时，`~IMergeTreeDataPart` 反复触发误删保护 `LOG_ERROR`。
- **改法**：
  1. 抛出 `UNKNOWN_STATUS_OF_TRANSACTION` 前（`L396`、`L401`），对所有 `parts_to_commit` 置 `part->is_temp = false`，对 `patch_locks` 与 `holder` 的锁调 `assumeUnlocked()` 并走 `storage.releaseBlockNumberLock(path, czxid, owner)`（与 `SharedMergeTreeSink.cpp:950-956` 一致），并触发 `storage.parts_updater.trigger()`。
  2. 在 `undoParts()` 中调用 `temp_part->cancel()` 前把 `part->is_temp = false`（未提交对象的清理由 `disk_transaction->undo()` 统一负责，不应再走 `~IMergeTreeDataPart` 删盘目录）。
- **严重度**：**必须改**

---

### R2（重点 2 · 并发漏洞）：`SharedMergeTreeReplicaSet::read` 并发读导致旧快照倒退缓存、且过期会话污染全局指标
- **文件:行**：
  - [SharedMergeTreeReplicaSet.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp#L180-L195)
  - [SharedMergeTreeReplicaSet.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp#L249-L268)
- **逐步时序**：
  - **时序 A（并发读倒退缓存与指标）**：
    1. 初始 `watch.changes == 5`，`generation == 1`。
    2. 线程 A（如 `OutdatedPartsQuorumThread` 调 `get(zk, true)`）进入 `read()`，读到 `changes_at_start = 5`，`getChildrenWatch` 拿到旧集合 `{r1}`（`replicas_version = 10`），在 `L249` 加锁前卡顿。
    3. 副本 `r2` 激活，watch 触发 `watch.changes` 变为 `6`。
    4. 线程 B（如 `run()`）进入 `read()`，读到 `changes_at_start = 6`，拿到新集合 `{r1, r2}`（`replicas_version = 11`），写回 `cached = {r1, r2}`、`cached_changes = 6`，更新全局指标为 `active=2, total=2`。
    5. 线程 A 恢复并进入 `L249`：`generation == generation_at_start`（`1 == 1`）成立！**线程 A 用旧 `{r1}` 覆盖 `cached`，把 `cached_changes` 倒退回 `5`，刷新 `last_read_time = now`（激活 200ms 节流，`L175` 导致后续 200ms 内 `get(zk, false)` 全返回旧 `{r1}`），并把 `AggregatedMetrics` 覆盖回旧 `active=1, total=1`**！
  - **时序 B（过期会话污染全局指标）**：
    1. 线程 A 在会话 1（`generation == 1`）开始 `read()`。
    2. 会话过期触发 `invalidate()`（`generation` 升为 `2`），线程 B 在会话 2 完成读并更新指标。
    3. 线程 A 结束到达 `L257`：`if (!unregistered)` 位于 `if (generation == generation_at_start)` **之外**，仍用会话 1 的旧读覆盖全局 `AggregatedMetrics`。
- **后果**：新快照被并发旧读回退并在节流窗口内向调用方暴露旧副本集；全局 `SharedMergeTree{Min,Max}{,Active,Inactive}Replicas` 指标被陈旧读污染。
- **改法**：在 `L252` 下增加单调性条件——仅当 `generation == generation_at_start` 且（`!cached || changes_at_start > cached_changes || (changes_at_start == cached_changes && result->replicas_version >= cached->replicas_version)`）时才写回 `cached`、`cached_changes`、`last_read_time`；并将 `L257-L267` 的 `metrics` 更新移入同一保护分支内。
- **严重度**：**必须改**

---

### R3（重点 4 · 缓存一致性与性能漏洞）：`MetadataStorageFromKeeper::updateCache` 中途调 `cache.invalidate(link)` 吞掉并发失效并引发全盘活锁
- **文件:行**：
  - [MetadataStorageFromKeeper.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp#L1185-L1208)
  - [MetadataStorageFromKeeperCache.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp#L227-L236)
- **逐步时序**：
  - **时序 A（吞掉并发失效，旧目录列表写入新代数）**：
    1. 线程 A 调 `updateCache({"part_dir"}, recursive=true)`：`invalidateSubtree("part_dir")` 把 `current_generation` 升至 `10`，`generation = 10`。
    2. 线程 A 第 1 层 `load_nodes` 读到 `part_dir/file_link`（加入 `links`）与 `part_dir/proj_dir`（加入 `directories`），均来自 `generation = 10`。
    3. 并发线程 B 删改了 `part_dir` 并调 `invalidateSubtree("part_dir")`（`current_generation` 升至 `11`，意图阻止线程 A 的旧遍历继续回填缓存）。
    4. 线程 A 执行 `L1187-1189`：`for (link : links) cache.invalidate(link);`（把 `current_generation` 升至 `12`）并执行 **`generation = cache.generation()`（把自己旧遍历的 `generation` 从 `10` 改写为 `12`！）**。
    5. 线程 A 接着用早已过期的 `directories` 列表执行 `tryGetChildren` 与 `cache.putChildren(..., generation=12)`，绕过线程 B 的失效保护把脏子树写回缓存！
  - **时序 B（高并发全盘缓存填充活锁）**：
    1. 一个硬链 part（如 `ATTACH`/`REPLACE`/`MOVE` 后的 part）含 50 个 `link` 文件。
    2. `L1188` 循环 50 次调用 `cache.invalidate(link_path)`，每次都执行 `++current_generation`（全盘共享的单一计数器）。
    3. 同一时刻磁盘上**所有其他表/分片的并发 `readNode`、`readChildren`、`updateCache`** 全部因 `read_generation != current_generation` 静默丢弃刚从 Keeper 读回的数据，退化成持续缓存穿透。
- **后果**：并发失效被吞造成陈旧目录/硬链元数据残留；含硬链 part 加载时拖垮全盘并发缓存写入。
- **改法**：不要在 `updateCache` 遍历中途调 `cache.invalidate(link_path)`，更不要覆盖外层子树遍历的 `generation`。如需先清旧 `link` 缓存，在 `MetadataStorageFromKeeperCache` 增加不递增 `current_generation` 的批量擦除（或直接在 `load_nodes(links)` 中以独立局部变量 `link_gen` 写入，且 `putNode` 本身在代数匹配时就会覆盖旧值，不改外层 `generation`）。
- **严重度**：**必须改**

---

### R4（重点 6 · 并发读错与卡死漏洞）：`restoring_after_absence` 存在 TOCTOU 窗口、提前清零与全表阻塞三处漏洞
- **文件:行**：
  - [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L1372-L1381)（`getStorageSnapshot`）
  - [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L2079-L2102)（`forgetPartsOfRemovedPartition`）
  - [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L2175-L2182)（`getMutationsSnapshot`）
  - [SharedMergeTreePartsUpdater.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp#L845-L859)（`switchPartition`、`finishCatchUp`）
  - [SharedMergeTreeRestartingThread.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp#L247-L287)
- **逐步时序**：
  - **时序 A（TOCTOU 窗口一：离线恢复期间仍读到 `v0` 旧分片 + 空 `M1`，静默读错）**：
    1. 副本 R1 离线超 cutoff 后重连，内存仍有 `P0(v0)`，`M1(v1)` 已被截断（`removed = 1`）。
    2. `tryStartup()` `L250` 置 `restoring_after_absence = true`，`L269` `mutations.update()` 清空内存 `M1`，`L270` `applyStructure()` 把表结构推到 `v1`。
    3. 并发查询 Q 调 `StorageSharedMergeTree::getStorageSnapshot(metadata_v1)`：该函数**未检查 `restoring_after_absence`**，直接进 `MergeTreeData::getStorageSnapshot`（`MergeTreeData.cpp:13091`），在 `parts_lock` 下拿到 **`query_parts = [P0(v0)]`**，在 `L13111` 调 `getMutationsSnapshot` 前短暂让出 CPU。
    4. `tryStartup()` 完成 `updateFromKeeper(true)`，卸载 `P0(v0)`，在 `finishCatchUp`（`L858`）把 **`restoring_after_absence = false`**。
    5. 查询 Q 恢复执行 `L13111` `getMutationsSnapshot()`：看到 `restoring_after_absence == false`，放行！查询 Q 拿着 `P0(v0)` + `v1` 元数据 + 空 `by_znode` 静默读出默认值/崩溃！
  - **时序 B（TOCTOU 窗口二：`forgetPartsOfRemovedPartition` 与 `switchSharedParts` 分成两把锁，并发查询读到空分区）**：
    1. `switchPartition` `L846` 调 `forgetPartsOfRemovedPartition`，置 `restoring_after_absence = true`，删掉分区 `p1` 的全部旧分片并释放 `parts_lock`。
    2. 并发查询 Q 在 `MergeTreeData.cpp:13091` 拿到 `query_parts`（此时 `p1` **完全为空**），在 `L13111` 前停顿。
    3. `L847` `switchSharedParts` 加入 `p1` 新分片，`finishCatchUp` `L858` 清零 `restoring_after_absence = false`。
    4. 查询 Q 在 `L13111` 看到 `false`，放行并静默漏读整个分区 `p1`！
  - **时序 C（提前清零 & 全表误阻塞）**：
    1. **提前清零**：`finishCatchUp` `L856-858` 只看 `complete && incomplete.empty() && listing_round != 0`，**不核对 `plan.snapshot.listing_round` 是否新于 `restoring_after_absence` 置位时刻**。若此前已有旧 `virtual_parts`（`listing_round = 5`），在 `SYSTEM STOP VIRTUAL PARTS UPDATE` 生效或后台旧 `plan` 收尾时，`finishCatchUp` 会直接把 `restoring_after_absence` 清零，此时 `P0(v0)` 还没被替换。
    2. **长时间误阻塞全表**：`forgetPartsOfRemovedPartition` 在正常后台 `scheduleLoads` 路径也会置全表 `restoring_after_absence = true`。若 `p1` 已在 `L847` 切完，但无关分区 `p2` 正持续写入导致 `plan.snapshot.incomplete` 非空（或执行了 `STOP VIRTUAL PARTS UPDATE`），`restoring_after_absence` 长期为 `true`，**整张表所有 `SELECT` 全部报 `ABORTED`**。
- **后果**：恢复期/重建分区时并发查询可能静默读错或丢整分区数据；也可能提前解除保护或长时间误阻断全表查询。
- **改法**：
  1. 增加单调 `std::atomic<UInt64> restoring_epoch{0}`（置位与清零时均递增），在 `StorageSharedMergeTree::getStorageSnapshot` **前后双向检查**：先读 `epoch_before` 并检 `restoring_after_absence`，再调 `MergeTreeData::getStorageSnapshot`，返回前再检 `restoring_after_absence || restoring_epoch != epoch_before`（任一不满足抛 `ABORTED`）。
  2. 记录置位时的 `restoring_min_round = parts_updater.getCurrentListingRound() + 1`，`finishCatchUp` 仅当 `plan.snapshot.listing_round >= restoring_min_round` 且完整时才清零 `restoring_after_absence`（并递增 `restoring_epoch`）。
  3. 把 `forgetPartsOfRemovedPartition` 的删旧分片与 `switchSharedParts` 的加新分片合并到**同一把 `lockParts()`** 内原子完成（删旧分片后立刻 `addTempPart` + `transaction.commit(parts_lock)`，再在锁外 `invalidateMetadataCache`）；消除空分区中间态，且 `forgetPartsOfRemovedPartition` 不再需要动全表 `restoring_after_absence`。
- **严重度**：**必须改**

---

### R5（重点 8 · 逻辑遗漏）：`table_readonly = 1` 漏拦轻量更新 `updateLightweight`
- **文件:行**：
  - [SharedMergeTreeLightweightUpdate.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp#L164)
  - 对照 [StorageMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageMergeTree.cpp#L1228)（`assertNotReadonly()`）与 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L1500-L1506)
- **逐步时序**：
  1. 表通过 `CREATE ... SETTINGS table_readonly = 1` 或 `ALTER TABLE t MODIFY SETTING table_readonly = 1` 置为只读（副本在线，`is_readonly == false`，`isReadonlyBySetting() == true`）。
  2. 执行 `UPDATE t SET v = 1 WHERE k = 1`（轻量更新），进入 `StorageSharedMergeTree::updateLightweight()` `L164`。
  3. `L164` 调用的是 `assertWritableForAlter()`（仅查 `is_readonly`，**不查 `table_readonly`**），直接放行并提交补丁分片！
- **后果**：`table_readonly = 1` 的只读表仍可被轻量 `UPDATE` 修改数据，违背官方 `StorageMergeTree::updateLightweight` 语义。
- **改法**：将 `SharedMergeTreeLightweightUpdate.cpp:164` 的 `assertWritableForAlter()` 改为 `assertNotReadonly()`。
- **严重度**：**必须改**

---

## 二、建议清单（5 条）

### S1（重点 3 · 指标滞留）：`OutdatedPartsQuorumThread::stop()` 未清零 `reported_outdated_parts`
- **文件:行**：[OutdatedPartsQuorumThread.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp#L150-L163)、[L341](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp#L341)、[L409](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp#L409)
- **说明**：`MergeWorker::stop()` 已在停止时调用 `reported_assigned.set(0)`；但 `OutdatedPartsQuorumThread::stop()` 未清零 `storage.reported_outdated_parts`，当 leader 副本进入 `is_readonly` 或 partial shutdown 后，`runImpl()` 在 `L341` 提前返回，导致该副本遗留的 `parts_in_keeper` 与新 leader 重复叠加在 `SharedMergeTreeOutdatedPartsInKeeper` 指标中。
- **改法**：在 `OutdatedPartsQuorumThread::stop()`（及 `runImpl()` `L341` 返回前）加 `storage.reported_outdated_parts.set(0)`。
- **严重度**：**建议**

### S2（重点 4 · 边界保护）：`MetadataStorageFromKeeper::updateCache` 批量大小估算只看首元素长度
- **文件:行**：[MetadataStorageFromKeeper.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp#L1132)、[L1196](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp#L1196)
- **说明**：`KeeperBlobManager::multiReadBatch(*zookeeper, keeper_paths.size(), keeper_paths.front().size() + 64)` 仅用第一个路径长度估算整批大小；若首路径短、后续路径长（如深层 projection 文件名），批次可能超 Keeper `max_request_size` 触发 `ZBADARGUMENTS`。
- **改法**：遍历取最大路径长度再传入 `multiReadBatch`。
- **严重度**：**建议**

### S3（重点 7 · 合并读补丁边界）：`MergeTask` 合并普通分片并应用旧补丁时 `getSnapshot` 仍会漏补丁版本
- **文件:行**：[SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L632-L637)、对照 [MergeTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTask.cpp#L662-L674)
- **说明**：`SharedMergeTreeMutations::getSnapshot()` 仅在 `params.need_patch_parts == true` 时拉取 `patches` 来拉低 `min_part_metadata_version`（修复了 `SELECT` 和 `MutateTask`）。但 `MergeTask.cpp:662-674` 在普通合并应用 `future_part->patch_parts` 时传的是 `.need_patch_parts = false` 且 `parts_info` 只算了 `future_part->parts`（未含 `patch_parts`）。若普通源分片都已是 `v1` 而应用了 `v0` 补丁，合并阶段 `alter_snapshot` 仍会为空。
- **改法**：在 `SharedMergeTreeMutations::getSnapshot()` 中，当 `params.need_alter_mutations` 为 true（`MergeTask.cpp:671` 在 `!patch_parts.empty()` 时置 `true`）时也把本地补丁的最小 `metadata_version` 纳入 `min_part_metadata_version`（或由 `MergeTask` 侧把 `patch_parts` 纳入 `min_part_metadata_version`）。
- **严重度**：**建议**

### S4（重点 8 · 批量上限）：`readPartitions` 的 `tryGetChildren` / `exists` 未按 `read_batch` 分块
- **文件:行**：[SharedMergeTreePartsUpdater.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp#L98)、[L131](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp#L131)、[L560](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp#L560)
- **说明**：`readPartitions` 对 `record_paths` 按 `batch_size`（`keeper_multiread_batch_size`）分批，但对 `partition_paths` 的 `tryGetChildren` 与 `exists` 直接按 `discovery_batch`（`shared_merge_tree_virtual_parts_discovery_batch`）一次性发送。若用户将 `discovery_batch` 调大超过 `keeper_multiread_batch_size`，单次 multi-read 可能超限。
- **改法**：在调用处取 `std::min(discovery_batch, read_batch)` 或在 `readPartitions` 内同样按 `batch_size` 分块。
- **严重度**：**建议**

### S5（重点 8 · 防线统一）：分区命令/恢复入口的 `table_readonly` 检查
- **文件:行**：[SharedMergeTreePartitionCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L740)、[L905](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L905)、[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L3072)
- **说明**：SQL 层的 `ALTER TABLE ... DROP/DETACH/ATTACH/REPLACE/MOVE PARTITION` 源表侧由 `MergeTreeData::alterPartition` 拦截了 `table_readonly`，目标表侧 `movePartitionToTable` 已补 `dest->assertNotReadonly()`；但 `attachSharedPart`（同时被 `attachRestoredParts` 备份恢复调用）只调了 `assertWritable(*this)` 未查 `table_readonly`。
- **改法**：在 `assertWritable` 或 `attachRestoredParts` 也统一核对 `assertNotReadonly()`，避免绕过 `alterPartition` 的调用路径写入只读表。
- **严重度**：**建议**

---

## 三、其余重点项核查通过记录（无新问题）

- **重点 3（leader 截断会不会没人做）**：已核 `SharedMergeTreePartsUpdateLeader.cpp:450`，`per_az >= 1`、`total >= 1`，只要有活跃副本必选出至少 1 个 leader；`OutdatedPartsQuorumThread` 用缓存副本集分工即使短暂陈旧也会随 watch 刷新在下一轮收敛，不会永久无人处理。
- **重点 5（截断两次扫描、`alter_history`、普通写入重发）**：[SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L958-L1155) 与 [SharedMergeTreeSink.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp#L723-L890) 实现严密：Step 5 删除版本严格 `<= history.closed` 且仅缩短首轮前缀、使用 Step 3 确认后的 `history_stat.version`、保留 `parts_changing` 与 `intention_of_mutation` 守卫；普通写入重发与 `memo` 语义闭合。
- **重点 7（补丁互相合并判定与版本号）**：[SharedMergeTreeMergeSelectingTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp#L186-L200) 的 `canMergeParts` 拒绝跨带命令 ALTER 合并，[SharedMergeTreeMergeMutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp#L390-L397) 取源补丁最小 `metadata_version` 并同步内存列版本，逻辑正确（仅注意 S3）。
- **重点 8（一致读重试与并发等待副本）**：[SharedMergeTreeConsistency.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp#L76-L95) 改调单轮 `tryUpdateFromKeeper()` 消除嵌套重试；[L210-L290](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeConsistency.cpp#L210-L290) 并发问询用 `std::vector<UInt8>` 避开 `vector<bool>` 竞争且 `SnapshotPtr` 生命周期覆盖整个 `waitForAllToFinishAndRethrowFirstError()`，实现干净。
- **官方复用检查**：`AggregatedMetrics::GlobalQuantile` / `GlobalSum`、`listRecursive`、`ProfileEvents::MetadataFromKeeper*`、`getLevelForAdoptedPart`、旧语法拒绝与 `OPTIMIZE` 异常前缀均已直接对齐官方设施，无多余自造。

---

**最终判定：不放行**
