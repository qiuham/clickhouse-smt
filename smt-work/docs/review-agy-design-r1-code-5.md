# `design-r1` 第 5 轮代码审查报告（agy）

- 审查范围：`git diff f9e797c70..58cb593dd -- src`（commit `58cb593dd`，共 4 个文件，+62 / -19 行）
- 重点核查：① 锁顺序是否会死锁；② 补丁分区重读顺序是否存在遗漏窗口；③ `installPart` 持锁查 Keeper 与 `VirtualParts::findRecord`。
- 审查方式：只读代码与 diff，不改代码、不编译、不动 git；仅对本轮改动引入或未修好、且能给出逐步反例的条目列“必须改”。

---

## 一、必须改的问题

### M1：补丁分区先标 `incomplete` 再重读只覆盖了 `changed` 原分区，漏掉了 `absent`（`removeConfirmedAbsent`）原分区，存在窗口让已删除的旧补丁复活

- **文件:行**：
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:483-498`（`removeConfirmedAbsent` 先删掉原分区及其 drop range）
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:569-586`（仅按 `changed_set` 将对应补丁分区标 `incomplete` 并排到后面重读）
  - 关联依据：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:138-156`（`cleanupEmptyPartitions` 在补丁分区无记录、但空目录 `parts/patch-xxx-p` 尚存时即可删除空原分区 `parts/p`）；`src/Storages/SharedMergeTree/VirtualParts.cpp:146-151`（`removeConfirmedAbsent` 同时从 `partitions` 和 `incomplete` 移除原分区）
- **逐步时序**：
  1. 副本 R2 的 `virtual_parts` 中持有：原分区 `p`（含 drop range `p_0_10_10`）与补丁分区 `patch-xxx-p`（含被该范围覆盖的补丁 `patch-xxx-p_1_1_0_5`，`data_version = 5 <= 10`）。
  2. 副本 R1 的 `ReduceBlockingPartsTask` 依次完成：先从 `parts/patch-xxx-p` 删除 `patch-xxx-p_1_1_0_5`（移入 `outdated_parts`），再从 `parts/p` 删除 `p_0_10_10`，随后 `cleanupEmptyPartitions`（`ReduceBlockingPartsTask.cpp:138-156`）见 `parts/patch-xxx-p` 已空（但目录本身尚未到清理时间，仍在 `parts/` 下）便删掉空目录 `parts/p`。
  3. 副本 R2 运行第 `R` 轮 `updateVirtualParts`：
     - `L479`：`partitions` 包含 `patch-xxx-p`，**不含 `p`**；
     - `L480`：`applyListing` 把 `p` 放进 `absent` 并标 `incomplete`；`patch-xxx-p` 仍在 `partitions` 中，**未标 `incomplete`**；
     - `L492`：`exists(parts/p)` 返回 `ZNONODE`，立即调用 **`virtual_parts.removeConfirmedAbsent("p")`**，把 `p`（连同 `p_0_10_10`）从 `virtual_parts.partitions` 和 `virtual_parts.incomplete` 中**同时擦除**；
     - 此时 `updateVirtualParts` 正在 `L500-565` 分批执行 `exists(paths)`，尚未走到 `L569-586`（`patch-xxx-p` 仍未标 `incomplete`，且仍持有含 `patch-xxx-p_1_1_0_5` 的旧记录！）。
  4. **并发 `scheduleCatchUp()`** 在 `L492` 与 `L586` 之间运行：
     - `makePlan()` 读取 `virtual_parts.get()`：`p` 已不在 `partitions` 且不在 `incomplete`（`boundary_state` 为空，**无 drop range**），`patch-xxx-p` 不在 `incomplete` 且仍含旧记录 `patch-xxx-p_1_1_0_5`；
     - `covered_by_drop_range(patch-xxx-p_1_1_0_5)` 为 `false`，于是 `wanted` 与 `entry.to_load` 纳入已删除的 `patch-xxx-p_1_1_0_5`；
     - 若该补丁在 `L586` 前加载完成（或仍在 `fetches` 中已加载），`switchPartition` 核对 `virtual_parts.isSame("patch-xxx-p", old_state)` 为 **`true`** 且 `virtual_parts.isSame("p", nullptr)` 为 **`true`**，遂调用 `switchSharedParts(..., &to_replace)` 摘掉本地同名 `Outdated` 并**将已删补丁 `patch-xxx-p_1_1_0_5` 重新激活**！
  5. 若此时有新 `INSERT` 重建分区 `p`（块号重置从 `0` 起算，生成 `p_0_0_0`，`data_version = 0 <= 5`）且在第 `R` 轮切完 `patch-xxx-p` 之前可见，查询新分区 `p_0_0_0` 会将旧已删分区的补丁 `patch-xxx-p_1_1_0_5` 应用到新行上；即便无新写入，也会尝试加载已移入 `outdated_parts` / 已被 S3 删除的对象并复活已删补丁，直接违背本轮 openai M2 的不变量。
- **后果**：在 `L492`（移除已缺席原分区）到 `L586`（标补丁分区 `incomplete`）之间，并发计划会把“已无 drop range 的缺席原分区”和“仍含旧被覆盖补丁的补丁分区”组合到一起，复活已删补丁，极端情况下配合分区重建会污染新分区查询结果。
- **改法**：
  - 在 `L492` 调用 `virtual_parts.removeConfirmedAbsent(p)` **之前**，若 `p` 是普通分区（`!isPatchPartitionId(p)`），先把 `partitions` 中所有以 `p` 为原分区的补丁分区（`isPatchPartitionId(id) && getOriginalPartitionIdOfPatch(id) == p`）标为 `virtual_parts.setIncomplete(id, true)`，并将 `p` 记入集合（在 `L572` 与 `changed_set` 合并），保证这些补丁分区在 `p` 被移除之前即不可被计划切换，且一定在本轮后半段重读并清除 `incomplete`。
- **严重度**：**必须改**

---

## 二、既有问题

无新增需单列的既有问题。

---

## 三、建议项

### S1：`installPart` 在 `!known.partition_known` 时持 `switch_mutex` 执行同步 Keeper `exists` RPC

- **文件:行**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:1048-1057`
- **说明**：
  1. 锁序核查无死锁（见第四节 DAG），但持 `switch_mutex` 发起同步网络 RPC `storage.getZooKeeper()->exists(...)` 在 Keeper 抖动时会阻塞并发的 `makePlan`、`switchPartition` 以及持 `update_mutex` 等 `switch_mutex` 的 `tryUpdateFromKeeper`。
  2. 另外，在开启 `shared_merge_tree_read_virtual_parts_from_leader = true` 且本副本 Keeper 会话略滞后于主副本快照时，`exists` 读到滞后 follower 可能短时接受一条主副本快照已确认删除的分区记录（后续 `makePlan` 仍会按 `local_by_partition` 将其清理，不致永久残留）。
- **改法**：当前可接受；若后续观测到锁争用，可仅在 `view.listing_zxid` 不覆盖或需要时查 Keeper，或在释放/重检策略上优化。
- **严重度**：**建议**

---

## 四、重点核查结果：锁顺序死锁分析与其余改动核验

### 1. 锁顺序死锁分析（结论：**无死锁**）

逐一核对了涉及 `update_mutex`、`switch_mutex` 及其上下游全部锁的获取路径：

```
activation_mutex (shared in Sink::catch; unique leaf in RestartingThread)
  └─> update_mutex (tryUpdateFromKeeper / run / pullVirtualParts / updateFromKeeper)
        └─> switch_mutex (tryUpdateFromKeeper -> makePlan; 另有 scheduleCatchUp -> makePlan/switchPartition, catchUpLocally -> switchPartition, installPart)
              ├─> plan_mutex ─> virtual_parts.mutex (makePlan)
              ├─> virtual_parts.mutex (switchPartition -> isSame; installPart -> findRecord / partCoveredByDropRange)
              ├─> data_parts_mutex (lockParts) ─> MetadataStorageFromKeeperCache::mutex (makePlan / switchPartition / installPart)
              ├─> applied_mutex (makePlan / switchPartition -> noteApplied)
              ├─> local_commits_mutex (makePlan / switchPartition)
              └─> pooled_session_mutex (installPart -> getZooKeeper; noteSessionLost 无锁)
```

- 严格构成有向无环图（DAG）：
  - `switch_mutex` 内部从不获取 `update_mutex` 或 `activation_mutex`；
  - `plan_mutex`、`virtual_parts.mutex`、`data_parts_mutex`、`applied_mutex`、`local_commits_mutex`、`pooled_session_mutex` 内部均不反拿 `switch_mutex` 或 `update_mutex`；
  - `fetches_mutex` 与 `switch_mutex`、`update_mutex` 完全不嵌套。
- 因此 `makePlan()` 全程持 `switch_mutex` 与 `tryUpdateFromKeeper()` 在 `update_mutex` 内调 `makePlan()` **不会造成死锁**。

### 2. 其余改动核验

| 修改点 | 核验结论 |
|---|---|
| `makePlan` 持 `switch_mutex`（`SharedMergeTreePartsUpdater.cpp:704`） | 通过：彻底关闭 `makePlan` 与 `installPart` 之间“读视图和读本地 parts 之间插队安装已删 part”的竞态；无死锁 |
| `changed` 内普通分区先于补丁分区读取 + `stable_partition` + 按 `regular_count` 切批（`SharedMergeTreePartsUpdater.cpp:569-596`） | `changed` 内部顺序正确（`isNewer(S, S)` 为真，未变补丁分区重读也能清 `incomplete`；`readPartitions` 失败则保持 `incomplete`）；唯漏掉 `absent` 原分区的 `removeConfirmedAbsent` 窗口（见 **M1**） |
| `VirtualParts::findRecord` 与 `boundary_state` 只保留 `stat`（`VirtualParts.{h,cpp}`、`SharedMergeTreePartsUpdater.cpp:765`） | 通过：避免拷贝整个 `VirtualParts::Snapshot` 与原分区记录表；`VirtualParts::isSame` 仅比较 `stat` 四个字段，语义等价 |

---

不放行
