# `design-r1` 第 3 轮代码审查报告（agy）

- 审查范围：`git diff b1bbaa5d7..04624bf12 -- src`（commits `9552d9a46` + `04624bf12`，共 9 个文件，+51 / -36 行）
- 审查方式：只读代码与 diff，不改代码、不编译、不动 git；仅能构造出逐步反例的条目列为“必须改”。

---

## 一、必须改的问题

### M1：`all_verified` 仅放在 `finishCatchUp` 中拦截，未纳入 `catchUpLocally` 的返回值，导致同步 `updateFromKeeper(true)` 与后台新一轮 `applyListing` 重叠时返回成功却不推进水位、不解除恢复

- **文件:行**：
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:867-886`（`finishCatchUp` 新增 `all_verified` 判断）
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:1250-1253`（`catchUpLocally` 仍返回未含 `all_verified` 的 `complete`）
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:277-285`（`tryUpdateFromKeeper` 释放 `update_mutex` 后再调 `catchUpLocally`）
  - 关联路径：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:591-596`（`!virtual_parts.apply(...)` 未置 `complete = false`）
- **逐步时序（反例 A：纯本机两线程竞态，无需滞后 Keeper 即可触发）**：
  1. 副本处于正常运行状态（后台 `PartsUpdater::run()` 活跃）；此前一次 `ALTER TABLE ... DETACH/REPLACE PARTITION` 将 Keeper 的 `alter_partition_version` 从 `1` 推到 `2`（或者此前触发了 `startRestoring()` 使 `restoring_until_round == 6`）。
  2. **线程 A**（执行 `updateFromKeeper(/*force=*/ true)`，例如 `UPDATE` 默认 `update_sequential_consistency = 1`、`SYSTEM SYNC REPLICA` 或 `SELECT ... SETTINGS select_sequential_consistency = 1`）进入 `tryUpdateFromKeeper`（`L277`）：
     - 持有 `update_mutex`，运行 `updateVirtualParts(/*force_direct=*/ true)`（第 6 轮）：所有分区都完成校验（`verified_round = 6`），`listing_round = 6`，`alter_partition_version = 2`，返回 `complete = true`。
     - 在 `L284` **释放 `update_mutex`**，准备进入 `L285` 的 `catchUpLocally(/*force=*/ true)`。
  3. **线程 B**（后台 `PartsUpdater::run()`，被并发写入 watch 或定时唤醒）获取 `update_mutex`，开始第 7 轮 `updateVirtualParts()`：
     - 执行 `L479`：`virtual_parts.applyListing(partitions, /*round=*/ 7, ...)`，将 `virtual_parts.listing_round` 推进到 **`7`**，而此时已有分区的 `verified_round` 仍是 **`6`**（尚未执行到 `L530` `markVerified` / `L592` `apply`）。
  4. **线程 A** 执行 `catchUpLocally(/*force=*/ true)`：
     - `makePlan()` 取到的 `plan.snapshot`：`listing_round == 7`、`incomplete` 为空、各分区 `verified_round == 6 < 7`，`plan.complete == true`。
     - 线程 A 完成所有需要切换的分区（`complete` 保持 `true`），在 `L1250` 调用 `finishCatchUp(plan, /*complete=*/ true)`：
       - `L872-876` 计算 `all_verified`：`6 >= 7` 为 **`false`**！
       - `L877` `if (complete && all_verified && ...)` **不进入**：`storage.finishRestoring(...)` **未调用**、`applied_view_zxid` **未推进**、`storage.applied_alter_partition_version` **仍停留在旧值 `1`**！
     - `L1253`：**`catchUpLocally` 返回 `complete`（`true`）**！
     - `L285`：`tryUpdateFromKeeper` 返回 `true && true`（`true`）！
     - `updateFromKeeper(/*force=*/ true)` **不重试，直接向调用方返回成功**！
- **逐步时序（反例 B：从主副本拉取快照后直读滞后 Keeper follower，`!virtual_parts.apply()` 路径同因）**：
  1. 副本 R2 在第 5 轮通过 `applyLeaderSnapshot` 获得分区 `p` 的较新状态 `v5`（`verified_round = 5`）。
  2. 随后直读 Keeper（第 6 轮，`listing_round = 6`）落到略滞后的 Keeper follower，读到 `p` 的旧状态 `v4`：`L592` `virtual_parts.apply(...)` 拒绝旧状态返回 `false`，`p.verified_round` 保持 `5 < 6`，但 `L592` **未置 `complete = false`**，`updateVirtualParts` 返回 `true`。
  3. 随后的 `finishCatchUp` 因 `all_verified == false` 跳过推进水位和解除恢复；而 `catchUpLocally` 仍返回 `true`，`PartsUpdater::run()` 也因 `complete == true` 退回空闲定时器（默认 60s），不尽快重试。
- **后果**：
  - `updateLightweight`（`update_sequential_consistency = 1`，`SharedMergeTreeLightweightUpdate.cpp:208, 217`）在 `updateFromKeeper(true)` 返回成功后读到旧的 `applied_alter_partition_version`（`1` 而非 `2`），提交时必然命中伪 `ZBADVERSION` 冲突并白跑整轮重算（重试耗尽时误报 `ABORTED`）。
  - `SYSTEM SYNC REPLICA` / `syncForSequentialConsistency` 返回成功后，`applied_view_zxid` 仍旧、且 `restoring_until_round` 仍未清零，紧随其后的 `SELECT` 仍报 `ABORTED`（副本仍在恢复中）。
- **改法**：
  1. 将 `all_verified`（连同 `plan.snapshot.listing_round == 0 || !plan.snapshot.incomplete.empty()`）收口为 `plan.complete` / `finishCatchUp` 的返回值：
     - 在 `makePlan()` 取出 `plan.snapshot` 后即判断 `all_verified`（若为 `false` 则置 `plan.complete = false`），或让 `finishCatchUp(plan, complete)` 返回 `bool applied`（即 `complete && all_verified && plan.snapshot.incomplete.empty() && plan.snapshot.listing_round != 0`），并让 `catchUpLocally` 返回该值（而非原始 `complete`）。这样 `updateFromKeeper(/*force=*/ true)` 在与新一轮 `applyListing` 重叠时会自动重试直至真正推进水位并解除恢复。
  2. 在 `SharedMergeTreePartsUpdater.cpp:592` 的 `if (!virtual_parts.apply(changed[i], std::move(*partition)))` 分支补上 `complete = false;`，使本轮未校验通过的分区触发快速退避重试而非进入空闲等待。
- **严重度**：**必须改**

---

## 二、建议项

### S1：`SharedMergeTreeInterserverEndpoints.cpp:641` 注释残留已删除的 `cached replica set` 描述

- **文件:行**：`src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:641`
- **说明**：`04624bf12` 已移除 `replicaIsActive` 检查，但 `SharedMergeTreeDataPartsFetchEndpoint::processQuery` 的注释仍写着 *"every check below is against the local virtual-part view and the cached replica set"*，建议删去 *"and the cached replica set"* 避免误导。
- **严重度**：**建议**

---

## 三、第 2 轮其余修复核验

| 修改点 | 核验结论 |
|---|---|
| `SharedMergeTreeLightweightUpdate.cpp:233, 287-289`（`assertNotReadonly()` + `makeQueryContext()` + `setQueryMetadataCache(nullptr)`） | 通过：`Context::createCopy` 保留 `process_list_elem`、`external_tables_mapping` 与 `session_context`；`makeQueryContext()` 使 `getQueryContext()` 指向 `context_copy` 本身，缓存真正失效，且 `context_copy` 栈上保活覆盖整个 `executor.execute()`，多次重算均安全 |
| `SharedMergeTreeSinkPatch.cpp:200-206`（`structure_changed()` 遇 `czxid` 变化直接抛 `ABORTED`） | 通过：副本被删重建不再误触 `recompute()` |
| `StorageSharedMergeTree.cpp:2116-2125`（`startRestoring()` 先 CAS 取最大 `restoring_until_round`，再 `++restorings_started`） | 通过：与 `getStorageSnapshot()` 前后双检配合形成严密 `seq_cst` 屏障，无法绕过 |
| `SharedMergeTreeMutations.{h,cpp}` + `SharedMergeTreeRestartingThread.cpp:288`（`was_away` 仅由 `noteRestored()` 在 `updateFromKeeper(true)` 成功后清零） | 通过：激活中途失败保留 `was_away`，且 `by_znode` 未丢条目之前在线截断由 `alter_gone` 接住 |
| `StorageSharedMergeTree.{h,cpp}` + `SharedMergeTreePartsUpdater.cpp:855`（`switchSharedParts` 接收 `const DataPartsVector * to_replace = nullptr`，`old_parts` 失效元数据缓存，同名 `Outdated` 仅在 `to_replace != nullptr` 时摘除） | 通过：全部 3 处调用点核对无误；`loadSharedPartObject` 已在加载新 part 前对路径整棵子树失效，无需对 `L2073` 重复失效 |
| `SharedMergeTreePartsUpdater.cpp:802-821`（`being_committed` 使分区本轮跳过并置 `plan.complete = false`） | 通过：后台由 `BackgroundJobsAssignee` 退避重试，同步 `updateFromKeeper(true)` 在退避循环内等待本地 `INSERT` 完成 |
| `SharedMergeTreeInterserverEndpoints.cpp:589, 648`（去掉 `replicaIsActive` 检查） | 通过：仍校验 `expected_generation`、`!isTableReadOnly()` 与 `partRecordMatches`（含 `record_czxid` 和 `metadata_version`），外加 interserver 鉴权，无安全性或陈旧数据问题 |

---

不放行
