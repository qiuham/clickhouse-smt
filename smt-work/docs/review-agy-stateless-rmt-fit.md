# Stateless 修复专项审查：是否因照搬 RMT / MergeTree 而违背 SMT 自身逻辑

- 审查范围：`docs/2026-12-19-stateless-fix-plan.md` 第十二至十四节与第 21 条中所有“照 RMT / 照 MergeTree”的改法，对照 `/home/ham/work-clickhouse-smt/ClickHouse-official` 工作区 `git diff`（只读，未改代码）
- 评判准绳：SMT 核心模型（共享 S3 + Keeper 元数据树无副本间复制、无复制日志/队列、虚拟分片视图 + 两阶段按需加载、合并/变更靠 Keeper 意图节点全集群认领、结构版本异步生效、`s3_with_keeper` 共享盘含共享 `detached/`），优先核查官方 SMT 痕迹（故障点、ProfileEvents、Settings、系统表、`no-shared-merge-tree` 标签与测试注释）。

---

## 一、总览结论

| 分类 | 条目 | 核心判断 |
|---|---|---|
| **做歪了（3 条）** | **第 13a 条**（强）<br>**第 2 条**（中）<br>**第 14 条**（轻） | **13a** 有官方测试 `04150` 直接反证（SMT partition-move 不走 RMT 逐分片 `canReplacePartition`），照搬强依赖本机全量加载；<br>**第 2 条** 轮间照搬 RMT `waitForProcessingQueue` 只看本副本在途合并、无视他副本意图，且 `alter_sync=0` + `FINAL` 刷了虚拟视图却只扫本地已加载分片；<br>**第 14 条** 把 RMT 写日志项的 10 次重试硬套到 SMT 同步执行期的意图被删/接管，导致 `01443` 几秒内偶发 `ABORTED` |
| **存疑（3 条）** | **第 19 条**<br>**第 21 条**<br>**第 3 条** | **第 19 条** 照搬 RMT 本副本内存表，多副本下他副本执行变更时本副本查 `parts_in_progress_names` 为空；<br>**第 21 条** 第 2 轮已修掉照搬单机 MergeTree 的锁死锁，但仍受 SMT 方式 B `mutate()` 未唤醒 `merge_worker`（白等 10s）与看不到远端失败的制约；<br>**第 3 条** `CHECK TABLE` 仅查本地已加载分片，未涵盖 SMT 懒加载未落本机的共享分片 |
| **合适（10 条）** | **第 8、12、15、5、7、9、13b、13c、18 条**（及第 1、11、16、17 条） | RMT/MergeTree 的底层原因在 SMT 同样成立，或有直接官方 SMT 痕迹印证（如 `04758` 印证第 12 条） |

---

## 二、判定为“做歪了”的条目（含官方痕迹与 SMT 改法）

### 1. 第 13a 条（`REPLACE / MOVE PARTITION` 逐分片 `canReplacePartition`）— **做歪了**

- **代码位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:1282-1287, 1380-1400, 1446-1451`
- **RMT 的原因在 SMT 是否成立**：**不成立**。
  - RMT 的 `REPLACE / MOVE`（`StorageReplicatedMergeTree.cpp:9383, 9679`）在源副本本地直接遍历 `getVisibleDataPartsVectorInPartition`，所有源分片本来就已加载在内存里，逐分片调 `canReplacePartition(part)` 无额外代价。
  - SMT 是共享存储，`hardlinkPart`（`SharedMergeTreePartitionCommands.cpp:544-545`）本就不要求源分片在本机加载；但现改法照搬 RMT 要求每个源分片都必须在本机 `Active/Outdated` 里，缺一个就整表强刷 `parts_updater.updateFromKeeper(true)`，仍缺就报 `ABORTED` 拒绝整个命令，把 RMT 的“本机必有分片”假设硬塞进了 SMT。
- **官方 SMT 痕迹（直接反证）**：
  - 官方测试 `tests/queries/0_stateless/04150_move_partition_inconsistent_granularity.sql:1-6` 明文注释：
    > `-- no-shared-merge-tree: in Cloud/private CI ReplicatedMergeTree is substituted by SharedMergeTree, whose partition-move code does not go through this canReplacePartition granularity check, so the Replicated BAD_ARGUMENTS assertions below do not hold under SMT.`
  - 官方 `MergeTreeSettings.cpp:3202-3206`（`isSMTReadonlySetting`）也明确说明 SMT 允许改 `index_granularity`（`each part carries its own`）。
  - 同时 `02422_insert_different_granularity.sql`（测 `REPLACE PARTITION`，`table_one` 自适应粒度、`table_two` 关闭自适应粒度）没有 `no-shared-merge-tree` 标签。
- **SMT 更自然的改法**：
  1. 区分 `MOVE` 与 `REPLACE`（或查清是否需要像 `04150` 那样不对 `MOVE` 走 RMT 逐分片拒绝，仅保 `02422` 场景）；
  2. 即使要检每个分片是否自适应粒度，在 SMT 不应强迫源表整表 `updateFromKeeper(true)` 或因本机未加载报 `ABORTED`：
     - 快速路径：若 `dest.canUseAdaptiveGranularity()` 为真且支持混合粒度（`enable_mixed_granularity_parts`），或本机已有该分片对象，直接判；
     - 缺失路径：SMT 的 `hardlinkPart` 本来就要 `updateCache({src})` 列举源分片共享盘目录，自适应粒度在磁盘上由 mark 文件扩展名（`.mrk3`/`.mrk4` vs `.mrk2`，即 `MergeTreeIndexGranularityInfo::getMarksExtensionFromFilesystem`）决定，可直接查共享盘元数据，零整表加载、不因副本滞后误报 `ABORTED`。

---

### 2. 第 2 条（`OPTIMIZE` 刷新视图 + 轮间等本副本合并）— **做歪了**

- **代码位置**：`src/Storages/StorageSharedMergeTree.cpp:2322-2341, 2382-2384, 2438-2448`
- **RMT 的原因在 SMT 是否成立**：**前半成立，后两处不成立**。
  - **前半（选合并前刷虚拟视图）成立**：官方有 ProfileEvent `SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus`（`ProfileEvents.cpp:1373`），说明官方 SMT 确有“为合并/状态刷虚拟视图”的机制。
  - **歪点 1（轮间等待照搬 RMT `waitForProcessingQueue`，只看本副本 `getClaimedAndRunningMerges() > 0`）**：
    - RMT 每副本本地都有自己的复制队列，合并一定进本副本队列，所以 `waitForProcessingQueue` 等本副本队列合理。
    - SMT 没有队列，合并由**全集群任意副本**通过 Keeper 意图节点认领执行。当副本 2 正在合并目标分区（Keeper 里已有 `intention-`）时，副本 1 的 `getClaimedAndRunningMerges()` 是 **0**！于是副本 1 上的非 FINAL `OPTIMIZE` 根本不等 `receive_timeout / 10`（30s），而是 200ms × 10 = 2 秒就直接失败退出；合并在本副本跑却能等满 300 秒，行为随“谁领到了意图”剧烈分裂。
  - **歪点 2（`alter_sync = 0` 下 `pullVirtualParts()` 与 `FINAL` 取分区脱节，且每次重试全表直读 Keeper）**：
    - `OPTIMIZE FINAL SETTINGS alter_sync = 0` 在 `:2335` 调 `pullVirtualParts()`（只刷第一阶段 `virtual_parts`，不加载分片），紧接着 `:2338` 仍从本地 `getDataPartsVectorForInternalUsage({Active})` 枚举分区——他副本新建且尚未加载的分区仍被漏掉；且 `pullVirtualParts()` 扫全表所有分区，随后 `SharedMergeTreeMergePredicate` 又直读一次候选分区。
- **SMT 更自然的改法**：
  1. 轮间等待条件改成 SMT 语义：检查目标分区在 `virtual_parts` 中是否仍有活跃 `intention-`（任意副本在合都算），而非只看本副本 `getClaimedAndRunningMerges() > 0`；
  2. 对 `alter_sync != 0` 的 `OPTIMIZE` 保持 `updateFromKeeper(true)`；对单分区 `OPTIMIZE PARTITION p` 只刷目标分区而非全表；对本副本刚写完立即 `OPTIMIZE` 的高频路径，让 `SharedMergeTreeMergePredicate` 或 `noteLocalCommit` 能感知本机已提交分片，避免每次 `OPTIMIZE` 都先整表 `pullVirtualParts()`。

---

### 3. 第 14 条（同步 `OPTIMIZE` 并发中止重选，照 RMT `optimize` 限 `aborted_merges < 10`）— **做歪了（轻度）**

- **代码位置**：`src/Storages/StorageSharedMergeTree.cpp:2370, 2398, 2431`
- **RMT 的原因在 SMT 是否成立**：**不成立**。
  - RMT `StorageReplicatedMergeTree.cpp:6557` 的 `max_retries = 10` 只用于**写 `MERGE_PARTS` 日志项前的瞬时选分片冲突**；一旦写进日志，RMT 同步等待不会被接管或 `TRUNCATE` 抛错中止（`TRUNCATE` 覆盖后日志项直接完成返回）。
  - SMT（官方有 `SharedMergeTreeOptimizeSync` / `Async`，`ProfileEvents.cpp:1398-1399`）的同步 `OPTIMIZE` 在查询线程里真跑合并并持 Keeper 意图，执行期间被 `TRUNCATE` 删掉或被他副本接管触发 `aborted_merges` 是 SMT 独有现象。把 RMT 的 10 次选分片上限硬套到 `aborted_merges` 上，直接导致 `01443_merge_truncate_long`（`b23-c`）在持续 `INSERT + TRUNCATE` 下几秒内用完 10 次就报 `ABORTED`，尽管远未到 `lock_acquire_timeout`（120s），而且同一函数里 `FINAL` 的 `selection_retries` 本来就不限 10 次（只看 `deadline_ms`）。
- **SMT 更自然的改法**：
  - 区分“选不到合并”（非 FINAL 沿用 10 次，FINAL 按 `deadline_ms`）与“执行期意图被 TRUNCATE/接管”（`FINAL` 同样只受 `lock_acquire_timeout`、`checkTimeLimit`、`shutdown_called || shutdown_prepared_called` 约束，不硬卡 10 次）；
  - 遇到 `NotCommittedReason::StructureChanged` 时补一次 `parts_updater.trigger()`（因 `updateFromKeeper(true)` 不调 `applyStructure()`，仅靠循环刷视图推不动结构版本）。

---

## 三、判定为“存疑”的条目（架构契合度有盲区，需知情取舍）

### 4. 第 19 条（`parts_in_progress_names` 照 RMT 只记本副本执行任务）— **存疑**

- **代码位置**：`SharedMergeTreeMutations.h:199-208`、`SharedMergeTreeMutations.cpp:575-587`、`SharedMergeTreeMergeMutateTask.cpp:250-252`
- **架构差异**：
  - RMT 每副本各自执行变更，所以 `ReplicatedMergeTreeQueue` 只记本副本内存任务是完整的。
  - SMT 变更全集群只执行一次，由任意副本（或 `MergeCoordinator` 分派给其它副本）领 Keeper 意图执行。照搬 RMT 只记本副本内存会导致：在多副本场景下，副本 2 正在跑变更，用户在副本 1 查 `system.mutations` 时 `parts_to_do_names` 有值（共享视图），而 `parts_in_progress_names` 为空。
- **官方 SMT 痕迹**：`03716_mutations_parts_in_progress_rmt*.sh` 带 `no-shared-merge-tree`（因其用 `rmt_mutate_task_pause_in_prepare`），但官方同时存在 `PAUSEABLE(smt_mutate_task_pause_in_prepare)`（`FailPoint.cpp:302`），说明官方 SMT 也有 `parts_in_progress_names`。
- **判断**：单副本下（如 `03986`）现实现精确无延迟且无须改动；多副本若需全局可见，更贴 SMT 的做法是把 `parts_updater.getVirtualParts()` 中 `isMutation()` 意图节点的来源分片（去重 + 核分区实例）一并映射出来，本副本内存登记只作零延迟补充。

### 5. 第 21 条（照普通 `MergeTree` 在 `alter()` 写 Keeper 前等前序变更）— **存疑（方向可行，但有两处 SMT 固有摩擦）**

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:989-1035`
- **官方 SMT 痕迹**：
  - 官方 `FailPoint.cpp:155` 存在 **`PAUSEABLE_ONCE(smt_wait_next_mutation)`**（虽无调用点源码，但名字显示官方 SMT 变更链存在显式等待机制）；
  - `02555_davengers_rename_chain.sh`（`no-shared-merge-tree -- have separate test for it`）和 `04660_alter_reuse_column_name_pending_rename.sh`（`no-shared-merge-tree`）说明官方 SMT 在停合并改名链上的行为确实独立于 RMT；而 `03526` 无 `no-shared-merge-tree` 标签，官方 SMT 必须过。
- **第 2 轮已纠偏处**：原稿照搬单机 `MergeTree` 持 `lockForAlter` 等会与 SMT 异步 `applyStructureVersion` 死锁，第 2 轮已按 M1–M3 改为放锁等 + 核 Keeper/本机版本 + 纯结构 ALTER 补 `Check(mutations)` + `shutdown_prepared_called`。
- **仍需正视的两处 SMT 摩擦**：
  1. **方式 B 调度延迟被忽视**：`SharedMergeTreeAlterMutations.cpp:355, 629` 中 `mutate()` 和 `alter()` 只调了方式 A 的 `merge_selecting_task.trigger()`，**从不唤醒方式 B 的 `merge_worker`**，导致默认开方式 B 时新变更常闲等长达 `shared_merge_tree_merge_worker_regular_timeout_ms`（10 秒）——这正是 `03526` 100% 踩中竞态、且加了屏障等待后每条 `UPDATE -> RENAME` 都要白等约 10 秒的直接推手。建议在实现第 21 条时顺手查明并补上方式 B 唤醒；
  2. **远端失败盲区**：单机 `MergeTree` 等待前序变更时，失败立刻可见并抛 `UNFINISHED`；SMT 中前序变更若在**另一副本**持续失败，本副本 `latest_fail_reason` 为空，等待会持续到超时（属于第 10 步已登记的 SMT 已知退化语义）。

### 6. 第 3 条（`CHECK TABLE` 照 RMT 仅查本副本已加载分片）— **存疑（当前阶段可接受）**

- **代码位置**：`src/Storages/StorageSharedMergeTree.cpp:2499-2562`
- **架构差异**：RMT 副本本地持有全量分片；SMT 副本按需加载。当前 `getCheckTaskList` 照 RMT 只取本地 `getVisibleDataPartsVector`，若本副本尚未追平/加载某分片则会漏检（不过两处官方故障点 `smt_check_part_pause_in_check_data` / `after_check_data` 在 `checkDataPart` 前后是合理的）。计划已明确本批只做查询路径、后台 `SharedMergeTreePartCheckThread` 留后续线，届时检查集合应以 Keeper `parts/` 为准。

---

## 四、判定为“合适”的条目（RMT/MergeTree 逻辑在 SMT 同样成立）

| 条目 | 判定 | 原因与官方 SMT 痕迹 |
|---|---|---|
| **第 8 条**（去合并 `Check(metadata)` + 照 RMT `prepare()` 推迟来源版本 > 本副本的分片） | **合适** | 异步结构生效下，落后副本必然在共享 `parts/` 看到新版副本写的分片，而 `getOnFlyMutationCommandsForPart` 只能向新转、不能向旧转；推迟并放回 Keeper 意图还能让已升级副本立刻接手，比 RMT 更自然。INSERT 侧的 O4-4 已单独诚实登记 |
| **第 12 条**（`mutate`/`killMutation`/`syncReplica` 同步 `mutations.update`） | **合适** | **有官方直接印证**：`tests/queries/0_stateless/04758_alter_modify_projection_settings_replicated.sql:23` 明文写明 `-- SYSTEM SYNC REPLICA alone is not enough: on SharedMergeTree it refreshes parts and mutations, not the table structure.` 完全证实官方 SMT `SYNC REPLICA` 就是同步刷 parts + mutations、不刷结构 |
| **第 15 条**（`detached/` 写 `metadata_version.txt` + 现存条目 `CheckStat` + 截断按 RMT 已知边界） | **合适** | 活跃 SMT 分片 `storesMetadataVersionInPartAttributes()=true` 只靠 Keeper 记录，DETACH 删了记录必须落盘搬运；用官方文件名走 `s3_with_keeper` 同盘事务（零 S3 写、全副本共享可见），且 `attachSharedPart` 前置 `assertStructureVersion` 兜住跨副本滞后，无违和 |
| **第 5 条**（混合 ALTER 本地注释/设置） | **合适** | 与 SMT 复用 `ReplicatedMergeTreeTableMetadata`（不含注释/设置）及既有纯设置/注释分支一致，多副本由数据库/Catalog 层复制；唯一小瑕疵是随 RMT 一并继承了“`tryMulti` 失败前本地设置/注释已落盘”，非 SMT 独有 |
| **第 7、9 条**（`RESTART REPLICAS` 不无限等 + 主动重启降 Debug） | **合适** | SMT 原地重启比 RMT detach+attach 更轻量；失败留只读交后台重试防卡死整句 `RESTART REPLICAS`、主动重启降日志级别完全契合 SMT 原地重启逻辑 |
| **第 13b 条**（`MOVE` 目标表反压 `delayInsertOrThrowIfNeeded`） | **合适** | SMT 的 `getMaxPartsCountAndSizeForPartition()` 已接入 `shared_merge_tree_use_too_many_parts_count_from_virtual_parts`；`04202` 无 `no-shared-merge-tree` |
| **第 13c 条**（带投影 `OPTIMIZE DEDUPLICATE` 拒绝） | **合适** | 属于共用 `MergeTask` 投影合并语义，与存储形态无关；`03206` 两个测试均无 `no-shared-merge-tree` |
| **第 18 条**（`ATTACH TABLE` 副本不在 Keeper 降 Warning 留只读） | **合适** | SMT 同样以 Keeper `replicas/<r>` 决定副本是否存在与只读态，`05047` 无 `no-shared-merge-tree` |
| **第 1、11、16、17 条** | **合适** | 组件名强检（官方 `install.sh:245` 全局开启）、`removeImplicitStatistics`、`part_log`、`resetSerializationHints`/`startStatisticsCache` 均为通用或已按 SMT 后台线程适配的逻辑 |

---

## 五、优先级行动建议（供决定是否在本轮修）

1. **最值得优先纠偏（第 13a 条）**：对照 `04150_move_partition_inconsistent_granularity.sql:2-5` 与 `02422_insert_different_granularity.sql`，去掉对“源分片全在本机加载 + 整表 `updateFromKeeper(true)` + 未加载报 `ABORTED`”的强依赖，改走 SMT 共享盘元数据判断（并明确 `MOVE` 是否与官方 `04150` 一致不做此拒绝）。
2. **次优先纠偏（第 2 条 + 第 14 条）**：`OPTIMIZE` 轮间等待改为感知 `virtual_parts` 中目标分区的活跃意图（不再只看本副本 `getClaimedAndRunningMerges()`），`FINAL` 的 `aborted_merges` 不硬卡 10 次而按 `lock_acquire_timeout` 界定，且 `StructureChanged` 时补 `parts_updater.trigger()`。
3. **随第 21 条顺手查（方式 B 唤醒）**：检查 `mutate()` / `alter()` 在默认方式 B 下为何未唤醒 `merge_worker` 导致 10 秒空等。
4. **可暂缓/登记（第 19 条多副本全局 `parts_in_progress`、第 3 条懒加载未落本机分片）**：当前单副本与已约定范围内不阻塞，登记到后续多副本可观测性 / `SharedMergeTreePartCheckThread` 线即可。
