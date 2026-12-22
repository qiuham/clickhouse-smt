# 线 A 设计稿第五稿复审报告（`2026-12-16-line-a-alter-mutations-design.md`）

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-line-a-alter-mutations-design.md`（第五稿）
对照材料：第 0 步实际代码 `/home/ham/work-clickhouse-smt/ClickHouse-cloud`（分支 `smt-cloud`）、第 3 轮审查 `review-agy-line-a-3.md`。

总评：第五稿收敛度很高，我的第 3 轮 **R3-M1…R3-M3 已全部正确解决**，其中对照 `ClickHouse-cloud` 实际代码核实后，**不为 K1 重写独立本地事务的理由完全成立**。复审第五稿新增的 T12 撤销分配与 `retained_patches` / `retired_patch_fences` 细化机制时，发现 **2 处必须改**（1 处 T12 在意向中保存“来源条目原文”会导致多轮合并指数级膨胀超 Keeper 1 MB 上限，且超限撤销后缺少持久化标记会死循环；1 处 §10.4 `repinAfterNewSession` 驱逐已待删保留补丁后与同节“跨会话老查询报错”自相矛盾，会导致静默读旧值）以及 **3 处建议**。修正这 2 处后即可定稿进入编码。

---

## 一、第 3 轮 R3-M1–R3-M3 解决情况核验

| 编号 | 第 3 轮问题 | 第五稿与 `ClickHouse-cloud` 代码核实 | 复审结论 |
|---|---|---|---|
| **R3-M1** | `MetadataStorageFromKeeper` 仅 `getBlobsToRemove` 返回空不够，包装 `MetadataStorageFromDisk` 会导致内存/WAL 泄漏、删块空转 100 轮及 inline 破清单 | 核实 `ClickHouse-cloud` 实际代码（`MetadataStorageFromKeeper.h:51-134`、`.cpp:36-132`）：① 构造内部 `MetadataStorageFromDisk` 已传 `persist_removal_queue_=false`（无 WAL）；② 已显式写 `supportsInlineData()=false`、`supportsEmptyFilesWithoutBlobs()=true`、`isTransactional()=false`；③ 已有 `MetadataStorageFromKeeperTransaction`，`commit/tryCommit` 后立即调用 `forgetQueuedObjects()`（调 `local->recordAsRemoved(queued)` 同步清空 `InMemoryRemovalQueue`），且 `getSubmittedForRemovalBlobs()` 返回空、`hasPendingRemovalBlobs()` 返回 `false`、`getDeadBlobsQueueEstimate()` 返回 `0`。**不采纳“自写一套不转发 `MetadataStorageFromDisk` 的事务”的理由成立**，内存无泄漏、无 100 轮空转。（注：第五稿 §8.1/§21 引用的代码行号已滞后于最新实现，见 R4-S1） | **已正确解决（不重写事务的理由成立）** |
| **R3-M2** | `MergeMutateIntention.h` 临时目录 `_try<N>` 不可行且混装值与 RAII 句柄 | §3.1 已改为本地临时目录保持 26.8 原生名，`<merge\|mutate>_<结果块名>_try<N>` 仅作逻辑名/日志名；拆成纯数据 `MergeMutateIntention` 与不可拷贝 `MergeMutateIntentionGuard`；明确两头文件极简自包含 | **已正确解决** |
| **R3-M3** | §6.2 第 4 步把去重合并检查写在“删、改名”下会漏拦 `ADD COLUMN` | §6.2 第 4 步改为所有改 `/metadata` 的 T1/T2 ALTER 均先读 `/mutations` 版本 M、再同会话全量列分区检查无未产出去重合并，并配 T4′ 带精确 `/mutations` 版本，与 T1/T2 严格互斥 | **已正确解决** |

---

## 二、必须改（2 项）

### R4-M1. T12 撤销分配在意向里存“来源条目原文”会导致多轮合并指数级膨胀超 Keeper 上限，且超限撤销后缺少持久化标记会陷入死循环
- **涉及**：第 3.1 节（第 122 行）、第 5 节 T5/T12（第 166–167、175 行）、第 8.2 节第 7 条（第 389 行）；对照 `ClickHouse-cloud` `SharedPartEntry.{h,cpp}`、`SharedMergeTreeMergeTask.cpp:355-357`。
- **问题 1（指数级膨胀且完全不必要）**：
  第 3.1 节把“来源条目原文（撤销用，T12）”放进 `MergeMutateIntention` 并直接嵌入 `SharedPartEntry`。但第一版 T5 发布（`SharedMergeTreeMergeTask.cpp:355-357`）是把 `entry` 原样复制、填上 `part_id` 后写回 `/parts/<p>/<name>`。
  1. 若 T5 不剥离“来源条目原文”，10 路合并仅需 3–4 层嵌套就会把单个 `SharedPartEntry` 吹爆 Keeper 默认 1 MB 节点上限；
  2. 即使 T5 剥离，一次 100 块合并在分配时把 100 条完整来源条目塞进单个节点也会让 Keeper 节点和网络包暴增；
  3. **核实 `ClickHouse-cloud` 全代码**：对任何**已产出条目（`isProduced() == true`）**，引擎读取的字段只有 `type`（非 `Drop`）、`part_id`（以及日志用的 `create_time`/`creator`）；`block_ids` 与合并意图字段均不再被读取。因此 T12 根本不需要保存“来源条目原文”——条目里已有的 `source_parts[i]` 和 `source_part_ids[i]` 就足以重建合法的已产出条目。
- **问题 2（§8.2 超限撤销后的触发信号与死循环）**：
  第 8.2 节第 7 条称：发布前检查整笔 T5 序列化字节仍超限 → 由清理负责人发 T12 撤销分配，“之后对这个块只分配单块合并”。但存在两个断点：
  1. 清理负责人怎么知道该条目已确定超限（而非普通临时失败）？若不写进条目状态，清理负责人只能干等 1800 秒接管超时；
  2. T12 把来源原样放回 `/parts` 后，来源的借用主人数仍 `< 64`。其他服务（或重启后）看不到“该块曾因超限被撤销”，会按第 7.3 节再次给它分配 `Mutate` → 再次超限 → 再次 T12，陷入**无限“分配→产出→超限→撤销”死循环**。
- **改法**：
  1. 删去 `MergeMutateIntention` 中的“来源条目原文”；T12 直接按 `source_parts[i]` + `source_part_ids[i]` 重建最小已产出条目（`type = Insert`、`part_id = source_part_ids[i]`、`create_time`、`creator`）；同时 T5 发布时清空仅未产出阶段需要的意向字段（`error`、`produce_settings`、`patch_parts` 等）。
  2. 发布前确定超限时，执行者在条目 `error` 中写入专门的不可发布标记/错误码（如 `unpublishable_too_large`），清理负责人见到即可**立即**发 T12（不必等接管超时）；且 T12 重建的来源条目上写入持久化布尔字段 `needs_rewrite = true`——所有服务在 §7.3 见到 `needs_rewrite == true` 的块一律只分配单块合并（重写为新块后自然清除），不再分配 `Mutate`。

### R4-M2. 第 10.4 节“重连移除已待删保留补丁”与“跨会话老查询取快照报错”自相矛盾，会导致老查询静默读出无补丁旧数据
- **涉及**：第 10.4 节（第 447、449 行）、第 4 节（第 146、148 行）。
- **问题**：
  追踪以下时序：
  1. 查询 Q 在会话 S1 拿到老普通块 `all_1_5_0`（数据版本 1）后暂停，尚未调 `getMutationsSnapshot`。此时补丁 57 在 `retained_patches` 中（或仍在工作集 Active 中）。
  2. Keeper 会话 S1 过期并重连为 S2；期间补丁 57 被 `condemned`。
  3. 按第 447 行，`repinAfterNewSession` 发现补丁 57 已进待删 → **把它从 `retained_patches` 移除**（同理，若是 Active 补丁，也会被 `pinWorkingSetParts` 移出 Active）。
  4. Q 恢复并在会话 S2 调 `getMutationsSnapshot(parts)`。按第 449 行，快照去查 `retained_patches` 寻找“需要但无有效占用的保留补丁”——**但它已在第 3 步被删掉了！**
  5. 结果：`getMutationsSnapshot` 找不到任何缺失补丁，**不报错，静默把无补丁的快照交给 Q**，Q 用老块 `all_1_5_0` 读出更新前的脏旧值。
- **改法**：
  在 `state_mutex` 下增加按原分区单调递增的 `lost_patch_fences[orig_partition]`（记录因会话丢失后 `condemned` 而被驱逐的任何补丁——包括 Active 与 `retained_patches`——的最大逻辑版本）。
  `getMutationsSnapshot` 检查：
  1. 若传入的任意普通块满足 `part->info.getDataVersion() < lost_patch_fences[orig_partition]` → **直接抛错**；
  2. 若 `retained_patches` 中存在所需补丁但无当前会话有效占用（例如尚未完成重连重占）→ 同样**抛错**。
  安全性说明：只有已退役的补丁才可能被 `condemned`，其原分区在公共集合中的所有合法新普通块数据版本均 `≥` 该补丁版本（同 `retired_patch_fences` 证明），因此单调保留 `lost_patch_fences` 不会误伤任何后续新查询。

---

## 三、建议（3 项）

### R4-S1. 同步更新第 8.1 节与第 21 节中 `MetadataStorageFromKeeper` 的实际代码引用
- `ClickHouse-cloud` 的现行实现已比第五稿表里写的更完整：
  - `MetadataStorageFromKeeper.h:51-52` 已显式实现 K2（`supportsEmptyFilesWithoutBlobs()=true`、`supportsInlineData()=false`），不再依赖转发；
  - `MetadataStorageFromKeeper.cpp:46-49` 的 `createTransaction()` 已返回 `MetadataStorageFromKeeperTransaction`（不是直接返回本地事务）；
  - 队列排空是在 `MetadataStorageFromKeeperTransaction::forgetQueuedObjects()`（`.cpp:110-132`）提交后同步完成，而非在 `getBlobsToRemove`（`.cpp:84-87`）里排空。
- 建议把 §8.1 K1/K2/K4 和 §21 的现状描述与行号对齐到实际代码，K4 隔离直接加在现有 `MetadataStorageFromKeeperTransaction` 上即可。

### R4-S2. 第 10.5 节登记 `retired_patch_fences` 时同步清理 `missing_parts` / `load_attempts` 并重同步原分区
- `processDropMarkers` 处理补丁退役标记、写进 `retired_patch_fences[orig_partition] = P` 时，须参照 `removed_ranges`（`SharedMergeTreeSync.cpp:766-771`）立刻清除 `missing_parts` 与 `load_attempts` 中原分区数据版本 `< P` 的普通块，并触发 `requestSync(orig_partition)` 以发现覆盖它们的新普通块，避免旧块反复重试加载又反复被 `addPartToWorkingSet` 拒收。

### R4-S3. 第 18 节 H1 的 `waitForSync` 语义对接提醒
- 第 0 步已把 `SYSTEM SYNC REPLICA` 分派到 `StorageSharedMergeTree::waitForSync`（`InterpreterSystemQuery.cpp:2237-2257`）。A1 落地第 6.6 节“取元数据并尝试应用、不等变更”时，核对一下 `LIGHTWEIGHT` / `STRICT` / `PULL` 传参，确保 `SYNC REPLICA ... LIGHTWEIGHT`（官方 `web/04:144`）同样触发元数据拉取与应用。

---

## 四、无问题

1. **第 3 轮其余核心修正均严密闭环**：§7.7 恢复缺行检查、§7.8 `=2/3` 远端等待、§7.2 迟到 KILL 重读全量现存条目并分离本机终态与 Keeper 标记、§7.12 取消清理等覆盖任务结束 + 保留 K 条终态 + T7 分批、§7.9 错误适用补 `≤ 水位`、§6.5 去重合并增查 `getMetadataAsOfDataVersion == 当前结构`、§10.3 补丁栅栏轮次号与完整依据、§10.4 原子移入 `retained_patches`、§10.2 T8 `last_commit` 挡迟到与累计补丁字节上限、§11 `materialize` 受保护临时目录替换。
2. **显式 `IN PARTITION ALL` 建变更时拒绝（§7.15）**：已核实 `ClickHouse-cloud` `MergeTreeData.cpp:9383-9384` 对 `partition_ast.all` 直接抛 `SUPPORT_IS_DISABLED`、`MutateTask.cpp:3789-3794` 必调它，建变更前拒绝完全正确。
3. **线 A 自身零官方文件改动**：已对照 `ClickHouse-cloud` 第 0 步代码确认，线 A 全部落在自有文件里。

---

## 五、剩余未决问题倾向

- **K4（同表硬链接隔离，§8.1 / Q11）**：**强烈赞成**列为启用借用的硬前置条件；直接落在 `ClickHouse-cloud` 已有 `MetadataStorageFromKeeperTransaction` 中（校验 `createHardLink`、`moveFile`/`moveDirectory`/`replaceFile` 的规范化路径落在同一已登记表根目录下），改动小、不碰官方文件。
- **Q1（设置）**：**赞成**第五稿推荐方案（只记两个执行期真读的投影模式设置、前后各比一次、有未产出任务时拒改、卡住走 T12）。
- **Q10（不能 KILL 的变更）**：**赞成**首版拒绝 KILL 全部 ALTER 变更（两家一致，坏数据兜底路径已如实写明有损）。
- **Q12（要不要 T12 撤销分配）**：**强烈赞成加 T12**。没有 T12 时，设置被改、T5 超限、去重合并卡住三种情况只能删分区或删表；按 **R4-M1** 去掉“来源条目原文”并补 `needs_rewrite` 后，T12 实现简洁、零常驻开销，非常划算。
