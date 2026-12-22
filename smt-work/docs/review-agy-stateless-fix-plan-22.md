# SMT Stateless 修复计划审查：第二十二节（RMT 契合度处理）

- 审查对象：`docs/2026-12-19-stateless-fix-plan.md` 第二十二节“RMT 契合度处理”（`:1097-1190`）
- 对照代码：`/home/ham/work-clickhouse-smt/ClickHouse-official` 工作区 `git diff`（只读，未改代码）
- **总体结论：必须改**（方向全部准确、第 13a / 14 / 21 / 19 条均可直接放行；但 **第 2 条有 2 处逻辑漏洞（M1、M2）**、**第 3 条有 1 处只读边界（M3）**，收口后即可放行实现）

---

## 一、逐条结论总览

| 节 / 条目 | 结论 | 核查摘要 |
|---|---|---|
| **22.1 第 13a 条**（撤掉 `assertSourcePartsCanReplace`，02422 记官方跳过） | **放行** | 已核官方 `MergeTreeData::canReplacePartition`（`:11821-11834`）确只查粒度；撤掉并与 `04150_move_partition_inconsistent_granularity.sql:1-7` 及 `MergeTreeSettings.cpp:3204-3205` 对齐，不加自造替代检查，其余非粒度检查完整保留 |
| **22.2 第 2 条**（轮间看全集群意图、FINAL 按虚拟视图列分区） | **必须改（M1、M2）** | `alter_sync=0` 只调 `pullVirtualParts()` 不加载分片，按虚拟视图列出的新分区进 `selectAndClaimForOptimize` 会因本地无分片直接返 `NOTHING_TO_MERGE` 漏合并（自相矛盾于验证 2），且虚拟视图未过滤补丁分区 `__patch_*`；轮间等待排除变更意图也会漏等他副本变更 |
| **22.3 第 14 条**（执行期重选改按 `lock_acquire_timeout`/取消/停机、`StructureChanged` 调 `parts_updater.trigger()`） | **放行** | 已核 RMT `:6555-6685` 的 10 次上限仅管写日志项前冲突；按截止时间+停机/取消兜底且补 `parts_updater.trigger()` 完全契合 SMT 模型 |
| **22.4 第 21 条**（`mutate()`/`alter()` 补 `merge_worker.triggerFast()`） | **放行** | 补齐方式 B 唤醒（与 `onActionLockRemove` 等处既有约定一致），2 行，等第 21 条测完再合 |
| **22.5 第 19 条**（多副本 `parts_in_progress_names` 登记后续） | **放行** | 无失败测试、无官方跨副本痕迹、`03716` 带 `no-shared-merge-tree`，避免自造规则，登记第七节合理 |
| **22.5 第 3 条**（`getCheckTaskList` 开头加 `updateFromKeeper(true)`） | **必须改（M3）** | 无条件调 `updateFromKeeper(true)` 会令只读表（无 Keeper/不在 Keeper）`CHECK TABLE` 直接报错，应加 `if (!is_readonly)` 守卫 |

---

## 二、逻辑漏洞与边界（3 处必须改）

### M1（22.2 第 2 条，必须改）：`OPTIMIZE FINAL SETTINGS alter_sync = 0` 按虚拟视图列分区但 `pullVirtualParts()` 未加载分片，导致静默漏合并且未过滤 `__patch_*` 分区

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:1128, 1133`
- **代码依据**：`SharedMergeTreeMergeSelectingTask.cpp:234-271, 357-359, 446`、`StorageSharedMergeTree.cpp:2322-2341, 2391-2395`
- **漏洞分析**：
  1. **静默漏合并（与验证 2 自相矛盾）**：`SharedMergeTreePartsCollector::collect()`（`:236`）只收集**本机已加载的 `Active` 分片**，`constructFuturePart`（`:446`）也依赖本地分片对象。当 `s2` 写入新分区 `p`、`s1` 立刻执行 `OPTIMIZE TABLE t FINAL SETTINGS alter_sync = 0` 时：
     - `refresh_view()` 走 `pullVirtualParts()`（只刷第一阶段 `virtual_parts`，**不加载 `p` 的分片到 `s1` 内存**）；
     - `FINAL` 从 `virtual_parts` 枚举出 `p` 传给 `merge_one(p)` → `selectAndClaimForOptimize(p, true, ...)`；
     - `grabAllPartsInsidePartition` 过滤本地 `Active` 分片得到空集合 → `selectAllPartsToMergeWithinPartition` 立刻返回 **`SelectMergeFailure::Reason::NOTHING_TO_MERGE`**；
     - `merge_one`（`:2391-2395`）收到 `NOTHING_TO_MERGE` 当作“已无需合并”直接返回成功——**分区 `p` 根本没被合并**，验证 2 会直接失败！
  2. **补丁分区与已删分区未过滤**：`parts_updater.getVirtualParts()` 包含轻量更新的 `__patch_*` 分区（而原 `getDataPartsVectorForInternalUsage({Active})` 默认只取 `Regular`），直接传入 `OPTIMIZE FINAL` 会误把 `__patch_*` 当普通分区跑 `selectAllPartsToMergeWithinPartition`；同时应排除“真实记录全被同分区删除范围覆盖”的分区。
- **必须改法**：
  1. 从 `parts_updater.getVirtualParts()` 列分区时，显式跳过 `isPatchPartitionId(partition_id)`，且只保留至少有一条未被同分区删除范围覆盖的真实分片记录的分区。
  2. 解决 `alter_sync = 0` 下选未加载分区的矛盾（推荐方案 A，更符合 SMT 语义）：
     - **推荐方案 A**：`OPTIMIZE` 选合并前的 `refresh_view()` 统一调 `parts_updater.updateFromKeeper(/*force=*/ true)`。理由：在 SMT 中“加载分片”只是读共享盘元数据（无 RMT 跨副本数据拉取），且认领意图本来就需要本机有分片对象；`alter_sync = 0` 与 `!= 0` 在 SMT 里的本质区别是 **`SharedMergeTreeOptimizeAsync`（投后台队列立刻返回、不等合并完成）vs `SharedMergeTreeOptimizeSync`（前台执行并等待）**，不是“不加载元数据而把新分区误判成 `NOTHING_TO_MERGE`”。这样验证 2 严格成立。
     - **备选方案 B**：若坚持 `alter_sync = 0` 不加载分片，则不能按 `virtual_parts` 枚举未加载分区（否则必走 `NOTHING_TO_MERGE`），需撤掉验证 2 并登记 `alter_sync = 0` 仅覆盖本机已加载分区。

---

### M2（22.2 第 2 条，必须改）：轮间等待排除“变更意图”会漏等他副本在途变更

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:1127`
- **代码依据**：`StorageSharedMergeTree.cpp:2629-2648`（`partIsAssignedToBackgroundOperation`）、`SharedMergeTreeMergeSelectingTask.cpp:66`
- **漏洞分析**：
  - 计划写“看目标分区里有没有**合并**意图记录（记录名带 `MergeMutateIntention::PREFIX`、解析后不是变更）”。
  - 但 SMT 的合并谓词与 `partIsAssignedToBackgroundOperation` 对**所有 `intention-`**（无论合并还是变更）一视同仁：只要副本 2 正在目标分区执行变更意图（`intention-p_0_0_0_1`），副本 1 的 `OPTIMIZE` 就无法选入该分片。排除变更意图会让副本 1 误以为无在途操作，200ms × 10 = 2 秒直接失败。
- **必须改法**：
  - 轮间等待改为检测目标分区（无指定分区时看所有非补丁分区）中是否存在**任意 `MergeMutateIntention::isIntention(name)`** 节点（合并与变更意图都算），无需反序列化意图内容，既更准确又省开销。

---

### M3（22.5 第 3 条，必须改）：`getCheckTaskList` 无条件调 `updateFromKeeper(true)` 会破坏只读表的 `CHECK TABLE`

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:1168`
- **代码依据**：`StorageSharedMergeTree.cpp:2500-2525`、`StorageReplicatedMergeTree.cpp:10409-10435`
- **漏洞分析**：
  - 官方 RMT `getCheckTaskList` 不访问 Keeper，只读表（Keeper 暂时不可达或副本不在 Keeper）仍可检查本地已有分片。
  - 若 SMT `getCheckTaskList` 无条件调 `parts_updater.updateFromKeeper(/*force=*/ true)`，只读表会因 `getZooKeeper()` 直接抛异常，反而比原来退化。
- **必须改法**：
  - 改为 `if (!is_readonly) parts_updater.updateFromKeeper(/*force=*/ true);`（仅多 1 个条件，活跃表同步追平最新分片，只读表仍可查本地分片）。

---

## 三、官方依据与 SMT 逻辑契合度评估

1. **第 13a 条**：直接接续官方 `04150` 注释与 `MergeTreeSettings.cpp:3204-3205`，撤掉过度照搬 RMT 的本机全加载与粒度拒绝，并拒绝自造替代规则，非常到位。
2. **第 14 条**：准确区分 RMT 的写日志重试（10 次）与 SMT 的同步执行期意图被删/接管（按 `lock_acquire_timeout` + 取消/停机），并补上 `StructureChanged` 时的 `parts_updater.trigger()`，完全顺应 SMT 模型。
3. **第 21 条（方式 B 唤醒）与第 19 条（登记后续）**：前者修补本仓库既有 A/B 双唤醒约定遗漏，后者克制不自造跨副本语义，均合理。
4. **官方文件改动**：第二十二节全程**零官方文件改动**，全部收敛在 SMT 自有文件。
