# SMT Stateless 修复计划审查：第二十二节（第 2 轮）

- 审查对象：`docs/2026-12-19-stateless-fix-plan.md` 第二十二节（第 2、5、6、7 小节修订，`:1120-1221`）
- 审查范围：增量核查 M1–M3 收口情况（逻辑漏洞/边界、官方痕迹、SMT 逻辑契合度，只读未改代码）
- **总体结论：放行**（M1–M3 均已严密收口，无新的必须改项，可进入实现）

---

## 一、三方面复核（M1–M3 逐条收口）

| 项 | 第 1 轮问题 | 本轮修订核查 | 结论 |
|---|---|---|---|
| **M1**（22.2 第 2 条） | `FINAL + alter_sync = 0` 按虚拟视图列分区但 `pullVirtualParts()` 未加载分片导致静默 `NOTHING_TO_MERGE` 漏合并；未过滤 `__patch_*` 补丁分区与删除范围全覆盖分区 | 已闭环（`:1128-1130, 1200-1220`）：<br>1. 列分区跳过 `isPatchPartitionId`，复用 `:2591-2605` 抽公共小函数仅保留含未被删除范围覆盖的真实分片记录的分区；<br>2. `refresh_view` 统一用 `updateFromKeeper(true)`，并写清与旧版 `pullVirtualParts()` 的类比偏差：`alter_sync = 0` 的异步语义体现在 `enqueueClaimedMerge` 投后台立即返回（`SharedMergeTreeOptimizeAsync`），而在 SMT 中加载仅读共享盘元数据、是 `selectAndClaimForOptimize` 认领意图的前置条件，验证 2 得以成立。 | **放行** |
| **M2**（22.2 第 2 条） | 轮间等待排除变更意图会漏等他副本在途变更 | 已闭环（`:1127, 1202`）：目标分区（无指定时看所有非补丁分区）内检查任意 `MergeMutateIntention::isIntention(name)`（合并与变更意图一并计入、不反序列化内容），叠加本副本 `getClaimedAndRunningMerges() > 0`，与 `partIsAssignedToBackgroundOperation` 语义一致。 | **放行** |
| **M3**（22.5 第 3 条） | `getCheckTaskList` 无条件 `updateFromKeeper(true)` 破坏只读表 `CHECK TABLE` | 已闭环（`:1169, 1203`）：仅在 `!is_readonly` 时调 `updateFromKeeper(true)`（活跃表 Keeper 错照抛可重试），只读表照 RMT 只查本机已有分片不碰 Keeper。 | **放行** |

---

## 二、官方痕迹与 SMT 契合度复核

- **13a、14、21、19、2、3 全部对齐 SMT 共享盘 + Keeper 意图模型**，零官方文件改动，无新增比官方更保守的自造机制。
- 新旧对比清晰诚实（`:1205-1220`），把“第十四节用 `pullVirtualParts()` 类比 RMT 拉日志错了一层”交代到位。

---

## 三、实现阶段小提醒（不阻塞放行）

- **轮间等待里的每 1 秒刷新（`:1127`）**：等待循环内部只需要观察 `virtual_parts` 中目标分区的 `intention-` 是否消失，每 1 秒刷新一次可直接调轻量的 `parts_updater.pullVirtualParts()`（无需在等待中途反复加载中间分片），等退出轮间等待、进入下一轮选合并前再由外层 `refresh_view()` 调 `updateFromKeeper(true)` 一次性加载最终分片即可。
- 顺带小笔误：`:1219` 写的 `SYSTEM SYNC REPLICA … PULL` 实际应为 `LIGHTWEIGHT`（`PULL` 不加载分片）。
