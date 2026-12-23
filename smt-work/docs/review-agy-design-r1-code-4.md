# `design-r1` 第 4 轮代码审查报告（agy）

- 审查范围：`git diff 04624bf12..f9e797c70 -- src`（commit `f9e797c70`，共 5 个文件，+79 / -22 行）
- 审查方式：只读代码与 diff，不改代码、不编译、不动 git；仅对本轮改动引入或未修好且可构造逐步反例的条目列“必须改”。

---

## 一、必须改的问题

无。对本轮 4 项改动逐一构造了并发交错与边界场景，均未能推翻。

---

## 二、既有问题

无新增需单列的既有问题。

---

## 三、建议项

### S1：`installPart` 在新分区刚被列出、尚未读完（`known == end()` 且位于 `view.incomplete`）时保守拒装

- **文件:行**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:1028-1044`
- **逐步时序**：
  1. 新分区 `p` 在 `zxid = 100` 随首个 part `p_0_0_0` 创建；另一分区 `q` 在 `zxid = 105` 更新 `virtual_parts`。
  2. 副本 R3 的 `updateVirtualParts` 执行 `applyListing([p, q], round, 105)`：`view.listing_zxid` 推进到 `105`，`p` 进入 `view.incomplete`、尚未进入 `view.partitions`。
  3. 此时 `installPart("p", "p_0_0_0", 100, loaded)` 拿到的 `known == end()`，回退用 `known_zxid = view.listing_zxid (105) >= 100`，判定“已删除”返回 `false`。
- **后果**：无正确性风险——`loadSharedPartFromKeeper` 路径会退回 `updateFromKeeper(true)` 等本轮读完后正常加载；`loadPartForDistributedRead` 返回 `nullptr` 由并行副本读走常规重试。仅多一次不必要的回退/重试。
- **改法**：若希望避免该保守误拒，可在 `known == view.partitions.end() && view.incomplete.contains(partition_id)` 时不把 `view.listing_zxid` 当作缺席证明（`p` 仍在 `incomplete` 中，后续轮次必然读它并清理已删 part）；不改也完全安全。
- **严重度**：**建议**

---

## 四、第 3 轮修复与本轮改动核验

| 修改点 | 核验结论 |
|---|---|
| `SharedMergeTreePartsUpdater::installPart`（`SharedMergeTreePartsUpdater.cpp:1022-1049`、`StorageSharedMergeTree.cpp:2152-2181`） | 通过：核对全部写入/合并/补丁/阻断范围缩减路径均会 `Set(parts/<p>)` 与 `Set(virtual_parts)`；持 `switch_mutex` 与 `switchPartition` 互斥，且先检查 `virtual_parts` 的 `known_zxid >= record_czxid` 再查 `partCoveredByDropRange`（锁序与 `switchPartition` 一致，无死锁），`loadPartForDistributedRead` 与 `loadSharedPartFromKeeper` 对 `false` 的处理均安全 |
| 补丁分区携带原分区边界状态（`SharedMergeTreePartsUpdater.cpp:737-745, 851-855`） | 通过：`makePlan` 记录 `boundary_partition_id` 与 `boundary_state`，`switchPartition` 同时校对补丁分区和原分区的 `virtual_parts.isSame`；当原分区处于 `incomplete` 时 `isSame` 自动返回 `false` 推迟切换，不会带入被 drop range 覆盖的补丁 |
| 强制同步在 `update_mutex` 内生成计划 + `!virtual_parts.apply()` 置 `complete = false` + `finishCatchUp` 返回 `applied`（`SharedMergeTreePartsUpdater.cpp:277-289, 596-599, 881-929, 1296-1300`） | 通过：核对 `makePlan` 持锁顺序（`plan_mutex` / `virtual_parts.mutex` / `parts_lock` / `applied_mutex` / `local_commits_mutex` 均不反拿 `update_mutex`），无锁序反转；空表（0 分区）下 `all_verified == true` 且 `listing_round >= 1`，正常推进水位与解除恢复；`updateFromKeeper(true)` 仅在整轮校验并应用后才返回 `true` |
| `SharedMergeTreeInterserverEndpoints.cpp:641` 注释更新 | 通过 |

---

放行
