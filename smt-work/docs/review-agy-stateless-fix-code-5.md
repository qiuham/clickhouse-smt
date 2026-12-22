# Stateless 失败修复代码审查（第 5 轮：第 4 轮 M1 收口与 `busy()` 定论复核）

- 审查对象：`/home/ham/work-clickhouse-smt/ClickHouse-official` 工作区 `git diff`（`SharedMergeTreeAlterMutations.cpp`、`SharedMergeTreeMutations.{h,cpp}`、`StorageSharedMergeTree.cpp`），对照 `docs/2026-12-19-stateless-fix-plan.md`“第 21 条实现结果”第 7 小节与“二十二节实现结果”第 3a 小节。
- 总体结论：**放行**

---

## 一、逻辑漏洞与边界

### 1. 第 4 轮 M1（`wait_cutoff` 替代 `wait_target` / `wait_target_chosen`）：**放行**

- **代码核验**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.h:87`、`SharedMergeTreeMutations.cpp:561-568`：`getLastUnfinished(bool barrier_only, const std::optional<String> & cutoff = std::nullopt)` 在持 `mutex` 下按 `by_znode` 倒序扫描，当 `cutoff` 有值时仅匹配 `name <= *cutoff` 且未完成、未 kill（以及按 `barrier_only` 过滤）的条目。
  - `src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:435, 488-490`：
    - 仅在 `!wait_cutoff` 时调用 `mutations.getLastUnfinished(!is_barrier)` 设定上界截止点；若首轮无未完成变更，`wait_cutoff` 保持 `std::nullopt`，遇并发变更致 `mutations` `ZBADVERSION` 重试（`:595`）后下一轮仍会重新判定等待，`:441-442` 注释成立。
    - 设定 `wait_cutoff` 后每轮按 `mutations.getLastUnfinished(!is_barrier, wait_cutoff)` 取出 `<= *wait_cutoff` 的最后一个未完成匹配条目逐个等待：
      - 多分区乱序完成（`p1` 的 `m1` 先做完、`p0` 的 `m0` 仍在跑）或末尾变更 `m1` 被 KILL 后，下一轮仍命中 `m0` 继续等待，不再提前写结构丢数据。
      - 等待期间新建的变更 znode 名严格大于 `*wait_cutoff`，不会再被等待，`01415` 不回退。
      - 若被等条目在等待期间被截断离开 `by_znode`，`waitForMutation` 正常退出且下一轮不再命中，无死循环风险。
- **测试核验**：第 7 小节 `r21_cutoff.sh` 实测覆验了场景 A（`p0` 慢 `m0` + `p1` 快 `m1`，`RENAME` 等完 `m0` 后两分区数据均正确）和场景 B（等待中 `KILL m1`，继续等完 `m0` 且不报错），叠加 `r21_verify.sh` 8 项、`01415` 6/6、`03526`、`03541` 全过。

### 2. 第 2 条五项边界测试（3a 小节）：**放行**

- `s22_edges.sh` / `s22_edge3.sh` 实测覆盖了：① 补丁分区不被 FINAL 枚举、② 删除范围全覆盖/部分覆盖、③ 意图与真实分片混合、④ 带 `PARTITION` 不被其它副本在别的分区的意图拖住、⑤ 不带 `PARTITION` 等待其它副本在任一非补丁分区的意图。结果与 `countVirtualPartRecords` / `busy()` 实现分支完全一致。

### 3. 主会话定论复核：`busy()` 中 `getClaimedAndRunningMerges() > 0` 不按分区过滤：**可接受（放行）**

- **代码位置**：`src/Storages/StorageSharedMergeTree.cpp:2043-2047, 2445-2458`。
- **判断**：
  1. **安全性无问题**：只在 `selectAndClaimForOptimize` 失败或同步合并中止后才进入 `busy()` 等待；若目标分区本身有可合分片且能抢到，第 1 轮直接执行根本不进等待；即使进入，也有单轮 `receive_timeout / 10`、总 `lock_acquire_timeout`、查询时限和停机兜底，不会死锁或破坏正确性。
  2. **官方 RMT 对齐依据成立**：官方 `StorageReplicatedMergeTree::optimize`（`src/Storages/StorageReplicatedMergeTree.cpp:6646`）调用 `waitForProcessingQueue(wait_timeout, SyncReplicaMode::DEFAULT, {})`（`:10087-10112`），同样等待整条副本队列而不按分区过滤。
  3. **SMT 自身语义上也有合理性**：本副本合并槽位是表级共享的（`canClaimMoreMerges()` 检查 `getClaimedAndRunningMerges() < getMaxMergeTasks()`，`:2051`），当本副本被其它分区的长任务占满槽位而选不到合并时，本就需要等任意一个本机任务释放槽位；若强行按分区过滤，既要改 `running_merges` 计数结构增加复杂度，又会在槽位满场景下失去等待意义。仅在“槽位未满 + 目标分区选不到合并 + 本副本在别的分区有长任务”的窄条件下略保守（每轮多等至多 `receive_timeout / 10`），保持不改完全合理。

---

## 二、官方痕迹可接续性

- 本轮未改动任何官方文件，仅在 `SharedMergeTreeAlterMutations.cpp` 与 `SharedMergeTreeMutations.{h,cpp}` 做最小增量调整，无自造协议/开关。

---

## 三、照搬 RMT / MergeTree 与 SMT 逻辑契合度

- M1 改为 `wait_cutoff` 后，修复了照搬单机 `StorageMergeTree::alter` 单版本等待在 SMT 按分区块号模型下的失配；`getClaimedAndRunningMerges() > 0` 保持表级判断与 SMT 表级合并槽位模型和 RMT `waitForProcessingQueue` 均相容，无新增照搬问题。
