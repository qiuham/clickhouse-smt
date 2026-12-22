# Step 4 测试改写审查（`step4_test.sh`）

- 审查对象：`/home/ham/work-clickhouse-smt/test/step4-merge-a/step4_test.sh`（对照原版 `step4_test.sh.orig` 及 `docs/2026-12-19-stateless-fix-plan.md`“预检全量与复跑”一节）。
- 总体结论：**放行**（改写未削弱原本要证明的核心安全性质，也不存在“为了过而放宽断言”；多处断言反而比原版更直接、更严格。文末附 2 条非阻塞收紧建议。）

---

## 一、公共辅助函数核验（`step4_test.sh:29-32`）

- `refused` / `merged` / `logged` 均以 `d\.$2 (` 按表名限定日志归属；四段分别创建独立表名 `w` / `c` / `f` / `nr`，不会跨段串扰。
- `merged` 匹配 `SharedMergeTreeMergeMutateTask.cpp:604`（`Merged {} parts into {}`）并锚定行尾 `\$`，避免前缀误匹配；`refused` 匹配 `StorageSharedMergeTree.cpp:2430`（`OPTIMIZE: Merge {} was not committed: ...; selecting again`）；`logged` 分别匹配 `SharedMergeTreeMergeSelectingTask.cpp:931` 和 `StorageSharedMergeTree.cpp:2191`，日志模板均已对照源码核实。
- `one_part` 在 `FINAL` 重选将单分片 `all_0_2_1` 再次合并为 `all_0_2_2` 的新行为下，检查 `sum(k)=6, count()=3, uniqExact(_part)=1, min(_part) LIKE 'all\_0\_2\_%'`，语义恰当。

---

## 二、逐段安全性质对照

| 段 | 原版证明目标 | 改写后断言（`step4_test.sh`） | 结论 |
|---|---|---|---|
| **4. 接管**（`:73-86`） | 旧执行者提交被拒、接管方提交、无双提交、两副本数据一致 | `refused 1 w all_0_2_1 == 1`；`s2` 接管日志；`merged 2 w all_0_2_1 == 1` 且 `merged 1 w all_0_2_1 == 0`（明确证明 `all_0_2_1` 只由接管方提交一次）；旧执行者重选后 `OPTIMIZE` 成功；两副本均 1 个分片、3 行、`sum(k)=6` | **保留**（新增双副本唯一提交次数证明） |
| **5. 意图版本变更**（`:88-100`） | 提交按意图版本被拒、原任务不误删意图、后台按遗留释放、解锁后可重新合并 | `refused 1 c all_0_2_1 == 1`；`Releasing intention all_0_2_1 this replica left == 1`；重选后 `OPTIMIZE` 成功；`merged 1 c all_0_2_1 == 1` 且 `s2 == 0`；Keeper 仅剩 `all_0_2_1`；无 `locked_by`。去掉旧版第二次手动 `OPTIMIZE` 合理（首条 `OPTIMIZE` 重选成功已等价验证释放后可再合并） | **保留**（见 S1） |
| **6. 析构冻结**（`:102-113`） | 提交被拒、析构释放转交后台重试、后台释放并解锁 | `refused 1 f all_0_2_1 == 1`；新增 `Intention all_0_2_1 is not released yet, will retry >= 1`（直接证明故障点将释放推迟到后台队列）；重选后 `OPTIMIZE` 成功并唯一提交 `all_0_2_1`；Keeper 仅剩 `all_0_2_1`；无 `locked_by` | **加强** |
| **17. 接管又收回**（`:259-287`） | 旧持有者 A 提交被拒且不破坏/不误释放新持有者 C 的意图，最终由 C 合并、数据正确 | A 客户端超时 60→150s（避免 `timeout 60` 误杀等待中的客户端）；先等 `refused 1 nr all_0_2_1 == 1`，`sleep 3` 后**在 A 仍存活期间**同时断言 `held_by s1 == 1`、`kill -0 $OPT == 1`、`Releasing intention ... this replica left == 0`；再放行 C，核 Keeper 出现 `all_0_2_%`、A 成功、`merged 1 nr all_0_2_1 == 1`、`s2 == 0`（配合前面 A 先被拒证明是 C 提交了 `all_0_2_1`）、两副本行数正确 | **加强**（原版在 A 退出后才查 C，新版在 A 存活重选期间实时验证） |

---

## 三、非阻塞建议

1. **S1（第 5 段显式核对拒绝原因，`step4_test.sh:93`）**：
   - 第 5 段检查名写着 `"commit refused, reason: intention (logged)"`，但 `refused 1 c all_0_2_1` 只匹配 `was not committed: .*; selecting again`，未像原版第 85 行那样显式断言 `the intention was taken over or removed`（虽然第 96 行 `Releasing intention ... this replica left` 已侧面排除“已被提交”等原因）。可给 `refused` 加可选第 4 参数匹配具体原因串，让检查名与检查内容完全一致。
2. **S2（第 4、17 段补终态 Keeper 洁净度断言，`step4_test.sh:86, 284`）**：
   - 原版第 4 段检查了 `records $ZW all == all_0_2_1`（隐含验证 Keeper 无残留 `intention-*` 或源分片），新版只查了 SQL 层的 `one_part`；第 17 段 `:281` 在 `wait $OPT` 前查的是 `name NOT LIKE 'intention%'`，`wait $OPT` 后未再检查 Keeper 无残留意图或锁。若顺手在 `:86` 与 `:284` 后补核 `records` 仅 1 条（匹配 `^all_0_2_[12]$`）且无 `locked_by`，可将原版对 Keeper 终态洁净度的覆盖彻底补满。
