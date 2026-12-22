# 线 A 设计稿第六稿复审报告（`2026-12-16-line-a-alter-mutations-design.md`）

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-line-a-alter-mutations-design.md`（第六稿）
对照材料：第 0 步代码 `/home/ham/work-clickhouse-smt/ClickHouse-cloud`（分支 `smt-cloud`）、第 4 轮审查 `review-agy-line-a-4.md`。

总评：**无必须改项，方案已收敛成熟，可以定稿进入编码阶段。** 第 4 轮的 **R4-M1、R4-M2 已全部正确解决**；第六稿新加入的创建代（`czxid`）与 `assignment_id` 约束、T6 `killed_at` 事务不变量、`mutations_sync = 2/3` 先指针后条目检查、TTL 设置执行期保护与 K6 防御性要求均经核实严密无漏洞。仅余 **4 处小建议**（含 3 处从第五稿遗留的文字口径同步和 1 处 `rewrite_failed` 恢复路径收口），改不改都不阻断开工。

---

## 一、第 4 轮 R4-M1、R4-M2 解决情况核验

| 编号 | 第 4 轮问题 | 第六稿处理 | 复审结论 |
|---|---|---|---|
| **R4-M1** | T12 存“来源条目原文”导致多轮合并指数级膨胀；超限撤销缺少触发信号和持久化标记导致死循环 | §3.1 改为固定大小扁平来源记录（块名、`part_id`、创建时间），T5 发布剥离未产出专用字段；§5/§8.2 分配前预检大小 + `applied_versions` 限 100；T12 收窄为仅凭 `unpublishable_too_large` 立即触发，恢复出的来源带 `needs_rewrite` 只做单块合并，仍超限标 `rewrite_failed` 停止自动重试 | **已正确解决**（另见 R5-S1 完善 `rewrite_failed` 后的 `DROP PROJECTION` 路径） |
| **R4-M2** | §10.4 重连移除已待删保留补丁后，跨会话老查询取快照看不到它，反而静默读旧值 | §4/§10.4 新增按原分区单调递增的 `lost_patch_fences`（覆盖重连驱逐 Active/保留补丁与“从未加载补丁即见退役标记”两类情况），快照入口对 `< 边界` 的普通块直接抛错；§10.3 第 7 条后台 `MutateTask` 发布前同时核对轮次与边界 | **已正确解决**（另见 R5-S3 微调发布前比较写法） |

---

## 二、必须改（无）

本轮复审未发现阻塞编码或破坏正确性的必须改项。

---

## 三、建议（4 项）

### R5-S1. 第 8.2 节第 7 条 `rewrite_failed` 后的 `DROP PROJECTION` 恢复路径闭环
- **涉及**：第 8.2 节第 7 条（第 403 行）。
- **说明**：第 403 行写单块重写条目 `R` 仍超限时“写 `rewrite_failed`，停止自动重试……恢复办法是 `DROP PROJECTION` 后重试或删分区（有损）”。但若 `R` 一直作为未产出合并条目留在 `/parts` 里不撤销，原块 `S` 已被 `R` 占用、`DROP PROJECTION` 建出的新变更无法选中 `S`，且重试 `R` 本身（合并而非变更）也不会应用 `DROP PROJECTION`。
- **建议**（二选一）：
  1. 单块重写 `R` 仍超限时同样走一次 T12 把 `S` 放回 `/parts`，带上持久化字段 `rewrite_failed_metadata_version = 当前元数据版本`：元数据版本不变前不自动重分配（防循环），用户执行 `DROP PROJECTION` 推进元数据版本后，`S` 自动重新参与变更并去掉投影；
  2. 若不想为极罕见的单块重写超限再走 T12，则第 403 行恢复说明改为“只能 `DROP PARTITION`（会退役未产出条目 `R`）”。

### R5-S2. 同步清理 3 处第五稿遗留的过时文字
1. **§6.5 第 231 行**（去重合并）：末尾仍留着“仍无人能产出时由 T12 撤销”，与 §5 第 177 行、Q12“T12 只用于 `unpublishable_too_large`”不一致，建议删去该半句或改为与 §6.1 一致的已知限制说明；
2. **§13 用例 20（第 532 行）**：仍写“设置被改后 T12 撤销分配”，与 §6.1 第 205 行“不自动撤销、执行期拒绝改设置”不一致，建议改为测执行期改设置被拒（T12 撤销已在用例 24、25 覆盖）；
3. **§18 H2 状态列（第 709 行）**：仍写“K2 要改成显式”，应与 §8.1 第 381、385 行同步为“K1–K3 满足；K6 补吞异常；**K4 同表隔离未做**”。

### R5-S3. 第 10.3 节第 7 条发布前边界核对建议直接比值
- 第 452 行写“任务结束、发布前核对轮次仍是 r、且这期间没有登记新的失保护边界”。建议实现时直接比较 `轮次仍是 r && source_part->info.getDataVersion() >= lost_patch_fences[orig_partition]`（任务开始前和发布前各检一次），可同时覆盖“开始前已有边界”与“执行期间新增边界”两种情况。

### R5-S4. 明确 `finished_mutations_to_keep = 0` 与 `mutations_sync = 2/3` 并发清理的测试预期
- 第 7.8 节“先读各服务指针，再读 `/mutations/<v>`”在默认 `finished_mutations_to_keep = 100` 下极稳妥；但在 `finished_mutations_to_keep = 0` 时，即使变更健康完成未被 KILL，若所有服务指针刚推到 `v`、清理线程立刻删掉 `/mutations/<v>`，`=2/3` 后读到 `ZNONODE` 会保守报 `UNFINISHED`（绝不误报成功）。建议在 §13 用例 10 写明：测 `=2` 正常等待成功时用 `finished_mutations_to_keep ≥ 1`；测清理删空后不误报成功（用例 26）时用 `= 0` 并预期 `UNFINISHED`。

---

## 四、无问题

1. **创建代（`czxid`）与 `assignment_id` 规则（§3.1、§5）**：已核实 `ClickHouse-cloud` 中 `SharedMergeTreeHelpers::makeCheckGenerationRequest`（`V/SharedMergeTreeHelpers.cpp:20-35`）已就绪。T4/T4′ 删来源、T5 发布、写 `error`、T12、删分区/退役全部同查版本与创建代，直接分配者先核 `assignment_id` 再绑定代，T5 创建代变化立即放弃产物，`OPTIMIZE ... DEDUPLICATE` 按 `assignment_id` 等待，彻底消灭同名重建 ABA 风险。
2. **T6 `killed_at = P0 + 1` 与 §7.12 清理不变量**：T6 带版本 `P0` 改 `/mutations` 父节点，T4 带 `check /mutations`，数学上保证了 `mutations_version ≥ killed_at` 的任务分配时必已见到取消，清理只等 `< killed_at` 的覆盖任务结束，事务闭环严密。
3. **§7.8 `mutations_sync = 2/3` 先读指针再读 `/mutations/<v>` 与 §7.13 读时/执行区分取消**：由 Keeper 线性一致性保证不会把远端跳过已 KILL 变更误判成已加载结果；读时按本机终态、执行按 Keeper `killed` 语义清晰。
4. **§6.1 补入两个 TTL 设置与 `settings_in_use` 执行期临界区保护**：覆盖了 `materialize_ttl_recalculate_only` 与 `ttl_only_drop_parts` 对可见行的影响，且执行期拒改杜绝了中途改回的窗口。
5. **§8.1 K6 防御性要求**：对照 `MetadataStorageFromKeeper.cpp:110-132` 与 `DiskObjectStorageTransaction.cpp:665-678`，给 `forgetQueuedObjects()` 加 `noexcept` 吞异常记日志非常合理，避免本地已提交却触发外层误删 `written_blobs`。
6. **§6.2 第 4 步同源 M、§6.6 `SYNC REPLICA` 三模式拉元数据、§10.5 `retired_patch_fences` 同步清 `missing_parts`**：全部严密无问题。

---

## 五、剩余未决问题倾向

- **K4（同表硬链接隔离，§8.1 / Q11）**：**同意**作为启用借用的硬前置条件，直接落在 `ClickHouse-cloud` 已有的 `MetadataStorageFromKeeperTransaction` 里（第 0 步或线 B 先行落地并验收）。
- **Q1（设置）**：**同意**第六稿推荐方案（两投影模式 + 两 TTL 设置按任务语义记录，执行期临界区保护，停机改配置卡住作为已知限制由人工改回）。
- **Q10（不能 KILL 的变更）**：**同意**首版拒绝 KILL 全部 ALTER 变更（两家一致）。
- **Q12（撤销分配 T12）**：**同意**加入并收窄到仅凭确定证据 `unpublishable_too_large` 触发（扁平来源记录 + 创建代校验 + `needs_rewrite` / `rewrite_failed` 防循环），复杂度可控、收益明确。
