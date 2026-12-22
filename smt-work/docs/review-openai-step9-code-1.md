# 第 9 步代码审查（一，2026-12-18）

审查范围：`ClickHouse-official` 基于 `418eaffc3` 的未提交改动；对照第 9 步报告第二至五节、openai/agy 计划审查。测试：第 2–9 步及 fix1 `112/39/72/57/48/111/79/33/20` 全过，`LOGICAL_ERROR=0`。

## 结论：不放行

主体已经接上官方 PatchPartsLock、PatchPartsUtils、`updateLightweightImpl`、补丁视图、方式 A/B、无用补丁清理和删除范围清理。但发布路径有 3 项确定性正确性问题，现有 20 项测试没有覆盖首次新建补丁分区和分区实例重建竞态。

## 必须改

### M1. 首次发布没有创建 `parts/<patch>` 和 `block_numbers/<patch>` 目录

**位置**：`SharedMergeTreeSinkPatch.cpp:109–126,156–165`。

代码直接对 `block_numbers/<patch>` 调 `allocateBlockNumber()`，再对 `parts/<patch>` 调 `exists()`，随后在发布 multi 中只 `CheckStat(parts/<patch>)`、创建补丁记录。首次某列集补丁分区不存在时，`allocateBlockNumber()` 的父目录不存在；即使底层路径碰巧已建，`exists()` 得到的零 stat 也会让 `CheckStat(czxid=0,version=0)` 失败。计划裁定明确要求首次建补丁目录和对应 `block_numbers/<patch>`，当前代码没有实现。

必须在一笔发布协议中先安全创建/登记补丁分区及 `block_numbers/<patch>` 实例，保存真实 czxid/version，再核对并删除补丁分区锁。并发首次创建时要区分“目录已存在”与记录冲突，不能用无效零 stat 继续发布。

### M2. 发布 multi 没有核对原分区实例和 `parts/<orig>` 记录实例

**位置**：`SharedMergeTreeSinkPatch.cpp:147–173`、`LightweightUpdateHolder::instances`。

`updateLightweight()` 保存了原分区 `block_numbers/<orig>` 的 czxid 到 `holder.instances`，但 `onFinish()` 完全没有把它加入发布 multi；也没有保存/核对 `parts/<orig>` 的 stat。当前发布只 Check `alter_partition_version` 和 `metadata`。

如果 UPDATE 计算后原分区被 FORGET、重建，或 DETACH/REPLACE 造成来源记录集合变化而 `alter_partition_version` 不能单独证明分区实例相同，旧快照仍可能发布补丁到新实例。发布 multi 必须逐原分区 Check `block_numbers/<orig>` czxid、`parts/<orig>` 实例/版本和来源分片记录；实例不一致只能清理旧结果并重算或报错，不能发布。

### M3. 结果未知的“未提交”清理会把已提交盘对象当未提交删除

**位置**：`SharedMergeTreeSinkPatch.cpp:192–214`。

多个补丁盘层目录在表层 Keeper multi 之前已经分别 `commitTransaction()`。如果表层 multi 回包未知，代码只查首个补丁记录；若首个记录暂时读不到，就直接对所有已经成功提交盘事务调用 `undoTransaction()`。这不等价于安全清理：首个记录读失败可能是 Keeper 暂时不可达，表层 multi 可能已经提交，且“首个记录不存在”不能在没有完整验证域栅栏和旧会话锁证明时证明整笔未提交。

必须先用主会话栅栏核所有原锁、补丁锁、原分区实例、补丁记录和 attempt；无法证明未提交就保留对象并返回 `UNKNOWN_STATUS_OF_TRANSACTION`，不能 undo 可能已被表层引用的目录。若确实证明未提交，再用盘层安全删除/孤儿回收路径清理。

## 建议

1. 补丁锁使用 `CommittingBlock::Op::Unknown`，会让 `getCommittingBlocks(with_data=true)` 无法按官方 `Op::Update` 语义区分和等待；应确认补丁分区锁是否应使用官方提交操作类型，并明确其不参与原分区的顺序等待。
2. 发布 multi 应按实际请求字节和补丁数量限制；当前一次性追加所有补丁记录、通知和锁释放，缺少明确超限回滚说明。
3. `alter_partition_version` 重算路径已实现有界重试，但应把 M2 的原分区实例 Check 纳入同一重算条件；现有冲突测试未确定触发，不能替代该证明。
4. 现有测试覆盖三种锁模式、DETACH、REPLACE、补丁互并和清理，但没有覆盖“首次新补丁列集目录不存在”“FORGET 后旧 UPDATE 发布”“表层 multi 已提交但首条记录读取失败”三条路径。

## 官方对齐结论

补丁计算、锁模式、双块号设计、`patches_by_partition`/`data_versions_by_partition`、`assertNoPatchesForParts`、`apply_patches_on_merge` 和无用补丁清理方向正确；问题集中在 SMT 私有发布 multi 的实例保护、首次目录创建和结果未知协议。结论：**不放行**。