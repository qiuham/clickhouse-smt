# 第 9 步代码审查（三，2026-12-18）

审查范围：仅核对第 2 轮后的增量；对照第七节、openai 第 2 轮报告和 agy 第 2 轮报告。结论：**不放行**。

## 已确认修复

1. 结果未知已改为三分判定：全部记录同 attempt 为已提交；全部缺失才证明未提交并清理；混合/不同 attempt 保留对象并报 `UNKNOWN_STATUS_OF_TRANSACTION`。非空 responses 才取失败下标。
2. `ZNODEEXISTS` 只在失败下标属于首次目录 Create 时重试；多分区只把实际存在的目录标为 existing，其余仍保留 Create。
3. `DETACH/MOVE/REPLACE` 已加 parts 根和原分区版本检查；TRUNCATE 释放补丁分区锁但不写补丁删除范围；合并谓词和 `clearCoveredPatches` 已接入引用、删除范围和补丁意图保护。
4. 方式 A/B 变更前均检查在途 `Op::Update` 和已提交补丁加载；补丁视图、双块号、read-your-writes、实例记账、PartLog 和官方限流均已补齐。

## 必须改

### M1. `DETACH PARTITION` 仍重复调用补丁检查

**位置**：`SharedMergeTreePartitionCommands.cpp:738–740`。

当前同一段仍连续调用两次 `assertNoPatchesForSources(*this, partition_id, sources)`。这不是功能性数据损坏，但会重复直读 Keeper、重复检查同一切点；更重要的是第一次返回的 `PatchProtectionVersions` 被丢弃，第二次读取的版本可能与随后加入 multi 的来源记录不对应，破坏“补丁检查和最终发布同一切点”的意图。

删除重复调用，只保留一次并使用其返回的版本检查。该项修完即可继续复审。

## 建议

1. `step9` 32 项全过的结果可信；全量中第 6 步和 fix1 各一次失败，单独重跑通过，且与既有 S3 读取时序问题一致，不能归因于第 9 步。最终二进制的 step9 独立 36/36 更能代表本步。
2. S3(b) 无法确定性构造是合理的：在途合并引用补丁时，`canUsePart` 的 referenced 过滤和意图字段提供防御；后续可补压力测试，不阻挡本轮。
3. 方式 B 第 11 节已改用 `WAYB`，但仍应核普通基片应用补丁的结果，不只核补丁互并；这是测试增强，不是当前已证实的代码错误。
4. 补丁分区块号使用 `Op::Unknown` 与官方 `Op::NewPart` 的命名仍有轻微偏离；只要顺序等待明确排除补丁分区锁，可留后续对齐。
5. 第 1 步未跑合理，本轮没有盘层改动。

## 两方面结论

逻辑方面：结果未知、目录创建分类、实例因果、补丁合并保护、删除范围闭环、TRUNCATE 锁释放、变更前补丁检查和方式 A/B 主体均已通过；仅剩重复 DETACH 检查必须清掉。

官方接续方面：PatchPartsLock、PatchPartsUtils、RMT `updateLightweight` 顺序、`DistributedMergePredicate` 补丁视图、`assertNoPatchesForParts`、无用补丁清理和官方故障点均已接续。报告结论：**不放行，修掉重复调用后即可放行**。

## 更正说明（当前工作树复核）

更正：我上一轮读取的是旧状态。当前 `SharedMergeTreePartitionCommands.cpp` 中，`assertNoPatchesForSources` 只有定义和四个调用点：`dropPartitionById` 的 `DETACH PARTITION`、`dropPart` 的 `DETACH PART`、`REPLACE/ATTACH FROM`、`MOVE`，各调用一次。`DETACH PARTITION` 的 `patch_versions` 也已经用于最终 multi 的 `Check(parts)` 和 `Check(parts/<partition_id>)`。

因此，原报告第 12–20 行的“重复调用”问题**不成立，应撤销**。这次核对确认是旧报告状态，不是当前代码缺陷。原报告保留历史记录，但当前结论应改为：本轮没有剩余必须改项，**放行**。