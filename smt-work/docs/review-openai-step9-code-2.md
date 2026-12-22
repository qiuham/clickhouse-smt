# 第 9 步代码审查（二，2026-12-18）

审查范围：仅核对第 1 轮外审后的增量；对照第六节、openai 第 1 轮报告和 agy 第 1 轮报告。结论：**不放行**。

## 已修复并通过

1. 方式 B 已传递 `patch_parts`；worker 和接管路径先收齐补丁再 `assign`，结果名计算一致。
2. 入口已补 `PartitionIdToMaxBlock`、`max_parallel_replicas=1`；顺序一致性无条件刷新本机视图；重算重新等待、重拿号并用同一会话。
3. 发布使用 PatchPartsLock 会话，首次目录和补丁块号父节点处理、原分区实例 Check、请求大小检查、显式盘目录清理和 read-your-writes 已补。
4. 合并谓词已双向读取原分区/补丁分区，过滤删除范围和被活跃意图引用的补丁；`selectMutations` 排除 Patch；删除范围收尾、无用补丁清理、DETACH PART、TRUNCATE 和方式 B 保护已接上。
5. `applied_alter_partition_version` 已随 VirtualParts 快照推进，避免旧计划用新版本盖章；变更执行前会检查旧补丁已提交并加载。

## 必须改

### M1. 结果未知后“不同 attempt 记录”仍被错误判定为未提交并删除盘对象

**位置**：`SharedMergeTreeSinkPatch.cpp:294–337`。

表层 multi 采用首个补丁记录和 `attempt` 判定提交。若栅栏后首个记录存在但 attempt 不同，代码把它归为“本次未提交”，随后调用 `removeSharedRecursive(false)` 删除本轮已提交的补丁目录并报错。

这不安全：不同 attempt 可能是另一笔并发更新已经占用了同一补丁分区/相同 part 名，或当前 attempt 的记录已被后续清理替换；单个记录 attempt 不匹配不能证明本次 multi 未提交，也不能证明该目录不再被 Keeper 引用。结果未知只能在完整核对原会话锁、原分区实例、所有本次补丁记录和 attempt 后，明确证明整笔未提交时才清理。否则必须保留对象并返回 `UNKNOWN_STATUS_OF_TRANSACTION`。

### M2. 首次目录 `ZNODEEXISTS` 重试仍可能混用旧的 patch lock / 盘对象状态

**位置**：`SharedMergeTreeSinkPatch.cpp:242–258`。

第一次 multi 因某个补丁目录已被并发创建而返回 `ZNODEEXISTS` 后，代码把未知目录标成 existing，重建请求并复用原 `patch_locks`、已提交盘目录和原检查快照。应确认 Keeper 的 `ZNODEEXISTS` 确实发生在 Create 请求且整笔 multi 未执行；若失败下标来自补丁记录或其它请求，不能统一走“去掉 Create”路径。重试前还应重新读取该目录实例，并保证对应 patch block lock、part 名和 `parts/<orig>` 版本仍属于原计算。

建议按失败请求索引分类：只有首次目录 Create 的 `ZNODEEXISTS` 才能重建同一表层请求；其余用户错误直接清理并报错，不能重用旧盘提交。

## 建议

1. 第 11 节虽已跑 WAYB，但应补 `apply_patches_on_merge` 的普通基片合并结果校验，而不只补丁互并；确认 `patch_parts` 在 coordinator、worker、接管和 commit 全链路一致。
2. `cleanupUnusedPatches()` 在另一副本刚创建合并意图、本副本尚未刷新 virtual parts 时仍主要依赖本地引用集合；可在 Keeper `parts/<orig>` 直读意图并核 patch_parts，进一步收窄窗口。
3. `ReduceBlockingPartsTask::clearCoveredPatches()` 遇补丁意图残留会保留原 drop range，方向正确；应确保意图释放后下一轮能触发收尾，不依赖固定轮询延迟。
4. `SharedMergeTreeSinkPatch` 的请求大小估算和 `PartLog` 已补；第 1 步不重跑合理，因为没有盘层代码改动。

## 两方面结论

逻辑方面：双块号、顺序等待、补丁视图、删除边界、变更交互和方式 B 主体已通过，但结果未知的 attempt 不匹配分支仍可能误删已引用盘对象，不能放行。

官方接续方面：PatchPartsLock、PatchPartsUtils、官方补丁合并视图、`assertNoPatchesForParts`、`remove_unused_patch_parts` 和 `smt_lightweight_update_sleep_after_block_allocation` 均已正确接续；M2 的失败分类仍需严格按 Keeper multi 结果定位，不能把所有 `ZNODEEXISTS` 当首次目录竞争。