# 第 8 步代码审查（一，2026-12-18）

审查范围：`ClickHouse-official` 基于 `8fcdf46e7` 的未提交改动；对照第 8 步报告第二至六节、openai/agy 计划审查。测试结果为第 2–8 步及 fix1 全过：`112/39/72/57/48/111/54/33`，`LOGICAL_ERROR=0`。

## 结论：不放行

主干方向正确，且计划审查的 M1–M4 大部分已落地：条目带操作 ID和结构快照、结果未知栅栏、变更按分区实例隔离、KILL CAS、连续前缀截断、方式 A/B 变更、ReplicaSet 和发布结构 Check 都已接入。但有 3 项必须改，集中在 metadata watch 实际没有 watch、ALTER 结构快进与变更顺序的并发安全、以及方式 B 变更测试/分配完整性。

## 一、必须改

### M1. 其它副本没有真正 watch `<table>/metadata`

**位置**：`SharedMergeTreePartsUpdater.cpp:152–176,232–250`、`SharedMergeTreeMutations.cpp:212–347,813–852`。

计划和协调裁定要求 metadata watch 挂在现有 watch 循环。当前 `PartsUpdater::run()` 只把 `mutations` watch 交给 `mutations.update()`，`updateVirtualParts()` 只 watch `virtual_parts` 和 `parts`。`SharedMergeTreeMutations::updateImpl()` 也只对 `mutations` 挂 watch；`applyStructure()` 读取 `metadata/columns` 时没有 watch。ALTER 改 metadata 后，如果本轮没有 mutation、也没有 parts/virtual_parts 通知，副本不会被唤醒，`metadata_version` 不会推进，`alter_sync=2/3` 可能永久等待。

**必须改法**：在现有第一段更新轮次中先挂 `metadata` 数据 watch，再用一次多读取得到 metadata/columns；触发后重新挂 watch、再读，直到版本和两节点快照稳定。应用失败不推进 `replicas/<r>/metadata_version`，下一轮继续。不能把“读 metadata”当成“已注册 watch”。

### M2. `applyStructure()` 仍可能跳过未完成 ALTER 的数据阶段

**位置**：`SharedMergeTreeMutations.cpp:813–852`。

当前逻辑只在 `entry.alter_version == local_version` 且条目未完成时返回；但 `local_version` 低于首个未完成 ALTER 时，会直接取该条目的 `metadata_str/columns_str`，调用 `applyStructureVersion()`。这会把本地结构推进到 ALTER 版本，而该 ALTER 的 mutation 数据尚未在本副本完成。随后旧结构分片和正在执行的旧版本变更会按新结构运行，或 `getCommandsForPart()` 看到条目顺序却找不到正确的结构阶段，破坏 `ReplicatedMergeTreeAltersSequence` 的“metadata stage → data stage → next metadata stage”顺序。

另外，`updateImpl()` 把 `done_now` 计算并写入 `status->is_done` 后才调用 `applyStructure()`；但 `applyStructure()` 内部又以 `status->is_done` 判断是否可越过，状态切点没有固定快照。

**必须改法**：按每个 ALTER 版本逐步应用。若本地版本低于 `k-1`，先完成/应用前一个 ALTER 的数据阶段；若本地正处在 `k` 且 `k` 的数据阶段未完成，停在 k，不可跳到最新 metadata。只有条目明确完成或被 KILL、且本地相关分片/意图已经按同一实例处理后，才推进下一结构版本。应用和完成判定要使用同一轮条目快照，避免边更新边判断。

### M3. 方式 B 变更路径虽有代码，但缺少完整并发回归，且协调选择边界仍需收紧

**位置**：`MergeCoordinator.cpp:580–600`、`SharedMergeTreeMergeSelectingTask.cpp:399–477,504–552`、`SharedMergeTreeMergeMutateTask.cpp:157–206`。

方式 B 已调用 `selectMutations()` 并在 assignment 协议传 `mutation_version/alter_version`，方向通过；但当前 `selectMutations()` 只按本地 Active part 和内存 mutation 快照选，再由 coordinator 分发。它没有像合并 filter 那样在 coordinator 的最终过滤阶段重新核对删除范围、分区实例和最新条目版本；worker claim 虽核 expected version，但需要补一次当前 Keeper 条目/分区实例的最终 CAS 证明，避免 coordinator 读完后 DROP/KILL 与 assignment 交叉。

第 15 节只测了方式 B `DELETE` 和 `KILL`，但全量结果通过不能证明以下交叉边界：KILL 后已发 assignment 不执行；DROP/FORGET 后旧 mutation 不 claim；两条连续 ALTER mutation 在滞后副本上不跳结构阶段。该项不是“没写功能”，而是默认方式 B 的并发安全回归不足。

**必须改法**：在 `claimAssigned()`/`claim()` 的同一 multi 中 Check mutation entry version、`block_numbers/<p>` czxid 和分区 records 实例；KILL 或 DROP 冲突只能放弃 assignment。补充上述三组测试，不能只依赖已有 54 项总数。

## 二、建议

1. `SharedMergeTreeReplicaSet::read()` 对每个 `is_active` 使用独立 watch，缓存可用于候选；完成、截断和 ALTER 等最终决定仍已直读 Keeper，方向正确。建议显式核 `changed` 标志与 `replicas` 父节点版本，避免读期间变化的快照被长期缓存。
2. `OutdatedPartsBatch` 对旧格式无 `metadata_version` 时用 `-1` 保守阻断 ALTER 截断，符合设计；但 `truncate()` 只把 active replica 的 `metadata_version` 纳入最小值，需把 cutoff 内等待的 inactive replica 语义与 RMT 的 `replication_wait_for_inactive_replica_timeout` 明确对齐。
3. `SharedMergeTreeMutations::getSnapshot()` 已按分片 `metadata_version` 和分区实例过滤，`checkDone()` 也忽略 drop range 覆盖记录；继续补测 patch 分片留到第 9 步可以接受。
4. 写入结构冲突重写已释放临时对象、等待本机结构更新并有重试上限；不应把列转换失败包装成可无限重试。
5. `MODIFY SETTING` 的 Cloud 挂接改动符合官方 `isSMTReadonlySetting` 依据；TTL 单共享盘拒绝和轻量删除默认 2 降为 1 的告警方向正确。

## 三、按两方面结论

**逻辑方面**：结果未知、操作 ID、KILL CAS、旧分区实例、连续截断和写入结构重写基本具备；metadata watch 缺失会让副本不应用结构，结构阶段可跳过未完成 ALTER，方式 B 缺少最终 CAS/回归，因此不放行。

**官方 Cloud/RMT 对齐**：ReplicaSet 抽取、`metadata_version`、`ReplicatedMergeTreeMutationEntry` 字段、`executeMetadataAlter` 形态、`isSMTReadonlySetting` 和 `OutdatedPartsQuorumThread` 截断方向均可接续官方。不能把本轮测试全过当成 metadata watch 已实现；这是结构挂接缺口。