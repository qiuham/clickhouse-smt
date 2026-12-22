# 第 8–10 步整段偏离审查（2026-12-18）

范围：`smt-official` 提交 `8fcdf46e7..c0f5aadec`，覆盖第 8 步 ALTER/变更/KILL/轻量删除/TTL、第 9 步补丁、第 10 步一致读与跨副本等待。依据仅取官方公开源码、文档、测试、设置、事件、故障点和 `docs/official-sources/`。对照前轮第 5–7 步偏离报告和修正清单。

## 结论

agy 报告的 L1–L4 判断成立，当前代码仍有 4 项必须改。第 8–10 步复用了大量官方机制，但跨步新增补丁和一致读后，旧的第 5–7 步删除范围与重启不变量没有全部传到新路径。

## 一、必须改

### L1. 一致读路径内调用 `applyStructure()`，与读锁和 Planner 快照冲突

- **位置**：`SharedMergeTreeConsistency.cpp:55–56`、`SharedMergeTreeMutations::applyStructure()`、`StorageSharedMergeTree::read()`。
- **官方怎么做**：RMT `StorageReplicatedMergeTree.cpp:6311–6344` 的一致读只设置分区最大块号并使用既定 `storage_snapshot`；`totalRows/totalBytes` 也不在读路径执行 metadata alter。结构应用由后台队列/元数据任务完成。
- **我们怎么做**：一致读同步过程中直接调用 `mutations.applyStructure()`，该函数会拿表 share lock 和 alter lock；读路径本身可能已经持有 query 读锁，遇到排队 DDL 写锁会形成 AB-BA 死锁。随后 `read()` 还用新 metadata 重取 snapshot，可能让 Planner 已解析的旧结构和执行结构不一致。
- **建议改法**：一致读只刷新 mutation、虚拟分片和本地块号边界；结构应用留给 PartsUpdater、重启和 ALTER 等待路径。重取 snapshot 时继续使用 Planner 传入的 metadata，不在 read 中途替换查询结构。
- **严重度：必须改**。

### L2. 补丁分片没有沿用原分区删除范围边界

- **位置**：`StorageSharedMergeTree::partCoveredByDropRange()`、`MergeCoordinator::filter()`、补丁 `claimAssigned()`/`partIsAssignedToBackgroundOperation()`。
- **官方怎么做**：官方 PatchParts 和 `DistributedMergePredicate` 把 patch partition 绑定到原分区；补丁没有独立删除范围，原分区范围覆盖补丁的数据版本时，补丁不能参与读取、合并或认领。
- **我们怎么做**：`partCoveredByDropRange()` 仍按补丁自己的 `partition_id` 查虚拟分区；补丁目录不会写 fake drop range，所以补丁不会被判覆盖。coordinator filter 也用普通 `range.contains(patch_info)`，且没有完整检查 `merge.patch_parts` 是否仍有效。
- **建议改法**：补丁改用 `getOriginalPartitionId()` 查原分区范围，并以 patch data version 与范围 max block 比较；coordinator 对源、结果和所有 `patch_parts` 统一检查 active、原分区删除范围和实例。
- **严重度：必须改**。

### L3. 无用补丁清理未核 `locked_by`，且丢失旧结构版本保护

- **位置**：`OutdatedPartsQuorumThread::cleanupUnusedPatches()`。
- **官方怎么做**：RMT `isDropOfPatchPartBlocked` 和意图来源锁协议要求被活跃意图锁住的 patch 不能移入 outdated；outdated batch 还要保留旧 `metadata_version`，供变更条目截断保护。
- **我们怎么做**：清理主要检查本地 `patchesReferencedByActiveMerges()`，但补丁互并意图可能只在 Keeper 的 `sources` 中；删除前没有读取 `PartRecord.locked_by`。生成 `OutdatedPartsBatch` 时也没有填补丁记录的 metadata version。
- **建议改法**：直读补丁记录和意图，`locked_by` 非空就跳过；删除时写入 `min_metadata_version`，避免第 8 步 ALTER 条目被提前截断。
- **严重度：必须改**。

### L4. `RESTART REPLICA` 的客户端 restart 与关停仍可能并发复活后台任务

- **位置**：`SharedMergeTreeRestartingThread::restart()`、`shutdown()`、`StorageSharedMergeTree::flushAndPrepareForShutdown()`。
- **官方怎么做**：RMT restarting thread 的 shutdown 要等在途 restart/activate 完成，表关停返回后不得再启动后台任务、is_active 或 HTTP endpoint。
- **我们怎么做**：当前 restart 虽有 `restart_mutex`，但 shutdown 只 deactivate 后台 schedule task，不能等待客户端线程中正在执行的 restart；该 restart 可能在 shutdown 设置后继续 `runImpl()`，重新注册 endpoint 和启动子任务。
- **建议改法**：shutdown 设置 `need_stop` 后，持 `restart_mutex` 等待在途 restart 完成；restart 内异常统一清理并调度后台重试，禁止在 full shutdown 后重新激活。
- **严重度：必须改**。

## 二、建议

### L5. `StorageSharedMergeTree` 与等待/端点代码继续膨胀

官方 RMT 把队列、变更、拉取、清理和端点拆成子对象。当前 SMT 主类已经持有 ReplicaSet、Mutations、PartsUpdater、协调合并、补丁 sink、远端等待等十多个组件；`waitForAppliedViewZxid` 还存在死代码，端点和 WAIT 仍有轮询。第 11 步新增 leader/元数据提示前，建议把端点注册统一成容器和公共 HTTP helper，并让等待统一使用条件变量。

### D1. 三套 interserver HTTP 样板重复

官方 `InterserverIOHandler`/`DataPartsExchange` 已有认证、超时、端点生命周期模式。当前 outdated、merge coordinator、wait-for-parts 三个端点重复 URI、认证、timeout 和解析代码，共用名字不准确的 endpoint mutex，协议 count 也缺上限。建议第 11 步前抽公共发送和注册容器，并为所有 count 加上限。

### D2. ReplicaSet 仍缺官方后台刷新和指标

第 8 步已抽出 `SharedMergeTreeReplicaSet`，修复了散落直读；但仍是惰性缓存，`max_lifetime=0` 没有官方要求的 200 毫秒最小节流，也未接 `SharedMergeTreeReplicaSetUpdateTaskRuns` 和副本数量 CurrentMetrics。建议归第 11 步 leader 任务统一补齐。

### D3. 方式 B 变更与普通合并共用准备配额

官方 RMT 用独立 mutation 槽位限制避免普通合并饿死变更。当前 coordinator 用 `target - have` 共用合并/变更准备预算。建议第 11 步协调深化时拆分配额。

## 三、前轮“不改”和遗留项复核

- `_transactions`、普通盘无限结果未知等待和私有盘重放：继续不改。第 8–10 步没有改盘层，也没有新证据推翻既定公共 `commit()`/undo 契约。
- 每表一个 merge selector：继续合理。官方 RMT `StorageReplicatedMergeTree.cpp:491–495` 同样按表创建 selector；变更和补丁共用它不构成偏离。
- selector 直读候选 Keeper：继续合理。第 9 步补丁和第 8 步 mutation 视图反而要求在 committing blocks 后 fresh 读候选状态。
- 第 5–7 步 L1/L2/L3/D1、服务器级清理和程序挂接：当前保持修正后的状态；第 10 步新增 restart 竞态是新的 L4。
- 第 8 步 metadata watch、AltersSequence、ReplicaSet、KILL CAS、连续截断：主体接续官方；仍受 L1 读路径结构应用问题影响。
- 第 9 步 PatchPartsLock、双块号、补丁视图、删除范围清理和方式 A/B 字段：主体正确，但 L2/L3 说明跨步边界未完全收口。
- 第 10 步远端等待和跨副本失败降级：远端协议无官方公开依据，当前明确标为推断；READY/WAITING 只做可见性等待，不能宣称传播远端 mutation 失败。

## 四、当前待办清单

**必须改（进入第 11 步前）**：L1 一致读不在读路径改结构；L2 patch 使用原分区删除范围；L3 清理核 `locked_by` 并保留 metadata version；L4 restart 与 full shutdown 排空并发。

**建议（第 11 步）**：D1 HTTP endpoint 公共 helper/统一生命周期/count 上限；D2 ReplicaSet 后台刷新、200 毫秒节流和指标；D3 方式 B 变更独立配额；L5 删除死代码并用条件变量替代轮询；补第 10 步失活、只读、故障点、空表 ALTER 边界测试；补第 9 步方式 B 普通基片应用补丁回归。

## 最终结论

第 8–10 步复用了官方公开的 RMT/MergeTree 机制，官方文件挂接克制；但发现的 L1–L4 是跨步正确性和生命周期问题，不是单纯架构偏好。结论：**不放行**。