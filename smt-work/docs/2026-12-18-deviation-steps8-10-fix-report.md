# 第 8–10 步整段偏离审查修复报告

## L1 一致读结构死锁（已改）
- `syncForSequentialConsistency` 删掉 `mutations.applyStructure()`（避免读路径内抢 NO_QUERY 读锁与 DDL 写锁 AB-BA 死锁，且不在 read 中途换结构）。
- `read()` 重取快照沿用 `storage_snapshot->metadata`（Planner 已解析的结构），不换元数据。
- 旧结构一致读安全：一致读只读到目标水位为止的同结构分片，本地视图未追平结构前用旧 metadata 读旧结构分片，结构应用只留给 PartsUpdater/RestartingThread/ALTER 等待。

## L2 补丁绕删除范围（已改）
- `partCoveredByDropRange()` 对 isPatch 用 `getOriginalPartitionId()` 查原分区 drop range，以 `data_version <= range.max_block` 判覆盖。
- `MergeCoordinator::filter()` 的 `usable` 改用 `storage.partCoveredByDropRange()`（源/结果统一覆盖补丁），并新增对 `merge.patch_parts` 的 Active + 原分区删除范围核查。

## L3 cleanupUnusedPatches 锁核（已改）
- 删除前 `tryGet` 读 PartRecord + stat，`locked_by` 非空跳过（不撕裂在途补丁互并意图）；`OutdatedPartsBatch.min_metadata_version` 填 `record.metadata_version`（不再 `{}` 挡第 8 步截断）。

## L4 restart 与 shutdown 交错（已改）
- `SharedMergeTreeRestartingThread::shutdown()` 在 deactivate 后 `{ std::lock_guard lock(restart_mutex); }` 排空在途 restart()。
- `restart()` 查 need_stop 返回 0（full shutdown 后不再重新激活/注册端点/起后台任务），partialShutdown/runImpl 包 try/catch，异常 `scheduleAfter(100)` 交后台重试。

## D1 端点收口（部分已改）
- 三个端点的反序列化 count 加 `MAX_ENDPOINT_ITEMS = 100000` 上限（outdated parseQuestions、merge readNames、wait-for-parts parseQuestions）。
- 公共 `postInterserverRequest()` helper、统一 `interserver_endpoints` 容器与 `interserver_endpoints_mutex` 的完整收口留到第 11 步新增端点前（与 leader/提示端点一起做）。

## L5 / D2 / D3（留第 11 步）
- L5 死代码 `waitForAppliedViewZxid` 清掉、轮询换条件变量、远端等待并发化：随第 11 步收口。
- D2（ReplicaSet 后台任务/200ms 节流/副本数指标）、D3（方式 B 合并/变更配额拆分）：归第 11 步。

## 测试
- 重跑第 2–10 步 + fix1（动了 StorageSharedMergeTree 与端点/收尾，不涉及盘层，第 1 步不跑）。
