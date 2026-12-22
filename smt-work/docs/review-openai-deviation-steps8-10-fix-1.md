# 第 8–10 步整段偏离修正复审（一，2026-12-18）

## 结论：放行

逐条核对 agy L1–L4 和本方报告，四项必须改均已落到代码。

1. **L1：通过。** 一致读已移除 `mutations.applyStructure()`，读路径沿用 Planner 的 `storage_snapshot->metadata`；结构应用留在 PartsUpdater、RestartingThread 和 ALTER 等待路径。旧结构一致读只读目标水位内、由旧结构发布的本地分片，不在查询线程中切换表结构，因此没有原先的 RWLock AB-BA 和中途换 Planner 结构问题。
2. **L2：通过。** `partCoveredByDropRange()` 对 Patch 使用原分区 ID和 `data_version <= range.max_block`；coordinator filter 同时检查源/结果及 `merge.patch_parts` 的 Active 和原分区删除范围。补丁不再绕过第 5–7 步删除范围防线。
3. **L3：通过。** 无用补丁删除前读取 `PartRecord`，`locked_by` 非空跳过，并将 `metadata_version` 写入 `OutdatedPartsBatch.min_metadata_version`。不会撕裂补丁互并意图，也不会误删 ALTER 所需的旧结构保护。
4. **L4：通过。** `shutdown()` 在停后台任务后持 `restart_mutex` 排空在途客户端 restart；restart 检查 `need_stop`，异常清理并 `scheduleAfter(100)` 重试。full shutdown 不会再被在途 restart 重新激活、注册端点或启动后台任务。
5. **D1：接受推迟。** 本轮已补三个端点的 `count` 上限，降低了当前协议的输入风险。公共 HTTP helper、统一端点容器和 mutex 收口留到第 11 步，与 leader/metadata hint 新端点一起做是合理的结构性安排，不阻挡当前里程碑；第 11 步新增端点前必须完成。
6. **测试判断：** 第 2–10 步及 fix1 `112/39/72/57/48/111/79/33/36/14` 全过，`LOGICAL_ERROR=0`；第 1 步未跑合理，本轮未改盘层。

前轮“不改”项仍合理：`_transactions`、普通盘无限结果未知等待、每表 merge selector、候选分区 fresh 读取、26.8 不强造新设置均无新证据推翻。当前待办为第 11 步前收口 HTTP helper/端点容器，另有 ReplicaSet 后台刷新指标、方式 B 配额、等待轮询优化和未覆盖边界测试。

两方面均通过。第 8–10 步整段偏离修正**放行**。