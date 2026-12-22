# 第 8 步代码审查（三，2026-12-18）

审查范围：仅核对第 2 轮增量；对照第八节、openai 第 2 轮报告和 agy 第 2 轮报告。结论：**放行**。

1. **首次激活结构追平：通过。** `tryStartup()` 不再吞掉结构追平异常。首次激活因 `parts_loaded_once == false` 由 `applyStructure()` 空返回，待库启动后由 PartsUpdater 追结构；会话过期后的再次激活先追结构，失败则激活失败并保持只读，不会用旧结构加载新分片后对外可读。agy 对首次启动死锁的判断成立，这个拆分合理。
2. **合并谓词读序：通过。** 现在在 `getCommittingBlocks()` 后、`getMergeState()` 前调用 `mutations.update()`，符合 `DistributedMergePredicate` 的证明顺序，避免 parts 已刷新但变更视图仍旧时跨 mutation 版本合并。
3. **结构状态机并发：通过。** `applyStructure()` 有独立 mutex；`applyStructureVersion()` 拿 `lockForAlter` 后重新读取本机结构，版本已到或更高就不再应用旧 diff；读取 metadata 后再刷新 mutations，避免连续 ALTER 跳过未完成数据阶段。
4. **ReplicaSet：通过。** generation 防止失效旧会话回写，`cached/changed` 原子替换，`is_active` 异步批量读取；非 `ZOK`/`ZNONODE` 错误会抛出，不再把 Keeper 硬件错误误判为副本失活。
5. **结果未知和转换边界：通过。** 本轮 S1–S3 已补：候选扫描任意非 `ZOK` 都不证明未创建；`CLEAR COLUMN` 不再当作 DROP；空分区清理成功后清理内存键。M1–M3 的 metadata watch、真实 mutation predicate、连续 ALTER、方式 B claim CAS 保持正确。
6. **官方接续：通过。** metadata watch、`ReplicatedMergeTreeAltersSequence`、`DistributedMergePredicate`、RMT 的结构发布/KILL CAS、ReplicaSet 强一致读取和 `metadata_version` 发布均已按官方挂接点实现。D1 ReplicaSet 200 毫秒节流/后台指标、D2 方式 B 预算仍是非阻塞待办。
7. **测试依据：** 第 2–8 步及 fix1 `112/39/72/57/48/111/79/33` 全过，第 8 步独立 79/79，`LOGICAL_ERROR=0`。第 25 节覆盖带数据 ALTER 与纯结构 ALTER 连发、持续写入、版本不回退和最终数据正确。第 1 步未跑可接受，本轮未改盘层。

本轮未发现新的逻辑漏洞、并发问题或官方 Cloud/RMT 结构偏离。第 8 步第 3 轮**放行**。