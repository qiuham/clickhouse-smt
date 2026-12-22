# 第 5–7 步整段偏离修正复审（一，2026-12-17）

## 结论：放行

两方面复核均通过。agy L1–L4、D1 已按出处修复；L5、L7、D3 已做。L6、D4 仍是已登记的后续建议，不阻挡本轮。

1. **L1 关机顺序：通过。** `Context.cpp` 现在在 `DatabaseCatalog::shutdown()` 前停止 SMT 服务器级线程，并提供不抛异常的 `unregisterSharedMergeTreeTable()`。这符合官方先停 MergeTree 后台执行器、再关 catalog 的原因；延迟析构不会因 getter 抛 `LOGICAL_ERROR` 中断停机链。
2. **L2 自死锁：通过。** `PartsKillerThread` 先移动出表指针、执行 `finishRound()`，再在 lambda 末尾释放最后引用，消除了清理线程等待自身 round 完成的死锁。
3. **L3 端点生命周期：通过。** `shutdown()` 先摘除并排空两个端点，再 `partialShutdown()`；注销顺序是官方 RMT 的 remove、cancel、写锁等待；析构还有幂等兜底。端点不再在成员停止后保留裸引用。
4. **L4 删除范围并发：通过。** coordinator filter、worker `claimAssigned()`、`partIsAssignedToBackgroundOperation()` 都通过 `partCoveredByDropRange()` 检查 fake drop range；第 31 节专门验证 STOP REDUCE 时协调合并不能 claim 被删除分片，覆盖了原漏洞。
5. **D1 盘层边界：通过。** 表层自造的 `keeperPathOfDisk()`/`listPostOrder()` 已移除，递归列举和“空值是目录”的布局知识收回 `MetadataStorageFromKeeper::keeperPath()`/`listSubtreePostOrder()`。这符合 `IMetadataStorage` 承担盘布局的原则。当前 `dynamic_cast` 只允许 SMT 的 Keeper 盘，失败即 `LOGICAL_ERROR`，与 SMT 构造时强制 `s3_with_keeper` 一致。
6. **D1 故障点：通过。** 已撤掉全局 `ONCE` 型 `smt_insert_fake_hardware_error`，改用官方声明的 `smt_commit_write_zk_fail_after_op`。它已在 `FailPoint.cpp` 声明，并被 SMT 写入/分区提交使用；只在盘 multi 返回 `ZOK` 后把结果改为丢回包，保持 PartsRemover 的 lost-answer 回归语义，不再抢插入专用故障点。
7. **建议项：** L5、L7、D3 已接入；L6 ReplicaSet 抽取、D4 HTTP helper/反序列化上限仍待后续。两项是组织重构，不是本轮正确性阻塞。D2 的双层重放维护契约已写明，前轮“不改官方 `DiskObjectStorageTransaction.cpp`”仍合理。
8. **测试依据：** 按修正报告，第 1 步全套、第 2–7 步 `112/39/72/58/48/110`、fix1 `33/33` 全过，`LOGICAL_ERROR` 为 0；第 7 步新增 STOP/START REDUCE 和协调合并回归也通过。时间以报告给出的北京 2026-12-17 22:05–23:43 为准。

最终结论：当前第 5–7 步整段偏离修正**放行**；进入第 8 步前保留 L6、D4 待办。