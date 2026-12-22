# 第 5–7 步偏离复核（二，2026-12-17）

结论：agy 报告的 5 条中，**L1–L4 的问题判断成立，但当前工作树已补修；D1 仍成立，必须改**。我上一轮漏列 L1–L4，是因为审查时只核了上一轮已报告的生命周期主线，未逐项追到本轮新增的异常路径和第 7 步 drop range 与方式 B 的交互；对 L4 则错误地把 `MergeCoordinator::filter()` 的已有覆盖判断当成了 worker claim 的完整保护。

1. **L1 Context 关机顺序：同意出处，当前已修。** 官方在 `Context.cpp:1074–1093` 先停执行器，再关 `DatabaseCatalog`，原因是 catalog 可能抛异常。当前代码已把 SMT 服务器线程移到 `DatabaseCatalog::shutdown()` 前（`Context.cpp:1094–1119`），并增加 `unregisterSharedMergeTreeTable()` 的安全 no-op 路径；晚析构不会因 getter 抛 `LOGICAL_ERROR` 中断停表。上一轮依据旧代码，漏看了这次修正。

2. **L2 PartsKiller 自死锁：同意出处，当前已修。** `PartsKillerThread.cpp:216–234` 现在先 `finishRound(key)`，再在作用域结束释放 table；不会在当前清理线程中触发 `unregisterTable()` 后等待自己完成的 round。agy 的旧位置判断成立，但当前增量已消除。

3. **L3 HTTP 端点生命周期：同意，当前已修。** 官方 RMT `StorageReplicatedMergeTree.cpp:6166–6174` 是先摘 endpoint，再 cancel blocker，最后写锁排空。当前 `StorageSharedMergeTree::shutdown()` 已先 `flushAndPrepareForShutdown()`，再摘两个端点、最后 `partialShutdown()`；两个 unregister 也已按官方顺序执行。上一轮没有重新核对 shutdown 的最新顺序。

4. **L4 drop range 与协调合并：同意，当前已修。** `MergeCoordinator::filter()` 已收集 `isFakeDropRangePart()` 并拒绝覆盖源；`claimAssigned()` 和 `partIsAssignedToBackgroundOperation()` 也已检查删除范围。该问题确实是跨步结构漏洞，上一轮错误地只核了 coordinator 过滤，没核 worker claim 路径。

5. **D1 PartsRemover 越过盘层及误用故障点：部分同意，必须改故障点，盘层直读需收口。** `SharedMergeTreePartsRemover.cpp:70–129` 复制 `keeperPathOfDisk()`，按空节点判断目录，确实把 Keeper 私有布局泄漏到表层；官方 `IMetadataStorage`/part storage 应承载目录遍历。更确定的是 `:346–350` 消费 `smt_insert_fake_hardware_error`；官方 `FailPoint.cpp:68` 将它声明为 `ONCE`，`DiskObjectStorageTransaction.cpp:729–734` 只用于插入提交，后台清理抢走它会造成全局测试串扰。应立即移除该消费点；再把递归列举/删除能力下沉到 metadata 盘层。上一轮完全漏列 D1，是因为把“为绕过缓存做的读路径”误当成合理私有实现，且没有核故障点的全局 ONCE 语义。

前轮结论需修正为：**当前无剩余 L1–L4 必须改；D1 仍为必须改**。