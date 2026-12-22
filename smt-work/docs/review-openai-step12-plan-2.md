# 第 12 步计划审查（二，2026-12-18）

审查范围：第 1 轮修改后的第一节和第二节，基线 `f25c4f6a`。只读审查，未改代码。

## 结论：必须改

M1–M3 的主要设计漏洞已补清：格式由实际 `blobs.list` 节点判定，临时目录回放边界和入口矩阵已写明；跨格式改为物化目标格式；来源按文件记录做实例核对；重放、对象回收、缓存和测试矩阵也已补。当前剩余 1 项必须改：内联门槛不能继续以“要定”为状态；应采用官方最小挂接方案并把设置语义定死。

## 一、四项复核

### M1：格式判定、临时目录和入口覆盖——通过，但实现前要保持硬边界

现在计划规定盘层只认实际 `blobs.list` 子节点，表登记只决定新目录格式；临时目录在最终路径折叠后接管；并列出写入、补丁、合并、变更、分区命令、ATTACH、FREEZE、DROP/UNFREEZE 入口。这已解决上一轮“守卫只覆盖最终目录”的问题。

仍须保持：未登记目录不能被线程守卫强行当作 compact；`createHardLink` 遇普通格式与 `blobs.list` 混用必须拒绝；守卫必须覆盖 `tryCommit` 重试和普通 `commit()` 重放，不能只覆盖第一次调用。

### M2：refcount 按分片计数——方向通过，边界已写清

按“共享同一对象的 blobs.list 分片数量”计数，符合官方 `SharedMergeTreeBlobRefCounterSharedBlobs` 的文字语义，不按同一分片内的文件记录数计数。计划对同一分片内多个记录共享一个对象直接报错，避免触发 `MetadataStorageFromMemory` 的单记录约束；来源逐文件核 `(version, czxid)`，refcount 和 dead 队列放同一 multi。这比上一版完整。

实现时还要确保“同一分片借用多个来源对象”的每个来源记录都进入同一 CAS 集合；结果未知不重复加减。此项不再挡计划放行。

### M3：跨格式硬链接——已改对

现在目标格式由表登记决定，同格式才借用，跨格式在回放时物化目标格式并给新对象安排死对象清理。这符合设计 4.5 的“物化副本”，也比上一版“跟来源格式走”更贴官方。计划删除对 `MutateTask.cpp:528–530` 的错误引用，保留为推断，判断正确。

### M4：`wrapWithMemoryMetadata`——不走的理由成立

两家对这一点的判断一致：`MetadataStorageFromMemoryTransaction` 不能承载 `additional_requests`，且 `createHardLink` 不支持。把整个 `DiskObjectStorage` 包成 memory metadata 会破坏盘表同一 multi，也会逼迫改写大量官方调用点。在 Keeper 事务回放层用官方 `MetadataStorageFromMemory` 做装配器，边界合理。

### M5：FREEZE 不走 `external_transaction`——可以接受，但不是更贴官方的方案

基类 FREEZE 的确没有向 SMT 暴露可直接替换的虚函数入口，且本地基类逐文件 `setReadOnly`/`createHardLink` 的行为是既定语义。计划在 `blobs.list` 文件上按 CAS 改写记录、逐文件提交，能保持文件只读标记和硬链接语义；代价是 Keeper 往返多、同一 blobs.list 反复改写，属于性能和原子粒度问题，不是正确性漏洞。

推荐仍不要为了这一步抄官方 `freezePartitionsByMatcher`。如果以后要优化，应在官方已有 external transaction 挂接点有明确 Cloud 依据后再做；当前“照基类、盘层按文件 CAS”可以接受。测试必须覆盖并发 FREEZE、FREEZE 后 `getStorageObjects`/备份和 UNFREEZE 引用数。

### M6：缓存键不加 `cversion/pzxid`——理由成立

对 blobs.list 目录，目录下只有一个控制子节点 `blobs.list`；内容变化会改变该文件节点的 `version`，目录实例用目录 `czxid` 区分。把 `(分片目录 czxid, blobs.list version)` 作为解析缓存键足够。`cversion/pzxid` 主要用于子节点集合变化；本格式没有第二个逻辑子节点集合，重复加入它们不会增加正确性。

但是普通每文件格式仍要沿原缓存的完整 stat/失效规则，不能把“blobs.list 只有一个子节点”推广到所有目录。提示、FORGET、改名和 drop 仍必须递归失效。

## 二、必须改：内联门槛方案

### 推荐方案：改官方两个最小挂接点

应采用方案一：在 `IMetadataStorage.h` 的 Cloud 块增加默认 `getInlineFileMaxBytes(path)`，在 `DiskObjectStorageTransaction.cpp:419` 将调用方 `WriteSettings.inline_file_max_bytes` 与盘登记门槛取 `max`。`MetadataStorageFromKeeper` 按表登记 `shared_merge_tree_blobs_list_inline_file_max_bytes`，关闭 blobs.list 或未登记时返回 0。

理由：

1. 这是官方已有 `WriteSettings` 管道的最短挂接点，覆盖写入、合并、变更、补丁、投影等全部调用方。
2. 事件 `SharedMergeTreeBlobsListInlineFilesWritten` 才能对应真实行为。
3. 不需要在线程局部守卫里重新读取 S3、复制对象或推断文件大小，避免在 blobs.list 合成阶段二次读删对象。
4. 只改公共接口默认实现和一个官方事务取值点，且放在 `#if CLICKHOUSE_CLOUD`，符合“官方代码只补必要挂接点”。

方案二“合成时再读回小对象改内联”不推荐：它会增加一次对象读取和一次对象删除，扩大崩溃/结果未知窗口；写入时已经决定了对象/inline 形式，提交末尾再转换会让 refcount、dead 队列、事件和重放更复杂。若用户明确拒绝任何官方文件改动，备选只能是：门槛非 0 时明确报错并记录兼容缺口，不能静默不生效。

- **严重度：必须改**。

## 三、官方接续和剩余待办

- `MetadataStorageFromMemory` 装配、refcount、dead queue、`IMetadataStorage` serialized cache、RMT compact outdated helper 均可直接接续。
- `shared_merge_tree_use_outdated_parts_compact_format=false` 一个分片一个节点、读取端两格式并存的设计可接受；要继续核所有 5 个写入口和运行时切换。
- 宽表总大小、PartsRemover 分批、DROP TABLE/UNFREEZE 父目录递归、投影目录隐藏 `blobs.list`、同分片共享对象报错都必须进入实现测试。
- 当前待办：补官方两个 inline 挂接点；补 FREEZE/UNFREEZE/投影/崩溃重放/refcount 并发测试；补 compact 开关动态切换和两种 outdated 节点共存测试。

最终结论：**必须改**。