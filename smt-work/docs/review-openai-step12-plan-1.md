# 第 12 步计划审查（一，2026-12-18）

审查范围：`docs/2026-12-18-step12-compact-report.md` 第一节；基于 `f25c4f6a`，对照设计稿 3.2、4.5–4.7、6.1 和官方 `MetadataStorageFromMemory`、本地 metadata 单测、RMT/BlobKiller 相关接口。只读审查，未改代码。

## 结论：必须改

计划主线合理：把 `blobs.list` 装配放在 Keeper 盘层、读写兼容两种格式、refcount 由盘层维护、紧凑 outdated 开关留在公共写点。但当前有 4 项必须补清，另有 5 项建议。不能按当前计划直接编码。

## 一、必须改

### M1. `blobs.list` 写入不能用线程守卫作为唯一目录边界

- **官方怎么做**：`DiskObjectStorageTransaction` 在 commit 时按 `operations_to_execute` 回放所有磁盘操作；MetadataStorage 的事务状态必须由实际 Keeper 路径/节点实例决定。公开 `IMetadataStorage` 没有“表层标记目录后盘层自动接管”的契约。
- **计划怎么做**：表层在 `tryCommitTransaction` 外套线程内分片目录守卫，盘层回放时判断操作是否落在守卫目录。
- **问题**：同一事务可能包含 `moveDirectory`、改名、硬链接、删除或多个分片；最终路径和操作时路径不同。线程局部守卫若漏一个提交点，或目录在事务中间改名，会按普通文件格式落盘，结果只是在功能上还能读，格式却不一致。线程守卫也无法证明一个来源目录已经是 `blobs.list` 格式。
- **建议改法**：盘层以实际 `blobs.list` 子节点/目录实例作为唯一格式判定，并让事务在首次写入前显式登记目标分片格式、来源记录实例和目标目录实例；表层守卫只能作提示，不能作安全凭证。所有写入口（写入、合并、变更、补丁、分区克隆、DETACH、FREEZE）列出覆盖矩阵并统一接入。
- **严重度：必须改**。

### M2. refcount 借用和来源删除的 CAS 还不够描述完整

- **官方怎么做**：`MetadataStorageFromMemory` 的硬链接/refcount 语义由对象记录和事务统一维护；公开单测验证共享对象、覆盖和删除的引用计数。
- **计划怎么做**：blobs.list 来源借用对象，`incrementBlobRefCount`，并在同一 multi `CheckStat(来源 blobs.list, version, czxid)`；来源删除另有 `CheckNotExists(refcount)`。
- **必须补**：借用要按每个来源文件记录保存 `(czxid, version)`，不是只核一个 blobs.list 目录；来源记录被改写、目录被删/重建、多个来源对象部分共享时，必须让整个 multi 失败而不是部分增加 refcount。refcount 创建、从 1→2、2→1、最后删除都要和 `_blob_manager/links`/dead 队列同一事务；结果未知不能重复加/减。
- **严重度：必须改**。

### M3. 跨格式硬链接“新分片跟来源格式走”偏离设计，且会传播混合格式

- **官方怎么做**：设计 4.5 明确跨格式硬链接创建的是**物化副本**；同格式才可复用底层对象/链接记录。RMT `always_use_copy_instead_of_hardlinks` 和 clone 路径也在存储格式/零拷贝不兼容时选择复制，而不是把目标格式改成来源格式。
- **计划怎么做**：跨格式硬链接时让新分片跟来源 `blobs.list`/普通目录格式走，不复制对象。
- **判断**：计划引用的 `MutateTask.cpp:528–530` 只能证明某些存储格式不同不复用文件，不能推出“目标格式跟来源格式”。该做法会让一个表在一次 ALTER/合并后出现格式随来源变化，破坏“设置开关决定新分片格式”的预期，也让后续 merge/backup/metadata cache 处理更复杂。
- **建议改法**：跨格式操作物化目标格式：从来源装配器读取每个文件对象/内联内容，按目标格式写入目标 `blobs.list` 或普通文件记录；只在来源和目标格式相同且来源记录实例已核对时复用对象。
- **严重度：必须改**。

### M4. `inline_file_max_bytes` 不生效不能作为本步长期设计

- **官方怎么做**：`DiskObjectStorageTransaction` 从 `WriteSettings::inline_file_max_bytes` 决定覆盖写的内联门槛（`DiskObjectStorageTransaction.cpp:417–419`）；本地 metadata 单测直接设置该值验证行为。盘层格式应尊重调用方写设置。
- **计划怎么做**：读出设置但不生效，报告缺口，不改官方文件。
- **判断**：不改官方文件本身可以接受，但“声明了设置却永远不生效”不是安全的实现细节。`blobs.list` 装配器必须继承每个文件已形成的 inline/object 结果；不能在合成时重新用一个固定门槛。若当前没有 Cloud 挂接点把 SMT 的设置传到 `WriteSettings`，应明确把该模式的 inline 行为固定为“沿用实际事务记录”，并把未接设置列为用户可见兼容缺口，不能声称已支持官方设置。
- **严重度：必须改**。

## 二、建议

1. `blobs.list` 外层编码至少带格式版本、目录实例/节点版本、文件数、总字节上限和每个文件的标准 metadata；宽表超过 Keeper request 上限要在提交前拒绝，不要部分发布。
2. `MetadataStorageFromKeeperCache` 的 blobs.list cache 键应同时包含 `(czxid, version, cversion/pzxid)`；提示、丢会话、FORGET/重建和目录改名必须递归失效，不能只按 blobs.list 节点版本。
3. `getHardlinkCount`、`removeRecursive`、`moveDirectory` 和 `PartsRemover` 要分别写测试：引用数 n−1、最后 owner、目录搬迁和紧凑分片不分批删除。
4. `shared_merge_tree_use_outdated_parts_compact_format=false` 应在所有 5 个 outdated 写入口统一使用一个 helper；读取端兼容两格式，切换设置不能改旧节点语义。
5. refcount 指标应直接接官方 `SharedMergeTreeBlobRefCounterSharedBlobs`/`Nodes` 语义，避免用死对象估算替代真实计数；崩溃后依赖原有 `_transactions`/dead queue 恢复，不能再造进行中事务节点。

## 三、三个特别问题的结论

### a) 不走 `wrapWithMemoryMetadata`

理由**部分成立，但不能以“官方没有调用者”作为充分理由**。`wrapWithMemoryMetadata` 的通用装饰器确实不适合承载 SMT Keeper 事务附加请求；`MetadataStorageFromMemory::createHardLink` 的限制也说明不能直接把所有官方磁盘事务换成 memory wrapper。推荐的盘层装配器方向可接受，但它必须实现与官方 `MetadataStorageFromMemory` 等价的写/删/refcount 语义，并和 Keeper transaction 的 additional requests、结果未知、对象死队列绑定。需要把理由写成“避免破坏盘表原子 multi”，不是“公开树没人调用”。

### b) 跨格式硬链接

**不接受“新分片跟来源格式走”。** 设计稿 4.5 的“物化副本”更直接；官方存储格式不兼容时也选择 copy。目标格式必须由当前 SMT 设置决定，跨格式时物化对象/记录；同格式才可借用来源对象并核来源持有。

### c) `inline_file_max_bytes` 不生效

**不接受作为最终行为。** 不改官方文件的原则成立，但必须在私有 Cloud 挂接或盘层装配路径把实际 `WriteSettings`/既有记录语义传进去；若本步确实无法补，应明确标为兼容缺口并禁止宣称设置已支持。至少不能在 blobs.list 合成时静默忽略已形成的 inline/object 选择。

## 四、官方对齐与当前待办

可以直接接续：`MetadataStorageFromMemory` 的节点装配/引用计数语义、`IMetadataStorage` 的提交/复制记录接口、RMT compact outdated helper、BlobKiller/dead queue 和 `WriteSettings` inline 行为。不能接续的地方是自造线程守卫格式判定、跨格式跟随来源格式和静默忽略 inline 设置。

当前必须在代码前定清：M1 写入格式登记与所有入口覆盖、M2 每文件来源 CAS/refcount 原子性、M3 跨格式物化目标格式、M4 inline 设置兼容方案。结论：**必须改**。
