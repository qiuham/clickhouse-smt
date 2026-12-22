# 第 7 步代码审查（二，2026-12-17）

审查范围：`ClickHouse-official` 基于 `1cbd60abc` 的未提交改动；对照 `docs/2026-12-17-step7-partition-report.md` 第四节、`docs/review-openai-step7-code-1.md`、`docs/review-agy-step7-code-1.md` 和 `docs/review-agy-step7-code-2.md`。

## 结论：不放行

第 1 轮的 M1–M3，以及 agy 第 1 轮的大部分问题已经修复。结果未知判定、源分片不在本机时的硬链接、意图收尾、删除范围过滤、只读和结构检查、目标元数据版本、提交后同步、官方设置和事件接线，方向都对。

当前仍有 5 项必须改：

1. 两台同时 `FREEZE WITH NAME` 仍有 2 项失败。
2. `ATTACH PARTITION ALL` 会把 `broken_*`、`ignored_*`、`deleting_*` 等目录当成正常分片。
3. 无锁分区命令在会话已失效后仍可能复用旧会话；结果未知时锁析构还会按路径盲删。
4. `ReduceBlockingPartsTask` 删除范围前的读序仍会让迟到写入复活。
5. `REPLACE ... FROM` 没检查源表已激活；`DROP PARTITION ALL` 的只读检查顺序错误。

修完并重跑第 1 步、第 7 步后再放行。现有测试结果只能说明第 2–6 步、fix1 和第 7 步的已覆盖路径；第 7 步 102 项中仍有 2 项失败，所以不能放行。

## 一、盘层普通 `commit()` 遇 `ZBADVERSION` 是否应重试

### 1. 结论

**推荐做，但必须把重放放在能重新执行磁盘操作的层，不是只在 `MetadataStorageFromKeeperTransaction::commit()` 里清空几个容器。**

两台副本同时执行不同名字的 `FREEZE WITH NAME`，本地盘由 `metadata_mutex` 串行化；共享盘把同一语义实现成 Keeper 的乐观检查，第一次 `setReadOnly`、普通文件转硬链接、共享链接记录的引用计数，都可能只因为内部 CAS 冲突得到 `ZBADVERSION`。这不是用户的目录冲突，也不是事务结果未知，应该由共享盘内部吸收，不能把 `Bad version` 暴露给用户让其手工重试。

### 2. 安全性

在以下边界内，重试是安全的：

- 只对 `NoCommitOptions` 生效。带 `additional_requests` 的 SharedMergeTree 表层提交不能由盘层重放，否则会把表层的范围发布、锁释放和盘操作拆开。
- 只重试明确的 `ZBADVERSION`。`ZNODEEXISTS`、`ZNONODE`、目录冲突、硬件错误和未知结果不能按此路径重试。
- 每次重试都要从最新 Keeper 状态重建磁盘事务。必须重新执行原始磁盘操作，而不是仅清空 `nodes`、`objects_to_remove`、`refcount_changes` 和 `zookeeper` 后继续使用已执行过的状态。
- 重试次数必须有界并带退避。建议最多 10 次，使用 5–50 毫秒抖动退避；耗尽后按普通用户错误返回。

`ZBADVERSION` 是 Keeper 已确认的用户错误，multi 没有部分执行，也不会创建 `_transactions/<ServerUUID>/<disk>/<id>` 证明节点。若本轮确实建立了新对象，必须先结束本轮未提交的证明，再建立新的事务证明。下一轮遇到硬件错误时，必须只等待新事务的证明节点；不能复用旧事务编号。

该重试不和 `_transactions` 冲突，也不和分区命令的结果未知判定冲突，前提是它不触碰带额外请求的 `tryCommit()` 路径。分区命令仍由表层保留自己的原锁、原 N 和结果判定。

### 3. 当前提议的实现风险

agy 提出的“清空暂存状态后重放”原则正确，但当前类本身只有已经执行后的 `MetadataStorageFromKeeperTransaction` 状态；它没有保存 `DiskObjectStorageTransaction::operations_to_execute` 的可重放操作列表。直接在盘层元数据事务中清空 `nodes`，无法恢复此前的 `moveDirectory`、`createHardLink`、`removeRecursive` 等操作，也可能丢失操作顺序。

因此推荐的实现形态是：

1. 在 `DiskObjectStorageTransaction::commit()` 的 `NoCommitOptions` 路径识别 `ZBADVERSION`。
2. 丢弃旧 metadata transaction。
3. 新建 metadata transaction。
4. 重新从 `operations_to_execute` 按原顺序执行操作。
5. 再调用普通 `commit(NoCommitOptions{})`。
6. 只有确认 `ZBADVERSION` 时才进入有界重试；硬件错误仍走现有 `_transactions` 结果未知等待语义。

若实现选择留在 `MetadataStorageFromKeeperTransaction`，则必须新增明确的操作日志和完整重放接口，并证明对象上传、删除列表、引用计数和操作顺序都能重新计算。不能只清容器后再次调用 `commitImpl()`。

### 4. 官方依据和对齐判断

- 官方本地盘的 `MetadataStorageFromDiskTransaction::commit()` 持 `metadata_mutex`，同一时刻串行执行元数据修改，因此没有共享盘 Keeper CAS 的同类并发冲突。
- 官方 `DiskObjectStorage::createDirectories()` 已有针对 MetaInKeeper 竞态的重试注释，说明这类内部 Keeper 竞态应在盘层处理。
- 官方 `DiskObjectStorageTransaction::commit()` 本身没有 `ZBADVERSION` 重放；这是因为官方本地元数据提交由锁保护，不是因为业务上应把共享盘内部冲突交给用户。
- 不能修改官方本地盘或 Backup 的行为来掩盖问题。共享盘私有实现应在 `CLICKHOUSE_CLOUD` 的盘层挂接点补齐等价的串行效果。

## 二、必须改

### M1. 并发 `FREEZE WITH NAME` 仍失败

**位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:1235-1293`，以及盘事务提交路径。

两台副本同时第一次硬链接同一批文件时，后提交者在文件记录、`setReadOnly` 或 `_blob_manager/links` 引用计数上得到 `ZBADVERSION`。第 7 步 102 项中 2 项失败，不能把它归为用户冲突。

按第一节方案在能重放原始磁盘操作的层实现：仅 `NoCommitOptions`、仅 `ZBADVERSION`、完整清空并重建、有限次数和退避。改完必须重跑第 1 步全套测试，并补并发 `createHardLink`、`setReadOnly`、`unlinkFile` 竞争；再重跑第 7 步，目标为 102/102。

### M2. `ATTACH PARTITION ALL` 错把特殊目录当正常分片

**位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:880-890`。

当前用 `MergeTreePartInfo::tryParsePartName()` 筛选 `detached/`。例如 `broken_all_0_0_0` 可能被解析成分区 `broken_all`。`all == true` 时它会被加入待挂载列表，导致损坏、忽略或正在删除的目录被发布成有效分片。

应照官方 `MergeTreeData.cpp:10161-10169` 使用 `DetachedPartInfo::parseDetachedPartName()`，过滤非正常名字、前缀目录和 `_tryN` 目录。完整的 `ActiveDataPartSet` 覆盖检查和分片元数据校验仍可列后续 S8，但特殊目录过滤是当前正确性修复，不能延后。

### M3. `commitCommand()` 的会话切换和结果未知退出仍不安全

**位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:242-289`，以及 `EphemeralLockInZooKeeper.cpp` 的析构解锁路径。

有两点必须修：

1. 真实断线后，`storage.getZooKeeper()` 可能仍返回已失效的当前会话。`decideOutcome()` 已通过 `getZooKeeperAfterFence()` 建立新会话并判定未提交，但下一轮仍可能向已失效旧会话发送请求。无盘事务的 `DROP PART`、`DETACH PART` 没有可依赖的分界锁，因而会在短时间内重试 10 次后错误报 `ABORTED`。
2. 结果为 `UNKNOWN_STATUS_OF_TRANSACTION` 时，命令栈上的 `EphemeralLockInZooKeeper` 或 `EphemeralLocksInAllPartitions` 析构可能按路径执行 `Remove(path, -1)`。如果原锁已经被 FORGET 后重建，同一路径的新锁会被误删；如果 Keeper 瞬时不可达，原锁又可能泄漏。

重发必须使用栅栏后的有效会话；如果盘事务存在，还要重建或重置其会话和暂存状态。未知结果退出前应先让锁对象停止按路径盲删，再调用已有的 `releaseBlockNumberLock(path, czxid, owner)`。该接口用 `(czxid, owner)` 做检查，失败会进入待释放队列，符合共享分区可重建时的安全语义。

### M4. `ReduceBlockingPartsTask` 删除范围前的读序会复活迟到写入

**位置**：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:171-210, 282-308`。

当前先读 `parts/<p>`，再读 `block_numbers/<p>`，最后删范围。中间如果一个旧块号锁的写入完成，可能出现：第一次读 parts 没看到新分片，第二次读 block numbers 又看不到已提交后删除的锁，最终删掉范围记录，让新分片重新可见。

应先读 `block_numbers/<p>`，记录其 `czxid`，确认没有 `<= range.max_block` 的提交中锁；然后重新读 `parts/<p>`，确认没有范围内分片或意图；最后在同一 multi 中核对范围实例和 block_numbers 实例，再删范围。不能仅依靠当前 `block_numbers` 的单次检查，也不能核热分区的 `cversion` 代替这两个条件。

### M5. 源表激活检查和 `DROP ALL` 只读检查缺失

**位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:590-598, 973-998`。

1. `replacePartitionFrom()` 只检查目标表。源表的 `shared_path_on_disk` 为空或源表未激活时，仍会继续读取源分区；后续源路径可能退化到共享盘根目录，或者先报 `NO_ZOOKEEPER`，而不是清楚地拒绝未激活源表。
2. `dropPartition()` 对 `PARTITION ALL` 先调用 `allPartitions()`，再进入逐分区的 `assertWritable()`。只读且没有可用 Keeper 时会报 `NO_ZOOKEEPER`；如果表没有分区，甚至可能直接成功返回而绕过只读检查。

入口必须先做 `assertWritable(*this)`。跨表命令还必须对源表做同等的只读/共享目录非空检查，再读取其 Keeper。

## 三、第一轮未改事项的判断

### S3：写入去重冲突忽略被删除范围覆盖的旧散列

**接受延后到第 8 步。** 本轮分区命令在写范围前清散列，收尾时再次清散列，`DROP PART` 在同一 multi 中清散列。当前主要风险是写入冲突判定路径，第 8 步一起改能避免重复改同一入口。但第 8 步必须补“散列指向的分片被当前删除范围覆盖时，不再把它当活跃冲突”的判断。

### S4：接管和协调任务跳过删除范围内意图

**接受不挡本步。** 收尾路径现在按范围和意图实例做 CAS 删除；迟到 worker 的提交和释放也核实例，不会删除新意图或新锁。跳过已被范围覆盖的意图主要减少无用接管，不是当前正确性前提。后续可做性能和竞态窗口收敛。

### S8：detached 覆盖去重和分片元数据校验

**只接受延后完整校验，不接受延后特殊目录过滤。** `ActiveDataPartSet` 覆盖检查、列定义/分区键/排序键校验可以放后续；但 `broken_*`、`ignored_*`、`deleting_*`、`attaching_*` 的过滤必须按 M2 立即改。

### OS4：旧版锁分类

**接受不改。** 当前 26.8 SMT 写入路径只创建现代 `CommittingBlock` 锁。没有证据表明本实现需要兼容旧版 RMT 锁；自行加入旧锁语义反而会扩大协议。若以后支持混合升级，再按官方 RMT 的 `LEGACY_LOCK_OTHER` 和 `LEGACY_LOCK_INSERT` 规则补。

### `smt_detach_part_replica_set_change_before_commit`

**接受不接。** 当前开源树只有故障点声明，没有调用点、测试、设置说明或可确定的语义。不能仅因名字推断它的注入位置和行为。`smt_clone_partition_pause_before_commit` 已有明确的克隆提交语义，接入是有依据的；前者继续不自造。

## 四、建议

1. `reduceRange()` 的 `exists(all_paths)` 仍可能一次读取大量节点，且 `stat_of()` 线性扫描。大分区应按 `keeper_multiread_batch_size` 和请求字节上限分批，并用路径到 stat 的映射。
2. DETACH 并发撞 `detached/` 名称时，盘事务可能返回 `ZNODEEXISTS`；确认该错误会重读并重新选择 `_tryN` 名字，不能只重试 `ZBADVERSION`。
3. `MOVE`/`REPLACE` 应在 `hardlinkPart()` 确认源目录存在且不是 Packed 后再清去重散列，避免拒绝 Packed 命令却先改变源表去重状态。
4. `FORGET PARTITION` 并发看到 `ZNONODE` 时，对齐 RMT 报 `CANNOT_FORGET_PARTITION`，不要泄漏原始 Keeper 异常。
5. 补测：两台同时 ATTACH 同一 detached、detached 特殊目录、目录碰撞、MOVE/REPLACE 与写入并发、结果未知后旧锁路径重建，以及盘层先 `ZBADVERSION` 后硬件错误时 `_transactions` 证明和对象保留。

## 五、官方 Cloud / RMT 对齐结论

已对齐的部分包括：`shared_merge_tree_sync_parts_on_partition_operations`、`checkStructureAndGetMergeTreeData()`、`allow_replace_partition_from_empty_source` 的范围、`SharedMergeTreePartitionOperationRetries`、克隆故障点、`PART_IS_TEMPORARILY_LOCKED`、`TRUNCATE` 释放表锁、`dropPartNoWaitNoThrow`、ATTACH 使用 `moveDirectory`、系统查询 Cloud 挂点，以及 FREEZE/UNFREEZE 复用基类。

仍需按官方痕迹修正的部分：

- detached 全量筛选应使用 `DetachedPartInfo::parseDetachedPartName()`，不能直接用普通分片名解析。
- 共享盘应在私有盘层消化本地盘 `metadata_mutex` 已消化的内部 CAS 冲突；不能修改官方基类或把内部 `ZBADVERSION` 变成用户必须重试的业务错误。
- 块号锁释放必须使用路径、`czxid` 和 `ephemeralOwner`，不能按路径盲删。

报告结论：**不放行。**
