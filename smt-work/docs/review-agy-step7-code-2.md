# 第 7 步代码审查（二，`review-agy-step7-code-2.md`，2026-12-17）

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（基于 `1cbd60abc` 的未提交改动，改完状态）及 [2026-12-17-step7-partition-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-step7-partition-report.md) 第四节。

## 结论：**不放行**

本轮整改质量很高，第 1 轮两家审查的绝大多数缺陷（M2、M3、L3 死循环与小范围进 outdated、L4、L5、L6、L7、L8 主体、L9、L10 主体、L11、L12、S1、S2、S5–S7、O1–O3、O5、OS1–OS3）均已扎实修复，整体已非常接近放行标准。但目前仍有 **5 处必须改项**（含并发 `FREEZE WITH NAME` 失败的 2 项测试、本轮新增 `ATTACH PARTITION ALL` 误挂前缀目录 bug、`commitCommand` 的 2 处断线/锁析构漏洞、`reduceRange` 删范围前的读序竞态，以及 `REPLACE`/`DROP ALL` 的只读守卫缺口），修完并补跑第 1 步 + 第 7 步全过即可放行。

---

## 一、专项判断：并发 `FREEZE WITH NAME` 触发 `ZBADVERSION` 与盘层 `commit()` 重试提议

### 背景事实核对
`MergeTreeData::freezePartitionsByMatcher`（`src/Storages/MergeTree/MergeTreeData.cpp:11734-11745`）走 `DataPartStorageOnDiskBase::freeze`（`DataPartStorageOnDiskBase.cpp:544-561`）→ `BackupImpl`（`Backup.cpp:42-75`），`disk_transaction = nullptr`、`make_source_readonly = true`，对分片每个文件分别执行 `disk->setReadOnly(source)` 和 `disk->createHardLink(source, destination)`（`DiskObjectStorage.cpp:430-444`），每次都是单操作 `DiskObjectStorageTransaction::commit()` → `MetadataStorageFromKeeperTransaction::commit(NoCommitOptions{})`。  
不仅“第一次硬链接把普通文件改写成 `link:<id>`”会版本冲突，**两次并发 `setReadOnly`、后续多次硬链接改同一 `_blob_manager/links/<id>` 的 `ref_count`，以及 `FREEZE` 与 `UNFREEZE`（`removeRecursive`）并发改同一链接记录**，全都会在 `CheckStat` 上触发 `ZBADVERSION`。

### (a) 这样做是否安全？
**在严格限定条件下，完全安全，不与 `_transactions` 证明和结果未知判定冲突**：
1. **与 `_transactions` 证明/结果未知无冲突**：`ZBADVERSION` 是 Keeper 明确用户错误（`Coordination::isUserError(ZBADVERSION) == true`），multi 原子未执行、未建任何 `_transactions/<ServerUUID>/<disk>/<id>` 节点。当 `has_new_objects == true` 时，本轮失败的 `transaction_id` 会立刻 `finishTransaction(id, /*committed=*/ false)` 移出 `pending_transactions`；下一轮重试生成**全新的 `transaction_id`** 并登记进 `pending_transactions`。即便下一轮又遇到硬件错误（结果未知），旧 `transaction_id` 已确定未提交、不会迟到生效，`waitForTransactionOutcome(new_id)` 的判定完全不受干扰。
2. **事务操作均可安全重放**：核对 `MetadataStorageFromKeeperTransaction` 全部写方法（`MetadataStorageFromKeeper.h:201-221`）：`createMetadataFile` 传入的 `objects` 在进入 `commit()` 之前已上传完成，重放只是重读目标当前节点后重新计算元数据与待删旧对象；其余 `setReadOnly`/`createHardLink`/`unlinkFile`/`removeRecursive`/`move*`/`replaceFile`/`createDirectory*`/`refcount` 均是基于 Keeper 当前状态的纯确定性变换（`generateObjectKeyForPath` 在写前调用，不在事务重放范围内）。`ShouldRemoveObjectsPredicate` 在 `DiskObjectStorageTransaction` 中已按值保存，且 `commit()` 同步执行，生命周期安全。
3. **必须守住的 4 条安全边界**：
   - **仅限 `std::holds_alternative<NoCommitOptions>(options)`**（绝不对带 `additional_requests` 的调用或 `tryCommit()` 做盘内自动重试，表层 CAS 必须交还表层）；
   - **仅重试 `Coordination::Error::ZBADVERSION`**（绝不重试 `ZNODEEXISTS`、`ZNONODE`、硬件错误/未知结果，保证无名/同名 FREEZE 撞目录照常报 `DIRECTORY_ALREADY_EXISTS` / `ZNODEEXISTS`，硬件错误照常走 `waitForTransactionOutcome`）；
   - **每次重试前彻底清空暂存状态**：清 `nodes`、`objects_to_remove`（防止 `DiskObjectStorageTransaction.cpp:681` `waitBlobRemoval` 拿到重复旧列表）、`refcount_changes`、`zookeeper`（避免复用过期会话）、`has_new_objects`，从头对最新 Keeper 状态重放操作日志；
   - **有界次数 + 抖动退避**（如最多 10 次，5–50ms 随机退避），防多副本惊群活锁；重放中如源已被并发删掉，自然抛 `FILE_DOESNT_EXIST`，由上层 `undo()` 正常回滚。

### (b) 官方依据与更贴官方的做法
- **本地盘做法**（`src/Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.cpp:345`）：`MetadataStorageFromDiskTransaction::commit()` 持 `std::unique_lock lock(metadata_storage.metadata_mutex)` 串行化全部 `setReadOnly`/`createHardLink`/`unlinkFile`，所以在官方本地盘上，两个指向**不同目标名**的并发 `FREEZE WITH NAME 'a'` / `'b'` 根本不会因源节点或引用计数更新而报错。
- **官方 `DiskObjectStorage` 痕迹**（`src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:453-472`）：官方明确为 `MetaInKeeper` 在 `createDirectories()` 里写了注释 `"Super clumsy code which allows to avoid race condition in MetaInKeeper"` 的重试循环；而 `DiskObjectStorage::createHardLink()`（`:430-435`）、`setReadOnly()`（`:437-444`）、`DiskObjectStorageTransaction::commit()`（`DiskObjectStorageTransaction.cpp:643-686`）和 `Backup.cpp:159-237` 均没有针对 Keeper 版本冲突的重试（也不应为了兼容自研盘层去改这些官方文件）。
- **是否应让 FREEZE 报错由用户重试？不应该。** 两台副本并发执行不同名字的 `FREEZE WITH NAME 'a'` 和 `'b'`（或 `FREEZE` 与 `UNFREEZE` 并发）操作的是互不冲突的快照目标；`ZBADVERSION` 完全是我们把本地 `metadata_mutex` 换成分布式乐观 CAS（`_blob_manager/links`）引入的**内部实现冲突**，而非业务冲突，理应在引入该 CAS 的私有盘层内部消化。

### (c) 推荐方案
**采纳子代理提议**，严格按上述 (a) 的 4 条边界在 `MetadataStorageFromKeeperTransaction::commit()` 实现 `NoCommitOptions` + `ZBADVERSION` 的有界重读重放重试。改完后**必须重跑第 1 步全套测试**，并在第 1 步补一条并发 `createHardLink` / `setReadOnly` / `unlinkFile` 竞争测试及“带新对象 `commit()` 先遇 `ZBADVERSION` 再遇硬件错误”的证明记录测试，再重跑第 7 步使 102/102 全过。

---

## 二、第 1 轮未改 5 项的理由评判

| 项 | 代理理由 | 评判 |
|---|---|---|
| **S3**（写入去重冲突忽略被删除范围覆盖的散列） | 写入路径改动留第 8 步一起审 | **接受延后**。当前 DROP/TRUNCATE/REPLACE/MOVE 均在写范围前同步清散列、收尾删范围前补清散列、DROP PART 同笔清散列，风险窗口极窄；第 8 步补齐即可。 |
| **S4**（接管/协调者跳过范围内意图） | 仅少做无用功，正确性由收尾删意图保证 | **同意**。当前收尾删意图与迟到 worker 提交/释放/接管的并发安全性已闭环，属性能优化项，不挡第 7 步。 |
| **S8**（`detached/` 覆盖去重与分片装载校验） | 照 RMT 需先装载校验，改动较大，列待做 | **部分接受，但有 1 处硬 bug 必须现在改**：完整分片装载校验可列待做；但本轮新增 `ATTACH PARTITION ALL` 用 `tryParsePartName` 导致会把 `broken_*`/`ignored_*`/`deleting_*` 前缀目录当成新分区挂进表（见下方 M2），必须立刻用 `DetachedPartInfo::parseDetachedPartName` 修掉。 |
| **OS4**（`waitForInRangeLocks` 区分旧版锁） | 26.8 只有现代锁 | **同意**。本引擎仅写现代 `CommittingBlock` 锁，不涉及旧版集群混合升级。 |
| **OS2 的 `smt_detach_part_replica_set_change_before_commit`** | 含义没有官方痕迹 | **同意**。开源源码仅 `src/Common/FailPoint.cpp:63` 一处声明，无调用点/测试依据，不自造语义；`smt_clone_partition_pause_before_commit` 已正确挂接。 |

---

## 三、方面一：代码逻辑漏洞、边界、并发、异常和断线

### 必须改

#### M1. 并发 `FREEZE WITH NAME` 失败（2/102 未过）
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:1235-1293`
- **问题**：如第一节分析，两台同时 `FREEZE WITH NAME` 触发 `setReadOnly`/`createHardLink` 的内部 CAS `ZBADVERSION` 冲突，当前 `commit()` 不重试导致测试第 20 节 2 项失败。
- **修复**：按第一节 (a)(c) 方案仅对 `NoCommitOptions` 的 `ZBADVERSION` 做清空暂存 + 重放重试，重跑第 1 步和第 7 步。

#### M2. `ATTACH PARTITION ALL` 会把 `broken_*`/`ignored_*`/`deleting_*`/`attaching_*` 前缀目录当成新分区挂进表
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:880-890`
- **问题**：本轮为支持 `ATTACH PARTITION ALL` 新增的循环直接用 `MergeTreePartInfo::tryParsePartName(name, format_version)`（`:886`）筛选 `detached/` 目录。而 `tryParsePartName("broken_all_0_0_0", 1)` 会合法解析出 `partition_id = "broken_all"`！当 `all == true` 时，条件 `(all || info->getPartitionId() == partition_id)` 恒为真，会把损坏分片（`broken_*`）、被忽略分片（`ignored_*`）甚至并发 `DROP DETACHED` 正在删除的 `deleting_*` 目录全部挂进表，凭空造出名为 `broken_all` / `deleting_all` 的脏分区。
- **修复**：照官方基类 `MergeTreeData.cpp:10161-10169` 调用 `DetachedPartInfo::parseDetachedPartName(getSharedDisk(), name, format_version)`，过滤掉 `!info.valid_name || !info.prefix.empty() || info.has_try_suffix`。

#### M3. `commitCommand()` 仍有两处断线/结果未知漏洞：重发复用已失效旧会话、抛 `UNKNOWN` 时析构按路径删锁
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:245, 280-282`；`src/Storages/MergeTree/EphemeralLockInZooKeeper.cpp:112-160`
- **问题**：
  1. **真实断线后无锁命令无法重发**（`:245`）：`commitCommand()` 每次循环取 `storage.getZooKeeper()`（即 `current_zookeeper`，`StorageSharedMergeTree.cpp:264`）。发生真实网络超时/断线后，`ZooKeeper::multiImpl` 已将 `current_zookeeper` 标记为 `finalize`；`decideOutcome()` 调 `storage.getZooKeeperAfterFence()`（即 `getContext()->getZooKeeper()`）已建成新会话并判定 `NotCommitted`，但 `current_zookeeper` 要等 `SharedMergeTreeRestartingThread` 异步唤醒并走完 `partialShutdown()` + `setZooKeeper()` 才会更新。因此 `attempt = 1..9` 仍不断向已 `finalize` 的旧会话发请求，在 <1ms 内连败 10 次把可安全重发的 `DROP PART`/`DETACH PART` 变成 `ABORTED`。
  2. **抛 `UNKNOWN_STATUS_OF_TRANSACTION` 时栈展开按路径删锁，违背设计 5.3（O2-1/O4-1）**（`:280-282`）：删除 `keep_locks` 后，抛 `UNKNOWN` 时各命令栈上的 `EphemeralLockInZooKeeper` / `EphemeralLocksInAllPartitions` 析构函数会执行 `unlock()` → `zookeeper->multi({Remove(path, -1)})`（**只按路径、不核 `czxid`/`owner`**）。
     - 若原 multi 实际已提交（如 `smt_commit_write_zk_fail_after_op` 或网络丢回包而本会话仍活着），随后分区被 `FORGET` 并重建、新写入拿到同名 `block-0`，此时本命令 `decideOutcome()` 见 `block_numbers/<p>` `czxid` 变了而判 `Unknown` 并抛出，析构函数就会在活会话上**直接删掉别人新写入的 `block-0` 锁**！
     - 另一方面，若 `decideOutcome()` 是因 Keeper 瞬时不可达进 `catch (...)`（`:210-213`）返回 `Unknown` 而本会话其实仍活着、原锁仍在，析构函数单次 `unlock()` 也会因 Keeper 瞬时不通失败并直接放弃，造成活会话锁泄漏。
- **修复**：
  - `attempt > 0` 重发时使用 `storage.getZooKeeperAfterFence()`（并在有盘事务时注意重建或重置其缓存的 `zookeeper`）；
  - 锁退出路径（至少在进入 `commitCommand` 后未返回 `ZOK`、或明确 `UNKNOWN` 抛出时）先对锁持有者调 `assumeUnlocked()`，再逐个调用已有的 `storage.releaseBlockNumberLock(lock.path, lock.czxid, lock.owner)`（`StorageSharedMergeTree.cpp:670-710`）：按 `(czxid, owner)` 条件删除，绝不误删重建后的新锁，且遇瞬时 Keeper 不可达会自动进 `pending_lock_releases` 后台兜底释放，绝不泄漏。

#### M4. `ReduceBlockingPartsTask::reduceRange()` 删范围前的读序与设计 5.6 相反，存在迟到写入复活竞态
- **位置**：`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:174, 284-308`
- **问题**：设计 5.6 第 3 条明确要求“**先**直接从 Keeper 读 `block_numbers/<p>` 确认无 `<= N-1` 的提交中锁，**再**直接从 Keeper 读 `parts/<p>` 确认无被覆盖记录”。当前代码顺序相反：先在 `:174` 读 `parts/<p>` 见空，再在 `:287` 读 `block_numbers/<p>` 见无锁，最后在 `:308` 删范围（不核 `parts/<p>` `cversion`）。若在 `:174` 与 `:287` 之间，一个持有 `<= N-1` 锁的迟到写入刚好提交（创建 `parts/<p>/p_k_k_0` 并同时删除 `block-k`），`:174` 没看到新记录、`:287` 没看到旧锁，`:308` 就会把删除范围删掉，**让落在已删除范围内的 `p_k_k_0` 永久复活**。
- **修复**：在进入步骤 3 删范围前，先读 `block_numbers/<p>` 确认无 `<= range.max_block` 锁并记下 `block_numbers_stat.czxid`，**然后**再读一次 `parts/<p>` 确认确实没有任何被 `range` 覆盖的活跃记录或意图，再发删范围 multi。

#### M5. `replacePartitionFrom()` 漏查源表共享目录非空；`dropPartition()` 对 `PARTITION ALL` 只读检查顺序颠倒
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:592-598, 988, 1008`
- **问题**：
  1. `replacePartitionFrom()`（`:988`）只调了 `assertWritable(*this)`，未检查 `source->getSharedPathOnDisk().empty()`（也未检查 `source` 只读/未初始化）。若源表尚未完成初始化或激活失败，`source_shared_path`（`:1008`）为空串，后续 `fs::path("") / source_part.name` 会落到共享盘根目录；且 `:993` `allPartitions(*source)` 在源表无 ZK 时抛 `NO_ZOOKEEPER`。
  2. `dropPartition()`（`:592-598`）对 `PARTITION ALL` 先调 `allPartitions(*this)` 再进 `dropPartitionById()` 里的 `assertWritable(*this)`；只读且无 ZK 时会抛 `NO_ZOOKEEPER` 而非 `TABLE_IS_READ_ONLY`（且表有 0 个分区时直接返回成功而不报只读！）。
- **修复**：`dropPartition()` 入口先调 `assertWritable(*this)`；`replacePartitionFrom()` 校验 `source` 的 `getSharedPathOnDisk()` 非空（或同样 `assertWritable(*source)` / 检查 `source->isTableReadOnly()`）。

---

### 建议

- **S1. `reduceRange()` 大分区 `exists(all_paths)` 未分批且 `stat_of()` 为 `O(N^2)` 线性扫描**（`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:205-219`）：1 万分片的大分区 DROP 时，每删 100 个分片都要对剩余全部几千个路径做一次未分批 `zookeeper->exists(all_paths)`（可能超 `keeper_multiread_batch_size` 甚至 `max_request_size`），且 `stat_of` 每找一个路径就线性遍历 `all_paths` 并反复拼接 `fs::path`。建议按阶段只查本批真正要删的节点（意图也加批上限、分片只取前 `MAX_PARTS_PER_BATCH` 个），并用 `unordered_map` 存 stat。
- **S2. `DETACH PARTITION` / `DETACH PART` 并发撞名 `detached/` 时未重试 `ZNODEEXISTS`**（`SharedMergeTreePartitionCommands.cpp:662, 795`）：`MetadataStorageFromKeeperTransaction::buildRequests()` 把盘请求排在 `additional_requests` 之前，两台并发 DETACH 挑到同一个 `freeDirectoryName` 时，后提交的一台会因 `Create(detached/<name>)` 先报 `ZNODEEXISTS`（到不了 `alter_partition_version` 的 `ZBADVERSION`）。建议在 `detach == true` 时同时重试 `ZNODEEXISTS`。
- **S3. `MOVE` / `REPLACE` 在 `hardlinkPart` 拒绝 Packed 前已清去重散列**（`SharedMergeTreePartitionCommands.cpp:1041, 1138`）：可把 `clearDeduplicationHashes` 放到构建盘事务（`hardlinkPart` 校验非 Packed）之后、提交之前，照 `dropPartitionById`（`:641-647`）对齐，避免被拒命令清掉已有散列。
- **S4. 并发 `FORGET PARTITION` 遇 `ZNONODE` 时错误码对齐 RMT**（`SharedMergeTreePartitionCommands.cpp:854`）：照 `StorageReplicatedMergeTree.cpp:8470-8471`，`ZNONODE` 时抛 `CANNOT_FORGET_PARTITION` 而非原始 `KeeperException`。
- **S5. 后续待做清单确认**：`ATTACH PARTITION` 的 `ActiveDataPartSet` 覆盖去重及分片元数据校验（原 S8）、第 8 步补 `SharedMergeTreeSink::resolveConflicts` 忽略删除范围覆盖的旧散列（原 S3）和空分区自动清理。

---

## 四、方面二：官方 Cloud / RMT 做法对齐核查

- **本轮已对齐官方的部分（确认合格）**：
  - `shared_merge_tree_sync_parts_on_partition_operations`（`Settings.cpp:8550`）、`allow_replace_partition_from_empty_source` 仅作用于 `REPLACE`（`Settings.cpp:4717`、`StorageReplicatedMergeTree.cpp:9307`）、`checkStructureAndGetMergeTreeData()`（`MergeTreeData.cpp:11312`）、`SharedMergeTreePartitionOperationRetries`（`ProfileEvents.cpp:1400`）、`smt_clone_partition_pause_before_commit`（`FailPoint.cpp:343`）、`PART_IS_TEMPORARILY_LOCKED`（`StorageReplicatedMergeTree.cpp:10178`）、`truncate` 释放 `table_holder`（`StorageReplicatedMergeTree.cpp:7513`）、`dropPartNoWaitNoThrow`、`ATTACH` 走盘事务 `moveDirectory` 支持 Packed，以及 `InterpreterSystemQuery.cpp` 三处 CLOUD 接线和基类 `FREEZE`，均已与官方对齐。
- **本轮仍偏离官方、须在 M1/M2/M3 中顺带收齐的 3 处**：
  1. `ATTACH PARTITION ALL` 筛选 `detached/` 应复用官方 `DetachedPartInfo::parseDetachedPartName()` 过滤前缀与 `_tryN`（`MergeTreeData.cpp:10161-10169`，见 M2）；
  2. 并发 `FREEZE WITH NAME` 不应因自研 Keeper 盘层乐观 CAS 暴露 `Bad version`，应在私有盘层 `MetadataStorageFromKeeperTransaction::commit()` 内部对齐官方本地盘 `metadata_mutex` 的并发体验（见第一节与 M1）；
  3. 块号锁清理应保持不按路径盲删（`StorageSharedMergeTree::releaseBlockNumberLock`），贴合 `EphemeralLockInZooKeeper` 在共享/可重建分区下的安全语义（见 M3）。
