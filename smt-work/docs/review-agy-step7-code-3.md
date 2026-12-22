# 第 7 步代码审查（三，`review-agy-step7-code-3.md`，2026-12-17）

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（基于 `1cbd60abc` 的未提交改动）及 [2026-12-17-step7-partition-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-step7-partition-report.md) 第五节，对照 [review-agy-step7-code-2.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-step7-code-2.md) 与 [review-openai-step7-code-2.md](file:///home/ham/work-clickhouse-smt/docs/review-openai-step7-code-2.md) 的全部 5 项必须改。

## 结论：**放行**

第 2 轮两家一致指出的 M1–M5 均已按要求正确修复，私有盘层的 `ZBADVERSION` 操作日志重放完整、安全、无漏方法或漏状态，且未修改官方 `DiskObjectStorageTransaction.cpp`；第 1 步全套（含 158 个 stateless 对照）和第 2–7 步（第 7 步 105/105 含两台并发 `FREEZE WITH NAME`）及 `fix1`（33/33）全部通过、0 次 `LOGICAL_ERROR`。下文仅保留少量非阻塞小建议与已知待做项。

---

## 一、第 2 轮 5 处必须改核验

### M1. 盘层 `MetadataStorageFromKeeperTransaction::commit()` 遇 `ZBADVERSION` 重放 — **通过**
重点核对 [MetadataStorageFromKeeper.h](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h#L193-L296)、[MetadataStorageFromKeeper.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp#L846-L1370) 与官方基类 [IMetadataStorage.h](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h#L36-L169)：
1. **方法覆盖无遗漏**：`MetadataStorageFromKeeperTransaction` 覆盖的全部 16 个改状态方法（`createMetadataFile`、 `writeInlineDataToFile`、`setReadOnly`、`setLastModified`、`unlinkFile`、`createDirectory`、`createDirectoryRecursive`、`removeDirectory`、`removeRecursive`、`createHardLink`、`moveFile`、`replaceFile`、`moveDirectory`、`incrementBlobRefCount`、`decrementBlobRefCount`、`submitBlobForRemoval`）均在入口按值记录操作；`IMetadataTransaction` 其余未覆盖的写方法均 `throwNotImplemented()`；`generateObjectKeyForPath` 在上传阶段调用、不修改事务状态也不被重放。
2. **状态复位无遗漏**：`replayOperations()`（`MetadataStorageFromKeeper.cpp:1169-1186`）完整清空 `nodes`、`objects_to_remove`、`refcount_changes`、`has_new_objects`、`zookeeper`，置 `replaying = true` 并用 `try/catch` 保证异常时恢复 `replaying = false`，随后按原顺序对当前 Keeper 状态重放（首次硬链接的新链接 ID 在本轮重放内重新生成并保持自洽）。
3. **安全边界与 `_transactions` 证明无冲突**：`commit()`（`MetadataStorageFromKeeper.cpp:1286-1370`）严格限定 `retryable = std::holds_alternative<NoCommitOptions>(options)` 且仅对 `ZBADVERSION` 重试（最多 10 次）；带 `additional_requests` 的调用和 `tryCommit()` 完全不进重试；`ZNODEEXISTS`/`ZNONODE`/硬件错误保持原路径。带新对象时 `ZBADVERSION` 轮立刻 `finishTransaction(transaction_id, false)` 移出 `pending_transactions`，下一轮生成全新 `transaction_id`，即便后续轮遇硬件错误也只等待新事务证明，不与 `_transactions` 协议冲突。
4. **未加“先 ZBADVERSION 后硬件错误”确定性测试的理由**：**接受**。开源 `FailPoint.cpp` 无强制盘提交返 `ZBADVERSION` 的故障点，不自造故障点符合项目规范，且代码逻辑简洁清晰，前后两段已分别由并发 `FREEZE` 和 `sessmoved`/`freeze_test` 覆盖。

### M2. `ATTACH PARTITION ALL` 过滤特殊目录 — **通过**
- `SharedMergeTreePartitionCommands.cpp:916-918` 已改用官方 `DetachedPartInfo::parseDetachedPartName(getSharedDisk(), name, format_version)` 并筛选 `info.valid_name && info.prefix.empty() && !info.has_try_suffix`，与官方 `MergeTreeData.cpp:10161-10169` 一致，并已由第 29 节测试覆盖。

### M3. `commitCommand()` 重发会话切换与锁安全释放 — **通过**
- `SharedMergeTreePartitionCommands.cpp:260` 重发（`attempt > 0`）改用 `storage.getZooKeeperAfterFence()`，解决真实断线后 `current_zookeeper` 仍指向已 `finalize` 旧会话导致无锁命令无法重发的问题。
- `SharedMergeTreePartitionCommands.cpp:240-246, 295-311` 在 `Unknown`、`MAX_RESENDS`、`!locksStillOurs` 退出路径统一调 `abandonLocks()`：先对全部锁持有者 `assumeUnlocked()`（阻断 `~EphemeralLockInZooKeeper` / `~EphemeralLocksInAllPartitions` 按路径盲删），再逐个调 `storage.releaseBlockNumberLock(lock.path, lock.czxid, lock.owner)` 按实例条件删并后台兜底。6 处 `commitCommand()` 调用点的 `mark_unlocked` 均覆盖了全部已持锁。

### M4. `ReduceBlockingPartsTask::reduceRange()` 删范围前读序 — **通过**
- `ReduceBlockingPartsTask.cpp:287-314` 已改为先读 `block_numbers/<p>` 确认无 `<= range.max_block` 提交中锁并记录 `block_numbers_stat.czxid`，再重读 `parts/<p>` 确认无被覆盖的活跃记录或意图，最后在同一 multi 核对 `block_numbers_stat.czxid` 与 `range_stat` 删范围（含小范围）。堵住了迟到写入在两读之间提交复活的竞态。

### M5. `dropPartition()` 与 `replacePartitionFrom()` 只读/初始化守卫 — **通过**
- `SharedMergeTreePartitionCommands.cpp:618` 在 `dropPartition()` 入口先调 `assertWritable(*this)` 再处理 `PARTITION ALL`；`SharedMergeTreePartitionCommands.cpp:1021-1022` 在 `replacePartitionFrom()` 校验 `source->getSharedPathOnDisk().empty()` 并报 `TABLE_IS_READ_ONLY`。

---

## 二、方面一：代码逻辑漏洞、边界、并发与异常

### 必须改
无。

### 建议（非阻塞，可留后续优化或顺手清理）
1. **盘层 `commit()` 重试先退避再重放**（`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:1335-1336`）：当前先调 `replayOperations()` 读最新 Keeper 状态，再 `sleepForMilliseconds(5..50)` 后发送 multi，睡眠窗口会让刚读到的版本号变旧。把 `sleepForMilliseconds(...)` 移到 `replayOperations()` 之前可进一步降低二次冲突概率。
2. **`createDirectoryRecursive()` 避免重复记录子 `createDirectory()`**（`MetadataStorageFromKeeper.cpp:913-924`）：首次执行时 `createDirectoryRecursive("a/b/c")` 记录了自身，随后循环内调用 `createDirectory` 时 `replaying` 仍为 `false`，又额外记录了逐层 `createDirectory`。虽因 `createDirectory` 幂等且顺序正确不影响正确性，但只记顶层 `createDirectoryRecursive`（或在循环外层抑制子调用记录）更干净。
3. **`reduceRange()` 重读发现迟到记录时可直接 `continue`**（`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:312-313`）：当前 `return progress;` 退出本轮，若由 `FORGET PARTITION` 同步触发则会提前退出并报 `CANNOT_FORGET_PARTITION`（保守安全，不误删）；改为 `continue;` 可在同次循环内立即把迟到记录收尾掉。
4. **`FORGET PARTITION` 并发 `tryMulti` 遇 `ZNONODE` 映射为 `CANNOT_FORGET_PARTITION`**（`SharedMergeTreePartitionCommands.cpp:870-881`）：报告误称 S4 本就如此——实际 `:848` 仅覆盖 `tryMulti` 之前的读取；若另一副本在 `:848` 到 `:870` 之间并发删掉分区，`:881` 仍抛原始 `KeeperException(ZNONODE)`。顺手在 `:881` 对 `ZNONODE` 抛 `CANNOT_FORGET_PARTITION` 即可与 RMT `StorageReplicatedMergeTree.cpp:8470-8471` 完全一致。
5. **已登记的后续待做项**：`reduceRange()` `exists(all_paths)` 分批与哈希表索引（原 S1，大分区压测前补）、`ATTACH PARTITION` 覆盖去重与完整分片装载校验（原 S8）、第 8 步写入冲突忽略删除范围覆盖的旧散列（原 S3）及空分区自动清理。

---

## 三、方面二：官方 Cloud / RMT 做法对齐核查

### 必须改
无。

### 核对结论
- **不改官方文件**：M1 的 `ZBADVERSION` 重放完全落在私有盘层 `MetadataStorageFromKeeperTransaction`，未改动官方 `DiskObjectStorageTransaction.cpp` / `Backup.cpp` / `MergeTreeData.cpp`；对外表现与官方本地盘 `MetadataStorageFromDiskTransaction::commit()` 的 `metadata_mutex` 串行效果对齐。
- **第 7 步整体官方对齐**：`InterpreterSystemQuery.cpp` 三处 `#if CLICKHOUSE_CLOUD` 挂接、`ActionLocks::ReduceBlockingParts`、`allow_reduce_blocking_parts_task`、`reduce_blocking_parts_sleep_ms`、`shared_merge_tree_sync_parts_on_partition_operations`、`allow_replace_partition_from_empty_source`、`SharedMergeTreePartitionOperationRetries`、`SharedMergeTreeHandleBlockingParts{,Microseconds}`、`smt_clone_partition_pause_before_commit`、`DetachedPartInfo::parseDetachedPartName`、`checkStructureAndGetMergeTreeData`、`EphemeralLocksInAllPartitions`、`FREEZE`/`UNFREEZE` 复用基类均已对齐官方；未强行编造无痕迹故障点（如 `smt_detach_part_replica_set_change_before_commit` 或自造盘层 `ZBADVERSION` 故障点）。
