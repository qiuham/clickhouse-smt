# 第 0–4 步偏离官方结构的修正清单（2026-12-16，三家对齐）

依据：docs/review-{openai,agy}-deviation-{1,2,3}.md。用户原则：官方代码尽量不改、只用挂接点，前提是结构和使用方式和官方一样。

## 第 5 步做完后立即改（第 6 步之前）

1. **第二段拉取并发**：`SharedMergeTreePartsUpdater` 只做第一段（虚拟分片）。第二段（拉取、切换）进官方 `scheduleDataProcessingJob()` + `BackgroundJobsAssignee` 的拉取任务，按 `shared_merge_tree_parts_load_batch_size`（默认 32）调度，不在单线程 for 循环里拉。事件按 `ProfileEvents.cpp:1401-1416` 记在对应位置。（agy M1，openai 同意）
2. **私有程序 stub 归位**：`src/Server/PrivatePrograms.cpp` 移到 `programs/` 下照官方子程序目录结构，经 `programs/CMakeLists.txt` 挂接（`#if CLICKHOUSE_CLOUD`）。（openai M1，agy 同意）
3. **`partIsAssignedToBackgroundOperation()`**：接入意图锁定和运行中的合并，不再恒 false。（agy M3，openai 同意）
4. **析构兜底**：`~StorageSharedMergeTree()` 照 RMT 幂等 `background_operations_assignee.finish()`；Keeper 访问经表的会话方法，不散落直调 `getContext()->getZooKeeper()`。（agy M3，openai 同意）
5. **`pendingTransactions()` 去掉 .cpp static**：移进 `MetadataStorageFromKeeper` 实例（每盘一份）；同时证明父路径从 `_transactions/<ServerUUID>/` 细化为 `_transactions/<ServerUUID>/<盘名编码>/`，每个实例只清自己命名空间。设计稿 4.3 同步改。（agy 条件同意；满足 openai “同一证明命名空间只有一个 owner” 的要求）
6. **等待不加上限**：保持。官方 `DiskObjectStorageTransaction.cpp:665-678` 普通 `commit()` 对任何异常无条件 `undo()`，加上限会丢已提交对象。三家同意。只确认代码注释写清这条理由。

## 按步骤补

7. `getTableSharedID()`：第 7 步（MOVE/REPLACE）前，用稳定的 `path_on_disk` 共享 UUID。
8. `system.replicas.future_parts` 和 `shared_merge_tree_use_too_many_parts_count_from_virtual_parts`：走基类入口，第 5 步后补。
9. 盘层 `KeeperBlobManager`、`MetadataStorageFromKeeper` 的硬编码 100 改用 `keeper_multiread_batch_size`（0 = 不分批），同时保留请求字节边界。

## 建议（不阻塞）

- `*Cloud.cpp` 影子文件（如 `DataPartStorageOnDiskFullCloud.cpp`）合回对应官方 `.cpp` 的 `#if CLICKHOUSE_CLOUD` 块，照 `DataPartStorageOnDiskPacked.cpp`。—— 这条涉及官方文件改动面，做之前先问用户。
- 系统表一表一对文件。
- 副本集合缓存（`SharedMergeTreeReplicaSetUpdates*`）留到合并方式 B / leader 步。
- `StorageSharedMergeTree` 别再塞新协议，后续抽协调对象。

## 不改

- `_transactions` 证明（办法 B，用户已定）。
- 每表一个合并选择任务（RMT `StorageReplicatedMergeTree.cpp:491` 同样每表一个）。
- 合并谓词直读候选分区。
