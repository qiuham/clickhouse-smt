# 第 7 步代码审查（四，`review-agy-step7-code-4.md`，2026-12-17）

## 结论：**不放行**（新增 1 处严重回归 bug，修完即放行）

### 必须改
- **`ReduceBlockingPartsTask::reduceRange()` 内层 `continue` 彻底破坏 M4 防迟到写入保护**（`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:304-315`）：
  第 313 行把原 `return progress;` 改成 `continue;`，但该语句位于内层 `for (const auto & child : children_after)` 循环里，只会跳过当前子节点并**落穿到第 317–329 行直接删除范围记录**，导致迟到写入或新意图在删除范围消失后复活。
  修复：设 `bool has_covered = false;`，命中时 `has_covered = true; break;`，出内层循环后再 `if (has_covered) continue;` 跳到外层 `iteration` 重读收尾。

### 其余 3 处增量核验（均通过）
1. `MetadataStorageFromKeeperTransaction::createDirectoryRecursive()`（`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:913-937`）：保存 `was_replaying`、循环内抑制 `recordOperation`、正常/异常均恢复，正确。
2. `MetadataStorageFromKeeperTransaction::commit()`（`MetadataStorageFromKeeper.cpp:1343-1344`）：先 `sleepForMilliseconds` 再 `replayOperations()`，正确。
3. `StorageSharedMergeTree::forgetPartition()`（`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:881-882`）：`tryMulti` 遇 `ZNONODE` 映射为 `CANNOT_FORGET_PARTITION`，与官方 RMT 对齐，正确。
