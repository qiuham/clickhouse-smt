# 第 2 步引擎骨架代码复审（agy，第 2 轮）

复审对象：`src/Storages/StorageSharedMergeTree.{h,cpp}`、`src/Storages/SharedMergeTree/{SharedMergeTreeSink,SharedMergeTreeRestartingThread,SharedMergeTreePartsUpdater}.{h,cpp}`、`src/Storages/MergeTree/registerStorageMergeTree.cpp`，对照实现报告第九节处理表。

---

## 一、第 1 轮 M1–M8 核查

| 编号 | 状态 | 核查说明 |
|---|---|---|
| M1 | **未完全解决** | `remove_new_dir_if_exists = false` 与桶关闭保锁保号已修对；但重放链残余使 `SharedMergeTreeSink.cpp:717-720` 分支必然失败，见 **N1** |
| M2 | **已解决** | `SharedMergeTreeSink.cpp:383-386, 437-440, 567-581, 650-652` 已核对 `ephemeralOwner` 并改用 `CheckStat + Remove` 单笔 multi |
| M3 | **已解决** | `StorageSharedMergeTree.cpp:542-543` 在 `restarting_thread.shutdown()` 前 reset 回调；`SharedMergeTreeRestartingThread.cpp:47-48` 入口检查 `need_stop` |
| M4 | **已解决** | `StorageSharedMergeTree.cpp:139-157, 195-207, 297-321` 与 `SharedMergeTreeRestartingThread.cpp:147` 在拿到 `path_on_disk` 前不碰共享盘，`has_metadata_in_zookeeper` 改为 `std::optional<bool>` |
| M5 | **已解决** | `SharedMergeTreeSink.cpp:698-705` 与 `StorageSharedMergeTree.cpp:405` 已守卫 `isUserError && !responses.empty()` |
| M6 | **已解决** | `SharedMergeTreeSink.cpp:361-375` 在 `smt_dedup_conflict_part_name_missing` 触发时直接按未知片名重复返回，不再二次 `tryGet` |
| M7 | **已解决** | `StorageSharedMergeTree.cpp:109-122` 已拒绝无 UUID 库（Ordinary），并校验单盘与盘/表 Keeper 一致 |
| M8 | **部分解决，引入新问题** | `has_metadata_in_zookeeper` 未知时连 Keeper 清理与 `dropped/lock` 整体框架已补上；但 `dropReplica` 新引入两处缺陷，见 **N2、N3** |

---

## 二、仍未解决与新引入的必须改

### N1（M1 残余）. `SharedMergeTreeSink.cpp:453-460, 710-721`：目录在提交期出现后的换号重试分支 100% 必然失败
- **问题链路**：
  1. 第 1 次尝试在 `L594` 成功把 `moveDirectory(tmp_insert -> all_0_0_0)` 排入 `DiskObjectStorageTransaction::operations_to_execute`。
  2. `L675` `tryCommitTransaction` 因盘请求失败（`failed_idx < first_additional_request_idx`），进 `L710-721`：`L715` `take_back_part()` 追加 `moveDirectory(all_0_0_0 -> tmp_insert)`，`L717` 查到 `disk->existsDirectory(all_0_0_0) == true`，于是 `L720 continue` 换新块号 `all_1_1_0` 重试。
  3. 第 2 次尝试在 `L675` 重放完整 `operations_to_execute`：先执行残留的 `moveDirectory(tmp_insert -> all_0_0_0)`，`MetadataStorageFromKeeperTransaction::moveDirectory`（`MetadataStorageFromKeeper.cpp:1038-1040`）`stage(all_0_0_0)` 读到刚刚已确认存在的目录，**必定抛 `DIRECTORY_ALREADY_EXISTS`**。该异常不是 `KeeperException`，直接跳出 `retryLoop` 到 `L814` → 判 `NotSent` → `undoTransaction()` 报错退出。
- **说明**：报告第九节称残余只在“换号后旧目标名在重放时才出现”时触发，忽略了 `L717-720` 本身就是“旧目标名已经存在”的场景，导致该分支永远无法成功重试。
- **改法**：不要把历次失败尝试的 `moveDirectory` 留在 `operations_to_execute` 里串行重放——要么在 `#if CLICKHOUSE_CLOUD` 下给 `DiskObjectStorageTransaction` 增加写完临时分片后的截断点复位，要么通过提交选项指定本次目标目录映射，使每次重试只重放一条 `tmp_insert -> <本次目标名>`。

### N2（新引入）. `StorageSharedMergeTree.cpp:437-482`：`dropReplica` 未删到本副本或 `creator_info` 不符时仍落入删整表逻辑，且 `L460` 未校验 `table_czxid`
- **问题链路**：
  1. 若旧表 T1 在无 Keeper 时 `ATTACH`（`has_metadata_in_zookeeper == nullopt`、`table_czxid == 0`）或原副本已不在/现 `replica_path` 属于同路径新建表 T2（`creator_info` UUID 不匹配），`L437-450` 条件为假、未删除任何副本，但代码直接落到 `L452` 查 `replicas` 子节点。
  2. 若 T2 恰好刚跑完 `L275` 建好表根与空的 `replicas`、尚未执行 `L292 createReplica`，T1 的 `dropReplica` 会见到空 `replicas`，执行 `L460` 抢下 `dropped/lock` 并把 **T2 刚建好的表和共享目录删掉**。
  3. 即使旧表曾记过 `table_czxid != 0`，`L460` 抢删表权的 multi 也没有校验 `CheckStat(zookeeper_path, -1, table_czxid)`，在“旧表已删、新表刚建好空 `replicas`”的窗口内同样可能误删新表。
- **改法**：
  1. `L437-450` 若读到 `replica_path` 存在但 `creator_info` 不属于本表 UUID，立即 `return false`。
  2. 仅当本次 `L437-450` 确实删掉了本表副本（若此前 `table_czxid == 0`，先读一次表根 `stat.czxid` 记下），或此前已知 `table_czxid != 0`（兼容上次删完副本后中断再重试 `drop()`），才允许进入 `L452`；否则 `return false`。
  3. `L460` 的 multi 增加 `makeCheckStatRequest(zookeeper_path, -1, table_czxid)`，只删本表实例。

### N3（新引入）. `StorageSharedMergeTree.cpp:437-448`：`dropReplica` 在 `children` 含 `is_active` 时构造出永假 multi
- **问题**：若 `L437` `tryGetChildren(replica_path, children)` 在 `is_active` 刚过期前读到它，则 `children` 包含 `"is_active"`。随后 `L442` 加入 `CheckNotExists(replica_path / "is_active")`，`L444-445` 又遍历 `children` 加入 `Remove(replica_path / "is_active")`。同一笔 multi 既要求 `is_active` 不存在又要删它，无论节点在不在都必失败（存在报 `ZNODEEXISTS`，已过期报 `ZNONODE`）。
- **改法**：`L444` 循环中跳过 `if (child == "is_active") continue;`（`L442` 已保证其不存在）。

---

## 三、四项取舍评价

1. **`dropped` 节点名推断（照 RMT）**：**接受**。虽然没有 SMT 专属痕迹证实节点名必为 `dropped`，但原子取得删表权、先清 `path_on_disk` 再清节点、中断可恢复的语义两家一致，复用 RMT 命名并标【推断】最简洁（修掉 N2、N3 后即可闭环）。
2. **`ATTACH` 结构不符保持只读**：**同意**。第 8 步 `ALTER` 未实现前，严格校验并在不符时保持只读可避免以旧列结构顶着 Keeper 新 `metadata_version` 写出坏分片，符合设计 5.7。
3. **S1 照 RMT 不改**：**接受**。`write()` 入口已早拒 `is_readonly`，S1 仅覆盖写入中途刚好丢会话的窄窗口，照 RMT 在重试预算内等待重启线程恢复是合理的。
4. **S2 在盘层未改**：**接受**。未开缓存时短路 `updateCache` 属第 1 步盘层职责，留在盘层处理边界清晰。
