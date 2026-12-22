# 第 2 步引擎骨架代码复审（agy，第 4 轮）

复审对象：`src/Storages/StorageSharedMergeTree.{h,cpp}`、`src/Storages/SharedMergeTree/{SharedMergeTreeSink.{h,cpp},SharedMergeTreeRestartingThread.{h,cpp}}`（仅第 2 步范围，不含已进入第 3 步的 `PartsUpdater`）及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step2-engine-skeleton-report.md` 第十一节。  
说明：只读审查，未改代码。

---

## 一、第 3 轮意见逐条核查

| 来源 | 状态 | 核实位置与说明 |
|---|---|---|
| agy R3-M1、openai 1（原始输入保留 + `writePart()` 拷贝制片） | **已改对** | `SharedMergeTreeSink.cpp:168-173, 247, 305, 340`（`BlockWithPartition` 按值拷贝 `partition`、`std::make_shared<Block>` 拷贝块壳，借助 `COW<IColumn>` 隔离 writer 就地改动；已补 `PARTITION BY` 和 `SharedReplacingMergeTree` + `optimize_on_insert=1` 重写回归） |
| openai 2（已交收尾防普通回滚 + 装载失败/缺失触发更新） | **已改对** | `SharedMergeTreeSink.cpp:448-484, 904-916`（先撤本地 PreActive 再记录日志、撤失败即 `transaction.clear()`；装载返回 `false` 或抛错均 `parts_updater.trigger()`）；`StorageSharedMergeTree.cpp:944-978`（`switchSharedParts` 失败只清本批 `PreActive` 并清空事务） |
| openai 3（表对象级 `drop_lock_token`、异常统一回读、CREATE 退出核表、删完目录置空 `path_on_disk`） | **已改对** | `StorageSharedMergeTree.cpp:292-294, 531-624`（跨尝试复用 `drop_lock_token`，任意异常均回读认领；删目录后按 version 置空 `path_on_disk`，跨盘续清保守拒绝防漏删） |
| openai 4（`getStorageSnapshot` 拦截首次加载前读） | **已改对** | `StorageSharedMergeTree.cpp:726-734`（覆盖 `MergeTreeData::getStorageSnapshot`，在取分片快照前检查 `parts_loaded_once`） |
| openai 5（待释锁入队即唤醒、原地删、停表前补释；先接管锁再取路径） | **已改对** | `StorageSharedMergeTree.cpp:626-672, 701-715`；`SharedMergeTreeSink.cpp:600-603` |

---

## 二、结论

**无新的必须改项，未引入新问题，第 2 步引擎骨架代码可以放行。**

*(两处非阻塞备忘：`StorageSharedMergeTree.cpp:598-604` 若在删完共享目录后、置空 `path_on_disk` 前崩溃，后续同盘 `CREATE` 因 `own_table=false` 且目录已无会保守报 `TABLE_IS_READ_ONLY`，属安全取舍；`StorageSharedMergeTree.cpp:663-670` `retryPendingLockReleases` 持锁做 Keeper RPC，仅在存在待释失败锁时触发，影响可控。)*
