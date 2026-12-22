# 第 3 步虚拟分片更新代码复审（agy，第 3 轮）

复审对象：`VirtualParts.{h,cpp}`、`SharedMergeTreePartsUpdater.cpp`、`SharedMergeTreeSink.cpp`、`StorageSharedMergeTree.cpp` 及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step3-virtual-parts-report.md` 第七节。  
说明：只读审查，未改代码。

---

## 一、本轮改动核查

1. **N1（`VirtualParts::applyListing`、`markVerified`、`apply` 原子合锁，`VirtualParts.cpp:29-72`）**：**已改对**。`applyListing` 在同一把 `mutex` 锁下一次性收集缺席分区、清掉既未列出也不在缓存的旧 `incomplete`、将所有新列出分区和缺席分区标为 `incomplete` 并推进 `listing_round`；`markVerified`、`apply`、`removeConfirmedAbsent` 均在各自锁内同步清除 `incomplete`。彻底消除并发二段或本轮中途异常误撤新分区活分片的窗口。
2. **N2（`partition_czxid` 检查顺序 + `allocateBlockNumber` 重建缺失 `parts/<p>`，`SharedMergeTreeSink.cpp:620-627, 698-701`、`StorageSharedMergeTree.cpp:901-911`）**：**已改对**。发布 multi 中 `CheckStat(parts/<p>, czxid)` 已前移到 `Create` 之前，分区被删与重建均落入 `partition_check_idx` 走换号重写；准备阶段 `exists(parts/<p>)` 已前移到 `renameTo` 之前，缺失即放锁重取，且 `allocateBlockNumber` 在 `block_numbers/<p>` 存在但 `parts/<p>` 缺失时会重建 `parts/<p>`。
3. **自查修复（删子节点不改父 `pzxid`，缺席分区经 `exists` 核实后删除，`SharedMergeTreePartsUpdater.cpp:226-243`）**：**已改对**。`updateVirtualParts` 持 `update_mutex`，缺席分区在 `applyListing` 先标 `incomplete`，再按 `read_batch` 分批 `exists`：`ZNONODE` 确认后 `removeConfirmedAbsent`，`ZOK`（列出后重建）置 `complete = false` 交下轮重读，其余错误抛出。既解决 `pzxid` 不变导致删不掉旧分区的问题，也保证不误删新实例。
4. **小注（`SharedMergeTreePartsUpdater.cpp:277`）**：`FullyCached` 仅在 `changed.empty() && complete` 时计数，**已改对**。

---

## 二、结论

**未引入新问题，无新的必须改项，第 3 步虚拟分片更新可以放行。**
