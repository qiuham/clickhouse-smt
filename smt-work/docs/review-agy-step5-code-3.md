# 第 5 步（删除链）第 3 轮代码复审报告

**结论：放行**（无新的必须改；第 2 轮 N1 与建议 S2 均已正确修复并通过测试；对 S1 不做的理由给出核实说明，仍作为非阻断建议）。

审查范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`），对照 [2026-12-16-step5-deletion-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-step5-deletion-report.md) 第八节及代码 `PartsKillerThread.{h,cpp}`、`SharedMergeTreePartsRemover.cpp`。

---

## 一、第 2 轮问题核对

1. **N1（线程池丢分片与虚报计数）— 已改对**
   - `PartsKillerThread.cpp:68-71` 改为 6 参 `ThreadPool` 构造，设 `max_free_threads = threads`、`queue_size = 0`（队列不限，每表批大小仍由 `parts_killer_max_condemned_parts_per_batch` 控住，线程并发受 `pool_size` 限制）。
   - `PartsKillerThread.cpp:254-260, 274, 287` 与 `SharedMergeTreePartsRemover.cpp:219-231`：`SharedMergeTreePartsKillerParts` / `SharedMergeTreeSnapshotPartsCleanerParts` 移至 `pool->trySchedule(std::move(job))` 成功后通过 `config.part_scheduled()` 计数，入池失败不虚报。
   - 新增测试第 12 节（`pool_size = 2`、12 个 condemned 同轮删完且两项计数均 +12）及第 7 节中段 `kill -9`（1211 → 1085 → 0）覆盖充分，未引入新问题。

2. **建议 S2（`listPostOrder` 区分不存在与 Keeper 错误）— 已改对**
   - `SharedMergeTreePartsRemover.cpp:93-96, 112-116`：`tryGetChildren` 与 `tryGet` 仅忽略 `ZNONODE`，其余错误均抛 `KeeperException`，由外层释放锁并结束该分片本轮处理。

---

## 二、对 S1“不做”理由的判断（非阻断，仍建议后续顺手优化）

- **结论：该理由不成立，但不影响正确性，不阻断放行。**
- **代码核实**：
  1. `MetadataStorageFromKeeperTransaction::stage()`（`MetadataStorageFromKeeper.cpp:686-695`）与 `stagedChildren()`（`L726-745`）**直接读 Keeper、完全不读盘元数据缓存**（`MetadataStorageFromKeeperCache.h:19` 亦注明 *"The transactions never read through the cache"*）；
  2. `MetadataStorageFromKeeperTransaction::commitImpl()`（`MetadataStorageFromKeeper.cpp:1201-1220`）在发送 multi 后会统一对所有已暂存节点调用 `storage.invalidateAfterCommit(touched)`，整目录删除提交时本就会把目录及全部子项从缓存失效。
  3. 第 1 轮 M5 存在缓存问题，是因为旧版分批代码调用了走缓存的 `metadata->listDirectory()` 和 `metadata->existsDirectory()`，并非 `transaction->removeRecursive()` 读缓存。
- **影响**：当前在 `try_whole()` 之前先跑 `listPostOrder()` 只是让每个正常小分片多做一轮 `tryGetChildren + tryGet` Keeper 读，无正确性隐患；把 `listPostOrder()` 下移到 `if (*code != Coordination::Error::ZBADARGUMENTS)` 之后即可省掉这部分多余读，留作后续优化项即可。

---

## 三、结论

- **必须改**：无。
- **建议**：同上（S1 后续顺手下移 `listPostOrder` 到 `ZBADARGUMENTS` 分支）。
- **结论**：**放行**。
