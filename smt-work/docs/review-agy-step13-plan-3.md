# 第 13 步实施计划审查 — 第 3 轮复审

- **审查对象**：`/home/ham/work-clickhouse-smt/docs/2026-12-19-step13-final-report.md` 第一至四节（第 2 轮修订版）
- **结论**：**放行**

---

## 一、第 2 轮必须改项（M1–M3）与偏离总账核销

| 条目 | 核查结果 | 计划位置 |
|---|---|---|
| **M1** E.4 改挂官方 `ReadFromMergeTree` 副本路径，不动 `ReadFromMergeTreeAtWorker` | **已到位** | 第 22、52–57、111、113、116、127 行：`ReadFromMergeTreeAtWorker` 保持 `canCreateFrom = false` 并单列偏离 #9；`MergeTreeData` 新增最小 `#if CLICKHOUSE_CLOUD` 虚钩子，`ReadFromMergeTree.cpp:4998`（非 FINAL）与 `:2421`（FINAL）缺块时调用 `StorageSharedMergeTree` 走 `loadPart` + `FetchGuard`，找不到/已过期仍抛 `NO_SUCH_DATA_PART`；同步修 `:6577-6579` 补 `&& ReadFromMergeTreeAtWorker::canCreateFrom(*this)` |
| **M2** A 简化为纯盘层 `pending_copies` + 原子互斥 + `dropCopiedObjects` 先删 S3 再删记录 | **已到位** | 第 25–32、106–107、128、130 行：去掉表根 `metadata` czxid、目标分片发布检查与 `_transactions` 耦合；`commit()` 与 `tryCommit()` 均无条件带 `CheckStat(version, czxid) + Remove`；先 `removeObjectsIfExist` 成功后再 `tryRemove(record, version)`；诚实登记仅覆跨格式 `copyObjects` 孤儿 |
| **M3** F.2 `attachRestoredParts` 改走现有 `ATTACH` 模式，不强套 `SharedMergeTreeSink::commitPart` | **已到位** | 第 61、112、129、133 行：按 `SharedMergeTreePartitionCommands` 的 `ATTACH` 模式新建盘事务执行 `moveDirectory` + 发布 multi + 记忆 ID 核实，兼容逐文件与 `blobs.list` 及 `allow_non_empty_tables = 1`，规避 `tryCommitTransaction` 的 `LOGICAL_ERROR` |
| **第三节偏离总账**（原 8 条更新 + 补 4 条） | **已到位** | 第 102–120 行：1–8 条按两家裁定更新（含官方文件清单同步去 `ReadFromMergeTreeAtWorker`），新增 9–12 条完整覆盖无状态计算节点、轻量快照备份、Packed 分片、官方 `stateless` 全量分类清单与前序遗留汇总，并将第 12 条纳入本步验收 |

---

## 二、实现阶段两项非阻断提醒

1. **E.4 第 56 行残留措辞**：第 56 行仍留有“"`canCreateFrom` 不自行拒绝..."”一句（属前两轮文字残留）；实际代码保持 `ReadFromMergeTreeAtWorker::canCreateFrom() = false` 不动即可，官方副本路径的 `ReadFromMergeTree` 本身已支持 JOIN/`IN`/采样键/FINAL/计划式并行副本。
2. **A 测试描述对齐**：`step13-gc` 第 74 行“盘事务成功表层 Remove 回包丢”在本方案中对应“提交 multi（同时包含发布与 `Remove(copy_record)`）已在 Keeper 成功但回包丢失 → `copy_record` 已被原子删除 → 清理方不会把活对象入 `dead`”，实现测试时按此语义构造注入即可。

两方面（逻辑边界、官方做法接续）均无剩余阻断项，**放行进入代码实现**。
