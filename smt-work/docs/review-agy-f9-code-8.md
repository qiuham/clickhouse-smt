# F9 第 8 轮代码复审报告（收尾复审）

- 审查仓库：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `f9-r2`，`git diff 3fdf09e0a HEAD`，对应提交 `4375f7584`、`5b642f227`）
- 对照文档：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 第二十一节（L374–388）
- 审查结论：**放行**（无必须改项；第 7 轮必须改 1 与 `ATTACH` 截断窗口均已改对，第二十一节 4 条“不改、进总账”理由经源码核实全部属实）。

---

## 一、第 7 轮必须改 1（两处提前返回）核查 — **放行**

对应提交 `4375f7584`（[SharedMergeTreeMutations.h](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.h#L206)、[SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L127-L155), [L268-L295](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L268-L295), [L635-L685](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L635-L685)）：

1. **`has_clear_for_reads` 维护与 `getSnapshot` 入口（L268、L291–294、L635–636）**：
   - `rebuildLocked()` 每次重建前清零 `has_clear_for_reads`，仅对未 `KILL` 且分区实例匹配的条目检查 `entry.isAlterMutation() && !getClearCommands(entry, partition_id).empty()` 并置位。
   - `getSnapshot()` 入口快路径改为 `!params.need_data_mutations && !params.need_alter_mutations && params.min_part_metadata_version >= params.metadata_version && !has_clear_for_reads`。
   - **已核实**：存在待读 `CLEAR` 时不会误走空快照返回（覆盖 `apply_patch_parts = 0` 及无补丁 `MergeTask` 场景）；无 `CLEAR` 时保持原快路径零开销。即使仅有 `CLEAR INDEX/PROJECTION/STATISTICS` 使 `has_clear_for_reads = true`，循环内仍被 `needIncludeMutationToSnapshot` 滤掉，无副作用。
2. **`snapshot` 只在有内容时才建分区项（L658、L673、L680）**：
   - 删掉了循环外提前创建的 `auto & partition_snapshot = snapshot[partition_id]`，改为仅在满足全部条件并真正 `emplace` 时写入 `snapshot[partition_id]`。
   - 因此 `Snapshot::by_partition.find(partition_id) != by_partition.end()` 精确等价于“该分区在本快照里确实存在待检查条目”。
3. **`getOnFlyMutationCommandsForPart` 入口 `in_partition` 判断（L127–129、L153）**：
   - `const auto in_partition = by_partition.find(partition_id);`
   - `if (seen_all_data_mutations && seen_all_metadata_mutations && in_partition == by_partition.end()) return {};`
   - **已核实**：比表级布尔标志更精确（按分区剪枝且复用迭代器省一次查找）。
     - 当普通分片或补丁分片处于 `part_metadata_version == params.metadata_version && part_data_version < clear_block` 且本分区有 `CLEAR` 时，`in_partition != by_partition.end()`，不再提前返回，进入循环命中 L162 `if (clear)` 并按 `mutation_version > part_data_version` 正确应用 `CLEAR`。
     - 当本分区仅有普通数据变更（非 `CLEAR`）且当前是 `part->info.isPatch()` + 最新结构版本时，虽进入循环但 L169 `if (seen_all_data_mutations && seen_all_metadata_mutations) continue;` 会跳过普通数据变更，结果仍为空，行为准确。

---

## 二、`ATTACH` 旧结构分片历史条目消失报 `ABORTED` 核查 — **放行**

对应提交 `5b642f227`（[SharedMergeTreePartitionCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L804-L807)）：

- 在 `attachSharedPart` 扫描 `/mutations` 时（仅当 `attach_metadata_version < metadata_snapshot->getMetadataVersion()`），将 `entries[i].error == Coordination::Error::ZNONODE` 从原先的 `continue` 改为直接抛 `ErrorCodes::ABORTED`。
- **已核实安全性**：
  1. 彻底堵住 `getChildren` 与 `tryGet` 之间并发 `truncate()` 删掉必需 ALTER 条目却被静默跳过、导致旧分片缺历史转换被发布的窗口。
  2. 异常路径资源清理干净：此时磁盘事务 `transaction`（L765）尚未 `commit`（在 L822 `commitCommand` 内提交），析构时回滚、`detached/` 源目录完好不动；`target.lock` 未调用 `assumeUnlocked()`，析构自动释放块号临时锁；未发送任何 Keeper multi，不留孤儿记录或对象。
  3. 对 `attachRestoredParts`（`RESTORE`）无影响：`restorePartFromBackup` 跳过 `metadata_version.txt`，`attach_metadata_version == table_metadata_version`，不进入该分支。
  4. 若并发截断的是无关的旧数据变更节点，仅触发一次可重试的 `ABORTED`（fail-closed），不会丢数据或破坏状态。

---

## 三、第二十一节“不改、进总账” 4 条的 RMT 行为逐条核对

逐一核对 [2026-12-20-full-project-fix-plan.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md#L384-L388) 所列 4 条及“RMT 同类输入结果相同”的理由（均对照官方源码已核实）：

| # | 文档条目 | 官方 RMT / MergeTree 源码证据 | 理由是否属实 |
|---|---|---|---|
| **1** | CLEAR 执行完之前，旧跳数索引按旧值裁剪，`WHERE y = 0` 可能少行 | [AlterConversions.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/AlterConversions.cpp#L171-L189) `addUpdatedColumns` 不记录 `DROP_COLUMN`（含 `CLEAR`）；[MergeTreeDataSelectExecutor.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeDataSelectExecutor.cpp#L960), [L1188](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeDataSelectExecutor.cpp#L1188) `canUseIndex` 只查 `all_updated_columns` 不查 `dropped_columns`；[ReadFromMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Processors/QueryPlan/ReadFromMergeTree.cpp#L4798), [L5195](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Processors/QueryPlan/ReadFromMergeTree.cpp#L5195) 只看 `hasData/hasAlter/hasPatch`。RMT 与 SMT 共用上述全部路径 | **属实**（RMT 与 SMT 结果完全相同） |
| **2** | 旧结构分片跨“RENAME a TO b、DROP b、ADD b”再 ATTACH，读到旧值（分区块号节点存在时 RMT 相同；先 FORGET 时 RMT 恰好正确） | [AlterConversions.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/AlterConversions.cpp#L193-L217) 写入 `rename_map = {b -> a}`、`dropped_columns = {b}`；读 `b` 时 [MergeTreeBlockReadUtils.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeBlockReadUtils.cpp#L104-L117) 与 [IMergeTreeReader.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/IMergeTreeReader.cpp#L80), [L109](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/IMergeTreeReader.cpp#L109) 均先反映射为 `a` 再查 `isColumnDropped("a")` 得到 `false`，从而把旧 `a` 读成新 `b`。分区未 `FORGET` 且条目未截断时，RMT 走完全相同路径读到旧值；先 `FORGET` 后 RMT 因丢失该分区全部历史转换（连纯 `RENAME a TO b` 都会丢数据）碰巧读不到 `a` 而返回默认值 | **属实**（文档已如实注明先 `FORGET` 时的细微差异） |
| **3** | 跨表 ATTACH FROM / REPLACE / MOVE、备份恢复直接带走旧结构分片，目标表没有源表的转换历史 | [StorageReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageReplicatedMergeTree.cpp#L9418), [L9708](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageReplicatedMergeTree.cpp#L9708) 与 [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L11324-L11380) 仅比对两表当前 `metadata_snapshot`，不检查源分片 `metadata_version`，直接按目标表版本克隆、不携带源表变更历史；[MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L9116), [L9199](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L9199) 恢复备份同样跳过 `mutations/` 和 `metadata_version.txt`。且 RMT 写入（`ReplicatedMergeTreeSink`）也不校验全局 `/metadata` 版本，源表同样可能存在未变更旧分片（滞后写入、`ATTACH`、`mutations_sync = 0`） | **属实**（RMT 与 SMT 结果相同） |
| **4** | Wide 分片局部改写时，删除后重加的同名列会带着旧文件（共用 `MutateTask`） | [MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L1268-L1315) 在 `getColumnsForNewDataPart` 中仅依据本次 `ctx->commands` 的 `removed_columns` 判断是否删列，不查 `alter_conversions->isColumnDropped`；当 `v0` Wide 分片保留着旧 `z.bin` 且表已 `DROP z + ADD z` 时，局部 `UPDATE` 会直接硬链接旧 `z.bin` 并在 [MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L4400) 将新分片标为当前 `metadata_version`。RMT 与 SMT 共用 `MutateTask` | **属实**（RMT 与 SMT 结果完全相同） |

---

## 四、总结

- **必须改**：0 条。
- **建议**：无新增阻塞项（保留第 7 轮建议：后续如有空档可在 `fixfull_test.sh` 补一条“最新 `metadata_version` 分片/补丁在 `CLEAR` 完成前读取”的回归用例）。
- **结论**：**放行**。
