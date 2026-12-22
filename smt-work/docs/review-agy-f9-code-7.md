# F9 第 7 轮代码复审报告

- 审查仓库：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `f9-r2`，`git diff 27bfa79c6 HEAD`，对应提交 `669a6529f`、`3fdf09e0a`）
- 新增测试：`/home/ham/work-clickhouse-smt/test/fix-full/fixfull_test.sh` 的 `cm9`、`ck9`、`ca9`、`cv9` 段（L489–528）
- 审查结论：**不放行**（发现 **1 处必须改**，涉及两个入口提前返回，均已核实会在 `part_metadata_version == params.metadata_version && part_data_version < clear_block_number` 时漏掉 `CLEAR COLUMN`、返回错误数据）。

---

## 一、必须改清单

### 必须改 #1：`getOnFlyMutationCommandsForPart`（L127）和 `getSnapshot`（L631）两处提前返回会漏掉应应用的 `CLEAR COLUMN`

- **位置**：
  1. [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L125-L128)（`Snapshot::getOnFlyMutationCommandsForPart`）：
     ```cpp
     bool seen_all_data_mutations = (!hasDataMutations() && !hasAlterMutations()) || part->info.isPatch();
     bool seen_all_metadata_mutations = part_metadata_version >= params.metadata_version;
     if (seen_all_data_mutations && seen_all_metadata_mutations)
         return {};
     ```
  2. [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L631-L633)（`SharedMergeTreeMutations::getSnapshot`）：
     ```cpp
     if (!params.need_data_mutations && !params.need_alter_mutations && params.min_part_metadata_version >= params.metadata_version)
         return std::make_shared<Snapshot>(...);
     ```

- **根因（已核实）**：
  - `CLEAR COLUMN` 的类型是 `MutationCommand::Type::DROP_COLUMN`（`command.clear == true`），`incrementMutationsCounters`（[MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L13600-L13604)）**只递增 `num_metadata`**，不递增 `num_data` 和 `num_alter`。
  - 循环内部 L165 已经把 `break` 改成了 `continue` 来避免跳过 `if (clear)`，但两处入口提前返回未同步放行 `CLEAR`：
    - 在 **L127**：当快照里没有 `UPDATE`/`DELETE`/`READ_COLUMN`（或当前分片是补丁 `part->info.isPatch() == true`，**哪怕同时有其他 data/alter 变更也一样**）时，`seen_all_data_mutations` 为 `true`；一旦该分片的 `part_metadata_version >= params.metadata_version`（即 `seen_all_metadata_mutations == true`），**直接 `return {}`**，完全跳过 `by_partition` 中 `mutation_version > part_data_version` 的 `CLEAR`。
    - 在 **L631**：当 `params.need_data_mutations == false && params.need_alter_mutations == false`（例如 `apply_mutations_on_fly = 0, apply_patch_parts = 0`，或无补丁分片的 `MergeTask` [MergeTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTask.cpp#L663-L676)）且 `params.min_part_metadata_version >= params.metadata_version` 时，直接返回空快照，连 `by_partition_for_reads` 中的 `CLEAR` 都不会扫描。

- **触发序列（两条，均已核实，无并发竞态依赖也能构造）**：
  1. **普通分片 — 较早数据变更在 `v1` 下改写生成“结构版本最新、但数据版本低于 `CLEAR` 块号”的分片**：
     1. 表 `t(p UInt32, k UInt32, y UInt32, z UInt32) PARTITION BY p ORDER BY k` 处于 `v0`，插入 `(1, 1, 11, 5)` → 分片 `1_0_0_0`（`metadata_version = 0, data_version = 0`）。
     2. `SYSTEM STOP MERGES t`；提交数据变更 `M0`：`ALTER TABLE t UPDATE z = 99 WHERE k = 1 SETTINGS mutations_sync = 0`（`alter_version = -1, block_numbers["1"] = 1`）。
     3. 提交 `M1`：`ALTER TABLE t CLEAR COLUMN y IN PARTITION 1 SETTINGS alter_sync = 1, mutations_sync = 0`（`alter_version = 1, block_numbers["1"] = 2`）。因 `M0` 不引用 `y`，`checkDropOrRenameCommandDoesntAffectInProgressMutations` 放行；`applyStructure` 不等数据变更，副本推进至 `v1`。
     4. 执行 `M0`（`MutateTask` 传入 `max_mutation_versions = {"1": 1}`，正确排除 `M1`）：`M0` 命中行，改写 `z = 99`、保留 `y = 11`，并在 [MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L4400) 将结果分片 `1_0_0_0_1` 的 `metadata_version` 设为 **`1`**（不走 `cloneAndLoadDataPart`）。此时活跃分片 `1_0_0_0_1` 满足 **`part_metadata_version = 1 == params.metadata_version`** 且 **`part_data_version = 1 < 2`**，磁盘上 `y = 11`。
     5. 在 `M1` 完成前执行 `SELECT p, k, y FROM t`：
        - 默认 `apply_patch_parts = 1`（绕过 L631）：`getSnapshot` 将 `M1` 放入 `by_partition` 且仅递增 `num_metadata`，随后 `getOnFlyMutationCommandsForPart(1_0_0_0_1)` 命中 **L127** `seen_all_data_mutations (true) && seen_all_metadata_mutations (true)` → 返回 `{}` → **`SELECT y` 返回错误结果 `11` 而非 `0`**。
        - 若 `apply_patch_parts = 0`（或无补丁的 `MergeTask` 合并两片同为 `metadata_version = 1, data_version = 1` 的分片）：在 **L631** 就提前返回空快照，同样漏掉 `CLEAR`。
  2. **补丁分片 — 轻量 `UPDATE` 先拿到块号 `1`，随后在 `v1` 下计算并发布 `metadata_version = 1` 的补丁**：
     1. 表 `t(p UInt32, k UInt32, y UInt32)` 处于 `v0`，有分片 `1_0_0_0`（`y = 11`）。
     2. 事务 A 执行轻量 `UPDATE t SET y = 111 WHERE k = 1`：[SharedMergeTreeLightweightUpdate.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp#L173-L192) 分配 `block_numbers["1"] = 1`、设 `max_mutation_versions = {"1": 1}`。
     3. 在 L221 `updateLightweightImpl` 前，事务 B 提交 `ALTER TABLE t CLEAR COLUMN y IN PARTITION 1`（`alter_version = 1, block_numbers["1"] = 2`），本副本推进至 `v1`。
     4. 事务 A 在 `v1` 下运行 `updateLightweightImpl`（`max_mutation_versions = 1` 排除了 `CLEAR`），读到 `y = 11`，通过 [SharedMergeTreeSinkPatch.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L284) 发布补丁 `patch-...-1_1_1_0`（**`metadata_version = 1`**, **`data_version = 1 < 2`**, `y = 111`）。
     5. 在 `CLEAR` 完成前执行 `SELECT p, k, y FROM t`：基础分片 `1_0_0_0`（`v0`）被清成 `0`，但补丁 `patch-...-1_1_1_0` 因 `part->info.isPatch() == true` 且 `part_metadata_version (1) >= params.metadata_version (1)`，命中 **L127** 返回 `{}`（**即使表上同时有其他 data/alter 变更也会命中**）。随后 `MergeTreeReadersChain` 将未清零的补丁 `y = 111` 叠在基础分片 `y = 0` 上 → **`SELECT y` 返回错误结果 `111` 而非 `0`**；若此时 `apply_patches_on_merge = 1` 触发合并，也会把 `111` 合并写入新分片。

- **最小改法**：
  1. 在 `SharedMergeTreeMutations` 维护 `bool has_clear_for_reads = false`（在 `rebuildLocked()` 清零，并在 `entry.isAlterMutation() && !getClearCommands(entry, partition_id).empty()` 时置 `true`），将 [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L631) 改为：
     ```cpp
     if (!params.need_data_mutations && !params.need_alter_mutations
         && params.min_part_metadata_version >= params.metadata_version
         && !has_clear_for_reads)
         return std::make_shared<Snapshot>(...);
     ```
  2. 在 `Snapshot` 增加 `bool has_clear_mutations = false`（在 `getSnapshot()` 向 `partition_snapshot` 放入 `entry->isAlterMutation()` 的 `CLEAR` 条目时置 `true`），将 [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L127) 改为：
     ```cpp
     if (seen_all_data_mutations && seen_all_metadata_mutations && !has_clear_mutations)
         return {};
     ```
  - 说明：修完这两处后，即使 `part_metadata_version == params.metadata_version`，只要 `has_clear_mutations` 为真，普通分片和补丁分片都会进入循环并在 L158–163 按 `mutation_version > part_data_version` 精确决定是否应用 `CLEAR`；而无 `CLEAR` 时的快路径零开销保持不变。

---

## 二、其余改动的逐项核查结果（均放行）

| 审查项 | 文件与行号 | 核查结果（已核实） | 结论 |
|---|---|---|---|
| **第 6 轮必须改 #1（1A–1D）与 #2 的 `CLEAR` 部分** | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L79-L101), [L158-L163](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L158-L163), [L265-L273](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L265-L273), [L650-L674](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L650-L674) | `getClearCommands` 逐条校验 `partition->id`（已核实 [ParserPartition.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Parsers/ParserPartition.cpp#L25-L39) 与 `rewritePartitionScopesToIds` 均保证 `partition->id` 为 `ASTLiteral(String)`）；`rebuildLocked` 过滤分区实例和 `!is_killed`；`getSnapshot` 校验 `max_mutation_versions` 与 `entry->alter_version <= params.metadata_version`；循环内校验 `mutation_version > part_data_version`。修好必须改 #1 后 5 条约束全部闭环 | 除必须改 #1 外，其余**放行** |
| **补丁分片与 `min_part_data_version`** | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L650-L660), [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L13007-L13035) | 任何可作用于基础分片 `R` 的补丁 `P` 必满足 `min_part_data_version <= R.data_version < P.data_version`。因此只要 `P.data_version < clear_version`，必有 `clear_version > min_part_data_version`，L656 不会漏掉补丁所需的 `CLEAR`；但补丁命中了必须改 #1 的 L127 | 随必须改 #1 修复后**放行** |
| **计数器和 `needIncludeMutationToSnapshot`** | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L173-L185), [L228-L237](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L228-L237), [L642-L674](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L642-L674), [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L668-L683) | `CLEAR COLUMN`（`DROP_COLUMN`）的 `isSupportedMetadataMutation` 为 true，无视 `need_data/need_alter` 均纳入快照并仅递增 `num_metadata`；`CLEAR INDEX/PROJECTION/STATISTICS` 返回 false，不入快照、不计入计数器。`getColumnsChangedOnFly` 忽略 `DROP_COLUMN`，仅在混合 `CLEAR + MODIFY` 时偏保守。唯一问题是 `CLEAR` 不增 `num_data`/`num_alter` 导致命中必须改 #1 | 随必须改 #1 修复后**放行** |
| **第 6 轮必须改 #2 的 `READ_COLUMN` 不改** | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L635-L648) | **同意不改**：结构转换跟随快照的 `metadata_version`，不能按 `max_mutation_versions` 截掉，否则 `version_of_alter_mutation` 与 `all_updated_columns` 丢失。剥离 `CLEAR` 后，第 6 轮必须改 #2 的实际数据错算路径已全部消除 | **放行** |
| **第 6 轮必须改 #3（旧分区实例块号记 0）** | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L138-L146), [L681](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L681) | 只有 `block_numbers` 存在且 `entry->partition_instances[p] == partition_instances[p]` 时才取原块号，否则记 `0`；`alter_snapshot` 为空时不拷贝 `partition_instances`。新分区与 `FORGET` 重建分区不再被旧实例块号污染 `READ_COLUMN` | **放行** |
| **`cloneAndLoadDataPart` 保留内存 `metadata_version`** | [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L11544-L11546) | 核对全部 `keep_metadata_version = true` 调用方（[MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L4228)、[StorageReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageReplicatedMergeTree.cpp#L5659)）：对 RMT 是幂等同值赋值，对 SMT 补齐无 `metadata_version.txt` 文件时的内存结构版本，防止未命中行变更克隆丢掉历史 `RENAME` | **放行** |
| **截断 multi 增加 `alter_partition_version` 检查** | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L971-L973), [L1089-L1090](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L1089-L1090) | 扫描前读 `alter_partition_version`、删除 multi 里 `Check` 同版本；已核实 `attachSharedPart` / `replacePartitionFrom` / `movePartitionToTable` 均推进该节点，可有效阻止截断扫描期间并发 `ATTACH` 旧分片导致的误截断 | **放行** |
| **新增测试 `cm9` / `ck9` / `ca9` / `cv9`** | [fixfull_test.sh](file:///home/ham/work-clickhouse-smt/test/fix-full/fixfull_test.sh#L489-L528) | 断言准确、无误报，分别覆盖了混合 `CLEAR+DROP`（含补丁）、`KILL CLEAR`、`DETACH→CLEAR→ATTACH`、未命中行变更克隆保留 `metadata_version` | **放行**（建议补测必须改 #1） |

---

## 三、建议

1. **为必须改 #1 补一段回归测试**：在 `fixfull_test.sh` 中构造“停止合并 → 提交 `UPDATE z = 99`（`M0`）→ 提交 `CLEAR COLUMN y IN PARTITION 1`（`M1`，`alter_sync = 1, mutations_sync = 0`）→ 仅让 `M0` 跑完（分片变为 `metadata_version = 1, data_version = 1`）”或构造 `metadata_version = 1` 补丁在 `CLEAR` 完成前执行 `SELECT`（分别测 `apply_patch_parts = 1` 与 `0`），确认都读出 `y = 0`。
2. **顺手在 `entries` 排序加稳定次关键字**（非必须）：[SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L152-L155) 对同一混合 ALTER 条目会同时放入 `clear = false` 和 `clear = true` 两项（`znode_name` 相等），`std::ranges::sort` 不稳定；当前 `AlterConversions` 中 `rename_map` 与 `dropped_columns` 相互独立不会出错，但改成 `std::tie(left.entry->znode_name, left.clear) > std::tie(right.entry->znode_name, right.clear)` 更具确定性。
