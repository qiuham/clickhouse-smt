# F9 第 6 轮代码复审报告（`CLEAR COLUMN` 修复与全表 `alter_version` 同类排查）

- 审查仓库：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `f9-r2`，`HEAD = 27bfa79c6`）
- 审查范围：
  1. 最后一次提交 `27bfa79c6`（`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp`，`+11/-2`）及测试 `/home/ham/work-clickhouse-smt/test/fix-full/fixfull_test.sh` `cl9` 段（L478–487）。
  2. 全量 F9 差异 `git diff f9-base HEAD`（20 个文件，`+992/-577`）中所有受“按分区块号 → 按结构版本全表”改造影响的命令类型与调用点。
- 审查结论：**不放行**（发现 **3 处必须改**，均已核实会导致静默数据丢失/错误结果或逻辑异常，且全部属于同一根因族）。

---

## 一、必须改清单（仅列导致错误结果、丢数据或卡死的问题）

### 必须改 #1：`Snapshot::getOnFlyMutationCommandsForPart` 对 `command.clear` 只检查 `entry->block_numbers.contains(partition_id)`，仍有 4 条已核实的静默清零/丢数据路径

- **位置**：
  - [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L84-L152)（核心在 L101–105、L126–143）
  - [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L200-L203)（`rebuildLocked` 将 killed ALTER 留在 `alter_mutations_by_version`）
- **根因（已核实）**：
  `CLEAR COLUMN` 在 [AlterCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/AlterCommands.cpp#L746) 不改表结构，转换后的 `MutationCommand` 是 `DROP_COLUMN` 且 `command.clear == true`（[AlterCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/AlterCommands.cpp#L1680-L1685)），进入 [AlterConversions.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/AlterConversions.cpp#L214-L217) 后直接把列名加入 `dropped_columns`（不检查 `command.ast()->partition`），在读取（[IMergeTreeReader.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/IMergeTreeReader.cpp#L97-L110)）和合并（[MergeTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTask.cpp#L960)）时把列值替换为默认值 `0` 并在合并后永久写盘。
  `CLEAR COLUMN` 本质是**数据操作**而非结构操作，必须同时受 **单条命令的 `IN PARTITION`、分区实例、块号先后、`!is_killed`、`max_mutation_versions`** 约束。`27bfa79c6` 仅检查条目级的 `entry->block_numbers.contains(partition_id)`，导致以下 4 条路径仍会静默丢数据：

1. **路径 1A — 混合 ALTER 命令（`CLEAR COLUMN ... IN PARTITION 1, DROP COLUMN z` 等）跨分区误清数据**：
   - **触发序列**：
     1. 表 `t(p UInt32, k UInt32, y UInt32, z UInt32) PARTITION BY p ORDER BY k`，分区 1、2 均有 `v0` 分片（分区 2 有 `y = 21`）。
     2. 执行 `ALTER TABLE t CLEAR COLUMN y IN PARTITION 1, DROP COLUMN z SETTINGS alter_sync = 1, mutations_sync = 0`（或 `CLEAR COLUMN y IN PARTITION 1, MODIFY COLUMN z UInt64`、`CLEAR COLUMN y IN PARTITION 1, CLEAR COLUMN w IN PARTITION 2`）。
     3. [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L9699-L9717) `getPartitionIdsAffectedByCommands` 因 `DROP COLUMN z` 无分区限制返回空集（全部分区），于是 [SharedMergeTreeAlterMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp#L191-L198) 分配 `entry->block_numbers = {"1": B1, "2": B2}`。
     4. 后台 `MutateTask` 完成前（或对该变更执行 `KILL MUTATION` 后永久停在 `part_metadata_version = 0`），对分区 2 执行 `SELECT` 或 `OPTIMIZE TABLE t PARTITION 2 FINAL`：
        - L131 `entry->block_numbers.contains("2")` 为 **true**，整组 `entry->commands`（含 `CLEAR COLUMN y IN PARTITION ID '1'`）全部传入 `addSupportedCommands`；
        - 分区 2 的 `y` 读成 `0`，合并直接将 `y = 0` 永久写盘（对比后台 [MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L3789-L3794) `canSkipMutationCommandForPart` 会逐条检查 `alter->partition` 并跳过分区 2 的 `CLEAR`）。

2. **路径 1B — `CLEAR COLUMN` 之后写入/提交的旧结构分片、旧结构补丁、`ATTACH` 旧分片被历史 `CLEAR` 误清（漏判 `mutation_version > part_data_version`）**：
   - **触发序列（3 个入口）**：
     - **入口 i（落后副本写普通分片，F9 直接引入的高发场景）**：
       1. 分区 1 有 `v0` 分片 `1_0_0_0`。`s1` 执行 `ALTER TABLE t CLEAR COLUMN y IN PARTITION 1`（或全表 `CLEAR COLUMN y`），记 `alter_version = 1, block_numbers["1"] = 1`。
       2. 尚停在 `v0` 的副本 `s2` 执行 `INSERT INTO t VALUES (1, 2, 999)`：[SharedMergeTreeSink.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp#L728-L748) 只校验本副本 `replicas/s2/metadata_version == 0`，分配块号 `2 > 1`，发布 `1_2_2_0`（`part_metadata_version = 0, part_data_version = 2`）。
       3. [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L469) `checkDone` 见 `2 >= 1`，判定变更完成；而 `truncate`（L855）因 `min_part_metadata_version = 0 < 1` 一直保留该条目。
       4. `s1`（或追上 `v1` 后的 `s2`）读取或合并 `1_2_2_0`：`alter_version (1) > part_metadata_version (0)` 且 `entry->block_numbers.contains("1")` 为 true，未判 `mutation_version (1) > part_data_version (2)` → **后插入的 `y = 999` 读成 `0`，合并后永久丢失**。
     - **入口 ii（落后副本写轻量 `UPDATE` 补丁分片）**：
       1. 同上，`s1` 执行 `CLEAR COLUMN y IN PARTITION 1`（`block_numbers["1"] = 1`）。
       2. 仍停在 `v0` 的 `s2` 执行 `UPDATE t SET y = 42 WHERE k = 1`（[SharedMergeTreeSinkPatch.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L249) 只校验 `replicas/s2/metadata_version`），发布补丁 `patch-...-1_2_2_0`（`metadata_version = 0, data_version = 2 > 1`）。
       3. `s1` 读表时 [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L12362) 对补丁调用 `getOnFlyMutationCommandsForPart(patch.part)`，`partition_id = "1"`、`part_metadata_version = 0 < 1`、`entry->block_numbers.contains("1")` 为 true → `CLEAR COLUMN y` 进入补丁的 `AlterConversions`，`MergeTreePatchReader` 读补丁时把 `y = 42` 抹成 `0`。
     - **入口 iii（`ATTACH PART` 旧 `v0` 分片）**：
       1. 分区 1 原有 `v0` 分片 `1_1_1_0`（`y = 22`）被 `DETACH PART`（[SharedMergeTreePartitionCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L596) 写出 `metadata_version.txt = 0`）。
       2. 执行 `ALTER TABLE t CLEAR COLUMN y IN PARTITION 1`（`alter_version = 1, block_numbers["1"] = 2`）。
       3. 执行 `ALTER TABLE t ATTACH PART '1_1_1_0'`：分配新块号 `3 > 2`，以 `metadata_version = 0` 发布 `1_3_3_0`（L767–784）。
       4. 读/合并 `1_3_3_0`：因未判 `mutation_version (2) > part_data_version (3)`，**后 `ATTACH` 进来的 `y = 22` 被历史 `CLEAR` 抹成 `0` 并随合并写盘**（且因 `truncate` 卡住 `v0` 不会截断该条目，错误长期稳定存在）。

3. **路径 1C — `FORGET PARTITION` 后重建分区，旧实例的 `CLEAR COLUMN` 误清重建分区的新数据（漏判 `partition_instances`）**：
   - **触发序列**：
     1. 分区 1（`block_numbers/1` 的 `czxid = I1`）在 `v0` 有数据；执行 `ALTER TABLE t CLEAR COLUMN y IN PARTITION 1`（`alter_version = 1, block_numbers["1"] = 1, partition_instances["1"] = I1`）。
     2. 执行 `DROP PARTITION 1` + `FORGET PARTITION 1`（[SharedMergeTreePartitionCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L1177) 删除 `block_numbers/1`）。
     3. 落后 `v0` 副本向分区 1 插入 `(1, 1, 77)`，或 `ATTACH PART` 一个 `v0` 分片进分区 1：重建 `block_numbers/1`（新实例 `czxid = I2 != I1`，块号从 `0` 重来，发布 `1_0_0_0`，`metadata_version = 0, data_version = 0`）。
     4. 读/合并 `1_0_0_0`：`Snapshot` 未保存当前 `partition_instances`，L131 只检查 `entry->block_numbers.contains("1")`（为 true），且即便加上块号判断，旧实例的 `1 > 0` 仍为 true → **新实例 `I2` 的 `y = 77` 被已死实例 `I1` 的 `CLEAR` 抹成 `0` 并合并落盘**。

4. **路径 1D — 被 `KILL MUTATION` 取消的 `CLEAR COLUMN` 仍在读/合并时生效（漏判 `entry->is_killed`）**：
   - **触发序列**：
     1. 分区 1 有 `v0` 分片 `1_0_0_0`（`y = 11`）。
     2. 执行 `ALTER TABLE t CLEAR COLUMN y IN PARTITION 1 SETTINGS alter_sync = 1, mutations_sync = 0`（`alter_version = 1`）。
     3. 后台改写完成前执行 `KILL MUTATION WHERE ...`（`is_killed = true`），后台变更取消，`1_0_0_0` 停在 `metadata_version = 0`。
     4. `rebuildLocked()`（L202–203）将 killed ALTER 留在 `alter_mutations_by_version`，L131 不检查 `entry->is_killed` → **被取消的 `CLEAR COLUMN y` 仍把 `y = 11` 读成 `0`，合并永久写盘丢数据**。

---

### 必须改 #2：`getSnapshot` / `getOnFlyMutationCommandsForPart` 对 `alter_mutations_by_version` 忽略 `params.max_mutation_versions`，导致轻量 `UPDATE` 和较早的 `MutateTask` 看到晚于自己版本边界的 `CLEAR` / `MODIFY`

- **位置**：
  - [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L589-L605)（`getSnapshot` 的 `alter_mutations_by_version` 循环）
  - [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L99-L143)（`getOnFlyMutationCommandsForPart`）
- **根因（已核实）**：
  RMT 在 [ReplicatedMergeTreeQueue.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp#L2416-L2425) 遍历分区内所有变更（包括 `alter_version != -1`）时，统一执行 `if (mutation_version > max_mutation_version_to_include) continue;`。F9 将 ALTER 拆出到全表 `alter_mutations_by_version` 后，只在 `by_partition_for_reads` 循环（L610–614）检查了 `max_mutation_version_to_include`，在 `alter_mutations_by_version` 和 `getOnFlyMutationCommandsForPart` 中**完全遗漏了 `params.max_mutation_versions`**。
- **触发序列**：
  - **触发序列 2A（轻量 `UPDATE` 计算出错误结果并落盘）**：
    1. 分区 1 有 `v0` 分片 `1_0_0_0`，行 `(1, 1, y=11, z=5)`。
    2. 事务 A 执行轻量 `UPDATE t SET z = y + 100 WHERE k = 1`：[SharedMergeTreeLightweightUpdate.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp#L173-L192) 分配 `block_numbers["1"] = 1` 并设置 `setPartitionIdToMaxBlock(uuid, {"1": 1})`。
    3. 事务 A 同步视图前，事务 B 执行 `ALTER TABLE t CLEAR COLUMN y IN PARTITION 1`，分配 `block_numbers["1"] = 2 > 1`，表结构推进至 `v1`。
    4. 事务 A 同步视图与 `mutations.update`（L205–216），此时 `parts_updater` 已应用 `v1`，随后 `updateLightweightImpl` 以 `params.metadata_version = 1`、`params.max_mutation_versions = {"1": 1}` 读取 `1_0_0_0`。
    5. 因 `alter_mutations_by_version` 忽略 `max_mutation_versions = 1`，晚于事务 A 的 `CLEAR COLUMN y`（`mutation_version = 2 > 1`）被错误应用 → 补丁写出 **`z = 100`** 而非 **`111`**，且提交时 `holder.metadata_version == 1 == replicas/<r>/metadata_version` 校验通过，错误数据永久落盘。
  - **触发序列 2B（较早数据变更 `MutateTask` 越界应用晚于自己的 `CLEAR COLUMN` 并永久写盘）**：
    1. 分区 1 有 `v0` Compact 分片 `1_0_0_0`（`y = 42, z = 0`）。
    2. 提交数据变更 `M1`（`mutation_version = 1, alter_version = -1`）：`ALTER TABLE t UPDATE z = 1 WHERE k = 1`（未引用 `y`，尚未执行）。
    3. 提交 `M2`（`mutation_version = 2, alter_version = 1`）：`ALTER TABLE t CLEAR COLUMN y IN PARTITION 1`（`M1` 未引用 `y`，`checkDropOrRenameCommandDoesntAffectInProgressMutations` 放行；`applyStructure` 只等更早的 ALTER，不等数据变更 `M1`，副本立刻应用 `v1`）。
    4. `MutateTask` 执行 `M1`（[MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L4091-L4105)）：传入 `max_mutation_versions = {"1": 1}`、`metadata_version = 1`。
    5. 因 SMT 忽略 `max_mutation_versions`，`M2`（`mutation_version = 2 > 1`）的 `CLEAR COLUMN y` 进入 `M1` 的 `alter_conversions`；Compact 分片重写全列（[MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L860)）读取 `y` 时命中 `isColumnDropped("y")`，将 **`y = 0`** 写入 `1_0_0_0_1`；即使随后 `KILL MUTATION` 取消 `M2`，`y = 42` 已被永久抹成 `0`。

---

### 必须改 #3：`FORGET PARTITION` 重建分区后，旧实例的 `entry->block_numbers[partition_id]` 仍被赋给 `READ_COLUMN` 的 `mutation_version`，污染 `AlterConversions::version_of_alter_mutation`

- **位置**：[SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L101-L105)
- **根因（已核实）**：
  ```cpp
  Int64 mutation_version = 0;
  if (auto it = entry->block_numbers.find(partition_id); it != entry->block_numbers.end())
      mutation_version = it->second;
  ```
  未检查 `entry->partition_instances[partition_id]` 是否匹配当前分区实例 `czxid`。`FORGET PARTITION` 删除 `block_numbers/<p>` 后，重建同 ID 分区的块号从 `0` 重新递增，与已死实例的 `block_numbers[partition_id]` 完全不在同一版本号空间。
- **触发序列**：
  1. 表 `t(p UInt32, k UInt32, v String)` 处于 `v0`，分区 1（实例 `I1`）累积到块号 `100`。
  2. 执行 `ALTER TABLE t MODIFY COLUMN v UInt64`（`alter_version = 1, block_numbers["1"] = 100, partition_instances["1"] = I1`）。
  3. `DROP PARTITION 1` + `FORGET PARTITION 1`，再通过 `ATTACH PART` 或落后 `v0` 副本写入让 `v0` 分片 `1_0_0_0`（`v = '10'`）进入重建的分区 1（新实例 `I2 != I1`，块号从 `0` 开始）。
  4. 在 `v1` 下执行轻量 `UPDATE t SET v = 20 WHERE k = 1`（补丁 `data_version = 1`，`v` 类型已是 `UInt64`）或 `ALTER TABLE t UPDATE v = 20 WHERE k = 1`（`mutation_version = 1`、`apply_mutations_on_fly = 1`）。
  5. 读 `1_0_0_0` 时，L103 取出已死实例 `I1` 的 `mutation_version = 100`，[AlterConversions.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/AlterConversions.cpp#L221) 将 `version_of_alter_mutation = 100`：
     - 补丁 `data_version = 1` 在 [AlterConversions.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/AlterConversions.cpp#L263) 命中 `!patchHasHigherDataVersion(patch, 100)`，被错标为 `perform_alter_conversions = false`（按 `MODIFY` 之前的 `String` 类型补丁走 `BeforeConversions`，见 [MergeTreeReadersChain.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeReadersChain.cpp#L752-L756) 与 [MergeTreePatchReader.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/PatchParts/MergeTreePatchReader.cpp#L76-L102)），类型不匹配报错或结果错误；
     - on-fly 数据变更 `mutation_version = 1` 在 [AlterConversions.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/AlterConversions.cpp#L420) 同样因 `1 <= 100` 错标 `perform_alter_conversions = false`；
     - 后续补丁合并若跨过块号 `100`（`min_data_version <= 100 < max_data_version`），[PatchPartsUtils.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/PatchParts/PatchPartsUtils.cpp#L454-L459) 直接抛 `LOGICAL_ERROR: Found patch part ... that intersects mutation with version 100`。

---

### 必须改 #1 / #2 / #3 的统一最小改法

在 [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp) 的 `Snapshot` 和 `getSnapshot()` 中做如下收敛（约 30–40 行，不改 Keeper 协议）：

1. **`Snapshot` 携带当前分区实例表**：在 `getSnapshot()` 持 `mutex` 时把 `partition_instances` 拷贝一份传给 `Snapshot`（字段 `std::map<String, int64_t> partition_instances`）。
2. **准确判定 `same_instance` 与 `mutation_version`**：在 `getOnFlyMutationCommandsForPart` 中，查找 `entry->block_numbers.find(partition_id)` 时，同步核对 `entry->partition_instances` 与 `Snapshot::partition_instances`：
   - 仅当 `block_numbers` 含 `partition_id` **且**（`entry->partition_instances` 不含 `partition_id` 或其 `czxid == snapshot_instance`）时，`same_instance = true` 且 `mutation_version = it->second`；
   - 否则 `same_instance = false` 且 `mutation_version = 0`（对新分区或 `FORGET` 重建分区，不把已死实例块号泄漏给 `READ_COLUMN` 的 `version_of_alter_mutation`）。
3. **取本分区的 `max_mutation_version_to_include`**：
   ```cpp
   const Int64 max_mutation_version_to_include =
       MergeTreeData::IMutationsSnapshot::getMaxMutationVersionForPartition(params, partition_id);
   ```
4. **对 `alter_version != -1` 条目逐条按命令性质过滤**（替代当前整条/只判 `!command.clear` 的分支）：
   - `command.clear`（`CLEAR COLUMN`）：**仅当同时满足以下 5 条件**才加入待应用的命令列表：
     1. `!entry->is_killed`
     2. `same_instance`
     3. `mutation_version > part_data_version`
     4. `mutation_version <= max_mutation_version_to_include`
     5. 若 `auto alter = command.ast(); alter && alter->partition`：读取 `ASTPartition`（[SharedMergeTreeAlterMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp#L74-L91) `rewritePartitionScopesToIds` 已在入 Keeper 前把所有 `IN PARTITION <expr>` 规范化为 `PARTITION ID '<id>'`；读取 `partition_ast->id->as<ASTLiteral>()->value.safeGet<String>()`），要求等于 `partition_id`（若 `partition_ast->all` 为 true 则对所有 `same_instance` 分区生效；若未能解析为 `id` 且非 `all`，保守回退调用 `storage.getPartitionIDFromQuery` 或在入队时保证已改写）。
   - `command.type == MutationCommand::Type::READ_COLUMN`：若 `same_instance && mutation_version > max_mutation_version_to_include` 则跳过（对齐 RMT [ReplicatedMergeTreeQueue.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp#L2424)）；否则按 `alter_version > part_metadata_version` 纳入，使用上述 `same_instance ? mutation_version : 0`。
   - `RENAME_COLUMN` 及 `!command.clear` 的 `DROP_COLUMN`：纯结构映射，按 `alter_version > part_metadata_version` 全表生效（与实例、块号、`is_killed` 无关）。

---

## 二、问题 1 逐场景核对（与 RMT 对比）

| 场景 | 当前 `27bfa79c6` 行为（已核实） | 与 RMT 差异 | 结论 |
|---|---|---|---|
| 单命令 `CLEAR COLUMN y IN PARTITION 1`（现有分片） | 分区 1 清零，分区 2 保留原值（`01114` 通过） | 行为一致 | 放行（但前提是无落后写入/KILL） |
| 混合命令 `CLEAR COLUMN y IN PARTITION 1, DROP COLUMN z`（或两分区各 CLEAR 一列 / `CLEAR + MODIFY`） | `entry->block_numbers` 含分区 2；后台 `MutateTask` 跳过分区 2 的 `CLEAR`，但读/合并在变更完成前（或 KILL 后永久）把分区 2 的 `y` 清成 `0` 并写盘 | RMT 变更完成前也有 `addSupportedCommands` 不看 `alter->partition` 的遗留缺陷；但 RMT `KILL` 会删掉 `mutations_by_partition` 条目，SMT 保留 killed ALTER 会让分区 2 永久归零 | **必须改（#1A）** |
| `CLEAR INDEX` / `CLEAR PROJECTION` / `CLEAR STATISTICS` | 对应 `DROP_INDEX` / `DROP_PROJECTION` / `DROP_STATISTICS`（`clear=true`），均**不**被 `AlterConversions::isSupported*`（[AlterConversions.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/AlterConversions.cpp#L154-L169)）支持，不进 `getOnFlyMutationCommandsForPart`；仅走后台 `by_partition` + `MutateTask::canSkipMutationCommandForPart` | 与 RMT 一致 | 放行 |
| ALTER 之后新建的分区 | `!entry->block_numbers.contains(p)`，跳过 `command.clear`，保留 `RENAME`/非 clear `DROP`/`READ_COLUMN`（`mutation_version = 0`） | RMT 新分区不在 `mutations_by_partition`，若向新分区 `ATTACH`/落后写 `v0` 分片，RMT 会漏掉结构转换；SMT 保留结构转换且跳过 `CLEAR` 更正确 | 放行 |
| `FORGET PARTITION 1` 后重建分区 1 | `entry->block_numbers` 仍含 `"1"` 且未比对 `partition_instances`：重建分区里的 `v0` 分片被旧实例 `CLEAR` 清零，且旧实例块号污染 `READ_COLUMN` 的 `version_of_alter_mutation` | RMT 无 `partition_instances`，在条目未截断前也有同类问题；SMT 本身已在 `by_partition`/`checkDone` 维护了 `partition_instances`，`Snapshot` 漏了 | **必须改（#1C、#3）** |
| `ATTACH PART` 旧 `v0` 分片进来 | 进新分区正常；进曾 `CLEAR` 过的原分区（分配新块号 `data_version > mutation_version`）或 `FORGET` 重建分区时，因不判 `mutation_version > part_data_version` 和 `partition_instances`，后 `ATTACH` 的分片被历史 `CLEAR` 抹成 `0` 并合并落盘 | RMT 在条目未截断前同样误清、截断后值会“复活”；SMT 因 `truncate` 卡 `min_part_metadata_version = 0` 永不截断，错误长期稳定复现 | **必须改（#1B-iii、#1C）** |

---

## 三、问题 2：`git diff f9-base HEAD` 全调用点同类排查

对 `f9-base..HEAD`（20 个文件）中所有与变更、结构版本、范围/顺序有关的调用点逐一核查结果如下（全部基于源码已核实）：

| 子系统 / 调用点 | 文件与行号 | F9 是否改为全表/结构版本 | 是否存在越界或漏应用 | 结论 |
|---|---|---|---|---|
| **读路径快照**：`createStorageSnapshot` → `getSnapshot` → `getOnFlyMutationCommandsForPart` | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L84-L152), [L579-L632](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L579-L632) | **是**（拆分 `alter_mutations_by_version`） | **是**：`CLEAR COLUMN` 越界（混合命令、后写/补丁/ATTACH、`FORGET` 重建、被 KILL）；忽略 `max_mutation_versions`；旧实例块号污染 `READ_COLUMN` | **必须改（#1、#2、#3）** |
| **读路径辅助**：`Snapshot::getColumnsChangedOnFly` | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L157-L169) | **是**（遍历 `alter_mutations_by_version`） | 仅影响 `READ_COLUMN`/`UPDATE`/`DELETE`（不含 `DROP_COLUMN`/`CLEAR`）；仅用于 [optimizeDirectReadFromTextIndex.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Processors/QueryPlan/Optimizations/optimizeDirectReadFromTextIndex.cpp#L194) 保守跳过直读优化，无错误结果 | 放行 |
| **变更计数**：`getMutationCounters` / `mutations.getCounters` | [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L1549-L1560), [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L190-L197), [L222-L231](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L222-L231) | **是**（`finished_alters_for_counters` 保留已完成未 kill 的 ALTER） | 方向偏保守（不会漏计已完成 ALTER）；小瑕疵见下方建议 #1（被 KILL 的 `MODIFY` 未计入 `finished_alters_for_counters`，仅影响表级统计，查询级快照已拦住） | 放行（见建议 #1） |
| **合并执行**：`MergeTask` 调用 `getMutationsSnapshot` / `getAlterConversionsForPart` | [MergeTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTask.cpp#L663-L735), [L960](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTask.cpp#L960) | 经 `getSnapshot` 间接受影响 | **直接放大 #1**：读路径误判的 `CLEAR COLUMN` 在合并时把默认值 `0` 永久写盘且抬高 `metadata_version`；修好 #1 后即消除 | **随 #1 一起修** |
| **合并选择与谓词**：`SharedMergeTreeMergeSelectingTask` / `MergeCoordinator` / `getMergeState` | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L1149-L1176), [SharedMergeTreeMergeSelectingTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp#L129), [MergeCoordinator.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/MergeCoordinator.cpp#L459) | 否（仍用 `by_partition`，按当前分区实例与块号） | 无越界/漏应用；`SharedMergeTreeMergeMutateTask.cpp:217-235` 仍拒绝 `source.metadata_version > table_metadata_version` | 放行 |
| **后台变更执行**：`MutateTask`（`getMutationsSnapshot` + `canSkipMutationCommandForPart`） | [MutateTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L4091-L4108), [L3789-L3794](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MutateTask.cpp#L3789-L3794) | 经 `getSnapshot` 间接受影响 | **命中 #2**：`MutateTask` 传 `max_mutation_versions` 被 `alter_mutations_by_version` 忽略，较早数据变更会误用晚于自己的 `CLEAR` 并写盘；`getExpectedMutationVersion`/`getCommandsForPart`/`getUnfinishedCommands`/`getStatus` 本身仍走 `by_partition` + `partition_instances`，正常 | **必须改（#2）** |
| **补丁 / 轻量 `UPDATE`**：`updateLightweight`、`SharedMergeTreeSinkPatch`、`getAlterConversionsForPart(patch)` | [SharedMergeTreeLightweightUpdate.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp#L192-L225), [SharedMergeTreeSinkPatch.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp#L213-L284), [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L12362) | 写入端按本副本 `metadata_version`；读端经 `getSnapshot` | **命中 #1B-ii、#2A、#3**：落后 `v0` 补丁被早先 `CLEAR` 抹零；`updateLightweight` 设的 `max_mutation_versions` 被忽略导致错算补丁；`FORGET` 重建后 `version_of_alter_mutation` 污染补丁。`SinkPatch` 写入校验本身正常 | **必须改（#1、#2、#3）** |
| **`CHECK TABLE`** | [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L2721-L2760) | 否（直接 `checkDataPart` 核对分片自身 checksum/columns） | 不经过 `MutationsSnapshot`/`AlterConversions`，无影响 | 放行 |
| **备份与恢复 + `ATTACH PART`** | [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/StorageSharedMergeTree.cpp#L2891-L3109), [SharedMergeTreePartitionCommands.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp#L755-L835) | `RESTORE` 走 `attachSharedPart`（无 `metadata_version.txt`，记为当前表版本）；`ATTACH PART` 保留旧 `metadata_version.txt` | `RESTORE` 本身不触发历史 `CLEAR`（`MergeTreeData.cpp:9116,9199` 跳过 `mutations/` 和 `metadata_version.txt`，与 RMT 一致）；**`ATTACH PART` 旧 `v0` 分片命中 #1B-iii、#1C、#3** | **随 #1、#3 一起修** |
| **副本追赶 / 重启恢复**：`restoreMetadataVersionAfterRestart` / `applyStructure` / `RestartingThread` / `PartsUpdater` | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L872-L1135), [SharedMergeTreeRestartingThread.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp), [SharedMergeTreePartsUpdater.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp) | 只涉及表结构 `metadata`/`columns` 和 `alter_version` 推进 | 不执行数据级 `CLEAR` 或分区级变更，无越界/漏应用 | 放行 |
| **条目截断**：`SharedMergeTreeMutations::truncate` | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L774-L870) | **是**（按 `min_part_metadata_version` 与 `min_replica_metadata_version` 保留 ALTER 条目） | 方向保守，不会误删仍需要的历史 ALTER；副作用是让 #1B-i/#1B-iii 的误清 bug 无法通过截断自愈 | 放行 |
| **完成判定**：`SharedMergeTreeMutations::checkDone` | [SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L430-L475) | 否（严格按 `entry.block_numbers` + `entry.partition_instances` + `data_version < version` 判定） | 本身逻辑正确；允许 `CLEAR` 之后写入的 `v0` 分片（`data_version >= version`）不阻塞 `checkDone`，但前提是读端（#1B）也按 `mutation_version > part_data_version` 判断 | 放行 |

---

## 四、建议（不阻塞放行，但值得顺手处理）

1. **被 `KILL` 的 `MODIFY COLUMN` 与 `finished_alters_for_counters`**（[SharedMergeTreeMutations.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp#L223-L231)）：
   - `alter_mutations_by_version` 保留了 killed ALTER，但 `finished_alters_for_counters` 排除了 `entry.is_killed`。如果 `MODIFY COLUMN` 被 `KILL` 且仍有 `v0` 分片，表级 `getMutationCounters()`（`MergeTreeData.cpp:7522`）返回 `num_alter = 0`（查询级 `mutations_snapshot->hasAlterMutations()` 仍正确为 true，RMT 也如此）。若希望两边一致，可将 `finished_alters_for_counters` 也包含被 kill 的非 `CLEAR` ALTER。
2. **关于 `v0` 补丁与全表 `v1` 普通分片共存时的 `min_part_metadata_version`**（观察，上游既有行为）：
   - `MergeTreeData::createStorageSnapshot`（[MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/MergeTreeData.cpp#L13099)）只按常规 `query_parts` 计算 `params.min_part_metadata_version`（不含补丁分片）。当 `apply_patches_on_merge = 0` 且落后 `v0` 副本写入过补丁、所有常规分片随后都合并到 `v1` 时，`getSnapshot`（L593）的 `alter_version <= params.min_part_metadata_version` 会提前 `break`，导致该 `v0` 补丁拿不到 `v1` 的 `RENAME` 映射（RMT [ReplicatedMergeTreeQueue.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-official/src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp#L2432) 同此）。若在 `getSnapshot` 中把 `patches` 的最小 `metadata_version` 一并折入 `min_meta`，可顺带堵住该边角。
3. **补强 `cl9` 测试**（[fixfull_test.sh](file:///home/ham/work-clickhouse-smt/test/fix-full/fixfull_test.sh#L478-L487)）：
   - 现有 `cl9` 断言准确、不会误报，但未覆盖本轮发现的任何一条失败路径。修复后建议在 `cl9` 或邻近用例补上：
     1. 混合命令 `ALTER TABLE ... CLEAR COLUMN y IN PARTITION 1, DROP COLUMN z`（验证 `mutations_sync = 0` / 合并后分区 2 的 `y` 不变）；
     2. 停住 `s2` 追赶后在 `s1` 执行 `CLEAR COLUMN y IN PARTITION 1`，再由停在 `v0` 的 `s2` 插入普通分片和轻量 `UPDATE` 补丁，验证新写入的 `y` 不被误清；
     3. `DETACH PART`（`v0`）→ `CLEAR COLUMN y IN PARTITION 1` → `ATTACH PART`，验证 `ATTACH` 进来的 `y` 保持原值；
     4. `CLEAR COLUMN y IN PARTITION 1` → `DROP/FORGET PARTITION 1` → 落后 `v0` 或 `ATTACH` 重建分区 1，验证不被旧实例 `CLEAR` 清零、且 `MODIFY COLUMN` 后新实例补丁正常；
     5. `CLEAR COLUMN y IN PARTITION 1` + `KILL MUTATION` 后读与合并，验证原值保留。
