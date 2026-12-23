# F9 第 4 版设计独立审查报告

> 审查对象：[2026-12-23-f9-v4-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-23-f9-v4-design.md)  
> 对照基线：`git show 5b642f227:<路径>`（未读 openai 同名报告，未改代码、未动 git）。

---

## 总结论：**不放行**（需先修 **6 项必须改**）

- **总体架构认可**：用表级持久节点 `{table}/alter_history`（`closed` / `removed`）+ 两阶段扫描替代每副本版本与进程内存下界，**核心隔离思想成立，且显著优于我上一轮“把 `metadata_version` 写进块号锁”的建议**（详见第 5 节对比）。
- **不放行原因**：对照 `5b642f227` 逐条构造并发交错反例，在**发布路径（补丁合并、`REPLACE/MOVE`、迟到分片块号）**、**截断与在线活跃副本边界**、**离线副本恢复窗口**以及**轻量更新补丁（RENAME / DROP+ADD / MODIFY）**上存在 **6 项可逐步复现的致命缺陷**，必须改完后再放行。

---

## 必须改清单总览

| 编号 | 对应问题 | 问题一句话 | 改法一句话 |
|---|---|---|---|
| **M1** | 问题 1 / 4 | 补丁互相合并用旧 schema 落盘，却把 `PartRecord.metadata_version` 错标成新表版本，直接击穿第 1 节不变量 | 补丁互相合并写源补丁最小 `metadata_version`（且禁跨结构版本合并同名补丁） |
| **M2** | 问题 1 | `REPLACE / MOVE PARTITION` 不检源分片版本，会把 F9 放行进源表的旧结构分片硬链进目标表并冒充目标最新版本 | 源分片存在 `metadata_version < src_metadata_version` 时拒绝跨表 `REPLACE/MOVE`（并 `Check(src/metadata)`） |
| **M3** | 问题 1 / 4 | ① `getSnapshot()` 按普通分片最小版本裁剪 `alter_snapshot`，漏掉旧补丁所需 ALTER；② 迟到分片 `block > M.block` 永不被 `M` 变更，二次 `MODIFY` 崩溃 | ① `getSnapshot` / `MergeTask` / `MutateTask` 计入补丁最小版本；② 明确迟到分片收敛与二次 `MODIFY` 保护 |
| **M4** | 问题 4 | 轻量更新补丁在 `DROP+同名 ADD`、`RENAME`、排序键 `MODIFY` 三类场景下均有静默数据损坏或崩溃反例 | **轻量更新补丁不走 F9 v4 放开**，发布保持 `Check(metadata, holder.metadata_version)` 拒绝旧结构 |
| **M5** | 问题 3 | 第 6 节条件 `removed > local_version` 漏掉 `removed == local_version` 仍持旧分片的致命窗，且 `tryStartup` 重试会丢标志 | 改为在 `mutations.update()` 前按 `removed > min_local_active_part_metadata_version` 置位（含补丁），仅在 `updateFromKeeper(true)` 成功后清除 |
| **M6** | 问题 2 | 第 4 节完全不看活跃副本，导致微落后活跃副本写入被即时误杀；且 `PartsUpdater` 在 `applyStructure` 失败后仍切入新分片 | 截断保留活跃副本下界（只跳过超 `cutoff` 的离线副本）；`applyStructure` 失败不切新分片；`ATTACH` 增查 `removed` |

---

## 1. 回答问题 1：第 1 节不变量还有没有反例（逐路径核查）

| 发布路径 | 结果版本会不会 `< closed` 或破坏不变量？ | 核查结论 |
|---|---|---|
| **普通写入**（`SharedMergeTreeSink`） | 不会破坏 `closed` 围栏（`CheckStat(alter_history)` 与 `memo` 语义闭合：超时重发若在 Step 3 前落地则 Step 4 必见，在 Step 3 后落地则 `ZBADVERSION` 失败）。 | 围栏成立，但**迟到分片 `block > M.block` 导致 `M` 永不变更该分片**（见 **M3b**）。 |
| **普通合并 / 数据变更 / 意图接管**（`SharedMergeTreeMergeMutateTask`） | `prepare()`（`L217-236`）强制 `source_v <= local_v`，普通合并结果为 `local_v >= max(source_v)`，无变化硬链变更（`MutateTask.cpp:4228`）结果为 `source_v`。`commit()` 核对所有源分片仍在 `parts/`，故若结果在 Step 3 后发布，Step 4 扫描时源分片必在 `parts/` 或 `outdated_parts/`（且 `OutdatedPartsBatch` 写 `min(source_v)`，缺失时置空阻断截断）。 | **无反例**（前提：`ReduceBlockingPartsTask` 与合并均保留 `OutdatedPartsBatch.min_metadata_version`，已核实）。 |
| **补丁互相合并**（`SharedMergeTreeMergeMutateTask.cpp:386`） | **致命反例（M1）**：实际落盘仍是旧 schema，记录却伪造为新表 `metadata_version`，直接导致 `M1` 被截断！ | **推翻，必须改（M1）** |
| **`REPLACE / MOVE PARTITION`**（`SharedMergeTreePartitionCommands.cpp:1410, 1520`） | 目标表有 `Check(dst/metadata, dst_v)` 保证 `dst_v >= closed`，但**源表无检查**，可把旧结构分片直接硬链成目标表最新版！ | **推翻，必须改（M2）** |
| **备份恢复（`attachRestoredParts`）**（`StorageSharedMergeTree.cpp:3087`） | 走 `attachSharedPart`，不受 `closed` 限制；恢复到新建空表安全（`removed = 0`），恢复到已有表（`allow_non_empty_tables = 1`）且备份含旧 `metadata_version.txt < removed` 时会绕过已删条目。 | 建议连同 §7 `ATTACH` 一起检查 `attach_metadata_version < alter_history.removed`。 |

### 反例 M1（补丁互相合并击穿第 1 节不变量）
代码依据：`MergeTreeDataMergerMutator.cpp:453-457`、`SharedMergeTreeMergeMutateTask.cpp:386`。
1. **T0**：表 `t(id, a Int32)` 在 `v0`。两次轻量更新产生补丁 `P1(v0)`、`P2(v0)`（磁盘列均为 `a Int32`）。
2. **T1**：`ALTER TABLE t RENAME COLUMN a TO b`（或 `MODIFY COLUMN a String`）推进表到 `v1`，生成 `M1 (alter_version = 1)`。
3. **T2**：副本 R（本地结构已到 `v1`）选中补丁互相合并 `P1 + P2 -> P12`：
   - `MergeTreeDataMergerMutator.cpp:456` 把合并用的 `metadata_snapshot` 替换成 `future_part->parts.front()->getMetadataSnapshot()`（即 `P1` 的合成补丁元数据，**磁盘落盘的 `P12` 仍是旧列 `a Int32`**，不执行 `RENAME`/`MODIFY`）。
   - 但 `SharedMergeTreeMergeMutateTask.cpp:386` 执行 `record.metadata_version = metadata_snapshot->getMetadataVersion()`（取表快照版本 **`1`**），把 `P12` 标成 **`metadata_version = 1`**！
4. **T3**：`P1`、`P2` 进入 `outdated_parts` 并在各活跃副本确认不用后删除。
5. **T4**：① 立刻影响：`SELECT b` 读 `P12` 时看到 `part_metadata_version(1) >= table(1)`，跳过 `M1`，更新静默丢失；② 截断影响：第 4 节两轮扫描看到 `parts` 中仅剩 `P12(v=1)`、`outdated_parts` 空，于是**直接删除 `M1`**，物理 `v0` 的 `P12` 永久失去转换历史。
- **改法**：补丁互相合并的 `record.metadata_version` 改为取所有源补丁 `PartRecord.metadata_version` 的**最小值**（且与 M4 联动：禁止合并 `metadata_version` 之间隔着 `DROP/RENAME/MODIFY` 的补丁）。

### 反例 M2（`REPLACE / MOVE PARTITION` 跨表搬运 F9 迟到分片导致静默丢数据）
代码依据：`SharedMergeTreePartitionCommands.cpp:1408-1416, 1518-1524`。
1. **T0**：`src` 表在 `v0`（`id, a Int32`）；`dst` 表新建为 `(id, b Int32)`（`dst.metadata_version = 0`）。
2. **T1**：`src` 执行 `ALTER RENAME COLUMN a TO b`（`v1, M1, block = 1`）并完成。同时一笔在 `v0` 写盘的写入按 F9 v4 放行，分配 `block = 2 > 1`，在 `src` 发布 `p_2_2_0`（`metadata_version = 0`，磁盘文件为 `a.bin`）。因 `2 > 1`，`M1` 永不再变更 `p_2_2_0`。
3. **T2**：此时 `src` 与 `dst` 当前表结构完全一致（都是 `id, b Int32`）。用户执行 `ALTER TABLE dst REPLACE PARTITION 'p' FROM src`（或 `MOVE`）：
   - `checkStructureAndGetMergeTreeData` 通过；`assertStructureVersion` 只查 `dst` 通过。
   - `hardlinkPart` 把磁盘里是 `a.bin` 的 `p_2_2_0` 原样硬链进 `dst`，并把 `dst` 里的 `PartRecord.metadata_version` 标成 **`dst` 的 `0`**（`L1414`）。
   - **`dst` 的 `mutations/` 中根本不存在 `M1 (RENAME a -> b)`**！
4. **T3**：`SELECT b FROM dst` 读 `p_2_2_0` 找不到 `b.bin`，静默输出全 0/默认值（若是 `MODIFY TYPE` 则类型不匹配崩溃）。
- **改法**：`replacePartitionFromById` 与 `movePartitionToTable` 必须检查每个 `source_part` 的 `PartRecord.metadata_version == source_metadata_snapshot->getMetadataVersion()`（否则报 `ABORTED` 或拒绝，并在 multi 中加 `Check(source/metadata, src_version)`）。

### 反例 M3b（迟到分片 `block > M1.block` 永不被 `M1` 变更 + 二次 `MODIFY` 报错）
代码依据：`SharedMergeTreeMutations.cpp:494, 605`、`AlterConversions.cpp:128-137`。
1. **T0**：表 `v0 (id, a Int32)`。写入在 `writePart`（`v0`）后、`allocateBlockNumber` 前暂停（即 v4 第 9 节测试 1）。
2. **T1**：`ALTER MODIFY COLUMN a String`（`v1, M1, block = 1`）完成，旧分片均升级为 `v1`，`M1.is_done = 1`。
3. **T2**：暂停的写入恢复，拿 `block = 2 > 1`，通过 `alter_history.closed(0) <= 0` 发布 `p_2_2_0 (v0, data_version = 2)`。
4. **T3**：`checkDone` 与 `getCommandsForPart` 均按 `data_version < 1` 筛选，**`M1` 永不会变更 `p_2_2_0`**。后果：① 若分区无后续合并，`p_2_2_0` 永久钉死 `M1` 无法截断；② 若随后执行第二次 `ALTER MODIFY COLUMN a Nullable(String)`（`v2, M2, block = 3`）且并发有 data mutation 或 patch，`p_2_2_0` 同时落后两次 `MODIFY`，直接命中 `AlterConversions.cpp:130-136` 抛 `NOT_IMPLEMENTED: more than one ALTER MODIFY` 导致查询/变更失败。
- **改法**：在 `selectMutations` 或 `getNextMutationVersion` 中，对 `part.metadata_version < entry.alter_version` 的分片允许触发升级变更（或合并时自动带上最新结构），并把“连续两次 `MODIFY` 夹着迟到写入”加进测试。

---

## 2. 回答问题 2：第 4 节两次扫描的顺序够不够

### 核心防漏顺序：够，但有 3 个前提必须写死
先核实为什么核心两阶段顺序本身成立：
- Step 3 原子推高 `closed = max(closed, V)` 后，任意 `v < V` 的写入提交若排在 Step 3 **之前**，其分片必在 Step 3 返回前已落入 `parts/`；若排在 Step 3 **之后**，其 `CheckStat(alter_history)` 必因版本变化失败。
- Step 4 在 Step 3 返回后开始，依次读 `alter_partition_version` → 扫 `parts/`（含意图）→ 扫 `outdated_parts/`：
  - 若旧分片在 Step 4 扫 `parts/` 前被普通合并移走，它已进入 `outdated_parts/`，后续扫 `outdated_parts/` 会看到（除非 `OutdatedPartsQuorumThread` 已确认所有活跃副本都不用它而删掉批次）；
  - 若在扫 `parts/` 途中移走，`tryGet` 得 `ZNONODE` 置 `parts_changing = true` 放弃删 ALTER；
  - 若在 Step 4 读 `alter_partition_version` 后有 `ATTACH` 进来，`ATTACH` 会 `Set(alter_partition_version)`，使 Step 5 的 `Check(alter_partition_version)` 失败。

### 但第 4 节仍有 **1 个架构级漏洞（M6）** 和 **3 处必须补齐的硬边界**
1. **反例 M6（完全不看活跃副本 -> 在线微落后副本被即时误杀）**：
   - **T0**：活跃副本 R1、R2 均在线，表已累计 `>= finished_mutations_to_keep` 个已完成普通 mutation（或该参数设得较小）。
   - **T1**：R2 执行 `ALTER v2`（空表或单小分片瞬间完成）。R1 只是慢 50ms 还没来得及跑 `applyStructure()`，本地仍在 `v1`，正正常接收写入。
   - **T2**：按第 4.1 节“不再读各副本的版本”，leader R2 看到 `min_part_metadata_version >= 2`，立刻执行 Step 3（`closed = 2`）→ Step 4 → Step 5（删除 `M2`，`removed = 2`）。
   - **T3**：从未离线、只慢 50ms 的活跃副本 R1 上的正常写入立刻全报 `ABORTED`（直接反噬第 1 节“并发不报错”目标）；更糟的是，若 R1 的 `parts_updater` 在 `applyStructure()` 失败后仍执行了 `updateVirtualParts()`（`SharedMergeTreePartsUpdater.cpp:187-201`），R1 会带着本地 `v1` 结构加载 `v2` 分片，且因 R1 从未离线不会走第 6 节恢复流程，直接读错！
   - **改法**：第 4 节第 1 步与第 4 步**保留对所有活跃（及未超 `cutoff`）副本的 `replicas/<r>/metadata_version` 下界检查，只排除不活跃超过 `cutoff` 的离线副本**；同时修改 `SharedMergeTreePartsUpdater.cpp:187-201`，`applyStructure()` 未成功时不得继续加载更高版本的新分片。
2. **Step 5 写 `alter_history` 必须绑定 Step 3 后的版本**：Step 5 multi 必须带 `Set(alter_history, {closed, max(removed, deleted_max)}, step3_version)`，防止两 leader 交错把 `removed` 覆盖倒退；若 Step 5 一个 ALTER 也没删（只删了普通 data mutation），不推进 `removed`。
3. **Step 4 必须保留 `parts_changing` 与 `intention_of_mutation` 守卫**（沿用 `M:1006-1058`）。
4. **第 7 节 `ATTACH` 与 `RESTORE` 的补充**：`ATTACH` 不受 `closed` 限制是合理的（`closed` 尚未删除条目），但**应检查 `attach_metadata_version < alter_history.removed`**——若小于 `removed`，说明至少一条必需的 ALTER 条目已物理删除，直接报错远好于静默读错。

---

## 3. 回答问题 3：第 6 节的标志够不够，有没有更简单的

### 结论：**不够！存在 2 个逐步反例（M5）**

#### 反例 M5-1（`removed == local_version` 漏判，静默读错）
代码依据：`SharedMergeTreeRestartingThread.cpp:262-280`。
1. **T0**：表在 `v0 (id, a Int32)`，R1 内存里持有 `P0(v0)`。
2. **T1**：R2 执行 `ALTER RENAME a TO b`（`v1, M1`）。
3. **T2**：R1 在线时先执行了 `mutations.update()`（内存里有 `M1`）和 `applyStructure()`（**R1 本地结构变成 `v1`**），但在换掉 `P0(v0)` 前断线！此时 R1 内存状态：`local_version = 1`，`Active` 含 `P0(v0)`，`by_znode` 含 `M1`。
4. **T3**：R1 离线超过 `cutoff`；R2 将 `P0` 变更为 `P0_1(v1)`，清掉 `outdated_parts`，并截断 `M1` -> `alter_history = {closed: 1, removed: 1}`。
5. **T4**：R1 重连激活：
   - 第 6 节判断 `removed (1) > local_version (1)` 为 **false**，**不打“正在恢复”标志**！
   - `SharedMergeTreeRestartingThread.cpp:262` 执行 `mutations.update()`，把 R1 内存里的 **`M1` 直接清空**！
   - 在 `L280` `parts_updater.updateFromKeeper(true)` 卸载 `P0(v0)` 之前，新查询 `SELECT b FROM t` 拿到 `P0(v0)` + `v1` 表结构 + 空 `by_znode` -> **静默返回全 0/默认值或崩溃**！

#### 反例 M5-2（`tryStartup()` 失败重试丢失标志）
1. R1 从 `v0` 重连，发现 `removed (1) > local_version (0)` 打上恢复标志。
2. R1 完成 `mutations.update()`（清空 `M1`）与 `applyStructure()`（`local_version` 已推进到 `1`），随后在 `activateReplica()` 或 `updateFromKeeper(true)` 遇到临时 Keeper 错抛异常。
3. 若恢复标志随异常清理，或下一次 `tryStartup()` 重新按 `removed > local_version` 计算，则下一次激活不再打标志，此时 R1 内存里既无 `M1` 又仍挂着 `P0(v0)`，新查询直接读错！

### 更简单、无漏洞的改法
- **判据改对**：不要比 `local_version`，直接比本地内存所有 `Active` 分片（**普通分片 + 补丁分片**）的最小版本：`need_recovery = (alter_history.removed > min_local_active_part_metadata_version) || (alter_history.removed > local_version)`。
- **时机改对**：在 `tryStartup()` 调用 `mutations.update()` **之前**读 `alter_history` 并置 `recovering_from_truncation = true`；**绝不在 `tryStartup` 失败分支清零**，只允许在 `parts_updater.updateFromKeeper(/*force=*/ true)` 完整成功后清零（已核实 `updateFromKeeper(true)` 会同步跑完 `catchUpLocally(true)` 移出旧分片）。
- **更简单的替代选项**：重连读到 `removed > min_local_active_part_metadata_version` 时，在 `mutations.update()` 之前直接把本地所有 `part.metadata_version < removed` 的旧分片迁出 `Active` 集合（再设恢复标志或直接让新查询在 `updateFromKeeper` 前不可见旧分片），从根上杜绝旧分片与空 `by_znode` 共存。

---

## 4. 回答问题 4：补丁走这条路有没有反例（RENAME、DROP 后同名 ADD、改类型）

### 结论：**三种场景全有反例，轻量更新补丁不能走 F9 v4 放开！**

1. **RENAME 反例（M3a + M1）**：
   - **M3a**（代码 `MergeTreeData.cpp:13094` + `SharedMergeTreeMutations.cpp:644`）：`getPartsSnapshotInfo(*query_parts)` 只扫描**普通分片**，不含补丁分片。当普通分片都已通过 `M1 (RENAME a TO b, v1, block=1)` 变成 `v1`，而落后副本 R1（`v0`）发起轻量更新拿到 `block = 2 > 1` 并按 F9 v4 发布 `P_patch(v0, 列 a)` 时：
     - `SELECT b` 传入 `params.min_part_metadata_version = 1`；
     - `SharedMergeTreeMutations::getSnapshot()` 在 `L644`（`if (alter_version <= params.min_part_metadata_version) break;`）处直接跳过 `M1`！
     - `MergeTreeData::getAlterConversionsForPart`（`L12365`）给 `P_patch` 拿到的 `patch_commands` 为空，`RENAME a -> b` 完全不生效，更新结果静默丢失！
   - 同理 `MergeTask.cpp:662` 和 `MutateTask.cpp:4096` 计算 `min_part_metadata_version` 也漏了 `patch_parts`。
   - **M1**：两块 `v0` 补丁在 `v1` 副本上互合后错标成 `v1`，同样跳过 `RENAME`。

2. **DROP 后同名 ADD 反例（M4 反例 4-1）**：
   - **T0**：表 `v0 (id, c Int32)`，行 `(1, 10)`。
   - **T1**：副本 R1（`v0`）执行 `UPDATE t SET c = 999 WHERE id = 1`（产出 `P_old(v0, 列 c=999)`），在拿块号前暂停（或落后拿到 `block = 3`）。
   - **T2**：R2 执行 `ALTER DROP COLUMN c`（`v1, M1, block = 1`），再执行 `ALTER ADD COLUMN c Int32 DEFAULT 0`（`v2`，纯结构无 mutation 条目），再执行新 `UPDATE t SET c = 50 WHERE id = 1`（`P_new(v2, data_version = 2, c = 50)`）。
   - **T3**：R1 按 F9 v4 发布 `P_old(v0, data_version = 3, c = 999)`。
   - **T4（双重损坏）**：
     - **读路径损坏**：`AlterConversions::addPatchPart`（`AlterConversions.cpp:246-259`）遍历补丁列时**完全不检查 `patch_conversions->isColumnDropped("c")`**！它把 `"c"` 计入 `columns_updated_in_patches`；读取时 `P_old` 因 `data_version(3) > P_new(2)` 压过 `P_new`，且 `MergeTreeReaderWide` 对 dropped 列填默认 `0`，把新列 `c = 50` 静默覆盖成 `0`！
     - **补丁互合损坏**：`P_old` 与 `P_new` 更新的都是 `c Int32`，落入**同一个补丁分区 `patch-<hash(c:Int32)>-p`**。补丁互相合并直接把 `P_old`（`data_version = 3, c = 999`）压过 `P_new`（`data_version = 2, c = 50`），合并后按 M1 标成 `v2`，**已被 DROP 的旧列值 `999` 永久复活成新列 `c` 的值**！

3. **改类型（MODIFY COLUMN）反例（M4 反例 4-2 & 4-3）**：
   - **排序键改类型直接崩溃**：`ALTER MODIFY COLUMN key_col Int64`（表原 `Int32`）。V2 补丁落盘存有旧类型 `Int32` 的排序键列；`RangesInPatchParts.cpp:203-213` 只剥离 `LowCardinality` 不做类型转换，直接 `patch_sorting_key_columns[i]->compareAt(..., *main_sorting_key_columns[i])`（`ColumnInt32` vs `ColumnInt64`），直接崩溃/UB。
   - **连续两次 `MODIFY` 报错**：`P_patch(v0)` 跨越两次 `MODIFY` 时命中 `AlterConversions.cpp:134-136`（`Applying patch parts is not supported with more than one on-fly ALTER MODIFY`），所有带补丁的 `SELECT` 全挂。
   - **版本号与块号语义倒置**：`SharedMergeTreeLightweightUpdate.cpp:172` 先拿 `Op::Update` 块号、`L221` 再读本地 `metadata_snapshot`。落后副本拿到的 `data_version > M1.block`，让 `AlterConversions.cpp:263`（`!patchHasHigherDataVersion`）误判该旧 schema 补丁是“ALTER 之后写的”。

### 补丁处理建议
- **轻量更新发布不放开 F9**：`SharedMergeTreeSinkPatch` 保持在发布 multi 中 `Check(metadata, holder.metadata_version)`（若结构已变则报 `ABORTED`；原本 `SharedMergeTreeLightweightUpdate.cpp:292` 对重算时结构变化也是报 `ABORTED`，且官方 5 个 F9 用例均为普通 `INSERT`）。
- 同时修复 `5b642f227` 中已暴露的两个存量补丁 bug：**M1**（补丁互合取源最小 `metadata_version`）与 **M3a**（`getSnapshot` / `MergeTask` / `MutateTask` 算 `min_part_metadata_version` 纳入补丁分片）。

---

## 5. 与我上一轮“把 `metadata_version` 写进块号锁”建议的对比

| 维度 | 上一轮建议（`metadata_version` 写进块号锁） | F9 v4（`{table}/alter_history` + 两阶段扫描） |
|---|---|---|
| **安全性（写盘前无锁空档）** | **有致命漏洞**：`SharedMergeTreeSink::consume` 在 `writePart`（读 `v0`、上传 S3）之后才调 `allocateBlockNumber`。截断先扫锁（无锁）→ 删 `M1` → 写入后拿锁写入 `v0` 并发布，直接击穿不变量。 | **无此空档**：`alter_history.closed` 是持久化表级围栏，任何时候提交 `v < closed` 都会在 `CheckStat(alter_history)` 被挡住。 |
| **断线/换会话/重写** | **有漏洞**：会话过期会清除临时块号锁，但内存中已写好的旧结构分片还在；重连后换新锁仍可能跨过已发生的截断。 | **天然 immune**：围栏在表级持久节点上，与副本会话、是否离线、进程内存完全无关。 |
| **若改成“写盘前先拿锁”的代价** | S3 上传期间全程持块号锁，会阻塞 `DROP PARTITION`、`TRUNCATE`、`MUTATE`、`UPDATE`；且分片落盘前尚不知全部目标分区、重名重写时旧锁需释放重拿，仍破坏隔离。 | 不拉长块号锁持有时间；发布仅多 1 次读 + 1 个 `CheckStat`（与被替换的 `replicas/<r>/metadata_version` 持平）。 |
| **与离线副本截断解耦** | 仍需额外处理离线副本不挡截断和恢复读窗。 | `closed` / `removed` 自然成为离线副本恢复与 `ATTACH` 的统一判据。 |

**结论**：**F9 v4 的 `alter_history` 方向明显优于“把 `metadata_version` 写进块号锁”**。我上一轮的块号锁建议确实存在您指出的“先扫锁、后拿锁”空档，不应采用；应在保留 v4 `alter_history` 核心框架的前提下，补齐上述 **M1–M6**（尤其是把补丁排除出旧结构放行、修补丁互合与 `getSnapshot`、补齐 `REPLACE/MOVE` 源版本校验、修正第 6 节恢复判据与第 4 节活跃副本下界），即可安全放行。
