# F9 两个方案评审意见

对照文件：`/home/ham/work-clickhouse-smt/docs/2026-12-20-f9-options.md`，源码基于 `/home/ham/work-clickhouse-smt/ClickHouse-official`（`smt-official` 分支 `HEAD 66c851b3b`，官方基线 `6e37833a4`）。只读审查，未改代码。

---

## 一、方案选择与截断护栏（回答问题 1）

### 1. 结论：选 **方案 2**，不选方案 1，但方案 2 必须同时补齐 **4 处实际窗口**

#### 为何不选方案 1（所有 ALTER 等前面未完成的带数据 ALTER 变更）
1. **破坏 `alter_sync = 0` 语义**：任一纯结构 `ALTER ... ADD COLUMN ... SETTINGS alter_sync = 0` 或连续两次 `MODIFY COLUMN ... alter_sync = 0`，都会在 `alter()` 入口被前面漫长的大表变更同步卡死。
2. **直接挂死既有测试**：`test/step8-alter-mutation/step8_test.sh` 中 `d.m2` / `d.m4` / `d.m2b`（在 `STOP MERGES` 下连发 `alter_sync = 0` 的 ALTER）会直接超时挂死。
3. **架空现有序列机**：`SharedMergeTreeMutations::applyStructure()`（`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1022-1046`）按 `ReplicatedMergeTreeAltersSequence` 逐版推进的设计基本退化为死代码。
4. **治标不治本**：根因是我们自己在写入端加了官方 RMT 没有的 `Check({table}/metadata, part->getMetadataVersion())`（`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:801`）；方案 1 是在自造限制之上再叠一层全局串行限制。

#### 为何选方案 2（写入端去掉 `Check({table}/metadata)`，删除 `convertToCurrentStructure` / `waitForStructureChange`）
1. **根治 M12**：当 `M1`（`v1`）执行期间新 ALTER 已把 `{table}/metadata` 推到 `v2`、本副本停在本地 `v1` 时，本副本继续用本地 `v1` 写 `PartRecord.metadata_version = 1` 的分片并直接提交，不再与 `{table}/metadata` 冲突或死等。
2. **与官方 RMT 一致**：`ReplicatedMergeTreeSink`（`src/Storages/MergeTree/ReplicatedMergeTreeSink.cpp:741-745`）从不在提交时校验 `{table}/metadata`，也不做结构变更后重写/转换块；读端和合并端靠 `part->metadata_version` + `AlterConversions` 消化旧版本分片。
3. **删掉大段自造代码**：移除无官方痕迹的 `convertToCurrentStructure`（`SharedMergeTreeSink.cpp:170-265`）与 `waitForStructureChange`（`SharedMergeTreeMutations.cpp:795-815`）。

---

### 2. 方案 2 的截断护栏：**选 `(a)` 的加强版，`(b)` 不成立**

#### 为何护栏 `(b)`（靠内存锁 `lockForShare` / `lockForAlter` 互斥）**不成立**
- 写入端 `InterpreterInsertQuery.cpp:1269` 拿的是 **`table->lockForShare`**（共享锁），**不拿 `lockForAlter`**。
- 结构生效 `SharedMergeTreeMutations::applyStructureVersion`（`SharedMergeTreeMutations.cpp:1075-1076`）拿的是 **`storage.lockForShare` + `storage.lockForAlter`**。
- 两边都是 `lockForShare`，**根本不互斥**；若改成 `lockExclusively` 会阻塞所有并发 `SELECT`/`INSERT` 且偏离 RMT（RMT `executeMetadataAlter` 同样只拿 `lockForShare + lockForAlter`）。
- 且 `publishReplicaMetadataVersion`（`SharedMergeTreeMutations.cpp:1096`）在释放两把锁**之后**才写 Keeper，异步写入 / MV / Kafka 也同样走 `SharedMergeTreeSink`。

#### 护栏 `(a)`（写入 multi 改带 `Check(replicas/<r>/metadata_version)`）单独用有 **2 个必须补的洞**

**洞 1：`SharedMergeTreeMutations::truncate()` 当前读序会击穿护栏 `(a)`（必须反转读序）**
- 现状（`SharedMergeTreeMutations.cpp:878-961`）：`truncate()` 的扫描顺序是 **① `parts/`（`:878-921`） → ② `outdated_parts/`（`:926-941`） → ③ `replicas/*/metadata_version`（`:943-961`）**。
- 击穿时序：
  1. `truncate()` 扫完 `parts/`（此时分片 `P(v0)` 尚未提交，`min_part_metadata_version = 1`）。
  2. 副本 `R` 提交 `P(v0)`，带 `Check(replicas/R/metadata_version == v0)` → **`ZOK`**，`P(v0)` 落入 `parts/`。
  3. `R` 的 `applyStructureVersion` 将 `replicas/R/metadata_version` 更新为 `v1`。
  4. `truncate()` 此时再读 `replicas/R/metadata_version` 得到 `v1`（`min_replica = 1`）→ **直接删掉 ALTER 变更条目 `v1`，留下 `parts/` 里的 `P(v0)` 失去 `RENAME`/`DROP` 转换记录！**
- **必须改法**：将 `truncate()` 读序反转为 **① `replicas/*/metadata_version` 最先 → ② `parts/` 其次 → ③ `outdated_parts/` 最后**（保持原有 `parts_changing` 护栏）。
  - 线性化证明：记 `T_rep` 为读 `replicas/R/metadata_version`，`T_parts` 为扫 `parts/`，`T_P` 为 `P` 提交 multi，`T_adv` 为 `R` 写 `replicas/R/metadata_version = v1`。由 `P` 的 Check 保证 `T_P < T_adv`。
    - 若 `T_rep < T_adv`：`truncate()` 读到 `min_replica <= v0`，保住 `v1`。
    - 若 `T_adv < T_rep`：则 `T_P < T_adv < T_rep < T_parts`，扫 `parts/` 时 `P` 必已在 `parts/`（或已被合并替换 / 落入 `outdated_parts/` / 触发 `parts_changing = true` 放弃本轮）。
  - 同时顺手在 `truncate()` 删条目前把 `replicas` 目录的 `Check(replicas, replicas_stat.version)`（仿 RMT `ReplicatedMergeTreeCleanupThread.cpp:601`）带上或对未激活但已建 `replicas/<r>/metadata_version` 的副本也保守读入，防止新激活副本卡在读取窗口。

**洞 2：删掉 `convertToCurrentStructure` 后，`Check(replicas/<r>/metadata_version, stat.version)` 遇 `ZBADVERSION` 怎么处理？**
- 实际会出现两种情况：
  1. **假冲突（本地已升版、Keeper 尚未写回）**：`applyStructureVersion` 先更新内存到 `v1`（`:1089`），后写 `replicas/R/metadata_version`（`:1096`）。期间启动的 INSERT 用 `v1` 写了分片 `P(v1)`，读到旧的 `replicas/R/metadata_version = "0"`（stat `S`），提交时恰好 `:1096` 改成 `"1"`（`S+1`）。此时新值 `1 <= part->getMetadataVersion() (1)`，**重读 stat `S+1` 重发原 multi 即可成功，不需要重写分片**。
  2. **真并发（上传期间本副本结构升版）**：INSERT 用 `v0` 启动，上传 S3 期间 `applyStructureVersion` 把本地和 `replicas/R/metadata_version` 升到了 `v1`（`S+1`），`Check(replicas/R/metadata_version, S)` 报 `ZBADVERSION` 且新值 `1 > part->getMetadataVersion() (0)`。
     - 如果此处直接让 INSERT 报错，**所有并发 `INSERT + ALTER` 都会偶发失败**，且直接打挂 `test/step8-alter-mutation/step8_test.sh` 第 14 节（"every insert succeeds"）和第 25 节。
- **推荐改法（护栏 `(a)` + `ZBADVERSION` 慢路径退回 `CheckStat` 护栏，完全不需要 `convertToCurrentStructure`）**：
  - **快路径（99.99% 场景，含 M12）**：提交前读本副本 `replicas/<r>/metadata_version` 的 `(val, stat)`；若 `val <= part->getMetadataVersion()`，multi 带 `Check(replicas/<r>/metadata_version, stat.version)`，一次通过、零额外读。
  - **慢路径（`val > part->getMetadataVersion()`，或上述 `Check` 报 `ZBADVERSION` 后重读发现 `new_val > part->getMetadataVersion()`）**：
    - 复用 `attachSharedPart`（`SharedMergeTreePartitionCommands.cpp:782-799`）的思路，**不再重写分片，也不 Check `replicas/<r>/metadata_version`**，改为保护 `(part_v, new_val]` 区间内的 ALTER 变更条目不被 `truncate()` 删掉：
    - 为闭环证明“在列 `mutations/` 之前没有 ALTER 条目已被截断”，建议让 `truncate()` 在删掉任一 `entry.isAlterMutation()` 时记录一个单调递增的 **`max_truncated_alter_version`**（例如存入 `{table}/mutations` 节点数据或独立节点，记为 `【推断】`；当前 `{table}/mutations` 节点数据恒为空串 `""`，`SharedMergeTreeMutations.cpp:976`、`SharedMergeTreeAlterMutations.cpp:166,475` 均不读其内容，或用独立节点保持 `/mutations` 与 RMT 一致为空）。
    - 慢路径按以下顺序执行：
      1. 先列 `mutations/` 读取所有 `alter_version > part_v` 的条目及其 `(version, czxid)`；
      2. 再读 `max_truncated_alter_version`；
      3. 若 `max_truncated_alter_version > part_v`：说明覆盖 `part_v` 的某条 `RENAME`/`DROP` 历史已被截断，**fail-closed** 报可重试错误（`ABORTED`），绝不落盘缺历史的旧分片；
      4. 否则（纯结构 `ADD COLUMN` 或 `finished_mutations_to_keep = 100` 内未截断的 `RENAME`/`DROP`）：在 multi 中对步骤 1 读到的每条 `alter_version > part_v` 的条目加 `CheckStat(entry_path, version, czxid)` 后直接提交 `P(v0)`！若并发恰好被截断则 `ZNONODE`，回到步骤 1 重判（随即在步骤 3 fail-closed）。
  - 这样：**并发 `INSERT + ALTER` 零报错（保住 step8 第 14/25 节）、M12 零冲突、`convertToCurrentStructure` / `waitForStructureChange` 彻底删除，且即使 `finished_mutations_to_keep = 0` 也 100% 不可能被截断击穿**。

---

### 3. 方案 2 暴露出的 **另外 3 处真实窗口**（逐条核代码确认）

#### 窗口 1（严重：静默丢数据 / 已删列复活！）：**新建分区或 `FORGET` 重建分区 + `RENAME COLUMN` / `DROP COLUMN`**
- **代码位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:79-81`（`Snapshot::getOnFlyMutationCommandsForPart` 入口直接 `by_partition.find(part->info.getOriginalPartitionId())`，找不到就 `return {}`）；
  - `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:183-197`（`rebuildLocked` 构造 `by_partition_for_reads` 只按 `entry->block_numbers` 分区建索引，且跳过 `current_instance != entry_instance` 的分区）。
- **故障链**：
  1. 表为空（或只有分区 `p0`），副本 `R1` 执行 `ALTER TABLE t RENAME COLUMN a TO b`（`v0 -> v1`，`M1`，`alter_version = 1`）或 `ALTER TABLE t DROP COLUMN a`（`v1`，`M1`）后接 `ADD COLUMN a String`（`v2`）。因 `p1` 当时尚不存在（或 `p0` 曾被 `FORGET` 后重建），`M1.block_numbers` **不包含 `p1`**（或 `partition_instances[p0]` 不匹配新实例）。
  2. 方案 2 放开后，停在 `v0` 的副本 `R2` 向 `p1` 写入 `p1_0_0_0`（`metadata_version = 0`，物理上含旧列 `a`）。
  3. 后续 `SELECT b` 或 `MERGE` 调用 `MergeTreeData::getAlterConversionsForPart`（`src/Storages/MergeTree/MergeTreeData.cpp:12338`）→ `Snapshot::getOnFlyMutationCommandsForPart(p1_0_0_0)`：
     - `by_partition.find("p1") == end()` → 返回空命令！
     - **`RENAME COLUMN a TO b`**：`SELECT b` 静默读出默认值 `0`，写入数据永久丢失（合并后更被固化）！
     - **`DROP COLUMN a` + `ADD COLUMN a String`**：`AlterConversions::isSupportedMetadataMutation` 包含 `DROP_COLUMN`（`src/Storages/MergeTree/AlterConversions.cpp:166-170`），漏掉 `DROP_COLUMN` 后 `SELECT a` 会把**已被删掉的旧列 `a` 读出来复活**！
- **必须改法**：
  - 在 `SharedMergeTreeMutations::Snapshot` 中将 **表级 ALTER 元数据变更（`entry->isAlterMutation()`，即 `alter_version != -1`）** 与 **分区级数据变更（`alter_version == -1`）** 拆开索引：
  - 新增表级有序列表 `alter_mutations_by_version`（含所有未被 KILL 的 `alter_version != -1` 条目，**不按 `entry->block_numbers` 也不按 `partition_instances` 过滤**）。
  - `getOnFlyMutationCommandsForPart(part)` 对 `part_metadata_version < alter_version <= params.metadata_version` 无条件遍历 `alter_mutations_by_version` 收集转换命令（`RENAME_COLUMN` / `DROP_COLUMN` 等），不管该分区是新建的还是 `FORGET` 重建的；纯数据变更（`alter_version == -1`）仍按 `by_partition` + `partition_instances` + `mutation_version > part_data_version` 过滤。
  - 同时 `getColumnsChangedOnFly()` 也遍历 `alter_mutations_by_version`。

#### 窗口 2（现存真实 bug，M12 下直接打爆）：**轻量更新补丁分片给 `v1` 分片错打 `v2` 标签**
- **代码位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:220-226` 及 `:273-275`：从 Keeper 直接读 `{table}/metadata` 的版本写入 `holder.metadata_version`，随后调用 `updateLightweightImpl(commands, context_copy)`（它使用的是**本副本内存结构**！）。
  - `src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:184, 219`：发布时用 `Check({table}/metadata, holder.metadata_version)` 并把 `record.metadata_version = holder.metadata_version` 写入补丁的 `PartRecord`！
- **故障链**：在 M12 窗口内（本副本内存 `v1`，Keeper `{table}/metadata` 已是 `v2`，例如 `v1 -> v2` 是 `RENAME COLUMN x TO y`），`updateLightweight` 在本副本按 `v1` 生成了含列 `x` 的补丁分片，却被 `holder.metadata_version` 打上了 `PartRecord.metadata_version = 2`！后续 `MergeTreeData.cpp:12350` 对补丁调 `getOnFlyMutationCommandsForPart(patch.part)` 时见 `2 >= 2` 跳过 `RENAME`，补丁列静默失效。
- **必须改法**：`SharedMergeTreeLightweightUpdate` 不应把 Keeper `{table}/metadata` 版本张冠李戴给本地生成的补丁：
  - 若走轻量更新保持“结构须最新”语义，应在生成补丁前核对 `local_metadata_version == metadata_stat.version`（不等就报错/等结构，与 `assertStructureVersion` 一致）；
  - 或与方案 2 一致，改按实际生成补丁的 `patch_part->getMetadataVersion()`（即本地结构版本）写 `PartRecord.metadata_version`，不再把 Keeper 的 `metadata_stat.version` 塞进 `PartRecord`。

#### 窗口 3（需明确边界，非阻塞）：**`ATTACH` / `REPLACE` / `MOVE` 仍保留 `{table}/metadata == local` 校验**
- **代码位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:742, 776`（`attachSharedPart`）和 `:1276, 1307, 1408, 1425`（`replacePartitionFrom` / `movePartitionToTable`）仍调 `assertStructureVersion` + `checkStructureVersion`。
- 在 M12 窗口期（`M1` 未完、`{table}/metadata` 已是 `v2`），对停在 `v1` 的副本执行 `ATTACH`/`REPLACE`/`MOVE` 会报 `CANNOT_ASSIGN_ALTER` / `ABORTED` 直到 `M1` 完成。
- 这属于 DDL/管理命令，且 RMT 对 `ATTACH`/`REPLACE`/`MOVE` 本身也要求结构同步（`StorageReplicatedMergeTree.cpp:7190` / `checkTableStructure`），**可保留现状**，但在修复计划中写明此边界即可。

#### 附：核实过的非问题项（可放心）
- **`P(v0)` 的 `block_number > M1.block_numbers[p0]` 会不会卡死 `M1.checkDone()`？** 不会：`SharedMergeTreeMutations.cpp:383` 判断 `info->getDataVersion() < version`，`block > M1` 不阻塞 `M1` 完成；且 `truncate()` 读 `parts/` 里的 `min_part_metadata_version` 会看到 `P(v0)`，因此 `M1` 虽已完成但在 `P(v0)` 被合并/删除前不会被截断。
- **合并与读端对 `P(v0)` + `Q(v1)` 是否安全？** `MergeTask` 走 `getAlterConversionsForPart`（`MergeTreeData.cpp:12338`），只要窗口 1 修掉，读端与合并端都会对 `P(v0)` 正确套用 `RENAME_COLUMN`/`DROP_COLUMN` 及类型转换并产出新版本分片；同时我们在 stateless 第 8 条已按 RMT 推迟合并 `part_mv > local_mv` 的分片。

---

## 二、官方 SMT / RMT 痕迹核实（回答问题 2）

机械检索基线 `6e37833a4` 的 `src/`、`tests/queries/` 及 `/home/ham/work-clickhouse-smt/docs/official-sources/` 结果如下：

1. **没有支持“写入端校验 `{table}/metadata` 或转换块”的官方 SMT 痕迹**
   - 基线 `src/Common/FailPoint.cpp:67-70` 仅有 4 个 SMT 写入故障点（`smt_insert_retry_timeout`、`smt_insert_fake_hardware_error`、`smt_sleep_after_hardware_in_insert`、`smt_throw_keeper_exception_after_successful_insert`），均针对 Keeper/硬件重试，无任何结构冲突或块重写故障点。
   - `src/Storages/MergeTree/MergeTreeSettings.cpp`、`src/Common/ProfileEvents.cpp`、`src/Common/ErrorCodes.cpp` 和 `docs/official-sources/` 中均无任何设置、事件或错误文案涉及 SMT `INSERT` 检查 `{table}/metadata` 或 `convertToCurrentStructure`。
   - 官方错误文案 `"Metadata on replica is not up to date with common metadata in Zookeeper"`（`src/Storages/StorageReplicatedMergeTree.cpp:7190`）仅出现在 DDL/`alter()` 路径，从未出现在写入路径。

2. **多处官方 RMT / MergeTree / 测试痕迹直接支持方案 2**
   - **`src/Storages/MergeTree/ReplicatedMergeTreeSink.cpp:741-745`**：RMT 写入明确不做 `{table}/metadata` 版本校验，连 `metadata_snapshot->check(part->getColumns())` 都被注释掉，允许旧结构分片落盘。
   - **`src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp:2348-2370` & `src/Storages/MergeTree/AlterConversions.cpp:166-170`**：官方 `getOnFlyMutationCommandsForPart` 明确注释 *"Here we return mutation commands for part which has bigger alter version than part metadata version. Please note, we don't use getDataVersion()"* ——这套按 `alter_version > part_metadata_version`（而非 `block_number`）实时应用 `RENAME_COLUMN`/`DROP_COLUMN` 的机制，**本来就是为了允许落后副本在 ALTER 之后继续用旧 `metadata_version` 写入更大块号的分片**！
   - **`tests/queries/0_stateless/04652_mutate_part_ahead_of_table_metadata_version.sh` 与 `src/Storages/StorageReplicatedMergeTree.cpp:7324-7328`**：官方测试与源码均把“多副本处于不同 `metadata_version`、表内同时存在不同 `metadata_version.txt` 的分片”作为一等常态建模。
   - **`src/Storages/MergeTree/MergeTreeSettings.cpp:1647`（`shared_merge_tree_create_per_replica_metadata_nodes = false`）**：官方 SMT 默认甚至不建 per-replica `/metadata` 和 `/columns`，进一步说明官方 SMT 写入不是靠逐副本同步最新完整结构来串行化的。

3. **明确属于 `【推断】` 的部分（无官方 SMT 闭源细节）**
   - 官方 RMT 的 `ReplicatedMergeTreeCleanupThread::clearOldMutations()`（`src/Storages/MergeTree/ReplicatedMergeTreeCleanupThread.cpp:550-624`）**甚至不在写入端做 `Check(replicas/<r>/metadata_version)`**，它靠 `finished_mutations_to_keep`（默认 100，为 0 时直接 `return 0` 不清理）+ 全部副本 `mutation_pointer` + `Check(replicas, version)` 防止误删。
   - 因此，方案 2 中写入端加 `Check(replicas/<r>/metadata_version)` + 慢路径 `CheckStat`（及 `max_truncated_alter_version`）属于 **`【推断】`（比 RMT 启发式更严格的安全护栏）**；在 `finished_mutations_to_keep` 被设成极小值（如 `1`）的场景下，这套护栏能提供数学闭环的防误截断保证，不会引入偏离或副作用。

---

## 三、一句话落地方案清单（供纳入计划第 2 版）

1. **采用方案 2**：删掉 `SharedMergeTreeSink.cpp:801` 的 `Check({table}/metadata)`，删掉 `convertToCurrentStructure` 与 `waitForStructureChange`。
2. **补齐护栏 `(a)` 两处缺口**：
   - `SharedMergeTreeMutations::truncate()` 读序改为 `replicas/*/metadata_version` → `parts/` → `outdated_parts/`；
   - 写入端快路径带 `Check(replicas/<r>/metadata_version, stat.version)`；遇 `ZBADVERSION` 时若 `new_val <= part_v` 重读 stat 重发，若 `new_val > part_v` 走慢路径（先列 `mutations/` 再核 `max_truncated_alter_version <= part_v`，对 `alter_version > part_v` 的条目带 `CheckStat` 提交；已被截断则 fail-closed 报 `ABORTED`）。
3. **关闭窗口 1（必须）**：`SharedMergeTreeMutations::Snapshot` 将 `alter_version != -1` 的 ALTER 条目独立建成表级 `alter_mutations_by_version`，不再受 `entry->block_numbers` 和 `partition_instances` 过滤，防止新建分区 / `FORGET` 重建分区丢 `RENAME`/`DROP`。
4. **关闭窗口 2（必须）**：修 `SharedMergeTreeLightweightUpdate.cpp:220-226, 273-275` 与 `SharedMergeTreeSinkPatch.cpp:219`，不再把 Keeper `{table}/metadata` 版本错标给按本地结构生成的补丁分片。
