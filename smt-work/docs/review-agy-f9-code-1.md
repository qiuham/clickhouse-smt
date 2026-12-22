# F9 方案 2 实现（全项目修复第 3 批）代码审查第 1 轮（agy）

- **审查对象**：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，HEAD `2221a3d9a` + 未提交改动 12 文件 `+445/-366`，对照 `docs/2026-12-20-f9-impl.diff`），以及测试脚本 `test/step8-alter/step8_test.sh`、`test/fix-full/fixfull_test.sh`。
- **审查依据**：`docs/2026-12-20-full-project-fix-plan.md` 第八、十一、十三、十七节及 `docs/2026-12-20-f9-impl-checklist.md`。
- **总体结论**：**不放行（1 项必须改）**。核心并发逻辑（普通 INSERT 护栏、补丁护栏、truncate 读序与副本集核对、表级 ALTER 读索引、createReplica 重试、loadReplicaFromKeeper 重启比对）全部按清单落实、未见逻辑漏洞或照搬 RMT 做歪之处；唯一阻塞项是在官方 `src/Common/FailPoint.cpp` 中自造注册了 2 个非官方故障点（**M1**），且两者均有零改动 `FailPoint.cpp` 的官方/SQL 替代方案。改完 M1 并复跑后即可放行。

---

## 一、必须改（1 项）

### M1. 官方 `src/Common/FailPoint.cpp` 自造注册 2 个非官方故障点（方面②：官方路径/自造）

- **位置**：
  - `src/Common/FailPoint.cpp:75-76`（新增 `ONCE(smt_lightweight_update_sleep_before_publish)`、`ONCE(smt_create_replica_sleep_before_registration)`）
  - `src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:43,213`
  - `src/Storages/StorageSharedMergeTree.cpp:76,771`
  - `test/fix-full/fixfull_test.sh:303,332`
- **问题说明**：
  - 核 `git diff 6e37833a4..2221a3d9a -- src/Common/FailPoint.cpp`，在此之前全项目 13 步及前两批修复对 `FailPoint.cpp` 始终保持 **0 改动**；历史偏离审查（第 5–7 步 D1、第 7/9 步、第 1 批 F11）均明确禁止未经用户特批在官方 `FailPoint.cpp` 中自造非官方故障点。
  - 这两个名字在官方基线 `6e37833a4:src/Common/FailPoint.cpp` 和 `tests/` 中均不存在，属于纯测试用自造官方改动。
- **建议改法（零改动 `src/Common/FailPoint.cpp`）**：
  1. **替换 `smt_create_replica_sleep_before_registration`**：官方 `src/Common/FailPoint.cpp:65` **本来就有 `ONCE(smt_sleep_in_constructor)`**，且 `git grep smt_sleep_in_constructor src/` 当前为 0 处使用。`createReplica()` 仅由构造路径调用（`StorageSharedMergeTree.cpp:589`），将 `StorageSharedMergeTree.cpp:771` 直接改为触发官方 `FailPoints::smt_sleep_in_constructor` 即可，测试同步改名，无需动 `FailPoint.cpp`。
  2. **替换 `smt_lightweight_update_sleep_before_publish`**：二选一均可做到不改 `FailPoint.cpp`：
     - **推荐（纯 SQL，零代码故障点）**：在 `fixfull_test.sh` 的补丁并发测试中，把轻量更新写成带 `sleepEachRow(2)` 的表达式（如 `UPDATE ... SET c1 = c1 + 1 + toUInt64(sleepEachRow(2)) WHERE ...`）。`updateLightweightImpl()` 会在管线执行 `SET` 表达式**之前**固定 `holder.metadata_version`（`v0`），在执行完毕之后才进入 `SharedMergeTreeSinkPatch::onFinish()` 发布，因此 `sleepEachRow(2)` 期间并发执行 `ALTER` 可确定性命中 `read_replica_metadata_version() > holder.metadata_version` → `ABORTED`。
     - **备选（复用官方故障点）**：在 `SharedMergeTreeSinkPatch.cpp:213` 复用官方 `ONCE(smt_add_part_sleep_after_add_before_commit)`（`FailPoint.cpp:64`，`SharedMergeTreeSink.cpp:672` 已在用，同样是“写完分片对象、Keeper 提交前暂停”）。
  3. 若用户明确希望保留这 2 个新故障点，需由用户显式批准并作为偏离登记；否则撤销 `src/Common/FailPoint.cpp` 改动。

---

## 二、建议（4 项，非阻塞）

### S1. `MergeTreeData.{h,cpp}` 可选输出参数可加 `#if CLICKHOUSE_CLOUD` 或补记官方改动台账（方面②）
- **位置**：`src/Storages/MergeTree/MergeTreeData.h:2148-2151`、`src/Storages/MergeTree/MergeTreeData.cpp:12537-12550`。
- **说明**：该 6 行改动本身**可接受**（详评见第三节第 2 条）。建议将改动记入官方文件改动台账（明确标明“极小挂接，非官方已有签名”）；若追求最小侵入，也可将参数或赋值包在 `#if CLICKHOUSE_CLOUD` 内（非强制，因带默认值的 `protected` 参数对非 CLOUD 零影响）。

### S2. `loadReplicaFromKeeper` 读取 `(metadata, columns)` 的 `while (true)` 建议加上限（方面①）
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:632-640`。
- **说明**：当前若表被删，`exists` 返回 `false`、`after.czxid == 0`，下轮 `get` 抛 `ZNONODE` 会退出；但如果并发持续高压修改 `metadata`，无界循环不如 `applyStructure` 的有界重试（如 100 次上限后抛 `ABORTED`）稳妥。

### S3. `loadReplicaFromKeeper` `else` 分支建议顺手初始化 `published_replica_metadata_version`（方面①）
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:651-655`。
- **说明**：`restoreMetadataVersionAfterRestart` 结尾已置 `published_replica_metadata_version`（`SharedMergeTreeMutations.cpp:1097`），但 `replica_version == keeper_metadata_stat.version` 走 `else` 分支时未初始化该原子变量（会话过期重连后为 `-1`），会导致随后首轮 `applyStructure()` 多发一次无害的 `Set(replicas/<r>/metadata_version)`。补一句 `mutations.setPublishedReplicaMetadataVersion(metadata_version)`（或类似初始化）即可省掉这次冗余写。

### S4. `CheckStat` 的 `czxid` 可顺手传入 `stat.czxid`（方面①）
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp:736`、`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:224`。
- **说明**：两处均已读到 `stat`，传入 `stat.czxid` 而非 `-1` 可顺便防副本被删后同名重建；虽然副本重建本身也会使会话/锁失效、当前已安全，传入 `stat.czxid` 成本为零且更严密。

---

## 三、逐项核查结论（对照 8 个交办要点与清单）

### 1. 普通 INSERT 护栏 a — **放行**
- **代码位置**：`src/Storages/SharedMergeTree/SharedMergeTreeSink.{h,cpp}`（主要 `:681, 715-737, 808, 866-882, 920-968`）、`src/Storages/StorageSharedMergeTree.cpp:501-505`。
- **核查结果**：
  - `convertToCurrentStructure`、`CommitOutcome::StructureChanged`、`waitForStructureChange` 及其头文件/错误码引用均已干净删除。
  - 提交前读取 `replicas/<r>/metadata_version` 并核对 `version > part->getMetadataVersion()`（`:715-722`），满足则直接 `throwStructureChangedDuringInsert()`；否则在提交 multi 中挂载 `CheckStat(replicas/<r>/metadata_version, stat.version, -1)`（`:735-737`）。
  - `ZBADVERSION` 命中 `metadata_check_idx` 时（`:866-882`）：`state.publish` 已在 `:808` 复位为 `NotSent`；重读后若 `> part->getMetadataVersion()` 直接抛 `ABORTED`（精确文案 `"The table structure changed while this part was written; the part was not committed, retry the query"`，位于 `StorageSharedMergeTree.cpp:501-505`），直接跳出 `retries_ctl.retryLoop`，进入外层 `catch (...)`（`:920-968`）因 `state.publish == NotSent` 执行 `release_lock(); unregister_part(); undoTransaction();` 并重抛，不留锁、不留孤儿对象。若重读仍 `<= part->getMetadataVersion()`，以 `insert_keeper_max_retries` 为界更新 `replica_metadata` 并 `continue` 同对象重发。
  - 硬件断线 / 结果未知路径重进 `attempt()` 时 `replica_metadata` 为局部 `std::nullopt`（`:681`），必定重新读取，不会沿用旧 `stat.version`。

### 2. 补丁 / 轻量更新与 `MergeTreeData.{h,cpp}` 官方改动 — **逻辑放行；`MergeTreeData.{h,cpp}` 改动可接受（M1 故障点需拆）**
- **代码位置**：`src/Storages/MergeTree/MergeTreeData.{h:2145-2152, cpp:12537-12550}`、`src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:221,288`、`src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:187-335`。
- **核查结果**：
  - **补丁护栏与清理**：`SharedMergeTreeSinkPatch.cpp:187-215` 在读取 `replicas/<r>/metadata_version` 抛异常或 `> holder.metadata_version` 时均调用 `remove_uncommitted_parts()` 清已提交的盘层补丁对象，再抛 `ABORTED`（不进入 `retryLightweightUpdateOnce` 重算）。`CheckStat` 固定在 `metadata_check_idx = 1`（`:217, 223-224`），遇 `ZBADVERSION` 有界重试 `insert_keeper_max_retries` 次（`:294-314`）；重读 `> holder.metadata_version` 立即清对象抛 `ABORTED`；若 `insert_keeper_max_retries == 0` 或重试耗尽跳出循环，会落到 `:323`（`failed_idx == 1 != 0`）执行 `remove_uncommitted_parts()` 并抛 `ZBADVERSION`，同样不会错误重算也不泄对象。
  - **`MergeTreeData.{h,cpp}` 改动评估（是否有官方替代）**：
    - 核 `MergeTreeData.cpp:12548-12615` 及 `PatchPartsUtils`，`updateLightweightImpl()` 返回的 `PatchPartMetadata` 是合成的补丁结构（其 `metadata_version` 为 `0` 而非基表版本），而实际规划补丁使用的是函数内部 `:12548` 读取的 `getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false)`。
    - 若试图不改 `MergeTreeData.{h,cpp}`、在 `SharedMergeTreeLightweightUpdate.cpp` 调用前自行读一次 `getInMemoryMetadataPtr(context_copy, false)` 寄望于 `QueryMetadataCache` 复用同一快照，则存在两个隐患：① `retryLightweightUpdateOnce` 刚执行过 `discardSharedStorageSnapshot(context_copy)`（`:287`），且在无 `QueryMetadataCache` 或设置未开启场景下两次调用可能读到不同版本；② 若在两次调用之间 `in_memory_metadata` 被并发 `ALTER` 替换，记录的 `holder.metadata_version` 会与 `updateLightweightImpl` 实际使用的基表结构失配，直接破坏 F9 护栏的精确前提。
    - 因此，给 `protected` 的 `MergeTreeData::updateLightweightImpl` 增加可选默认输出参数 `Int32 * base_metadata_version = nullptr`（+6 行，对 `MergeTree` / `ReplicatedMergeTree` 零影响）是**当前最安全、最小的改法，可以接受**，无需为了 0 改动而引入脆弱的缓存副作用假设。

### 3. `truncate()` 读序、副本集 Check 与缺失节点处理 — **放行**
- **代码位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:906-1024`、`src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.{h:25, cpp:272-273}`。
- **核查结果**：
  - 读序严格为：① `replicas/*/metadata_version`（经 `replica_set.get(zookeeper, /*fresh=*/ true)` 取**全部**副本含离线，已去掉 `if (replica.active)`；`SharedMergeTreeReplicaSet.cpp:272-273` 在同一次 `getChildrenWatch` 返回 `names` 与 `replicas_stat.version`；缺失 `ZNONODE` 保守置 `min_replica_metadata_version = -1`，硬件错误直接抛出）→ ② `parts/`（保留 `parts_changing` 与 `intention_of_mutation` 守卫）→ ③ `outdated_parts/`（保留 `min_metadata_version.value_or(-1)`）。
  - 截断前缀判断保持 `entry.alter_version > min_part_metadata_version || entry.alter_version > min_replica_metadata_version || parts_changing` 立即 `break`（`:1005-1007`）。
  - 删除 multi 附带 `Check(replicas, replicas_version)`（`:1016`），与 `createReplica` 中 `Set(replicas, "")`（`StorageSharedMergeTree.cpp:768`）精确闭环，任何并发新注册的副本都会使本轮截断安全失败并留待下轮重试。

### 4. 表级 ALTER 读索引、`getColumnsChangedOnFly`、F19 与命令顺序 — **放行**
- **代码位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMutations.{h:158-167, cpp:70-159, 207-251}`。
- **核查结果**：
  - `rebuildLocked()`（`:219-220`）按 `alter_version` 建表级 `alter_mutations_by_version`，不再依赖 `entry.block_numbers` 中是否存在某分区，彻底修复“空表/新分区/FORGET 重建分区上的旧结构分片漏读 ALTER 转换”问题。
  - `getOnFlyMutationCommandsForPart`（`:89-138`）：合并表级 `alter_mutations_by_version` 与分区级 `by_partition` 后按 `znode_name` 降序统一遍历（`znode_name` 严格反映全局创建序，未混比 `alter_version` 与分区块号），调用 `MutationsSnapshotBase::addSupportedCommands`（已核 `MergeTreeData.cpp:726` 内部按 `commands | std::views::reverse` 压入），最后 `std::reverse(result)`（`:137`）同时恢复条目间与单条目内命令的正序。
  - 专项复核 `mutation_version = 0`（当 `partition_id` 不在 `entry->block_numbers` 时，`:99-102`）与 `AlterConversions.cpp:221, 420` 的交互：若某分区在 `ALTER` 创建时不存在（或此前被 `FORGET`），该分区内不存在早于该 `ALTER` 的有效数据变更（被 `FORGET` 的旧实例变更已被 `:228` 按 `partition_instances` 过滤），所有落在该分区上的有效数据变更都在该 `ALTER` 之后，因此 `AlterConversions.cpp:420` 中 `perform_alter_conversions = !version_of_alter_mutation || actions.mutation_version > version_of_alter_mutation` 在 `version_of_alter_mutation == 0` 时取 `true` 语义完全正确。
  - `getColumnsChangedOnFly()`（`:143-154`）已同时遍历 `by_partition` 与 `alter_mutations_by_version`。
  - F19 `finished_alters_for_counters`（`:179-181, 240-248`）：对所有已完成且未 killed 的 ALTER 均纳入计数候选项，不再受 `counted` / `block_numbers` 限制，空表或旧分区实例被 `FORGET` 后同样生效，关闭了第 1/2 批留下的 S4 缺口。

### 5. `createReplica` Check / 具名索引 / 重试 — **逻辑放行（`:771` 故障点按 M1 处理）**
- **代码位置**：`src/Storages/StorageSharedMergeTree.cpp:730-812`。
- **核查结果**：
  - 使用具名索引 `table_check_idx`、`metadata_check_idx`、`replica_create_idx`，multi 中原子包含 `Check({table}/metadata, current_metadata->getMetadataVersion())` 与 `Set({table}/replicas, "")`。
  - 遇 `ZBADVERSION` 且 `failed_idx == metadata_check_idx` 时，最多重试 `MAX_METADATA_RETRIES = 10` 次；每次重调 `checkTableStructure(zookeeper, current_metadata, /*strict=*/ true)`（不兼容的并发 ALTER 会直接令 CREATE 失败，兼容变更则更新内存结构版本号后重试，不会沿用旧校验结果）。
  - 同服务器未激活副本恢复分支（`ZNODEEXISTS` 且 `failed_idx == replica_create_idx`）完整保留。

### 6. `loadReplicaFromKeeper` 与 `restoreMetadataVersionAfterRestart` — **放行（附 S2、S3）**
- **代码位置**：`src/Storages/StorageSharedMergeTree.cpp:626-658, 714-728`、`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1026-1098`。
- **核查结果**：
  - 在 `loadReplicaFromKeeper`（副本注册激活、开放写入之前）执行。
  - 读取 `(metadata, columns)` 带前后 `czxid + version` 一致性校验（`:632-640`）。
  - `restoreMetadataVersionAfterRestart` 先 `update(zookeeper, {})` 刷新变更列表，检测 `earlier_unfinished`（`alter_version <= replica_version && !is_done && !is_killed`），将 `(replica_version, keeper_version]` 内 ALTER 按 `alter_version` 升序排列（`:1048-1051`）：
    - 从低到高首次匹配即 `break`（取最低匹配版本，防结构往返跳过中间版本）；
    - 遇到第一个未完成且未 killed 的 ALTER，先比对它自身再立刻置 `stopped_at_unfinished = true; break`（允许恢复“刚落盘该 ALTER 即崩溃”，但绝不越过它去匹配更晚条目或 `latest`）；
    - 仅当 `!matched && !stopped_at_unfinished` 时比对 Keeper 最新 `(latest_metadata_str, latest_columns_str)`（覆盖纯结构 ALTER）；
    - 匹配且 `restored_version > replica_version` 时立即调用 `publishReplicaMetadataVersion` 补写 `replicas/<r>/metadata_version`（及 per-replica 节点），否则写回 `published_replica_metadata_version`。
  - `tableStructureMatches`（`StorageSharedMergeTree.cpp:714-728`）复用了 `ColumnsDescription::parse` 与 `ReplicatedMergeTreeTableMetadata::parseAndNormalize` + `checkEquals(..., strict_check=false)`，未自造结构比对逻辑。

### 7. 实现与计划/清单的三处不同 — **2 项同意，1 项不同意（M1）**
1. **`step8` 第 20 节一并改新语义，且 14/20/25 节改为对精确 `ABORTED` 同 token 最多重试 4 次**（`test/step8-alter/step8_test.sh:146-178, 229-244, 269-286`）：**同意**。第 20 节本来就是在 4 个连续 ALTER 期间持续并发写入，与 14/25 节语义一致；重试严格限定在精确 `ABORTED` 报错字符串、复用同一 `insert_deduplication_token`、上限 4 次，同时保留 `other_errors == 0`、精确行数/求和/去重数、`LOGICAL_ERROR == 0` 断言，没有放宽安全性质。
2. **表级读索引 `alter_mutations_by_version` 保留 killed ALTER**（`SharedMergeTreeMutations.cpp:219-220`）：**同意**。在 SMT 中 `KILL MUTATION` 只取消 ALTER 的数据重写阶段、不回滚已提交的表结构，保留 killed ALTER 才能保证旧结构分片在按需读时仍能执行对应列转换（与 F9 前行为一致）。
3. **在 `src/Common/FailPoint.cpp` 新增 2 个测试故障点**：**不同意（见 M1）**，改用官方已有 `smt_sleep_in_constructor` + SQL `sleepEachRow`（或官方 `smt_add_part_sleep_after_add_before_commit`）即可零改 `FailPoint.cpp`。

### 8. 验收缺口评估 — **足以放行（补全量复跑）**
- 计划第十七节列出的 3 个未确定性覆盖子路径（`ZBADVERSION` 重读仍 `<= part_v` 重发、多分区补丁切分点、兼容 ALTER 触发 `createReplica` 重试）均为窄时序分支，代码路径已逐行核实清晰无误；崩溃恢复通过 `keeper-client set` 压低 `replicas/<r>/metadata_version` 后 `SYSTEM RESTART REPLICA` 直接覆盖了 `loadReplicaFromKeeper` → `restoreMetadataVersionAfterRestart` 真实代码路径（含纯结构、数据 ALTER、未完成 ALTER 截停、类型往返取最低版本 4 组子场景，`fixfull_test.sh:340-391`），**足以放行**。
- 提醒：处理完 M1 后，正式提交前仍需用最终二进制补跑全量 `run_all.sh`（24 组）与全量官方 stateless（确认无回退）。

---

## 四、三方面审查汇总

1. **逻辑漏洞与边界**：核心并发路径（INSERT/补丁发布护栏与清理、truncate 读序与 `replicas` 版本核对、表级 ALTER 索引与 `AlterConversions` 交互、createReplica 重试、重启版本恢复）全部闭环，无必须改的逻辑缺陷；仅 3 处低风险防御建议（S2–S4）。
2. **官方路径 vs 自造**：`MergeTreeData::updateLightweightImpl` 可选输出参数最小且确无安全替代（可接受，S1）；但 `src/Common/FailPoint.cpp` 自造 2 个非官方故障点违反全项目零自造故障点约束，列为 **M1 必须改**。
3. **照搬 RMT/MergeTree 是否不合 SMT**：`createReplica` 核对 `metadata` 版本、`tableStructureMatches` 复用 `ReplicatedMergeTreeTableMetadata`、`addSupportedCommands` 复用基类方法均契合 SMT 架构；表级 ALTER 读索引与 `replicas/*/metadata_version` 截断护栏反而正是按 SMT 共享存储异步结构生效模型量身设计的，无照搬做歪之处。
