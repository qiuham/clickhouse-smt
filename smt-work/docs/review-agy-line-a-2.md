# 线 A 设计稿第二稿复审报告（`2026-12-16-line-a-alter-mutations-design.md`）

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-line-a-alter-mutations-design.md`（第二稿）
对照基线：第 1 轮审查 `review-agy-line-a-1.md`、`ClickHouse-v1`（26.8 LTS 源码与第一版 `StorageSharedMergeTree`）、SRMT 最新源码（`srmt-pr136245-c88c9d9`）。

总评：第二稿整体质量大幅提升，第 1 轮两家审查的绝大部分问题都经源码核实并妥善落位。去掉 `/mutation_errors` 改写进未产出 `Mutate` 条目、KILL 标记 + `/mutations_cleaned_up` 水位、整文件对象借用、以及 Q6 在本类内做 `IN PARTITION` 最小修复这几项改动方向都很扎实。但在复审新引入机制时，发现 **4 处必须改**（1 处持续 `UPDATE` 下的补丁栅栏活锁、1 处 KILL 后后续坏变更报错被永久屏蔽、1 处 KILL `DROP COLUMN` 导致删后重建同名列读出僵尸数据、1 处快照纳入无 pin 过期补丁导致读已删对象）以及 **6 处建议**。修正这 4 处后即可进入编码阶段。

---

## 一、第 1 轮 M1–M7 解决情况核验

| 编号 | 第 1 轮问题 | 第二稿处理 | 复审结论 |
|---|---|---|---|
| **M1** | 变更与合并跳过已提交但未加载的补丁块 | 新增补丁栅栏 `patches_synced_version` + 条目 `updates_version`（§3、§7.3、§7.4、§10.3） | **基本解决，但引入新活锁（见 R2-M1）** |
| **M2** | 清理无用补丁发 Drop 标记导致落后副本读回滚 | 补丁标记后处理并条件推迟 + `clearUnusedPatchParts` 前置校验 + 快照含本地过期补丁（§10.4、§10.5） | **主问题已解决，但 §10.4 过期补丁漏过 pin 校验（见 R2-M4）** |
| **M3** | 补丁块名与多 chunk 冲突、漏建 `/lightweight_updates`、`/updates/<N>` 泄漏 | 第 5 段为 N、T9 批量分物理块号一次提交、建表建锁节点、守卫对象全路径清理（§3、§5、§10.2） | **已完整解决**（另见 R2-S5.2 优化 T8 跨会话清理） |
| **M4** | 第一版代码补丁块 5 处缺口（`pinWorkingSetParts`、`OPTIMIZE FINAL`、指针、不应用补丁合并、删分区等锁） | 5 处全部补齐（§7.7、§10.3–10.6） | **已完整解决**（另见 R2-S5.5 明确 `canMergeParts` 条件边界） |
| **M5** | `/mutation_errors` 过期判断必失效、无监听、KILL 残留 | 删 `/mutation_errors`，改写进未产出 `Mutate` 条目并复用 R2 数据监听（§7.9） | **方向极佳，但按区间判 KILL 存在新漏洞（见 R2-M2）** |
| **M6** | 截止时间清理与 KILL 竞态 | KILL 改标记 `killed=1` + `/mutations_cleaned_up` 水位 + §7.2/§7.8 明确区分（§3、§7.2、§7.8、§7.10、§7.12） | **已完整解决** |
| **M7** | 元数据版本启动恢复、推迟加载时机、`commitTransaction` 扩展、26.8 `alter` 签名 | 4 项全部补齐（§3、§5、§6.2、§6.3、§6.5、§6.7） | **已完整解决**（另见 R2-S5.4 明确清单与 pin 顺序） |

---

## 二、必须改（4 项）

### R2-M1. 补丁栅栏要求“加载期间 `/updates` 版本不变”，在持续 `UPDATE` 负载下会彻底活锁
- **涉及**：第 10.3 节“补丁栅栏”（第 469 行）、第 10.2 节第 4 步。
- **问题**：
  第 10.3 节规定：“读在途列表和版本 → 列 `/parts` 全部分区 → 读新条目 → 加载补丁块。**全部完成且期间版本没变，才设 `patches_synced_version = 这个版本`**。”
  从 S3 加载补丁块元数据通常耗时数十至数百毫秒。只要表上存在持续的轻量更新（例如每秒数次 `UPDATE`，每次 T8/T9 都会改 `/updates` 版本），加载期间 `/updates` 版本就会持续前进，导致 `patches_synced_version` **永远无法更新**。后果：
  1. 已分配的 `Mutate` / 接管任务卡在 `patches_synced_version >= entry.updates_version`，彻底活锁；
  2. 新的变更分配、带补丁合并、以及第 10.2 节第 4 步的 `update_sequential_consistency = 1` 等待全部饿死。
- **改法**：
  **去掉“期间版本没变”条件**。逻辑上，只要在读取 `/updates` 版本 `U` **之后**完成 `/parts` 列表（含全部 `patch-*` 分区）、新条目读取和该批补丁块加载，由 Keeper 线性一致性保证，该次列表已经覆盖所有在版本 `≤ U` 提交的补丁（期间新增的 `U+1` 补丁只会让结果成为超集）。因此该批补丁加载成功后，直接单调更新 `patches_synced_version = std::max(patches_synced_version, U)` 即可：
  - 执行与接管检查 `patches_synced_version >= entry.updates_version` 不再被后续 `UPDATE` 饿死；
  - 分配前若 `/updates` 又前进到了 `U+1`，再补一轮同步并带 `check /updates == U+1` 即可（这与并发 T9 本身就会让 `check /updates` 冲突一致）。
  - 同时在文档中明确：从未做过轻量更新的表（`/updates` 初始版本 `0`、无补丁分区），首次全量同步须把 `patches_synced_version` 从初值 `-1` 推进到 `0`。

### R2-M2. 第 7.9 节用版本区间 `(来源数据版本, V]` 判定错误是否受 KILL 影响，会永久屏蔽后续坏变更的报错
- **涉及**：第 3 节条目 `error` 字段、第 7.9 节（第 330、334 行）。
- **问题**：
  假设变更 `42`（坏命令 `1/0`）和 `43`（另一个坏命令 `2/0`）同批分配进 `Mutate` 条目 `all_1_5_1_43`（区间 `(1, 43]`）：
  1. 第 1 次执行失败，写入 `error`（区间 `(1, 43]`）。
  2. 用户执行 `KILL MUTATION 42`（`42` 标为 `killed=1`）。
  3. 执行服务重试 `all_1_5_1_43`，按第 7.4 节跳过 `42` 只执行 `43`，因 `2/0` 再次失败，再次写入 `error`。
  4. 按第 7.9 节，条目里记的仍是“版本区间 `(1, 43]`”，而第 334 行判定“适用”的条件是“**区间内没有被 KILL 的版本**”——`42` 永远在 `(1, 43]` 区间内且已 `killed`，于是 **43 这次全新的失败会被 `waitForMutation(43)` 和 `system.mutations` 永久忽略**！
- **改法**：
  1. 条目 `error` 不存粗粒度区间 `(来源数据版本, V]`，改为存本次失败尝试**实际执行的变更版本列表 `applied_versions`**（照 SRMT `U:390-392` 的真实做法）。第 1 次失败记 `[42, 43]`（KILL 42 后失效）；第 2 次跳过 42 失败记 `[43]`（不含被 KILL 的版本，正常向 `waitForMutation(43)` 和 `system.mutations` 报错）。
  2. 执行服务本机写完 Keeper 的条目 `error` 后，须同时更新本机内存 `common_entries[part_name]` 并 `state_changed.notify_all()`（因为本机刚分配的条目可能尚未在自己身上挂数据监听，否则本机的 `waitForMutation` 要等 30 秒兜底才醒）。

### R2-M3. 第 7.10 节允许 KILL `DROP COLUMN` / `DROP INDEX` / `DROP PROJECTION`，删后重建同名对象会读出僵尸数据或崩溃
- **涉及**：第 7.10 节（第 339 行）、第 7.13 节、第 16 节 Q10。
- **问题**：
  第 7.10 节目前只拒绝 KILL 带 `RENAME COLUMN` 的变更，认为“只删列、改类型的可以 KILL”。但考虑以下合法操作序列：
  1. 表原有列 `c Int32`，老块 `all_1_1_0`（`metadata_version = 0`）磁盘上存有 `c = 123`。
  2. `ALTER TABLE t DROP COLUMN c`（元数据升至 v1，变更 `42` 带 `DROP_COLUMN c`）。
  3. `KILL MUTATION 42`（第 7.10 节允许）→ 标 `killed=1`，且第 7.7 节在推进指针时视为已做完。
  4. `ALTER TABLE t ADD COLUMN c String`（元数据升至 v2；新列语义应为空串默认值）。
  5. `SELECT c FROM t`：老块 `all_1_1_0` 磁盘上仍留着旧 `c.bin`（`Int32 123`），且第 7.13 节规定读时快照**跳过 `killed`**，导致 `AlterConversions::addMutationCommand`（`MT/AlterConversions.cpp:214-217`）不会把 `c` 放进 `dropped_columns`！查询会直接把已删除的旧列数据当成新列读出来，若旧列为 `String` 新列为 `UInt64` 甚至直接抛 `CANNOT_PARSE_TEXT` 崩溃。
  同理适用于 `DROP INDEX` + `ADD INDEX`、`DROP PROJECTION` + `ADD PROJECTION` 重建同名索引/投影的场景。
- **改法**：
  第 7.10 节与 Q10 改为**拒绝 KILL 所有包含 `isDropOrRename() && !clear` 的不兼容 ALTER 变更**（即 `DROP COLUMN`、`RENAME COLUMN`、`DROP INDEX`、`DROP PROJECTION`、`DROP STATISTICS`）。这些命令均不执行用户表达式，正常不会因数据错误卡死；拒绝 KILL 可彻底消除删后重建同名对象的僵尸数据漏洞（而 `MODIFY COLUMN` 改类型仍可按需允许 KILL）。

### R2-M4. 第 10.4 节 `getMutationsSnapshot` 纳入本地已过期补丁时未检查是否仍持有 pin，会读到已被删 S3 对象的补丁
- **涉及**：第 10.4 节（第 479 行）；对照 `SharedMergeTreeSync.cpp:1364-1378`。
- **问题**：
  第 10.4 节为了保护已拿到老块的查询，让 `getMutationsSnapshot` 除了 Active 补丁外，还加入“本地已过期但还没删本地元数据、版本 > 查询块最小数据版本的补丁”。
  但在第一版代码中，`DataPartState::Outdated` 有两种截然不同的来源：
  1. 正常被 Drop 标记移出工作集：本地元数据删完之前仍持有当前会话的 pin，S3 对象受保护、安全可读；
  2. **会话丢失重连时 `pinWorkingSetParts` 发现补丁已被 `condemned`**（`SharedMergeTreeSync.cpp:1377`）：`removePartsFromWorkingSet` 把该补丁移入 `Outdated`，此时它**没有任何 pin**，其 S3 对象随时可能已被删除（或正被删除）。在 `clearOldLocalParts` 尚未清掉它的本地元数据前，若 `getMutationsSnapshot` 无条件纳入它，新查询会去读已被删的 S3 对象并报错。
- **改法**：
  `getMutationsSnapshot` 纳入 `Outdated` 补丁时，必须同时满足：**该补丁在 `part_ids` 中存在对应 `part_id`，且在 `pins` 中持有当前 `pinned_session_id` 的有效 `Pinned` 占用**。无 pin 的过期补丁一律排除。

---

## 三、建议（6 项）

### R2-S1. 第 6.1 节不必拒绝本地修改 `apply_patches_on_merge` 等设置，避免误伤 stateless 测试与 `ON CLUSTER`
- **涉及**：第 6.1 节（第 175 行）、Q1。
- **原因**：
  1. ClickHouse 的 `ON CLUSTER` 在 `Atomic` 库上本质是在每个节点调用同一个 `StorageSharedMergeTree::alter(...)`（不走 `ZooKeeperMetadataTransaction`），直接拒绝“本地修改”会导致 `ON CLUSTER` 和 72 个单节点 `MODIFY/RESET SETTING` stateless 测试（大量测试直接切换 `apply_patches_on_merge`、`deduplicate_merge_projection_mode`、`lightweight_mutation_projection_mode`）失败。
  2. 第二稿已通过 **M4.4（合并谓词跨补丁防护）+ 产出所需参数固化进条目** 消除了两台服务设置不一致带来的正确性风险（而 `index_granularity` 等建表只读设置已由 26.8 `MergeTreeSettings` 自身拒绝）。
- **建议**：保持照 SRMT 全部本地生效（不单设拒绝表），在条目中固化所需参数 + 合并谓词兜底，仅对这类敏感设置打一条 `LOG_WARNING` 提示运维保持各服务一致。

### R2-S2. 第 7.9 节条目 `error` 写入须做限频防监听风暴，并带副本代检查
- **涉及**：第 7.9 节（第 330–333 行）。
- **原因**：一个永久失败的 `Mutate` 条目按 1–60s 退避持续重试，若每次失败都 `set` 条目，会通过 `get_partition_watch(partition_id)`（`SharedMergeTreeSync.cpp:322`）触发全集群每个服务每次都**重列整个分区**。
- **建议**：
  1. 若本次失败的 `(replica, error_code, error_message, applied_versions)` 与条目现有 `error` 相同（且距上次写入不足如 60 秒），跳过 Keeper `set`；
  2. 写 `error` 用 2-op multi（`CHECK_STAT replicas/<r>` + 带版本 `set` 条目），防止已被移除的旧副本覆写错误字段。

### R2-S3. 第 7.15 节（Q6 最小子集）的 3 处 26.8 落地细节
已核实 26.8 源码（`MutationCommands.h:60-96`、`ASTPartition.cpp:94-179`、`MutateTask.cpp:3789`、`MutationsInterpreter.cpp:269, 338`），**方案可行且无需改官方文件**，落地时注意 3 点：
1. **避免热读路径重复解析 SQL**：26.8 `MutationCommand::ast()` 每次调用都会重新解析 `ast_text`（`MutationCommands.h:60` 明确注释不缓存）。`syncMutationsWithKeeper` 加载 `MutationEntry` 时应一次性解析出 `std::vector<std::optional<String>> command_partition_ids`（与 `entry.commands` 等长）缓存在内存条目里，让 `getOnFlyMutationCommandsForPart` 仅做 O(1) 字符串比对。
2. **正确放行 `IN PARTITION ALL`**：改写时检查 `p->all == true`（`ASTPartition.h:19`），`ALL` 视为全表作用域（缓存为 `std::nullopt`，不调 `getPartitionIDFromQuery`，避免报错）。
3. **复用 `MutationCommand::mutateAst()`**：用 26.8 现成的 `mutateAst()` 将 `ast->partition` 替换为 `value = nullptr, all = false, id = make_intrusive<ASTLiteral>(partition_id)` 的新 `ASTPartition` 再 `commit()`，已核实 `ASTPartition::formatImpl` 和 `MutationCommands::writeText/readText` 完全兼容。

### R2-S4. 第 8.2 节对象借用“超限不分配”会饿死变更，建议改为超限触发重写
- **涉及**：第 8.2 节第 8 条（第 417 行）。
- **分析**：
  - 第二稿的“整文件对象键序列严格相等判定 + `ownedObjects()` 统一入口 + 禁止自借/中间借用者 + 异常保留不确定对象”逻辑严密，不会误删对象，也不会在正常路径泄漏。
  - 但第 8 条说“多操作大小（借用占用数）超限在分配阶段就不分配”有两个问题：一是 `assignMutation` 在内存选块时未读清单，不知借用主人数；二是即使知道，如果不分配，该块的变更就永远卡死。
- **建议**：加载清单时在内存顺手记下每个本地块的 `borrowed_owner_count`（1 个 `size_t`）；若某块借用主人数超过安全上限（如 256）或即将超多操作大小，不是放弃分配，而是在 `Mutate` 条目里标 `force_rewrite`（或先触发合并重写该块）以归零借用链。

### R2-S5. 第 5、6.5、10.3、10.5 节的 5 处实现细节对齐
1. **T4 的 `check /metadata`（§5 第 153 行）**：Keeper `check` 只能判精确版本相等，不支持 `>=`。且 T2 必然同时改 `/mutations` 版本，`check /mutations` 已拦住所有带变更 ALTER；T4 可去掉 `check /metadata`，或明确写成精确 `check /metadata == current_metadata_version`。
2. **T8 断线会话已换也可直接 `tryRemove("/updates/<N>")`（§5 第 157 行）**：Keeper 允许任意会话按路径删除临时节点，且 `N` 永不复用；断线换新会话后直接 `tryRemove("/updates/<N>")` 可立即解除对全表变更/删分区的阻塞，不必干等旧会话超时（30s）。
3. **T2 在 Replicated 库遇 `/mutations` 冲突重试（§5 第 151 行、§6.2 第 6 步）**：`txn->moveOpsTo(metadata_ops)` 只能调一次；若外层因 `/mutations` 冲突重试，须复用已移出的 `metadata_ops`，或在 Replicated 库下直接报 `CANNOT_ASSIGN_ALTER` 交 DDLWorker 重试（照 `StorageReplicatedMergeTree.cpp:10370`）。
4. **§6.5 推迟加载与 v1 `loadMissingParts` 顺序衔接（§6.5 第 219 行）**：v1 `SharedMergeTreeSync.cpp:1105-1160` 是“先 pin 后读清单”。若 `metadata_version` 仅放清单头且要求“不 pin”，须改为先读清单（遇 `ZNONODE` 按已 `condemned` 触发重同步）再 pin；或者同时把 `metadata_version` 放进 `SharedPartEntry`，连清单 GET 都省去。
5. **§10.3 在途合并排除条件 & 补丁同侧条件 & §10.5 补丁标记重跑**：
   - §10.3 在途合并排除写为 `info.max_block >= min_in_flight_N || info.getDataVersion() >= min_in_flight_N` 更严密；
   - §10.3 第 472 行“不应用补丁的合并两块须在现存补丁同侧”在 `canMergeParts` 中务必限定仅在 `!apply_patches_on_merge`（或该补丁不会被本次合并应用）时生效，避免阻断 `apply_patches_on_merge = 1` 的正常合并；
   - §10.5 `loadMissingParts` 加载完新普通块后，若存在被推迟的补丁 Drop 标记，立即重跑一轮 `processDropMarkers`（免等 30s 同步周期）。

### R2-S6. 第 7.12 节末尾被 KILL 变更的清理边界说明
- 若表上只有末尾一批被 KILL 的变更且后续无新变更，老块按第 7.3 节第 2 条不会被选中推进数据版本，按第 7.12 节第 1 条“killed 的也要等所有普通块数据版本 ≥ v”，这批被 KILL 的变更会一直留在 `/mutations` 里（哪怕 `finished_mutations_to_keep = 0`）。这不影响正确性，但若测试预期 `finished_mutations_to_keep = 0` 时被 KILL 变更能被清理，可放宽为：对 `killed=1` 的版本，只要**没有未产出 `Mutate` 条目覆盖该版本**且全部活跃副本指针 `≥ v`，即可按顺序清理并推进水位。

---

## 四、无问题

1. **T1/T2/T3 元数据与变更互锁**：T3 建变更带 `check /metadata`、T1/T2 带 `check /mutations`（或带版本 `set /mutations`）、`op_id` 身份核对替代文本猜测、去重合并条目记 `metadata_version`、`/incompatible_alter` 未读拒提交、版本/指针上报串行单调且带 `CHECK_STAT replicas/<r>`，均严密无漏洞。
2. **KILL 标记 + `/mutations_cleaned_up` 水位 + 未产出看来源**：彻底解决了“重连误判 KILL”、“已分配当做完”、“清理后 `=2` 等待误判不活跃副本完成”、“保留 K 个已完成变更”的全部问题，且对齐官方 `system.mutations.is_killed` 列（已核实 26.8 OSS `StorageSystemMutations.cpp:263` 原生支持该列）。
3. **整文件对象借用（§8.2）**：按文件对象键序列完全一致判定、统一 `ownedObjects()`、去重主人、只对 `Mutate` 读来源清单、删表只删自有对象、借用主人不占清理上限、零自有对象保留待定记录，设计稳健简洁。
4. **轻量更新块号与删分区协议（§10.2、§10.3、§10.5）**：补丁第 5 段存 N、T9 批量分物理块号、多 chunk 攒到 `onFinish` 一次提交、建表建 `/lightweight_updates`、删分区在 `commit_mutex` 外等在途更新且先取 `/updates` 版本再列分区并同步退役补丁分区、T9 `check /metadata` 版本，均已正确闭环。
5. **投影与清单格式 2（§11）**：路径全量校验、`materialize` 事务建子目录、写入兜底递归遍历、`optimize` 查 `deduplicate_merge_projection_mode`、`/protocol = 2` 防混跑，清晰完整。

---

## 五、剩余待定问题倾向（含 Q6 复核）

| 编号 | 倾向 | 理由 |
|---|---|---|
| **Q1** | **只改本服务（照 SRMT），但建议取消对 `apply_patches_on_merge` 等设置的本地拒绝（见 R2-S1）** | 既保持与库层不重复，又避免破坏单节点 stateless 测试和 `Atomic` 库上的 `ON CLUSTER`；多副本一致性风险已由条目固化和合并谓词兜底覆盖。 |
| **Q6** | **接受第 2 稿核实结论，赞同在本类内实现官方修复最小子集（约 150 行，不改官方文件）** | 核实确凿：全局编号批量变更下，`CLEAR COLUMN … IN PARTITION` 待做时会通过 `AlterConversions` 被后续变更永久写坏其他分区的存储数据，第 1 轮“照 26.8 现状”确实不可接受。同时已核实 26.8 具备 `MutationCommand::mutateAst()` 与 `ASTPartition` `ID` 序列化支持，完全可在我们类内无侵入实现（注意按 R2-S3 缓存解析结果和放行 `ALL`）。 |
| **Q7** | **赞同改为写入未产出 `Mutate` 条目、删 `/mutation_errors`** | 零额外节点、自动随条目生命周期清理、天然复用 R2 监听；按 **R2-M2** 改记 `applied_versions` 并按 **R2-S2** 限频后无缺陷。 |
| **Q9** | **强烈赞同推荐的弱语义（取消信号，在途结果可发布）** | 与官方 Cloud `is_killed` 语义一致，实现简洁，避免强语义的复杂版本判定与无效重算。 |
| **Q10** | **赞同拒绝 KILL，但范围须按 R2-M3 扩大至全部 `isDropOrRename() && !clear`** | 仅拒 `RENAME COLUMN` 不足以阻止 `DROP COLUMN/INDEX/PROJECTION` 被 KILL 后重建同名对象读出僵尸数据或崩溃；全部不兼容 ALTER 变更均不跑用户表达式，统一拒绝 KILL 既安全又无可用性损失。 |
| **Q2–Q5、Q8** | **维持一致，无异议** | 整文件借用、A4 不合并补丁、顺序 `A1→A2→A3→A5→A4`、不兼容旧表（加 `/protocol = 2`）、照官方截止时间 + 清理水位，均已收敛。 |
