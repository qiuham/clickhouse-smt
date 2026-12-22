# 线 A：改表结构、数据变更、轻量删除和更新、投影 方案（第二稿，2026-12-16）

状态：第二稿。按第 1 轮外审（`review-openai-line-a-1.md`，下记 O1-n；`review-agy-line-a-1.md`，下记 A1-Mn、A1-Sn）修改。只是方案：没有改代码、没有编译、没有跑测试。
处理结果见第 17 节。第 16 节的待定问题等用户定。
分支：`smt-v1`（`ClickHouse-v1`）。基于第一版方案（`2026-12-16-smt-v1-design-r3.md` + `r4-delta.md`，下记“第一版”）。

## 0. 结论

实施顺序改为 **A1 → A2 → A3 → A5 → A4**（两家审查一致）。每步单独可测。

| 步 | 内容 | 新入选的官方 stateless 测试（累计，约数；未跑） |
|---|---|---|
| A1 | 表结构 ALTER、元数据版本、本地设置和注释 | 与 A2 合计 514 |
| A2 | 数据变更、`KILL MUTATION`、`system.mutations`、对象借用、`IN PARTITION` 固定分区 | 514 |
| A3 | 轻量删除（`DELETE FROM`，默认按变更执行） | 约 583 |
| A5 | 投影 | 约 775 |
| A4 | 轻量更新（补丁块） | 863 |

主要决定：

1. **协调照 SRMT**：元数据版本 = `/metadata` 节点数据版本；变更版本 = 全表 `block_number` 分到的编号；带变更的 ALTER 一个事务提交。
2. **变更执行照第一版合并**：Keeper 里分配 `Mutate` 条目，一个服务产出，按版本发布，可接管。
3. **硬链接 → 对象借用**：只承认和来源文件“对象键序列完全相同”的整文件借用；借用者在主人的 `/pins/<主人>` 下放持久子节点。
4. **KILL 是标记，不是删除**：`/mutations/<v>` 里写 `killed`，到清理时才删；清理推进水位 `/mutations_cleaned_up`。任何时候都不再从公共集合反推“为什么没了”。
5. **失败信息写在未产出的 `Mutate` 条目里**，复用第一版对未产出条目的数据监听。
6. **`IN PARTITION`**：26.8 有已知问题，会把错误值写进存储。推荐在我们自己的文件里做官方修复的最小子集（建变更时固定分区 ID、我们的快照按分区过滤），不改官方文件（第 7.15 节）。
7. **轻量更新**：先占编号 N（临时节点 `/updates/<N>`），提交时再为每个补丁块分物理块号；N 只作补丁的数据版本。所有合并、变更、删分区都避开在途更新；变更和应用补丁的合并要先确认补丁已到齐（`/updates` 版本栅栏）。
8. **表设置、注释只改本服务**（照 SRMT）；影响行语义的设置要求各服务一致，变更、合并把需要的参数固定在条目里（第 6.1 节）。

估计新增代码约 5600 行 C++（第 15 节），测试脚本约 900 行。

---

## 1. 叫法（一个词一个意思）

| 叫法 | 意思 | 例子 |
|---|---|---|
| 数据块 | MergeTree 的一个 part | `all_1_5_1` |
| 普通块、补丁块 | 普通数据块；轻量更新写出的块（分区名以 `patch-` 开头） | `patch-ab12-all_61_61_0_57` |
| 公共集合 | Keeper `/parts` 下全表共用的数据块集合（第一版） | |
| 工作集 | 一个服务本地已加载、可查询的数据块（第一版） | |
| 元数据版本 | 表结构的版本号 = `/metadata` 节点的数据版本 | 建表 0，第一次 ALTER 后 1 |
| 块的元数据版本 | 写这个块时用的元数据版本；块里 `metadata_version.txt`，清单头也记一份 | |
| 变更 | `ALTER UPDATE/DELETE`、`MATERIALIZE …`、ALTER 带出的重写；存在 `/mutations/<版本>` | `/mutations/0000000042` |
| 变更版本 | 建变更时从 `block_number` 分到的编号 | 42 |
| 数据版本 | 块已包含到哪个版本：块名第 5 段，没有时取最小块号（官方 `getDataVersion`） | `all_1_5_1_42` 是 42 |
| 未产出条目 | `part_id` 为空的 `Merge` 或 `Mutate` 条目 | |
| 变更条目 | 类型 `Mutate` 的条目：把一个来源块做成变更后的块 | `all_1_5_1` → `all_1_5_1_42` |
| 不兼容 ALTER | 删除或改名列、索引、投影 | `DROP COLUMN c` |
| 轻量删除 | `DELETE FROM` | |
| 轻量更新 | `UPDATE t SET …`，写补丁块 | |
| 补丁版本 | 补丁块的数据版本 = 它的第 5 段 = 占号 N | 57 |
| 在途更新 | 已占号、补丁还没提交的轻量更新；Keeper 临时节点 `/updates/<N>` | `/updates/0000000057` |
| 补丁栅栏 | 本服务“已确认补丁到齐”的 `/updates` 版本 | |
| 对象主人、借用、借用占用 | 第一个写出某对象的块；文件用了别的块的对象；主人 `/pins/<主人>` 下的持久子节点 `ref-<借用者>` | `/pins/P1/ref-P2` |
| 产出、发布、接管 | 第一版合并的三个动作 | |
| 清理水位 | `/mutations_cleaned_up` 的值：小于等于它的变更都已被清理删掉 | |

来源标记：
- `SRMT U/M/C/P/T/H:行号`：PR #136245 最新源码 `official-sources/srmt-pr136245-c88c9d9/src/Storages/`。U = `…Mutations.cpp`，M = `…Merges.cpp`，C = `StorageSimpleReplicatedMergeTree.cpp`，P = `…Partitions.cpp`，T = `SimpleReplicatedMergeMutateTask.cpp`，H = `.h`。`notes-srmt-protocol.md` 的行号是旧 head，和这里不同。
- `官方 F-web-n`、`F-local-n`：`official-sources/{web,local}/00-index.md` 的事实编号；`官方 web/04:142` 指文件行号。
- `26.8`：`ClickHouse-v1` 里官方代码已有的行为（`S/` = `src/Storages/`，`MT/` = `src/Storages/MergeTree/`，`V/` = `src/Storages/SharedMergeTree/`）。
- `我们（共享存储）`：SRMT 和官方资料都没有、因共享一份数据而新定的规则。
- `O1-n`、`A1-Mn`：本轮审查意见。

---

## 2. 和 SRMT、官方的差别

| 事情 | SRMT | 官方 SMT（公开资料） | 我们 |
|---|---|---|---|
| 变更的执行 | 每个副本自己做（H:115-119） | “显式触发、异步执行的合并”（F-web-34） | 一个服务做，按版本发布 |
| 非确定性变更 | 拒绝（U:1163-1171） | 允许（F-local-27） | 允许（26.8 只检查名字以 `Replicated` 开头的引擎，`MutationsInterpreter.cpp:2653`）。只承诺“一个结果可见”；接管会重算，同一变更在不同块上的取值也可能不同（O1 建议） |
| 变更版本 | 全表一个编号 | 按受影响分区分号（`allocateBlockNumbersInAffectedPartitions`，F-web-68；算法未公开） | 全表一个编号。代价：`IN PARTITION` 变更也会给其他分区的块做整块克隆（A1-S5.1，已知限制） |
| 块元数据版本 | `metadata_version.txt` | 存在块属性里，不写文件（`web/62:800`） | 用文件 + 清单头。存储格式**不**和 Cloud 一致 |
| KILL | 删条目（U:771-801） | `system.mutations.is_killed` 只在 Cloud 有，`is_killed=1, is_done=0` 可以长期存在（`S/System/StorageSystemMutations.cpp:107-111`） | 标记 `killed`，清理时才删 |
| 硬链接 | 各副本本地盘 | 盘元数据在 Keeper（推断有引用计数） | 对象借用（第 8 节） |
| 表设置、注释 | 只改本副本（U:1058-1086） | Shared Catalog 同步建表语句（F-local-35）；`ON LOCAL GROUP` 覆盖（`web/15:77-91`） | 只改本服务（待定 Q1） |
| 轻量更新 | 不支持（U:425-428） | 支持（F-web-51） | 支持（A4） |
| 停合并时的变更 | 不分配（C:2867-2868） | 不分配（F-local-26） | 不分配 |
| `*_sync = 3` | 只等活跃副本 | SMT 专有：只等活跃副本（F-web-70） | 同 |
| 不活跃副本挡变更清理 | 一直挡（U:839-877） | 挡 `shared_merge_tree_inactive_replica_cutoff_seconds`（F-web-37） | 照官方（第 7.12 节） |
| `SYNC REPLICA` | 等缺块 | 不等元数据变更（F-local-14）；`LIGHTWEIGHT` 从 Keeper 取元数据（`web/04:144`） | 取元数据并尝试应用（拿不到锁不等），不等变更（第 6.6 节） |

---

## 3. Keeper 新增节点

| 节点 | 类型 | 值 | 谁建、谁改、谁删 | 来源 |
|---|---|---|---|---|
| `/incompatible_alter` | 持久 | 最近一次不兼容 ALTER 的元数据版本，初值 `0` | 建表建；T1、T2 改 | SRMT C:492、U:1216-1220 |
| `/mutations` | 持久 | 空；数据版本在建变更、KILL、清理时改 | 建表建 | SRMT U:488-491 |
| `/mutations/<%010d v>` | 持久 | 变更条目：SRMT 的字段（U:87-105）+ `op_id` + `killed`（0/1）；命令里的分区已固定成 ID（第 7.15 节） | T2、T3 建；KILL 改 `killed`；清理删 | SRMT + 我们（O1-3、O1-5、O1-9） |
| `/mutations_cleaned_up` | 持久 | 清理水位，初值 `0` | 建表建；清理事务单调改大 | 我们（A1-M6） |
| `/updates` | 持久 | 空；数据版本在占号、提交补丁、撤销占号时改 | 建表建 | 我们 |
| `/updates/<%010d N>` | **临时** | 发起服务、`op_id` | T8 建；T9 或撤销时删；会话**到期**才自动消失 | 我们 |
| `/lightweight_updates`、`/lightweight_updates/in_progress` | 持久 | 空 | 建表建；26.8 `getLockForLightweightUpdateInKeeper` 要求它们已存在 | 26.8 `PatchPartsLock.cpp:55,90`、`StorageReplicatedMergeTree.cpp:1027-1028`（A1-M3、O1-7） |
| `/pins/<主人>/ref-<借用者>` | 持久 | 空 | T5 建；借用者回收时删 | 我们 |
| `/protocol` | 持久 | 协议版本 `2` | 建表建；启动时不等于本二进制支持的版本就拒绝 | 我们（O1-10） |
| `replicas/<r>/metadata_version` | 持久 | 已应用的元数据版本 | 建登记时写**实际匹配的**版本；应用 ALTER 后改 | SRMT C:594-606（O1-2、A1-M7） |
| `replicas/<r>/mutation_pointer` | 持久 | 本服务做完的最后一个变更版本，初值空 | 建登记时建；本服务改 | SRMT U:344-346 |

删掉第一稿的 `/mutation_errors`（第 7.9 节）。

条目（`SharedPartEntry`，格式号升到 2，O1-10）：
- 新类型 `Mutate`：`source_parts`、`source_part_ids` 各一个；`mutations_version`（分配时 `/mutations` 版本）；`updates_version`（分配时的补丁栅栏，A1-M1）；`part_type`、`storage_type`；`part_id` 空 = 未产出（SRMT M:499-507 + 第一版）。
- `Merge` 加：`metadata_version`（分配者的元数据版本，O1-1）；`updates_version`；`patch_parts`、`patch_part_ids`（A4）。
- 未产出条目加失败字段 `error`：服务、尝试编号、时间、错误码、涉及的变更版本区间、原因（截断到 4 KB）（O1-4）。

清单（`SharedPartManifest`，格式 2）：
- 头部加 `metadata_version`（A1-M7、O1-2）。
- 文件名只允许 `<名>` 或 `<名>.proj/<名>`；文件行加可选 `owner <part_id>`（第 8 节、第 11 节）。

---

## 4. 每个服务内存里新增的状态（都在 `state_mutex` 下）

| 状态 | 意思 | 来源 |
|---|---|---|
| `mutations`：版本 → 条目 + 本地状态 | `parts_are_synced`、`is_done`、`is_killed`、`finish_time` | SRMT H:284-313 + 我们 |
| `removed_mutations` | 被清理删掉、本地还有更老块在被查询用的变更 | SRMT U:820-837 |
| `mutations_node_version`、`cleaned_up_watermark` | `/mutations` 数据版本、清理水位 | SRMT U:272 + 我们 |
| `mutations_being_created` | 本服务正在建的变更 | SRMT U:507-526 |
| `mutation_pointer_in_keeper` | 已写进 Keeper 的指针 | SRMT U:338-350 |
| `last_incompatible_alter_metadata_version`、`incompatible_alter_node_version` | 初值“未读”（无效值），未读时拒绝提交 | SRMT U:1400-1417（O1-2） |
| `reported_metadata_version` | 已写进 Keeper 的元数据版本 | SRMT U:1385-1398 |
| `in_flight_updates`、`updates_node_version` | 已知在途更新编号、`/updates` 版本 | 我们 |
| `patches_synced_version` | 补丁栅栏（第 10.3 节） | 我们（A1-M1、O1-6） |
| `postponed_by_metadata` | 因元数据版本太新而推迟加载的块 | 我们（第 6.5 节） |

同步顺序照 SRMT C:1556-1590：变更列表 → 元数据（应用后再读一次变更列表，U:1367-1370）→ 在途更新 → 分区 → 补丁栅栏。
监听：`/mutations` 子节点和数据、`/metadata` 数据、`/updates` 子节点和数据；未产出条目的数据监听（第一版 R2）同时覆盖 `Mutate`。

---

## 5. 事务一览

所有事务走第一版 `commitTransaction`：在 `commit_mutex` 下，带 `CHECK_STAT replicas/<r>`（副本代）和 `set last_commit = op_id`（带版本）。
新增 `TransactionKind`：`Alter`、`MutationCreation`、`MutationAssignment`、`Kill`、`MutationCleanup`、`UpdateAllocation`、`PatchCommit`。

`commitTransaction` 要改两处（A1-M7.3）：
- 多一个可选的“身份核对”回调：`resolveCommit` 判到 `NotCommittedOrCollected` 时调用它；回调能证明“本次提交过”才算成功，否则返回 `UNKNOWN_STATUS`（现在 `V/SharedMergeTreeCommit.cpp:536-543` 直接抛错）。
- 故障点 `smt_commit_write_zk_fail_*` 按种类分流（现在 `Commit.cpp:366` 对所有非分配事务都注入）。
- 断线判定后需要再访问 Keeper 的调用者，重新 `getZooKeeper()`，不复用旧连接。

块号冲突时 `commitTransaction` 会重调 `make_requests`。下面每个事务的版本检查都放在 `make_requests` 里，每次重试都带上，**不能**因换了块号就跳过（O1-1）。

| 事务 | 操作（一个多操作） | 版本检查 | 确定没提交 | 断线、结果不确定 |
|---|---|---|---|---|
| T1 只改元数据的 ALTER | `set /metadata`（带版本）；`set /columns`；不兼容时 `set /incompatible_alter`；需要依赖检查时 `check /mutations` 版本 | `/metadata`、`/mutations` | `/metadata` 冲突 → `CANNOT_ASSIGN_ALTER` 可重试；`/mutations` 冲突 → 重读变更、重查依赖再试（O1-1） | `last_commit` 判不出 → `UNKNOWN_STATUS`。不再凭 `/metadata` 文本相同判成功（O1-5） |
| T2 带变更的 ALTER | T1 + 分 1 个编号 N + `set /mutations ""`（**带版本**）+ `create /mutations/<N>`（条目含 `op_id`） | `/metadata`、`/mutations`、`block_number` | 同 T1 | 身份核对：`/mutations/<N>` 在且 `op_id` 相同 → 成功；否则 `UNKNOWN_STATUS`。提交后同步失败 → 报“变更 N 已建好，不要重跑”（SRMT U:528-547） |
| T3 建变更 | 分 1 个编号 N + `set /mutations ""`（-1）+ `create /mutations/<N>` + `check /metadata`（分析命令时的版本） | `/metadata`、`block_number` | `/metadata` 冲突 → 按新结构重新分析命令再试（O1-1） | 同 T2 |
| T4 分配变更 | 按版本删来源条目；建 `Mutate` 条目；`check /mutations`；`check /updates`；`check /metadata`（≥ 本服务版本用的那个） | 来源条目、`/mutations`、`/updates` | 重读分区、变更、在途更新，本轮放弃 | 不判定（第一版合并分配） |
| T5 发布 | 第一版合并发布 + 每个**去重后的**主人一个 `create /pins/<主人>/ref-<id>` | 结果条目版本；主人 `/pins/<主人>` 必须在 | 第一版 R3；删本次**自己的**对象 | 第一版 R3；待定记录只列自己的对象，零个时也写 `(part_id, {})`（A1-S1.6） |
| T6 KILL | `set /mutations/<v>`（`killed = 1`，带版本）；`set /mutations ""`（-1） | 条目版本 | 条目版本冲突 → 重读再试；不在 → 找不到 | 重试同一操作（幂等：已是 `killed` 就算成功） |
| T7 清理旧变更 | 每个版本 `remove /mutations/<v>`（带版本）；`set /mutations_cleaned_up = 最大 v`（带版本）；`set /mutations ""` | 条目版本、水位版本 | 下轮再来 | 下轮再来（重读后看水位） |
| T8 占编号 | 分 1 个编号 N；`create /updates/<N>`（临时）；`set /updates ""`（-1） | `block_number` | 块号冲突重来（同一会话内） | 判定已提交 → 用**同一会话**删 `/updates/<N>`，报可重试；会话已换 → 节点随旧会话到期消失，报可重试（A1-M3、O1-5） |
| T9 提交补丁 | 分 K 个物理块号（K = 补丁块数）；每块建条目、清单、`/pins`、占用；`remove /updates/<N>`（版本 0）；`set /updates ""`；`check /metadata`（读数据时的版本） | `block_number`、`/updates/<N>`、`/metadata` | `/updates/<N>` 不在 → 会话断过，删私有对象，报可重试；`/metadata` 冲突 → `METADATA_MISMATCH`，删 `/updates/<N>` 和私有对象 | **可能已提交**：照写入走 `last_commit` 和清单判定；判不出就保留待定记录和对象，报 `UNKNOWN_STATUS`，不要求重跑（O1-5） |
| T10 写入（改） | 第一版写入 + `check /incompatible_alter` 版本 | 同上 | `METADATA_MISMATCH` | 同第一版 |
| T11 删分区、TRUNCATE（改） | 第一版删除 + `check /updates` 版本 + 原分区对应的全部补丁分区一起退役 | 同上 | 重列重试 | 同第一版 |

T9 的块号规则照 26.8 `StorageMergeTree::fillNewPartName`（`S/StorageMergeTree.cpp:3746-3754`）：每个补丁块一个新块号，第 5 段 = N（`MT/MergeTreeDataWriter.cpp:741-744`）。例：N = 57，两个补丁块名为 `patch-ab12-all_61_61_0_57`、`patch-ab12-all_62_62_0_57`。

全表块号是 `Int64`，块名第 5 段按 `UInt32` 解析（`MT/MergeTreePartInfo.cpp:105-123`）。建变更、占号前检查 N < 2^32，超了拒绝（O1 建议）。

---

## 6. ALTER 改结构（A1）

### 6.1 分类

| 类别 | 例子 | 做法 | 来源 |
|---|---|---|---|
| 只改本服务 | `MODIFY COMMENT`；只影响本服务调度的设置（合并线程、回收时间等） | 改本地元数据和本地建表语句 | SRMT U:1058-1086（Q1） |
| 必须全服务一致的设置 | 影响行语义或块内容的设置：`apply_patches_on_merge`、`deduplicate_merge_projection_mode`、`lightweight_mutation_projection_mode`、`index_granularity` 等 | 第一步拒绝本地修改，提示用 `ON CLUSTER` 或 Replicated 库；需要的值在分配时写进条目，产出者按条目做 | 我们（O1 建议 Q1、A1-M4.4） |
| 只改元数据 | `ADD COLUMN`、改默认值、`COMMENT COLUMN`、`ADD INDEX`、`ADD PROJECTION`、`MODIFY TTL`（不物化） | T1 | SRMT U:1245-1251 |
| 改元数据 + 变更 | `DROP/RENAME COLUMN`、改列类型、`DROP INDEX/PROJECTION`、`MODIFY TTL`（物化） | T2 | SRMT U:1252-1305 |
| 只有变更 | `ALTER UPDATE/DELETE`、`MATERIALIZE …`、`CLEAR …`、`APPLY PATCHES` | T3 | SRMT U:430-505 |
| 拒绝 | `TTL … TO DISK/VOLUME`、改存储策略、建表时才能定的设置 | 26.8 检查 + 我们的拒绝表 | 第一版 §1 |

“必须一致的设置”的清单实现时按 `MergeTreeSettings.cpp` 逐项定，先保守（不确定就当必须一致）。

### 6.2 发起服务（照 SRMT U:1021-1330）

1. 算新元数据；检查设置和语句大小（U:1030-1056）。
2. 只改本服务的命令：改本地，结束。
3. 同步变更列表和元数据（U:1103-1109）；版本变了 → `CANNOT_ASSIGN_ALTER`（U:1111-1114）。
4. 删、改名：检查不影响未完成的变更（U:1116-1121），记下这时的 `/mutations` 版本，T1、T2 带上（O1-1）。
5. 算 Keeper 新文本（U:1123-1157）；带变更时读 ALTER 前的元数据（U:1271-1275）；命令里的分区固定成 ID（第 7.15 节）。
6. 发 T1 或 T2。块号冲突重试时操作模板复用，Replicated 库的 `moveOpsTo` 只调一次（O1-1，SRMT U:1222-1231、U:1287）。
7. 成功后本服务立即应用（`alter_lock_is_held = true`，U:1307-1311），然后 `alter_sync` 等待。

26.8 的 `IStorage::alter` 只有 3 个参数，没有 `ddl_guard`（`S/IStorage.h:557`），不搬 SRMT 的 `ddl_guard.reset()`（A1-M7.4）。

### 6.3 其他服务应用元数据（照 SRMT U:1332-1383、U:1490-1616）

1. `/metadata` 监听触发；读 `/metadata`（带版本）、`/columns`，再读 `/metadata` 确认版本没变（U:1355-1365）。
2. 先读变更列表（U:1367-1370）。
3. 拿 DDL、表、ALTER 锁，各等 100 毫秒；拿不到 → 1 秒后重试，不进第一版的指数退避（A1-M7.2）。
4. `database->alterTable`（U:1561-1581）。
5. 写 `replicas/<r>/metadata_version`：在 `metadata_version_mutex` 下串行、单调，事务带 `CHECK_STAT replicas/<r>`（副本代），旧会话写不到同名新登记（O1-2）。失败下次补写（U:1585-1600）。
6. 读 `/incompatible_alter`；只在本服务已应用对应版本后更新那一对值（U:1400-1417）。
7. 清 `postponed_by_metadata` 里版本已够的块，立即触发同步（A1-M7.2）。

### 6.4 写入的检查（照 SRMT P:154-170、P:330-334）

- `incompatible_alter_node_version` 未读 → 拒绝提交，报可重试（O1-2）。
- 写入用的元数据版本 < `last_incompatible_alter_metadata_version` → `METADATA_MISMATCH`。
- 提交带 `check /incompatible_alter` 精确版本。

### 6.5 块的元数据版本

| 规则 | 来源 |
|---|---|
| 合并、变更的来源块元数据版本比本服务新 → 不选 | SRMT M:117-120、M:440-442、T:205-213 |
| 合并、变更用“截至结果数据版本的元数据”，并且不早于任一来源、不超过本服务已应用版本 | SRMT U:1444-1488、T:222、T:314 |
| 带去重的合并：分配时记 `metadata_version`；产出者本地版本 < 它 → 不产出，先追元数据；不同于当前元数据时不分配 | SRMT M:310-320 + 我们（O1-1） |
| 变更命令的最大 `alter version` 比本服务新 → 不执行（接管同样） | SRMT T:303-309 |
| **加载前判断**：清单头的 `metadata_version` 比本服务新 → 不 pin、不建本地目录，放进 `postponed_by_metadata`；来源块照常可读 | 我们（O1-2、A1-M7.2） |
| 加载后核对：块里 `metadata_version.txt` 必须等于清单头，否则当清单坏 | 我们 |

### 6.6 `alter_sync` 和 `SYNC REPLICA`

| 值 | 行为（照 SRMT U:1318-1329、U:1618-1672） |
|---|---|
| 0 | 不等 |
| 1 | 等本服务应用；有变更再等变更在本服务做完 |
| 2 | 等开始时登记的全部服务（按副本代识别，同名重建的不算旧服务，SRMT U:597-602）`metadata_version` ≥ 新版本；有变更再按 `mutations_sync = 2` 等 |
| 3 | 只等活跃服务（F-web-70） |

`SYNC REPLICA`：三种模式都先读 `/metadata` 和变更列表，**尝试**应用元数据（拿不到锁不等），再照第一版等数据块；不等变更做完。官方：不等元数据变更（F-local-14）；`LIGHTWEIGHT` 让副本从 Keeper 取元数据（`web/04:144`）。（O1 建议）

### 6.7 启动、新登记和停机的服务

- **新登记**（照 SRMT C:594-606）：读 `/metadata` 的数据版本和内容；本地结构等于 Keeper 时，`replicas/<r>/metadata_version` 写这个版本，内存元数据版本也设成它；登记事务带 `check /metadata` 数据版本（不只查创建代）。不等时按 Keeper 应用（O1-2、A1-M7.1）。第一版 `S/StorageSharedMergeTree.cpp:469-519` 要改。
- **重启**（照 SRMT C:1349-1360、C:1395-1415）：先从 `replicas/<r>/metadata_version` 恢复内存版本和 `reported_metadata_version`；等于 `/metadata` 版本 → 比对本地结构；不等 → 应用 Keeper 元数据。
- **可读门槛**：`isWorkingSetComplete` 再加三条：本地元数据版本 = 最后读到的 `/metadata` 版本；变更列表已同步；`postponed_by_metadata` 为空（O1-2）。重连后同样。
- 停机的服务不挡变更执行；只挡变更清理（有截止，第 7.12 节）和删除标记的删除（第一版，无截止，A1-S5.2：长期下线要 `SYSTEM DROP REPLICA`）。

### 6.8 第一版的表

不兼容，测试环境停全部服务重建（Q5）。新建表写 `/protocol = 2`；新二进制遇到没有 `/protocol` 的表拒绝启动；旧二进制无法识别新表，部署文档写明禁止混跑和降级（O1-10）。

---

## 7. 数据变更（A2）

### 7.1 建变更（照 SRMT U:430-505）

1. `assertCanWrite`；`delayMutationOrThrowIfNeeded`。
2. 拿 ALTER 锁（U:449-455）；记下分析命令时的元数据版本。
3. 分区固定成 ID（第 7.15 节）。
4. T3。N = 变更版本。
5. 同步变更列表；失败 → 报“变更 N 已建好，不要重跑，看 system.mutations”（U:528-547）。只经 Keeper 列表进内存（U:530-532）；重列全部分区（U:564-566）。
6. `mutations_sync > 0` → 等（第 7.8 节）。

### 7.2 同步变更列表

照 SRMT U:147-284，改“消失”的判断（A1-M6、O1-3）：
- 读到 `killed = 1` → 本地标 `is_killed`，取消本地正在做的这些版本，清掉错误里涉及它的部分（SRMT U:233-282）。
- 某版本 v 从 Keeper 消失：
  - v ≤ 清理水位，且本地见过它“做完”或 `killed` → 按它最后的状态处理：做完的进 `removed_mutations`；killed 的直接忘掉。
  - v ≤ 清理水位，但本地没见过最终状态（断线期间被清理）→ 记为“状态未知”：不进 `removed_mutations`，等待它的查询报 `UNFINISHED`“变更状态未知，看 system.mutations”。
  - v > 清理水位 → 不可能（KILL 不删条目）；记错误日志，按状态未知处理。
- 不再用公共集合反推。

### 7.3 分配（照 SRMT M:399-540）

顺序照 SRMT C:2860-2903：先接管、继续未产出条目，再分配新合并，没分到合并才分配变更。停合并不分配变更（F-local-26）。

选块（`state_mutex` 下，不读 Keeper）：
1. 公共集合里已产出、本地在工作集、身份相同的**普通块**（26.8 `getDataPartsVectorForInternalUsage()` 默认只取普通块，`MT/MergeTreeData.cpp:10569-10572`）。
2. 之后有未 KILL 的变更；大小不超过上限（SRMT M:417-438）；元数据版本不比本服务新（M:440-442）。
3. 一次多做几个变更的停止条件照 SRMT M:444-484。跳过 `killed` 的版本。
4. 目标版本 V 之前不能有在途更新 N < V。
5. **补丁栅栏**：`patches_synced_version == updates_node_version`，且这个原分区数据版本 < V 的补丁块都在工作集（第 10.3 节，A1-M1、O1-6）。条目记 `updates_version`。

T4 成功后内存里用结果替换来源。

### 7.4 执行（只在一个服务上）

- 第一版 `SharedMergeTreeMergeTask` 扩成合并或变更任务（照 SRMT T:200-340）。
- 开始前检查：`mutations_node_version ≥ entry.mutations_version`（SRMT C:3158-3172）；`patches_synced_version ≥ entry.updates_version` 且该分区 < V 的补丁都在工作集；元数据够新。不满足 → `ABORTED`，触发同步，稍后再来。
- 命令：`getMutationCommands(来源数据版本, V)`，跳过 `killed`（SRMT U:353-378）。全部被跳过 → 整块克隆（26.8 `MT/MutateTask.cpp:4225-4228`，保留来源元数据版本）。
- `time_of_mutation` 用条目的 `create_time`，接管者结果相同（SRMT T:339，A1-S4.2）。
- 失败：写进条目的 `error`（第 7.9 节），第一版退避 1–60 秒重试。

### 7.5 发布

第一版合并发布（R1、R3），加两件事：
1. 只对 `Mutate` 读来源清单（一个来源，一次读），按第 8 节判定借用。26.8 里只有 `MutateTask` 做硬链接（`createHardLinkFrom` 只在 `MT/MutateTask.cpp` 调用，A1-S1.3 已核实），合并不读来源清单。
2. T5 建借用占用。

KILL 的语义（O1-3，选“弱语义”，和 Cloud `is_killed` 说明一致）：
- KILL 是取消信号。已发布的块保持；**在途**任务算完了可以照常发布，即使结果里含被 KILL 的命令。
- 之后新分配、新接管的任务不带被 KILL 的命令。
- 文档写明：KILL 之后仍可能有块带着这个变更出现。

### 7.6 接管

条件同第一版合并。外加第 7.4 节的三个检查。两台同时做：按版本发布，后到的删自己的对象。

### 7.7 “在本服务做完”和 `mutation_pointer`

改自 SRMT U:286-351（O1-3、A1-M4.3）。变更 v 在本服务做完要同时满足：
- `parts_are_synced`，且最后一次全量同步成功；有读失败的条目 → 不推进。
- 公共集合每个**普通**项：已产出的看块的数据版本 ≥ v；**未产出的看它每个来源的数据版本** ≥ v（不看目标名）。删除标记、补丁块不计。
- 工作集里普通块的数据版本 ≥ v；没有“缺、本地也没有来源”的块落在 v 之前。
- 被 KILL 的版本在推进指针时视为已做完（否则永远卡住后面的版本）。

指针在 `pointer_mutex` 下单调写，事务带 `CHECK_STAT replicas/<r>`（O1-2）。

### 7.8 等待（`mutations_sync`、`alter_sync`）

| 值 | 行为 |
|---|---|
| 0 | 不等 |
| 1 | 等 v 在本服务做完 |
| 2 | 再等开始时登记的全部服务（按副本代识别）的指针 ≥ v；不活跃的等到超时报 `UNFINISHED` |
| 3 | 只等活跃服务 |

报错：
- v 被 KILL → `UNFINISHED`“被 KILL”。
- v 之前（含）有未做完的变更，有**适用的**失败记录（第 7.9 节）→ `UNFINISHED` 带原因（SRMT U:623-635）。
- `=2` 等待期间 v 被清理（水位 ≥ v）：说明活跃服务都已做完；不活跃的服务仍要追到 v 或超时，不能把节点消失当作它们做完（O1-3）。不活跃服务的指针 < v 时，继续按它的指针等。
- 错误、KILL、做完都要唤醒等待者（O1-4）。

### 7.9 失败信息（我们，共享存储；O1-4、A1-M5）

- 执行失败：按条目版本 `set` 结果条目，写 `error`（服务、尝试编号、时间、错误码、版本区间 `(来源数据版本, V]`、原因）。条目已发布或不在 → 不写。
- 写 `error` 会改条目版本；发布时 `ZBADVERSION` 且 `part_id` 仍空 → 用新版本重试（第一版 R3 已有）。
- 发布的条目文本不带 `error`（成功即清空）。
- 各服务靠第一版对未产出条目的数据监听收到变化（R2），并唤醒等待者。
- “适用”的判断：条目仍是未产出的 `Mutate`；它的区间包含等待的 v（或 v 之前未做完的版本）；区间内没有被 KILL 的版本（SRMT U:386-392 的思路）。
- 第一稿的 `/mutation_errors` 节点删掉。

### 7.10 KILL MUTATION

1. 带 `RENAME COLUMN` 的变更拒绝 KILL：撤掉后旧块只有旧列名，新结构读新列名会读成默认值（O1-3）。只删列、改类型的可以 KILL（读时自动转换类型，删掉的列被忽略；推断，实现时用测试确认）。
2. T6：条目标 `killed`。
3. 各服务同步后取消本地相关任务；之后的任务不带它。
4. 返回 `CancelSent`；条目不在 → `NotFound`。

### 7.11 `system.mutations`

每个变更每条命令一行：
- `parts_to_do_names`：公共集合里已产出、数据版本 < v 的普通块，加未产出条目中来源数据版本 < v 而目标 < v 的。
- `parts_in_progress_names`：未产出 `Mutate` 条目，满足 `来源数据版本 < v ≤ 目标版本`，且 v 未被 KILL（O1-4）。
- `is_done`：本服务做完；`is_killed`：条目标记（26.8 已有这一列）。
- `latest_failed_part` 等：取适用的条目 `error` 中最新的一个。

### 7.12 清理旧变更

清理负责人定期做。版本 v 可删要同时满足（O1-3）：
1. **全局做完**：公共集合每个普通项（已产出看块，未产出看来源）的数据版本都 ≥ v；读到的列表来自一次成功的全量同步。killed 的同样要满足（它的块也要推进到 ≥ v）。
2. 每个活跃服务的指针 ≥ v（SRMT U:847-856）。
3. 不活跃服务：负责人第一次看到它不活跃起超过 `shared_merge_tree_inactive_replica_cutoff_seconds`（0 = 两个会话超时）才不等它；按副本代计时，见活跃即重置（F-web-37）。截止只放宽这一条，不放宽第 1 条。
4. 只数**已完成**的版本：已完成数 ≤ `finished_mutations_to_keep` 时不删；删时保留最新的 K 个已完成的（O1-3）。
5. T7：按版本从小到大删，同一事务推进水位。

### 7.13 读时即时应用

- 照 SRMT U:884-1014 写我们的 `MutationsSnapshot`；加分区过滤（第 7.15 节）；跳过 `killed`。
- 故障点 `shared_merge_tree_pause_before_mutations_snapshot`（SRMT U:956）。

### 7.14 和合并、删除标记的关系

| 情况 | 规则 | 来源 |
|---|---|---|
| 两块“当前变更版本”不同 | 不合并 | SRMT M:159-165、M:214-222 |
| 合并分配 | 带 `check /mutations`、`check /updates` | SRMT M:354-356 + 我们 |
| 空隙里有更高层级或更高变更号的过期本地块 | 不合并 | SRMT M:185-198（第一版只比层级，要加变更号） |
| 未产出结果 | 不当来源 | 第一版 R1 |
| 删分区遇到未产出 `Mutate` | 同未产出合并：删条目、来源进 `/outdated` | 第一版 R5 |
| 第一版判断 `Type::Merge` 的地方 | 全部补上 `Mutate`：`Sync.cpp` 517、615、700、996 行；`Merges.cpp` 577、582、629 行；`MergeTask.cpp` 421 行；`Partitions.cpp` 171 行 | A1-S4.1 |
| 分配事务断线抛出的异常 | `scheduleDataProcessingJob` 一并捕获，不当错误刷日志 | A1-S4.3 |

### 7.15 `IN PARTITION`（O1-9；Q6）

**核实结论：会把错误值写进存储。**
- 26.8 的读时转换把 `RENAME_COLUMN`、`DROP_COLUMN`（含 `CLEAR COLUMN`）当“元数据变更”，**不看分区**就加进命令（`MT/MergeTreeData.cpp:724-738`、`MT/AlterConversions.cpp:166-170`；`S/StorageMergeTree.cpp:3630-3645` 也不按分区过滤）。
- `MutateTask` 读来源块时用同一个快照（`MT/MutateTask.cpp:4093-4103`，`need_alter_mutations = true`）。
- 官方 PR #118500 说明（`web/62:182-221`）：`CLEAR COLUMN c IN PARTITION '1'` 待做时，其他分区读成默认值；另一个变更重写其他分区的 Compact 块时，把默认值写进新块，重启后仍丢。
- 我们的模型更容易触发：变更按版本顺序批量做，分区 2 的块做全表 `UPDATE`（v60）时，批里会带上 v57 的 `CLEAR … IN PARTITION 1`，读来源时 c 被清空，结果写进存储。

三种做法：

| 做法 | 影响 | 代价 |
|---|---|---|
| 照旧（26.8 现状） | `CLEAR COLUMN … IN PARTITION` 待做期间其他分区读错；之后任何重写其他分区块的变更会**永久写坏数据** | 0 行；不可接受 |
| 拒绝写法 | 拒绝 `CLEAR COLUMN … IN PARTITION`；`apply_mutations_on_fly = 1` 时也拒绝 `UPDATE/DELETE … IN PARTITION`。只挡用户写法，不挡别的路径 | 约 30 行；线 A 可入选的测试里 4 个用到这种写法会失败 |
| 搬修复（官方 PR 的方法） | 建变更时把分区表达式固定成 `ID '…'` 写进条目；读时快照和执行都按原分区过滤；重启、接管、补丁都一致 | 改官方文件做全量回移植：数百行、跟 26.8 小版本有冲突 |

**推荐：搬修复的最小子集，全部放在我们自己的文件里，不改官方文件。** 可行的原因：
1. 读时快照 `MutationsSnapshot::getOnFlyMutationCommandsForPart` 是我们的类（`S/StorageSharedMergeTree.h:708-719`），在里面按块的原分区（补丁块用 `getOriginalPartitionId()`）丢掉其他分区的命令即可。`MutateTask` 读来源时也走它，所以执行路径同样修好。
2. 建变更（`mutate`、`alter`）时，我们把每条命令的分区表达式求值成分区 ID，改写成 `IN PARTITION ID '…'` 再写进条目。之后所有服务、重启、接管看到的都是同一个 ID；`MutateTask` 求值 `ID '…'` 不依赖数据（PR 说的“固定作用域”）。
3. 作用域外的块仍照常推进数据版本（整块克隆），不卡做完判定（O1-9）。
约 150 行。剩余风险：26.8 其他路径如果直接读 `MutationCommand::partition` 并做别的事，未逐一核实；实现时用 PR 的 4 个测试（`04700`、`05218`、`05219`、`05355`，按 26.8 改写）验证。

---

## 8. 硬链接和对象借用（A2 的前提）

### 8.1 问题

变更不重写的文件做硬链接（`MT/MutateTask.cpp:2904-2931` 等），共享存储上 = 新块引用来源块的 S3 对象。第一版按 `part_id` 删对象，来源进待删后会删掉新块还在用的对象。失败清理删“私有对象”也会删到来源的对象。

### 8.2 方案：整文件借用

1. **判定**（O1-10、A1-S1.2）：只对 `Mutate` 做。新块每个文件的对象键序列（键和长度，按顺序）与来源清单某个文件**完全相同** → 借用（文件名可以不同，例如改名列），主人 = 来源文件的主人（无则来源块自己）。与来源**没有任何**共同键 → 自有。部分重叠、对应多个主人、来源清单缺失或身份（存储、表代、来源 `part_id`）不符 → 不发布，报错，对象按“本次私有”只删确认自有的那些（不确定的全部保留）。不许自借，不许把中间借用者当主人。
2. **记录**：文件行 `owner <主人>`。
3. **占用**：T5 对去重后的主人各建一个 `ref-<本块>`（A1-S1.1）。主人的 `/pins/<主人>` 必在：要么是来源（发布前活跃），要么被来源借用着。
4. **统一函数** `ownedObjects()`：待定记录、失败清理、接管败者、删除线程都只用它（O1-10）。现在用全量对象的地方要改：`V/SharedMergeTreeMergeTask.cpp:293-294,357-361`、`V/SharedMergeTreeCleanup.cpp:571,629`。全量对象只用于重建本地元数据和一致性检查。
5. **主人的回收**：`/pins/<主人>` 有子节点就不转待删（第一版已靠 `ZNOTEMPTY` 保证，`Cleanup.cpp:446-473` 先查子节点数）。有借用占用的跳过项**不计入**每轮的处理上限，负责人内存里对它们做短期跳过缓存（A1-S1.5）。
6. **借用者的回收**：删自己的对象；同一个多操作删 `/condemned`、`/manifests` 和全部 `ref-<借用者>`。自有对象为零也走这一步。
7. **删表**：只删各清单的自有对象（A1-S1.4）。每个主人的清单在删完自己的对象前一直在，中断后再删也不漏。
8. 发布前检查清单大小和多操作大小（借用占用数），超限在分配阶段就不分配，避免分配后永远发不出去（O1-10）。

例子：`all_1_5_1`（P1）做 `DELETE WHERE id = 7`（重型 `ALTER DELETE`，或默认模式的 `DELETE FROM`）得到 `all_1_5_1_42`（P2）。`_row_exists.bin` 新写，其余 20 个文件借 P1。发布建 `/pins/P1/ref-P2`，P1 进 `/outdated`。P1 因有借用一直留着；P2 被合并重写成 P3 后回收，删 `ref-P2`；下一轮 P1 回收。
代价：只借一列也会让主人的其他对象留着（空间占用，不是永久泄漏）。先这样，规模测试量出滞留字节后再定是否细化（O1 无问题第 4 条）。

### 8.3 不选强制复制

`always_use_copy_instead_of_hardlinks` 只管一部分路径：`MT/MutateTask.cpp:2904-2931`（部分列变更、投影）不看这个设置（两家都已核实）。要用就得改官方文件，而且每次变更复制整块。

---

## 9. 轻量删除（A3）

- `supportsLightweightDelete()` 改回 26.8 基础实现（`MT/MergeTreeData.cpp:9862`）。
- 默认 `lightweight_delete_mode = alter_update`：`DELETE FROM t WHERE x` 变成变更 `UPDATE _row_exists = 0 WHERE x`，走第 7 节；等待用 `lightweight_deletes_sync`（默认 2）。
- `lightweight_update`、`lightweight_update_force` 模式要等 A4；A4 之前前者退回变更、后者报不支持（26.8 的退回逻辑）。
- 有投影：`lightweight_mutation_projection_mode`（默认 `throw`）。
- 借用只在“部分列重写”路径发生；Compact 块、格式变化、投影重建会重写更多文件（`MT/MutateTask.cpp:513-528`）。判定按第 8.2 节，不依赖路径。

---

## 10. 轻量更新、补丁块（A4，最后做）

### 10.1 为什么先占号

补丁版本 N 决定它作用于哪些块（数据版本 < N 的）。N 要大于读到的块的数据版本；N 之后建的变更要在补丁之后生效。我们的块号只在提交时分配，所以先占 N，用临时节点 `/updates/<N>` 告诉别人“N 还没提交”。官方 MergeTree 也是先分号、等更小的提交完（`S/StorageMergeTree.cpp:1226-1268`）。

### 10.2 流程

1. `supportsLightweightUpdate`（26.8）。
2. 锁：`getLockForLightweightUpdateInKeeper`（26.8，`PatchPartsLock.cpp:355`），保留 SYNC/AUTO/ASYNC 的语义（O1-7）。锁节点属于本查询用的会话。
3. T8 占 N。之后锁、`/updates/<N>`、T9 必须是**同一会话**；会话换了整个更新失败，报可重试（O1-5）。`/updates/<N>` 由查询的守卫对象管：只有 T9 确认提交才放手，其余情况（零行、取消、异常、T9 确定失败）都删掉它（A1-M3.3）。
4. `update_sequential_consistency = 1`：全量列分区，等工作集有了数据版本 < N 的全部普通块，并且补丁栅栏追到当前 `/updates` 版本（本次要用的已提交补丁到齐）。等待不持 `commit_mutex`（O1-7）。
5. 每个普通分区最大块号设为 N；`max_parallel_replicas = 1`；丢弃查询已缓存的快照（`S/StorageReplicatedMergeTree.cpp:8777-8795`）。
6. `updateLightweightImpl` 产出数据。新写 `SharedMergeTreeSinkPatch`：每个 chunk 写一个临时补丁块（第 5 段 = N），全部攒到 `onFinish`（O1-7、A1-M3.1）。
7. 上限：补丁块数和多操作大小超过 `shared_merge_tree_max_parts_in_drop` 同级的上限 → 原子失败（删私有对象和 `/updates/<N>`），提示分批更新。
8. 零行 → 直接删 `/updates/<N>`。否则写待定记录，发 T9（一次提交全部补丁块，各分新块号）。
9. 进程在写待定记录前被杀：对象成为孤儿，**不会**被启动清理删（第一版只删本地元数据，`Cleanup.cpp:267-271`）。归入线 C 的按桶扫描；本轮不承诺零泄漏（O1-5）。

### 10.3 栅栏（我们，共享存储）

**在途栅栏**（防止跨过没提交的 N）：

| 动作 | 规则 | 来源 |
|---|---|---|
| 任何合并（普通、TTL、OPTIMIZE） | 数据版本 ≥ 最小在途 N 的块不当候选；分配事务带 `check /updates` | 26.8 `MergeTreeMergePredicate.cpp:174-188`（O1-7）。理由：合成 `[56,58]` 后，按 `max_block ≤ 57` 读的更新会跳过整个结果（`MergeTreeDataSelectExecutor.cpp:2970-2973`） |
| 变更分配，目标 V | 不能有在途 N < V；带 `check /updates` | 我们 |
| 应用补丁的合并 | 只用版本 < 最小在途 N 的补丁 | 我们 |
| 删分区、TRUNCATE | 先读 `/updates`（版本和子节点），有在途就在 `commitTransaction` **外**等（最多 `lock_acquire_timeout`），再列分区，事务带 `check /updates` | A1-M4.5、O1-8（顺序：先取版本，再列分区） |
| 回收没用的补丁（`dropPartByName`） | 不等在途更新 | A1-S4.4 |

**补丁栅栏**（防止补丁已提交、本服务还没加载）（A1-M1、O1-6）：
- 同步时 `/updates` 版本前进 → 同一会话里：读在途列表和版本 → 列 `/parts` 全部分区（含新的 `patch-*` 分区）→ 读新条目 → 加载补丁块。全部完成且期间版本没变，才设 `patches_synced_version = 这个版本`。T9 在同一事务里改 `/updates` 版本并建补丁条目，所以这样列出的必含截至该版本的全部补丁。
- 变更分配、应用补丁的合并分配要求 `patches_synced_version == updates_node_version`，并带 `check /updates`；条目记 `updates_version`。
- 产出、接管前要求 `patches_synced_version ≥ entry.updates_version`，且相关原分区的补丁都在工作集。
- 不应用补丁的合并：两块必须在每个现存补丁版本的同一侧（都 < P 或都 ≥ P），否则不合并（A1-M4.4）。
- `MutateTask` 自己从本机快照取补丁（`MT/MutateTask.cpp:4089-4103`）。有栅栏后，本机快照必含版本 < V 的全部补丁：版本 < V 的补丁在分配时已经全部提交（在途栅栏），并且都在 `updates_version` 之前。

### 10.4 读

- 补丁块进公共集合、工作集，同普通块。第一版只取普通块的地方要同时取补丁块：`pinWorkingSetParts`、重连重新占用、无身份剔除、完整性检查（`V/SharedMergeTreeSync.cpp:1304,1367`；26.8 该重载默认只取普通块，`MT/MergeTreeData.cpp:9757-9759`）（A1-M4.1、O1-8）。
- `OPTIMIZE FINAL` 跳过补丁分区（`S/StorageSharedMergeTree.cpp:1730` 附近，A1-M4.2）。
- `getMutationsSnapshot` 交出补丁：取工作集里 Active 的补丁，**再加**本地已过期但还没删本地元数据、版本 > 查询块最小数据版本的补丁。这样已经拿到老块的查询不会因补丁先被移走而读回旧值（O1-6；推断可行，过期块的文件在本地删除前可读，要用测试确认）。

### 10.5 删除

| 情况 | 规则 | 来源 |
|---|---|---|
| `DROP PART` 一个普通块 | 不碰补丁（同一补丁可能还作用于别的块） | O1-8 |
| 用户 `DROP PART` 一个补丁块 | 拒绝（还在用时）；没用的走下一行 | O1-8 |
| 没用的补丁 | 原分区里公共集合全部普通项（未产出看来源）的数据版本 ≥ 补丁最大版本，且没有未产出 `Merge` 的 `patch_parts` 引用它；要求最近一次全量同步成功、`allEntriesAreKnown(原分区)`；遵守 `remove_unused_patch_parts` | 26.8 `MergeTreeData.cpp:4765-4805` + 我们（A1-M2.3、O1-8） |
| 删分区 p、TRUNCATE | 同一事务给原分区为 p 的全部补丁分区建删除标记；用 `getOriginalPartitionId()` 匹配，不按字符串猜 | 我们（O1-8）。26.8 单分区删除靠异步清理（A1-S5.3） |
| 补丁分区的删除标记 | 每轮先处理普通分区的标记，再处理补丁分区的；本服务工作集里该原分区还有数据版本 < 补丁最大版本的普通块 → 暂不移除这个补丁、不登记已处理，等新普通块加载后再来 | 我们（A1-M2.1） |

### 10.6 合并时应用补丁（A4 后半）

- 官方：读和合并时都应用（F-web-51）。SRMT 不在合并时应用（M:204-207）。
- `getPatchesToApplyOnMerge` 照 26.8（`DistributedMergePredicate.h:186-203`），再受“下一变更版本”和“最小在途 N”双重上限。
- 条目记 `patch_parts`、`patch_part_ids`；分配事务对每个补丁条目带 `check`（防并发回收，A1-M4.4）；接管者用同一批，缺的先加载（`updateMissingParts`、`loadMissingParts` 把它们当来源）。
- 补丁之间不合并（Q3）。保留 26.8 的 `throwLightweightUpdateIfNeeded`、积压指标和 `APPLY PATCHES`（O1 建议 Q3）。

---

## 11. 投影（A5）

| 事情 | 做法 | 来源 |
|---|---|---|
| 建表 | 去掉拒绝（`S/StorageSharedMergeTree.cpp:277-278`） | |
| 清单格式 2 | 文件名只允许 `<名>` 或 `<名>.proj/<名>`；解析时整份先校验：绝对路径、空段、`.`、`..`、多层、重名、文件与目录同名、非法主人 ID 都拒绝；`build` 跳过 `*.tmp_proj` | O1-10、A1-S3.1 |
| `materialize` | 先校验整份，再在同一个本地元数据事务里建子目录（`createDirectoryRecursive`）和文件；不先删本地目录 | O1-10、A1-S3.2 |
| 写入失败兜底 | `V/SharedMergeTreeSink.cpp:309-322` 只遍历顶层，改为递归 | O1-10、A1-S3.3 |
| `ADD PROJECTION` | T1。新块是否带投影由 26.8 决定（`MT/MergeTreeDataWriter.cpp:1050-1061`），不保证 | O1 建议 |
| `MATERIALIZE PROJECTION` | 变更；只写投影目录，其余借用 | 26.8 + 第 8 节 |
| `DROP PROJECTION` | T2（不兼容） | SRMT U:1216-1220 |
| `CLEAR PROJECTION` | 变更，不改 `/incompatible_alter` | SRMT U:1219 |
| 合并 | 投影集合不同不合并（第一版已有） | SRMT M:154-157 |
| `OPTIMIZE … DEDUPLICATE` | `optimize` 入口检查 `deduplicate_merge_projection_mode` | SRMT M:737-743（A1-S3.4） |
| 轻量删除 | `lightweight_mutation_projection_mode` | 26.8 |
| A4 之后 | 验证补丁更新后不读旧投影 | O1 建议 |

---

## 12. 断线和故障汇总

| 情况 | 结果 | 来源 |
|---|---|---|
| T2、T3 提交后同步失败 | 报“变更 N 已建好，不要重跑” | SRMT U:540-547 |
| T1 结果判不出 | `UNKNOWN_STATUS`；不凭文本猜 | O1-5 |
| T2、T3 结果判不出 | 按条目 `op_id` 核对，否则 `UNKNOWN_STATUS` | O1-5 |
| 应用元数据失败、写版本失败 | 下次同步重做、补写 | SRMT U:1576-1600 |
| 变更执行者死了 | 接管 | 第一版 R11 |
| 变更一直失败 | 条目 `error`，等待者报错；KILL 解除（`RENAME` 除外） | 第 7.9、7.10 节 |
| KILL 与在途任务 | 在途结果可以发布（弱语义） | 第 7.5 节 |
| 清理与断线重连 | 按水位和本地见过的最终状态判断；未见过 → 状态未知 | 第 7.2 节 |
| T8 回包丢失 | 同会话删 `/updates/<N>`；会话到期则自动消失 | A1-M3、O1-5 |
| T9 回包丢失 | 照写入判定；判不出保留对象和待定记录 | O1-5 |
| 更新进程在写待定记录前被杀 | 对象成孤儿，交线 C 扫描 | O1-5 |
| 借用判定失败 | 不发布；只删确认自有的对象 | 第 8.2 节 |

故障点：`shared_merge_tree_postpone_applying_metadata`（SRMT U:1374）、`shared_merge_tree_pause_before_mutations_snapshot`（U:956）；我们加 `shared_merge_tree_pause_after_update_allocation`、`shared_merge_tree_pause_between_mutate_and_publish`、`shared_merge_tree_mutation_fail_once`。

---

## 13. 测试

`select_tests.py` 在本机对 `ClickHouse-v1` 跑过一次（只读，输出在临时目录）：`.sql` 10809 个，入选 3191，排除 1668。

| 原因 | 第一个原因 | 任一原因 |
|---|---|---|
| `alter` | 606 | 672 |
| `mutation` | 117 | 201 |
| `lightweight_delete_update` | 92 | 183 |
| `projection` | 107 | 227 |

只因这几条被排除的：只有 `alter` 413；`alter`+`mutation` 514；再加轻量类 668；再加投影 863。
按新顺序（把用到 `UPDATE … SET`、补丁设置、`APPLY PATCHES`、`lightweight_delete_mode` 的算作要等 A4，按正文匹配粗分）：A3 后约 583；A5 后约 775；A4 后 863。另有 147 个同时被别的原因挡住。选中不等于通过；没跑。

验收用例（我们的 `v1_test.sh`，采纳 O1 建议的全部 7 组）：
1. 两服务交错 `DROP/RENAME` 和依赖旧列的 `UPDATE`，分别让两方先提交；`ADD COLUMN` 后旧服务接管 `DEDUPLICATE`；新登记读结构中间发生 ALTER。
2. 停在 T4 后、T5 前，分别 KILL、DROP PARTITION、抢接管；KILL 改名变更被拒。
3. `finished_mutations_to_keep = 0`；全部重启；单服务离线超截止；同名登记重建；`=2` 不提前成功，`=3` 不等离线服务；长查询停在取块和取转换之间跨清理。
4. 断开 T8/T9 回包（会话保留、会话到期两种）；零行、多分区、同分区多批、超上限、写待定记录前后进程退出。
5. 在途 57 时写 58，尝试合并 56 和 58；B 只收到 `/updates` 变化未加载补丁时分配或接管 59；B 先收到补丁删除标记、后加载普通结果。
6. 一个补丁改两块，只 `DROP PART` 一块；不同分区的 `CLEAR COLUMN … IN PARTITION`、`DELETE IN PARTITION` 之后再做全表重写，比较另一分区的值。
7. 连续三次部分列变更（含零自有对象克隆、多个主人、投影硬链接）；在“删对象后、删引用前”注入故障；坏路径、混合对象的清单必须被拒绝。

SRMT 的测试可改写来用：05981、05982、06004、06014、06027、06029、06043、06047。

---

## 14. 代码结构

| 文件 | 内容 |
|---|---|
| `SharedMergeTreeMutations.cpp`（新） | 变更条目、同步、建、等、状态、KILL、清理、读时快照（含分区过滤）、ALTER、应用元数据 |
| `SharedMergeTreeMerges.cpp` | 变更分配、接管条件、谓词（变更号、元数据版本、在途、补丁同侧） |
| `SharedMergeTreeMergeTask.{h,cpp}` | 合并或变更任务；错误写条目；发布时借用 |
| `SharedPartManifest.{h,cpp}` | 格式 2：子目录、主人、元数据版本、校验 |
| `SharedPartEntry.{h,cpp}` | 格式 2：`Mutate`、新字段 |
| `SharedMergeTreeUpdates.cpp`（新）、`SharedMergeTreeSinkPatch.{h,cpp}`（新） | 轻量更新、两种栅栏、补丁回收 |
| `SharedMergeTreeSync.cpp` | 同步顺序、新监听、推迟加载、补丁块纳入各遍历、补丁删除标记顺序 |
| `SharedMergeTreeCleanup.cpp` | 借用占用、`ownedObjects()`、旧变更清理和水位 |
| `SharedMergeTreePartitions.cpp` | 补丁分区退役、在途等待、`Mutate` 退役 |
| `SharedMergeTreeCommit.cpp`、`SharedMergeTreeSink.cpp` | 新事务种类、身份核对回调、`incompatible_alter` 检查 |
| `StorageSharedMergeTree.{h,cpp}` | 去掉拒绝、建表和登记、启动恢复版本、可读门槛 |

不改官方文件（`IN PARTITION` 按第 7.15 节在我们的类里做）。

## 15. 代码量估计

| 部分 | 行数（C++，约） |
|---|---|
| Keeper 节点、建表、登记、启动恢复、可读门槛、`/protocol`（A1） | 450 |
| ALTER、应用元数据、等待、写入检查、`commitTransaction` 扩展（A1） | 850 |
| 变更：条目、同步、水位、建、等、状态、KILL、清理、读时快照（A2） | 1250 |
| 变更的分配、执行、接管、错误写条目（A2） | 550 |
| `IN PARTITION` 固定分区和过滤（A2） | 150 |
| 对象借用和 `ownedObjects()`（A2） | 450 |
| 轻量删除（A3） | 50 |
| 投影、清单格式 2 校验（A5） | 350 |
| 轻量更新：两种栅栏、占号、补丁写入和提交、补丁纳入各遍历、删除和回收（A4） | 1200 |
| 合并时应用补丁（A4 后半） | 300 |
| **合计** | **约 5600** |

测试脚本约 900 行。比第一稿（4400）多的部分主要是：KILL 标记和水位、补丁栅栏、借用校验、清单校验、`IN PARTITION`。

---

## 16. 待定问题（按审查倾向更新；一次讨论一个）

**Q1 表设置、注释**：推荐只改本服务（两家一致），全集群改用 `ON CLUSTER` 或 Replicated 库；新增“必须一致的设置”拒绝本地修改，产出需要的值写进条目（第 6.1 节）。备选：设置存进 Keeper，约 300 行，和库层重复。

**Q2 硬链接**：推荐整文件借用（两家一致；第 8.2 节）。强制复制不可靠（第 8.3 节）。

**Q3 补丁块之间合并**：推荐 A4 不合并（两家一致）。代价：普通块长期只有一个、或停合并时补丁不会自然消失，靠 `APPLY PATCHES` 和积压上限。

**Q4 顺序**：已定 A1 → A2 → A3 → A5 → A4（两家一致）。

**Q5 第一版的表**：推荐不兼容、停全部服务重建，加 `/protocol` 拒绝混跑（两家一致）。

**Q6 `IN PARTITION`**：两家有分歧（openai 要求修或拒绝；agy 倾向照旧）。已核实照旧会写坏数据（第 7.15 节）。推荐在我们自己的类里做官方修复的最小子集，约 150 行，不改官方文件。备选：拒绝写法（约 30 行，4 个测试失败）。

**Q7 失败信息**：推荐写进未产出条目（openai 方案），删掉 `/mutation_errors`（第 7.9 节）。

**Q8 不活跃服务截止**：推荐照官方截止，加清理水位；截止只放宽“活跃指针”一条（两家一致）。

**Q9（新）KILL 的语义**：推荐弱语义（取消信号，在途结果可发布），和 Cloud `is_killed` 的说明一致。备选强语义：发布时核对命令节点版本，冲突重算；约多 150 行，且后建的无关变更不能让旧任务失效，规则复杂。

**Q10（新）不能 KILL 的变更**：推荐拒绝 KILL 带 `RENAME COLUMN` 的变更。备选：允许 KILL，但永久保留改名转换直到旧块全部消失。

---

## 17. 第 1 轮审查处理

结论“已改”的都先读了代码核实；行号见各节。

| 意见 | 来源 | 核实 | 结论 | 改在 |
|---|---|---|---|---|
| ALTER 锁只管本机，块号重试跳过依赖检查；T3 要查 `/metadata`，T1/T2 查 `/mutations` | O1-1 | 成立（U:449-462 只在本机） | 已改 | §5、§6.2、§7.1 |
| 去重合并接管按哪版结构解释 | O1-1 | 成立 | 已改：条目记 `metadata_version`，产出者不低于它 | §3、§6.5 |
| 登记只查创建代、要写实际版本；重启恢复内存版本 | O1-2、A1-M7.1 | 成立（`S/StorageSharedMergeTree.cpp:469-519`；SRMT C:594-606、C:1349-1360） | 已改 | §6.7 |
| `/incompatible_alter` 未读不能当 `-1` 提交 | O1-2 | 成立 | 已改 | §4、§6.4 |
| 版本上报串行、单调、查副本代；等待按副本代识别 | O1-2 | 成立 | 已改 | §6.3、§6.6、§7.7 |
| 推迟加载要在解析前；可读门槛查结构 | O1-2、A1-M7.2 | 成立（`Sync.cpp:881-922` 直接加载；`isWorkingSetComplete` 不查结构） | 已改：清单头记版本 | §3、§6.5、§6.7 |
| 拿锁失败要短间隔重试 | A1-M7.2 | 成立 | 已改 | §6.3 |
| `commitTransaction` 不返回 `NotCommittedOrCollected`；故障点按种类分流；判定后重取连接 | A1-M7.3 | 成立（`Commit.cpp:536-543`） | 已改 | §5 |
| 26.8 `alter` 无 `ddl_guard` | A1-M7.4 | 成立（`IStorage.h:557`） | 已改（第一稿未依赖它，补写明） | §6.2 |
| 已分配不等于已完成；未产出看来源 | O1-3 | 成立 | 已改 | §7.7、§7.11、§7.12 |
| KILL 和清理不能靠公共集合区分 | O1-3、A1-M6 | 成立（同步先读变更后列分区） | 已改：KILL 标记 + 清理水位（合并两家方案） | §3、§7.2、§7.10、§7.12 |
| 只保留 K 个已完成的 | O1-3 | 成立（U:859-876） | 已改 | §7.12 |
| 在途任务算完后仍发布被 KILL 的命令 | O1-3 | 成立 | 选弱语义并写明（Q9） | §7.5 |
| KILL 改名变更会读错 | O1-3 | 成立（推断，克隆保留来源元数据版本 `MutateTask.cpp:4225-4228`） | 已改：拒绝（Q10） | §7.10 |
| 截止后 `=2` 等待不能把节点消失当做完 | O1-3、A1-M6.3 | 成立（U:652-669） | 已改 | §7.8 |
| 失败记来源名会立刻失效；无监听；KILL 后残留 | O1-4、A1-M5 | 成立（T4 已移走来源） | 已改：写进未产出条目，复用 R2 监听；删 `/mutation_errors` | §7.9 |
| `parts_in_progress` 条件 | O1-4 | 成立 | 已改 | §7.11 |
| 断线判定要认本次操作；文本相同不算 | O1-5 | 成立 | 已改：条目 `op_id`；T1 判不出报未知 | §5、§12 |
| T8 锁、占号、T9 同一会话；T8 回包丢失会留下占号 | O1-5、A1-M3.3 | 成立（临时节点随会话到期才消失） | 已改：守卫对象、同会话删 | §5、§10.2 |
| T9 断线可能已提交，不能删对象 | O1-5 | 成立（第一稿写错） | 已改 | §5、§12 |
| “启动清理孤儿”不成立 | O1-5 | 成立（`Cleanup.cpp:267-271` 只删本地元数据） | 已改：交线 C | §10.2、§12 |
| 补丁已提交未加载时变更跳过补丁 | O1-6、A1-M1 | 成立（`MutateTask.cpp:4089-4103` 取本机快照） | 已改：补丁栅栏 + `updates_version` | §3、§7.3、§7.4、§10.3 |
| 补丁删除标记先于新普通块到达会读回旧值 | O1-6、A1-M2 | 成立（`Sync.cpp:236` 先处理标记后加载） | 已改：补丁标记后处理、条件推迟 | §10.5 |
| 已拿到老块的查询取补丁太晚 | O1-6 | 成立（推断） | 已改：快照包含本地已过期的补丁 | §10.4 |
| 普通合并也要避开在途更新 | O1-7 | 成立（`MergeTreeMergePredicate.cpp:174-188`、`MergeTreeDataSelectExecutor.cpp:2970-2973`） | 已改 | §10.3 |
| 漏建 `/lightweight_updates` | O1-7、A1-M3.2 | 成立（`PatchPartsLock.cpp:55,90`） | 已改 | §3 |
| 补丁块名第 5 段、多 chunk 重名 | O1-7、A1-M3.1 | 成立（`MergeTreeDataWriter.cpp:741-744`、`StorageMergeTree.cpp:3746-3754`） | 已改：N 只作第 5 段，T9 分物理块号，一次提交 | §5、§10.2 |
| 多操作上限、零行 | O1-7 | 成立 | 已改 | §10.2 |
| DROP PART 不能删他块仍需的补丁；删分区顺序 | O1-8 | 成立 | 已改 | §10.3、§10.5 |
| 第一版只取普通块的遍历要覆盖补丁 | O1-8、A1-M4.1 | 成立（`MergeTreeData.cpp:9757-9759`） | 已改 | §10.4 |
| `OPTIMIZE FINAL` 扫补丁分区 | A1-M4.2 | 成立（`StorageSharedMergeTree.cpp:1730` 附近） | 已改 | §10.4 |
| 指针计算排除补丁 | A1-M4.3 | 成立 | 已改 | §7.7 |
| 不应用补丁的合并会丢补丁；补丁引用要 `check` | A1-M4.4 | 成立 | 已改 | §10.3、§10.6 |
| 删分区等在途更新不能持 `commit_mutex` | A1-M4.5 | 成立（`make_requests` 在锁内调用） | 已改 | §10.3 |
| `IN PARTITION` 会写坏数据 | O1-9（A1 Q6 倾向照旧） | 成立（`MergeTreeData.cpp:724-738`、`MutateTask.cpp:4093-4103`、`web/62:182-221`） | 已改：在我们的类里固定 ID、按分区过滤；不采纳“照旧” | §7.15、Q6 |
| 借用按整文件对象序列判定；`ownedObjects()`；去重主人 | O1-10、A1-S1.1/S1.2 | 成立（一文件多对象，`SharedPartManifest.cpp:68-84`） | 已改 | §8.2 |
| 清单格式 2 路径校验、`materialize` 顺序、写入兜底递归 | O1-10、A1-S3.1-3.3 | 成立（`Sink.cpp:309-322`） | 已改 | §11 |
| 条目格式号、协议标识、禁止混跑 | O1-10 | 成立（`SharedPartEntry.cpp:71-98`） | 已改 | §3、§6.8 |
| 发布前查多操作大小 | O1-10 | 成立 | 已改 | §8.2 |
| 只对 `Mutate` 读来源清单 | A1-S1.3 | 成立（`createHardLinkFrom` 只在 `MutateTask`） | 已改 | §7.5 |
| 删表只删自有对象 | A1-S1.4 | 成立 | 已改 | §8.2 |
| 借用主人占满扫描上限 | A1-S1.5 | 成立（`Cleanup.cpp:438,486`） | 已改 | §8.2 |
| 零自有对象的待定记录 | A1-S1.6 | 成立 | 已改 | §5 |
| T9 查 `/metadata` 版本 | A1-S2 | 成立（改类型、改排序键不改 `/incompatible_alter`） | 已改 | §5 |
| `optimize` 入口查投影去重模式 | A1-S3.4 | 成立 | 已改 | §11 |
| `Type::Merge` 7 处扩展、`time_of_mutation`、调度捕获异常、回收补丁不等在途 | A1-S4 | 成立 | 已改 | §7.4、§7.14、§10.3 |
| 全表编号放大 `IN PARTITION` 克隆 | A1-S5.1 | 成立 | 记为已知限制 | §2 |
| 长期下线服务挡补丁删除标记 | A1-S5.2 | 成立 | 写明，需 `SYSTEM DROP REPLICA` | §6.7 |
| 第一稿 4 个“没核实”点 | A1-S5.3 | 核实：补丁不被变更选中；合并不硬链接；复制设置不全覆盖；26.8 单分区删除靠异步清补丁 | 已并入正文 | §7.3、§7.5、§8.3、§10.5 |
| 非确定性只承诺一个结果可见 | O1 建议 | 成立 | 已改 | §2 |
| `SYNC REPLICA` 不应强等元数据 | O1 建议 | 成立（F-local-14） | 已改：尝试应用、不等 | §6.6 |
| 块元数据版本格式和 Cloud 不同 | O1 建议 | 成立（`web/62:800`） | 已改 | §2 |
| `ALTER DELETE` 与 `DELETE FROM` 区分；部分路径会重写更多文件；`ADD PROJECTION` 后新块不必然带投影 | O1 建议 | 成立 | 已改 | §8.2、§9、§11 |
| 离线截止不能放宽真实占用和删除标记 | O1 建议 | 成立 | 已改：只放宽活跃指针一条 | §7.12 |
| 变更段 `UInt32` 上限 | O1 建议 | 成立（`MergeTreePartInfo.cpp:105-123`） | 已改 | §5 |
| 影响行语义的设置要一致 | O1 建议 Q1、A1 Q1 | 成立 | 已改：拒绝本地修改，值写进条目 | §6.1 |
| A1 建议 Q6 照 26.8 现状 | A1 Q6 | 不成立：会写坏数据（见上） | 不改 | §7.15 |
| O1 建议细粒度借用 | O1 无问题第 4 条 | 先不做 | 不改：先量滞留字节 | §8.2 |
