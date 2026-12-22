# SharedMergeTree 全局官方对标审查报告（偏离清单）

- **审查日期**：2026-12-16
- **审查范围（只读）**：
  - 现有代码：`/home/ham/work-clickhouse-smt/ClickHouse-cloud`（分支 `smt-cloud`，基线 `v26.8.65.19-lts`，含工作区未暂存的 `MetadataStorageFromKeeper.{h,cpp}` 与 `CollectSets.cpp`）
  - 架构与总结：`docs/2026-12-16-smt-v1-summary.md`、`docs/2026-12-16-phase0-cloud-structure-plan.md`、`docs/2026-12-16-no-official-changes-audit.md`、`docs/2026-12-15-smt-official-parity.md`
  - 三条线设计稿：`docs/2026-12-16-line-a-alter-mutations-design.md`（含继承的 `r2`）、`docs/2026-12-16-line-b-variants-partitions-backup-design.md`、`docs/2026-12-16-line-c-parallel-replicas-orphan-gc-design.md`
  - 官方依据：`docs/official-sources/`（`web/*.md`、`local/*.md`，特别是 `local/tests.md` 243 条 `no-shared-merge-tree` 理由）、官方 26.8 源码 `#if CLICKHOUSE_CLOUD` 挂接点、`tests/clickhouse-test` 的 `SharedEngineReplacer`、无 `no-shared-merge-tree` 标签的 stateless 测试、`docs/snippets/_cloud_unsupported_features.mdx`、官方设置与指标声明。
- **分类口径**：
  - **(c) 不必要的偏离——应改为照官方**：官方 SMT 明确支持或采用不同行为，而我们的代码/设计多做了拒绝、用了不同语义、漏接挂接点，或因“首版求简”人为收窄。
  - **(b) 偏离但有充分理由**：共享存储/闭源架构边界或阶段性大组件（如 Shared Catalog、合并协调者、轻量快照）带来的合理差异；逐条评估理由是否成立。
  - **(d) 查不到依据、无法判断**：官方闭源内部细节，公开代码、文档、测试均无足够证据。
  - **(a) 与官方一致**：在文末“特别检查项总览”中统一索引，避免冲淡 (c) 类整改清单。

---

## 一、(c) 类：不必要的偏离（应改为照官方）

### 1.1 因“求简”引入的偏离（专项清单）

下表和条目专门审查设计稿中按“首版求简、能拒绝就拒绝”定下的规则。经逐条核对官方 26.8 测试与文档，以下均为不必要偏离：

#### C-S1. 线 A 硬拒绝 `ttl_only_drop_parts = 1`（且启动加载发现有效值为 1 直接封表只读）
- **我们怎么做**：线 A（`line-a:L32, L197, L204, L557, L562`）要求建表、ATTACH/重启、MODIFY/RESET SETTING 按最终有效值检查，只要 `ttl_only_drop_parts = 1` 就报错拒绝；重启加载时若有效值为 1 直接将表置只读并报错。理由是 26.8 `MutateTask` 在整块 TTL 过期时会抬高 level 改名，与预分配 Keeper 条目名不匹配。
- **官方怎么做**：官方 SMT 完整支持 `ttl_only_drop_parts = 1`（包括 `MODIFY TTL` / `MATERIALIZE TTL` / `TTLDrop` 合并）。
- **依据**：`tests/queries/0_stateless/` 下共 15 个测试使用 `ttl_only_drop_parts`，**0 个**标 `no-shared-merge-tree`（如 `03285_materialize_ttl_only_drop_parts.sql`、`04267_ttl_drop_merge_no_data_read.sh`、`04411_ttl_drop_not_vertical.sh`、`04790_ttl_drop_merge_text_index.sh`）；且我们现有代码 `SharedMergeTreeMerges.cpp:348-357` 的普通合并路径已经支持 `TTLDrop`！
- **建议改法**：在 `MutateTask` 产出空块/整块 TTL 过期、实际 `new_part->info` 变为 dropped empty part（level 抬高或 0 行）时，将其按“产出空块/删除块”提交（或沿用 `MergeTreeData::dropPartNoWaitNoThrow` / 退化为发布约定名空块再由 `clearEmptyParts` 删），而不是禁用 `ttl_only_drop_parts = 1`。
- **影响**：线 A。

#### C-S2. 线 A 变更/合并结果超限（`too_large`）永久卡死任务、靠人工介入（`KILL MUTATION` 或有损 `DROP PART`）
- **我们怎么做**：线 A（`line-a:L32, L114, L399-421`）在 T5 提交超过 Keeper multi-op 大小上限时，将 `too_large` 持久化进 `SharedPartEntry` 且**不回退、不拆批、不自动重试**；`OPTIMIZE FINAL` / `DEDUPLICATE` 直接报错；变更卡死直到人工 `KILL MUTATION`、备份恢复或有损 `DROP PART/PARTITION`。
- **官方怎么做**：官方 SMT 通过大表/大批量分片或盘级元数据（`blobs_list` / `keeper_multiread_batch_size`）与正常重试/拆小合并处理，不存在“一次提交超 Keeper 包大小就把任务永久标死、要求用户手动 `DROP PART`”的行为。
- **依据**：`MergeTreeSettings.cpp:2213`（`shared_merge_tree_use_blobs_list_for_parts` 压缩每块元数据为单节点）、`ServerSettings.cpp:1380`；官方 26.8 所有 mutation/merge 测试无 `too_large` 永久卡死机制。
- **建议改法**：根因是单条 T5 事务同时塞入过多元数据（例如大量借用对象 `/pins/<owner>/ref-<borrower>` 或过多来源块）：(1) 合并选择层按预计 T5 字节数自动缩小合并范围（包括 `OPTIMIZE` 拆成多轮小合并）；(2) 对单块借用/manifest 超限，在达到阈值前提前做实体拷贝（取消借用，使 T5 仅含 1 个新 manifest 节点、大小恒定为 O(files)），绝不留下无法自动推进的永久死锁状态。
- **影响**：线 A。

#### C-S3. 线 A（A4）禁止补丁块（patch parts）之间互相合并
- **我们怎么做**：线 A（`line-a:L503, L634`，`line-a-r2:L496, L611`）显式声明 `A4 不合并`（补丁块彼此不合并），导致连续轻量更新后补丁块不断堆积，只能靠人工 `APPLY PATCHES` 或等主表合并。
- **官方怎么做**：官方 SMT 支持补丁块之间的合并（按 `_data_version` 用 Replacing 语义合并，且通过 `DistributedMergePredicate` 约束不跨越在途/已有版本）。
- **依据**：官方文档 `docs/reference/statements/update.mdx:244`（`web/13-docs-statements-system-update-delete.md:244`：“Patch parts can be merged among themselves...”）；官方测试 `03100_lwu_07_merge_patches.sql`、`03100_lwu_07_merge_patches_v1.sql` 均**无** `no-shared-merge-tree` 标签；PR `#120277`（`web/63:L57`）明确说明 `SharedMergeTree` 私有实例化了同一个 patch merge predicate。
- **建议改法**：接入 26.8 现成的 `DistributedMergePredicate` / `findDataVersionInRange` 逻辑，允许同一 `patch-*` 分区内的补丁块在满足不跨越普通块/变更版本约束的前提下正常合并（含显式 `OPTIMIZE ... PARTITION ID 'patch-...' FINAL`）。
- **影响**：线 A（A4）。

#### C-S4. 线 B `REPLACE PARTITION` 本地切换出错即“永久封表”，要求人工 `DETACH/ATTACH` 或重启
- **我们怎么做**：线 B（`line-b:L401, L949, L969`）明确标“出错就封表，首版求简”：本地切换在改了首个可见状态后若抛异常，设独立标志“working set corrupted”（重连不清除），永久拒绝读、写、合并、分区命令与同步发布，只能人工 `DETACH/ATTACH TABLE` 或重启进程。
- **官方怎么做**：官方 SMT/RMT 不存在“本地切换异常后永久封死表直至人工 DETACH/ATTACH”的状态机；本地内存状态损坏或异常后可通过重新同步/重载恢复（或 `SYSTEM RESTART REPLICA`）。
- **依据**：`StorageReplicatedMergeTree.cpp` 与 `MergeTreeData::Transaction` 事务提交语义（`commit()` 为 `noexcept` / 内存原子替换，不会半截失败后永久封表）；`web/61 #59745` 说明 SMT `REPLACE PARTITION` 是 1-2 次 Keeper 事务，各副本异步按 Keeper 状态收敛。
- **建议改法**：将一切可能抛异常的动作（IO、分配、校验、构造 `DataPartPtr`）全部放到持锁切换之前完成；临界区内仅做不抛异常的内存指针交换与 `MergeTreeData::Transaction::commit()`；若极端情况失败，触发类似重启副本的本地工作集重载（清内存状态 + 全量 `syncWithKeeper`），而非永久封表。
- **影响**：线 B。

#### C-S5. 线 B `RESTORE` 拒绝 `allow_non_empty_tables = 1`、拒绝 `restore_broken_parts_as_detached = 1`
- **我们怎么做**：线 B（`line-b:L566, L568, L924`）将 `allow_non_empty_tables = 1` 直接报 `NOT_IMPLEMENTED`（“第一版只支持恢复到空表”），并拒绝 `restore_broken_parts_as_detached = 1`。
- **官方怎么做**：官方 SMT 在 `StorageSharedMergeTree::restoreDataFromBackup` 中明确支持 `restorer.isNonEmptyTableAllowed()`（与 RMT 相同，非空表时直接以新块号挂接恢复的块），且支持 `restore_broken_parts_as_detached`。
- **依据**：Issue `#114266`（`web/62:L446, L472`）直接引用官方 `StorageSharedMergeTree.cpp:8917-8932` 的 `if (!restorer.isNonEmptyTableAllowed())` 检查；官方测试 `04409_system_backups_restore_settings.sh`（测 `allow_non_empty_tables=1` 与 `restore_broken_parts_as_detached=1`）**无** `no-shared-merge-tree` 标签。
- **建议改法**：`allow_non_empty_tables = 1` 时跳过空表检查与 `/restore_lock` 写阻塞，直接按 `commitNewParts` 分配新块号追加恢复；支持 `restore_broken_parts_as_detached = 1`（按 `MergeTreeData::restorePartsFromBackup` 将损坏块移入 `detached/`）。
- **影响**：线 B。

#### C-S6. 线 B 在 `ATTACH / ATTACH FROM / REPLACE / MOVE / RESTORE` 中拒绝含投影（`.proj`）或补丁块（patch parts）的数据块
- **我们怎么做**：线 B（`line-b:L126, L566`）在块复制与 `RESTORE` 入口直接拒绝带投影子目录（含未加载 `.proj`）的块以及含补丁块的分区；现有代码 `StorageSharedMergeTree.cpp:278-279` 与 `SharedPartManifest.cpp:174-176` 也拒绝投影。
- **官方怎么做**：官方 SMT 完整支持带投影与带补丁块的 `ATTACH / ATTACH FROM / REPLACE / MOVE / BACKUP / RESTORE`。
- **依据**：以下官方测试均**无** `no-shared-merge-tree` 标签：`02998_projection_after_attach_partition.sql`（带投影 `ATTACH PARTITION FROM`）、`03593_backup_with_broken_projection.sql`（带投影 `BACKUP`）、`03100_lwu_22_detach_attach_patches.sql`（带补丁块 `DETACH/ATTACH`）、`03100_lwu_39_after_replace_partition.sql`、`03100_lwu_51_replace_partition_pending_patch.sql`。且线 A 已支持 `.proj/` 清单与补丁块，线 B 拒绝会导致 A+B 无法协作。
- **建议改法**：线 B 复制清单复用线 A Manifest v2 的 `<name>.proj/<file>` 规则以支持投影；分区操作复用 26.8 `assertNoPatchesForParts` / 补丁块处理逻辑，与官方 RMT/SMT 行为一致（存在未物化补丁时按官方语义处理，而非一刀切拒绝）。
- **影响**：线 B（及与线 A 集成）。

#### C-S7. 线 B `ATTACH PARTITION/PART` 拒绝未在本地注册表登记的 `detached/` 目录
- **我们怎么做**：线 B（`line-b:L21, L283-285, L619`）仅允许 `ATTACH` 本机之前 `DETACH` 并登记过的目录；其它目录（如人工放入或跨机/旧目录）首版一律拒绝。
- **官方怎么做**：官方 SMT/RMT `ATTACH PARTITION/PART` 允许从 `detached/` 加载任意合法数据块目录（校验后生成新对象/登记进表）。
- **依据**：`MergeTreeData::tryLoadPartsToAttach` 与官方大量 `ATTACH PART` 测试（无 `no-shared-merge-tree` 标签）。
- **建议改法**：对于未在本地注册表中的 `detached/` 合法块目录，走“外部导入”路径：校验 checksums、复制对象生成新 `part_id`、按去重规则提交，不要求必须先由本机 `DETACH` 登记。
- **影响**：线 B。

#### C-S8. 线 C 并行副本“只开单表任务协调读”，大面积拒绝多表 JOIN/IN、自定义键、采样键、plan-based 与 `serialize_query_plan`
- **我们怎么做**：线 C（`line-c:L14-18, L112-130, L157-162`）在 `StorageSharedMergeTree::read()` 和 `getStorageSnapshot()` 设两道关，直接抛 `NOT_IMPLEMENTED` 拒绝：
  1. `parallel_replicas_prefer_local_join != 0`（默认值为 1！）或 `parallel_replicas_allow_in_with_subquery != 0`（默认值为 1！），并用配置 `<const/>` 锁死这两个设置；
  2. `parallel_replicas_custom_key`（自定义键 range/sampling 两种模式）；
  3. 采样键并行分片（`SAMPLE`）；
  4. `parallel_replicas_plan_based = 1`；
  5. 并行副本下的 `serialize_query_plan = 1`；
  6. 并在 follower 与被拒路径上关掉 `supportsTrivialCountOptimization()`、`totalRows*()`、`getColumnDefaultnessStats()`。
- **官方怎么做**：官方 ClickHouse 并行副本（含 SMT）**全部支持**上述模式和默认设置；ClickHouse 核心的 `Planner` / `ParallelReplicasReadingCoordinator` / `MergeTreeDataSelectExecutor` 已为 `supportsReplication() == true` 的引擎原生实现上述路径，官方 SMT 并不做这些额外拒绝。
- **依据**（以下官方测试均**无** `no-shared-merge-tree` 标签，官方 CI 在 SMT 上全部运行通过）：
  - `parallel_replicas_prefer_local_join`：21 个测试、**0 个**标 `no-shared-merge-tree`（如 `02967_parallel_replicas_joins_and_analyzer.sql.j2` 显式测 `0` 和 `1` 两种值、`02784`、`03255`）；
  - `parallel_replicas_allow_in_with_subquery`：5 个测试、**0 个**标 `no-shared-merge-tree`（如 `02949_parallel_replicas_in_subquery.sql`）；
  - `parallel_replicas_custom_key`：19 个测试、**0 个**标 `no-shared-merge-tree`（如 `02535_max_parallel_replicas_custom_key_rmt.sh` 专门测 RMT→SMT 上的 `custom_key_sampling` 与 `custom_key_range`、`02898`、`02918`）；
  - `parallel_replicas_plan_based`：8 个测试、**0 个**标 `no-shared-merge-tree`（如 `04409_pr_plan_based.sql`、`04507`、`04538`、`04545`、`04546`）；
  - `serialize_query_plan` + 并行副本：`02947_parallel_replicas_remote.sql`、`03303_distributed_explain.sql` 等均**无** `no-shared-merge-tree`；
  - Trivial count 优化：`02783_parallel_replicas_trivial_count_optimization.sh` **无** `no-shared-merge-tree`。
- **建议改法**：撤掉 Gate 1/Gate 2 对 `prefer_local_join`、`allow_in_with_subquery`、`custom_key`、采样键、`plan_based`、`serialize_query_plan` 的 `NOT_IMPLEMENTED` 拦截，按官方 `StorageReplicatedMergeTree::read` / `MergeTreeDataSelectExecutor` 的标准方式接入并行副本（同步/一致性保障沿用官方异步最终一致 + 可选 `select_sequential_consistency` / `SYSTEM SYNC REPLICA`，而非因为多表异步副本可能存在短暂延迟就直接把整类查询报 `NOT_IMPLEMENTED`——官方 RMT/SMT 在多表非 GLOBAL JOIN / IN 子查询上本就是各副本读各自本地视图，属 ClickHouse 并行副本固有语义）。
- **影响**：线 C。

#### C-S9. 线 C 孤儿回收（`shared-merge-tree-garbage-cleaner`）第 1 档只有统计、没有删除代码（*注：此条用户尚未最终定夺*）
- **我们怎么做**：线 C（`line-c:L23, L377, L413, L536, L543`）将交付拆成三档，第 1 档**完全不包含 `--allow-delete` 和物理删除代码**，也不含 `DROP TABLE` 全前缀删，只产出统计 TSV 报告；真正的孤儿删除推迟到第 2/3 档。同时其协议写死“只支持每个物理键只出现在一次首次发布里，不支持对象借用”（`line-c:L363`）。
- **官方怎么做**：官方 Cloud 工具 `clickhouse shared-merge-tree-garbage-cleaner`（`programs/main.cpp:105, 189`）是实际执行孤儿对象清理的运维工具，且与 SMT 的对象引用/共享模型（`SharedMergeTreeBlobRefCounter*`）兼容。
- **依据**：`programs/main.cpp:105, 189`；`CurrentMetrics.cpp` / `ProfileEvents.cpp` 的 `SharedMergeTreeBlobRefCounter*`；线 A 对象借用设计（`line-a:L391-398`）。
- **建议改法**：(1) 由用户决定是否在第 1 档直接带安全删除开关（`--dry-run` 默认只统计、`--allow-delete` 可真删，避免“先写一套没删除代码的半成品”）；(2) 若要与线 A 对象借用共存，不能把 GC 协议锁死在“仅首次发布”，需改为直接以 `/manifests/*`（及借用 owner 关系）+ 代际栅栏判定存活集合，允许对象被合法借用。
- **影响**：线 C（及与线 A 兼容性）。

#### C-S10. 线 A 运行期拒绝修改 `produce_settings`（`MODIFY/RESET SETTING` 报可重试错误），且未将表设置同步到 Keeper
- **我们怎么做**：线 A（`line-a:L32, L84, L189, L197-204`）把 `MODIFY/RESET SETTING` 做成纯本地操作，为防多副本设置不一致而把 `materialize_ttl_recalculate_only`、`deduplicate_merge_projection_mode`、`lightweight_mutation_projection_mode` 钉死在任务条目里，并**拒绝在本地有任务运行时修改这些设置**，且若所有副本丢失该设置值则任务永久停滞需人工改回。
- **官方怎么做**：
  1. 官方 SMT 允许 `ALTER TABLE ... MODIFY SETTING index_granularity` / `index_granularity_bytes`（`MergeTreeSettings::isSMTReadonlySetting`）；
  2. 官方 Cloud 中普通 `ALTER TABLE ... MODIFY SETTING` 改的是表的共享定义（同步到所有副本），服务级本地覆盖用 `ON LOCAL GROUP`（`docs/reference/statements/alter/setting.mdx:71-77`）；不存在“本地有后台任务在跑就拒绝 `MODIFY SETTING`”或“设置不匹配导致合并/变更永久卡死”。
- **依据**：`src/Storages/MergeTree/MergeTreeSettings.cpp:3202-3211`（`isSMTReadonlySetting`）；`tests/queries/0_stateless/00980_zookeeper_merge_tree_alter_settings.sql`（`-- Tag no-shared-merge-tree: for smt works`）；`web/15-docs-other-mentions.md:77-92`（`alter/setting.mdx`）。
- **建议改法**：(1) 校验只读设置时调用官方 `MergeTreeSettings::isSMTReadonlySetting`（允许改 `index_granularity` 和 `index_granularity_bytes`）；(2) 评估将表级 `SETTINGS` 随 `/metadata` 一起同步（替代纯本地设置 + `produce_settings` 拒绝机制），既消除副本间设置漂移和任务卡死，又消除对运行期 `MODIFY SETTING` 的人为拒绝。
- **影响**：线 A。

---

### 1.2 其余 (c) 类偏离（结构、协议、命令、自省与三线冲突）

#### C-1. 块号从 `1` 开始分配（`all_1_1_0`），官方 SMT 从 `0` 开始（`all_0_0_0`）
- **我们怎么做**：`StorageSharedMergeTree.cpp:421-422` 初始化 `<zk>/block_number = "0"`，`SharedMergeTreeCommit.cpp:422` 令 `first_block_number = last_block_number + 1`，首块名为 `all_1_1_0`。
- **官方怎么做**：官方 SMT 与 RMT 一样，块号从 `0` 开始分配，首块名为 `all_0_0_0`。
- **依据**：11 个官方 stateless 测试的标签理由明写 `RMT/SMT allocate block numbers starting from 0`（如 `04145_minmax_block_number_offset_part_pruning.sql`、`04652_part_minmax_block_columns_mutation.sql`、`04757_part_minmax_block_columns_setting_widened.sql`）；`tests/clickhouse-test:3553` 注释（`starting from all_0_0_0 instead of all_1_1_0`）；官方文档 `web/14-docs-parallel-replicas-cloud.md:467` 真实 Cloud 日志出现 `part all_0_2_1`。
- **建议改法**：将 `<zk>/block_number` 语义改为“下一个待分配块号”（初始化为 `"0"`，本次分配 `[next, next + count - 1]` 并 CAS 更新为 `next + count`），使首块为 `all_0_0_0`。注意检查代码中所有以 `0` 作为“无效块号”哨兵的地方（如 `MergeTreePartInfo::mutation` 仍用 `0` 表示无变更，而 `min_block`/`max_block` 允许 `0`，与 RMT 完全一致）。
- **影响**：基础引擎（Phase 0 / v1）、线 A、线 B、线 C。

#### C-2. 全线未实现 `select_sequential_consistency = 1`（现有代码与线 C 仍直接抛 `NOT_IMPLEMENTED`）
- **我们怎么做**：`StorageSharedMergeTree.cpp:1538-1540` 与线 C（`line-c:L111, L163`）均直接拒绝 `select_sequential_consistency != 0`；线 A、B、C 三条线都没有安排实现它。
- **官方怎么做**：官方 SMT 原生支持 `select_sequential_consistency = 1`，无需 quorum 写入，读前对 Keeper 做 fence + 按 `shared_merge_tree_sequential_consistency_{initial_parts_update_backoff_ms=50, max_parts_update_backoff_ms=1000, parts_update_max_retries=10}` 退避重试更新本地块集合。
- **依据**：官方文档 `web/04-docs-sharedmergetree.md:128, 140`；官方设置 `src/Core/Settings.cpp:11547-11558`（`web/31:L572-589`）；官方故障点 `smt_select_sequential_consistency_before_keeper_fence` / `_after_keeper_get`（`src/Common/FailPoint.cpp`）；官方无 `no-shared-merge-tree` 标签测试 `03100_lwu_12_sequential_consistency.sql`、`02524_fuzz_and_fuss_2.sql`。
- **建议改法**：在 `read()` 与 `totalRows*()` / `totalBytes*()` 中复用 `waitForSync(..., SyncReplicaMode::LIGHTWEIGHT)`（先对 Keeper `sync` 做 fence，再按 3 个官方 `shared_merge_tree_sequential_consistency_*` 设置退避重试，并接入两个官方故障点）。
- **影响**：基础引擎、线 A（A4 轻量更新读一致）、线 C（并行副本）。

#### C-3. `SYSTEM RESTART REPLICA` 与 `SYSTEM RESTART REPLICAS` 未分发给 `StorageSharedMergeTree`
- **我们怎么做**：`InterpreterSystemQuery.cpp:1458-1464`（`doRestartReplica`）和 `:1637`（`restartReplicas`）只做了 `castStorage<StorageReplicatedMergeTree>`。对 SMT 执行 `SYSTEM RESTART REPLICA t` 报错 `Table ... is not replicated`；执行 `SYSTEM RESTART REPLICAS` 静默跳过所有 SMT 表。
- **官方怎么做**：官方 SMT 支持 `SYSTEM RESTART REPLICA` / `SYSTEM RESTART REPLICAS`。
- **依据**：`tests/queries/0_stateless/` 中 15 个使用 `RESTART REPLICA` 的测试里，有 **12 个无 `no-shared-merge-tree` 标签**（如 `00626_replace_partition_from_table_zookeeper.sh`、`01108_restart_replicas_rename_deadlock_zookeeper.sh`、`01646_system_restart_replicas_smoke.sql`、`02864_replace_partition_with_duplicated_parts_zookeeper.sh`、`03569_materialize_alias_issue.sh`）。
- **建议改法**：在 `InterpreterSystemQuery.cpp` 的 `#if CLICKHOUSE_CLOUD` 块中补回 `doRestartReplica` 和 `restartReplicas` 对 `StorageSharedMergeTree` 的分派（同 `SYNC REPLICA` / `DROP REPLICA` 的做法，照 RMT 做 detach+attach 或引擎重启）。
- **影响**：基础引擎（Phase 0）、线 B（也便于替代 C-S4 的封表）。

#### C-4. 线 C 用 `SYSTEM STOP/START FETCHES` 暂停同步，偏离官方的 `SYSTEM STOP/START VIRTUAL PARTS UPDATE`
- **我们怎么做**：现有代码在 `getActionLock` 中静默忽略 `PartsFetch`，且 `InterpreterSystemQuery.cpp` 缺少 `STOP/START VIRTUAL PARTS UPDATE` 的 `case`（执行报 `Unknown type of SYSTEM query`）。而线 C（`line-c:L136, L499`）为了在测试中制造副本滞后，在 `StorageSharedMergeTree::getActionLock` 实现了 `ActionLocks::PartsFetch`（`SYSTEM STOP FETCHES`）来暂停整个同步任务。
- **官方怎么做**：官方 SMT **不支持 `SYSTEM STOP/START FETCHES`**（没有 RMT 式副本间 fetch）；官方专门为 SMT 提供了 **`SYSTEM STOP/START VIRTUAL PARTS UPDATE`**（`ActionLocks::VirtualPartsUpdate`）来启停虚拟块/同步更新循环，以及 `SYSTEM STOP/START REDUCE BLOCKING PARTS`（`ActionLocks::ReduceBlockingParts`）。
- **依据**：`tests/queries/0_stateless/01013_sync_replica_timeout_zookeeper.sh`（`# no-shared-merge-tree: impossible to stop fetches`）；`docs/snippets/_cloud_unsupported_features.mdx`（列明不支持 `SYSTEM STOP/START FETCHES`）；`docs/reference/statements/system.mdx`（`web/13:L32-64`，明确说明 `VIRTUAL PARTS UPDATE` 与 `REDUCE BLOCKING PARTS` 是 Cloud SMT 专用）；`src/Access/Common/AccessType.h:380-381`；`04499_system_cluster_access_types.sh`（PR `#110289` 明确指出开源版缺少执行分派，Cloud 版有执行分派）。
- **建议改法**：在 `InterpreterSystemQuery.cpp` 的 `#if CLICKHOUSE_CLOUD` 块中补回 `STOP/START VIRTUAL PARTS UPDATE`（走 `ActionLocks::VirtualPartsUpdate`）和 `STOP/START REDUCE BLOCKING PARTS`（走 `ActionLocks::ReduceBlockingParts`）的分派；线 C 改用 `ActionLocks::VirtualPartsUpdate` 暂停同步，`ActionLocks::PartsFetch` 保持空锁（或按官方无效果）。
- **影响**：基础引擎（Phase 0）、线 C。

#### C-5. `SYSTEM SYNC REPLICA` 默认走 `STRICT` 而非 `LIGHTWEIGHT`
- **我们怎么做**：`SharedMergeTreeSync.cpp:1674, 1700` 只在显式传 `LIGHTWEIGHT` 时跳过本地已有全部来源的未产出合并；默认 `SYSTEM SYNC REPLICA t`（`DEFAULT` 模式）按 `STRICT` 等所有缺块（含未产出合并）完成。另外线 A（`line-a:L239`）让 `SYNC REPLICA` 尝试同步应用元数据。
- **官方怎么做**：官方 SMT 上 `SYSTEM SYNC REPLICA` **默认就是 `LIGHTWEIGHT`**（只从 Keeper 拉取最新元信息/块集合，不等所有后台合并完成，也不等元数据变更应用完——多副本等元数据变更用 `alter_sync = 2`）。
- **依据**：`tests/queries/0_stateless/02438_sync_replica_lightweight.sql`（`-- Tag no-shared-merge-tree: sync replica lightweight by default`）；`02319_sql_standard_create_drop_index.sql`（`-- no-shared-merge-tree: sync replica won't wait for metadata mutations`）；`04758_alter_modify_projection_settings_replicated.sql:23` 与 PR `#117365`（`web/64:L197`）。
- **建议改法**：在 `StorageSharedMergeTree::waitForSync` 中将 `SyncReplicaMode::DEFAULT` 按 `LIGHTWEIGHT` 处理（仅显式 `STRICT` 时等全部未产出合并/重算完成）。线 A 在 `waitForSync` 中“只刷新并调度元数据更新，不阻塞等待”已接近官方，但文档应写明与 `alter_sync = 2` 的分工。
- **影响**：基础引擎、线 A。

#### C-6. `FREEZE` / `UNFREEZE PARTITION` 被线 B 直接报 `NOT_IMPLEMENTED`
- **我们怎么做**：现有代码与线 B（`line-b:L25, L225, L466`）一律拒绝 `FREEZE` / `UNFREEZE`，且因 K5 禁了所有硬链接，无法用基类 `MergeTreeData::freezePartition`。
- **官方怎么做**：官方 26.8 中 `MergeTreeData.cpp:11691` 仅在 `allow_remote_fs_zero_copy_replication && has_zero_copy_part` 时禁止 `FREEZE`；`s3_with_keeper` 盘本身关了零拷贝（`DiskObjectStorage.h:54-59`）。官方 `_cloud_unsupported_features.mdx` 未列出 `FREEZE`。
- **依据**：`tests/queries/0_stateless/` 中 27 个 `FREEZE` 相关测试里有 **26 个无 `no-shared-merge-tree` 标签**（如 `01417_freeze_partition_verbose_zookeeper.sh`、`03612_freeze_partition_parallel_verbose_zookeeper.sh`、`00952_part_frozen_info.sql`、`01325_freeze_mutation_stuck.sql`、`01414_freeze_does_not_prevent_alters.sql`）。
- **建议改法**：若后续要通过这批官方测试，可在 `MetadataStorageFromKeeper` 允许指向 `shadow/` 的安全冻结（复制或受控硬链接，且注意与对象 GC 保护解耦——冻结到 `shadow/` 时若做对象复制则完全不影响原表 GC）。若因对象存储安全决定不做 `FREEZE`，需明确由用户拍板，不能默认归为“官方也不支持”。
- **影响**：线 B。

#### C-7. 空分区永不清理导致 `FORGET PARTITION` 报 `NOT_IMPLEMENTED` 且忽略官方空分区清理设置
- **我们怎么做**：线 B（`line-b:L25, L468`）明确 `/parts/<partition>` 创建后永不删，因此直接将 `FORGET PARTITION` 报 `NOT_IMPLEMENTED`；同时现有代码忽略官方设置 `shared_merge_tree_enable_automatic_empty_partitions_cleanup`（默认 `1`）与 `shared_merge_tree_empty_partition_lifetime`（默认 `86400s`）。
- **官方怎么做**：官方 SMT 支持空分区自动清理（`MergeTreeSettings.cpp` 两个官方设置，说明见 `web/00-index.md:101`）；而且因为单表全表块号/分区元数据可重建，删空分区节点不会导致块号复用。
- **依据**：`MergeTreeSettings.cpp`（`shared_merge_tree_enable_automatic_empty_partitions_cleanup = 1`、`shared_merge_tree_empty_partition_lifetime = 86400`）；`StorageReplicatedMergeTree.cpp:8458`（`forgetPartition`）。
- **建议改法**：既然我们已采用全表单一 `/block_number`（删 `/parts/<p>` 根本不会导致块号复用），只需在写入/建分区时做 `createIfNotExists`（或在 `ZNONODE` 时补建父节点并重试），即可同时支持 `FORGET PARTITION`（检查分区无活跃块与未清删除标记后删 `/parts/<p>`）和官方空分区自动清理！
- **影响**：基础引擎、线 B。

#### C-8. `InterpreterCreateQuery.cpp` 撤掉两处补回导致 `Replicated` 库建表失败 & 设置来源分裂
- **我们怎么做**：
  1. `InterpreterCreateQuery.cpp:2737-2744`：Phase 0 撤掉了对 `StorageSharedMergeTree` 的识别，仅检查 `castStorage<StorageReplicatedMergeTree>`。一旦开启 `database_replicated_allow_only_replicated_engine = 1`（Cloud 环境默认开），在 `Replicated` 库里建 `SharedMergeTree` 表直接报错 `UNKNOWN_STORAGE`。
  2. `InterpreterCreateQuery.cpp:904-905` vs `registerStorageMergeTree.cpp:707`：前者只认 `startsWith(engine.name, "Replicated")`，故 `SharedMergeTree` 建表补写 `enable_block_number_column`/`enable_block_offset_column` 时读的是 `<merge_tree>`；但后者 `isReplicated()` 认 `Shared`，故构造引擎读的是 `<replicated_merge_tree>`！两处不一致。
  3. `InterpreterCreateQuery.cpp:3710`：`{uuid}` 宏跨复制检查仅认 `startsWith(name, "Replicated")`，漏掉 `"Shared"`。
- **官方怎么做**：在 Cloud 构建下，这些 `Replicated` 判定点统一覆盖 `Shared*MergeTree`。
- **依据**：`InterpreterCreateQuery.cpp:904, 1918, 2737, 3710`；`registerStorageMergeTree.cpp:226-231, 707`；`phase0-cloud-structure-plan.md:61-62`。
- **建议改法**：在 `#if CLICKHOUSE_CLOUD` 块中补回这三处对 `Shared` / `StorageSharedMergeTree` 的识别（属于与 `:1918`、`DatabaseReplicated.cpp:1258` 一致的官方云分派，不是打功能补丁）。
- **影响**：基础引擎（Phase 0）。

#### C-9. 缺失 `system.virtual_parts` 与 `system.shared_merge_tree_fetches`，且 `system.replicas` 与官方指标大量留空
- **我们怎么做**：
  1. `system.virtual_parts` 和 `system.shared_merge_tree_fetches` 在现有代码和三条线设计中**完全未规划**；
  2. `system.replicas`（`StorageSharedMergeTree.cpp:835-875`）已接入，但 `future_parts` 恒为 0、`last_queue_update`/`last_queue_update_exception` 恒为 0/空、`readonly_start_time` 在启动初始化只读时未填（仅 `session_lost_time != 0` 时填）；
  3. 官方已声明的 ~15 个 `SharedMergeTree*` CurrentMetrics 和 ~25 个 ProfileEvents，现有代码只更新了 1 个 metric 和 9 个 events（如 `SharedMergeTreeOutdatedPartsInKeeper`、`SharedMergeTreeCondemnedPartsInKeeper`、`SharedMergeTreeVirtualPartsUpdates*`、`SharedMergeTreeMergeMutationAssignment*`、`SharedMergeTreeLoadChecksumAndIndexesMicroseconds` 等全部恒为 0）。
- **官方怎么做**：官方文档把 `system.virtual_parts` 和 `system.shared_merge_tree_fetches` 作为 SMT 替代 `system.replication_queue`/`system.replicated_fetches` 的标准自省表；官方 `utils/auto-bisect/tests/test_wp.sh:37,49` 和 `utils/query-latency-analyzer/index.html:209-220` 直接查询 `system.virtual_parts` 与上述 ProfileEvents。
- **依据**：`web/04-docs-sharedmergetree.md:60-68`；`local/tests.md:2628-2655`；`CurrentMetrics.cpp:460-476`；`ProfileEvents.cpp:1405-1434`。
- **建议改法**：补齐 `system.replicas` 的 `future_parts`（未产出合并/变更数）、`readonly_start_time`、最近同步时间/异常；接入已声明的官方 `SharedMergeTree*` metrics/events；规划 `system.virtual_parts` 和 `system.shared_merge_tree_fetches`（具体列结构见 (d) 类）。
- **影响**：基础引擎、三条线共用自省层。

#### C-10. 官方设置语义偏差、忽略及未命名自定义设置
- **我们怎么做**：
  1. `parts_kill_delay_period`（`SharedMergeTreeCleanup.cpp:503, 535`）：被当作“进 `/condemned` 后再等多少秒才删”的冷却期，而循环周期仍用 `cleanup_delay_period`，并忽略 `parts_kill_delay_period_random_add` 与 `parts_killer_pool_size`；
  2. `shared_merge_tree_use_too_many_parts_count_from_virtual_parts`（默认 `0`）：`StorageSharedMergeTree.cpp:1917-1941` 无视该设置，始终按全表 `common_parts` 计数；
  3. `shared_merge_tree_initial_parts_update_backoff_ms`（50ms）/ `max_parts_update_backoff_ms`（5000ms）：在 `SharedMergeTreeSync.cpp:69-70` 硬编码为 `100ms`/`60000ms`；
  4. `shared_merge_tree_disable_merges_and_mutations_assignment = 1`：`SharedMergeTreeMerges.cpp:754-757` 仍会继续接管已分配但未产出的合并；
  5. `optimize_skip_merged_partitions`：`SharedMergeTreeMerges.cpp:361-363` 硬编码 `false`（带 `TODO`）；
  6. `replicated_deduplication_window_for_async_inserts` / `_seconds`：`SharedMergeTreeCleanup.cpp:755-756` 完全忽略；
  7. `shared_merge_tree_max_suspicious_broken_parts(_bytes)`（默认 0）：未读取执行；
  8. 线 B（`line-b:L362, L703`）为 `MOVE` 重试总时限提出了一个**未命名的自定义设置**（默认 60 秒）；
  9. `SYSTEM WAIT LOADING PARTS`（`InterpreterSystemQuery.cpp:2285`）对 SMT 立即返回，不等异步初始化完成。
- **官方怎么做**：使用官方 `ServerSettings`/`MergeTreeSettings` 定义的语义与默认值，不造新设置名（`MOVE` 可复用 `receive_timeout` 或 `lock_acquire_timeout` 等官方已有超时设置）。
- **依据**：`ServerSettings.cpp:1362-1373`、`02491_part_log_has_table_uuid.sh:4-5`（明确 `PartsKillerThread` 按 `parts_kill_delay_period` 周期运行）；`MergeTreeSettings.cpp:1548-1695, 2064-2280`。
- **建议改法**：逐项改为读取官方已有设置并对齐语义；线 B `MOVE` 超时改用官方已有设置（如 `lock_acquire_timeout`）而非自造新设置。
- **影响**：基础引擎、线 A、线 B。

#### C-11. 三条线之间的设计冲突、漏审 ALTER 命令与旧稿残留（必须合流前修正）
- **我们怎么做**：
  1. **`MetadataStorageFromKeeper::createHardLink` 三线互殴**：线 A 契约 K4（`line-a:L383, L387, L650`）**要求**允许同表同代硬链接作为对象借用前置条件；线 B 规则 K5（`line-b:L134, L147`）**无条件拒绝全部 `createHardLink`（含同表）**；线 C 规则 C3（`line-c:L307`）禁止向临时块目录硬链接（与线 A `MutateTask` 写入 `tmp_mut_*` 时硬链接未改列直接冲突！）。
  2. **线 B 分区白名单漏掉线 A 的 `CLEAR ... IN PARTITION`**：线 B（`line-b:L219-225`）把 `checkAlterPartitionIsPossible` 改成白名单，未列入 `CLEAR COLUMN / CLEAR INDEX / CLEAR PROJECTION IN PARTITION`。
  3. **线 A 漏逐一核对的 ALTER 命令**：`APPLY DELETED MASK`（13 个测试仅 1 个标 `no-shared-merge-tree`）、`REWRITE PARTS`（10 个仅 1 个标）、`MODIFY SAMPLE BY`（4 个、0 个标）、`REMOVE TTL`（9 个仅 1 个标）、`ADD/DROP/MATERIALIZE/CLEAR STATISTIC`（注：文档 `statistics.mdx` 标 `CloudNotSupportedBadge`，但 23 个 `ADD STATISTIC` / 24 个 `MATERIALIZE STATISTIC` 测试无 `no-shared-merge-tree`，引擎层本身支持）。
  4. **线 A 第 12 稿通过 `照第二稿` 残留两条 Q10 改前限制**：`line-a:L515` 继承 `line-a-r2:L528`（`KILL 解除（RENAME 除外）`）；`line-a:L537` 继承 `line-a-r2:L556`（测试仍写 `KILL 改名变更被拒`）。
  5. **现有代码 `supportsBackupPartition()` 继承为 `true`**（`MergeTreeData.h:1141`），但 `backupData`/`restoreDataFromBackup` 抛 `NOT_IMPLEMENTED`（线 B 落地后自愈）。
- **官方怎么做**：引擎内部硬链接（同表 mutation/clone）、投影、补丁块、`CLEAR ... IN PARTITION`、所有合法 `ALTER` 命令和 `KILL MUTATION` 统一协调工作，互不冲突。
- **依据**：上述 `line-a`、`line-b`、`line-c` 原文及 `tests/queries/0_stateless/` 统计。
- **建议改法**：在进入编码前统一 `MetadataStorageFromKeeper` 契约（允许同表同代内合法硬链接，仅拒跨表/跨代硬链接；C 线 GC 取消“禁止借用”假设）；合并 A/B 的 `checkAlterPartitionIsPossible`；清理线 A `r2` 两处 Q10 残留；线 A 补全对 `APPLY DELETED MASK`/`REWRITE PARTS`/`MODIFY SAMPLE BY`/`REMOVE TTL`/`STATISTIC` 的验证用例。
- **影响**：线 A、线 B、线 C 全部三条线。

---

## 二、(b) 类：偏离但有充分理由（共享存储或阶段性边界差异）

| # | 偏离点 | 我们的做法 | 官方做法与依据 | 理由是否成立及代价 |
|---|---|---|---|---|
| **B-1** | **盘层 `MetadataStorageFromKeeper` 未真把元数据放 Keeper，改用表级 `/manifests/<part_id>` + 本地盘元数据** | `MetadataStorageFromKeeper` 内部包装 `MetadataStorageFromDisk`（`MetadataStorageFromKeeper.cpp:29-38`），不删对象；块文件清单放表级 `<zk>/manifests/<part_id>` | 官方 `s3_with_keeper` 在盘层把每个文件元数据存 Keeper（26.9 起可选 `blobs_list` 合并为单节点，`MergeTreeSettings.cpp:2213`），通过 `MetaInKeeperCommitOptions::additional_requests` 原子提交（`DiskCommitTransactionOptions.h:18-56`） | **理由成立（阶段性架构选择）**。等价于官方 26.8/26.9 新引入的 `blobs_list` 思路，大幅减少 Keeper 节点数且规避写整套盘层 Keeper 事务。**代价**：(1) 非 SMT 表放 `s3_with_keeper` 会永久漏对象（必须运维禁止或由 K3/K7 拦截）；(2) 不兼容官方 `s3_with_keeper` 存量 Keeper 树与 `DataPartStorage::tryCommitTransaction`。 |
| **B-2** | **无副本间 HTTP 通信（改用 Keeper `/pins` 确认旧块 + 直连 S3 加载元数据）** | 旧块用 `/pins/<part_id>/<r>-<sid>` 确认无人使用，会话过期立即停读；元数据全从 S3 加载；无 parts-update leader、无合并协调者（coordinated merges）、无缓存预热（CacheWarmer） | 官方用节点间 HTTP 做 outdated 确认（`OutdatedPartsQuorumThread`）、leader 分发 virtual parts、peer 拉取元数据提示缓存，26.6 起默认开启合并协调者（`MergeTreeSettings.cpp:2086-2239`、`ProfileEvents.cpp`） | **理由成立**。中小规模副本下显著降低协议复杂度和网络面；语义上对 SQL 用户透明。**代价**：(1) 副本数上百时 Keeper 压力大于官方；(2) 会话抖动时当前节点查询会立即失败（官方靠 HTTP 确认 + cutoff 窗口容忍更久）；(3) 25+ 个与协调者/leader/HTTP 相关的 `shared_merge_tree_*` 设置暂不生效。 |
| **B-3** | **全表单一 `/block_number`（替代官方按分区 `/block_numbers/<p>`）** | 全表一个 CAS 计数器（`StorageSharedMergeTree.cpp:422`），照官方作者 SRMT PR `#136245` | 官方 SMT 按分区分配块号（`StorageSharedMergeTree::allocateBlockNumbersInAffectedPartitions`，`web/62:L54, L99`；`system.mutations.block_numbers` 按分区记录） | **理由基本成立，但有两点明确代价**。好处是无在途块号锁、多分区写入/变更一次 CAS。**代价**：(1) 线 A `IN PARTITION` 变更会触发其它分区的整块克隆（`line-a:L80`）；(2) `MOVE PARTITION` 与源表**任意分区**的写入竞争同一个 `/block_number`（`line-b:L355`）；(3) 若 `system.mutations` 输出 `block_numbers` 列需决定如何展示。 |
| **B-4** | **`SharedDatabaseCatalog` / `ENGINE = Shared` 数据库暂用桩（`initialized() = false`）** | `DatabaseShared` 未注册，`SharedDatabaseCatalog` 返回关闭/抛 `NOT_IMPLEMENTED`（`phase0:L82, L94-95`）；多副本 DDL 依赖 `DatabaseReplicated` | 官方 Cloud 默认用 `ENGINE = Shared` + Shared Catalog（`web/05`、`web/06`、`web/02`），支持 `CTAS`、8 小时 `UNDROP`、`MODIFY SETTING ... ON LOCAL GROUP`、无状态删表回收 | **理由成立**。Shared Catalog 是独立于 SMT 表引擎的分布式元数据目录系统，体量与 SMT 相当。**代价**：不支持 `CREATE DATABASE ... ENGINE = Shared`、`UNDROP TABLE`、Shared 库下 `CTAS`、`ON LOCAL GROUP` 设置覆盖。 |
| **B-5** | **备份暂不做轻量快照（`experimental_lightweight_snapshot`）与可续传备份** | 线 B 遇到 `experimental_lightweight_snapshot` / `BACKUP FROM SNAPSHOT` 直接报错（`line-b:L506, L681`）；`BackupLightweightSnapshot.cpp` / `BackupResumer.cpp` 为桩 | 官方 Cloud 支持轻量快照（`/clickhouse/snapshot/committed/{id}` + `SnapshotCleaner`，`web/19`、`ServerSettings.cpp:1374-1379`）与可续传备份 | **理由成立**。轻量快照是 Cloud 独立的实验性备份体系，需配套锁注册表与 `SnapshotCleaner`；显式报错不降级符合安全原则。 |
| **B-6** | **`make_distributed_plan = 1` 与无状态工作节点（On-Demand Compute）暂拒绝** | `ReadFromMergeTreeAtWorker::canCreateFrom()` 返回假，`StorageSharedMergeTree::read()` 拒绝 `make_distributed_plan = 1`（`line-c:L111, L158`） | 官方 Cloud 私有分布式执行计划依赖 `StatelessWorkersProvider` + `ReadFromMergeTreeAtWorker`（`makeDistributed.cpp:1498-1517`）；连官方 `tests/clickhouse-test:6518` 在 Cloud 测试里也跳过 `Setting make_distributed_plan should not be changed` | **理由成立**。依赖闭源无状态算力调度平台，与本地并行副本正交。 |
| **B-7** | **`SYSTEM DROP REPLICA ... FROM ZKPATH` 拦截 SMT 路径** | `InterpreterSystemQuery.cpp:1779-1782` 发现路径下有 `/manifests` 就抛 `NOT_IMPLEMENTED` | 官方无公开文档说明 `FROM ZKPATH` 用于 SMT，若不拦截则会按 RMT 逻辑删 `/replicas/<r>` 而破坏我们的表状态（`phase0:L116`） | **理由成立**（必要安全保护，避免误删坏表）。 |
| **B-8** | **测试配置中部分 Cloud 默认值回退 & 未实现 `cloud_mode_engine` 自动改写引擎** | `CMakeLists.txt:26` 打开 `CLICKHOUSE_CLOUD=1` 使 `min_bytes_for_wide_part=1GiB`、`max_table_size_to_drop=0` 生效，测试配置手工改回 10MiB / 300s；未实现 `InterpreterCreateQuery::convertTableEngineForCloud`（`cloud_mode_engine=2`） | 官方 Cloud 通过 profile 设置 `cloud_mode=1`、`cloud_mode_engine=2`、`default_table_engine=SharedMergeTree`、`alter_sync=0`、`mutations_sync=0`、`restore_replicated_merge_tree_to_shared_merge_tree=1`（`local/tests.md:2696-2715`、`web/15:L587-613`） | **理由成立（需明确区分引擎编译默认 vs 部署 profile）**。`min_bytes_for_wide_part=1GiB` 等编译默认已与官方一致；测试配置因需对照开源期望才临时改回。若后续需要“用户写 `ENGINE=MergeTree` 自动转 `SharedMergeTree`”，再补 `convertTableEngineForCloud`。 |
| **B-9** | **Iceberg 云端压缩桩、`DistributedCache` / `KMS` / `EnabledMaskingPolicies` / `SharedSet` / `SharedJoin` 等非 SMT 云桩** | Phase 0 为通过 `CLICKHOUSE_CLOUD=1` 编译添加的最小桩（`phase0:L78-98`），其中 Iceberg `OPTIMIZE` 因开关打开切到云桩而失效 | 这些均为 ClickHouse Cloud 独立闭源子系统，与 SMT 引擎无关 | **理由成立**（打开 `CLICKHOUSE_CLOUD=1` 的固有伴随代价，已在 Phase 0 透明记录）。 |
| **B-10** | **跨表分区操作（`ATTACH FROM / REPLACE / MOVE`）首版要求同一存储身份且同一盘名、同一 Keeper 集群** | 线 B（`line-b:L175, L334`）要求两表同存储身份、同盘名，且 `MOVE` 要求同 Keeper 集群 | 官方 `s3_with_keeper` 集群通常全表共用同一共享 S3 盘与默认 Keeper（`02735` 证实 SMT 不支持辅助 ZooKeeper，`local/tests.md:1631`） | **理由成立**。官方 SMT 本就不支持辅助 ZooKeeper 且单共享对象存储。 |

---

## 三、(d) 类：查不到官方依据、无法判断

1. **官方 `system.virtual_parts` 与 `system.shared_merge_tree_fetches` 的精确列 schema**：
   - 官方文档（`web/04:L62-68`、`web/00-index.md:L72`）确认两张表存在并说明用途，但对应的 system-tables 文档页均为 HTTP 404，开源树中也没有两张表的列定义；若要复刻，列名与类型只能按功能自行设计，无法保证与官方逐列一致。
2. **官方 `KILL MUTATION` 对在途任务的精确取消边界**：
   - 公开资料证实官方支持取消 ALTER 变更、保留 `is_killed = 1`（`kill.mdx`、`01414`、`04165`），但公开测试 `00834_kill_mutation_replicated_zookeeper.sh` 和 `01414_mutations_and_errors_zookeeper.sh` 均标 `no-shared-merge-tree: kill mutation looks different for shared merge tree, implemented another test`（`local/tests.md:1493, 1548`）。官方是否允许“已过取消界但尚未提交的尝试继续发布”（线 A 的弱取消语义 `line-a:L296`）无法从公开证据核实。
3. **官方 SMT 对 `DROP/RENAME COLUMN` 与进行中变更的依赖检查细节**：
   - `02597_column_delete_and_replication.sql`、`02597_column_update_and_replication.sql`、`02597_column_update_tricky_expression_and_replication.sql` 仅注明 `in SMT this works differently`（`local/tests.md:1622-1627`），线 A 沿用 RMT/SRMT 检查（过滤已 KILL 变更，`line-a:L973-975`），无法确定是否与官方完全一致。
4. **官方 `DETACH PARTITION` 在多副本间 `detached/` 目录的可见性与跨副本 `ATTACH` 语义**：
   - `03822_attach_with_unknown_projection.sh` 注明官方 SMT 中一机 `DETACH` 会影响另一机（与线 B 一致），`00753_alter_attach.sql` 在同副本 `DETACH` 后立即 `ATTACH` 成功；但官方 SMT 在**副本 B 上去 `ATTACH` 副本 A `DETACH` 的分区**是否可行、以及 `detached/` 元数据是否存放在 Keeper 共享目录下，公开资料查无定论。
5. **官方 `MOVE/REPLACE/ATTACH PARTITION` 是否跳过粒度一致性检查**：
   - `04150_move_partition_inconsistent_granularity.sql`（`local/tests.md:1850-1855`）注释称官方 SMT 不走 RMT 的 `canReplacePartition` 粒度检查（因为 SMT 允许不同粒度共存）。但官方 SMT 在跨表移分区时究竟做哪些 schema/setting 兼容性校验，闭源不可查。
6. **官方 `table_readonly` 表设置在 SMT 上究竟接受还是拒绝**：
   - 两条官方测试注释互相矛盾：`04062_table_readonly_replicated.sh:4` 说 SMT 建表时**不拒绝** `table_readonly`，而 `04357_table_readonly_background_moves.sh:6` 说 RMT/SMT 都拒绝 `table_readonly`（`local/tests.md:1824-1826, 1955-1956`）。
7. **官方 `clickhouse shared-merge-tree-garbage-cleaner` 的命令行参数与内部协议**：
   - 开源树仅在 `programs/main.cpp:105, 189` 暴露入口名 `mainEntryClickHouseSharedMergeTreeGarbageCleaner`，所有 CLI 参数、Keeper 节点（`/gc/*`）、报告格式均无公开线索；线 C 的 CLI 与双阶段 epoch 协议属于自创方案，无法与官方内部比对。
8. **官方 `RESTORE` 期间是否允许并发写入（非空表 vs 空表锁）**：
   - Issue `#114266`（`web/62:L472`）说明官方 SMT 的空表检查甚至只读了本地状态（`read_from_zookeeper = false`），大概率没有线 B 那样阻塞全表写入的 `/restore_lock`；但是否有其他内部并发保护无从核实。
9. **官方 `SYSTEM SYNC REPLICA ... LIGHTWEIGHT FROM 'srcReplica'` 在 SMT 上的行为**：
   - `02962_system_sync_replica_lightweight_from_modifier.sh` 标了 `no-shared-merge-tree`（无理由说明），我们报 `NOT_IMPLEMENTED`（`InterpreterSystemQuery.cpp:2241-2242`）大概率合理，但官方究竟是报错还是忽略 `FROM` 查不到依据。

---

## 四、“特别检查” 17 项总览（含 (a) 类一致项索引）

| 检查项 | 分类 | 现状结论与定位 |
|---|---|---|
| 1. **KILL / 取消** | **(a) + (c) + (d)** | Q10 允许取消 ALTER 与官方一致 **(a)**；线 A 残留 2 处 `r2` 禁止 KILL 改名文本 **(c: C-11)**；弱取消边界无法查证 **(d)**。 |
| 2. **ALTER 各命令** | **(a) + (c)** | 基本 T1/T2/T3、`IN PARTITION ALL` 26.8 拒绝（`00753:84-86`）、允许非确定性变更 **(a)**；漏用 `isSMTReadonlySetting`、纯本地设置且运行期禁改 `produce_settings` **(c: C-S10)**；线 B 白名单漏 `CLEAR ... IN PARTITION`、线 A 漏核对 `APPLY DELETED MASK`/`REWRITE PARTS`/`MODIFY SAMPLE BY`/`REMOVE TTL`/`STATISTIC` **(c: C-11)**。 |
| 3. **轻量删除 / 更新** | **(c)** | 现有代码禁用；线 A A3/A4 补齐，但 **A4 禁止补丁块合并** **(c: C-S3)**、线 B 拒含补丁块分区做分区操作/恢复 **(c: C-S6)**。 |
| 4. **分区命令（FREEZE / FETCH / FORGET / 来源表）** | **(a) + (c)** | 来源表限定 Shared→Shared（`02731`/`04338`）、拒 `FETCH PARTITION`（`00715`）、拒 `MOVE TO DISK/VOLUME/SHARD`（`05842`）、拒 `REPLACE ALL` **(a)**；拒 `FREEZE/UNFREEZE` **(c: C-6)**、拒 `FORGET PARTITION` 且不做空分区清理 **(c: C-7)**、REPLACE 出错永久封表 **(c: C-S4)**、拒投影/补丁块 **(c: C-S6)**、拒未登记 `detached/` **(c: C-S7)**。 |
| 5. **备份恢复** | **(a) + (b) + (c)** | 备份协调改回官方 `BackupCoordinationReplicatedTables`（Q14）、支持 `restore_replicated_merge_tree_to_shared_merge_tree` **(a)**；轻量快照/续传暂不做 **(b: B-5)**；拒 `allow_non_empty_tables=1` 与 `restore_broken_parts_as_detached=1` **(c: C-S5)**、拒带投影/补丁块恢复 **(c: C-S6)**。 |
| 6. **并行副本（自定义键、采样键、JOIN/IN）** | **(b) + (c)** | 拒 `make_distributed_plan` 合理 **(b: B-6)**；线 C 拒 `prefer_local_join=1`、`allow_in_with_subquery=1`、`custom_key`、采样键、`plan_based`、`serialize_query_plan`、关 trivial count 优化全部属于因求简引入的偏离 **(c: C-S8)**。 |
| 7. **TTL（含 `ttl_only_drop_parts`）** | **(a) + (c)** | 拒 `TTL ... TO DISK/VOLUME` 与官方一致 **(a)**；线 A 拒绝 `ttl_only_drop_parts = 1` 且加载封表为重大偏离 **(c: C-S1)**。 |
| 8. **SYSTEM 命令** | **(a) + (b) + (c)** | 停合并同步停变更分配（`02440`）、忽略 `CLEANUP`/`REPLICATED SENDS`/`REPLICATION QUEUES`/`PULLING REPLICATION LOG` **(a)**；拦 `DROP REPLICA FROM ZKPATH` **(b: B-7)**；缺 `RESTART REPLICA(S)` **(c: C-3)**、线 C 借 `STOP FETCHES` 而非 `VIRTUAL PARTS UPDATE` **(c: C-4)**、`SYNC REPLICA` 默认走 `STRICT` 而非 `LIGHTWEIGHT` **(c: C-5)**、`WAIT LOADING PARTS` 直接返回 **(c: C-10)**。 |
| 9. **system 表（replicas / mutations / parts 等）** | **(a) + (c) + (d)** | `system.parts`/`merges`/`part_log` 基本一致 **(a)**；缺 `system.virtual_parts` 与 `system.shared_merge_tree_fetches`、`system.replicas` 缺 `future_parts`/启动只读时间/同步异常、官方指标大多恒 0 **(c: C-9)**；两张 Cloud 系统表具体列定义无公开依据 **(d)**。 |
| 10. **设置名是否用官方已有名字** | **(b) + (c)** | 未自造表设置名；但 `parts_kill_delay_period` 语义用歪、多项官方设置被忽略/硬编码、线 B 拟增未命名 MOVE 超时设置 **(c: C-10)**；协调者/leader/HTTP 类设置暂不支持 **(b: B-2)**。 |
| 11. **块号从 1 开始** | **(c)** | 重大偏离：我们从 `1`（`all_1_1_0`），官方 SMT 从 `0`（`all_0_0_0`）**(c: C-1)**。 |
| 12. **去重** | **(a) + (c)** | 主流程复用 `AsyncBlockIDsCache<StorageSharedMergeTree>` 与 `<zk>/blocks`、删分区清去重块 **(a)**；忽略 `replicated_deduplication_window_for_async_inserts(_seconds)` **(c: C-10)**。 |
| 13. **`insert_quorum`** | **(a)** | 与官方一致：SMT 所有写入均经 Keeper 共识提交，`insert_quorum` / `insert_quorum_parallel` 不适用、忽略不走 RMT quorum 逻辑（`web/04:L126-128`、9 个 `no-shared-merge-tree: No quorum` 测试）。 |
| 14. **`select_sequential_consistency`** | **(c)** | 重大偏离：现有代码与线 C 均报 `NOT_IMPLEMENTED`，三条线全未做；官方 SMT 原生支持 **(c: C-2)**。 |
| 15. **事务** | **(a)** | 与官方 26.8 一致：`supportsTransactions() == false`（`clickhouse-test:3107`、`_cloud_unsupported_features.mdx`）。 |
| 16. **Replicated / Shared 库行为** | **(a) + (b) + (c)** | 拒 Ordinary 库与临时表 **(a)**；`DatabaseShared`/`SharedDatabaseCatalog` 暂桩 **(b: B-4)**；`InterpreterCreateQuery.cpp:2737, 3710, 904` 漏认 Shared 导致 `database_replicated_allow_only_replicated_engine=1` 建表失败与设置来源分裂 **(c: C-8)**。 |
| 17. **默认值（云版默认值）** | **(b) + (c)** | 打开 `CLICKHOUSE_CLOUD=1` 自动生效 `min_bytes_for_wide_part=1GiB`、`max_table_size_to_drop=0` **(a/b)**；测试配置改回 10MiB/300s 与未做 `convertTableEngineForCloud` **(b: B-8)**；建表读取 `<merge_tree>` 与构造读取 `<replicated_merge_tree>` 不一致 **(c: C-8)**。 |
