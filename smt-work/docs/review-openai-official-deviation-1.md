# SharedMergeTree 全局偏离审查（2026-12-16）

## (c) 应改回官方的清单

**先改分区分号，再定 A、B 的提交协议。** 现在用全表一个计数器，从 1 开始。官方从 0 开始，不同分区能各自拿到 0。只把初值改成 -1 仍然不对。第二个应先改的是盘元数据。现在盘只管本地文件，表再写 Keeper 清单。A、B、C 在这个基础上各加一套保护。三条线应先统一对象归属和提交方式。

范围：`ClickHouse-cloud` 的 `smt-cloud`，HEAD `e22646f4c`，相对 `v26.8.65.19-lts`。包含当时未提交的 `MetadataStorageFromKeeper.{h,cpp}` 和 `src/Planner/CollectSets.cpp`。审查中 A 更新到第十二稿，按第 27 节处理 KILL；B 按第十稿第 19–20 节；C 按第五稿。未改代码，未编译、未跑测试、未访问 Cloud。下文测试都是**读过的预期，不是实跑结果**。

定位：A/B/C 指 `docs/2026-12-16-line-{a-alter-mutations,b-variants-partitions-backup,c-parallel-replicas-orphan-gc}-design.md`。第 0 步指 `2026-12-16-phase0-cloud-structure-plan.md`。`web/NN` 指 `docs/official-sources/web/NN-*`，`local/` 同理。`S` = `src/Storages/StorageSharedMergeTree.cpp`；`Commit/Sync/Sink/Merges/Partitions/Cleanup` = `src/Storages/SharedMergeTree/SharedMergeTree<名>.cpp`；`MT设置` = `src/Storages/MergeTree/MergeTreeSettings.cpp`；`设置` = `src/Core/Settings.cpp`。测试在 `tests/queries/0_stateless/`。

证据顺序：26.8 源码和明确点名 SMT 的测试注释优先；其次是官方文档、替换后确实触发该路径的测试；最后是公开 PR、设置、指标给出的结构线索。`tests/clickhouse-test:271–280,394–399,513–543,2871–2896,2996–3034` 区分替换 RMT、替换普通表、Cloud 和 Shared Catalog。Cloud 还会去掉路径、过滤 `replica`、`no-replicated-database` 等。私有跳过名单不在公开树。**没有排除标签不等于所有模式都运行，更不等于语句应成功**。下文“替换测试”只说明应兼容的目标；未把私有实现猜成事实。

### 因“求简”引入的偏离

先列有行为反证的限制。后半表区分“自加的人工要求”和“闭源端真实故障处理”。后一项不明时，列入 (d)，不据此宣称官方能自动恢复。

| # / 线 | 我们的限制 | 官方依据与实际差异 | 建议 |
|---|---|---|---|
| 简1 A | A:206,559,564 禁 `ttl_only_drop_parts=1`，含建表、ATTACH、重启、MODIFY、RESET 和服务器默认值。重启甚至可能只读 | `03285_materialize_ttl_only_drop_parts.sql:3–24` 明确建表为 1，再两次改 TTL；另见 `03460`、`04042` 同设置用例。普通表替换证据。不见 SMT 专门禁令。该设置只按整块过期处理，不是搬盘 | 删除全局禁令。按 26.8 原有 TTL 选择和执行逻辑决定整块删除、重算或重写。分配和执行用同一设置快照。验收混合过期、全过期、重启和 MATERIALIZE TTL |
| 简2 A | A:636 不合并补丁与补丁，只把补丁应用到普通块 | `03100_lwu_09_different_structure.sql:9–32` 显式关 `apply_patches_on_merge`，对两个补丁分区执行 FINAL；`.reference:21–23` 要求合并后的补丁名、层级和行数。另有 `_v1`。`web/11:488` 说明补丁可互相合并 | 同列组补丁按官方合并条件选择。不能跨仍有普通块、在途合并或变更要用的数据版本。分开验收“合并补丁”和“应用补丁” |
| 简3 B | B:177 要对来源每个块执行 RMT 的 `canReplacePartition` 粒度检查 | **直接反证**：`04150_move_partition_inconsistent_granularity.sql:1–13,46–64` 明说私有 CI 中 SMT 不走该检查，RMT 的 `BAD_ARGUMENTS` 不成立。`MT设置:3202–3211` 说明每块自带粒度 | 去掉这道额外检查，保留真正的表结构、格式和读取兼容性校验。不要简单把整份 04150 的 RMT 错误预期搬过来 |
| 简4 B | B:225,466 一律禁止 FREEZE/UNFREEZE | `03612_freeze_partition_parallel_verbose_zookeeper.sh:17–39` 用可替换 RMT，要求全表、单分区冻结和混合 ATTACH 成功；参考输出有 backup_name。`01417_freeze_partition_verbose.sh:45–63` 补 UNFREEZE（普通表替换，较弱）。`00753_alter_attach.sql:87` 只禁显式 `PARTITION ALL` | 不能让冻结目录裸指向会被回收的对象。用可持续的对象引用或独立副本，支持释放；分别验证表级和 SYSTEM UNFREEZE。不能用禁 ALL 推出禁全表冻结 |
| 简5 B | B:468 因本地监听要求永久保留分区，拒绝 FORGET | `02995_forget_partition.sh:19,28–47` 要求活跃或不存在时报 `CANNOT_FORGET_PARTITION`，已清空的分区成功，查询 `/block_numbers`。`MT设置:2275–2280` 明确 SMT 默认自动清空分区元数据，寿命 86400 秒 | 实现空分区生命周期和并发重建。FORGET 与自动清理共用判空、版本检查。不能简单删 `/parts`，也不能把永久保留说成官方约束 |
| 简6 B | B:568 即使显式 `allow_non_empty_tables=1` 也拒绝 | `Backups/RestoreSettings.h:114–118` 定义显式允许，`StorageReplicatedMergeTree.cpp:12000–12016`、`MergeTreeData.cpp:9010` 只在未允许时判空；`web/62:437–441` 也描述 SMT 现有表恢复。**按已定 RMT 基准**有偏离；SMT 私有开关实现未见 | 默认仍拒绝非空；明确设 1 时按追加语义恢复，不覆盖已有数据。并发、重试去重及复制协调单独验收 |
| 简7 C | C:112–119,157–171 要求 `parallel_replicas_prefer_local_join=0` 且 `parallel_replicas_allow_in_with_subquery=0`。即使单表，两个默认值也会触发拒绝。改测试配置规避 | `设置:8286–8299` 两者默认真。`02967_parallel_replicas_joins_and_analyzer.sql.j2:9–11,31` 切换设置；`Planner/PlannerJoinTree.cpp:2499–2534` 区分分活侧、本地侧和 GLOBAL。`web/14:360` 提醒复杂查询有限制，没要求全局关两项 | 取消按设置值封杀。按实际查询计划选择；无另一侧就不检查。适合时沿用原计划，否则走官方 GLOBAL/回退/强制并行报错分支。保留落后右表的正确性测试；不把默认配置改成拒绝测试 |
| 简8 C | C:122,157 拒绝两种自定义键和采样键分片 | `02535_max_parallel_replicas_custom_key_rmt.sh:10–20,27–35` 覆盖 `custom_key_sampling/range` 和 1–3 副本；`00193_parallel_replicas.sql:23–51` 覆盖 `sampling_key`（普通表替换）。`MergeTreeDataSelectExecutor.cpp:375–393` 有指定分片条件。普通 `SAMPLE` 是另一件事 | 复用原来的分片条件、过滤和适用性判断。按查询要求保证可见集合；不能拿各副本不同的集合硬拼。保留上游已有组合限制，如 `04631_parallel_replicas_custom_key_with_fill_interpolate.sql:7–10` 所述自定义键与序列化限制 |
| 简9 C | C:117–119,158–162 全禁计划式、并行加 `serialize_query_plan=1`、跟随方非分活读和 `make_distributed_plan` | `04617_pr_plan_based_materialized_view.sql:18,31`、`04653_pr_plan_based_in_subquery.sql:1–19`、`05019_cascades_replicated_total_rows.sql`；`Processors/QueryPlan/Optimizations/Cascades/Rules/ReplicatedReadImplementation.cpp:36–40` 明认共享存储。`ReadFromMergeTreeAtWorker.cpp:15–27` 现为桩。并非所有组合官方都支持 | 让原计划器决定能否走并行；在取快照、反序列化和快速计数入口补一致性。不得把仅某些组合不支持扩大成引擎层禁令。任务式、计划式、无状态工作节点分开验收 |
| 简10 A/B | B:126,566 禁投影、补丁块的复制和恢复；A:509 又打算支持投影。B:147 禁所有硬链接，A:385 要求同表硬链接 | `04758_alter_modify_projection_settings_replicated.sql:10–29`、`03100_lwu_09_different_structure` 证明两者都是有效表数据；`MergeTreeData.cpp:8988` 起是通用恢复入口。`CurrentMetrics.cpp:463` 明确有对象共用。单独搬补丁不等于恢复完整表 | 不能交付只能写、不能恢复的投影表。联合验收整表备份恢复、复制完整分区；单独移补丁的语义另查。统一盘级引用规则，别让 B 的全禁破坏 A |

**以下是因求简额外规定的处置方式。建议撤掉它们作为最终验收条件。未找到官方同一故障的处理代码，故障细节归 (d)。**

| # / 线 | 我们的规则 | 证据、判断和建议 |
|---|---|---|
| 简11 A | A:410–422 把确定超限写成持久 `too_large`，全体不再接管；去重合并可挡全表结构 ALTER。人工 KILL、恢复备份或删来源数据 | `MT设置:1692–1695` 有清理阻塞块任务；`Common/ProfileEvents.cpp:1376–1379` 有分配冲突指标。**都不能证明官方怎样处理超限**。限制 Keeper 单次请求有理由，永久卡表且只能有损处理没有依据。建议提交前限制候选，区分可拆的普通合并和不能改变范围的 FINAL/DEDUPLICATE；确定无法发布时保住来源、解除未产出占用并明确报错。不要对同一超大请求无限重试，也不要把删数据当恢复规范 |
| 简12 A | A:202–205 执行中拒绝改设置；停机改配置可令所有服务都不能产出，靠人工改回；A:214,549 未产出去重合并挡所有结构 ALTER | 官方有结构版本和设置检查，不见按本机正在使用的设置拒绝所有修改的契约。`MT设置:3202–3211` 反而允许更多变更。保留结果语义一致，优先让任务使用确定的设置和结构版本；只挡真正冲突的操作。是否允许任意并发仍需实证 |
| 简13 B | B:400–402,599,602 REPLACE 开始改可见状态后，一处异常就封住本机整表，需 DETACH/ATTACH；连不相关分区也停 | `web/04:150` 说以 Keeper 提交和异步拉取为界，`ProfileEvents.cpp:1400` 有分区操作重试；均未说明本地切换失败后的具体恢复。**不暴露半切换成立，永久人工封表不成立**。建议先构造完整新视图再切换；出错保留旧视图或从权威集合自动重建，验证完成前不能读半成品。测试应验收无混读和能恢复，而非一定要人工重挂 |
| 简14 B | B:175,700 仅因没测过要求同一存储身份且同一盘名；B:701 只允许在发起服务找回分离块；B:285 只认自登记目录 | `web/04:150` 只说明跨表命令，未给盘名规则；`03822_attach_with_unknown_projection.sh:3` 提醒分离行为有副本差异。要求可验证来源、同一原子提交域有理由，盘名字符串相等不是证明。先区分同后端别名、跨后端和跨 Keeper；不要把本机登记表当成 SQL 契约。是否接受外部 detached 目录归 (d) |
| 简15 C（未定） | C:371–377,413,536–538 首档只统计，程序根本没有删除分支；后两档需命令行和逐表许可。即使统计档，C:358 代差也会使旧上传不能发布 | `programs/main.cpp:105,189` **只证实有清理程序**；`ServerSettings.cpp:1362–1373` 是清理已知待删块，不是桶内孤儿。未证实官方扫描算法、是否默认删除。只统计作为演练成立，作为“已完成回收”不成立。应区分可无副作用预览、已实现但需授权的删除和生产启用。用户未定，不能推定允许删除，也不能宣称官方默认只报不删 |

### 其他可核实的偏离（含尚未实现的官方能力）

| # / 线 | 我们怎么做 | 官方怎么做、依据 | 建议 |
|---|---|---|---|
| 1 基础/A/B | S:421–424、Commit:420–427 全表 `/block_number` 初值 0，再加 1；Sink:665 按批内位置连续分；B:338–356 对全表版本比较，其他分区写入也冲突 | `04145_minmax_block_number_offset_part_pruning.sql:2` 等 11 处明确从 0；`03612_…zookeeper.reference:2–11` 十个分区首块全是 `<p>_0_0_0`。`03100_lwu_13_block_number.sh:17–22,46–54` 显式适配 SMT 并等待 `/block_numbers/all/block-0000000001`。`web/62:54–56` 点名 `StorageSharedMergeTree::allocateBlockNumbersInAffectedPartitions` | 按受影响分区分号，首号 0。复核空分区重建、去重、删除区间、并发插入、MOVE/REPLACE、`system.parts` 和旧数据兼容，不能用 0 同时表示未分配 |
| 2 A | A:99–109,174–175,361,454 用全表 N、`/updates/N` 和另分的物理号；变更版本与块号共用一条序列 | `web/62:54–56,139,253,261–267` 有按分区分配、裁剪后空集合也做版本检查、遗留分区范围恢复。`03100_lwu_09_different_structure.reference:21–23` 普通与补丁各有范围 | 表级变更 ID 与各分区块号分开。先解析分区表达式，再锁受影响集合；保留新分区竞态检查。别用全表 N 生成 `system.mutations.block_numbers` |
| 3 基础/A/C | S:1536–1540 拒绝 `select_sequential_consistency`，S:1641–1686 快速路径回空，C:111,163 延续拒绝 | `web/04:126–144` 明说不依赖 quorum，读前向 Keeper 更新；`设置:8788–8796` 已给 50 毫秒、1000 毫秒、10 次；`03100_lwu_12_sequential_consistency.sql:23–33` 含补丁开关 | 在读取快照之前刷新并等需要的块、变更及补丁。快速计数可回退，不能回退到必报错的读。用已有重试设置 |
| 4 基础/B | Sink:766–783 断线后已判提交成功，只 `requestSync` 就返回；B:512 接受同机备份漏掉已确认写入 | `web/04:136,144` 同节点同会话已有最新元数据。该承诺针对读，不能外推多服务备份是单一快照 | 同机后续读不能在旧集合上成功。提交确认后建立可见性屏障，换会话时先恢复；测立即 SELECT、count 和同机备份。备份本身仍用 RMT 协调 |
| 5 基础/A | `ASTSystemQuery.h:233` 省略模式是 DEFAULT；`InterpreterSystemQuery.cpp:2246` 原样传入；Sync:1669–1675 只有显式 LIGHTWEIGHT 才轻量，默认实际按严格等 | `02438_sync_replica_lightweight.sql:3` 明说 SMT 默认轻量。`02319_sql_standard_create_drop_index.sql:3`、`04758_…replicated.sql:22–25`、`web/64:195–201` 说明不保证结构 ALTER 已应用；比泛化的新版 `web/04:144` 更贴近本版本 | 在 SMT 内把 DEFAULT 归 LIGHTWEIGHT，不改通用解析。PULL 不等加载；显式 STRICT 独立。A:241 不应把尝试应用变成同步保证，等结构用 `alter_sync` |
| 6 基础/A/B | S:1740–1750 OPTIMIZE 在查询内同步产出，Partitions:400–404,488 只同步本机；未按 `alter_sync` 分派 | `设置:1002–1016` 定义 ALTER、OPTIMIZE、TRUNCATE 的 0/1/2/3；`ProfileEvents.cpp:1398–1400` 分异步、同步 OPTIMIZE。`web/04:150` 对跨表命令明确例外 | 接入异步分配、同步等待与统计。分别验收 DROP、TRUNCATE、OPTIMIZE，别给跨表三命令套用 `alter_sync`；DROP/DETACH 的私有等待细节仍待核 |
| 7 基础/A | S:1801–1832、头文件:74,119–121,722–724 目前拒绝全部 ALTER/变更、轻量删除和更新，状态、读时命令为空；S:277–279、`SharedPartManifest.cpp:175–176` 禁投影 | `web/04:142–150`、`01414_mutations_and_errors`、`04165_skip_index_stale_type_after_alter`、`02352_lightweight_delete_on_replicated_merge_tree`、`03100_lwu_09/12/13`、`04758` | 按 A:189–195 分本地设置/注释、纯元数据、带变更、纯变更。覆盖 ADD/DROP/RENAME/MODIFY COLUMN、默认值、索引与投影 ADD/DROP/MODIFY/MATERIALIZE/CLEAR、TTL MODIFY/REMOVE/MATERIALIZE、UPDATE/DELETE、APPLY PATCHES。补 MODIFY PROJECTION 与读时转换，不能只实现示例白名单 |
| 8 A/B | A:195“建表才能定”若直接复用 `MergeTreeData.cpp:6257,6298` 的普通只读表会禁两项；S:491–493 登记强比粒度 | `MT设置:3202–3211` 专门允许改 `index_granularity`、`index_granularity_bytes` | A 明确用 `isSMTReadonlySetting` 处理 MODIFY/RESET。复测改后新副本登记和旧块读取，不照搬 RMT 严格粒度判断。这里是设计缺口，非已写出的 ALTER 错误 |
| 9 基础/B | 只注册 Shared 和 SharedReplacing；S:1817–1862、Partitions:513–521 仅 DROP，禁 DETACH、ATTACH、DROP DETACHED、跨表及备份恢复 | `web/04:97,150`、`clickhouse-test:271–280`、`00626_replace_partition_from_table_zookeeper`、`03612`、`BackupCoordinationReplicatedTables.h:13–57` | B:223,478,495–505 已规划补齐六变体、分区及普通备份。包括 Summing、Aggregating、Collapsing、VersionedCollapsing、Coalescing、Graphite。基础 DDL 与显式 Shared 注册都要测 |
| 10 B | `Backups/BackupLightweightSnapshot.cpp:28–54`、`ContextCloud.cpp:22–26`、B:506 禁轻量快照、从快照备份和挂载；`BackupResumer.cpp:20` 不支持续备 | `web/19:19–21,245–246` 明说 SMT 有逐块 Keeper 锁与快照清理；`Common/FailPoint.cpp:71–73` 有对应故障点。普通 RMT 协调不替代此能力 | 单独实现快照锁、挂载、解锁、清理。续备见 `BackupImpl.cpp:280,489,504` 调用，和 B:567 的 RESTORE 断点续传不是同一事 |
| 11 基础 | `InterpreterSystemQuery.cpp:1458,1609–1637` 重启单表和扫描全部副本只认 RMT | `00626_replace_partition_from_table_zookeeper.sh:153–154` 及 `01108` 等替换用例直接执行 `SYSTEM RESTART REPLICA` | 在有依据的云分派处接 SMT 的重新加载，验证单表和全集合；不是要求恢复 RMT 复制队列。全部重启的细节比单表证据弱 |
| 12 基础/B | S:162,207,1077,1279,1345 允许默认或辅助 Keeper；B:175、C 的清理参数也按可选集群设计 | `02442_auxiliary_zookeeper_endpoint_id.sql:2`、`02735_system_zookeeper_auxiliary.sql:2` 明确 SMT 不支持辅助 ZooKeeper | 表引擎按官方限定默认 Keeper；管理工具选连接不等于建表支持辅助路径。不要以支持更多为理由扩协议 |
| 13 基础/观测 | S:835–875 只填只读、会话、路径、副本数和活动图等；无 `system.virtual_parts`、`system.shared_merge_tree_fetches`。变更状态目前空 | `web/04:58–68` 明确两张专用表及用途；`StorageSystemReplicas.h:15,24` 包含 SMT；`StorageSystemMutations.cpp:80–111,263` 已有列 | 先补两张专表：当前及将来的块、合并/变更/删除标记；主键、校验和加载进度。补真实结构版本和变更进度，不伪造 RMT 日志队列。列级不确定项见 (d) |
| 14 基础/A/B/C | `MetadataStorageFromKeeper.cpp:24–48,50–81,84–130` 实际委托本地盘，删除队列报空；`.h:52,79` 不支持内联、非事务。表用 `/manifests` 和 `/pins` 实现共享 | `Disks/DiskCommitTransactionOptions.h:18–30,41–56` 有 `MetaInKeeperCommitOptions`、`additional_requests`、Keeper 结果；`MetadataStorageFactory.cpp:169–174` 按对象前缀放 Keeper；`DataPartStorageOnDiskPacked.cpp:569–570` 有云事务入口。`MT设置:1655–1668` 支持文件清单和内联，**清单默认关闭** | 盘层负责共享文件元数据，表层提交附加操作。先做同一 Keeper 事务、未知结果重试、失败回滚，再核对 Wide/Compact/Packed、选配清单和内联。现有表级清单不能称为官方盘实现 |
| 15 基础/A/B/C | A:106 按主人和借用者建 `/pins/…/ref-*`；B:134–147 复制并禁硬链接；C:307 临时目录只许新键 | `CurrentMetrics.cpp:463` 点名 `_blob_manager/refcount`，**仅针对清单格式、被至少两块共享的对象**；不是每个块或每张表一个计数 | 将可共享对象的引用生命周期统一放盘层，避免 A 的借用被 B/C 拦掉。能证明的是存在共享路径，不是所有跨表 MOVE 都必用硬链接 |
| 16 基础/C | Cleanup:171–196,348–391,491–503 单表选清理负责人、依靠临时占用；把 `parts_kill_delay_period` 当最小年龄，不接随机周期、线程池和不活跃宽限 | `02491_part_log_has_table_uuid.sh:3–5` 点名服务器 `PartsKillerThread`；`Core/ServerSettings.cpp:1362–1373` 为周期 30 秒、随机加 0–10 秒、128 线程、每批 100000。`MT设置:1685–1689` 不活跃副本默认仍挡两个会话超时，含变更截断 | 分离旧块确认和服务器物理删除，接回周期、线程池、批量、宽限；不能把 30 秒当长查询的唯一保护。A:345 已为变更考虑宽限，基础清理也要接 |
| 17 基础/A | Merges:561,746–757 本机挑选、竞争分配、超时接管；Sync:175–182,1022 每台自己列 Keeper | `MT设置:1560–1608,1647–1689,2142–2186` 有更新负责人、元数据提示、区间分配、协调者、工人；`ProfileEvents.cpp:1409–1431` 有对端与对象存储两种获取。协调开关默认真，启动协调任务的开关默认假，不可混为一谈 | 补齐已有开关控制的路径，保留直读 Keeper。无主复制指数据提交，不等于没有后台协调。勿凭指标杜撰 HTTP 报文 |
| 18 基础 | S:169,424、Sink:376–405、Cleanup:717–756 仅通用块哈希、缓存和 RMT 滑窗；未见独立插入重试记忆超时 | `MT设置:1613–1616` 有 `shared_merge_tree_memo_ids_remove_timeout_seconds=1800` 防重试误操作；`02981_vertical_merges_memory_usage.sql:17` SMT 默认去重。`05480_…cleanup_batches.sh:4` 明说 RMT 路径特有 | 保留 `DeduplicationInfo` 和 `AsyncBlockIDsCache`，另核对请求结果记忆与清理。**不能**仅凭 1800 秒就删除滑窗或宣称哈希路径必叫 `/deduplication_hashes` |
| 19 基础/库 | 编译开关开了，但没有 `InterpreterCreateQuery::convertTableEngineForCloud` 实现；`DatabaseShared.cpp:7` 不注册，`SharedDatabaseCatalog.cpp:16–44` 关闭，后续方法抛错 | `InterpreterCreateQuery.h:150–153,220–221` 留有声明，`设置:6547–6558` 规定模式，`web/04:70–97` 自动换引擎；`web/06:25–33` Shared 库定义统一存 Keeper | 以官方云入口恢复 DDL 转换及保留条件；单列 Shared Catalog 实现范围。不能以测试文本替换代替服务端转换，也不能把 Replicated 库称为 Shared 库 |
| 20 基础/库 | `InterpreterCreateQuery.cpp:2737–2743` 只认 RMT。第 0 步:119 以默认关规避，设成 Cloud 默认会拒绝 SMT | `设置:6528` Cloud `database_replicated_allow_only_replicated_engine=1`；`DatabaseReplicated.cpp:1548–1550` 识别 Shared 元数据；`web/60:70–72` 可见 Replicated 库路径 | 补一组按云默认建表、改表、恢复的测试。查证私有分派再补，不凭推测改开源判断；A:216 的 DDL 事务接入不能解决建表被拒 |
| 21 基础/结构 | `InterpreterSystemQuery.cpp:1776–1784` 在官方文件里查自创 `/manifests` 并定制报错；:2241–2242 也在分派中自定 FROM 拒绝 | `git diff v26.8.65.19-lts HEAD` 显示是新增逻辑；第 0 步:116 自认不是纯分派。未见官方文件应了解私有清单路径的证据 | **这是结构规则偏离**。保留防止按 RMT 误删的安全性，将识别和处置收进私有实现，官方文件只留有依据的分派。未确定 ZKPATH 官方语义前不得直接撤掉保护 |
| 22 基础/A | S 集中处理启动和重连，A:574 只规定区域，目录审计漏掉两个可证实的文件名 | `web/60:506` 直接给出 `src/Storages/SharedMergeTree/SharedMergeTreeRestartingThread.cpp:257` 与 `tryStartup → activateReplica`；`web/62:261,267` 点名 `SharedMergeTree/Mutations.cpp`、`Mutations::applySharedData` | 优先恢复这两个已有出处的职责与路径，标明证据所处版本；不要只按 SimpleReplicatedMergeTree 猜名。不要把指标前缀当其余文件名 |

### 云默认值和设置落地（对应 c19–20）

这是 **Cloud 运行配置与当前树内置值** 的比较，不是要求在官方 `Settings.cpp` 改默认值。服务外部配置可能覆盖。`../test/server{1,2}-cloud.xml:31–37` 明确覆盖两项；`../test/stateless/server-stateless-cloud.xml:58` 也改小宽块阈值。不能拿这些结果证明 Cloud 默认行为。

| 项目 | 当前内置或测试 / Cloud 目标 | 依据与建议 |
|---|---|---|
| DDL | `cloud_mode` 0→1，`cloud_mode_engine` 1→2，Replicated 库只准复制引擎 0→1；`default_table_engine` 内置 MergeTree | `设置:4919,6528–6558` 写默认 SharedMergeTree，`web/04:87` 写 MergeTree 再转换。字面值有冲突，结果一致：省略 ENGINE 和普通 MergeTree 都落 Shared。验证 SHOW CREATE 和 system.tables，不另造设置 |
| 等待 | `alter_sync` 1→0；`mutations_sync` 0，未见需改；`lightweight_deletes_sync` 2→1；`shared_merge_tree_sync_parts_on_partition_operations` 1→1 | `设置:1002–1016,5071–5111,8550–8552`；`web/04:148–150`。轻量删除别混用普通变更等待值 |
| 恢复 | `restore_replicated_merge_tree_to_shared_merge_tree` 0→1；`backup_restore_keeper_retry_max_backoff_ms` 5000→60000 毫秒 | `设置:4146,4201–4204`；`RestorerFromBackup.cpp:881–883,984` 已有转换分支，复用 |
| 并行、分布式 | `cluster_for_parallel_replicas` 空→`default`；`distributed_foreground_insert` 0→1；`distributed_ddl_output_mode` throw→none_only_active；DDL 条目格式 5→6 | `设置:900,6573,6578,8284`。用环境提供真实集群，别改 JOIN/IN 默认换通过 |
| 写入、加载 | 异步写入最大数据 10→100 MiB，忙时上限 200→1000 毫秒，写入文件缓存、异步加载 marks 0→1 | `设置:7253,7274,7305,7383`；同一批次和块布局对照要记录配置 |
| 宽块和清理 | 开云开关 `min_bytes_for_wide_part` 1 GiB，测试改 10 MiB；`parts_kill_delay_period` 30 秒，测试改 300 秒 | `MT设置:36–40`、`ServerSettings.cpp:1362`。保留测试特例可以，但增加未覆盖的云默认对照组 |
| 删除上限 | 开云开关内置大小上限 0；设置说明表和分区 Cloud 为 1 TB | `设置:38–42,4786,4795`。构建默认不等于托管配置；先核部署值，不能把不限说成线上默认 |

`MT设置` 声明 52 个 `shared_merge_tree_*`。本次在 S 和 `SharedMergeTree/` 看到直接读取的是 `disable_merges_and_mutations_assignment`、`idle_parts_update_seconds`、`parts_load_batch_size`、`max_outdated_parts_to_process_at_once`（Merges:757、Sync:175,1022、Cleanup:400）。不等于全树其余 48 项均无用。对私有路径还要核验：损坏块自动分离阈值、Keeper 连接池、过期检查、分区提示、退避、负责人和对端超时、旧块分组与压缩、合并区间/延迟、按虚拟块限流、元数据节点和提示缓存、对象清单、启动取块、服务标志与活动集合、协调任务、空分区。见 `MT设置:1419–1424,1550–1695,2142–2186,2272–2280`。服务器另有 `keeper_multiread_batch_size`、快照清理和 `use_shared_merge_tree_log_pipeline`，不等于表引擎已实现。

## (b) 有理由保留的差异，及理由的边界

| 规则 | 理由是否成立 | 处置 |
|---|---|---|
| `S:250–275` 只许单一远端 Keeper 元数据盘；禁 TTL TO DISK/VOLUME、B:469 禁 MOVE TO DISK/VOLUME，A:195 禁改存储策略 | 对目前单盘实现，无法兑现迁移，成立。`DiskObjectStorage.h:54–59` 证明 Keeper 盘不走零拷贝复制，不证明官方必禁所有多盘策略、同盘策略改名或显式设置 | 作为当前部署边界，不扩大到 DELETE/列 TTL、GROUP BY、RECOMPRESS 或 `ttl_only_drop_parts`。零拷贝功能禁用有据，设为 1 必须报错未证实 |
| S:282–288 要求 Keeper `CHECK_STAT`，Sync:1590–1640 未同步、失会话、被移除、占用不匹配时拒绝读写 | 现有临时占用消失后对象可删，不能冒险读。`Sync:1601–1605` 也承认长查询只靠延时保护。不是共享存储天生必须全面停读 | 盘和清理按 c14–16 改完再缩小停读范围；不能无保护直接放开 |
| B:175,338–356 MOVE 要同一个原子提交域；B:311 REPLACE 必须一次可见；A:207 结果身份不符不发布 | 避免先删来源、暴露半个分区或发布错块，成立 | 保留原子结果。一个巨大 multi、全表 CAS、同盘名和封表不是原子性的必然条件 |
| B:134–154 不让跨表裸链接指向会被来源回收的对象；C:296–307 拒绝无法识别的包装盘、加密盘、未登记或来源不明的对象 | 在没有可靠对象引用、加密上下文及归属验证时成立。不是官方永久拒绝清单 | 先验证盘层引用和所有权。保留对不明键不删；别禁经过合法登记的同表共享或快照 |
| B:534–535 固定路径碰撞、非空判定，B:566 坏块不能直接绕过分离登记 | 不得把旧表当新表、无意覆盖或误删；`web/62:437–441` 说明只看本地为空会出错 | 保留正确性条件；路径冲突与显式允许追加是两种情况。`restore_broken_parts_as_detached` 应接分离登记，不能只宣称永远不支持 |
| C:258–265,418,424 旧键、回滚快照、代不明、未完成分段上传不参与普通孤儿删除 | 无法证明对象无人引用时必须不删。分段上传不是已落地对象 | 作为运维安全约束保留。桶生命周期和生产删除另行审批，不是官方 SQL 规范 |
| `Planner/CollectSets.cpp:121` 未提交的空指针判断、`BackupImpl` 花括号及 override 等 | 第 0 步:45–50,121 描述为使已有云块可编译、可运行的修正。有必要性，但不能证明是原私有行；空判断改变异常路径 | 单列最小编译/运行修正和依据，不能混入 SMT 功能。与 c21 在官方文件内新增自创业务判断不同 |

## (d) 找不到足够依据，不能当作官方事实

### 私有实现、命令和限制清单

| 范围 | 我们新增或限制的内容 | 能确认到哪里 |
|---|---|---|
| 基础表协议 | S:416–430 的 `/metadata /columns /storage /block_number /parts /blocks /manifests /pins /outdated /condemned /replicas`；副本 `host/is_active/last_commit`，`cleanup_leader`、删除锁、代标识；本机 `shared_merge_tree/<uuid>/pending`（S:132,170、Commit:100–137、Cleanup:357） | 活动副本、过期、待删、虚拟集合有公开依据；精确编码、清单位置、占用树、单一负责人、每副本最后提交和待定文件是本地方案。`/block_number` 另有明确反证，见 c1。不要假定可与官方共享 Keeper 根 |
| A 协议 | A:99–115 `/incompatible_alter`、`/mutations/<v>`、`/mutations_cleaned_up`、`/updates/<N>`、`/lightweight_updates/in_progress`、`/pins/<主人>/ref-*`、`/protocol`、副本 `metadata_version/mutation_pointer`；`op_id/killed_at/produce_settings/too_large`、补丁栅栏和清单格式 2 | 有的来自 SimpleReplicatedMergeTree，有的来自 `PatchPartsLock.cpp`，不是 SMT 路径证据。`MT设置:1647` 默认不建每副本元数据节点，不应无条件把自定节点说成官方默认；其具体涵盖范围需核 |
| A 兼容性 | A:181 版本达 2^32 拒绝；A:236 不接受缺 `metadata_version.txt`；A:247,640 要求停机重建；A:361 显式 `IN PARTITION ALL` 前置拒绝；A:454 最多 1000 补丁块、A:410 最多 100 个版本；A:496 禁 DROP 在用补丁 | 块名解析有 UInt32 边界，`MergeTreeData.cpp:9379–9391` 有 ALL 限制。不能推出私有 SMT 全表号上限、遗留表重建、块数限制或相同报错时机。`MT设置:921–938` 有补丁版本和字节总量控制。先按官方限制，再测额外上限 |
| A 取消与错误 | A:30,332–336,340,344–347 取命令前作为取消界、迟到发布、终态保留、清理水位；简11–12 的永久卡住和人工恢复 | `StorageSystemMutations.cpp:107–111` 证明 killed 和 done 可分离，不证明哪个 Keeper 操作是取消界、是否继续发布、是否保留精确 K 条。不能把 RMT 删除条目或 SRMT 私有状态机当 SMT 事实 |
| B 协议 | B:75–82 `/detached/<part_id>`、`/restore_lock`、`/table_uuid`、`/protocol_version`、`/replicas/<r>/protocol`、`/replacements/<分区>/<标记>`；B:425–429 逐副本升级门槛；B:287–289,310 DETACH 后按校验和去重、FROM 按来源代和 ID 去重 | 未见官方同名协议和去重键。A 要重建，B 又兼容旧表，C 另在 `/storage` 编码版本。先统一一次升级边界，别并行写三套门槛。简13–14 的故障处置和来源范围不能从 RMT 推导 |
| B 分区来源 | B:174 规定 ATTACH FROM、REPLACE、MOVE 两端都必须 Shared；B:176 同表 MOVE/REPLACE 无操作、ATTACH 可复制；B:312 空来源由 `allow_replace_partition_from_empty_source` 决定 | 第 0 步:133 的用户决定继续有效。`local/tests.md:1629,1948` **只直接证明普通 MergeTree → SMT 的 REPLACE 不支持**。不能据此声称另两命令、RMT 来源、所有反方向都已证实。空来源和同名变体继续按基类测 |
| B 恢复 | B:77,113,535,561–569 的临时锁、还原记录、仅本地分离目录、坏块拒绝、恢复中断不续传、恢复块层级重置且不登记去重 | 协调算法有依据，独占锁和每个内部步骤无证明。`BackupResumer` 不能证明 RESTORE 有续传。完整恢复后再验证普通写入、并发写入和重复恢复，不能改成单一采集者 |
| C 清理协议 | C:251–261,316,332–338,358,375–384,483–488 `smt/<存储代>/`、`smt-storage 3`、`/gc/{epoch,last_scan,scan,scan/<序号>,cleaner_lock,delete_permit}`，两代后拒绝迟到提交；`--config-file --keeper --table/--tables-root --epoch-seconds --allow-delete`、扫描报告及候选上限 | 入口名是真的，参数、扫描代、报告、生产 CronJob 和许可都是本地设计。`src/Server/PrivatePrograms.cpp:23–40` 目前只返回不可用。没有证据证明官方基于列桶、按表代删前缀或默认删除。简15 未定 |
| 基础硬限制 | `Merges:62–66` 接管 1800 秒、最长重试延迟 60 秒；`Partitions:51–57` 单次删 10000 条、32 MiB、100 次尝试；`Sink:57` 100 次；`Commit:57` 断线后 10 次；`Sync:1649` 会话切换 3 次；B:288 每批 100 块 | 未查到相同官方数值。`parts_killer_max_condemned_parts_per_batch` 不是 DROP 上限，`memo_ids_remove_timeout_seconds` 也不是合并接管超时。不能为对齐名称错接设置 |
| 系统命令 | `InterpreterSystemQuery.cpp:1776–1805,2237–2257` 允许按表/库删副本、禁 ZKPATH 与 SYNC FROM；S:877 起拒绝删除本机/活动副本；S:1870–1885 对 STOP FETCHES、STOP REPLICATION QUEUES 等不给专用动作锁 | `02888_replicated_merge_tree_creation.sh:41` 支持按表 DROP 的替换预期；`01013_sync_replica_timeout_zookeeper.sh:3` 说明不可停止取数；`web/64:464–465` 说明 STOP QUEUES、PULL 可以出现。没有证据断定 FROM、ZKPATH、RESTORE REPLICA 的精确错误码、是否忽略，或停止队列能否阻止刷新 |
| `system.replicas` | `StorageSystemReplicas.cpp:420–435` 读 is_leader、can_become_leader、columns_version、queue_size 等，S:835–875 未逐项赋值；`02990_rmt_replica_path_uuid`、`03217_filtering_in_system_tables`、`03703_system_replicas`、`05233_lazy_load_tables_cast_storage` 涉及路径、名称、UUID、懒加载 | 表存在和基本身份有据；日志指针、延迟、队列数、领导标志返回 0/空还是另算未核实。默认值不等于官方观测。不要把后台协调者当复制 leader |
| `system.mutations`、`system.parts` | A:340 和第二稿:344–350 设计进度、失败、取消；S 头文件:119–121 现在空。parts 走公共实现，Sync:913–914 保持修改时间 | 核 `mutation_id,command,create_time,finish_time,block_numbers.*,parts_in_progress_names,parts_to_do_names,parts_to_do,is_done,is_killed,latest_fail_*`；parts 核 `name,partition_id,min_block_number,max_block_number,level,data_version,active,rows,disk_name,path,modification_time`。`03010_read_system_parts_table_test.sql:2` 提醒名字可不同，不能机械比普通 MT；首号、补丁名有专门证据。未发现应另造 SMT 列的依据 |
| 事务 | `IStorage.h:208` 默认不支持；S:1696,1719 拒绝事务写和优化；Sync:920–921 拒事务块；快速计数退回普通读 | `web/64:242,285,321` 有 `VersionMetadataOnKeeper` 和多副本事务方向。目录审计:102 说明相关代码属较新版本。不能证明 26.8 Cloud 已开放用户 SQL 多语句事务。**盘元数据原子提交必须做，不能与 SQL 事务混为一谈** |
| 非 SMT 云功能 | 第 0 步:78–95 的访问脱敏、KMS、许可证、分布式缓存日志、云就绪、SharedSet/Join、时间序列、Iceberg、无状态工作节点、Shared Catalog 和若干程序桩 | 有 include 或调用仅证明接口，不证明实际实现、文件名或部署默认。与 SMT 直接相关的快照、库、分布式读已列 c。其他桩不能据此宣布 Cloud 功能已复刻，也不应借本次审查扩做所有云产品 |

## (a) 一致、已纠正或已有充分依据的方向

- **KILL**：第 0 步:135、A 第十二稿:332–336,650,954–964 已允许取消 ALTER 产生的变更，不回退结构，旧块按官方读法处理。`01414_mutations_and_errors.sql:23`、`04165_skip_index_stale_type_after_alter.sql:23` 支持这一方向；`00834_…replicated_zookeeper.sh:4` 提醒 SMT 内部表现不同。别再用第十一稿结论。当前代码还没有变更实现。
- **ALTER/等待**：`设置:1002–1016,5071–5111` 的 3 是只等活动副本；A:240,319 方向一致。`02440_mutations_finalization.sh:3` 要求停止合并时也不分配变更；A 实现时必须共用这个判断。`MutationsInterpreter.cpp:2653` 及 `local/tests.md` 的非确定性注释支持不加 RMT 专用禁令。轻量删除走已有模式，轻量更新保留 `apply_patch_parts`、`apply_patches_on_merge` 和 v1/v2，不能相互替代。
- **跨表可见性**：B:197–204 用 `shared_merge_tree_sync_parts_on_partition_operations`，默认 1；REPLACE、ATTACH FROM、MOVE TO TABLE 不按 `alter_sync` 等所有副本，符合 `web/04:150`。B:224 拒绝 `REPLACE PARTITION ALL` 对应 `00753_alter_attach.sql:82`；不要误伤合法 `ATTACH PARTITION ALL FROM` 和 CLONE。
- **备份**：B:495–505,984–1001 已删除单一采集者、受控脚本、`/backups/<uuid>`、`/clickhouse/smt_backup_runs` 和额外同步屏障。复用 `BackupCoordinationReplicatedTables.cpp:4–6,160–216` 符合用户决定。云 include 不足以证明所有私有恢复步骤相同。
- **写入**：不运行 RMT 的 `insert_quorum`、`insert_quorum_parallel` 等待路径，符合 `web/04:126–132` 和 `00732`、`02377` 的测试注释。去重默认开启，复用 `DeduplicationInfo`、`AsyncBlockIDsCache.cpp:160–163` 有依据；不能因此认定重试记忆和滑窗完全一致。
- **运维**：不建 RMT 数据复制日志和队列、不提供真正 STOP FETCHES、没有 `ActionLocks::Cleanup`，符合 `web/04:58–68`、`01013`、`02491`、`05053`。`05842_part_move_to_shard_source_part_mutated.sh:4` 明说不跨 shard 搬块。`local/tests.md:1330` 的“no fetches”指普通复制不拉数据；对显式 `FETCH PART[ITION] FROM` 缺独立成功证据，拒绝方向合理但普通 FETCH 和 ALL 的错误码尚不能定。
- **建表、只读与优化**：S:244–246 要表 UUID，与 `01320_create_sync_race_condition_zookeeper.sh:3` 一致；`04062_table_readonly_replicated.sh:3–5` 不支持照搬 RMT 构造器的 `table_readonly` 禁令。S:1726–1730 的 CLEANUP 仅 Replacing 且需实验开关有通用依据。`03823_optimize_dry_run_rmt.sql:19–25` 应作为块名和不提交的回归用例。
- **目录和设置**：`CLICKHOUSE_CLOUD=1`、`StorageSharedMergeTree.{h,cpp}`、`SharedMergeTree/{MergeMutateIntention,SharedMergeTreeMutationEntry}.h`、`Keeper/MetadataStorageFromKeeper.*` 和官方注册入口符合第 0 步:26–41,132 的方向。两个头目前只是预留。第一版总结:72 的 `shared_merge_tree_merge_takeover_seconds`、`shared_merge_tree_parts_kill_delay_seconds`、`shared_merge_tree_max_parts_in_drop` **已不在当前设置定义里**；C:483–488 也撤了自造盘、表、服务器设置和新增指标。不能再报成现有设置。

## 建议改动顺序

1. 先固定四组行为：分区首号和并发占号、默认 SYNC 与顺序读、粒度可改和跨表操作、默认并行设置下的单表与 JOIN。用原始测试及其参考输出，不把本地拒绝改成通过。
2. 统一盘元数据事务、对象引用、失会话保护和清理。再定 A 的补丁/变更、B 的分区/恢复、C 的孤儿判定共用哪些事实。不要先固化三套版本和许可协议。
3. 对超限、REPLACE 异常、清理程序模式保留证据缺口。验收条件分别是来源不丢、读不到半个分区、不会误删在用对象。未核实前不把人工恢复或生产删除写成官方默认。
