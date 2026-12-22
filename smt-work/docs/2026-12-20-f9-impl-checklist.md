# F9 方案 2 实现交办清单（2026-12-20）

依据：`2026-12-20-full-project-fix-plan.md` 第八、十一、十三节（最终形态）。用户已批准方案 2。
审查：agy 第 7 轮、openai 第 7 轮整份放行。本文件汇总两家在批准 F9 时给实现者的检查清单，冲突时以计划正文为准。

## 一、agy 的清单

1. 普通写入端（SharedMergeTreeSink.{h,cpp}）
   - 删 Check({table}/metadata, part->getMetadataVersion())、convertToCurrentStructure、写入端 waitForStructureChange（及无其它调用方的 waitForStructureChange / notifyShutdown / getAlterCommands）。
   - 护栏 a：提交前读 replicas/<本副本>/metadata_version 的 (val, stat)：
     - val <= part->getMetadataVersion()（必须 <= 而非 ==，覆盖改内存后写节点前的空档）：提交 multi 带 CheckStat(replicas/<本副本>/metadata_version, stat.version)。
     - 提交前见 val > part_v，或 CheckStat 报 ZBADVERSION 后重读见 new_val > part_v：按既有未提交清理（回滚盘事务、移出 PreActive、释放块号锁），不进入重试循环，直接抛可重试 ErrorCodes::ABORTED，文案：`The structure of the table changed during the insert; this part was not committed and the insert can be retried`。
     - ZBADVERSION 后重读仍 new_val <= part_v：用新 stat.version 直接重发原 multi（不删对象、不重写）。
   - ATTACH / REPLACE / MOVE 保持现有 {table}/metadata == local 检查不变。
2. 轻量更新补丁端（SharedMergeTreeLightweightUpdate.cpp、SharedMergeTreeSinkPatch.{h,cpp}）
   - 窗口 2：不再读 Keeper {table}/metadata 写入 holder.metadata_version；补丁 PartRecord.metadata_version 必须填生成补丁时的实际本地结构版本（与 updateLightweightImpl 所用结构一致）。
   - 护栏 a：SharedMergeTreeSinkPatch.cpp 的 Check({table}/metadata, ...) 改为 CheckStat(replicas/<本副本>/metadata_version, stat.version)（提交前核 val <= patch_v）。
   - ZBADVERSION 重读：仍 <= patch_v 则更新 stat.version 重发原 multi（不删补丁对象）；> patch_v 则删补丁对象、直接报 ABORTED（第十一节第 3 点，不走 retryLightweightUpdateOnce 重算）。
3. 变更截断（SharedMergeTreeMutations::truncate()）
   - 反转读序：严格按 ① replicas/*/metadata_version → ② parts/ → ③ outdated_parts/（保留 parts_changing 护栏和 mutex 内前缀计算）。
   - 删掉读副本版本时的 if (replica.active)，取全部已注册副本（含离线）的最小 metadata_version。
4. 读侧表级 ALTER 索引（窗口 1，兼衔接 F19：SharedMergeTreeMutations.{h,cpp}）
   - Snapshot 将 alter_version != -1 && !entry.is_killed 的 ALTER 条目独立建成表级 alter_mutations_by_version（不按 entry.block_numbers、不按 partition_instances 过滤）；getOnFlyMutationCommandsForPart(part) 对 part_metadata_version < alter_version <= params.metadata_version 全表生效，纯数据变更（alter_version == -1）仍按 by_partition + partition_instances + mutation_version > part_data_version。
   - Snapshot::getColumnsChangedOnFly() 同步遍历 alter_mutations_by_version。
   - 衔接 F19：Batch 2 的 finished_alters_for_counters 目前受 counted（即 entry.block_numbers）门控；拆出表级 ALTER 后同步改为收集所有 status->is_done && !entry.is_killed && entry.isAlterMutation()，避免空表/新建分区上的 RENAME/MODIFY 漏计。
5. 新副本注册（StorageSharedMergeTree::createReplica）
   - 注册 multi 加 Check({table}/metadata, metadata_snapshot->getMetadataVersion())；硬编码 failed_op == 1 改为具名索引。
   - Check 报 ZBADVERSION 时有界重试（如 10 次），每轮重调 checkTableStructure(..., true)（不兼容即抛 INCOMPATIBLE_COLUMNS）。
6. 崩溃重启版本核对（StorageSharedMergeTree::loadReplicaFromKeeper；第十一节 1 + 第十三节 1、5）
   - 开放写入前，当 replica_version >= 0 && replica_version < keeper_metadata_stat.version：
     1. 按 alter_version 从小到大扫 mutations/ 中 alter_version ∈ (replica_version, keeper_metadata_stat.version] 带 metadata_str 的条目，取最低匹配版本；
     2. 必守截停：遇到第一条未完成且未被杀的 ALTER 变更 v_stop，比对完 v_stop 本身后立即停止，不再比对 > v_stop 的条目和 Keeper 最新 {table}/metadata；
     3. 仅当区间内无未完成且未被杀的 ALTER 变更且前面均不匹配时，才比对 Keeper 最新 {table}/metadata + columns；
     4. 均不匹配才标 replica_version；
     5. 标出版本 > replica_version 时，顺手把 replicas/<r>/metadata_version（开 per-replica 节点时一并补写）补推到该版本，并同步更新 published_replica_metadata_version（避免首轮无谓 Set 推高 stat.version）。
7. 测试与文档
   - 更新 step8_test.sh 第 14、25 节：仅允许匹配精确文案的 ABORTED（other_errors == 0），失败那次用同一去重 token 重试一次，最终两副本行数精确等于预期（400/120）且无重复、列值/类型正确、LOGICAL_ERROR == 0，移除旧 'is written again' 断言。
   - 新增 F9 测试：M12（STOP MERGES 下慢 MODIFY + 纯结构 ADD alter_sync=0 期间 INSERT 不超时）、窗口 1、窗口 2。
   - 偏离总账撤销旧第 8 条 / O4-4，登记“写入恰跨本副本结构切换报可重试 ABORTED”。
   - 额外：删掉 convertToCurrentStructure 后清掉不再使用的头文件/符号；确认 applyStructure() 中 published_replica_metadata_version 与实际 Keeper 节点值同步，不要版本未变时反复 Set。

## 二、openai 的清单

1. 普通 INSERT
   - 删提交 multi 中 Check({table}/metadata, part_version)。
   - 删 convertToCurrentStructure、StructureChanged 专用状态及分支。
   - 删写入端 waitForStructureChange 调用；确认无其他调用方后删函数和 getAlterCommands。
   - 不引入写入登记、不推迟副本结构版本、不增加 Keeper 节点。
   - 提交前一次 get 读 replicas/<本副本>/metadata_version 的值和 stat。
   - 发布规则表：值<=分片版本 → multi 加 CheckStat；值>分片版本 → 撤当前未提交分片，报可重试 ABORTED；护栏冲突重读仍<= → 更新 stat 重发原 multi 不重写分片；重读> → 撤分片报 ABORTED；硬件错误、提交结果未知 → 仍按原 memo 协议判定，不得直接撤对象。
   - 只有明确命中该护栏的失败请求才能这样重试。不要把去重、块号锁、分区实例、磁盘事务的其它冲突归成结构变化。重试有上限，沿用现有设置。
2. 轻量更新和补丁
   - 使用实际生成补丁的基表结构快照版本；首次执行和 retryLightweightUpdateOnce 两处都处理。
   - 不取 Keeper 公共 metadata 最新版本给旧补丁贴标签；不取合成的 patch metadata 版本冒充基表版本。
   - 发布 multi 使用与普通 INSERT 相同的副本节点护栏。
   - 结构已前进时，明确未提交才撤补丁对象，直接 ABORTED，不重算 UPDATE。
   - 原有 alter_partition_version 冲突重算、块号锁、分区实例、整批原子发布和 attempt 结果核对保持不变。
   - 核对 MergeTreeData.cpp:12547,12597-12600,12619-12633：实际基表快照和 patch metadata 是两个不同的东西。
3. ALTER 截断
   - 读序：所有副本 metadata_version（含离线）→ parts/ → outdated_parts/ → 决定可截断前缀 → Keeper multi。
   - 去掉 replica.active 过滤；缺失版本节点保守处理，不能把缺失当成已追上。
   - 保留 parts_changing、mutation intention、outdated batch 最低版本保护；保留 mutex 内计算完成前缀、锁外访问 Keeper。
   - 删除 multi 核对扫描前取得的 replicas_version，避免扫描期间副本集合变化。
   - finished_mutations_to_keep=0 仍表示不截断。不要恢复 max_truncated_alter_version 节点方案。
4. 表级 ALTER 转换索引（最容易漏）
   - 表级 ALTER 按结构版本建立独立有序索引；不受 entry.block_numbers 或旧分区实例过滤。
   - 新分区、FORGET 后重建分区同样能找到历史 RENAME、DROP COLUMN。
   - 读取转换条件：part_metadata_version < alter_version <= snapshot_metadata_version。
   - 普通数据 mutation 仍按分区、实例、块号过滤。
   - getOnFlyMutationCommandsForPart() 不能因查不到分区就提前返回，漏掉表级转换。
   - 同时检查 getColumnsChangedOnFly()、快照计数和本批 F19 的 finished_alters_for_counters。
   - 保留仍然需要的 killed ALTER 结构转换，区分“数据阶段取消”和“表结构回退”。
   - 保证 ALTER 与普通数据 mutation 的命令执行顺序正确，不能直接比较结构版本号和分区块号。
   - F19 的统计口径和读时转换的执行条件不能混为一谈：不能为了让计数归零，把仍需用于旧分片读取的转换删掉。
5. 新副本首次注册（createReplica）
   - 注册 multi 加入公共 metadata 版本检查；使用本次严格校验表结构时取得的版本，不是提交前随便重读的版本。
   - 冲突后重新执行 checkTableStructure(..., true)；失败请求下标改用具名索引，保留已注册但未激活副本的恢复逻辑；复用已有有限重试机制。
6. 重启恢复时确定真实结构版本（loadReplicaFromKeeper、SharedMergeTreeMutations）——最先做、最仔细审
   - L = 本副本 Keeper 结构版本节点值；H = 公共结构版本。
   - 对公共 metadata 和 columns 做一致读取；刷新 mutation 状态。
   - 若已有 alter_version <= L 的未完成、未 KILL ALTER，不能再向前跳。
   - 按结构版本从小到大检查 (L,H] 的 ALTER 历史；遇到第一条未完成且未被 KILL 的 ALTER，比较完该版本即停止。
   - 未遇到这样的 ALTER 时，才允许匹配公共最新结构。不能先匹配最新结构再寻找中间版本。
   - 比对完成并确定可用结构版本后，才能开放相应的读写。
   - 不要在数据库首次启动线程里同步等待会调用 DatabaseOrdinary::alterTable 的路径，避免启动死锁。
   - “没有匹配到历史记录”不自动等于“证明本地就是 L”。纯结构 ALTER 不一定产生 mutation 条目，恢复分支要实际检查这一边界，不要把无法确认的布局直接当旧版放写。
7. 不扩大改动范围
   - ATTACH、REPLACE、MOVE 保留已确定的目标结构检查边界。
   - 不给正常 merge/mutation 重新加公共 metadata Check。
   - 不改 F1–F8、F10–F20 已通过审查的行为，除非 F9 确实与之交叉。
   - 不引入额外线程、复制日志、复制队列或副本间 S3 数据搬运。
   - 更新设计稿 O4-4、第 8 条旧等待方案和偏离总账。

## 三、F9 最低验收（openai）

| 测试 | 必须验证 |
|---|---|
| M12 原始复现 | STOP MERGES，v1 数据 ALTER 未完成，v2 已发布，本地 v1 的 INSERT 成功 |
| step8 d.m2、d.m4、d.m2b | 后续 alter_sync=0 仍异步返回 |
| step8 第 14、25 节 | 仅允许指定结构冲突 ABORTED；稳定 token 重试后所有键恰好一次、列值正确 |
| 多分区 INSERT | 前一分区已提交、后一个被拒时，不承诺整条回滚；重试无重复 |
| 新分区与 FORGET | RENAME、DROP 后同名 ADD，不丢值、不复活旧列 |
| 截断竞争 | finished_mutations_to_keep=1，足够多后继完成项，旧分片仍能正确转换 |
| 离线副本 | 离线超过 cutoff 后重新上线，所需 ALTER 历史仍在 |
| 首次注册 | 校验结构后并发 ALTER，不能注册过期结构 |
| 崩溃恢复 | 本地 .sql 已更新、Keeper 版本未更新，重启不贴错版本 |
| 结构往返 | UInt64→UInt32→UInt64，唯一在线副本不能跳过未完成的中间 ALTER |
| 补丁 | 按旧结构生成、发布时本副本升版，明确拒绝且无遗留补丁对象 |
| 结果未知 | INSERT、补丁丢回复后先判提交结果，不误删已发布对象 |
| F19、F20 | 03305、01593 和 KILL/屏障等待不回退 |

再跑第 21 条、03526、04652 及受影响的官方 stateless 测试。单项验收通过后两家代码复审，再跑最终全量。
