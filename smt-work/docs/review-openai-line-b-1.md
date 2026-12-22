# B 线设计第一轮外审（2026-12-16）

**结论：保留“新键复制、目标表判定、一个 Keeper 事务”的方向。先修来源快照、MOVE 双向核对、分离记录恢复、REPLACE 本地原子可见和备份边界，再开放这些命令。** 六个变体可以独立推进。最严重的两处是空来源 REPLACE 默认清空目标、并发 MOVE 能把已经移走的旧数据再次写入。

只读核对 `2026-12-16-line-b-variants-partitions-backup-design.md`、当前 `ClickHouse-v1` 工作树、SRMT PR #136245 的 `c88c9d9` 和本地官方资料；未编译、未跑测试、未连集群。下文“方案”后是文档行号；26.8 路径相对 `ClickHouse-v1/src/`，`MT` = `Storages/MergeTree/MergeTreeData.cpp`，`Engine` = `Storages/StorageSharedMergeTree.cpp`，`Sync/Commit/Sink/Partitions/Cleanup/MergeTask` = `Storages/SharedMergeTree/SharedMergeTree对应名.cpp`。SRMT C、P 沿用方案第 1 节简称，均为新版。`web/`、`local/` 相对 `docs/official-sources/`。以下均为设计审查，不表示尚未实现的分支已经出现故障。

## 必须改

### 1. 空来源 REPLACE 的默认行为写反了；非空但落后的来源同样会丢数据

方案:220、239、251。26.8 `Core/Settings.cpp:4717-4723` 默认 `allow_replace_partition_from_empty_source=false`，`Storages/StorageMergeTree.cpp:3151-3165` 和 `Storages/StorageReplicatedMergeTree.cpp:9303-9315` 都默认报错。方案引用的 `tests/queries/0_stateless/04238_replace_partition_from_empty_source_23727.sql:20-27、73-80` 恰好验证默认拒绝，显式设 1 才清空。

B 已在来源提交 P、Q；A 只加载 P，或因刚处理删除标记暂时为空。A 按本地可见块 REPLACE，会永久退役完整目标，只留下 P 或空分区。保持 `DataPartPtr` 能防物理删除，不能证明来源完整。

**改法：**ATTACH FROM、REPLACE、MOVE 共用“取得完整来源分区”函数。先在同一客户端做 Keeper 屏障，按分区列名字并读齐条目；已发布块按 `(name, part_id)` 取，未发布 Merge 展开为全部来源。锁内一次取得精确对应的本地引用，缺块、身份变化、会话变化都重取，不得把读取失败当空。REPLACE 真空时默认报 `BAD_ARGUMENTS`；显式允许才执行目标 DROP。不能套 `Sink:524-528` 的空列表直接成功。

### 2. MOVE 只检查“现有条目在 S”，没有检查“S 仍全部存在”，且缺来源编号屏障

方案:251-274。A 取 S={P,Q}，复制到目标 D；B 先把 P `DROP PART`，或把整个分区 MOVE 到 E 并清完标记。A 重列只看到 Q 或空，按现有规则没有不满足条件的条目，于是把 P、Q 都发布到 D。前者复活已删数据，后者两个目标都有一份。只比较集合大小也不够。另一个窗口：目标的 `/block_number` CAS 不保护来源；来源 follower 的旧列表可漏掉已提交且编号 ≤ maxS 的块，标记却会覆盖它。来源最后一块尚未在本地加载时，现稿还把调用前已提交的尾部误认为新写入。

**改法：**开始时捕获来源 `/block_number` 值和版本，再列分区，确定本次完整 S。提交时把当前条目展开成物理身份，要求目标范围内的集合与 S **双向完全相等**，无空身份、重复或跨边界结果；对每个条目带版本退役。最简单的第一版在同一 multi 检查来源编号版本，不匹配则重取（代价是其它分区写入也会冲突）；也可用来源分区 `CHECK_STAT(czxid,pzxid)`，并对已有条目的 `set` 另查版本。空 S 明确定义无操作。只要原操作结果仍未知，不允许按 `StaleSnapshot` 重做。补两个目标同时 MOVE、MOVE 与 DROP PART、同一客户端超时后换服务重试的测试。

### 3. MOVE 的来源、目标可能是同一张 Keeper 表；需补齐双表检查和失败归属

方案:249-254。MT:8656-8673 只比较本地 `StorageID`；同一 Keeper 路径不同副本名可在本地挂成不同表。对这种表执行 MOVE 会变成给自己重编号、退役原块并改变去重语义。`checkStructureAndGetMergeTreeData` 也不自动执行：MT:11312-11368 只验列、键、格式、索引等，不验两边是否共享引擎、粒度或目标只读。`Sync:1621-1639` 的 `assertCanWrite` 检查运行状态，不代替 `table_readonly`。

**改法：**先解析代理，比较规范化 Keeper 集群、根路径和表代；相同逻辑表的 MOVE 无操作，REPLACE 自身应拒绝或明确无操作。按固定顺序持有两表结构共享锁和来源引用；不要跨表嵌套 `state_mutex` 或在目标 `commit_mutex` 内等待来源同步。检查两表可用、目标可写、结构、目标逐块 `canReplacePartition`、目标限流及磁盘策略。参考 `Storages/StorageReplicatedMergeTree.cpp:9217-9223、9383-9386、9591-9605、9679-9682`。来源表代和副本代用本次快照记录的值加入目标事务；来源检查失败不得被 `Commit:564-596` 误判成目标副本被摘。目标新键只能由目标盘和目标 pending 管，来源退役只能由来源清理线程处理。

### 4. Keeper 原子提交不等于查询原子可见；REPLACE 会短暂读到双份、空或半份

方案:224、228-241、273。26.8 `docs/reference/statements/alter/partition.mdx:145` 明确 REPLACE 原子。发起端若复用 `Sink:769-835` 先逐块加入新块、再处理标记，查询可见旧+新。其它服务 `Sync:234-246、748-766、1203` 先删旧再逐块加载，S3 中途失败时甚至长期只见半份。断线后确认成功的分支只请求同步。MOVE 两表又各有同步线程；一个 Keeper multi 能保证元数据原子，不能保证同一查询跨两表绝不重读或漏读。

**改法：**给 REPLACE 标记记录本次新增范围或批次身份；准备齐所有替代块及占用，再在同一个 `state_mutex → parts` 临界区切换旧、新集合并确认标记。加载或校验失败保留旧集合并重试，不能先确认删除。处理新块已被覆盖或再删除的情况。发起端也走同一个发布函数；`shared_merge_tree_sync_parts_on_partition_operations=1` 时等本次变更在本地应用（MOVE 两表都等），失败明确返回“已提交、本地同步未完成”，不能重做提交。MOVE 文档只承诺 Keeper 原子和约定的返回时可见性；若要求跨表查询原子，还需要跨表读快照。依据 `web/04-docs-sharedmergetree.md:150`、`web/31-oss-session-settings-smt.md:567-568`。

### 5. 分离目录、对照文件与 Keeper 三方没有崩溃恢复闭环

方案:165-181、192-208、286-291。DETACH 成功、目录建好、对照文件尚未写就被杀：重启只检查“目录缺失”，把受管目录误当手工目录。ATTACH 成功后未撤旧记录，后续对账又可能把旧块建出来。另一条：ATTACH 已改名 `attaching_P`，对账见 P 缺失又建 P；提交后目录尚在或进程被杀，重复 ATTACH 有机会走“无对照文件”分支。`DROP DETACHED` 有同样的 `deleting_` 窗口。MT:6690-6715、6746-6755 的析构回滚不处理崩溃；MT:9957-9989 先改名后逐个回调，并非整分区一个事务；MT:10132-10144、10164-10168、10182-10224 会使用 `from_path`、跳过 `_tryN`、改成 `ignored_`/`inactive_`。不能按名字猜归属。

**改法：**Keeper 是唯一事实来源，受管目录有稳定身份（表代、副本代、part_id、正式目录名），优先用独立临时目录完整写入并原子改名；若保留外置对照文件，必须定义两者只完成一半时如何校验、恢复。启动开放分区命令前完成一次对账；前台和后台共用按目录独占领取，覆盖改名、复制、提交和收尾，不能仅在 `removeDetachedPart` 回调内加锁。恢复识别原名、`attaching_`、`deleting_`、`inactive_`、`ignored_`、半成品和冲突名。还在 Keeper 就按清单修复，已被消费就清本地残留，结果未知先隔离原提交；无法证明是外部目录时拒绝自动导入。不要将 `_tryN` 当作可自动 ATTACH 的正常名字。按分区 DROP DETACHED 若沿用基类，明确允许部分完成、可重试；要整批原子则另做命令级处理。

### 6. 分离记录转过期需要核对完整身份；分离数据的复制也要占用

方案:179、202-208、290-291。旧服务被移除、同名新登记建立，目录和映射可能仍在。只比较 `replica` 或只按 `old_id` 删除，不能证明是本代的分离记录。孤儿清理和 DROP DETACHED 可在 ATTACH 复制中途将原对象转过期；分离目录加载的指针不在 Active 工作集，不能靠 `grabOldParts` 自动保护。受管目录可对应仍在本地 Outdated 的同一 id，临时读取结束时若直接删共用 pin 会伤到旧查询。

**改法：**按表代、副本代、目录名、块名、part_id 和清单对象逐一校验；先通过统一占用管理取得读取引用，再确认 `/detached/<id>` 仍有效，全程持有到复制结束。只释放自己获取的引用。移出 `/detached`、建 `/outdated` 必须和实际成功附加的那一批一一对应；碰到去重冲突，过滤后重建附加请求，未附加的旧 id 不得退役。孤儿处理只把明确 `ZNONODE` 或已确认换代当作失主，原子检查旧记录及观察到的副本状态。被摘除的服务不可再按旧目录发起 ATTACH。`MT:4928-4944` 的整表清理也调用 `removeDetachedPart`，而 `Engine:1054-1086` 此前已删登记及可能删除本地对照文件；此路径只能做本地清理，不能再发业务事务。

### 7. 复制失败和批量恢复的对象没有完整责任人；源表也能被其它引擎反向硬链接

方案:97-107、208、329-333。`cloneAndLoadDataPart` 会返回临时目录持有者，且已在内部提交活动存储事务（MT:11408-11410、11521-11533），不能再无条件提交一次。`Storages/MergeTree/Backup.cpp:180-184` 失败时清目录；保护盘只删元数据，已成功复制的前几个文件会泄漏。在 RESTORE 中，MT:9069-9082、9126-9138 先准备全部块再一次调用 `attachRestoredParts`；第 2 批失败时第 3 批虽未进入 pending，对象已经存在。T7 只覆盖回调之前失败，不包括这些块。

**改法：**复制起即持有目标临时目录 guard 和新对象清单，贯穿全部重试；明确未提交才清理，`pending.owns_objects` 为真或结果未知一律交给原 pending，不能按“失败批”统删。按旧 part_id 复用复制结果仅限原尝试明确未提交且原 pending 已撤销。普通失败回收尚未提交的所有后续批，进程崩溃前未登记的孤儿单列计量。外部手工目录没有可信所有权，成功后只删元数据会让其原对象无人负责，必须明确由导入者回收或首版拒绝。

还需挡住反方向：普通 MT/RMT 作为目标时不会进入共享引擎白名单。`Storages/StorageMergeTree.cpp:3096、3188-3204` 和 `Storages/StorageReplicatedMergeTree.cpp:9223、9413-9418` 允许从 MergeTree 家族读来源，同盘条件下可能硬链接。共享表合并回收后外表就坏了。建议在公共结构检查或复制入口拒绝从共享源到非共享目标的直接采用，或强制深复制；部署上禁止普通表复用共享盘。不能只在新目标类里设置复制参数。

### 8. ATTACH FROM 的去重不等于按校验和消灭所有相同块

方案:194、222、226。P:1004-1022 确实对本地 ATTACH 同次重复校验和跳过；但 RMT `StorageReplicatedMergeTree.cpp:9388-9397` 对 ATTACH FROM 的同批第二个相同校验和块不再创建同名去重节点，并非丢弃该数据块。来源关闭去重后能有两份内容相同的合法块，照方案可能少一份，或命中 `Sink:530-537` 的重复编号异常。合并改变块边界后，按校验和也不能保证整个分区重试幂等。

**改法：**区分本地 ATTACH、ATTACH FROM、REPLACE/MOVE 的语义。ATTACH FROM 保留原分区合法重复的数量，建议使用来源表代、来源 part_id 和目标分区作为每块重试身份，明确来源重组后的重试边界；如需兼容 RMT 的编号格式，单独定义同批相同校验和规则。命中旧记录仍按当前公共集合判断数据是否存在；替换老去重节点复用 `czxid` 检查。对账不能把去重跳过的目录当已消费。RESTORE/MOVE 不应套用 ATTACH 数据去重。

### 9. BACKUP 先 SYNC 再各取本地集合，不是同一份表快照

方案:316-320。A 先取旧分区 P；B 在 REPLACE 后取新分区 Q；两个服务都成功同步，但 P、Q 编号不重叠，`Backups/BackupCoordinationReplicatedTables.cpp:156-202、282-308` 只排除被覆盖块，不识别删除标记，会把 P、Q 一起写入备份。单服务也可能在同步完成与取引用之间遇到分区切换。备份两张表时，先备来源、执行 MOVE、再备目标会重复，反序会漏。`web/08-docs-warehouses.md:247` 说的是云上只在主服务做备份，不是多副本各自在不同时间取集合也一致。

**改法：**首版每个 Keeper 表身份只选一个数据采集者；其余登记数据路径，不提交各自的独立集合，或明确拒绝无法协调的多服务备份。在完整同步后，锁内核对目标分区集合与工作集，一次固定所有块指针，复制在锁外；以该时刻为表快照点，不宣称保留 BACKUP 开始后已被合法删除的一切。跨表若不提供共同快照，明确只保证单表，备份期间禁止相关 MOVE 或做一致性校验重试。会话失效后旧对象不可读必须使整个备份失败，不能成功跳过。

### 10. RESTORE 判空没有提交保护；多批重试可能重复，恢复到新表可能沿用旧路径

方案:327-333。`Sync:217-246` 的 `syncWithKeeper(true)` 没有 `waitForSync` 在 `:1652-1663` 做的 Keeper 屏障。即使屏障成功，另一服务仍可在判空后、第一批提交前写入；`acquireInsertingDataIntoReplicatedTable` 只协调同一次恢复的执行者，不阻止用户写入和另一次恢复。第 1 批成功后宕机，默认重跑因非空失败，绕过非空检查重跑则首批重复（`Backups/RestoreSettings.h:115-118`）。

**改法：**先校验目标写权限与 `table_readonly`，同步失败不得继续；默认恢复到独立新表，判空时捕获表代和编号版本，首批提交带相同条件，CAS 冲突不可自动刷新后跳过判空。多批期间限制并发分区改动/写入，或提供明确的独占恢复流程；失败默认丢弃恢复用新表重建，不承诺自动续传。若支持续传须保存稳定备份身份及已提交批次。保留 MT:8990-9013 的只读、无文件等限制；拒绝未支持的投影、补丁块、轻量删除和 `restore_broken_parts_as_detached` 等未纳入清单的路径。26.8 `MT.h:1983` 的回调没有 SRMT P:973-975 的 `query_context` 参数，须预先传递恢复约束。

`Backups/DDLAdjustingForBackupVisitor.cpp:32-68、74-83` 仅给 `Replicated*MergeTree` 处理 UUID 和默认参数。`Backups/RestorerFromBackup.cpp:873-891` 生成新 UUID、改引擎名，并不保证改写显式旧 Keeper 路径。默认 `{uuid}` 仍可正常展开（`Storages/TableZnodeInfo.cpp:161-201`），但固化 UUID 或固定路径的 `RESTORE AS` 可能副本冲突，甚至挂到原表。补 Shared 的 DDL 调整或拒绝危险重用，新表恢复验收必须核对 Keeper 根路径、表代和远端键都与源表不同；`structure_only` 不能看见原表数据。

## 建议

1. **对标范围写成明确的命令矩阵。** `web/04-docs-sharedmergetree.md:97、150` 证实六类传统变体和三种跨表分区操作；`local/tests.md:266-281` 给出 Coalescing 线索。三种操作不等其它副本没问题，但漏了 `shared_merge_tree_sync_parts_on_partition_operations` 开关的 0/1 行为（26.8 `Core/Settings.cpp:8550`）。不要把这条推广到所有 DETACH/DROP；`web/31-oss-session-settings-smt.md:49-61` 的 `alter_sync` 另有适用范围。不支持的设置值应明确说明。
2. **补语法及入口。** 26.8 `Parsers/ParserAlterQuery.cpp:671-686`、`Storages/PartitionCommands.cpp:47-54` 支持 `ATTACH PART '名' FROM '目录'`，必须按 `old_dir/from_path` 找映射；补 `ATTACH PARTITION ALL [FROM]`、`DETACH PARTITION ALL`、`DROP DETACHED PARTITION ALL`。`Interpreters/InterpreterCreateQuery.cpp:3303-3317` 的 `CLONE AS` 就是 `ATTACH PARTITION ALL FROM`，`:2255-2260` 在 Replicated 数据库拒绝；RMT `:9225-9234` 不允许 REPLACE ALL。`MOVE PART` 没有 TO TABLE 语法（`ParserAlterQuery.cpp:537-555`）。沿用 MT:8353-8356 的 `allow_drop_detached`。`ON CLUSTER` 只由一个副本执行时，发起节点未必是目录拥有者（`Interpreters/DDLWorker.cpp:818-847`），本地目录命令要路由到拥有者或拒绝。
3. **官方支持与主动缩小范围分开写。** `web/19-docs-snapshot-backup-smt.md:19-33、99-117` 明确支持轻量快照和 `SYSTEM/ALTER TABLE ... UNLOCK SNAPSHOT`；`web/31-oss-session-settings-smt.md:172-178` 还有 `BACKUP FROM SNAPSHOT`。乙线可不做，但必须显式拒绝相关模式，不能退化为普通备份。26.8 通用分区文档 `docs/reference/statements/alter/partition.mdx:11-27` 还列 CLEAR COLUMN/INDEX、UPDATE/DELETE IN PARTITION、REWRITE PARTS，归数据变更线。未找到足以证明 Cloud SMT 支持全部通用命令或分离目录只在发起服务可见的证据；`local/tests.md:1784` 只是测试排除理由。`web/30-...:396-408` 是零拷贝复制设置，不等于 SMT 的 FREEZE 禁令。`SYSTEM UNFREEZE` 走 `Interpreters/InterpreterSystemQuery.cpp:1166-1170`，仅改表白名单拦不住。因此“官方文件只改注册”要修订。
4. **补复制参数和层级。** RMT `:9411-9418` 同时写目标 metadata 版本及 `getSystemColumnsToInvalidate`，避免旧 `_block_number` 等随重编号继续有效。SRMT P:204-209 的 `reset_level` 清 mutation，非 Ordinary 原非零层级设为 1，并非一律清零；同表恢复和跨语义采用区分处理（`MT.h:1214-1221`）。按来源块编号保持顺序，特别是 Replacing/Coalescing；试验同键不同版本、不同服务接管，不仅比较行数。
5. **控制范围与代价。** 当前 `Engine:410-430` 建表节点没有 `/detached`，旧表升级也要安全补父节点，检查表代及未删表状态。所有大操作按完整序列化字节和条目数预检，含来源展开、双表路径、清单、去重和占用；100 块不是字节保证。不要持有提交锁复制对象或等待其它表同步。约 233 项只是候选，不是通过数。
6. **Graphite 规则不应“谁合并谁说了算”。** `Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h:28`、`.cpp:62-74、362-374` 新格式已经保存并比较 Graphite 配置哈希、版本列和求和列；沿用严格检查，配置冲突拒绝登记。`MergeTask:221、273` 已传固定合并时间。另测两服务配置不同，不能只以一次 CAS 获胜证明业务语义正确。

## 无问题

- **唯一归属方向正确。** 26.8 `MT:11424-11453`、`Storages/MergeTree/DataPartStorageOnDiskBase.cpp:550-561、625-638`、`Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:582-616` 证实强制复制会走复制路径、对象盘原生复制生成目标新键。DETACH 保留原清单和原占用，重新进入活跃集合用新键、新 `part_id`，不需要跨表引用计数。
- **R1、R5 可扩展。** `Partitions:160-195` 与 `MergeTask:369-379` 的带版本退役和发布互斥。DETACH 遇未发布合并转移全部来源，已发布只转移结果；旧来源不得再次退役。保留已有 Drop 标记，按范围删去重，确认去重已清再删标记（`Cleanup:651-710`）。
- **单个跨表 multi 由目标判定可行。** 在两表身份及来源精确集合受保护、对象只有目标新键的前提下，来源不必再写一次 `last_commit`。`Commit:217-264、525-545` 的判定可以复用。无新块的命令及已全部回收的结果不能因查不到清单而自动重做。
- **常规备份可复用 UUID 表持有指针的方式。** MT:8882-8888、8968-8976 确实把表和块指针附在备份项上。SRMT C:1121-1175、1232-1263 和 P:973-1088 可参考；P:1090-1098 明确尚不支持 REPLACE/MOVE，不能作为这两个协议的正确性证明。

## 第 9 节九项倾向

| 问题 | 倾向与理由 |
|---|---|
| Q1 | **复制。** 保持一组对象一个身份，老读者仍受旧占用保护，不必阻塞几分钟。 |
| Q2 | **一个跨表事务。** 同 Keeper 上可消除中间提交状态；必须补来源精确集合比较和表代保护，不承诺两表查询同时可见。 |
| Q3 | **拒绝 FREEZE/UNFREEZE。** 持久占用不能单独解决最后删表、目录和解冻授权。 |
| Q4 | **拒绝 FORGET。** 不提供假成功。全表编号已独立，长期保留分区目录主要是并发建目录与监听约束，不是防止分区序号重置。 |
| Q5 | **等齐。** 屏障后固定单一表快照，超时报错；不是等整表静止，也不是把多份独立集合取并集。 |
| Q6 | **乙线不做轻量快照。** 需单独设计持久快照引用、解锁、删表和恢复权限。 |
| Q7 | **乙线先限制相同兼容策略和已验证的同一后端。** 通用文档 `partition.mdx:134-137、154-157、169-173` 要求相同策略。26.8 RMT `:9422-9445` 的 REPLACE 要同盘，ATTACH 可异盘。`DiskObjectStorage.cpp:334-355` 按数据源描述选择原生复制或缓冲，不能假定跨桶自动经服务器。跨端点后续单测并开放。 |
| Q8 | **首版只在发起服务可操作，Keeper 保存唯一记录。** 明确这是自定范围，服务离线保留，永久摘除将失去 ATTACH 机会；提供列出归属和移除前提示。 |
| Q9 | **先量 10 GiB，外加同容量多小块。** 记录 CopyObject/分片复制和 GET/PUT 次数、服务网卡字节、耗时、失败残留、源目标键交集。删源并等过回收后在另一台重读目标校验和，反向再测。 |

## 最小故障验收

1. 两个目标同时 MOVE；复制期间另一个服务 DROP、DETACH、REPLACE 或发布合并；重放未知结果。每个来源身份最多被成功消费一次，目标不得凭旧快照复活已删块。
2. DETACH 在建目录、写映射、改名各步杀进程；ATTACH 与对账、DROP DETACHED 并发；提交后丢回复，再换代同名副本。核对受管目录、分离记录、过期记录和清单一一对应。
3. 来源落后半个分区、真空、同内容多个合法块；REPLACE 期间连续读取两服务和备份，故障注入新块加载失败。只见旧版或完整新版。并发 INSERT 是否保留按最终 CAS 分配的 N 判断，不按命令启动时刻判断。
4. BACKUP ON CLUSTER 遇 REPLACE；RESTORE AS 后删源；RESTORE 判空后插入、第二批丢回复和第三批前杀进程。核对可见行、校验和、Keeper 路径、对象集合、pending 及未来批次私有对象，验证不误删且不静默重复。
