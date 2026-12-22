# SharedMergeTree 第 14 节九项补证（2026-12-16）

**最明确的漏项是 #23：后续官方源码直接点名 `snapshot_cleaner_enabled`。#18 有更精确的官方说明，但没说 worker 永远不能独立选。#32 的做法有相当接近的 26.8 公开实现先例，不是 SMT 字段实证。#33 查到了服务器侧总开关和默认值，但没找到官方把池限定为只读。** 其余几项能证实部分行为，不能把接口、时序和故障处理全部升为【官方】。

范围：对照核心稿第七稿第 14 节及正文。核过 `ClickHouse-official`（`v26.8.65.19-lts-2-g6ae8cc662`）的源码、设置历史、事件、指标、故障点、BuzzHouse、`tests/clickhouse-test`、`tests/casa_del_dolor`、stateless 注释及参考输出、integration、文档和 changelogs；另检索本地 `docs/official-sources/{web,local}` 及三份重建材料。源码仓为浅克隆，未联网查未收录的 PR，未运行测试。以下“无痕迹”专指**所问私有细节**在这些材料中未找到，不代表整项无依据。不使用 SRMT、v1 或其它引擎实验分支作 SMT 证据。

简记：L 为核心稿行号；R 为 `src/Storages/StorageReplicatedMergeTree.cpp`；MTS 为 `src/Storages/MergeTree/MergeTreeSettings.cpp`；PE、CM、FP 分别为 `src/Common/{ProfileEvents,CurrentMetrics,FailPoint}.cpp`；测试编号位于 `tests/queries/0_stateless`。`web/NN` 指 `docs/official-sources/web/NN-*.md`；表稿、盘稿分别指 `docs/2026-12-16-official-smt-reconstruction-{table,disk}.md`。`web/30、32、34` 为后续 master 摘录，不能当作 26.8 已有实现；`web/60` 中 24.2 实例日志只作旁证。

## #12 删除范围生效时，已在范围内的合并或变更意图怎么处置（L520、574–590）

**支持范围先使数据不可见、旧任务不能复活数据。何时删意图、是否允许已被覆盖的任务继续发布：无痕迹。**

- `web/04:62–64` 说当前片和未来合并、变更、已删分区都出现在 `system.virtual_parts`。`web/21:325–327` 说先在 Keeper 锁来源，再合并并用另一笔事务发布。`src/Functions/FunctionsMergeTreePartInfo.cpp:4–5` 引用 `MergeMutateIntention.h`；CM:465、FP:53–54,61–62 支持来源锁、提交冲突及析构。均未给出 DROP 抢占时点。
- MTS:1226–1231、1692–1695，`src/Core/SettingsChangesHistory.cpp:1684`，`FutureMergedMutatedPart.h:27`、PE:1404–1405 证实存在过时阻塞片、范围删换和后台缩减。`web/67:120–128,147–149` 的早期 RFC 还提到删除覆盖项暂存在 Keeper，处理完后移除；Alexey 只确认同原则。**不能从这些推到“只有收尾线程才撤销意图”。** 表稿:233–242,353,361–364 也把具体提交和范围表示列为推断。
- **较强反向线索**：R:9363–9367,9622–9628 在 REPLACE/MOVE 时先登记范围意图、取消合并并等正在执行的任务；R:10378–10388 在写完 DROP 后也会取消本地任务。`ReplicatedMergeTreeQueue.cpp:1679–1706` 不再执行注定被删的产出。`04201_replicated_replace_partition_drop_intent.sh:5–12` 明说上述队列是 RMT 的，SMT 不走这套队列，不能直接照搬。`web/34:347–371` 后版云端 `PartLock.cpp::canTakeOverLock` 区分 DROP、TRUNCATE、BG_MERGE、MUTATION，证明存在按操作种类判定的可能，不证明哪一方一定抢占。

**推荐**：保留范围作为唯一可见边界。发现任务已全被覆盖，不再领取或接管，已知覆盖时尽量取消本地任务；只把“并发已完成、收尾前抢先发布的全范围内结果仍被覆盖”当正确性兜底，不主动让失效任务继续做。收尾先赢则旧提交因原意图或来源实例不再匹配而失败。不引入 RMT 日志、另一套意图，也不把 `STOP REDUCE BLOCKING PARTS` 当暂停删除可见性的开关。

## #18 协调合并开启时 worker 是否还自己选（L538–549）

**主路径强支持协调者选、worker 领。绝对排他和故障回退：无痕迹。**

- MTS:2145–2189 明确协调者准备并分发任务、向 MergerMutator 批量要合并，worker 更新自己的状态；`activate_coordinated_merges_tasks` 在 `enable=0` 也可用于预热。PE:1558–1572 直接分开 `MergeCoordinatorSelectMerges`、`MergeWorkerUpdate`、分配请求客户端与处理端；CM:547–549 分列协调者在跑、已分配和 worker 已分配。`web/61:24` 的官方 PR 明说 SMT 协调者将多组约束经 `MergeSelectorApplier` 交选择器。
- **补证**：`web/30:430–435,632–636` 原文是 `instead of relying only on independent merge selection`，即“不再只靠独立选择”。它既不是“独立选择绝对禁止”，也不是“worker 一定另外自选”。`tests/casa_del_dolor/dolor.py:421–426` 直接用 `isCoordinatedMergesTasksActivated` 字符串识别私有构建，能补函数名，不能从名字得开启条件。`src/Client/BuzzHouse/Generator/TableSettings.cpp:574,579` 独立随机两个开关；`SettingsChangesHistory.cpp:1504,1525,1640–1647`、`03999_settings_history_baseline.tsv:240,245` 核实默认和沿革。
- PE:1396 仍有 SMT 选择任务，MTS:1558–1563、1604–1608、1638–1643 仍有变更候选和窗口分配。它们也可服务旧策略，不能证明同一轮两套一起运行。表稿:259–268,282–285 只把分配后如何写意图当推断。

**推荐**：改为“协调策略正常工作时，后台普通合并由协调者选，worker 不再对同一批工作重复独立选”。不新增失联自动切回、双跑或自造超时。不要把普通合并的结论扩大成显式 OPTIMIZE、全部变更和接管都必须由协调者选。

## #19 停分配时是否禁止接管（L524–527、554）

**停止新增后台工作有依据；开关与接管判定的直接关系无痕迹。推荐保留，但缩小表述范围。**

- MTS:1548–1551、`docs/reference/settings/merge-tree-settings/shared-merge.mdx:31–35` 只写 `Stop merges assignment`。`tests/clickhouse-test:3166–3169` 明说要在 SMT 上完全停合并应使用这个设置；`02440_mutations_finalization.sh:3` 明说停合并时不分配变更。`03047_on_fly_mutations_skip_index.sql:2`、`03100_lwu_21_on_fly_mutations.sh:2–3` 区分仅作用本副本的 `SYSTEM STOP MERGES`。
- `03100_lwu_10_apply_on_merges.sql:11,21,26,39–40`、`03100_lwu_18_sequence.sql:10,25,32` 在关闭后台分配时显式 `OPTIMIZE FINAL`；`web/61:79–88,125` 也说明用途，并承认私有消费者不公开。这些测试没有造出失主意图，不能证明接管分支。
- FP:379–380 的 `smt_force_takeover_predicate_true`、`smt_takeover_fake_hardware_error_after_set` 支持接管判定、Set 后未知。`web/34:347–371` 是后版按锁种类抢占的旁证，未证明它与 26.8 故障点是同一功能。表稿:242,273–276,285,514 同样没有接管条件。

**推荐**：设置生效的副本不新领失主的后台合并/变更，因为接管会启动一次新的后台执行。不要由此取消已经运行的任务、禁止释放废意图、阻断 DROP 收尾或禁止显式 OPTIMIZE。不要把“接管”泛化为对所有锁的抢占；无证据表明一台改本地设置就能立即改变所有副本。

## #21 “本副本可见”是否靠节点间 HTTP（L653–658）

**等待语义有直接证据；用 HTTP 询问普通分片可见性、远端 `latest_fail_reason`：无痕迹。**

- `04758_alter_modify_projection_settings_replicated.sql:22–29`、`web/64:195–201` 明确 `alter_sync=2` 等各副本报告新结构版本，SYNC 仅刷新分片和变更并调度结构任务。`web/04:144–150` 与 `src/Core/Settings.cpp:8550–8552` 明示三种跨表操作不看 `alter_sync`。`03100_lwu_28_mutation_wait_lwu.sh:17–22,54–63` 和 `.reference:1–2` 验证较早 UPDATE 和 `mutations_sync=2` 的数据效果为 0、500，不证明传输方式。
- **反向线索**：`web/04:56` 说复制不要求副本互通；`web/01:165` 明说 SYNC 只需从 Keeper 取当前元数据。因此不应让普通复制、SYNC、本地等待强制依赖对端 HTTP。该概述也不能推翻 #10 明确的 HTTP 确认事件，不能据此断言任何命令都不发 HTTP。
- `web/60:166–167,185–186` 的旧实例日志有 `metadata_version`、`mutations_pointer`，不证后者是装载还是完成。`04146_stop_pulling_replication_log_blocks_mutations.sql:2`、`04658_replicated_mutations_finish_time_zookeeper.sh:4` 排除照搬 RMT 逐副本任务和完成流程。`web/34:183–193` 的 `processed_csn` 是后版实验事务按表进度，不是每副本应用指针。PE:1382–1385 的 HTTP 事件明确是旧片清理；PE:1398–1399 仅分同步/异步 OPTIMIZE。表稿:314–318,341,355 没有 HTTP 等待证据。

**推荐**：本地等已切换的可查询集合；结构等 `metadata_version`；需要远端确认的分片命令可保留 HTTP 为实现推断，复用同一可见判定，不另造 Keeper 指针。不能把“没看到指针”写成没有指针的证明。模式 1 不因无关副本 HTTP 不通而卡住；变更失败只采信对应操作、仍有效的失败。`Settings.cpp:1002–1026,5071–5081,5094–5104`、R:809–849,913–917,7761–7786,7811–7838 区分失活等待和单次 HTTP 超时。

## #31 用 czxid 推导分区实例（L403、728）

**自动重建有此前易漏的方向证据；直接比较变更/散列与分区 czxid 的 SMT 实现无痕迹。支持当前推断。**

- `web/67:120–128,147–149` RFC 原文 `Partitions will be recreated implicitly on next INSERT`，并要求清掉删除区间的去重信息。Alexey 只确认同原则。MTS:2275–2280、`SettingsChangesHistory.cpp:1555,1600–1601` 证实自动清理默认开，空 86400 秒。手动 FORGET 的 `docs/reference/statements/alter/partition.mdx:80–86` 则明确只用于以后不用的空分区。`02995_forget_partition.sh:22–24,32–47` 核对本地清空和 `block_numbers`，不覆盖自动重建。
- `03100_lwu_13_block_number.sh:46–54`、`03100_lwu_28_mutation_wait_lwu.sh:54` 能证实按原分区占号。`03100_lwu_58_pruning_empty_partition_zookeeper.sh:6` 明确是 RMT 故障点，不能当 SMT 重建证据。`Compaction/MergePredicates/ReplicatedMergeTreeMergePredicate.cpp:272–300` 仅说明已忘记且无片的分区无需再等旧锁。
- `src/Interpreters/ZooKeeperLog.cpp:100,108–110` 定义创建和修改 zxid；`KeeperStorageImpl.cpp:318–331,383–387,1210–1235` 给序号、创建身份和原子比较。`ReplicatedMergeTreeCleanupThread.cpp:348–363,527–542` 已用 czxid 保证去重记录排序一致，但不是分区分代。`web/34:362–371` 同理，仅证明版本加 czxid 可防同名锁误删。表稿:114–116 对块号重来已标推断。

**推荐**：只比较同一 Keeper 历史、同一表、同一有效读取切点中的创建 zxid，不用被 KILL/Set 改过的 mzxid。旧条目早于当前原分区创建则不套用，补丁按原分区判。建条目期间分区实例必须仍有效。保留现有 stat 推导，不另存代号；不要把备份重建出的新节点 czxid 当原集群历史。

## #32 建变更条目结果未知，按操作 ID 查（L597–604）

**直接 SMT 字段无痕迹，但有很接近的 26.8 官方先例。推荐保留一个内部 ID，不另建索引。**

- `src/Backups/BackupCoordinationReplicatedTables.cpp:4–5,235–258` 证明有私有条目类型和外部 mutation_id；`StorageSystemMutations.cpp:82,91–100`、`03100_lwu_11_with_mutations.sh:54–57`、`03100_lwu_21_on_fly_mutations.sh:49` 支持对外仍用顺序名。`web/62:139,149,261,267,314` 证明 SMT 写入/读取条目和 Keeper 事务，不列操作 ID。FP:53–54 的 `commit_merge_mutate` 不是“建变更条目”的直接证据。
- **RMT 不支持声称照抄**：`ReplicatedMergeTreeMutationEntry.cpp:12–33` 序列化时间、来源、块号、命令和 alter_version，没有操作 ID。R:8566–8615 取父版本、带版本 Set、顺序 Create，成功取回路径；仅版本冲突可按条件重试，非该类错误抛出。`MTS:1613–1616` 的 memo 明指插入。
- **更强同类依据**：`src/Interpreters/TransactionLog.cpp:441–477` 将 TID 直接写进持久顺序节点，同笔 `check_session_valid=true`，有提交后丢回包故障点；`:237–254,272–281,354–387` 换会话后同步、加载顺序日志、按 TID 反查，没找到先排除被清理。`TransactionLog.h:69–79` 明说没记录可能是已提交后被删。这支持“稳定 ID 在顺序记录内、仅未知时反查”的方法，不支持给变更复制整套事务日志。表稿:292–306 没有给出未知处理。

**推荐**：每次逻辑变更保留一个内部 ID，外部仍用 Keeper 顺序名。L600 只读父 data version V，L604 却引用“第 1 步时最大序号”；两者不是同一件事，KILL 也会 Set 父。没有已知可靠下界时，只在未知分支查现存条目，不为正常提交增加一次全量列表。先完成同域栅栏；找到即已交，父实例和 V 仍相同可证未交；父版本已变且找不到、可能截断时只报未知，不重发 `x=x+1`。避免把同文本、同秒同来源当唯一凭据。

## #33 带会话检查的提交只用主会话（L290–298）

**同一验证域必须使用对应会话版本，有直接源码；“官方的连接池只读”无痕迹。**

- `src/Common/ZooKeeper/ZooKeeper.cpp:957–961,988–1002,1511–1565`、`.h:622–636`：普通创建和重新连接执行 `initSession`，检查路径为 `sessions_path/zookeeper_name/ServerUUID`。同一路径再初始化会推进版本，旧请求检查失败转 `ZSESSIONMOVED`。`ZooKeeperArgs.h:45`、`.cpp:174,248–250` 说明路径前缀可配置。`ZooKeeper.h:228–236,742` 的 `createWithoutKillingPreviousSessions` 不走初始化，版本字段默认零，不等于持有当前验证版本。`ReplicatedMergeTreeSink.cpp:1021`、`TransactionLog.cpp:446` 正用该检查。CM:78 还提醒多连接可能读旧值。
- MTS:1552–1554 原文 `uses one of server-level pooled ZooKeeper sessions`，没限定读。**另有服务器总开关** `src/Core/ServerSettings.cpp:1553–1557`：`max_zookeeper_pooled_connections=0` 默认不用池，每个 Keeper 集群按需初始化。`tests/casa_del_dolor/properties.py:362` 随机该上限，`src/Client/BuzzHouse/Generator/TableSettings.cpp:634` 随机表开关，`03999_settings_history_baseline.tsv:288` 表默认关。表稿:389,459 只写表开关。`web/60:445–448` 对会话路径是旁证，不足以推导池实现。

**推荐**：26.8 当前按主会话做带检查的提交和结果核实；普通读可以用池，但不能忽略读取下界。明确两个开关同时生效才用池。这是避免同域相互失效的最小做法，不是“所有池会话天生只读”；未找到官方给池分配独立验证域的证据，不自创每连接验证路径。

## #10 outdated HTTP 接口和报文（L762–776）

**确认使用 HTTP、请求上限和已有服务框架有直接证据；具体 endpoint 名、路径、字段、编码及回答在用子集：无痕迹。**

- MTS:1593–1599,1621–1628 明确连接/通信 100/10000 毫秒、单次确认最多 1000 个分片、rendezvous 组大小 2。PE:1382–1385 同时有 Keeper 确认请求、HTTP 请求/响应，FP:148 有异常响应。盘稿:214–223,248–252,318 明确未找到报文。组大小不是确认票数。
- `src/Interpreters/InterserverIOHandler.h:35–48,64–85`、`src/Server/InterserverIOHTTPHandler.cpp:90–119` 提供现成 endpoint 注册、`endpoint`/`compress` 参数、认证、请求体与响应流。`DataPartsExchange.cpp:85–88,131–136,451–466`、R:391–398,5951–5963 是 `服务名:副本路径` 及可选 Keeper 名的同类先例，不是 SMT 端点实证。`03100_lwu_12_sequential_consistency.sql:8–19` 两个表可共享一个 Keeper 路径、显式副本名不同。`tests/clickhouse-test:407–421` 还有 Cloud 改写形式，不能假定调用方本地表 UUID 永远等于对端 UUID。

**推荐**：复用现有 interserver 注册和鉴权，不另开监听。端点以对端可解析且能区分副本实例的标识定位；`SharedMergeTreeOutdatedParts:<表 UUID>` 是自拟名。L771 要求分片名、原记录 czxid、退出 zxid，L776 却只列名称，须统一。若采用返回“在用子集”，仅完整、匹配本次请求的成功响应可取补集；缺失、旧副本或半包不能视作无人使用。无需宣称和官方二进制兼容。

## #23 flags（L176、697、1199）

**有明确的后版官方痕迹，反对“只知道周期，完全不知道用途”。26.8 具体字段和字节格式仍无痕迹。**

- MTS:1677–1679、`SettingsChangesHistory.cpp:1617`、`docs/reference/settings/merge-tree-settings/shared-merge.mdx:316–320`、`03999_settings_history_baseline.tsv:284`：25.8 起有刷新设置，默认 30000 毫秒。`src/Client/BuzzHouse/Generator/TableSettings.cpp:630` 也会改周期。`web/60:163,171,182,192` 是旧实例读建 `replicas/<r>/flags` 的旁证，不见内容。R:558–565,1168 有 RMT 的 `flags/force_restore_data`，不是 SMT 支持该键的证明。
- **漏掉的直接原文**：`web/32:2–5,76–79,183–186`，后续官方 `ServerSettings.cpp` 与生成文档明确写 `Every replica running a cleaner advertises it with the snapshot_cleaner_enabled replica flag`。每张表按表和副本名做 rendezvous 排序，只有声明启用者参选；`snapshot_cleaner_period=0` 不声明；后版 `snapshot_cleaner_max_replicas` 默认 3、0 不限。表稿:393 已提醒此名字，不能再写成“只有刷新周期”。
- **版本界限**：26.8 `ServerSettings.cpp:1374–1381` 和 `docs/reference/settings/server-settings/settings/snapshot-cleaner.mdx:15–23` 只有周期 120 秒及池大小 128。`web/32:67–78` 后版周期已是 3600 秒且多了上限设置。后版没说明该 flag 是表级 `flags` 的子节点、数据字段，还是另一处服务器级登记。

**推荐**：第 14 节改为“26.8 保留并按设置刷新副本 flags，值格式和具体使用者未公开；后版已证 `snapshot_cleaner_enabled` 用于快照清理者候选公告”。不凭此给 26.8 补 `snapshot_cleaner_max_replicas`、硬编码前三名、修改默认周期或发明字段路径。若后续专门对齐该版快照清理，再按这条原文实现完整行为。

## 建议主稿优先改的四处

1. #23 补后版已知 flag 和版本边界；#18 限定为正常后台合并的分工，不声称永远排他。
2. #10 统一 L771 与 L776，并把 HTTP 框架和自定报文分开标注；#21 不能借 #10 的事件给所有等待方式背书。
3. #32 引 `TransactionLog.cpp` 作同类先例，修正父版本和顺序号混用；#31 引 `web/67:128` 说明自动重建与手动 FORGET 的区别。
4. #33 补服务器池开关；#12、#19 明确后台新领取、正在执行和删除抢占是三件事。以上不改变已定的 `_transactions` 方案。
