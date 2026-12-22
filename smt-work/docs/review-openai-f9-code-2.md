# F9 第 2 轮复审及 Colab 测试意见（2026-12-22，北京时间）

**暂不放行。** M1 的正常延后路径成立，但存在跳版、重启后永久只读和 Replicated 库落盘缺少事务的问题。M2 恢复补写本身通过，正常发布的重试还有一个无保护入口。M3 原数据竞争已修。M4 两条直接护栏的预算和分类已修，分区冲突重算仍有窗口。另有两条补丁对象清理问题，原代码已有，按本轮点名范围列出，不算 F9 新引入。

范围：`f9-base=e6b680be9` 到 `main=ae8442fdb`，18 文件 +738/−407；`git diff f9-base HEAD` 和 `docs/2026-12-20-f9-impl-r1.diff` 用 cmp 比对一致。对照两家 code-1、回复、M1 final 系列、round1-fix-brief、实施记录第十七、十八节。以批准的方案 2、4 个数据库文件为准，不重开五组文件方案。静态审查，未编译、未启动集群、未执行脚本。下列交错为源码推演，非实测复现。S=`src/Storages/StorageSharedMergeTree.cpp`；M、R、P、I、L、A 分别为 `src/Storages/SharedMergeTree/SharedMergeTree{Mutations,RestartingThread,SinkPatch,Sink,LightweightUpdate,AlterMutations}.cpp`。其余文件按文件名定位。

## 必须改

### 1. M1：恢复读序仍能越过第一个未完成 ALTER；相等分支也会读到未经证明的新 H

- `M:1032–1055,1067–1084,1170–1214` 先 `update()` 列 mutations，再读公共结构。`apply_structure_mutex` 不管另一副本。s1 在 `M:272` 列完空历史后，s2 如 `test/fix-full/fixfull_test.sh:413–416` 压住 v1 的数据阶段，发布 UInt64→UInt32 v1，再回 UInt64 v2。`A:476–478,553–574` 每次原子写结构和对应条目，但 s1 的旧列表没有 v1；读到 H=2，直接匹配 v2、补写并激活。若 v2 不同形，在允许替换的轮次也能直达 H。之后 `M:1252–1253` 不倒退，`SharedMergeTreeMergeSelectingTask.cpp:595–600`、`SharedMergeTreeMergeMutateTask.cpp:241–243` 要求执行时结构版本相等；只剩 s1 时 v1 数据阶段可能再也跑不了。**这是上一轮清单的读序漏洞。**
- `M:1057–1064 → S:694–708`：即使第一次读到 L=H=0，严格检查又独立读一次公共 metadata/columns。上述往返发生在两次读取之间时，检查可返回 2，内存和 `published_…` 都记 2，实际副本节点仍是 0；不会执行补写。甚至两次单读本身没有配对校验。
- 最小改法：照 `M:1242–1259`，先取稳定公共对，再刷新 mutations，锁内快照只决策到本轮 H。L==H 用已读的一对做严格匹配，仅记 L；若复用会重读的检查则核对同实例同版本，否则整轮重试。L>H 不应当作相等成功。增加两次读之间插入上述并发 ALTER 的测试；现有 rv9 是两次 ALTER 都完成后才启动，不覆盖。历史读取还需区分确实截断和不可判定：`M:290–291,312–323` 对解析异常等直接丢条目，恢复不能把损坏的未完成条目当作无阻挡，至少让该轮恢复失败。

### 2. M1：把上一会话的部分停机标志当成当前启动的取消信号，形成闭环

- `R:81,129–134,171–184,245–250,289,375–379`，`S:1093–1104`，`StorageSharedMergeTree.h:325`，`M:1115–1118`。s1 会话失效，或 `SYSTEM RESTART REPLICA` 先 partialShutdown；此时另一副本已 ADD 一列，L<H、本地不匹配 H，必须替换。手动复位的 `partial_shutdown_event` 已 set，替换始终返回 Failed；仅成功走到 `R:289` 才 reset，故重试永远失败。首次延后期间一次落盘前的普通异常进入 `R:133` 也能触发。不是 PENDING 轮询漏事件，而是 Failed 退避无法自愈。
- 最小改法：恢复者在 `restart_mutex` 内只用本次完整停机/取消信号（`need_stop`、`shutdown_prepared_called`、`shutdown_called`）判停，保留旧会话事件供旧操作中止，不能为此提早全局 reset。拿到表锁后、激活前再核停机。测试：s1 失联、s2 纯 ADD、s1 回来，无进程重启应能写；另测首次替换前失败一次后可恢复。

### 3. M1 / 官方路径：Replicated 库启动任务 OK 不代表能提交后台 ALTER，且未传库事务

- `M:1108–1135,1323` → `A:105–126` 传的是 `storage.getContext()`；`DatabaseReplicated.cpp:1036–1043,2748–2783` 启动任务只调用 initDDLWorker，库另有 `canExecuteReplicatedMetadataAlter()`。任务已 OK 但 worker 未 active 时不该写；active 后普通全局 context 没有该次 `ZooKeeperMetadataTransaction`，违反 `:2753` 的 chassert。Release 即使不触发断言，`:2764–2768` 也只改本地 digest，不提交库副本 `/digest`，改写 `.sql` 后可与 Keeper 不同（`:1001–1004,1438–1443`）。这是原正常应用函数已有缺口，F9 新恢复分支也调用了它。`test/step13-cloud-engine/step13_cloud_engine_test.sh:148–152,165–168` 仅测建表/视图。
- 最小改法：在 SMT 共用应用入口，仿 `ReplicatedMergeTreeQueue.cpp:1899–1906` 复用库现有许可判断，未就绪让出调度槽重试；仿 `StorageReplicatedMergeTree.cpp:6760–6775,6793` 建非 initial 的 query context 和库事务交给 `alterTable`。只借用库事务，不照搬 RMT 在落盘前推进表副本版本的次序；保留 SMT 落盘后 CAS。无需扩大官方文件范围。Replicated 库压住 worker 初始化，恢复后核对库 digest、表版本及二次重启。

### 4. M2：首次受保护的正常发布失败，下一轮却绕过副本实例检查

- `M:1330–1346` 首发检查父节点，但 `M:1235–1239` 补发没传参数，`SharedMergeTreeMutations.h:180–182` 默认 -1，生成无 Check 的 Set。正常 ALTER 本地已换版、首次发布失败；下一次 `applyStructure()` 走补发，若旧工作在读取后失去 active、同名副本被替换，路径式 Set 可写到新实例（跨实例交错为推断；缺 Check 确定）。`R:338–340` 的激活检查不能保护之前的写入。
- 最小改法：使发布函数的父 czxid 必填，补发传已绑定的 `storage.replica_czxid`，未绑定拒绝；恢复继续用本轮读出的 stat。不要让失败回退成比首发更弱的协议。检查 `S:662` 每次重连对普通 `int64_t` 的同值写，宜只在首次绑定时写，避免和还在 `M:832` 的旧 ALTER 等待者并发读（推断）。

### 5. M4：分区冲突重算前的单次读取不能约束实际重算快照

- `P:486–499` 只比值，读入新 stat 覆盖旧 czxid；`L:235–288` 再分配、等待、同步后，以 `&holder.metadata_version` 覆写原版本。关闭 `enable_shared_storage_snapshot_in_query` 时，`MergeTreeData.cpp:13056–13060,12548–12550` 直接读当前结构。例：分区检查先失败，复核仍 v0，另一线程在等待期应用 v1，重算改用 v1，后续 `P:214,259` 以 v1 做检查和记录，旧 UPDATE 在新结构下通过，而非指定 ABORTED。默认开启缓存时不能仅凭 `discardSharedStorageSnapshot` 断言必现（`:13151–13159` 只清 storage snapshot）。同名版本节点换实例且值没涨，也没按 `P:364–367` 拒绝。
- 最小改法：保留首次基表版本及护栏实例，重算前比值和旧 czxid；在 `updateLightweightImpl` 实际取快照处校验原版本，不一致在解释前抛指定错误，至少不得覆盖旧值后执行 pipeline。补关缓存、分区冲突后跨升版的确定性测试。单纯增加另一次提前读取仍有窗口。

### 6. SinkPatch 明确未提交的异常路径漏删，删除首个出错还会中断余项（既有）

- `P:156–181,187–211,315–354,370–373,488`：两个 UPDATE 初建同一 patch 分区，后者 multi 明确 ZNODEEXISTS；`:341` 的 `exists()` 遇连接异常直接抛，已落盘对象没人清理。`build_ops`、重建请求阶段抛出同理。`:187–192` 的删除循环任何一项抛错都跳过后续，还会遮掉原 ABORTED。`P:64–69` 只释放锁，`IMergeTreeDataPart.cpp:1120–1139` 对已改成最终名的临时目录明确保留，不会兜底。
- 最小改法：参照 `I:766–808,921–961`，复用明确未发/可能已发/已提交三态；只在明确未发或已拒绝时由统一清理守卫逐件 try/catch、记失败，发前切到未知，成功后整批解除清理责任，再做本地加载。分区重算前显式清一次并取消守卫，避免重复删除。不可无条件在析构里删。

### 7. SinkPatch 丢回复后 `all_absent` 不证明未发布，可误删已发布对象（既有）

- `P:410–440,469–481`：单 patch 的 multi 成功但丢回复，调用者延迟消歧；另一副本已将 patch 合进基表，`OutdatedPartsQuorumThread.cpp:242–253,275–296,298–320` 会把记录从 `parts` 原子移进 `outdated_parts`。此时 fence 后当前记录全无，`:475` 却直接删盘，绕过旧读者的保留期，并向调用者报告失败。fence 只保证先后，不保证记录仍在；实际与长读重叠为推断。`test/step9-lwu/step9_test.sh:166–171` 只核最终值，不核返回码、延迟消歧或旧读者。
- 最小安全改法：无独立未提交证据时全无也保留对象、报 UNKNOWN，不要推断失败。需要同时解决确实未发的回收时，优先用已有同实例锁仍在等肯定证据，或评估复用 `I:507–536` 现有 memo 桶证明；不要仅多扫一次 outdated（仍可迁移），也不要自行新增 Keeper 协议。测试应区分 before-op、after-op、已迁入 outdated、混合/读取失败四类。

## 建议

- `S:641–653` 在 `M:1032` 获得应用锁前已经取了本地指针和 L；`M:1094` 的 resolved 分支直接换回该指针，和 `M:1312–1318` 的防倒退不对称。推断：旧 `M:830–832` 等待者已过中止检查，在重启取指针后先完成了结构应用，恢复可能覆盖新快照，CAS 失败也不会撤掉内存写。最小改法：应用锁内重新取本地指针和 L/stat 作本轮决策，或检测快照已换就重试，所有记版本出口统一防倒退。不要把状态 mutex 扩到 Keeper I/O。
- `M:1120–1135,1307–1323` 两次库检查都在等表锁之前，`A:124` 又按名字找库。`DatabaseOrdinary.cpp:903` 和 `DatabaseAtomic.cpp:450–454` 已核 UUID，不能据此断言会误写另一 UUID；同库对象身份在等待后没有复核。推断：并发 RENAME/换库或停机时可使用未查就绪的新对象。把第二次检查移到拿锁后，对照预期库指针、StorageID 和完整停机标志，并将该库对象用于实际落盘。
- `S:645–661` 缺失版本节点仍走旧严格检查并返回成功，但 `I:718`、`P:204` 必须 get 此节点，故节点缺失时可能显示可写而不能写。正常创建 `S:771–772` 总会建节点；若不存在合法缺节点格式，直接 Failed 并记日志，不自动猜版本或建节点。`M:919–925` 截断读副本遇其它非 OK 非硬件错误也宜保守退出，而非忽略。
- `test/fix-full/fixfull_test.sh:398–407,420–425,439–443`：`:400` 取的是上一条 check 的退出码，删重复断言；`:404,421` 只等 metadata_version 提前可见，不等激活；`:440` 启服即写。先确认延后窗口 readonly、无 active、读写受阻，再等 `is_readonly=0`、检查写入退出码。mid9 当前没有旧行，补一个非默认旧 a 的哨兵并按 k 分开断言。`:304–311` 暂停在 `P:213` 首读之前，不能证明 CheckStat 拒绝后的最后一次分类或重发次数；需另做读 stat 后冲突并统计请求。建议另测异步加载同库多表、受限调度池、运行时 ATTACH DATABASE、停机、CAS 被拒和上一轮落盘成功但补写失败。未跑不能记通过。

## 放行（限以下路径）

- **M1 三态与事件本身**：`S:267–272,597–606,609–665`、`R:99–160,238–278,381–390`。全仓两个调用点：构造只在 expected 有值时初始化目录；重启先判错再解引用，只有 Wait 设置等待位。首次 Wait 仍走 `:137–143` 设置指标和 `startup_event`，完整停机另有 `S:1079/R:389` 唤醒。后续 PENDING 在读 Keeper/换会话前 100 ms 重排，不累计失败；空任务、取消、失败、库不存在或非白名单走失败退避。没有发现正常 Wait 本身漏发或自等。库任务若外部永久 PENDING 会一直等，不能超时后强行放行。`R:83–87` 手动重启第一次失败固定 100 ms，后续后台走正常退避。`SharedMergeTreePartitionCommands.cpp:1319–1322` 跨表来源已核首次加载。
- **官方改动范围与锁**：`DatabaseAtomic.h:71–73,88–90/.cpp:618–651`，`DatabaseReplicated.h:139–141/.cpp:1057–1067` 仅 4 文件、宏内只读，锁内复制最终任务，放锁后读 `AsyncLoader.h:268`、`AsyncLoader.cpp:92–96`，未自建线程或加载状态机。`TablesLoader.cpp:157`、`InterpreterCreateQuery.cpp:481–490` 支持常规启动及运行期挂库。`R:109 → M:1032 → M:256 → M:277,367` 为 restart→apply→update→状态锁；update 返回后才另取状态快照和表 share/alter 锁，`A:505–508,630–638` 等待前释放 alter 锁，`SharedMergeTreePartsUpdater.cpp:174–194` 也没持 update 锁反入 apply。未见这组锁新增 ABBA；不等于已压测停机。
- **M2 恢复补写、M3**：`S:618–653 → M:1095–1097,1134–1135,1335–1353` 恢复同一 multi 校验父 czxid 和子 version/czxid，再写版本及已有镜像，成功后才记 published。替换落盘后未发布可由下一轮匹配补写，已提交且 L=H 的正常稳定情形不重复 Set。`M:1067–1084,1186` 拷贝不可变 entry 和 bool；写方 `M:367–404` 同锁，不再锁外读可变 Status。
- **M4 直接冲突**：`I:563,715–737,808,866–882,891–919`、`ZooKeeperRetries.h:81–94,212–217`；升版或换节点直接抛 `S:504–508`，仍允许才计预算，耗尽 stopRetries，MaybeSent 仍先查 memo。`P:199–215,356–375,486–491` 首次预算为 0 或最后一次均先重读，再决定是否重发，直接冲突分类通过；结构预算不等同于目录冲突和分区重算的总发送数。`MergeTreeData.cpp:12537–12550` 取实际基表版本，未把 patch 自身版本当基表版本。
- **SMT 与 RMT 的边界**：`M:96–139,218–246,568–615` 表级 ALTER 与分区数据变更分开、按 znode 顺序合并，KILL 不回滚结构，符合共享分片语义；`M:883–936,997–1024` 全副本先于 parts/outdated，删除核副本集合版本；`S:749–794` 注册核结构并最多 10 轮；`S:778/P:213` 复用官方故障点，`FailPoint.cpp` 无 diff。保留这些做法，不改回 RMT 的按分区过滤或引入新写入登记。

## Colab 方案第四节

### 1. MinIO 能替代哪些验证？

**放行验证 SMT 在该 MinIO 配置上的逻辑，不放行外推 WEKA 的对象语义、性能和故障率。必须先改测试环境的地址映射。** `test/step2-engine/common.sh:43–47` 应保留 `/$SMT_RUN/`，不可把所有轮次写进固定桶根；`server1.xml:17–31,38–43` 用环境变量、跳过访问检查，须先建桶、用本地测试凭据验证读写。若不是统一 cfg，另核 `step3-virtual-parts/common.sh:34`、`step9-lwu/common.sh:38`。`test/stateless-official/server.sh:36–37` 独立读另一份环境并硬编码旧地址，**只改 common.sh 不够**；`run.sh:13–16` 还依赖 `/tmp/smt/work` 布局，`s3local.sh:2–12` 的 11111 SeaweedFS 是官方用例另一个服务，不是 SMT 盘。只改运行副本/配置，不改断言。

| 不可外推 | 触发与最小补验 |
|---|---|
| 条件写 | 两客户端同 key 并发 `If-None-Match:*`、旧 ETag `If-Match`、条件 Complete，核胜者、409/412 与最终内容；Keeper CheckStat 通过不代表对象端条件写已测。 |
| 列举 | `step13-backup-restore/step13_backup_restore_test.sh:115–121` 用通配符找到一个对象，不能证明并发增删、跨页和覆盖后的 LIST；另测 >1000 键、续页、静止后完整集，不能假定多页是单一快照。 |
| 删除后立即读 | `step5-deletion/step5_test.sh:52–58` 主要看 Keeper 目录和事件，不是逐 key 确认。两端分别从另一客户端立即 HEAD/GET/LIST，核 404、同名重写、有无版本控制/删除标记、延迟回收。 |
| 分段上传 | 小对象成功不能证明触发 multipart。强制越过阈值，核请求记录、最小分片/末片、Complete 丢回复、Abort、残留分片与内容校验，不能把 multipart ETag 当内容 MD5。 |
| 批量删除 | `step5_test.sh:141–152` 的 65536 是 Keeper multi 大小，不是 S3 DeleteObjects。按 S3 单次最多 1000 键，在两端测 999/1000/1001、客户端拆批、HTTP 200 内逐项 Error 和仅重试失败项。 |

### 2. 关闭 JIT / DWARF / BLAKE3 如何公平比较？

**建议同机双构建 A/B；仅有新构建时只能报告差异，不能宣布净回归数。** `docs/2026-12-20-full-project-fix-plan.md:267–274` 的 14831=13002 OK/1301 FAIL/528 SKIP 属 `smt-fix3full`，有 S3 偶发和并发改写冲突，且与 run_all 重叠。以 `e6b680be9` 与 `ae8442fdb` 在同一 Colab、相同构建开关/编译器、同版本 MinIO、独立空前缀、相同官方测试集/模式/配置/JOBS 串行各跑；先 28 项（旧记录 25 OK、3 标签跳过）再全量。`test/stateless-official/run.sh:21,26–41` 默认 32，建议先固定 JOBS=4，不能把 plain/rmt/cloud 混成 smt 基线；它们可辅助判因。

按 `parse.py`、`compare.py:20–29` 按全名对齐，列 OK→FAIL、FAIL→OK、SKIP 变化、缺失、超时、崩溃、重复失败；同机复跑新增失败及对照，留首次结果和错误文本。记录构建选项、函数可用性、标签与测试清单。`tests/queries/0_stateless/02456_BLAKE3_hash_function_test.sql:3`、`03593_funcs_on_empty_string.sql:7`、`02161_addressToLineWithInlines.sql:4,26`、`00974_query_profiler.sql:17` 和 JIT 用例按真实错误单列；JIT 关闭可能回退解释执行而仍 OK，不能算覆盖 JIT；不要按文件名一刀切排除。缺旧逐项结果时旧总数只能作历史背景。全量无法双跑时至少对新增失败和 28 项跑同机旧版。

### 3. 8 核下哪些固定等待容易误报？

以下为**推断**，按时序风险列，不是已测失败。原断言保留，先按原脚本跑；记录窗口证据、服务器和客户端退出码，未命中单列并重跑。不要统一放大 sleep，长读/失活阈值/故障点有上界。

| 位置（test/ 下） | 触发 → 最小判别/补强 |
|---|---|
| `fix-full/fixfull_test.sh:289–311,323–338,449–456,467–474` | 固定 1 秒或 0.2 秒去撞 5 秒暂停；调度慢时尚未入窗或 ALTER 已来不及。轮询盘有/表无、锁、进程和目标版本并记录时间；进程存活不证明已过严格检查。`:224–247,278,355,385` 的重载、会话、重启固定等待另核真实状态。 |
| `step2-engine/step2_test.sh:107–115`、`fix-batch/fix1_test.sh:48`、`fix-full/fixfull_test.sh:40` | 12 秒后检查失联状态，慢时只读尚未切换；看 session、readonly、恢复写入。`step3-virtual-parts/step3_test.sh:41–44` 2 秒事件计数改用有界轮询。 |
| `step5-deletion/step5_test.sh:66–74,81–85,164–166,170–181` | 30×0.3 秒长读与 1+OPTIMIZE+5 秒赛跑；失活 cutoff 12 秒前后用 7/8 秒切窗，慢机易越界。核读者仍在、锁消失、Keeper host 更新时间和实际耗时。 |
| `step4-merge-a/step4_test.sh:157–159,278–279`、`step7-partition/step7_test.sh:145–152,328–333` | 意图释放慢，或 3 秒时 DROP 尚未入 Keeper、1.5 秒时合并未锁住来源。核 intention、locked_by、进程及失败码；timeout 124 不算预期异常。 |
| `step8-alter/step8_test.sh:169,193–194,219–226,233,273`、`fixfull_test.sh:261` | 并发写未开始、watch 未挂好或 15 秒快失败测试被排队吃掉。核两副本进度和实际错误，保留防死锁阈值。`step9-lwu/step9_test.sh:138–146,190–199` 的 1/0.5 秒依赖分配锁/DETACH 顺序，核块号和发布证据。 |
| `step11-leader/step11_test.sh:171–187,273–282`、`step12-compact/step12_test.sh:80–88,192` | 六实例下 1–2 秒暂停、8 秒恢复、3 秒清理基线及毫秒级 DROP 交错容易偏移；核 s6 尚未加载、源已停、会话代次、refcount 稳定。`step6-merge-b/step6_test.sh:106–115`、`step13-parallel-replicas/step13_parallel_replicas_test.sh:90–98` 为负断言，慢时反而可能假通过；step10 主要已有轮询。 |

**跑批验收必须核完整性**：`step2-engine/common.sh:14–16,54–61` 的 `wait_eq` 是次数预算，每次客户端可等 20 秒，不是严格墙钟；空输出也可能是 timeout。`run_all.sh:4–27` 不包含 fixfull、不逐项保留退出码，超时也可继续并打印 ALLDONE，旧 `.out` 还可能被汇总。每轮隔离输出；核 18 个常规组 + 6 个 blobs 组（4/5/7/8/9/11）与另跑的 fixfull 都有本轮结束行、退出码和 PASS/FAIL，任何缺项按未完成处理。第十八节未取回的旧结果不算通过。
