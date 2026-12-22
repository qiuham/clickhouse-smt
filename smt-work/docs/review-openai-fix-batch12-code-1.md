# 全项目修复第 1、2 批代码审查，第 1 轮

**不放行。必须改 3 条：F1 主连接重建失败后回切漏清池；F20 截断线程无锁读新写入的完成标志；F3b 保留期换算有符号溢出。** 另有 F20 迟登记、F6 迟订阅、F18 实现与记录不一致等建议。F9 排除，不以未来方案评价本批。并发序列为源码推演，不是实测。

范围：`smt-official`，HEAD `66c851b3b`。逐行读 `2026-12-20-fix-batch12.diff:1-1430`（1–490、491–980、981–1430），20 个文件、+626/-112。`git diff | cmp - ../docs/2026-12-20-fix-batch12.diff` 审前及报告前均一致，`git diff --check` 通过。对照计划一至十四节、detail 的 F1/F3/F11 及工作树调用方。文件行号按本轮工作树；`S` = `src/Storages/StorageSharedMergeTree.cpp`，未写目录的 SMT 文件在 `src/Storages/SharedMergeTree/`。方面 ①逻辑与边界，②官方路径，③RMT 对 SMT 的适用性。未修改源码、未编译、未跑测试。

## 一、必须改

### M1 · F1：主会话创建失败后，下一次回切可永久保留错误配置的池槽（①②③）

`src/Interpreters/Context.cpp:6632-6659,6603-6613,6208-6246,6283-6316`。主锁→池锁的取得顺序正确，`SCOPE_EXIT` 声明早于主锁，析构时确实在锁外关旧池。但是用“当前主句柄的 args”代表“池使用的配置”只在成功路径成立。

1. 主会话和池在 A。热重载 B，`:6641` 已把配置存为 B，池被摘空；`:6606` finalize A 后，`:6613` 的 create(B) 在初始化时抛出。C++ 赋值未发生，主指针仍指向已关的 A；退出会关旧池，但不会清主指针。
2. B 暂时恢复，某张池表在下一次获取时按已发布的 B 建出槽位。此时即使主连接被请求，`:6246` 也是旧 A 的 `startNewSession()`，它复制旧 args（`src/Common/ZooKeeper/ZooKeeper.cpp:1538-1543`）。
3. 运维改回 A。`:6647` 比较 A 与 A，判没变，池里的 B 不清；后续 B 过期也按 B 重建。即使用同一个 Keeper 的两个入口，也会在撤下 B 入口后让池表持续只读。表走池，Keeper 盘 `MetadataStorageFromKeeper.cpp:249-252` 经 `Context.cpp:6577-6579` 走主连接，不能让两者长期分叉。

建议：沿用本次接受新配置的策略，主会话替换失败时在主锁内清掉仍指向旧配置的失效句柄，使下一次 `getZooKeeper()` 进入按当前配置创建的分支；或以池实际接受的配置判变更，连同主连接失败策略一并保证一致。不要比较带 `/pool_N` 后缀的实例。增加 A→B 主创建失败→B 暂时恢复并成功建池→回 A→撤 B 的测试，核实代号增长并恢复读写。只测 B 始终不可达时立即回 A 压不到这个窗口。

### M2 · F20/F8：`truncate()` 浅拷贝后无锁读 `is_done`，新增加的 killed 收尾会并发写它（①）

`SharedMergeTreeMutations.cpp:353-365,895-916`，`.h:63-64,193-199`。`update_mutex` 只包 `update()`（`:217-221`），不包随后整个 truncate；`:904-909` 在 mutex 里复制的是 `StatusPtr`，`:912` 解锁后先读普通 bool `is_done` 才读 `entry->is_killed`。不是不可变快照。

具体序列：M 被 KILL，但本地任务未退出，清理线程 `OutdatedPartsQuorumThread.cpp:388` 进入 truncate，update 后拿到 M 的指针，放锁。任务 `SharedMergeTreeMergeMutateTask.cpp:115-123` 注销并触发刷新，`SharedMergeTreePartsUpdater.cpp:174` 重新 update；节点 version 没变，`Mutations.cpp:265-269` 复用同一个 Status，`:360` 写 `is_done=true`。清理线程同时在 `:912` 读同一字段，无 happens-before，构成 C++ 数据竞争。即使 OR 最终必为真，左操作数仍先读。普通完成也有同类既有窗口，本批新增 killed 写路径使它同样可达。

建议：在 `:906` 的锁内把连续可截断前缀一起算完，只把后续需要的不可变 entry 和 node_version 带出；Keeper I/O 继续在锁外。不要只对调 OR 或把 update_mutex 持到 Keeper 扫描结束。用任务取消、更新与短周期清理并发跑 TSan。F8 的失败字符串迁移本身正确，不需要撤回。

### M3 · F3b：极大合法 Int64 设置会让过期判断溢出（①）

`SharedMergeTreeSink.cpp:1103-1113`，官方 `src/Storages/MergeTree/MergeTreeSettings.cpp:1613-1616` 为 Int64。`max(0, timeout)` 不限制正上界。设 `shared_merge_tree_memo_ids_remove_timeout_seconds=9223372036854775807`，第一步 `60 + timeout` 就发生有符号溢出；更小的值还能在乘 1000、加会话超时或 `ctime + keep_ms` 时溢出。结果是 UB，若按常见回绕生成负阈值，最新开放桶也可能被关掉、删掉刚提交的证明，使应可判定的写入变成 UNKNOWN。这不是说正常保留期会误删对象。

建议：用 Int128 做整个截止时间比较（第一项即提升，不能先在 Int64 相加）；或比较安全的经过时间、对超出可表示范围的保留期判为尚未到期。测试负数、0、默认值、Int64 最大值及乘法边界。关桶、清子节点和删桶的版本协议不用改。

## 二、建议及非阻塞边界

1. **F20 取消与迟登记（①，建议）**：`SharedMergeTreeMergeMutateTask.cpp:237-257` 先拿命令，后入 MergeList，最后才 `addPartInProgress`。若在 `:237` 之后、`:248` 前 KILL，`Mutations.cpp:358-365,377-380` 可能已经标完成且 cancel 找不到任务，旧任务恢复后 `:680-687` 无条件登记，仍执行到提交时才被 `:410-414` 的版本检查拒绝。不会提交已杀的结果，但 `is_done=1` 时仍可能做无用工作。建议登记时在同一 mutations 锁内核对本次使用的 entry 仍有效，否则 ABORTED；不能只靠完成后 trigger。
2. **F6 停机标志复核（①②，建议）**：`S:975-987,1003-1012` 对 shared_ptr 的并发写已消除。但启动线程检查 flag 后暂停，停机线程完成 reset 并放锁，启动再一次 try_lock 成功会迟订阅。`:996` 只能撤注册，不能 reset 回调。`RestartingThread.cpp:47-54` 的 need_stop 令回调不重启，故不报悬垂。拿锁成功后订阅前再查一次标志即可。
3. **F18 mutate 分支与记录不一致（②③，建议）**：`SharedMergeTreeMergeMutateTask.cpp:292-305,604-625` 只有取 marks 时判 `merge_task`；写缓存只判 `local_part_committed`。mutate 也调用 `getCachesToPrewarm` 和 `moveIndexToCache`。`IMergeTreeDataPart.cpp:712-724` 对已有 index 确实写入并 reset，不能以 marks 容器空推断不执行。官方 `MutateFromLogEntryTask.cpp:308` 仅设标志。若按实现记录:197，应加 `!is_mutation`，或明确记录为何刻意不同。另注意缓存操作发生在提交之后，异常不应误报成没发布或触发重新提交。
4. **F5 指标配对（①，建议）**：`SharedMergeTreeRestartingThread.cpp:365-391` 原子字段消除了 UB，但 A 在 `:368` CAS 后暂停，B 在 `:389` 恢复可写且 exchange 读到 false，A 恢复才在 `:377-378` 加指标，监控可漂移。建议把只读状态与指标变更串行化或以同一状态转换结算，勿从业务回调重入 restart_mutex。此为原有窄窗口，不影响 Keeper 的授权。
5. **F11、F16 证据（①，建议）**：计划:183 明载两次特有日志均 0；通用 retry 指标也能由其他冲突增加。应补可控列举/批读间并发，证明专属分支命中；F16 构造覆盖者及被覆盖者，连做两次 ATTACH，核对目录前缀与唯一键。若需新故障点按原约定先批。不能用排序测试替代重复挂入验证。

## 三、逐项判断（含官方路径与 SMT 适配）

| 项 | 结论 | 工作树位置、触发场景与判断 |
|---|---|---|
| F1 | 必须改 M1 | `Context.cpp:6283-6316,6627-6668`，`Context.h:1541-1548`。锁交接堵住旧配置回填，空槽/过期均成功后 ++，没有新池或线程；失败回切见 M1。 |
| F2 | 放行 | `InterpreterSystemQuery.cpp:1481,2304`、`SharedMergeTreePartitionCommands.cpp:1306,1457`，lazy proxy 统一 `castStorage(...,Load)`，与 `StorageProxy.h:239-257`、RMT `StorageReplicatedMergeTree.cpp:9218,9595` 一致；保留原指针的表锁。 |
| F3a | 放行 | `OutdatedPartsQuorumThread.cpp:158-162,404-433`、`.h:115-119`。官方 `ReplicatedMergeTreeCleanupThread::clearOldBlocks` 正确传秒数和数量，复用清理周期与 STOP，停任务后清缓存，不让 inactive cutoff 或 outdated 开关决定去重。多 leader 同名散列重建例外按第六节:81 已定，不重复阻塞。 |
| F3b | 必须改 M3；其余放行 | `SharedMergeTreeSink.h:47-53`、`.cpp:1065-1165`。0 batch 回退到非空桶数；同开放实例 CheckStat+Set，关闭后每批检查 version/czxid，部分失败留待下一轮，最后删空桶；硬件错误由外层独立 catch 记录。与 `:597-617,809-813` 的先 M 后 B 及发布证明配套。最大桶 ctime 在闲时不前进，是计划行为。 |
| F4 | 放行 | `StorageSystemSharedMergeTreeOutdatedParts.cpp:35-38`、`StorageSystemSharedMergeTreeCondemnedParts.cpp:36-39` 守卫覆盖回调全部 Keeper 请求，照官方 `StorageSystemClusters.cpp:59`，不要求纯内存表增加请求。 |
| F5 | 放行 UB 修复；建议 4 | `StorageSharedMergeTree.h:530`、`SharedMergeTreeRestartingThread.cpp:131,377,382,389`。SMT 有业务线程 noteSessionLost，不能直接沿用 RMT 单线程 bool。 |
| F6 | 放行互斥修复；建议 2 | `S:971-997` 仿 RMT `:5987-5999`，flush 和 subscribe 共锁，未在启动等待期间持锁。 |
| F7 | 放行本轮换入空档修复 | `S:1259-1315` 先得到 updater 证据，再拿 parts 锁检查真实引用，局部锁不嵌套；`PartsUpdater.cpp:1044-1047,1146` 先进表后忘 fetch。上轮暂停后切入、SELECT 持有、转 outdated 的序列现在会在 `S:1299` 被拦。不是把远端引用改成本地清盘。 |
| F8 | 放行本项；另见 M2 | `SharedMergeTreeMutations.cpp:217-220,272-296,329-343,696-705`，失败字段在互斥区从当前对象继承，Keeper 往返不占状态锁，`updateImpl` 写者串行。 |
| F10 | 放行 | `SharedMergeTreeAlterMutations.cpp:453,505-521` 两处绕缓存，重取锁后比入口版本和本轮等待前的设置、注释；冲突在写本地结构前拒绝。沿用已有 ALTER 等待与中断，不增锁。 |
| F11 | 代码放行，实测缺口见建议 5 | `SharedMergeTreePartitionCommands.cpp:449-486,939-945,1354-1360,1496-1502`。分区缺失是空 vector，记录消失才 nullopt，其余错误抛出；三处 continue 在清散列前，临时范围锁随作用域释放，复用 `:89` 的 1000 次、每轮中断检查及 ABORTED；无须刷新本地整表。 |
| F12 | 放行 | `ReduceBlockingPartsTask.cpp:134-158,321-339`、`.h:37-44`，`PartitionCommands.cpp:1163-1195`、`S:488-496`、`StorageSharedMergeTree.h:215-217`。查两树关联补丁，手工拒绝、自动跳过；根 version 防既有目录发布，cversion 防新增目录，原分区与块号实例及非空删除保护仍在。新 patch 锁自身不改 parts 根，但还持原分区 Update 锁，发布核原实例并 Set 根（SinkPatch:188-231）；未发现新补丁绕过后重用块号的序列。FORGET 100 轮含 ZBADVERSION，不裸删补丁。 |
| F13 | 放行 | `InterpreterSystemQuery.cpp:1481-1496` 仅复数不抛模式吸收 ABORTED，记录警告，单表与其它错误照抛。`SharedMergeTreeConsistency.cpp:260-275` 的 SMT 原地重启不改成 RMT detach。 |
| F14 | 放行 | `S:1497-1539`、`.h:108-111` 实现虚函数和普通 rename 双入口，保留 UUID 和普通库启动转换例外，覆盖 `DatabaseAtomic.cpp:349,359`；共享目录不随本地名称移动。 |
| F15 | 放行 | `S:818-834` 仅末副本 DROP 且删除成功才调 `TableZnodeInfo.cpp:260-278`，只删空祖先，失败只告警；CREATE 残留清理不走这一段。 |
| F16 | 放行，补测见建议 5 | `SharedMergeTreePartitionCommands.cpp:1235-1284`。单 PART 不变，批量照 `MergeTreeData.cpp:10171-10229` 用 ActiveDataPartSet、按 part info 排序，先隔离相交/被覆盖目录；原目录仍在则抛，不继续覆盖挂入。`MetadataStorageFromKeeper.cpp:2151-2163` 再核源和目标，不靠名字探测覆盖。 |
| F17 | 放行 | `SharedMergeTreeRestartingThread.cpp:247-255` 首次完整载入后复用 `MergeTreeData.cpp:3905-3990` 的池、容量和组件名传播；重连不重复预热。预热异常走已有 activation catch，不当作成功写。 |
| F18 | 建议 3，其余放行 | `SharedMergeTreeMergeMutateTask.cpp:296-305,596-625`、`S:2002-2009`。merge 取 marks 时机及正常最终名提交后填充照官方 `MergeFromLogEntryTask.cpp:408-409,497-508`。读回确认及本地提交失败不填；旧分片卸缓存放在 grabOldParts 前，`MergeTreeData.cpp:13403-13433` 会跳过持有引用，避免 switch 写锁递归。 |
| F19 | 放行当前范围 | `S:1484-1495`、`.h:331`、`SharedMergeTreeMutations.cpp:146-156,180-215`、`.h:83-85,222-223`。Active 含 patch，空集取最大值，parts 锁释放后进 mutations 锁，按官方 `incrementMutationsCounters` 分类，未删读时转换。 |
| F20 | 必须改 M2；建议 1 | `SharedMergeTreeMutations.cpp:350-368,624-627,663-688,736-753`、`.h:213-220`、`SharedMergeTreeMergeMutateTask.cpp:115-123`。按 znode 顺序、分区实例和版本区间判断；killed 优先且保留等待前序者直接返回，done 仍优先于旧失败。具体收尾条件属【推断】，符合 `StorageSystemMutations.cpp:107-111` 的 Cloud 状态语义，不直接删 RMT 队列项。 |
| S1 | 放行 | `StorageSystemVirtualParts.cpp:53,66,83` 用解析到的 intention 版本；非意图为 0，列类型未变。 |
| S2 | 放行本次优化 | `SharedMergeTreeRestartingThread.cpp:140,166-169,222-235` 清换代前重复通知，随后 startup 再走 `S:372-399` 代号检查；新过期仍有 expired 检测。不能把它当作每次仅重启一次的严格保证。 |
| S3 | 放行 | `SharedMergeTreeSink.cpp:898-905,380-392` 只在明确整笔拒绝且命中锁检查时换号重写，受 insert_keeper_max_retries 限制。SMT 等锁而非 RMT 抢删锁；未改变 MaybeSent 的 memo 判定。 |
| S4 | 放行 | `S:349-354`、`.h:121-125` 注释涵盖分区命令经 fence 证明未提交后的 CAS 重发，未改变会话切换权限。 |

## 四、实现记录的九条差异

按主稿:162-199 将非“无”、非“和 detail 一致”的 **F1、F2、F3b、F6、F8、F10、F11、F14、F16** 作为前九项；后面 F18、F19、F20 的差异也列出，避免漏判。若按第 1 批和第 2 批另行分组，以下按编号对应。

1. **F1 同意局部 TSA 抑制，不同意以未测当验收。** `:6283-6286` 读时 unique_lock 真持锁，抑制仅一处；应补 M1 的回切测试，不能凭普通过期恢复替代。
2. **F2 同意。** 解包用于类型，原表指针取锁和 metadata 的边界与 RMT 一致，代理加载测试据记录已覆盖。
3. **F3b 同意。** 未知桶值不删；负数视作 0 是已标推断，默认值没改，正数溢出另修。
4. **F6 同意。** 停机时 return 保留既有语义，不引入额外 TABLE_IS_DROPPED；补锁内复核更准确。
5. **F8 同意。** `is_done/finish_time` 的继承由 update_mutex 串行，失败字段才会被 noteFailure 并发改。这个理由不适用于锁外的 truncate 读者。
6. **F10 同意。** 本轮等待前的实际设置/注释是判断别人是否在放锁期间修改的正确基准，避免误拒本查询上一轮已落地的设置；结构版本仍对入口。
7. **F11 同意。** DROP/DETACH 共用末尾文案，错误码与重试界限不变。测试未命中不是代码反证。
8. **F14 同意。** 沿用官方原文与宏限制，不把报错里的 Replicated 当作引入复制路径。
9. **F16 同意 `_tryN` 避让，不同意省略重复挂入验收。** `freeDirectoryName:623-633` 有 1000 次上限，目标重名不覆盖；有前缀和 try 后缀都不再是候选。
10. **F18 不同意记录与实际一致的说法。** 不给 mutate 填缓存的原则同意，但实际主键缓存路径没有类型条件，见建议 3。
11. **F19 同意本批收窄。** 与当前读索引的分区实例条件匹配，不再把 killed 计入活跃统计；不能据此去掉 killed ALTER 的读转换。未来全表 ALTER 索引变更时要同步复核该条件。
12. **F20 同意。** 先注销再调度，重复调用由 optional reset 去重，不在析构里直接访问 Keeper。普通完成额外调度不是额外线程。

## 五、验证范围

主稿:180-185、201-205 记录 10 个 stateless OK、第二批 fixfull 28/0 和若干 step 通过；这是实现方记录，不是我本轮重跑。F1 热重载故障回切、F11 指定窗口、F16 重复挂入、F20 并发收尾均不能由这些通过数推出已验证。全量 run_all（含 blobs）和全量 stateless 未跑。本轮仅写此报告。
