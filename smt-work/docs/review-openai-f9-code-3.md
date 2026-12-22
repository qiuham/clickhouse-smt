# F9 第 3 轮代码复审（2026-12-22，北京时间）

**不放行。** 上轮 1、2、4、6、7 的原触发路径已修；3 的后台 digest 事务在同 Keeper 下走通了源码路径，但漏了调度重试，且不能把表的 Keeper 当成库的 Keeper；5 阻止了错版 pipeline 发布，错误分类还差一步。另查出 Replicated 库初始 ALTER 没有更新公共建表定义，这是既有问题，和后台 digest 不是同一件事。`rd` 有确定的日志级别误报，`pm9` 不能证明 after-op 命中。

**核对范围和证据**：`f9-r2`，`ae8442fdb..889d49023`，11 文件 +302/−254，`git diff ae8442fdb HEAD` 与 `docs/2026-12-22-f9-impl-r2.diff` 逐字节一致；对照第十九节、上轮两家报告和现有脚本。`git diff --check ae8442fdb HEAD`、`bash -n test/fix-full/fixfull_test.sh` 均通过。未执行 C++ 构建或运行集成测试；本地仓库没有 build 目录，未取得正在编译的诊断。下文“已核实”指源码或脚本控制流，“推断”指依赖调度、外部状态的后果，不当作实测。

缩写：`S`=`src/Storages/StorageSharedMergeTree.cpp`；`M/R/U/A/P/L/I` 分别是 `src/Storages/SharedMergeTree/SharedMergeTree{Mutations,RestartingThread,PartsUpdater,AlterMutations,SinkPatch,LightweightUpdate,Sink}.cpp`；`T`=`test/fix-full/fixfull_test.sh`。其他文件以仓内唯一文件名定位。

## 必须改：代码

### 1. Replicated 库暂不能应用时，parts updater 丢掉快速重试（本轮新返回值没有接完）

- **已核实**：`M:1289–1296,1304–1311` 返回 false；`U:172–205` 无视结果，`update` 和 `applyStructure` 抛错也只记日志。只要虚拟分片已完整、没有待释放锁，就按 `MergeTreeSettings.cpp:1617` 默认 **3600 秒**调度。`M:270–274` 的 watch 看的是表的 mutations/metadata，不看库 worker；`DatabaseReplicatedWorker.cpp:124–130,312–316` 初始化完成不会触发表任务。
- **触发**：库 worker 重连中，表的 Keeper 仍可用，另一副本只 ADD 列。watch 唤醒本副本，`canExecuteReplicatedMetadataAlter()` 为 false；接着库恢复，但表没新变化、没本地 ALTER 等待者。**推断**：无其他唤醒时继续停在旧版直到 idle 轮次，对侧 `alter_sync=2` 可先超时。不是 100 次空转，也不是永久不再执行。另一个确定缺口：`M:1229,1252–1253,1296` 若 100 次都没读到稳定对仍返回 true，`R:263` 会把它当可继续激活。
- **最小改法**：`U:172–205` 把 false 或结构刷新异常记为需要重试，和普通分片完成状态一起决定下一次调度；复用已有有界退避 `U:207–213`，不要立即自唤醒或让后面的 idle 覆盖。不要因等待数据阶段而禁止分片正常推进。`M:1296` 耗尽循环返回未完成或抛可重试异常，区别于 `M:1277–1278` 确实应停在未完成 ALTER 的成功出口。验证：使 worker 尚未 active 时恰好处理一次纯结构 watch，恢复后不补写、不 SYNC、不再 ALTER，核本副本在短退避内自行追上。
- **其余调用者放行**：恢复 `M:1135–1137` 和非首次激活 `R:262–267` 返回 Failed，`R:104–126,219–225` 在开放写入之前退避，最大 10 秒；库启动 PENDING 仍是独立 100 ms 路径，首次有 `R:137–143` 通知。`M:821–836` 虽未使用 bool，但按实际版本检查、每轮睡 200 ms（`:54`），有 `:746–753` 中止检查，不是忙等；无查询时限且 worker 一直不可用则会一直等待。

### 2. Replicated 库的公共 CREATE 定义仍旧，初始 DDL 与 SMT 结构分两次提交（既有，非本轮新增）

- **已核实**：`A:470–478,545–575,630–642` 的普通 ADD 只更新表级 metadata/columns 和变更条目；`M:1316–1324,1352 → A:124 → DatabaseReplicated.cpp:2752–2768` 新建的 **非 initial** 事务只负责库副本 digest，不会 Set 库级 `/metadata/<表名>`。初始事务来自 `DDLTask.cpp:713–750`，本身只有 `/try`、`committed`、日志指针等操作；`DDLWorker.cpp:591–599` 在查询返回后兜底 commit 不会补表定义。官方 `StorageReplicatedMergeTree.cpp:7140–7151` 明确解释了这里为什么要另写库级定义。
- **触发**：`T:493–501` 创建 `rd.t(k)` 后 ADD z，两个已有副本的列和 digest 都可以正确，库的 `/$SMT_RUN/rd/metadata/t` 仍只有 k。现有副本重启有本地文件，测不到。新加入空白库副本从 `DatabaseReplicated.cpp:1600,1912–1941,2333–2341` 取旧定义做 CREATE，`registerStorageMergeTree.cpp:1204–1222` 的 SMT 分支没有 RMT 的 secondary 免检，`S:239,255–260,589,707–719` 严格比列，**推断**会因少 z 注册失败。另一个窗口是表级 multi 成功、初始 DDL 尚未 commit 就异常，`DatabaseReplicatedWorker.cpp:727–741` 甚至可能按超时取消 `/try`，已改的表却回不去。
- **最小改法**：同 Keeper 的 Replicated 结构 ALTER 在 `A:570` 发送前对接现有初始库事务，照 RMT `:7140–7151` 将库 DDL 操作及由 future_metadata 生成的公共定义放进同一 multi；保留本轮后台非 initial digest 事务和 **本地落盘后** 的表副本版本 CAS。`DDLTask.h:264–273` 的 `moveOpsTo` 会消费事务，不能照旧在 `A:601,617,624` 丢掉库操作后原地重试；参考 RMT `:7192–7200` 交回 DDL 层重试或先消歧。不要将所有后台应用改为 initial。验收先直接核库公共定义含 z，再建无本地文件的新库副本。

### 3. 事务使用表会话写库路径，辅助 Keeper 下会写错集群（本轮新增）

- **已核实**：`M:1321–1322` 传入的 `zookeeper` 是 SMT 表连接，只能是 default（`S:218–233,310–326`），而 `DatabaseReplicated.cpp:3124–3126,3140–3146` 会把库的 Keeper 名和路径分开，`:145–147` 按名称选连接。`DatabaseReplicated.h:127–128` 提供两者。本轮只取路径，`DDLTask.cpp:790–796` 在传入的连接上提交。表参数独立解析（`TableZnodeInfo.cpp:192–206,228–229`），未找到强制库和表同 Keeper 的校验。
- **触发（推断，未搭双 Keeper）**：库为 `aux:/rd`，SMT 仍用 default。后台写 `default:/rd/replicas/…/digest`，路径不存在则失败；如果 default 也有同名库路径，就可能 Set 另一库的 digest。这是照搬 RMT 上下文但没有保证 SMT 前提的地方。
- **最小改法**：鉴于第 2 项需要同一 multi，先在 SMT 创建/挂载和实际应用边界核库 `getZooKeeperName()`，不支持跨 Keeper 就在任何结构写之前明确拒绝；只有产品明确支持跨 Keeper 才另设计一致性。单独改成 `getDefaultOrAuxiliaryZooKeeper` 可纠正 digest 的目的地，但不是跨集群原子提交方案。无需扩改官方数据库实现。

### 4. 补丁重算校验在解释器之后，不兼容升版会先报列错误（上轮第 5 条部分修复）

- **已核实**：`P:219–223,467–473` 已重读并比较值和 czxid；`L:290–297` 对实际快照的二次比较在 `updateLightweightImpl` **返回后**。`MergeTreeData.cpp:12548–12550,12600–12604,12639` 取版本后先构造并调用解释器；`MutationsInterpreter.cpp:505,538,860–861,626–642` 会校验目标列，缺列直接抛 `NO_SUCH_COLUMN_IN_TABLE`。比较不到 `L:292`。
- **触发（调度推断）**：关 `enable_shared_storage_snapshot_in_query`（`MergeTreeData.cpp:13056–13060`），分区版本冲突后第一次复核仍 v0，重新分配/同步期间另一副本使本地 v1 删除或重命名 UPDATE 目标列。旧命令按新结构解释就失败，未返回约定的可重试结构 ABORTED。兼容 ADD 场景则确实会在执行 pipeline 前拦下，未发现错版写入。
- **最小改法**：在 `MergeTreeData.cpp:12548` 取得实际快照后、构造解释器前用原版本校验。可让 SMT 重算方传入固定快照，或已有可选版本挂接区分首次输出与重算预期，通用层不要硬编码 SMT 错误。若不扩大官方文件改动，可在 SMT 侧另用本轮版本输出变量，初始化为首版，异常出口也仅在已观察到不同版本时转指定 ABORTED，否则原样重抛。补分区冲突与不兼容结构切换的交错测试。

## 必须改：验收脚本

- **rd 确定误报，且可假通过**。`T:506–508` 要求两端出现 `Trying to initialize replication`，这是 `DatabaseReplicatedWorker.cpp:254` 的 TRACE；`test/step2-engine/server2.xml:2` 是 debug，`T:9–11,224` 只把 s1 改成 trace。常规配置下 s2 不会输出该行。即使打开 TRACE，这行也在 digest 判定前，不能证明已初始化；`T:508` 搜所有库且无等待。`T:494,499` 的退出码没验，`:497–501` 只比字符串不等，错误文本、空值也可能算前进。路径 `s1|r1`/`s1|r2` 本身正确（`DatabaseReplicated.cpp:247–250`）。**最小改法**：核 CREATE/ALTER rc=0、前后 digest 均为非空十进制且各自变化，再核库 `/metadata/t`。两端等本轮 `DDLWorker(rd)` 的 INFO `Finishing replica initialization`（`:300`）及各自 `/active`（`:314`），再限定本次该库检查 lost/初始化错误，重查两个 digest 未回退。日志从 `wc -l` 的实际行号切，不用非空行数。另加上面第 1 项的 false→ready 测试；正常重启不能替代。
- **pm9 的 after-op 无命中证据，清理断言可漏报**。`T:518–521` 正常无故障 UPDATE 也得到空输出、值 3、memo 数 3，`q1` 超时也可能空输出；`:522–526` 比的是目录总数 ≤ 旧总数，旧 patch 清掉一个、本次泄漏一个仍通过，且只查盘元数据目录，非实际 S3 对象。`:524` 任意 KEEPER_EXCEPTION 都可误判。**最小改法**：每个客户端单独取 rc；按本次日志与 `tryMulti`、表路径核 `ZooKeeperWithFaultInjection.cpp:95–107,113–125` 的 before/after 注入，前者非零、后者零；确认 baseline 与新 memo 值对应具体 patch。固定清理窗口或比较前后目录名集合差，核原分区和 patch 分区的 block 锁均释放（可复用 `T:344`）。另补“提交后记录已迁出 parts 再查 memo”和“memo 消失且桶已换实例”两例；当前没有测到上轮第 7 条原交错及 UNKNOWN 保留分支。

## 放行：其余上轮问题及重点核查

1. **上轮 1 的并发跳版已修**。`M:1040–1059` 先取稳定结构对再刷新；`:293–296,317–324` 除 ZNONODE 外不忽略错误，解析失败不会用缺项列表替换状态；`:1065–1072` 独立严格检查读到了不同 H 就重试。`:1085–1095,1172–1196` 仍持锁复制完成位、截在未完成版本。上轮“列完变更再出现 v1/v2”和“相等分支拿到更高版本”两个场景不再成立。异常 L>H 见建议。
2. **上轮 2 已修**。`M:1126–1137` 不再把上一会话 partial_shutdown_event 当启动取消，`R:293` 仍在成功后 reset，旧操作的中止信号没有被提前清。完整停机标志仍检查。
3. **上轮 3 的同 Keeper 后台事务写法本身通过**。`M:1304–1324,1337–1359` 先核许可再建非 initial 的 query context；`DatabaseReplicated.cpp:2760–2768 → DatabaseAtomic.cpp:450–461` 在库提交点处理 digest，本地结构成功后才另发副本版本，符合 SMT 护栏，不应直接复刻 RMT 把表副本版本提前放入库事务。未就绪返回 false 不会在 `M:1293` 内部空转。外围缺口见必须改 1–3。
4. **上轮 4 已修**。`M:1237–1242,1289–1292,1359,1364–1381` 与 `SharedMergeTreeMutations.h:175–185` 的父 czxid 必填，补发同样 CheckStat，恢复额外核子节点 version/czxid，`S:633–638,662–663` 绑定后不再反复写同值。
5. **上轮 6 的明确未提交清理已修**。`P:190–210` 在首读、选桶、建请求、大小检查之前装好守卫，逐件捕获并清空向量。`:385` 仅在即将调用 multi 时置 false；`:419` 明确拒绝后恢复 true，故目录竞争后 `:448` 的 exists 抛错、重建超限、重读失败、桶重选失败均清理。`:469` 已清空，递归重算返回后即使守卫仍为 true 也只遍历空向量，不会删除新 sink 的对象。`published` 中旧指针此后不再解引用。
6. **上轮 7 的误删已修**。`P:296–298,385–416` 桶 CheckStat、memo Create 与整批分片、解锁原子提交；ZOK 或 fence 后 memo 存在均走 `finish_committed`，从不重新发；仅 memo 不在、桶仍同 czxid/version 且 open 才恢复 true 删除。桶关闭/重建/不在、判定读失败均 UNKNOWN 且守卫保持 false。`I:1074–1104` 清理先关桶再删子节点，因此不再拿当前 `parts` 缺失证明失败。ZBADARGUMENTS 是单列的已拒绝例外（`ZooKeeperImpl.cpp:1734` 请求超限），第十九节“非用户错误都先 fence”不是逐字准确。
7. **重发、锁、普通 INSERT**。`P:242–256,294–298,336–346,424–456` 每次重建重算下标，目录重试有总界，结构冲突先分类再扣预算；桶检查失败时旧 multi 确定没做，沿用同一 memo id、对象和锁重选当前桶。若当前时段本身仍 closed，`:231–236` 直接 ABORTED 并清理，**不会等待下一分钟**。成功时先把原、patch 两类块锁标已释放；普通拒绝由 `P:66–70,126`、`L:41–64` 析构释放，分区重算前释放旧原分区块锁，旧 patch 锁到外层退出才释放。`L:120–145` 等待集合来自原分区，不等待自己的旧 patch 分区锁。`I:119–154,552–557,580–591,706,755–756,831–837,907–919` 抽出的 memo 与原判定顺序、重发、错误码和桶清理一致；optional 有值 false 和 nullopt 被正确区分。普通 INSERT 唯一可见差异是“当前桶已关”的错误文本少了路径；普通写仍走自己的 retries_ctl，补丁不照搬其重写整块流程。

## 建议（不单独阻塞）

- **rc9**：`T:481–490` 的过期、指定表替换日志、节点版本、列类型、只读状态和读回值组合能覆盖原闭环，`zcount` 拼接后 SQL 合法。建议核 STOP/CONT 和 ALTER、INSERT 的 rc，暂停前核进程身份，异常清理须恢复同一进程；CONT 前从 s2 确认公共版本为 1，恢复后核原 PID 和新的 active czxid。`T:482,488` 用行数切日志，避免 `grep -c .` 漏空行。若正常后台 updater 抢先处理而未走替换，标“未命中”，不要当作产品回归或放行。
- **异常锁清理（推断，既有）**：`P:398–411` 无法判定时保留盘对象正确，但锁仍交给 `EphemeralLockInZooKeeper.cpp:126–159,220–261` 按路径删除。若原 multi 已成功，随后旧分区清空并重建、顺序号复用，迟到的析构有误删新锁的可能；仅连接失效不等于必现。可复用普通写 `I:633–642,953 → S:964–1003` 的实例化释放，勿仅 `assumeUnlocked()` 后丢掉仍可能持有的锁。`P:432–436` 桶冲突不扣预算；正常清理有 `I:1063–1073` 的保留期，不认定会自然忙转。建议只对实际 ZBADVERSION/ZNONODE 重选，连续实例变化时有界退出。
- **意外抛异常（推断）**：`P:384–386` 注释说 no-throw，但 `ZooKeeperWithFaultInjection.cpp:408–417` 只捕获 Coordination::Exception；其他异常会保留对象并原样抛出，未按 memo 消歧。若要覆盖此类异常，捕获发送调用本身并走同一消歧分支，不要把 `finish_committed` 的异常混进去。未知时也可显式把所有最终名 part 标非临时，避免依赖 `IMergeTreeDataPart.cpp:1120–1139` 的非 tmp 名保护和错误日志。
- **异常版本状态**：`M:1061–1075` 仍把 L>H 当相等，`S:645–661` 缺节点仍可返回成功。正常写入链未见构造这种状态的路径；异常修复/手工改节点时应保持只读而非记错 published。`M:1065` 仍重新读取一对，建议最终直接用已稳定取得的结构做严格校验。`S:641–653 → M:1032` 仍在拿应用锁前取内存快照，`M:1105` 复用旧指针；旧 ALTER 等待者跨重连先改版属推断，可用锁内复取或验证当前快照消除。

## 编译检查边界

静态核了 `SharedMergeTreeSink.h:21–35` 的类型来源和 `S` 头 `:219` 的 public CheckStat，`M:1317–1323` 使用的完整类型及构造签名（`DDLTask.h:199,224–231`、`Context.h:1489,2016`），`DatabaseAtomic.h:3,14,73–74`、`DatabaseReplicated.h:6,141–142` 的宏与声明，以及所有 `applyStructure[Version]`、`publishReplicaMetadataVersion` 调用点。**没有发现可确定的新增 C++ 编译错误；不是编译通过结论。** `U:184` 忽略 bool 是逻辑问题，当前 `SharedMergeTreeMutations.h:78` 没有 `[[nodiscard]]`。建议补上并显式处理两个非重启调用点。最终仍须以该 HEAD 的真实构建和测试结果为准。
