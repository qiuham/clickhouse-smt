# 全项目修复计划第 2 版复审

**结论：阻塞 F1 异常路径、F3a 同名散列重建、F9 方案 2 的截断协议、F12 分区换代四项。F3b、F11 可实施。** F9 按候选方案审，不代表用户已批准。基于 `66c851b3b`，对照主稿第五节、detail、两份 F9 意见和源码；只读，没编译、没跑测试。以下并发序列为代码推演，不是实测。

## 1. F1：正常路径放行，主会话创建抛异常时仍会漏清池（方面 1、2，必须改）

主稿:47 写先放主锁再取池锁，和 detail:41-58、73-82 相反。以 detail 为准：取配置到获得池锁之间不能放主锁，否则可以把旧配置回填到已清空槽位。按主配置比较、保留槽位、成功建连接才 ++generation、锁外 finalize、沿用现有重启线程均可。官方 `ZooKeeper.cpp:381-400` 比较解析后的参数，不能直接和带 pool 后缀的实例比较。

**漏掉的是主会话失败，不是懒建槽位失败。** detail:42 先发布 B 配置，:49 调 `reloadZooKeeperIfChangedImpl`，:51 才清池。`Context.cpp:6602-6613` 先 finalize A 再 create B，`ZooKeeper.cpp:1508-1512,1546-1559` 创建时就要访问 Keeper。B 不可达、初始化抛出时 :51 和锁外关闭都不会执行。已有池仍连 A，空槽按 B 建；主指针还可能保留过期的 A（`Context.cpp:6246` 沿旧参数重连）。detail:140 的“全部池表只读”不能保证。还存在切回 A 时主比较没变而池已有 B 槽的问题。

建议把“接受新配置、换主会话、摘池”定义成一个可失败的操作。若要维持稿中失败时只读的语义，先比较，锁内摘池，确保异常退出也在解锁后 finalize；主替换失败不得留下按旧参数 startNewSession 的句柄。另一种是失败整笔不接受新配置，连配置指针一起恢复，并改测试预期。测试必须命中**主 create 抛出**而非只测 pool create。地址变更只按同一 Keeper 数据集、同一 session fence 路径验收；`initSession` 在 B 写节点不能给独立集群 A 的在途 multi 做栅栏。

## 2. F3a：复用方向正确，但版本号不能区分同名新散列（方面 1、2、3，必须改）

接受 `OutdatedPartsQuorumThread`、多 leader、独立异常处理和最新节点 ctime 的窗口语义。撤回第一轮要求唯一清理者的限制。问题在 detail:165-169,178-179 推出“带版本删就安全”。官方 `ReplicatedMergeTreeCleanupThread.cpp:497-528` 只按名字认缓存，删除 `:427,448` 只带 version，**存了 czxid 不等于删时检查了 czxid**。

具体序列：leader L1、L2 都选中过期 H(version=0)；L1 删 H；用户重新插同一块，Sink:803-804 以同一路径新建 H′(version=0)；L2 发出旧 Remove(H,0)，删掉 H′，紧接着客户端重试会再写一份。即使单 leader，`ReduceBlockingPartsTask.cpp:309-352` 分区清理后同名重插，下一轮缓存仍能按旧 ctime 误删。丢 leader 时清缓存不解决持续在任时的重建。

建议保留官方排序和选窗逻辑，SMT 的删除需以选中的 `(czxid,version)` 检查和删除同一 multi；实例冲突丢弃对应旧缓存、重新读取，不把批次其余项当已删。两种 Keeper 特性分支都要算；不要求另造选举或复制一整套 RMT 清理器。若决定完全不动官方函数、接受与 RMT 同样的竞态，需明确作为去重保证的例外由用户定，不能写成已证明安全。验收要在重建后立即重试同一 token，不能只查六副本无错误日志。

## 3. F3b：放行（方面 1、2）

详细稿:244-298 的关桶 CAS、子批次复核关闭实例、最后带条件删空桶、结果未知下轮重列，与 `SharedMergeTreeSink.cpp:596-616,642-658,809-812,887-894` 匹配。子节点删除前已封桶，和 F3a 可直接同名重建不同。过期后查不到 M 且桶已变只报 UNKNOWN，不得撤对象或自动按未提交重发。多清理者不破坏这个不变量。

建议纠正文案：桶 ctime 是首建时刻，正常在桶开始**之后**；最大桶 ctime 不随空闲时间推进。长时间停顿或时钟偏差可让刚创建的 M 落进很老的开放桶。:300-304 的 230 秒只是默认退避加一次会话超时的估计，不是操作耗时硬上限，不能作为安全证明。若要求每个 M 至少保留指定时长，要另按关桶 mtime 留足时间或检查子节点年龄；当前协议能保证不误判，不能保证每个 M 的最短寿命。测试关桶应分别断言 M 存在和已删除两条路径，成功发布的故障点用恰好一行而非至多一行。

## 4. F11：放行（方面 1、3）

`SharedMergeTreePartitionCommands.cpp:446-473` 直接读 Keeper，重新列举足够；分区不存在返回有值的空 vector，某项 ZNONODE 返回 nullopt。:926、1280、1416 三处在副作用前走现有外循环，释放当轮锁、计重试、上限 1000、耗尽 ABORTED，余下竞态靠 source CheckStat。不要刷新整表。建议对其他非 ZOK 显式抛，测试用 detail:401 特有日志证明命中；:481 的通用 retry 计数也会因原有 ZBADVERSION 增长，单靠它不能验收。:459 的 locked_by 说明仅适用于 patch 部分，常规 range 是先撤意图再移来源（ReduceBlockingPartsTask.cpp:422-479）。

## 5. F12：成立，但不能只先扫再删，也不能直接递归删补丁（方面 1、3，必须改）

主稿:53 只有目标。`SharedMergeTreePartitionCommands.cpp:1131-1155` 当前只核原分区实例、空目录和无块号锁；自动清理 `ReduceBlockingPartsTask.cpp:102-146` 已有 parts 根版本，但没有检查已有 patch。若先扫 patch 为空，随后原分区插入、UPDATE 发布 patch、DROP PART 删除最后一个原分片，最后再检查原分区为空，仍可删掉原块号目录；下一代重用块号。反向风险是清理者按旧分区名滞后执行，误清新一代的补丁。

建议两入口共用判据：先取 `parts` 根版本、原分区及块号实例，再列关联 patch 目录；有记录或意图就不重置块号（手工明确报错或清理后重读，自动跳过）。删除 multi 必须核同一根版本、原分区实例和版本、块号实例及空目录；`SharedMergeTreeSinkPatch.cpp:201-231` 每次发布都会 Set 根和原分区。优先让现有 `cleanupUnusedPatches`（OutdatedPartsQuorumThread.cpp:236-318）按锁和引用移入 outdated，不能跳过 quorum 直接删对象。若要求 FORGET 主动清，补上原实例条件、意图处理及清后重读；明确 `remove_unused_patch_parts=0` 的行为。测试 DROP PART 清空、仍有 patch/意图、并发发布、手工与自动重建后首块不受旧补丁影响。

## 6. F9 方案 2：方向对，现稿尚不能安全实施（方面 1、2、3，必须改）

**吸收情况**：:55-60 已写节点值、反转扫描顺序、新分区表级转换和 patch 真实版本；但没写全历史证明、双向排斥、离线副本重新激活和各路径具体边界。上次我说现有 truncate 基础足够不准确；agy 对扫描顺序的反例成立，且仅换顺序仍不够。

### 6.1 快路径及重新激活

:56 的 `==` 和“≤ 重发”要统一为首次读和重读同一判断：同次 get 取值与 stat，`val <= part_v` 可带节点 version+czxid 快交（更小只会降低截断下界，内存升版在写回前，Mutations.cpp:1089-1109）；`val > part_v` **第一次读就进慢路径**，不等 ZBADVERSION。重试保留 memo 结果未知判定，只有明确拒绝才换证明。

`truncate` 先读活动副本、再读 parts、再 outdated，同时保留 `parts_changing`。还需在删历史的 multi 核 `replicas_version`（官方 `ReplicatedMergeTreeCleanupThread.cpp:565-566,601`，本项目 `SharedMergeTreeReplicaSet.cpp:272-273`、`SharedMergeTreeRestartingThread.cpp:301-305`）。否则扫描未包含旧副本 R，扫完 parts 后 R 激活并提交旧 P，删除仍可成功。更早的情况是 R 离线超过 cutoff，历史**已经删完**才首次启动：`StorageSharedMergeTree.cpp:624-630` 读回旧版，`Mutations.cpp:991-992` 首次跳过 apply，`RestartingThread.cpp:196-199,242-250` 可先开放写。此时 val==part_v 也不能证明历史还在。需在激活后开放旧版写之前验证历史下界，落后于下界须先追上或拒绝旧版发布；不能只加 replicas Check。

### 6.2 慢路径：存在性不证明完整性，CheckStat 也不是锁

① 纯 ADD 可无 mutation（AlterMutations.cpp:538-559），不能按结构版本缺号判断截断。若只列现存记录，已经被删的 RENAME 和从未产生 mutation 的版本无法区分。agy:56-61 的单调截断上界或等价证据须明确落地，与删历史同一 multi 更新；若用 `/mutations` data，:311、557 和 Mutations.cpp:825、976 都会写空串，须保留上界并防并发倒退。不能默认已有历史一律完整。

② 即使采用 agy 上界和所有条目 CheckStat，仍有反例：R 已 v1，旧 P(v0) 在途；截断 T 读到所有副本≥1，扫完 parts/outdated 未见 P，v1 已完成且可截断；P 先核到上界≤0，带 v1 条目 CheckStat 提交成功；T 后删 v1，条目版本没被 P 改过，T 的 Check+Remove（Mutations.cpp:970-978）仍成功。**先发布后截断**这一半没有互斥。`attachSharedPart` :777-797 的同类检查也只有单向保护，目标表 metadata 没变挡不住它。

【推断】最小方向：T 在扫描前取已有 `/mutations` 版本，删除时用该版本 CAS；允许低于已发布副本版本的旧分片入表的慢路径（含旧 ATTACH）在发布 multi 同步推进此版本并保留数据，若 T 先赢则发布侧重读完整性证明。不要对所有普通 INSERT 都 bump；也不要在 T 扫描之后才取版本。另一选择是缺可靠证明时拒绝旧发布，但要明确并发 INSERT 的兼容性。测两种提交先后、`finished_mutations_to_keep=1` 且有足够后继完成记录；0 是不清理，不能用来验证竞态。

### 6.3 两个窗口和发布路径

- 窗口 1 方向放行，限定为读时元数据转换。`Mutations.cpp:79-113,119-127,174-198,500-548` 需要一起改：不能在分区缺失时先返回；计数、列变更、快照筛选都要包含全表 ALTER，保留现有 killed ALTER 的结构转换（:192），不能照搬 agy “仅未 KILL”。与普通 mutation 按原操作顺序组合，不能拿结构号和分区块号直接比较；后台真实数据 mutation 仍用分区实例和块号（:462-487）。官方依据 `ReplicatedMergeTreeQueue.cpp:2350-2376` 是按 part metadata 选转换，不是全表执行所有数据变更。
- 窗口 2 仍需指定取值点：实际版本来自 `MergeTreeData.cpp:12547,12597-12600` 传给 interpreter 的基表 snapshot，`:12619-12633` 的 patch metadata 是合成结构，不能取其版本冒充基表版本，也不能前后各读一次内存。首轮和 retry（LightweightUpdate.cpp:219-228,271-296）都传同一快照版本。保留 `alter_partition_version`、原实例、锁、批量原子发布；若允许落后 patch，整批同样过快慢路径，不能仅改 SinkPatch:219 标签。若保留公共结构检查，明确不匹配时拒绝，不能拿 Keeper 最新版本给旧快照背书。
- ATTACH/REPLACE/MOVE 保留目标表 Check 可接受，但旧 detached 发布仍见 6.2；跨表 hardlink 只改目标标签（PartitionCommands.cpp:1325-1336,1437-1445）并不执行 RENAME。新增允许旧 P 在 RENAME 完成后才发布的场景，源和目标都已是新列名，旧物理列仍可能被盖上新版本。需验证或阻止依赖尚未物化的源列转换的克隆，不能将“目标表一致”说成“源数据已转换”。合并/变更走原 source CAS、源版本下界和 outdated 同批发布（MergeMutateTask.cpp:205-223,351-405），不机械加 INSERT 护栏；补测旧版 patch 合并及旧 P 后续 mutation。

## 其余修改与验收

F2、F5、F10 的第五节更正可实施。F5 目标的确是 `is_readonly_metric_set`，不是已用 exchange 的 `session_lost`；将 `std::exchange` 换为原子成员 `.exchange`，消除字段竞争不等于两个状态同时原子切换。F9 保留 step8 三段异步提交、第 14/25 节并发插入、第 21 条屏障；增加离线重激活、慢发布与截断双向交错、空表新分区/FORGET 后 RENAME 和 DROP+同名 ADD、KILL、patch 首轮和重算、旧 detached 与跨表复制的值校验。不要只断言无异常。
