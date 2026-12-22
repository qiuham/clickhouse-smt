# F9 第 4 轮复审（2026-12-22，北京时间）

**不放行。** 同 Keeper、单分片、无冲突的 Replicated 库 ALTER 合并事务正确，`applyStructure` 重试和补丁旧锁释放可以放行。阻塞项是另一个分片重试后可能漏写 DDL 完成状态、跨 Keeper 混写，以及两处会给出错误验收结果的测试。没有把“可能先报列不存在”、异常状态防御或纯风格差异当作阻塞项。

范围：`f9-r2`，`889d49023..8f586b7f5`，5 文件 +42/−7；对照修复计划第二十节。`git diff --check`、`bash -n`（fixfull、run_parallel）通过；逐组查到 25 个组名均唯一映射到源脚本，在内存模拟端口替换后 `bash -n` 通过。未编译或启动服务，未跑集成测试。下文“已核实”指源码/脚本控制流；并发、超时、跨集群场景为静态推演，未实测。

简称：A/M/U/R/P 分别为 `src/Storages/SharedMergeTree/SharedMergeTree{AlterMutations,Mutations,PartsUpdater,RestartingThread,SinkPatch}.cpp`；S=`src/Storages/StorageSharedMergeTree.cpp`；W=`src/Interpreters/DDLWorker.cpp`；D=`src/Databases/DatabaseReplicatedWorker.cpp`；T=`test/fix-full/fixfull_test.sh`。其余按仓内文件名定位。

## 必须改：代码

### 1. 另一分片重试成功后可能永远没有 `finished/<host>`（官方共用路径，非 SMT 独有）

**已核实的控制流**：`W:730–737,754–759,919–962` 在 `processTask` 外层只加一次 Remove(active)、Create(finished)，单分片执行循环每次只追加 Create(shards/…/executed)。`DDLTask.cpp:713–750` 每次建新事务都会把 `task.ops` 加进去并清空原向量；非 initial 每次另加本机 log_ptr。`DDLTask.h:264–273` 的 `moveOpsTo` 再把事务操作移给 SMT，并在发送前就标 COMMITTED。第一次被 Keeper 明确拒绝时，服务端没有执行这些操作，内存里的 `task.ops` 也已经空了。

**触发序列（推断）**：

1. 同一 Replicated 库两个 shard，各一台，A 分片发起纯 ADD 已提交，B 分片尚无自己的 `executed`，所以 B 必须真正执行，不是同分片 follower 直接跳过。`DDLTask.cpp:696–699` 用库 shard 作键；`StorageSharedMergeTree.h:85`、`W:818–847` 决定这类 ALTER 走单副本执行。
2. B 读完 `A:448` 的 mutations 版本后，清理线程 `M:1018–1021` 截断旧条目并 Set mutations。B 的 `A:552,578,596` 整批 ZBADVERSION，`:623` 抛 CANNOT_ASSIGN_ALTER。`W:601–627` 对非 initial 返回 false，同一 task 在 `W:904–956` 内重试；`ZooKeeperLock.cpp:102–115` 已持有者再次 tryLock 可以返回 true。
3. 第二次更新成功，但只重建了 log_ptr 和 shard executed，**没重建 active 删除和 finished 创建**。`W:642,793–814` 见空 ops，跳过补写并 `active_node->setAlreadyRemoved()`，实际 active 可留到会话结束。`D:668–674` 后续还会按已推进的 log_ptr 跳过。默认 `ReplicatedDatabaseQueryStatusSource.cpp:105–113` 等 finished，`DatabaseReplicated.cpp:1532–1554` 默认同组包含 B；结果是表已变、DDL 却超时，负 `distributed_ddl_task_timeout` 可无限等待（`Settings.cpp:2833–2840`）。`T:493` 两端都是 s1 分片，测不到。

**最小改法**：不要在 SMT 中自造 finished 节点或重放已消费的 txn。优先让 Replicated task 的这类失败退出本次单副本内循环，交 `W:778–785,1336–1364` 重新加载完整任务；或者由 DDLWorker 在每次明确未提交的重试前恢复同一套状态操作，不能重复追加。该共用修复涉及官方文件，需另批；若限定只动 SMT，已确定未提交的非 initial 冲突可采用能让当前 `processTask` 退出、由外层重载任务的异常路径，须验证不会被当作成功，勿改 initial 的可重试错误。先加双 shard 确定性冲突测试，核每端 finished=0 状态、active 消失、log_ptr 前进、结构只升一次。RMT `StorageReplicatedMergeTree.cpp:7195–7200` 也交给这个 worker，但相同的上游行为并不能证明完成标记存在。

### 2. 不同 Keeper 的库事务被送到表的 default Keeper（不同意仅写已知限制）

**已核实**：`DatabaseReplicated.cpp:3124–3126,3140–3146` 将 `aux:/rd` 拆为名字 aux 和路径 `/rd`，`D:60–69,496–506` 任务在 aux 创建。无参数 SMT 可过 `DatabaseReplicated.cpp:1267–1277`；`TableZnodeInfo.cpp:192–206,228–229` 取表自己的路径和宏，`S:218–233,310–326` 仅允许 default。`A:443,575–596` 将库操作直接移至表连接执行；后台 `M:1318–1324` 也用表连接建库 digest 事务。不是同集群不同会话的问题。

**触发序列（推断）**：aux 上建 Replicated 库，表用缺省 SMT 路径，发 ADD。正常 default 上没有对应 `/rd/log/query-…/try`，multi 返回 ZNONODE，整个 ALTER 失败。更严重的是，default 也有同路径的独立 Replicated 库，两边同名 shard/replica、相同编号的初始 DDL 同时进入执行，default 亦有该任务的 try、active、shard 目录和同名表定义；`DDLTask.cpp:725–744` 与 `W:736–737,865–867` 生成的 Remove/Set 不验证目标库实例或会话。若 aux 一方先发，可能在 default 上删除别人的 try/active、写入 committed、finished 和错误的公共 CREATE，aux 本身却未提交。后台独立写错 digest 更不要求任务编号相撞：只要同名库副本路径存在且表有待应用结构，`DatabaseReplicated.cpp:2760–2767` 是无版本 Set。**没有断言普通不同路径时会部分提交**，Keeper 在一端仍是原子操作。

**最小改法**：在 SMT 路径共用一个“库与表是否同 Keeper”的检查，用 `DatabaseReplicated.h:127` 的名字核对 SMT 所要求的 default，最迟在 `A:578` 移出操作及 `M:1322` 创建后台事务前拒绝不匹配；最好在建表时即明确报不支持。不能用连接指针相等代替，同一 Keeper 的池化会话合法。RMT 允许为表选辅助 Keeper（`StorageReplicatedMergeTree.cpp:349`），SMT 不允许；照抄其选会话方式没有提供跨集群原子性。若部署层已强制排除此组合，应给出有效的入口约束，当前代码和文档未见。

## 必须改：验收结果会错

### 3. pm9 两条命中断言必然误报

`T:528–542` 查 `SharedMergeTreeSinkPatch … ZooKeeperWithFaultInjection call FAILED`。`P:228` 调 `createInstance(0, 0, …, log)`；`ZooKeeperWithFaultInjection.h:64,91–113` 概率为 0 时走仅传 keeper 的构造，**logger 是空的**。`:122–134` 强制故障只建 policy，不补 logger；`.cpp:95–107,113–125` 都在 `if (logger)` 内写 TRACE。即使 `T:224` 已开 TRACE、故障确实发生，`:537,542` 也只能得到 0|0。此处修正上轮建议：不能靠这两句日志证明命中。

**最小改法**：只改测试，利用 `Common/FailPoint.cpp:55–56,435–446,570–585` 和 `StorageSystemFailPoints.cpp:18–30,37–46` 的 ONCE 自动关闭；ENABLE 后读 `system.fail_points.enabled=1`，目标 UPDATE 结束后、DISABLE 前读 0，期间本实例不要并发其它消费同点的写入。保留值、memo、目录集合及锁断言；另取客户端 rc，after 应为 0，before 应非零且为指定 Keeper 错误。不要为日志开启随机注入。

### 4. rd 新副本断言能把旧 r2 当成 r3

`T:518–520` 未检查 DROP 和 CREATE 的退出码。若 DROP 因锁或超时未执行，CREATE 因库已存在失败，原 r2 正好有 z 和值 4，最后一项仍 PASS，实际从没用公共定义建新副本。

**最小改法**：检查两个客户端 rc，DROP 后确认 s2 本地 rd 已不存在，CREATE 后确认本机是 `s1|r3` 且 `rd_active r3` 成功，再检查列和值。`:494` 初始 CREATE 同样未核 rc。其余 `:499–516` 的数字、变化、公共定义、重启后 digest、active 和 INFO 级初始化检查比上轮有效，`D:300,314` 的顺序与断言相符；`:515` 建议也限定 `DDLWorker(rd)`。

## 逐出口核对与放行项

| 路径 | 核对结论 |
|---|---|
| 成功 | `A:479–481,548–582,596–614` 表结构、可选 mutation、库任务和公共 CREATE 一批，新增操作追加在 mutation 下标之后。`W:593–599,801–814` 不二次提交。`M:1317–1324,1353–1361` 用非 initial 事务提交库副本 digest，本地落盘后再发 SMT 副本版本，保留 SMT 区别。`alter_sync` 后续等待失败不等于已提交的 multi 回滚。 |
| ZBADVERSION | `A:616–625` 表版本冲突直接抛，mutations 冲突无事务可原地重试，有事务必须退出；不能再用已 move 的事务。**初始任务不自动重试**：`D:505–513,562–576` 设置 initial，`W:601–604,771–774` 直接重抛，try/active 由 holder 清理，`D:747–751` 无 committed 的条目跳过。发起者需重新提交。第二十节“由 DDLWorker 重试”仅适用于非初始路径，且有第 1 项限制。 |
| 未知后证实提交 | 有 mutation 时 `A:226–259,631–638` 找唯一 operation_id 即证明整批提交。纯结构 `A:643–646` 只证实版本与内容；同一库正常串行 DDL 下可接受，但它不是本任务的独立收据，见建议。 |
| 未知后证实未提交或仍不明 | `A:260–280,639–652` 确定没提交时有 txn 抛 CANNOT_ASSIGN_ALTER，initial/非 initial 同上；仍无法断定抛 UNKNOWN，不在 SMT 内盲重发。`DDLTask.h:264–273` 的 COMMITTED 只是操作已转交，不能据此推断服务端已做。 |
| 设置/注释混合 | 若真的先走 `A:545`，`DatabaseAtomic.cpp:456–458` 提交后再 `A:578` 会被 `DDLTask.h:266–267` 拒为 LOGICAL_ERROR；RMT `:7051–7080,7140–7145` 同样。但普通 Replicated 库 SQL 在内部执行 `InterpreterAlterQuery.cpp:325–340,669–672` 已拒绝结构与非复制命令混合；`AlterCommands.cpp:2529–2537` 和 `A:401–425` 使纯设置、纯注释、只有设置加注释的组合都提前返回。带类型的 MODIFY COLUMN COMMENT 修改列而非 `metadata.comment`（`AlterCommands.cpp:871–873,1596–1610`）。未证实普通 SQL 会二次提交，不要求加 `isExecuted()` 跳过事务。 |
| 结构重试 | `U:172–219` 两次调用任何一次失败均保留 false；分片未扫完按 initial，已扫完但结构失败按 max，外层异常按原退避。默认 50/5000 ms（`MergeTreeSettings.cpp:1587–1592`），不再掉回 3600 秒。`M:1291–1297` 暂不可用立即返回，100 次不稳定返回 false；`M:1136–1138`、`R:104–126,263–267` 激活前失败退避；`M:829–836` 按本地版本等，每轮睡 200 ms。`M:1275–1279` 数据阶段没完时允许停在当前版是必要的。默认配置未见丢重试或忙转；用户显式设退避为零另当别论。 |
| 补丁旧锁 | `P:462–475` 仅在前次确定未提交且允许重算时清对象、释放原分区和旧 patch 块号锁，再进入新一轮；未在已提交或未知路径上多删。放行。 |

## 第二十节其余“不改的”及建议

- **接受列错误不改**：`SharedMergeTreeLightweightUpdate.cpp:290–297` 比较在执行新 pipeline 前，列已删时 `MutationsInterpreter.cpp:626–642` 可能先拒绝；没有错版发布，按本轮门槛不阻塞。不要再承诺所有并发升版一律返回 ABORTED。
- **接受桶重选不加新上限**：`P:231–236,432–436` 当前桶已关会退出，不会在同一 closed 桶内自旋；`SharedMergeTreeSink.cpp:1063–1100` 先过保留期才关桶。持续外部删建不属于正常清理。异常锁实例、非 Coordination 异常、L>H 仍作为边界记录，未取得正常生产路径的新证据，不阻塞。
- **纯结构结果未知的身份（推断）**：`A:643–646` 若另一个独立 DDL 队列的写者对同一表路径恰好提交完全相同的 H+1，当前任务的 multi 实际未执行也会被判成功，`W:597,801–809` 不补状态。正常单库同 shard 受 DDL 顺序和 shard 锁约束，没证据把它列作常规故障。建议有 txn 时用已有 `DDLTask.h:239` 任务路径核本机 `finished` 或本 shard `executed`，不可只查非 initial 早已存在的 `/committed`，也不必新增节点。
- **并行脚本**：`run_parallel.sh:7–24` 正常单次、绝对路径、默认 25 组的端口替换含 `960$1`、`961${…}` 和 19181，目录及 SMT_RUN 分离。`:26–35` 只是汇总，FAIL、NO-END、rc=124 仍可 ALLDONE 且进程返回 0，不能用其返回码宣布通过；建议逐组验证 `.rc` 和 `PASS=… FAIL=0` 后汇总返回非零。`:14–19,28` 重复组名、同机第二个 runner 会复用目录或从同一端口段起跑，建议校验组名唯一、JOBS 正整数、沿用串行版主机锁；`:17,20` 将 BIN 先绝对化，显式固定 CH 和每组 SMT_BLOBS，避免父环境污染。未实跑，不据此声称并行组已通过。

**范围建议**：先用同 Keeper、两 shard 各一副本的冲突回归核第 1 项，再决定是否申请官方共用层改动。单 shard `rd` 即使全绿也不能证明非 initial 执行者第一次失败后的任务状态。没有必要为本轮新建 SMT 专属 DDL 日志、线程或完成节点。
