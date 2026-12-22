# F9 第 5 轮复审（2026-12-22，北京时间）

**不放行：本轮新增的三条原地重试可以放行，但上轮 `finished` 丢失仍有一条正常可达路径；`re` 的两个库分片也没有落到两个独立的表路径。** 辅助 Keeper 按已知不支持的组合记录，本轮不再单独阻塞。`rd`、`pm9` 上轮点名的问题已修。

核对 `f9-r2`，`8f586b7f5..6ca726778` 只改 `src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp`（下称 A），+7/−15。对照修复计划第二十节末尾、`test/fix-full/fixfull_test.sh`（T）。`git diff --check 8f586b7f5 HEAD`、`bash -n` 通过。未编译、未运行集成测试。以下代码路径已静态核实，交错和时限后果为推断，非实测。

## 必须改 1：非初始分片遇表版本落后，仍会丢 DDL 完成标记

**范围**：`A:440,501–505,578–582,613–620`，`src/Interpreters/DDLWorker.cpp`（W）`:575,601–627,730–737,801–813,919–966`，`DDLTask.cpp:713–750`。这不是本轮新引入的问题，也不是 `database_ops` 在一次函数调用里失效。它只活到本次 `alter()` 返回或抛出；表落后时重新进入的是另一次 `alter()`。

**触发序列（推断，要求真正独立的两个 shard，各一副本）**：

1. A 分片连续发两个纯 ADD，第一条用 `alter_sync=0`，第二条添加另一列。让 B 的本地结构应用慢于其 DDL 线程，例如让 B 在 v1 数据阶段未完时已经提交公共 v2，随后再发独立的 v3。关键前提仅是 B 的前一条表级 multi 和 finished 已提交，但本地 `.sql` 还没追上；`A:604–611,649–657` 明确允许异步返回。发起端 A 已追上，能提交后一条；B 不是发起端，且还没有本 shard 的 executed。
2. `W:736–737` 在 **processTask 外层** 加 Remove(active)、Create(finished)；`:951` 内循环加 shard executed。`DDLTask.cpp:744–748` 把这些交给查询事务并清空 task.ops。B 以本地旧版 Set metadata，`A:482,593,613–619` 第一项 ZBADVERSION，整个 multi 未提交，抛 `CANNOT_ASSIGN_ALTER`；本地 `database_ops` 随栈销毁。表版本冲突抛错本身确实和 `StorageReplicatedMergeTree.cpp:7185–7193` 一样，不能简单改为拿旧快照 `continue`。
3. `W:603–627` 对非 initial 返回 false，`:904–966` 在**同一个 task** 内再次执行；`ZooKeeperLock.cpp:102–115` 已持锁的对象仍能进下一轮。间隔内 B 的 updater 追上前一版，第二条独立 ADD 能重新解析、提交。新上下文重建 log_ptr 和 shard executed，却没人重建第 2 步已清空的 Remove(active)、Create(finished)。`W:642,793–813` 见空 ops，当成状态已写且标 active 已删。结果是 B 已改表且推进 log_ptr，任务没有 B 的 finished，active 可能一直留到会话过期。`DatabaseReplicatedWorker.cpp:668–674` 不会按旧 log_ptr 补做。`ReplicatedDatabaseQueryStatusSource.cpp:105–113` 默认等 finished，`Core/Settings.cpp:2833–2840,6509` 默认超时，负超时可无限等。

**最小改法**：保留表落后必须释放 ALTER 锁、重新解释的语义。优先在共用 DDLWorker 修复 Replicated task 内层重试时一次性状态操作被消费的问题，使明确未提交后重新建完整任务，或在每次实际执行前完整提供一次状态操作；改官方文件要先获批。若只允许改 SMT，可以将非 initial 库任务的这类冲突交回 **整个 processTask** 重载，而不是 `tryExecuteQueryOnSingleReplica` 原 task 内循环（`W:778–785,1336–1364`）；保留 initial/非库路径的原错误。不要自己拼 finished 路径，也不要持旧 `future_metadata` 自旋。回归应在真正的第二 shard 让连续两次不同 ADD 中第二次首次命中 metadata ZBADVERSION、随后追平，检查该任务两端 finished、active 清空和各自 log_ptr。当前 `re` 只试图撞 mutations 版本，不能覆盖这条。

## 必须改 2：`re` 的两个 DDL shard 实际共享一棵 SMT 树，测试结果会错

- **已核实**：`T:9–11,523–531` 复制的 `test/step2-engine/server1.xml:13` 和 `server2.xml:13` 均显式设 `<shard>default</shard>`。无参数表按 `registerStorageMergeTree.cpp:339–360`、`Core/ServerSettings.cpp:1177,1186` 用 `/clickhouse/tables/{uuid}/{shard}` 和 `{replica}`；`TableZnodeInfo.cpp:192–206` 虽然填了库的隐式 shard/replica，`Common/Macros.cpp:90–98,136–145` **先匹配显式宏**。同一复制 CREATE 的 UUID 一样，所以两台 `system.replicas.zookeeper_path` 都是 `/clickhouse/tables/<同一 UUID>/default`。而 `DDLTask.cpp:696–699` 对应的 DDL 执行标志分别在 `shards/s1` 与 `shards/s2`。
- **后果（推断）**：s1 已把该表升版，s2 仍被要求在同一表路径再执行同一个 ADD。未追上时报表版落后，追上后报重复列（`InterpreterAlterQuery.cpp:421–439`、`AlterCommands.cpp:2111–2119`）；同时 `T:530` 的写入会扰动两端而非仅 s2。此时失败不能归因于新重试逻辑。不要为这个测试改 SMT 在同一路径重复执行 ADD 的语义。
- **最小改法**：给 re 单独的两份测试配置，分别把显式 shard 设为 s1/s2，用独立实例目录，或为该表使用经允许的独立路径宏。不能直接全局改 fixfull 的 shard，前面 `T:18–24` 和后面的 pm9 需要相同路径。建表后先断言两端 UUID 相同、表路径非空且不同、各只有一个已注册表副本；不满足就停止这段，不要继续往不明路径写 `mutations`。

## 三条重试和请求生命周期：放行，附一个配置例外

| 核查点 | 结论与证据 |
|---|---|
| `database_ops` 生命周期 | `A:440,481,578–586` 循环外持有请求，每轮新建 ops，insert 复制 `shared_ptr`（`IKeeper.h:142–143`），不是移走；`DDLTask.h:264–273` 首次 move 后状态已执行，下一轮不再 move。库 CREATE 定义每轮重新生成，mutation 下标在追加前记录。`ZooKeeper.cpp:957–961` 把会话 Check 加到副本向量；`ZooKeeperImpl.cpp:2236–2255`、`ZooKeeperCommon.cpp:1123–1129,1195–1214`、`.h:341–344,476–479,572–575` 深拷贝 Create/Remove/Set/Check，路径前缀、xid 不会反复加到原操作。任务路径若已被删、会话失效或 `/try` 被取消，后续 multi 会拒绝，不能把对象还活着理解为服务端条件一直有效。 |
| ZBADVERSION | `A:482–483,553–554,570,613–620` 返回明确拒绝的原子 multi，非首项版本冲突可以重发；本次库操作仍齐全。首项表版本冲突不重放，见必须改 1。`ZooKeeper.cpp:988–998` 末尾会话检查失败另转 ZSESSIONMOVED。 |
| 带 mutation 的未知结果 | `A:156–170,226–280,562–572,627–636`：fence 后找到本次唯一 operation_id 即成功。若父数据版本未动，带 Set 的 multi 未提交；若已动，须完整扫描未命中、再查仍有序号 ≤ 旧最大值+1，按只删连续前缀的 `SharedMergeTreeMutations.cpp:884–902,1005–1021`，本次新条目不可能已随前缀消失。读不全且无其他证明、可能已截断等均抛 UNKNOWN，不重发。每轮换 operation_id 在上次确定未提交后是安全的。 |
| 纯结构未知结果 | `A:638–644` 同一表实例、版本单调、fence 成立时，仅版本仍为原值才 continue；若已成功，第一项 Set 必升版。下一版且内容相同走成功，否则 UNKNOWN。不等于能用内容唯一证明本库任务身份，独立写者同形并发是另一问题；正常同一库、每 shard 只执行一次的前提下未发现重复发布。 |

**配置例外（建议）**：`ZooKeeperImpl.cpp:2209–2236` 在构造 `ZooKeeperMultiRequest` **之前**，对命中 `path_acls` 的 Create 原对象直接 `acls.push_back`；`ZooKeeperArgs.cpp:298–309,340` 允许按路径或父路径配置。所以“原请求绝不会改”不准确。例如配置 `/clickhouse/stop_replicated_ddl_queries` 对子路径生效，`DDLTask.cpp:730–740` 的临时 Create 每次被拒重试都会多一份相同 ACL。当前测试未见该配置；不据此断言权限改变或数据丢失，不阻塞。需要覆盖时让客户端在克隆后加 ACL，或仅对此配置复制实际发送的 Create；无需默认每轮再深拷贝所有请求。

## 辅助 Keeper：本轮不再列必须改

`A:445,578–593`、`SharedMergeTreeMutations.cpp:1317–1324` 均使用表的 Keeper；这一点与 RMT `:6760–6779,7140–7154` 一致。SMT 固定 default（`StorageSharedMergeTree.cpp:218–233`）而库可在 aux，正常不存在对应任务节点时整批失败，不会跨两端部分提交。上轮的跨库误写依赖两套 Keeper 有相同路径，前台还要同编号任务及状态同时匹配；没有本轮证据表明这是默认部署可达的错误，接受记作已知限制，不要求单独比官方加守卫。总账应明确**不支持库和表跨 Keeper**；后台 digest 写只需要对应副本路径存在，不要求同编号 DDL 同时发生。若以后承诺支持独立 Keeper，同路径属于不同命名空间，届时不能依赖路径恰好不同。

## 测试其余结论与建议

- **`re` 即便修好分片，也不能证明实际重发过。** `T:524–534` 两条建库只看空输出，建表用 grep 代替 rc；60 次后台 Set 丢弃输出，`wait` 未纳入断言；6 次 ALTER 复用同一输出文件。即使全部 Set 在窗口外，旧实现也可能全绿。最小补强：校验前置 rc、逐次计成功 Set、核 s2 mutations 版本增长；每次保留输出，明确 `distributed_ddl_output_mode='throw'`、`database_replicated_enforce_synchronous_settings=0`，逐次核两台主机状态或对应任务的 finished 集合。用 s2 的 `system.zookeeper_log` 按会话、xid 和 `request_idx` 关联本表 mutations Check 的 ZBADVERSION 与同任务重发成功（`ZooKeeperLog.cpp:85–101`）；没有拒绝证据记“未命中”，不是覆盖通过。此段六条 ADD 只覆盖纯结构，不能替代两类丢回复测试。
- **`rd` 放行**：`T:505,519–521` 混合拒绝、DROP rc 与本地不存在、CREATE rc 与 r3 active 均已补。`T:494` 初始 CREATE 仍建议直接核 rc；`:516` 可限定本库日志。
- **`pm9` 放行**：`T:542–558` 按 ONCE 的 enabled 1→0、在 DISABLE 前采样，并核 rc、值、memo、目录名集合与锁，已不依赖空 logger。`Common/FailPoint.cpp:55–56,435–446,570–585` 与 `StorageSystemFailPoints.cpp:18–30,37–46` 支持该用法；隔离本组并避免并发消费同名点即可。

结论限静态复审。原来的 mutations 冲突在同一次调用内不再丢状态，这是本轮确定修对的部分；不能把它扩大成“所有 CANNOT_ASSIGN_ALTER 都不再走 DDLWorker”。
