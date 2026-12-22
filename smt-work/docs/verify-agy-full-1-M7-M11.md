# 核实 agy 全项目审查第 1 轮 M7–M11

- 核实时间：2026-12-19（北京时间）
- 仓库：`/home/ham/work-clickhouse-smt/ClickHouse-official`，分支 smt-official，HEAD 66c851b3b
- 方法：只读代码，没有编译，没有跑测试。下文行号都是 HEAD 66c851b3b 的行号。

## 结论一览

| 条目 | 判定 | 关键证据 文件:行号 | 建议严重度 |
|---|---|---|---|
| M7 | 部分成立 | 第 1 点：多一次重启，不是风暴；窗口是 `SharedMergeTreeRestartingThread.cpp:139`–`StorageSharedMergeTree.cpp:328`，不只是 326–328。第 2 点：`noteSessionLost()` 在业务线程写普通 bool，`SharedMergeTreeRestartingThread.cpp:66,368` 对 `:380`、`:130`，`StorageSharedMergeTree.h:524` | 第 2 点必须改（UB，改一行）；第 1 点建议 |
| M8 | 部分成立 | shared_ptr 并发写成立：`StorageSharedMergeTree.cpp:955` 不持锁，`:983` 持锁；偏离官方 `StorageReplicatedMergeTree.cpp:5987-5999`。“悬垂回调”不成立：`EventNotifier.h:32-37`、`StorageSharedMergeTree.h:575,578`、`SharedMergeTreeRestartingThread.cpp:48,98` | 必须改（照官方改，改法小） |
| M9 | 成立（概率很低） | `StorageSharedMergeTree.cpp:1236-1257` 放锁后，才在 `:1268`、`:1270`、`:1276` 判 NotUsed；P 的换入在 `SharedMergeTreePartsUpdater.cpp:1044-1047` | 必须改（违反“删前确认”，改法是调顺序） |
| M10 | 不成立 | `ZooKeeper.cpp:488-489`：`tryGetChildren` 遇到 ZOK、ZNONODE 以外的错误码直接抛异常 | 只登记（另有一个旁支问题，见正文） |
| M11 | 成立 | `SharedMergeTreeMutations.cpp:226-229` 放锁，`:277-281` 无锁读 `std::string`；`:652-658` 的 `noteFailure()` 持 `mutex` 写同一对象；调用方 `SharedMergeTreeMergeMutateTask.cpp:179` | 必须改（UB，可能崩溃） |

---

## M7：`setZooKeeper` 拆锁、`is_readonly_metric_set` 数据竞争

### 第 1 点：池会话换代时“误重启风暴”

判定：**部分成立**。确实会多重启一次。但它不是风暴，agy 指的窗口也不对，agy 的改法消不掉这一次重启。

代码事实：

- `StorageSharedMergeTree.cpp:323-328`：`setZooKeeper()` 先在 `current_zookeeper_mutex` 下换会话，放锁后，再在 `pooled_session_mutex` 下写 `pooled_zookeeper_generation`。
- `StorageSharedMergeTree.cpp:383-393`（`getZooKeeper()`）和 `:353-362`（`getZooKeeperAfterFence()`）：池里的代号和表里记的代号不同时，就调 `noteSessionLost()`。
- `SharedMergeTreeRestartingThread.cpp:61-68`：`noteSessionLost()` 置 `session_lost = true`，再 `task->schedule()`。
- `SharedMergeTreeRestartingThread.cpp:139`：`runImpl()` 第一步就 `session_lost.exchange(false)`；`:165` 才调 `setZooKeeper()`。

触发序列（池代号从 g 变成 g+1）：

1. 重启线程进 `runImpl()`，在 `:139` 清掉 `session_lost`。
2. 重启线程跑 `partialShutdown()`（`:151`），要花一些时间。
3. 这期间，一个 SELECT 或 INSERT 线程调 `getZooKeeper()`。表里记的代号还是 g，池里是 g+1，于是又调 `noteSessionLost()`，`session_lost` 又变成 true。
4. 重启线程在 `:165` 换会话、写代号 g+1，激活成功。
5. 下一轮 `run()` 在 `:139` 读到 `session_lost == true`，按“强制重启”再走一遍 `partialShutdown()` 和激活。
6. 第二遍时，表里的代号已经是 g+1，和池里一样。之后没有新的 `noteSessionLost()`，过程停下。

所以每次真实换代，最多多一次重启，不会一直重启。多个表共用一个池槽时，各表只比自己的代号，一张表重启不改池代号，也不会互相带动。

agy 说的 `:326` 到 `:328` 那几条指令，只是第 3 步窗口的最后一小段。窗口真正从 `SharedMergeTreeRestartingThread.cpp:139` 开始。把两把锁合成一把，消不掉这次多余的重启。

对照官方：RMT 的 `setZooKeeper()`（`StorageReplicatedMergeTree.cpp:341-352`）只换会话，没有池代号，也没有 `noteSessionLost()`。这一套是我们按 `shared_merge_tree_use_zookeeper_connection_pool` 自己加的，官方源码里没有可照的写法。

严重度：**建议**。后果是激活后多一次只读和后台任务停启，不丢数据，不死锁。

最小改法（推断，未验证）：在 `runImpl()` 的 `storage.setZooKeeper()`（`:165`）之后清一次 `session_lost`。这样，换会话之前记下的“丢会话”就不会再触发一轮重启。如果清掉的是一个更新的真实换代，下一次 `getZooKeeper()` 还会看到代号不同，再次触发，能自己恢复。合并锁可以顺手做，但单靠它解决不了。

### 第 2 点：`is_readonly_metric_set` 数据竞争

判定：**成立（形式上的数据竞争，实际窗口只有几纳秒）**。

代码事实：

- `StorageSharedMergeTree.h:524`：`bool is_readonly_metric_set = false;`，是普通 bool，不是 atomic。
- 写方 A：业务线程走 `noteSessionLost()` → `setReadonly(false)`（`SharedMergeTreeRestartingThread.cpp:66`），在 `:359` 抢到 CAS 之后，在 `:368` 用普通写 `is_readonly_metric_set = true`。A 不持 `restart_mutex`。
- 写方 B：重启线程在 `setNotReadonly()`（`:380`）用 `std::exchange` 读写同一字段；首次启动时在 `run()`（`:130`）也读写它。B 持 `restart_mutex`，A 不持。
- `is_readonly` 的 CAS 只让 A 与 B 的 CAS 有先后。A 在 CAS 之后的普通写，与 B 的读写之间没有 happens-before（先行发生）关系。按 C++ 标准，这是数据竞争，是 UB。ThreadSanitizer 用先行发生关系判断，会报出来。

触发序列（计数漂移的例子）：

1. 表正在服务，`is_readonly == false`。
2. 线程 A 发现代号变了，在 `:359` 把 `is_readonly` 从 false 改成 true，还没执行 `:368`。
3. 重启线程 B 在 `:380` 把 `is_readonly` 从 true 改回 false，`exchange` 读到 false，不减计数。
4. A 执行 `:368-369`，写 true，计数加 1。
5. 结果：表不是只读，`ReadonlyReplica` 却多 1，`is_readonly_metric_set` 也错成 true。

第 3 步要求 B 在 A 的两条指令之间做完 `partialShutdown`、换会话、`tryStartup` 的多次 Keeper 往返，实际几乎不可能。所以实际后果只是监控计数，但 UB 本身是真的。

对照官方：RMT 的 `setReadonly`、`setNotReadonly`（`ReplicatedMergeTreeRestartingThread.cpp:408-450`）只由重启线程和停机路径调用，彼此串行，所以官方用普通 bool 没问题。我们加的 `noteSessionLost()` 新增了一个跨线程调用者，这里做歪了。官方在 `:426` 有 `chassert(!storage.is_readonly_metric_set)`，我们的 `setReadonly` 没有这条检查。

严重度：**必须改**（UB；改法只有一行）。

最小改法：把 `StorageSharedMergeTree.h:524` 改成 `std::atomic<bool> is_readonly_metric_set{false};`。现有的 `std::exchange` 调用改成 `.exchange(...)`，赋值语句不用动。不需要另加锁。

---

## M8：`startup()` 和 `flushAndPrepareForShutdown()` 争用 `session_expired_callback_handler`

判定：**部分成立**。并发写 `shared_ptr` 成立，而且偏离了官方写法。“停机后回调打到已关闭或析构中的表”不成立。

### 成立的部分

- `StorageSharedMergeTree.cpp:955`：`startup()` 不持锁，给 `session_expired_callback_handler` 赋值。
- `StorageSharedMergeTree.cpp:978,983`：`flushAndPrepareForShutdown()` 持 `flush_and_shutdown_mutex`，调 `session_expired_callback_handler.reset()`。
- 两边写同一个 `shared_ptr` 对象，彼此没有同步，形式上是 UB。

触发序列：

1. 服务器启动。表的 `startup()` 在 `:952` 等 `startup_event`。
2. 重启线程第一次跑完，`run()` 在 `SharedMergeTreeRestartingThread.cpp:132` 发出 `startup_event`。
3. 同一时刻，服务器开始停机，或者这张表被 DETACH，另一个线程进 `flushAndPrepareForShutdown()`。
4. 启动线程执行 `:955` 的赋值，停机线程执行 `:983` 的 `reset()`，两边同时写。

官方认为启动和停机可以并发。证据是 RMT 在 `StorageReplicatedMergeTree.cpp:5987-5993` 用 `try_lock` 循环拿 `flush_and_shutdown_mutex`，并检查 `shutdown_prepared_called`、`shutdown_called`；拿到锁后才在 `:5995` 订阅。我们没照这段，是偏离。

### 不成立的部分：悬垂回调

agy 说：`reset()` 先跑，`startup()` 后订阅再在 `:961-962` 返回，停机后的会话过期事件会回调到已关闭甚至析构中的表。下面的代码说明这不会出事：

1. 析构顺序：`StorageSharedMergeTree.h:575` 声明 `restarting_thread`，`:578` 才声明 `session_expired_callback_handler`。成员按逆序析构，所以句柄先析构，`restarting_thread` 后析构。
2. `EventNotifier.h:32-37`：句柄析构时持通知器的锁，删掉回调。`EventNotifier.h:67-73`：`notify()` 也在同一把锁下调回调。所以句柄析构完以后，回调不会再跑，也不会正跑到一半。
3. 停机后回调就算跑了：`SharedMergeTreeRestartingThread.cpp:48` 先查 `need_stop`。`flushAndPrepareForShutdown()` 在 `:986` 调 `restarting_thread.shutdown(true)`，置了 `need_stop`（`SharedMergeTreeRestartingThread.cpp:346`）。即使检查和置位交错，任务被重新激活，`run()` 在 `:98` 也会先查 `need_stop` 再返回。

所以，停机后漏订阅的句柄只会多活到表析构为止，回调什么也不做。

对照官方：RMT 在 `shutdown()`（`StorageReplicatedMergeTree.cpp:6150`）才 `reset()`；我们放在 `flushAndPrepareForShutdown()` 里，更早，这一点没问题。差别只在订阅那一侧没有拿锁、没有查停机标志。

严重度：**必须改**。理由是形式上的 UB，而且明显偏离官方写法；改法小，照官方抄就行。实际崩溃概率很低。

最小改法：照 `StorageReplicatedMergeTree.cpp:5987-5999`。在 `:955` 之前，用同样的 `try_lock` 循环拿 `flush_and_shutdown_mutex`。如果已经开始停机，就直接返回；官方在这里抛 `TABLE_IS_DROPPED`，我们这里原本就是直接 `return`，保留 `return` 即可。拿到锁之后再订阅。注意这一步不要用阻塞的 `lock()`：停机线程持这把锁时，会等重启线程；如果启动线程也阻塞在锁上，有没有环要再核一遍。官方用 `try_lock` 加检查标志，就是为了避开这个问题。

---

## M9：`answerOutdatedPart()` 先查分片表、后查更新器，存在 TOCTOU（先检查后使用）漏洞

判定：**成立**。概率很低，但这个逻辑漏洞是真的。

代码事实：

- `StorageSharedMergeTree.cpp:1236-1257`：持 `parts_lock` 查 `data_parts_by_info`。查不到 P 时，放锁往下走。
- `:1268`：`parts_updater.isFetching()`，持 `fetches_mutex`（`SharedMergeTreePartsUpdater.cpp:597-602`）。
- `:1270`：`getAppliedState()`，持 `applied_mutex`（`SharedMergeTreePartsUpdater.cpp:580-595`）。
- `:1276-1277`：`applied.partition->mzxid >= question.moved_zxid` 时返回 `NotUsed`。
- 这三次检查各拿各的锁，中间没有一把共同的锁。
- 换入顺序：`switchPartition()` 在 `SharedMergeTreePartsUpdater.cpp:1044` 先把 P 放进分片表，`:1047` 的 `forgetLoaded()` 再从 `fetches` 删掉 P。换入只在分区状态没变时发生（`:753` `virtual_parts.isSame`）。所以 P 换入时用的视图一定还含有 P，也就是移出时刻 `moved_zxid` 之前的视图。

触发序列（副本落后，P 已经在 Keeper 里移到 outdated，`moved_zxid = batch.stat.czxid`，见 `OutdatedPartsQuorumThread.cpp:428`）：

1. 本副本的视图还在 `moved_zxid` 之前。更新器正在加载 P，P 在 `fetches` 里，不在分片表里。
2. 法定人数线程 A 进 `answerOutdatedPart(P)`，在 `:1236` 查不到 P，放锁。A 被系统挂起。
3. 更新器换入 P，P 成为 Active，然后从 `fetches` 删掉 P。
4. 一个 SELECT 拿快照，引用 P。
5. 更新器下一轮读到 `moved_zxid` 之后的视图。P 不在视图里，被切成 Outdated。`noteApplied()` 记下的分区 mzxid 大于等于 `moved_zxid`。
6. A 恢复，执行 `:1268`：`isFetching` 为 false。执行 `:1270`：`records_in_view` 里没有 P，`mzxid >= moved_zxid`。A 在 `:1277` 返回 `NotUsed`。
7. 其他副本也答 `NotUsed`，`moveToCondemned()` 把 P 移进 condemned。分片清理线程删 P 在 S3 上的对象。第 4 步的 SELECT 读 P 时报对象不存在。

前提：第 2 步到第 6 步之间，A 被挂起的时间里，要完成一次加载、换入，再加一整轮更新。实际概率很低。后果是正在跑的查询、合并或备份读到不存在的对象，然后失败。已提交的数据不会丢，因为 P 已经被别的分片覆盖。

如果 P 在 A 第一次查时就在分片表里，`:1248-1250` 会检查引用计数和 `old_parts_lifetime`，答 `InUse`。漏洞只出在“第一次查不在表里”这条路上。

对照官方：RMT 删旧分片走 `grabOldParts`，只查本机分片表，没有“问别的副本”这一步。`answerOutdatedPart` 的问答协议是 SMT 自己按设计 6.2 做的，没有官方代码可照。

严重度：**必须改**。它违反了“删前全体确认不再使用”的安全约束，改法只是调整检查顺序。

最小改法（同意 agy 的方向）：

1. 先查 `parts_loaded_once`、`isFetching()`、`getAppliedState()`，算出“如果本机没有 P，该答什么”。
2. 再拿 `parts_lock` 查分片表。表里有 P，就按现在 `:1240-1256` 的规则答，以这次结果为准。表里没有 P，才用第 1 步的结论。

这个顺序成立的理由有两条。第一，换入是先进表、后删 `fetches`（`:1044`、`:1047`）。所以第 1 步看不到“正在加载”的 P，第 2 步一定能在表里看到它。第二，视图越过 `moved_zxid` 以后，P 不会再被新计划加载。不要把三把锁套在一起拿，以免和更新器的加锁顺序冲突。

---

## M10：`dropReplica()` 吞掉 `tryGetChildren` 的硬件错误

判定：**不成立**。

反证：`ZooKeeper::tryGetChildren()` 调 `tryGetChildrenWatch()`。`src/Common/ZooKeeper/ZooKeeper.cpp:488-489` 写着：

```cpp
if (!(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE))
    throw KeeperException::fromPath(code, path);
```

所以遇到 `ZCONNECTIONLOSS`、`ZOPERATIONTIMEOUT`、`ZSESSIONEXPIRED` 时，它会抛异常，不会返回错误码。`StorageSharedMergeTree.cpp:787` 只会遇到两种结果：

- `ZOK`：按 `replicas` 是否为空往下走。
- `ZNONODE`：另一个副本已经删掉 `replicas`，也就是那个副本正在删表，本副本返回 false 是对的。

agy 引的“`ZooKeeper.cpp:427-449`”不是 `tryGetChildren` 的实现位置；`tryGetChildren` 在 `:465-491`。

对照官方：`StorageReplicatedMergeTree.cpp:1636-1637` 写法相同。照搬没问题，SMT 下语义也对。

### 旁支问题（不是 M10 说的那件事）

这个问题只登记，没有核实到底。

如果最后一个副本在 `:779` 删掉自己以后，`:787` 因为断连抛了异常，`DROP TABLE` 会报错。重试时，`drop()` 在 `StorageSharedMergeTree.cpp:1437-1443` 查不到本副本的 `creator_info`，直接返回。这时没有 `dropped` 节点，所以表根下的 Keeper 树和整个 S3 目录都留了下来，以后只有在同一路径上再 CREATE 才会碰到它。

RMT 在这里的行为完全一样：`has_metadata_in_zookeeper = false` 以后不再重试。但 RMT 在这里留下的只是一个空表骨架。SMT 留下的是整表共享数据；如果以后在同一个 Keeper 路径上 CREATE，`createTableAndReplicaIfNotExist()`（`:509`）会看到 `replicas` 存在，直接接上旧表，旧数据会重新出现。Atomic 库的路径一般带 `{uuid}`，所以同一路径重建的情况少见。

严重度：只登记。是否需要“孤儿表清理”，另外讨论。

---

## M11：`updateImpl()` 无锁读共享 `Status` 的失败信息

判定：**成立**。

代码事实：

- `SharedMergeTreeMutations.cpp:226-229`：在 `mutex` 下浅拷贝 `old = by_znode`。`old` 和 `by_znode` 共享同一批 `Status` 对象（`StatusPtr` 是 `shared_ptr`，见 `SharedMergeTreeMutations.h:59-70`）。之后放锁。
- `:274-281`：条目版本变了（例如 KILL）时，无锁读 `it->second->latest_failed_part`、`latest_fail_reason`、`latest_fail_error_code_name`（都是 `String`），还有 `latest_fail_time`。
- `:647-660`：`noteFailure()` 持 `mutex`，原地改写同一个 `Status` 对象的这些字段。
- 两边是不同线程：`updateImpl()` 持 `update_mutex`（`:205`），由更新器（`SharedMergeTreePartsUpdater.cpp:174`）、ALTER（`SharedMergeTreeAlterMutations.cpp:354,370,446`）等调用。`noteFailure()` 由后台执行线程里的变更任务调用（`SharedMergeTreeMergeMutateTask.cpp:179`），只拿 `mutex`，不拿 `update_mutex`。
- `is_done` 没有这个问题：它只在 `updateImpl()` 内部写（`:321`），由 `update_mutex` 串行。

触发序列：

1. 变更 `0000000005` 在本副本反复失败重试。
2. 另一个副本执行 `KILL MUTATION`，Keeper 里这个条目的版本加 1。
3. 本副本的更新器跑 `updateImpl()`，在 `:277` 拷贝 `latest_failed_part`、`latest_fail_reason`。
4. 同一时刻，一个变更任务失败，在 `:655-657` 给同一个对象的 `latest_fail_reason` 赋一个更长的新字符串。`std::string` 重新分配缓冲区，释放旧缓冲区。
5. 第 3 步的拷贝读到已经释放的内存。这是 UB，可能崩溃，也可能拷出乱码。

另外，如果 `noteFailure()` 落在 `:281` 之后、`:316` 之前，它写的是旧对象；`:317` 用新对象替换以后，这条失败信息就丢了。这只影响 `system.mutations` 里显示的失败原因。

对照官方：RMT 的变更状态放在 `ReplicatedMergeTreeQueue::mutations_by_znode`，`updateMutations` 在 `state_mutex` 下读写，失败信息也在这把锁下写。我们为了在 Keeper 往返时不持锁，先拷贝再放锁，但漏了“共享对象的字段仍要锁”这一点。这是我们自己做歪了。

严重度：**必须改**（UB，可能崩溃）。

最小改法（同意 agy）：`:274-281` 只保留 `newly_killed` 的判断；`entry` 是不可变的 `shared_ptr<const>`，可以无锁读。把 `is_done`、`finish_time`、`latest_fail_*` 的继承挪到 `:315-317` 那段 `std::lock_guard lock(mutex)` 里，从当时还活着的 `by_znode[name]` 拷贝，然后再替换 `by_znode`。这样同时修好了 UB 和失败信息丢失。
