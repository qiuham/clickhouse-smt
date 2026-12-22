# 第 5 步：删除（outdated → condemned → PartsKiller → BlobKiller，快照锁）

分支 `smt-official`，基于本地提交 `9f02851e0`。依据：设计稿第八稿第 6 节、第 3.1 节（`outdated_parts`、`condemned_parts`、`snapshot_parts` 和带锁父节点的删除规则）、第 3.3 节、第 4.6 节、第 7.4–7.5 节、第 11 节第 5 行、第 2 轮回归第 5 步三项。

## 一、实施计划（2026-12-16 初稿；按第二节的审查结论改过后动手）

**A. outdated 确认（`SharedMergeTree/OutdatedPartsQuorumThread`，表级后台任务）**
1. 读 `outdated_parts` 的批（第 4 步格式：分区、`名\t记录 czxid`；移入点 = 批节点 czxid）。
2. 每批按 rendezvous 哈希归 `shared_merge_tree_outdated_parts_group_size` 个活跃副本；本副本在组里才处理。
3. 一次确认：直接读 `replicas` 版本 Vr 和活跃副本；HTTP 问全部活跃副本（含自己），每次最多 `shared_merge_tree_max_outdated_parts_to_process_at_once` 个；超时用 `shared_merge_tree_interserver_http_*`。
4. 被问方回答“在用”：本地活跃或预活跃；本地 outdated 仍被持有（引用计数，照 RMT `grabOldParts` 的判断）；仍在 `old_parts_lifetime` 内；启动后还没完成第一次完整更新；不认识的名字且本地分区视图还没到移入点。答“不用”后，本地不再把它交给新查询。
5. 失活副本：cutoff（0 = 两个会话超时）内仍挡；起点 = 本机首次看到 `is_active` 缺失（启动或重连时已缺失的按那一刻）；`replicas/<r>/host` 的 mzxid 变了就重新计时。
6. 一个 multi：`Check(replicas, Vr)` + 带版本改写批（删已确认的，空了就删批）+ 建 `condemned_parts/<名>`。冲突就重来。事件 `SharedMergeTreeMergePartsMovedToCondemned`、`...OutdatedPartsConfirmation*`、`...OutdatedPartsHTTP*`；指标 `SharedMergeTreeOutdatedPartsInKeeper`。
7. `shared_merge_tree_enable_outdated_parts_check = 0`：不推进（设计 6.2 第 6 条）。故障点 `smt_outdated_parts_exception_response`：对端报错就不移。

**B. 删分片（服务器级 `PartsKillerThread`）**
1. 每张 SMT 表每 `parts_kill_delay_period` + 随机 `_random_add` 秒一轮；线程池 `parts_killer_pool_size`（指标 `SharedMergeTreeThreads*`）；每轮最多取 `parts_killer_max_condemned_parts_per_batch` 条，按 `keeper_multiread_batch_size` 分批读。
2. 每张表只有 rendezvous 排前 `shared_merge_tree_max_replicas_for_parts_deletion` 的活跃副本参与。
3. 每个分片：建临时 `condemned_parts/<名>/lock`（已存在记 `...CondemnedPartsLockConflict`）。有快照锁 `/clickhouse/snapshot/<uuid>/<名>`：一个 multi 核对锁存在、按 3.1 规则删锁和记录、建 `snapshot_parts/<名>`。没锁：盘事务删分片目录（死对象入队在盘层同一 multi，交给盘的 `BlobKillerThread`），`additional_requests` = 快照锁不存在 + 核对记录 czxid + 删锁 + 删记录。
4. 一个 multi 放不下时分批删文件，每批核对记录实例、自己的锁、目录实例、快照锁不存在；最后一批删目录、锁、记录（设计 6.3 第 4 条）。
5. 读不懂的记录计 `SharedMergeTreeBrokenCondemnedPartsInKeeper`，不删。事件 `SharedMergeTreePartsKiller*`、`SharedMergeTreeCondemnedParts*`。
6. 不实现 `ActionLocks::Cleanup`（`02491`）。

**C. `SnapshotCleanerThread`（服务器级）**：每 `snapshot_cleaner_period` 秒、池 `snapshot_cleaner_pool_size`。扫 `snapshot_parts`：快照锁已不在，就建临时 `snapshot_parts/<名>/lock`，盘事务删目录，附带“锁不存在 + 删自己的锁 + 删记录”。放不下时照 B4 分批。事件 `SharedMergeTreeSnapshotParts*`。故障点 `after_snapshot_clean_pause`（官方已声明，用在一轮清理之后）。

**D. 系统表**：`system.shared_merge_tree_outdated_parts`、`system.shared_merge_tree_condemned_parts`。表名有官方痕迹（云版 25.12 changelog），列照设计 7.2。

**E. 测试 `test/step5-deletion/step5_test.sh`，接进 `run_all.sh`**：测试配置把 `parts_kill_delay_period`、`snapshot_cleaner_period` 调小，`old_parts_lifetime` 调小。
- 合并后来源走完 outdated → condemned → 删目录 → 死对象入队；BlobKiller 删对象（盘层原有）。
- 回归 1：远端长读时关闭确认。s2 长查询持有来源，s1 负责的确认得到“在用”，不移；查询结束后再移。
- 回归 2：副本两次失活，中间短暂上线。失活计时按 host mzxid 重新开始，cutoff 内一直挡。
- 回归 3：两个快照交错锁同一分片。手写快照锁节点：有锁进 `snapshot_parts`；锁还在不删；锁没了 SnapshotCleaner 删。
- 另测：`enable_outdated_parts_check = 0` 不推进；`smt_outdated_parts_exception_response`；锁冲突；坏记录跳过。
- 第 2、3、4 步测试一起重跑。

**没有官方痕迹、要先对齐的点（都标【推断】）**
1. 节点间确认的接口：官方开源代码和资料里没有 SMT 的 interserver 端点名或协议痕迹，只有两个超时设置、三个 HTTP 事件名和“leader 经 HTTP 确认、每次最多 1000 个”的说明。打算照设计 6.2 用端点名 `SharedMergeTreeOutdatedParts:<表 UUID>`。请求内容为每个分片的名字、记录 czxid、移入 zxid，回答是“在用”的子集。做法照 `DataPartsExchange`：表自己在 `InterserverIOHandler` 注册，用 `replicas/<r>/host` 里的地址和服务器间凭据访问。
2. 服务器级线程挂在哪里：官方只有 `ServerSettings` 的设置，没有启动挂接点。打算不改官方文件：第一张 SMT 表启动时，在本项目代码里建进程级单例；表在启动、关停时登记、注销。
3. `condemned_parts/<名>`、`snapshot_parts/<名>` 的记录内容：打算写“版本行 + 分区 + 来源记录 czxid + 移入 zxid”。
4. “不认识的名字”的判断：用本地 `parts/<分区>` 的 mzxid 不早于移入 zxid（或分区已是更新的实例）来表示“本地已更新到移入点”。
5. 两个 rendezvous 的键：确认组用“批节点名 + 副本名”；PartsKiller 参与者用“表 UUID + 副本名”。
6. 分批删除的触发：单个 multi 返回 `ZBADARGUMENTS`（超限）时改走分批。每批文件数先取 `keeper_multiread_batch_size`。
7. 快照锁：核心只看 `/clickhouse/snapshot/<uuid>/<名>` 在不在，不解析内容。几个快照共用一把锁时的计数（`snapshots_size`）归快照线。死锁回收（`SharedMergeTreeSnapshotDeadLocksReclaimed`）要用快照线的“准备中”信息，这一步不做。
8. 本地 outdated 分片从内存里去掉的时机：仍用第 3 步的 `old_parts_lifetime`。答“不用”之后，本地标为不可再交给新查询。办法照 RMT：从 Outdated 集合里拿掉，只释放内存，不删文件。

## 二、计划审查的处理（agy、openai 各一份，协调者合并后三家一致）

| 点 | 定下的做法 | 代码 |
|---|---|---|
| 1 确认接口 | 端点名 `SharedMergeTreeOutdatedParts:<副本在 Keeper 的路径>`（照 DataPartsExchange；各副本本地 UUID 可能不同）；复用 interserver 地址和凭据；回答三态：在用 / 不用 / 不知道；超时、异常、协议版本不符、回答条数不符一律算挡住；`activateReplica` 之前注册端点。【推断】 | `SharedMergeTreeInterserverEndpoints.{h,cpp}` |
| 2 服务器级线程 | 用户定：照 Context 管服务器级池的做法（`Context::getMessageBrokerSchedulePool`，`Context.cpp:5768`；关停 1217、1271）。`Context::getPartsKillerThread()`、`getSnapshotCleanerThread()` 在第一张 SMT 表取用时才建；服务器关停时，在 `DatabaseCatalog::shutdown` 之后、调度池合并之前统一停。表启动登记、关停注销，注销时等这张表在途的任务结束；没有表时任务和线程池不跑；不靠 atexit；`snapshot_cleaner_period = 0` 关掉清理（上游设置说明）。【推断：照 Context 服务器级池的结构】 | `ContextCloud.cpp`、`PartsKillerThread.{h,cpp}` |
| 3 记录格式 | 版本行 + 分区 + 来源记录 czxid + 移入点（批节点 czxid）；解析失败计 Broken，跳过，不删；删目录前核目录实例：目录 czxid 比来源记录新就不删目录，只删陈旧记录 | `OutdatedPartsQuorumThread.cpp`（格式）、`SharedMergeTreePartsRemover.cpp` |
| 4 不认识的名字 | 不用分区 mzxid 直接放行。只有本机第二段已应用的视图证明到了移入点（同一分区实例的 mzxid ≥ 移入点，或分区已是更新的实例；分区已不在时，要一次完整视图的 zxid ≥ 移入点），而且不在拉取中、分区读得完整、本地视图里没有这条记录，才答“不用”；其余答“不知道” | `StorageSharedMergeTree::answerOutdatedPart`、`SharedMergeTreePartsUpdater::getAppliedState` |
| 5 rendezvous 键 | 确认组：批节点名 + 副本名；PartsKiller 参与者：`zookeeper_path` + 副本名（上游 `snapshot_cleaner_max_replicas` 说明“table + replica name”）；参与者按同一轮读到的活跃副本算 | 同上两处 |
| 6 分批 | 不用 `keeper_multiread_batch_size` 当删除批（它只管读）。先试整目录一个 multi；`ZBADARGUMENTS` 时分批，批大小先取一半（客户端设了 `max_request_size` 时再按估算字节压小），再超限就对半缩；每批都核记录实例、自己的锁、目录实例、快照锁不存在；一个文件一批还放不下就报错，condemned 记录留着 | `SharedMergeTreePartsRemover::removeDirectory` |
| 7 快照锁 | 只看在不在，不解析、不计数、不做死锁回收（`SharedMergeTreeSnapshotDeadLocksReclaimed` 不用）；每个 multi 都核，不缓存 | 同上 |
| 8 本地 outdated | 答“不用”前，在 parts 锁下把它移出 Outdated（照 `grabOldParts` 的判断：没人持有、过了 `old_parts_lifetime`），只放内存，不删文件 | `answerOutdatedPart` |
| 漏项 | 有锁转 `snapshot_parts`、删目录、SnapshotCleaner 的每个 multi 都带 `CheckStat(自己的 lock, czxid, 会话)`；补 `SharedMergeTreeCondemnedPartsInKeeper`；三个 `*InKeeper` 指标按每张表的差值维护，表关停时减掉；`after_snapshot_clean_pause`（PAUSEABLE）放在一轮清理之后；失活计时只在完整读完一轮后更新，单次读失败、断线不重置；`condemned_parts/<名>` 已存在时只让这一个留在批里，其余照常推进（agy） | — |

## 三、实现

新文件（都在 `src/Storages/SharedMergeTree/`）：

| 文件 | 内容 |
|---|---|
| `OutdatedPartsQuorumThread.{h,cpp}` | outdated 批、condemned 记录的格式；表级后台任务：按组领批、问所有活跃副本、一个 multi 移进 condemned；失活计时；周期借用 RMT 的 `cleanup_delay_period` + `cleanup_delay_period_random_add`【推断】 |
| `SharedMergeTreeInterserverEndpoints.{h,cpp}` | 确认端点和发问方 |
| `PartsKillerThread.{h,cpp}` | 服务器级线程的通用部分和两个单例 |
| `SharedMergeTreePartsRemover.{h,cpp}` | PartsKiller、SnapshotCleaner 对一张表的一轮：拿锁、核快照锁、删目录（整批或分批）、转 `snapshot_parts` |

改的引擎文件：`StorageSharedMergeTree.{h,cpp}`（回答函数、端点注册注销、登记到服务器级线程、指标）、`SharedMergeTreeRestartingThread.cpp`（激活前注册端点、启动确认任务）、`SharedMergeTreePartsUpdater.{h,cpp}` 和 `VirtualParts.{h,cpp}`（记录本机已应用的视图）、`SharedMergeTreeMergeMutateTask.cpp`（outdated 批改用共用的格式）、`StorageSystemVirtualParts.{h,cpp}`（两张新系统表）。

官方文件改动，全部在 `#if CLICKHOUSE_CLOUD` 里：

| 文件 | 行数 | 内容 | 依据 |
|---|---|---|---|
| `src/Storages/System/attachSystemTables.cpp` | +2 | 在已有的 CLOUD 块里注册 `system.shared_merge_tree_outdated_parts`、`system.shared_merge_tree_condemned_parts` | 云版 25.12 changelog（`os/web/36:40`） |
| `src/Interpreters/Context.h` | +6 | 已有 CLOUD 块：前向声明 `SharedMergeTreeServerThread`；`getPartsKillerThread()`、`getSnapshotCleanerThread()`、静态 `shutdownSharedMergeTreeServerThreads()` | 【推断：照 Context 服务器级池的结构】，用户定 |
| `src/Interpreters/Context.cpp` | +5 | `ContextSharedPart::shutdown` 里 `DatabaseCatalog::shutdown` 之后新开一个 CLOUD 块，调 `shutdownSharedMergeTreeServerThreads()` | 同上 |
| `src/Interpreters/ContextCloud.cpp` | +54 | 整个文件本来就在 CLOUD 块里：两个取用函数和关停函数，状态放在本文件的私有结构里（只建一次、不析构） | 同上 |

盘层没改。

## 四、测试（`test/step5-deletion/step5_test.sh`，接进 `test/step2-engine/run_all.sh`，`SKIP5=1` 可跳过）

第 5 步用自己的两份服务器配置（运行时从第 2 步配置复制再改）：s1 的 PartsKiller、SnapshotCleaner 每小时一轮，所以删除都在 s2 上做；s2 每秒一轮，Keeper 客户端 `max_request_size` = 65536，用来测分批。表设置 `old_parts_lifetime = 1`、`cleanup_delay_period = 1`。

| 节 | 内容 |
|---|---|
| 1 | 整条链：合并 → outdated → condemned → 删来源目录（结果目录留着）→ 对象进死对象队列 → BlobKiller 删掉；两边行数对；本地 outdated 从内存去掉 |
| 2a | 回归“远端长读”：确认开着，s2 的长查询在读来源；读的过程中不移、目录都在；读完才删 |
| 2b | 回归“关闭确认时远端长读”：`enable_outdated_parts_check = 0`，读完后也不推进，目录都在 |
| 3 | `smt_outdated_parts_exception_response`（两边都开）：对端报错时不移；关掉后删完 |
| 4 | 回归“两个快照交错锁同一分片”：表在两边用同一个 UUID；A 先锁 → 这个来源进 `snapshot_parts`，另一个删掉；B 也锁、A 解锁（锁节点还在）→ 不删；B 解锁 → SnapshotCleaner 删掉 |
| 5 | 坏记录：计 Broken 指标、系统表标出、不删；别人持有的锁：计冲突、不动；锁去掉后删掉记录（没有目录时只删记录） |
| 6 | ABA（静态）：condemned 记录比同名目录旧 → 只删陈旧记录，活的目录、数据、分片记录都在 |
| 7 | 超限分批：300 列宽分片在 s2 上一个 multi 放不下 → 分批删完；接着在分批时 `kill -9` s2，重启后删完，两边数据对 |
| 8 | 回归“副本两次失活，中间短暂上线”：cutoff 12 秒；s2 停后第 7 秒不移；改写 s2 的 `host`（模拟中间上线一次）后，过了第一次的 cutoff 仍不移；第二次 cutoff 后才移 |
| 9 | 服务器级线程：建表、写入、删表 5 轮，同时线程在跑；重启 s2；日志里没有崩溃 |

没做到的：
- “拿锁后、multi 前”有人重建同名记录、目录（真正的时间窗）：官方没有这个窗口的故障点，只做了静态的 ABA（第 6 节）；重建记录这一路靠“拿锁后重读记录，必须与列出时的实例和版本一致”+ 每个 multi 的 CheckStat，没有测试覆盖。
- 第 7 节的中断点靠日志触发 `kill -9`，不一定每次都落在分批中间。最终这次落在中间：被杀前 1210 个文件，被杀时剩 958 个；重启后删完。

第一次跑出的两个错（都是测试写错，不是代码）：长查询用了 `count()`，只读行数、不读列，来源分片读完就释放，查询没有持有它们，所以删除是对的；改成 `sum(k)` 后确实挡住。快照锁的父节点用 `create … ''` 没建出来，改用 `touch`。

## 五、新发现的无痕迹点（都标【推断】，请对齐）

1. 确认任务的周期：没有 SMT 自己的设置，借用 RMT 清理线程的 `cleanup_delay_period`（30 秒）+ `cleanup_delay_period_random_add`（10 秒）。
2. 一张表一轮里分片按顺序删：服务器级线程池（`parts_killer_pool_size`）按表并行，不按分片并行。
3. SnapshotCleaner 的参与者：26.8 没有 `snapshot_cleaner_max_replicas`，所有活跃副本都跑，靠 `snapshot_parts/<名>/lock` 互斥。
4. 端点协议：`protocol_version=1`；请求是“名、分区、记录 czxid、移入 zxid”逐行；回答是 0/1/2 逐行（在用 / 不用 / 不知道）。
5. 服务器级线程查到期表的间隔固定 1 秒；`snapshot_cleaner_period` 运行中改成 0 之后，要等表重启才会再起来。
6. 快照锁按本机表 UUID 找（`/clickhouse/snapshot/<表 UUID>/<名>`，路径是官方的）。没有共享目录时，各副本的本地 UUID 可能不同，测试按审查意见用同一个 UUID 建表。
7. `condemned_parts/<名>` 已存在时，同批其余分片照常推进，这一个留在 outdated 批里等下一轮。

## 六、测试结果

最终二进制（服务器级线程归 Context 管之后）一次跑完四步（2026-12-16 22:20–22:45 北京时间）：第 2 步 `step2-20261216-222056` 112 项、第 3 步 `step2-20261216-222510` 39 项、第 4 步 `step2-20261216-222934` 72 项、第 5 步 `step2-20261216-223420` 45 项，全部通过；两台服务器日志都没有崩溃；服务器已停。改为 Context 管之前用单例的版本也全过一次（21:49–22:13，第 5 步 `step2-20261216-220310`）。

`Context.h` 改了，构建机整树重编 1321 个目标。

## 七、第 1 轮代码外审处理（agy、openai 都不放行）

| 项 | 改法 |
|---|---|
| agy M1 自死锁、全服阻塞 | 主线程在锁内只挑到期表、置 running，锁外读 Keeper、交线程池；表指针在锁外放掉，而且总在这一轮结束（running 复位）之前放掉。注销只等本表这一轮结束，不持 `lifecycle_mutex`；只有最后一张表注销时才去拿它停任务和池 |
| agy M2 / openai 3 周期为 0 | 周期为 0 时照样每秒排下一次检查，只是不做事；改回非零立即恢复，不用重启 |
| agy M3 并行 | 照官方事件说明（ProfileEvents.cpp:1389-1392：killer“main thread”、parts“scheduled by the killer”、“executed from multiple threads”）：主线程（调度池任务）按表读 condemned 记录（计 `PartsKillerMicroseconds`），每个分片作为一个任务进池（计 `PartsKillerParts`，任务里计 `PartsKillerPartsMicroseconds`）；这一轮在最后一个分片结束时结束。SnapshotCleaner 同样，`after_snapshot_clean_pause` 放在一轮的最后一个分片之后 |
| agy M4 单例 | 两个线程改成 `ContextSharedPart` 的成员（照 `message_broker_schedule_pool`）：`Context.cpp` 的 CLOUD 块里加成员、取用函数和关停；关停时先停（等在途的轮次）再销毁。`ContextCloud.cpp` 恢复原样。取用函数放在 `Context.cpp` 而不是 `ContextCloud.cpp`：`ContextSharedPart` 只在 `Context.cpp` 里定义，别的文件看不到它的成员 |
| agy M5 缓存 | 目录下的条目改为直接从 Keeper 列（值为空的节点是目录），不走盘缓存；每批开始前对本批每条路径和目录本身 `invalidateCache`；子目录用 `removeRecursive`（不在了就什么也不做），文件用 `unlinkFile(if_exists)` |
| agy M6 / openai 1 冲突 | 移进 condemned 改为每次重读批（核同一实例），一次查出本批所有要建记录的同名 condemned：不存在的在同一个 multi 里建；已存在且是同一分片（记录 czxid 相同）的直接从批里去掉；另一实例的留在批里。冲突一次处理完，不再一次只去一个；multi 失败什么都不生效，下一次全部重读 |
| openai 2 分批的回包未知 | 每批的 multi 核本批每个被删节点的原样、自己的锁（含会话）、目录实例：回包丢了的批不会再生效第二次，迟到的旧批也会失败。所以除 OK 以外的任何回答都结束这个分片的这一轮，下一轮从 Keeper 重新列剩下的再删，已删的不会再删、不会重复入死对象队列。用官方故障点 `smt_insert_fake_hardware_error`（盘事务“提交后假装硬件错”）在这里同样注入【推断：沿用同一含义】 |

建议：S1 两张系统表对取不到 Keeper 的表跳过，不让整张系统表失败（分批读、拆文件没做）；S3 `snapshot_parts/<名>` 已存在时单独记 WARNING；S2 没做（整目录的 multi 里，目录节点在附加请求之前已被删，附加请求里不能再核它，仍用“暂存后再读一次实例”的做法）；S4、S5 没做，记下（S5 在第 7 步实现 FORGET 时一起考虑）。

官方文件改动更新（都在 `#if CLICKHOUSE_CLOUD` 里）：`Context.h` +5 行（前向声明、两个取用函数）；`Context.cpp` +49 行（引用头文件、成员、取用函数、关停）；`ContextCloud.cpp` 不改；`attachSystemTables.cpp` +2 行不变。【推断：照 Context 服务器级池的结构】

新增、改动的测试：第 1 节加并行计数（`PartsKillerParts`、`PartsKillerPartsMicroseconds`）；第 7 节的宽分片加投影（子目录），并在第一批注入回包丢失；第 9 节改为三路同时建表、写入、合并、删表；第 10 节同批 6 个分片有另一实例的 condemned 记录；第 11 节 s2 以 `snapshot_cleaner_period = 0` 启动时两张表的快照分片都不清，改回 1 后都清。M2 的“运行中改回非零”没法在测试里直接做：26.8 的这个服务器设置不能不重启就改（文档 `changeable_without_restart = No`），所以第 11 节改配置后重启 s2；代码是每轮读设置、为 0 时照常续约。

自测中另外修的：
- 目录列举改走 Keeper 后，宽分片 1224 个文件一次多读超过了 s2 的 `max_request_size`。改成按客户端请求上限分段读。
- 回包丢失的故障点原来写在判断外面，没提交成功的那次（整目录 `ZBADARGUMENTS`）就把一次性故障点用掉了。改成只在 multi 成功时取故障点。
- 测试工具：构建机 pod 的 1 号进程不回收僵尸，被杀的服务器变成僵尸后，`stop_pid` 每个要白等 60 秒，看起来像运行器卡住。现在 `common.sh` 把僵尸当作已停。

### 第 1 轮修改后的测试

一次跑完四步（2026-12-16 23:29–23:50 北京时间）：第 2 步 `step2-20261216-232916` 112 项、第 3 步 `step2-20261216-233137` 39 项、第 4 步 `step2-20261216-233202` 72 项、第 5 步 `step2-20261216-233349` 55 项，全部通过；两台服务器日志都没有崩溃；服务器已停。回包丢失后由下一轮补完（第 7 节）已测到。

这次第 7 节 `kill -9` 落在第一批之前：被杀前、被杀后都是 1211 个文件，所以这次没覆盖“删到一半重启”。上一次（23:10 那轮）落在中间，1211 → 1085，重启后删完。

## 八、第 2 轮代码外审处理（openai 放行；agy 不放行，1 项）

| 项 | 改法 |
|---|---|
| agy N1 线程池丢分片、虚报计数 | 4 参构造的队列上限等于线程数，`trySchedule` 会丢掉超出部分。改用 6 参构造：`max_free_threads` 取线程数，`queue_size = 0`（不限；一轮的分片数已由 `parts_killer_max_condemned_parts_per_batch` 控住）。`SharedMergeTreePartsKillerParts` / `SharedMergeTreeSnapshotPartsCleanerParts` 改为池真正接下任务时才记（`Config::part_scheduled`）；池不接（只在停的时候）就留到下一轮 |
| 建议 S2 | 目录列举遇到 `ZNONODE` 以外的 Keeper 错误就抛 `KeeperException`（这个分片本轮结束，锁释放） |
| 建议 S1 | 没做：整目录那一次也要先把子树的缓存逐条作废（第 1 轮 M5），所以列举仍放在整目录尝试之前 |

新测试第 12 节：s2 的 `parts_killer_pool_size` 设为 2；一次合并产生 12 个 condemned 分片，在同一轮里全部删完，`SharedMergeTreeCondemnedPartsRemoved`、`SharedMergeTreePartsKillerParts` 都正好加 12。

### 第 2 轮修改后的测试

一次跑完四步（2026-12-16 23:43–00:05 北京时间）：第 2 步 `step2-20261216-234329` 112 项、第 3 步 `step2-20261216-234606` 39 项、第 4 步 `step2-20261216-234630` 72 项、第 5 步 `step2-20261216-234817` 58 项，全部通过；没有崩溃；服务器已停。这次第 7 节的 `kill -9` 落在分批中间（1211 → 1085 个文件），重启后删完。
