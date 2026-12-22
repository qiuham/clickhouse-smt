# 结构修正批报告（2026-12-17）

分支 `smt-official`，基于本地提交 `4164dddd4`；只改工作区，没有提交。清单：`docs/2026-12-16-deviation-fix-list.md`（依据 `docs/review-{openai,agy}-deviation-{1,2,3}.md`）。

## 一、结论

1. 第一部分 1–6 条、第二部分 8、9 条都做了；第 7 条（`getTableSharedID`）按清单留到第 7 步。第 5 步第 3 轮 agy S1 核实成立，已改。
2. 系统表改为一表一对文件。`*Cloud.cpp` 影子文件按用户同意合回官方原文件（第二节末行）。
3. 测试结果见第四节。

## 二、逐条

| 条 | 改法 | 官方同类写法（出处） |
|---|---|---|
| 1 第二段拉取并发 | `SharedMergeTreePartsUpdater` 的定时任务只做第一段（虚拟分片），做完 `background_operations_assignee.trigger()`。第二段进 `StorageSharedMergeTree::scheduleDataProcessingJob()`（`parts_updater.scheduleCatchUp(assignee)`）：按当前视图算出每个分区要装载、要移走的分片；要装载的分片各作为一个任务交 `assignee.scheduleFetchTask(ExecutableLambdaAdapter)`，同时在途不超过 `shared_merge_tree_parts_load_batch_size`；装好的对象先放着，等这个分区的新分片都装好才在 parts 锁下一次切换（第 3 步的整分区切换、`isSame` 核对不变）；然后照旧忘掉过期 outdated、清本地提交保护。事件 `SharedMergeTreeScheduleDataProcessingJob*`、`HandleFetchPartsMicroseconds`、`HandleOutdatedParts*`、`SelectPartsForFullFetchParts` 都记在这条路径上 | `StorageReplicatedMergeTree::scheduleDataProcessingJob`（`StorageReplicatedMergeTree.cpp:4315-4340`：拉取用 `scheduleFetchTask(ExecutableLambdaAdapter, common_assignee_trigger)`）；设置原文“Amount of fetch parts metadata jobs to schedule at once”（`MergeTreeSettings.cpp:1563-1565`）；事件说明（`ProfileEvents.cpp:1401-1416`） |
| 1（续） | 激活副本和 `SYSTEM SYNC REPLICA` 仍走同步路径 `updateFromKeeper(force)`：同一份计划，和后台共用同一份装载登记（见第六节）：后台已装好的直接用，后台正在装的等它装完，其余当场装载。理由：激活时后台执行器还没启动，而设计 5.11 要求先有完整视图才开放写入【推断】 | — |
| 2 私有程序 | 删掉 `src/Server/PrivatePrograms.cpp`；在 `programs/` 下照官方子程序目录各建一个目录：`shared-catalog-util/`、`shared-merge-tree-garbage-cleaner/`、`clear-zookeeper-locks/`、`mangler/`，各有 `CMakeLists.txt`（`clickhouse_program_add`）和一个源文件（仍报“本构建不可用”）；`programs/CMakeLists.txt` 在 `if (CLICKHOUSE_CLOUD)` 里 `add_subdirectory` 并 `clickhouse_target_link_split_lib`。源文件名是推断（官方只在 `programs/main.cpp:100-108、188-196` 有入口函数名和子命令名） | `programs/keeper-client/CMakeLists.txt`、`programs/CMakeLists.txt` 里 keeper-client 的挂法 |
| 3 `partIsAssignedToBackgroundOperation` | 分片被虚拟分片里任何一条意图的结果名覆盖，就算“在后台操作中” | RMT 返回 `queue.isVirtualPart(part)`（`StorageReplicatedMergeTree.cpp:4404-4407`） |
| 4 析构、会话入口 | `~StorageSharedMergeTree()` 在 `shutdown` 之后照 RMT 再调一次 `background_operations_assignee.finish()`（幂等）。散落的 `getContext()->getZooKeeper()` 收口为两个表方法：`getZooKeeperIfTableShutDown()`（DROP 用，照 RMT 同名方法）和 `getZooKeeperAfterFence()`（结果未知后的判定读：要用经过 `initSession()` 栅栏的服务器主会话）；只有 `setZooKeeper()` 自己还直接取 | `StorageReplicatedMergeTree.cpp:6179-6195`（析构）、`:1431`（`getZooKeeperIfTableShutDown`） |
| 5 未决集合 | 去掉 `.cpp` 里的进程级 `static`；未决集合成为 `MetadataStorageFromKeeper` 的成员；证明父路径改为 `<prefix>/_transactions/<ServerUUID>/<escapeForFileName(盘名)>/`，每个实例只登记、只清自己的命名空间。设计稿 4.3 第 1、4、7 条和第 3.2 节表格、第 14 节第 5 行已同步改（标了出处） | 三家对齐的结论（`review-agy-deviation-3.md` 第 2 条）；盘重载复用实例（`DiskSelector.cpp:178-180`） |
| 6 等待不加上限 | 只补注释：`waitForTransactionOutcome` 的声明处写明官方 `DiskObjectStorageTransaction::commit()`（`DiskObjectStorageTransaction.cpp:665-678`）对任何异常无条件 `undo()`，放弃等待会删掉已提交的对象 | 同左 |
| 8 基类入口 | `getStatus()` 的 `future_parts` = 虚拟分片里的意图数（设计 7.2）。覆盖基类虚函数 `getMaxPartsCountAndSizeForPartition()`：`shared_merge_tree_use_too_many_parts_count_from_virtual_parts = 1` 时，分片数取虚拟分片里每个分区活跃记录数的最大值；大小取本地同一分区的活跃分片（记录里没有大小）【推断】；第 1 轮外审后改为同一分区，见第六节 | 基类入口 `MergeTreeData.h:861`；设置原文“too many parts counter will rely on shared data in Keeper”（`MergeTreeSettings.cpp:1643-1646`） |
| 9 盘层批大小 | 去掉硬编码 `MULTI_READ_BATCH = 100`，改为 `KeeperBlobManager::multiReadBatch()`：取服务器设置 `keeper_multiread_batch_size`（0 = 不分批），再按本客户端 `max_request_size` 的一半和路径长度估算上限；用在死对象队列分页、清理证明记录、暂存子树三处 | `ServerSettings.cpp:1380-1382`；第 3 步已这样用 |
| 第 5 步 S1 | 核实成立：`MetadataStorageFromKeeperTransaction::stage()`（`MetadataStorageFromKeeper.cpp:672-696`）和暂存子树都直接读 Keeper，不读盘缓存；`commitImpl` 提交后 `invalidateAfterCommit` 作废所有动过的节点。所以整目录删除前不再列目录、不再作废缓存；列目录挪到整目录尝试返回 `ZBADARGUMENTS` 之后 | 同左 |
| 系统表 | `system.virtual_parts`、`system.shared_merge_tree_fetches`、`system.shared_merge_tree_outdated_parts`、`system.shared_merge_tree_condemned_parts` 各一对 `.h/.cpp`；共用的“遍历用户可见的 SMT 表”放进 `src/Storages/System/forEachSharedMergeTree.h` | `src/Storages/System/` 一表一对文件的惯例 |
| 影子文件合回 | 第 0 步新增的 `*Cloud.cpp` 的函数定义逐个搬进对应官方 `.cpp` 末尾新开的 `#if CLICKHOUSE_CLOUD` 块，原有代码一行不动，影子文件删除；这些文件原本靠目录通配编进来，CMake 没有对应改动要撤。`CompactionCloud.h` 被官方 `IcebergMetadata.h:33` include，保留为独立头文件；它的定义放进 `Compaction.cpp` 末尾的 `#if USE_AVRO && CLICKHOUSE_CLOUD` 块（这个文件原有内容整体在 `#if USE_AVRO && !CLICKHOUSE_CLOUD` 里）。`CloudReadinessHandler.{h,cpp}` 是官方 include 的独立文件名（`HTTPHandlerFactory.cpp:17`），不动 | `DataPartStorageOnDiskPacked.cpp:569、1145`（官方在同一文件里用 CLOUD 块定义这些成员） |

## 三、官方文件改动（都在 CLICKHOUSE_CLOUD 里）

| 文件 | 本批行数 | 内容 |
|---|---|---|
| `programs/CMakeLists.txt` | +14 | `if (CLICKHOUSE_CLOUD)`：四个子目录、四个 `clickhouse_target_link_split_lib` |
| `src/Storages/System/attachSystemTables.cpp` | +3 | 已有 CLOUD 块里加三个头文件 |
| `src/Server/PrivatePrograms.cpp` | 删除 | 不是官方文件，是第 0 步自建的 |
| `src/Interpreters/Context.cpp` | +24（其中 include 2 行） | `ContextCloud.cpp` 的三个函数；第 5 步已有的 CLOUD 块不变 |
| `src/Processors/QueryPlan/ReadFromObjectStorageStep.cpp` | +38 | `ReadFromObjectStorageStepCloud.cpp` 的五个函数 |
| `src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp` | +32 | `DataPartStorageOnDiskFullCloud.cpp` 的两个函数 |
| `src/Storages/ObjectStorage/DataLakes/Iceberg/Compaction.cpp` | +34 | `CompactionCloud.cpp` 的一个函数 |
| `src/Storages/StorageTimeSeries.cpp` | +15 | `StorageTimeSeriesCloud.cpp` 的一个函数 |
| 五个影子 `.cpp` | 删除 | 第 0 步自建 |

盘层（`MetadataStorageFromKeeper.{h,cpp}`、`KeeperBlobManager.{h,cpp}`）、引擎、系统表都是本项目自己的文件。`Context.{h,cpp}` 本批没动。

## 四、测试

最终二进制一次跑完（构建机时钟 CET 2026-12-17 约 04:58–05:21，即北京时间约 11:58–12:21）：
- 第 1 步盘层：delay0 2 项、disk 31 项、sessmoved 6 项、review1 23 项全过；stateless 跑 158 个，Keeper 盘过 155、对照（本地盘）过 155，只在 Keeper 盘失败的 0 个。
- 第 2 步 `step2-20261217-051304` 112 项、第 3 步 `step2-20261217-051531` 39 项、第 4 步 `step2-20261217-051556` 72 项、第 5 步 `step2-20261217-051742` 58 项，全过；没有崩溃；服务器已停。

自测中发现并修好：同步路径 `catchUpLocally` 自己又锁了一次 `catch_up_mutex`（调用方 `updateFromKeeper` 已经锁了），激活时自锁，建表卡死。

更正：之前几份报告里写的“北京时间”，其实是构建机时钟（CET），要加 7 小时才是北京时间。第 1 步盘层测试在我自己的目录和端口下跑（复制 `test/step1-disk` 到 `/work/test-official-step2/step1`，端口改成 9601/9602/9681），没碰原来的 `/work/test-official` 和 9501/9502/9581。`test/step1-disk` 里的证明路径检查改成了 `_transactions/<ServerUUID>/smt_disk`；`common.sh` 同样把僵尸进程当作已停。注意：第一次改端口时漏了 `common.sh` 里拼出来的 `950$1`，前两次启动检查（只读的 `SELECT ... FROM system.zookeeper`）连到了 9501/9502 上（另一条线的端口，当时若有服务器在跑，就是对它的只读查询）；发现后改成 `960$1` 重跑，上面的结果是改正后的。

## 五、新发现的无痕迹点

1. 同步路径（激活、`SYSTEM SYNC REPLICA`）仍在当前线程装载分片，不走拉取执行器。
2. 私有程序四个源文件的文件名。
3. `shared_merge_tree_use_too_many_parts_count_from_virtual_parts` 打开时，分区大小取本地同一分区的值；本地没有这个分区的分片时大小为 0。
4. 装载完的分片对象先放在内存里，等整个分区都装好才切换；切换延后时保留。下一次计划不再要它（按名字和记录的 czxid 判断）时丢弃；那个分区这一轮没读一致时先不丢。
5. 同步路径等后台正在装的同名分片：每 1 秒醒一次重查，不设总上限（后台任务结束或被撤都会删掉登记并唤醒）；第 2 轮起，表关停或查询被取消时退出。

## 六、第 1 轮外审处理（北京时间 2026-12-17）

依据 `docs/review-agy-fix-1.md`、`docs/review-openai-fix-1.md`。改动都在本项目自己的文件（`SharedMergeTreePartsUpdater.{h,cpp}`、`StorageSharedMergeTree.{h,cpp}`），没有新的官方文件改动。

| 条 | 改法 | 出处 |
|---|---|---|
| agy M1、M3、M4，openai M3：装载登记统一 | 后台和同步路径共用一份登记 `fetches`：键是分片名，值带记录的 czxid、“正在装/已装好”、装好的对象。谁登记成功谁装（`acquire()`）。装载由守卫 `FetchGuard` 持有：装好时在锁内把登记改成“已装好”（没有“既不在装也没装好”的空窗）；任务没跑就被撤（断线、停表时执行器删掉排队任务）或装载失败时，守卫析构删掉登记并唤醒等待者。分区切换成功后删掉这批登记（同步路径用过的也删，不再占着对象挡删除链）；切换延后、分区暂时没读一致时保留已装好的，不再整分区清空；名字相同但 czxid 不同的旧对象丢掉。`stop()` 清掉已装好的登记。 | `ProfileEvents.cpp:1415`（`SharedMergeTreeFetchDeduplicated`：“already being fetched by another thread”） |
| openai M1：锁范围 | 去掉 `catch_up_mutex`。只剩两把短锁：`fetches_mutex`（登记）和 `switch_mutex`（一个分区的 `isSame` 核对加切换）；装载本身不持锁 | — |
| agy M2：返回值契约 | `scheduleDataProcessingJob()` 只在真的交给执行器任务（装载或合并）时返回 true；只切换、没交任务时返回 false，由调度器退避后再来 | `BackgroundJobsAssignee.cpp:172、182-183` |
| agy M5：TOO_MANY_PARTS | 分片数和大小取同一个分区：先按虚拟分片找出活跃记录最多的分区，再加总本地这个分区活跃分片的大小 | 基类 `MergeTreeData::getMaxPartsCountAndSizeForPartitionWithState`（`MergeTreeData.cpp:7650`）的语义 |
| agy M6：事件 | `SharedMergeTreeScheduleDataProcessingJob`、`...NothingToScheduled`、`...Microseconds` 记在 `scheduleDataProcessingJob()` 一处，同时覆盖装载和合并；遇到别的线程正在装的同名分片记 `SharedMergeTreeFetchDeduplicated` | `ProfileEvents.cpp:1401-1415` |
| openai M2：旧 `_transactions` 路径迁移 | 按裁定不做。理由：分支从没部署，旧路径的记录只在测试环境里；测试环境清掉旧节点即可 | — |

新增回归 `test/fix-batch/fix1_test.sh`（接在 `run_all.sh` 第 5 步之后；s2 拉取线程池设为 1）：
1. 断线时有装载在途：冻结 Keeper 12 秒再恢复，s2 拿全 300 个分片，没有残留登记；`FetchDeduplicated` 计数增加。
2. 停表时有装载在途：`DETACH`、`ATTACH` 后同上。
3. 只切换、不交任务的调度轮：之后调度仍在继续（`ScheduleDataProcessingJob`、`NothingToScheduled` 都在增加），后来的分片能到，合并后旧分片被忘掉。
4. `SYSTEM SYNC REPLICA` 和后台同时装同一批分片（10 轮，每轮 4 个分片，每批装 1 个）：每条记录只有一个本地分片，没有残留登记；合并后 s2 忘掉旧分片，outdated、condemned 记录都被清掉。
5. 单分区高频写入（约 300 次写，每次间隔 0.05 秒）：写入期间 s2 行数持续增加（47 → 82 → 117），写完追平。
6. TOO_MANY_PARTS：分区 1 有一个 8 MB 的分片，分区 0 有 5 个小分片；第 6 次写分区 0 在 s1、s2 都被拒（报 “5 with average size of 486.00 B”）。

测试的局限（如实写）：
- “排队中、还没跑就被撤”的任务很难在测试里造出来：拉取执行器的任务上限等于线程数（`Context.cpp:8747-8751`），任务几乎一交就开始跑。回归 1、2 覆盖的是在途装载被断线、停表打断；排队任务被撤的路径靠守卫析构，只核了代码。
- 回归 4 里同步路径是否正好碰上后台在装或已装好的分片，取决于时序，测试没有直接观察到“复用”这一步，只验证了结果（没有重复分片、删除链不被挡）。

全量重跑（同一个最终二进制，北京时间 2026-12-17 约 12:39–12:55；构建机时钟 CET 05:39–05:55）：
- 第 1 步盘层：delay0 2 项、disk 31 项、sessmoved 6 项、review1 23 项全过；stateless 跑 158 个，Keeper 盘过 155、对照过 155，只在 Keeper 盘失败的 0 个。
- 第 2 步 `step2-20261217-054353` 112 项、第 3 步 `...-054612` 39 项、第 4 步 `...-054637` 72 项、第 5 步 `...-054823` 58 项、本轮回归 `...-055147` 28 项，全过；各步 LOGICAL_ERROR 0 次；没有崩溃；服务器已停。

## 七、第 2 轮外审处理（北京时间 2026-12-17）

依据 `docs/review-agy-fix-2.md`（放行，附建议 S1–S4）、`docs/review-openai-fix-1.md`（第 2 轮内容，不放行 1 项）。只改了 `SharedMergeTreePartsUpdater.{h,cpp}`。

| 条 | 改法 | 出处 |
|---|---|---|
| openai M1：旧计划清掉新实例已装好的分片 | 计划按快照顺序编号（取快照和编号在同一把锁里）。登记记下“要过它的最新计划号”，每次 `acquire()` 都更新。收尾只清“没装在途、最新计划号比本计划小、所在分区本轮读一致”的已装登记。新实例的登记由更新的计划要过，号更大，旧计划清不掉。另外，旧计划在 `acquire()` 里遇到同名、但记录 czxid 更新的登记，返回“过时”，不删也不替换；同步路径遇到过时就把这个分区留给下一轮 | 外审原文建议“按 name+record_czxid，或计划自己的代号核对” |
| agy S1：池满 | `scheduleFetchTask()` 返回 false 后，本轮不再交新任务（后面的分区照样扫，装齐的照样切换）；不交任务的分片不登记。`SharedMergeTreeSelectPartsForFullFetchParts` 只在任务真正入队后计数 | `review-agy-fix-2.md` S1 |
| agy S2：同步等待能退出 | 每次醒来查表是否在关停（`shutdown_called`）、查询是否被取消（`checkTimeLimit()`），是就抛 `ABORTED` 直接退出，不再当成装载失败往下走 | RMT `waitForReplicaToProcessLogEntry` 的同类写法（`StorageReplicatedMergeTree.cpp:7815-7835`） |
| agy S3：守卫移入任务 | 任务 lambda 用 `std::move` 拿守卫 | `review-agy-fix-2.md` S3 |

新增回归（`fix1_test.sh` 第 7 节）：s2 每批装 4 个，一边循环跑 `SYSTEM SYNC REPLICA`。s1 做 8 轮：写 30 个分片，在 Keeper 里删掉整个分区（含块号），再写 30 个同名分片（新实例）。检查四项：s2 最后和 s1 一样，只有最后一个实例的 30 个分片；没有残留登记；后台装载次数不超过 480（8 轮 × 每轮两个实例 × 30 个分片记录）。如果旧计划清掉新实例已装好的分片，同一实例会被装两次。

测试的局限（如实写）：
- 第 7 节靠并发去碰“旧计划收尾时新实例已装好”这个时序，没有官方失败点能把旧计划卡在中间，所以不保证每次都碰上。这次后台装了 305 次，没超过 480。
- agy S2 的“取消正在等后台装载的 SYNC”没有写回归：没有官方办法把后台装载卡住，只核了代码。

结果：第 1 步这轮没跑，因为本轮没碰盘层（第 1 步测的就是盘层），二进制只多了更新器的改动。第 2–5 步和 `fix1_test.sh` 用同一个最终二进制重跑（北京时间 2026-12-17 约 13:06–13:17；构建机时钟 CET 06:06–06:17）：第 2 步 `step2-20261217-060616` 112 项、第 3 步 `...-060759` 39 项、第 4 步 `...-060824` 72 项、第 5 步 `...-061012` 58 项、`fix1_test.sh` `...-061401` 33 项，全过。第 2、3、5 步的日志里 LOGICAL_ERROR 0 次（第 4 步的测试不查这一项）。没有崩溃，服务器已停。第 7 节这次后台装了 310 次。
