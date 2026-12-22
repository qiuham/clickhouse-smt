# 第 5–7 步整段偏离审查（2026-12-17）

范围：`smt-official` 提交 `4164dddd4..8a08884ad`，覆盖删除链、结构修正、协调合并、分区操作。依据只取官方源码（非 `SharedMergeTree/` 自写文件）、官方文档、测试、设置、事件、故障点和 `docs/official-sources/`。对照 `review-openai-deviation-{1,2,3}.md` 与 `docs/2026-12-16-deviation-fix-list.md`。

## 结论

没有发现需要推翻第 5–7 步的跨步结构性必须改项。第 0–4 步前轮列出的关键问题已经按清单收口：第二段拉取进 `scheduleDataProcessingJob`/`BackgroundJobsAssignee`，私有程序已归 `programs/`，锁定状态和析构收尾已补，`_transactions` 已按服务器和盘名分域，`getTableSharedID`、虚拟分片计数入口、盘层多读设置和服务器级清理生命周期已接上。

仍有 4 条建议。其中第 1 条是证明命名空间的生命周期约束，后 3 条是组织方式或性能边界，不阻挡本里程碑。

## 一、跨步逻辑和生命周期

### S1. `_transactions` 的 owner 仍靠每个 metadata 对象自律，未强制同一证明命名空间唯一

- **位置**：`MetadataStorageFromKeeper` 的 `transactions_path`、`pending_transactions` 和清理逻辑。
- **官方怎么做**：普通盘事务由一个 `MetadataStorageFromDisk`/事务对象管理；公共 `DiskObjectStorageTransaction::commit()` 的结果未知不能直接 `undo`（`DiskObjectStorageTransaction.cpp:665–678`）。Keeper 盘的证明目录是闭源补足点，证明集合必须和真实 Keeper 根、ServerUUID、盘命名空间绑定。
- **我们怎么做**：路径已细化为 `_transactions/<ServerUUID>/<escaped disk name>/`，pending 集合已从静态变量移到 `MetadataStorageFromKeeper` 实例。这解决了不同盘名互相清理的问题，但如果同一根、同一 ServerUUID、同一盘名被重复构造两个 metadata 实例，两个 pending 集合仍可能互相不知道。
- **建议改法**：在 metadata 工厂保证同一 `(Keeper 域、root、ServerUUID、盘名)` 只有一个 owner；或让同一命名空间共享一个小的 registry。不要再把证明放进第二套全局清理协议。
- **严重度：建议**。当前 ClickHouse 正常磁盘对象通常是单实例，尚未证明会触发；但这是此前 deviation-3 仍保留的边界，不能称为已完全封闭。

### S2. 停表、重启和服务器级清理的顺序已对齐，未发现跨步竞态

- **官方怎么做**：`Context` 持有服务器级后台线程，并在表停完后再停止这些线程；RMT/`BackgroundJobsAssignee` 在表生命周期结束时 `finish()`，执行器随后才退出（`Context.cpp:1100–1114`、`BackgroundJobsAssignee` 的官方生命周期）。
- **我们怎么做**：`StorageSharedMergeTree::flushAndPrepareForShutdown()` 先注销 PartsKiller/SnapshotCleaner 并等待当前表任务，再取消重启线程；`partialShutdown()` 停选择器、协调者、worker、ReduceBlockingParts，再 `background_operations_assignee.finish()`，最后停 PartsUpdater。重启激活时先完成 `parts_updater.updateFromKeeper(force=true)`，再允许写入和启动各任务（`SharedMergeTreeRestartingThread.cpp:133–140,151–163`）。
- **判断**：服务器级清理不会持有已注销表继续运行；重启期间也不会在虚拟分片完整视图前接收正常写入。此项保持“不改”。
- **严重度：不是必须改**。

### S3. `ReduceBlockingPartsTask` 与合并选择任务仍是两个表级任务，但职责边界已清楚

- **官方怎么做**：RMT 的选择任务可以按表注册；执行进入 `background_operations_assignee` 和官方 merge/mutate executor。删除和清理任务使用独立周期与 ActionLock，不应混进 merge selector。
- **我们怎么做**：ReduceBlockingPartsTask 只收尾 fake drop range，使用 `allow_reduce_blocking_parts_task`、`reduce_blocking_parts_sleep_ms` 和 `ActionLocks::ReduceBlockingParts`；合并选择只处理 intention，实际合并仍进 `BackgroundJobsAssignee`。范围收尾删除意图时不调用本副本的 `releaseIntention`，不进 merge selector 的待释放队列。
- **判断**：前轮“把清理职责塞进合并选择”的风险已消除。保留两个表级调度任务符合各自设置和事件的边界。
- **严重度：不是必须改**。

## 二、结构和官方挂接方式

### S4. `PartsKillerThread`/`SnapshotCleanerThread` 的实现文件是自有类，但挂接位置和生命周期已接续官方形态

- **官方怎么做**：官方痕迹给出服务器级线程、Context 延迟创建、按表注册/注销、独立 pool 和停机等待；设置包括 `parts_kill_delay_period`、`parts_killer_pool_size`、`snapshot_cleaner_period` 和对应 pool。
- **我们怎么做**：`Context` 持有两个线程对象，表只 `registerTable`/`unregisterTable`；线程内部按表收集记录，再把单分片任务投到自己的 pool；Context shutdown 在数据库表关闭后等待两者。实现类位于 `src/Storages/SharedMergeTree/PartsKillerThread.cpp`，但不是把线程塞进 Storage 或另建全局 singleton。
- **判断**：类本身属于闭源实现，不能要求在官方公开目录找到同名文件；使用方式已经贴合可见的官方事件、设置和 Context 形态。前轮“不在 Storage 内建 singleton”的修正保持合理。
- **严重度：不是必须改**。

### S5. 协调合并 HTTP 接口是私有协议，但没有证据表明应复用 `DataPartsExchange`

- **官方怎么做**：`DataPartsExchange` 面向分片文件/数据交换，有自己的 endpoint、认证和拉取协议；RMT 的任务执行仍由本表状态和官方执行器完成。公开源码没有 SharedMergeTree 协调分配的协议格式。
- **我们怎么做**：`SharedMergeTreeMergeCoordinatorEndpoint` 使用 interserver HTTP、认证、超时设置，传递 term、assignment、来源和结果；worker 每次请求后重新核 leader term，旧 term 的 assignment 丢弃；执行仍回到表内 intention/merge task。
- **建议改法**：保持该协议独立，不要把 leader assignment 硬塞进 `DataPartsExchange`。正式协议版本、字段和错误码应继续单独定义，并保留 term 栅栏。
- **严重度：不是必须改**。这是闭源协调层必需的协议，不是已有公开同类协议可以直接复用的地方。

### S6. `StorageSharedMergeTree` 仍承载较多协议入口，但本轮没有新一层自造执行器

- **官方怎么做**：RMT 的 Storage 也持有表级队列、锁和调度入口；真正执行交给 `BackgroundJobsAssignee`/executor，系统表通过受控 Storage API 读取。
- **我们怎么做**：分区命令、共享 ID、虚拟分片同步和任务触发仍由 Storage 入口完成；PartsUpdater、MergeCoordinator、MergeWorker、ReduceBlockingPartsTask、PartsRemover 已拆成独立对象，执行器和 Context 负责公共生命周期。
- **建议改法**：后续不要继续把新 Keeper 节点协议塞入 Storage；若第 8 步继续扩大变更/空分区清理，再抽独立协调对象。当前不能因为 Storage 是官方同类入口就要求大规模重构。
- **严重度：建议**。

### S7. 系统表和官方 Cloud 挂接已保持前轮修正，不再列偏离

- **官方怎么做**：Cloud 功能在官方文件的 `#if CLICKHOUSE_CLOUD` 挂接；系统表一表一对实现文件，并由 `attachSystemTables.cpp` 注册；遍历表用统一的 Context/Catalog 入口。
- **我们怎么做**：私有程序已移入 `programs/`；`virtual_parts`、`shared_merge_tree_fetches`、`outdated_parts`、`condemned_parts` 已拆分；`attachSystemTables.cpp` 只加 Cloud 注册；系统表通过 `forEachSharedMergeTree` 访问表。
- **判断**：前一轮 deviation-1 的私有程序路径问题已解决；前轮“系统表一表一对文件”的建议也已落实。此项不再保留。
- **严重度：不是必须改**。

## 三、前轮“不改”项复核

- **每表一个 merge selector**：继续不算偏离。官方 RMT `StorageReplicatedMergeTree.cpp:491–495` 本来就是每表 selector task；本轮选择和执行边界也已分开。
- **`_transactions` 证明**：继续不删。公共普通 `commit()` 的 `undo()` 契约和 `s3_with_keeper` 的真实调用链仍要求未知结果保留对象；盘层证明是必要私有补足。只需落实 S1 的同 namespace owner 约束。
- **虚拟分片 selector 直读候选 Keeper**：继续不算偏离。设计和第 3 步要求 predicate 读候选分区最新记录；不能为了缓存把选择建立在旧 VirtualParts 上。
- **ReplicaSet 每轮直读**：继续不列必须改。副本集合缓存有设置和事件依据，但强一致的接管、outdated 确认和结果判断不能先换成弱缓存；作为后续性能优化合理。
- **S3 写入冲突旧散列、S8 detached 覆盖校验、S1 大分区多读分批**：继续作为后续步骤/性能项，不把它们升级为本段结构性偏离。第 7 步已补特殊目录过滤，避免了最严重的 `ATTACH ALL` 错误。
- **OS4 旧版锁和 `smt_detach_part_replica_set_change_before_commit`**：继续不改。当前只有现代 `CommittingBlock` 锁；该故障点在官方公开树只有声明，没有调用语义，不能自造。

## 最终结论

第 5–7 步没有发现必须改的跨步生命周期或官方挂接偏离。官方可见的 Context、BackgroundJobsAssignee、RMT 表级 selector、服务器级清理、Cloud 注册和系统表拆分均已接续；协调 HTTP、Keeper 节点协议和盘层证明属于闭源缺口，当前没有公开官方实现可直接替代。保留 2 条边界建议：证明 namespace 必须保证唯一 owner；后续 Storage 不再继续堆新协议。