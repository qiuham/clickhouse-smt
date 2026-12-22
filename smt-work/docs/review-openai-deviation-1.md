# 第 0–4 步“是否偏离官方设计思路”整体审查

范围：`smt-official` 已提交的 `60f5e9eff^..9f02851e0`。对照了 RMT、MergeTree、`DataPartsExchange`、`Context`、盘层 `MetadataStorageFromDisk`，以及 `docs/official-sources/`、官方设置/事件/故障点/系统表和设计稿。只读审查，未改代码。

## 结论

**有 2 处结构性必须改，另有 8 处建议。** 不能因为“官方闭源文件不可见”就把自造生命周期和挂接位置当作私有实现：用户要求的是组织方式、使用方式也尽量保持官方形态。第 0–4 步的核心 Keeper 盘、表提交和虚拟分片大方向与官方痕迹一致；合并方式 A 的选择/执行也复用了官方 MergeTree 组件和 `BackgroundJobsAssignee`，没有发现需要推翻重做的核心协议。

## 必须改

### M1. 私有程序函数被放到 `src/Server/PrivatePrograms.cpp` 做统一 stub，偏离官方程序挂接位置

**位置**：第 0 步提交新增 `src/Server/PrivatePrograms.cpp`，定义 `mainEntryClickHouseSharedMergeTreeGarbageCleaner`、`mainEntryClickHouseClearZooKeeperLocks` 等函数，全部返回 not available；官方入口在 `programs/main.cpp:105,189` 的 `CLICKHOUSE_CLOUD` 私有程序分派，项目新增 `src/Server` 文件只是为了绕过 `programs/` 构建入口。

**官方怎么做**：`programs/main.cpp` 本身就是私有程序的统一入口；普通 ClickHouse 程序的 main、CMake 目标和 private program 目录都在 `programs/` 下。现有 `Server/` 不是私有程序的生命周期/构建边界。

**我们怎么做**：用 `src/Server/PrivatePrograms.cpp` 伪造四个入口，功能全部不可用；但设计稿第 4.4 已经把 `shared-merge-tree-garbage-cleaner` 当成崩溃孤儿的官方程序入口，`_transactions` 结果未知协议也把它作为后续回收边界。这个 stub 让“官方程序存在但永远不可用”，并把程序目录结构改成了服务器代码。

**建议改法**：在 `programs/` 的官方分派挂接最小私有目标/入口，未实现的程序才保留明确的 not-implemented；不要把程序入口搬到 `src/Server`。如果第 0–4 步暂时不实现 cleaner，至少让 stub 位于官方程序构建挂接点，后续实现不需要再搬文件。

**严重度：必须改。** 这不是功能细节，而是用户明确要求的官方目录树和挂接方式。

### M2. `StorageSharedMergeTree` 把多个官方后台职责组织成表内自有任务/队列，缺少官方应有的 Context/服务器级任务边界

**位置**：`src/Storages/StorageSharedMergeTree.{h,cpp}` 的 `merge_selecting_task`、`merger_mutator`、`claimed_merges`、`pending_intention_releases`、`running_merges`（第 4 步提交中约 `StorageSharedMergeTree.h:200–230,650–760,1135–1190`）；`SharedMergeTreeMergeSelectingTask` 自己通过 `storage.getContext()->getSchedulePool()->createTask(...)` 创建每表调度任务（`SharedMergeTreeMergeSelectingTask.cpp:217–263`）。

**官方怎么做**：
- 进程级任务由 `Context` 管理；`Context.cpp:5669–5846` 用 `callOnce` 建 schedule pool，并在 Context 析构时统一停止。
- RMT 的合并执行不是表里另造执行线程，而是 `MergeTreeData::background_operations_assignee` → `Context::getMergeMutateExecutor()`；`MergeTreeData.cpp:793,3797`、`BackgroundJobsAssignee.cpp:73,159` 是官方任务入口和停止路径。
- 当前官方 SMT 痕迹已经有服务器级 `PartsKillerThread`/`SnapshotCleanerThread` 的模式：`PartsKillerThread.cpp:46–112` 用 Context 全局注册表、服务器级池和生命周期；表只注册/注销，不自行拥有进程级线程。SMT 设置也明确有 `merge_selecting_sleep_ms`、合并任务池和 assignment 设置。

**我们怎么做**：选择任务按表创建 schedule task，合并领取队列放在表对象里，任务由表对象的 `partialShutdown()` 手工清空；`Context` 只提供已有通用 `getSchedulePool()`，没有把 SMT merge selection/claim 生命周期放入官方 Context 的相应服务边界。这个形态与官方服务器级清理线程不同，也让同一进程每张表都有一个选择任务和一套领取状态。

**建议改法**：不应再在表里发明第二套执行器；选择任务至少应纳入官方 SMT 的 Context 管理服务/注册表，统一按表登记、注销、等待任务退出；执行仍复用官方 `background_operations_assignee` 和 `getMergeMutateExecutor()`。如果官方私有源码确实证明 merge selector 是每表任务，可保留每表 selector，但应把它封装成与 `PartsKillerThread` 相同的 Context 管理生命周期，而不是让 `StorageSharedMergeTree` 独自拥有所有队列/停止语义。

**严重度：必须改。** 这正是“为了不改官方文件而在自家类里绕”的结构偏离；还会影响多表数量、停表并发和任务归属。第 5 步已出现的 `Context::getPartsKillerThread().registerTable()` 是更接近官方模式的现成参照，应该反过来统一第 4 步。

## 建议

### S1. 第 0 步的 `ContextCloud.cpp` 用异常 stub 补公共 Context API，属于“补齐编译接口”而不是 SMT 真实挂接

**位置**：`src/Interpreters/ContextCloud.cpp`，实现 `setSnapshotMountProvenanceToPersist`、`setVersionToWaitSharedCatalog`、`getStatelessWorkersProvider` 全部抛 `NOT_IMPLEMENTED`。

**官方痕迹**：这些方法属于 Cloud 组件的 Context API；`Context` 的同类服务（schedule pool、merge mutate executor、interserver handler）由 Context 持有并统一初始化/销毁，而不是每个调用点自己判断。

**判断**：第 0 步为让 `CLICKHOUSE_CLOUD=1` 的公开代码编过，补 Cloud-only API 本身有必要；但把多个不相关组件的 stub 聚合到一个 `ContextCloud.cpp`，会把“SMT 复刻”与 Shared Catalog/Stateless Worker 的缺失混成一层。建议后续把每个 Cloud-only API 按官方原文件/组件归位，或明确这是第 0 步构建适配桩，不让 SMT 代码依赖这些 stub。当前不是 SMT 功能偏离，列建议。

### S2. `MetadataStorageFromKeeper` 的缓存放在 Keeper metadata 实现内部，未复用已有 Cache wrapper 的边界

**位置**：`MetadataStorageFromKeeper.{h,cpp}` 内部 `MetadataStorageFromKeeperCache cache`、`readNode/readChildren/updateCache`；已有官方公开边界是 `MetadataStorageFromCacheObjectStorage` 与 `DiskObjectStorage::wrapWithCache`。

**官方怎么做**：普通 object-storage metadata 有 `MetadataStorageFromCacheObjectStorage` wrapper；`MetadataStorageFromDisk` 把 metadata、事务、对象回收分层，缓存不是把全部一致性协议再复制到具体 metadata backend。

**判断**：Keeper 的缓存需要额外的节点代次、完整目录、link 中心记录和负缓存，不能机械复用本地 wrapper；因此“内部缓存”有官方 SMT 痕迹和实际必要性，不列必须改。但 `MetadataStorageFromKeeperCache` 与已有 cache wrapper 同时存在两个缓存概念，需明确一个是 Keeper 节点视图缓存、另一个是对象存储缓存，避免重复失效和重复 startup。设计稿第 8 节已经有这条边界，代码应保留一处定义。

### S3. `_transactions`、死对象队列和硬链接/对象 refcount 是自造节点协议，但属于被官方挂接点迫使的私有实现，不应再增加同类节点

**位置**：`MetadataStorageFromKeeper` 的 `_transactions`、`KeeperBlobManager` 的 `_blob_manager/{links,refcount,dead}`。

**官方痕迹**：`DiskObjectStorageTransaction` 公共代码没有 `CLICKHOUSE_CLOUD` 分支，`s3_with_keeper` 集成测试明确 `use_fake_transaction=false`；公开 `IMetadataStorage`/`BlobKillerThread` 已有硬链接、死对象和 removal queue 接口。设计稿第 4.3、3.3 已解释这些节点是闭源层需要提供的证明/回收落点。

**判断**：这里不能简单说“复用官方现成节点”：官方公开代码没有可直接复用的 Keeper 物理协议，而普通 `commit()` 必须在结果未知时防止公共 D `undo()` 删除已提交对象。因此 `_transactions` 和中心链接记录是合理私有实现；建议只保证每个概念一处定义，不再叠加 proof pointer、另一个 commit id 或另一个死队列。

### S4. `tryCommit` 结果通过自定义 `MetaInKeeperCommitOutcome` 与 `first_additional_request_idx` 传回，整体方向对，但私有盘层承担了表层错误分类

**位置**：`MetadataStorageFromKeeperTransaction::commitImpl/tryCommit`；表层 `SharedMergeTreeSink`、merge task 依赖首条附加请求下标。

**官方怎么做**：公共 D 已有 `MetaInKeeperCommitOptions/Outcome`、`DiskCommitTransactionOptions.h` 的 `canRollbackBlobs`/`mayRetryCommit`，Keeper multi 错误按 response index 定位。SMT 设计稿第 5.3、4.2 也明确盘层只返回现有 outcome，不抛私有异常绕过 D。

**判断**：扩展 outcome 以携带首条附加请求位置符合挂接点；但 disk 层和每个表任务都自己解释“分片目录、意图、锁、桶”的失败下标，存在重复错误分类。建议保留盘层只标出“盘内/附加”边界，表层通过自有 `CommitResult` 统一解释意图/merge；不要再在盘层加 SMT-specific 语义。

### S5. `StorageSharedMergeTree` 在主对象中持有大量私有状态，类边界低于官方同类任务划分

**位置**：`StorageSharedMergeTree.h` 中 `PartRecord`、Keeper 操作、意图释放、合并领取队列、分区更新、状态系统表访问全部由 storage friend/成员直连。

**官方怎么做**：RMT 把队列、重启、merge/mutate task、parts updater、system table 分成对象；`StorageMergeTree` 保留数据和共享锁，任务通过公开/受控接口操作。SMT 也已有 `SharedMergeTreePartsUpdater`、`SharedMergeTreeMergeSelectingTask`、`SharedMergeTreeMergeMutateTask`，但 `StorageSharedMergeTree` 仍承担 intention release、active replica、PartRecord 序列化、合并队列和 system status。

**建议**：后续第 5–8 步继续前，把 Keeper table protocol（PartRecord/意图/来源锁/释放）抽到一个明确的协调对象，Storage 只暴露状态和原子操作；不要继续向 StorageSharedMergeTree 塞新协议。当前可先列建议，因私有实现尚在第 4 步骨架阶段。

### S6. 虚拟分片更新绕过自身缓存直接读 Keeper是官方设计要求，不是偏离；但 `VirtualParts` 与 PartsUpdater 的双重状态要保持单向关系

**位置**：`SharedMergeTreeMergeSelectingTask.cpp:87–105` 直接读候选分区；`SharedMergeTreePartsUpdater` 维护 `VirtualParts`；merge selector 不调用 updater 触发刷新。

**官方痕迹**：设计第 5.5、11.3 明确 merge predicate 的读取顺序：先复制本地虚拟分片、读 committing blocks，再直接读候选分区的 Keeper 最新记录；第 3 步也明确 `SYSTEM STOP VIRTUAL PARTS UPDATE` 时 merge 选择不能靠旧视图判定。

**判断**：这是正确的官方使用方式，不要为了“少读 Keeper”改回只用 VirtualParts。建议只让 selector 读取快照，不修改 updater 状态；目前已符合。

### S7. `StorageSystemReplicas.cpp` 和 `attachSystemTables.cpp` 的官方挂接很小，值得保留；但第 0 步 CMake/PrivatePrograms 是另一套边界

**位置**：`StorageSystemReplicas.cpp` SMT cast、`attachSystemTables.cpp` Cloud-only 注册、`registerStorageMergeTree.cpp` Cloud-only 注册、`src/CMakeLists.txt` Cloud object library。

**官方痕迹**：`StorageSystemReplicas.h`/`StatusRequestsPool.h` 已有 SMT 类型挂点；文档列出 SharedMergeTree 变体和 `system.virtual_parts`/`system.shared_merge_tree_fetches`；`CLICKHOUSE_CLOUD` 是官方 Cloud 条件边界。

**判断**：这些改动是“官方文件只补挂接点”的正确例子，不应把它们搬进 StorageSharedMergeTree 自己注册。`registerStorageMergeTree.cpp` 注册 Shared* 变体和复用 Replicated 参数/设置也符合官方文档“每个 MergeTree 变体都有 Shared analog”。列建议仅提醒 `config.h` include 位置和文档 syntax 要跟各变体参数保持一致；不构成必须改。

### S8. 设计稿第 6 节删除链的进程级线程边界必须跟当前官方形态统一

**位置**：设计稿第 6.3、6.4 曾经计划服务器级 PartsKiller/SnapshotCleaner；第 0–4 步提交本身还没有这两个类，但当前工作区后续实现已采用 `Context::getPartsKillerThread().registerTable()`。

**官方痕迹**：`PartsKillerThread.cpp:46–112` 的 Context-managed server-wide pool、注册/注销等待、`Context.cpp` 的 pool 生命周期；ServerSettings 的 `parts_kill_delay_period`、`snapshot_cleaner_period` 明确是服务器级设置。

**判断**：设计稿原先“第一个表创建进程级单例”是偏离，应该以当前 Context-managed 结构为准。第 5 步实施计划应改写为 Context 持有的服务器级线程，表只注册/注销，并等待 running job 完成；不能把第 4 步 merge selector 的表级任务误套到第 5 步清理线程，也不能在 StorageSharedMergeTree 内再建 singleton。**严重度：建议（第 5 步动手前必须修设计/结构）。**

## 自造名字/协议清单

以下不是一概判错，按“已有官方协议优先”处理：

| 自造项 | 判断 |
|---|---|
| `intention-<result>`、`locked_by`、`merged_by`、`attempt` | 官方源码没有公开字节格式，但设置/事件/设计痕迹证明这些语义需要私有节点；可保留，格式标推断。 |
| `MetaInKeeperCommitOutcome.first_additional_request_idx` | 是对公共 D 挂接的必要扩展；不要再造第二个结果类型。 |
| `VirtualParts` 四元组缓存和 `incomplete/listing_round` | 第 3 步的完整 stat/单调/两段更新需要；可保留，必须一处定义。 |
| `SharedMergeTreeMergeSelectingTask` / `MergeMutateTask` | 官方 SMT 闭源类的名字和层次有痕迹；复用 RMT 的 predicate、mutator、BackgroundJobsAssignee 是正确方向。 |
| `shared_merge_tree.disk`、`path_on_disk`、`_transactions`、`_blob_manager` | 设置/日志/设计和公共接口有依据；不是随意发明，但格式与值必须持续标推断。 |
| `UNKNOWN_STATUS_OF_INSERT` 用于合并 | 复用现有公开错误码比自造新码简单；日志中明确是 merge，避免业务层误解。 |
| `shared-merge-tree-garbage-cleaner` stub | 名字来自 `programs/main.cpp` 官方痕迹；当前不可用是阶段缺口，程序目录偏离见 M1。 |

## 最后结论

第 0–4 步的 Keeper atomic commit、主会话栅栏、虚拟分片两段更新、意图锁/接管/结果未知总体贴近官方设计；真正结构偏离集中在私有程序挂接和第 4 步选择任务的生命周期管理。先修 M1、M2，再继续第 5 步；其余按建议逐步收边界，不要为了形式上的“少改官方文件”继续在自有 Storage 类里堆 Context/服务器级职责。
