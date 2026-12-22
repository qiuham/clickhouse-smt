# 全项目逐行审查第 1 块（2026-12-20）

## 已通读范围

**已通读：**

- `src/Storages/StorageSharedMergeTree.h:1-581`；
- `src/Storages/StorageSharedMergeTree.cpp:1-2958`。

本块按文件顺序逐行通读，没有按关键词挑读。未编译、未修改代码。

## 结论

**必须改：0 条。**

本块没有发现新的确定性逻辑漏洞，也没有发现把 RMT 复制日志/队列、副本间数据拉取机制错误搬进 SMT 的阻塞问题。已登记的偏离（无状态 worker、后台 CHECK 线程、Packed、同步 STOP FETCHES 等）不在本块重复报。

## 逐项审查结果

### 1. 构造、Keeper 注册、共享目录：`StorageSharedMergeTree.cpp:173-693`

**方面 1：放行。**

- 构造函数先校验 default Keeper、UUID、单 Keeper metadata disk 和 table readonly 设置，再决定 CREATE/ATTACH 的 Keeper 行为；异常路径在 ATTACH 下保持 readonly，不创建共享目录。
- `createTableAndReplicaIfNotExist` 的建表 multi 同时建 metadata/columns/path_on_disk/父节点；根实例由 czxid 保护，冲突循环后才报 `REPLICA_ALREADY_EXISTS`。
- `loadReplicaFromKeeper` 对副本不存在、UUID/实例不匹配返回 readonly；Keeper 连接错误仍抛出，没有把未知错误静默当成空表。
- `checkTableStructure` 使用 `check_index_granularity=false`，符合官方 SharedMergeTree 允许每分片不同粒度的说明。
- `createReplica` 以表根 czxid 做 Check，并创建 replica metadata/version/creator_info；已有同 creator、未激活副本才复用。

**方面 2：官方依据。**

- `StorageReplicatedMergeTree::createReplica/loadReplicaFromKeeper/dropReplica` 是对应公开路径；Shared 的差异由 `path_on_disk`、虚拟 parts 和 Cloud 盘约束承载。
- Shared 引擎注册/`isSharedStorage`/`isSMTReadonlySetting` 证据见官方 Settings、registerStorageMergeTree Cloud 块及 `MergeTreeSettings.cpp`。

**方面 3：放行。**

没有把 RMT replication log/queue 引入建表和激活；所有副本共享同一 `path_on_disk`，本地目录不会随表 local path 删除。

### 2. 共享 session、metadata hint、peer metadata：`StorageSharedMergeTree.cpp:306-421, 1611-1860`

**方面 1：放行。**

- pooled session generation 变化时不把新 session 直接给写路径，而是通知 restarting thread，保持 readonly/恢复栅栏；
- metadata hint 和 peer metadata 都核 part czxid、metadata version、active replica generation；失败回退 Keeper/S3，不返回半成品；
- peer 文件内容使用 thread-local override，不污染 metadata cache；
- `switchSharedParts` 在一个内存 transaction/parts lock 内切换，异常时清理 PreActive，旧 Active 只标 Outdated，不删除共享对象。

**方面 2：官方依据。**

设置 `shared_merge_tree_use_metadata_hints_cache`、peer fetch 相关 settings/events、`ScopedFileContentOverrides` 的 Cloud 盘挂接和第 11 步官方痕迹一致。endpoint 报文格式是【推断】，但本块未发现调用契约不一致。

**方面 3：放行。**

peer fetch 传的是 metadata/index 文件，不是副本间搬运 S3 数据；真正 part 数据仍来自共享 S3/Keeper 盘，符合 SMT 共享存储逻辑。

### 3. parts 内存切换、读取和一致性：`StorageSharedMergeTree.cpp:1862-2059`

**方面 1：放行。**

- `switchSharedParts` 先把新增对象加入 working set，异常时逐个恢复 Temporary；再移除仍 Active 的旧 part，metadata cache 递归失效；
- `getStorageSnapshot` 拒绝首次 parts loading 未完成的查询；
- `read` 对 `select_sequential_consistency` 先同步共享水位，再本地读且禁用 parallel reading；普通并行副本路径保持 RMT 入口；
- missing distributed part 通过 Keeper record/czxid 和 FetchGuard 按需加载，失败统一 `NO_SUCH_DATA_PART`，不把部分数据交给查询；
- ActionLocks 只停相应路径：VirtualParts、PartsFetch、PartsMerge、Cleanup 等没有互相误停。

**方面 2：官方依据。**

`select_sequential_consistency`、parallel replicas、`NO_SUCH_DATA_PART` 是 RMT/官方 QueryPlan 公开路径；SMT 缺 part hook 是 Cloud 私有桩的推断补回。ProfileEvents 在 `ProfileEvents.cpp:1362-1434` 有对应定义并在本文件/PartsUpdater 使用。

**方面 3：放行。**

没有使用 RMT fetch queue；按需加载是 SMT 共享盘元数据/part updater 路径。parallel replica 仍读取共享 part 集合，不需要副本间复制数据。

### 4. shutdown、endpoint 生命周期、drop/rename：`StorageSharedMergeTree.cpp:938-1450`

**方面 1：放行。**

- startup 以 shared_ptr 持有 server-wide threads，首次激活等待期间停机则不登记；
- flush shutdown 先停 restarting thread、注销 server threads、阻止 endpoints、唤醒 mutation waiters；full shutdown 再 drain endpoints、partial shutdown、清理 blob-list 注册；
- endpoint remove 先从 handler 删除，再 cancel/drain running calls；
- drop 只在 Keeper 已确认不存在时短路；最后 replica 使用 dropped lock 和 expected path_on_disk 保护共享目录删除；
- `removeTableNodesFromZooKeeper` 在删除共享目录前核对 path_on_disk，Keeper multi 结果失败不伪装成功。

**方面 2：官方依据。**

RMT shutdown/endpoint drain/dropReplica/removeTableNodesFromZooKeeper 是直接对照；`ABORTED`/shared_ptr 是本项目 Cloud 生命周期适配。

**方面 3：放行。**

drop 只由最后共享 replica 删除共享对象，符合共享存储；没有按单副本 local path 直接删共享数据。

### 5. status、block numbers、part records、peer 选择：`StorageSharedMergeTree.cpp:1458-1680`

**方面 1：放行。**

- `getStatus` 对本副本 claimed/running merge 与虚拟 intention 分开计数；Keeper 失败写入 status exception；
- block number 创建同时维护 block_numbers/parts 父节点，patch partition 只建 block_numbers；
- part record 解析/序列化 metadata_version、locked_by、merged_by、attempt；
- peer candidates 核 active/host/本机排除，hint/fetch 在前后核 local record instance。

**方面 2：官方依据。**

block number/part record 结构是设计推断，依据 RMT block number 和官方 settings/events；shared-specific fields 无公开格式，报告已标推断。

**方面 3：放行。**

`getStatus().queue` 明确报告 claimed/running，不伪装 replication queue；虚拟 intention 作为 future parts，符合 SMT。

### 6. merge scheduling、intention 生命周期：`StorageSharedMergeTree.cpp:2037-2288`

**方面 1：放行。**

- `scheduleDataProcessingJob` 分离 updater catch-up 与 claimed merge；executor 满时把 intention 放回队列；
- `releaseIntention` 使用 intention czxid/version、source czxid/version 和 executor/generation 核对；冲突或 unknown 不按路径释放，交 retry；
- `retryPendingIntentionReleases` 重试并发/断线清理；
- `patchesReferencedByActiveMerges` 保护活跃 intention 引用的 patch。

**方面 2：官方依据。**

官方 failpoints `smt_merge_mutate_intention_freeze_in_destructor`、takeover failpoints、merge assignment events 均在 FailPoint/ProfileEvents 清单；意图格式和 release multi 是【推断】，但使用了 Keeper instance CAS。

**方面 3：放行。**

这部分用 Keeper intention 认领，不用复制日志；本副本队列只是本地执行缓存，不是 replication queue 真值。

### 7. OPTIMIZE、SYNC、CHECK、统计：`StorageSharedMergeTree.cpp:2290-2660`

**方面 1：放行。**

- OPTIMIZE refresh、FINAL 虚拟分区枚举、patch/drop-range 过滤、目标意图等待、确定未提交重选和 Unknown 不重试逻辑符合前述专项结论；
- CHECK 非 readonly 先 `updateFromKeeper(true)`，readonly 保留本机检查；任务强引用 part，逐 part 检查/错误聚合；
- CHECK 组件名补齐，故障点位置有明确【推断】说明；
- `getMaxPartsCountAndSizeForPartition` 的 virtual record helper 同时处理 drop range/patch/intention。

**方面 2：官方依据。**

RMT `OPTIMIZE`、`CHECK TABLE` 接口和 ProfileEvents `SharedMergeTreeVirtualPartsUpdatesForMergesOrStatus`/OPTIMIZE events 是依据；SMT intention/virtual parts 过滤是自身逻辑。

**方面 3：放行。**

不把 RMT pullLogs 当 SMT 真值；使用 `updateFromKeeper`/virtual parts/intention。CHECK 只读表不刷新是照 RMT 本地检查边界，不强加 Keeper 依赖。

### 8. Backup/Restore、ATTACH：`StorageSharedMergeTree.cpp:2712-2958`

**方面 1：放行。**

- metadata backup 失败照 RMT 记录并继续；
- `backupData` 有 parts_loaded_once guard、replicated coordination、unfinished mutation 过滤和 post task；
- restore lock 与共享 Keeper parts 非空检查 fail-closed；
- restore parts 复用统一 `attachSharedPart`，结果未知/临时目录生命周期由 ATTACH publish path 处理；
- `restore_broken_parts_as_detached` 走基类，已有专项测试；
- `attachRestoredParts` 源目录消失报 `CANNOT_RESTORE_TABLE`，不把 RESTORE 并发误判为普通 ATTACH 消费。

**方面 2：官方依据。**

RMT `backupData/restoreDataFromBackup/applyMetadataChangesToCreateQueryForBackup/attachRestoredParts` 是直接依据；SMT mutation entry、shared-view emptiness、统一 ATTACH helper 是必要私有适配。

**方面 3：放行。**

没有为 restore 另造一套 publish multi；backup coordination 仍用官方 replicated-table coordination，但对象/目录发布走 SMT shared disk transaction。

## 读过且没有新问题的函数清单

### `StorageSharedMergeTree.h`

类声明、状态字段、Keeper/session/parts updater、merge/mutation、partition commands、backup/restore、CHECK、DataValidationTasks、lifecycle 字段：`1-581`。

### `StorageSharedMergeTree.cpp`

- 构造/析构/设置/目录：`173-693`；
- metadata/session/peer/cache：`306-421, 1611-1860`；
- part load/switch/read/action locks：`1862-2059`；
- scheduling/intention/release：`2037-2288`；
- optimize/sync/check/part counters：`2290-2700`；
- backup/restore/attach：`2712-2958`；
- shutdown/endpoints/drop：`938-1450`；
- status/block numbers/part records：`1458-1680`。

## 最终回报

必须改：**0 条**。

一句话清单：本块逐行通读 `StorageSharedMergeTree.h:1-581` 和 `StorageSharedMergeTree.cpp:1-2958`，没有发现新的阻塞问题；官方挂接、SMT 共享存储/虚拟分片/intention 逻辑和 RMT 适配均无新增必须改项。