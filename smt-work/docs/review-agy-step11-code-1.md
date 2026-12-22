# 第 11 步（第 1 轮）代码审查意见

- **审查对象**：`ClickHouse-official`（分支 `smt-official`，基于 `cc66fff73` 的未提交改动；24 个修改文件 + 2 个新增文件 `SharedMergeTreePartsUpdateLeader.{h,cpp}`，共 +2012/-252 行）
- **对照文档**：`docs/2026-12-18-step11-leader-report.md`、`docs/review-agy-step11-plan-1.md`、`docs/review-openai-step11-plan-1.md`
- **结论**：**不放行**

本轮已按两家计划审查落地了大部分框架（D1 统一端点容器与公共 HTTP helper、D2 ReplicaSet 后台刷新与全局聚合指标、D3 方式 B 配额拆分、官方文件仅改 `Context.{h,cpp}`），但审查发现 **7 处必须改的实质性正确性/安全性/并发缺陷**，涵盖对端拉取污染盘元数据缓存、会话池双会话撕裂与启动标志遗漏、Leader 世代整数溢出与僵尸槽位、Follower 快照单调性与回退逻辑、提示缓存负缓存穿透与无界反序列化、端点违背纯内存承诺及 `ReplicaMetricsRegistry` 关停竞态。

---

## 一、代码逻辑漏洞、边界、并发与异常

### 必须改

#### M1. 对端拉取向 `MetadataStorageFromKeeperCache` 注入伪造的 `inline_data` 记录，破坏盘元数据语义
- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:705-736`
  - `src/Storages/StorageSharedMergeTree.cpp:1666-1686, 1703-1707`
  - `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:459-472, 528-558`
- **问题**：
  1. `SharedMergeTreeDataPartsFetchEndpoint::processQuery` 读出非 `.bin`/`.mrk*` 文件的内容后，**伪造了一条 `DiskObjectStorageMetadata` 记录**（`record.inline_data = content; record.ref_count = 1; record.objects = {}`），套上真实 Keeper 节点的 `file.stat` 发给接收端；接收端 `tryFetchPartMetadataFromPeers` 将其直接写入 `MetadataStorageFromKeeperCache`，随后 `loadSharedPartObject` 因 `metadata_cache_updated == true` 跳过 `updateCache`。
  2. `MetadataStorageFromKeeper::getStorageObjects`（`:555`）、`getHardlinkCount`（`:528`）、`readFileToString`（`:533`）、`getSerializedMetadata`（`:543`）全部经 `readRecord -> readNode -> cache.getNode()` 读取。被注入假记录后：
     - 原本存于 S3 或硬链接（`link:...`）的文件在缓存里丢失了 `objects` 和真实 `ref_count`，导致 `getStorageObjects()` 返回空、`DiskObjectStorageTransaction::copyFile`（`DiskObjectStorageTransaction.cpp:560` 先查 `readInlineDataToString`）在 `FREEZE`/`BACKUP`/`MOVE` 时误按 inline 文件处理、以及 `DataPartStorageOnDiskFull` 统计/校验失真；
     - 因缓存条目挂着真实 Keeper `stat`，本机若再作为 `SharedMergeTreeMetadataCacheHintEndpoint` 发送方执行 `exportCacheSubtree`，会把这些**伪造的 inline 记录（且缺少所有 `.bin`/`.mrk*` 和 `children` 列表）**当作“真实 Keeper 元数据 hint”二次扩散到其他副本；
     - 发送端 `disk->readFile()`（`:720-721`）在冷缓存时反而替接收端去读 S3，且 `readStringUntilEOF` 在读取完整个文件进内存后才检查 `MAX_PART_FETCH_FILE_BYTES`（`:728`），大索引文件有 OOM 风险。
- **改法**：
  - **`MetadataStorageFromKeeperCache` 严格只允许存未经篡改的真实 Keeper 节点原值**，严禁把伪造的 `DiskObjectStorageMetadata` 写进盘元数据缓存。
  - 若实现“对端拉取分片内存数据”（`shared_merge_tree_try_fetch_part_in_memory_data_from_replicas`），应直接从对端已加载的 `IMergeTreeDataPart` 内存元数据导出，或在接收端使用**独立于 `MetadataStorageFromKeeperCache` 的只读内容缓存**（仅用于打开分片时读取小元数据文件内容，绝不进入 `readRecord`/`getStorageObjects`/`exportCacheSubtree`）；同时检查文件大小应先 `disk->getFileSize` 再读，避免先读后丢。

#### M2. 会话池双会话撕裂（主会话拿锁/激活 vs 池会话提交/fence），且 `Context` 漏接 `setServerCompletelyStarted()` 与槽位泄漏
- **位置**：
  - `src/Interpreters/Context.cpp:6273-6322, 8646-8667`
  - `src/Storages/StorageSharedMergeTree.cpp:308-357`
  - `src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:204, 241, 279, 354, 402, 586, 708`
  - `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:361, 402`
  - `src/Storages/SharedMergeTree/SharedMergeTreeSinkPatch.cpp:268, 340`
- **问题**：
  1. **跨会话撕裂**：目前 `StorageSharedMergeTree` 把一张表拆成两套会话——表主会话（`getZooKeeper()`）持有 `is_active`、watch、拿号临时锁（`PartitionCommands` `:354/:586`）、合并意图，而 `getCommitZooKeeper()` 取池会话去发提交 multi（带 `check_session_valid = true`，检查的是 `/clickhouse/sessions/pool_<slot>/...`）。
     - 当池会话过期时，`onCommitSessionChanged()`（`StorageSharedMergeTree.cpp:308-325`）把 `replica_set`、`mutations`、`applied_alter_partition_version`、`disk->dropCache()` 全清了，却不触发 `RestartingThread` 重新激活，主会话仍挂着 `is_active` 与旧 watch；反过来主会话过期时，池会话仍存活，`check_session_valid` 依然能过。
     - `SharedMergeTreeSinkPatch.cpp:268, 340` 未接入 `getCommitZooKeeper()`，与其他写入/提交路径不一致。
  2. **`setServerCompletelyStarted()` 漏接**：`Context.cpp:6311` 首次创建池槽位时**未调用** `if (isServerCompletelyStarted()) slot.zookeeper->setServerCompletelyStarted();`（仅在 `expired()` 重建分支 `:6318-6319` 调了），且 `Context::setServerCompletelyStarted()`（`:8646-8660`）**未遍历 `shared->zookeeper_pool`**。服务器启动前后首次创建的池会话永远收不到 `setServerCompletelyStarted()`。
  3. **槽位映射无界泄漏**：`Context.cpp:6288-6295` 的 `zookeeper_pool_assignments` 按表 `zookeeper_path` 只增不删，长期 CREATE/DROP TABLE 会无限占用内存。
- **改法**：
  - 对齐官方设置语义（`MergeTreeSettings.cpp:1552-1554`：“SharedMergeTree uses one of server-level pooled ZooKeeper sessions”）：**整张表统一绑定一个池会话**（开启时 `setZooKeeper()` / `getZooKeeperAfterFence()` 直接从池取会话，删掉劈裂的 `getCommitZooKeeper*` / `onCommitSessionChanged`），池会话过期由 `RestartingThread` 走统一只读→重连→清缓存→全量同步恢复，所有临时锁、意图、`is_active` 与提交 multi 同属一个会话和同一套 fence。
  - `Context.cpp` 补齐两处 `setServerCompletelyStarted()`，并将槽位映射改为确定性哈希 `std::hash<String>{}(key) % max_connections`（或支持表销毁解绑），消除 map 泄漏。

#### M3. `SharedMergeTreePartsUpdateLeader`：世代乘法溢出、异常留僵尸槽位、`replica_generation` 变更后长期拒服、无锁读 `started`
- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.h:101`
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdateLeader.cpp:138-140, 336, 352-375, 547-554, 584`
- **问题**：
  1. **64 位有符号整数溢出（UB + 碰撞）**：`makeGeneration`（`.h:101`）为 `stat.czxid * 1000000 + stat.version`。Keeper 真实 `zxid = (epoch << 32) | counter`，epoch ≥ 2147 即发生 `int64_t` 有符号溢出（UB）；且 `version >= 1000000` 会与 `czxid + 1` 碰撞。
  2. **异常后制造永久僵尸 leader 槽位**：`run()`（`:371-375`）遇任意瞬时异常即 `resetState(/*release_node=*/ false)` 清空本地 `node_path` 和 `generation`，但 Keeper 里的临时节点仍在且会话未过期。下轮 `update()` 以为 `my_generation == 0`：若本 AZ 已被这个孤儿节点占满则直接 `return false`；若未满则 `:572` 再建一个重复节点，随即 `:609` 被 `seen_replicas` 去重淘汰删掉新节点，**老孤儿节点永久占着 leader 槽位且本机 `generation == 0` 拒绝所有 follower 请求**。
  3. **`replica_generation` 更新后长期拒服**：`:547-554` `set()` 刷新节点版本并更新 `generation` 后，**未重置 `serving = false` 和 `snapshot`**，导致 `run()` `:356` 的 `became_leader` 为 `false` 不触发重读，而 `getSnapshot()` `:228` 因 `snapshot->generation != generation` 一直返回 `nullptr`，空闲表最长拒服 `idle_parts_update_seconds`（3600s）。
  4. **其他并发/边界**：
     - `:336` `scheduleNext()` 无锁读 `bool started`（与 `stop()` 锁内写 `started = false` 数据竞争）；
     - `:363` `became_leader` 在 leader 选主线程内直接调 `updateFromKeeper(/*force=*/ false)`，会同步跑 Stage 2 分片加载阻塞选主线程，且受 `update_blocker` 影响；应仅调用 `pullVirtualPartsDirect()` 刷新 Stage 1 视图（或触发 `parts_updater`）；
     - `:584` 建节点后复查全局名额复用了 `:416` 的旧 `zones`，并发新增的 AZ 会被漏掉，应重列 `root`；
     - `:138-139` `stop()` 应在 `task->deactivate()` 之前先 `snapshot_cv.notify_all()`。
- **改法**：世代改用 `{int64_t czxid; Int32 version;}` 双字段结构；`run()` 异常仅在 `zookeeper->expired()` 时清本地状态（并在 `update()` 扫描时认领或清理自有 `ephemeralOwner` 的已有节点）；`replica_generation` 更新同步清空 `serving`/`snapshot`；`started` 改 `std::atomic<bool>`；修正 `:363`/`:584`/`:138`。

#### M4. `PartsUpdater` / `VirtualParts::applyLeaderSnapshot`：失败路径未回退直读 Keeper、`isNewer` 漏比 `mzxid`、`alter_partition_version` 可倒退、并发新增分区漏检
- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:317-321, 330-331, 371-375`
  - `src/Storages/SharedMergeTree/VirtualParts.cpp:11-17, 77-135`
- **问题**：
  1. **未回退直读 Keeper**：`SharedMergeTreePartsUpdater.cpp:317-321`（`!response.complete`）、`:330-331`（`view_zxid < local_complete`）、`:371-372`（`missing_existing`）直接 `return false;` 跳过第 405 行的直读 Keeper 回退逻辑，且未递增 `SharedMergeTreeVirtualPartsUpdatesPeerNotFound`，在 leader 视图落后或 `missing_existing` 时会反复空转 50ms 重试问同一个 leader 而不回退 Keeper。
  2. **五元组漏比 `mzxid`**：`VirtualParts::applyLeaderSnapshot`（`:97`）调 `isNewer()`（`:11-17`），但 `isNewer()` 只比 `(czxid, version, cversion, pzxid)` 没比 `mzxid`，与 `:112-114` 的五元组检查不一致。
  3. **`alter_partition_version` 可倒退**：`VirtualParts.cpp:133` 直接 `alter_partition_version = alter_version;`。当 `view_zxid == listing_zxid` 通过 `:82` 检查、但 leader 持有的 `alter_partition_version` 较旧时，会把本地已确认的 `alter_partition_version` 倒退；应在 `:82` 校验 `alter_version < alter_partition_version` 即拒绝快照，且赋值取 `std::max`。
  4. **锁外 `absent` 列表与锁内并发新增分区竞态**：`PartsUpdater.cpp:347-374` 先锁外读 `local_snapshot` 查 `exists`，再进 `applyLeaderSnapshot` 锁。若其间并发直读往 `virtual_parts` 新增了分区 `P_new`（既不在 `new_partitions` 也不在 `confirmed_absent`），`:127` `incomplete.clear()` 并提升 `listing_round` 后，`P_new` 的 `verified_round` 停留在旧轮次。应在 `applyLeaderSnapshot` 锁内确认 `partitions` 中所有不在 `new_partitions` 的分区均在 `confirmed_absent` 中，否则返回 `false` 回退。

#### M5. `MetadataStorageFromKeeperCache`：负缓存可被 hint 穿透、`deserializeDescription` 无界 OOM、`putChildrenFromHint` 无单调性、`invalidated_paths` 驱逐可复活已删路径
- **位置**：
  - `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp:56-70, 121-150, 177-186, 355-402`
- **问题**：
  1. **负缓存被 hint 写入**：`putNodeFromHint`（`:121-150`）把 `if (!node.data.has_value()) return false;` 错写进了 `if (it != nodes.end())` 分支内部！当 `path` 不在 `nodes` 中时，负缓存（`!node.data`）直接穿透写入 `nodes[path]`，与注释及设计承诺相反。
  2. **无界反序列化 OOM**：`deserializeDescription`（`:388-399`）仅限制了 `nodes` 数量（`MAX_NODES`），对 `children_count` 和 `names_count` **完全没有上限检查**，直接 `reserve(children_count)` / `Strings names(names_count)`（`deserialize` `:312-318` 同理）。
  3. **`putChildrenFromHint` 无任何版本/单调性校验**：`:177-186` 无条件覆盖已有 `children[path]`，迟到的旧目录列表 hint 可覆盖本机刚从 Keeper 读到的新目录列表。
  4. **`invalidated_paths` 驱逐破坏安全语义 + O(N) 持锁扫描**：`:56-70` 用未去重的 `std::vector<String>` 存失效路径，满 `MAX_LISTS` 时直接丢弃前一半老失效标记（老删除路径可被迟到 hint 复活），且每次 `putNodeFromHint` 持全局锁做 O(N) 前缀线性扫描。
- **改法**：把 `!node.data.has_value()` 检查挪到 `nodes.find` 之前；给 `children_count`/`names_count` 加合理上限；`putChildrenFromHint` 仅允许写入尚无缓存条目（或随目录节点 `(czxid, cversion, pzxid)` 单调更新）的目录列表；`invalidated_paths` 改 `std::set<String>` 用 `upper_bound` 做去重 O(log N) 前缀检查，满上限时安全降级为 `clear()` + `hints_blocked = true` 而非丢弃失效记录。

#### M6. 提示/拉取端点违背“纯本机内存、不查 Keeper”承诺，且 `system.shared_merge_tree_fetches` 的 `source` 列失真
- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:423-490, 617-618, 672-673`
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:152-164`
- **问题**：
  1. `MetadataCacheHintEndpoint` 和 `DataPartsFetchEndpoint` 在 `processQuery` 中调用了 `replicaIsActive`（缓存未命中时 `fresh = true` 查 Keeper）和 `partRecordMatches`（本机视图未命中时直接 `zookeeper->tryGet` 查 Keeper）。当请求打到尚未同步该分片的 peer 时，不仅得不到数据，还凭空放大 Keeper 读压力，违背“纯内存回答、未命中即返回 `found=0`”原则。
  2. `SharedMergeTreePartsUpdater::getFetches()`（`:152-164`）没有记录每个 fetch 任务的实际来源，而是用 `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas || !storage.arePartsLoadedOnce()` 统一猜测。默认配置下 `..._on_startup = false`，启动期实际走 `"disk"` 也会被错误显示为 `"peer"`。
- **改法**：两个端点仅检查本机内存状态（本机 `virtual_parts` + 缓存的 `replica_set`），不回退查 Keeper；`Fetch` 结构体记录当前拉取实际来源，启动期判断应检查 `..._on_startup`。

#### M7. `SharedMergeTreeReplicaSet::read()` 在表关停后仍可能把幽灵表写回全局 `ReplicaMetricsRegistry`
- **位置**：
  - `src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp:161-164, 286-291`
  - `src/Storages/StorageSharedMergeTree.cpp:945-947`
- **问题**：`StorageSharedMergeTree::shutdown()` 先调 `replica_set.unregisterMetrics()`（`:946`），再调 `partialShutdown()`（`:947`，内部才 `replica_set.stop()`）。且 `read()` 在未加锁、未检查表是否已停止/已注销的情况下调用 `replicaMetricsRegistry().report(this, ...)`（`:286`）。并发在途的 `run()` 或 `get()` 会在 `unregisterMetrics()` 之后把已关停的表重新插回全局 `tables` map，污染全服 `SharedMergeTree{Min,Max}*Replicas` 指标直到对象析构。
- **改法**：将 `replica_set.unregisterMetrics()` 挪到 `partialShutdown()` 之后，并在 `SharedMergeTreeReplicaSet` 内增加 `unregistered` 标志（受 `mutex` 保护），一旦注销则 `read()` 不再调用 `report()`。

---

### 建议

- **S1. 清理残留死代码与重复 include**：
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h:121` 声明了未定义也未调用的 `updateVirtualPartsFromLeader`；
  - `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:286, 319, 401` 存在无用的 `peer_applied_or_retry` 局部变量；
  - `src/Storages/SharedMergeTree/SharedMergeTreeReplicaSet.cpp:4-6` 重复 `#include <Storages/MergeTree/MergeTreeSettings.h>` 三次。
- **S2. 对端候选数量注释与代码对齐**：`StorageSharedMergeTree.cpp:1630-1636` 注释写 Rendezvous 模式取 top two，但代码设 `size_t limit = 0`（遍历全部活跃副本）。大集群下若某分片所有 peer 均未缓存，逐个 HTTP 尝试可能拉长延迟；建议在 Rendezvous/Coordinated 模式下给 `limit` 设合理上限（如 2 或 3），与注释一致。
- **S3. D3 配额拆分弹性借用**：`MergeCoordinator.cpp:529-645` 当前固定划出 `mutation_quota = max(1, target/5)` 和 `merge_quota = target - mutation_quota`，导致无变更时普通合并永远少 1/5 槽位、纯变更负载时变更只能用 1/5 槽位。建议保底配额不变，但在另一侧无候选任务时允许借用剩余空槽。
- **S4. `MetadataStorageFromKeeperCache::exportSubtree` 硬链接说明/处理**：`exportSubtree`（`MetadataStorageFromKeeperCache.cpp:234-262`）只导出 `part_path` 子树，经 `FREEZE`/`ATTACH`/`REPLACE` 产生硬链接的文件指向 `<root>/_links/<hash>` 不在子树内（接收端读时会单键回 Keeper，不影响正确性，但建议补充注释或按需连同缓存中的 `_links` 节点一并导出）。
- **S5. 补足测试缺口**：`test/step11-leader/step11_test.sh` 第 10 节仅重启表主会话（`SYSTEM RESTART REPLICA`），未覆盖池会话独立过期/重建、超 `max_zookeeper_pooled_connections` 多表共享槽位；也缺少“peer fetch 加载的分片再执行 `FREEZE` / `getStorageObjects` / 二次 hint”用例（若测了会直接暴露 M1）以及“leader `replica_generation` 变化或 `run()` 瞬时异常后仍可服务”用例（会直接暴露 M3）。

---

## 二、官方做法接续 vs 自造结构审查

### 1. 官方文件改动核查（`git diff --stat`）
本轮**仅修改 2 个官方文件**，范围克制：
- `src/Interpreters/Context.h`（+9 行）：新增 `Context::PooledZooKeeper` 与 `getPooledZooKeeper(const String & key)`。
- `src/Interpreters/Context.cpp`（+73 行）：接入官方设置 `ServerSetting::max_zookeeper_pooled_connections`（`ServerSettings.cpp:1553`），在 `ContextSharedPart` 维护惰性池与 `shutdown` 释放。
- **偏离点（见 M2）**：官方 `MergeTreeSettings.cpp:1552-1554` 明确 `shared_merge_tree_use_zookeeper_connection_pool` 是让整张 SMT 表使用一个服务级池会话；本轮表层自造了 `getCommitZooKeeper()` / `getCommitZooKeeperAfterFence()` / `onCommitSessionChanged()`，把一张表人为拆成“主会话 + 提交池会话”两套会话，反而制造了比官方更复杂且不安全的跨会话 fence 问题。收归为“整张表绑定单个池会话”后，代码更简洁且完全贴合官方设置说明。

### 2. 新加 Keeper 节点格式、HTTP 接口与后台线程结构审查
- **Keeper 节点格式（`parts_update_leaders/<az>/leader-NNNNNN`）**：
  - 官方源码中仅可见设置（`MergeTreeSettings.cpp:1568-1586`：`shared_merge_tree_max_parts_update_leaders_{in_total,per_az}`、`shared_merge_tree_leader_update_period*`、`shared_merge_tree_read_virtual_parts_from_leader`）与事件（`ProfileEvents.cpp:1363, 1370-1375`），无闭源节点布局痕迹。代码与报告均已如实标注【推断】。
  - 利用官方 `PlacementInfo::PlacementInfo::instance().getAvailabilityZone()`（`SharedMergeTreePartsUpdateLeader.cpp:68`）取 AZ 是正确接续官方设施；但世代打包成 `czxid * 1000000 + version` 属于不安全的自造技巧（M3），应改为显式双字段 `(czxid, version)`。
- **HTTP 接口（3 个新端点 + D1 收口）**：
  - D1 抽出的 `postInterserverRequest()` 公共 helper 与 `StorageSharedMergeTree::interserver_endpoints` 统一容器结构清晰，对齐官方 `InterserverIOHandler` / `DataPartsExchange` 的注册与排空模式。
  - `SharedMergeTreePartsUpdateLeaderEndpoint`、`SharedMergeTreeMetadataCacheHintEndpoint`、`SharedMergeTreeDataPartsFetchEndpoint` 在官方开源代码无协议痕迹，报告已标注【推断】。其中 `MetadataCacheHintEndpoint` 复用官方 `IMetadataStorage::updateCacheFromSerializedDescription` 挂接点（`IMetadataStorage.h:350`）方向正确；但 `DataPartsFetchEndpoint` 借壳把伪造 `inline_data` 塞进 `MetadataStorageFromKeeperCache` 是**结构性错位**（M1），官方 `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas`（`MergeTreeSettings.cpp:1669-1676`）语义明确是“fetch part in memory data (like primary key, partition info and so on)”，不是伪造盘层元数据记录。
- **后台线程/任务模型**：
  - `SharedMergeTreePartsUpdateLeader` 与 `SharedMergeTreeReplicaSet` 均挂载到官方 `BackgroundSchedulePool`（非裸线程），与官方 `SharedMergeTreeReplicaSetUpdateTaskRuns`（`ProfileEvents.cpp:1397`）、`shared_merge_tree_replica_set_max_lifetime_seconds`（`MergeTreeSettings.cpp:1680-1683`，含 `0 -> [0, 200]ms` 特殊约定）和全局聚合指标 `SharedMergeTree{Min,Max}{Active,Inactive,}Replicas`（`CurrentMetrics.cpp:472-474`）语义吻合；只需修掉 M3（选主线程内别跑 Stage 2 加载）与 M7（关停注销顺序）。
- **官方事件/指标核对**：
  - 本轮接入的 `SharedMergeTreeVirtualPartsUpdates{ByLeader,FromPeer,FromPeerMicroseconds,PeerNotFound,LeaderFailedElection,LeaderSuccessfulElection}`、`SharedMergeTreeMetadataCacheHintLoadedFromCache`、`SharedMergeTreeDataPartsFetch{Attempt,FromPeer,FromPeerMicroseconds,FromS3}`、`SharedMergeTreeReplicaSetUpdateTaskRuns` 与 6 个 `SharedMergeTree{Min,Max}*Replicas` 指标全部与 `ProfileEvents.cpp` / `CurrentMetrics.cpp` 官方定义一致（未自造事件或指标名）。
