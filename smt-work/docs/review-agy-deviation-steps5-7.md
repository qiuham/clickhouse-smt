# 第 5–7 步整段偏离审查报告（`4164dddd4^..8a08884ad`）

- **审查范围**：`ClickHouse-official` 分支 `smt-official`，提交 `4164dddd4`（第 5 步删除链）、`acdfc48af`（第 0–4 步结构对齐修正）、`1cbd60abc`（第 6 步协调合并方式 B）、`8a08884ad`（第 7 步分区操作与删除范围）。
- **审查原则**：官方代码尽量不改、只用挂接点，前提是结构和使用方式与官方一致；官方依据只认开源官方源码（`SharedMergeTree/` 之外）、官方设置/事件/指标/故障点/测试与 `docs/official-sources/`。只读审查，未改动代码。
- **总评**：第 0–4 步的结构对齐修正（`acdfc48af`）整体保持良好，第 5–7 步的核心功能主干（`PartsKiller`/`SnapshotCleaner` 归入 `Context`、协调合并方式 B 与方式 A 共享选合并与 claim、`ReduceBlockingPartsTask` 后台收尾）方向正确。但跨步整合后暴露出 **5 处必须改**（4 处跨步逻辑/生命周期/并发结构问题 + 1 处越层直读盘 Keeper 且误用官方 `ONCE` 插入故障点）和 **6 处建议项**，建议在进入第 8 步（ALTER/Mutations）前先把 5 处“必须改”与表级 `ReplicaSet` 抽离落地。

---

## 一、逻辑上跨步的结构问题（生命周期、线程/任务模型、并发边界、停表/重启顺序、状态归属）

### L1：`Context` 关机顺序倒置且注销服务器级清理线程抛 `LOGICAL_ERROR` 中断表停机

- **位置**：`src/Interpreters/Context.cpp:1095-1115, 5798-5815`、`src/Storages/StorageSharedMergeTree.cpp:746-764, 801-813`
- **官方怎么做（出处）**：`src/Interpreters/Context.cpp:1074-1093` 在 `DatabaseCatalog::shutdown()` **之前**先停止所有 MergeTree 后台执行器（`merge_mutate_executor`、`fetch_executor`、`moves_executor`、`common_executor`）以及 `FileCache` 后台线程。官方注释明确说明原因：`DatabaseCatalog::shutdown()` 可能抛异常，若后台线程停在它之后会被跳过、滞留在 `GlobalThreadPool` 上导致关机死锁；且后台线程不得在 `DatabaseCatalog::shutdown()` 销毁表对象时并发访问表。
- **我们怎么做**：
  1. `ContextSharedPart::shutdown()` 将 `parts_killer_thread` 与 `snapshot_cleaner_thread` 的 `shutdown()` 放在 `DatabaseCatalog::shutdown()` **之后**（`Context.cpp:1100-1115`）。它们同样持有挂在 `GlobalThreadPool` 上的 `ThreadPool` 与 `BackgroundSchedulePool` 任务，一旦 `DatabaseCatalog::shutdown()` 抛异常，这两个线程永不停止。
  2. `Context::getPartsKillerThread()` / `getSnapshotCleanerThread()` 在 `shared_merge_tree_threads_shut_down == true` 时直接抛 `LOGICAL_ERROR`（`Context.cpp:5801-5802, 5811-5812`）。而 `StorageSharedMergeTree::flushAndPrepareForShutdown()`（`StorageSharedMergeTree.cpp:749-763`）先将 `shutdown_prepared_called` 置 `true`，再无条件调这两个 getter 注销表。任何晚于 `Context` 清理线程关闭才执行停表/析构的 `StorageSharedMergeTree`（如异常路径未关闭的表、被延迟释放的 `StoragePtr`），都会在第一个 `getPartsKillerThread()` 抛 `LOGICAL_ERROR` 中断，直接跳过 `snapshot_cleaner_thread.unregisterTable()`、`merges_blocker.cancelForever()`、`restarting_thread.shutdown(true)`，并在 `~StorageSharedMergeTree()` 里连带跳过 `partialShutdown()` 和两个 HTTP 端点注销。
- **建议改法**：
  1. 在 `ContextSharedPart::shutdown()` 中把 `parts_killer_thread` 与 `snapshot_cleaner_thread` 移至 `DatabaseCatalog::shutdown()` **之前**关闭（与官方 `merge_mutate_executor`、`FileCache` 对齐）；
  2. 在 `Context` 提供不抛异常的 `tryGetPartsKillerThread()` / `tryGetSnapshotCleanerThread()`（或 `unregisterTableFromSharedMergeTreeThreads(const StorageSharedMergeTree *)`），已停机时安全 no-op，不中断表停机链。
- **严重度**：**必须改**

---

### L2：`SharedMergeTreeServerThread::schedule()` 先释放 `table` 再 `finishRound()` 的自死锁隐患

- **位置**：`src/Storages/SharedMergeTree/PartsKillerThread.cpp:215-231`（对照 `PartsKillerThread.cpp:122-137`）
- **官方怎么做（出处）**：官方停表与析构契约（`src/Storages/StorageReplicatedMergeTree.cpp:6179-6195`）要求 `~Storage()` 调用 `shutdown(false)` 在任何线程触发都必须可安全返回，不能反过来阻塞等待当前线程自己后续的唤醒动作。
- **我们怎么做**：`PartsKillerThread.cpp:229-230` 在 `end_part` lambda 中先执行 `state->table.reset()`，再执行 `finishRound(key)`。此时线程并不持有 `tables_mutex`，但若 `state->table` 恰好持有该 `StorageSharedMergeTree` 的最后一个 `shared_ptr`（例如 L1 异常路径或其它提前从 catalog 摘除但未注销成功的路径），`state->table.reset()` 会在当前工作线程同步触发 `~StorageSharedMergeTree()` → `flushAndPrepareForShutdown()` → `unregisterTable(this)` → `round_finished.wait(lock, !running)`，原地等待**自己下一行才会调用的 `finishRound(key)`**，形成必然自死锁。
- **建议改法**：改为先移出表指针、再结束轮次、最后在作用域末尾释放表指针：
  ```cpp
  auto table = std::move(state->table);
  finishRound(key);
  // table 在此处离开作用域并（无锁）析构
  ```
- **严重度**：**必须改**

---

### L3：HTTP 端点摘除晚于 `partialShutdown()` 且注销步骤与 RMT 倒挂，异常路径可留悬垂引用

- **位置**：`src/Storages/StorageSharedMergeTree.cpp:746-764, 801-840, 876-890`、`src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:80-96, 240-248`
- **官方怎么做（出处）**：
  - `src/Server/InterserverIOHTTPHandler.cpp:99-103` 先从 `InterserverIOHandler` 取 endpoint，再取 `endpoint->rwlock` 读锁，再检 `endpoint->blocker.isCancelled()`；
  - `src/Storages/StorageReplicatedMergeTree.cpp:6166-6174` 注销端点时顺序为**先 `removeEndpointIfExists`**、再 `blocker.cancelForever()`、最后加 `endpoint->rwlock` 写锁排空在途请求；
  - `src/Storages/StorageReplicatedMergeTree.cpp:6057-6063` 在 `flushAndPrepareForShutdown()` 阶段就提前 `stopBeingLeader()` 并永久取消关键 blocker。
- **我们怎么做**：
  1. `unregisterOutdatedPartsEndpoint()` 与 `unregisterMergeCoordinatorEndpoint()` 先 `cancelForever()` + 等 `rwlock` 写锁，最后才 `removeEndpointIfExists()`，与 RMT 相反（写锁等待期间新请求仍会命中端点并抢 `rwlock`）。
  2. 第 5、6 步的两个端点均持有 `StorageSharedMergeTree & storage` 裸引用，却迟至 `shutdown()` 末尾（`partialShutdown()` **之后**）才注销；且 `flushAndPrepareForShutdown()` 既不停止 `merge_coordinator` 也不 `cancelForever()` 端点。若 `flushAndPrepareForShutdown()` 或 `partialShutdown()` 中途抛异常（例如 L1），`~StorageSharedMergeTree()` 吞掉异常继续析构成员，而两个端点仍留在全局 `InterserverIOHandler` 里指向已销毁的 `StorageSharedMergeTree`（悬垂引用 UAF）。
- **建议改法**：
  1. 两个 `unregister*Endpoint()` 改为 RMT 顺序（先 `removeEndpointIfExists`，再 `blocker.cancelForever()`，再 `unique_lock(endpoint->rwlock)`）；
  2. 在 `flushAndPrepareForShutdown()` 提前停止 `merge_coordinator` 并对已注册端点 `cancelForever()`；在 `shutdown()` 中先摘除并排空两个 HTTP 端点再做 `partialShutdown()`；在 `~StorageSharedMergeTree()` 末尾像 `background_operations_assignee.finish()` 一样幂等兜底调用两个 `unregister*Endpoint()`。
- **严重度**：**必须改**

---

### L4：第 6 步协调合并与第 7 步删除范围（`DropRange`）存在跨步并发缝隙

- **位置**：`src/Storages/SharedMergeTree/MergeCoordinator.cpp:410-445`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:396-429, 454-490`、`src/Storages/StorageSharedMergeTree.cpp:1784-1800`
- **官方怎么做（出处）**：`src/Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h` 与 `src/Storages/StorageReplicatedMergeTree.cpp:4404-4407`（`queue.isVirtualPart`）契约要求：虚拟分片中凡是被更大范围（包括 `isFakeDropRangePart()` 删除范围）覆盖的分片，都不得再被选入合并、抢占合并或被视为未分配后台操作。第 4 步方式 A 的 `SharedMergeTreeMergePredicate`（`SharedMergeTreeMergeSelectingTask.cpp:66-112`）通过 `ActiveDataPartSet::tryAdd()` 遵守了该契约。
- **我们怎么做**：
  1. 第 6 步 `MergeCoordinator::filter()`（`MergeCoordinator.cpp:414-444`）只遍历了 `intention-*`，**漏掉了 `isFakeDropRangePart()`**。第 7 步引入删除范围后，当分区刚被 `DROP PARTITION` 写入 drop range、第一段 `VirtualParts` 已刷新但本地 Active 尚未切换时，`filter()` 仍把已准备/未发送的合并判定为 `usable` 并继续下发。
  2. Worker 侧 `claimAssigned()`（`SharedMergeTreeMergeSelectingTask.cpp:396-429`）直接绕过 `SharedMergeTreeMergePredicate`，仅检查本地 Active 就调用 `claim()`；而 `claim()` 只校验 `parts/<p>` 的 `czxid` 和源分片 `locked_by`（drop range 既不改变 `parts/<p>` 的 `czxid`，也不给源分片加锁）。因此只要 `ReduceBlockingPartsTask` 还没来得及清完被覆盖记录（尤其 `SYSTEM STOP REDUCE BLOCKING PARTS` 或高负载延迟期间），**方式 B worker 可以对已被 DROP 的分片成功在 Keeper 创建新 `intention-*` 并锁源分片**，与 `ReduceBlockingPartsTask` 反复冲突，甚至在 `ReduceBlockingPartsTask` 暂停时完整执行并提交合并结果到已被删除的块号区间内。
  3. 同步遗漏：`StorageSharedMergeTree::partIsAssignedToBackgroundOperation()`（`StorageSharedMergeTree.cpp:1784-1800`）也只检查了 `intention-*`，未检查 `isFakeDropRangePart()`。
- **建议改法**：
  1. `MergeCoordinator::filter()` 同时收集 `virtual_parts` 中所有 `isFakeDropRangePart()`，源分片落入任意删除范围即判定不可用；
  2. `claimAssigned()`（或 `claim()` 内部）拒绝被 `virtual_parts` 中 `isFakeDropRangePart()` 覆盖的合并；并在 `claim()` 读取分区子节点或 `claimAssigned()` 前检查不存在覆盖结果/源分片的删除范围；
  3. `partIsAssignedToBackgroundOperation()` 同时覆盖 `intention-*` 与 `isFakeDropRangePart()`。
- **严重度**：**必须改**

---

### L5：`MergeWorker::run()` 未接入 `shared_merge_tree_activate_coordinated_merges_tasks`，破坏官方冷启动预热语义

- **位置**：`src/Storages/SharedMergeTree/MergeWorker.cpp:76-82`（对照 `src/Storages/MergeTree/MergeTreeSettings.cpp:2145-2149`、`src/Storages/SharedMergeTree/MergeCoordinator.cpp:136, 674-690`）
- **官方怎么做（出处）**：`src/Storages/MergeTree/MergeTreeSettings.cpp:2145-2149` 明确说明：`shared_merge_tree_activate_coordinated_merges_tasks` 在 `shared_merge_tree_enable_coordinated_merges = 0` 时仍激活协调合并任务，目的是 `populate merge coordinator statistics and help with cold start`。
- **我们怎么做**：`MergeCoordinator::runElection()` 检查了 `storage.isCoordinatedMergesTasksActivated()`（`enable || activate`），且 `MergeCoordinator::handleRequest()`（`:674-690`）已经正确实现了 `assigning == false` 时只登记 worker 槽位与运行数、不派发合并的逻辑；但 `MergeWorker::run()` 第 76 行只判断了 `shared_merge_tree_enable_coordinated_merges`，导致 `activate = 1, enable = 0` 时所有 worker 都不发请求，coordinator 的 `workers` 表永远为空，无法预热集群容量与负载统计。
- **建议改法**：将 `MergeWorker::run()` 第 76 行改为 `!storage.isCoordinatedMergesTasksActivated() || storage.is_readonly`（coordinator 在 `enable = 0` 时自然返回空 `assignments`，worker 只完成统计上报，不抢占任务）。
- **严重度**：**建议**

---

### L6：跨步状态归属持续膨胀——表级 `ReplicaSet` 仍未抽出，5 处独立直读 `replicas/`

- **位置**：`src/Storages/StorageSharedMergeTree.h:235-290`、`src/Storages/StorageSharedMergeTree.cpp:1126-1138, 1475-1488`、`src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:150-166`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:522-532`、`src/Storages/SharedMergeTree/MergeCoordinator.cpp:355-365`、`src/Storages/SharedMergeTree/SharedMergeTreePartsRemover.cpp:167`
- **官方怎么做（出处）**：官方在 `MergeTreeSettings.cpp:1680-1684`（`shared_merge_tree_replica_set_max_lifetime_seconds`）、`ProfileEvents.cpp:1397, 1432-1434`（`SharedMergeTreeReplicaSetUpdateTaskRuns`、`SharedMergeTreeReplicaSetUpdatesFromZooKeeper*`）和 `CurrentMetrics.cpp:469-474`（`SharedMergeTree{Max,Min}{Active,Inactive,}Replicas`）明确设计了**表级 `ReplicaSet` 缓存与后台更新任务**。前次偏离审查清单（`docs/2026-12-16-deviation-fix-list.md`）已将其排在“合并方式 B / leader 步”落地，并提示“`StorageSharedMergeTree` 别再塞新协议，后续抽协调对象”。
- **我们怎么做**：第 5、6、7 步完成后，表级 `ReplicaSet` 仍未建立；相反，已有 **5 处独立手写**列 `replicas/` + 批量 `exists(is_active)`（部分还加 `tryGet(host)`）的代码，同时 `StorageSharedMergeTree` 直接持有 9 个子任务/组件成员、9 个 `friend class` 以及 `claimed_merges` / `live_intentions` / `pending_intention_releases` 等零散状态锁。
- **建议改法**：在进入第 8 步（ALTER/Mutations，还会再增变更更新/执行组件）之前，抽出表级 `SharedMergeTreeReplicaSet`（维护 `replicas` 版本、`is_active` `czxid`、`host`、`flags`，接入官方设置与 ProfileEvents）供上述 5 处统一复用；并将 `claimed_merges` / `live_intentions` / `pending_intention_releases` 收口到独立合并意图管理对象中。
- **严重度**：**建议**

---

### L7：`ReduceBlockingPartsTask` 与分区命令/`PartsUpdater` 缺少主动触发，且多副本无错峰争用

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:591-612, 629-735`、`src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:48-86`、`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:417-481`
- **官方怎么做（出处）**：`MergeTreeSettings.cpp:1226, 1692` 设 `reduce_blocking_parts_sleep_ms = 5000` 为空闲轮询间隔，有新 blocking part（drop range）出现时应尽快被调度收尾，避免长期滞留 `block_numbers` 与被覆盖记录。
- **我们怎么做**：
  1. `DROP PARTITION` / `TRUNCATE` 提交 drop range 后，只唤醒了 `parts_updater` 与 `background_operations_assignee`，没有调用 `reduce_blocking_parts_task.trigger()`；`PartsUpdater` 首次观测到 drop range 时也不唤醒它。正常情况下每次 DROP/TRUNCATE 收尾平均要白等半个 `reduce_blocking_parts_sleep_ms`（最长达 5 秒）。
  2. 多副本同时运行时，所有副本的 `ReduceBlockingPartsTask` 无筛选地同时扫全部 `virtual_parts` 的所有 drop range 并竞争同一 Keeper multi，容易在批量 DROP 场景下制造不必要的 `ZBADVERSION` / `ZNONODE` 争用。
- **建议改法**：分区命令提交 drop range 后（以及 `PartsUpdater` 在 `makePlan()`/`switchPartition()` 检测到 drop range 时）调用 `reduce_blocking_parts_task.trigger()`；多副本下按 `partition_id` + 副本名做轻量错峰延迟或 rendezvous 优先排序。
- **严重度**：**建议**

---

### L8：`OutdatedPartsQuorumThread` 串行逐副本询问在慢/半失联副本下线性放大延迟

- **位置**：`src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.cpp:304-332`
- **官方怎么做（出处）**：`MergeTreeSettings.cpp:1593-1599` 给 interserver HTTP 设了 100ms 连接超时、10s 通信超时，目的是隔离单台异常副本；但该设计假设单台慢副本不会把所有 batch 串行拖死。
- **我们怎么做**：外层按 `outdated_parts/batch-*` 遍历、内层串行遍历 `*replicas` 同步调 HTTP。一旦某台 `is_active` 尚未过期的副本网络黑洞或响应慢，每个 batch 都会卡 10 秒，拖慢整张表所有 batch 的确认进度。
- **建议改法**：单轮内若某副本连接/请求超时失败，记录该副本本轮不可达并跳过后续 batch 对它的重复等待（或按副本聚合跨 batch 问题一次询问），改动极小且显著改善大表/多副本行为。
- **严重度**：**不是必须改**

---

## 二、结构偏离（自造组织/挂接/类划分/协议，或为少改官方文件而绕路）

### D1：`SharedMergeTreePartsRemover` 越过盘层抽象直读底层 Keeper，并误用官方插入故障点 `smt_insert_fake_hardware_error`

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsRemover.cpp:71-129, 331-351`
- **官方怎么做（出处）**：
  1. `src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h` 封装了盘层路径映射与目录遍历；表引擎不得绕过 `IMetadataStorage` 直接拼接盘的 Keeper 路径并用裸 `zookeeper->tryGet` 硬编码“空节点即目录”的盘私有布局。`docs/official-sources/web/62-github-parts-lifecycle-mutations.md:16-20`（PR #129752）也明确表明官方 `PartsKiller` 删分片走的是 part storage / disk metadata 抽象，而不是表层自己裸爬盘的 Keeper 节点。
  2. `src/Common/FailPoint.cpp:68` 与 `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:729-734` 明确显示：`smt_insert_fake_hardware_error` 是 **`ONCE` 型**故障点，挂在 `DiskObjectStorageTransaction::tryCommit()` 上用于插入/事务提交测试，并非 `PartsRemover` 的故障点。
- **我们怎么做**：
  1. 为绕开 `MetadataStorageFromKeeper::invalidateCache()` 不递归失效子树缓存的现状、`IMetadataStorage` 无无缓存遍历接口的限制，`SharedMergeTreePartsRemover.cpp:71-79` 复制了一遍 `keeperPathOfDisk()`，并在 `:90-129` 绕开盘层直接用裸 Keeper API 递归扫描分片目录、硬编码 `values[i].data.empty()` 判目录（一旦后续接入 `shared_merge_tree_use_blobs_list_for_parts` 或调整盘节点编码，表层代码将直接破损）。
  2. `SharedMergeTreePartsRemover.cpp:348-349` 在自己的 `send()` 里手动消费了 `FailPoints::smt_insert_fake_hardware_error`！由于它是全局 `ONCE` 故障点，后台 `PartsKillerThread` 在任何 INSERT 故障测试开启该故障点时都可能**抢先吞掉它**，造成测试偶发失灵或串味。
- **建议改法**：
  1. **立即移除** `SharedMergeTreePartsRemover.cpp:348-349` 对 `FailPoints::smt_insert_fake_hardware_error` 的误用；
  2. 将“无缓存列子树 / 分批删除目录”能力收敛回 `MetadataStorageFromKeeper`（或补齐 `MetadataStorageFromKeeper::invalidateCache()` 的子树清理并通过 `IMetadataStorage` 走标准接口），消除表层复制 `keeperPathOfDisk()` 与硬编码盘内部节点格式的越层耦合。
- **严重度**：**必须改**

---

### D2：`MetadataStorageFromKeeperTransaction` 自建第二套操作重放日志，与官方 `DiskObjectStorageTransaction` 职责重叠

- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h:277-295`、`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:918-936, 1167-1195, 1300-1370`（对照 `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:645-753`）
- **官方怎么做（出处）**：`src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:646-753` 已经维护了完整的 `operations_to_execute` 闭包队列，在 `tryCommit()` 失败时通过重建 `metadata_transaction` 并重放 `operations_to_execute` 来重试（`:705, 739`）；普通 `commit()`（`:647-678`）单次把 `operations_to_execute` 喂给 `metadata_transaction` 后直接调 `metadata_transaction->commit(NoCommitOptions{})`。
- **我们怎么做**：为了**完全不改**官方 `DiskObjectStorageTransaction.cpp` 而消化双副本并发 `FREEZE WITH NAME` 的 `ZBADVERSION`，第 7 步在私有类 `MetadataStorageFromKeeperTransaction` 内又维护了一套 16 方法的 `operations` 重放队列和 `replaying` 开关（`createDirectoryRecursive()` 还要手动开关 `replaying` 避免递归重复录制）。结果同一事务在两层各录一遍操作闭包，且后续若给 `IMetadataTransaction` 新增覆写方法（如 blob-list 或新操作）极易漏调 `recordOperation()`。
- **建议改法**：当前实现在第 7 步外审中已验证安全、短期可保留以维持“零修改 `DiskObjectStorageTransaction.cpp`”；建议在 `MetadataStorageFromKeeperTransaction` 类注释与单测中明确新方法必须接入 `recordOperation` 的维护契约，并划定红线——若第 8–10 步再出现需要扩展普通 `commit()` 协议的需求，不再继续在私有重放机上叠补丁，转而评估极小改动 `DiskObjectStorageTransaction.cpp`。
- **严重度**：**建议**

---

### D3：`ActionLocks::Cleanup` 未接入 `OutdatedPartsQuorumThread`

- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1359-1384`、`src/Storages/SharedMergeTree/OutdatedPartsQuorumThread.h` / `.cpp:132-148, 219-245`
- **官方怎么做（出处）**：`src/Storages/StorageReplicatedMergeTree.cpp:10067-10082` 与 `src/Interpreters/InterpreterSystemQuery.cpp:983-986` 提供 `SYSTEM STOP/START CLEANUP`（`ActionLocks::Cleanup`）来控制表级后台清理线程。
- **我们怎么做**：`StorageSharedMergeTree::getActionLock()` 接了 `VirtualPartsUpdate`、`PartsMerge`、`PartsTTLMerge`、`ReduceBlockingParts`，却对 `ActionLocks::Cleanup` 返回空锁，导致 `SYSTEM STOP CLEANUP` 对 `OutdatedPartsQuorumThread` 静默无效。
- **建议改法**：为 `OutdatedPartsQuorumThread` 增加 `ActionBlocker`，在 `StorageSharedMergeTree::getActionLock()` / `onActionLockRemove()` 接入 `ActionLocks::Cleanup`，解除时调用 `outdated_parts_quorum_thread.trigger()`。
- **严重度**：**建议**

---

### D4：跨副本 HTTP 端点与客户端样板重复、锁名混用且缺少反序列化数量上限校验

- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeInterserverEndpoints.cpp:65-78, 98-151, 164-172, 220-238, 250-292`、`src/Storages/StorageSharedMergeTree.h:275-280`、`src/Storages/StorageSharedMergeTree.cpp:815-890`
- **官方怎么做（出处）**：`src/Interpreters/InterserverIOHandler.h:35-53`、`src/Server/InterserverIOHTTPHandler.cpp:90-122`、`src/Storages/MergeTree/DataPartsExchange.cpp:510-529` 统一了 interserver 认证、超时、HTTP 客户端构造与端点生命周期管理；后续第 11 步（从 leader 读 virtual parts）和元数据 hint 拉取还会继续加端点。
- **我们怎么做**：
  1. `SharedMergeTreeOutdatedPartsEndpoint::ask()` 与 `SharedMergeTreeMergeCoordinatorEndpoint::ask()` 整段复制了 URI、timeouts、`InterserverCredentials`、`ReadSettings`、`BuilderRWBufferFromHTTP` 构造代码；
  2. `StorageSharedMergeTree::registerMergeCoordinatorEndpoint()` / `unregisterMergeCoordinatorEndpoint()` 直接借用了名为 `outdated_parts_endpoint_mutex` 的锁并复制了一遍注册注销代码；
  3. 两个自造纯文本协议的 `parseQuestions()` / `readNames()` / `readResponse()` 直接按对端发来的 `count` 做 `resize(count)`，没有任何上限防护。
- **建议改法**：抽出公共 `postInterserverRequest()` helper 与统一的端点注册/注销辅助（锁改名 `interserver_endpoints_mutex`），并为反序列化的列表长度加合理上限校验。
- **严重度**：**建议**

---

### D5：服务器级清理线程的设置/指标对齐情况（基线差异说明）

- **位置**：`src/Storages/SharedMergeTree/PartsKillerThread.cpp:69-72, 266-291`、`src/Storages/SharedMergeTree/SharedMergeTreePartsRemover.cpp:153-192`
- **官方怎么做（出处）**：当前 26.8 开源树 `src/Core/ServerSettings.cpp:1362-1378` 定义了 `parts_kill_delay_period`、`parts_kill_delay_period_random_add`、`parts_killer_pool_size`、`parts_killer_max_condemned_parts_per_batch`、`snapshot_cleaner_period`、`snapshot_cleaner_pool_size`，`src/Common/CurrentMetrics.cpp:460-462` 定义了通用的 `SharedMergeTreeThreads{,Active,Scheduled}`。26.12 才新增的 `snapshot_cleaner_max_replicas`（见 `docs/official-sources/web/32-oss-server-settings-parts-killer.md:77-79`）和 26.11 才新增的 `MergeTreeDataPartBuilder::getPartStorageForRemoval`（见 `docs/official-sources/web/62-github-parts-lifecycle-mutations.md:18-20`）在当前 26.8 基线中不存在。
- **我们怎么做**：`PartsKillerThread` / `SnapshotCleanerThread` 已按前次偏离审查归入 `ContextSharedPart`，完整接入了 26.8 开源树中全部 6 个 `ServerSettings`、对应 `ProfileEvents` 与 `SharedMergeTreeThreads*` 指标。
- **建议改法**：无须在 26.8 基线硬造 26.12 才有的设置，保持现状即可；但 D1 中的越层裸读盘 Keeper 仍应通过私有盘层抽象解决。
- **严重度**：**不是必须改**

---

## 三、复核第 0–4 步偏离修正清单（`docs/2026-12-16-deviation-fix-list.md`）

### 1. 原修正项是否保持

| 原清单条目 | `acdfc48af` 落实情况 | 第 6–7 步后是否保持 |
|---|---|---|
| 原 M1：`PartsUpdater` 拆两段 + `scheduleDataProcessingJob` 走 `FetchesExecutor` | 已落实 | **保持良好**；第 7 步 drop range 本地生效（`HandleBlockingParts*`）也正确落在第二段 `switchPartition()` |
| 原 M2：移除 `src/Server/PrivatePrograms.cpp`，归位 `programs/<name>/` | 已落实 | **保持良好** |
| 原 M3：消除 `MetadataStorageFromKeeper.cpp` 静态单例 `pendingTransactions()` | 已改由盘实例持有 + `_transactions/<ServerUUID>/<disk>/` 隔离 | **保持良好**；第 7 步普通 `commit()` 重试沿用同一结构 |
| 原 M4：`partIsAssignedToBackgroundOperation`、`getTableSharedID`、析构 `finish()`、`getZooKeeperAfterFence()` | 主体落实（`getTableSharedID()` 在第 7 步落地） | **基本保持**，但第 7 步引入 drop range 后 `partIsAssignedToBackgroundOperation()` 漏判 `isFakeDropRangePart()`（见 L4） |
| 原建议：`*Cloud.cpp` 归位、系统表一表一文件、`PartsKiller`/`SnapshotCleaner` 归 `Context` | 均已落实 | **保持良好**（但 `Context` 关机顺序与 `PartsKillerThread` 自死锁需按 L1/L2 修正） |
| 原延后建议：表级 `ReplicaSet` 缓存、`StorageSharedMergeTree` 瘦身 | 原定留到合并方式 B / leader 步 | **仍未落地**，已膨胀至 5 处直读与 9 个子组件（见 L6） |

### 2. 前一轮偏离审查的“不改”项是否仍然合理

1. **不改 `DiskObjectStorageTransaction.cpp`，在 `MetadataStorageFromKeeper` 内保留 `_transactions` 与无上限 `waitForTransactionOutcome()`**
   - **判断**：**目前仍合理，但已接近边际收益拐点**。第 7 步双副本并发 `FREEZE` 暴露出普通 `commit()` 遇 `ZBADVERSION` 不重试的问题，为维持不改 `DiskObjectStorageTransaction.cpp`，私有层不得不新增第二套 16 方法重放日志（见 D2）。现实现只对 `NoCommitOptions` + `ZBADVERSION` 触发，与 `_transactions` 证明和无上限等待互不冲突，可以维持；但后续若第 8–10 步再有改动普通 `commit()` 语义的需求，应重新评估极小改动 `DiskObjectStorageTransaction.cpp`，不再在私有层继续叠加复杂度。
2. **保持每表一个 `SharedMergeTreeMergeSelectingTask`（不改为服务器级服务）**
   - **判断**：**完全合理，且第 6 步进一步印证了该判断**。第 6 步的 `MergeCoordinator` 与 `MergeWorker` 同样全部是表级任务（官方设置全在 `MergeTreeSettings.cpp`），与服务器级的 `PartsKillerThread`/`SnapshotCleanerThread`（官方设置全在 `ServerSettings.cpp`）边界清晰。
3. **`SharedMergeTreeMergePredicate` 第 3 步直读候选分区 Keeper，不改 `VirtualParts`**
   - **判断**：**仍然合理**。第 6 步 coordinator 复用同一 predicate；第 7 步引入 drop range 后，第 3 步直读能立即看到最新落盘的 `isFakeDropRangePart()` 并安全拒绝覆盖分片，且不破坏 `SYSTEM STOP VIRTUAL PARTS UPDATE` 冻结本机视图的语义。

---

## 四、汇总清单

| 编号 | 类别 | 严重度 | 摘要 |
|---|---|---|---|
| **L1** | 跨步结构/生命周期 | **必须改** | `PartsKillerThread`/`SnapshotCleanerThread` 关机顺序在 `DatabaseCatalog` 之后，且停机后 getter 抛 `LOGICAL_ERROR` 中断表 `flushAndPrepareForShutdown()` / `~StorageSharedMergeTree()` |
| **L2** | 跨步结构/并发 | **必须改** | `SharedMergeTreeServerThread::schedule()` 先 `state->table.reset()` 再 `finishRound(key)`，若持有最后引用会同步进 `unregisterTable()` 自死锁 |
| **L3** | 跨步结构/生命周期 | **必须改** | HTTP 端点在 `partialShutdown()` 之后才摘除且注销顺序与 RMT 倒挂，异常路径会留悬垂 `storage` 引用 |
| **L4** | 跨步结构/并发 | **必须改** | 第 6 步 `MergeCoordinator::filter()` 与 `claimAssigned()` 漏检第 7 步 `isFakeDropRangePart()`，方式 B 可抢占已被 DROP 的分片；`partIsAssignedToBackgroundOperation()` 同漏 |
| **D1** | 结构偏离 | **必须改** | `SharedMergeTreePartsRemover` 绕过盘层复制 `keeperPathOfDisk` 裸爬 Keeper，且误用全局 `ONCE` 插入故障点 `smt_insert_fake_hardware_error` |
| **L5** | 跨步结构/语义 | 建议 | `MergeWorker::run()` 未检查 `shared_merge_tree_activate_coordinated_merges_tasks`，冷启动预热失效 |
| **L6** | 跨步结构/状态归属 | 建议 | 抽出表级 `SharedMergeTreeReplicaSet` 缓存（消除 5 处直读 `replicas/`）并收口 `StorageSharedMergeTree` 合并意图状态 |
| **L7** | 跨步结构/调度 | 建议 | 写入/观测到 drop range 时主动触发 `reduce_blocking_parts_task.trigger()`，多副本错峰减冲突 |
| **D2** | 结构偏离 | 建议 | 记录盘层双层操作日志的维护契约，后续不再继续在私有重放机上叠补丁 |
| **D3** | 结构偏离 | 建议 | `ActionLocks::Cleanup` 接入 `OutdatedPartsQuorumThread` |
| **D4** | 结构偏离 | 建议 | 抽出 interserver HTTP 公共发送 helper、统一端点锁与注册表、反序列化 `count` 加防爆上限 |
| **L8** | 跨步结构/性能 | 不是必须改 | `OutdatedPartsQuorumThread` 串行逐副本 HTTP 询问可跳过本轮已失败副本 |
| **D5** | 结构偏离/基线 | 不是必须改 | 26.8 基线无 26.12 `snapshot_cleaner_max_replicas`，维持现有设置对齐即可 |
