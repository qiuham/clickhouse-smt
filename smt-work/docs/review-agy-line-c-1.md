# 线路 C 设计审查意见（并行副本 + 对象存储孤儿回收）

审查对象：[2026-12-16-line-c-parallel-replicas-orphan-gc-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-c-parallel-replicas-orphan-gc-design.md)  
对照材料：第一版设计（`r3` + `r4-delta` + `summary`）、`StorageSharedMergeTree` 现有源码、ClickHouse 26.8 官方源码（`StorageReplicatedMergeTree.cpp`、`ParallelReplicasReadingCoordinator.cpp`、`ParallelReplicasLocalPlan.cpp`、`ReadFromMergeTree.cpp`、`ClusterProxy/executeQuery.cpp`、`PlannerJoinTree.cpp`、`Disks/DiskObjectStorage/...`）、官方 SMT 文档（`official-sources/`、`2026-12-15-smt-official-parity.md`）以及并行演进的 A 线（数据变更/对象借用）和 B 线（分区/备份）设计稿。

**总评**：整体架构方向非常扎实——并行副本任务协调模式（`read_tasks`）直接复用官方 `ParallelReplicasReadingCoordinator` 与本地计划快照固定机制，逻辑与官方 SMT 一致；孤儿回收用 Keeper `/gc/epoch` 逻辑代际栅栏替代时钟 TTL，避免了时钟漂移误删，**核心的“回收代前进 2 次（`E -> E+2`）”安全证明在数学上是成立的**。

但在具体协议边界、26.8 源码路径、多副本前缀归属、Keeper 事务上限与盘层细节上，存在 **6 项必须改的问题**（其中 2 项会导致并行副本静默错误结果或绕过会话失效读保护，4 项会导致孤儿回收误删/永久卡死/破坏安全前提）。

---

## 一、必须改（写代码前必须修掉）

### C-1. 并行副本：自定义键模式（`parallel_replicas_custom_key`）不走协调者，各服务工作集不同步时会返回静默撕裂结果

- **问题**：设计稿 §0 宣称“查询结果等于发起查询的那台服务的快照”，§2.2 表第 3 项、§2.5 第 4 步、§4 问题 3 建议本线路直接放开 `canUseParallelReplicasCustomKey()`（理由是“它只是每台服务带过滤条件各读本地，和 RMT 相同”）。
- **核对 26.8 官方源码**：
  - [executeQuery.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/ClusterProxy/executeQuery.cpp#L506-L533)、[PlannerJoinTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Planner/PlannerJoinTree.cpp#L2566-L2615)：`CUSTOM_KEY_SAMPLING` / `CUSTOM_KEY_RANGE` **完全不经过 `ParallelReplicasReadingCoordinator`**，没有声明（announcement）机制，也不固定快照副本；发起方只是把每个副本包装成虚拟分片，下发互斥过滤条件（如 `sipHash64(key) % N == i`），各副本独立读自己的本地工作集。
  - **触发静默数据丢失/幽灵数据**：s1 刚写入 `all_9_9_0`，s2 尚未同步。自定义键查询下，s1 只读出 `all_9_9_0` 中命中副本 0 过滤条件的一半行，s2 缺少该块返回 0 行——**最终结果静默丢失约 `(N-1)/N` 的新写入行**（既不是 s1 的快照，也不是 s2 的快照）。同理，`DROP PARTITION` 在一边已处理、一边未处理时，会返回“半个已删分区”的数据。
  - 另外，官方还有 `ParallelReplicasMode::SAMPLING_KEY`（[Context.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/Context.cpp#L9021-L9040)、[MergeTreeDataSelectExecutor.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeDataSelectExecutor.cpp#L375-L393)），同样属于无协调者的 offset 分片模式，副本异步落后时也会产生撕裂快照（当前第一版 `StorageSharedMergeTree::read` 未显式拦截 `SAMPLING_KEY`）。
- **改法**：
  - **推荐（与对标表第 208 行保持一致）**：本线路**仅开放任务协调模式（`read_tasks`）**，继续拒绝 `CUSTOM_KEY_*`（并检查 `Distributed` 路径下的 `SAMPLING_KEY` 是否需文档明示或拦截），保证“并行副本查询结果 = 发起方快照”的强契约。
  - 若为了解锁 8 个 stateless 测试坚持放开 `CUSTOM_KEY_*`，必须：① 在设计稿 §0/§2.4 明确剔除它对“等于发起方快照”的保证，如实注明副本落后时结果会撕裂（与 RMT 相同）；② **绝对禁止**对其应用“跟随方不能读返回空计划”（否则直接静默丢 `1/N` 全表数据）。

---

### C-2. 并行副本：“跟随方不能读返回空计划”会造成静默错结果；且 `serialize_query_plan = 1` / `parallel_replicas_plan_based = 1` 会绕过 `StorageSharedMergeTree::read()` 的 `assertCanRead()`

包含两个必须修的漏洞：

1. **§2.5“跟随方不能读时返回空计划，不抛错”存在静默返回 0 行 / 静默错结果漏洞**：
   - **场景 1（`parallel_replicas_local_plan = 0` 或发起方不读本地）**：[executeQuery.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/ClusterProxy/executeQuery.cpp#L1225-L1231) 在无本地计划时**不调用 `setSnapshotReplicaNum`**，所有参与节点都是跟随方。若这些跟随方均因 Keeper 会话失效而静默返回空计划、不抛错、不发声明，协调者无声明可收，查询会**静默返回 0 行**而非报错。
   - **场景 2（旧分析器下 JOIN 右表 / `IN (SELECT ...)` 子查询）**：新分析器在 [PlannerJoinTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Planner/PlannerJoinTree.cpp#L2499-L2525) 会对非主表关闭 `allow_experimental_parallel_reading_from_replicas`，但旧分析器（`allow_experimental_analyzer = 0`）下 `canUseParallelReplicasOnFollower()` 是查询级上下文标志。若跟随方上右表或子查询的共享表会话失效却因该标志为真返回空计划，跟随方就会拿着**空右表 / 空 IN 集合**去执行它分到的左表颗粒，**静默产出错误结果**。
   - **场景 3（与 `totalRows()` 及第四稿 R7 矛盾）**：[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L1595-L1623) 中 `totalRows()` / `totalRowsByPartitionPredicate()` 仍无条件调 `assertCanRead()` 抛错，行为不一致；且将确定的节点故障伪装为“空表”，违背第四稿 R7“会话失效立即拒绝读”的 fail-closed 原则。
2. **`ReadFromMergeTree::deserialize` 完全绕过 `StorageSharedMergeTree::read()`，导致会话失效的跟随方绕过 `assertCanRead()` 直接读未 pin 的对象**：
   - 核对 26.8 源码 [ReadFromMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Processors/QueryPlan/ReadFromMergeTree.cpp#L6692-L6795)：当开启 `serialize_query_plan = 1` 或 `parallel_replicas_plan_based = 1`（26.8 新增的基于计划的并行副本路径，[QueryPlanOptimizationSettings.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.cpp#L414)）时，跟随方反序列化 `ReadFromMergeTree` 直接通过 `DatabaseCatalog::getTable` 拿到 `MergeTreeData`，调用 `table.getStorageSnapshot(metadata_snapshot, ctx.context)` → `MergeTreeDataSelectExecutor::readFromParts(...)`，**根本不调 `StorageSharedMergeTree::read()`**！
   - 现有 `StorageSharedMergeTree` **未重写 `getStorageSnapshot()`**，直接继承 `MergeTreeData::getStorageSnapshot()`。一旦跟随方 Keeper 会话过期（`is_readonly = true`, `pinned_session_id = 0`）或尚未完成首次同步，开启 `serialize_query_plan = 1` 的查询会直接绕过 `assertCanRead()` 读取已失去 pin 保护的 S3 对象（违反第四稿 R7）。
- **改法**：
  1. **删除“跟随方不能读返回空计划”的设计**：跟随方会话失效照旧抛错（与官方 RMT/SMT 一致；坏节点摘除靠集群配置/连接层 `markReplicaAsUnavailable`，不由表引擎伪造空计划）。
  2. **重写 `StorageSharedMergeTree::getStorageSnapshot()`**（注意不改 `getStorageSnapshotWithoutData()`，以免影响写入和元信息路径），在其中调用 `assertCanRead()`，彻底堵住 `ReadFromMergeTree::deserialize` 绕过路径（同时保护 `serialize_query_plan = 1`、`parallel_replicas_plan_based = 1` 及 `distributed_index_analysis` 远端索引分析）。

---

### C-3. 孤儿回收：`smt-owner` 仅首台写入会卡死多 `data_path` 场景；`/replicas/<r>/data_path` 随删副本丢失；§3.4 G 删表在 `/dropped/lock` 下读不到 `/replicas` 且续删有误删新表风险

- **问题（四处联动缺陷）**：
  1. **多 `data_path` 下 `smt-owner` 缺失导致回收永久停止**：§3.4 C 允许不同副本拥有不同 `data_path`（例如非 `ON CLUSTER` 建表时各节点 UUID 不同），但 §3.4 B 规定仅“第一次建 Keeper 节点的那台”写 `smt-owner`。副本 2 的 `<prefix_2>` 永远不会有 `smt-owner`；第 A 阶段合并所有副本的 `data_path` 后，第 B 阶段第 3 步检查 `<prefix_2>smt-owner` 必然失败，**永久阻断整张表的孤儿回收**。
  2. **`smt-owner` 写入与 Keeper 建表非原子，存在崩溃遗漏和并发覆写**：在 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L415-L443) 中，`table_generation`（`/metadata` 的 `czxid`）在 Keeper 事务成功后才产生。若首台建表后、写 `smt-owner` 前崩溃，`smt-owner` 永远缺失；若两张不同表使用同一 UUID/桶前缀并发建表，普通 S3 `PUT`（不带 `If-None-Match: *`）会后写覆盖先写，使防冲突标记失效。
  3. **副本删除后其独立前缀的孤儿永远漏扫**：`/replicas/<r>/data_path` 在 `DROP TABLE` 或 `SYSTEM DROP REPLICA` 时随 `/replicas/<r>` 一起被删（[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L1142-L1145)）。若该副本之前崩溃留下孤儿且 `data_path` 与其余副本不同，这些孤儿永久失去扫描入口。
  4. **§3.4 G（最后一台删表按前缀全删）与现有删表实现冲突，且续删存在删错新表前缀的严重隐患**：
     - 在 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L585-L618) 中，`removeTableIfNoReplicas` 先在事务里**删掉了 `/replicas`**，之后才调用 `removeTableNodes`；进入 `/dropped/lock` 时 `/replicas` 已经不存在！
     - 若删表中途崩溃，之后另一张新表在同一 Keeper 路径执行 `CREATE TABLE` 触发 `tryRemoveLeftoversOfRemovedTable`（[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L451-L462), [L623-L647](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L623-L647)），此时执行清理的 `this` 是**新表实例**，`this->getRelativeDataPath()` 是**新表的本地目录**！若 §3.4 G 用当前实例的 `relative_data_path`，会错删新表目录且清不掉旧表目录。
     - 若 §3.4 G 先删掉 `smt-owner` 后崩溃，续删时无法再核验归属。
- **改法**：
  1. 在 Keeper 增加持久目录 `/gc/prefixes/<escaped_data_path>`（替代仅存在 `/replicas/<r>/data_path` 的做法）：每个副本登记或启动核对时都将自己的 `data_path` 注册进 `/gc/prefixes`；单个副本被删时**不删除** `/gc/prefixes` 中的记录，仅在最后一台彻底删表完成时随表根一起删。
  2. **每个副本**在 `createTableOrReplicaIfNeeded` 与 `tryInitializeReplica` 时，都为**自己的 `data_path`** 检查并确保 `<prefix>smt-owner` 存在且与 `(zookeeper_path, table_generation, storage_identity)` 一致：不存在则写（优先用 S3 条件写 `If-None-Match: *`，若存储不支持则写后再读回核对内容与本表一致），存在但内容不同则拒绝建表/保持只读。
  3. §3.4 G 若实施：在 `/dropped/lock` 下**只从旧表的 `/gc/prefixes` 读前缀列表**（绝不使用 `this->getRelativeDataPath()`），逐个校验 `smt-owner` 与旧表 `/metadata` 的 `czxid` 一致后再删对象，且 **`smt-owner` 必须排在最后删除**（所有其他对象全删成功后再删 `smt-owner`）。

---

### C-4. 孤儿回收：`SharedMergeTreeSink` 多分区批提交与去重重写必须按分区在 `writeTempPart` 前独立记录上传代并取最小值；`/gc/epoch` 一次性 watch 丢失与重连需兜底刷新

- **问题**：
  1. **多分区批提交 + 去重重写会直接破坏 §3.5 第 2 步 `s <= E` 不变式（可致误删活跃对象）**：
     - 查看 [SharedMergeTreeSink.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp#L217-L272)：`consume()` 调用 `writeTempPart` 时即开始往 S3 写对象，块保存在 `delayed_chunk` 中延迟到下一个块或 `onFinish()` 才提交。因此 `s` 必须在每次 `writeTempPart` **之前**捕获（同理 `SharedMergeTreeMergeTask` 必须在 `prepare()` 调用 `mergePartsToTemporaryPart` **之前**捕获，且在 [SharedMergeTreeMergeTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeMergeTask.cpp#L364-L435) 的发布重试循环中保持不变）。
     - 查看 [SharedMergeTreeSink.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp#L454-L518)：当某批次多分区写入发生部分去重冲突时，**无冲突分区会保留已经上传好的旧 S3 对象**（`remaining_partitions.push_back(std::move(partition))`），仅冲突分区重新调用 `writeTempPart` 写新对象，随后全部剩余分区仍在**同一个 `commitTransaction`** 中原子提交。若 `upload_epoch` 存在 Sink 级别或在重写时被刷新成新代，旧保留分区的对象就会带着晚于其实际上传时刻的 `s` 去提交，**直接击穿 `s <= E` 安全证明**！
  2. **一次性 Watch 失效与会话重连导致 `cached_gc_epoch` 永久陈旧**：
     - §3.4 D 第 1 步仅在启动时读一次并挂 watch。ZooKeeper/Keeper 的 watch 是**一次性**的，会话过期重连后所有 watch 都会丢失；若重连未重读重挂、或 watch 触发后重读遇到瞬时异常未重试，该节点 `cached_gc_epoch` 会永久滞后。一旦落后 ≥ 2 代，该节点上并发发起的所有写入/合并都会读到过期 `s`，白白上传 S3 后全部被 `ABORTED` 挡掉。
  3. **被回收代挡住时必须归还 `PendingCommit` 所有权**：
     - 查看 [SharedMergeTreeCommit.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeCommit.cpp#L462-L471)：`writePendingCommit` 在 `tryMulti` 之前执行并置 `pending->owns_objects = true`。当 `tryMulti` 在 `/gc/epoch` 检查上返回 `ZBADVERSION` 且重读发现 `v > s + 1` 时，必须先调用 `give_objects_back()`（删本地 `PendingCommit` 并置 `owns_objects = false`）再抛 `ABORTED`，这样上层 Sink/MergeTask 才会立即清理私有对象。
  4. **`I = 0`（关闭回收）时仍应带 `/gc/epoch` 检查**：
     - 即使 `shared_merge_tree_orphan_gc_epoch_seconds = 0`，`commitTransaction` 对产生物理对象的事务也应继续附带 `check /gc/epoch`（此时版本不变、无额外往返），避免未来通过 A 线 `ALTER MODIFY SETTING` 动态开启回收时出现未带代检查的在途上传。
- **改法**：
  - 在 `SharedMergeTreeSink::Partition` 中按分区保存 `upload_epoch`（每次 `writeTempPart` 前捕获），`commitTransaction` 使用本批次所有分区的 `min(upload_epoch)`。
  - `SharedMergeTreeMergeTask` 在 `prepare()` 调 `mergePartsToTemporaryPart` 之前捕获 `upload_epoch` 并贯穿整个发布重试周期。
  - 在 `tryInitializeReplica()`（启动与每次重连、设置 `is_readonly = false` 之前）同步读 `/gc/epoch` 并挂 watch；watch 回调触发后台重读并重挂（失败重试），且周期性任务（如 `syncTask` / `cleanupTask` 每 30 秒）顺带兜底刷新 `cached_gc_epoch`。
  - 明确列出需带 `upload_epoch` 的 `TransactionKind`（`Insert`、`MergePublication`；不产对象的 `MergeAssignment`、`Drop` 不带）。

---

### C-5. 孤儿回收：第 A 阶段单次多操作写入 10 万候选（~15 MB）会撞 Keeper 请求上限；未校验 `/gc/scan` `czxid` 有并发误删风险；放进 `cleanupTask` 会阻塞正常回收；直接调 `iterate()` 在缓存盘上会 OOM

- **问题（四处实现级隐患）**：
  1. **10 万候选单次 Multi-Op 约 15 MB，大积压时可能永久死锁**：
     - 带目录路径的对象键约 120–160 字节，10 万条 ≈ **15 MB**（约 30 个 512 KiB 分块）。§3.4 E 第 A 阶段第 6 步“一个多操作建 `/gc/scan` 记录头和全部分块”会把 ~15 MB 塞进**单个 Keeper 事务**。若 Keeper/ZooKeeper 设了 `max_request_size`（常见 1–4 MB），孤儿一旦超过数千个就会稳定失败、**回收永久卡死**；即便不限，15 MB 单笔 Raft 日志也会拖垮 Keeper 心跳。
  2. **第 B 阶段删除 `/gc/scan` 未校验 `czxid`/版本，且清理损坏记录未先删子节点**：
     - 多扫描者并发（旧负责人会话超时卡顿后恢复）时，若新负责人已完成本轮并创建了新一轮 `/gc/scan`，旧负责人醒来用 `version = -1` 删 `/gc/scan` 和分块会破坏新扫描记录。
     - 第 B 阶段第 1 步发现记录损坏时，`/gc/scan` 下有分块子节点，直接 `remove /gc/scan` 会 `ZNOTEMPTY`。
     - 第 A/B 阶段读清单（§3.4 E 第 4 步）时，必须明确**仅 `ZNONODE` 可跳过**，任何其他 Keeper 错误（`ZCONNECTIONLOSS`、`ZOPERATIONTIMEOUT`、`ZMARSHALLINGERROR` 等）以及清单 `storage`/`table_id` 不匹配，都必须视作失败并放弃本轮，绝不可当成“无引用”。
  3. **孤儿回收塞进 `cleanupTask` 会卡死正常旧块回收与 pin 释放**：
     - 查看 [SharedMergeTreeCleanup.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeCleanup.cpp#L179-L198)：`clearOldLocalParts`、`condemnOutdatedParts`、`killCondemnedParts` 全部在单个 `cleanupTask` 串行执行。大表（如 3000 宽表块 ≈ 30–60 万对象）的 S3 列举 + 60 MiB 清单读取 + 分批删除可能耗时数分钟，期间本地旧块 pin 无法释放、Keeper 过期块积压（第一版总结已暴露过清理滞后带来的严重膨胀）。
  4. **未剥离 `CachedObjectStorage` 直接调 `iterate()` 会退化为全量 `listObjects`**：
     - 核对 26.8 源码 [CachedObjectStorage.h](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.h#L81) 与 [IObjectStorage.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.cpp#L53-L63)：`CachedObjectStorage` **没有重写 `iterate()`**！直接调 `disk->getObjectStorage()->iterate(...)` 会落到基类默认实现，内部调用 `listObjects` 把整个前缀的所有对象**一次性加载到内存向量里**，丧失分页能力！
- **改法**：
  1. 候选键写入 `/gc/scan/<序号>` 前**剥离公共前缀 `<table_prefix>tmp_`**（可再做 Zstd 压缩），并把单轮候选上限从“仅限 10 万条”改为**同时受总序列化字节数上限约束（推荐 2–4 MiB，约 2–5 万条未压缩或 10 万条压缩后）**，保证单次 Keeper multi-op 体积安全可控。
  2. 第 B 阶段校验 `/gc/scan` 时记下其 `czxid` 与 `version`（及表代 `/metadata` `czxid`），第 6 步删除 `/gc/scan` 与全部分块时必须带 `CHECK_STAT /gc/scan czxid` + 精确版本；第 1 步清理损坏记录时先 `getChildren /gc/scan` 删全部分块再带 `czxid` 删头节点。
  3. 将孤儿回收拆分为**独立的后台调度任务**（`orphan_gc_task`），与 `cleanup_task` 解耦。
  4. 第 A 阶段列对象前，仿照 [SharedObjectRemover.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedObjectRemover.cpp#L14-L25) 先通过 `getUnderlying()` 剥掉所有缓存包装层，在底层真实 `IObjectStorage`（如 `S3ObjectStorage`）上调 `iterate()`。

---

### C-6. 官方盘层键生成改动：漏处理 `MetadataStorageWithPathWrapper`、`key_template` 冲突与键前缀斜杠规范化，且不应隐式耦合到 `keep_objects_on_remove`

- **问题**：
  1. **`MetadataStorageWithPathWrapper` 漏转发包装路径**：核对 [MetadataStorageWithPathWrapper.h](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/MetadataStorageWithPathWrapper.h#L150)，该类所有其他事务方法都对 `path` 调用了 `wrappedPath(path)`，唯有 `generateObjectKeyForPath(path)` 直接写了 `delegate->generateObjectKeyForPath(path)`！一旦共享盘外层存在路径包装，生成的对象键会丢失外层前缀。
  2. **与 `key_template` 静默冲突**：核对 [DiskS3Utils.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/ObjectStorages/S3/DiskS3Utils.cpp#L16-L52)，当盘配置了 `key_template` 时 `uri.key` 为空且 `key_generator` 按模板生成；若 `MetadataStorageFromDiskTransaction::generateObjectKeyForPath` 仅凭 `keep_objects_on_remove` 就绕过 `key_generator`，会静默覆盖用户的 `key_template`。
  3. **前缀拼接与 S3 `iterate()` 返回键必须逐字节一致（否则灾难性误删！）**：
     - `S3ObjectStorage::getCommonKeyPrefix()` 返回 `uri.key`（可能为空 `""`、`"smt"`、`"smt/"`），`relative_data_path` 通常以 `/` 结尾（`store/3fa/.../`）。
     - 若 `generateObjectKeyForPath` 拼出带前导 `/` 或双斜杠 `//` 的键，而 S3 `ListObjectsV2`（`S3IteratorAsync` 返回 `object.GetKey()`）做了归一化或不同拼接，就会导致 `L` 中的键与清单 `R1`/`R2` 中的 `remote_path` **字符串不相等**——结果 `C - R2` 会把**所有活跃块对象当成孤儿全部删光**！
  4. **职责耦合**：把“不删对象（`keep_objects_on_remove`）”与“对象键带本地目录前缀”绑在同一个开关上，不利于向后兼容、灰度切换与单独测试。
- **改法**：
  1. 在 `MetadataStorageFromDisk` 新增**独立显式盘配置项**（例如 `object_key_include_parent_path` 或 `key_prefix_by_directory`，默认 `false`），与 `keep_objects_on_remove` 解耦；启动时若同时配置了 `key_template` 则报 `BAD_ARGUMENTS`；`StorageSharedMergeTree` 开启孤儿回收时校验该盘能力（未开则拒绝开启孤儿回收或自动禁用并告警）。
  2. 同步修正 `MetadataStorageWithPathWrapperTransaction::generateObjectKeyForPath` 传递 `wrappedPath(path)`。
  3. 统一封装路径拼接与规范化函数（去前导 `/`、合并多余 `/`），并加单元测试验证：`disk->writeFile("store/3fa/.../tmp_insert_x/data.bin")` 写出的 `remote_path` 与底层 `object_storage->iterate("<table_prefix>tmp_")` 枚举出的 `path` **逐字节严格相等**。

---

## 二、建议（强烈推荐采纳）

### S-1. 防护本机时钟超前 Keeper 导致的“加代风暴”（§3.4 E）
- 设计稿 §3.5/§3.6 正确指出时钟跳变不影响**安全性**，但存在**可用性风险**：如果某台负责人本机时钟比 Keeper 快超过 `I`（如 NTP 异常），`local_now - stat.mtime >= I` 每次检查都为真，会导致 `/gc/epoch` 每 30 秒加一次代，使全表写入和合并因跨 2 代持续 `ABORTED`。
- **建议**：在负责人本地记录上次观察到 `/gc/epoch` 变化时的**单调时钟**（`CLOCK_MONOTONIC`），除检查 `now - stat.mtime >= I` 外，若本进程已经连续持有同一代，至少再确认单调时间已过 `I`（或通过写入/读取 Keeper 临时节点取 Keeper 侧“当前时间”作比较），彻底杜绝单节点时钟超前触发加代风暴。

### S-2. 明确与 A 线（数据变更/对象借用/投影）和 B 线（分区命令/备份恢复）的前向安全契约
- 针对“被借用的对象”（A 线 `2026-12-16-line-a-alter-mutations-design.md` 第 8 节）的专项核查：
  - 在 A 线设计中，借用者 `P2` 在发布事务里给对象主人 `P1` 建持久借用占用 `/pins/<P1>/ref-<P2>`，并检查 `/pins/<P1>` 存在，因此只要 `P2` 存活，`/manifests/<P1>` 就一定不会被回收删除；即使 `P2` 正在执行变更尚未发布，执行者也持有 `P1` 的本地内存引用和临时 pin，`/manifests/<P1>` 同样存在。因此**被借用的对象在当前 `E+2` 机制下是安全的**。
  - **但必须在 C 线设计稿中补充三条面向 A/B 线的硬契约**，避免合线时埋雷：
    1. 孤儿回收解析清单构建 `R1`/`R2` 时，**必须调用 `manifest.allObjects()`（含借用对象）而非 `ownedObjects()`**，且遇到未知的新清单 `FORMAT_VERSION` 必须视作“清单读坏”放弃本轮（`SharedPartManifest::parse` 当前会抛 `NOT_IMPLEMENTED`，恰好安全，但要加测试钉死）；
    2. 未来 A 线变更（`tmp_mut_*`）、轻量更新补丁块、B 线 `copyPartForCommit`（`tmp_clone_*`）及 `RESTORE` 产生的所有共享对象，都必须落在 `<table_prefix>tmp_` 下，并在**开始写对象前**捕获 `upload_epoch`、在提交事务带 `check /gc/epoch`；A 线投影只能在 `tmp_*` 目录内构建，不能在已提交正式块目录内直接建 `*.tmp_proj`；
    3. 未来 B 线 `RESTORE` 若恢复超大表耗时超过 `I`，需按块/分批提交并重新获取 `upload_epoch`，不能把整表全传完再统一提交。

### S-3. 评估单表热点前缀对对象存储限流的影响（§3.4 A）
- 现有键 `<盘前缀>/[a-z]{3}/[a-z]{29}` 把请求打散到 17,576 个顶层前缀；改为 `<盘前缀>/<表目录>/tmp_.../<32 random>` 后，同一张热表的所有写入和读取都落在同一个前导前缀下。WEKA S3 / Ceph RGW 按完整键哈希通常不受影响，但标准 AWS S3 单前缀限流（3500 PUT/s、5500 GET/s，需持续流量触发自动分裂）在高并发单表写入初期可能遇到 503 SlowDown。建议在设计稿注明该权衡并在 WEKA 环境实测高并发写入吞吐。

### S-4. 补充关键边界测试场景（§2.7、§3.8）
建议在 P1–P6 和 G1–G9 之外增补：
- **P7**：`serialize_query_plan = 1` / `parallel_replicas_plan_based = 1` 下，跟随方会话过期（验证 C-2 `getStorageSnapshot` 拦截生效）；
- **P8**：`parallel_replicas_local_plan = 0` 下节点落后与跟随方会话过期（验证报错而非静默返回 0 行）；
- **P9**：`ORDER BY ... LIMIT` 按序读（`InOrderCoordinator` + 26.8 split topology）在副本工作集不同步和合并并发下的正确性；
- **P10**：并行副本含 JOIN / `IN (SELECT ...)` 子查询，验证副本落后及会话失效时的行为；
- **G10**：双副本不同 `data_path` 建表并制造孤儿，随后删掉其中一台副本（验证 C-3 `/gc/prefixes` 与每副本 `smt-owner`）；
- **G11**：多分区写入触发部分分区去重冲突重试、并跨 2 次加代（验证 C-4 未冲突保留分区的 `min(upload_epoch)` 不被覆盖）；
- **G12**：旧负责人卡顿在 B 阶段删除前、新负责人完成本轮并开启新一轮扫描，旧负责人醒来（验证 C-5 `/gc/scan` `czxid` 校验不误删新记录）。

### S-5. 补全与官方 SMT 文档的对标说明（§2.6、§3.2）
- **跨副本读己之写**：官方 SMT 文档（`04-docs-sharedmergetree.md`、`14-docs-parallel-replicas-cloud.md`）明确说明并行副本异步落后是常态，若需保证在另一台副本上发起并行副本查询读到刚写入的数据，应先执行 `SYSTEM SYNC REPLICA LIGHTWEIGHT`（或官方的 `select_sequential_consistency = 1`）。我们第一版已实现 `SYSTEM SYNC REPLICA LIGHTWEIGHT`、暂拒 `select_sequential_consistency`，建议在 §2.4 写明该对标差异与推荐用法。
- **自动并行副本（`automatic_parallel_replicas_mode`）**：26.8 中 `considerEnablingParallelReplicas.cpp` 依赖 `enable_analyzer = 1` + `parallel_replicas_local_plan = 1` 并会对同一查询二次建计划，建议加 1 条冒烟测试确认在 `StorageSharedMergeTree` 上无异常。
- **是否可不改官方盘层代码的对比结论**：
  - 核对 26.8 盘层代码：官方现有 `key_template`（`DiskS3Utils.cpp:22`）仅支持静态正则和 `{replica}` 宏，**不支持 `{path}`/`{table}` 变量**；`s3_plain_rewritable` 不支持不可变共享对象与 `keep_objects_on_remove`；`MetadataStorageFromDisk` 是 `final` 类。
  - 若坚决不改官方盘层，唯一可行方案是**盘级（服务级）全盘扫描**：在 Keeper 建全盘表注册表 + 全局 `/gc/epoch`，扫描整个 `<盘前缀>/` 并汇总盘上所有表的 `/manifests`。但该方案有致命短板：① 只要有另一集群、普通 MergeTree 表或未注册表共用同一桶前缀，就无法证明安全，极易误删他人数据；② 必须额外登记保护每张表的 `format_version.txt` 等非清单对象；③ 表数量大时单次扫描扇出极高。
  - **结论**：第一版已经改动了 `MetadataStorageFromDisk`（`keep_objects_on_remove`），在此基础上以独立显式配置开关增加 ~40–60 行路径前缀键生成，是改动面最小、安全边界最清晰的做法，**没有必要为了避开这 40 行去承受全盘扫描的安全风险**。

---

## 三、无问题（经源码与形式化核对确认成立）

1. **任务协调模式并行副本（`read_tasks` + `parallel_replicas_local_plan = 1`）的快照正确性（§2.1–§2.4）**：
   - 经逐行核对 26.8 源码（`ParallelReplicasLocalPlan.cpp:271`、`ParallelReplicasReadingCoordinator.cpp:359-361, 429-466, 536-546, 639-642, 1012-1060, 1222-1239`），设计稿论述完全准确：发起方在任何声明前被固定为快照副本，协调者仅采纳快照副本的工作集、仅把块范围派发给声明过该块的副本、剩余范围由快照副本兜底。
   - 我们的共享表满足“同名块全集群同内容”（全表 `/block_number` CAS 不复用 + 合并仅发布一个 `part_id` + 无原地修改）以及“查询持有块指针期间引用计数 > 1 不释放本地元数据与 Keeper pin”。在副本写入落后、合并落后、`DROP PARTITION` 落后场景下，结果严格等于发起方快照，不重不漏，与官方 SMT 行为完全一致。
   - 同步加载时增加 `part_name -> part_id` 与 Keeper 一致性断言（§2.3）轻量合理。
   - 本线路继续拒绝 `make_distributed_plan`（§2.6）判断准确：26.8 `ReplicatedReadImplementation.cpp:40` 对 `isSharedStorage()=true` 默认假设各节点可见同一快照，直接省略 BroadcastExchange，而异步同步下落后副本会抛 `NO_SUCH_DATA_PART`。

2. **孤儿回收核心安全证明“回收代前进 2 次（`E -> E+2`）”（§3.5 第 1–6 步）**：
   - 在补齐 C-3、C-4、C-5、C-6 的工程边界前提下，核心逻辑栅栏证明严密无误：
     - 任一在第 A 阶段被列出的对象 `o`，其上传前读到的 `s` 满足 `s <= epoch(upload_start) <= epoch(object_in_S3) <= epoch(list_end) <= E`（第 3 步先 `sync` 后读 `E` 保证了线性一致上界）；
     - 提交事务携带 `check /gc/epoch = v` 且仅当 `v <= s + 1` 时发送，因此允许跨 1 次加代（避免误杀跨零点正常短操作）的代价就是需要等回收代前进 **2 次**（`>= E + 2`），少于 2 次不安全（`s = E` 的操作仍可能在 `E + 1` 提交），满 2 次后任何引用 `o` 的提交在 Keeper 侧永远不可能成功；
     - 第 B 阶段在确认 `>= E + 2` 之后的同一 Keeper 会话（经过 `sync`）全量读取 `/manifests` 得到 `R2`，线性一致性保证所有在 `< E + 2` 成功提交的清单必在 `R2` 中（除非已被正常回收流程“先删对象再删清单”清理完毕，重复删对象无害）；
     - 安全性不依赖节点时钟同步、不依赖其他节点本地 `PendingCommit`，在多扫描者并发、进程 `kill -9`、网络断连和重复删除下均保持安全。

3. **仅扫描 `tmp_` 前缀隔离 `format_version.txt` 的设计思路（§3.4 A）**：
   - 核对 `MergeTreeData.cpp:539-600`（`format_version.txt` 直接 `writeFile` 到表根目录，键在 `<表前缀><32 random>` 不在 `tmp_` 下）和第四稿 R4（清单在目录仍为 `tmp_*` 时生成、提交成功后才改名），所有块对象键都在 `tmp_` 下而 `format_version.txt` 与 `smt-owner` 均不在 `tmp_` 下，隔离干净。

---

## 四、未决问题（§4 开放问题 1–10）逐项倾向与理由

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| 1 | `make_distributed_plan` 是否打开 | **本线路不开**（同设计稿） | 26.8 `ReplicatedReadImplementation.cpp:40` 对 `isSharedStorage()=true` 假设全节点快照一致，异步落后会报 `NO_SUCH_DATA_PART`；留待独立线路专项验证。 |
| 2 | 跟随方不能读时返回空计划 | **不做，照旧抛错**（反对设计稿） | 在 `parallel_replicas_local_plan=0`、旧分析器 JOIN/子查询、自定义键路径下会静默返回 0 行或错误结果，且违反第四稿 R7；见 C-2。 |
| 3 | 自定义键方式是否打开 | **倾向本线路先不开**（反对设计稿）；若开必须降级文档承诺 | 自定义键不走协调者，副本落后时静默撕裂快照（丢新写入/返半个已删分区），与 §0 承诺矛盾；为 8 个回环测试引入静默错读风险不划算，见 C-1。 |
| 4 | 改官方盘层键生成（~40 行） | **改，但用独立盘配置开关**（修正设计稿） | 不改只能做全盘扫描+全局表注册，跨集群共桶时无法自证安全且难隔离 `format_version.txt`；改盘层代价极小，但应与 `keep_objects_on_remove` 解耦并补修 `MetadataStorageWithPathWrapper` 与 `key_template` 互斥，见 C-6。 |
| 5 | 未完成的分片上传 | **短期用桶生命周期规则（≥ 3 天），前提是先在 WEKA 实测验证；不支持则切备选** | 生命周期规则零代码、不增复杂度；若 WEKA 不支持，备选的 `ListMultipartUploads + AbortMultipartUpload`（~80 行）也必须纳入 A/B 两阶段与 `E+2` 栅栏，不可裸按时间中止。 |
| 6 | 第一版建的表（键不带路径） | **不做全盘扫描兼容**（同设计稿） | 第一版未上线可直接重建测试桶；代码只需对缺失 `/gc/epoch` 的旧表优雅跳过或按需初始化，避免启动/提交崩溃即可。 |
| 7 | 删表时按前缀全删（§3.4 G） | **做，但必须先按 C-3 修正** | 必须从 Keeper 持久 `/gc/prefixes` 取旧表前缀（绝不用 `this->getRelativeDataPath()`）、核对旧表 `table_generation` 对应的 `smt-owner`、最后删 `smt-owner`；否则续删有误删新表风险。 |
| 8 | 回收间隔默认 1 天 | **赞成默认 86400 秒（1 天）** | 最坏允许 1 天、最好允许 2 天的合法写入/合并，足够覆盖超大合并与大导入，1–3 天孤儿留存成本极低；测试时调为 2 秒即可。 |
| 9 | 大表读全部清单开销 | **当前阶段接受**（同设计稿） | 3000 块 × 20 KiB ≈ 60 MiB 每天 2 次完全可控，前提是拆成独立后台任务（不阻塞 `cleanupTask`）并分批读取，见 C-5。 |
| 10 | 扫描记录放 Keeper 还是本地 | **放 Keeper，但限制字节上限并加 `czxid` 保护**（修正设计稿） | 换负责人不丢 2 天等待进度；通过剥离公共前缀 `<table_prefix>tmp_` + 限制单轮总字节（2–4 MiB）避免撞 `max_request_size`，见 C-5。 |
