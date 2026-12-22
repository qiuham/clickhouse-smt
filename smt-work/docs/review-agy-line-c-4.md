# 线路 C 设计复审意见（第五稿：第 3 轮修订与云树实码核对）

审查对象：[2026-12-16-line-c-parallel-replicas-orphan-gc-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-c-parallel-replicas-orphan-gc-design.md)（第五稿）  
对照材料：云树 `/home/ham/work-clickhouse-smt/ClickHouse-cloud`（`MetadataStorageFromKeeper.{h,cpp}`、`StorageSharedMergeTree.cpp`、`SharedMergeTreeSink.cpp`、`SharedMergeTreeMergeTask.cpp`、`SharedPartManifest.cpp`、`MergeTreeData.cpp`、`S3ObjectStorage.cpp`、`MetadataStorageFactory.cpp`、`KeeperStorageImpl.cpp`、`Planner.cpp`、`PlannerJoinTree.cpp`、`CollectSets.cpp`、`findParallelReplicasQuery.cpp`、`buildQueryTreeForShard.cpp`、`GlobalSubqueriesVisitor.cpp`、`InterpreterSelectQuery.cpp`、`evaluateScalarSubqueryIfNeeded.cpp`）、B 线方案 [2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)、上轮意见 [review-agy-line-c-3.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-line-c-3.md)。

**总评**：第五稿质量很高。第 3 轮的 **R3-1、R3-2、R3-3 以及 O3-1…O3-5 均已正确落位**；并行副本“第一道关（双设置 = 0 + 设置约束）+ 第二道关（引擎防御 + 快速计数/默认值统计）”与孤儿回收“独立清理程序 + Keeper 时间加代 + 事务代理 C1–C3 + 纯函数归属核验 + 双授权闭环”在架构上完全自洽，且严格保持**本线路官方文件 0 改动**。

对照 `ClickHouse-cloud` 第 0 步实际代码逐行核验后，新发现 **2 项必须改的实码级接口/生命周期冲突**（均在写代码时必然触发）和 **4 项建议**，修完这两项即可直接进入实现。

---

## 一、第 3 轮审查项（R3-1 … R3-3）闭环核对

| 编号 | 第 3 轮问题 | 第五稿处理 | 源码复核结论 |
|---|---|---|---|
| **R3-1** | 缓存盘按盘名单例必失配；改用公开 `getUnderlying()` 解包；事务 `getSubmittedForRemovalBlobs()` 恒空 | 删掉按盘名单例，新增 `MetadataStorageFromKeeper::fromDisk()` 逐层调用 `getUnderlying()` 并显式拒绝加密盘和路径包装；核实云树 `MetadataStorageFromKeeper.h:126` 事务 `getSubmittedForRemovalBlobs()` 恒空 | **已完全解决** |
| **R3-2** | 并行副本 + `serialize_query_plan = 1` 绕过拦截 | §2.5 第 3 步在 `read()` 和 `getStorageSnapshot()` 两个入口直接拒绝；更新 P5 | **已完全解决** |
| **R3-3** | 清理程序本机时钟超前导致高频加代；20 万键分批 + 2 MiB 截断游标状态机 | 加代改用 `/gc/cleaner_lock` 的 `stat.ctime`（核实 [KeeperStorageImpl.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Coordination/KeeperStorageImpl.cpp#L383-L387) 与 `mtime` 同源毫秒）；游标非空允许同代续扫，2 MiB 截断记进入候选的最后一个键，到末尾且未截断才置空并记 `E`；核实 [S3ObjectStorage.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp#L346-L355) 原生支持 `start_after` | **已完全解决** |

---

## 二、必须改（对照云树实码核出的 2 项确定性冲突）

### R4-1. §3.4 B 句柄在 `shutdown()` 释放与云树 `StorageSharedMergeTree::drop()` 及 B 线 K2/K3 冲突，会导致 `DROP TABLE` 失败

- **云树源码核实**：
  - [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageSharedMergeTree.cpp#L1073-L1130)：`drop()` 先在 **第 1079 行调用 `shutdown(true)`**，直到 **第 1129 行才调用 `dropAllData()`**。
  - [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeData.cpp#L4896-L4981)：`dropAllData()` 会对表目录调用 `clearPartsFromFilesystemImpl`（将每个块 `moveDirectory` 到 `delete_tmp_*` 再 `removeRecursive`）、`clearOldTemporaryDirectories`、`removeFileIfExists(format_version.txt)`、`removeRecursive(detached)` 等一系列本地元数据删改操作。
- **冲突点**：
  - 第五稿 §3.4 B（第 323 行）仍写“`shutdown()` 里 `background_operations_assignee.finish()` 之后释放句柄”。
  - 而与之统一登记接口的 B 线 K2/K3（[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md#L144-L145)）明确要求“**删表在本地元数据删完之后释放句柄**”且事务代理的 `moveDirectory` 等写操作必须落在已登记目录内。若 `shutdown(true)` 就释放了句柄，紧随其后的 `dropAllData()` 会因表目录已撤销登记而直接报错，**`DROP TABLE` 必败**。
- **改法**：
  - 按 `shutdown(bool is_drop)` 区分：
    1. `is_drop == false`（`DETACH TABLE`、服务关闭）：在 `shutdown(false)` 里 `background_operations_assignee.finish()`（以及 `background_moves_assignee` / `background_streaming_assignee` 的 `finish()`）之后释放句柄；
    2. `is_drop == true`（`DROP TABLE`）：`shutdown(true)` 中**不释放句柄**，保留到 `drop()` 的 `dropAllData()`（`:1129`）完成之后再释放；
    3. 句柄作为成员对象，在 `~StorageSharedMergeTree()` 析构时自然兜底释放（覆盖 `drop()` 异常中途退出或未走到 `drop()` 的情况；因句柄带唯一令牌且引用计数，旧实例晚析构不会误撤同路径新表的登记）。

---

### R4-2. `checkNewObjects` 失败时，云树 `SharedMergeTreeSink::finalizePartitions` 的 `catch` 分支会扫盘删掉全部键（含外部旧键）；且句柄接口缺读取 C2 集合的方法

- **云树源码核实**：
  - 查看 [SharedMergeTreeSink.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp#L299-L324)：
    ```cpp
    try
    {
        partition.manifest = storage.buildManifest(*partition.temp_part->part, partition.part_id, /*op_id=*/ "");
        partition.objects = partition.manifest.allObjects();
    }
    catch (...)
    {
        // 遍历临时目录，把 disk->getStorageObjects(it->path()) 全部塞进 partition.objects
        ...
        throw;
    }
    ```
  - 当 `buildManifest` 内部或紧随其后的 `checkNewObjects` 发现临时块目录里混入了非本次新生成的键而抛出 `LOGICAL_ERROR` 时：
    1. 上述 `catch (...)` 块会直接扫描临时目录的本地元数据，把**包括外部旧键在内的全部键**写入 `partition.objects`；
    2. 随后析构 / `SCOPE_EXIT` 执行 `discardPartitions` → `removePrivateObjects`（`:328-355`），**直接把来源不明的外部对象从 S3 删掉**——直接违背第五稿 §3.4 B 第 309 行“只删 C2 集合里的键，来源不明的键保留并报警”以及 O3-3 的安全要求！
  - 同时，第五稿 §3.4 B（第 279–291 行）定义的 `TableDirectoryHandle` 公开接口只有 `void checkNewObjects(tmp_part_dir, objects) const`，**没有提供读取 C2 新键集合的方法**；而且 C2 在临时目录被删/改名时即丢弃（第 306 行），若在 `temp_part` 析构删目录之后才去取 C2 会拿到空集。
- **改法**：
  1. 在 `TableDirectoryHandle` 上补充 `StoredObjects getNewObjects(const String & tmp_part_dir) const`（或 `takeNewObjects` / 让 `checkNewObjects` 失败前先由调用者取 C2）；
  2. 明确改造 `SharedMergeTreeSink::finalizePartitions`（`:299-324`）及 `SharedMergeTreeMergeTask::finish()`（[SharedMergeTreeMergeTask.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/SharedMergeTree/SharedMergeTreeMergeTask.cpp#L293-L305)）：
     - 在 `buildManifest` / `checkNewObjects` 的失败路径中，**严禁再用 `disk->getStorageObjects()` 遍历临时目录收集待删键**，一律改为**在销毁 `temp_part`（删除临时目录触发 C2 丢弃）之前**，从 `TableDirectoryHandle::getNewObjects(tmp_part_dir)` 取出本次新生成的键集合赋给 `partition.objects` / `private_objects` 再删除；
     - 在 G20 验收中显式覆盖 `SharedMergeTreeSink`（写入路径）与 `SharedMergeTreeMergeTask`（合并路径）两种 `checkNewObjects` 失败场景，确认外部来源对象未被 `removePrivateObjects` 误删。

---

## 三、建议（推荐采纳）

### S4-1. §3.4 B 规则 C3 补上拦截 `writeStringToFile`（和 `writeInlineDataToFile`）
- 云树 [MetadataStorageFromKeeper.h](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h#L105-L106) 将 `writeStringToFile`、`writeInlineDataToFile` 直接转发给 `MetadataStorageFromDisk`。
- §3.4 B 规则 C3（第 307 行）列举了 `createMetadataFile`、`addBlobToMetadata`、`createHardLink`、`moveFile`/`moveDirectory`/`replaceFile`，遗漏了 `writeStringToFile`（直接写原始元数据文件文本可绕过 `createMetadataFile` 写入任意旧键）。建议 C3 对目标位于临时块目录内的 `writeStringToFile` 和 `writeInlineDataToFile` 一并拒绝，封闭 `IMetadataTransaction` 的所有写入口。

### S4-2. `getColumnDefaultnessStats()` 补 `assertCanRead()` 与 `select_sequential_consistency`；`supportsTrivialCountOptimization()` 统一覆盖第 2–7 步
- 云树 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageSharedMergeTree.cpp#L1638-L1666) 中 `totalRows()` 和 `totalRowsByPartitionPredicate()` 都会先调 `assertCanRead()` 并检查 `select_sequential_consistency`，但基类 [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeData.cpp#L7561-L7613) 的 `getColumnDefaultnessStats()` 未调 `assertCanRead()`。重写 `getColumnDefaultnessStats()` 时建议与 `totalRows()` 对齐，同样先调 `assertCanRead()` 并在 `select_sequential_consistency` 为真时返回 `std::nullopt`。
- 另外，§2.5 第 129 行 `supportsTrivialCountOptimization()` 仅列了“第 2、5、6、7 步”，建议连同第 3、4 步（`serialize_query_plan`、`parallel_replicas_plan_based`）抽成一个共用判定辅助函数，避免多处条件漂移。

### S4-3. §2.6 表格更正 `GLOBAL IN` 在新分析器下的实际行为
- 核对 [CollectSets.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Planner/CollectSets.cpp#L131-L148)、[PreparedSets.h](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Interpreters/PreparedSets.h#L280) 和 [Planner.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Planner/Planner.cpp#L2491-L2499)：在新分析器中，`GLOBAL IN (SELECT ...)` 同样调用 `sets.addFromSubquery(...)` 加入 `sets_from_subqueries`，导致 `hasSubqueries() == true`。
- 因此开启第一道关（`parallel_replicas_allow_in_with_subquery = 0`）后，**`GLOBAL IN (SELECT ...)` 也会整条关闭并行副本（强制并行 `>= 2` 时报 `SUPPORT_IS_DISABLED`）**，而非 §2.6 第 150 行写的“发起方读一次（并继续并行）”。这不引入正确性问题（更保守），但建议更正表项描述，以免文档和 P8 测试期望与官方行为不符。

### S4-4. 补充校验 `key_compatibility_prefix` 配置 + 修正 §3.9 编号笔误
- 核对 [MetadataStorageFactory.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp#L37-L48)：若磁盘配置显式设置了不同于 `object_storage->getCommonKeyPrefix()` 的 `key_compatibility_prefix`，则 `MetadataStorageFromKeeper` 生成的对象键前缀会与清理程序按 `common_key_prefix` 算出的预期前缀不一致。建议在 `MetadataStorageFromKeeper` 构造函数中与拒绝 `key_template` 一样，拒绝显式配置与 `common_key_prefix` 不同的 `key_compatibility_prefix`。
- §3.9 第 536–537 行的 `G1–G16` 应同步更新为 `G1–G20`（§3.8 已新增 G17–G20）。

---

## 四、无问题（经云树源码复核确认成立）

1. **并行副本两道关（§2.5 / §2.6）经全路径源码核实无漏网**：
   - **JOIN**：[buildQueryTreeForShard.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/buildQueryTreeForShard.cpp#L1093-L1156) 在 `parallel_replicas_prefer_local_join = 0` 时对 INNER / LEFT / RIGHT JOIN 一律置 `JoinLocality::Global`（无论另一侧是共享表、普通 MergeTree 还是 RMT）；旧分析器 [GlobalSubqueriesVisitor.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Interpreters/GlobalSubqueriesVisitor.cpp#L210-L264) 自动转外部表。
   - **`IN (SELECT ...)` / `IN table` / 嵌套子查询中的 `IN`**：顶层由 [Planner.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Planner/Planner.cpp#L2489-L2500) + [CollectSets.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Planner/CollectSets.cpp#L127-L149) 拦住；嵌套在子查询中的 `IN` 由 [findParallelReplicasQuery.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Planner/findParallelReplicasQuery.cpp#L328-L369)（`allowed_creating_sets == false`）阻止外层下推，随后在内层 Planner 关闭并行副本；标量子查询由 [evaluateScalarSubqueryIfNeeded.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Analyzer/Resolve/evaluateScalarSubqueryIfNeeded.cpp#L164-L202) 关并行；旧分析器由 [GlobalSubqueriesVisitor.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Interpreters/GlobalSubqueriesVisitor.cpp#L163-L208) 关并行或转外部表。
   - **快速计数与默认值统计**：新分析器先查 `supportsTrivialCountOptimization()`（[PlannerJoinTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Planner/PlannerJoinTree.cpp#L514)、`:641`），旧分析器在并行副本开启时跳过 `getTrivialCount()`（[InterpreterSelectQuery.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Interpreters/InterpreterSelectQuery.cpp#L2802)）。
2. **清理程序核对、Keeper `czxid`/时间不变式与双授权闭环（§3.4 E、G、3.5、3.9）**：
   - 云树 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageSharedMergeTree.cpp#L417-L420) 确在同一 multi-op 中建 `/metadata` 与 `/storage`；[KeeperStorageImpl.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Coordination/KeeperStorageImpl.cpp#L383-L387) 保证同一 multi-op 内所有节点的 `czxid` 严格相等（`/storage` 与 `/metadata`、`/gc/scan` 与全部分块均成立），且 `/gc/cleaner_lock` 的 `ctime` 与 `/gc/epoch` 的 `mtime` 同源毫秒，完全脱离执行机时钟。
   - 清理程序 5 项前置核对、每批重核、许可绑定表代与存储代、区分清理程序与删表按前缀全删两种授权、第 1 档不编译删除分支、阶段内暂停点导出证据，闭环严密。
3. **盘层公共前缀与只发布一次证明（§3.4 B、D、3.5）**：
   - 修正后的公共前缀规则（允许空或单个结尾 `/`）、纯函数 `isKeyOfStorageGeneration`、C2/C3 首次发布证明以及对 `_blob_manager/refcount` 与 `gc_protocol` 升级排空的约束，逻辑成立（补齐 R4-1、R4-2、S4-1 即可）。
4. **测试控制手段与官方结构对齐（§3.7、§8）**：
   - 用官方已声明的 `smt_commit_tweaks_gate_close/open`、通用动作锁 `ActionLocks::PartsFetch` 停整个同步任务、`--phase advance|A|B` 与 `--test-barrier-dir`，本线路保持官方文件 0 改动。

---

## 五、剩余未决问题（§4 问题 1–19）倾向

问题 1–17 经前三轮讨论已基本达成一致，赞成设计稿推荐；对第五稿新增的两项给出明确倾向：

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| **18** | 第一道关代价：所有并行副本 JOIN 走 GLOBAL，含 `IN` 子查询的查询不并行 | **赞成接受（请用户确认）** | 在“不改官方 Planner + 副本工作集异步收敛”约束下，这是唯一能同时堵住“另一侧是非共享表（引擎入口不被调）”与各类优化绕过、保证强结果正确性的可控方案；确认时建议一并写明 S4-3（新分析器下 `GLOBAL IN (SELECT ...)` 同样不并行，强制并行时报错）。 |
| **19** | `SYSTEM STOP FETCHES` 暂停整个同步任务（含删除标记） | **赞成接受** | 云树 `SharedMergeTreeSync` 在同一任务循环中先处理删除标记再加载新块；`SYSTEM STOP FETCHES` 只作用于单副本，暂停整个同步任务既符合“副本停止同步”语义，又无需新增非官方故障点，能准确覆盖 P2–P4 测试。 |
