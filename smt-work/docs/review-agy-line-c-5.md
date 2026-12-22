# 线路 C 设计复审意见（第六稿：照官方全开 + 写入令牌）

审查对象：[2026-12-16-line-c-parallel-replicas-orphan-gc-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-c-parallel-replicas-orphan-gc-design.md)（第六稿）  
对照材料：云树 `/home/ham/work-clickhouse-smt/ClickHouse-cloud`（`MergeTreeDataWriter.{h,cpp}`、`MergeTreeData.h`、`StorageReplicatedMergeTree.cpp`、`StorageSharedMergeTree.{h,cpp}`、`ReadFromMergeTree.cpp`、`makeDistributed.cpp`、`ReadFromMergeTreeAtWorker.{h,cpp}`、`applyParallelReplicas.cpp`、`distributedIndexAnalysis.cpp`、`TableNode.cpp`）。

**总评**：方向更正清晰，R4-1、R4-2 已解决；并行副本照官方全开后，**经云树全量 `isSharedStorage()` 与读路径源码核对，未发现“官方 RMT/SMT 没有、只有我们共享存储才有”的正确性缺陷**。但在第六稿新引入的“写入令牌（§3.5 B）”中查出 **2 项必须改的实码/记账缺口**，以及偏离清单（§2.7）**2 项建议补齐**。

---

## 一、三个审查问题直答

1. **R4-1、R4-2 是否已解决？**
   - **R4-1**：**已解决**（§3.5 B 句柄寿命明确按 `shutdown(false)` DETACH 与 `drop()` `dropAllData()` 之后 DROP 区分，配 G22）。
   - **R4-2**：**主问题已解决**（失败路径不再扫 `disk->getStorageObjects()`，改删令牌记录的新对象，配 G21），但新引入的 `WriteToken` 自身存在 **2 项必须改的缺口（R5-1、R5-2）**。
2. **照官方全开后，有无我们共享存储特有的正确性问题？**
   - **并行副本全开（不含 `make_distributed_plan`）：无。** 核对云树全部 `isSharedStorage()` 分支、并行副本各模式与会话/占用模型：
     - 任务协调、自定义键、采样键、计划式（[applyParallelReplicas.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Processors/QueryPlan/Optimizations/applyParallelReplicas.cpp#L103)）、计划序列化、`JOIN`、`IN` 子查询、`distributed_index_analysis`（[distributedIndexAnalysis.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Interpreters/ClusterProxy/distributedIndexAnalysis.cpp#L793-L827) 缺块自动回退本地分析）均无共享存储特有错结果；
     - 我们依赖 Keeper `/pins` 保护在读块，会话失效时由 `read()` + `getStorageSnapshot()` 的 `assertCanRead()` 拦截，不会在无占用下误读已被回收的块。
   - **仅 `make_distributed_plan`（D1 选项甲）有一处我们特有的桩交互问题**：见 **S5-1**（不出错结果，但在副本不落后时也会对延迟 `FINAL` 报 `SUPPORT_IS_DISABLED`）。
3. **偏离清单（§2.7）是否完整？**
   - 基本完整，建议补 2 处（见 **S5-1**）：① D1 选项甲在 `ReadFromMergeTreeAtWorker` 为桩时的延迟 `FINAL` 报错行为；② 补列“会话断连/未完成首次同步时拒绝读（`assertCanRead()`）”这条第一版固有偏离。

---

## 二、必须改（写入令牌的 2 项实码/记账缺口）

### R5-1. `beginPartWrite(tmp_part_dir, upload_epoch)` 在写入路径（`writeTempPart`）无法按设计稿调用：`tmp_insert_*` 目录名在官方私有方法内才生成

- **云树源码核实**：
  - [MergeTreeDataWriter.h](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeDataWriter.h#L91-L95) 与 [L135-L143](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeDataWriter.h#L135-L143)：`writeTempPart(...)` 不接受临时目录名参数，`writeTempPartImpl(...)` 是 **`private`**；
  - [MergeTreeDataWriter.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeDataWriter.cpp#L711-L770)：`block_number = data.insert_increment.get()` 在并发写入间递增，随后内部结合 `minmax_idx`、`optimize_on_insert` 算出 `part_name`，再拼出 `part_dir = "tmp_insert_" + [data.getPostfixForTempInsertName() + "_"] + part_name`（`:765-770`）。
  - 因此 §3.5 B（第 242、254 行）要求引擎在调用 `writeTempPart` **之前**传 `tmp_part_dir` 给 `beginPartWrite(tmp_part_dir, upload_epoch)`，在不改官方 `MergeTreeDataWriter` 的前提下**无法实现**（合并路径 `tmp_merge_<future_part->name>` 事前已知，写入路径事前未知）。
- **零官方改动改法**：
  - 复用官方基类已有虚函数 [MergeTreeData.h](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeData.h#L1446) `virtual std::string getPostfixForTempInsertName() const`（`MergeTreeDataWriter.cpp:766` 在调用线程同步调用）：
    1. 写入路径在 `writeTempPart` 前调用 `beginInsertWrite(upload_epoch)` 生成唯一随机 `token_id`，并在当前线程设置 `thread_local` 后缀 `tok_<token_id>`；`StorageSharedMergeTree::getPostfixForTempInsertName()` 返回该后缀，使 `writeTempPart` 创建的目录为 `tmp_insert_tok_<token_id>_<part_name>`；
    2. `MetadataStorageFromKeeper` 对该目录前缀（`tmp_insert_tok_<token_id>_*`）直接映射到该令牌——无需改官方文件、兼容并发 `INSERT` 与异步上传，且从目录名上彻底杜绝写入路径的目录名复用；
    3. 合并路径（`tmp_merge_<name>`）与 B 线路径（`tmp_clone_*`、`tmp_restore_*`）事前已知精确目录名，照旧按精确目录名调用 `beginPartWrite(tmp_part_dir, upload_epoch)`。

---

### R5-2. §3.5 B 写入令牌第 2 条记账口径有缺口：不按“本事务本令牌已分配集合”过滤，会把外来键误记进 F

- **问题**：第六稿撤掉了第五稿 C3（见第 10 节 S4-1，第 684 行），完全靠写入令牌的 F 集合拦住外来键。但 §3.5 B 第 256 行写的是：
  > “事务代理在这个目录里生成键时记下‘已分配（键、目标文件）’；本地元数据事务**提交成功**后，把这个事务里写成的文件的对象（从提交后的本地元数据取，带大小）记为‘已写成’。”
- 若实现按字面直接从提交后的本地元数据读出该文件的全部对象记进 F，则任何在同一事务里通过 `createMetadataFile`、`addBlobToMetadata`、`writeStringToFile`、`moveFile`/`replaceFile` 混入的外来键都会进入提交后的本地元数据、从而被误记进 F——不仅绕过发布前核对（破坏两代证明前提“每个键只首次发布一次”），还会在失败清理时误删外来对象。
- **改法**：第 2 条明确写死过滤条件——本地元数据事务提交成功后，**仅当对象满足 `(key, path)` 属于本事务本令牌的“已分配”集合、且出现在提交后的本地元数据中**，才从提交后本地元数据取 `bytes_size` 记入 F；若该事务写入/移入的键不在本事务“已分配”集合内，直接拒绝（或绝不记入 F）。

---

## 三、建议

### S5-1. 偏离官方清单（§2.7）补齐 2 处，便于用户完整决策
1. **D1 选项甲补充 `ReadFromMergeTreeAtWorker` 桩导致的非落后报错**：核对 [ReadFromMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Processors/QueryPlan/ReadFromMergeTree.cpp#L6577-L6580)、[L6624-L6626](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Processors/QueryPlan/ReadFromMergeTree.cpp#L6624-L6626) 与 [makeDistributed.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Processors/QueryPlan/Optimizations/makeDistributed.cpp#L1502-L1518)——因为云树里 `StorageSharedMergeTree::isSharedStorage() == true` 而 `ReadFromMergeTreeAtWorker::canCreateFrom()` 恒为 `false`，在选项甲下若执行带延迟 `FINAL` 过滤（row policy / `PREWHERE`）的查询且 `distributed_plan_prefer_replicas_over_workers = 0`（默认），即便**副本完全不落后**也会在 `ReadFromMergeTree::serialize()` 报 `SUPPORT_IS_DISABLED`（非共享 RMT 不会）。建议在 D1 选项甲写明（需同时配 `distributed_plan_prefer_replicas_over_workers = 1`，或选乙/丙）。
2. **补列 D3：会话断连/未完成首次同步时拒绝读**：官方 RMT 在 Keeper 断连时仍允许读本地块，而我们因对象依赖 `/pins` 保护，在 `read()` 与 `getStorageSnapshot()` 均调用 `assertCanRead()` 拒绝断连读（含新分析器 `EXPLAIN` 经 `TableNode` 调 `getStorageSnapshot()`）。这是共享存储架构固有差异（第一版 R7），列进 §2.7 使偏离清单真正无遗漏。

### S5-2. `StorageSharedMergeTree::read()` 旧分析器路径对齐确认
- §2.5 第 3–4 步已完整对齐 [StorageReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageReplicatedMergeTree.cpp#L6275-L6308)，建议实现时顺带确认：旧分析器下 `read()` 若走了 `executeQueryWithParallelReplicas` 或 `executeQueryWithParallelReplicasCustomKey`，之前已执行第 1 步 `assertCanRead()`，与新分析器经 `TableNode -> getStorageSnapshot()` 的行为完全一致。

---

## 四、无问题

1. **R4-1、R4-2 已正确解决**：句柄释放按 DETACH/DROP 区分（G22）；失败清理改用令牌记录的新对象（G21）。
2. **并行副本照官方全开无共享存储特有错结果**：全量核对了云树 `isSharedStorage()` 的 8 处引用与并行副本全部模式，与官方 RMT/SMT 语义一致；多表落后语义已在 §2.6 如实写明并提供官方部署可选设置。
3. **孤儿回收做法一/二结构清晰、O4-3/O4-4 修复到位**：`/gc/work` 与 `/gc/permit` ACL 隔离、每批 `sync` 重核、第 B 阶段无许可也收尾撤记录、删表保留 `/metadata` 与 `/storage` 到最终多操作均成立，便于用户直接拍板。
