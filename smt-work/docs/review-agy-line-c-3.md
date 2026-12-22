# 线路 C 设计复审意见（第四稿：路线一官方结构对齐）

审查对象：[2026-12-16-line-c-parallel-replicas-orphan-gc-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-c-parallel-replicas-orphan-gc-design.md)（第四稿）  
对照材料：[2026-12-16-no-official-changes-audit.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-no-official-changes-audit.md)、[review-agy-line-c-2.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-line-c-2.md)、ClickHouse 26.8 源码（`Disks/DiskObjectStorage/...`、`Planner/...`、`Analyzer/...`、`Processors/QueryPlan/ReadFromMergeTree.cpp`、`Interpreters/GlobalSubqueriesVisitor.cpp`、`Interpreters/InterpreterSystemQuery.cpp`、`programs/main.cpp`）。

**总评**：第四稿按“路线一”重构得非常干净，真正做到**本线路官方文件 0 改动**；第 2 轮的 **R2-1、R2-2、R2-3 以及 R2-4 主体均已正确解决**；把孤儿扫描迁到官方子命令 `clickhouse shared-merge-tree-garbage-cleaner` 后，**核心 `E -> E+2` 安全证明依然完全成立**，而且把删除权限收口为“命令行参数 + Keeper `/gc/delete_permit`”双钥匙，工程风险更低。

针对第四稿引入的新机制做源码级核对后，发现 **3 项必须改的问题**（两项为源码核实后的确定性 Bug/绕过漏洞，一项为清理程序时钟与游标边界），改完即可定稿进入实现。

---

## 一、第 2 轮审查项（R2-1 … R2-4）闭环核对

| 编号 | 第 2 轮问题 | 第四稿处理 | 核对结论 |
|---|---|---|---|
| **R2-1** | 自定义键/采样键缺启用门槛；撤回 `PlannerJoinTree.cpp` 改动 | 改用 `canUseParallelReplicasCustomKey()` 与四条件采样键检查；撤回 `PlannerJoinTree.cpp`；`totalRows*()` 同步对齐（S2-3） | **已完全解决** |
| **R2-2** | `/storage_layout` 挡不住第一版旧程序；本机盘未开开关需拒绝 | 存储代并入 `/storage` 新格式 `smt-storage 2`（第一版 `checkTableStorage` 整串比对确实拒绝）；改用 `s3_with_keeper` 专用盘类型，解析或登记失败一律拒绝不降级 | **已完全解决** |
| **R2-3** | §3.4 G 删表续删缺 `storage_identity` 校验、分批锁校验、`/storage` 原子删除顺序 | 全部补齐（含无清单时单独核对、剥缓存层再 `iterate`、`/storage` 进最终多操作） | **已完全解决** |
| **R2-4** | `registerObjectKeyPrefix` 包装类、撤销时机、并发/幂等/目录边界 | 句柄式登记、引用计数、读写锁、目录边界匹配、不在 `partialShutdown()` 撤销而在 `finish()` 后释放均已落位 | **新改法引入 1 个缓存盘必崩 Bug（见 R3-1）**：第四稿改用“按盘名 + 表目录进程内单例”，在缓存盘上必然失配 |

---

## 二、必须改（写代码前必须修掉）

### R3-1. §3.4 B 缓存层下“按盘名 + 表目录”进程内单例登记必然失配（缓存盘上写入全部失败）；且 `MetadataStorageFromCacheObjectStorage::getUnderlying()` 本就是公开方法

- **源码核实（确定性 Bug）**：
  - 查看 [RegisterDiskCache.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/RegisterDiskCache.cpp#L129-L157)、[DiskObjectStorageCache.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/DiskObjectStorageCache.cpp#L15-L31) 和 [MetadataStorageFactory.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp#L174-L175)：
    - 底层 `s3_with_keeper` 盘（例如盘名 `s3_raw`）构造 `MetadataStorageFromKeeper` 时，传入的 `name` 是 **`"s3_raw"`**；
    - 外层 `type = cache` 盘（例如盘名 `s3_cache`）调用 `wrapWithCache(..., layer_name = "s3_cache")` 创建新的 `DiskObjectStorage`，其 `getName()` 返回 **`"s3_cache"`**；
    - 表的存储策略指向缓存盘 `s3_cache`，所以引擎 `getSharedDisk()->getName()` 拿到的是 **`"s3_cache"`**，而底层 `MetadataStorageFromKeeper` 持有的盘名是 **`"s3_raw"`**！
  - 按第四稿 §3.4 B（第 301–303 行）“按盘名 + 表目录放进进程内单例，引擎用自己的盘名登记、事务用自己的盘名查”，在所有带缓存层的盘上**两个盘名永远不相等** → 100% 查不到登记 → 回退写旧随机键 → 随即被发布前核验 `checkObjectsInStoragePrefix` 报 `LOGICAL_ERROR` 拦死，**缓存盘完全不可写**！
  - 同时，第四稿第 301 行称“`MetadataStorageFromCacheObjectStorage` 的 `underlying` 是私有成员，取不到”属于**误读**：[MetadataStorageFromCacheObjectStorage.h](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/MetadataStorages/Cache/MetadataStorageFromCacheObjectStorage.h#L19) 第 19 行已**公有导出** `MetadataStoragePtr getUnderlying() const;`（实现在 `.cpp:12-15`）！
- **改法（零官方改动，彻底去掉全局单例）**：
  1. **删掉进程内按盘名的全局单例**。引擎直接解包 `disk->getMetadataStorage()`：
     ```cpp
     MetadataStoragePtr meta = disk->getMetadataStorage();
     while (auto * cached = dynamic_cast<MetadataStorageFromCacheObjectStorage *>(meta.get()))
         meta = cached->getUnderlying();
     auto * keeper_meta = dynamic_cast<MetadataStorageFromKeeper *>(meta.get());
     ```
     若 `keeper_meta == nullptr`（如套了加密盘 `MetadataStorageWithPathWrapper` 或非 `keeper` 元数据），直接报错拒绝。
  2. 引擎直接在该 `keeper_meta` 实例上调用 `registerObjectKeyPrefix(table_dir, storage_prefix)` 和 `checkObjectsInStoragePrefix(table_dir, objects)`：无论套 0 层还是多层缓存盘，天然精准命中同一实例，无盘名耦合、无进程级状态污染。
  3. **附带校验（路线一实现 `MetadataStorageFromKeeper` 必做）**：核对 [MetadataStorageFromCacheObjectStorage.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/MetadataStorages/Cache/MetadataStorageFromCacheObjectStorage.cpp#L290-L311)，缓存事务 `commit()`/`tryCommit()` 会调 `underlying->getSubmittedForRemovalBlobs()` 并塞进缓存层自己的 `objects_to_remove`。因此 `MetadataStorageFromKeeperTransaction::getSubmittedForRemovalBlobs()` 也必须始终返回空（不能只让 `MetadataStorageFromKeeper::getBlobsToRemove()` 返回空）。

---

### R3-2. §2.5/§2.6 只靠 `collaborate_with_initiator && !canUseParallelReplicasOnFollower()` 拦多表读，在 `serialize_query_plan = 1` 下存在确定性绕过漏洞

- **逐路径源码核实（同时解答 §2.6 两处“没核实”）**：
  1. ✅ **新分析器 SQL 路径的 `IN (SELECT ...)`（§2.6 没核实 #1）**：已核对 [Planner.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Planner/Planner.cpp#L2009-L2013)——构建 `IN` 子查询计划时 `GlobalPlannerContext` 的 `parallel_replicas_table` 传 `nullptr`，因此 [PlannerJoinTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Planner/PlannerJoinTree.cpp#L2499-L2525) 会把子查询上下文的 `allow_experimental_parallel_reading_from_replicas` 置 `0`。**SQL 路径下第 5 步确实能拦住 `IN (SELECT ...)`**！
  2. ✅ **新分析器标量子查询（§2.6 没核实 #2）**：分析阶段在发起方求值折叠成常量；若未折叠而在跟随方求值，[evaluateScalarSubqueryIfNeeded.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Analyzer/Resolve/evaluateScalarSubqueryIfNeeded.cpp#L164-L197) 也会把 `allow_experimental_parallel_reading_from_replicas` 置 `0`，**SQL 路径下第 5 步能拦住**。
  3. ✅ **旧分析器 JOIN / `IN (SELECT ...)`**：核对 [GlobalSubqueriesVisitor.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/GlobalSubqueriesVisitor.cpp#L167-L220)，旧分析器在发起方已自动将并行副本下的 `JOIN` 右侧和 `IN` 子查询改写为外部表（GLOBAL JOIN / GLOBAL IN），发起方读一次，不会让跟随方各读。
  4. ❌ **确定性绕过漏洞：`serialize_query_plan = 1` 下的 JOIN / `IN (SELECT ...)` 完全绕过第 5 步！**
     - 核对 [ReadFromMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Processors/QueryPlan/ReadFromMergeTree.cpp#L6654-L6655) 和 [L6723, L6775-L6794](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Processors/QueryPlan/ReadFromMergeTree.cpp#L6723-L6794)：
       - 发起方序列化 JOIN 计划时，左表 `ReadFromMergeTree` 置 `flags |= 32`（`enable_parallel_reading = true`），右表不置 bit 32（`enable_parallel_reading = false`）；
       - 跟随方反序列化 `ReadFromMergeTree::deserialize` 时，把**未关闭并行副本设置的 `ctx.context`** 直接传给右表的 `table.getStorageSnapshot(metadata_snapshot, ctx.context)`，然后直接调 `executor.readFromParts(..., enable_parallel_reading = false)`，**既不关 `ctx.context` 里的设置，也不调用 `StorageSharedMergeTree::read()`**！
       - 结果在右表的 `getStorageSnapshot()` 里，`collaborate_with_initiator == true` 且 **`canUseParallelReplicasOnFollower() == true`** → **第 5 步条件为假，右表直接放行** → 各跟随方拿落后工作集本地全读右表，**静默返回错误 JOIN 结果**！
       - 注意：即便改成“跟随方第二次进共享表读就拒”，也拦不住 **`plain_mt JOIN smt2`**（左表是普通 MergeTree，右表 `smt2` 是该查询在跟随方上第一次进共享表）。
- **改法（零官方改动）**：
  - 在 `StorageSharedMergeTree::read()` 和 `StorageSharedMergeTree::getStorageSnapshot()` 中，**当并行副本启用或处于跟随方（`canUseTaskBasedParallelReplicas() || getClientInfo().collaborate_with_initiator`）且 `settings[Setting::serialize_query_plan]` 为真时，直接报 `NOT_IMPLEMENTED`**（与 `parallel_replicas_plan_based` 同等待遇；`serialize_query_plan` 默认 `false`，不影响正常并行副本查询）。
  - 测试 P5 相应调整：验证 `serialize_query_plan = 1` 与并行副本组合被明确拒绝；单机非并行下的 `serialize_query_plan = 1` 不受影响。

---

### R3-3. §3.4 E 独立清理程序两处边界：加代仍受执行机时钟超前影响可把窗口缩成 Cron 周期；`/gc/last_scan` 在 20 万键分批与 2 MiB 截断下的续扫/游标状态机未定清

- **问题 1（CronJob 节点时钟超前仍会引发高频加代）**：
  - §3.4 E 第 378 行删掉单调时钟后，改为比较 `本机时间 - epoch.mtime >= I`，并认为“按每小时跑一次算最多一小时一代”。
  - 若运行 CronJob 的 K8s 节点或容器时钟比 Keeper 快超过 `I`（如 +25 小时），每次 Cron 触发（每小时一次，若调密甚至每 10 分钟一次）都会把 `/gc/epoch` 加 1，**把 1 天窗口静默压缩成 1 小时**，所有耗时超过 1–2 小时的合并和大写入都会持续被 `ABORTED` 撤销。
  - **零成本根治改法**：清理程序启动时本就会建临时节点 `/gc/cleaner_lock`；紧接着用 `exists("/gc/cleaner_lock", &lock_stat)` 读取该节点的 **`stat.ctime`**（即 **Keeper 领导者自己的当前时间**），改用 **`lock_stat.ctime - epoch_stat.mtime >= I * 1000`** 判定是否加代！彻底摆脱执行机本机时钟，零额外协议，不受任何客户端时钟偏移影响。
- **问题 2（20 万键分批 + 2 MiB 截断下的 `/gc/last_scan` 续扫与游标重置）**：
  - §3.4 E 第 382 行规定第 A 阶段每批最多列 20 万键、候选按 2 MiB 截断，但未把两种续扫边界写清楚：
    1. **大表 0 孤儿分批饥饿**：若一张表有 100 万活跃对象、0 孤儿，第 1 批扫完前 20 万键后 `C` 为空，写入 `/gc/last_scan = (E, key_200000)`。如果下次运行仍受“当前回收代 > `last_scan.epoch`”限制，则扫完一圈需要 **5 天**（500 万对象要 25 天）！应明确：**`cursor` 非空（本轮尚未扫到末尾）时，即使 `current_epoch == last_scan.epoch` 也允许在下次运行继续扫下一批**；只有当 `iterate` 真正到达前缀末尾且 `C` 未被 2 MiB 截断时，才把 `cursor` 置空 `""` 并记 `last_scan.epoch = E`（本代内不再重扫）。
    2. **2 MiB 截断时的游标位置**：若在 20 万键内提前因 2 MiB 截断，游标必须记**实际进入 `C` 的最后一个键**（绝不能记这批 20 万键的最后一个键），否则截断后半段的孤儿会被跳过一整圈；若达到 20 万键上限且未达 2 MiB，则游标记这批第 20 万个键。

---

## 三、建议（推荐采纳）

### S3-1. 清理程序构造 S3 客户端时避免完整 `DiskFactory` 本地副作用，并按 `storage_identity` 自动匹配盘
- 独立清理程序跑在无状态 CronJob 容器中，可能没有 `/var/lib/clickhouse/disks/...` 本地元数据/缓存目录权限，且服务器配置里可能有多个 `s3_with_keeper` 盘或带 `cache` 包装。
- **建议**：清理程序只从服务器配置读取 `s3_with_keeper` 盘的 S3 配置构造底层 `S3ObjectStorage`（不启动 `BlobKillerThread`、不初始化本地 `FileCache`），遍历匹配 `storageIdentity == table_storage.identity` 的存储来列举和删除；找不到匹配盘就报错跳过该表。

### S3-2. 测试控制两处补齐：`SYSTEM STOP FETCHES` 需同时暂停删除标记；清理程序增加 `--phase advance`
- 已核对 [InterpreterSystemQuery.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/InterpreterSystemQuery.cpp#L927-L932)：`SYSTEM STOP FETCHES` 走通用 `startStopAction(ActionLocks::PartsFetch, false)`，无需改官方文件。但测试 P4 要测“`DROP PARTITION` 只被一边处理”，实现 `ActionLocks::PartsFetch` 时需确保它不仅暂停加载新块，也暂停处理删除标记（直接暂停 `syncTask` 即可，与测试预期一致）。
- §3.7 给测试提供了 `--phase A` / `--phase B`，建议一并加 `--phase advance`（测试下显式按版本加一代），让 G2/G3/G10/G11 完全不靠睡眠或改时间即可精确控制回收代。

### S3-3. 在 §3.4 B 补充一行：普通表若误配 `s3_with_keeper` 盘不会被孤儿回收误删
- 第四稿删掉了盘开关 `object_key_prefix_by_registration`，靠“登记即生效”区分。可在 §3.4 B 补一句边界说明：未登记的目录（含 `format_version.txt` 或万一误配的普通表）都走盘默认随机键，不在任何 `smt/<存储代>/` 前缀下，因此**即使未拦截也不会被孤儿回收误删**（真正拒绝普通表用此盘由路线一/B 线的 `MetadataStorageFromKeeper` 统一承担）。

---

## 四、无问题（经复核确认成立）

1. **孤儿扫描迁入独立程序 `clickhouse shared-merge-tree-garbage-cleaner` 后的安全证明（§3.5）完全成立**：
   - 将加代、第 A 阶段、第 B 阶段移出 ClickHouse Server 到独立 CLI 进程，不改变 `s <= E`、`check /gc/epoch = v`（`v <= s + 1`）、“每个物理键只首次发布一次”、`E + 2` 栅栏和单会话 `sync` 读清单的线性一致性；
   - 反而摆脱了新增表设置/服务器设置/进程内领导选举对官方文件的侵入，并使删除权限天然具备“运维显式带 `--allow-delete` + 表下有 `/gc/delete_permit`（且 `czxid` 匹配扫描头）”双保险。
2. **第 2 轮 O2-2/R2-2、O2-3/R2-3、O2-4、O2-5、O2-6、O2-7 的修订全部到位**：
   - 存储代并入 `/storage` 挡住第一版旧二进制（且如实写明了第一版续删唯一可进入路径的影响）；
   - 发布前逐字节核验 `checkObjectsInStoragePrefix` 锁死了“对象键一定落在本表存储前缀内且只首次发布一次”；
   - 撤回 `allObjects()` 覆盖借用的错误推广，并把给 A/B 线的前向约束对齐到官方 `_blob_manager/refcount` 结构；
   - 三档上线（第 1 档程序连 `--allow-delete` 和删对象代码都不编译进来）与停写点导出清单核对证据非常严谨。
3. **非 `serialize_query_plan` 路径下的多表并行副本拒绝（§2.5/§2.6）**：
   - 经源码核实（`Planner.cpp:2009-2013`、`PlannerJoinTree.cpp:2499-2534`、`evaluateScalarSubqueryIfNeeded.cpp:164`、`GlobalSubqueriesVisitor.cpp:167-220`），补齐 R3-2（拒绝并行副本下的 `serialize_query_plan = 1`）后，新旧分析器的单表读、JOIN 另一侧、`IN (SELECT ...)`、标量子查询、计划式并行副本、自定义键、采样键全部覆盖无漏网，且**零官方文件改动**。
4. **路线一官方结构对齐**：
   - 盘层落 `MetadataStorageFromKeeper`、扫描落 `shared-merge-tree-garbage-cleaner`、测试用官方已有 `smt_*` 故障点与 `ActionLocks::PartsFetch`，与核对报告完全一致。

---

## 五、剩余未决问题（§4 问题 1–17）倾向

问题 1、2、4–11、13 已在前两轮达成一致，赞成设计稿推荐；针对第四稿新增/变化项（3、12、14、15、16、17）给出明确倾向：

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| 3 | 盘层放 `MetadataStorageFromKeeper` | **赞成** | 符合路线一且不改官方文件；但须按 R3-1 改用 `getUnderlying()` 解包直接调用，删掉按盘名全局单例。 |
| 12 | 多表 JOIN、`IN` 子查询只在 `read()`/`getStorageSnapshot()` 拒绝 | **赞成，但必须补拒 `serialize_query_plan = 1`**（R3-2） | 26.8 云块无现成改写点，拒绝并提示 `parallel_replicas_prefer_local_join = 0` / `GLOBAL IN` 是零官方改动下最安全可控的做法；补上拒绝 `serialize_query_plan = 1` 后无错结果漏网。 |
| 13 | 第一版续删能进新表删表中途 | **赞成部署禁令，不做独占 Keeper 根** | 第一版未上线且只按清单删不会误删，不值得为混跑增加复杂协议。 |
| 14 | 孤儿回收放清理程序还是服务器后台任务 | **赞成放清理程序 `shared-merge-tree-garbage-cleaner`** | 规避未知表/服务器设置名问题，职责隔离、运维权限清晰，且不阻塞服务器内 `cleanupTask`；按 R3-3 用 `/gc/cleaner_lock` 的 `ctime` 判加代。 |
| 15 | 清理程序真实官方用途是【猜】 | **赞成先复用该入口** | 隔离在独立子命令入口内，万一未来需拆分迁移成本极低。 |
| 16 | 引擎如何找到缓存层下面的 `MetadataStorageFromKeeper` | **反对按盘名单例，改用 `MetadataStorageFromCacheObjectStorage::getUnderlying()` 直接解包**（R3-1） | 缓存盘名和底层盘名不同，按盘名单例必崩；`getUnderlying()` 本就是公有接口，4 行解包彻底解决。 |
| 17 | `IN` 子查询在跟随方上下文是否已关并行副本 | **源码已确认：新分析器 SQL 路径已关，但 `serialize_query_plan = 1` 未关**（R3-2） | 已核实 `Planner.cpp:2009-2013` 和 `PlannerJoinTree.cpp:2499-2525`；拒绝并行副本下的 `serialize_query_plan = 1` 即可全覆盖，同时仍建议用 P8 端到端回归锁定。 |
