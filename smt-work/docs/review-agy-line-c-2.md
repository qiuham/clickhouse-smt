# 线路 C 设计复审意见（第二稿）

审查对象：[2026-12-16-line-c-parallel-replicas-orphan-gc-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-c-parallel-replicas-orphan-gc-design.md)（第二稿）  
前序意见：[review-agy-line-c-1.md](file:///home/ham/work-clickhouse-smt/docs/review-agy-line-c-1.md)

**总评**：第二稿整体质量大幅提升。用 Keeper 原子生成、永不复用的 128 位**存储代（`/storage_layout`）**配合盘层显式登记，把第一轮最棘手的 `smt-owner` 竞态、多副本 `data_path` 不一致、删表续删归属校验一次性架构级收口；孤儿回收分两阶段灰度上线和“超回收窗口即撤销”的承诺边界清晰、诚实、可落地。

第 1 轮提出的 **C-2、C-4、C-5 已完整解决**，**C-1、C-3、C-6 方向正确但在新改法与具体条件上残留 4 项小范围必须改的问题**（均可快速定稿，无需再改大架构）。

---

## 一、第 1 轮审查项（C-1 … C-6）闭环核对

| 编号 | 第 1 轮问题 | 第二稿处理 | 核对结论 |
|---|---|---|---|
| **C-1** | 自定义键/采样键不走协调者，落后时撕裂快照 | 改为全部拒绝 | **未完全闭环（见 R2-1）**：§2.5 第 2 步漏了 `enable_parallel_replicas > 0 && max_parallel_replicas > 1` 门槛会误拒普通单机查询；且对 `PlannerJoinTree.cpp:2566` 执行顺序及 `Distributed` 路径的描述与 26.8 源码不符 |
| **C-2** | 取消跟随方空计划；重写 `getStorageSnapshot()` 堵 `ReadFromMergeTree::deserialize` | 已删空计划；重写 `getStorageSnapshot()` 调 `assertCanRead()`，不改 `getStorageSnapshotWithoutData()` | **已完全解决** |
| **C-3** | `smt-owner` 竞态/多 `data_path` 缺失/删表续删误删新表 | 改为永不复用的存储代前缀 `/storage_layout`，删掉 `smt-owner` 和 `data_path` | **架构级解决，补 2 处边界（见 R2-2、R2-3）**：§3.4 G 续删缺 `storage_identity` 校验和 `/storage_layout` 原子删除顺序；§3.5/§3.9 误称 `/storage_layout` 能拦住旧 v1 程序 |
| **C-4** | 多分区/去重重写 `min(upload_epoch)`、一次性 watch 重连兜底、`PendingCommit` 归还、`I = 0` 检查 | 全部采纳并补充长合并提前放弃与断线先按 R3 更正判定 | **已完全解决** |
| **C-5** | 2 MiB 截断+去前缀、`/gc/scan` `czxid`+先删子节点、独立 `orphan_gc_task`、剥离缓存层调 `iterate()` | 全部采纳 | **已完全解决**（附第 A 阶段流式早停优化建议 S2-1） |
| **C-6** | 独立盘开关、`key_template` 互斥、`MetadataStorageWithPathWrapper`、逐字节单测 U1 | 全部采纳，改用登记式新接口 `registerObjectKeyPrefix` | **补 1 处接口规格（见 R2-4）**：包装类转发注册路径、撤销登记绝不能放 `partialShutdown()`、并发与幂等语义需写明 |

---

## 二、必须改（写代码前必须定清）

### R2-1. §2.5 拒绝自定义键/采样键缺少并行副本启用门槛（会误拒普通单机查询）；且 `PlannerJoinTree.cpp` 改动的前提与 `Distributed` 路径判断有误

- **问题 1（误拒普通查询）**：§2.5 第 2 步（第 116 行）写：
  > “`parallel_replicas_mode` 是 `custom_key_sampling`、`custom_key_range`，或是 `sampling_key` 且 `parallel_replicas_count > 1`，报 `NOT_IMPLEMENTED`。”
  - 核对 [Context.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/Context.cpp#L9002-L9013) 与 [MergeTreeDataSelectExecutor.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeDataSelectExecutor.cpp#L375-L383)：`parallel_replicas_mode` 只是模式选择项，在 `enable_parallel_replicas = 0`（或 `max_parallel_replicas = 1`）时并行副本处于关闭状态。按当前写法，普通单机查询只要会话或 profile 里带了 `parallel_replicas_mode = 'custom_key_sampling'` 就会被错误拒绝。
- **问题 2（对 `PlannerJoinTree.cpp:2566` 顺序与 `Distributed` 路径的判断偏差）**：
  - §2.5（第 122–125 行）称“新分析器在 `PlannerJoinTree.cpp:2566-2606` 就决定按自定义键分发，早于发起方的 `read()`……经 `Distributed` 表查询时同样经过这两处”。
  - 核对 [PlannerJoinTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Planner/PlannerJoinTree.cpp#L2538-L2568)：
    1. 对直查共享表，第 **2538 行**先调用 `effective_storage->read(...)`，第 **2566 行**才进入自定义键替换！也就是发起方的 `StorageSharedMergeTree::read()` **本来就早于 `:2566`**。
    2. 对经 `Distributed` 表查共享表，发起方在 `:2566` 看到的 `storage` 是 `StorageDistributed`，其 `isSharedStorage()` 为 **`false`**，根本不会触发 `:2566` 的检查；真正拦住 `Distributed` 自定义键路径的，是 `ClusterProxy::executeQuery`（[executeQuery.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/ClusterProxy/executeQuery.cpp#L473-L489)）发往跟随方时保留了 `allow_experimental_parallel_reading_from_replicas` / `max_parallel_replicas` / `parallel_replicas_mode`，由跟随方的 `StorageSharedMergeTree::read()` 拦下。
- **改法**：
  1. `StorageSharedMergeTree::read()` 第 2 步改为严格带启用门槛的判定：
     - 自定义键：`local_context->canUseParallelReplicasCustomKey()`（内置 `enable_parallel_replicas > 0 && max_parallel_replicas > 1 && (CUSTOM_KEY_SAMPLING || CUSTOM_KEY_RANGE)`）；
     - 采样键：`settings[Setting::allow_experimental_parallel_reading_from_replicas] > 0 && settings[Setting::max_parallel_replicas] > 1 && settings[Setting::parallel_replicas_mode] == ParallelReplicasMode::SAMPLING_KEY && settings[Setting::parallel_replicas_count] > 1`。
  2. **无需改官方 `PlannerJoinTree.cpp`**（直查和 `Distributed` 路径在两种分析器下均已在 `read()` 拦截；若为了 `View` 包装等极边缘场景保留防御，也应更正设计稿中“早于 `read()`”与“`Distributed` 经过此检查”的描述，并以 P6 实测确认）。

---

### R2-2. §3.5 / §3.9 误称 `/storage_layout` 能挡住第一版旧程序；且未写明“表有 `/storage_layout` 但本机盘未开开关”的拒绝规则

- **问题 1（`/storage_layout` 实际挡不住第一版程序）**：
  - §3.5（第 350 行）称“有它的表只能由本线路程序挂载”，§3.9（第 427 行）把“`/storage_layout` 的键布局版本挡住旧程序”列为打开删除的第 4 条条件。
  - 核对现有第一版源码 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L466-L507) 和 [L1400-L1428](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L1400-L1428)：第一版只校验 `/metadata`、`/columns`、`/manifests`、`/storage`，**完全不读 `/storage_layout`**，因此第一版旧二进制可以正常挂载并写入一张带 `/storage_layout` 的新表！
  - **对安全性的真实影响**：好消息是，旧 v1 程序不会向盘登记前缀，它写出的对象键仍在旧随机前缀（不在 `<盘前缀>/smt/<存储代>/` 内），**不会被本表的孤儿回收扫到或误删**（只会按第一版方式产生旧前缀孤儿）；`/storage_layout` 的键布局版本真正能挡住的是“本线路及以后版本遇到未来未知布局版本”。
- **问题 2（本机盘开关与表布局不匹配时的行为未写明）**：
  - §3.4 B 第 245 行只写了“建表检查盘开了这个开关，否则不建 `/storage_layout`”。若副本 1 开着开关建了带 `/storage_layout` 的表，副本 2 **忘开** `object_key_prefix_by_registration` 加入或重启挂载这张表，未明确规定必须拒绝。
- **改法**：
  1. 更正 §3.5（第 350 行）和 §3.9（第 427 行）：如实说明 `/storage_layout` 不能阻断 v1 旧二进制，但 v1 旧二进制不登记存储前缀、对象落在存储前缀外，因此**不破坏安全性**；上线条件 4 改为运维确认（或检查集群版本一致），键布局版本用于阻断本线路程序挂载未来更高版本布局。
  2. 在 §3.4 A/B 明确规定：当 Keeper 已存在 `/storage_layout`，而本机盘未开启 `object_key_prefix_by_registration` 时，建表（加副本）直接报错，启动/重连拒绝激活并保持只读，严禁静默跳过登记退回写旧随机键。

---

### R2-3. §3.4 G 删表续删缺少 `storage_identity` 校验、分批锁检查及 `/storage_layout` 原子删除顺序

- **问题**：改用永不复用的存储代后，旧删表线程暂停后误删新表对象的竞态已彻底消除（架构上非常干净）。但对照现有删表实现 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L656-L824)，§3.4 G（第 332–340 行）仍有三处工程细节必须补齐：
  1. **缺少 `storage_identity` 校验**：Step 1 读旧表 `/storage_layout` 后，若未核对 `storage_layout.storage_identity == own_storage`（以及校验和、布局版本），万一新表指向了另一个桶/端点并在同一 Keeper 路径触发 `tryRemoveLeftoversOfRemovedTable`，就会拿着旧表的存储代去新桶删同名路径。
  2. **缺少分批 `holdsDropLock` 检查**：Step 3 列举并分批删除存储前缀对象时，应照 `removeObjectsOfAllParts`（第 692 行）每批前校验 `holdsDropLock`。
  3. **删除 `/storage_layout` 的原子性**：现有 `removeTableNodes`（第 794–805 行）先循环删除 `dropped` 外的所有子节点，最后再一个多操作删 `/dropped/lock`、`/dropped`、表根。若 `/storage_layout` 在循环里被提前删掉随后崩溃，续删就读不到存储代。
- **改法**：
  1. Step 1 校验 `/storage_layout` 的校验和、布局版本以及 `storage_identity == own_storage`；不符或损坏则不删前缀、返回 `Retry` 留待人工处理（与 `removeObjectsOfAllParts` 第 721–728 行一致）。
  2. Step 3 每批删除前核对 `holdsDropLock`；注意先剥离 `CachedObjectStorage` 再调 `iterate`。
  3. Step 4 循环删除子节点时同时跳过 `"dropped"` 和 `"storage_layout"`，把 `remove /storage_layout` 放进最终多操作，与 `/dropped/lock`、`/dropped`、表根**原子一起删除**。

---

### R2-4. §3.4 B `registerObjectKeyPrefix` / `unregisterObjectKeyPrefix` 缺少包装类路径转换、撤销时机与并发/幂等规格

- **问题**：
  1. **`MetadataStorageWithPathWrapper` 必须同时包装注册接口的 `table_dir`**：§3.4 B 第 246 行只提了 `generateObjectKeyForPath` 改为传 `wrappedPath(path)`。若 `MetadataStorageWithPathWrapper` 对 `registerObjectKeyPrefix(table_dir, ...)` 和 `unregisterObjectKeyPrefix(table_dir, ...)` 未对 `table_dir` 同样调用 `wrappedPath(table_dir)`，登记表里的 key 与 `generateObjectKeyForPath` 查表时的 key 就会错位，永远命中不了新键！
  2. **撤销登记的时机极易踩坑**：在 [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L977-L989) 中，`partialShutdown()` 既在会话过期时被调，又在 `shutdown()` 中早于 `background_operations_assignee.finish()` 被调。若把撤销登记放进 `partialShutdown()`，会话抖动或关表瞬间仍在执行的合并就会突然失去前缀登记，把同一数据块的后半批文件写到旧随机前缀里！此外，若无注册令牌，旧表析构可能误撤同 UUID 刚重新 `ATTACH` 的新表登记。
  3. **并发、幂等与目录边界匹配**：`generateObjectKeyForPath` 在所有写/合并线程高并发调用，而 `tryInitializeReplica` 每次重连都会再次登记。
- **改法**：
  1. `MetadataStorageWithPathWrapper` 对 `registerObjectKeyPrefix`、`unregisterObjectKeyPrefix`、`generateObjectKeyForPath` 三处统一调用 `wrappedPath(...)`；`MetadataStorageFromCacheObjectStorage` 全部转发到 `underlying`。
  2. `registerObjectKeyPrefix` 返回 RAII 句柄（或携带注册句柄/存储代），仅在 `shutdown()` 的 `background_operations_assignee.finish()` **之后**或 `~StorageSharedMergeTree()` 中释放；`partialShutdown()` **不撤销登记**（同一张表生命周期内存储代永不变）。
  3. 登记表在 `MetadataStorageFromDisk` 内用 `std::shared_mutex` 保护；`table_dir` 规范化为无前导 `/`、有单尾 `/` 按目录边界前缀匹配（防止 `store/a/b` 误匹配 `store/a/b2`）；同一 `(table_dir, key_prefix)` 重复登记幂等，同 `table_dir` 不同 `key_prefix` 冲突报 `LOGICAL_ERROR`。

---

## 三、建议（推荐采纳）

### S2-1. 第 A 阶段调整为“先读 `R1` → 流式 `iterate` 实时过滤至 2 MiB 即停 → `sync` 读 `E`”，并明确 `/gc/last_scan` 初值与游标重置
- 当前 §3.4 E（第 310–314 行）是先全量列完 `L`，再读 `R1`，再做 `L - R1` 截断到 2 MiB。大表（如 100 万对象）每次扫描会把全部 100 万个键（~150 MB）塞进 `L`，即使前几页就已经凑够 2 MiB 孤儿。
- **建议顺序**：① 先读 `/manifests` 得 `R1`（`R1` 本就只用来缩小候选、不是安全依据）；② 从游标开始流式分页 `iterate`，每页实时过滤 `R1`，**候选总字节达到 2 MiB 立刻停止列举**（若未达 2 MiB 走到末尾再绕回到起始游标即停，防死循环，此时游标重置为空）；③ 停列**之后**再 `sync` 并读 `/gc/epoch` 记为 `E`。
- **安全性等价**：凡进入 `C` 的每个对象，均在 `sync` 读 `E` 之前已被 S3 列举看到，`s <= E` 依然严格成立；同时内存峰值从 `|L| + |R1|` 降到 `|R1| + 2 MiB`，孤儿积压时大幅减少 S3 List 请求。
- 建表多操作同时建 `/gc/last_scan`（初值 `epoch = 0, cursor = ""`，或明确不存在视为 `epoch = -1`），避免第 A 阶段第 5 步区分 `create` 与 `set`。

### S2-2. §2.4 写入断线/入本地失败后的等待条件须覆盖“已被覆盖或已被删除”
- §2.4（第 103–108 行）在断线确认提交或入本地失败后等待这些块加载到本地。若在这极短窗口内别的节点已经把该块**合并成覆盖块**或 **`DROP PARTITION` 删掉**，只等原 `part_name` 出现会白等满 60 秒。
- **建议**：复用 `SYSTEM SYNC REPLICA` 的满足判定——当每个目标块满足 `getActiveContainingPart(info) || isInRemovedRange(info)`（或同步后公共集合已不再缺失）即立即返回；同时响应 `shutdown_called`。

### S2-3. `totalRows*()` 与自定义键模式拒绝口径保持一致
- 若 `totalRows()` / `totalRowsByPartitionPredicate()` 不检查 `canUseParallelReplicasCustomKey()`，`SELECT count() FROM smt`（走快速路径）会成功，而 `SELECT count() FROM smt WHERE x > 0` 会报 `NOT_IMPLEMENTED`。建议在 `totalRows*()` 仿照 `select_sequential_consistency`（[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L1604-L1605)），当 `canUseParallelReplicasCustomKey()` 为真时返回 `{}`，统一落到 `read()` 报错。

### S2-4. 键生成复用官方生成器，单测 U1 覆盖空盘前缀
- `MetadataStorageFromDisk` 中每个已登记表可直接持有 `createObjectStorageKeyGeneratorByPrefix(normalized_storage_prefix)`（[ObjectStorageKeyGenerator.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Common/ObjectStorageKeyGenerator.cpp#L36-L39)），直接生成 `<存储前缀>[a-z]{3}/[a-z]{29}`，无需自写随机串生成。
- 建议单测 U1 同时覆盖三种盘公共前缀：`"smt-test/"`、`"smt-test"`、以及桶根空前缀 `""`。

---

## 四、无问题（经复核确认成立）

1. **存储代前缀（`/storage_layout`）替代 `smt-owner` + `data_path` + `/gc/prefixes` 的核心架构**：
   - `/storage_layout` 与 `/metadata` 在同一建表多操作中原子创建，存储代 128 位随机且永不复用，彻底消除了跨集群/同 UUID 冲突、多副本 `data_path` 不同、删副本丢前缀、以及删表暂停线程醒来误删新表对象的全部竞态。
2. **“超回收窗口即撤销”承诺（§3.4 D、§3.5）**：
   - 语义诚实清晰、自洽无漏洞：
     - 所有已发布和未来可能发布的对象严格受 `E+2` 栅栏保护，绝不会被删；
     - 因 `upload_epoch` 按分区在每次 `writeTempPart` 前捕获，超长流式 `INSERT`（分块提交）只要单块未超 1 天均不受影响；仅单块写入或单次合并超过 1–2 天才会被撤销；
     - 即使超窗口在途对象在写/读过程中被第 B 阶段删掉，这些对象始终私有、永不进入清单或工作集；操作最终必然以 `ABORTED` 或 `NoSuchKey` 失败退出，合并来源在发布前不进 `/outdated`（第四稿 R1），不丢数据也不标只读。
3. **两阶段灰度上线策略（§3.9）**：
   - 第 1 阶段把完整机制（存储代、新键、提交检查、扫描）上线但保持 `shared_merge_tree_orphan_gc_delete = false` 只做统计，用离线全量核对拿到真实环境“0 误报”证据后再进第 2 阶段开删除与 §3.4 G，风险控制非常稳健。
4. **其余修订项**：
   - 第 1 轮的 C-2（取消空计划 + 重写 `getStorageSnapshot()`）、C-4（多分区 `min(upload_epoch)`、重连/watch/30s 兜底、`PendingCommit` 归还、`I = 0` 检查）、C-5（2 MiB 截断、`/gc/scan` `czxid`、独立任务、剥离缓存层）、S-1（单调时钟防加代风暴）、S-2（A/B 线借用与新路径硬契约）、S-3/S-4/S-5 均处理到位。

---

## 五、剩余未决问题（§4 问题 1–12）倾向

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| 1 | 分布式计划 | **赞成不开** | 与第一轮一致，26.8 `ReplicatedReadImplementation` 假设全节点快照一致。 |
| 2 | 自定义键、采样键 | **赞成拒绝** | 但须按 R2-1 加上并行副本启用门槛。 |
| 3 | 键生成改官方盘层（~80 行）vs 专用 `metadata_type`（~180 行） | **赞成小改动 + 独立开关** | 改动集中清晰，且补修 `MetadataStorageWithPathWrapper` 更有益；按 R2-4 补齐注册/撤销规格。 |
| 4 | 要不要“上传占用登记”保护超窗口在途操作 | **赞成不要** | 每次写入多一次 Keeper 写开销大，失联还会卡死回收；1 天默认窗口（且按分区/块独立计时）+“超窗口即撤销”是最务实的工程选择。 |
| 5 | 未完成分片上传 | **赞成桶生命周期规则（≥ 3 天），WEKA 先实测** | 若 WEKA 不支持再做 `E+2` 栅栏保护下的 `ListMultipartUploads + AbortMultipartUpload`。 |
| 6 | 第一版已建表 | **赞成不扫描、不改键** | 第一版未上线，重建测试桶最干净。 |
| 7 | 删表按前缀全删 | **赞成第 2 阶段做** | 存储代已解决归属安全，补齐 R2-3 的三处校验与原子删除顺序即可。 |
| 8 | 回收间隔默认 1 天 | **赞成 86400 秒** | 与两阶段上线和“超窗口即撤销”匹配。 |
| 9 | 大表全量读清单 | **赞成当前接受** | 独立任务 + 分批限流可控，配合 S2-1 流式列举进一步降内存。 |
| 10 | 扫描记录放 Keeper | **赞成放 Keeper** | 2 MiB 上限 + 去公共前缀 + `czxid` 保护后风险已收敛。 |
| 11 | 断线确认/入本地失败写入返回前等加载 | **赞成等（上限查询超时，超时仍返回成功并记指标）** | 补齐同机读己写最后两条冷路径，成本极低；按 S2-2 确保等待条件覆盖“已被合并覆盖或已被删除”。 |
| 12 | 改官方 `PlannerJoinTree.cpp` 约 5 行拒绝自定义键 | **倾向不改（优先只改引擎 `read()`）** | 按 R2-1 核对，`PlannerJoinTree.cpp:2538` 本就先调 `read()` 再到 `:2566`，且 `Distributed` 路径不走 `:2566`；`read()` 内用 `canUseParallelReplicasCustomKey()` 已能完整覆盖，可少改 1 个官方文件。 |
