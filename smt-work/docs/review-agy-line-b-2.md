# 乙线设计第二轮外审意见（复审第二稿）

审阅对象：[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)（第二稿）
对照源码：
- 当前自研引擎：[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp)、[SharedPartEntry.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedPartEntry.cpp)、[SharedMergeTreeSync.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeSync.cpp)
- 官方 ClickHouse 26.8 LTS：[MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeData.cpp)、[StorageReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageReplicatedMergeTree.cpp)、[BackupEntriesCollector.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntriesCollector.cpp)、[BackupCoordinationReplicatedTables.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupCoordinationReplicatedTables.cpp)、[BackupEntryWrappedWith.h](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntryWrappedWith.h)、[DDLAdjustingForBackupVisitor.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/DDLAdjustingForBackupVisitor.cpp)

---

## 总体结论

1. **第一轮问题已全面收敛**：第一轮的 7 条必须改（A-M1…A-M7）中，6 条完整解决；A-M6 第 4 点“非原子库备份失 pin”与 A-S3“跨盘复制”不采纳理由**均成立**（经源码核实）。
2. **第二稿新增设计引入了 4 个必须改的硬缺口**，集中在：
   - **REPLACE 一次性切换（3.6 节）**：`loadMissingParts` 在准备失败时会抢跑加载新块击穿原子性；连续两次 REPLACE 在滞后副本上仍会暴露空分区；旧版 `SharedPartEntry::parse` 带 `assertEOF` 会直接卡死同步而非降级为普通删除；
   - **BACKUP（5.1 节 B2、B5）**：`/backups/<backup_uuid>` 若在 `backupData()` 采集完就删，并发 `BACKUP ON CLUSTER` 会出现双采集；且 B5 的会话检查无法只在 `backupData()` 里做，必须包进 `IBackupEntry` 读路径；
   - **RESTORE T9（5.2 节）**：26.8 基类 `attachRestoredParts` 签名没有恢复编号参数，且 0 块/中途失败时不调用，无法“按恢复编号取”；
   - **`DDLAdjustingForBackupVisitor`（5.2 节）**：只替回 `{uuid}`，对写死不含 `{uuid}` 自定义路径的表不生效，需更正文档预期并写清限制。
3. **变体批（第 4 节）已可直接动工**；分区命令批在补完 M2-1 后可动工；备份恢复批在补完 M2-2、M2-3、M2-4 后可动工。

---

## 一、第一轮意见处理核对

| 编号 | 结论 | 核实依据 |
|---|---|---|
| A-M1（MOVE 来源快照与来源编号 CAS） | **已修** | 2.4、2.5、3.5 补齐来源屏障、`set <src>/block_number` CAS、空 S 返回、同 Keeper 校验、按表身份锁序、不锁 `src.commit_mutex` 与请求预检 |
| A-M2（`/detached` 对账竞态与前缀） | **已修** | 3、3.1、3.7 加 `detached_mutex`（对账 `try_lock`）、按 `part_id` 登记、先登记后临时目录物化、`temporary_parts` 与前缀对账表 |
| A-M3（旧表无 `/detached`） | **已修** | 2.1 建表多操作建 + DETACH 前 `createIfNotExists` + 列表 `ZNONODE` 按空集 |
| A-M4（ATTACH 去重误退役 / 同校验和 / 分批） | **已修** | 2.2、3.3 区分 `per_part_requests`/`tx_requests`、0 块不发、同一次相同数据只附加一次、每批 100 块、`consumed_detached` 保护 |
| A-M5（`PARTITION ALL` / `CLONE AS` / 空源保护 / 来源同步） | **已修** | 2.4、3.4 补齐 `ATTACH FROM PARTITION ALL`、`allow_replace_partition_from_empty_source` 与来源同步 |
| A-M6（RESTORE sync / 守卫 / 拒 broken-as-detached / 非原子库备份） | **前三点已修；第四点不采纳理由成立** | 核实 [StorageSharedMergeTree.cpp:244-246](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L244-L246) 强制拒绝无 UUID 数据库，因此 [MergeTreeData.cpp:8882-8889](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeData.cpp#L8882-L8889) 恒走 `hold_storage_and_part_ptrs = true`，不会退化为硬链接；撤回该条 |
| A-M7（对象守卫 / 随机前缀 / 投影检查） | **已修** | 2.3 补齐对象守卫、带 `op_uuid` 临时前缀、复制前查投影，并额外堵住普通表从共享表硬链接的反向漏洞 |
| A-S3（REPLACE 跨盘 `must_on_same_disk=false`） | **不采纳理由成立** | Q7 第一版限定两表同一存储身份且单盘策略（`StorageSharedMergeTree.cpp:250-254`），同一存储身份即同盘，第一版回避未测的跨端点流式复制路径合理 |

---

## 二、必须改（针对第二稿新增设计）

### M2-1. REPLACE 一次性切换（第 3.6 节）存在 3 个漏洞：`loadMissingParts` 抢跑击穿原子性、连续 REPLACE 暴露空分区、旧版本遇新字段直接卡死同步

- **证据**：
  - 设计稿第 3.6 节（317–329 行）；
  - [SharedMergeTreeSync.cpp:234-247](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeSync.cpp#L234-L247)（`processDropMarkers` 之后直接执行 `loadMissingParts`）；
  - [SharedPartEntry.cpp:104, 146-149](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedPartEntry.cpp#L104-L149)（`parse` 严格校验 `FORMAT_VERSION == 1` 且末尾调用 `assertEOF(in)`）。
- **具体触发顺序**：
  1. **`loadMissingParts` 抢跑加载新块，直接暴露“旧 + 半份新”**：
     - 副本 B 同步到 REPLACE 标记 `[0, N]`（`replacement_max_block = N+k`）和全部新块 `N+1..N+k`。
     - `processDropMarkers` 准备新块时，块 `N+2` 发生 S3 读错 → 按 3.6 第 4 步放弃本轮切换（旧块 `[0, N]` 保留，标记不登记）。
     - `syncWithKeeper` 紧接着执行第 245 行 `loadMissingParts(zookeeper)`，看到 `N+1, N+3..N+k` 都在 `missing_parts` 里，**直接把它们加载并加入工作集**！
     - 此时旧块 `[0, N]` 与新块 `N+1, N+3..N+k` 同时在工作集内，查询立刻看到旧版 + 半份新版。
  2. **连续两次 REPLACE 在滞后副本上暴露空分区**：
     - 副本 B 离线时，分区 `p` 先经历 REPLACE #1（`M1 = [0, 10]`，`replacement_max_block = 15`，新块 `11..15`），再经历 REPLACE #2（`M2 = [0, 20]`，`replacement_max_block = 25`，退役 `11..15`、新块 `21..25`）。
     - 副本 B 恢复后按 3.6 第 6 步先处理 `M1`。按第 2 步“被后续删除标记盖住的不准备”，`M1` 准备了 **0 个新块**。
     - `M1` 执行第 3 步：**移除全部旧块 `[0, 10]`、加入 0 个新块**！随后再去为 `M2` 下载 `21..25`；整个下载/重试期间，查询一直看到**空分区**。
  3. **3.6 末尾“旧版本读不懂新字段会按普通删除处理”与源码不符**：
     - [SharedPartEntry.cpp:148](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedPartEntry.cpp#L148) 的 `assertEOF(in)` 会让旧版本解析新字段时**直接抛异常**（升 `FORMAT_VERSION` 则第 104 行抛 `UNKNOWN_FORMAT_VERSION`），导致旧副本 `listPartitions` 反复失败、**整表同步完全卡死**，而不是软降级为普通删除！
- **改法**：
  1. **阻塞普通加载抢跑**：在 `loadMissingParts`（及 `updateMissingParts`）中，只要分区 `p` 存在尚未处理的 REPLACE 标记（设其最大 `replacement_max_block` 为 `R`），普通路径跳过加载分区 `p` 中所有 `min_block <= R` 的块，全部交由 `processDropMarkers` 原子切入。
  2. **合并同分区连续被覆盖的 REPLACE 标记**：按 `max_block` 处理同一分区的未处理标记时，若 `M1` 的 `[N1+1, R1]` 已被后续标记 `M2`（`max_block >= R1`）完全覆盖，把整条覆盖链合并成一个原子切换单元：只准备链尾最终有效标记的新块（若链尾是普通 DROP 则为 0 块），全部就绪后在**同一个临界区**登记所有范围、移除旧块、加入最终新块，再逐个向 Keeper 登记链上全部标记。
  3. **修正升级兼容性**：只有 `replacement_max_block > 0` 时才写出该字段（普通 DROP/Insert/Merge 维持 v1 字节格式不变）；并将 Q11 的全副本版本检查作为**允许执行 REPLACE 的硬门控**（详见 Q11）。

---

### M2-2. BACKUP（第 5.1 节 B2、B5）与 ClickHouse 备份生命周期脱节：提前删 `/backups/<uuid>` 会双采集，B5 会话检查未覆盖写盘阶段

- **证据**：
  - 设计稿 2.1 节（69 行：“会话结束或采集完成”删 `/backups/<backup_uuid>`）、5.1 节 B2（389 行）、B5（392 行）；
  - [BackupEntriesCollector.cpp:168-186](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntriesCollector.cpp#L168-L186)（`EXTRACTING_DATA_FROM_TABLES` 阶段调用各表 `backupData`，随后全集群在 `RUNNING_POST_TASKS` 阶段做屏障再执行 `post_tasks`；真正读写数据在 `backupData` 返回之后的 `BackupsWorker::writeBackupEntries` 阶段）；
  - [StorageReplicatedMergeTree.cpp:11960-11997](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageReplicatedMergeTree.cpp#L11960-L11997)（`post_collecting_task` 模式）；
  - [BackupEntryWrappedWith.h](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntryWrappedWith.h)。
- **具体触发顺序**：
  1. **提前删 `/backups/<backup_uuid>` 导致 `BACKUP ON CLUSTER` 双采集**：
     - 副本 A 与副本 B 执行同一次 `BACKUP TABLE t ON CLUSTER c`（同 `backup_uuid`）。
     - 副本 A 先进入 `backupData()`，建临时节点 `/backups/<backup_uuid>`，采集完块并调用 `addReplicatedPartNames`；若此时认为“采集完成”而删除 `/backups/<backup_uuid>`，稍晚 50 ms 进入 `backupData()` 的副本 B 会**再次成功创建 `/backups/<backup_uuid>`**，在另一个时间点再采一套块集合交进协调器，直接破坏单采集者不变式！
  2. **B5 只在 `backupData()` 检查会话漏掉漫长的实际写盘阶段**：
     - `backupData()` 只登记惰性 `IBackupEntry`，很快返回；随后 `BackupsWorker` 从 S3 拷贝几十 GB 数据可能持续几十分钟。如果写盘途中 Keeper 会话过期、旧 pin 消失，仅在 `backupData()` 内检查会话根本察觉不到，备份可能读到残缺或不同步状态。
- **改法**：
  1. `/backups/<backup_uuid>` 临时节点的持有者（`EphemeralNodeHolder`）必须**移动到 `backup_entries_collector.addPostTask(...)` 的闭包里持有**，直到 `RUNNING_POST_TASKS`（此时集群屏障已保证所有副本均已退出 `backupData()`）执行完毕再释放删除！绝不能在 `backupData()` 返回前删。同时补上 `/backups` 持久父节点的 `createIfNotExists`（见 S2-4）。
  2. B5 用自定义 `IBackupEntry` 包装类（参考 `BackupEntryWrappedWith`）持有 `(storage, snapshot_session_id)`：在每次 `getReadBuffer()`、`getChecksum()`、`getPartialChecksum()`（以及若走 S3 原生拷贝时的 `getRemotePath()`）和 ReadBuffer 读完成时校验 `storage->pinned_session_id.load() == snapshot_session_id && !storage->is_readonly`，一旦会话变更立即抛异常中止整个备份。

---

### M2-3. `RESTORE` T9（第 5.2 节）无法按现有基类签名“按恢复编号取 `vr`”，且 0 块或中途失败会泄漏状态

- **证据**：
  - 设计稿 5.2 节 T3、T4、T9（402–403、408 行）：“判空版本 `vr` 等约束在 `restoreDataFromBackup` 里存进表对象，按恢复编号取”；
  - 官方 26.8 [MergeTreeData.cpp:9069-9084](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeData.cpp#L9069-L9084)：`RestoredPartsHolder::attachIfAllPartsRestored()` 调用的是 `storage->attachRestoredParts(std::move(parts), zookeeper_retries_info)` —— **既无 `query_context` 也无 `restore_id`**，且是在 `RestorerFromBackup` 异步数据恢复线程池的最后一个任务线程上触发的；
  - 若待恢复块数为 0（如 `PARTITION` 过滤无匹配）或拷贝某块中途异常，`attachRestoredParts` **永远不会被调用**（`MergeTreeData.cpp:9071`）。
- **问题**：
  - `attachRestoredParts` 根本拿不到“恢复编号”，无法从表对象里按编号索引对应的 `vr`；
  - 一旦 `restoreDataFromBackup` 写入表对象的 `vr` 因 0 块或拷贝异常未被 `attachRestoredParts` 消费，就会残留在表对象里污染下一次 `RESTORE`。
- **改法**：
  - 不依赖“表对象里按编号查”，改为下面两种清晰方案之一：
    1. **方案 A（推荐，彻底隔离单次恢复）**：在 `StorageSharedMergeTree::restoreDataFromBackup` 中不复用无上下文的 `MergeTreeData::restorePartsFromBackup`，而是仿照其约 40 行逻辑（`MergeTreeData.cpp:9096-9139`）在 `StorageSharedMergeTree` 内部写一个自带 `expected_block_number_version = vr` 的局部 `SharedRestoredPartsHolder`（直接调基类已有的 `restorePartFromBackup` 或等价步骤，或者只给基类 `restorePartsFromBackup` 加一个可选回调参数——仅改动官方 2 行），所有块完成后直接把 `vr` 传给内部 `attachRestoredPartsImpl(parts, vr)`，天然无状态泄漏、支持任意失败清理（甚至可顺便在局部 holder 析构时用 `SharedObjectRemover` 清理未提交的 `tmp_restore_*` 对象，连 T10 的拷贝中途失败孤儿问题都一并收口！）；
    2. **方案 B（最小改动，不改基类）**：由于一张表本来不允许并发 `RESTORE`，在表对象上设单槽 `active_restore`（`restore_mutex` 保护，若已有活跃恢复则直接报错拒绝）；`restoreDataFromBackup` 先用 `backup->listFiles` 确认匹配块数 `> 0` 才写入 `active_restore`，并在 `restorer` 全部数据恢复任务结束后（需核实 `RestorerFromBackup` 的清理钩子或用 RAII 挂在所有 `addDataRestoreTask` 共享的 `shared_ptr` 析构器上）保证无条件清空 `active_restore`。

---

### M2-4. `DDLAdjustingForBackupVisitor.cpp` 修改（第 5.2 节）只处理含 `{uuid}` / 默认路径的表，对写死自定义路径的表不生效

- **证据**：
  - 设计稿 5.2 节 411–413 行：“备份里写死了 Keeper 路径的 Shared 表，`RESTORE … AS` 新表会挂到原表的路径上，成为原表的一个服务。做法：改官方这个文件，`Shared*MergeTree` 和 `Replicated*MergeTree` 一样处理（约 5 行）”；
  - [DDLAdjustingForBackupVisitor.cpp:55-71](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/DDLAdjustingForBackupVisitor.cpp#L55-L71)：该函数在 **BACKUP 阶段**（[BackupEntriesCollector.cpp:846](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntriesCollector.cpp#L846)）只做两件事——把路径中出现的原表 UUID 字符串替回 `"{uuid}"`，以及在等于默认路径+副本名时删掉前两个参数。
- **问题**：
  - 如果原表建表时显式写了**不含 `{uuid}` 的固定 Keeper 路径**（例如 `SharedMergeTree('/clickhouse/tables/t1', 'r1')`），改完 `DDLAdjustingForBackupVisitor.cpp` 后备份里的路径**依然是 `'/clickhouse/tables/t1'`**，`RESTORE TABLE t1 AS t2` 时 `t2` 仍会挂到原表路径上（与原表冲突或成为原表副本）。
  - 改 `DDLAdjustingForBackupVisitor.cpp:82` 确实是必需的（否则连默认无参建表 `ENGINE = SharedMergeTree` 展开后的 `/clickhouse/tables/<uuid>/{shard}` 都不会替回 `{uuid}`，导致 `RESTORE ... AS` 全部挂错路径！），但不能误以为它能解决“写死不含 `{uuid}` 的自定义路径”。
- **改法**：
  1. 保留对 `DDLAdjustingForBackupVisitor.cpp:82` 的修改（同时顺便确认对带内部表的 `MaterializedView` 行为与 RMT 一致）；
  2. 在 5.2 节和第 6 节第 15 条验收中**修正说明并写明边界（与官方 RMT 一致）**：`RESTORE ... AS` 自动恢复成独立新表要求原表使用默认 Keeper 路径或路径含 `{uuid}` 宏；对显式写死不含 `{uuid}` 固定路径的表，不支持直接 `RESTORE ... AS` 自动换路径，需先用新路径建表再 `RESTORE ... SETTINGS create_table = 'if_not_exists'`。

---

## 三、建议

### S2-1. `takeSourceSnapshot`（2.4 节）重试之间加短退避
- 2.4 第 4 步（128 行）在源表刚发布合并或刚写入、本地同步尚未追平的几毫秒窗口里，若紧循环重试 10 次可能会在 1 ms 内把 10 次机会全部耗尽报错。建议每次重试加短退避（例如 50 ms 起步或等待 `state_changed` 条件变量通知后再重查）。

### S2-2. `DROP DETACHED` 明确删除顺序：先删本地目录元数据，最后删本地分离登记
- 3.2 节写“成功后删本地元数据和登记”。必须固定顺序：**Keeper 事务成功 → 删本地 `detached/` 元数据 → 删本地分离登记**。
- 原因：若先删登记再删目录且中途崩溃，按 3.7 表最后一行（Keeper 无、无登记、有目录），对账会认为它“不是本表管理的目录”而永久遗留在磁盘上；反过来先删目录再删登记，中途崩溃时 3.7 表第 7 行会把残留登记干净清掉。

### S2-3. REPLACE 一次性切换（3.6 节）临界区内严禁磁盘 `rename`，且处理跨 `N+k` 的覆盖块
- 核实 [SharedMergeTreeSync.cpp:851-860](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeSync.cpp#L851-L860)：`loadPartFromManifest` 已物化在最终路径 `part_name`，临界区内只做 `addTempPart`（纯内存，无磁盘 `rename`）。
- 建议 3.6 明确：准备阶段全部在锁外完成物化与加载，临界区内只做纯内存切换，并正常处理新准备块覆盖已有 `> N` 活跃块的情况（例如后续合并跨越了 `N+k`）；发起服务也走同一路径（`loadPartFromManifest` 跳过重复建 pin 即可，复用 `commitNewParts` 事务里已建好的 pin）。

### S2-4. 2.1 节补全 `/backups` 持久父节点的创建与旧表兼容
- 与 `/detached` 一样，新表在建表多操作里建 `/backups`，旧表在 `BACKUP` 前 `createIfNotExists("/backups")`，删表时 `removeTableNodes` 自动递归清理。

---

## 四、无问题（第二稿新增部分核查通过项）

1. **来源快照屏障与 MOVE 同事务 CAS 论证（2.4、3.5 节）**：`sync(<src>/parts)` + 读 `<src>/block_number` `(V, v)` + 按版本退役全部快照条目 + `set <src>/block_number = V+1 (v)` 的双向相等论证严密；且不锁 `src.commit_mutex`（依赖 `SharedMergeTreeCommit.cpp:565-571` 的 `ZBADVERSION` 重试）彻底避免双向并发 `MOVE` 死锁。
2. **DETACH 崩溃恢复闭环（3.1、3.7 节）**：`detached_mutex` + 按 `part_id` 登记状态机（`materializing` → `ready`）+ `tmp-materialize_<id>` 注册 `temporary_parts` + 对账全前缀表，覆盖了各步崩溃与并发场景。
3. **反向防硬链接（2.3 节 118–119 行）**：在 `MergeTreeData::cloneAndLoadDataPart` 对 `isSharedStorage()` 来源强制 `copy_instead_of_hardlink = true`，堵住了普通表从共享表 `ATTACH FROM`/`REPLACE` 硬链接共享对象导致被回收打坏的隐患，改动极小（3 行）。
4. **`ATTACH FROM` 改用来源表代 + 来源 `part_id` 做去重编号（3.4 节 R3）**：比 RMT 按内容校验和去重更准确，既能防重试重复附加，又不会误吞源表里合法的同内容数据块。
5. **`RESTORE` 判空 + 首批带 `expected_block_number_version = vr`（5.2 节 T3–T4）**：堵住了判空与首批写入之间被并发 `INSERT` 插队却不被发现的窗口（前提是按 M2-3 解决 `vr` 传递机制）。
6. **`extractZooKeeperPathFromReplicatedTableDef`（`registerStorageMergeTree.cpp:360-385`）**：经核实已通过 `isReplicated(engine_name)` 原生支持 `Shared*MergeTree`，`BackupEntriesCollector` 提取路径无需再改。

---

## 五、新增未决问题（Q10、Q11）倾向与理由

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| **Q10** | `MOVE` 期间来源表任何分区有写入都会让 `MOVE` 冲突 | **同意推荐：第一版接受，明确报错提示** | 用 `<src>/block_number` 版本 CAS 证明快照与来源分区双向相等最简洁且 100% 严密。备选的父节点 `pzxid` 检查在 Keeper 标准 `CHECK_STAT` 中既无直接对应，又无法感知已有条目的原地 `set`（如合并发布），极易引入隐蔽漏检；`MOVE` 属低频运维操作，第一版优先守住正确性。 |
| **Q11** | `REPLACE` 一次性切换改条目格式，滚动升级期间如何防护 | **强烈同意推荐：必须加版本门控，且这是硬前提（非软降级）** | 如 M2-1 核实，现有 `SharedPartEntry::parse` 带 `assertEOF(in)`，旧版本遇到新字段会**直接抛异常卡死整表同步**，而非降级为普通删除。做法很轻：新版本在 `/replicas/<r>/format_version` 登记版本号，只有全部已登记副本均支持新格式时才允许 `REPLACE`（普通 DROP/Insert/Merge 保持 v1 格式不写该字段，升级过程完全兼容）。 |
