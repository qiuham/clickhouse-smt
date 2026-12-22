# 第 13 步（最后一步）报告

## 一、实施计划（第 1、2 轮改）

**结论（第 2、3 轮改）**：本步六块：A 跨格式复制对象孤儿回收（第 2 轮按 agy M2 简化为纯盘层记录，第 3 轮按 openai 补 aborted 终局 CAS）；B 共享 shadow 冻结保护（官方 2 文件 freeze 覆盖，用户已批）；C `convertTableEngineForCloud`/`allowPreserveEngine` 完整实现；D 8 变体（已齐，只补测试）；E 并行副本收尾 + `make_distributed_plan` 副本缺块即时加载（第 2 轮按 agy M1 改挂官方副本路径，不再动 `ReadFromMergeTreeAtWorker`）；F 备份恢复挂接（第 2 轮按 agy M3 改 ATTACH 发布模式）。线 C 的 `/gc/epoch` 孤儿扫描是旧架构，不照搬，只取程序入口名；线 B 只取变体与恢复挂接。

**现状（第 1、2 轮核过）**
- 孤儿：`copyObjects`/`dropCopiedObjects`（MetadataStorageFromKeeper.cpp:1274-1312）只记内存；tryCommit 走 `commitImpl(options, proof_id="")`（:2380），未知结果 `keep_copied_objects=true`（:2350）→ 复制对象泄漏；`_transactions` 证明、`_blob_manager/dead`、BlobKillerThread、`cleanupOldTransactions` 已齐（:516-625）；程序入口空壳（programs/shared-merge-tree-garbage-cleaner/SharedMergeTreeGarbageCleaner.cpp）。盘层拿不到表根 metadata czxid，copyObjects 目标只是 `tmp_mut_*`/`tmp_merge_*`/`shadow/`。
- 冻结：官方 `Backup()` CleanupOnFail 调 `removeRecursive`（Storages/MergeTree/Backup.cpp:182、189）；Keeper 盘 `supportZeroCopyReplication()=false`（DiskObjectStorage.h:56-60）；`DataPartStorageOnDiskFull` final、无 freeze 覆盖（.h:9-52）；官方已有 `ClonePartParams.external_transaction`（IDataPartStorage.h:280）。
- 云引擎：`convertTableEngineForCloud`/`allowPreserveEngine` 只有声明（InterpreterCreateQuery.h:152、221）；`cloud_mode_engine` 0-4（Settings.cpp:6547）、`cloud_mode` 总开关（Settings.cpp:6545）都在；设计 2.4 三处挂接**未做**（`:904`、`:2739`、`:3710` 都只认 `Replicated`）。
- 变体：8 个已注册（registerStorageMergeTree.cpp:4764-4776），齐。
- 并行副本：read() 已有 initiator 旧分析器、custom key、follower（StorageSharedMergeTree.cpp:1275-1304），getStorageSnapshot 有 parts_loaded_once 检查（:1223）；**select_sequential_consistency 分支没早返回**（:1249 后继续走并行）；官方副本路径缺块处：ReadFromMergeTree.cpp:4998（非 FINAL）、:2421（FINAL）直接抛 `NO_SUCH_DATA_PART`；`:6577-6579` 在 CLOUD 下误放行 deferred FINAL 导致回退副本时 :6626 报错；`ReadFromMergeTreeAtWorker::{canCreateFrom,createFrom,getShardsForDistributedRead}` 是桩（canCreateFrom=false）。
- 备份恢复：`restore_replicated_merge_tree_to_shared_merge_tree` 片段已有（RestorerFromBackup.cpp:881-890）；SMT 无 backupData 覆盖、`attachRestoredParts` 是 NOT_IMPLEMENTED 桩（StorageSharedMergeTree.cpp:2398）；`SharedMergeTreeSink::commitPart` 走 `tryCommitTransaction`（.cpp:695-755），但 `restorePartFromBackup` 落出的 `tmp_restore_*` 是**已提交目录**（无活动事务，DataPartStorageOnDiskFull.cpp:266 会抛 LOGICAL_ERROR）；`SharedMergeTreeMutationEntry::parse`/`is_killed` 已有（.h:26、39）；answerOutdatedPart 已用 isSharedPtrUnique（:1181）。

**要改的文件**
| 文件 | 改什么 |
|---|---|
| Keeper/MetadataStorageFromKeeper.{h,cpp} | A：`pending_copies` 纯盘层记录 + 提交/回收原子互斥 + 判定/入队库 + dropCopiedObjects 顺序 |
| programs/shared-merge-tree-garbage-cleaner/SharedMergeTreeGarbageCleaner.cpp | A：写实，扫 pending_copies、判终局、入 dead、删记录，不直接删 S3 |
| Storages/MergeTree/DataPartStorageOnDiskFull.{h,cpp}（官方，已批） | B：`#if CLICKHOUSE_CLOUD` 加 freeze 覆盖 |
| Interpreters/InterpreterCreateQuery.cpp（官方 CLOUD 块） | C：convertTableEngineForCloud、allowPreserveEngine + 调用点 + 三处挂接 |
| Storages/MergeTree/MergeTreeData.{h,cpp}、Processors/QueryPlan/ReadFromMergeTree.cpp（官方 CLOUD 小挂接） | E：副本缺块即时加载虚钩子 + 2 处调用 + `:6577` 修复 |
| StorageSharedMergeTree.{h,cpp} | E 收尾 + F：backupData、attachRestoredParts、restoreDataFromBackup、applyMetadataChangesToCreateQueryForBackup |

**A. 跨格式复制对象孤儿回收（第 2 轮改，agy M2 / openai A）**
1. 记录（第 2 轮改）：`<盘>/_blob_manager/pending_copies/<ServerUUID>/<盘名编码>/<id>`，**纯盘层**：格式版本 + 盘名 + 记录 ID + (键, 大小) 列表。不写表根 metadata czxid、不查目标分片发布、不依赖 `_transactions`。【推断：目录名/格式】
2. 先登记后拷：`copyObjects` 先生成新键、把 (键,大小) 写进记录，**再**调 S3 `copyObject`；拷贝中途被杀键已在记录里。一笔事务一条记录，多次 copyObjects 更新同一条；`replayOperations()` 丢旧复制对象时同时删旧记录、换新 ID。登记失败不得继续 copyObject；记录更新/重放替换/提交移除都带版本+czxid，不按路径。
3. 原子互斥（第 2、3 轮改）：`commit()`/`tryCommit()` 只要事务含 copy_record，提交 multi 都带 `CheckStat(record, version, czxid) + Remove(record)`（记录仍是 `prepared` 才过）；回收 multi 带 `CheckStat(record, version, czxid) + Remove(record) + Create(dead/<n>)`；abort 是 `CheckStat(record, version, czxid) + Set(record, aborted)`。三者对同一记录实例互斥：提交先赢 → abort/回收 `ZNONODE` 不入队不删对象；**abort 先赢 → 提交 `CheckStat` 失败（记录已 aborted），不得发布分片，按重放/新事务重算**；回收先赢 → 提交 `ZNONODE` 不发布。提交 multi 结果未知不能当未提交。取消文件树全扫。
4. `dropCopiedObjects()` 取消路径（第 3 轮改）：**先**用记录实例 CAS 把 pending 记录从 `prepared` 转成不可提交的终局状态 `aborted`（`CheckStat + Set(aborted)`）；**CAS 成功后才** `removeObjectsIfExist` 删 S3；删除失败保留 `aborted` 记录（终局状态）交给回收器入 dead，不删记录丢追踪。绝不先删 S3 再删记录：否则已发出的提交 multi 随后成功发布分片，会把活对象删掉（确定性数据损坏）。也不先删记录再删 S3（中途崩溃丢追踪）。
5. 活跃保护（第 3 轮改）：同进程 `in_flight_copy_records` 集合 + 安全年龄下限（≥ max(old_transactions_delay_sec, 2×会话超时)，程序加 `--min-age-sec`）**只作调度条件，不是删除判定**；判定只靠第 3、4 条的记录实例 CAS 终局状态。已发出过 commit/tryCommit 的事务绝不直接走普通删对象路径。
6. 执行者：服务器后台（`cleanupOldTransactions` 同层）清本盘可确认终局记录；官方程序清退役/跨重启/长期遗留；共用判定/入队库，都走 dead 队列，程序不直接删 S3。
7. **范围（第 2 轮改，openai A 登记为缺口）**：只闭环跨格式 `copyObjects` 孤儿。普通 INSERT/MERGE/PATCH/FREEZE/RESTORE 上传后、提交前被杀留下的未登记孤儿**不覆盖**（设计 4.4 只说"交程序"，官方无程序扫无记录对象的依据），正式登记为已知缺口，不做扫桶；最终结论不写"对象生命周期全部闭合"。

**B. 共享 shadow 冻结保护（第 1 轮改，agy M7 + openai B 边界，用户已批）**
- `DataPartStorageOnDiskFull.{h,cpp}` 的 `#if CLICKHOUSE_CLOUD` 加 `freeze` 覆盖：仅底层元数据是 `MetadataStorageFromKeeper` 且 `!params.external_transaction` 时生效，其余照旧基类（freezeRemote 不动）。
- 做法：建盘事务塞进 `ClonePartParams.external_transaction`，调 `DataPartStorageOnDiskBase::freeze` 传**空** save_metadata_callback（走 Backup.cpp:163 的 `if(disk_transaction)` 分支，无 CleanupOnFail）；`tx->commit()` 成功后，原 callback 非空再调它；失败只回滚本事务对象，不 removeRecursive/removeSharedRecursive 清理共享 shadow。

**C. convertTableEngineForCloud / allowPreserveEngine（第 1 轮改）**（内容不变，见第 1 轮）：
1. 门控 `cloud_mode` + `create.attach`/`create.is_temporary`/`mode > CREATE` 不改写。
2. 0-4 语义 + 前缀防重（Replicated→Shared 替换、物化视图内表覆盖）。
3. mode 4 Distributed→Alias 先清 `properties.columns`（及索引/约束/投影/多余 settings），提取 (db, table) 含 currentDatabase()。
4. `allowPreserveEngine`：只认显式 `SETTINGS disk/storage_policy`（含内联 disk(...)），经 `context_` 查 `isRemote()`/`hasAnyRemoteDisk()` 判真远端盘，不泛化、不以解析结果反推。
5. 变体映射全族逐一核对（8 变体已注册）。
6. 调用点 `getTablePropertiesAndNormalizeCreateQuery`（:1252 附近），一次查询只转换一次；补 `:904`/`:2739`/`:3710` 三处 Shared 认领。【推断】

**D. 变体**：已齐无代码改；测试按 openai 扩：元数据参数比较、合并、OPTIMIZE FINAL、重启/接管、两副本同一虚拟分片、cloud_mode 族转换。

**E. 并行副本收尾 + make_distributed_plan（第 2 轮改，agy M1 / M4）**
1. M4：`select_sequential_consistency=1` 分支同步完 max_block_numbers 后**直接本地读并 return**，`enable_parallel_reading=false`（照 RMT:6269-6273、6340）。
2. custom key 多分片 LOG_WARNING（照 RMT:6308-6313）；read() 首行 `setCurrentComponent` guard。
3. 计划序列化/计划式核对：`serialize_query_plan=1`、`parallel_replicas_plan_based=1` 走 getStorageSnapshot（已覆盖），不拒绝、逐入口核对。
4. make_distributed_plan 缺块即时加载（第 2 轮改：**不碰 `ReadFromMergeTreeAtWorker`**，保持 canCreateFrom=false）：
   - 官方 26.8 对完整 SMT 副本的 `make_distributed_plan=1` 路径已完整可用（makeDistributed.cpp:1520-1537 → ReadFromMergeTree 序列化/反序列化），只缺"落后副本找不到协调者分片"时直接抛 NO_SUCH_DATA_PART（:4999、:2422）。
   - 在 `MergeTreeData` 加最小 `#if CLICKHOUSE_CLOUD` 虚钩子（如 `tryLoadMissingPartForDistributedRead(part_name)`），在 ReadFromMergeTree.cpp:4998（非 FINAL）、:2421（FINAL）缺块处调用；`StorageSharedMergeTree` 覆盖：读 `parts/<p>/<name>` 记录 + `SharedMergeTreePartsUpdater::loadPart` + FetchGuard 即时加载（并发共用一次加载）；找不到/已过期仍抛 NO_SUCH_DATA_PART，绝不出错结果。
   - 顺手修 `ReadFromMergeTree.cpp:6577-6579`：CLOUD 下误放行 deferred FINAL 的条件补 `&& ReadFromMergeTreeAtWorker::canCreateFrom(*this)`，防回退副本时撞 :6626。
   - `canCreateFrom` 不自行拒绝官方已支持的 JOIN/IN/采样键/计划式；只因确实无法在副本重现的读特性回退完整副本并逐项入测试。
   - 官方文件改动（第 2 轮改）：`MergeTreeData.{h,cpp}`（虚钩子声明+默认实现，约 5 行）+ `ReadFromMergeTree.cpp`（2 处调用 + :6577 修复，约 6 行）；**不再改 `ReadFromMergeTreeAtWorker.{h,cpp}`**。

**F. 备份恢复挂接（第 2 轮改，agy M5/M6/M3 / openai F）**
1. `backupData` 覆盖（照 RMT:11901-11997）：`getVisibleDataPartsVector`（强引用）→ `!parts_loaded_once` 检查 → `backupParts` → `addReplicatedDataPath`+`addReplicatedPartNames` → `addPostTask` 按 `getReplicatedPartNames` 写条目；未完成变更用 `SharedMergeTreeMutationEntry::parse` 过滤 `is_killed` 再 `.backup()`。
2. `attachRestoredParts`（第 2、3 轮改，agy M3 / openai F）：**不走 `SharedMergeTreeSink::commitPart`**（restorePartFromBackup 落出的 `tmp_restore_*` 是已提交目录，无活动事务，tryCommitTransaction 会抛 LOGICAL_ERROR）。**把 `SharedMergeTreePartitionCommands` 里 ATTACH 的 moveDirectory + 发布 multi + 记忆 ID 逻辑抽成公共函数，ATTACH 与 attachRestoredParts 共用，不复制恢复专用 multi**：每分片分配新块号 → `freeDirectoryName` 解目录碰撞 → 新建盘事务 `createTransaction()` → 单笔 multi `moveDirectory(tmp_restore, 最终名)` + `Create(parts/<p>/<新名>)` + 通知 `Set` + 删块锁 + 记忆 ID 写桶（结果未知按记忆 ID 栅栏核实，确认提交则补加载放行）；兼容逐文件与 blobs.list 两种格式、`allow_non_empty_tables=1`。TemporaryFileOnDisk 在结果未知抛错时不得误删已发布目录。
3. `restoreDataFromBackup` 覆盖（照 RMT:12000-12023）：`restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable`（IRestoreCoordination）+ 非空检查用 Keeper 共享视图（先同步虚拟分片，不只查本机 active size）→ 基类 restorePartsFromBackup。
4. `applyMetadataChangesToCreateQueryForBackup` 覆盖（照 RMT:11860-11895）：同时读 `<表>/columns` 与 `<表>/metadata`，失败照 RMT 记日志继续。
5. `restore_broken_parts_as_detached=1`：照基类（MergeTreeData.cpp:9153-9309）坏分片落共享盘 `detached/`，对象保留不删，后续 ATTACH/DROP DETACHED 走第 7 步共享 detached 处理；恢复对象所有权与结果未知走本步 A 守卫。
6. RESTORE 新建表 vs 既有表、恢复上下文、两副本同时恢复、并发边界入测试。

**【推断】清单（第 2 轮改）**：A（pending_copies 目录名/格式/执行者，官方只有程序入口名）；B（freeze 覆盖无官方痕迹，用户已批 + external_transaction 官方挂接）；C（转换函数调用点、allowPreserveEngine 判据，官方整函数被剥）；E（副本缺块加载虚钩子名/入口，官方闭源看不到）。D 无推断。

**要用户定的问题**：第 1 轮已定 B（官方 2 文件 freeze 覆盖）、C（allowPreserveEngine 判据）、E（make_distributed_plan 照官方缺块即时加载）；本轮无新增待定项。

**风险**：pending_copies 与 `_transactions` 目录隔离，cleanupOldTransactions 不碰 pending_copies；提交/回收并发抢同一记录靠 CheckStat 原子互斥，测两执行者并发；freeze 覆盖只对 Keeper 盘生效；attachRestoredParts 走 ATTACH 模式要重核块号/目录碰撞/记忆 ID 与 TemporaryFileOnDisk 生命周期；E 缺块加载失败必须报可重试错误不能静默出错结果。

**测试计划**（test/step13-*/，接 run_all.sh）
- step13-gc（openai A 6 项 + agy S2）：盘事务成功表层 Remove 回包丢→不进 dead；都成功但记录清理失败→不误删；盘事务明确未提交→进 dead 由 BlobKiller 删；两执行者并发抢同一记录→至多一个 CAS；重启/退役后仍发现；已发布后合并/drop 只在 refcount 归零后回收；提交与清理并发原子互斥；两种 blobs 模式。
- step13-backup-freeze：两台同时 FREEZE WITH NAME，一台失败清理、另一台成功/在写，shadow 只有一份、UNFREEZE 后计数回原值；Keeper 盘与普通盘对照。
- step13-backup-restore：2 副本 BACKUP→RESTORE AS 新表数据相等；restore_broken_parts_as_detached 进共享 detached/；Replicated 备份 RESTORE 成 Shared（用默认路径或先删原表）；allow_non_empty_tables=1；两副本同时恢复；新表 vs 既有表。
- step13-parallel-replicas：线 C P1-P10 改编 + select_sequential_consistency 早返回 + make_distributed_plan 缺块即时加载 + 新旧分析器两组。
- step13-cloud-engine：cloud_mode_engine 0-4 各建表验改写/保留/Alias（Alias 清列、Distributed 参数提取、显式远端盘保留）；cloud_mode 关、ATTACH、临时表不改写。
- step13-variants：8 变体元数据参数比较/合并/OPTIMIZE FINAL/重启接管/两副本一致/cloud_mode 族转换。

## 二、第 1 轮计划审查处理

审查：`review-agy-step13-plan-1.md`（M1-M7）、`review-openai-step13-plan-1.md`（A-F），都是"必须改"。

| 条目 | 处理 |
|---|---|
| agy M1 / openai A（A 用 `_transactions` 反向语义、文件树非原子、记录时机滞后） | 改。独立目录 pending_copies、先登记后拷、CheckStat+Remove 原子互斥、终局确认才入 dead、取消文件树全扫、诚实范围 |
| agy M2 / openai C（cloud_mode 门控、Alias 清列、三处挂接、变体映射、一次只转一次） | 改。C 节 |
| agy M3 / openai C（allowPreserveEngine 判据） | 改。只认显式 disk/storage_policy 经 context 查真远端盘；用户已定 |
| agy M4 / openai E（select_sequential_consistency 未早返回） | 改。E.1 |
| agy M5（SharedMergeTreeSink 无 writeExistingPart） | 第 1 轮改复用 commitPart；第 2 轮 agy M3 再改为 ATTACH 模式 |
| agy M6（backupData 漏 postTask/变更/加载检查、协调接口笔误、漏读 columns） | 改。F.1/F.3/F.4 |
| agy M7（freeze 覆盖限定与回调顺序） | 改。B 节；用户已批 |
| openai B（freeze 覆盖结构不成立） | 用户裁定采纳 agy 路线 1；openai 第 2 轮已核正该挂接成立 |
| openai D（变体测试扩） | 改。D 测试 |
| openai F（mutation、对象所有权、恢复上下文、失败/未知、并发边界） | 改。F.5/F.6 |
| agy S1（RESTORE 显式 ZK 路径冲突） | 做。测试用默认路径或先删原表 |
| agy S2（gc 并发互斥测试） | 做。step13-gc |
| agy S3（新旧分析器都覆盖） | 做。step13-parallel-replicas 分两组 |
| openai E（make_distributed_plan 不能默认为不做） | 用户已定照官方；第 2 轮 agy M1 改挂官方副本路径 |

## 三、还是没有照官方做的地方（偏离总账，第 2 轮改）

除 make_distributed_plan（用户已定补上）外，本计划与官方不一致/无官方痕迹的点逐条列出（按两家第 2 轮逐条裁定更新，新增 4 条）：

1. **A 孤儿回收协议无官方痕迹**【推断】：官方只有程序入口名（programs/main.cpp:105、189）；pending_copies 目录名、记录格式、判定/入队、执行者分工都是我们定。第 2 轮按 agy M2 简化为纯盘层记录（不再写表根 metadata czxid/目标分片发布）。
2. **A 覆盖范围缺口（正式登记，openai A/agy 2.1#2）**：只闭环跨格式 copyObjects 孤儿；普通 INSERT/MERGE/PATCH/FREEZE/RESTORE 上传后提交前被杀留下的未登记孤儿**不覆盖**。官方设计 4.4 只说"交程序"，无官方依据证明程序扫无记录对象，我们不自造扫桶；最终结论不写"对象生命周期全部闭合"。
3. **B freeze 覆盖**：`DataPartStorageOnDiskFull::freeze` 覆盖无官方痕迹（final 类原无此方法），但挂官方已有 `ClonePartParams.external_transaction`；用户已批，官方文件改动约 15 行（CLOUD 块）。
4. **C convertTableEngineForCloud/allowPreserveEngine**：官方整函数被剥，调用点（getTablePropertiesAndNormalizeCreateQuery）与 allowPreserveEngine 判据是【推断】；0-4 语义本身照官方 Settings.cpp 说明。设置语义是官方，函数判据/调用点是【推断】。
5. **C 三处挂接**（:904/:2739/:3710）：我们补的 SMT 认领，官方无痕迹，但属设计 2.4 既定补回项；每处只扩 Replicated/Shared 等价识别，不改普通 Replicated 行为。
6. **E make_distributed_plan 缺块加载**【推断，第 2 轮改】：不再挂 `ReadFromMergeTreeAtWorker`（那是无状态计算节点专用，不是副本）；改为官方副本路径上的 MergeTreeData 虚钩子 + ReadFromMergeTree.cpp 两处缺块调用 + :6577 修复；缺块加载入口细节自定。
7. **F 备份/恢复**：backupData/restoreDataFromBackup 照 RMT 公开实现接续，attachRestoredParts 走现有 ATTACH 模式（第 2 轮改），不新造恢复专用协议；SharedMergeTreeMutationEntry 过滤 is_killed 与共享视图非空检查是 SMT 特有推断。官方 RMT 也不恢复 mutations/（MergeTreeData.cpp:9116），不恢复变更不算偏离。
8. **官方文件改动清单（第 2 轮改）**：`DataPartStorageOnDiskFull.{h,cpp}`（B，约 15 行）、`InterpreterCreateQuery.cpp`（C，CLOUD 块）、`MergeTreeData.{h,cpp}`（E 虚钩子，约 5 行）+ `ReadFromMergeTree.cpp`（E 2 处调用 + :6577 修复，约 6 行）。**不再改 `ReadFromMergeTreeAtWorker.{h,cpp}`**。其余全在我们自己的文件。

**新增 4 条偏离（agy 2.2，已核实现状）**：
9. **无状态计算节点读表未实现（偏离，不算已完成官方能力）**：`ReadFromMergeTreeAtWorker::{canCreateFrom,createFrom,getShardsForDistributedRead}` 仍是 canCreateFrom=false 桩（无 DatabaseCatalog、由协调者序列化分片直接读 S3 的无状态工人，对应设计 5.15"无状态工人线"），单列为后续线偏离；E.4 的副本缺块即时加载不等于无状态 worker 已照官方。
10. **轻量快照备份未实现（偏离，不算已完成官方能力）**：`BackupLightweightSnapshot.cpp` 仍是 NOT_IMPLEMENTED 桩（只做普通拷贝式 BACKUP/RESTORE，未做共享盘零拷贝轻量快照与按快照挂载恢复，对应设计 5.14"快照线"）。普通备份恢复与轻量快照是两回事，桩不算完成官方备份能力。
11. **Packed 分片不支持（偏离，不算官方全量对齐）**：SMT 对 Packed 分片拒绝（SharedMergeTreePartitionCommands.cpp:552-553 抛 NOT_IMPLEMENTED），本步 B 的 freeze 保护也只覆盖 Full；默认 `min_*_for_full_part_storage=0` 不用 Packed 不能消除能力偏离，用户/部署启用该设置后行为非官方一致，须由用户明确接受，最终验收不得称"官方全量对齐"。
12. **官方 stateless 全量测试与前序遗留偏离汇总（必须执行，不能只登记）**：设计 11/12.2 要求第 13 步跑官方 stateless 全量，本步测试节只列了自写 step13-*，不能替代这道回归门。**列入第 13 步执行/验收**，最终报告须实际给出：SharedEngineReplacer 配置、`no-shared-merge-tree` 失败分类清单、官方故障点/标签跳过 vs 真实实现失败的区分、第 10/11/12 步遗留偏离逐项结果（第 10 步 `mutations_sync=2/3` 跨副本失败不传播【推断】、第 11 步方式 B 变更"另一侧无任务时弹性借用"未做、第 12 步 FREEZE 非同名异常清理边界）。

## 四、第 2 轮计划审查处理

审查：`review-openai-step13-plan-2.md`（放行，附 A 范围条件）、`review-agy-step13-plan-2.md`（必须改 M1-M3 + 补偏离总账）。

| 条目 | 处理 |
|---|---|
| agy M1（E.4 错挂 ReadFromMergeTreeAtWorker） | 改。E.4 改挂官方副本路径：MergeTreeData 虚钩子 + ReadFromMergeTree.cpp:4998/:2421 缺块调用 + :6577 修复；保持 ReadFromMergeTreeAtWorker canCreateFrom=false；官方文件清单同步更新 |
| agy M2（A 盘层跨表耦合 + dropCopiedObjects 顺序） | 改。pending_copies 简化为纯盘层记录（去掉表根 czxid/目标分片发布/_transactions）；commit 与 tryCommit 都无条件 CheckStat+Remove；dropCopiedObjects 先删 S3 成功再删记录；in_flight 集合 + 年龄下限 |
| agy M3（F.2 不能走 commitPart） | 改。attachRestoredParts 走 SharedMergeTreePartitionCommands 的 ATTACH 模式（moveDirectory + 发布 multi + 记忆 ID），不用 tryCommitTransaction |
| openai A（A 范围必须写清，否则 M2 不闭合） | 改。A.7 正式登记普通 INSERT/MERGE 等未登记孤儿为已知缺口，不自造扫桶，最终不写"全闭合" |
| openai B 边界 6 条（freeze 限定/回调顺序/freezeRemote 不动） | 全部保留在 B 节 |
| openai E 边界（缺块加载失败只能 NO_SUCH_DATA_PART、并发共用一次加载、canCreateFrom 不自行拒绝） | 全部保留在 E.4 |
| openai F（attachRestoredParts 接统一发布器不新造协议） | 与 agy M3 一致：接现有 ATTACH 模式 |
| agy 2.1 第 8 条（官方文件清单随 M1 更新） | 改。第三节第 8 条 |
| agy 2.2 遗漏 4 处偏离 | 补。第三节新增 9-12 条（无状态工人、轻量快照、Packed、stateless 全量+前序遗留汇总），第 12 条列入第 13 步执行/验收 |
| agy 2.1 第 7 条（RMT 也不恢复 mutations/） | 写入第三节第 7 条 |

## 五、第 3 轮计划审查处理

审查：`review-openai-step13-plan-3.md`（仅剩一处必须改：A 的 dropCopiedObjects 提交竞态）；agy 第 3 轮已放行。

| 条目 | 处理 |
|---|---|
| openai A.2（dropCopiedObjects 先删 S3 再删记录有提交竞态，会删活对象） | 改。A.4：先 CAS 把记录从 prepared 转 aborted 终局，成功后才删 S3；删除失败保留 aborted 记录交 dead 队列 |
| openai A.1 三条硬约束（记录先于 copy 持久化、版本/czxid 绑定、已发出事务不走普通删路径） | 写入 A.2/A.3/A.5 |
| openai A.3（年龄下限不能替代 CAS 证明） | 改。A.5 写明年龄下限只作调度条件，判定只靠记录实例 CAS 终局状态 |
| openai F（ATTACH 模式必须复用统一发布器，不能复制恢复专用 multi） | 改。F.2 把 SharedMergeTreePartitionCommands 的 ATTACH 逻辑抽公共函数，ATTACH 与 attachRestoredParts 共用 |
| openai 三（偏离总账 9-12 条不算已完成官方能力） | 改。第三节 9-12 条标注"偏离，不算已完成官方能力/官方全量对齐"，第 12 条写清 stateless 全量四类产出 |

agy 第 3 轮放行意见：无新增必须改，上述 openai 一处按本节处理后即可。

## 六、实现和测试结果（第一批 A+B）

代码在 `ClickHouse-official` 分支 `smt-official`（HEAD ddbaab538），未提交、未推送。只做了 A（跨格式复制对象孤儿回收 + garbage-cleaner 程序）和 B（共享 shadow 冻结保护），未碰 C/D/E/F。

### 1. 改动文件与行数（git diff --stat）

```
 programs/shared-merge-tree-garbage-cleaner/CMakeLists.txt               |   7 +
 programs/shared-merge-tree-garbage-cleaner/SharedMergeTreeGarbageCleaner.cpp | 104 +++++
 src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.cpp    | 163 ++++++
 src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h      |  47 +++++
 src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp | 178 ++++++
 src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h   |  31 ++
 src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp                    |  49 +++++
 src/Storages/MergeTree/DataPartStorageOnDiskFull.h                      |  11 +
 8 files changed, 572 insertions(+), 17 deletions(-)
```

前 6 个文件是 A；后 2 个官方文件是 B。

### 2. 官方文件改动（B，原样）

`src/Storages/MergeTree/DataPartStorageOnDiskFull.h`：

```diff
@@ -52,6 +52,17 @@ public:
     void undoTransaction() override;
     void serializeAuxiliaryInfo(WriteBuffer &) const override {}
     void deserializeAuxiliaryInfo(ReadBuffer &) override {}
+
+    /// On the Keeper metadata storage a FREEZE writes into the shared `shadow` directory together with the other replicas.
+    /// Wrap it in one disk transaction so the directory appears atomically and a failed freeze never removes directories
+    /// another replica wrote (see DataPartStorageOnDiskFull.cpp). Other disks keep the base behavior.
+    MutableDataPartStoragePtr freeze(
+        const std::string & to,
+        const std::string & dir_path,
+        const ReadSettings & read_settings,
+        const WriteSettings & write_settings,
+        std::function<void(const DiskPtr &)> save_metadata_callback,
+        const ClonePartParams & params) const override;
 #endif
```

`src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp`：

```diff
@@ -2,6 +2,9 @@
 
 #include <Disks/IDiskTransaction.h>
 #include <Disks/SingleDiskVolume.h>
+#if CLICKHOUSE_CLOUD
+#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h>
+#endif
 #include <IO/PackedFilesReader.h>
 #include <IO/ReadBufferFromFileBase.h>
 #include <IO/ReadHelpers.h>
@@ -288,6 +291,52 @@ void DataPartStorageOnDiskFull::undoTransaction()
     transaction->undo();
     transaction.reset();
 }
+
+MutableDataPartStoragePtr DataPartStorageOnDiskFull::freeze(
+    const std::string & to,
+    const std::string & dir_path,
+    const ReadSettings & read_settings,
+    const WriteSettings & write_settings,
+    std::function<void(const DiskPtr &)> save_metadata_callback,
+    const ClonePartParams & params) const
+{
+    auto disk = volume->getDisk();
+
+    /// Only the Keeper metadata storage shares the `shadow` directory between replicas; any other disk (local, a plain
+    /// object-storage disk) keeps the base behavior. The metadata type is checked before `getMetadataStorage()`: a local
+    /// disk does not implement that method. A caller that already passed an external transaction owns its commit.
+    if (params.external_transaction
+        || disk->getDataSourceDescription().metadata_type != MetadataStorageType::Keeper
+        || !dynamic_cast<MetadataStorageFromKeeper *>(disk->getMetadataStorage().get()))
+        return DataPartStorageOnDiskBase::freeze(to, dir_path, read_settings, write_settings, std::move(save_metadata_callback), params);
+
+    auto transaction = disk->createTransaction();
+    ClonePartParams wrapped_params = params;
+    wrapped_params.external_transaction = transaction;
+
+    /// The base freeze writes the target directory through the transaction (Backup.cpp:163 has no CleanupOnFail on that
+    /// branch), so a failure leaves nothing published and nothing to remove from the shared shadow. The metadata callback runs
+    /// only after the commit: before it the target directory does not exist yet.
+    auto frozen_storage = DataPartStorageOnDiskBase::freeze(
+        to, dir_path, read_settings, write_settings, /* save_metadata_callback= */ {}, wrapped_params);
+
+    try
+    {
+        transaction->commit();
+    }
+    catch (...)
+    {
+        /// Roll back only this transaction; never removeRecursive/removeSharedRecursive the shared shadow (another replica may
+        /// have written into it). The object copies of a failed cross-format freeze are aborted by the transaction destructor.
+        transaction->undo();
+        throw;
+    }
+
+    if (save_metadata_callback)
+        save_metadata_callback(disk);
+
+    return frozen_storage;
+}
 #endif
```

### 3. A 的实现要点

- 记录在 `_blob_manager/pending_copies/<ServerUUID>/<盘名编码>/<id>`，值 = `格式版本\ncopy\n状态(prepared|aborted)\n记录 ID\n个数\n(大小\t转义键)`，纯盘层，不含表根 czxid/目标分片。
- `copyObjects()`：先生成新键并 `writePendingCopyRecord()`（创建或按 version CAS 更新）**再**调 S3 copyObject；登记失败不拷贝。一笔事务一条记录，`replayOperations()` 经 `dropCopiedObjects()` 丢旧记录、重放换新 ID。
- 提交：`buildRequests()` 里对含复制记录的提交在 multi 里带 `CheckStat(record, version, czxid) + Remove(record)`（commit 与 tryCommit 共用）；提交方赢则记录删、对象归目标分片。
- `dropCopiedObjects()`：先 `CheckStat + Set(aborted)` 取 abort 所有权，仅 ZOK 后才 `removeObjectsIfExist` 删 S3；删成功尽力 `tryRemove(record)`，删失败保留 aborted 记录交回收器入 dead；CAS 失败（ZNONODE/ZBADVERSION/不可达）不删 S3。
- 回收：`KeeperBlobManager::tryReclaimPendingCopyRecord` 做 `CheckStat + Remove + Create(dead/<n>)` 原子互斥；`reclaimTerminalPendingCopyRecords` 只消费 aborted（终局）或超龄且不在 in_flight 的 prepared（年龄/in_flight 只作调度）。服务器后台 `cleanupPendingCopies()`（backgroundCleanup 里新增，不碰 `cleanupOldTransactions`）清本盘；程序 `SharedMergeTreeGarbageCleaner.cpp` 扫全部命名空间、判终局、入 dead、删记录，不直接删 S3。`multiReadBatch` 兼容无全局 Context 的独立程序（否则空指针崩溃）。
- 只闭环跨格式 `copyObjects` 孤儿；普通 INSERT/MERGE/PATCH/FREEZE/RESTORE 上传后提交前被杀留下的未登记孤儿仍是已登记缺口，不做扫桶。

### 4. 测试命令与结果

测试脚本：`test/step13-gc/step13_gc_test.sh`、`test/step13-backup-freeze/step13_backup_freeze_test.sh`，已接进 `test/step2-engine/run_all.sh`（末尾汇总列表也加了 step13-gc / step13-backup-freeze；SKIP13 可跳过）。在 smt 上跑（`coder ssh --disable-autostart ham/smt`，cfg 在 `/tmp/smt/work/test-official-step2/cfg`）：

| 脚本 | 结果 |
|---|---|
| step13_gc_test.sh | PASS=34 FAIL=0 |
| step13_backup_freeze_test.sh | PASS=17 FAIL=0 |
| step12_test.sh（受影响回归） | PASS=70 FAIL=0 |
| step4_test.sh（受影响回归） | PASS=72 FAIL=0 |
| step5_test.sh（受影响回归） | PASS=58 FAIL=0（首次跑 2 个 condemned 时序项失败，重跑通过，判定为时序抖动，与本次改动无关） |

step13-gc 覆盖：提交成功的跨格式复制删记录且对象不被误删、lost reply（`smt_commit_merge_mutate_zk_fail_after_op`）不误删、程序回收超龄 prepared 入 dead 由 BlobKiller 删、aborted 立即回收、年轻 prepared 不回收、两个执行者并发抢同一记录至多一个成功、abort 版本 CAS 挡住迟到 remove、重启后程序仍能发现、drop 后无 refcount 残留。

step13-backup-freeze 覆盖：两台并发 FREEZE WITH NAME（不同名都成功、shadow 各一份、refcount 升）；同名并发 FREEZE（失败方 FILE_ALREADY_EXISTS、赢方 shadow 完整不被失败方删、UNFREEZE 回原值）；普通盘（local）FREEZE/UNFREEZE 照基类走通（对照）。

### 5. 没覆盖的项

- 精确进程崩溃（copyObject 中途 kill -9）：无法在 SQL/故障注入层构造，用程序入口 + 手工 `pending_copies` 记录（prepared/aborted）配合覆盖回收路径。
- "abort 与提交并发互斥"的完整提交侧（真实 commit multi 撞已 aborted 记录）：无法直接构造，用 keeper-client 的 `set <record> <aborted> 0` 后 `rm <record> 0` 失败验证版本 CAS 机制；提交侧的 CheckStat 拒绝由代码路径保证。
- lost reply 只验证了"发送后失败"（forceFailureAfterOperation 先送后报错）这一种子情形，未区分 multi 已成功 vs 未达。
- 服务器后台 `cleanupPendingCopies` 的 prepared 超龄回收默认 min_age=60s，未在测试里等 60s 触发，用程序 `--min-age-sec 0` 等价覆盖判定/入队库；in_flight 调度保护未单测（有年龄下限兜底，逻辑简单）。
- freeze 的"失败清理删除共享 shadow"确定性破坏场景未能稳定复现（同名并发失败路径时序相关），只验证了失败后 shadow 完整 + UNFREEZE 回原值。

## 八、实现和测试结果（第三批 E+F）

代码在 `ClickHouse-official` 分支 `smt-official`（HEAD ddbaab538），未提交、未推送。只做了 E（并行副本收尾 + `make_distributed_plan` 缺块即时加载）和 F（备份恢复挂接），未回退第一批 A+B 和第二批 C+D 的改动。官方文件只改 `MergeTreeData.h`（E 虚钩子）和 `ReadFromMergeTree.cpp`（2 处缺块调用 + `:6577` 修复 + 一个 `#if CLICKHOUSE_CLOUD` include），未碰 `ReadFromMergeTreeAtWorker.{h,cpp}`（保持 `canCreateFrom()=false`，属已登记偏离 9）。

### 1. 改动文件与行数（git diff --stat）

```
 src/Processors/QueryPlan/ReadFromMergeTree.cpp     |  32 ++-
 src/Storages/MergeTree/MergeTreeData.h             |   9 +
 src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp | 147 +++++-----
 src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp      |  57 ++++
 src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h        |   7 +
 src/Storages/StorageSharedMergeTree.cpp            | 320 ++++++++++++++++++++-
 src/Storages/StorageSharedMergeTree.h              |  23 ++
 7 files changed, 511 insertions(+), 84 deletions(-)
```

测试脚本（`/home/ham/work-clickhouse-smt/test/step13-*/`）：
- `step13-parallel-replicas/step13_parallel_replicas_test.sh`（新建）
- `step13-backup-restore/step13_backup_restore_test.sh`（新建）
- `step2-engine/run_all.sh` 接进两个新脚本（SKIP13 批次 + 摘要行）

### 2. 官方文件改动（E，原样）

```diff
diff --git a/src/Processors/QueryPlan/ReadFromMergeTree.cpp b/src/Processors/QueryPlan/ReadFromMergeTree.cpp
index f85a41c01..7b6049a6c 100644
--- a/src/Processors/QueryPlan/ReadFromMergeTree.cpp
+++ b/src/Processors/QueryPlan/ReadFromMergeTree.cpp
@@ -1,4 +1,7 @@
 #include <Processors/QueryPlan/ReadFromMergeTree.h>
+#if CLICKHOUSE_CLOUD
+#include <Processors/QueryPlan/ReadFromMergeTreeAtWorker.h>
+#endif
 #include <Processors/QueryPlan/ReadNothingStep.h>
 #include <base/sort.h>
 #include <Columns/ColumnConst.h>
@@ -2419,9 +2422,21 @@ Pipe ReadFromMergeTree::spreadMarkRangesAmongStreamsFinal(
             {
                 auto found_part = parts_by_name.find(part_desc.info.getPartNameV1());
                 if (found_part == parts_by_name.end())
+                {
+#if CLICKHOUSE_CLOUD
+                    /// Distributed parallel FINAL: the same on-demand load as the non-FINAL path above. 【推断】
+                    if (auto loaded_part = data.tryLoadMissingPartForDistributedRead(part_desc.info.getPartNameV1()))
+                    {
+                        RangesInDataPart lane_part(loaded_part);
+                        lane_part.ranges = part_desc.ranges;
+                        lane_parts.push_back(std::move(lane_part));
+                        continue;
+                    }
+#endif
                     throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                         "Distributed read: part {} selected by the coordinator is not available on this replica "
                         "(diverged by merge or replication lag); retry the query", part_desc.info.getPartNameV1());
+                }
                 RangesInDataPart lane_part = found_part->second;
                 lane_part.ranges = part_desc.ranges;
                 lane_parts.push_back(std::move(lane_part));
@@ -4996,9 +5011,23 @@ void ReadFromMergeTree::initializePipeline(QueryPipelineBuilder & pipeline, [[ma
             {
                 auto it = parts_by_name.find(part_desc.info.getPartNameV1());
                 if (it == parts_by_name.end())
+                {
+#if CLICKHOUSE_CLOUD
+                    /// A lagging SharedMergeTree replica loads the part on demand (its snapshot predates the part) and then
+                    /// reads it; every other storage, and a SharedMergeTree whose part is gone or changed, still fails and the
+                    /// query is retried. 【推断】 hook and entry point, see MergeTreeData.h.
+                    if (auto loaded_part = data.tryLoadMissingPartForDistributedRead(part_desc.info.getPartNameV1()))
+                    {
+                        RangesInDataPart part(loaded_part);
+                        part.ranges = part_desc.ranges;
+                        bucket_parts.push_back(std::move(part));
+                        continue;
+                    }
+#endif
                     throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                         "Distributed read: part {} selected by the coordinator is not available on this replica "
                         "(diverged by merge or replication lag); retry the query", part_desc.info.getPartNameV1());
+                }
                 RangesInDataPart part = std::move(it->second);
                 part.ranges = part_desc.ranges;
                 bucket_parts.push_back(std::move(part));
@@ -6575,7 +6604,8 @@ bool ReadFromMergeTree::supportsBucketedRead() const
     /// read, which ships them explicitly. The replica path and the non-shared full-replica fallback would
     /// apply them before FINAL, so a deferred-FINAL read can be bucketed only on the shared-storage worker.
     if (data.isSharedStorage()
-        && !context->getSettingsRef()[Setting::distributed_plan_prefer_replicas_over_workers])
+        && !context->getSettingsRef()[Setting::distributed_plan_prefer_replicas_over_workers]
+        && ReadFromMergeTreeAtWorker::canCreateFrom(*this))
         unsupported_deferred_filters = false;
 #endif
     return !query_info.input_order_info
diff --git a/src/Storages/MergeTree/MergeTreeData.h b/src/Storages/MergeTree/MergeTreeData.h
index 6fe05092a..9dc2dfa66 100644
--- a/src/Storages/MergeTree/MergeTreeData.h
+++ b/src/Storages/MergeTree/MergeTreeData.h
@@ -1140,6 +1140,15 @@ public:
     /// Returns true if the storage supports backup/restore for specific partitions.
     bool supportsBackupPartition() const override { return true; }
 
+#if CLICKHOUSE_CLOUD
+    /// Loads a part selected by a distributed read plan that this replica does not have yet (make_distributed_plan:
+    /// a lagging replica resolves the coordinator's part names against its own snapshot, see ReadFromMergeTree.cpp).
+    /// Returns the loaded part, or nullptr when the part cannot be loaded (it is gone, or its record changed); the caller
+    /// then reports NO_SUCH_DATA_PART so the query is retried. The default loads nothing: every storage that is not a
+    /// SharedMergeTree replica. 【推断】 The hook name and its two call sites are not visible in the open-source Cloud build.
+    virtual DataPartPtr tryLoadMissingPartForDistributedRead(const String &) const { return nullptr; }
+#endif
+
     /// Moves partition to specified Disk
     void movePartitionToDisk(const ASTPtr & partition, const String & name, bool moving_part, ContextPtr context);
```

（diff 结束）

### 3. E 实现要点

- `StorageSharedMergeTree::read()`：首行加 `setCurrentComponent` guard；`select_sequential_consistency=1` 分支在 `syncForSequentialConsistency` + 读 Keeper 水印 + 重取快照后直接以 `enable_parallel_reading=false` 本地读并 `return`（照 RMT:6269-6273/6340），不再落到并行副本；custom key 多分片在 `canUseParallelReplicasCustomKeyForCluster` 失败后补 `LOG_WARNING`（照 RMT:6308-6313）。`serialize_query_plan`/`parallel_replicas_plan_based` 走 Planner 的 `getStorageSnapshot`（`parts_loaded_once` 检查已覆盖），未拒绝。
- 缺块即时加载：`MergeTreeData` 加 `#if CLICKHOUSE_CLOUD` const 虚钩子 `tryLoadMissingPartForDistributedRead`（默认返回 null）；`ReadFromMergeTree.cpp` 非 FINAL（initializePipeline）与 FINAL（spreadMarkRangesAmongStreamsFinal）两处缺块分支各加一段 `#if CLICKHOUSE_CLOUD` 调用，钩子返回的 `DataPartPtr` 直接构造 `RangesInDataPart` 并套上协调者的 mark 区间后继续读；钩子返回 null 仍走原 `NO_SUCH_DATA_PART`。`StorageSharedMergeTree` 覆盖：读 `parts/<分区>/<名>` 记录（含 czxid），先 `partCoveredByDropRange` 拒载删除范围覆盖的分片，再调新加的 `SharedMergeTreePartsUpdater::loadPartForDistributedRead`（复用 `acquire()`/FetchGuard 一主一加载 + `loadPart` + `switchSharedParts`，Owner/Loaded/Busy/Stale 四态），加载失败 catch 后返回 null 让查询重试，绝不出错结果。
- `:6577` 修复：`supportsBucketedRead` 的 CLOUD 放行条件补 `&& ReadFromMergeTreeAtWorker::canCreateFrom(*this)`（本构建恒 false），防 deferred FINAL 误放行后撞 `:6626`。

### 4. F 实现要点

- `attachSharedPart`（新私有函数，在 SharedMergeTreePartitionCommands.cpp）：把原 `attachPartition` 单分片的发布逻辑原样抽出——读 `alter_partition_version`、`assertStructureVersion`、`allocateNewPart`（新块号 + 目录碰撞）、单笔盘事务 `moveDirectory(源, 最终名)`、`OutcomeCheck` + `setVersioned` + `checkStructureVersion` + `addInstance` + `Create(parts/<p>/<新名>)` + `removeLock` + `notify`，`commitCommand` 结果未知按 OutcomeCheck 栅栏判定；源目录被并发 ATTACH 吃掉返回 `nullopt`。普通 ATTACH 与 `attachRestoredParts` 共用同一发布阶段，不新造恢复专用 multi。
- `attachRestoredParts`：不再 `NOT_IMPLEMENTED`，不再走 `commitPart`/`tryCommitTransaction`（`tmp_restore_*` 是已提交目录，`hasActiveTransaction()==false` 会抛 LOGICAL_ERROR）；每分片取 `getDataPartStorage().getRelativePath()`（盘根前缀不是 Keeper 路径）交给 `attachSharedPart`，发布后 `parts_updater.trigger()` + `updateFromKeeper(force)` 本地即时可见。TemporaryFileOnDisk 只删 `tmp_restore_*` 前缀，move 后该路径已不存在，结果未知不会误删已发布的最终目录。
- `backupData`（照 RMT:11883-11998）：先查 `!parts_loaded_once` 抛 NOT_INITIALIZED（未完成首次加载的副本不报空分片列表）→ `getVisibleDataPartsVector` → `backupParts` → `addReplicatedDataPath` + `addReplicatedPartNames` → 未完成变更读 `<表>/mutations/*` 用 `SharedMergeTreeMutationEntry::parse` 过滤 `is_killed` 再 `addReplicatedMutations` → `addPostTask` 按 `getReplicatedPartNames`/`getReplicatedMutations` 写条目。
- `restoreDataFromBackup`（照 RMT:12000-12023）：`restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable(zookeeper_path)`（IRestoreCoordination）单副本恢复锁；非空检查先本机 `getTotalActiveSizeInBytes()`，为空时直接读 Keeper `parts/*`（排除 intention/drop range）判共享树是否真有分片，异常回退本机视图；非空且 `!allow_non_empty_tables` 才 `throwTableIsNotEmpty`；最后基类 `restorePartsFromBackup`。
- `applyMetadataChangesToCreateQueryForBackup`（照 RMT:11857-11881）：同时读 `<表>/columns` 与 `<表>/metadata`，`ReplicatedMergeTreeTableMetadata::parseAndNormalize` + `checkAndFindDiff` + `getNewMetadata` + `applyMetadataChangesToCreateQuery`；失败照 RMT `tryLogCurrentException` 继续。

### 5. 测试命令与结果

脚本在 `/home/ham/work-clickhouse-smt/test/step13-*/`，经 `/tmp/smt_sync_tests.sh` 同步到 smt，在 `/tmp/smt/work/test-official-step2/cfg` 跑（`coder ssh --disable-autostart ham/smt`，`timeout 900 bash step13_xxx_test.sh > .../step13x.out 2>&1`）：

| 脚本 | 结果 |
|---|---|
| step13_parallel_replicas_test.sh | PASS=13 FAIL=0 |
| step13_backup_restore_test.sh | PASS=20 FAIL=0 |
| step7_test.sh（ATTACH/DETACH 相关回归） | PASS=111 FAIL=0 |
| step10_test.sh（select_sequential_consistency 相关回归） | PASS=14 FAIL=0 |
| step12_test.sh（分片命令 + blobs.list 相关回归） | PASS=70 FAIL=0 |

step13-parallel-replicas 覆盖：新/旧分析器各一组 `sum`/`count` 与本地一致；`select_sequential_consistency=1` 同步后读到新分片（早返回）；custom key 采样 `GROUP BY` 与本地一致；`SYSTEM STOP VIRTUAL PARTS UPDATE` 落后副本（s2 看不到新分片、s2 作发起方也不含新分片，START 后追上）；`make_distributed_plan` 缺块即时加载（s1 有、s2 落后，分布式计划返回全量 sum 且 s2 上缺的分片被即时加载，无报错、结果对）。缺块场景用 `SYSTEM STOP VIRTUAL PARTS UPDATE` 停 s2 视图而不是 `SYSTEM STOP FETCHES`（见第 6 节未覆盖项）。make_distributed_plan 用 `distributed_plan_force_exchange_kind='Persisted'` + 测试配置里的 `<distributed_query><temporary_files_storage>`（S3）与 `<stateless_worker_client/server>`，分片按协调者 mark 序列化后经 `stateless_worker/localhost` interserver 端点送到对端副本。

step13-backup-restore 覆盖：单副本 BACKUP → RESTORE AS 新表数据相等；RESTORE 进已有空表（两副本同 UUID）且 s2 经共享树看到；`allow_non_empty_tables=1` 追加恢复（新块号，1000+50000=51000，旧数据保留）；`RESTORE ... ON CLUSTER pr` 两副本并发（`acquireInsertingDataIntoReplicatedTable` 只让一台实际恢复，结果不翻倍）；ReplicatedMergeTree 备份 `restore_replicated_merge_tree_to_shared_merge_tree=1` RESTORE 成 SharedMergeTree 且数据相等；blobs.list 分片（inline 阈值 0，blobs.list 引用独立对象）BACKUP/RESTORE 数据相等。

### 6. 没覆盖的项

- **blobs.list 内联文件（inline 阈值 > 0）的 BACKUP 读失败**：`BackupEntryFromImmutableFile` 读 `columns_substreams.txt` 等内联小文件返回 0 字节报 `UNEXPECTED_END_OF_FILE`（size 113 -> 0）。这是第 12 步 blobs.list 盘层"内联文件按普通文件读"的既有交互，不在 E/F 改动内（`backupData` 只调基类 `backupParts`；`attachRestoredParts` 的 moveDirectory 本身与格式无关）。测试用 inline 阈值 0 验证了 blobs.list 分片的 RESTORE 发布路径。该内联读缺口单独登记，不并入 E/F 收尾。
- **`restore_broken_parts_as_detached=1` 未单测**：坏分片落共享盘 `detached/` 完全走基类 `MergeTreeData::loadPartRestoredFromBackup` 的 `renameToDetached`，SMT 未覆盖该路径；测试环境没有现成的坏分片构造手段（需篡改 S3 备份对象），未构造。共享 `detached/` 的后续 ATTACH/DROP DETACHED 已由第 7 步 step7 回归覆盖。
- **`SYSTEM STOP FETCHES` 未测、也未实现**：第 11 步设计 2.5 的 `ActionLocks::PartsFetch` 在 SMT `getActionLock` 里没有挂接（本轮 E/F 计划实现点不含它），`SYSTEM STOP FETCHES` 对 SMT 是空操作。测试改用 `SYSTEM STOP VIRTUAL PARTS UPDATE`（已有的 ActionLocks::VirtualPartsUpdate）停 s2 视图来构造"落后副本"。PartsFetch 动作锁作为第 11 步遗留登记，不并入 E/F。
- **custom key 无 GROUP BY 聚合返回未合并的两行**（每副本一行部分聚合）：`SELECT sum(v)`/`SELECT count()` 带 `parallel_replicas_mode='custom_key_sampling'` 时协调者未合并成单行（`GROUP BY` 形式正确）。新旧分析器、RMT 同路径一致，E 的 read() 改动只把 `snapshot` 换成等价的 `storage_snapshot`，与该行为无关，属既有行为，测试只断 `GROUP BY` 一致。
- **`attachPartition` 微调语义**：抽公共函数后，`command.part`（指定分片）在重试中途被并发 ATTACH 吃掉时从"记日志按成功处理"变成抛 `NO_SUCH_DATA_PART`（首次尝试行为与原代码 `retry==0` 分支一致；仅在重试中途被吃这一罕见并发窗口有差异）。step7 回归 111/0 无影响。
- 未跑官方 stateless 全量（偏离 12 既定执行项，不在本批 E/F 交付内）；无状态工人 `ReadFromMergeTreeAtWorker` 仍 `canCreateFrom=false`（偏离 9，本批只补完整副本路径）。

## 十、第 2 轮代码审查处理

- agy 第 2 轮：M1–M5 与 `SYSTEM STOP FETCHES` 全部合格，无新代码漏洞；只剩 M6（等用户批）与最终验收门（全量 `run_all.sh` + 官方 stateless 分类）。
- openai 第 2 轮：A 的阻塞项已解决；C/D/E/F 无新的必须改；新提 B 一处：`freeze` 覆盖对 `commit()` 的任何异常都 `undo()`，结果未知时可能删掉已发布对象。
  - 核实：官方 `DiskObjectStorageTransaction::commit()` 失败时自己就会 `undo()`（DiskObjectStorageTransaction.cpp:671-679）。我们的 Keeper 盘按第 1 步合同，`commit()` 只在“确定没提交”或“结果未知但本事务没写新对象”时抛异常（MetadataStorageFromKeeper.h:315-326），后一种 `undo()` 无对象可删。所以按约定不会误删，但覆盖里那次额外 `undo()` 是重复的，并会误导读者。
  - 处理：删掉覆盖里的 `try/catch + undo()`，提交完全走官方 `commit()` 的路径，注释写明上面的合同。官方文件改动从约 15 行减为约 11 行。
  - 复验（北京时间约 15:15，smt）：step13 backup-freeze 17/0；step12 70/0。
- M6（内联文件 BACKUP 失败）：两家都确认根因在官方 `src/Backups/BackupEntryWithChecksumCalculation.cpp`。都推荐改这个官方文件，不在表层关开关。agy 建议条件收紧为“该文件没有任何远端对象（`getStorageObjects(...).empty()`）时退回 `FromReading`”，不吞真实截断的错误。等用户批。
  - 用户批准后已改（官方文件只加一个 `#if CLICKHOUSE_CLOUD` 块，+9 -1）：`canCalculateChecksumFromRemotePath()` 在该文件没有任何远端对象（`getStorageObjects(path).empty()`，即内联在元数据里）时返回 false，改为读内容算校验和；有远端对象时仍走原路径，真实截断照样报错。
  - 复验：step13 backup-restore 51/0（含内联文件 BACKUP / RESTORE）。

## 十一、最终验收

- 自己的全量 `run_all.sh`（最终二进制 sha256 开头 `53dc0e3981dd65e8`，北京时间 2026-12-20 03:37–04:42）：24 组全部通过，失败 0。结果在 smt 上 `/tmp/smt/work/test-official-step2/final.status`。
- step4 按 agy 两条非阻塞建议补检查后单独重跑，见 stateless 修复计划“预检全量与复跑”一节。
- 官方 stateless 全量复跑：见 `2026-12-19-stateless-official-report.md`“最终二进制复跑”一节。
