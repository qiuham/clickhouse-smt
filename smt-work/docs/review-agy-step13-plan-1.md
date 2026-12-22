# 第 13 步（收尾：孤儿回收、冻结保护、云引擎改写、变体、并行副本、备份恢复）实施计划审查 — 第 1 轮

- **审查对象**：`/home/ham/work-clickhouse-smt/docs/2026-12-19-step13-final-report.md` 第一节，对照总设计稿 `docs/2026-12-16-smt-core-official-design.md`（2.4、4.4、5.14、5.15、11、14、15.2 节）及仓库 `ClickHouse-official` HEAD `ddbaab538`
- **结论**：**必须改**

---

## 一、逻辑漏洞与边界

### 必须改

#### M1. A（孤儿复制对象回收）：存在活数据误删竞态、写入时机滞后与 `_transactions` 语义冲突
- **位置**：计划 A.1–A.5；对照 `MetadataStorageFromKeeper.cpp:516-625, 1274-1312, 2384-2465`
- **问题**：
  1. **非原子核对导致误删活对象（致命）**：计划 A.4 称“入队前用文件树核对无引用再入队 + 删记录”。全文件树扫描不仅代价不可控，而且“扫描 → 入队”非原子：若扫描瞬间提交 multi 恰好落盘，随后清理方把对象入 `_blob_manager/dead`，`BlobKillerThread` 会**直接删除已提交的活 S3 对象**。
  2. **记录落盘时机与多次 `copyObjects`**：计划 A.1 称“复制出新键时、发提交 multi 之前写记录”。若在 `object_storage->copyObject()` 之后才写记录，拷贝中途进程被杀依然泄漏；且一笔跨格式变更（如 50 列硬链接）会调 50 次 `copyObjects()`，若每次建独立记录会膨胀提交 multi。
  3. **与现有 `_transactions` 证明记录冲突**：现有 `cleanupOldTransactions()`（`MetadataStorageFromKeeper.cpp:605-618`）只调 `exists()` 不读值即 `tryRemove()`，且 `commit()` 对带新对象的普通提交已在 `_transactions/<ServerUUID>/<盘名>/<id>` 写空值证明（成功存在、失败不存在，与复制记录方向完全相反）。二者混在同一目录极易互相误删或破坏 `waitForTransactionOutcome` 的 `transactions_path_czxid` 约束。
  4. **在途慢变更防误杀**：外部程序没有服务器的内存 `pending_transactions`；若 `old_transactions_delay_sec = 0`（设计 4.4 明确提到），正在拷贝大表分片的慢变更会被提前判成孤儿。此外 `replayOperations()` 重放时需同步清理旧复制记录并换新 ID。
- **改法**：
  1. **单事务一条复制记录，先登记后拷贝**：每笔事务尝试分配一个复制记录 ID；每次 `copyObjects()` 先生成新键、创建/更新该记录写入 `(key, size)`，**之后再调用 S3 `copyObject()`**；`replayOperations()` 调 `dropCopiedObjects()` 后尽力删旧记录并换新 ID。
  2. **物理隔离目录**：放到独立兄弟子树（如 `<盘>/_blob_manager/pending_copies/<ServerUUID>/<盘名编码>/<id>`），不与 `_transactions` 混用，不影响 `waitForTransactionOutcome` 与现有证明清理。
  3. **单笔 Keeper multi 原子互斥回收（取消文件树全扫）**：
     - 提交 multi：`CheckStat(copy_record, version, czxid) + Remove(copy_record)` + 发布分片；
     - 回收 multi：`CheckStat(copy_record, version, czxid) + Remove(copy_record) + Create(_blob_manager/dead/<n>)`。
     - 二者在 Keeper 严格互斥：提交赢则回收 `ZNONODE` 不入队，回收赢则提交 `ZNONODE` 不发布，**数学上消除误删活对象的可能**，也无需扫描整棵文件树。
  4. **活跃保护**：同进程内建记录前记入专属 pending 集合，仅在事务结束且不再使用该 ID（或会话栅栏后）移出；回收方（服务器后台及外部程序）加安全年龄下限（例如默认 ≥ `max(old_transactions_delay_sec, 2 * session_timeout)`，程序支持 `--min-age-sec`），防止误中止慢变更。
  5. **如实声明边界**：在计划与程序文档中写清本方案仅闭环第 12 步跨格式 `copyObjects` 孤儿，不覆盖普通 `INSERT`/`MERGE` 上传后提交前被 `kill -9` 留下的未登记 S3 孤儿（设计 4.4）。

#### M2. C（`convertTableEngineForCloud`）：漏 `cloud_mode` 开关、漏 `Alias` 清列要求，且漏补设计 2.4 的 3 处 `InterpreterCreateQuery.cpp` 挂接
- **位置**：计划 C；对照 `Settings.cpp:6542-6559`、`DatabaseReplicated.cpp:1707, 1723`、`InterpreterCreateQuery.h:152`、`InterpreterCreateQuery.cpp:904, 2737-2742, 3710`、`StorageAlias.cpp:588-595`
- **问题**：
  1. **漏 `cloud_mode` 总开关与 DDL 范围限制**：官方 `cloud_mode` 默认 `false`，但 `cloud_mode_engine` 默认 `1`（`Replicated*`），且 `DatabaseReplicated.cpp:1707, 1723` 显式置 `cloud_mode = false` 关停云改写。若不先检查 `settings[Setting::cloud_mode]` 且排除 `create.attach`、`create.is_temporary`（`InterpreterCreateQuery.cpp:1432` 禁临时表用 Replicated/Shared）和 `mode > LoadingStrictnessLevel::CREATE`，普通非云模式建表会全部被误改成 `ReplicatedMergeTree`。
  2. **`cloud_mode_engine = 4`（`Distributed → Alias`）会直接撞 `StorageAlias` 报错**：核查官方 `StorageAlias.cpp:588-595`，`CREATE` 模式下只要 `!args.columns.empty()` 直接抛 `BAD_ARGUMENTS: "Storage Alias does not support explicit column definitions"`。这正是官方签名 `convertTableEngineForCloud(ASTStorage & table_engine, TableProperties & properties) const` 传入 `TableProperties &` 的原因。计划未提及清空 `properties.columns`（及 `create.columns_list`、索引/约束/投影、多余 `settings`）和从 `Distributed(cluster, db, table[, sharding_key[, policy]])` 提取 `(db, table)`（含 `currentDatabase()` 处理）。
  3. **前缀改写边界**：`cloud_mode_engine >= 2` 时，对 `Replicated*MergeTree` 应替换 `Replicated` 为 `Shared`（不能拼出 `SharedReplicated*`）；已是 `Shared*` 不动；`cloud_mode_engine = 1` 时已是 `Replicated*`/`Shared*` 不动；物化视图内表 `create.getTargetInnerEngine(ViewTarget::To)` 亦需覆盖。
  4. **设计 2.4 规定的 3 处 `InterpreterCreateQuery.cpp` 挂接尚未补齐**：实查仓库 `InterpreterCreateQuery.cpp:904`（`enable_block_number_column` 设置来源只认 `Replicated`）、`:2739`（`database_replicated_allow_only_replicated_engine` 只认 `StorageReplicatedMergeTree`，会导致 `DatabaseReplicated` 下建 `SharedMergeTree` 失败）、`:3710`（`{uuid}` 宏检查只认 `Replicated`），本步须一并补齐。
- **改法**：在计划 C 中补全 `cloud_mode` 门控、非 `ATTACH`/非临时表限制、`Distributed → Alias` 参数提取与 `properties` 清空、前缀替换规则、以及设计 2.4 上述 3 处挂接；调用点放在 `getTablePropertiesAndNormalizeCreateQuery`（`InterpreterCreateQuery.cpp:1252` 附近，`setEngine` 与 `properties` 构造之后、`materializeBlockColumnSettings` 与 `doCreateTable`/`doCreateOrReplaceTable` 之前），确保 `DatabaseReplicated` 记录改写后的 DDL 并重新过权限检查。

#### M3. C（`allowPreserveEngine`）：判据错误，未按官方签名用 `ContextPtr` 核验盘是否真为远端盘
- **位置**：计划 C、问题 3；对照 `InterpreterCreateQuery.h:221`、`Settings.cpp:6553`
- **问题**：官方签名是 `static bool allowPreserveEngine(ASTStorage & storage, ContextPtr context_)`，设置说明是 `"except when explicitly passed remote disk is specified"`。MergeTree `SETTINGS` 并无所谓 `remote` 参数（`remote()` 是表函数而非表盘设置）；官方传 `ContextPtr context_` 正是为了解析 `storage.settings` 中显式指定的 `disk` / `storage_policy`（含内联 `disk(type = ...)` 定义）并通过 `context_->getDisk(name)->isRemote()` / `context_->getStoragePolicy(name)->hasAnyRemoteDisk()` 判断其是否真为远端盘。若仅按出现 `storage_policy`/`disk` 就保留，本地盘策略也会被误保留。
- **改法**：检查 `storage.settings` 是否显式设置 `disk` 或 `storage_policy`（含内联自定义盘 AST），再用 `context_` 查对应盘/策略是否含远端盘，仅真为远端盘时返回 `true`。

#### M4. E（并行副本）：`StorageSharedMergeTree::read()` 中 `select_sequential_consistency = 1` 未早返回，与并行副本冲突
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1249-1314`；对照官方 `StorageReplicatedMergeTree.cpp:6269-6273, 6340`
- **问题**：官方 RMT 在 `select_sequential_consistency = 1` 时直接执行本地顺序一致读（显式传 `enable_parallel_reading = false`）并 `return;`。但当前 SMT 在同步完 `max_block_numbers` 后并未 `return`，继续往下走到 `canUseParallelReplicasOnInitiator()`、`canUseParallelReplicasCustomKey()` 和 `enable_parallel_reading = canUseParallelReplicasOnFollower()`，导致 initiator 丢弃刚建立的一致读快照与边界、follower 在一致读下误走并行读。
- **改法**：照 RMT `:6269-6273, 6340`，`select_sequential_consistency = 1` 分支直接以 `enable_parallel_reading = false` 执行本地读并 `return;`。

#### M5. F（备份恢复）：`SharedMergeTreeSink::writeExistingPart` 并不存在，恢复分片发布协议缺失
- **位置**：计划 F.2；实查 `src/Storages/SharedMergeTree/SharedMergeTreeSink.{h,cpp}`
- **问题**：计划 F.2 直接写“调 `SharedMergeTreeSink::writeExistingPart(part, deduplicate_part=false)`”，但代码库中**根本没有这个方法**。`MergeTreeData::restorePartFromBackup`（`MergeTreeData.cpp:9186-9216`）把备份文件拷进 `<table_dir>/tmp_restore_<part>-<rand>`（`blobs.list` 模式下即为 `blobs.list` 分片）并加载成 `MutableDataPartPtr`，随后由 `RestoredPartsHolder` 交给 `attachRestoredParts`。
- **改法**：在计划中补全 `attachRestoredParts`（或新增 `SharedMergeTreeSink::writeExistingPart`）的完整发布设计：对每个待恢复分片① 校验非只读、在 `block_numbers/<partition>` 分配新块号（不可沿用备份旧块号，以兼容 `allow_non_empty_tables = 1`）；② 解决目标分片目录碰撞（`freeDirectoryName`）；③ 单笔 Keeper 事务（`moveDirectory` + `Create(parts/<p>/<new_name>)` + 通知 `Set` + 删块锁 + 记忆 ID/结果未知处理），与 `SharedMergeTreePartitionCommands.cpp` 的 `ATTACH` / `Sink::commitPart` 保持一致，兼容逐文件与 `blobs.list` 两种格式。

#### M6. F（备份恢复）：`backupData`、`restoreDataFromBackup`、`applyMetadataChangesToCreateQueryForBackup` 遗漏多项官方步骤
- **位置**：计划 F.1、F.3、F.4；对照 `StorageReplicatedMergeTree.cpp:11857-12028`、`StorageSharedMergeTree.cpp:513-515`、`SharedMergeTreeMutationEntry.cpp:15-35`
- **问题**：
  1. **`backupData` 遗漏 `post_collecting_task`、未完成变更与加载检查**：计划只列了 `addReplicatedDataPath` + `addReplicatedPartNames`，漏了注册 `backup_entries_collector.addPostTask(...)` 按 `getReplicatedPartNames` 真正写入备份条目（RMT `:11962-11997`）；漏了备份 `<表>/mutations/*` 未完成变更（照 RMT `:11917-11958, 11988-11994`，但须用 `SharedMergeTreeMutationEntry::parse` 跳过 `is_killed` 再调 `.backup()`，不能直接用 `ReplicatedMergeTreeMutationEntry::parse`）；漏了对 `!parts_loaded_once` 的检查（未完成首次加载的副本不能上报空分片列表参与备份协调）。
  2. **`restoreDataFromBackup` 类名笔误与非空检查不足**：`acquireInsertingDataIntoReplicatedTable` 属于 `IRestoreCoordination`（`restorer.getRestoreCoordination()`），不是 `BackupCoordinationReplicatedTables`；非空检查若只查本机 `getTotalActiveSizeInBytes()`，在副本刚建好或虚拟分片未追平时会漏判共享树里已有分片，应结合 Keeper 共享视图/先同步虚拟分片再判（对应 RMT `:12017-12020` 查队列）。
  3. **`applyMetadataChangesToCreateQueryForBackup` 漏读 `<表>/columns`**：RMT `:11864-11874` 同时读取 `<表>/columns` 和 `<表>/metadata`，SMT 同样维护了这两个节点（`StorageSharedMergeTree.cpp:513-515, 633, 644`），应一并读取。
- **改法**：按上述 3 点补齐计划 F.1–F.4 的实现步骤。

#### M7. B（`DataPartStorageOnDiskFull::freeze` 覆盖）：需补清盘类型限定与 `save_metadata_callback` 顺序
- **位置**：计划 B；对照 `DataPartStorageOnDiskBase.cpp:536-608`、`DataPartStorageOnDiskFull.cpp:33-37`
- **问题**：若在 `DataPartStorageOnDiskFull::freeze` 包装单事务传给 `DataPartStorageOnDiskBase::freeze`：① 必须仅在 `!params.external_transaction` 且底层元数据存储为 `MetadataStorageFromKeeper` 时生效，绝不影响本地盘或普通 S3 盘；② `DataPartStorageOnDiskBase::freeze:563` 会在事务提交前执行 `save_metadata_callback(disk)`，若非空回调直接写盘会找不到尚未提交的目标目录。
- **改法**：计划中明确仅对 `MetadataStorageFromKeeper` 盘启用单事务包装；调基类 `DataPartStorageOnDiskBase::freeze` 时传空回调，待 `tx->commit()` 成功后若原 `save_metadata_callback` 非空再调用它（`DataPartStorageOnDiskFull::create` 已忽略 `initialize_`，无额外问题）。

---

### 建议（不阻断计划，但建议同步明确）

- **S1. `restore_replicated_merge_tree_to_shared_merge_tree` 显式 ZK 路径冲突**：官方 `RestorerFromBackup.cpp:881-893` 仅替换引擎名 `Replicated → Shared` 而保留原 ZK 路径参数；若原 RMT 在同一 Keeper 上仍存在且带显式路径，`RESTORE AS` 会撞路径。测试 `step13-backup-restore` 需注意该官方行为（使用默认路径或先删原表）。
- **S2. `step13-gc` 补充并发互斥测试**：除崩溃后回收外，建议增加“提交与清理并发抢同一复制记录”用例，验证原子互斥（要么提交成功不删对象，要么清理成功且提交被拒），以及“服务器 `cleanupOldTransactions` 与外部程序并发扫同一记录”。
- **S3. 核验 `step13-parallel-replicas` 同时覆盖新分析器与旧分析器**：新分析器（`allow_experimental_analyzer = 1`）通过 `supportsReplication()` 走 `Planner`（`src/Planner/findParallelReplicasQuery.cpp:78`），旧分析器走 `StorageSharedMergeTree::read()`，两组都应覆盖。

---

## 二、官方做法接续 vs 自造核查

| 模块 | 官方痕迹与可接续处 | 计划核查 |
|---|---|---|
| **A 孤儿回收** | 仅官方入口名 `programs/main.cpp:105, 189`；内部协议与程序实现全属【推断】 | 合理标注【推断】，但不应把反向语义的复制记录塞进现有 `_transactions`，独立到 `_blob_manager/pending_copies/` 并用原子 multi 互斥更干净 |
| **B 冻结保护** | 官方 `DataPartStorageOnDiskBase::freeze:545-588` 与 `Backup.cpp:163` 原生支持 `params.external_transaction` 无 `CleanupOnFail` 路径；`DataPartStorageOnDiskFull.h:50` 已有 `#if CLICKHOUSE_CLOUD` 块 | 方案 1 仅在 `DataPartStorageOnDiskFull` 的 `#if CLICKHOUSE_CLOUD` 块加约 15 行，直接复用官方事务分支，无自造删除语义；方案 2 反而改通用盘语义且对不上 `Backup.cpp:194` |
| **C 云引擎改写** | 官方已有声明 `InterpreterCreateQuery.h:152, 221`、设置 `Settings.cpp:6542-6559`、`DatabaseReplicated.cpp:1707`、`StorageAlias.cpp:588-595`、设计 2.4 的 3 处挂接 | 计划未用足官方签名线索（漏 `cloud_mode`、漏 `properties` 清列、误写 `allowPreserveEngine` 判据），按 M2/M3 对齐后即零自造 |
| **D 变体** | 8 变体已在 `registerStorageMergeTree.cpp:4764-4776` 注册 | 已齐，只补测试即可 |
| **E 并行副本** | 官方 `StorageReplicatedMergeTree.cpp:6252-6355`、`Planner/findParallelReplicasQuery.cpp:78` | 补齐 M4 早返回、custom key 告警和 `setCurrentComponent` 后完全对齐 RMT |
| **F 备份恢复** | 官方 `StorageReplicatedMergeTree.cpp:11857-12042`、`MergeTreeData.cpp:8876-9310`、`IRestoreCoordination`、`BackupCoordinationReplicatedTables`、`RestorerFromBackup.cpp:881-893` | 按 M5/M6 补齐 `post_collecting_task`、变更备份、Keeper 非空检查、`<表>/columns` 读取与真实 `attachRestoredParts` 发布协议后完全接续官方 |

---

## 三、对 5 个特别问题（a–e）的明确判断

### (a) A 孤儿复制对象回收方案是否成立、有无更贴近官方的落法？
- **当前计划稿不成立（存在 M1 活对象误删与 `_transactions` 冲突），按 M1 修正后成立。**
- 官方开源代码里 `_transactions` 是本项目的【推断】产物（非官方公开结构），现有 `_transactions` 的语义是“提交成功才创建、空值证明、后台只 `exists`+删”，而复制记录语义正好相反（拷贝前创建、提交成功时删除、失败留存需入 `dead`）。最贴合既有盘层设计（设计 4.3/4.6）的落法是：**独立放 `_blob_manager/pending_copies/<ServerUUID>/<盘名>/<id>`**（与 `_blob_manager/dead`、`_blob_manager/refcount` 同层），先写记录再拷 S3，提交 multi 与回收 multi 通过 **`CheckStat(记录) + Remove(记录)`** 原子互斥，回收端在同一 multi 内直接追加 `addEnqueueRequests` 入 `_blob_manager/dead` 交现有 `BlobKillerThread` 删 S3，无需文件树全扫。

### (b) B 共享 shadow 保护：两条路线对比与依据
- **强烈推荐路线 1（`DataPartStorageOnDiskFull::freeze` `#if CLICKHOUSE_CLOUD` 覆盖，传单事务给 `DataPartStorageOnDiskBase::freeze` / `Backup()`）。**
- **依据**：
  1. 路线 2（盘层 `removeSharedRecursive` 保护）**实际上走不通**：`MetadataStorageFromKeeper` 的 `supportZeroCopyReplication() == false`，官方 `src/Storages/MergeTree/Backup.cpp:189-194` 调的是 **`dst_disk->removeRecursive(destination_path)`** 而非 `removeSharedRecursive`；而 `UNFREEZE`（`MergeTreeData.cpp:11809+`）也调 `removeRecursive` 删 `shadow/...`。在盘层按路径或调用栈魔改 `removeRecursive` 极脆且污染通用删除语义；
  2. 路线 1 直接复用官方 `DataPartStorageOnDiskBase::freeze`（`:545-588`）和 `Backup.cpp:163` 现成的 `if (disk_transaction)` 分支（天然无 `CleanupOnFail`），改动局限在已有 `#if CLICKHOUSE_CLOUD` 块的 `DataPartStorageOnDiskFull.{h,cpp}` 约 15 行；同时把每分片 FREEZE 从逐文件 N 次 multi 变成 1 次原子 multi，既消除了“失败删共享 shadow 目录”，又消除了半冻结残留。

### (c) C `convertTableEngineForCloud` / `allowPreserveEngine` 计划是否对？
- **不完整且有误，须按 M2、M3 修正**：
  - `cloud_mode_engine` 0–4 五档语义本身对得上 `Settings.cpp:6547-6555`，但漏了 **`cloud_mode` 开关**、`ATTACH`/临时表排除、`Distributed → Alias` 清空 `properties.columns`（`StorageAlias.cpp:591` 硬限制）以及前缀防重；
  - `allowPreserveEngine` 判据不对，必须按官方签名用 `context_` 解析显式 `disk`/`storage_policy` 是否真为远端盘，去掉不存在的 `remote` 参数说法；
  - 调用点应放在 `getTablePropertiesAndNormalizeCreateQuery`（而非等到 `doCreateTable`），且须顺带补齐设计 2.4 尚未落地的 `InterpreterCreateQuery.cpp:904, 2739, 3710`。

### (d) E 并行副本、F 备份恢复挂接是否完整、有无遗漏官方可照之处？
- **E 不完整**：遗漏了 `StorageSharedMergeTree::read()` 中 `select_sequential_consistency = 1` 必须早返回并传 `enable_parallel_reading = false`（照 `StorageReplicatedMergeTree.cpp:6269-6273, 6340`，见 M4）；新分析器 `Planner` 已通过 `supportsReplication()` 接通。
- **F 不完整**：遗漏了 4 处（见 M5、M6）：① `SharedMergeTreeSink::writeExistingPart` 并不存在，需设计真实的块号分配+目录碰撞+多格式提交发布逻辑；② `backupData` 漏 `post_collecting_task`、未完成变更备份（需用 `SharedMergeTreeMutationEntry::parse` 过滤 `is_killed`）及 `parts_loaded_once` 检查；③ `restoreDataFromBackup` 非空检查需看 Keeper 共享视图（且协调接口在 `IRestoreCoordination`）；④ `applyMetadataChangesToCreateQueryForBackup` 需同时读 `<表>/columns` 与 `<表>/metadata`。

### (e) 三个要用户定问题的推荐
1. **孤儿回收执行者**：推荐 **“服务器后台处理自己命名空间 + `shared-merge-tree-garbage-cleaner` 独立程序处理退役/跨机遗留，共用同一原子 multi 回收逻辑”**（前提按 M1 独立目录 `_blob_manager/pending_copies/` + 原子 `CheckStat+Remove+Enqueue` + 安全年龄下限），既不依赖运维即可自闭环，又让官方程序入口名副其实。
2. **B 的保护方式**：强烈推荐 **方案 1（`DataPartStorageOnDiskFull::freeze` `#if CLICKHOUSE_CLOUD` 覆盖传单事务，限定仅对 `MetadataStorageFromKeeper` 生效并按 M7 调整回调顺序）**；不推荐方案 2。
3. **C 的 `allowPreserveEngine` 判据**：**计划中给出的两个选项均不准确**，推荐按官方签名 `(ASTStorage &, ContextPtr)` 落实：**仅当 DDL 显式写了 `SETTINGS disk = ...` 或 `SETTINGS storage_policy = ...`（含内联 `disk(type = ...)`），且经 `context_` 查验对应盘/策略确为远端盘（`isRemote()` / `hasAnyRemoteDisk()`）时才保留原引擎**。
