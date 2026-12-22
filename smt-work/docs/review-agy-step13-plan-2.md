# 第 13 步实施计划审查 — 第 2 轮复审

- **审查对象**：`/home/ham/work-clickhouse-smt/docs/2026-12-19-step13-final-report.md` 第一至三节，对照 `ClickHouse-official` HEAD `ddbaab538`
- **结论**：**必须改**（计划已有大幅收敛，但 E.4、A.2/A.5、F.2 仍有 3 处落地即撞墙的结构/逻辑问题，须修正后再动代码）

---

## 一、逻辑漏洞与边界（必须改 M1–M3）

### M1. E.4（`make_distributed_plan`）：错把“副本缺块即时加载”塞进无状态工人 `ReadFromMergeTreeAtWorker`
- **位置**：计划 E.4（第 53–59 行）；对照官方 `ReadFromMergeTreeAtWorker.h:13-26`、`makeDistributed.cpp:1498-1538`、`ReadFromMergeTree.cpp:2414-2429, 4949-5007, 6570-6585, 6626`
- **问题**：
  1. **角色完全错位**：官方 `ReadFromMergeTreeAtWorker` 是给**无状态计算节点**用的（没有 `DatabaseCatalog`、没有 `StorageSharedMergeTree`、没有 `SharedMergeTreePartsUpdater`，依赖协调者序列化表元数据与分片对象直接读 S3，见 `QueryPlanOptimizationSettings.h:133` 与 `ReadFromMergeTreeAtWorker.h:13`）。而且该类目前既无 `serialize`/`deserialize`，也没有注册进 `QueryPlanStepRegistry`。
  2. **重复造轮子**：开源 26.8 对**完整 SMT 副本**的 `make_distributed_plan = 1` 路径**已经完整可用**（`makeDistributed.cpp:1520-1537` → `ReadFromMergeTree::serialize/deserialize` → `ReadFromMergeTree.cpp:4987-5007` 非 FINAL 及 `:2414-2429` FINAL），它天然支持 FINAL、PREWHERE、SAMPLE 与分桶 mark 切片，唯一缺口是在落后副本找不到协调者指定的分片名时直接抛 `NO_SUCH_DATA_PART`（`:4999`、`:2422`）。若把 `ReadFromMergeTreeAtWorker` 强行实现成查本机 `StorageSharedMergeTree` + 调 `SharedMergeTreePartsUpdater::loadPart`，既造了一个“伪无状态 worker”，又重复写一整套读计划序列化与过滤逻辑。
  3. **官方现存坑需顺手堵上**：`ReadFromMergeTree.cpp:6577-6579` 在 `CLICKHOUSE_CLOUD` 下见到 `data.isSharedStorage() && !distributed_plan_prefer_replicas_over_workers` 就放行 `deferred_row_level_filter || deferred_prewhere_info`（以为会走 `ReadFromMergeTreeAtWorker`），当 `canCreateFrom()` 为 `false` 回退到副本路径时会在 `:6626` 抛 `NOT_IMPLEMENTED`/错误。
- **改法**：
  1. 完整 SMT 副本的 `make_distributed_plan` 缺块即时加载直接接在官方现有的 `ReadFromMergeTree` 副本路径上：在 `MergeTreeData` 增加最小 `#if CLICKHOUSE_CLOUD` 虚钩子（如 `tryLoadMissingPartForDistributedRead(const String & part_name)`），在 `ReadFromMergeTree.cpp:4998`（非 FINAL）和 `:2421`（FINAL）缺块时调用；`StorageSharedMergeTree` 覆盖该钩子，读 Keeper `parts/<p>/<name>` 并经 `SharedMergeTreePartsUpdater::loadPart` + `FetchGuard` 即时加载，找不到/已过期仍抛 `NO_SUCH_DATA_PART`。
  2. 保持 `ReadFromMergeTreeAtWorker::canCreateFrom() = false`，并在 `ReadFromMergeTree.cpp:6577` 补条件 `&& ReadFromMergeTreeAtWorker::canCreateFrom(*this)` 防止误放行 deferred FINAL；同时在第三节明确登记“无状态计算节点（无 catalog 读表）未实现”。

### M2. A.2 / A.5（孤儿复制对象回收）：盘层跨层耦合表元数据，且与 A.4 原子互斥自相矛盾
- **位置**：计划 A.2、A.4、A.5（第 26–31 行）；对照 `MetadataStorageFromKeeper.cpp:1274-1312`
- **问题**：
  1. **盘层拿不到表层状态**：A.2 要求在 `pending_copies` 记录里写“表根 `metadata` czxid + 目标分片 Keeper 路径”，A.5 要求“同时确认目标分片没发布、盘事务没提交才入死对象队列”。但 `MetadataStorageFromKeeper` 是**盘层**，根本不知道表根 `metadata` czxid；在 `copyObjects()` 时目标目录只是 `tmp_mut_*`/`tmp_merge_*`（最终分片名可能要到提交时才定，甚至 `FREEZE` 写 `shadow/...` 根本没有表 `parts/<p>/<name>` 记录）；且 `tryCommit()`（合并/变更/REPLACE/MOVE）本来就不写 `_transactions` 证明，没有独立的“盘事务提交证明”可查。
  2. **与 A.4 重复且引入漏洞**：既然 A.4 已规定**提交 multi（`commit()` 与 `tryCommit()` 均适用）和回收 multi 都带 `CheckStat(copy_record, version, czxid) + Remove(copy_record)`**，这条记录在 Keeper 里本身就是线性一致、充要的互斥锁与终局证明：
     - 提交先赢 → `copy_record` 已删 → 回收 `CheckStat` 报 `ZNONODE`，绝不入 `dead`；
     - 回收先赢 → `copy_record` 已删且对象同笔入 `dead` → 提交 `CheckStat` 报 `ZNONODE`，绝不发布对象引用。
- **改法**：
  1. 简化 `pending_copies/<ServerUUID>/<盘名编码>/<id>` 为纯粹的盘层记录（格式版本 + 盘名 + 记录 ID + `(key, size)` 列表），彻底去掉对表 `metadata` czxid、目标分片发布检查和 `_transactions` 的跨层依赖；
  2. 明确 `commit()` 与 `tryCommit()` 只要事务含 `copy_record` 就无条件在提交 multi 里附带 `CheckStat(copy_record, version, czxid) + Remove(copy_record)`；
  3. 明确 `dropCopiedObjects()` 的删除顺序：**先调 S3 `removeObjectsIfExist(copied_objects)`，仅在成功后再 `tryRemove(copy_record, version)`**（若 S3 删除失败，保留记录交给回收器入 `dead`，不能先删记录丢追踪）；
  4. 同进程用独立 `in_flight_copy_records` 集合 + 安全年龄下限保护活跃慢拷贝；未知结果退场后，记录不再属于活跃拷贝，过安全年龄下限（≥ `max(old_transactions_delay_sec, 2 * session_timeout)`）后由原子互斥收尾即可。

### M3. F.2（`attachRestoredParts`）：不能直接复用 `SharedMergeTreeSink::commitPart`，必抛 `LOGICAL_ERROR` 且有 `TemporaryFileOnDisk` 误删风险
- **位置**：计划 F.2（第 63 行）；对照 `MergeTreeData.cpp:9062-9096, 9186-9243`、`SharedMergeTreeSink.cpp:695-755`、`DataPartStorageOnDiskFull.cpp:266`
- **问题**：
  1. **事务模型不匹配**：`MergeTreeData::restorePartFromBackup`（`:9186-9213`）直接调用 `disk->createDirectories(temp_part_dir)` 与 `backup->copyFileToDisk(...)` 把文件写入共享盘，落出来的 `tmp_restore_<part>-<rand>` 是**已提交目录**，`part->getDataPartStorage().hasActiveTransaction() == false`。而 `SharedMergeTreeSink::commitPart` 调的是 `part->getDataPartStorage().tryCommitTransaction(options)`，在 `DataPartStorageOnDiskFull.cpp:266` 会直接抛 **`LOGICAL_ERROR: "There is no uncommitted transaction"`**！
  2. **`TemporaryFileOnDisk` 在结果未知时会误删已发布分片**：`MergeTreeData::RestoredPartsHolder`（`:9068, 9094`）为每个 `tmp_restore_*` 持有 `TemporaryFileOnDisk`，若 `attachRestoredParts` 在结果未知时抛异常，`~TemporaryFileOnDisk()` 会删 `tmp_restore_*`（已改名则没事，但若未改名或重试重命名失败须确保不破坏已发布目录）。
- **改法**：不要强套 `SharedMergeTreeSink::commitPart`，改为复用 `SharedMergeTreePartitionCommands.cpp` 的 `ATTACH`（从已提交共享目录发布）模式：每分片在 `block_numbers/<p>` 分配新块号 → `freeDirectoryName` 解目录碰撞 → 新建盘事务 `disk->createTransaction()`，单笔 multi 执行 `tx->moveDirectory(tmp_restore_dir, final_part_dir)` + `Create(parts/<p>/<new_name>)` + 通知 `Set` + 删块锁 + 记忆 ID 写桶（结果未知按记忆 ID 栅栏核实，确认提交则补加载并放行）。

---

## 二、重点回答用户：第三节 8 条清单逐条裁定 + 补漏

### 2.1 对第三节 8 条清单的逐条判断

| # | 计划第三节条目 | 判断 | 说明 |
|---|---|---|---|
| 1 | A 孤儿回收协议无官方痕迹【推断】 | **可接受（按 M2 修正后）** | 官方仅有入口名 `programs/main.cpp:105, 189`；按 M2 去掉跨层表元数据依赖，纯盘层 `pending_copies` + 原子 multi 互斥最简洁稳妥 |
| 2 | A 覆盖范围比官方窄（只盖跨格式 `copyObjects`） | **可接受，须正式登记偏离** | 官方 `shared-merge-tree-garbage-cleaner` 面向全桶 S3 孤儿（含普通 `INSERT`/`MERGE` 中途 `kill -9` 未登记对象）；须登记为已知能力边界，不对外宣称全桶 S3 GC 已闭合 |
| 3 | B `DataPartStorageOnDiskFull::freeze` 覆盖 | **可接受（用户已批）** | 直接复用官方 `ClonePartParams.external_transaction` 与 `Backup.cpp:163` 无 `CleanupOnFail` 分支，~15 行，比改盘层通用删除干净得多 |
| 4 | C `convertTableEngineForCloud` / `allowPreserveEngine` | **可接受（用户已定）** | 对齐官方声明 `InterpreterCreateQuery.h:152, 221` 与 `Settings.cpp:6542-6559` 语义，按第 1 轮修正落实即可 |
| 5 | C 的 3 处挂接（`:904`/`:2739`/`:3710`） | **必须补，完全可接受** | 总设计稿 2.4 既定补回项，且 `InterpreterCreateQuery.cpp:1432, 1918` 官方/既有代码已用同风格识别 `Shared` |
| 6 | E `make_distributed_plan` 缺块加载挂 `ReadFromMergeTreeAtWorker` | **必须改回官方路径（见 M1）** | 副本缺块加载应挂官方已有 `ReadFromMergeTree` 副本路径（`:4998`/`:2421`），不应把无状态工人 `ReadFromMergeTreeAtWorker` 魔改成有状态副本实现 |
| 7 | F 备份/恢复 | **方向可接受（按 M3 改 F.2）** | 照 RMT 公开接口接续合理；另确认官方 RMT `restoreDataFromBackup` 也不恢复 `mutations/`（`MergeTreeData.cpp:9116`），故不恢复变更不算偏离 |
| 8 | 官方文件改动清单 | **随 M1 同步更新** | 改动清单应调整为：`DataPartStorageOnDiskFull.{h,cpp}`（B）、`InterpreterCreateQuery.cpp`（C）、`MergeTreeData.h` + `ReadFromMergeTree.cpp`（E 副本缺块钩子 + `:6577` 修复）；不再改动 `ReadFromMergeTreeAtWorker.{h,cpp}` |

### 2.2 第三节遗漏的“没有照官方做 / 偏离官方”清单（请补记给用户）

除 `make_distributed_plan` 与第三节已列 8 条外，还有 **4 处** 未照官方做或尚未收尾的偏离，第三节漏列，应补进清单让用户有完整账本：

1. **无状态计算节点读表（`ReadFromMergeTreeAtWorker`）仍未实现**：
   - 即便按 M1 补齐了完整 SMT 副本的 `make_distributed_plan` 缺块即时加载，真正脱离 `DatabaseCatalog`、由协调者序列化分片直接读 S3 的无状态计算节点（`ReadFromMergeTreeAtWorker`）仍为 `canCreateFrom() = false` 桩（对应总设计 5.15“无状态工人线”），应单列为明确偏离/后续线。
2. **轻量快照备份（Lightweight Snapshot Backup）未实现**：
   - 仓库 `src/Backups/BackupLightweightSnapshot.cpp` 仍为 `NOT_IMPLEMENTED` 桩（只做了普通 S3 拷贝式 `BACKUP`/`RESTORE`，未做共享盘零拷贝轻量快照备份与按快照挂载恢复；对应总设计 5.14“快照线”），作为最后一步应明确记入偏离表。
3. **Packed 分片存储（`DataPartStorageOnDiskPacked`）在 SMT 下整体不支持**：
   - 第 7 步起 SMT 对 Packed 分片一直拒绝，本步 B 的 `freeze` 单事务保护也只覆盖了 `DataPartStorageOnDiskFull`。虽默认 `min_*_for_full_part_storage = 0`（不使用 Packed），但官方 Cloud 是支持的，需记入偏离清单。
4. **设计 11 / 12.2 原定在第 13 步收尾的“官方 `stateless` 全量测试 + 前序已登记偏离汇总”未列入本步清单**：
   - 总设计稿第 11 节第 13 行与第 12.2 节要求第 13 步跑官方 `stateless` 全量（`SharedEngineReplacer` + `no-shared-merge-tree` 失败分类清单），当前计划测试节仅列了 6 个自写 `step13-*` 脚本；
   - 另前序步骤已登记的 2 处小偏离（第 10 步 `mutations_sync=2/3` 跨副本失败不传播【推断】、第 11 步方式 B 变更弹性借用配额未做）与第 12 步 `FREEZE` 失败后 `Backup.cpp` 非同名异常清理边界，建议在“最后一步报告”中汇总为一份完整偏离总表。

---

## 三、官方做法接续 vs 自造小结

- 本轮修正后，**B、C、D、F**（修正 M3 后）已高度贴近官方挂接点，无不必要自造；
- **E** 按 M1 改回官方 `ReadFromMergeTree` 副本路径后，能避免自造一个违背官方架构语义的“伪无状态 `ReadFromMergeTreeAtWorker`”，并顺手修复官方 `:6577` 与 `:6626` 的冲突；
- **A** 按 M2 去掉盘层跨表依赖后，完全自洽于盘层 `_blob_manager/` 体系且保持与 `_transactions` 隔离。

请按 **M1、M2、M3** 修订计划并补全第三节偏离账本后即可进入代码实施。
