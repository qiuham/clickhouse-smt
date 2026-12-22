# 第 13 步（最后一步）代码审查 — 第 1 轮

- **审查对象**：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，基于 `ddbaab538` 未提交改动，16 个文件）、报告 `docs/2026-12-19-step13-final-report.md` 第六至八节、测试脚本 `test/step13-*/`
- **结论**：**必须改**

---

## 一、逻辑漏洞、边界与并发

### 必须改（M1–M7）

#### M1. A（孤儿回收）：`parsePendingCopyRecord` 越界 `reserve` OOM + `in_flight`/版本删记录时序漏洞
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.cpp:83-98, 610-620`；`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:1369-1375, 1401-1459`
- **问题**：
  1. **反序列化 OOM 风险**：`parsePendingCopyRecord()`（`KeeperBlobManager.cpp:83-87`）读入未校验的 `count` 后直接 `record.objects.reserve(count)`，且末尾未检查 `in.eof()`；异常节点可触发巨量分配/OOM（与第 12 步 M3 同类问题）。
  2. **注册 `in_flight` 滞后**：`writePendingCopyRecord()`（`MetadataStorageFromKeeper.cpp:1369-1374`）在 `zk->create(path, ...)` 与 `zk->exists()` **之后**才调用 `storage.addInFlightCopyRecord(path)`；若在建节点后、登记前后台清理恰好扫过（低 `min_age`），新记录不在保护集合内。
  3. **第 4 轮提醒 #2 未完全落实 + 无版本删记录**：
     - `KeeperBlobManager.cpp:612-620` 将 `in_flight_checker` 放在 `if (record.state != PendingCopyRecord::STATE_ABORTED)` 内部，导致对 `aborted` 记录不检查 `in_flight`——当本进程 `dropCopiedObjects()` 正执行 `removeObjectsIfExist`（`:1438`）时，同进程后台 `cleanupPendingCopies()` 会并发消费该 `aborted` 记录并重复入 `dead`；
     - `dropCopiedObjects()`（`:1404`）未核验 `stat.czxid == copy_record_stat.czxid`，且第 1453 行 `tryRemove(copy_record_path)` 未带版本（应传 `stat.version + 1`）。
- **改法**：`parsePendingCopyRecord` 在 `reserve` 前校验 `count <= data.size()` 并在末尾校验 `in.eof()`；`addInFlightCopyRecord(path)` 提到 `zk->create()` 之前（抛错时 `forget`）；`reclaimTerminalPendingCopyRecords` 将 `in_flight_checker` 移到 `STATE_ABORTED` 分支之前；`dropCopiedObjects` 校验 `stat.czxid == copy_record_stat.czxid` 并改用 `tryRemove(copy_record_path, stat.version + 1)`。

#### M2. C（`convertTableEngineForCloud`）：模式 3/4 误改带显式远端盘的 `Replicated*MergeTree`
- **位置**：`src/Interpreters/InterpreterCreateQuery.cpp:1082-1098`
- **问题**：
  - 当前 `if (startsWith(engine.name, "Replicated"))`（`:1082`）位于 `if (to_shared && cloud_mode_engine >= 3 && allowPreserveEngine(...))`（`:1097`）之前。
  - 当 `cloud_mode = 1, cloud_mode_engine = 3`（或 `4`）且用户显式写 `CREATE TABLE ... ENGINE = ReplicatedMergeTree ... SETTINGS disk = '<remote_disk>'` 时，代码直接进入 `:1082` 把引擎强转成 `SharedMergeTree` 并执行 `strip_disk_and_policy()` 剥掉远端盘设置，违背官方 `Settings.cpp:6553`（`except when explicitly passed remote disk is specified`）。
- **改法**：将 `if (startsWith(engine.name, "Shared")) return;` 提到最前，再紧接 `if (to_shared && cloud_mode_engine >= 3 && allowPreserveEngine(table_engine, getContext())) return;`，最后再做 `Replicated*` / 普通 `*MergeTree` 转换。

#### M3. C（`getTablePropertiesAndNormalizeCreateQuery`）：无条件 `create.generateRandomUUIDs()` 破坏 `DatabaseReplicated` 与非 Atomic 库
- **位置**：`src/Interpreters/InterpreterCreateQuery.cpp:1483-1489`；对照 `:2069-2094, :2102-2133`、`src/Storages/TableZnodeInfo.cpp:137`
- **问题**：
  1. 在 `assertOrSetUUID()` 之前调用 `create.generateRandomUUIDs()`（`:1487`），导致：
     - 在 `DatabaseReplicated` 默认 `database_replicated_allow_explicit_uuid = 0` 下，`:2069-2075` 看到 `create.uuid != UUIDHelpers::Nil` 直接抛 **`BAD_ARGUMENTS: "It's not allowed to explicitly specify UUIDs for tables in Replicated databases"`**；
     - 在 `Ordinary` / `Memory` 库中，`:2124-2133` 看到 `create.uuid != UUIDHelpers::Nil` 直接抛 **`INCORRECT_QUERY: "Table UUID specified, but engine of database ... is not Atomic"`**；
     - 在 `Atomic` 库中，`:2120` 本就会自动调用 `create.generateRandomUUIDs()`，无需提前生成。
  2. 对 `CREATE MATERIALIZED VIEW ... ENGINE = MergeTree`（无 `TO`），`create.storage` 为空而引擎在 `create.targets->getInnerEngines()`，`:1483` 漏判了内表引擎。
- **改法**：删除第 1487 行的 `create.generateRandomUUIDs();`；只需检查 `create.storage` 及 `create.targets->getInnerEngines()` 若存在改写后的 `Replicated*`/`Shared*` 引擎，置 `create.has_uuid = true`（`assertOrSetUUID()` 第 2124 行检查的是 `create.uuid != Nil` 而非 `create.has_uuid`，`Atomic` 库会在 `:2120` 补 UUID 且 `TableZnodeInfo.cpp:137` 认 `query.has_uuid`，`DatabaseReplicated` 走 `is_replicated_database`，`Ordinary` 库不报错）。

#### M4. E（`loadPartForDistributedRead`）：未调 `forgetLoaded` 造成分片强引用泄漏、卡死 `OutdatedPartsQuorumThread` + 缺退出/异常保护
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.cpp:906-961`、`src/Storages/StorageSharedMergeTree.cpp:1899-1929`
- **问题**：
  1. **严重引用泄漏**：`loadPartForDistributedRead` 在 `Owner` 分支（`:923-930`）通过 `acquired.guard->finish(loaded)` 将 `loaded` 写入 `fetches[name].part`，调用 `storage.switchSharedParts(to_add, {})` 后**从未调用 `forgetLoaded({part})`**（`Loaded` 分支 `:933-940` 同理）。`fetches[name]` 持续持有该分片的额外 `shared_ptr`（在 `STOP VIRTUAL PARTS UPDATE` 或下一次 `makePlan` 清理前一直不释放），使 `isSharedPtrUnique()`（`StorageSharedMergeTree.cpp:1181`）恒为 `false`，直接卡死 `OutdatedPartsQuorumThread` 的分片回收！
  2. **`Busy` 无限循环无取消/停机检查**：`:917-958` 的 `for (;;)` 在 `Busy` 时只 `wait_for(1s)` 后 `continue`，未检查 `stopped` / 表关机或等待上限。
  3. **`tryLoadMissingPartForDistributedRead` 漏包 Keeper 异常**：`StorageSharedMergeTree.cpp:1914` 的 `getZooKeeper()->tryGet(...)` 在 `try { ... } catch (...)`（`:1919`）之外，若本副本临时只读或 Keeper 断连，异常直接逃逸而不是返回 `nullptr` 报可重试的 `NO_SUCH_DATA_PART`。
- **改法**：`Owner` 和 `Loaded` 分支在 `switchSharedParts` 之后立即调用 `forgetLoaded({part})`；`Busy` 循环检测 `stopped`（或 `blocker.isCancelled()`）后返回 `nullptr`；将 `StorageSharedMergeTree.cpp:1905-1921` 整段纳入 `try/catch` 返回 `nullptr`。

#### M5. F（`restoreDataFromBackup` / `attachRestoredParts`）：非空检查吞 Keeper 异常（fail-open）+ 恢复入口漏检只读
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:2623-2653, 2662-2695`
- **问题**：
  1. `restoreDataFromBackup`（`:2623-2652`）在 `allow_non_empty_tables = 0` 下查询 Keeper `parts/*` 时，`:2627`/`:2632` 将所有非 `ZOK` 错误（含 `ZOPERATIONTIMEOUT`/`ZCONNECTIONLOSS`，不只是 `ZNONODE`）静默视为空，且 `:2648-2652` 的 `catch (...)` 吞掉异常回退到本机 `!getTotalActiveSizeInBytes()`。在新建或落后副本上，Keeper 抖动会导致**非空表保护失效，错误覆盖/追加数据**。
  2. `attachRestoredParts`（`:2662`）未调用 `assertWritable(*this)`（原 `attachPartition` 在入口检查，但抽出的 `attachSharedPart` 没有），只读副本恢复时无法给出标准 `TABLE_IS_READ_ONLY` 错误。
- **改法**：`restoreDataFromBackup` 仅把 `Coordination::Error::ZNONODE` 视为空，其余 Keeper 错误与异常直接向上抛出（fail-closed）；在 `attachRestoredParts`（或 `attachSharedPart`）入口补 `assertWritable(*this)`。

#### M6. F（`blobs.list` 内联文件 `BACKUP` 失败）：Cloud 默认模式下 `BACKUP` 直接报错，已定位官方 2 行根因
- **位置**：报告第八节第 806 行；根因在 `src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:847-860`
- **问题**：报告第 806 行指出 `blobs.list` 开启内联阈值（`> 0`，Cloud 默认主力格式）时，`BACKUP` 读 `columns_substreams.txt` 等小文件返回 0 字节报 `UNEXPECTED_END_OF_FILE (size 113 -> 0)`。实查 `DiskObjectStorage.cpp:859`：
  ```cpp
  pipeline.setSource(std::move(creator), StoredObjects{StoredObject{}}, settings);
  ```
  此处 `StoredObject{}` 的 `bytes_size` 为 `0`，进入 `ReadPipeline::buildGatherStage`（`ReadBufferFromRemoteFSGather`）后被判定为空对象而立即 EOF。
- **改法**：`blobs.list` + 内联小文件是第 12 步交付的默认格式，不能在最后一步让 `BACKUP` 直接不可用。建议请用户批准对 `DiskObjectStorage.cpp:853-859` 做 2 行修复（保存 `const size_t inline_size = inline_data.size();` 并传 `StoredObjects{StoredObject{"", path, inline_size}}`），随后在 `step13_backup_restore_test.sh` 补齐 `inline > 0` 的 `blobs.list` 备份恢复测试（若用户拒绝动该文件，则须把此项升级为阻断级已知缺陷而非轻描淡写登记）。

#### M7. 测试与验收收尾缺口
- **位置**：`test/step13-cloud-engine/step13_cloud_engine_test.sh`、`docs/2026-12-19-step13-final-report.md`
- **问题**：
  1. 补测 M2（`cloud_mode_engine = 3` 下 `ReplicatedMergeTree` + 显式远端盘保留）与 M3（非 Atomic 库 / `DatabaseReplicated` 建表不报错）；
  2. 计划第三节第 12 条已定“官方 `stateless` 全量跑测与四类产出清单”以及最终全量 `run_all.sh` 结果须补入最终报告，本步才算真正收尾。

---

### 建议（S1–S4，不阻断放行）

- **S1. `InterpreterCreateQuery.cpp` 两处小加固**：
  - `allowPreserveEngine`（`:1126, :1132`）读取 `disk`/`storage_policy` 前先判断 `change.value.getType() == Field::Types::String`（避免非法类型如 `SETTINGS disk = 123` 抛 `BAD_GET`）；
  - `convertTableEngineForCloud` 的 `Distributed → Alias`（`:1050-1052`）在 `target_database.empty()` 取 `create.getDatabase()` 后，若仍为空应再兜底 `getContext()->getCurrentDatabase()`。
- **S2. `SharedMergeTreeGarbageCleaner.cpp`**：执行扫描前可按需确认 `_blob_manager/dead` 存在（或调用 `blob_manager.createNodes(*zookeeper)`），避免在从未启动过服务器的空盘上 `tryReclaimPendingCopyRecord` 静默返回 `false`。
- **S3. `step13_backup_restore_test.sh` 补两条低成本用例**：① `KILL MUTATION` / 未完成变更后的 `BACKUP`（验证 `SharedMergeTreeMutationEntry::parse` 过滤 `is_killed` 路径）；② 篡改本地/对象备份中一个 `.bin` 文件验证 `restore_broken_parts_as_detached = 1` 落共享 `detached/`。
- **S4. `B`（`DataPartStorageOnDiskFull::freeze`）核销**：实现完整落实了计划 M7 与全部 6 条边界（限定 `MetadataStorageType::Keeper` + `dynamic_cast<MetadataStorageFromKeeper*>`、不重复包已有 `external_transaction`、传空回调给基类、`tx->commit()` 失败只 `tx->undo()`、成功后才调 `save_metadata_callback`、不动 `freezeRemote`），代码非常干净，无问题。

---

## 二、官方做法接续 vs 自造核查 & 第八节未覆盖项逐条裁定

### 2.1 官方文件改动核对
`git status` 核实当前仅修改了计划认可清单内的 **5 个官方文件**，全部包裹在 `#if CLICKHOUSE_CLOUD` 块中，未越界修改 `DiskObjectStorageTransaction`、`Backup.cpp` 或 `ReadFromMergeTreeAtWorker`：
1. `src/Storages/MergeTree/DataPartStorageOnDiskFull.{h,cpp}`（B，用户已批，~60 行）；
2. `src/Interpreters/InterpreterCreateQuery.cpp`（C 实现 + 设计 2.4 三处挂接，258 行）；
3. `src/Storages/MergeTree/MergeTreeData.h`（E 虚钩子，9 行）；
4. `src/Processors/QueryPlan/ReadFromMergeTree.cpp`（E 两处缺块调用 + `:6606` 修复，32 行）。
（若用户批准 M6，将额外增加 `src/Disks/DiskObjectStorage/DiskObjectStorage.cpp` 约 2 行修复上游既有内联读缺陷。）

其余模块（A 的纯盘层 `pending_copies` + `garbage-cleaner` 入口、D 的 8 变体、E 的 `read()` 早返回/告警与 `PartsUpdater` 加载、F 的 `backupData`/`restoreDataFromBackup`/`attachSharedPart`/`applyMetadataChangesToCreateQueryForBackup`）均准确接续官方或既有架构，无不必要自造。

### 2.2 第八节 6 项“没覆盖的项”逐条判断

| # | 第八节未覆盖项 | 判断 | 理由 |
|---|---|---|---|
| 1 | `blobs.list` 内联文件（`inline > 0`）`BACKUP` 失败（0 字节 EOF） | **必须本步修并补测（M6）** | Cloud 默认开启内联，不修则默认配置下 `BACKUP` 直接不可用；根因已定位于 `DiskObjectStorage.cpp:859` 2 行代码 |
| 2 | `restore_broken_parts_as_detached = 1` 未单测 | **建议本步顺手补测（S3）** | 破坏单个备份文件即可构造，成本极低，能闭合基类 `renameToDetached` 在共享盘上的端到端验证 |
| 3 | `SYSTEM STOP FETCHES`（`ActionLocks::PartsFetch`）未挂接 | **可登记为已知偏离** | 非本步计划范围，且测试用 `SYSTEM STOP VIRTUAL PARTS UPDATE` 已等价覆盖落后副本场景 |
| 4 | custom key 无 `GROUP BY` 聚合返回两行 | **可登记（非本步回归）** | 属官方/RMT 同路径既有行为 |
| 5 | `attachPartition` 重试中途源目录被吃改抛 `NO_SUCH_DATA_PART` | **可接受** | 仅影响并发双 `ATTACH PART <指定名>` 重试极窄窗口，语义更一致且 step7 111/0 全过 |
| 6 | 官方 `stateless` 全量与无状态工人 `ReadFromMergeTreeAtWorker` | **前者本步必补（M7），后者登记偏离 9** | 偏离 9 已由用户接受；偏离 12 的官方 `stateless` 全量及失败分类清单已列入本步验收门，须随最终全量结果一并补齐 |
