# 第 13 步（最后一步）代码审查 — 第 2 轮复审

- **审查对象**：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，基于 `ddbaab538` 未提交改动，16 个文件 `+1527/-103`）、报告 `docs/2026-12-19-step13-final-report.md` 第九节
- **结论**：**必须改**（**现有 M1–M5 改动全部合格、无新代码漏洞**；仅剩 M6 内联文件默认 `BACKUP` 阻断缺陷待用户批修 + M7 最终全量/`stateless` 验收门待补齐）

---

## 一、第 1 轮必须改项（M1–M5）与新增 `SYSTEM STOP FETCHES` 逐条核销

| 条目 | 核查结果 | 代码证据 |
|---|---|---|
| **M1（A 孤儿回收）** + openai A3/A4 | **已落实，无漏洞** | `KeeperBlobManager.cpp:80-110`（校验状态、`record_id`、`count <= data.size()/4`、非空键、`assertEOF`）；`KeeperBlobManager.cpp:625-626`（`in_flight_checker` 移到 `STATE_ABORTED` 判断之前）；`MetadataStorageFromKeeper.cpp:1370-1384`（先 `addInFlightCopyRecord` 再 `zk->create`，异常回滚）；`MetadataStorageFromKeeper.cpp:1412-1536`（三分 `Won/Terminal/Unknown`、核 `stat.czxid == copy_record_stat.czxid`、按记录内容 `record_objects` 删 S3、删成功后按 `(aborted_stat.version, aborted_stat.czxid)` CAS 移除记录） |
| **M2（C mode 3/4 保留显式远端盘的 `Replicated*`）** + openai C + S1 | **已落实，无漏洞** | `InterpreterCreateQuery.cpp:1113-1135`（`Shared*` 早返 → `mode >= 3 && allowPreserveEngine` 早返 → 再做 `Replicated*` / 普通 `*MergeTree` 改写）；`isRemoteInlineDisk` 未知类型/缺参数一律报 `BAD_ARGUMENTS` 不猜；`allowPreserveEngine` 校验 `Field::Types::String`；`Distributed → Alias` 空库兜底 `getCurrentDatabase()` |
| **M3（C 去掉提前 `generateRandomUUIDs()`）** | **已落实，无漏洞** | `InterpreterCreateQuery.cpp:1505-1535`（删除 `generateRandomUUIDs()`，仅对改写结果置 `has_uuid = true`；MV 内表使用独立 `TableProperties inner_properties` 不污染视图自身列定义；已补 `DatabaseReplicated(allow_explicit_uuid=0)` 与 `DatabaseOrdinary` 测试通过） |
| **M4（E `loadPartForDistributedRead` 引用泄漏 / `Busy` 退出 / `tryGet` 包裹）** | **已落实，无漏洞** | `SharedMergeTreePartsUpdater.cpp:920-972`（`switch_in` 在 `switchSharedParts` 后立即 `forgetLoaded({part})` 且非 `Active` 返回 `nullptr`；`for (;;)` 检查 `shutdown_called \|\| fetches_blocker.isCancelled()` 并设 60 秒上限）；`StorageSharedMergeTree.cpp:1901-1932`（整段包入 `try/catch` 返回 `nullptr`） |
| **M5（F 非空检查 fail-closed + 只读检查）** + openai F2 | **已落实，无漏洞** | `StorageSharedMergeTree.cpp:2622-2666`（仅 `ZNONODE` 视为空，其余 Keeper 错误直接抛出，无吞异常回退）；`SharedMergeTreePartitionCommands.cpp:674`（`attachSharedPart` 入口调 `assertWritable(*this)` 覆盖 ATTACH 与 RESTORE）；`StorageSharedMergeTree.cpp:2690-2693`（缺失临时目录抛 `CANNOT_RESTORE_TABLE`） |
| **新增 `SYSTEM STOP FETCHES`** | **实现干净，偏离已登记** | `StorageSharedMergeTree.cpp:1954-1955, 1970-1971` 与 `SharedMergeTreePartsUpdater.cpp:935, 1000`：`ActionLocks::PartsFetch` 挂到独立 `fetches_blocker`，仅停后台加载与副本缺块即时加载，`onActionLockRemove` 触发更新；同步 catch-up（激活/`SYNC REPLICA`/`select_sequential_consistency`）继续加载并已在 9.6 第 5 条诚实登记为相对 RMT 的【推断】偏离 |

---

## 二、M6（`blobs.list` 内联文件默认 `BACKUP` 失败）根因核实与修法评价

1. **根因核实：完全成立（更正我方第 1 轮对 `DiskObjectStorage.cpp:859` 的误判）**
   - 核对官方 `src/Backups/BackupEntryWithChecksumCalculation.cpp:89-128, 273-314`：
     - 当 `size > 0` 且文件无预计算校验和（如 `columns_substreams.txt`）时，`chooseChecksumCalculationMethod()` 调 `canCalculateChecksumFromRemotePath()`（`:125-128`），在默认 `allow_checksums_from_remote_paths = 1` 且 Keeper 盘 `areBlobPathsRandom() == true` 时选中 `FromRemotePath`；
     - `calculateChecksumFromRemotePath()`（`:299`）调 `getDisk()->getStorageObjects(getFilePath())`；内联文件没有 S3 对象，返回空列表（总长 `0`），`:305-314` 立即抛 `UNEXPECTED_END_OF_FILE: "Size of file ... decreased (113 -> 0)"`。
2. **两种修法对比与明确推荐**：
   - **强烈推荐修法一（改官方 `src/Backups/BackupEntryWithChecksumCalculation.cpp`，约 3–4 行 `#if CLICKHOUSE_CLOUD`），但须收紧条件**：
     - **关键注意点**：**不要**按“对象总长不等于文件长（`getTotalSize != size`）”一概退回 `FromReading`——若普通 S3 文件真的发生了截断/损坏（对象非空但总长小于 `size`），`:311` 必须继续报 `UNEXPECTED_END_OF_FILE`，不能被静默吞掉！
     - **精准写法**：在 `chooseChecksumCalculationMethod()`（或 `canCalculateChecksumFromRemotePath()`，已知此处 `size > 0`）中仅当 **`stored_objects.empty()`**（即内联文件，无任何远端对象，最好再配合 `getDisk()->getMetadataStorage()->supportsInlineData()`）时退回 `FromReading`：
       ```cpp
       #if CLICKHOUSE_CLOUD
           /// Inline files on a Keeper disk have no remote objects; calculate their checksum by reading from metadata.
           if (getDisk()->getStorageObjects(getFilePath()).empty())
               return false;
       #endif
       ```
     - **优势**：① 对所有非内联大文件保持零 S3 GET 的 `FromRemotePath` 快路径；② 内联文件走 `FromReading` 直接读内存元数据，同样零 S3 GET；③ 一并修复普通 `MergeTree` 跑在 `s3_with_keeper` 盘上的内联备份；④ 保留了真截断文件的 `UNEXPECTED_END_OF_FILE` 保护。
   - **不推荐备选（表层 `backupData` 对开内联的表关 `allow_checksums_from_remote_paths`）**：
     - 会把整张表所有无预计算校验和的非内联大文件也强迫从 S3 重读算校验和，性能退化且无法覆盖非 SMT 表，还需拷贝篡改 `const BackupSettings &`。
3. **阻断结论**：同意报告将此项定性为**阻断级已知缺陷**——待用户批准上述 3–4 行精准修复后落地，并在 `step13_backup_restore_test.sh` 第 7 节补一条**默认设置（`allow_checksums_from_remote_paths = 1`）**下内联 `blobs.list` 表的 `BACKUP`/`RESTORE` 断言。

---

## 三、官方做法接续核查与收尾剩余项

- **官方文件改动**：当前仍严格限定在已认可的 5 个官方文件（`DataPartStorageOnDiskFull.{h,cpp}`、`InterpreterCreateQuery.cpp`、`MergeTreeData.h`、`ReadFromMergeTree.cpp`），无越界改动，无新增自造协议；若批准 M6 精准修法，将增加 `BackupEntryWithChecksumCalculation.cpp` 约 4 行 `#if CLICKHOUSE_CLOUD`。
- **第 12 步测试偶发提示（非阻断建议）**：报告 9.5 提到 `step12_test.sh` 第 14 节一次因 `s2` 在 `Backup.cpp:145` 报 `DIRECTORY_ALREADY_EXISTS` 失败——属时序差异而非本轮回归，后续可在 `step12_test.sh` 第 14 节把 `DIRECTORY_ALREADY_EXISTS` 一并纳入合法失败码。
- **距离最终放行仅剩 2 项**：
  1. **M6**：按上述精准条件（`stored_objects.empty()`）修 `BackupEntryWithChecksumCalculation.cpp` 并验默认设置内联 `BACKUP`/`RESTORE`；
  2. **M7**：补齐最终全量 `run_all.sh` 与偏离 12 的官方 `stateless` 全量跑测及分类清单。
