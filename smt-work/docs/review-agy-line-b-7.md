# 乙线设计第七轮外审意见（核对第九稿第 19 节：BACKUP 改照 RMT 逻辑）

审阅对象：[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)（第九稿第 19 节、第 5.1 节、第 2.1 节）
对照代码（云树 `smt-cloud`）：
- [BackupCoordinationReplicatedTables.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Backups/BackupCoordinationReplicatedTables.cpp)
- [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageSharedMergeTree.cpp)（`checkTableCanBeShared`）
- [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeData.cpp)（`backupParts`）

---

## 总体结论

**大方向成立**：在共享存储上复用官方 `BackupCoordinationReplicatedTables` 走 RMT 逻辑整体正确，对象防回收论证（B3）严密，保留的 RESTORE 设计与本改动无冲突。

发现 **1 条小必须改**（`backupData` 取可见块缺 `switch_mutex` 与损坏标志检查，否则单副本备份可能撞进 3.6.2 切换中间态或备份损坏工作集），以及 **2 条建议**（拓宽限制 2 措辞覆盖并发 `REPLACE`、明确与官方 RMT 的唯一差异点）。

---

## 一、必须改

### M7-1. `backupData` 取可见块前必须先持 `switch_mutex`（共享锁）并检查“工作集损坏”标志

- **证据**：
  - 3.6.2 第 5 步（400 行）只给 `getStorageSnapshot`、快速计数与 `getCheckTaskList` 加了 `switch_mutex`（共享锁）与损坏标志检查，**漏了 `backupData`**；
  - 5.1 B0（503 行）照 SRMT C:1121-1175 直接取可见数据块，但 B5（508 行）却假设“一个服务的工作集只会是切换前或切换后”。
- **问题**：
  - 3.6.2 第 5 步是“先提交新块、再移除旧块”；若 `backupData` 不拿 `switch_mutex`（共享锁）直接调 `getVisibleDataPartsVector`，单台服务在 `REPLACE` 切换瞬间就能抓到“新旧混合”的块列表，且在表已封禁（工作集损坏）时仍可能把损坏工作集写进备份。
- **改法**：
  - 在 B0（及 3.6.2 第 5 步入口清单）补明：`backupData` 必须在持有 `switch_mutex`（共享锁）并确认表未处于“工作集损坏”状态时获取本服务的可见块集合（或通过已加锁的 `getStorageSnapshot` 获取）。

---

## 二、建议

### S7-1. 5.1 “已知限制 2”与 B5 措辞对齐，显式包含并发 `REPLACE PARTITION`
- **证据**：[BackupCoordinationReplicatedTables.cpp:40-138](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Backups/BackupCoordinationReplicatedTables.cpp#L40-L138) 的 `CoveredPartsFinder` 仅按 `part_info.contains` 去覆盖。`REPLACE PARTITION` 生成的是不与旧块重叠的新块号（`[N+1, N+k]` 不包含 `[0, N]`）。
- **说明**：在多副本 `BACKUP ON CLUSTER` 并发 `REPLACE PARTITION` 时，若副本 A 报新版 `[N+1, N+k]`、落后副本 B 报旧版 `[0, N]`，官方协调会把**新旧两版同时收进同一份备份**（这与官方 RMT 行为完全一致）。建议把“已知限制 2”的“已删分区”拓宽为“已删除/卸下/移出/被替换的旧数据（含并发 `REPLACE` 时可能新旧同现）”，避免读者按 B5 误解为多副本并发 `REPLACE` 也能去重。

### S7-2. 第 19 节“与官方 RMT 的差异”明写一条：长时断 Keeper 会话时对象可能被回收
- **对比 RMT**：RMT 本地盘独有一份文件，备份读盘中途断 Keeper 会话不影响读完本地旧块；共享存储上断会话后旧 pin 消失，若超过 `parts_kill_delay_period` 且旧块已被合并/删除，读 S3 会报对象不存在导致**备份失败**（B4 已论证：对象不可改、键不复用，绝不会静默写出坏数据）。这是唯一比 RMT 略弱的点，属于共享存储架构的合理代价，在文档里点明即可。

---

## 三、无问题（核查通过项）

1. **对象在读期间不被回收（B3）**：表强制有 UUID（`StorageSharedMergeTree.cpp:244`），`MergeTreeData::backupParts`（`MT:8882-8889, 8968-8976`）持有 `(storage, part)` 指针；协调指定某服务读的块正是该服务自己持有指针、本地 `grabOldParts` 不会回收、且 `/pins/<part_id>/<服务>-<会话>` 持续保护的块（含落后服务的旧块），在会话有效期内绝不会被转待删。
2. **同名块校验和与区间覆盖（B2、第 19 节“待核实 1”）**：共享存储上块号与 `part_id` 由 Keeper 唯一分配，且 `loadPartFromManifest` 始终按清单重建元数据并校验文件校验和，不会出现同名不同校验和或两副本交叉合并导致 `CoveredPartsFinder` 报错。
3. **保留的 RESTORE 机制与删节点清理**：`/table_uuid`、`args.is_restore_from_backup`、判空顺序、`/restore_lock`（`{restore_uuid, 首批 op_id}`）与自写恢复任务与 RMT 式 BACKUP 完全正交无冲突；2.1 节已干净删去 `/backups` 与运行令牌节点。
