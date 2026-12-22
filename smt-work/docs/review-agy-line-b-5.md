# 乙线设计第五轮外审意见（核对第六稿第 16 节改动）

审阅对象：[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)（第六稿第 16 节及对应正文更新）
对照代码（云树 `smt-cloud`）：
- [MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeData.cpp)（`getStorageSnapshot`）
- [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageSharedMergeTree.cpp)（`read`、`getCheckTaskList`）

---

## 总体结论

第 16 节的改动整体非常扎实（O4-1 恢复锁并入尾批与原子 `CHECK_STAT + remove`、O4-2 失败封读重建、O4-3 真实标记范围与分离确认状态、Q14 受控备份脚本及 A4-S1…S3 均无方向性问题）。

仅在 **O4-4（`/backups/<backup_uuid>` 持久节点 + 临时子节点 `alive`）** 中发现 **1 个必须改的具体 Keeper 非空删除 bug**，另附 **2 条落地细节建议**（其中 S5-1 点明 `switch_mutex` 必须落在 `getStorageSnapshot` 而非 `read()`，避免实现踩坑）。修完 M5-1 即可彻底定稿。

---

## 一、必须改

### M5-1. `/backups/<backup_uuid>` 的临时子节点 `alive` 在 `collected` 后未删除，会导致 7 天清理与旧运行替换直接报 `ZNOTEMPTY`

- **证据**：
  - 设计稿 2.1 节（76 行）：“不由 post 任务删……清理负责人只删：状态 `collected` 且超过 7 天的；状态 `collecting` 且采集者的临时子节点 `alive` 已消失、超过 1 天的”；
  - 5.1 节 B2（501 行）：“在一个多操作里建持久节点 `/backups/<backup_uuid>` 和采集者的临时子节点 `alive`……节点已在、运行身份不同（同一 `backup_uuid` 旧运行的残留）：一个多操作按版本删旧节点、建新节点”；
  - 5.1 节 B5（504 行）：“把节点状态按版本改成 `collected`……post 任务不删节点”。
- **具体触发顺序**：
  1. 采集者建持久节点 `/backups/<backup_uuid>` 和归属本表长连接 Keeper 会话的临时子节点 `/backups/<backup_uuid>/alive`。
  2. 采集完成，B5 把父节点状态改成 `collected`，但**从未删除子节点 `alive`**。
  3. **触发路径 A（同 `backup_uuid` 新运行替换旧残留）**：前一次备份已完成（`collected`）但原采集者服务会话仍存活，`alive` 仍在；新运行按 B2 发多操作 `remove("/backups/<backup_uuid>", ver)` → Keeper 因父节点非空直接失败 **`ZNOTEMPTY`**！
  4. **触发路径 B（7 天定时清理）**：服务连续运行超过 7 天未重建 Keeper 会话，`alive` 仍在；清理负责人删 `collected` 满 7 天的 `/backups/<backup_uuid>` → 同样报 **`ZNOTEMPTY`**，节点永久清理不掉！
- **改法**：
  1. B5 中采集者把 `/backups/<backup_uuid>` 状态改写为 `collected` 时，在**同一个多操作里删除自己的 `/backups/<backup_uuid>/alive`**（`set(node, collected, ver)` + `remove(node/alive, -1)`）。
  2. 这样所有 `collected` 节点均为空节点，7 天清理与 B2 替换旧 `collected` 节点都不会撞 `ZNOTEMPTY`。
  3. 若 B2 遇到旧运行的 `collecting` 节点：多操作里加 `check_not_exists(node/alive)` + `remove(node, ver)` + 建新节点与新 `alive`；若 `alive` 仍在（旧采集者会话还活着），说明旧运行可能仍活跃或未断会话，直接拒绝复用该 `backup_uuid` 报错。

---

## 二、建议

### S5-1. 3.6.2 第 5 步的 `switch_mutex`（共享锁）必须覆写 `IStorage::getStorageSnapshot`，不能只加在 `read()` 里
- **证据**：核实 [MergeTreeData.cpp:13097-13125](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/MergeTree/MergeTreeData.cpp#L13097-L13125) 与 [StorageSharedMergeTree.cpp:1521-1563](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageSharedMergeTree.cpp#L1521-L1563)：ClickHouse 26.8 的 `SELECT` 是在规划阶段调虚函数 `getStorageSnapshot()` 抓取 `DataPartsVector` 快照，早于 `StorageSharedMergeTree::read()`！如果只在 `read()` 加 `switch_mutex`（共享），`getStorageSnapshot()` 仍可能在“新块已提交、旧块未移除”的瞬间拿到混合快照。
- **建议**：在 3.6.2 第 5 步明写：覆写 `getStorageSnapshot`（先取 `switch_mutex` 共享锁、检查“工作集损坏”标志，再调基类 `MergeTreeData::getStorageSnapshot`），并覆盖 `totalRows`、`totalBytes`、`totalRowsByPartitionPredicate`、`totalBytesUncompressed`、`getCheckTaskList`（`StorageSharedMergeTree.cpp:1574, 1585`）。

### S5-2. 5.2 节第 8 步补一句“本地恢复记录尚无 `czxid` 时”的后台释锁步骤
- **证据**：5.2 节第 4 步写本地恢复记录时只有 `{restore_uuid, 表代, 将用的会话号}`，尚未拿到 `czxid`；若第 6 步读锁失败、查询取消，或首批结果 `UNKNOWN_STATUS_OF_INSERT` 交由后台接手，恢复记录里仍缺 `czxid`。
- **建议**：第 8 步补写：当恢复记录里尚无 `czxid` 时，后台先 `tryGet("/restore_lock", val, &stat)` 核对 `val == restore_uuid && stat.ephemeralOwner == 记录的会话号`（及表代一致），再用读出的 `stat.czxid` 走同一个 `CHECK_STAT czxid + remove` 多操作。

---

## 三、无问题（第 16 节其余改动核查通过项）

1. **O4-1 恢复锁释放（5.2 节第 4、6、8 步）**：正常结束将 `remove /restore_lock` 并进最后一批提交事务（同带 `CHECK_STAT czxid`），异常与后台统一走 `CHECK_STAT czxid + remove` 单多操作，彻底消除“先读后按版本删”的 ABA 竞态；单批不建锁。
2. **O4-2 / O4-3 REPLACE 失败封读、真实范围与分离确认（3.6.2 第 5–7 步）**：改可见状态后任何抛错均在释放 `switch_mutex` 前封读并按 Keeper 重建工作集；每条真实标记各自登记范围（不登记 `[0, H]`）；区分“本地已切换”与“Keeper 已确认”；失败只清独占目录和新建占用，逻辑闭环。
3. **Q14 受控备份脚本（5.1.1 节）**：固定参与主机和分片、暂停变更备份集合的 DDL 至采集结束、逐主机执行 `SYSTEM SYNC DATABASE REPLICA` 并核对每分片每张表至少一个本地采集者、配第 6 节 22–24 项验收，与路线一约束完全吻合。
4. **S4-1…S4-3 采纳项**：2.3.1 K2/K3 的同表 move/replace 约束与句柄式登记、2.2 节恢复锁失败下标区间判定、3.6.2 第 5 步内存复核与切换连续持锁均已准确落地到正文。
