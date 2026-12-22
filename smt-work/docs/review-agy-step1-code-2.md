# 第 1 步代码第 2 轮复审报告（agy）

审阅对象：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/*`（6 文件）及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step1-disk-impl-report.md` 第六节（不含第 2 步正在写的 `src/Storages/...`）  
说明：只读审查，未改代码。

---

## 一、第 1 轮意见（A-M1–M6、A-S1–S5）逐条复核

| 项目 | 复核结果 | 核实位置 |
|---|---|---|
| A-M1（`decrementBlobRefCount` 缺 `CheckNotExists`） | **已改对** | `MetadataStorageFromKeeper.cpp:1045-1069, 1093-1094`（按对象净变化折算，`count <= 0` 设 `depended_on = true` 并发 `CheckNotExists`） |
| A-M2（`KeeperBlobManager` 锁前读批、写失败漏锁、虚报计数） | **已改对** | `KeeperBlobManager.cpp:173-207, 240-314`（建锁即登记、核 `ephemeralOwner`、锁下重读批、失败按 czxid+owner 释锁、`recorded` 仅计 `ZOK`） |
| A-M3（`moveFile`/`replaceFile` 同路径自毁） | **已改对** | `MetadataStorageFromKeeper.cpp:975-1006`（`moveFile` 目标存在报 `FILE_ALREADY_EXISTS`；`replaceFile` 同路径直接返回） |
| A-M4（缓存无淘汰 OOM） | **已改对** | `MetadataStorageFromKeeperCache.cpp:61-65, 102-106, 152-160, 74-75, 115-116`（读过期即删、后台清过期、节点/列表封顶、`generation` 挡旧读回填） |
| A-M5（`cleanupOldTransactions` 持锁做 Keeper RPC） | **已改对** | `MetadataStorageFromKeeper.cpp:303-308`（判完即放锁再删） |
| A-M6（`waitForTransactionOutcome` 未核父 `czxid`） | **已改对** | `MetadataStorageFromKeeper.cpp:165-168, 257-259, 1131`（启动记 `transactions_path_czxid`，提交和判定均核对） |
| A-S1–S5 | **已落实或说明合理** | Keeper 时钟用 `lock_stat.ctime`（`KeeperBlobManager.cpp:190`）；空目录先列直接返回（`:277-279`）；`updateCache` 刷链接记录与清子树（`:570-605`）；空 `responses` 不调 `getFailedOpIndex`（`:1194, 1226, 1260`）；`moveDirectory` 用 `joinKeeperPath` 且禁移根（`:1014, 1024`） |

---

## 二、新的必须改（2 项）

### M1. `parent_of_new` 只核 `czxid` 不核 `version`，并发将目录改写为文件仍可在文件节点下建子节点
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:1091-1092`（`buildRequests`）。
- **问题**：为防父目录被并发替换（O-3b），L1092 发 `makeCheckStat(keeper_path, -1, node.base_stat->czxid)`，把 `version` 设为 `-1` 不核对。但本实现中一个事务若对空目录 `p` 做 `removeDirectory(p)` + `createMetadataFile(p, ...)`，L1098–1099 会把它们折叠为 **`Set(p, file_record)`**——**`Set` 不改变 `p.czxid`，只递增 `p.version`**！并发事务对 `p/child` 的 `Create` 仍能通过 `CheckStat(p, -1, czxid)`，最终在普通文件节点下建出子节点。
- **改法**：L1092 改为 `makeCheckStat(keeper_path, node.base_stat->version, node.base_stat->czxid)`。ClickHouse Keeper 创建/删除子节点只递增 `cversion`、**不递增 `version`**（`KeeperStorageImpl.cpp:368-375, 629`），因此不会与同目录下并发创建兄弟文件冲突，却能彻底挡住 `Set` 把目录改写为文件。

### M2. `hasPendingRemovalBlobs` 导致默认配置下每次删除触发 200 次死队列全量扫描（代价 2 不可接受）
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:515-519`、`KeeperBlobManager.cpp:317-342`。
- **问题**：核对开源 `DiskObjectStorageTransaction.cpp:62-63` 与 `ServerSettings.cpp:1162`：
  - `disk_transaction_wait_for_blob_removal` 默认为 **`true`**；
  - `waitBlobRemoval` 无 sleep 连续执行最多 100 轮 `hasPendingRemovalBlobs(blobs)` + `blob_killer->triggerAndWait()`。
  - 在默认 `deleted_objects_delay_sec = 60` 下，刚入队的死对象 60 秒内根本不可能被 `BlobKillerThread` 删掉。于是**每一次**删分片/删文件提交都会引发 **200 次 `_blob_manager/dead` 全量遍历 + 全量 `tryGet` + 反序列化**（100 轮 `hasPendingRemovalBlobs` + 100 轮 `BlobKillerThread`）。按设计容量（死队列约 90 批）计，单次 `PartsKiller` 删片就会发出 ~1.8 万次 Keeper 读，128 并发删片会直接打垮 Keeper。
- **改法**：当 `deleted_objects_delay_sec > 0` 时，未成熟批本就不可能被 `triggerAndWait()` 立即删除——`hasPendingRemovalBlobs` 应在 `deleted_objects_delay_sec > 0` 时直接返回 `false`（或仅把 `batch.stat.ctime + delay_ms <= now` 的已成熟批判为 pending）。这样既在 `deleted_objects_delay_sec == 0` 时完整支持 `wait_for_blob_removal = 1`，又彻底消除 `delay > 0` 时的 200× Keeper 读风暴。

*(两处非阻塞小注：`MetadataStorageFromKeeperCache.cpp:86` `putHint` 命中已过期的旧/负条目时应先判 `isFresh` 再决定是否拦截；`MetadataStorageFromKeeper.cpp:1131` 若 `transactions_path_czxid < 0` 应直接抛错，避免传入 `-1` 跳过 `czxid` 校验。)*

---

## 三、两个代价与三条不改理由评价

1. **代价 1（手工删重建 `_transactions/<ServerUUID>` 后带新对象的普通提交失败到重启）**：**可接受**。手工删内部服务节点属异常运维操作，fail-safe 明确拒绝（且安全 `undo()`）远优于在父实例已变时误判未提交删活对象，重启即恢复。
2. **代价 2（`wait_for_blob_removal = 1` 下每次释放对象等 100 轮）**：**不可接受**（见上 **M2**）——它不是只多等一下，而是每次删片在默认配置下对 Keeper 制造 200 次全死队列扫描风暴，必须按 M2 修正。
3. **三条不改理由**：
   - **A-S2 后半（`cleanupOldTransactions` 逐条删不改批量 multi）**：**可接受**（SMT 走 `tryCommit`，该目录常态为空，逐条删避免一条失败拖住整批）。
   - **A-S1 后半（`getBlobsToRemove(0)` 关机不另加关机标志）**：**可接受**（`DiskObjectStorage::shutdown` 本就先停 `blob_killer` 再停 `metadata_storage`，照官方 `max_count = 0` 语义即可，顺手把设计稿 4.6 字面与代码对齐）。
   - **O-建议（`StorageSystemReplicas.cpp` `config.h` 位置留给第 2 步）**：**可接受**（避免与第 2 步并行改同一文件冲突）。
