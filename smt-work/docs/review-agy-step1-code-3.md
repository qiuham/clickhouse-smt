# 第 1 步盘层代码复审（agy，第 3 轮）

复审对象：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/*`（6 文件）及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step1-disk-impl-report.md` 第七节。  
说明：只读审查，未改代码。

---

## 一、第 2 轮意见（A2-M1/M2、O2-1～O2-6）逐条复核

| 来源 | 状态 | 核实位置与说明 |
|---|---|---|
| A2-M1、O2-3（父节点 version+czxid、目录↔文件改 Remove+Create、同链接 `replaceFile`） | **已改对** | `MetadataStorageFromKeeper.cpp:1112, 1116-1126`（`replaced` 走 `Remove + Create`，`parent_of_new` 同核 `version` 与 `czxid`）；`:1017-1018`（同链接 ID 互相 `replaceFile` 直接返回，不减计数） |
| A2-M2（`hasPendingRemovalBlobs` 默认延迟下 200× 扫队列风暴） | **已改对** | `KeeperBlobManager.cpp:350-378`（`delay_seconds > 0` 直接返回 `false`；`delay_seconds == 0` 按 `MULTI_READ_BATCH=100` 分页查、命中即停） |
| O2-1（发包边界后日志/内存异常） | **已改对** | `MetadataStorageFromKeeper.cpp:102-111, 1206-1223, 1231-1241, 1273-1298`（先落定 `UNKNOWN_OUTCOME` 再调 `logCurrentExceptionNoThrow`，提交确认后路径均不外抛） |
| O2-2（未决集合去掉连接名） | **已改对** | `MetadataStorageFromKeeper.cpp:88-98, 219-224, 246-248, 319-321`（进程级按事务 UUID 登记与核查） |
| O2-4（死队列租约先登记、随机 token、释放按 token+czxid+owner） | **已改对** | `KeeperBlobManager.cpp:186-200, 257-272, 274-345`（`tryGet` 仅在 `ZNONODE` 返回 `false`、硬件错抛异常；`releaseLock` 确认不在/非己/原子删成功才返回 `true`，其余一律保留租约下轮再收） |
| O2-5（Keeper 时钟预筛成熟批 + 分页读） | **已改对** | `KeeperBlobManager.cpp:164-183`（首个无锁批通过 `Set(dead_path)` 取 Keeper `mtime` 预筛，遇首个未成熟批即停；每页 100 条） |
| O2-6（硬链接强刷先作废链接记录；提示只作废不写入） | **已改对** | `MetadataStorageFromKeeper.cpp:586-593`（`invalidate(link_path)` 并刷新 `generation` 后再加载）；`:630-649`（`updateCacheFromSerializedDescription` 仅对本盘 `root` 下路径作废缓存，已删 `putHint`） |
| A2 小注（`transactionsParentCzxid < 0` 拒绝、`putHint` 过期） | **已改对** | `MetadataStorageFromKeeper.cpp:1155-1156`（发送前抛 `LOGICAL_ERROR`）；`putHint` 已移除 |

---

## 二、新的必须改与仍未解决项

**无必须改项，无未解决项。** 第 1 步盘层代码可以放行。

*(两处极微非阻塞备忘：`KeeperBlobManager.cpp:11` 重复包含 `<IO/WriteHelpers.h>`；`KeeperBlobManager.cpp:186` 复用已有 `leased[candidate.path]` 时显式 `lease = LeasedBatch{}` 可避免上轮残留 `batch_stat`，当前 `:328` 已自愈；另有第 2 步提到的 `updateCache` 未开缓存时短路及普通读响应取消，可按需后续补。)*
