# 第 1 步代码审查报告（agy）

审查范围：`smt-official` 工作区未提交改动（`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/*`、`src/Storages/StorageSharedMergeTree.h`、`src/Storages/SharedMergeTree/*`、`src/CMakeLists.txt`、`src/Storages/System/StorageSystemReplicas.cpp`）及实现报告 `docs/2026-12-16-step1-disk-impl-report.md`  
核对依据：`docs/2026-12-16-smt-core-official-design.md`（第八稿）第 3、4、6、8 节与官方 26.8 源码  
说明：只读审查，未改代码。

总体评价：代码结构很干净（约 1900 行），事务“暂存视图 + diff 折叠”设计简洁自然，没有重复概念或补丁式堆砌；官方文件改动（`src/CMakeLists.txt` +3 行、`StorageSystemReplicas.cpp` +4 行）严格最小且有明确官方云块依据；`tryCommit` 返回 `MetaInKeeperCommitOutcome` 未抛异常绕过 `D:726-754`。但逐行核查发现 **6 处必须改的正确性/并发/泄漏缺陷** 和 **6 项建议**。

---

## 一、必须改

### M1. `decrementBlobRefCount` 无计数节点时缺 `CheckNotExists`，并发克隆会误删活对象
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:870-884`、`900-913`（`buildRequests`）。
- **问题**：当 `refcount/<key>` 不存在（`!counter.data`）时，`decrementBlobRefCount` 把 `blob` 加入 `objects_to_remove` 后直接返回；`buildRequests()` 仅在 `existed && (changed || node.depended_on)` 时发 `CheckStat`，对 `!existed && !exists` 的节点**不发任何检查**。
- **竞态后果**（设计稿 4.5 节 1→2 与 1→0 竞态）：事务 A 删旧分片读到无 `refcount/x`；事务 B 并发克隆分片先提交 `Create(refcount/x, "2")`；事务 A 因无 `CheckNotExists(refcount/x)` 提交成功，把 B 仍在引用的活对象 `x` 送进死对象队列。
- **改法**：`decrementBlobRefCount` 在 `!counter.data` 分支设 `counter.depended_on = true`；`buildRequests()` 对 `!existed && !exists && node.depended_on` 补发 `zkutil::makeCheckRequest(keeper_path, -1, /*not_exists=*/ true)`。

### M2. `KeeperBlobManager` 拿锁前读批、写失败不释锁，会在活会话上永久泄漏 `dead/<n>/lock`
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.cpp:149-184`（`getBlobsToRemove`）、`206-258`（`recordAsRemoved` / `releaseLeases`）。
- **问题**：
  1. `getBlobsToRemove` 在 `tryCreate(lock_path)` **之前**（L149）读批内容和 `stat`，拿锁后没有重读（违背设计稿 3.1 节 O3-7：“`CheckStat(<父>, version, czxid)` 为拿锁后读到的实际父记录”）。若在 `tryGet` 与 `tryCreate(lock)` 之间另一副本部分删除并更新了该批（`version` 递增）后释锁，本机拿到锁时持有的 `batch_stat.version` 与 `objects` 已过期。
  2. 随后 `releaseLeases`（L235、L250）执行 multi 因 `ZBADVERSION` 整笔失败，**`lock_path` 未被删除**，L257 又直接 `leased.clear()`——结果 `dead/<n>/lock` 在本机 Keeper 会话存活期间（可能数月）**永久残留**，导致集群所有副本都无法再处理该批（直接违背设计稿 3.1 节“回写抛错不能让活会话一直占锁”）。
  3. 附带：`recordAsRemoved`（L211-217）在调 `releaseLeases` 前就累计返回 `recorded`，Keeper 失败时仍虚报成功数；L179 读 `lock_stat` 后未核 `lock_stat.ephemeralOwner == zookeeper.getClientID()`。
- **改法**：① `tryCreate(lock_path)` 成功后，读 `lock_stat` 并核对 `ephemeralOwner == getClientID()`，再**重读** `paths[i]` 的最新数据和 `stat`（若消失或解析失败立即按锁实例释放）；② `releaseLeases` 中 multi 失败且会话仍有效时，单独发 `CheckStat(lock_path, -1, lock_stat.czxid, session_id)` + `Remove(lock_path, -1)` 释放自己的锁；③ `recorded` 只统计 `tryMultiNoThrow == ZOK` 的批。

### M3. `replaceFile` / `moveFile` 源与目标同路径时自毁文件并删活对象
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:816-832`。
- **问题**：`path_from` 与 `path_to` 归一化后相同（`&source == &target`）时，L828 `releaseFile(path_to, target, true)` 先把 `target.data` 置空并把文件对象塞进 `objects_to_remove`，紧接着 L830–831 把空值移回并置空，提交后文件消失、S3 活对象进死队列。
- **改法**：在 L824 后加 `if (&source == &target) return;`。

### M4. `MetadataStorageFromKeeperCache` 永不淘汰过期条目，开缓存后无界内存泄漏
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp:47-81`。
- **问题**：`getNode()` / `getChildren()` 发现 `!isFresh(...)` 时仅返回 `{}`，不擦除条目，也没有任何定期清理或容量上限。开启 `metadata_cache_enabled = 1`（`casa_del_dolor` 会随机开启）后，持续合并/删除产生的历史分片路径会无限堆积在 `nodes`/`children` 两个 `unordered_map` 中直至 OOM。
- **改法**：过期读取时顺手擦除，并增加定期清扫（可在 `MetadataStorageFromKeeper` 后台任务中顺带按 `cleanup_interval_seconds` 扫除过期项）及条目数上限。

### M5. `cleanupOldTransactions` 持 `pending_mutex` 做同步 Keeper 网络 I/O，阻塞全服 `commit()`
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:249-253`。
- **问题**：`std::lock_guard lock(pending_mutex)` 覆盖了 L252 的 `zookeeper->tryRemove(paths[i])`。Keeper 慢或超时期间，所有并发 `commit()` 的 `addPendingTransaction`（L172）和 `finishTransaction`（L192）都会被挡在锁外。由于 `transaction_id` 为随机 UUIDv4，已在 Keeper 中超过年龄下限的旧 ID 不可能再被新 `commit()` 加入 `pending_transactions`，网络删除完全不需要持锁。
- **改法**：仅在判 `pending_transactions.contains(...)` 时持锁，放锁后再调 Keeper 删除（并改为分批 multi 删除，见 S2）。

### M6. `waitForTransactionOutcome` 未核 `transactions_path` 的 `czxid`，命名空间重建后会误触发 `undo()`
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:138-139`、`208-211`。
- **问题**：L209 仅判断 `zookeeper->exists(transactions_path)`，未核对其 `czxid` 是否仍是本实例在 `startup()` 时确认的那个节点。若盘命名空间或 `_transactions/<ServerUUID>` 被清空并重建，`exists` 仍返回 `true`，导致误判未提交并抛异常触发 `DiskObjectStorageTransaction::commit()` 的 `undo()`（违背设计稿 4.3 第 3 条“盘或命名空间被重建 → 不能凭‘不在’撤销”，也会破坏实现报告第五节 #12 对 `copyFile` 外层 `undo()` 的安全前提）。
- **改法**：`startup()` 创建/确认 `transactions_path` 后保存其 `czxid`（如 `std::atomic<int64_t>`）；`waitForTransactionOutcome` 用 `exists(transactions_path, &stat)` 校验 `stat.czxid == transactions_path_czxid`，不等则报错并等待。

---

## 二、建议

### S1. `KeeperBlobManager::getBlobsToRemove` 用本机时钟比 Keeper `ctime`，且未按设计稿 4.6 检查关机信号
- **位置**：`KeeperBlobManager.cpp:137, 157, 143-192`、`MetadataStorageFromKeeper.cpp:159-163`。
- **说明**：① L137 用本机 `system_clock::now()` 对比 Keeper `stat.ctime`（不同于 `cleanupOldTransactions` L229-230 用 Keeper 时间），节点与 Keeper 时钟偏差时可能提前删未满 `deleted_objects_delay_sec` 的对象；② `shutdown()` 未设关机标志，`BlobKillerThread::shutdown()` 传 `max_count = 0` 时可能一次抢光数万对象的锁，未落实设计稿 4.6 节“按批检查关机信号”。建议引入 `shutting_down` 原子标志按批检查，并在有待删批时对齐 Keeper 时间。

### S2. `cleanupOldTransactions` 空目录时每 30 秒仍对 Keeper 做 Raft 写，且多条删除串行
- **位置**：`MetadataStorageFromKeeper.cpp:228-254`。
- **说明**：SMT 自身全走 `tryCommit`，`transactions_path` 常态为空，但 L230 每 30 秒每台服务器都 `Set` 一次产生无意义 Raft 写。建议先 `getChildren(transactions_path)`，为空直接返回；非空再 `Set` 取 Keeper 时间，并用小批 multi 删除、每批检查关机标志。

### S3. `updateCache` / `updateCacheFromSerializedDescription` 未包含链接记录且未作废目录列表缓存
- **位置**：`MetadataStorageFromKeeper.cpp:445-486`。
- **说明**：① 遇 `link:<id>` 文件时只缓存/序列化了文件节点，未一并加载 `_blob_manager/links/<id>`，对端命中缓存提示后读硬链接仍需访问 Keeper；② `updateCacheFromSerializedDescription` 写入节点后未作废其父目录 `children` 缓存（开启 `metadata_cache_full_directory_lists` 时会留旧列表）。

### S4. `commitImpl` 调 `getFailedOpIndex` 前增加 `!responses.empty()` 防御
- **位置**：`MetadataStorageFromKeeper.cpp:965-971`。
- **说明**：设计稿 4.2 节要求无子响应时不调 `getFailedOpIndex`；`ZooKeeper.cpp:2011` 对空 `responses` 抛 `LOGICAL_ERROR`。

### S5. 两处边界路径小细节
- `MetadataStorageFromKeeper.cpp:852`（`moveDirectory`）：若 `from == "/"`，`to + child_path.substr(from.size())` 会少 `'/'`，建议用 `joinKeeperPath`。
- `MetadataStorageFromKeeper.cpp:767`（`removeRecursive` 单文件分支）：`fs::path(path).lexically_relative(path)` 为 `"."`，建议确认与 `MetadataStorageFromDisk` 谓词入参习惯一致（通常为空串或文件名）。

### S6. 实现报告第五节 12 条推断复核
- 第 1–12 条推断总体合理、清晰诚实（`normalizeRoot`、`setLastModified` 重写、`moveFile` 释旧对象、`writeInlineDataToFile` 释旧对象、不支持追加/`chmod`/`stat`、配置默认值、不自动拆大 multi、单位置死队列、`has_new_objects` 判定）。
- 需注意两处联动：#7 开启缓存前须先修 M4 防内存无界增长；#12 保证 `copyFile` 外层 `catch → undo()` 不误删活对象须先修 M6 核对 `transactions_path` `czxid`。
