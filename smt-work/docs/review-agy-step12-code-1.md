# 第 12 步（blobs.list 与紧凑 outdated 格式）代码审查 — 第 1 轮

- **审查对象**：`/home/ham/work-clickhouse-smt/ClickHouse-official` 未提交改动（基于 `f25c4f6a9`）、报告 `docs/2026-12-18-step12-compact-report.md` 第三/四节、测试 `test/step12-compact/step12_test.sh`
- **结论**：**必须改**

---

## 一、逻辑漏洞、边界与并发

### 必须改

#### M1. `should_remove_objects = false`（`kept_objects`）在 `finalizeBlobsLists()` 跳过 `refcount` 递减，导致共享对象永久泄漏
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:1470-1478`、`1894-1917`、`2022`、`2045-2047`
- **问题**：
  - 逐文件模式（`releaseFile`，`MetadataStorageFromKeeper.cpp:1483-1495`）在 `should_remove_objects = false` 时仍照常递减 `record.ref_count -= 1`，只在成为最后一个持有者时跳过 `objects_to_remove.append_range`。
  - 但在 `blobs.list` 模式下，`releaseFile` 将对象记入 `kept_objects` 后，`finalizeBlobsLists()` 第 2045 行直接写了：
    ```cpp
    if (change == 0 || (change < 0 && kept))
        continue;
    ```
    结果只要该事务对某对象是 `should_remove_objects = false` 删去，连 `refcount_changes[key] += change` 也被一并跳过。
  - **破坏场景**：分片 `P1` 与 `P2` 共享对象 `O1`（`refcount/O1 = "2"`）。若 `P1` 以 `should_remove_objects = false` 删除（如 `removeRecursive(path, keep_predicate)` 保留对象），`P1/blobs.list` 已删，但 `refcount/O1` 仍停留在 `"2"`；此后最后一个真正持有者 `P2` 删除时，计数只从 `"2"` 降到 `"1"` 并删掉计数节点，**`O1` 永远不会入死对象队列，在 S3 永久泄漏**。同时违背设计 4.5（“只删文件节点、减计数，不入队”）。
- **改法**：`finalizeBlobsLists()` 中对已存在对象一律执行 `refcount_changes[key] += change`（删掉 `|| (change < 0 && kept)`）；改为在 `resolveRefcounts()`（`MetadataStorageFromKeeper.cpp:1902-1912`）当 `count <= 0` 时，用 `if (!kept_objects.contains(blob))` 单独控制是否向 `objects_to_remove` 入队。

#### M2. `StorageSharedMergeTree::shutdown()` 在 `partialShutdown()` 之前注销 `blobs.list` 表登记，与在途后台任务竞态
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:990-998`
- **问题**：
  - `shutdown()` 当前顺序为：`flushAndPrepareForShutdown()` → `unregisterBlobsListTable()`（第 993 行）→ `unregisterAllInterserverEndpoints()` → `partialShutdown()`（第 997 行）。
  - 真正停掉合并工作线程（`merge_worker`）、`background_operations_assignee`、`parts_updater` 等任务的是 `partialShutdown()`。在此之前摘掉盘层表登记，任何正在收尾的合并/变更/写入落盘时：
    1. `isNewBlobsListPart()` 返回 `false`（静默按逐文件写出，违背表设置）；
    2. `getInlineFileMaxBytes()` 返回 `0`；
    3. 若遇跨格式 `createHardLink`，`copyObjects()` 因查不到表对象存储直接抛 `NOT_IMPLEMENTED: no SharedMergeTree table registered the object storage for these paths`。
- **改法**：将 `unregisterBlobsListTable()` 挪到 `partialShutdown()` 之后（析构函数第 258 行保留幂等兜底即可）。

#### M3. `KeeperBlobsList::decode()` 未校验长度即 `resize`（OOM 风险）且路径/目录校验不完整
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.cpp:42-88`、`KeeperBlobsList.h:37-40`
- **问题**：
  1. 第 52、67 行读取 `total_bytes` 与每条记录的 `size` 后，未检查 `total_bytes <= data.size()`、`size <= data.size() - in.count()` 及 `bytes + size <= total_bytes`，就直接 `entry.record.resize(size)`。一旦节点损坏或出现异常大值，在 `readStrict` 报 EOF 前就会触发巨量内存分配/OOM。
  2. 第 64–72 行未拒绝 `entry.is_directory && size != 0`（目录带非空记录体）、未拒绝包含 `".."` 或 `"."` 的路径段、未拒绝名为 `blobs.list` 的子项。
  3. 头文件注释 `KeeperBlobsList.h:38-39` 写明 `decode()` 会在 `"an object referenced by two records"` 时抛错，但实际唯一性检查在独立函数 `checkObjectsUnique()` 中，注释与实现不符。
- **改法**：在 `resize` 前先核对剩余字节与 `total_bytes` 上界；校验目录项 `size == 0` 且路径不含 `".."`/`"."`/尾斜杠/`blobs.list`；同步修正 `KeeperBlobsList.h:38-39` 注释说明唯一性由 `checkObjectsUnique()` 校验。

#### M4. `MetadataStorageFromKeeper::invalidateCache(path)` 漏掉 `<path>/blobs.list` 与 `parsed_blobs_lists`，全仓 6 处分片级失效会留陈旧缓存
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:356-369`、`433-453`、`1147-1167`；调用点见 `StorageSharedMergeTree.cpp:800`、`SharedMergeTreeSink.cpp:737`、`SharedMergeTreeMergeMutateTask.cpp:239`、`SharedMergeTreeSinkPatch.cpp:141`、`SharedMergeTreePartitionCommands.cpp:563, 1062, 1086`
- **问题**：
  - 上述 6 处（含 `switchSharedParts` 加载新分片前、`Sink`/`Merge`/`SinkPatch` 遇冲突或结果未知后、`ATTACH` 选目录与清理源目录后）均调用 `invalidateCache(part_path)`（非递归）来清分片缓存。
  - 但 `MetadataStorageFromKeeper::invalidateCache(path)`（第 1157–1160 行）只调用 `cache.invalidate(keeperPath(path))`，**不会清除 `cache` 中已缓存的 `<part_path>/blobs.list` 节点（无论正缓存还是负缓存）**，也不会清 `parsed_blobs_lists`。
  - 于是 `findCachedBlobsList()` 在 `invalidateCache(part_path)` 之后仍会命中旧的 `blobs.list` 节点：例如负缓存未清会导致加载新分片时错误走逐文件回退，或旧正缓存未清导致看到过期的文件列表/版本。同样，对逻辑文件路径调用 `invalidateCache(part/file)` 也不会清所属 `part/blobs.list`。
- **改法**：
  - `invalidateCache(path)` 除 `cache.invalidate(kp)` 外，一并失效 `joinKeeperPath(kp, KeeperBlobsList::NODE_NAME)`（并若 `kp` 的父目录/祖先目录在缓存里有 `blobs.list` 节点也一并失效），同时从 `parsed_blobs_lists` 删去对应键；
  - `invalidateCacheSubtree(path)` 也按前缀从 `parsed_blobs_lists` 清理对应条目，避免失效后残留内存占用。

#### M5. `tryCommit()` 将准备期的非超限异常全部映射为 `UNKNOWN_OUTCOME`，误阻断对象回滚
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:2244-2274`
- **问题**：
  - `commitImpl()` 在向 Keeper 发送 `multi` 之前会执行 `finalizeBlobsLists()` / `resolveRefcounts()`（如 `KeeperBlobsList::checkObjectsUnique()` 抛 `NOT_IMPLEMENTED`、旧节点损坏抛 `CORRUPTED_DATA`、或取 ZooKeeper 失败等），此时**尚未发出任何 Keeper 写请求**，结果完全确定是“未提交”。
  - 但 `tryCommit()`（第 2253–2273 行）只把 `LIMIT_EXCEEDED` 映射为 `ZBADARGUMENTS`，把其余所有准备期异常全部映射为 `UNKNOWN_OUTCOME`（硬件错误码）。上层 `DiskObjectStorageTransaction::tryCommit()` 见到硬件错误码会设 `canRollbackBlobs = false`，导致刚写到 S3 的新对象无法回滚且上层误走结果未知查证分支。
- **改法**：在 `commitImpl()` 中明确区分“发送 `multi` 之前的确定性失败”（可映射为明确的客户端/用户错误码如 `ZBADARGUMENTS` 或 `ZDATAINCONSISTENCY`，或按未发送处理允许回滚新写对象）与“发送 `multi` 期间/之后的未知结果”（才报 `UNKNOWN_OUTCOME`）。

#### M6. 两项核心新路径在测试中完全未覆盖（见第四节 d 项判断）
- **位置**：`test/step12-compact/step12_test.sh`
- **问题**：
  1. `blobs.list` 模式下的丢回包重发（`smt_commit_write_zk_fail_after_op`）与“并发借用（`FREEZE`/`ATTACH`）vs 删除来源分片”的 `refcount` 竞态对撞未建专项测试；
  2. 第 12 步新改的 `SharedMergeTreeInterserverEndpoints.cpp:681-692`（对端拉取 `blobs.list` 命中 `listCachedBlobsListFiles` / `getCachedFileSize`）目前为 **0 覆盖**——`step12_test.sh` 第 7 节既未开启 `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas = 1`，也未断言 `SharedMergeTreeDataPartsFetchFromPeer > 0`。
- **改法**：在 `step12_test.sh` 补齐上述 2 组确定性用例（验证 `refcount`、死对象队列不漏不重、以及对端拉取真实命中 `blobs.list`）。

---

### 建议（不阻断放行）

- **S1. `copyObjects()` 传空 `ReadSettings{}` / `WriteSettings{}`**（`MetadataStorageFromKeeper.cpp:1221-1223`）：跨格式硬链接拷贝 S3 对象时丢弃了服务端的 S3 超时、重试与 multipart 配置。建议在 `MetadataStorageFromKeeper` 或注册回调中带入 `Context::getGlobalContextInstance()->getReadSettings()` / `getWriteSettings()`（或在注册对象存储时一并取上下文设置）。
- **S2. `SharedMergeTreeDataPartsFetchEndpoint::processQuery()` 冗余反序列化**（`SharedMergeTreeInterserverEndpoints.cpp:664-692`）：`blobs.list` 分片命中 `listCachedBlobsListFiles` 时，仍先执行了 `exportCacheSubtree` + `deserializeDescription` 却丢弃不用。可先调 `listCachedBlobsListFiles`，仅在返回 `false` 时再导出子树。
- **S3. 报告第三节文案与代码不一致**（`docs/2026-12-18-step12-compact-report.md:134` vs `210`、`MetadataStorageFromKeeper.cpp:85-88`）：第三节写排除 `tmp*`，实际代码按精确目录名 `"tmp"` 排除（这是对的，因为 `tmp_insert_*`/`tmp_merge_*` 必须作为新分片走 `blobs.list` 再 `moveDirectory`）。建议统一报告第三节措辞为 `"tmp"`，避免误读。
- **S4. 两处小加固**：
  1. `OutdatedPartsBatch::addCreateRequests`（`OutdatedPartsQuorumThread.cpp:77`）头部加 `if (parts.empty()) return;` 防止调用方传入空批时创建空节点；
  2. `step12_test.sh` 第 5 节（第 104 行）目前用不同备份名 `'f1'`/`'f2'` 并发 `FREEZE`，可顺手补一行两副本同备份名并发 `FREEZE` 显式覆盖 `createHardLink` 的 `FILE_ALREADY_EXISTS` 分支。

---

### 第 2 轮计划审查 3 条实现约束核销

| 约束 | 核查结果 | 代码证据 |
|---|---|---|
| **约束 1**：排除 `detached`/`moving`/`tmp` 容器目录；投影子目录放进 `blobs.list` 树内且 Keeper 分片目录下仅剩 `blobs.list` | **已落实** | `MetadataStorageFromKeeper.cpp:85-88, 319, 1608-1615`；`step12_test.sh:59, 67, 83, 98, 107` 均验证 `children == ['blobs.list']`（含投影表） |
| **约束 2**：跨格式物化副本在 multi 失败、`_transactions` 证未提交、`replayOperations()` 重放、提交前抛错 4 路全部清理 | **已落实** | `MetadataStorageFromKeeper.cpp:1179`（析构兜底）、`1238-1255`（`dropCopiedObjects`）、`2122`（`replayOperations`）、`2367`（失败/未提交清理） |
| **约束 3**：`FREEZE` 已为 `read_only` 时 `setReadOnly` 无操作不重写 `blobs.list`；`createHardLink` 目标已存在抛 `FILE_ALREADY_EXISTS` | **已落实** | `MetadataStorageFromKeeper.cpp:1556-1575`（检查 `record.read_only` 后早返）、`1686-1687`（`FILE_ALREADY_EXISTS`）；`commit()` 第 2314–2322 行已一并覆盖 `refcount/*` 的 `ZNODEEXISTS`/`ZNONODE` 内部冲突重放 |

---

## 二、官方 Cloud 做法接续 vs 自造核查

按只认官方源码（非 `SharedMergeTree/` 及非 `MetadataStorages/Keeper/` 自写文件）、设置、事件、故障点的原则核查：

1. **官方设置与事件命名接续良好**：
   - 复用了官方既有 3 个表设置：`shared_merge_tree_use_blobs_list_for_parts`、`shared_merge_tree_inline_file_max_bytes`、`shared_merge_tree_use_outdated_parts_compact_format`（`MergeTreeSettings.cpp` 官方定义，本步未新增任何自造设置）；
   - 复用了官方既有 4 个 `ProfileEvents`：`SharedMergeTreeBlobsListParts`、`SharedMergeTreeBlobsListBlobs`、`SharedMergeTreeBlobsListSharedBlobs`、`SharedMergeTreeBlobsListInlineFiles`（仅在 `commit` 成功路径上报，无自造指标）。
2. **读路径复用了官方 `MetadataStorageFromMemory`**：
   - `KeeperBlobsListView` 内部复用官方 `MetadataStorageFromMemory`（`src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFromMemory.{h,cpp}`）管理分片内目录树与 `listDirectory`，未自造内存目录树。
3. **官方文件改动克制，但源码处漏标 `[推断]`**：
   - 仅改了 2 个官方文件（`IMetadataStorage.h:198-202`、`DiskObjectStorageTransaction.cpp:418-423`），全部包裹在 `#if CLICKHOUSE_CLOUD` 内，非 Cloud 构建及非 Keeper 盘零开销；
   - **小瑕疵**：报告第四节第 188 行标了“内联挂接点【推断】”，但 `IMetadataStorage.h:199` 与 `DiskObjectStorageTransaction.cpp:420` 源码注释里没有标 `[推断]`，建议补上简短 `[推断]` 标记，与仓库既有约定保持一致。
4. **`blobs.list` 文本格式与 `refcount/<blob>` 布局**：
   - 官方开源树中未暴露 `blobs.list` 序列化字节格式与引用计数节点路径，属于设计 4.5 明确的【推断】实现；`SharedMergeTreePartsRemover` 直接复用盘层既有 `listSubtreePostOrder`（`MetadataStorageFromKeeper.cpp:643-653` 补了对 `blobs.list` 逻辑文件的展开），未在表层为 `blobs.list` 另造删除协议，结构合理。

---

## 三、对 4 个特别问题的明确判断

### (a) 不用 `getSerializedMetadata`/`takePendingOwnRemovals`、改按“持有对象的分片数前后变化”算 `refcount` 的偏离是否成立？
- **结论：成立，且比原计划更简洁可靠（前提是修掉 M1 和 M5）。**
- **依据**：核实官方 `src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFromMemory.cpp:116, 137-152, 246-264`，`MetadataStorageFromMemory` 确实没有保留与修改单条记录 `read_only` 标志的写接口（反序列化/读取写死 `read_only = true`），强行用它管写事务无法满足约束 3（`FREEZE` 幂等判断 `read_only`）。改为虚拟 `StagedNode` 后：
  - 现有的 `moveDirectory`（`tmp_*` 折叠）、`unlinkFile`、`removeRecursive`、`setReadOnly`、重放日志全部自然复用；
  - 最终序列化每条文件记录仍走官方 `DiskObjectStorageMetadata::serializeToString`（`ref_count = 0`），与 `getSerializedMetadata` 字节格式等价；
  - “每个 `blobs.list` 分片内对象唯一（`checkObjectsUnique`）→ 按持有对象的分片数前后差 `after - before` 算 `refcount`”在语义上精确对应“1 个 `blobs.list` 分片 = 1 份引用”，只是在 `kept_objects` 处落下了 M1 漏洞，修掉 M1 后完全成立。

### (b) 官方文件 2 处共 11 行是否最小、是否标了【推断】？
- **是否最小：是。** `IMetadataStorage.h` 新增 1 个 1 行默认返回 0 的虚函数（+6 行，含 `#if CLICKHOUSE_CLOUD` 与注释），`DiskObjectStorageTransaction.cpp` 在 `writeFile` 处取 `std::max(max_inline_bytes, metadata_storage->getInlineFileMaxBytes(path))`（+5/-1 行）。相较“不改官方文件、合成 `blobs.list` 时从 S3 读回再改内联”的绕路方案，此挂接点避免了额外的 S3 PUT+GET+DELETE，最贴近官方 `WriteBufferInlineOrBlob` 机制。
- **是否标了【推断】：报告标了，源码注释未标。** 建议在 `IMetadataStorage.h:199` 和 `DiskObjectStorageTransaction.cpp:420` 注释中补上 `[推断]` 字样。

### (c) 第 5 步那 1 项时序失败（第 10 节 `the six stay outdated`）是否该加固测试？
- **结论：应该加固测试，但确认不是第 12 步引入的回归。**
- **依据**：查看 `test/step5-deletion/step5_test.sh:207-210`，测试用两条独立 SQL 先 `INSERT` `condemned_parts/$p`（`record_czxid: 1`），再 `INSERT` `condemned_parts/$p/lock`。而 `s2` 的 `PartsKiller` 周期为 1 秒，只要在两条 SQL 之间扫过 `condemned_parts`，发现无 `lock` 且真目录 `czxid > 1`（ABA 保护规则），就会立刻清理掉该条假记录，导致第二条建 `lock` 报 `ZNONODE`，最终只剩 5 条停留在 `outdated`。加固成本极低（注入前先 `SYSTEM STOP` 对应清理/或在单次多操作里同时建两节点，或核实 6 条 `lock` 均建立后再跑），建议顺手加固以消除全量回归抖动。

### (d) 未覆盖项里哪些必须补？
对照报告第四节“没有覆盖的项”（第 232–237 行）：
1. **必须补（归入 M6，放行前完成）**：
   - **`blobs.list` 丢回包重发（`smt_commit_write_zk_fail_after_op`）+ 并发借用 vs 删除来源**：直接验证 `blobs.list` + `refcount` + `_transactions` 证明 + 死对象队列的核心并发与故障安全不变量；
   - **第 11 步对端拉取的 `blobs.list` 命中验证**：本步专门改了 `SharedMergeTreeInterserverEndpoints.cpp:681-692` 与 `listCachedBlobsListFiles`/`getCachedFileSize`，目前零测试覆盖，必须在 `step12_test.sh` 中开启 `shared_merge_tree_try_fetch_part_in_memory_data_from_replicas = 1` 并断言 `SharedMergeTreeDataPartsFetchFromPeer > 0` 且数据正确。
2. **建议补（不阻断本步放行）**：
   - `PartsRemover` 对 `blobs.list` 分片的分批删除（可用 `s2` 的较小 `max_request_size` 或宽表构造）；
   - 同分片共享同一对象拒写、未登记表跨格式硬链接拒写、`getHardlinkCount`（SQL 层确实无直接入口，可在单测或后续测试轮补）。
