# 第 12 步（`blobs.list` 模式与紧凑 `outdated` 格式）计划审查意见

- **审查对象**：`docs/2026-12-18-step12-compact-report.md` 第一节（实施计划）
- **对照依据**：`docs/2026-12-16-smt-core-official-design.md`（第 3.2、4.5、4.7 节）、`ClickHouse-official`（`f25c4f6a9`，仅计官方源码/单测/设置/事件/指标）
- **结论**：**必须改**

计划整体技术方向可行（在 `MetadataStorageFromKeeperTransaction` 回放层复用官方 `MetadataStorageFromMemory` 装配 `blobs.list`，补齐 `shared_merge_tree_use_outdated_parts_compact_format` 开关与相关官方事件/指标），但存在 **6 处必须先改清的逻辑/边界漏洞**（若按现稿直接开工，`tmp_*` 临时目录写入、`FREEZE`、`DROP TABLE`、投影子目录、对端拉取等路径会直接出真实故障），以下并给出对 **a / b / c** 三项特别议题的明确判断。

---

## 一、三项特别议题判断

### a) 不走 `wrapWithMemoryMetadata` 的理由是否成立？
- **结论：成立。同意修改设计稿 4.7 第 2 条，不走 `wrapWithMemoryMetadata`，改在 Keeper 盘事务回放层使用 `MetadataStorageFromMemory` 当装配器。**
- **官方代码核实**：
  1. `MetadataStorageFromMemoryTransaction::createHardLink`（`src/Disks/DiskObjectStorage/MetadataStorages/Memory/MetadataStorageFromMemory.cpp:346-349`）确实直接抛 `NOT_IMPLEMENTED`，而官方 `MutateTask` 经 `DataPartStorageOnDiskFull::createHardLinkFrom`（`DataPartStorageOnDiskFull.cpp:200-215`）直调 `disk.createHardLink`。
  2. `MetadataStorageFromMemoryTransaction::commit`/`tryCommit`（`MetadataStorageFromMemory.cpp:222-244`）显式拒绝非 `NoCommitOptions`（抛 `LOGICAL_ERROR`），无法承载 `MetaInKeeperCommitOptions` 的表层 `additional_requests` 与 `zookeeper`。
  3. 公开树中 `wrapWithMemoryMetadata()` 没有任何生产调用者（仅单测 `src/Disks/tests/gtest_metadata_storage_from_memory.cpp:471-637`）；强行在表层写入前套 `wrapWithMemoryMetadata()` 会迫使修改 `MergeTreeDataWriter`/`MergeTask`/`MutateTask`/`MergeTreeData::cloneAndLoadDataPartOnSameDisk` 等大量官方文件，且提交时仍需导回 Keeper 事务层处理硬链接与 `additional_requests`。
- **必须补齐的前提**：改在 Keeper 事务回放层装配后，必须解决临时目录 `tmp_* -> moveDirectory` 折叠与 `FREEZE` 非单事务路径（见下方 M1、M2）。

### b) 跨格式硬链接“新分片跟来源格式走” vs 设计稿 4.5 的“物化副本”
- **结论：有条件支持“新分片跟来源格式走”（方案更省成本且无 S3 复制失败留孤儿对象风险），但计划中的依据与实现边界必须补正。**
- **逐项判断**：
  1. **计划误引了官方依据**：`MutateTask.cpp:528-530`（`rewritesAllPartColumns`）说的是存储类型不同（`Full` vs `Packed`）时不走硬链接、改为**全量重写**，而不是让新分片退回来源旧格式。因此“跟来源格式走”不能引用 `MutateTask.cpp:528-530` 作官方依据，应诚实标注【推断】。
  2. **必须“事先判定”，不可回放中途翻盘**：例如 `ALTER UPDATE`（表已改开 `use_blobs_list = 1`）变更一个老的每文件分片时，事务内会先对变更列 `writeFile`、再对未变列 `createHardLink`。如果等到回放遇到第一个 `createHardLink` 才决定降级为每文件，前半段已进装配器的文件就处于半途状态。因此必须由**表层在套守卫之前**先查来源分片格式：来源是每文件分片就不套守卫（新分片整片走每文件）；来源是 `blobs.list` 分片则套守卫（即使表设置后来关了 `use_blobs_list`，变更/克隆出的新分片也跟来源走 `blobs.list`，后续合并自然转为新设置格式）。
  3. **盘层必须保留硬性防线**：在 `MetadataStorageFromKeeperTransaction::createHardLink` 中，若仍遇到未预期的跨格式硬链接（普通文件 ↔ `blobs.list`），必须显式报错拒绝（`NOT_IMPLEMENTED`/`LOGICAL_ERROR`），**绝不允许静默混用 `links/` 与 `refcount/`** 破坏设计 4.5 的最后所有者规则。

### c) `inline_file_max_bytes` 读设置不生效是否合适？
- **结论：不合适。建议用极小官方挂接点让它真正生效，不要留空转设置。**
- **理由与官方核实**：
  1. 官方 `DiskObjectStorageTransaction.cpp:417-421` 已完整实现 `WriteBufferInlineOrBlob`，`DiskObjectStorageTransaction.cpp:558-573`（`copyFileImpl`）和 `gtest_metadata_storage_from_memory.cpp:505-565` 也完整验证了内联读写与拷贝；官方事件 `SharedMergeTreeBlobsListInlineFilesWritten`（`ProfileEvents.cpp:1395`）更是直接依赖此功能。若读设置却不生效，用户配了 `shared_merge_tree_blobs_list_inline_file_max_bytes > 0` 会静默失效、该事件恒为 0、且第 12 步完全测不到 `blobs.list` 内联文件链路。
  2. **无需大改官方文件即可干净接通**：并非只能在所有写分片处加 CLOUD 块（那样确实要改十几处官方文件）。只需在官方 `IMetadataStorage.h` 加 1 行默认虚方法（`#if CLICKHOUSE_CLOUD`：`virtual size_t getInlineFileMaxBytes(const std::string & /*path*/) const { return 0; }`），在 `DiskObjectStorageTransaction.cpp:419` 改 1 行取 `std::max(settings.inline_file_max_bytes, metadata_storage->getInlineFileMaxBytes(path))`；`StorageSharedMergeTree` 在建表/改设置时把 `(relative_data_path, use_blobs_list ? inline_file_max_bytes : 0)` 登记到私有 `MetadataStorageFromKeeper`（停表/DROP 注销）。
     - 这样官方改动仅 ~5 行（远小于第 11 步 `Context.cpp` 的 +72 行），天然覆盖写入/合并/变更/补丁/投影全部路径，且不依赖 `thread_local`（跨线程步进的 `MergeTask`/`MutateTask` 完全安全）。
  3. **退让底线**：如果用户明确裁定第 12 步严格零改官方文件，也绝不能静默吞掉配置——当用户把 `shared_merge_tree_blobs_list_inline_file_max_bytes` 设为非 0 时应明确报错或记录显著告警，并在报告写清原因。

---

## 二、逻辑漏洞与边界情况审查

### 必须改

#### M1. 临时目录先写再 `moveDirectory`：守卫只标“最终分片目录”会导致写入/合并/变更/补丁全部落空
- **问题**：
  - 计划 A.1/A.2 写“守卫写明最终分片目录；事务回放时凡是落在守卫目录下的操作都转给 `MetadataStorageFromMemory`”。
  - 实际上，写入（`SharedMergeTreeSink`）、合并/变更（`SharedMergeTreeMergeMutateTask`）、补丁（`SharedMergeTreeSinkPatch.cpp:142-143`）全部是在事务里**先建临时目录 `tmp_*`，往 `tmp_*` 内写文件/硬链接，最后一条操作才是 `moveDirectory(tmp_*, final_part)`**！回放前半段时所有文件路径都在 `tmp_*` 下，不在 `final_part` 下，会直接当普通每文件节点 stage 进 Keeper `nodes`。
  - 另外，`SharedMergeTreeSinkPatch.cpp:143` 调的是 `commitTransaction()`（`NoCommitOptions`）而非 `tryCommitTransaction()`，计划 A.1 需同步覆盖。
- **改法**：
  - 守卫必须明确覆盖“临时源目录 + 最终目标目录”（或事务中识别最终落到守卫目标目录的 `tmp_*` 构造路径并在 `moveDirectory` 时将其整体映射进该目标的 `MetadataStorageFromMemory`）。
  - **强约束**：写进 `blobs.list` 的文件键必须是**相对分片目录的路径**（如 `columns.txt`、`proj.proj/data.bin`），绝不能带表路径或 `tmp_*` 前缀，否则 `moveDirectory`（`DETACH`/`ATTACH`）搬走 `blobs.list` 节点后内部路径全部失效。

#### M2. `FREEZE` / `UNFREEZE` / `setReadOnly` 与计划 A.1 事实不符，按现稿必定报错
- **官方依据**：`MergeTreeData.cpp:11657-11784` -> `DataPartStorageOnDiskBase.cpp:536-589`。
- **问题**：
  1. `ALTER TABLE ... FREEZE` 经官方 `DataPartStorageOnDiskBase::freeze` 时 `params.external_transaction` 为空，内部的 `Backup()` 循环对分片每个文件**逐一独立调用 `disk->setReadOnly(src_file)` 和 `disk->createHardLink(src_file, shadow_file)`**（每个文件一次独立的 `commit()`），根本不走 `tryCommitTransaction`。
  2. 现有 `MetadataStorageFromKeeperTransaction::setReadOnly`（`MetadataStorageFromKeeper.cpp:1047-1050`）调用 `stageFile(path)`；对 `blobs.list` 分片内的文件，Keeper 上没有 `<part>/<file>` 节点，会直接抛 `FILE_DOESNT_EXIST` 令 `FREEZE` 失败！
  3. 逐文件 `createHardLink` 到 `shadow/` 时没有单事务守卫，会产生逐文件跨格式硬链接或 N 次读写整个 `shadow/.../blobs.list` 的 O(N²) 放大与并发 `FREEZE WITH NAME` 碰撞。
- **改法**：
  - 补齐 `MetadataStorageFromKeeperTransaction::setReadOnly` 对 `blobs.list` 分片内文件的支持（校验该 `blobs.list` 节点存在且包含该文件，读出记录本身 `read_only = true` 即无需重写或仅做存在校验）。
  - `FREEZE` 建议在 `StorageSharedMergeTree` 覆盖冻结入口并传入官方 `DataPartStorageOnDiskBase::freeze` **原本就支持的 `params.external_transaction`**（`DataPartStorageOnDiskBase.cpp:545, 571`），把整个分片的冻结收口为**一次单事务**并套 `blobs.list` 守卫（来源是 `blobs.list` 则生成 `shadow/.../blobs.list`，来源是每文件则按每文件硬链接），既彻底避开跨格式硬链接又省去 N 次 Keeper 往返。

#### M3. 整表删除（`DROP TABLE` / `UNFREEZE`）的递归删除与 `PartsRemover` 超包边界遗漏
- **位置参照**：`StorageSharedMergeTree.cpp:764`（`removeRecursiveWithLimit`）、`SharedMergeTreePartsRemover.cpp:308-345`。
- **问题**：
  1. 计划 B.3 只描述了 `removeRecursive(分片)`，漏掉了 `DROP TABLE`（删整个表目录，其下混杂普通分片、`blobs.list` 分片、`detached/`）和 `UNFREEZE`（删 `shadow/<name>/...` 父目录）传入**父目录**的场景。
  2. `removeRecursive(path, predicate)` 遇到任意子目录含 `blobs.list` 时，必须解析出全部逻辑文件并逐一应用 `predicate(relative_path)`，仅对返回 `true` 的文件对象做 `decrementBlobRefCount`（设计 4.5 第 349 行：`predicate` 为假时只删元数据不释放对象）。
  3. 计划 B.3 写 `PartsRemover` 遇到 `blobs.list` 不分批删子节点，但宽表单个 `blobs.list` 分片可能包含数千个对象，删除时 `resolveRefcounts` 产生的数千条 `CheckNotExists(refcount)`/`Remove(refcount)` + `dead` 批节点仍可能超 `max_request_size` 报 `ZBADARGUMENTS`！需在计划中写清应对边界（要么支持对 `blobs.list` 删分片超包时的安全拆分或写明单分片对象数/请求大小约束并在 `PartsRemover` 避免陷入死循环）。

#### M4. 投影子目录（`*.proj/`）定位、`listDirectory` 隐藏 `blobs.list`、以及第 11 步对端拉取适配
- **问题**：
  1. **投影子目录**：`existsFile("<table>/<part>/proj.proj/data.bin")` 或 `listDirectory("<table>/<part>/proj.proj")` 时，`blobs.list` 在父目录 `<table>/<part>/` 而非 `proj.proj/`。读接口必须支持向上查所属分片根目录的 `blobs.list`（注意避免对普通每文件目录造成额外 Keeper 读——利用目录缓存/先查自身再查父级）。
  2. **隐藏控制文件名**：`listDirectory(<part>)`、`iterateDirectory(<part>)`、`isDirectoryEmpty(<part>)` 必须只返回 `blobs.list` 内的逻辑文件/子目录，**绝不能暴露 `blobs.list` 本身**，否则 `MergeTreeDataPart`、`Backup`、`hardlinkPart` 会把 `blobs.list` 当作分片数据文件读取或硬链接！同时注意 `MetadataStorageFromKeeper::listSubtreePostOrder` 等内部工具与逻辑读接口的边界。
  3. **第 11 步对端拉取（`SharedMergeTreeDataPartsFetchEndpoint`）**：当前实现（`SharedMergeTreeInterserverEndpoints.cpp:475-528`）通过 `exportCacheSubtree(part_path)` 遍历缓存子树节点并调 `getCachedFileSize`。对 `blobs.list` 分片，缓存子树里只有 `<part>` 和 `<part>/blobs.list` 两个节点，若不适配，对端拉取会直接跳过所有逻辑文件返回 `found = 0`（全退回 S3），与计划测试第 6 条“对端拉取都能读 `blobs.list`”矛盾！须明确：对端拉取与 `getCachedFileSize` 遇到 `blobs.list` 节点时从解析后的 `MetadataStorageFromMemory` 枚举逻辑小元数据/索引文件并校验大小（纯内存，不查 Keeper）。

#### M5. `MetadataStorageFromMemory` 单记录约束、`refcount` 净变化与重放/重试幂等性
- **官方依据**：`MetadataStorageFromMemory.cpp:168-169`（`chassert(!found)`）。
- **问题**：
  1. **同分片内共享同一 blob 会触发官方 `chassert`**：`MetadataStorageFromMemory::findRecordOfBlobUnlocked` 假设单个 `MetadataStorageFromMemory` 内一个 `remote_path` 最多属于**一条**文件记录（`chassert(!found)`）。若同一 `blobs.list` 分片内有两个文件硬链接到同一个 blob（例如分区命令/变更/测试内同分片硬链接），调用 `incrementBlobRefCount` 会直接触发 `chassert` 崩溃！计划必须明确：若一个 `blobs.list` 分片内多个文件引用同一 blob，装配器只对首次写入的对象打共享标或改由 Keeper 事务按“引用次数”记录净变化，同时删除分片时按文件记录逐条减 refcount（每条记录引用一次就减一次，不能按去重 blob 集合只减 1！）。
  2. **事务内自建又覆盖/删除的对象**：计划 A.5 说“`takePendingOwnRemovals()` 拿到的对象按 refcount 规则释放”，但本事务新上传又被本事务覆盖/删除的对象从未发布过，本就不在 Keeper 里有 `refcount` 节点；直接走 `submitBlobForRemoval` 即可（没必要生成多余的 `CheckNotExists(refcount)`），只有从已有 `blobs.list` 载入后被覆盖/删掉的老对象才走 `decrementBlobRefCount`。
  3. **碰撞重放与 `may_retry` 重试**：
     - 普通 `commit()` 遇到 `ZBADVERSION`（如并发 `FREEZE` 或 `refcount` 碰撞）会调用 `replayOperations()`（`MetadataStorageFromKeeper.cpp:1352`）：必须同步清空装配器映射状态，且注意重放发生在 `commit()` 内部（守卫仍在调用栈上，仍有效），确保不会重复累加 `refcount_changes` 或残存旧装配器。
     - `tryCommit` 失败（如 `refcount` 并发 `ZNODEEXISTS`/`ZBADVERSION`）由上层重试时，守卫必须包裹整个重试循环，避免第二次重试丢失守卫。

#### M6. `blobs.list` 解析缓存必须与第 11 步缓存失效/提示单调规则一体化
- **问题**：
  - 计划仅一句“缓存解析好的分片，键是 `blobs.list` 的 `(czxid, version)`”，但未写清生命周期与淘汰策略。
  - 必须与 `MetadataStorageFromKeeperCache` 的 `invalidate`、`invalidateSubtree`、`drop()`、TTL（`cleanup_interval_seconds`）和 `MAX_NODES` 联动清理（避免长期运行后解析缓存无限增长，或会话过期 `drop()` 后残留旧实例），并说明：通过第 11 步元数据提示（`updateCacheFromSerializedDescription`）灌入的 `<part>/blobs.list` 节点同样携带真实 `(czxid, version)`，解析缓存直接按该节点 `(czxid, version)` 懒解析并命中，无需额外协议字段。

---

### 建议

- **S1. 补明 `outdated_parts` 关闭紧凑格式的大批量边界**：已核 `OutdatedPartsQuorumThread.cpp:306` 与 `SharedMergeTreeMutations.cpp:809` 均读取 `outdated_parts` 全部子节点，不做 `batch-` 前缀过滤，因此 `compact=false` 写 `part-` 节点与 `compact=true` 写 `batch-` 节点可无缝并存；建议在风险节补充“关掉紧凑格式时，一次数百源分片的合并会在单个 multi 产生数百个 `Create(outdated_parts/part-)`，更容易撞 `max_request_size`”，并在测试第 7 节加上“运行时动态切换 `shared_merge_tree_use_outdated_parts_compact_format`（同时存在 `batch-` 和 `part-` 节点）均可正常清理”。
- **S2. 保留 `StoredObject::bytes_size`**：现有 `MetadataStorageFromKeeper.cpp:1283` 的 `objects_to_remove.emplace_back(blob)` 只填了 `remote_path`（`bytes_size = 0`），建议在 `blobs.list` 释放对象时带上真实 `bytes_size`（从源记录取），保持 `dead` 队列大小统计准确。
- **S3. 补强测试矩阵**：在现有 8 项测试基础上，建议增补：(1) 带 `PROJECTION` 的 `blobs.list` 分片写入/查询/变更/克隆/删除；(2) `DROP TABLE` 同时包含每文件分片、`blobs.list` 分片与 `detached/`；(3) 两台副本并发 `FREEZE WITH NAME` 同一 `blobs.list` 分片；(4) `refcount` 并发冲突与 `smt_commit_write_zk_fail_after_op` 丢回包重发验证不丢不漏删。

---

## 三、官方做法接续 vs 自造核查

- **正确接续的官方设施**：
  - 官方 `MetadataStorageFromMemory`（`getSerializedMetadata` 清零 `ref_count`、`incrementBlobRefCount` 共享标、`takePendingOwnRemovals`、`takeReplicationRecords`，`MetadataStorageFromMemory.cpp:137-152, 194-238, 376-391`）。
  - 官方事件与指标：`SharedMergeTreeBlobsList{Parts,Blobs,InlineFiles}Written`（`ProfileEvents.cpp:1393-1395`）、`SharedMergeTreeBlobRefCounterSharedBlobs`（`ProfileEvents.cpp:1419`）、`SharedMergeTreeBlobRefCounterNodes`（`CurrentMetrics.cpp:463`）。
  - 官方设置：`shared_merge_tree_use_blobs_list_for_parts`、`shared_merge_tree_blobs_list_inline_file_max_bytes`、`shared_merge_tree_use_outdated_parts_compact_format`（`MergeTreeSettings.cpp:1609, 1655-1668`）。
- **需纠偏的 3 处偏离/误引**：
  1. **误引官方依据**：计划【推断】第 4 条引用 `MutateTask.cpp:528-530` 支持“跟来源格式走”，该处官方实际语义是格式不同则全量重写，应改标纯【推断】。
  2. **忽视官方 `FREEZE` 事务挂接点**：官方 `DataPartStorageOnDiskBase::freeze`（`DataPartStorageOnDiskBase.cpp:545, 571`）已原生支持 `params.external_transaction`，应直接复用它把 `FREEZE` 收口成单事务，避免自造逐文件 `blobs.list` 追加逻辑。
  3. **弃用官方已就绪的内联写入管道**：官方 `DiskObjectStorageTransaction.cpp:417-421` 已实现完整的 `WriteBufferInlineOrBlob`，只需 ~5 行 `#if CLICKHOUSE_CLOUD` 挂接点即可真正打通 `shared_merge_tree_blobs_list_inline_file_max_bytes` 和 `SharedMergeTreeBlobsListInlineFilesWritten`，比“读设置不生效”更贴合官方行为。
