# 第 12 步计划第 2 轮复审意见

- **审查对象**：`docs/2026-12-18-step12-compact-report.md` 第一节（第 1 轮已改）与第二节（对两家第 1 轮审查的处理）
- **对照文件**：`docs/review-agy-step12-plan-1.md`、`docs/review-openai-step12-plan-1.md`、`docs/2026-12-16-smt-core-official-design.md`（4.5、4.7 节）、`ClickHouse-official`（`f25c4f6a9`）
- **结论**：**放行**（主线设计与两家第 1 轮全部必须改项均已收口；仅需用户在 G 节内联挂接点拍板，并在编码时落实下方 3 条明确的实现约束，无需再走第 3 轮计划审查）。

---

## 一、第 1 轮 M1–M6 核销情况

| 第 1 轮项 | 状态 | 核销说明 |
|---|---|---|
| M1（`tmp_*` 折叠、守卫、SinkPatch、相对路径） | **已解决** | 撤掉线程守卫，改为盘实例表登记 `(表目录, 开关, 内联门槛)`，跨线程安全且覆盖 B 节全部写入口（含 `SinkPatch::commitTransaction`）；折叠后收尾装配、`blobs.list` 只存相对路径。注意落实下方约束 1（排除 `detached` 等非分片保留目录）。 |
| M2（`FREEZE`/`UNFREEZE`/`setReadOnly`） | **已解决** | 明确支持 `setReadOnly` 带 CAS 改写，保留基类 `FREEZE`（理由核实成立，见下方 a）。注意落实下方约束 1 与 3。 |
| M3（`DROP`/`UNFREEZE`/`PartsRemover` 超包） | **已解决** | F.4 覆盖 `unlinkFile`/`removeDirectory`/`removeRecursive(谓词)`（`DROP`/`UNFREEZE` 分批改写节点）；F.5 补齐 `PartsRemover` 超一个 multi 时按逻辑文件带 CAS 分批改写 `blobs.list`。 |
| M4（投影子目录、隐藏 `blobs.list`、对端拉取） | **已解决** | F.1 最多向上查两层定位分片根；F.2 逻辑读接口隐藏 `blobs.list`；F.7 对端拉取从解析结果枚举逻辑小文件并在内存核对大小。 |
| M5（`chassert`、自建对象释放、重放） | **已解决** | D.5 禁止单分片内多记录共享同一 blob；C.2 按来源三分释放（新自建直接入死队、旧载入走 refcount 减一、本事务借用被覆盖直接抵销）；C.4 `replayOperations()` 清空装配器状态。 |
| M6（解析缓存生命周期与提示联动） | **已解决** | F.6 将解析结果直接挂在 `blobs.list` 节点缓存项上，随 `invalidate`/`invalidateSubtree`/`drop`/TTL/`MAX_NODES` 自动联动，提示灌入节点复用同键懒解析。 |

---

## 二、对 5 个特别问题的逐条判断

### a) `FREEZE` 不走 `external_transaction`、`setReadOnly` 带 CAS 改写的取舍
- **判断：同意。**
- **核实**：`MergeTreeData.h:1922` 的 `freezePartitionsByMatcher` 确为 `private` 非虚函数（`freezePartition`/`freezeTable` 亦非虚函数）。在不改官方 `MergeTreeData.{h,cpp}`、也不把基类整段冻结逻辑复制到 `StorageSharedMergeTree` 的前提下，保留第 7 步“照基类 `FREEZE`”决定并在盘层支持 `setReadOnly` + 逐文件 CAS 改写 `shadow/.../blobs.list` 是合理取舍，计划也如实披露了 O(文件数²) 字节代价并计划实测。
- **补充要求**：若记录在 `blobs.list` 中**已是 `read_only = true`**，`setReadOnly` 应直接 no-op（不触发无谓改写与并发 CAS 冲突）；同时 `createHardLink` 在目标逻辑文件已存在于 `blobs.list` 时必须与每文件模式一致抛 `FILE_ALREADY_EXISTS`（防止并发 `FREEZE WITH NAME` 覆盖并重复加 refcount）。

### b) `refcount` 按分片计数而不是逐条记录
- **判断：同意。**
- **依据**：官方 `CurrentMetrics.cpp:463` 原文即按 2 个及以上 `blobs.list` **分片**共享的对象计数；官方 `MetadataStorageFromMemory.cpp:168-169` 的 `findRecordOfBlobUnlocked` 也以 `chassert(!found)` 强约束单个 `MetadataStorageFromMemory`（即单个分片）内一个 `remote_path` 最多属于一条记录。按分片计数并在 D.5 显式拒绝单分片内多记录指向同一 blob（同时建议解码载入时一并校验）与官方实现完全自洽。

### c) 缓存键不加 `cversion`/`pzxid` 的理由
- **判断：成立，同意。**
- **依据**：F.6 用 `blobs.list` 节点的 `(czxid, version)` + 分片目录 `czxid` 作键，并挂在 `blobs.list` 节点缓存项上。只要严格保证 `blobs.list` 分片目录在 Keeper 上**仅有 `blobs.list` 一个真实子节点**（含投影子目录 `*.proj/` 在内都只存在 `blobs.list` 内部树中，不建真实 Keeper 子目录节点），分片内任何文件增删改都必然推进 `blobs.list` 的 `version`，删后重建必改 `czxid`，无需目录的 `cversion`/`pzxid`。

### d) 跨格式按设计 4.5 物化副本，能否接受？
- **判断：可以接受。**
- 与总设计稿 4.5 一致，且保证“表设置严格决定所有新分片格式”，避免混合格式经变更/克隆长期扩散。D.6 也补齐了三类结果下的孤儿对象归属且不自造新节点。**但须修正 D.6 明确失败与重放时的清理手法**（见下方约束 2）。

### e) 内联门槛两种做法，推荐哪种？
- **判断：强烈推荐前者——改官方 `IMetadataStorage.h` + `DiskObjectStorageTransaction.cpp:419`（约 5 行 `#if CLICKHOUSE_CLOUD` 挂接点）。**
- **理由**：
  1. 官方 `MergeTreeSettings.cpp:1661-1667` 明确说明该设置的目的是“*saving one blob write and read per small file*”，官方 `DiskObjectStorageTransaction.cpp:417-421` 已完整做好 `WriteBufferInlineOrBlob`。
  2. 备选方案（合成时从 S3 读回改内联、原对象进死队列再由 BlobKiller 删）把每个小文件从“1 次 S3 PUT”恶化成“1 次 PUT + 1 次 GET + 1 次 Keeper 死对象入队 + 1 次 S3 DELETE”，既违背设置初衷又比官方别扭得多（属于为少改 5 行挂接点而绕远路）。
  3. ~5 行 `#if CLICKHOUSE_CLOUD` 挂接点对非 Cloud/非 Keeper 盘零影响，远小于第 11 步 `Context.cpp`（+72 行），且天然覆盖全部写入/合并/变更/补丁/投影路径。

---

## 三、逻辑边界与官方接续核查（编码前必须落实的 3 条约束）

本轮已无架构级偏离（官方 `MetadataStorageFromMemory`、事件/指标、`refcount` 父节点 `numChildren`、紧凑 outdated 开关均接续正确，且删去了第 1 轮对 `MutateTask.cpp:528-530` 的误引与“公开树没人调用”的不当理由）。编码前只需把以下 3 条实现细则落准，代码审查时会重点核对：

1. **A.3 排除表下非分片保留目录 & `blobs.list` 内投影子目录创建**：
   - A.3 判定“父目录是登记过的表目录的新建目录”时，必须排除 `detached`（以及 `tmp`/`moving` 等容器目录），否则首次 `DETACH` 执行 `createDirectoryRecursive(<表目录>/detached/<分片>)` 会把 `<表目录>/detached` 本身误判为分片目录并建出 `detached/blobs.list`。
   - 对已含 `blobs.list` 的目录（如 `FREEZE` 逐文件克隆带 `PROJECTION` 的分片 `shadow/.../<分片>/proj.proj`），在其下调用 `createDirectory` 必须建在 `blobs.list` 的内存目录树里，绝不能在 Keeper 上建真实子目录节点（否则同时破坏 `createHardLink` 与 F.6 缓存键不加 `cversion`/`pzxid` 的前提）。
2. **D.6 物化副本在明确失败与 `replayOperations()` 时的孤儿清理**：
   - 物化复制发生在私有 `MetadataStorageFromKeeperTransaction` 回放期，复制出的新对象不在 `DiskObjectStorageTransaction::written_blobs` 中；**且当提交 multi 明确失败时，失败的 multi 不会把任何请求提交到死对象队列**。
   - 因此，必须在 `commitImpl` 返回明确用户错误（如 `ZBADVERSION`/`ZNODEEXISTS`）、`commit()` 经 `_transactions` 判明未提交、以及 `replayOperations()` 清空上一轮状态重放之前，对本轮物化复制出的未发布新对象**主动调用对象存储 `removeObjects` 物理删（或单独提交一笔入死对象队列）**，避免并发冲突重放泄漏孤儿对象。
3. **`FREEZE` 并发与幂等细节**：
   - `setReadOnly` 遇到 `blobs.list` 内记录已是 `read_only = true` 时直接跳过不改写节点；
   - `createHardLink` 遇到目标逻辑文件已存在于 `blobs.list` 时抛 `FILE_ALREADY_EXISTS`，不覆盖且不重复递增 `refcount`。

---

**结论：放行。** 建议用户批准 G 节约 5 行官方内联挂接点后，按修正计划及上述 3 条约束进入实现。
