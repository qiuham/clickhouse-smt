# 第 12 步：`blobs.list` 模式和紧凑 outdated 格式

分支 `smt-official`，基于 `f25c4f6a9`（第 11 步）。依据：设计稿第 3.2、4.5–4.7、6.1、11 节（第 12 行）、14 节第 9/25 条、15.2 第 2 条。

## 一、实施计划（第 1 轮已改）

**结论**：紧凑 outdated 格式第 4、5 步已经做了，本步只补设置开关。`blobs.list` 是本步的主体，做在 Keeper 盘事务里：用官方 `MetadataStorageFromMemory` 当“装配器”，在提交时把一个分片的全部文件合成一个节点。（第 1 轮改）判断格式时，盘层只认实际的 `blobs.list` 节点；表的登记只决定新目录用哪种格式。只有一件事要问用户：内联设置要改 2 个官方文件才能生效（G 节）。

**现状（git grep 核过）**
- `outdated_parts/batch-NNN`：一次提交一个节点，一个节点装一批分片（`OutdatedPartsQuorumThread.h:27-46`），这就是紧凑格式。官方设置 `shared_merge_tree_use_outdated_parts_compact_format`（默认 true，`MergeTreeSettings.cpp:1609`；`SettingsChangesHistory.cpp:1603`）我们还没读。
- refcount 的增、减、合并（`MetadataStorageFromKeeper.cpp:1255-1291`）已有，没有调用者。`blobs.list` 的两个设置已声明（`MergeTreeSettings.cpp:1655-1668`），我们没读。
- 官方事件、指标已声明，我们还没加：`SharedMergeTreeBlobsList{Parts,Blobs,InlineFiles}Written`（`ProfileEvents.cpp:1393-1395`）、`...BlobRefCounterSharedBlobs`（`:1419`）、`...BlobRefCounterNodes`（`CurrentMetrics.cpp:463`）。

**要改的文件**
| 文件 | 改什么 |
|---|---|
| `Keeper/KeeperBlobsList.{h,cpp}`（新） | 外层编码；载入成装配器；合成节点 |
| `Keeper/MetadataStorageFromKeeper.{h,cpp}` | 表登记；判断格式；读、写、删、改名、硬链接、`setReadOnly` 按格式分开；物化副本；`getInlineFileMaxBytes` |
| `Keeper/MetadataStorageFromKeeperCache.cpp` | 解析结果挂在 `blobs.list` 节点的缓存项上 |
| `Keeper/KeeperBlobManager.{h,cpp}` | 用真实子节点数报 refcount 指标；死对象带真实大小；改 `.h:23` 的笔误 |
| `StorageSharedMergeTree.{h,cpp}` | 启动、改设置时向盘登记，停表、DROP 时注销；超大请求的报错加上新设置 |
| `SharedMergeTreePartsRemover.cpp` | 超过一个 multi 时，`blobs.list` 分片按逻辑文件分批删 |
| `SharedMergeTreeInterserverEndpoints.cpp` | 对端拉取从解析结果里列逻辑文件 |
| `OutdatedPartsQuorumThread.{h,cpp}` 及 5 处写 outdated 的地方 | 公共函数 `makeOutdatedRequests` |
| `IMetadataStorage.h`、`DiskObjectStorageTransaction.cpp`（官方，**要问用户**） | 内联门槛的挂接点，共约 5 行，见 G 节 |

**A. 格式判定（第 1 轮改）**
1. 只认实际节点：目录下有 `blobs.list` 子节点，这个目录就是 `blobs.list` 分片，否则就是每文件格式。来源分片、已存在的目标分片，都按这条判。
2. 新目录用哪种格式，看表的登记。表启动时把 `(表目录, 开关, 内联门槛)` 登记到盘实例上；`ALTER MODIFY SETTING` 时更新；停表、DROP 时注销。登记是盘实例的状态，不是线程内状态，`MergeTask` 跨线程分步执行也不受影响。
3. 哪些是“新分片目录”：本事务新建的目录，父目录是登记过的表目录，或者是它的 `detached/`，或者路径以 `shadow/*/<表目录>` 结尾。【推断】
4. 先写 `tmp_*` 再改名：现有事务会把一串 `moveDirectory` 折叠到最终路径（设计 4.1）。所以装配器在回放收尾时才接手：把最终目录下暂存的文件节点转进装配器，`tmp_*` 路径不会出现在 Keeper 里。`blobs.list` 里只存相对分片目录的路径，例如 `columns.txt`、`p.proj/data.bin`，所以整个目录改名、DETACH、ATTACH 时只搬节点，不改内容。
5. 盘层的硬性防线：硬链接遇到没有登记的跨格式情况，直接报错。`links/` 和 `refcount/` 绝不混用。

**B. 写入口覆盖矩阵（第 1 轮改）**
| 入口 | 提交方式 | 新目录 | 说明 |
|---|---|---|---|
| 写入 `Sink.cpp:839` | `tryCommitTransaction` | `tmp_insert_*` → 分片 | 按 A.4 折叠 |
| 补丁、轻量更新 `SinkPatch.cpp:143` | `commitTransaction`，走 `commit()` 和 `_transactions` 证明 | `tmp_*` → 分片 | 同上 |
| 合并、变更 `MergeMutateTask.cpp:413` | `tryCommitTransaction` | `tmp_merge_*`、`tmp_mut_*` | 变更时的硬链接按 D 节 |
| 分区命令 `PartitionCommands.cpp:777, 919, 1207, 1320` | 我们自己的元数据事务 + 附加请求 | 分片、`detached/<名>` | `hardlinkPart` 按 D 节 |
| ATTACH `:1079` | 同上 | `moveDirectory(detached → 分片)` | 整节点搬，格式不变 |
| FREEZE（基类）`MergeTreeData.cpp:11745-11756` | 逐文件调用 `setReadOnly` 和 `createHardLink`，每个文件一次 `commit()` | `shadow/<名>/<表目录>/<分片>` | E 节 |
| UNFREEZE、DROP TABLE `StorageSharedMergeTree.cpp:764`、删 detached | `removeSharedRecursiveWithLimit`，分批 | 无 | F 节 |
| 备份恢复 | 第 13 步 | | 本步不做 |

**C. 合成和提交**
1. 收尾时：如果目录已存在，先把旧的 `blobs.list` 载入装配器（刚载入的装配器没有共享标记，`MetadataStorageFromMemory.h:92-94`），再按顺序转入本事务的操作。最后调用 `getSerializedMetadata(全部文件)`，它会把 ref_count 清成 0（`.cpp:137-148`）。
2. （第 1 轮改）释放对象按来源分三类，`takePendingOwnRemovals()` 的结果逐个归类：本事务新上传、从没发布过的对象，直接进死对象队列，不加 `CheckNotExists`；从旧 `blobs.list` 载入的对象，走 refcount 减一；本事务借来又被覆盖的对象，抵掉那次借用。`takeReplicationRecords()` 转给现有的 `recordBlobsReplication`。两者都在提交前取走（`.cpp:222-237`）。
3. （第 1 轮改）外层编码：格式版本号、文件数、总字节数，后面是每个文件的“相对路径 + 标准记录”。节点自己的 version、czxid 不写进内容，因为它们是 Keeper 给的，写进去会自相矛盾。如果合成后超过客户端的 `max_request_size`，提交前就拒绝，报错里给两条路：调大 `max_request_size`，或者关掉 `blobs.list`。不会只发布一部分。
4. （第 1 轮改）`replayOperations()` 碰撞重来时（`.cpp:1352-1362`），装配器状态和 `nodes`、`refcount_changes` 一起清空。D 每次 `tryCommit` 都会新建元数据事务，所以重试天然是一个新装配器。
5. 记事件：`BlobsListPartsWritten` 加 1，`BlobsWritten` 加对象数，`InlineFilesWritten` 加内联文件数。

**D. 借用和物化副本（第 1 轮改：照设计 4.5）**
1. 目标格式只看表的登记。来源和目标同格式时才共享：每文件 → 每文件，走现有的 `links/`；`blobs.list` → `blobs.list`，借用对象。
2. 借用：装配器写入同样的对象，并打共享标记（`.cpp:376-392`，单测 `gtest…:87-101`）；Keeper 侧 refcount 加一，记 `...SharedBlobs` 事件。refcount 的加减按“最终 `blobs.list` 里实际还在的借用对象”算净变化。
3. 逐个核对来源文件的实例：
   - 如果来源是 `blobs.list`，核它所在节点的 `CheckStat(version, czxid)`。其中任何一条记录变了，节点版本都会变，所以一次检查就覆盖节点里的全部记录。
   - 如果来源是每文件，逐个核文件节点。
   - 这些检查、refcount 的建/加/减/删、死对象入队都放在同一个 multi 里，任何一项不符，整个 multi 失败。删来源那边已有 `CheckNotExists(refcount)`（第 1 步），所以借用和删来源同时发生时，必有一方失败。
4. 结果未知时不会重复加减：重试从当前 Keeper 状态重算。如果上一次其实成功了，目标目录已经存在，`Create` 会失败；表层另有证据，也不会再发。
5. 同一个分片里，两条记录指向同一个对象：装配器的 `findRecordOfBlobUnlocked` 会触发 `chassert(!found)`（`.cpp:159-178`，`:169`）。遇到这种情况就显式报错，不支持。refcount 按“分片”计数，不按“记录”（`CurrentMetrics.cpp:463`）。【推断】
6. 跨格式就物化：用登记时传入的对象存储，在回放时做服务端复制，换成新键，再按目标格式写记录（内联内容直接带过去）。孤儿对象怎么收：
   - 明确失败：把复制出的对象放进现有死对象队列。
   - 走 `commit()` 的路径：复用 `_transactions` 的判定，判明没提交时，抛错前先把复制出的对象放进死对象队列。
   - 走 `tryCommit` 且结果未知：留给垃圾清理程序（设计 4.4 的崩溃窗口）。
   - 不新建任何节点。

**E. FREEZE、`setReadOnly`（第 1 轮改）**
- 保留第 7 步“照基类”的决定。`setReadOnly` 落在 `blobs.list` 文件上时，带 CAS 改写节点里那条记录的只读标志（设计 4.7：只读标志保留）。硬链接到 `shadow/...` 时按 D 节处理，每个文件一次 CAS 改写。代价是每个分片 O(文件数²) 字节，测试里量出来。
- 不采用 agy 建议的 `external_transaction` 单事务：基类 `freezePartitionsByMatcher` 是私有的，也不是虚函数（`MergeTreeData.h:1922`），要用它就得在我们这边抄一份基类逻辑。

**F. 读、删、缓存（第 1 轮改）**
1. 文件在投影子目录里时，`blobs.list` 在上一级目录：查一个路径时，先查它自己，不存在再往上最多查两层（分片目录、投影目录）。先看缓存，每文件目录不多读 Keeper。
2. `listDirectory`、`iterateDirectory`、`isDirectoryEmpty`、`existsFile` 只返回逻辑文件，不返回 `blobs.list` 本身。`listSubtreePostOrder` 这类内部工具才能看到原始节点。
3. `getHardlinkCount`：`blobs.list` 里的文件取 refcount 的 n − 1，没有计数节点就是 0。【推断】
4. 删除：一个事务里对 `blobs.list` 分片的 `unlinkFile`、`removeDirectory`、`removeRecursive(谓词)` 都先进装配器。谓词为假的文件只删记录，不释放对象。装配器删空、目录也删掉时，删 `blobs.list` 和目录节点。所以 DROP TABLE、UNFREEZE 的分批删除（`DiskObjectStorage.cpp:696-746`）照常工作，每批改写一次节点。
5. PartsRemover：整分片一个 multi 放不下时（每个对象一条 `CheckNotExists` 或 refcount 请求），按逻辑文件分批改写 `blobs.list`（带 CAS），最后一批删节点。迟到的旧批会因为版本不符而失败。
6. 缓存：解析结果挂在 `blobs.list` 节点的缓存项上，键是它的 (czxid, version)，再加上分片目录的 czxid。缓存的失效、子树失效、`drop`、TTL、`MAX_NODES` 淘汰都随这个节点一起生效。元数据提示灌进来的节点带的是真实的 stat，按同样的键懒解析，不用加协议字段。
7. 对端拉取：缓存子树里只有目录和 `blobs.list` 两个节点。端点要从解析结果里列出逻辑小文件，在内存里核对大小。

**G. 内联门槛（第 1 轮改，要问用户）**
- 核过：写分片用的 `WriteSettings` 都来自 `Context::getWriteSettings()`（`MergeTreeDataWriter.cpp:1034`、`MergeTask.cpp:1161, 3171`、`MutateTask.cpp:1858`），它不设内联门槛（`Context.cpp:9093-9116`）。D 只看调用方传入的门槛（`DiskObjectStorageTransaction.cpp:417-419`）。D 和 `WriteSettings.h` 里都没有 CLOUD 块。我们的代码里没有挂接点。
- 推荐（改 2 个官方文件，约 5 行）：在 `IMetadataStorage.h` 加一个 CLOUD 块，里面是默认返回 0 的 `getInlineFileMaxBytes(path)`。`DiskObjectStorageTransaction.cpp:419` 改成取 `max(调用方门槛, 盘给的门槛)`。我们的盘按登记返回表的门槛。依据：官方事件 `SharedMergeTreeBlobsListInlineFilesWritten` 和设置说明都写明官方确实内联。
- 备选（不改官方文件）：合成时把不超过门槛的单对象文件从 S3 读回来改成内联，原对象进死对象队列。代价是写入时多一次读、一次删，只省以后的读。
- 用户定之前：门槛不是 0 时，建表和改设置都直接报错，不静默忽略。

**H. outdated 格式开关**：`makeOutdatedRequests(批, compact)`，5 个写入口统一用它。设置为 true 时和现在一样。设置为 false 时一个分片一个 `outdated_parts/part-NNN` 顺序节点，文本格式还是 `OutdatedPartsBatch`。读的一方不按前缀过滤（`OutdatedPartsQuorumThread.cpp:306`、`SharedMergeTreeMutations.cpp:809`），两种节点可以并存。【推断】

**【推断】清单**：不走 `wrapWithMemoryMetadata`（改了设计 4.7 第 2 条，理由见二、a）；外层编码和节点位置；“新分片目录”的认定规则；同一分片内不允许共享同一个对象；`getHardlinkCount` 的取法；物化副本在回放时做；设置关时一个分片一个 outdated 节点。

**风险**：宽表的 `blobs.list` 超过 1 MB（C.3 提交前拒绝）；FREEZE 是 O(文件数²) 字节；物化副本让提交时间变长；在 `tryCommit` 结果未知时，复制出的对象只能靠垃圾清理程序收；关掉紧凑格式后，一次大合并在一个 multi 里有几百个 Create，更容易撞 `max_request_size`。

**测试计划**（`test/step12-compact/step12_test.sh`，接进 `run_all.sh`）
1. 两张表，设置一张关、一张开，跑同样的负载：Wide、Compact、带 `PROJECTION` 的各写 20 个分片 → 合并 → `ALTER UPDATE`（会走硬链接）→ 轻量删除、轻量更新 → `REPLACE PARTITION` → `DETACH`/`ATTACH` → `FREEZE`/`UNFREEZE` → `DROP TABLE`（同时有两种格式的分片和 `detached/`）。比对：查询结果、校验和一致；用 `keeper-client find` 数节点，开的表每个活跃分片 2 个节点，打印两边的节点数和比值。
2. 共享和物化：同格式变更后 refcount 节点数 > 0，`...SharedBlobs` > 0。设置改开以后，变更老分片会物化成 `blobs.list`。全部删掉后，计数节点归零，S3 对象数回到基线，每个对象只进一次死对象队列，死对象带真实大小。
3. 单项：`getHardlinkCount` 是 n − 1；最后一个所有者；整目录改名；PartsRemover 分批；超限提交前拒绝；同一分片内共享对象报错；未登记的跨格式硬链接报错。
4. 并发和故障：借用和删来源对撞；refcount 碰撞后重来；用 `smt_commit_write_zk_fail_after_op` 制造丢回包再重发，对象不丢、不重复删；两台副本同时 `FREEZE WITH NAME` 同一个分片。
5. 重启、第二副本冷加载、对端拉取：读到逻辑文件，对端拉取的命中数 > 0。
6. outdated：两种设置下各合并 10 个分片，节点数一个是 1、一个是 10。运行中切换设置，`batch-` 和 `part-` 两种节点并存，都能清理掉。
7. 内联：门槛不是 0 时，按用户的决定测内联事件 > 0，或者测报错。
8. 两种模式各跑一遍：`common.sh` 的 `setup_env` 在 `SMT_BLOBS=1` 时往 `<merge_tree>` 加上开关，`run_all.sh` 再跑一遍第 4、5、7、8、9 步，输出 `stepN-blobs.out`，汇总时并排给出两种模式的 PASS 数。

## 二、第 1 轮审查处理

审查文件：`review-openai-step12-plan-1.md`、`review-agy-step12-plan-1.md`，两家都是“必须改”。下面按协调者的 6 条决定处理。

**a) 不走 `wrapWithMemoryMetadata`**：两家都同意。理由改写为：内存元数据存储的事务带不了表层附加请求，会破坏盘和表的原子 multi（`MetadataStorageFromMemory.cpp:222-244`）；它的 `createHardLink` 直接报错（`:346-349`），变更的硬链接就会失败。“公开树没人调用”不当理由。

| 审查项 | 处理 |
|---|---|
| openai M1、agy M1（线程守卫、`tmp_*`、SinkPatch） | 改。A 节：只认实际节点；表登记只当新目录的提示；`tmp_*` 靠现有折叠在收尾时转入；只存相对路径；B 节列覆盖矩阵，含 SinkPatch 的 `commitTransaction` |
| openai M3、agy b（跨格式） | 改。D 节：照设计 4.5 物化副本；目标格式看表设置；删掉对 `MutateTask.cpp:528-530` 的误引；未预期的跨格式报错；写清孤儿对象怎么收 |
| openai M2（refcount 原子性） | 改。D.3、D.4 |
| openai M4、agy c（内联） | 改。G 节：核过我们的代码里没有挂接点；最小官方改法要问用户；用户定之前，门槛不是 0 就报错 |
| agy M2（FREEZE、`setReadOnly`） | 改。E 节：支持 `setReadOnly`；保留照基类；不采用 `external_transaction`，理由写在 E 节 |
| agy M3（DROP、UNFREEZE、PartsRemover 超包） | 改。F.4、F.5 |
| agy M4（投影、隐藏 `blobs.list`、对端拉取） | 改。F.1、F.2、F.7 |
| agy M5（`chassert`、自建又覆盖的对象、重放） | 改。D.5、C.2、C.4。按分片计数，不按记录：依据是官方指标原文“blobs shared by 2+ blob-list parts”，不按 agy 说的逐记录减 |
| agy M6（缓存生命周期） | 改。F.6 |
| openai 建议 1（编码带版本等，超限预拒） | 做。C.3。不把节点自己的版本写进内容，理由见 C.3 |
| openai 建议 2（缓存键加 cversion/pzxid） | 部分做：键里加分片目录的 czxid。cversion/pzxid 不加：分片目录下只有 `blobs.list` 一个子节点，它的 version 已经覆盖了内容变化 |
| openai 建议 3、agy S3（测试） | 做。测试第 1、3、4 条 |
| openai 建议 4、agy S1（outdated） | 做。H 节、风险、测试第 6 条 |
| openai 建议 5（真实指标，不造新节点） | 做。用 refcount 父节点 stat 里的 `numChildren`，一次读拿到真实数；不新建节点 |
| agy S2（死对象带真实大小） | 做。KeeperBlobManager 那一行 |

## 三、第 2 轮审查处理

审查文件：`review-agy-step12-plan-2.md`（放行）、`review-openai-step12-plan-2.md`（只剩内联门槛一项）。计划已批准，可以开工。

**用户决定（2026-12-18）**：内联门槛采用推荐做法。在 `IMetadataStorage.h` 的 `#if CLICKHOUSE_CLOUD` 里加一个默认返回 0 的 `getInlineFileMaxBytes(path)`；`DiskObjectStorageTransaction.cpp:419` 改成取 `max(调用方门槛, 盘门槛)`，也放在 CLOUD 块里，共约 5 行。官方文件只改这 2 个。G 节里“门槛不是 0 就报错”作废，改为真的生效，并记事件 `SharedMergeTreeBlobsListInlineFilesWritten`。

**实现约束（代码审查会重点核）**
1. 判定新分片目录时，排除 `detached`、`tmp*`、`moving` 等保留的容器目录，防止建出 `detached/blobs.list`。在已有 `blobs.list` 的目录下调用 `createDirectory`（例如 FREEZE 带投影），目录建在 `blobs.list` 的内部树里，不在 Keeper 上建真实子目录。`blobs.list` 分片目录在 Keeper 上严格只有 `blobs.list` 一个子节点，这是缓存键不加 cversion/pzxid 的前提。普通每文件目录仍按原来完整的 stat 和失效规则。
2. 物化副本复制出的对象不在 D 的 `written_blobs` 里。下面三种情况都要主动清理（`removeObjects`，或者入死对象队列），不能泄漏：
   - multi 明确失败；
   - `commit()` 经 `_transactions` 判明没提交；
   - `replayOperations()` 重放之前。
3. FREEZE 逐文件 CAS：`setReadOnly` 遇到记录已经是只读就直接跳过，不改写；`createHardLink` 遇到目标逻辑文件已存在就抛 `FILE_ALREADY_EXISTS`，不覆盖，也不重复加 refcount。补并发 `FREEZE WITH NAME` 测试，还要测 FREEZE 之后的 `getStorageObjects` 和 UNFREEZE 之后的引用数。
4. 借用多个来源时，每个来源记录都进入同一个 CAS 集合；结果未知时不重复加减。`tryCommit` 重试和 `commit()` 重放都从当前状态重算。

## 四、实现和测试结果

**结论**：第 12 步已按计划实现，没有提交、没有推送。第 12 步新测试 56 项全过。第 4、5、7、8、9 步的两种模式各跑一遍，修正后全过。全量 `run_all.sh` 的结果见本节最后。时间都是北京时间。

**改动文件**（`git diff --numstat`，加/删行数）
| 文件 | 加 | 删 | 内容 |
|---|---|---|---|
| `Keeper/KeeperBlobsList.{h,cpp}`（新） | 259 | 0 | 外层编码（版本、文件数、总字节）；解码时校验；读用视图（官方 `MetadataStorageFromMemory` 管目录结构） |
| `Keeper/MetadataStorageFromKeeper.cpp` | 846 | 30 | 表登记；读路径按分片判断格式；事务里的 `blobs.list` 暂存、合成、计数、物化副本、超限预拒；refcount 冲突重放；refcount 指标 |
| `Keeper/MetadataStorageFromKeeper.h` | 129 | 1 | 同上的声明 |
| `Keeper/KeeperBlobManager.h` | 3 | 1 | `refcountRoot()`；改了笔误（原来把事件写成指标） |
| `StorageSharedMergeTree.{h,cpp}` | 46 | 0 | 共享目录初始化后向盘登记，shutdown 和析构时注销 |
| `OutdatedPartsQuorumThread.{h,cpp}` | 31 | 1 | `OutdatedPartsBatch::addCreateRequests`、`useCompactFormat` |
| `ReduceBlockingPartsTask.cpp`、`MergeMutateTask.cpp`、`PartitionCommands.cpp` | 4 | 6 | 写 outdated 的 5 处都改用上面的公共函数 |
| `SharedMergeTreeInterserverEndpoints.cpp` | 15 | 6 | 对端拉取从 `blobs.list` 里列出逻辑文件 |
| `SharedMergeTreeSink.cpp` | 2 | 1 | 超大请求的报错加上新设置 |
| `IMetadataStorage.h`（官方） | 6 | 0 | 见下 |
| `DiskObjectStorageTransaction.cpp`（官方） | 5 | 1 | 见下 |
| 测试：`test/step12-compact/step12_test.sh`（新，170 行）；`step2-engine/common.sh`（`SMT_BLOBS=1`）；`step2-engine/run_all.sh`；`step5-deletion/step5_test.sh` | | | 见测试结果 |

**官方文件改动原样**（只改了这 2 个，都在 `#if CLICKHOUSE_CLOUD` 里）：
```diff
--- a/src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h
+++ b/src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h
@@ -195,6 +195,12 @@ public:
     virtual bool supportsInlineData() const { return false; }
 
+#if CLICKHOUSE_CLOUD
+    /// The inline threshold the storage itself asks for the file at `path` (0: none); the writer takes the larger of it and
+    /// `WriteSettings::inline_file_max_bytes`.
+    virtual size_t getInlineFileMaxBytes(const std::string & /* path */) const { return 0; }
+#endif
+
--- a/src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp
+++ b/src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp
@@ -415,8 +415,12 @@
     /// Defer the inline-vs-blob decision until the size is known (see `WriteBufferInlineOrBlob`).
-    const size_t max_inline_bytes
+    size_t max_inline_bytes
         = (mode == WriteMode::Rewrite && metadata_storage->supportsInlineData()) ? settings.inline_file_max_bytes : 0;
+#if CLICKHOUSE_CLOUD
+    if (mode == WriteMode::Rewrite && metadata_storage->supportsInlineData())
+        max_inline_bytes = std::max(max_inline_bytes, metadata_storage->getInlineFileMaxBytes(path));
+#endif
```

**内联挂接点【推断】（用户 2026-12-18 两次确认按此做）**
- 有官方痕迹的部分：
  - 设置 `shared_merge_tree_blobs_list_inline_file_max_bytes`（`MergeTreeSettings.cpp:1661-1668`）；
  - 事件 `SharedMergeTreeBlobsListInlineFilesWritten`（`ProfileEvents.cpp:1395`）；
  - 内联管道 `DiskObjectStorageTransaction.cpp:417-419` 的 `WriteBufferInlineOrBlob`；
  - 单测 `gtest_metadata_storage_from_memory.cpp`（`SmallWritesAreInlinedByTheTransaction`）。
- 没有痕迹的部分：官方怎样把表的门槛传进 `WriteSettings`。开源树里没有任何地方把 `inline_file_max_bytes` 设成非 0（`git grep` 核过）。
- 为什么在盘层取门槛：`MergeTask.cpp:1161, 3171`、`MergeTreeDataWriter.cpp:1034`、`MutateTask.cpp:1858` 这些写入点都用 `context->getWriteSettings()`，拿不到表；`Context::getWriteSettings`（`Context.cpp:9093-9116`）也不设这个值。在盘层挂接一处，就能覆盖写入、合并、变更、补丁、投影全部写路径。

**和计划不同的地方（如实写）**
1. 计划 C.1、C.2 写的是“用 `getSerializedMetadata` 合成、用 `takePendingOwnRemovals` 归类释放”。实际做法：
   - 盘事务把 `blobs.list` 分片的文件当作“没有自己节点”的暂存项，现有的改名、删除、递归删除、`tmp_*` 折叠逻辑原样复用。
   - 收尾时，对每个对象算“持有它的分片数”在本事务前后的变化：
     - 本事务新写的对象，最后没人持有就直接入死对象队列（不加 `CheckNotExists`）；
     - 已有的对象，按前后差值加减 refcount，减到 0 就入队。
   - 结果和 C.2 的三类归类相同。
   - 合成直接用 `DiskObjectStorageMetadata::serializeToString`，ref_count 置 0，产出的格式和 `getSerializedMetadata` 一样。原因：官方 `MetadataStorageFromMemory` 没有只读标志的写入口，FREEZE 要保留只读标志（约束 3）。
   - 官方 `MetadataStorageFromMemory` 只用在读路径，管目录结构和列目录。
2. 计划没想到的一个冲突：两台服务器同时开始共享同一个对象，会都去建它的 refcount 节点，后一方得到 `ZNODEEXISTS`。全量测试里第 7 步 blobs 模式的“两台同时 FREEZE WITH NAME”测出了这个问题。改法：普通 `commit()` 在 refcount 节点上遇到 `ZNODEEXISTS` 或 `ZNONODE` 时，按内部 CAS 冲突从当前状态重放，和已有的 ZBADVERSION 重放是同一条路径。`tryCommit` 不变，冲突仍交给调用方判定。
3. 第 5 步的“分批删除”检查只适用于每文件格式：在 blobs.list 模式下，300 列的分片是一个节点，一个 multi 就能删完。测试已改为按模式断言。

**实现约束落实**（对应第三节）
1. 新分片目录判定排除 `detached`、`moving`、`tmp` 这几个容器目录。在 `blobs.list` 分片里建目录，只进 `blobs.list` 的内部树。Keeper 上的分片目录只有 `blobs.list` 一个子节点：测试第 1 节核了 `get_direct_children_number = 1`；DETACH 测了“不会建出 `detached/blobs.list`”。
2. 物化副本复制出的对象记在事务里，下面这些情况都会删掉：
   - multi 明确失败（事务析构时删）；
   - `commit()` 判明没提交；
   - `replayOperations()` 重放之前；
   - 提交前就抛错（析构时删）。
   - 只有提交成功或结果未知时才保留；结果未知、最后又没提交的副本，交给垃圾清理程序。
3. `setReadOnly` 遇到记录已经是只读就不改写；`createHardLink` 遇到目标已存在就抛 `FILE_ALREADY_EXISTS`。测试覆盖了两台同时 FREEZE WITH NAME，以及重复 FREEZE。
4. 每个借用来源都核它所在 `blobs.list` 节点的 (version, czxid)，和 refcount 的增减、死对象入队放在同一个 multi。重试都从当前状态重算。

**测试结果**（构建机，二进制编译于 20:50；改了 refcount 冲突后重编于 21:28）
| 测试 | 每文件模式 | blobs.list 模式 |
|---|---|---|
| 第 12 步新测试 `step12_test.sh` | 56 项全过（同一脚本里两种模式对比） | 同左 |
| 第 4 步 | 72 / 0 失败 | 72 / 0 |
| 第 5 步 | 57 / 0 | 56 / 1 → 改测试断言后 57 / 0 |
| 第 7 步 | 111 / 0 | 108 / 2（refcount 冲突）→ 修复后 111 / 0 |
| 第 8 步 | 79 / 0 | 77 / 2（第 18 节“第二个 ALTER 报 CANNOT_ASSIGN_ALTER”）→ 同一二进制重跑 79 / 0。推断是时序抖动：测试紧接着发第二个 ALTER，没有等本副本应用第一个；没有找到和 blobs.list 有关的原因 |
| 第 9 步 | 36 / 0 | 36 / 0 |

**节点数对比**（`step12_test.sh` 第 1 节，20 个带投影的 Wide 分片）：每文件模式 622 个节点，blobs.list 模式 42 个（每个分片 2 个，再加 `detached`、`format_version.txt`）。

**没有覆盖的项**
- 同一分片内两个文件共用一个对象时报错；未登记的跨格式硬链接报错：SQL 触发不了，只有代码路径，没有测试。
- 在 blobs.list 格式上用 `smt_commit_write_zk_fail_after_op` 制造丢回包再重发；借用和删来源对撞：没有专门测（第 4、7 步 blobs 模式里的故障点用例间接经过这些路径）。
- PartsRemover 对 blobs.list 分片的分批路径：300 列的分片一个 multi 就能删完，没有走到分批；要走到它需要更宽的表或更小的上限。
- `getHardlinkCount` 的 n − 1、FREEZE 之后的 `getStorageObjects`：没有 SQL 入口，没测。`system.remote_data_paths` 不列共享盘上 `shared_merge_tree/` 下的文件，用不上。
- 第 11 步对端拉取的 blobs.list 模式没有重跑（本步约定只重跑第 4、5、7、8、9 步），只在第 12 步测了“冷副本重启后能读”。

**全量 `run_all.sh`**（21:45 到 22:33，用修复后的二进制；结果文件在构建机 `/work/test-official-step2/r12full.txt`）
| 步 | 第 2 步 | 3 | 4 | 5 | 6 | 7 | 8 | fix1 | 9 | 10 | 11 | 12 | 4 blobs | 5 blobs | 7 blobs | 8 blobs | 9 blobs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 通过 / 失败 | 112/0 | 39/0 | 72/0 | 56/1 | 48/0 | 111/0 | 79/0 | 33/0 | 36/0 | 14/0 | 50/0 | 56/0 | 72/0 | 57/0 | 111/0 | 79/0 | 36/0 |

- 第 5 步每文件模式失败 1 项：第 10 节“the six stay outdated”拿到 5，期望 6。
  - 原因（推断）：测试先往 `condemned_parts` 插一条假记录，再插它的 `lock`。s2 的 PartsKiller 每 1 秒跑一次，在两次插入之间按 ABA 规则把这条假记录删了，所以随后插 `lock` 时报 `No node`。
  - 这是测试和后台线程的时序竞争，和本步改动无关。
  - 依据：同一二进制单独重跑第 5 步（22:33 到 22:38），57 项全过；之前两次运行也都是 57 项全过。
- 合计：除上面这 1 项时序失败外，全部通过。

## 五、第 1 轮代码审查处理

**结论**：agy 的 6 处、openai 的 4 处必须改，都已处理。按两家意见改完后跑全量，又发现并修了 3 个问题，另改了一处测试（见 5.3）。其中 1 处改法和第 2 轮约束的字面不同（5.3 第 3 条），请两家复审判断。最终全量结果见 5.5。

### 5.1 agy 的 6 处

| 条目 | 处理 |
|---|---|
| M1 `kept_objects` 漏减计数，共享对象泄漏 | refcount 改成按“持有该对象的分片数”在事务前后的差算（`finalizeBlobsLists`）。`kept_objects` 只决定最后归零时入不入死对象队列，不再跳过减计数。 |
| M2 关表先注销登记，和写入/合并竞态 | `unregisterBlobsListTable()` 移到 `partialShutdown()` 之后（`StorageSharedMergeTree::shutdown`）。 |
| M3 解码 `blobs.list` 越界、校验不全 | `KeeperBlobsList::decode` 先查 `total_bytes`、`count` 和节点大小，再逐条查长度；拒绝空段、`.`、`..`、目录项带记录、重复路径；`encode` 写前也拒。头文件注释和检查位置对齐。 |
| M4 清缓存漏了 `blobs.list` | `invalidateCache` 和 `invalidateCacheSubtree` 都调 `invalidateBlobsListsAbove`，清该路径和上两级的 `blobs.list` 节点与解析缓存。 |
| M5 `tryCommit` 把发送前准备期的错报成结果未知 | `Coordination::Exception` 保留硬件错误码；其它发送前异常一律记为 `ZBADARGUMENTS`（确定没提交）。日志不再用裸 `throw;`（见 5.3 第 1 条）。 |
| M6 两项必补测试 | `step12_test.sh` 加了第 11 节（丢回包后重发：插入和共享对象的变更）和第 13 节（对端拉取，改法见 5.3 第 4 条）。 |

### 5.2 openai 的 4 处

| 条目 | 处理 |
|---|---|
| M1 FREEZE 逐文件 CAS 边界 | `setReadOnly` 遇到记录已经只读就跳过；`createHardLink` 遇到目标已存在默认抛 `FILE_ALREADY_EXISTS`（内容相同的幂等情形见 5.3 第 3 条）。两台同时 FREEZE 和重复 FREEZE 有测试（第 5、14 节）。 |
| M2 物化副本对象的归属 | 复制出的对象都登记进事务的 `copied_objects`。明确失败、`commit()` 判明未提交、`replayOperations()` 重放前都调 `dropCopiedObjects()` 删掉。`tryCommit` 结果未知时保留，交给垃圾清理程序。 |
| M3 `tmp_*` 到最终目录的映射 | 事务内固定：节点按 Keeper 路径存一次；`tmp_*` 改名到最终目录由现有折叠逻辑在提交收尾转进 `blobs.list` 装配。没有 object storage 能复制的跨格式硬链接直接抛错，不静默混用。 |
| M4 同分片内共享同一对象 | `KeeperBlobsList::checkObjectsUnique` 在合成前查重，冲突抛普通异常（`NOT_IMPLEMENTED`）；同一分片内硬链接也抛同错。不会走到 `MetadataStorageFromMemory` 的 `chassert`。 |

**已知缺口（M2 遗留，openai 第 2 轮再次提出）**：复制出的对象遇到“结果未知、最后又没提交”时，要靠垃圾清理程序发现。官方的垃圾清理程序放在第 13 步，现在还是空壳。**第 13 步的垃圾清理接上之前，不能声称对象回收已经闭合；它是上线阻塞依赖。** 第 12 步的测试只证明“对象不丢、不重复计数”，不证明“孤儿对象最终会被回收”。

### 5.3 第 1 轮代码后找到并修的 3 个问题，加 1 处测试修正

**1. 发送前抛错让服务器崩溃（第 8 节：宽表超过 `max_request_size`）**
- 现象：s2 收到 1200 列的写入，写进服务器日志的 Fatal 是 `Terminate called without an active exception`，s2 进程退出。
- 位置：`tryCommit` 的 `catch (...)` 调 `logCurrentExceptionNoThrow` → `tryLogCurrentException` → 官方 `getCurrentExceptionMessageAndPattern` 里的裸 `throw;`（`Exception.cpp:509`）→ `__cxa_rethrow` → `std::terminate`。
- 根因没有完全核实：反汇编里两路 catch 都经过同一次 `__cxa_begin_catch`，为什么 `throw;` 时没有活动异常，没查清。只确认崩溃点是这行裸 `throw;`。
- 改法：`logCurrentExceptionNoThrow` 改用 `std::current_exception()` + `std::rethrow_exception()` 按类型打印（`DB::Exception`、`Poco::Exception`、`std::exception`、其它），不再用 `throw;`。拿不到异常就只打一行固定文字。所有调用点一起受益。
- 结果：第 8 节通过：写入被拒，查询拿到 `max_request_size` 提示，没有发任何节点。

**2. 元数据提示被祖先失效挡住（第 11 步 blobs 模式提示命中 0–5 次，不稳定）**
- 根因：`commitImpl` 把事务里的全部节点交给 `invalidateAfterCommit`，其中包括只做版本检查的父目录（表目录、`shared_merge_tree` 根）。`cache.invalidate` 把这些父目录记进 `invalidated_paths`；`isHintBlocked` 逐级查祖先，于是那个副本上这张表的全部分片提示都被拒。日志里能看到副本提交一次合并后，`/…/shared_merge_tree` 被记了失效。
- 改法：
  - `commitImpl` 把节点分成创建、修改、删除/换类型三类，跳过虚拟节点和只检查的节点。
  - 新建节点调新的 `dropEntry()`：只清缓存条目和父目录的目录列表，不记失效（它以前不存在，缓存不会给过它旧状态）。
  - 修改的节点照旧 `invalidate()`；删除或换类型的节点照旧 `invalidateSubtree()`。缓存的失效集合和查祖先的逻辑不变。
  - 这样失效集合里只有真正改过、删过的叶子和分片目录，不再有表目录和 `shared_merge_tree` 根。
- 结果：第 11 步 blobs 模式提示命中 0–5 次变成 20 次，50 项全过。

**3. 两台副本同时 `FREEZE WITH NAME` 同一名称：失败方清理删掉共享目录**
- 现象：s1 报 `FILE_ALREADY_EXISTS`，s2 随后报 `No node`（`shadow/same/.../<分片目录>` 被删了）。
- 根因：官方 `Backup` 在非事务路径失败时，`CleanupOnFail` 调 `dst_disk->removeRecursive(destination_path)`。shadow 目录在共享盘上两个副本共用，失败的一方把另一方正在写的目录删了。官方 `ReplicatedMergeTree` 是每个副本各一份本地盘，没有这个问题；官方 SMT 怎么处理没有痕迹。
- 改法：`createHardLink` 遇到目标已存在时，先看是不是同一状态：
  - 两个 `blobs.list` 分片之间：目标已有同一文件、同一对象（记录去掉引用数后相同）→ 当作已经完成，返回；
  - 普通文件：源和目标已指向同一个链接记录 → 当作已经完成，返回；
  - 其它情况照旧抛 `FILE_ALREADY_EXISTS`，不覆盖、不重复加 refcount。
- 第 2 轮补充（openai M1）：
  - 幂等返回前给源和目标的分片节点（或文件、链接记录）标上“提交时核对版本”，multi 会检查两边的 Keeper 实例没变；任何一边变了就失败，按重放重新读 Keeper 再决定。
  - 两台同时创建同一个节点时，后到的一笔会拿到“节点已存在”。普通提交遇到它也重放一次（最多 10 次，和原来的版本冲突重放共用一条路）：重放时看到目标已存在且相同，就当完成。
- 效果：两台同时冻结同一名称都成功，shadow 只有一份；UNFREEZE 后计数回到原值。
- 【推断】这一条和 agy 第 2 轮约束的字面“遇到目标已存在抛 `FILE_ALREADY_EXISTS`”不同。不这样做，失败方一定会删共享目录，并发测试不可能有一方成功。agy 第 2 轮复审已接受。
- 已知边界：官方 `Backup` 的失败清理（删整个目标目录）没法在不动官方文件的前提下关掉。除“同名并发冻结”以外的失败（例如中途 Keeper 会话丢失）仍会跑到这个清理，可能删掉共享 shadow 目录里别的副本写的内容。要彻底关掉，得在 FREEZE 的私有挂接里用单事务复制分片，或另写清理逻辑。

**4. 第 13 节测试修正：对端拉取从“已有这份数据的副本”取**
- 写入方提交后用本地对象挂分片，不读盘，所以它自己的盘缓存里没有这份分片的元数据，供不了提示或拉取。官方设置说明也写“从已经有它的副本取”。
- 2 副本表里唯一候选是写入方，所以原测试拿不到。改成：s2 先从盘加载分片（缓存里有了），立即重启 s1（冷副本）；s1 启动时从 s2 拉取，断言 `SharedMergeTreeDataPartsFetchFromPeer > 0`。
- `cfg12` 的缓存存活时间从 5 秒改成 120 秒（s1 重启约 30 秒，5 秒过期）。

### 5.5 修复后的测试结果（用清理掉调试日志后的二进制）

- 构建机二进制编译：18:37（北京时间 01:37）前；全量 `run_all.sh`：18:37 到 19:36（北京时间 01:37 到 02:36）。
- 先单独复验：第 11 步 `blobs.list` 模式 50/0，提示命中 16 次；第 12 步 70/0；第 4 步 `blobs.list` 模式 72/0。

| 步 | 第 2 步 | 3 | 4 | 5 | 6 | 7 | 8 | fix1 | 9 | 10 | 11 | 12 | 4 blobs | 5 blobs | 7 blobs | 8 blobs | 9 blobs | 11 blobs |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 通过 / 失败 | 112/0 | 39/0 | 72/0 | 58/0 | 48/0 | 111/0 | 79/0 | 33/0 | 36/0 | 14/0 | 50/0 | 70/0 | 70/2 | 58/0 | 111/0 | 79/0 | 36/0 | 50/0 |

- 第 4 步 `blobs.list` 模式在全量里失败 2 项，都在第 15 节：
  - “35 background merges failed and were released”：期望 0，拿到 23；
  - “merged in the background”：期望 `all_0_2_1`，拿到 `all_0_2_2`。
- 同一个二进制单独重跑第 4 步 `blobs.list` 模式（北京时间 02:43 到 02:44）：72/0，第 15 节全过。
- 推断原因（没核实）：第 15 节每轮先开一个只触发一次的故障注入，再发 `OPTIMIZE FINAL` 让提交失败。若那一瞬间 s1 上有别的后台合并先触发，把这个“一次”用掉，`lk` 的合并就成功了；后面的轮次分片数变成 1，不再是期望的 3，于是连续记失败。第一次成功如果落在第 12 轮左右，就得到 23 个失败。本步改动只动缓存和日志，不碰合并提交，判断和本步无关。这个测试以前也偶发。

## 六、第 2 轮代码审查处理

**结论**：agy 第 2 轮放行（附 2 条小建议）；openai 第 2 轮要求改 2 处，已改。复验三项全过，最终全量在重跑。

**agy 的 2 条小建议**
1. `logCurrentExceptionNoThrow` 上方注释里说“编译器可能省掉 `__cxa_begin_catch`”与标准不符：已改成如实写“在 `tryCommit` 的 `catch (...)` 里调官方函数时裸 `throw;` 会 terminate，具体 ABI 原因没查清”。
2. 第 4 步第 15 节偶发失败建议加固：已在进入 35 轮循环前，对两张副本上前面所有 `SharedMergeTree` 表执行 `SYSTEM STOP MERGES d.<表>`，防止一次性的故障注入被别的后台合并先用掉。

**openai 的 M1：FREEZE 幂等硬链接要核实例**
- 两处幂等返回前，给源和目标的节点标“提交时核对版本”：`blobs.list` 分片之间是源和目标的分片节点；普通文件是源、目标文件节点和链接记录。multi 会带这些节点的版本检查，任何一边被改过就失败重放。
- 普通提交（没有附加请求）遇到“节点已存在”也多了一次重放（和版本冲突共用，最多 10 次）：两台同时创建同一节点时，后到的一笔重放时看到目标已存在且内容相同，就当完成；内容不同仍然抛 `FILE_ALREADY_EXISTS`。
- 官方 `Backup` 失败清理会删共享 shadow 目录这件事没法在不动官方代码的前提下关掉，作为已知边界写在 5.3 第 3 条。

**openai 的 M2：结果未知的孤儿对象**
- 已在 5.2 写明：第 13 步的垃圾清理接上之前，对象回收不闭合；它是上线阻塞依赖。
- 现有测试对这几面的覆盖：丢回包后重放由第 11 节（插入和共享对象的变更）测；refcount 节点冲突重放由第 14 节两台并发 `FREEZE WITH NAME` 测；第 11 节还断言共享对象的计数最后回到原值、不重复计数。

**复验结果**（二进制编译于 19:51，北京时间 03:51）
- 第 12 步：70/0。
- 第 4 步 `blobs.list` 模式（含加固后的第 15 节）：72/0。
- 第 11 步 `blobs.list` 模式：50/0，提示命中 18 次。
- 最终全量 `run_all.sh`（北京时间 03:00 到 03:55，构建机）：18 组全部 0 失败。第 2–12 步、fix1、第 4/5/7/8/9/11 步 `blobs.list` 模式：112/39/72/58/48/111/79/33/36/14/50/70，72/58/111/79/36/50，全 0 失败（第 4 步第 15 节加固后也过）。

## 七、第 3、4 轮代码审查和第 12 步结论

- agy 第 3 轮：放行（全量无新增回归即放行；全量 18 组 0 失败）。
- openai 第 3 轮：必须改。M1 并发幂等修复通过，官方 `Backup` 共享 shadow 失败清理是已知边界；M2 结果未知的孤儿对象依赖第 13 步垃圾清理，第 13 步没接通前不放行。
- openai 第 4 轮裁定（`docs/review-openai-step12-code-4.md`）：
  - 第 12 步可作为开发分支阶段提交（本地提交、不进 main、不部署）；第 13 步接通垃圾清理并与第 12 步一起验收前，不得到 main、部署或宣称完成。
  - M2：第 13 步垃圾清理是上线阻塞依赖，不在第 12 步另造回收器。
  - M1：官方 `Backup` 的共享 shadow 失败清理列为第 13 步上线阻塞项，第 13 步要给私有冻结/备份失败清理保护并补回归。
- 因此第 12 步本地提交到 `smt-official` 分支，不推送。第 13 步必须包含：垃圾清理（结果未知物化对象的跨重启发现与回收）、共享 shadow 失败清理保护。
- 另外：构建和测试环境已从 `prod-f4tk7` 的 `clickhouse-dev/builder` 迁到旧 coder 的 `ham/smt` 工作区（120 核、2 TB 内存，本地盘 `/tmp/smt`）：源码、clang-21/lld/nasm/yasm/Rust 工具链、测试脚本（路径改成 `/tmp/smt/work/...`）。在第 12 步最终源码上重新编译，冒烟跑第 2 步 112/0。

