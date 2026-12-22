# SharedMergeTree 第一版正式引擎方案（2026-12-15）

状态：初稿，待外审（agy、openai）和用户批准。批准前不写实现代码。
分支：`smt-v1`，起点官方 `v26.8.65.19-lts`（`6e37833a4`），目录 `~/work-clickhouse-smt/ClickHouse-v1`。
原型分支 `smt-upstream` 不动，只作参考（Keeper 逻辑、测试脚本、实测数据）。

参考材料（同目录）：
- `2026-12-15-shared-mergetree-design.md`：最初的设计稿（参考项目、官方设置项线索）。
- `2026-12-15-official-interface-checklist.md`：官方开源代码里的接口、设置项、故障点清单。
- `notes-insert-path.md`：官方 26.8 写入和去重路径（逐行出处）。
- `notes-merge-path.md`：官方 26.8 合并、调度、清理路径（逐行出处）。

## 1. 目标和范围

**目标**：在官方 26.8 LTS 上新增表引擎 `SharedMergeTree`。多个服务共用对象存储（S3）里的一份数据；Keeper 是唯一的事实来源；
服务之间不传数据、不互相调用。建表语法和设置项名照 ClickHouse Cloud，下游（OTel 采集器、ClickStack）不用改。

**第一版做**（日志表要用到的全部功能）：

| 功能 | 说明 |
|---|---|
| 建表、删表、DETACH/ATTACH、重启 | 多个服务建同一张表；最后一个服务删表时才删数据 |
| 写入 | 同步写入、异步写入（async insert）；写入去重（采集器重试不会写重） |
| 查询 | 和 MergeTree 一样；支持并行副本（多个服务一起算一个查询） |
| 后台合并 | 任何服务都能选、领取、执行、提交；同一批数据块只会被合并一次 |
| `OPTIMIZE [FINAL] [PARTITION]` | |
| TTL 删除 | 行级 TTL（合并时删）和 `ttl_only_drop_parts`（整块删） |
| `ALTER TABLE ... DROP PARTITION / DROP PART`、`TRUNCATE` | 直接改 Keeper 里的数据块集合 |
| `SYSTEM STOP/START MERGES`、`SYSTEM SYNC REPLICA ... LIGHTWEIGHT` | |
| 旧数据块回收 | 没有任何服务在用时才删 S3 对象 |
| 故障 | 提交到一半断 Keeper、进程被杀、Keeper 会话过期，数据不丢不重 |

**第一版不做**（明确报错 `NOT_IMPLEMENTED`，不静默忽略）：
ALTER 改表结构和改设置、数据变更（`ALTER UPDATE/DELETE`、轻量删除和更新）、
`ATTACH/REPLACE/MOVE PARTITION`、`FETCH PARTITION`、`FREEZE`、备份恢复、事务、投影。
理由：日志表用不到；每一项都要单独设计“直接改共享清单”的做法，放到第二版。

## 2. 结论：直接继承 `MergeTreeData`

`class StorageSharedMergeTree final : public MergeTreeData`，和官方的 `StorageMergeTree`、`StorageReplicatedMergeTree` 是兄弟。
证据（官方 26.8 源码）：

1. `StorageMergeTree` 和 `StorageReplicatedMergeTree` 都是 `final : public MergeTreeData`，官方共享引擎不可能继承它们。
2. `MergeTreeData.cpp:4206`：`supportsReplication() && !isSharedStorage() && allow_remote_fs_zero_copy_replication`，
   专门区分“支持多副本、又是共享存储”的 `MergeTreeData` 子类。`:4990` 同理。
3. `ReadFromMergeTree.cpp:3584、6577` 和 `ReplicatedReadImplementation.cpp:40` 按 `data.isSharedStorage()` 走分布式索引分析。
4. `MergeTreeData.h:1484-1498` 留了共享存储钩子：`lockSharedData`、`unlockSharedData`、`tryToFetchIfShared`、`getTableSharedID`。
5. `system.replicas` 用 `StatusRequestsPools<StorageReplicatedMergeTree, StorageSharedMergeTree>`；
   `AsyncBlockIDsCache<StorageSharedMergeTree>` 被实例化（都在 `#if CLICKHOUSE_CLOUD` 里）。

所以：`isSharedStorage() = true`，`supportsReplication() = true`（影响见 `notes-merge-path.md` 第 7 节，第 4 节表里逐条处理）。

**原型的写法（继承 `StorageMergeTree`、在官方文件里加 8 个钩子）全部不用。** 官方文件回到原样，只留第 4 节列的几处。

## 3. 参考了什么，各取什么

| 来源 | 取什么 |
|---|---|
| 官方 SharedMergeTree（闭源，只看开源挂钩、55 个设置项、42 个 `smt_` 故障点） | 类名和文件位置；`isSharedStorage` 路径；“清单按表一份”；合并“意图”（`MergeMutateIntention`）；提交是一次 Keeper 操作；旧块“确认没人用再删”；小文件内联在清单里；故障点名字 |
| 官方 ReplicatedMergeTree | 块编号用 Keeper 临时顺序节点（`createEphemeralLockInZooKeeper`）；写入去重（`DeduplicationInfo`、`/deduplication_hashes`、重试过滤）；提交结果不确定时先查 Keeper 再决定；去重窗口清理（`clearOldBlocks`）；会话断开处理 |
| 官方 MergeTree | 写入流水线（`MergeTreeSink` 的延迟提交）；合并选择（`MergeTreeDataMergerMutator`）；`MergePlainMergeTreeTask` 的结构；`DROP PARTITION`、空块删除 |
| Altinity CAS | “标记、下一轮确认、再删”的回收思路；启动时检查存储能力 |
| ByConity | 新服务只加载元数据就能查；缓存预热 |
| `s3_plain_rewritable` | 先写新对象、提交、再删旧对象；中途死掉留下的对象按规则识别成垃圾 |
| 我们的原型（`smt-upstream`，38 项测试 + 规模测试） | Keeper 布局、占用（pin）规则、删除规则、合并领取检查、提交故障测试；规模测试发现的加载瓶颈 |

## 4. 代码结构

依赖方向只有一条：引擎类 → 各组件 → `SharedMergeTreeKeeper`（唯一知道 Keeper 布局的地方）。组件之间不互相调用私有成员。

| 文件 | 职责 | 预计行数 |
|---|---|---|
| `src/Storages/StorageSharedMergeTree.{h,cpp}` | 表接口：建表、启动、关闭、删表、读、写、`OPTIMIZE`、分区命令、后台任务入口、基类要求的虚函数。只做组装和转发 | 900 |
| `src/Storages/SharedMergeTree/SharedMergeTreeKeeper.{h,cpp}` | Keeper 布局和所有 Keeper 操作：路径、建表节点、块编号、提交写入、领取合并、提交合并、删范围、占用、回收。每个操作是一个函数，返回或执行一个原子多操作 | 600 |
| `src/Storages/SharedMergeTree/SharedPartManifest.{h,cpp}` | 数据块清单：格式（带版本号）、从数据块生成、解析、在本地重建元数据缓存、列出对象 | 250 |
| `src/Storages/SharedMergeTree/SharedMergeTreeSink.{h,cpp}` | 写入：照 `MergeTreeSink` 的流水线和 `ReplicatedMergeTreeSink` 的提交状态机 | 450 |
| `src/Storages/SharedMergeTree/MergeMutateIntention.{h,cpp}` | 合并领取（官方名）：领取成功才存在，析构时释放（没提交的领取删除） | 120 |
| `src/Storages/SharedMergeTree/SharedMergeTreeMergeTask.{h,cpp}` | 后台合并任务：照 `MergePlainMergeTreeTask`，执行 `MergeTask`，提交走 Keeper | 250 |
| `src/Storages/SharedMergeTree/SharedMergeTreePartsSync.{h,cpp}` | 让本服务的数据块集合跟上 Keeper：监听、并行加载新块、移除被删的块、会话变化后重新占用 | 350 |
| `src/Storages/SharedMergeTree/SharedMergeTreeCleanup.{h,cpp}` | 后台清理：本地过期数据块、`/removed` 回收、去重编号窗口、本地残留、临时目录 | 300 |

合计约 3200 行（推断）。

**对官方文件的改动**（只有这些）：

| 文件 | 改动 |
|---|---|
| `src/Storages/MergeTree/registerStorageMergeTree.cpp` | 注册 `SharedMergeTree` 和 7 个变体（Replacing、Summing、Aggregating、Collapsing、VersionedCollapsing、Graphite、Coalescing），参数解析照 Replicated（`zookeeper_path`、`replica_name` 可省略，默认值照 Cloud） |
| `src/CMakeLists.txt` | 加 `Storages/SharedMergeTree` 目录 |
| `src/Common/FailPoint.cpp` | 加我们用到的故障点（先用官方已有的 `smt_*` 名字，不够再加） |
| `src/Storages/MergeTree/AsyncBlockIDsCache.cpp` | 实例化 `AsyncBlockIDsCache<StorageSharedMergeTree>`（把 `#if CLICKHOUSE_CLOUD` 改成始终编译） |
| `src/Storages/System/StorageSystemReplicas.*` | 第一版不改；`system.replicas` 里不显示共享表（第二版接） |

## 5. Keeper 布局（每张表一个目录 `<zookeeper_path>`）

| 节点 | 类型 | 值 | 说明 |
|---|---|---|---|
| `/metadata` | 持久 | 表结构和关键设置 | 第一个服务建表时写；其它服务建表时比对，不一致就拒绝 |
| `/parts/<数据块>` | 持久 | 清单 | 当前活跃的数据块。全表一份，和服务数无关 |
| `/removed/<数据块>` | 持久 | 清单 + 移入时间 | 被合并替换或被删除的数据块，等回收 |
| `/pins/<数据块>/<服务>` | 父持久、子临时 | 空 | 服务内存里有这个块（查询可能在读）。父节点随 `/removed` 一起删 |
| `/block_numbers/block-<序号>` | 临时顺序 | 分区 ID | 正在写入的块编号。全表一个序号；值里记分区，合并检查只看同分区 |
| `/deduplication_hashes/<编号>` | 持久 | 数据块名 | 写入去重，路径和格式照官方 26.8 |
| `/claims/<数据块>` | 临时 | 合并结果名 | 合并领取 |
| `/replicas/<服务>` | 临时 | 空 | 在线标记 |

和原型的区别：块编号锁的值改成分区 ID（原型存服务名，导致别的分区的写入挡住本分区的合并检查）；
加 `/metadata`、`/deduplication_hashes`；`/removed` 的值加移入时间。

**为什么全表一个块编号序号**：数据块名里的块编号只要求表内唯一、单调。一个序号只需一个父节点，分配是一次请求。
合并检查只关心“同分区、编号在范围内、还没提交”的锁，用锁的值过滤即可。

## 6. 清单格式（`SharedPartManifest`）

文本，第一行是版本：

```
smt-manifest	1
disk	<盘名>
writer	<写入的服务>
file	<文件名>	<大小>	<对象数>
<对象键>	<字节数>        （每个对象一行）
inline	<文件名>	<base64 内容>   （可选，见第 13 节）
```

- 本地元数据只是清单的缓存。加载时：删掉本地旧缓存（保留对象），按清单重建（`createMetadataFile`），再从盘上加载数据块。
- 清单里只记数据块目录下的文件。投影（子目录）第一版不支持，生成清单时遇到就报错。
- 版本号不认识就拒绝加载并报错，防止新旧版本混跑时读错。

## 7. 写入（`SharedMergeTreeSink`）

照 `MergeTreeSink` 的流水线（上一批提交和下一批写 S3 并行）和 `ReplicatedMergeTreeSink` 的提交状态机。每个数据块：

1. 写临时数据块到 S3（`MergeTreeDataWriter::writeTempPart`），`finalize`。
2. 分配块编号：一次多操作 = 每个去重编号“检查不存在” + 创建 `/block_numbers/block-` 临时顺序节点（值=分区 ID）。
   用官方 `createEphemeralLockInZooKeeper`。去重编号已存在 → 第 6 步。
3. 设块编号、数据块名；`renameTempPartAndAdd(rename_in_transaction=true)`，数据块进内存（PreActive，查询看不到）；`renameParts()`。
4. 生成清单。提交：一次多操作 =
   创建 `/parts/<名>`（清单）+ 创建各去重编号（值=数据块名）+ 删块编号锁 + 创建 `/pins/<名>` 和 `/pins/<名>/<本服务>`。
5. 结果：
   - 成功 → `transaction.commit()`，数据块变 Active。
   - 去重编号冲突（ZNODEEXISTS 且出错的是去重路径）→ `rollbackPartsToTemporaryState`、改回临时名 → 第 6 步。
   - 确定失败（Keeper 返回了错误码）→ 回滚，删除本块的对象（对象只属于本块，别人看不到）。
   - **结果不确定**（连接断开）→ 换新会话后查 `/parts/<名>`：存在 → 提交本地；不存在 → 回滚到临时状态，**不删对象**，
     报 `UNKNOWN_STATUS_OF_INSERT`。对象留给清理（第 10 节的本地残留规则会等旧会话肯定过期后再判断）。
6. 去重冲突：读冲突编号对应的数据块名，`DeduplicationInfo::deduplicateBlock` 去掉重复的行，剩下的重写一个数据块，回到第 1 步；
   全部重复 → 写 part_log `INSERT_WAS_DEDUPLICATED`，写入成功返回。异步写入用 `AsyncBlockIDsCache` 预先过滤。
7. 去重窗口：清理任务调用官方 `ReplicatedMergeTreeCleanupThread::clearOldBlocks`，设置项照官方
   `replicated_deduplication_window`（10000）、`replicated_deduplication_window_seconds`（3600）。
   只需一个服务做：用 `/cleanup_leader` 临时节点选一个（见第 10 节）。
8. 限流：`delayInsertOrThrowIfNeeded` 照常用，数据块数用本服务内存里的集合（已和 Keeper 同步）。

**会话隔离**：提交多操作里要删块编号锁（临时节点）。会话丢了，锁就没了，提交一定失败。所以旧会话发起的写入不会在新会话里被误提交。

## 8. 让本服务跟上 Keeper（`SharedMergeTreePartsSync`）

触发：`/parts` 的子节点监听；兜底每 5 秒一次；`SYSTEM SYNC REPLICA ... LIGHTWEIGHT` 立即一次并等完成。

每一轮：
1. 如果 Keeper 会话变了：重建 `/replicas/<本服务>`，重新占用内存里的所有数据块（`repin`）。
2. 先取本地 Active 数据块快照，再列 `/parts`（带监听）。顺序不能反（见下面的“被删的块”）。
3. 新块 = Keeper 里有、本地没有、也没被本地某个块覆盖的。
4. 占用新块：异步批量发出（`asyncTryCreate`），一个来回。父节点不存在（块已被回收）→ 跳过。
5. 批量读清单：`zookeeper->tryGet(paths)`，一个来回。读不到（已被合并替换）→ 解除占用、跳过。
6. 并行加载：用官方加载数据块的线程池（`getActivePartsLoadingThreadPool`）。加载中的块登记在“正在加载”名单里，清理任务跳过它们。
7. 逐个加入内存（`addTempPart`），会覆盖掉被它合并的旧块。没加进去（被覆盖）→ 解除占用。
8. **被删的块**：第 2 步快照里 Active、Keeper 里没有、也没有 Keeper 里的块覆盖它 → 被 `DROP PARTITION`/`TRUNCATE`/空块删除删掉了，
   从内存移除（Outdated）。顺序保证：本服务自己写的块，先在 Keeper 提交才变 Active；快照里 Active 的块，列表时一定已在 Keeper，
   不会被误删。

原型实测：单线程加载约 5.6 块/秒，持续写入时服务落后到 95 秒。并行加载后的数字等对比测试结果（第 14 节）。

## 9. 合并

（等 `notes-merge-path.md` 回来后补全：选择、领取、执行、提交、TTL、OPTIMIZE、停止合并。）

原型已验证的规则保留：
- 领取检查：先列 `/block_numbers`（同分区、编号在范围内的未提交写入 → 不能合并），再列 `/parts`（范围内的 Keeper 数据块必须正好是来源）。
  一次多操作：每个来源 `check /parts/<来源>` + 创建 `/claims/<来源>`。
- 提交：一次多操作：删来源的 `/parts`、建来源的 `/removed`、建结果的 `/parts`、删领取、建结果的占用。
- 领取在合并任务创建前做，避免在官方锁里等 Keeper。

## 10. 旧数据块回收（`SharedMergeTreeCleanup`）

规则（原型已验证）：
- 数据块被合并替换或被删除时，提交多操作把它从 `/parts` 移到 `/removed`。
- 每个服务内存里有的数据块都占用着（`/pins/<块>/<服务>`，临时节点）。服务在本地删掉过期块（`old_parts_lifetime` 之后、
  没有查询在用）时解除占用。
- 任何服务都可以回收：`/removed/<块>` 没有占用了 → 删清单里列的对象 → 一次多操作删 `/removed/<块>`（带版本检查）和 `/pins/<块>`。
  做两次也没关系（删不存在的对象不报错）。

改进（原型实测这里每秒 100–200 次 Keeper 请求）：
- 不再逐个“读 + 列子节点”。一次批量 `exists(/pins/<块>)`，看返回的 `numChildren`；为 0 的才读清单、删对象。
- 同一时间只让一个服务做回收和去重窗口清理：抢 `/cleanup_leader` 临时节点，抢不到就跳过这两项。别的服务死了，节点自动消失，下一轮别人接手。

本地清理（每个服务自己做）：
- 本地过期数据块：调官方 `clearOldPartsFromFilesystem`，删完解除占用；只删本地元数据，对象不删（`unlockSharedData` 返回“保留对象”）。
- 本地残留：本地有目录、内存里没有、Keeper 的 `/parts` 和 `/removed` 都没有的数据块目录。
  **目录的修改时间要早于“会话超时 × 2”** 才删（照顾第 7 步结果不确定、旧会话可能还在提交的情况），删时连对象一起删。
- 临时目录：官方 `clearOldTemporaryDirectories`，照常。

`unlockSharedData`：数据块在 `/parts` 或 `/removed` 里 → 只删本地元数据，保留对象；都不在 → 删对象（没提交过的私有对象）。

## 11. 分区操作和空块

- `DROP PARTITION`、`TRUNCATE`：先分配一个块编号 N（拿锁），再一次多操作：对该分区（`TRUNCATE` 是全部分区）里最大块编号 < N 的每个块，
  `/parts` → `/removed`（带版本检查），删锁。冲突（别人刚合并）就重读重试，最多 `shared_merge_tree_partition_operation_retries` 次（官方设置项名待核）。
  正在合并这些块的服务：提交时来源不在了，提交失败，结果丢弃。并发写入的块编号 > N，不受影响（和 Replicated 一样）。
- `DROP PART`：同上，只针对一个块。
- 空块（TTL 删光、`ttl_only_drop_parts`）：官方 `clearEmptyParts` 调 `dropPartNoWaitNoThrow` → 走 `DROP PART`。

## 12. 表的生命周期

- 建表：建 Keeper 节点（已存在就跳过）；写或比对 `/metadata`；登记在线；清本地残留；第一次同步（加载全部数据块）后才接受查询；启动后台任务。
- 重启：本地元数据只是缓存，启动时以 Keeper 为准：Keeper 里有的全部按清单重建，没有的按第 10 节处理。
- `DETACH`：停后台任务，解除全部占用，删在线标记；本地元数据保留。
- 删表：不是最后一个服务 → 只删本地元数据、解除占用；最后一个服务（`/replicas` 下没有别人）→ 删全部对象（`/parts` 和 `/removed` 的清单）和 Keeper 目录。
  “最后一个”的判断和删除之间，别的服务可能刚好建表：用一次多操作删 `/replicas/<本服务>` 并检查 `/replicas` 的子节点版本，失败就按“不是最后一个”处理（待细化）。
- Keeper 不可用：写入、合并、分区操作报错；查询照常（用内存里的数据块集合）；后台任务退避重试。

## 13. 性能设计

| 项 | 做法 | 目标（待对比测试定） |
|---|---|---|
| 写入耗时 | 一次分配 + 一次提交，2 个 Keeper 来回；写 S3 和上一批提交并行 | 和 ReplicatedMergeTree 相当 |
| 新块可见延迟 | 监听触发；批量占用、批量读清单、并行加载 | 每秒 25 批写入时 p99 < 2 秒 |
| 加载一个数据块 | 第一步并行；第二步小文件内联到清单（官方 `shared_merge_tree_blobs_list_inline_file_max_bytes`），加载时不读 S3 | 第二步按实测决定 |
| Keeper 请求 | 回收改批量 `exists` + 单服务执行；合并检查按需列 | 比原型少一半以上 |
| 合并冲突 | 领取失败立即换下一批；第二版再加协调者 | |

小文件内联要改官方一处：本地元数据存储（`MetadataStorageFromDisk`）已实现内联读写，但没声明支持（`supportsInlineData` 返回 false）。
做法是给盘加一个开关，默认关，只给共享引擎用的盘打开；打开后读文件会先看有没有内联内容。是否做，等第一步的实测结果。

## 14. 测试和验收

1. 原型的 38 项测试搬过来（建表、写、合并、并发、重启、回收、抢合并、慢查询、5 种提交故障），全部通过。
2. 新增：去重（同步、异步、重试）、`DROP PARTITION`、`TRUNCATE`、TTL 删除、`ttl_only_drop_parts`、会话过期（Keeper 停 40 秒）、
   结果不确定的写入、加载中被合并、删表时别人建表。
3. 规模测试（同一脚本）：SharedMergeTree 原型、ReplicatedMergeTree、MergeTree、第一版正式引擎四个对比。
4. 官方 stateless 测试里 MergeTree 相关的一部分，把引擎换成 SharedMergeTree 跑（排除第 1 节不做的功能）。

## 15. 待外审重点

1. 继承 `MergeTreeData` 并返回 `supportsReplication() = true` 的影响是否都处理了。
2. 写入“结果不确定”和本地残留清理的配合，是否还有丢数据的窗口。
3. 被删数据块的判断（第 8 节第 8 步）的顺序论证。
4. 回收的占用规则：服务挂掉、会话过期、查询还在读时，会不会误删对象。
5. 删表时“最后一个服务”的判断。
6. 结构是否简洁：组件划分、官方文件改动是否最少。
