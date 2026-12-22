# SharedMergeTree 乙线方案：变体引擎、分区命令、备份恢复（2026-12-16 北京时间）

**定稿（2026-12-16，两家无必须改）。** 方向：全部照官方设计、尽量复刻；以“首版求简”为理由的规则待按官方重审。

状态：第十稿（第 1–7 轮外审改动见第 11、12、15–18 节；备份改照官方 RMT 逻辑见第 19 节，其复审见第 20 节；按官方结构对齐见第 14 节）。第五轮起按“首版求简、能拒绝就拒绝”收口。Q12、Q13 用户 2026-12-16 已定；其余未决问题等用户定。
实际代码：第 0 步已完成，分支 `smt-cloud`，目录 `ClickHouse-cloud`，计划 `2026-12-16-phase0-cloud-structure-plan.md`。下文“云树”指这个目录。没有改代码，没有编译，没有跑测试。
方向：用户 2026-12-16 批准“路线一”：打开 `CLICKHOUSE_CLOUD`，用官方 `#if CLICKHOUSE_CLOUD` 挂接点；目录树、文件名、类名照官方复刻（`2026-12-16-no-official-changes-audit.md` 第二节）；
官方文件只允许“补回开源版删掉的私有内容”，要有依据，不在官方文件里自己打补丁做功能。乙线需要的官方改动和替代做法见第 8.1、13 节。
分支 `smt-v1`（官方 `v26.8.65.19-lts` + 我们的引擎）。本文只写乙线新增的部分；没提到的照第三稿 `2026-12-16-smt-v1-design-r3.md` + 第四稿 `r4-delta.md`。
外审：第 1 轮 `review-agy-line-b-1.md`（A-M1…A-M7、A-S1…A-S6）、`review-openai-line-b-1.md`（O-1…O-10、O-建议 1…6）；
第 2 轮 `review-agy-line-b-2.md`（A2-M1…A2-M4、A2-S1…A2-S4）、`review-openai-line-b-2.md`（O2-1…O2-7、O2-建议）；
第 3 轮 `review-agy-line-b-3.md`（A3-M1…A3-M4、A3-S1…A3-S3）、`review-openai-line-b-3.md`（O3-1…O3-6）；第 4 轮 `review-agy-line-b-4.md`（A4-S1…A4-S3）、`review-openai-line-b-4.md`（O4-1…O4-4、O4-建议）；第 5 轮 `review-agy-line-b-5.md`（A5-M1、A5-S1、A5-S2）、`review-openai-line-b-5.md`（O5-1…O5-3、O5-建议）；第 6 轮 `review-agy-line-b-6.md`（无必须改）、`review-openai-line-b-6.md`（O6-1、O6-2、O6-建议）。

## 0. 结论

| 项 | 决定 | 一句话理由 |
|---|---|---|
| 6 个变体引擎 | **全部注册**，协议不改 | 合并参数和合并时间已在条目里；多服务建表时已比对变体参数 |
| DETACH PARTITION/PART（含 ALL） | **做**：条目换成删除标记，数据块进新状态“分离”（Keeper `/detached/<part_id>`）；分离目录只在发起的服务上 | 分离的数据块对象不能进回收，否则 `detached/` 里的文件会被删 |
| DROP DETACHED（含 ALL） | **做**：分离记录转“过期”，走正常回收 | 对象删除仍只走 `SharedObjectRemover` 一处 |
| ATTACH PARTITION/PART（从 `detached/`，含 ALL） | **做**：复制对象，按批作为新数据块提交；只接受本表管理的分离目录 | 一个 `part_id` 只对应一组对象，不做引用计数 |
| ATTACH PARTITION … FROM（含 ALL，即 `CLONE AS`） | **做**：先取来源分区的完整快照，复制对象，按批提交 | 同上；对象只属于一张表 |
| REPLACE PARTITION | **做**：完整来源快照；目标表**一个事务**删旧、建标记、加新；每个服务按分区算**切换计划**，准备齐后一次性把这段块编号对齐到公共集合；空来源默认报错；全部服务过了协议门槛才允许 | 和 RMT 一样原子：查询只见旧版或完整新版，连续几次 REPLACE 也不出现空分区 |
| MOVE PARTITION TO TABLE | **做**：完整来源快照；**一个跨表事务**：目标表加新，来源表按版本退役快照里的全部条目、CAS 分配来源编号建标记 | 两表同一个 Keeper；不会两边都有或两边都没有 |
| FREEZE / UNFREEZE、FETCH、FORGET、MOVE TO DISK/VOLUME/SHARD | **拒绝**（`NOT_IMPLEMENTED`） | 见 3.8 |
| BACKUP | **做**：照官方 ReplicatedMergeTree 的逻辑（用户 2026-12-16 定）：各服务报自己的块列表，官方 `BackupCoordinationReplicatedTables` 按块名合并、去掉被覆盖的块、每块指定一个服务读 | 和官方 RMT 一致；推断官方 SMT 也走这条路（5.1 B0） |
| RESTORE | **做**：屏障 → 读编号值和版本 → 判空 → 首批按这对值 CAS；恢复期间用临时节点挡住别的写入；恢复上下文显式传给回调；固定 Keeper 路径撞上已有表就拒绝 | 判空和写入之间不让别人插进来；不挂到原表上 |
| 来源表在别的存储或别的盘 | 第一版**拒绝**：来源和目标必须同一存储身份**且同一盘名** | 跨端点、跨盘复制路径没测过 |
| 来源或目标是普通 MergeTree | **已定（Q12，用户 2026-12-16）**：拒绝，两边都必须是 Shared 引擎 | 官方 SMT 也拒绝从普通 MergeTree REPLACE |

**核心不变式**（ours (shared storage)）：一组对象在任何时刻只属于一个 `part_id`，一个 `part_id` 只属于一张表。
凡是从表外进入公共集合的数据块（`detached/`、别的表、备份），一律**复制对象、生成新 `part_id`、按写入的方式提交**。

估计新增约 3,600 行 C++、约 900 行测试脚本（第 8 节）；官方文件只在第 0 步已补回的引擎注册云块里加 6 行注册和 1 个构造参数（8.1）。能放开的官方 stateless 测试候选约 230 个，不是通过数（第 7 节）。

---

## 1. 用词（本文一个词只有一个意思）

| 叫法 | 意思 |
|---|---|
| 服务 | 我们表的一个副本（一台 ClickHouse 服务器上的这张表） |
| 数据块 | 一个 part；例子：`all_5_5_0` |
| 公共集合 | Keeper `/parts/<分区>/<块名>` 下全部条目 |
| 工作集 | 一个服务内存里正在用的数据块（`data_parts`） |
| 清单 | `/manifests/<part_id>`：数据块的文件和对象 |
| 占用 | `/pins/<part_id>/<服务>-<会话>` 临时节点 |
| 过期、待删 | `/outdated/<part_id>`、`/condemned/<part_id>` |
| 分离 | `/detached/<part_id>`：数据块已离开公共集合，对象保留给分离目录用，不进回收 |
| 分离目录 | 发起 DETACH 的服务本地 `detached/<名>` 目录，只有本地元数据，对象就是清单里的对象 |
| 分离登记 | 发起的服务本地文件 `<服务路径>/shared_merge_tree/<表 uuid>/detached/<part_id>`：记这个 `part_id` 的分离目录叫什么、状态 |
| 表身份 | Keeper 集群名 + 规范化的表根路径 + 表代（`/metadata` 的 czxid） |
| 物理身份 | `(块名, part_id)`；未发布的合并展开成它全部来源的物理身份 |
| 来源快照 | 来源表一个分区在某一刻的全部物理身份，加上本服务对它们的数据块指针（2.4） |
| 复制对象 | 在对象存储里把对象复制成新键（S3 `CopyObject`，同一存储时数据不经过服务器） |
| 提交前缀 | `commitTransaction` 自带的请求：`CHECK_STAT /replicas/<r>`（副本代）、`set /block_number`（分配编号时，CAS）、`set /replicas/<r>/last_commit = op_id`（带版本）。见 `SharedMergeTreeCommit.cpp:348` |
| 新块请求 | 每个新数据块 4 条：建 `/parts/<分区>/<名>`（`Insert` 条目）、建 `/manifests/<id>`、建 `/pins/<id>`、建自己的占用。见 `SharedMergeTreeSink.cpp:690-713` |
| 条目退役 | `addRetirementRequests`（`SharedMergeTreePartitions.cpp:160`）：按版本删条目，数据进过期；未发布的合并按版本删条目，来源进过期 |

来源标记：
- `SRMT C:n` = `official-sources/srmt-pr136245-c88c9d9/src/Storages/StorageSimpleReplicatedMergeTree.cpp` 第 n 行；
  `SRMT P:n` = 同目录 `MergeTree/SimpleReplicated/SimpleReplicatedMergeTreePartitions.cpp`。`notes-srmt-protocol.md` 的行号是旧版 `307f12d`。
- `ours (shared storage)` = 我们自己定，SRMT 和官方都没有对应。
- `official doc <来源>` = `official-sources/` 下的文件和行号；26.8 源码路径相对 `ClickHouse-v1/src/`，`MT` = `Storages/MergeTree/MergeTreeData.cpp`。
- “推断”= 没有代码或文档直接证实。

---

## 2. 共同部分

### 2.1 Keeper 新增节点

| 节点 | 类型 | 值 | 谁建 | 谁删 | 来源 |
|---|---|---|---|---|---|
| `/detached` | 持久 | 空 | 新表：建表多操作里建；旧表：DETACH 前 `createIfNotExists`。列它时 `ZNONODE` 按空集处理 | 删表 | ours (shared storage)；A-M3 |
| `/detached/<part_id>` | 持久 | 文本：`format 1`、`part_name`、`replica`、`replica_generation`、`table_generation`、`create_time` | DETACH 事务 | ATTACH、DROP DETACHED、孤儿清理；**删它的同一个多操作建 `/outdated/<part_id>`** | ours (shared storage) |
| `/restore_lock` | **临时** | `{restore_uuid, 首批实际 op_id}`（首批 op_id 每次尝试唯一） | 多批 RESTORE 的首批事务（5.2）；只有一批时不建 | 正常结束时并进最后一批的提交事务删；其它情况用一个多操作 `CHECK_STAT czxid` + `remove` 删（5.2 第 8 步，缺 czxid 时先按身份补取）；会话结束自动消失 | ours (shared storage)；O4-1、A5-S2、O5-1 |
| `/table_uuid` | 持久 | 建表时本地表的 UUID | 新表：建表多操作里建；旧表没有 | 删表 | ours (shared storage)；A3-M1、O3-1 |
| `/protocol_version` | 持久 | 表的协议版本；不存在 = 1 | 第一次 REPLACE 前的门槛事务**新建**（create，不是 set）；之后只检查版本 | 删表 | ours (shared storage)；A2-M1、O2 对 Q11、O3 建议 |
| `/replicas/<r>/protocol` | 持久 | 本服务二进制支持的协议版本，只升不降 | 新版本激活时写，和副本登记绑定（门槛事务同时 `CHECK_STAT` 副本代） | 随登记删 | 同上 |
| `/replacements`、`/replacements/<分区>` | 持久 | 空 | 新表建表时建；旧表 REPLACE 前 `createIfNotExists` | 删表 | O3 建议 |
| `/replacements/<分区>/<标记名>` | 持久 | 替换范围 `replacement_max_block` | REPLACE 事务（和标记同一个多操作） | 和标记同一个多操作删；标记已不在的由清理删 | ours (shared storage)；A2-M1 |

数据块状态：

```
活跃 /parts ──DETACH──▶ 分离 /detached ──ATTACH 或 DROP DETACHED 或 孤儿清理──▶ 过期 /outdated ──▶ 待删 ──▶ 删完
   └────────合并、DROP、REPLACE、MOVE────────────────────────────────────────────▶ 过期 /outdated
```

- 分离的数据块不在 `/outdated`，回收流程不碰它（`condemnOutdatedParts` 只扫 `/outdated`，`SharedMergeTreeCleanup.cpp:387`）。它的清单、`/pins/<id>` 保留，别的服务还在读也不受影响。
- 最后一个服务删表：`removeObjectsOfAllParts`（`StorageSharedMergeTree.cpp:656`）按 `/manifests` 删全部对象，分离的也在里面。
- `part_id` 的状态只往前走，不回到活跃。ATTACH 用新 `part_id`。

### 2.2 一个提交函数：`commitNewParts`

乙线以后有 6 个地方要提交新块：INSERT、ATTACH、ATTACH FROM、REPLACE、MOVE、RESTORE。照 SRMT（SRMT P:82、P:973-984、P:986-1088），
把 `SharedMergeTreeSink::tryCommitParts`（`SharedMergeTreeSink.cpp:633`）抽成引擎的一个函数：

```
commitNewParts(new_parts, kind, options) -> 每个块的结果（已提交 / 判定为重复 / 未提交）
  new_parts[i]:   临时数据块、part_id、清单、对象列表（由 2.3 的守卫交来）、去重编号（可空）
  options.extra_block_numbers:     新块之前多分配的编号个数（REPLACE 的标记用 1）
  options.per_part_requests(attempt, i, ops):  只对本次真正参加提交的块调用（ATTACH 用它退役 /detached/<old_id>）
  options.tx_requests(attempt, first_block, ops):  整个事务的附加请求（REPLACE 的删旧和标记、MOVE 的来源请求）
  options.expected_block_number:   (值 V, 版本 v)。设了就用它算编号、不用缓存、冲突不自动重读，直接返回给调用者（RESTORE 首批用，5.2）
```

| 规则 | 来源 |
|---|---|
| 去重冲突后，被判为重复的块移出本批，**重建**附加请求（`per_part_requests` 只对剩下的块调用） | A-M4、O-6 |
| 本批剩 0 个块且没有 `tx_requests`：不发事务，直接返回（有 `tx_requests` 的命令不短路） | A-M4、O2-建议 |
| 恢复锁检查**放在 `commitTransaction`**（不是 `commitNewParts`）：DROP、TRUNCATE、DETACH、DROP DETACHED 直接调 `commitTransaction`（`SharedMergeTreePartitions.cpp:366、459`）。按事务种类生成：写入、删除、分离、ATTACH、REPLACE、MOVE（两端）加 `check_not_exists /restore_lock`；RESTORE 续批改成 `CHECK_STAT /restore_lock` 的 czxid；合并分配、合并发布（`SharedMergeTreeMerges.cpp:501`、`SharedMergeTreeMergeTask.cpp:385`）豁免。锁检查失败按它自己的下标报“表正在恢复”，不能落进“副本被摘”的固定下标判断（`SharedMergeTreeCommit.cpp:426-439、580-597`）。锁检查请求占的下标记成区间 `[restore_lock_begin, restore_lock_end)`，不写死“+1”：`zkutil::addCheckNotExistsRequest` 在 Keeper 不支持 `CHECK_NOT_EXISTS` 时会展开成多条请求（云树 `ZooKeeper.cpp:2216-2225`） | O2-1、A3-M3、O3-2、A4-S2 |
| 待定记录、块名随编号变、断线判定、提交后加入工作集，沿用现有代码 | 第三稿第 7 节 |
| `tx_requests` 在持 `commit_mutex` 时可以读本表 Keeper（REPLACE 要列目标分区，同 DROP），**不读别的表、不等别的表同步** | A-S1、O-3 |
| 附加请求失败的下标按“调用者请求”返回（`SharedMergeTreeCommit.cpp:595-597`），不会被当成本服务被摘（那只看自带的 `CHECK_STAT`，同文件 582-592） | O-3 |
| 大小分两次检查：复制对象前按**保守上界**预检（条目数、清单大小、来源请求、去重、占用）；每次发送前再精确检查，失败按对象守卫收尾 | A-M1、A-M5、O-建议 5、O2-建议 |

### 2.3 复制数据块：按清单复制和对象守卫

第二稿用 `cloneAndLoadDataPart` 复制。它在内部提交存储事务（`MT:11521-11523`），中途失败时先清目标目录（`Storages/MergeTree/Backup.cpp:180-184`），
我们的盘只删元数据，已复制的新键就没人管了（O2-6）。改成**按清单自己复制**，守卫在复制开始前就建好：

| 步骤 | 做什么 | 来源 |
|---|---|---|
| 0 | 复制前检查来源块：没有投影子目录（含没加载的 `.proj`）；补丁块的分区拒绝 | A-M7 |
| 1 | 建对象守卫和目标临时目录守卫（`tmp_clone_<op_uuid>_<名>`，登记 `temporary_parts`），守卫一直持有到收尾 | A-M7、O2-6 |
| 2 | 读来源块的清单。**跳过稍后要重写的文件**（`metadata_version.txt`、作废系统列文件、事务版本文件）。其余每个文件的每个对象：先用目标盘生成新键，**先把新键记进守卫**，再 `copyObject`（同一 S3 走服务端复制，`S3ObjectStorage.cpp:592-625`；WEKA 没核实，Q9）。删一个不存在的键无害 | O3-6 |
| 3 | 用新键拼出新清单，`materialize` 到临时目录；新写 `metadata_version.txt` 和作废系统列文件（`StorageReplicatedMergeTree.cpp:9411-9418`），事务版本和系统列的处理对齐 `MT:9187-9199、9231-9233`。这几个小文件走盘的普通写入口，键由盘自己生成（`DiskObjectStorageTransaction.cpp:300`），**不预先生成**；守卫把整个临时目录记为“本操作独占”，清理时从它的本地元数据读出全部键 | O-建议 4、O3-6、O4-建议 |
| 4 | 加载数据块（层级用 `getLevelForAdoptedPart`）；生成新 `part_id`、最终清单 | |
| 5 | **按最终清单分所有权**：只有最终清单里的键交给公共集合（提交成功）或待定记录（`pending.owns_objects` 为真，结果未知，**绝不私删**）；守卫里不在最终清单的键（被覆写的、中途失败的）一律作为私有对象删。其它任何异常路径守卫析构时 `removePrivateObjects` | A-M7、O-7、O2-6、O3-6 |
| 6 | 重试时按来源 `part_id` 复用复制结果，前提是上一次尝试**确定没提交**且待定记录已撤销 | A-S2、O-7 |

**警告**：禁止用硬链接。对象存储盘上的硬链接是“两份本地元数据指向同一批对象”，来源被回收时新数据块就坏了。

#### 2.3.1 盘层拦截（`MetadataStorageFromKeeper`）

不改官方。拦截放进我们按官方位置写的 `Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.{h,cpp}`（元数据类型 `keeper`，盘类型 `s3_with_keeper`；官方在 `MetadataStorageFactory.cpp:151-177` 注册并构造它）。
**云树现状**（第 0 步已做）：这个类存在，元数据放本地文件（内部一个 `MetadataStorageFromDisk`），删文件只删元数据、从不删对象；云树里已有事务代理的骨架（`MetadataStorageFromKeeper.cpp:46-48、134-162`），但各方法直接转发，硬链接也直接转发（`:155`），**还没有任何目录准入检查**。第 0 步不算 K1–K8 已验收。乙线要加：

| # | 规则 | 来源 |
|---|---|---|
| K1 | `createTransaction` 返回我们自己的**事务代理**，所有写操作先检查路径，再转给内部事务。只靠 `getBlobsToRemove` 为空拦不住链接 | O3-5 |
| K2 | **登记表目录**：共享表在**构造函数**里、`checkTableCanBeShared` 之后、`initializeDirectoriesAndFormatVersion`（`StorageSharedMergeTree.cpp:174-177` → `MT:521-555`，会建表目录和 `detached/`）**之前**登记。登记返回一个**句柄**（带唯一令牌），表对象持有它；撤销只撤自己句柄的登记：同一路径上 `DETACH TABLE` 后马上 `ATTACH TABLE`，旧实例析构不会撤掉新实例的登记。构造中途异常时句柄随之析构；删表在本地元数据删完之后释放句柄；覆盖 CREATE、ATTACH、DETACH、重启、最后一次清理 | A3-M2、O3-5、A4-S1、O4-建议 |
| K3 | 登记项 = 规范化路径（按路径分量比较，不按字符串前缀）+ 表的 `StorageID`。写文件、`createDirectory` 必须落在某个登记目录之内；`moveFile`/`moveDirectory`/`replaceFile` 的源和目标必须落在**同一个**登记目录之内（两个地址各在一张已登记表里也不行）；`createMetadataFile` 只接受本表清单里或本次操作新生成的键；`createDirectories(path)` 放行目标在登记目录之内的整条路径（允许建祖先 `store/`、`store/xxx/`） | A3-M2、O3-5、A4-S1、O4-建议 |
| K4 | `generateObjectKeyForPath` 在生成键之前就拒绝未登记目录（`DiskObjectStorageTransaction.cpp:300、448、584` 生成键时就可能开始上传） | O3-5 |
| K5 | **硬链接一律拒绝**（`createHardLink`，`IMetadataStorage.h:98`）。共享表自己不用硬链接（FREEZE 拒绝、复制按清单、有 UUID 的库备份不建硬链接）；同一张表里两个 `part_id` 共享对象也违反所有权不变式。线 A 若需要表内硬链接，在线 A 另定 | A3-M2、O3-5 |
| K6 | 登记接口要拿到我们的类：盘外面可能包着缓存或路径包装（`MetadataStorageFromCacheObjectStorage.cpp:368-370`、`MetadataStorageWithPathWrapper.h:125-127`），直接 `dynamic_cast` 不可靠。只认识的包装逐层解包；`MetadataStorageWithPathWrapper` 只转发类型、不提供解包接口（`Disks/MetadataStorageWithPathWrapper.h:182-192`），解不开就拒绝建共享表 | O3-5 |
| K7 | 承诺范围：**拦写**。事务型 `createDirectories` 对已存在的目录可能不触发写（`DiskObjectStorage.cpp:453-470`），所以普通表放上这种盘不一定在建表时报错，但它第一次写数据一定报错 | O3-5 |
| K8 | 部署：普通 MergeTree 表不能放在 `s3_with_keeper` 盘上。stateless 对照组的 MergeTree 表要换一个普通 `s3` 盘（第 0 步计划第八节说对照组现在和共享表同盘） | ours (shared storage) |

依据：硬链接、建目录、写文件、`createMetadataFile` 都是 `IMetadataTransaction` 的虚函数（`IMetadataStorage.h:45-131`）；两家外审都核实了对象盘上的硬链接全部经过 `IMetadataTransaction::createHardLink`
（`Storages/MergeTree/Backup.cpp:61-73`、`DataPartStorageOnDiskPacked.cpp:962-972`、`DiskObjectStorage.cpp:430-434` → `DiskObjectStorageTransaction.cpp:500-505`）。
“禁止共享对象”和“拒绝 SQL”是两件事：跨盘深复制生成独立新键，不破坏归属；Q12 拒绝普通 MergeTree 来源是另一条理由（O3-5）。

### 2.4 来源快照：`takeSourceSnapshot(src, partition)`

ATTACH FROM、REPLACE、MOVE 共用（O-1、O-2、A-M1、A-M5）。

1. 来源表 `assertCanRead`（MOVE 还要来源 `assertCanWrite`，O2 复核 O-3）；在来源表的 Keeper 客户端上 `sync(<src>/parts)`（同 `waitForSync`，`SharedMergeTreeSync.cpp:1654`）。
2. 读 `<src>/block_number` 的值 V 和版本 v；再列分区、读全部条目（`readPartitionEntries` 先列名字再分批读值，`SharedMergeTreePartitions.cpp:75-114`）。条目带版本记下。
   列出的条目里有块编号大于 V 的 → 列表和 V 不是同一时刻，复制前重取（O2-建议）。
3. 展开成物理身份集合 S：已发布条目取 `(名, part_id)`；未发布合并取它全部来源；删除标记跳过。
4. 来源表同步并等这些块都进工作集（有界等待，超时报错）；在来源表 `state_mutex` 下一次取出 S 中每个身份对应的数据块指针，并确认来源分区没有待切换的 REPLACE（3.6）。
   名字对上但 `part_id` 不同、缺块、会话变了 → 退避后从第 1 步重来（50 毫秒起，或等 `state_changed` 通知；总共最多 10 次）。**读失败不当成空**。`StaleSnapshot` 和“来源服务被摘”分开报错。
5. 结果：`{V, v, 条目和版本, S, 数据块指针, 来源表代, 来源服务的副本代, 来源会话}`。指针让本地数据块不被清理，占用就在，对象不会进待删。

S 为空的含义由各命令自己定（3.4、3.5）。ATTACH FROM、REPLACE 没有来源 CAS，快照只保证“取的这一刻是完整的”。

### 2.5 两表检查（ATTACH FROM、REPLACE、MOVE）

| # | 检查 | 来源 |
|---|---|---|
| T1 | 先解析代理；来源和目标都必须是 `Shared*MergeTree`（**Q12 已定，用户 2026-12-16**） | official doc `local/tests.md:1629、1948` |
| T2 | 同一个 Keeper 集群名（MOVE 必须）；两表**同一存储身份**（`SharedPartManifest::storageIdentity`）**且同一盘名**，否则 `NOT_IMPLEMENTED`。两个盘名可以指向同一个后端，所以只比存储身份不够 | O 对 Q7；A-M1；O2 复核 A-S3 |
| T3 | 表身份相同（同一 Keeper 表挂了两个本地名）：MOVE、REPLACE 什么都不做；ATTACH FROM 照基类（会复制一份） | O-3；MOVE 照 `MT:8661-8663` |
| T4 | 结构检查 `checkStructureAndGetMergeTreeData`，再逐块 `canReplacePartition`（粒度）；目标表 `table_readonly`、`assertCanWrite`、目标数据块数量限流；MOVE 的来源表也 `assertCanWrite` | O-3；O2 复核；`StorageReplicatedMergeTree.cpp:9217-9223、9383-9386` |
| T5 | 两表结构共享锁按表身份字典序拿；不跨表嵌套 `state_mutex`；复制对象和等来源同步都不持 `commit_mutex` | A-M1、O-3 |

### 2.6 断线（提交结果不确定）

全部沿用 `resolveCommit`（`SharedMergeTreeCommit.cpp:215`，第四稿 R3 更正）。

| 命令 | 有新块 | 结果不确定时 |
|---|---|---|
| ATTACH、ATTACH FROM、REPLACE、MOVE、RESTORE | 有 | 同 INSERT。判不出 → `UNKNOWN_STATUS_OF_INSERT`，对象和待定记录留给后台判。**结果未知时不重取快照、不重做**（O-2） |
| DETACH、DROP DETACHED | 没有 | 同 DROP：判不出 → `UNKNOWN_STATUS`，不重试；分离对账（3.7）以后按 Keeper 收尾 |

待定记录新增字段 `consumed_detached`：本次 ATTACH 要退役的 `/detached/<old_id>`。记录没判定前，**前台命令和后台对账都不碰这些 id**（3.3、3.7）；读不出的待定记录不当作“没有记录”，相关 id 一律不碰。

**重试的承诺范围**（O2-7）：只承诺单次事务的原子性，加上 ATTACH FROM 在去重窗口内按“同一个来源块”去重。不承诺命令级幂等：
- 分批命令（ATTACH、ATTACH FROM、RESTORE）中途失败，报错里列出已提交的批（块名），不自动续跑；
- 结果未知的命令不自动重跑；换一台服务把原 SQL 再发一次是**一条新命令**（例如 MOVE 会把之后新写进来源的块也移走），先查结果再决定。

### 2.7 提交后本地什么时候可见

设置 `shared_merge_tree_sync_parts_on_partition_operations`（26.8 `Core/Settings.cpp:8550`，默认 1；official doc `web/31-oss-session-settings-smt.md:567-568`）：

| 值 | ATTACH、ATTACH FROM、REPLACE、MOVE 返回前 |
|---|---|
| 1 | 等本次变更在本服务应用完（REPLACE 等一次性切换完成；MOVE 两张表都等）。等的时候失败 → 报“已提交、本服务同步未完成”，**不重做提交** |
| 0 | Keeper 提交后立即返回，本服务异步应用 |

别的服务一律异步，不等 `alter_sync`（official doc `web/04-docs-sharedmergetree.md:150`）。这一条只用于这四个命令，不推广到 DROP、DETACH（O-建议 1）。

### 2.8 不在线的服务

| 情况 | 结果 | 来源 |
|---|---|---|
| 某服务停着时别的服务做了 DETACH、REPLACE、MOVE | 回来后按删除标记处理；标记要等所有登记的服务处理完才删 | SRMT C:4582-4649 |
| 停着的服务有分离目录 | 分离记录留着，对象不删，直到它回来，或被 `SYSTEM DROP REPLICA` 摘掉（之后失去 ATTACH 机会） | ours (shared storage) |
| 服务被摘或换代 | 它的分离记录成孤儿，清理负责人转过期（3.7） | ours (shared storage) |

---

## 3. 分区命令

覆盖 `alterPartition`：涉及分离目录的命令（DETACH 收尾、ATTACH、DROP DETACHED）先拿本表的 `detached_mutex`，再调基类（A-M2、O-5）。
`checkAlterPartitionIsPossible`（`StorageSharedMergeTree.cpp:1773-1785`）改成白名单：

| 命令 | 结果 |
|---|---|
| DROP PARTITION/PART、DETACH PARTITION/PART（含 ALL）、DROP DETACHED PARTITION/PART（含 ALL，照基类要 `allow_drop_detached`）、ATTACH PARTITION/PART（含 ALL、`ATTACH PART '名' FROM '目录'`）、ATTACH PARTITION … FROM（含 ALL）、REPLACE PARTITION … FROM、MOVE PARTITION … TO TABLE | 允许 |
| REPLACE PARTITION ALL | `SUPPORT_IS_DISABLED`（照 RMT `StorageReplicatedMergeTree.cpp:9225-9234`） |
| FREEZE、UNFREEZE、FETCH、FORGET、MOVE … TO DISK/VOLUME/SHARD | `NOT_IMPLEMENTED`，消息说明原因 |

`ON CLUSTER`：我们的表 `supportsReplication() = true`，DDL 只在一个服务上执行（`Interpreters/DDLWorker.cpp:818-847`）。
ATTACH（从 `detached/`）、DROP DETACHED 在本服务没有对应的受管目录时报错，提示到 `system.detached_parts` 显示的服务上执行（O-建议 2）。

### 3.1 DETACH PARTITION / DETACH PART

| # | 规则 | 来源 |
|---|---|---|
| D1 | 和 DROP 同一个事务结构，条目退役时**建 `/detached/<id>` 而不是 `/outdated/<id>`**；`DETACH PARTITION ALL` 走 `all_partitions = true` | SRMT P:1196-1318（DROP、DETACH 共用）；A-S4 |
| D2 | 删除标记不带 `detach` 标志；只有发起的服务建分离目录 | ours (shared storage)；SRMT 是每个副本各拷一份（P:1486-1497） |
| D3 | 分离目录只在发起的服务上。这是**我们自定的范围**：没有找到官方证据证明 Cloud 这样做（`local/tests.md:1784` 只是测试排除理由） | ours (shared storage)；O-建议 3 更正 |
| D4 | 去重编号照 DROP 删；提交后、删编号前进程被杀，清理在删标记前补删（`SharedMergeTreePartitions.cpp:216`，`removeProcessedDropMarkers`） | SRMT P:1294-1295；A-S4 |

**事务**（`commitTransaction(Drop, count = 1)`；每次尝试重新列分区、读条目；PART 时 `count = 0`、标记 `[min, max]`）：

```
（事务前）createIfNotExists /detached
提交前缀（分配 1 个编号 N）
对分区 p 的每个条目 e（按读到的版本）：
  Insert 或已发布的 Merge： remove /parts/p/<e.name> (e.version)
                            create /detached/<e.part_id> = {part_name=e.name, replica=我, replica_generation, table_generation, create_time}
  未发布的 Merge：           remove /parts/p/<e.name> (e.version)
                            每个来源 s： create /detached/<s.part_id> = {part_name=s.name, ...}
  Drop 标记：                不动
create /parts/p/<标记名 [0, N]>
```

**提交以后（发起的服务，持 `detached_mutex`）**，每条新分离记录：

0. 预检归属（任何改名、覆盖之前）：`detached/<part_name>` 已存在时，只有它有本表的分离登记且 `part_id`、两个代都对得上，才算我们自己崩溃留下的；否则是别人的目录，**不碰它**，我们的目录改用 `detached/shared_<part_id>`（登记里记下这个名字，用 `ATTACH PART '<块名>' FROM 'shared_<part_id>'` 附加）（O2-5）。
1. 写分离登记（临时文件 + fsync + rename）：`{part_id, part_name, table_generation, replica_generation, dir_name, state = materializing}`。
2. 在 `detached/tmp-materialize_<part_id>` 按清单建本地元数据（`SharedPartManifest::materialize`），这个名字登记进 `temporary_parts`（`tryLoadPartsToAttach` 会跳过，`MT:10136、10173`）。
3. 改名成 `detached/<dir_name>`。第 0 步确认过同名目录是我们自己的，才先删它的本地元数据再改名。
4. 改登记 `state = ready`。
5. 删去重编号；处理自己的删除标记（同 DROP）。

任何一步被杀，对账（3.7）按登记和 Keeper 补完。分离目录里不放额外文件（基类检查文件列表）。

### 3.2 DROP DETACHED PARTITION / PART

基类 `dropDetached`（`MT:9957-9989`）先把目录改名 `deleting_*`，再逐个调虚函数 `removeDetachedPart`（`MT.h:1496`）。我们覆盖 `removeDetachedPart`，整条命令在 `detached_mutex` 下。

| 目录情况 | 做什么 | 来源 |
|---|---|---|
| 有登记（按目录名找），Keeper `/detached/<id>` 存在，`replica`、两个代都对，不在未决待定记录里 | `commitTransaction(Drop, count=0)`：`remove /detached/<id>`（读到的版本）+ `create /outdated/<id>`；成功后**先删本地目录元数据，最后删登记** | ours (shared storage)；A2-S2 |
| 有登记，Keeper 没有记录 | 已被 ATTACH 或孤儿清理消费：只删本地元数据和登记 | ours (shared storage) |
| 没有登记（不是本表管理的） | 只在用户明确 DROP DETACHED 时删本地元数据，**不删对象**（盘的元数据类型是 `keeper`，`MetadataStorageFromKeeper::getBlobsToRemove` 恒为空，删元数据不删对象）；对账永远不删它 | ours (shared storage)；O2-5 |
| 删表时 `dropAllData` 调过来（`MT:4926-4946`） | 只删本地元数据，不发 Keeper 事务（登记已随表删除） | O-6 |

- 顺序固定：Keeper → 本地目录 → 登记。中途被杀：登记还在、Keeper 没记录 → 对账删掉残留（3.7）；反过来先删登记会把目录变成“不是本表管理的”而永久留下（A2-S2）。
- 按分区删时是逐目录的，允许部分完成，可以重试（O-5）。
- 对象之后走正常回收；别的服务还在读，占用会挡住。

### 3.3 ATTACH PARTITION / PART（从 `detached/`）

| # | 规则 | 来源 |
|---|---|---|
| A0 | **调用基类之前**先预检：按命令的同一套规则列出会被选中的目录（`getDetachedParts` + 同样的分区、名字过滤），逐个核对 A2；有不合格的或在未决待定记录里的，整条命令报错，不改任何目录名。因为基类 `tryLoadPartsToAttach` 在返回前就会改名、删事务元数据（`MT:10132-10144、10182-10224、10239-10254`） | O2-5 |
| A1 | 整条命令持 `detached_mutex`。用基类 `tryLoadPartsToAttach`（改名 `attaching_*`，相交的改 `ignored_*`/`inactive_*`）；`ATTACH PART '名' FROM '目录'` 按目录名找登记 | SRMT P:993-994；O-建议 2 |
| A2 | 只接受**有登记且 Keeper 记录有效**的目录（`replica`、副本代、表代、块名都对上），并且 `ready` 目录的文件名、对象键、大小和清单一致（不一致就从清单重建或报错）。没有登记的目录第一版拒绝：它的对象没有可信的所有者 | O-6、O-7、O2-5 |
| A3 | 每个数据块复制对象（2.3），新 `part_id`；层级照 SRMT：`mutation = 0`，非 Ordinary 引擎原层级 > 0 的设成 1，其余 0 | SRMT P:204-209（更正：不是一律清零，O-建议 4） |
| A4 | 去重编号 = `<分区>_<校验和>`；同一次 ATTACH 里相同数据只附加一次（重复的留在 `detached/`）；冲突时照写入的去重规则 | SRMT P:1004-1025、P:1076 |
| A5 | 每批最多 100 块且受字节数限制；每批独立“复制 → 提交 → 收尾” | A-M4 |
| A6 | 被判为重复的块：不附加、删它的复制对象、目录改回原名、**它的 `/detached/<old_id>` 不退役** | A-M4、O-6 |

**每批的事务**（`commitNewParts`，`count = 本批块数`）：

```
提交前缀
每个参加提交的块 i：新块请求 + create /blocks/<分区>_<校验和>
                    per_part_requests： remove /detached/<old_id_i> (读到的版本) + create /outdated/<old_id_i>
```

- `/detached/<old_id>` 版本变了或不在 → 本批失败，复制对象删掉，目录改回原名，报错。
- 复制期间不加占用：分离对象由 `/detached` 记录保护。孤儿清理只在本服务被摘或换代后才动它，而那时提交的 `CHECK_STAT` 必然失败。即使对象被删，复制只会报错，不会复制到错数据（对象不可改、键不复用）（回复 O-6 的占用建议）。
- 结果未知（`UNKNOWN_STATUS_OF_INSERT`）：`attaching_*` 改回**登记里的 `dir_name`**（不是简单去前缀）；待定记录的 `consumed_detached` 让对账先不动；判定后已提交 → 对账删本地目录和登记；没提交 → 留给用户重试（A-M4 第 4 点）。
- 提交成功：新块加入工作集（2.7）；删来源目录本地元数据和登记。

### 3.4 ATTACH PARTITION … FROM、REPLACE PARTITION … FROM

| # | 规则 | 来源 |
|---|---|---|
| R1 | 两表检查（2.5）；来源快照（2.4），快照中的块全部复制 | O-1、A-M5 |
| R2 | `PARTITION ALL`：ATTACH FROM 支持（`CREATE TABLE … CLONE AS` 生成的就是它，`Interpreters/InterpreterCreateQuery.cpp:3303-3317`），按来源分区逐个取快照、按批提交；REPLACE ALL 拒绝 | A-M5 |
| R3 | ATTACH FROM：按批提交（同 A5）。去重编号 = `<目标分区>_attach_from_<来源表代>_<来源 part_id>`：同一来源块在去重窗口内重试不会附加两次；来源里内容相同的合法块各自附加，不丢。**不保证**：第一批成功后来源合并了（P、Q → R），重跑会再附加 R，P 的行重复；见 2.6 的承诺范围 | O-8；RMT 用 `<分区>_replace_from_<校验和>`（`StorageReplicatedMergeTree.cpp:9388-9407`），我们改用来源身份 |
| R4 | REPLACE：不写去重编号；目标表**一个事务**完成删旧 + 标记 + 加新；超过一个事务的上限就在复制前报错，提示先 OPTIMIZE | 一个事务 official doc `web/61-github-merges-coordination.md:242`；A-M5 |
| R5 | REPLACE 来源快照为空：默认报错 `BAD_ARGUMENTS`；只有 `allow_replace_partition_from_empty_source = 1` 才等于 `DROP PARTITION`（调 `dropPartitionsByIds`） | 26.8 `Core/Settings.cpp:4717`、`Storages/StorageMergeTree.cpp:3151-3165`；测试 `04238_…`；O-1、A-M5 |
| R6 | REPLACE 在每个服务上**一次性切换**（3.6） | O-4；26.8 通用文档说 REPLACE 原子 |

**REPLACE PARTITION p FROM src 的事务**（`extra_block_numbers = 1`，共分配 `k + 1` 个编号，第一个记作 N）：

```
提交前缀（分配 N, N+1, …, N+k）
tx_requests（每次尝试重新列目标表分区 p、读条目）：
  每个条目 e：条目退役（进 /outdated）
  create /parts/p/<标记名 [0, N]> = Drop 条目（格式不变）
  create /replacements/p/<标记名> = {replacement_max_block = N+k}
  check /protocol_version 版本（门槛已抬到 2，3.6.4）
新块 i 用编号 N+i（i = 1..k）：新块请求
```

- CAS 成功说明从读编号起没有新分配，旧块编号都 ≤ N，新块都 > N。并发写入是否被替换，按最终分到的 N 判断（O 最小验收 3）。
- 提交后：`removeBlocksOfRemovedRange(p, 0, N)`；本服务按 3.6 切换。

### 3.5 MOVE PARTITION p TO TABLE dst

| # | 规则 | 来源 |
|---|---|---|
| M1 | 两表检查（2.5），同一 Keeper 集群必须；表身份相同 → 什么都不做 | A-M1、O-3 |
| M2 | 来源快照（2.4）：`{V, v, 条目和版本, S}` | A-M1、O-2 |
| M3 | S 为空：什么都不做，直接返回 | A-M1、O-2 |
| M4 | **一个多操作**同时改两张表；结果由**目标表**的 `last_commit` 判定 | ours (shared storage)；RMT 是两个事务 |
| M5 | 来源表：`set <src>/block_number = V+1`（**带快照时的版本 v**），标记 `[0, V+1]`，快照里每个条目按快照时的版本退役 | A-M1、O-2；和 DROP PARTITION 同一做法 |
| M6 | 只锁目标表 `commit_mutex`；不锁来源的（避免 A→B、B→A 同时 MOVE 时互等）。来源表下一次提交遇到 `/block_number` 版本变了，按现有逻辑清缓存重试（`SharedMergeTreeCommit.cpp:565-571`） | A-M1 |

**事务**（在目标表上调 `commitNewParts`，`count = k`）：

```
目标表的提交前缀（分配 k 个编号）
目标表每个新块：新块请求（不写去重编号）
tx_requests（只用快照里的值，不再读来源）：
  CHECK_STAT <src>/replicas/<r>  czxid = 快照时来源服务的副本代
  check_not_exists <src>/restore_lock   （来源表正在恢复时不许移出）
  set <src>/block_number = V+1   (版本 v)
  快照里每个条目 e：条目退役，用快照时的版本（进来源表 /outdated）
  create <src>/parts/p/<标记名 [0, V+1]>
```

为什么这样就“双向相等”（O-2）：
- 版本 v 没变 ⇒ 快照之后来源表没有任何新编号 ⇒ 没有新写入（任何分区）。
- 不分配编号的改动（合并分配、合并发布、DROP PART）都会删除或改写快照里的某个条目 ⇒ 按版本退役失败。另一个 MOVE、REPLACE、DROP PARTITION、DETACH PARTITION 会改来源编号 ⇒ CAS 失败（更正第二稿的说法，O2 复核）。
- 所以事务成功时，来源分区的条目集合恰好等于快照，S 恰好被消费一次。两个目标同时 MOVE 同一来源，只有一个成功。

- 失败（版本冲突）：放弃这次尝试（目标 CAS 失败只重算目标编号；来源条件**不在内部刷新**），外层重取快照：
  - S 没变（物理身份相同）：直接复用全部复制结果，用新的 V、v 和条目版本立刻再提交。这一步只有几次 Keeper 往返，冲突窗口短（O2 对 Q10）；
  - S 变了：复用仍在新 S 里的复制结果，补复制新增的，不在的作为私有对象删掉。
  - 总时限（设置，默认 60 秒）到了报错，写明冲突原因（来源有写入、来源分区有合并或删除）。不提示 `SYSTEM STOP MERGES`：别的分区写入也会改 v，停合并没用。
- 断线：判定看目标表 `last_commit`；结果未知 → `UNKNOWN_STATUS_OF_INSERT`，**不重取快照**。
- 提交后：目标表新块加入工作集；来源表删去重编号 `removeBlocksOfRemovedRange(p, 0, V+1)`、处理标记；`sync_parts_on_partition_operations = 1` 时两表都等（2.7）。
- 查询可见性：Keeper 里两表同时变；但两张表各自同步，**同一个查询跨两表读不保证原子**（不承诺，O-4）。

### 3.6 REPLACE 的一次性切换（每个服务）

问题（O-4，已核实）：现在同步先处理删除标记、再加载缺的块（`SharedMergeTreeSync.cpp:234-246`），发起的服务又先加新块、后处理标记。REPLACE 的中间状态会被查询看到：空、半份、或旧 + 新。
第二稿只按单个标记准备，还有三个洞（A2-M1、O2-3，已核实）：普通加载会抢先把一部分新块加进来；落后的服务连续遇到两次 REPLACE 时，第一次切换会切成空分区；旧版本解析新字段直接抛错（`SharedPartEntry.cpp:104、148`）。

#### 3.6.1 替换信息放在单独的节点

- 删除标记的条目格式**不变**。替换范围写在 `/replacements/<分区>/<标记名>`，和标记在同一个多操作里建，在同一个多操作里删（`removeProcessedDropMarkers` 删标记时一起删；标记已不在的孤儿节点由清理删）。
- 新版本读到有替换节点的标记，按本节处理；没有就是普通删除标记，行为不变。
- 好处：旧版本完全不读这个节点，不会因为解析失败卡住同步。门槛（3.6.4）仍要求全部服务是新版本才允许 REPLACE，否则旧版本会按普通删除处理，原子性保证不了。

#### 3.6.2 按分区算切换计划

一个分区里只要有未处理、带替换节点的标记，这个分区就进入“待切换”。

**哪些标记一起处理**：从这个分区第一个带替换节点的未处理标记开始，**之后所有未处理标记**（包括普通 DROP、MOVE、DETACH 的标记）都归同一个切换组，一起延后、一起完成。普通路径不能先处理其中任何一个（O3-3）。

**范围 H**：先取组内所有标记的 `max_block` 和 `replacement_max_block` 的最大值。再做闭包：公共集合里凡是 `min_block ≤ H` 的块（含未发布合并），如果它的 `max_block > H`（例如替换块 15 和之后写入的 16 合并成 15..16），就把 H 扩到它的 `max_block`，重复到不再变（O3-3）。

计划 = **把块编号 `[0, H]` 这一段一次性对齐到公共集合**：

1. 目标集合 = 公共集合里块编号落在 `[0, H]` 内的已发布块；未发布的合并展开成它的来源（本地已有的来源直接用）。删除标记盖住的不在目标里。
2. 区分“明确被删”和“暂时不知道”：条目读失败、未发布合并的来源条目缺失等，算“不知道”，**本轮不切换**，读失败不当作删除。只有公共集合里这一段确实没有块（全被后续 DROP 删了），才允许切成空。
3. 准备（锁外）：目标集合里本服务还没有的块，**先占用，再读清单**，按清单物化到最终路径并加载（`loadPartFromManifest`，`SharedMergeTreeSync.cpp:851-860`）；不加入工作集。发起的服务复用提交事务里已建的占用。所有可能失败的步骤都在这里做完。
4. 复核（O3-3、A3-M4）：
   - 对 Keeper 重读本计划用到的条目（含未发布合并的条目，它们发布时用 `set`，不改父节点的 `cversion`，`KeeperStorage.cpp:151-162`），核对版本和来源身份没变；
   - 再在 `state_mutex` 下核对内存里最新的公共集合：**只比 `[0, H]` 这一段**和覆盖它的标记，和计划一致就行。块编号 > H 的新写入不影响，所以持续写入的分区不会一直切不过去（A3-M4 的活锁）；
   - 会话没变、占用都在。
   - 不一致：释放本次新加的占用，重算计划。
5. 切换（O4-2、O4-3、A4-S3）：
   - **第 4 步的内存复核和本步在同一次持锁里连续做完**：`switch_mutex`（独占）→ `state_mutex` → 数据块锁，中间不放 `state_mutex`（A4-S3）。
   - 登记删除范围：组内**每条真实标记**的范围各自登记进 `removed_ranges`（标记 `[0,10]` 就登记 `[0,10]`），**不登记 `[0, H]`**。H 只是对齐范围；登记成 `[0,16]` 会挡住新块和它的来源（`SharedMergeTreeSync.cpp:833-837、964`）。真实范围要保留，挡住切换之后才迟到加入的旧写入。范围的遗忘照普通路径的规则（`SharedMergeTreeSync.cpp:631-660`）（O4-3）。
   - **先提交新块，再移除旧块**：准备好的块用 `MergeTreeData::Transaction` 提交进工作集；再移除 `[0, H]` 里不在目标集合中的旧块（新旧编号不重叠，提交新块不会自动替换旧块，`MT:10735-10755、10810-10832`）。同时更新 `part_ids`、占用表。
   - 读者看不到中间状态：覆盖 `getStorageSnapshot`（`MT:13097-13125`；查询在规划阶段就在这里取数据块快照，早于 `read()`），先取 `switch_mutex`（共享）、检查“工作集损坏”标志，再调基类；`totalRows`、`totalBytes`、`totalRowsByPartitionPredicate`、`totalBytesUncompressed`、`getCheckTaskList` 同样处理。只在 `read()` 里加锁太晚（A5-S1、O5-2）。
   - **出错就封表**（O4-2、O5-2，首版求简）：从第一处改可见状态开始，任何一步抛错，都在释放锁之前把表置为“工作集损坏”：拒绝新读（`getStorageSnapshot` 和上面几个快速路径）、写入、合并、分区命令和本地发布，不确认标记。**首版不做进程内重建**：普通完整同步只补缺块，证明不了没有多余的旧块、身份映射、占用和统计都对（`SharedMergeTreeSync.cpp:234-246、602-626、666-688`）。“工作集损坏”是独立标志，和只读（`is_readonly`）分开：重连成功清 `is_readonly`（`StorageSharedMergeTree.cpp:1413-1436`）不清它（O6-建议）。表一直保持这个状态，直到确实销毁旧表对象、从空工作集重建（`DETACH TABLE` / `ATTACH TABLE` 能做到时）或重启服务：重新挂载走启动时的按清单加载，那条路径从空工作集开始，是可信的。已经拿到旧快照的查询照常读完，它们引用的块和占用不动。报错和日志写明“需要重新挂载”。基类事务的回滚恢复不了已经移出的旧块（`MT:10638-10705`），所以不靠回滚。
   - 不调用 `addPartToWorkingSet` 等会再次取锁、逐块提交的入口（`SharedMergeTreeSync.cpp:748-766、815-872`）。
6. 本地已切换和 Keeper 已确认分开记：切换成功后把组内标记记进“本地已切换”，再逐个在标记里登记自己（确认）。确认中途断线或失败：下次只补确认，不再准备、不再加入（O4-3）。
7. 准备或复核失败：旧块不动，标记不登记，按每块退避重试。只清理本计划**独占且没加入工作集**的目录和本计划新建的占用；工作集里已有的块的占用（共用）不碰（O4-3）。期间查询一直看到旧版。

**快速计数**：`totalRows`、`totalBytes`、`totalRowsByPartitionPredicate`、`totalBytesUncompressed` 读的是基类的原子计数（`MT:7468-7470`），不取数据块锁，可能读到切换中间值。我们的覆盖改成先取 `switch_mutex`（共享）、检查“工作集损坏”标志，切换期间等切换完（O3-3、A5-S1）。

例子：服务 A 落后，分区里还是旧版 O；期间别的服务做了 O → X（标记 `[0,10]`，替换 11..15）、X → Y（标记 `[0,20]`，替换 21..25），之后不停写入 26、27…。
A 一次列到两个标记，H = 25，目标集合 = Y。A 准备好 Y 后复核：`[0,25]` 这段没变（26、27 不算），一次切换：移除 O，加入 Y。

#### 3.6.3 挡住别的入口

| 入口 | 规则 | 来源 |
|---|---|---|
| `addPartToWorkingSet`（写入提交后、加载后、合并发布后、恢复待定提交后） | 分区“待切换”时，`min_block ≤ H` 的块一律拒绝（返回 false，调用者照现有逻辑释放占用、请求同步） | A2-M1、O2-3、O3-3 |
| `loadMissingParts`、`updateMissingParts` | 待切换分区里 `min_block ≤ H` 的缺块不走普通加载，交给切换 | A2-M1 |
| `processDropMarkers` | 切换组里的标记（含组内普通 DROP、MOVE、DETACH 标记）都不走普通处理；`load_parts = false` 的同步（如 `SYSTEM SYNC REPLICA PULL`）也不处理它们 | O2-3、O3-3 |
| 合并选择 | 待切换分区里 `min_block ≤ H` 的块不参加合并分配 | ours (shared storage) |
| `isWorkingSetComplete`、`SYSTEM SYNC REPLICA`（默认、`LIGHTWEIGHT`） | 有待切换分区就算“没完成”，不能因为这些块不在 `missing_parts` 里就报告完成 | O3-3 |
| `SYSTEM SYNC REPLICA PULL` | 只保证“切换计划已拉到”（标记和替换节点都已列出），不等切换可见、不处理切换组，不会自己等自己 | O4-建议 |
| 写入 | 新写入的块编号 > H，不受影响 | 编号只在提交时分配 |

#### 3.6.4 协议门槛（硬门槛）

- 新版本激活时写 `/replicas/<r>/protocol = 2`。
- 第一次 REPLACE 前做门槛事务：读 `/replicas` 的子节点和 `cversion`，对每个登记的服务（含不在线的）：`CHECK_STAT /replicas/<r>` 的 czxid 等于读到的副本代、`check /replicas/<r>/protocol` 的版本等于读到的版本且值 ≥ 2（只比 `cversion` 看不到子节点内容的修改）；`CHECK_STAT /replicas` 的 `cversion` 没变（期间没有新登记）；`create /protocol_version = 2`（节点原来不存在，用 create；已存在且 ≥ 2 就跳过门槛事务）。任何一个服务没有能力记录 → 拒绝 REPLACE，报出是哪个服务。
- 之后每个 REPLACE 事务带 `check /protocol_version` 的版本（确认门槛已抬）。
- 新版本建登记、激活时检查 `/protocol_version` ≤ 自己支持的版本，否则拒绝上线。
- 旧版本不认识这些节点，挡不住它回滚上线。部署规则：门槛抬起后**禁止旧版本上线**；万一上线，因为替换信息在单独节点（3.6.1），旧版本只会把这个分区按普通删除处理（短暂看到中间状态），不会卡住同步、不会写坏数据。
- 升级顺序：先把全部服务升到新版本（能读新节点）→ 确认 → 第一次 REPLACE 时自动抬门槛。

### 3.7 分离对账和孤儿记录（清理任务里，新步骤）

**对账**（每个服务；启动后、开放分区命令之前做一次；之后每轮清理做一次；用 `try_lock(detached_mutex)`，拿不到就跳过本轮）。
只看 `replica` 是我、两个代都对的 Keeper 记录，以及本地全部分离登记。跳过未决待定记录 `consumed_detached` 里的 id；读不出的待定记录存在时，整轮对账不处理“Keeper 没有记录”的那几行（不能确认是被消费了）。
启动时第一次对账失败（含 Keeper 读失败），本服务不开放 ATTACH、DROP DETACHED，直到对账成功（O2-5）。

| Keeper 记录 | 本地登记 | 本地目录 | 处理 |
|---|---|---|---|
| 有 | 没有 | — | 按 3.1 第 1–4 步建 |
| 有 | `materializing` | 任意 | 删 `tmp-materialize_<id>` 的元数据；同名目录按登记删元数据；重做 3.1 第 2–4 步 |
| 有 | `ready` | 在 `dir_name` | 正常 |
| 有 | `ready` | 叫 `attaching_<名>`、`deleting_<名>` | 崩溃残留（持锁说明没有命令在跑）：改回登记的 `dir_name` |
| 有 | `ready` | 叫 `ignored_<dir_name>`、`inactive_<dir_name>` | 基类改的名（改名后、更新登记前被杀也是这一行）：登记的 `dir_name` 改成现名，不重建 |
| 有 | `ready` | 都找不到 | 按清单重建 |
| 没有 | 有 | 任意前缀 | 已被消费：删本地元数据和登记 |
| — | 没有 | 有目录 | 不是本表管理的：不动（同名冲突时见 3.1 第 0 步） |

对账的补充规则（O3 建议）：
- `shared_<part_id>`、`tmp-materialize_<part_id>` 这两种我们起的名字，也要先核对登记里的 `part_id` 和两个代，才当作自己的。
- 登记里的 `dir_name` 已被外来目录占用（没有登记、或登记对不上）：不删它，只把我们的登记标成冲突、报警。
- 读不出的待定记录存在、又列不出相关 id 时，所有可能消费分离记录的操作（ATTACH、DROP DETACHED、孤儿清理、对账的“已被消费”一行）都暂停。
- 只有 Keeper 里 `/detached/<id>` 还在，才允许按原身份重建目录。
- 基类按分区枚举分离目录时会跳过解析不了的名字（`MT:9974-9978、10162-10168`），所以 `shared_<part_id>` 只能按名字单独操作：`ATTACH PART '<块名>' FROM 'shared_<part_id>'`、`DROP DETACHED PART 'shared_<part_id>'`。

`_tryN` 名字不当作可 ATTACH 的正常名字（`MT:10164-10168`）；我们不生成它（3.1 第 3 步）。

**孤儿记录**（清理负责人）：只在两种确定情况下转过期——`/replicas/<r>` 明确 `ZNONODE`，或它的 czxid 和记录的副本代不同（已换代）。一个多操作：
`remove /detached/<id>`（版本）+ `create /outdated/<id>` + 那个服务不在则 `check_not_exists /replicas/<r>`（照 SRMT C:681），在则 `CHECK_STAT czxid = 读到的新值`。
被摘的服务不能再按旧目录 ATTACH：它的提交 `CHECK_STAT` 会失败。

### 3.8 拒绝的命令

| 命令 | 理由 | 来源 |
|---|---|---|
| FREEZE、UNFREEZE | 冻结目录在对象盘上指向同一批对象，原表回收会删掉；也不在任何清单里，删表时管不到。`SYSTEM UNFREEZE` 走 `InterpreterSystemQuery.cpp:1166-1170`，表白名单拦不住它。我们的表不产生冻结目录（FREEZE 被拒绝），共享盘又只给共享表用，所以它在共享盘上找不到要删的东西；这一条说的是“不产生可冻结数据”，不是说该命令会报 `NOT_IMPLEMENTED` | ours (shared storage)；`web/30:396-398` 只是零拷贝复制的设置，作参考，不当作官方 SMT 的规定（O-建议 3 更正） |
| FETCH PARTITION/PART | 共享存储只有一份数据；要从别的表拿数据用 ATTACH FROM | official doc `local/tests.md:1330`（“no fetches in shared merge tree”） |
| FORGET PARTITION | `/parts/<分区>` 建后永不删：写入在提交前建分区节点、监听也按分区挂；删掉它，并发写入会 `ZNONODE` 失败。不提供假成功 | SRMT P:143；我们 `SharedMergeTreeSink.cpp:626-627` |
| MOVE … TO DISK/VOLUME | 共享表只有一个盘 | 第三稿第 1 节 |
| MOVE … TO SHARD | 基类本来就报 `NOT_IMPLEMENTED`（`MT:8676-8679`） | 官方基类 |

---

## 4. 变体引擎

| # | 规则 | 来源 |
|---|---|---|
| V1 | 注册 `SharedSummingMergeTree`、`SharedAggregatingMergeTree`、`SharedCollapsingMergeTree`、`SharedVersionedCollapsingMergeTree`、`SharedCoalescingMergeTree`、`SharedGraphiteMergeTree`，注册放在第 0 步已补回的云块里（云树 `registerStorageMergeTree.cpp:4728-4740`，现有 `SharedMergeTree`、`SharedReplacingMergeTree`），每个变体加一行 `factory.registerStorage`；`Shared` 前缀解析（`:218-247`）和构造分派（`:1204-1216`）已经共用，不用再改。依据同第 0 步计划第二节第 14 条（Q13 按推荐，用户待最终确认） | official doc `web/04-docs-sharedmergetree.md:22、97`；Coalescing 见 `local/tests.md:266-281` |
| V2 | 协议不改。合并参数（类型、`cleanup`、`deduplicate`、`part_type`）和合并时间 `merge_time` 已在 `Merge` 条目里，执行时传给合并（`SharedMergeTreeMergeTask.cpp:221、273`） | 已有 |
| V3 | 一个合并只发布一次（CAS），接管者做出的结果替换不了已发布的。所以不要求各服务的合并结果逐字节相同 | ours (shared storage) |
| V4 | `OPTIMIZE … CLEANUP` 只给 Replacing（已有，`StorageSharedMergeTree.cpp:1683`） | 已有 |
| V5 | 多服务建表时沿用严格比对：`ReplicatedMergeTreeTableMetadata` 已保存并比较 sign、version、求和列和 Graphite 配置哈希（`ReplicatedMergeTreeTableMetadata.cpp:62-74`）；配置不同就拒绝登记 | O-建议 6（更正第一稿“谁合并谁说了算”） |
| V6 | 恢复时 `restore_replicated_merge_tree_to_shared_merge_tree` 把 `Replicated*` 换成 `Shared*`（`RestorerFromBackup.cpp:881-893`），6 个名字注册后可用 | official doc `local/00-index.md` 第 38 条 |

验收（A-S5、O-建议 4）：每个变体跑写入、合并、OPTIMIZE FINAL、两台结果相同、接管、删分区；
另测：两服务 Graphite 配置不同时建表被拒；`SharedGraphiteMergeTree('graphite_rollup')` 省略 Keeper 路径的写法；VersionedCollapsing 的 `sign, version`；
Replacing、Coalescing 同键不同版本在接管后的结果（比内容，不只比行数）。现有注释“只注册通过了故障测试的变体”照办。

---

## 5. BACKUP / RESTORE

### 5.1 BACKUP

用户 2026-12-16 定（Q14）：照官方 ReplicatedMergeTree 的逻辑做，不另设采集者。依据：云树里官方 `BackupCoordinationReplicatedTables.cpp:4-6` 在云块里 include `SharedMergeTree/SharedMergeTreeMutationEntry.h`，云树的 `isReplicated()` 认 `Shared`（`registerStorageMergeTree.cpp:226-233`），**推断**官方 SMT 的备份就走 RMT 这条协调。

官方协调怎么做（`Backups/BackupCoordinationReplicatedTables.h:13-57`、`.cpp:160-216`）：
- 每个参与备份的服务报自己的块列表和校验和（`addReplicatedPartNames`）；
- 按块名合并；同名块校验和不同就报错；被别的块覆盖的块去掉；
- 每个块指定**一个**报过它的服务去写（各服务按同样的顺序排列服务名，结果一致）；
- 备份里每个服务的数据路径下都有完整的块集合。

| # | 规则 | 来源 |
|---|---|---|
| B0 | `backupData` 照 SRMT（SRMT C:1121-1175，和 RMT 同一套）：取本服务的可见数据块 → `backupParts` → `addReplicatedDataPath`、`addReplicatedPartNames` → post 任务里只写协调分给本服务的块。**取块走和 REPLACE 共用的快照门禁**：先取 `switch_mutex`（共享）→ 检查“工作集损坏”标志和可读状态 → 一次取得所选块的强引用 → 放锁，再做 `backupParts` 和协调。RMT 直接调 `getVisibleDataPartsVector`（`StorageReplicatedMergeTree.cpp:11895-11901`），不经过 `getStorageSnapshot`，所以 3.6.2 第 5 步的门禁要单独加在这里 | 官方 RMT、SRMT；A7-M1、O9-2 |
| B1 | 入口 `assertCanRead`；设了 `experimental_lightweight_snapshot` 或 `BACKUP FROM SNAPSHOT` 类设置 → 明确报错，不退化成普通备份 | A-M6；O-建议 3 |
| B2 | 共享存储上同名块就是同一个块（同一个 `part_id`、同一批对象），各服务报的校验和一定相同 | ours (shared storage) |
| B3 | **对象在读期间不被回收**：我们的表要求库有 UUID（`StorageSharedMergeTree.cpp:244`），基类让备份项持有表和数据块指针（`MT:8880-8889、8968-8976`）。被持有的本地数据块不会被本地清理（`grabOldParts` 看引用计数），它的占用 `/pins/<part_id>/<服务>-<会话>` 就一直在，回收流程不会把它转成待删。**每个块由谁读**：协调指定的那个服务，读的是**它自己**在 `backupData` 里收集、自己持有指针、自己占用着的块；别的服务的占用与此无关。落后的服务同样占用着自己工作集里的活跃块。<br>**关表时**（O9-1）：`DETACH TABLE`、`DROP TABLE`（不是最后一个服务）会调 `shutdown`，现在的 `shutdown` 会主动解除全部占用（云树 `StorageSharedMergeTree.cpp:1036-1050`，注释假设“没有查询在用这些块”，备份不算查询）。改：引擎记一份“备份读取引用”（`part_id` → 引用数），`backupData` 在持 `switch_mutex`（共享）取块的同一个 `state_mutex` 临界区里登记（和 `shutdown` 读占用表互斥，不会漏登），用官方 `wrapBackupEntriesWith` 把一个生命周期对象挂到这些备份项上，备份项全部释放时减；`shutdown` 跳过仍有备份引用的块，最后一份引用释放时再解除它们的占用；生命周期对象的析构里调 `unpinParts` 要包 `try/catch`（析构不能抛，失败的占用随会话结束或下次清理处理）。最后一个服务删表会删全部对象（显式删表，第一版第四稿 R8），备份随之失败 | 官方基类 + ours (shared storage)；O9-1 |
| B4 | 会话丢失：占用随会话消失，正在读的备份只受 `parts_kill_delay_period` 保护；更久时对象可能被删，读会报“对象不存在”，整个备份失败。不会读到错数据（对象不可改、键不复用） | 第一版第四稿 R7 |
| B5 | REPLACE 切换对单个服务是原子的：一个服务报的块列表只会是切换前或切换后（3.6.2）。但多服务、不同时刻采集时，A 在 REPLACE 前报旧版 O、B 在之后报新版 X，编号不交叠，官方协调两份都留，恢复出来是两版相加；块相交但互不包含时协调直接报错（`BackupCoordinationReplicatedTables.cpp:64-89`）。这和官方 RMT 相同（见已知限制 2） | 3.6.2；A7-S1、O9 建议 |
| B6 | 备份内容是普通数据块文件，可恢复到任何 MergeTree 引擎 | 官方基类 |
| B7 | **本服务已确认、还没加入工作集的写入**（O9-3）：INSERT 在断线后才确认提交成功时，只请求同步就返回（`SharedMergeTreeSink.cpp:769-780`）；提交成功但本地加入失败时也交给后台（`:803-828`）。RMT 在这些成功分支先把块加进本地（`ReplicatedMergeTreeSink.cpp:1022-1026、1061`），我们没有，于是“客户端已收到成功、却没有任何参与者报这个块”。改：引擎记一份“已提交未加入”的块名（这两条路径登记；加入工作集、被删除标记处理、或已被本地活跃块覆盖（`containsPart(active_info, info)`，例如别的服务把它合并了、本服务加载的是合并结果）后移除，否则会永久残留、之后的 BACKUP 一直等到超时）；`backupData` 取块前如果这份名单不空，先请求同步并等它清空，最多等 `receive_timeout`，等不到就让这张表的备份报错，提示先 `SYSTEM SYNC REPLICA`。只管本服务自己确认过的写入；别的服务写入、本服务落后，仍是和 RMT 相同的限制 | O9-3 |
| B8 | 同名块校验和：协调按 Keeper 路径和块名归并，比较 `checksums.getTotalChecksumUInt128()`（`MT:8981`，由文件名和文件哈希算出），不比 `part_id` 或表代。本地块是按清单重建元数据、再从块文件加载 `checksums.txt` 的（`SharedMergeTreeSync.cpp:888-912`、`IMergeTreeDataPart.cpp:2197-2224`），不用改清单格式。发现不同整次失败；只有一个服务报的块没有交叉验证。保留默认 `check_parts`。备份期间不能删表再在同一路径重建 | O9 建议 |

**已知限制（和官方 RMT 相同，文档写明）**：
1. 所有参与备份的服务都还没建出这张表（Replicated 库 DDL 没追上）时，没人调 `backupData`，备份里这张表是空的（`BackupEntriesCollector.cpp:845、881-889` 只登记数据路径）。只选中落后的服务时，表存在也可能缺新块。
2. 各服务采集时刻不同：落后的服务可能把已删分区的块报上来；多服务并发 REPLACE 时新旧两版可能同时进备份（B5）。官方协调只去掉“被覆盖的块”，不认识删除标记。
3. 多张表之间没有共同快照。

**相对官方 RMT 的差异**（A7-S2、O9-1、O9-3）：
- 读备份的过程中，本服务的 Keeper 会话断开超过 `parts_kill_delay_period`，而且没有别的服务还占用这个块时，对象可能被回收，读会报错、整个备份失败；不会写入错数据。RMT 各副本有自己的文件，没有这一条。
- 关表（DETACH、非最后一个服务的 DROP）不会让正在读的备份失去占用（B3）；最后一个服务删表会删掉全部对象，备份失败。
- 本服务已确认、还没加入工作集的写入不会被漏掉（B7）。

建议：备份前在每个参与的服务上执行 `SYSTEM SYNC DATABASE REPLICA <库>`，对要备份的表执行 `SYSTEM SYNC REPLICA <表>`。

### 5.2 RESTORE

**恢复的建表**（A3-M1、O3-1，已核实）：

- 引擎构造函数拿到的是全局 `Context`（`StorageFactory.cpp:241-256`；云树 `registerStorageMergeTree.cpp:1204-1216` 传 `context`），`isUnderRestore()` 在那里恒为假。改用官方现成的 `StorageFactory::Arguments::is_restore_from_backup`（`StorageFactory.h:65`，解释器建表时传入，Replicated 库的 DDL 回放也带这个标志）。在第 0 步补回的云块里把它作为一个构造参数传给 `StorageSharedMergeTree`。依据：同一函数里官方构造 `StorageReplicatedMergeTree` 时也把按本次查询算出的 `need_check_table_structure`、`create_query_zk_retries_info` 作为参数传入（`registerStorageMergeTree.cpp`，26.8 原文 1184-1207 行），共享表的构造分支照同样的写法多传一个本次查询的标志。
- 建表多操作里新增持久节点 `/table_uuid` = 本地表 UUID。
- `is_restore_from_backup` 为真、目标 Keeper 路径已经有表（建表时 `ZNODEEXISTS`，或先读到 `/metadata`）时：
  - `/table_uuid` 存在且等于本地表 UUID → 同一次 `RESTORE … ON CLUSTER` 的另一个服务（协调给各服务同一个新 UUID，`RestorerFromBackup.cpp:875`），照常登记成新服务。协调以格式化后的 CREATE 文本为键（`RestoreCoordinationOnCluster.cpp:313-337`）：各服务显式写了不同副本名、路径或参数时拿到的 UUID 不同，照样拒绝，不退回“同名就放行”。`/table_uuid` 和 `/metadata` 在同一个多操作里建；已有根时在同一次表代核对里读，登记仍带原 `/metadata` 的 czxid；区分“自己首次建根成功后的第二轮登记”和“冲突后加入”（O4-建议）；
  - `/table_uuid` 不存在（旧表）或不相等 → 撞上了别的表（Replicated 库没调备份钩子留下的原路径、写死的固定路径、建根时被别人抢先），**拒绝**，提示先用新路径建表再 `RESTORE … SETTINGS create_table = 'if_not_exists'`。
- 普通 CREATE 加服务、重启 ATTACH、恢复到已存在的表（`create_table = 'must_exist'` / `if_not_exists` 时表已在）都不走这条检查。
- 备份时换回 `{uuid}`：覆盖 `applyMetadataChangesToCreateQueryForBackup`（`IStorage.h:283`），照 `DDLAdjustingForBackupVisitor.cpp:57-71` 的两件事做，先 `clone` 再改；去默认参数时保留“第 3 个参数不是字面量才去”的判断（`:66`）。这只是导出方便；旧备份和 Replicated 库靠上面的建表检查（A3-S3、O3-1）。

**判空、首批和恢复锁**：

1. `acquireInsertingDataIntoReplicatedTable(表的完整 Keeper 路径)`：同一次 RESTORE 只有一个服务写数据（SRMT C:1237-1238）。
2. 检查目标表可写和 `table_readonly`；同步失败不继续（SRMT C:1243；O-10）。
3. 在同一个会话上：Keeper 屏障 `sync <zk>/parts` → **先读 `/block_number` 的值 V 和版本 v** → 再完整列分区 → 有非标记条目就 `throwTableIsNotEmpty`。
4. 首批事务**直接用这对 (V, v)** 算编号并 CAS（`commitNewParts` 的 `expected_block_number`，不用缓存、冲突不自动重读，`SharedMergeTreeCommit.cpp:407-427、564-571`）。
   - 只有一批：带 `check_not_exists /restore_lock` 就够，不建锁（A3-M3）。
   - 多批：同一事务建临时节点 `/restore_lock = {restore_uuid, 首批 op_id}`（`restore_uuid` 可以由用户指定、会话也是整个服务共用的，只有首批 op_id 能区分这一次尝试，O6-1）。首批发出之前，先在本地写一条**恢复记录**（临时文件 + fsync + rename，并同步父目录，同待定记录，`SharedMergeTreeCommit.cpp:172-180`）：`{restore_uuid, 表代, 副本代, 首批 op_id, 实际发送的会话号}`，**持久化完成后才发请求**。首批确定没提交、换会话重试前，先更新记录里的 op_id 和会话号。它是“释放锁的责任”的唯一持久记录（O4-1、O5-1）。
5. CAS 冲突：说明判空之后有人写了，回到第 3 步重新判空，非空就报错。
6. 首批成功后（ZOK 和断线后确认的提交都一样）：在同一会话 `sync` 后读 `/restore_lock`，值等于 `{restore_uuid, 记录的首批 op_id}`、`ephemeralOwner` 等于记录的会话号、表代一致才采用它的 czxid，写进恢复记录；否则恢复失败（锁已随会话消失，或不是我们的）。读失败、查询取消：恢复记录还在，后台接手（第 8 步）。责任交接在撤掉首批待定记录之前完成：恢复记录先写好，待定记录才删，不会出现两份都不管（O5-1）。只有一批的恢复没有锁，不做这一步。
7. 续批事务 `CHECK_STAT /restore_lock` 的 czxid 等于首批的。别的命令在锁存在时都失败（2.2）。
8. 释放锁（O4-1）：
   - 正常结束：把 `remove /restore_lock` 并进**最后一批**的提交事务（这批本来就带 `CHECK_STAT /restore_lock` 的 czxid），数据和解锁一起提交。
   - 其它情况（失败、取消）：一个多操作 `CHECK_STAT /restore_lock czxid = 记录的值` + `remove /restore_lock`。前台、后台用同一个函数。czxid 对不上（别的恢复的新锁）就不碰，只删自己的恢复记录。不用“先读后按版本删”：读和删之间别的恢复可能新建同名锁，版本又是 0。
   - 后台（O5-1、A5-S2）：清理任务看本地恢复记录。①对应的恢复任务还在本进程运行 → 不碰。②首批还有未决的待定记录（同一个 op_id）→ 先按待定记录判定；判定前**即使看不到锁也不删恢复记录**（迟到的首批之后还可能建锁）。③首批确定没提交（`NotCommitted`）→ 不会有锁，删记录。首批是 `NotCommittedOrCollected`、或待定记录已撤但本地证明不了结果：只要原请求已不可能迟到（判定已对 `last_commit` 写过放弃记录或版本已变），仍按⑤用原令牌探查锁，有自己的就释放，不把“看不到清单”当成“没有锁”（O6-1）。④首批已提交、记录里有 czxid → `CHECK_STAT czxid + remove` 一个多操作。⑤首批已提交、记录里没有 czxid → 同一会话 `sync` 后 `tryGet /restore_lock`，核对值是 `{restore_uuid, 记录的首批 op_id}`、`ephemeralOwner` 是记录的会话号、表代一致，用读出的 czxid 走④；锁不存在，或存在但不是我们的（已换代）→ 删记录。失败就留着下轮再试。
   - 首批结果未知：由后台第②条处理，不另开路径。
9. 失败时报出已确认的批和未决的批，不自动重发。

**恢复任务（我们自己的，不改官方）**：

| # | 规则 | 来源 |
|---|---|---|
| T1 | 覆盖虚函数 `restoreDataFromBackup`（`IStorage.h:289`），不调基类 `restorePartsFromBackup`（它的 `RestoredPartsHolder` 是 `.cpp` 私有类，回调 `attachRestoredParts` 没有恢复编号，`MT:9069-9084`）。自己的恢复任务对象持有恢复上下文（`restore_uuid`、(V, v)、对象守卫、全部临时目录守卫）；按备份文件列表登记拷贝任务（`restorer.addDataRestoreTask`），用 `backup->copyFileToDisk` 拷到 `tmp_restore_*`，用基类 protected 的 `loadPartRestoredFromBackup`（`MT.h:1980`）加载 | A2-M3、O2-2、O3-6 |
| T2 | 用官方恢复任务的“分轮”机制：拷贝任务可以追加下一轮任务，最后一个拷贝任务成功时登记一个提交任务，框架在下一轮前收齐上一轮（`RestorerFromBackup.cpp:1127-1154`）。提交任务按原 `min_block` 排序（同 `MT:9050-9082`）后分批提交（每 100 块且受字节数限制）。**不在工作线程里等同一个线程池的其它任务**。`attachRestoredParts` 是纯虚，只写一个报 `LOGICAL_ERROR` 的实现，永远不经过它 | O3-6、O4-建议 |
| T3 | 守卫在任务里登记：每个临时目录建好就登记（含还没加载成数据块的半成品）。每批 Keeper 成功或待定记录接管时，**先**无异常地把这批的目录和对象从清理集合里交出去，再做可能失败的本地发布 | A3-M3、O3-6、O4-建议 |
| T4 | 清理时机：零块、取消、只跑了部分任务、普通异常、部分成功都要清理。清理在所有任务都退出之后由最后一个持有者做；最后一份引用可能在工作线程里释放，所以**析构函数不等待任何任务**（不能等自己）。清理时在目录守卫成员析构之前，对清理集合里仍独占且确定没提交的临时目录，从本地元数据读出全部对象交给 `SharedObjectRemover`，再让目录守卫删本地元数据 | A3-M3、O3-6、O4-建议 |
| T5 | 层级照 SRMT `reset_level`；不写去重编号 | SRMT P:973-984、P:204-209 |
| T6 | 拒绝：`restore_broken_parts_as_detached = 1`（基类会直接改名进 `detached/`，绕过 Keeper，`MT:9255`）、带投影、补丁块 | A-M6、O-10 |
| T7 | 不自动续传。建议恢复到新表；失败后删掉重来 | O-10、O2-7 |
| T7a | 只支持恢复到空表：`allow_non_empty_tables = 1` 第一版报 `NOT_IMPLEMENTED`。备份里没有这张表的数据、或分区过滤后零块：什么都不做、不判非空（照 `MT:8997-9013`） | O4-建议 |
| T8 | 已知遗漏：拷贝时**进程被杀**，已上传的对象成为孤儿。单独计量，并入以后的按桶扫描 | 第三稿第 14 节 |

验收：新表的 Keeper 根路径、表代、`/table_uuid`、对象键都和源表不同；写死路径的备份 RESTORE AS 被拒；两服务 `RESTORE … ON CLUSTER` 同时建表都成功；Replicated 库 DDL 回放；`structure_only`；建根竞争。

## 6. 要加的测试（`test/v1_test.sh`，两台服务）

| # | 场景 | 期望 |
|---|---|---|
| 1 | 每个变体（第 4 节验收项） | 和单机同引擎结果相同；配置不同被拒 |
| 2 | 两个目标同时 MOVE 同一来源；复制期间另一服务 DROP PART、DETACH、REPLACE、发布合并 | 每个来源身份最多被消费一次；不复活已删块 |
| 3 | MOVE 提交后丢回复；旧命令返回前来源新写入 Q；换服务重发原 SQL | 原 MOVE 结果判定正确、不重做；重发是新命令，会移走 Q（符合 2.6 的承诺范围） |
| 4 | 来源落后半个分区、来源真空、来源有内容相同的多个合法块，分别做 REPLACE、ATTACH FROM；ATTACH FROM 第一批完成后来源合并再重跑 | 落后时等齐后再做；真空默认报错；相同块都附加；重跑后的重复行为和 2.6 写的一致 |
| 5 | REPLACE 期间两台服务连续读；故障点让新块加载失败；服务停着时连做两次 REPLACE 再启动；REPLACE 后接着 DROP PARTITION | 只见旧版或完整新版；不出现空分区（除非最后确实被删）；加载失败期间一直是旧版 |
| 5a | 门槛：有一个登记的服务是旧版本或没有能力记录时 REPLACE；门槛抬起后启动旧版本 | REPLACE 被拒并报出服务名；旧版本不卡同步、不写坏数据 |
| 6 | DETACH 在写登记、建目录、改名各步被杀；`detached/` 里已有别人放的同名目录 | 重启后目录、登记、Keeper 记录一一对应；别人的目录不被碰 |
| 7 | ATTACH 与对账、DROP DETACHED 并发；ATTACH 提交后丢回复 | 不复活、不丢；目录名不冲突 |
| 8 | 有分离目录的服务被 `SYSTEM DROP REPLICA`，再建同名服务 | 孤儿记录转过期；新服务不能 ATTACH 旧目录 |
| 9 | ATTACH 一批里部分块被判为重复 | 重复块留在 `detached/`，它们的记录不退役 |
| 10 | 复制到第 6 块失败（故障点） | 前 5 块的新对象被删 |
| 11 | MOVE 后删来源表、删目标表（最后一个服务） | 各删各的对象 |
| 12 | BACKUP ON CLUSTER 期间做 REPLACE、写入、合并；一个服务落后 | 条件断言：同名块校验和一致、每块只写一份、被覆盖的块去掉；落后服务报的块在它读完前没被回收；采集时刻跨过 REPLACE 时新旧两版可能都在（和 RMT 相同），块相交但互不包含时报错。不断言恢复结果对应某一时刻 |
| 13 | 会话丢失：先让块 P 过期、最后一个占用消失、远端对象确实删掉，再让一次没缓存、没读完的读继续 → 备份失败，不发布残缺备份；另一个服务仍占用 P 时同样掉线 → 备份成功 | 按对象是否真被删断言，不按断线时间断言 |
| 14 | RESTORE 判空后另一服务写入；第一批后另一服务 TRUNCATE；第二批丢回复；第三批前被杀；按分区过滤后零块；拷贝中途普通异常 | 判空冲突报错；锁挡住 TRUNCATE；不静默重复；没提交的对象被删；零块不留状态 |
| 15 | RESTORE AS 新表后删源表；写死 Keeper 路径的备份 RESTORE AS；`structure_only` | 新表数据完整；路径、表代、对象键不同；写死路径被拒，不挂到原表 |
| 16 | 拒绝清单：FREEZE、FETCH、FORGET、MOVE TO DISK、REPLACE ALL、轻量快照 | 报对应错误 |
| 17 | 最终一致性：Keeper、S3 对象、两台服务的数据块一致 | 同现有第 89 项 |
| 18 | REPLACE 切换：第 2 块加入时抛错（故障点）；切换期间并发 `count()`；替换块和之后写入的块合并跨过 H；`SYSTEM SYNC REPLICA PULL` 遇到组内后续 DROP；持续每秒 20 次写入期间切换 | 旧版保持或完整新版；`count()` 不读到中间值；切换能完成（不活锁） |
| 19 | 盘层：共享表 CREATE、重启 ATTACH、DROP 都不被自己的拦截挡住；普通 MergeTree 放在 `s3_with_keeper` 盘上写数据；别的引擎从共享表 ATTACH FROM 走到硬链接 | 共享表正常；普通表写入报错；硬链接报错 |
| 20 | 已知限制的复现：全部参与者都没建出表；落后服务带回已删分区 | 和官方 RMT 行为一致（空表、带回旧数据），文档有说明 |
| 21 | 多批 RESTORE 首批丢回复；首批 ZOK 后取锁失败但会话没死；撤掉待定记录后、存 czxid 前取消；首批迟到、后台先读到无锁；停在解锁的检查和删除之间时换成别的恢复的锁；最后一批丢回复；解锁成功但本地旧恢复记录没删、同一服务同一会话复用同一个 `restore_uuid` 开始新恢复；单批 RESTORE 丢回复；恢复中途另一服务 DROP PARTITION、DETACH | 锁身份核对正确；不误删别人的锁；后台按恢复记录补取 czxid 后释放，不会认领新恢复的锁；迟到首批的锁也被释放；最后一批不重复提交；单批不找锁；DROP、DETACH 被挡 |
| 25 | REPLACE 切换：移除第一个旧块后注错；新块提交后、`part_ids` 登记前注错；进入提交前注错；同会话的旧加载任务迟到；封表后 Keeper 断线再恢复；切换成功但第一个标记的确认丢回复；跨 H 合并 + 迟到的旧写入交错 | 正常切换只见完整旧版或新版；故障后表明确拒绝读写（断线重连后仍拒绝），已在读的旧查询读完；DETACH/ATTACH TABLE 后行数、身份、占用和 Keeper 一致；只补确认不重复加入；旧写入不复活 |
| 26 | BACKUP：单机备份；增量备份；带 `experimental_lightweight_snapshot` | 成功；成功；报错 |
| 27a | 备份读数据中途：A 执行 `DETACH TABLE`（或非最后一个服务的 `DROP TABLE`），B 合并掉 P 并回收，A 会话不断 | 备份成功；P 在备份引用释放后才被回收 |
| 27b | `backupData` 入口检查后暂停，注入 REPLACE 移旧失败（封表） | 备份拒绝，或用已固定的旧快照；不出现新旧混合 |
| 27c | INSERT 提交后丢回复、暂停本地加载，立刻 BACKUP，再恢复核行数 | 备份等到块加入后再取，或报错提示 SYNC；不静默漏数据 |
| 27d | 同名块在两个服务上校验和不同（故障注入） | 整次备份失败 |
| 27e | `backupData` 登记备份引用和 `shutdown` 解除占用并发（关表与登记竞争） | 要么备份先登记、关表跳过这些块；要么关表先完成、备份报表已关闭；不出现占用被解除而备份仍在读 |
| 27f | 已提交未加入的块在加入前被别的服务合并、本服务加载了合并结果 | 名单里的旧名字被移除；之后的 BACKUP 不等待、不超时，合并结果被备份 |
| 27 | 盘层：同一路径 DETACH TABLE 后立刻 ATTACH TABLE；两张已登记共享表之间 move 文件 | 旧实例不撤新实例的登记；跨表 move 报错 |

---

## 7. 能放开的官方 stateless 测试（候选，不是通过数）

用 `test/stateless/select_tests.py` 在本机源码上算（2026-12-16 北京时间，挑出 3191 个，排除 1668 个）。

| 类 | 个数 | 说明 |
|---|---|---|
| 只因 `other_mergetree_engine` | 48 | |
| 只用变体、现在根本没入选 | 132 | 要改 `rewrite.py` 把 6 个变体（含 `Replicated*` 写法）换成 `Shared*` |
| 只因 `partition_command` | 45 | `00952_part_frozen_info`（FREEZE）仍排除 → 44。往 `detached/` 手工放目录再 ATTACH 的测试会被 A2 拒绝（个数没核实） |
| 变体 + 分区命令 | 2 | |
| 只因 `backup_restore` | 7 | |
| **合计** | **约 233** | 几个按 RMT 内部行为写的测试（`02915_move_partition_inactive_replica`、`03356_pull_entry_before_detach_part`）可能要单独看 |

测试工具改动（约 40 行 Python）：`select_tests.py` 去掉 `other_mergetree_engine`、`backup_restore`，`partition_command` 只留 FREEZE、UNFREEZE、FETCH、FORGET、MOVE TO DISK/VOLUME；`rewrite.py` 的 `ENGINE_RE` 加 6 个变体。

---

## 8. 代码改动和行数估计

文件位置按官方闭源树（审计第二节）。`.cpp` 放在哪里跟随引擎整体的决定（审计 5.2：`src/Storages/SharedMergeTree/` 不被开源 CMake 收集），本表只写逻辑归属。
官方私有文件名看得到的只有 `StorageSharedMergeTree.{h,cpp}`、`SharedMergeTree/MergeMutateIntention.h`、`SharedMergeTree/SharedMergeTreeMutationEntry.h`、`MetadataStorages/Keeper/MetadataStorageFromKeeper.{h,cpp}`；其余文件名是我们定的（官方叫什么不知道）。

| 部分 | 文件 | 新增行数（估） |
|---|---|---|
| 注册 6 个变体 | 云树 `registerStorageMergeTree.cpp` 的云块（第 0 步已补回） | 每个变体约 5 |
| `commitNewParts`（从写入抽出，加逐块和整事务附加请求、预检、恢复锁检查） | `SharedMergeTree/SharedMergeTreeCommit`、`SharedMergeTreeSink` | +300，−120 |
| 按清单复制数据块 + 对象守卫 | 新 `SharedMergeTree/SharedMergeTreeAttach` | 250 |
| 来源快照、两表检查 | 同上 | 250 |
| DETACH、DROP DETACHED、ATTACH（含预检）、分离记录和登记、对账、孤儿清理 | `SharedMergeTree/SharedMergeTreePartitions`、`SharedMergeTreeAttach`、`SharedMergeTreeCleanup` | 800 |
| ATTACH FROM（含 ALL）、REPLACE | `SharedMergeTreeAttach` | 250 |
| REPLACE 切换计划、入口拦截、`/replacements`、协议门槛 | `SharedMergeTreeSync`、`SharedMergeTreePartitions`、`StorageSharedMergeTree` | 500 |
| MOVE TO TABLE | `SharedMergeTreeAttach` | 200 |
| BACKUP（照 SRMT 的 `backupData`，加快照门禁、备份读取引用、已提交未加入名单）、RESTORE（自己的恢复任务、判空顺序、恢复锁、路径检查、`applyMetadataChangesToCreateQueryForBackup`） | `StorageSharedMergeTree.cpp`（RMT 的备份恢复也写在 `StorageReplicatedMergeTree.cpp`）、新 `SharedMergeTree/SharedMergeTreeBackup` | 550 |
| 白名单、拒绝消息、`alterPartition` 覆盖、头文件 | `StorageSharedMergeTree.{h,cpp}` | 80 |
| 盘层：事务代理、表目录登记和撤销、拒绝未登记目录的写和生成键、拒绝硬链接、解包装（2.3.1） | `Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.{h,cpp}`（本体第 0 步已有） | 300 |
| 引擎查盘：`metadata_type == MetadataStorageType::Keeper` | 第 0 步已改（云树 `StorageSharedMergeTree.cpp:261`） | 0 |
| **C++ 合计** | | **约 3,700 新增，约 120 删除**（第九稿去掉单一采集者 −300；第十稿加备份引用、门禁、已提交未加入名单 +100） |
| 测试 | `test/v1_test.sh` | 约 900 |
| 测试工具 | `test/stateless/{select_tests,rewrite}.py`、README | 约 40 |

乙线不用 `MergeMutateIntention.h`（合并、变更意向）和 `SharedMergeTreeMutationEntry.h`（变更条目）：乙线没有变更。
注意：开关打开后，官方 `BackupCoordinationReplicatedTables.cpp:4-6` 会 include `SharedMergeTree/SharedMergeTreeMutationEntry.h`，这个文件由线 A 提供（乙线备份不备份变更）。

### 8.1 官方文件改动清单（第五稿）

乙线只动一个官方文件，而且只动第 0 步已补回的那个云块（第 0 步计划第二节第 14 条）：

| 文件 | 改动 | 行数 | 依据 |
|---|---|---|---|
| `src/Storages/MergeTree/registerStorageMergeTree.cpp` 云块（云树 `:4728-4740`） | 注册 `SharedSummingMergeTree`、`SharedAggregatingMergeTree`、`SharedCollapsingMergeTree`、`SharedVersionedCollapsingMergeTree`、`SharedCoalescingMergeTree`、`SharedGraphiteMergeTree` | 约 30（每个变体一次 `registerStorage` 和说明） | 官方文档：每个 MergeTree 引擎都有 Shared 对应，并点名其中 6 个（`web/04:22、97`）；官方测试脚本把 `ReplicatedCoalescingMergeTree` 换成 `SharedCoalescingMergeTree`（`local/tests.md:266-281`）。前缀解析和构造分派已共用 |
| 同文件云块（云树 `:1204-1216`） | 构造 `StorageSharedMergeTree` 时多传 `args.is_restore_from_backup` | 1 | 官方同一函数构造 `StorageReplicatedMergeTree` 时就把本次查询算出的参数（`need_check_table_structure`、`create_query_zk_retries_info`）传进构造函数（26.8 原文 1184-1207 行）；`is_restore_from_backup` 是官方现成字段（`StorageFactory.h:65`）。用途见 5.2 |

第三稿计划的 4 处官方改动仍然都不需要（第四稿已改用挂接点，第五稿按审查补了细节）：

| 第三稿计划 | 第五稿做法 | 官方改动 |
|---|---|---|
| `cloneAndLoadDataPart` 共享来源强制复制 | `MetadataStorageFromKeeper` 事务代理拒绝硬链接（2.3.1 K5） | 0 |
| 普通 MergeTree 建表拒绝共享盘 | 同一个类只许登记过的共享表目录写（K2–K4、K7） | 0 |
| `DDLAdjustingForBackupVisitor` 处理 Shared | 覆盖 `applyMetadataChangesToCreateQueryForBackup` + 建表时 `/table_uuid` 检查（5.2） | 0 |
| `restorePartsFromBackup` 恢复上下文和丢弃钩子 | 覆盖 `restoreDataFromBackup`，自己的恢复任务（5.2 T1–T4） | 0 |

查过、对乙线有用的官方挂接点：

| 挂接点 | 用来做什么 |
|---|---|
| `MetadataStorageFactory.cpp:151-177`（云块，注册 `keeper` 元数据类型，构造 `MetadataStorageFromKeeper`） | 盘层拦截、删元数据不删对象 |
| `BackupCoordinationReplicatedTables.cpp:4-6`（云块） | 说明官方 SMT 备份走“复制表协调”（推断），和 5.1 一致 |
| 云树 `registerStorageMergeTree.cpp:226-233` 的 `isReplicated()` 认 `Shared` | `extractZooKeeperPathFromReplicatedTableDef` 认共享表，备份时替没建表的服务登记数据路径（5.1 已知限制 1） |
| `StorageFactory::Arguments::is_restore_from_backup`（开源，`StorageFactory.h:65`） | 识别 RESTORE 建表（5.2） |
| `IStorage::applyMetadataChangesToCreateQueryForBackup`、`backupData`、`restoreDataFromBackup`（`IStorage.h:283-289`）；`MergeTreeData::loadPartRestoredFromBackup`（protected，`MT.h:1980`） | 备份、恢复都在我们自己的覆盖里做 |
| `BackupsWorker.cpp:724-731、812-820`、`IBackup.h:116-160`、`BackupSettings.h:116`（云块，轻量快照、可续传备份） | 乙线不做，入口报错（5.1 B1）；这些云函数的定义由第 0 步的桩负责 |

分三批做，每批单独外审、单独测：变体（可直接写）→ 分区命令（先 DETACH/ATTACH/DROP DETACHED，再 ATTACH FROM/REPLACE/MOVE）→ 备份恢复。
第二批开工前先量 Q9。

---

## 9. 未决问题（等用户逐个定）

两轮外审对 Q1–Q6、Q8 的倾向都和推荐一致；Q7 已改成限制；Q9 两家都要求先量；Q10、Q11 按第 2 轮意见改了推荐；Q12 用户 2026-12-16 已定：照官方，两边都必须是 Shared 引擎。

| # | 问题 | 推荐 | 备选和代价 |
|---|---|---|---|
| Q1 | ATTACH 自己 DETACH 出来的数据块：复制还是复用对象 | 复制（两家同意） | 复用：要等老占用释放或做对象级引用计数 |
| Q2 | MOVE：一个跨表事务还是两个 | 一个，按 3.5（两家同意） | 两个：中途失败两边重复 |
| Q3 | FREEZE | 拒绝（两家同意） | 持久占用：删表仍删冻结数据，解冻授权难 |
| Q4 | FORGET PARTITION | 拒绝（两家同意） | 假成功会误导 |
| Q5 | BACKUP 前屏障并等齐 | **已被 Q14 的决定取代**：照官方 RMT，不等齐；建议备份前 `SYSTEM SYNC DATABASE REPLICA`、`SYSTEM SYNC REPLICA` | — |
| Q6 | 轻量快照 | 乙线不做，明确报错（两家同意） | 另起一条线 |
| Q7 | 来源表在别的存储或别的盘 | 第一版拒绝：同一存储身份**且同一盘名** | 允许：跨端点、跨盘复制路径没测过，以后单测再开 |
| Q8 | 分离目录只在发起的服务上 | 是；我们自定的范围，服务被摘后失去 ATTACH 机会（两家同意） | 全表可见：要同步 `/detached`，改动大 |
| Q9（已量，2026-12-16） | WEKA S3 复制速度 | 实测见 `2026-12-16-q9-weka-s3-copy-speed.md`：约 9.78 GiB / 12253 个对象，大对象服务端复制约 4.3 GiB/s，小对象每个约 26 ms，16 线程约 530 个/秒，耗时主要看对象个数。**结论：分区命令的复制必须并行**（按官方 BACKUP 的线程池做法），10 GiB/1 万个小对象并行约 20 秒、串行推算约 290 秒 | 还没测：服务网卡字节、删源后另一台重读校验（第二批验收时补） |
| Q10 | MOVE 期间来源表任何分区有写入都会让 MOVE 冲突 | 第一版保留全表 `/block_number` CAS（正确性基线）；冲突后 S 没变就复用复制结果、用新的 V、v 快速重提，总时限 60 秒（两家同意保留 CAS；openai 要求快速重试） | 改用来源分区节点的 `czxid + pzxid` 检查加每个条目版本：冲突面小，但要重新设计标记边界；热表在线 MOVE 有需求时再做 |
| Q11 | REPLACE 的协议升级 | 硬门槛（3.6.4）：替换信息放单独节点；`/replicas/<r>/protocol` 能力记录；第一次 REPLACE 时原子核对全部登记服务后抬 `/protocol_version`；之后禁止旧版本上线（两家同意必须硬门槛） | 只在条目里写新字段：旧版本解析直接抛错，同步卡住 |
| Q12（已定：用户 2026-12-16 同意推荐） | ATTACH FROM / REPLACE / MOVE TO TABLE 的来源表能不能是普通 MergeTree | **推荐：来源表和目标表都必须是 Shared 引擎**。官方 SMT 也拒绝从普通 MergeTree REPLACE（官方测试 `02731_replace_partition_from_temporary_table`、`04338_replace_partition_no_resurrect_after_restart` 的排除理由：“SharedMergeTree doesn't support replace partition from MergeTree engine”，`local/tests.md:1629、1948`） | 允许普通 MergeTree 来源：普通表的块没有清单，不受占用和回收管理，复制要另写一条路径（按本地文件复制、自己保证复制期间来源不被删） |

| Q13（已定：用户 2026-12-16 同意推荐） | 变体注册怎么做 | 第 0 步已按推荐把引擎注册补回官方云块，乙线在同一云块加 6 个名字（**用户 2026-12-16 已确认**；两家外审都同意） | 静态自注册：复制约 900 行解析代码，以后合官方版本容易漂移 |
| Q14（已定：用户 2026-12-16） | 备份怎么协调 | 照官方 RMT：`BackupCoordinationReplicatedTables` 协调，不另设采集者；两个已知限制和 RMT 相同（5.1） | — |

---

## 10. 依据

- 我们的代码：`ClickHouse-v1/src/Storages/StorageSharedMergeTree.{h,cpp}`、`SharedMergeTree/SharedMergeTreePartitions.cpp`、`SharedMergeTreeSink.cpp`、`SharedMergeTreeCommit.cpp`、`SharedMergeTreeSync.cpp`、`SharedMergeTreeCleanup.cpp`、`SharedPartManifest.h`。
- 我们的方案：`2026-12-16-smt-v1-design-r3.md`、`r4-delta.md`、`smt-v1-summary.md`、`notes-srmt-protocol.md`、`2026-12-15-smt-official-parity.md`（M17）。
- SRMT `c88c9d9`：`StorageSimpleReplicatedMergeTree.cpp`（备份 1121-1175，恢复 1232-1263），`SimpleReplicatedMergeTreePartitions.cpp`（`reset_level` 204-209，`attachRestoredParts` 973-984，`attachPartition` 986-1088，REPLACE/MOVE 不支持 1090-1098，删分区和 DETACH 1196-1318，处理标记 1440-1528）。
- 官方：`official-sources/web/04、08、19、30、31、61`，`local/tests.md`、`local/00-index.md`。
- 官方 26.8：`MT`（`movePartitionToTable` 8656-8675，`backupParts` 8864-8986，`dropAllData` 4926-4946，`dropDetached` 9957-9989，`tryLoadPartsToAttach` 10124-10250，`cloneAndLoadDataPart` 11400-11533），`Core/Settings.cpp:4717、8550`，`StorageMergeTree.cpp:3151-3165`，RMT `StorageReplicatedMergeTree.cpp:9217-9450、9575`，`InterpreterCreateQuery.cpp:3303-3317`，`ReplicatedMergeTreeTableMetadata.cpp:62-74`，`Backups/DDLAdjustingForBackupVisitor.cpp`，`RestorerFromBackup.cpp:881-893`。
- 测试计数：本机跑 `select_tests.py --src ClickHouse-v1`，结果在临时目录，没有保存到仓库。

---

## 11. 第 1 轮审查处理

核对方法：逐条读审查引用的代码行。下表“已改”的都核实过；“不改”写理由。

### agy（`review-agy-line-b-1.md`）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| A-M1 | MOVE 缺来源同步、来源 `/block_number` CAS、同 Keeper 校验；空 S 没定义；超限检查 | 已改。核实：落后服务的快照会漏掉编号 > maxS 的已提交块。改成屏障 + 快照时的 V、v + `set block_number` CAS + 标记 `[0, V+1]`；空 S 直接返回；预检大小。`assertCanWrite` 改由两表检查做 | 2.4、2.5、3.5 |
| A-M2 | 对账和 DETACH/ATTACH/DROP DETACHED 并发；前缀改名；`_tryN` | 已改。核实 `MT:10124-10250` 的 `attaching_`/`ignored_`/`inactive_` 和跳过 `_tryN`。加 `detached_mutex`（对账用 `try_lock`）、按 `part_id` 的分离登记、先登记后建目录、临时目录 + `temporary_parts`、按前缀的对账表 | 3、3.1、3.7 |
| A-M3 | 旧表没有 `/detached` 父节点 | 已改。核实建表多操作（`StorageSharedMergeTree.cpp:416-428`）没有它 | 2.1 |
| A-M4 | ATTACH 去重后误退役、批内同校验和 `LOGICAL_ERROR`、单事务无上限 | 已改。核实 `SharedMergeTreeSink.cpp:530-538`。逐块附加请求只给参加提交的块；剩 0 块不发；分批；结果未知时目录归位交对账 | 2.2、3.3 |
| A-M5 | ATTACH FROM 漏 `PARTITION ALL`（`CLONE AS`）；REPLACE 漏空来源保护和来源同步 | 已改。核实 `InterpreterCreateQuery.cpp:3303-3317` 生成 `replace=false, all=true`；`Settings.cpp:4717` 默认 false | 2.4、3.4 |
| A-M6 | RESTORE 判空缺 `sync`；对象泄漏；`restore_broken_parts_as_detached`；非原子库备份失去占用 | 前三点已改（核实 `syncWithKeeper` 本身不做 `sync`，`waitForSync` 才做，`SharedMergeTreeSync.cpp:1654`）。第四点不改：我们的表要求库有 UUID（`StorageSharedMergeTree.cpp:244`），不会走硬链接分支；入口仍加 `assertCanRead` | 5.1、5.2 |
| A-M7 | 复制中途失败泄漏对象；临时目录名撞车；投影 | 已改。核实 `MT:11408-11410` 临时名 = 前缀 + 块名、`MT:11521-11523` 内部已提交。对象守卫、带操作编号的前缀、复制前查投影 | 2.3 |
| A-S1 | 写明持 `commit_mutex` 时读 Keeper 的取舍；区分两种附加请求 | 已采纳 | 2.2 |
| A-S2 | MOVE 重试复用复制结果 | 已采纳（加“确定没提交”前提，O-7） | 2.3、3.5 |
| A-S3 | REPLACE 也用 `must_on_same_disk = false` | 不采纳：Q7 第一版要求同一存储身份，两表本来就在同一盘 | 9（Q7） |
| A-S4 | `DETACH PARTITION ALL`；删编号前被杀由清理兜底 | 已采纳 | 3.1 |
| A-S5 | 变体元数据比对、Graphite 省略路径写法、Coalescing 测试 | 已采纳 | 4 |
| A-S6 | BACKUP ON CLUSTER 并发写入测试 | 已采纳；并按 O-9 改成单采集者 | 5.1、6 |

### openai（`review-openai-line-b-1.md`）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| O-1 | 空来源 REPLACE 默认应拒绝；落后来源会丢数据 | 已改。核实 26.8 默认拒绝（`StorageMergeTree.cpp:3151-3165`），测试 `04238` 也是默认报错。加完整来源快照；空来源默认 `BAD_ARGUMENTS`，只有 `allow_replace_partition_from_empty_source` 才清空 | 2.4、3.4 |
| O-2 | MOVE 要双向核对来源快照；缺来源编号屏障；结果未知不得重做 | 已改。用来源 `/block_number` 版本 CAS + 快照条目按版本退役，论证写在 3.5；结果未知不重取快照 | 3.5、2.6 |
| O-3 | 同一 Keeper 表挂两个本地名；两表检查不全；失败归属 | 已改。按表身份比较；结构、粒度、`table_readonly`、限流；锁顺序；核实附加请求的失败下标不会被当成本服务被摘 | 2.2、2.5 |
| O-4 | REPLACE 在 Keeper 原子但查询可见不原子 | 已改。核实同步先删后加载（`SharedMergeTreeSync.cpp:234-246`）。标记带替换范围，每个服务准备齐后一个临界区切换；发起的服务同一函数；加载失败保留旧版。MOVE 只承诺 Keeper 原子，写明 | 3.6、3.5 |
| O-5 | 分离目录、对照文件、Keeper 没有崩溃恢复闭环 | 已改。Keeper 唯一事实；按 `part_id` 的登记带两个代和状态；先登记、临时目录建好再改名；对账覆盖各前缀和半成品；启动先对账；整条命令持锁；按分区 DROP DETACHED 允许部分完成 | 3.1、3.2、3.7 |
| O-6 | 转过期要核对完整身份；复制分离数据要占用；`dropAllData` 路径 | 身份核对、去重后重建附加请求、孤儿只按明确情况处理、`dropAllData` 只做本地清理：已改。复制时加占用：不改，理由写在 3.3（对象由 `/detached` 记录保护；被删只会让复制报错，不会复制错数据；我们不加占用，也就不会误删共用占用） | 3.2、3.3、3.7 |
| O-7 | 复制失败和批量恢复的对象没有责任人；反方向硬链接；外部目录 | 已改。对象守卫贯穿重试；RESTORE 全部未提交块都删；官方 `cloneAndLoadDataPart` 对共享来源强制复制；外部目录 ATTACH 第一版拒绝 | 2.3、3.3、5.2 |
| O-8 | ATTACH FROM 去重不等于按校验和消灭相同块 | 已改。去重编号改用来源表代 + 来源 `part_id`；RESTORE、MOVE、REPLACE 不去重 | 3.4 |
| O-9 | BACKUP 各服务各取集合不是一份快照 | 已改。单采集者、屏障后一次固定集合、会话变了失败、只保证单表 | 5.1 |
| O-10 | RESTORE 判空无提交保护；多批重复；新表沿用旧路径 | 已改。首批带判空时的编号版本；不自动续传；拒绝未支持路径；核实 `DDLAdjustingForBackupVisitor.cpp` 只处理 Replicated，改官方文件让 Shared 一样处理 | 5.2 |
| O-建议 1 | `sync_parts_on_partition_operations` 0/1 行为；不推广到 DROP/DETACH | 已采纳 | 2.7 |
| O-建议 2 | `ATTACH PART … FROM`、各种 ALL、`allow_drop_detached`、`ON CLUSTER` 路由 | 已采纳；`MOVE PART TO TABLE` 本来就没有语法 | 3、3.3 |
| O-建议 3 | 分清官方支持和自定范围；轻量快照明确拒绝；`SYSTEM UNFREEZE`；官方文件改动 | 已采纳。D3、FREEZE 的依据改为“我们自定”；`SYSTEM UNFREEZE` 不另拦，理由写在 3.8 | 3.1、3.8、5.1、8 |
| O-建议 4 | 复制参数、层级规则、顺序测试 | 已采纳；更正“层级清零” | 2.3、3.3、4 |
| O-建议 5 | 旧表补 `/detached`；按完整字节预检；不持提交锁复制 | 已采纳 | 2.1、2.2、2.5 |
| O-建议 6 | Graphite 不应“谁合并谁说了算” | 已采纳。核实元数据已比对 Graphite 配置哈希 | 4（V5） |

---

## 12. 第 2 轮审查处理

核对方法同第 1 轮。下面每条都读过审查引用的代码：`SharedPartEntry.cpp:104、148`（版本检查和 `assertEOF`）、`SharedMergeTreeSync.cpp:234-247`（先处理标记再加载）、`MT:9069-9084`（`attachRestoredParts` 只收块和重试参数，零块不调用）、`Backups/DDLAdjustingForBackupVisitor.cpp:55-71`（只把 UUID 换成 `{uuid}`）、`Backups/BackupEntriesCollector.cpp:169-195`（采集后才有全主机屏障）。全部成立。

### agy（`review-agy-line-b-2.md`）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| A2-M1 第 1 点 | 准备失败时 `loadMissingParts` 抢先加载新块 | 已改：待切换分区里块编号 ≤ H 的块，普通加载、`addPartToWorkingSet`、合并都不碰 | 3.6.3 |
| A2-M1 第 2 点 | 落后服务连续两次 REPLACE 时切成空分区 | 已改：按分区算切换计划，把 `[0, H]` 一次对齐到公共集合；只有确实全被删才切成空 | 3.6.2 |
| A2-M1 第 3 点 | 旧版本遇新字段直接抛错；只在 > 0 时写字段；Q11 硬门槛 | 已改，做法比建议更进一步：替换信息不写进条目，放单独节点 `/replacements/…`，旧版本完全不读，不会卡同步；Q11 做成硬门槛 | 3.6.1、3.6.4 |
| A2-M2 | 采集者节点要保持到 post 阶段；会话检查要包进备份项 | 已改 | 5.1（B2、B5、B6） |
| A2-M3 | RESTORE 的约束传不进 `attachRestoredParts`；零块、失败会残留 | 已改：采用方案 A 的思路，但不复制基类代码，改为给基类加“恢复上下文”参数和丢弃钩子（官方约 25 行），上下文随 holder 销毁 | 5.2（T1、T2） |
| A2-M4 | visitor 只处理默认路径或含 `{uuid}` 的路径 | 已改：写明限制；另外按 O2-2 在建表时拒绝挂到已有表的固定路径 | 5.2 |
| A2-S1 | 快照重试加退避 | 已采纳 | 2.4 |
| A2-S2 | DROP DETACHED 先删目录、最后删登记 | 已采纳 | 3.2 |
| A2-S3 | 切换临界区只改内存；处理跨 N+k 的覆盖块；发起服务复用占用 | 已采纳 | 3.6.2 |
| A2-S4 | `/backups` 父节点 | 已采纳 | 2.1 |

### openai（`review-openai-line-b-2.md`）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| O2-1 | RESTORE 判空顺序反了；只传版本不够；恢复期间别的写入 | 已改：屏障 → 读值和版本 → 判空 → 首批用这对值 CAS，冲突就重新判空；加临时节点 `/restore_lock`，所有经 `commitTransaction` 的写入在锁存在时失败 | 2.1、2.2、5.2 |
| O2-2 | 回调拿不到恢复编号；固定路径串表 | 已改：恢复上下文显式传给回调；RESTORE 建的新表路径上已有表就拒绝（含 `structure_only`、换引擎） | 5.2 |
| O2-3 | 连续 REPLACE；拦住所有本地发布入口；失败回滚；PULL 路径 | 已改：切换计划、入口拦截表、`MergeTreeData::Transaction` 一次提交（失败回滚）、`load_parts = false` 不处理替换标记 | 3.6.2、3.6.3 |
| O2-4 | 采集者不能采完就释放；会话检查点不在 `backupData` 里；空表也要登记；取集合前确认没有待切换 | 已改 | 5.1 |
| O2-5 | 对账不能凭同名目录证明归属；前台也要遵守未决 id；`attaching_` 回滚到登记名；启动对账失败不开放命令 | 已改：DETACH 第 0 步预检归属、冲突时用 `shared_<part_id>` 名；ATTACH 调基类前预检；未决 id 前后台都不碰；对账表更新 | 2.6、3.1、3.3、3.7 |
| O2-6 | 复制守卫建得太晚；RESTORE 回调前的普通异常 | 已改：不再用 `cloneAndLoadDataPart` 复制，改成按清单复制、先记新键后复制；RESTORE 用丢弃钩子收拾没进回调的块；反方向用生效参数副本、普通表建表拒绝该盘 | 2.3、5.2 |
| O2-7 | ATTACH FROM 分批重跑仍会重复；MOVE 换服务重发不是同一命令 | 已改：收窄承诺（只保证单次事务和窗口内同一来源块去重，不承诺命令级幂等），补测试 | 2.6、3.4、6 |
| O2 复核 A-S3 | “同存储身份必同盘”理由不成立 | 接受更正：两个盘名可以指向同一后端。两表检查加“同一盘名” | 2.5（T2）、9（Q7） |
| O2 复核 O-3 | MOVE 来源也要 `assertCanWrite` | 已改 | 2.4、2.5 |
| O2 对 Q10 | 保留全表 CAS，但不要只提示 STOP MERGES，要复用复制结果快速重提 | 已改 | 3.5、9 |
| O2 对 Q11 | 持久、不可降级的门槛，原子核对登记 | 已改 | 3.6.4、9 |
| O2-建议：快照列表与 V 的一致性 | 列出编号大于 V 的条目就重取 | 已采纳 | 2.4 |
| O2-建议：精确预检做不到 | 改成复制前保守上界、发送前精确检查；有 `tx_requests` 时不短路 | 已采纳 | 2.2 |
| O2-建议：`SYSTEM UNFREEZE` 措辞 | 改成“不产生可冻结数据” | 已采纳 | 3.8 |
| O2-建议：MOVE 论证里“另一个 MOVE、REPLACE 不分配编号”说错 | 已更正：它们改来源编号，CAS 失败；结论不变 | 3.5 |

### 协调人

| 要点 | 结论 | 改在 |
|---|---|---|
| 新增 Q12：来源能不能是普通 MergeTree | 写成未决问题，给推荐（两边都必须是 Shared）和备选；正文按推荐写并标明未定 | 0、2.5（T1）、9 |

> 第四稿起：A2-M3、O2-6 两行里“给基类加恢复上下文参数和丢弃钩子（官方约 25 行）”的做法已撤回，改为自己的恢复任务、不改官方（第 14 节、5.2）。（A3-S1）

### 不改的

本轮两份报告的必须改全部成立，没有不改的。只有一处做法和建议不同：A2-M1 第 3 点建议“只在 > 0 时写新字段”，我们改成不碰条目格式、放单独节点，理由见 3.6.1。

---

## 13. 需要补回的官方私有内容（找不到挂接点的，作为未决问题）

| # | 缺什么 | 现状 | 推荐 |
|---|---|---|---|
| P1 | 引擎注册：`Shared*MergeTree` 的名字、`Shared` 前缀解析、构造分派 | 第 0 步已补回（云树 `registerStorageMergeTree.cpp` 云块，计划第二节第 14 条）。乙线在同一云块加 6 个名字、构造时多传 1 个参数（8.1） | Q13：用户待最终确认 |
| P2 | `extractZooKeeperPathFromReplicatedTableDef` 认 `Shared` | 第 0 步补回的 `isReplicated()` 云块已覆盖（`:226-233`），不再缺 | 已解决 |
| P3 | 备份协调核对“每张复制表至少一个采集者” | 不再需要：照官方 RMT，限制写进文档（5.1） | Q14 已定 |

---

## 14. 第 3 稿：按官方结构对齐

这一节记第四稿相对第三稿的改动（按用户批准的路线一）。第 11、12 节的审查处理不变。

| 改动 | 第三稿 | 第四稿 | 改在 |
|---|---|---|---|
| 方向 | 官方文件按需小改 | 打开 `CLICKHOUSE_CLOUD`，用官方挂接点；官方文件只补回私有内容 | 开头 |
| 盘的判断 | `keep_objects_on_remove`、`keepsObjectsOnRemove()` | 盘的元数据类型 `keeper`：`getDataSourceDescription().metadata_type == MetadataStorageType::Keeper`，盘类型 `s3_with_keeper`；删元数据不删对象由 `MetadataStorageFromKeeper::getBlobsToRemove` 恒为空保证 | 2.3、3.2、8 |
| 反方向硬链接、普通表放上共享盘 | 改官方 `cloneAndLoadDataPart` 和普通表建表检查 | 放进 `MetadataStorageFromKeeper`：只许登记过的共享表目录写，硬链接只许在同一张表内 | 2.3、8.1 |
| 备份时换回 `{uuid}` | 改官方 `DDLAdjustingForBackupVisitor` | 覆盖 `applyMetadataChangesToCreateQueryForBackup`；Replicated 库靠建表检查兜底 | 5.2、8.1 |
| 识别 RESTORE 建表 | “实现时核实” | 用开源已有的 `Context::isUnderRestore()` | 5.2 |
| RESTORE 恢复上下文 | 改官方 `restorePartsFromBackup`、加丢弃钩子 | 覆盖 `restoreDataFromBackup`，自己的恢复任务用 protected 的 `loadPartRestoredFromBackup` | 5.2（T1、T2）、8.1 |
| 备份协调 | 照 SRMT | 照 SRMT；补上依据：官方云块里 `BackupCoordinationReplicatedTables` include SMT 变更条目（推断官方 SMT 也走这套） | 5.1（B0） |
| 文件位置 | `SharedMergeTreeAttach.cpp` 等，未对照官方树 | 按官方树：`StorageSharedMergeTree.{h,cpp}`、`SharedMergeTree/`、`MetadataStorages/Keeper/MetadataStorageFromKeeper`；乙线不用 `MergeMutateIntention.h`、`SharedMergeTreeMutationEntry.h`；`.cpp` 位置跟随引擎整体 | 8 |
| 官方文件改动 | 约 45 行（4 处）+ 注册 | 乙线 0；注册跟随整体决定 | 8.1、13 |
| 新增未决问题 | — | Q13 变体注册、Q14 Replicated 库里的备份数据路径 | 9、13 |
| 行数 | 约 3,000 | 约 3,300（恢复任务自己写 +200，盘层拦截 +120，官方改动 −45） | 0、8 |

---

## 15. 第 3 轮审查处理

核对方法同前两轮。逐条读了引用的代码：`StorageFactory.cpp:241-256` 和云树 `registerStorageMergeTree.cpp:1204-1216`（引擎拿到全局 `Context`）、`StorageFactory.h:65`（`is_restore_from_backup`）、`RestorerFromBackup.cpp:875`（多服务恢复同一个新 UUID）、`StorageSharedMergeTree.cpp:174-177` → `MT:521-555`（构造时建目录）、云树 `MetadataStorageFromKeeper.cpp:47`（事务没有代理）、`SharedMergeTreePartitions.cpp:366、459`（删除直接调 `commitTransaction`）、`KeeperStorage.cpp:151-162`（`set` 不改父 `cversion`）、`BackupEntryWrappedWith.h:29、36-37`（转发盘和不可变标志）、云树 `registerStorageMergeTree.cpp:226-233`（`isReplicated` 认 `Shared`）。

### agy（`review-agy-line-b-3.md`）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| A3-M1 | `isUnderRestore()` 在构造函数里恒为假；“`/metadata` 存在就拒绝”会挡住多服务 `RESTORE ON CLUSTER` | 成立，已改：用官方现成的 `args.is_restore_from_backup` 作构造参数（在第 0 步补回的云块里多传 1 个参数）；建表多操作加 `/table_uuid`，相等放行、不等或没有就拒绝 | 2.1、5.2、8.1 |
| A3-M2 | 盘层登记要在构造函数建目录之前；撤销在删完本地元数据之后；放行祖先目录 | 成立，已改；硬链接按建议一律拒绝 | 2.3.1（K2、K3、K5） |
| A3-M3 | 恢复锁要下沉到 `commitTransaction`；析构要清全部临时目录且在本地元数据删除前读对象；首批断线后取回锁 | 成立，已改；只有一批时不建锁也采纳 | 2.2、5.2 |
| A3-M4 | 切换复核用整分区 `cversion` 会在持续写入下活锁 | 成立，已改：只比 `[0, H]` 这一段 | 3.6.2 第 4 步 |
| A3-S1 | 第 12 节的旧说法和第四稿冲突 | 已采纳：第 12 节加注 | 12 |
| A3-S2 | 原生直拷绕过备份项检查 | 已采纳：备份项不报告盘、不许原生拷贝 | 5.1（B6） |
| A3-S3 | 覆盖备份钩子时对齐官方细节（先 clone、保留第 3 参判断） | 已采纳 | 5.2 |

### openai（`review-openai-line-b-3.md`）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| O3-1 | 同 A3-M1；还有建根竞争、Replicated 库回放、`structure_only` | 成立，已改，同 A3-M1；建根时 `ZNODEEXISTS` 也走 `/table_uuid` 检查；验收加这几种 | 5.2、6 |
| O3-2 | 锁按事务种类生成、豁免合并；锁冲突别落进“副本被摘”；首批未知时待定记录带释放锁的责任；按 czxid 删锁 | 成立，已改 | 2.2、5.2 第 6–9 步 |
| O3-3 | 跨 H 合并、组内后续普通标记、PULL；只比父 `cversion` 不够；基类事务不撤销手工移除；快速计数绕过锁 | 成立，已改：H 闭包扩张、切换组、对 Keeper 重读条目版本、先预提交新块再移旧块、快速计数取 `switch_mutex`、待切换计入完成判断 | 3.6.2、3.6.3 |
| O3-4 | 采集者掉线后会被重新选；原生直拷、增量不读、按长度复制不触发 EOF | 成立，已改：持久采集者节点不再改选；post 任务核对；自己的备份项、按字节数核对；承诺收窄为“读时会话变了或读失败就失败” | 2.1、5.1（B2、B5–B7） |
| O3-5 | 事务没有代理；登记时机；同表两个 `part_id` 也不能共享对象；包装层；move/replace；生成键前拒绝；`createDirectories` 只能承诺拦写；“禁止共享对象”和“拒绝 SQL”分开 | 成立，已改 | 2.3.1（K1–K8） |
| O3-6 | 被覆写文件的旧键漏删；恢复的守卫依赖永不调用的回调；成功批先从清理集合剔除 | 成立，已改：跳过要重写的文件、按最终清单分所有权；恢复任务自己持有守卫，不经过 `attachRestoredParts` | 2.3、5.2（T1–T4） |
| O3 对 Q13 | 复用已补回的云注册分支，不复制 900 行 | 已采纳 | 4（V1）、8.1、9 |
| O3 对 Q14 | 不接受“少登记一次”；云树提取函数已认 `Shared`；全部服务缺表时会静默空表 | 成立，已改：更正第四稿的说法；Q14 改为“全部服务缺表”这一种，没有挂接点，第一版靠操作要求和验收 | 5.1（B10）、9、13 |
| O3 建议：对账边界 | `shared_`、`tmp-materialize_` 名字要核对归属；`dir_name` 被外来目录占用；不可读待定记录；只按名操作 | 已采纳 | 3.7 |
| O3 建议：门槛细节 | `/protocol_version` 首次要 create；能力记录绑副本代、核对子节点版本；`/replacements` 父节点 | 已采纳 | 2.1、3.6.4 |
| O3 建议：快照不必等未发布合并 | 来源和备份可直接用未发布合并的来源 | 已采纳（2.4 第 3 步、3.6.2 第 1 步本来就展开来源；备份 B4 等的是“缺块”，不等合并结果） | 2.4、5.1 |

### 对照第 0 步实际代码更新的地方

| 地方 | 第四稿写法 | 第五稿（按云树） |
|---|---|---|
| 变体注册 | 跟随整体决定（待定） | 加进第 0 步已补回的云块，`:4728-4740` |
| 引擎查盘 | 要改成 `metadata_type == Keeper` | 第 0 步已改（`StorageSharedMergeTree.cpp:261`） |
| `MetadataStorageFromKeeper` | 新类约 600-900 行 | 第 0 步已有（元数据放本地、删文件不删对象）；乙线只加 2.3.1 的拦截，约 300 行 |
| Q14 的前提 | 提取函数不认 `Shared` | 云块里的 `isReplicated()` 已认 |
| 测试配置 | — | 对照组的普通 MergeTree 要换到普通 `s3` 盘（K8） |

### 不改的

两份报告的必须改全部成立，没有不改的。

---

## 16. 第 4 轮审查处理

核对了引用的代码：云树 `ZooKeeper.cpp:2216-2225`（`addCheckNotExistsRequest` 可能展开）、云树 `MetadataStorageFromKeeper.cpp:155`（硬链接直接转发）、`MT:7055-7079`（移除旧块经过事务版本元数据，可能抛错）。

### agy（`review-agy-line-b-4.md`，无必须改）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| A4-S1 | move/replace 源和目标要在同一张登记表内；登记用句柄，旧实例不撤新实例 | 已采纳 | 2.3.1（K2、K3） |
| A4-S2 | 恢复锁检查的失败下标按区间判定，不写死 +1 | 已采纳 | 2.2 |
| A4-S3 | 切换的内存复核和切换在同一次持锁里连续做完 | 已采纳 | 3.6.2 第 5 步 |

### openai（`review-openai-line-b-4.md`）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| O4-1 | 解锁“先读后删”有竞争；首批成功后释放责任有空档 | 成立，已改：正常结束把解锁并进最后一批；其它情况 `CHECK_STAT czxid + remove` 一个多操作；首批前写本地恢复记录，ZOK 和断线确认都核对锁身份，后台按记录释放；单批不找锁 | 2.1、5.2 第 4、6、8 步 |
| O4-2 | 移除旧块后仍可能抛错，预提交和关内存异常不够 | 成立，已改：先提交新块再移旧块；读者和快速计数在 `switch_mutex` 下取快照；改可见状态后任何出错就在放锁前封读，按 Keeper 重建工作集后再开放 | 3.6.2 第 5 步 |
| O4-3 | 删除范围不能扩到 H；确认失败要能幂等重入；准备失败只清独占的东西 | 成立，已改：每条真实标记各自登记范围；“本地已切换”和“Keeper 已确认”分开记；只清本计划独占的目录和新建的占用 | 3.6.2 第 5–7 步 |
| O4-4 | 采集者节点创建回复丢失会无人采集；旧运行残留；按年龄删活节点 | 成立，已改：采集令牌、读回确认、判不出就失败；`collected` 状态由每个参与者在 post 核对；本次运行身份区分旧残留；清理只删已完成或采集者已死的节点 | 2.1、5.1（B2、B5） |
| O4 对 Q14 | 用受控备份脚本逐个检查主机和表，缺采集者就拒绝；三项验收 | 已采纳 | 5.1.1、6（22–24）、9、13 |
| O4 建议：UUID 协调有条件 | 协调以 CREATE 文本为键，参数不同就拿不到同一 UUID；建根与已有根的区分 | 已采纳 | 5.2 |
| O4 建议：增量读从中间 seek；会话要有效 | 已采纳 | 5.1（B7） |
| O4 建议：盘层同表约束、句柄、`createMetadataFile`、路径包装不能解包；第 0 步骨架未验收 | 已采纳 | 2.3.1 |
| O4 建议：恢复用官方分轮机制、析构不等自己、交出所有权无异常、小文件不预生成键 | 已采纳 | 2.3、5.2（T2–T4） |
| O4 建议：非空表恢复、零块、PULL 的定义 | 已采纳：第一版只恢复到空表；零块不判非空；PULL 只保证计划已拉到 | 5.2（T7a）、3.6.3 |

### 用户决定

| 问题 | 决定 | 改在 |
|---|---|---|
| Q12 | 2026-12-16 已定：ATTACH FROM、REPLACE、MOVE 的两边都必须是 Shared 引擎 | 0、2.5、9 |
| Q13 | 2026-12-16 已定：变体注册补回官方 `registerStorageMergeTree.cpp` 云块 | 4、8.1、9、13 |

### 不改的

第 4 轮的必须改全部成立，没有不改的。

---

## 17. 第 5 轮审查处理

按“首版求简、能拒绝就拒绝”收口。核对了：`MT:13097-13125`（查询在 `getStorageSnapshot` 取快照）、`BackupsWorker.cpp:1269-1278`（单机备份用本地协调，没有集群根）、`KeeperStorageImpl.cpp:626`（删非空节点报 `ZNOTEMPTY`）、`SharedMergeTreeSync.cpp:234-246、602-626、666-688`（完整同步只补缺块）。

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| A5-M1 | `collected` 后 `alive` 没删，清理和替换会 `ZNOTEMPTY` | 成立，已改：写 `collected` 的同一多操作删 `alive`；失败也删；清理只删没有子节点的节点。替换旧节点的做法整个取消（见 O5-3） | 2.1、5.1（B5） |
| A5-S1 | 共享锁要加在 `getStorageSnapshot` 和各快速路径、`getCheckTaskList` | 已采纳 | 3.6.2 第 5 步、快速计数 |
| A5-S2 | 恢复记录没有 czxid 时，后台先按身份读锁再删 | 已采纳 | 5.2 第 8 步⑤ |
| O5-1 | 缺 czxid 时后台怎么接管；首批未决时不能因没看到锁就删记录 | 成立，已改：记录带 op_id、副本代、会话号，持久化后才发；后台五种情况逐条处理；交接在撤待定记录之前 | 5.2 第 4、6、8 步 |
| O5-2 | 普通完整同步证明不了损坏工作集已恢复 | 成立，按首版求简改：出错后封表（拒绝读写、合并、分区命令），不做进程内重建，要求 `DETACH/ATTACH TABLE` 或重启；快照入口改在 `getStorageSnapshot` | 3.6.2 第 5 步 |
| O5-3 | 旧 `collected` 不能当本次完成凭证；单机没有集群根；`alive` 没人删 | 成立，按首版求简改：禁止复用 `backup_uuid`（节点已在且运行身份不同就失败，不替换）；单机备份直接采集不建节点；集群运行身份证明不了就拒绝；post 前先 `sync` 表的 Keeper | 2.1、5.1（B2、B5） |
| O5 建议：Q14 | 预期表清单来自独立目录；暂停范围含 DETACH/ATTACH、EXCHANGE；异步备份等真正结束；“能实际采集且身份匹配” | 已采纳：清单取 Replicated 库在 Keeper 里的元数据 | 5.1.1 |
| O5 建议：测试 | 恢复锁交接看真实结果；REPLACE 封表不算旧版成功；测试 26 逐场景写预期 | 已采纳 | 6（21、25、26） |

### 不改的

两家的必须改都成立，没有不改的。

---

## 18. 第 6 轮审查处理

agy 无必须改、无新建议。openai 两处身份判断和三条建议：

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| O6-1 | 缺 czxid 时只凭 `restore_uuid` 和会话号可能认错新锁（UUID 可指定、会话是共用的） | 成立，已改：锁值改为 `{restore_uuid, 首批 op_id}`，第 6 步和后台⑤都核对这两个值、表代、原 owner；`NotCommittedOrCollected` 或本地证明不了结果时，原请求不可能迟到后仍按原令牌探查锁 | 2.1、5.2 第 4、6、8 步、6（21） |
| O6-2 | 旧协调根和旧 `collected` 同时残留时，路径和 czxid 证明不了是本次运行 | 成立，已改：集群备份只接受受控入口新生成的 UUID 和运行令牌，发起前核对旧根和表凭证都不存在；引擎只认带本次运行令牌的 BACKUP，裸 SQL 拒绝 | 2.1、5.1（B2、B5）、5.1.1、6（26） |
| O6 建议：Q14 | 先冻结 DDL 再读 Keeper 预期表清单；核对库身份、元数据进度、过滤条件 | 已采纳 | 5.1.1 |
| O6 建议：损坏和只读分开 | 重连清 `is_readonly` 不能顺带解除损坏 | 已采纳 | 3.6.2 第 5 步、6（25） |
| O6 建议：凭证清理边界 | 记“首次发现 `alive` 消失”的时间；删 `alive` 结果未知要重试；`sync` 和核对同一会话 | 已采纳 | 2.1、5.1（B5） |

### 不改的

没有。

### 第 7 轮补充（openai）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| O7（openai 第 7 轮） | 引擎只看设置里有运行令牌，证明不了请求来自受控入口 | 成立，已改：入口先在 Keeper `/clickhouse/smt_backup_runs/<backup_uuid>` 登记 UUID 和令牌（入口建、入口删、7 天过期清理），引擎只接受登记过且 `active` 的 UUID + 令牌；权限层只给入口账号备份权限，写进部署说明 | 5.1（B2） |

---

## 19. 第九稿：备份改照官方 RMT 逻辑

用户 2026-12-16 定（Q14）：BACKUP 照官方 ReplicatedMergeTree 的逻辑做。

| 项 | 第八稿 | 第九稿 |
|---|---|---|
| 协调 | 单一采集者：`/backups/<backup_uuid>` 持久节点、`collecting/collected`、`alive` 子节点、采集令牌 | **删**。用官方 `BackupCoordinationReplicatedTables`：各服务报块列表、按块名合并、去掉被覆盖的块、每块指定一个服务读 |
| 受控入口 | 受控备份脚本（5.1.1）、Keeper 登记 `/clickhouse/smt_backup_runs/<backup_uuid>`、运行令牌、权限限制 | **删** |
| 读时会话核对 | 自己的 `IBackupEntry`：不转发盘、不许原生直拷、按位置核对会话 | **删**（只为“单一快照”承诺服务）。会话丢失后对象被删，读会报错、备份失败，不会读到错数据（5.1 B4） |
| 采集前等齐 | Keeper 屏障 + 等缺块 + 等待切换完成 | **删**（RMT 不做）；改为建议备份前 `SYSTEM SYNC DATABASE REPLICA`、`SYSTEM SYNC REPLICA` |
| 已知限制 | 用脚本拦“全部参与者缺表” | 写明两个和 RMT 相同的限制：全部参与者都没建出表时备成空表；落后服务可能带回已删分区的数据（5.1） |
| 对象回收 | — | 写清楚：每块由协调指定的服务读，读的是它自己持有指针、自己占用的块；落后服务也占用着自己的活跃块（5.1 B3） |
| 保留 | — | 轻量快照报错（B1）；RESTORE 的建表防挂错原表（`/table_uuid`、`is_restore_from_backup`）、判空顺序、恢复锁和恢复记录、自己的恢复任务和清理（5.2），这些和 RMT 逻辑不冲突 |
| Keeper 节点 | `/backups`、`/backups/<uuid>`、`/clickhouse/smt_backup_runs/<uuid>` | 全部删掉（2.1） |
| 测试 | 12、13、20、22–24、26 围绕单一采集者和脚本 | 改成照 RMT 的验收和已知限制复现；22–24 删除（第 6 节） |
| 行数 | 约 3,900 C++ + 约 150 脚本 | 约 3,600 C++，无脚本 |

第 15–18 节里关于单一采集者、受控脚本、运行令牌的审查处理记录保留作历史，以本节为准。

新问题（待核实）：
- 官方协调要求同名块各服务校验和相同。共享存储上同名块一定是同一个块（B2），但如果某服务本地元数据是旧的坏缓存，会让整个备份报错而不是跳过；实现时核对本地加载的校验和来自清单。
- RESTORE 恢复锁只防恢复期间别的写入；备份里带回的“已删分区数据”（限制 2）恢复后就是正常数据，这和 RMT 相同，不另处理。

---

## 20. 第九稿审查处理（第 19 节复审）

两家都同意照官方 RMT 协调、不恢复单一采集者。核对了：云树 `StorageSharedMergeTree.cpp:1036-1050`（`shutdown` 主动解除全部占用）、RMT `StorageReplicatedMergeTree.cpp:11895-11901`（备份直接取可见块）、`SharedMergeTreeSink.cpp:769-780、803-828`（断线确认的写入只请求同步就返回）。

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| A7-M1、O9-2 | `backupData` 取可见块不经过 `getStorageSnapshot`，要单独加切换锁和损坏检查 | 成立，已改：共享锁 → 检查损坏和可读 → 一次取强引用 → 放锁 | 5.1（B0）、6（27b） |
| O9-1 | DETACH/DROP TABLE 的 `shutdown` 会解除备份还在用的占用 | 成立，已改：备份读取引用 + `wrapBackupEntriesWith` 挂生命周期对象；`shutdown` 跳过有引用的块，最后一份引用释放时再解除 | 5.1（B3）、6（27a） |
| O9-3 | 断线后才确认成功、还没加入本地的写入，备份可能静默漏掉，比 RMT 弱 | 成立，按首版求简改：记“已提交未加入”名单，`backupData` 前等它清空（最多 `receive_timeout`），等不到就报错提示 SYNC；不改写入的返回路径 | 5.1（B7）、6（27c） |
| A7-S1、O9 建议 | 限制 2 写清：多服务并发 REPLACE 新旧可能同时进备份 | 已采纳 | 5.1（B5、已知限制 2） |
| A7-S2 | 写明相对 RMT 的唯一差异：读备份中途会话断开超时会失败、不写坏数据 | 已采纳，并把关表和已提交未加入两条处理结果也列进去 | 5.1“相对官方 RMT 的差异” |
| O9 建议：同名校验和 | 协调比的是文件校验和，不比 `part_id`；不改清单；不一致整次失败 | 已采纳 | 5.1（B8）、6（27d） |
| O9 建议：测试 12、13 | 改成条件断言 | 已采纳 | 6（12、13） |

### 不改的

没有。

### 第十稿复审（定稿）

| 编号 | 要点 | 结论 | 改在 |
|---|---|---|---|
| A8-M1 | “已提交未加入”名单的移除条件缺“已被本地活跃块覆盖”，会永久残留、BACKUP 一直超时 | 成立，已改 | 5.1（B7） |
| A8 建议 | 备份引用在持 `switch_mutex` 的同一 `state_mutex` 临界区登记；析构里 `unpinParts` 加 `try/catch` | 已采纳 | 5.1（B3） |
| O10 建议 | 补测关表与备份引用登记竞争、未加入块被合并覆盖 | 已采纳 | 6（27e、27f） |

两家无必须改，本稿定稿。
