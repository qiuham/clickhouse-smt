# 第 1 步实现报告：`MetadataStorageFromKeeper` 每文件模式（2026-12-16）

分支 `smt-official`（工作树 `ClickHouse-official`），只改工作区，没有提交。依据：`2026-12-16-smt-core-official-design.md`（下称“设计稿”）第 1-4、6、8、11 节。

## 一、结论

1. 第 1 步的盘层做完了：Keeper 文件树、事务折叠、两种提交入口、`_transactions` 证明记录（含后台清理）、硬链接、引用计数、死对象队列和租约、缓存。官方盘层文件一行没改。
2. 编译通过（构建机 `/work/build-official`，`clickhouse` 二进制，2026-12-16 北京时间 18:22 编出）。
3. 自测 41 项全过（31 + 4 + 6）；官方 stateless 用 MergeTree 的 158 个用例，Keeper 盘和本地盘对照组都过 155 个，没有一个只在 Keeper 盘上失败。
4. 本分支原本缺 `StorageSharedMergeTree.h` 等 3 个头文件，`clickhouse` 编译不过。我按第 0 步计划补了最小的桩（第二节），这是第 0 步的遗留，不属于第 1 步。
5. 没测到的：“提交成功但回包丢了”这一支（构建机上没法精确制造），硬链接和删除并发、BlobKiller 部分位置失败、删到一半重启（第四节）。

## 二、改了哪些文件

新文件（都在设计稿第 2.1 节的官方目录 `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/`）：

| 文件 | 行数 | 内容 |
|---|---|---|
| `MetadataStorageFromKeeper.h` | 255 | 存储类和事务类的声明、类注释（Keeper 布局、三种结果） |
| `MetadataStorageFromKeeper.cpp` | 1030 | 读接口、缓存接口、`_transactions` 证明记录和后台清理、事务的暂存视图、拼 multi、两种提交入口 |
| `KeeperBlobManager.h/.cpp` | 78 + 268 | `_blob_manager`：`links`、`refcount` 路径，死对象队列的入队请求、租约（`getBlobsToRemove`）、收尾（`recordAsRemoved`）、队列估计 |
| `MetadataStorageFromKeeperCache.h/.cpp` | 71 + 155 | 每台服务器的内存缓存：节点、目录列表、有效期、`refresh`、序列化（元数据提示用） |

为了能编译出 `clickhouse` 加的文件（不是第 1 步内容，是第 0 步在本分支上没做完的部分）：

| 文件 | 行数 | 为什么 |
|---|---|---|
| `src/Storages/StorageSharedMergeTree.h` | 42 | 官方云块 `AsyncBlockIDsCache.cpp:162` 实例化 `AsyncBlockIDsCache<StorageSharedMergeTree>`，`StorageSystemReplicas.h:24` 把它放进 `StatusRequestsPools`。本分支没有这个头文件，编译不过。现在是桩：继承 `IStorage`，各成员抛 `NOT_IMPLEMENTED`，没有地方会构造它。第 2 步换成真引擎 |
| `src/Storages/SharedMergeTree/MergeMutateIntention.h`、`SharedMergeTreeMutationEntry.h` | 4 + 4 | 官方云块 `FunctionsMergeTreePartInfo.cpp:5`、`BackupCoordinationReplicatedTables.cpp:5` 只包含不使用。空头文件（第 0 步计划第四节已列） |

改的官方文件（都是设计稿第 2.4 节第 1 行“第 0 步第二节第 1-15 条”里的补回）：

| 文件 | 改动 | 出处 |
|---|---|---|
| `src/CMakeLists.txt` | +3 行：`if (CLICKHOUSE_CLOUD)` 时收 `MetadataStorages/Keeper` | 第 0 步计划第二节第 2 条：云块 `MetadataStorageFactory.cpp:6` 包含它 |
| `src/Storages/System/StorageSystemReplicas.cpp` | +4 行：`#if CLICKHOUSE_CLOUD` 包含 `StorageSharedMergeTree.h` | 第 0 步计划第二节第 15 条的包含部分（模板实例化要完整类型）。“把 SMT 表收进 system.replicas”那部分留给第 2 步 |

`DataPartStorageOnDiskFullCloud.cpp`（第 0 步已写）核对过，和 `DataPartStorageOnDiskPacked::tryCommitTransaction`（`.cpp:569-613`）一致，没改。`DiskObjectStorageTransaction.cpp` 等官方盘层文件一行没改。

## 三、设计稿各子项

| 子项 | 做了没有 | 怎么做的 |
|---|---|---|
| 4.1 文件树 | 做了 | 盘内每个目录、文件一个 Keeper 节点：`<前缀>/<盘内路径>`。目录的值为空；文件的值是标准 `DiskObjectStorageMetadata` 记录（版本 5），有硬链接时是 `link:<链接 ID>`。根目录列表里隐藏 `_blob_manager`、`_transactions` |
| 4.1 第 3、4 条 | 做了 | `isTransactional() = true`、`appliesOperationsEagerly() = false`（默认）、`supportsInlineData() = true`、`supportsEmptyFilesWithoutBlobs() = true` |
| 4.1 第 5 条 建目录竞争 | 沿用 D | `tryCommit(NoCommitOptions)` 返回 Keeper 结果，D 的 `createDirectories` 循环照常工作 |
| 4.1 事务折叠 | 做了 | 事务里维护“暂存视图”：每个碰到的节点第一次从 Keeper 读一次（不走缓存），之后各操作只改视图。提交时 multi = 视图和读到的差。`tmp_insert_*` 写完改名，Keeper 里只出现最终路径的 Create；父目录是本事务新建的，子节点不读 Keeper |
| 4.2 两种提交入口 | 做了 | `tryCommit(MetaInKeeperCommitOptions)`：盘请求在前、`additional_requests` 在后，返回 `MetaInKeeperCommitOutcome`（`first_additional_request_idx` = 盘请求数，用户错误时带 `responses`）。`commit(NoCommitOptions)` 见 4.3 |
| 4.2 会话检查 | 做了 | 所有提交 multi 都 `tryMultiNoThrow(…, check_session_valid = true)`；`NoCommitOptions` 和没给 `zookeeper` 时用服务器主会话（`getDefaultOrAuxiliaryZooKeeper(zookeeper_name)`） |
| 4.2 盘内冲突分类 | 部分 | 用户错误时按失败下标记录是哪条盘请求（调试日志）；不抛私有异常，只返回 outcome。“分片目录已存在”等细分类留给表层另读核实（设计稿同意这样） |
| 4.3 三种结果 | 做了 | 成功：清事务。用户错误：`commit` 抛 `KeeperMultiException`（D 删对象，正确）；`tryCommit` 返回。硬件错误：`tryCommit` 返回（D 按 `canRollbackBlobs` 不删）；`commit` 见下行 |
| 4.3 `_transactions` 证明记录 | 做了 | 带新对象（`createMetadataFile` 收到非空对象）的 `commit()`：发起前把事务 ID 放进本进程未决集合，在同一 multi 里建 `_transactions/<ServerUUID>/<ID>`。成功后尽力删记录（失败只记日志）再移出未决集合。结果未知：用主会话读记录（断线后主会话一定是新会话，`initSession` 已完成栅栏）；在 → 成功；父节点在而记录不在 → 抛出（D 删对象正确）；读不了或父节点没了 → 一直等（退避 0.1-5 秒），不报成功。不带新对象的 `commit()` 结果未知照常抛出。所有已知失败都移出未决集合 |
| 4.3 后台兜底清理 | 做了 | `metadata_background_cleanup`：`enabled`（默认 1）、`interval_sec`（默认 30）、`old_transactions_delay_sec`（默认 60）。每轮先 `Set` 自己的 `_transactions/<ServerUUID>` 拿 Keeper 当前时间，只删本 ServerUUID 下、年龄（`ctime` 按 Keeper 时间）超过 `max(old_transactions_delay_sec, 2 × 会话超时)`、并且删的那一刻不在未决集合里的记录。启动时已有的记录不在未决集合里，自然按年龄清 |
| 4.4 孤儿对象 | 不做（设计稿就是交给 garbage cleaner） | — |
| 4.5 硬链接 | 做了 | 第一次链接把记录挪到 `_blob_manager/links/<UUID>`，两个路径都写 `link:<UUID>`；记录的 `ref_count` = 路径数 - 1，所以 `getHardlinkCount` 语义同本地盘（单个 0，链接后两边 1）。删一条路径：`ref_count > 0` 就减一，否则删链接记录并把对象入队。改写任一条路径改的是链接记录。所有读过的文件节点和链接记录在 multi 里带 `CheckStat(version, czxid)` |
| 4.5 最后所有者规则 | 做了 | 普通文件只看链接记录；`blobs.list` 用 `refcount`（下一行）。`should_remove_objects = false` 时只删节点、减计数，不入队 |
| 引用计数 `refcount` | 做了（第 12 步才有调用者） | `incrementBlobRefCount`：没有节点就建成 2，有就加一；`decrementBlobRefCount`：没有节点就入队，2 就删节点，否则减一。键用 `escapeForFileName` |
| 4.6 死对象队列和租约 | 做了 | 删除时对象和删节点在同一 multi 进 `dead/batch-<序号>`（每节点最多 1000 个对象，格式：版本、个数、每行“大小\t键”，进队时间用节点 `ctime`）。`getBlobsToRemove`：按序号挑没有 `lock` 子节点、进队超过 `deleted_objects_delay_sec` 的批，建临时 `lock` 抢到，`max_count = 0` 不限。`recordAsRemoved`：按设计稿 3.1 的规矩，同一 multi 核对批节点实例和自己的锁（czxid + ephemeralOwner），全删完就删锁和批，否则改写剩下的项再删锁；上一轮没收尾的租约在下一轮开头释放 |
| 4.6 第 4 条 写入背压 | 接口做了 | `getDeadBlobsQueueEstimate` = `dead` 子节点数 × 上一轮每批平均对象数；Keeper 出错返回 0（BlobKillerThread 在 try 外调它） |
| 缓存 | 做了 | `metadata_cache_enabled`（默认 0）、`metadata_cache_cleanup_interval`（默认 60 秒，条目有效期）、`metadata_cache_full_directory_lists`（默认 0，打开才缓存目录列表）。本机提交（不管成败）作废碰过的节点和父目录列表。`refresh(ms)` 至多每 ms 清空一次；`updateCache` 可强制先 `sync`、可递归，并能序列化给别的副本（`updateCacheFromSerializedDescription`） |
| `hasPendingRemovalBlobs` | 返回 false | 对象按设计要等 `deleted_objects_delay_sec`，提交方不等（否则 `wait_for_blob_removal` 默认开时每次提交空转 100 轮） |
| `DataPartStorageOnDiskFull::tryCommitTransaction` | 第 0 步已有，核对无误 | — |
| 第 8 节盘配置 | 测试照用 | 见测试配置 |

## 四、测试

环境：构建机 pod，Keeper 9581，服务 9501、9502，目录 `/work/test-official`，S3 桶 `clickhouse-smt-test` 下每次一个新前缀。盘配置照设计稿第 8 节（测试里 `deleted_objects_delay_sec` = 5、`metadata_cache_cleanup_interval` = 5）。脚本存在 `/home/ham/work-clickhouse-smt/test/step1-disk/`。

### 4.1 自测（`disk_test.sh`，31 项全过）

| 项 | 结果 |
|---|---|
| 盘启动建根和 `_blob_manager/{dead,links,refcount}` | 过 |
| 建表、3 次写入、3 个 Compact 片；片目录是 Keeper 节点；Keeper 里没有 `tmp_insert_*` | 过 |
| Compact 片节点数 | 片目录下 11 个文件节点（`checksums.txt` `columns.txt` `columns_substreams.txt` `count.txt` `data.bin` `data.cmrk4` `default_compression_codec.txt` `metadata_version.txt` `primary.cidx` `serialization.json` `statistics.packed`），加目录 1 个；记录共 824 字节 |
| Wide 片节点数（4 列：UInt64、String、Array(UInt32)、Nullable(Float64)） | 23 个文件节点加目录 1 个；记录共 1724 字节 |
| 合并 `OPTIMIZE FINAL` → `all_1_3_1`，行数、校验和不变 | 过 |
| 改名：`DETACH PARTITION`（已提交目录改名到 `detached/`）、`ATTACH PARTITION` | 过 |
| 硬链接：`ATTACH PARTITION FROM` 建了 12 个链接记录；`FREEZE`/`UNFREEZE`；删掉源表后目标表数据完整；对链接文件做 `ALTER UPDATE` | 过 |
| 重启 s1 后两张表数据都在 | 过 |
| 两台：s2 看到同一个片目录、同样节点数；s2 用同一个 UUID `ATTACH` 这张表，读出的和 s1 一样 | 过 |
| Keeper 冻结 15 秒时写 200 次：每次报成功的都在表里 | 过（这次写入都在冻结前完成，没碰上提交中断，见 4.2） |
| 表引用的对象在 S3 都存在；证明记录不残留 | 过 |
| `DROP TABLE w SYNC`：目录节点全删；死对象队列 5 秒后清空；S3 对象 181 → 24 | 过 |
| 删最后一张表：链接记录全释放，S3 对象为 0 | 过 |

### 4.2 结果未知

| 测试 | 结果 |
|---|---|
| `freeze_test.sh`：20 个客户端连续写 70 秒，中间把 Keeper 进程 SIGSTOP 40 秒（超过 30 秒会话超时） | 4 项全过：报成功的 1896 次都在表里，表里也没有多出没报成功的；引用对象都在；证明记录不残留。会话确实断了（日志有 Connection loss），但被打断的都是读，没有一次正好停在提交 multi 上，所以这条没走到“结果未知”分支 |
| `sessmoved_test.sh`：从外面改本服务器的会话节点 `/clickhouse/sessions/zookeeper/<ServerUUID>`，让下一次提交的会话检查失败（`ZSESSIONMOVED`，按结果未知处理） | 6 项全过：走了证明记录判定（日志“Transaction … was not committed”），写入报错、表里没有这行、这次上传的对象被删、证明记录不残留、下一次写入正常 |
| “提交成功但回包丢了”→ 读到证明记录 → 报成功 | **没测**：要在 multi 已被 Keeper 执行、回包到达前断线，构建机上没有网络故障注入手段 |
| 证明记录的创建和删除 | 用 `_transactions` 节点的 cversion 核对：每次写入加 2（建一次、删一次） |
| 后台兜底清理（年龄下限） | **没单独测**：正常路径记录都立即删掉了，没有留下可清的记录 |

### 4.3 官方 stateless

- 跑法（`stateless2.sh`）：`tests/queries/0_stateless` 里 00001-02999 的 `.sql`，筛出建 `*MergeTree` 表、不用 `test.hits/visits` 数据集、标签不含 shard/zookeeper/replica/long 等的前 200 个，实际跑 158 个。s1 用 `<merge_tree><storage_policy>s3_with_keeper</storage_policy>`，所有 MergeTree 表都在 Keeper 盘上；s2 是本地盘对照组。结果和 `.reference` 比。这是自写的简易跑法，不是 `clickhouse-test`。
- 结果：Keeper 盘过 155 个，对照组过 155 个，**只在 Keeper 盘失败的 0 个**。3 个两边都失败（跑法的环境问题）。
- 先跑过一轮 00001-00100 全部 `.sql`（166 个）：两边都过 99 个，只在 Keeper 盘失败 0 个；但其中只有 9 个用到 MergeTree，大部分失败是缺 `test` 数据集。
- 服务器日志里没有本盘相关的错误或 `LOGICAL_ERROR`，没有崩溃。

### 4.4 设计稿第 11 节第 1 步“怎么测”里没做的

- 硬链接与删除并发、部分删除失败、BlobKiller 全部位置失败和部分失败、删到一半重启、关机时 `max_count = 0` 的单独验证（关机这一轮在重启测试里执行过，没报错，但没核对内容）、大 multi 的节点数和字节数上限（只量了单个片）。
- 第 2 轮回归用例里的“普通盘提交成功丢包后另一笔改名”“盘请求碰撞后不重传对象”“有锁的父节点删除”。

## 五、和设计稿不一致或设计稿没写清的地方

1. **Keeper 根路径**（推断）：对象键前缀去掉首尾 `/` 再加前导 `/`。例如 `endpoint=.../clickhouse-smt-test/official-x/` → Keeper 根 `/official-x`。前缀为空时根是 `/`。
2. **`setLastModified`**（推断）：Keeper 不能设任意 mtime。做法是把节点重写一次（带版本核对），mtime 变成提交时刻；本事务新建或改名的节点直接折进 Create。`getLastModified`/`getLastChanged` 都取节点 mtime。
3. **`moveFile` 目标已存在**：照 `replaceFile` 处理（先释放目标文件的对象）。本地盘是 `rename` 覆盖、不释放旧对象（会漏对象）。
4. **`writeInlineDataToFile` 覆盖已有文件**：释放原有对象再写内联。本地盘保留原对象（内联和对象并存，设计上互斥）。
5. **追加写**（`addBlobToMetadata`、`truncateFile`）：不支持（`supportWritingWithAppend()` 为假），Log 系列表不能放这种盘。设计稿没提。
6. **`chmod`、`stat`**：不支持（`supportsChmod/supportsStat` 为假）。
7. **缓存默认关**（推断）：官方默认值不知道；打开时别的服务器的改动最晚 `metadata_cache_cleanup_interval` 秒后可见。
8. **`deleted_objects_delay_sec` 默认 60 秒、`interval_sec` 默认 30、`old_transactions_delay_sec` 默认 60**（推断，官方默认不知道；第 8 节示例值）。
9. **一个 multi 的大小**：没有自动分批。DROP 大表走 D 的 `removeSharedRecursiveWithLimit`（官方按 `remove_shared_recursive_file_limit` 分批）；`removeRecursive`、`moveDirectory` 一个大目录会是一个大 multi。设计稿 6.3 的“分批删”是 PartsKiller 的事，在第 5 步。
10. **死对象批的位置**：返回本地位置（同本地元数据盘）；多位置复制的盘（`recordBlobsReplication`）不支持，照接口默认抛错。
11. **证明记录只在 `commit()` 里建**，`tryCommit` 不建（设计稿第八轮审查的说法）；“带新对象”按 `createMetadataFile` 收到非空对象判断（推断：D 只在写文件、复制文件时给它对象）。
12. 外审（`review-openai-core-8-no-transactions.md`）指出：`DiskObjectStorage.cpp:336-350` 的跨盘复制在外层还有一个 `catch → undo()`。本实现里 `commit()` 判出“已提交”就正常返回，不会进那个 catch；判出“没提交”才抛，那时删对象是对的。

## 六、第 1 轮外审处理（2026-12-16）

来源：`review-agy-step1-code-1.md`（A-M1…M6 必须改，A-S1…S6 建议）、`review-openai-step1-code-1.md`（O-1…O-8 必须改，O-建议）。两家没有冲突的结论；有分歧的细节按官方痕迹定，写在“处理”里。测试一栏：“回归”是 `review1_test.sh` 里的新项，“全套”是重跑的 `disk_test.sh`、`sessmoved_test.sh`、`stateless2.sh`。

| 来源 | 问题 | 处理 | 测试 |
|---|---|---|---|
| O-1 | `commitImpl` 发出 multi 后的任何异常（缓存失效、复制回包）被当成“没发”，D 会删活对象；`tryCommit` 抛异常会绕过 D 的事务重建 | 按发送边界分开：请求、证明路径、会话都在发送前备齐；发送本身的异常改成“结果未知”（硬件码）；发送后的缓存失效 `noexcept`（失败就整个丢缓存）；`finishTransaction`、`waitForTransactionOutcome` 都 `noexcept`；`tryCommit` 永不抛，准备阶段失败也报“结果未知”（偏保守：D 不删对象、重建事务）；`commit()` 判明已提交后不再有会抛的步骤 | 全套过；“已提交后抛异常”构建机上没法注入，没单测 |
| O-2a | 未决集合按盘对象分开，同根的另一个盘对象会清掉别人在等的证明 | 未决集合改成进程级，键是 `<zookeeper_name>:<证明路径>`，所有盘对象共用 | 没单测（要让一笔结果未知跨过清理年龄） |
| A-M6、O-2b | 判“没提交”只看父节点存在，父节点被重建会误判 | 启动时记下 `_transactions/<ServerUUID>` 的 czxid；提交 multi 里加 `CheckStat(父, czxid)`；判定时父节点 czxid 必须等于启动时记下的，否则继续等 | 回归：手工删掉重建父节点后写入 → 写入明确失败（multi 里的父节点检查先失败）、行不在、对象被删；重启后写入正常。代价：父节点被人为重建后，带新对象的普通提交一直失败到重启 |
| A-M3、O-3a | `moveFile` 覆盖已有目标；源目标相同会删自己 | `moveFile` 照 `IDisk.h:201-208`、`DiskLocal::moveFile`（`renameNoReplace`）：目标存在就报 `FILE_ALREADY_EXISTS`；`replaceFile` 源目标相同直接返回，覆盖时才释放目标 | 回归：移到已有文件被拒、两边内容不变、死队列不变；移到新名字成功 |
| O-3b | 普通文件下能建子节点；父目录被并发替换也能提交 | 新增节点前统一核父节点是目录；已存在的父节点在 multi 里 `CheckStat(czxid)` | 回归：在文件下写子文件被拒，Keeper 里没有子节点 |
| O-3c | 服务节点能直接寻址；空前缀时整个 Keeper 都是盘的树 | 路径首段是 `_blob_manager`、`_transactions` 时报 `BAD_ARGUMENTS`；空对象键前缀直接拒绝建盘（推断：官方怎么隔离不知道，拒绝是为了不让删盘目录删到 `/clickhouse`） | 回归：列根目录看不到、直接列 `_transactions` 被拒、空前缀的盘建不起来 |
| A-M2、O-4 | 租约：拿锁前读批、版本过期后收尾失败但锁不删，活会话上永久占锁；记录数虚报；拿锁和登记之间异常丢跟踪 | 建锁后立即登记租约；核锁的 `ephemeralOwner` 是本会话；锁下重读批（新版本、新内容）；收尾 multi 失败且是用户错误时，只按本人锁的 czxid + owner 删锁；硬件错误保留租约下一轮再收尾；只统计 multi 成功的批 | 全套：DROP 后死队列清空、没有残留锁；竞态本身没复现 |
| O-5a、A-S1 前半 | 本机时钟比 Keeper ctime | 本机时钟只做预筛；成熟与否用锁节点的 ctime（Keeper 当前时间）判，不成熟就放锁 | 全套过 |
| O-5b | `max_count` 按批不按对象 | 按对象限额：整批租下，只发配额内的对象，其余随收尾留在批里；0 不限不变 | 没单测（BlobKiller 的批量参数不能从 SQL 设） |
| O-5c | `hasPendingRemovalBlobs` 恒假，吞掉 `wait_for_blob_removal` | 改成真查死队列（按对象键比）。代价：默认 `wait_for_blob_removal = 1` 时，释放对象的提交最多等 D 的 100 轮 | 全套过 |
| O-5d | 只删本地位置 | 返回盘配置里的全部位置，全部删成功 BlobKiller 才确认 | 没单测（测试盘只有一个位置） |
| A-M4、O-6 | 缓存：慢读回填覆盖本机刚失效的值；过期条目不删、无界；强刷不刷链接记录、不清旧后代、失败留半棵树；迟到提示覆盖新值 | 缓存加“代次”：读前取代次，失效后旧代回填被丢弃；读到过期条目即删，后台任务每轮清过期，节点 100 万、列表 10 万封顶（推断）；`updateCache` 先清子树再装、失败再清，链接文件连链接记录一起刷；元数据提示只在比已有值的 mzxid 新时才收，并清父目录列表，路径必须在本盘根下，坏提示忽略 | 全套在打开缓存和完整目录列表下跑过。遗留：本机删掉一个节点后（缓存没有条目），晚到的旧提示仍可能把它放回，最长一个有效期；第 11 步接元数据提示时再定 |
| O-7 | 后台任务没设组件名；缓存盘包同一个元数据会二次 startup；析构顺序 | 所有发 Keeper 请求的入口都设组件名；`startup` 用 `call_once`；析构先停任务，`cleanup_task` 放最后声明 | 回归：测试配置打开 `enforce_keeper_component_tracking`，并加一个包住本盘的 cache 盘：每次启动只初始化一次、cache 盘上的表能读写。这项测出了真问题：死队列估计（异步指标在调）没设组件名，会直接把会话打断 |
| A-M1、O-8 | 计数节点不存在时减到 0 没有 `CheckNotExists`；同笔增减不抵消 | 增减先按对象键累计净变化，提交前一次折算；最后释放且原来没有计数节点时，multi 里加 `CheckNotExists`。“借用时核来源仍持有”要知道来源分片，属于第 12 步 `blobs.list` 表层，没做 | 没单测（第 12 步才有调用者） |
| A-M5 | 后台清理持未决锁做 Keeper 删除 | 锁只包住“在不在未决集合”的判断，删除在锁外（事务 ID 随机，已老的记录不会再变成未决） | 代码改动，没单测 |
| A-S2 | 空目录每轮也写 Keeper | 先列子节点，空就返回 | 全套过 |
| A-S2 后半 | 删除改成批量 multi | 没改：证明记录只在普通提交里短暂存在，常态为空，逐条删足够；批量 multi 会让一条失败拖住整批 | — |
| A-S1 后半 | 关机按批检查关机信号 | 没改：设计稿 4.6 写明照官方 `BlobKillerThread::shutdown()` 的语义，不另加关机规则 | — |
| A-S3 | 链接记录、提示后的目录列表 | 已并入 O-6 | — |
| A-S4 | 空回包时不调 `getFailedOpIndex` | 改了：只有用户错误且有回包才带回包、才构造 `KeeperMultiException` | — |
| A-S5 | `moveDirectory` 拼路径；单文件 `removeRecursive` 谓词入参 | 拼路径改用 `joinKeeperPath`，并拒绝移动根目录；谓词入参保留 `"."`，和 `MetadataStorageFromDisk::RemoveRecursiveOperation`（`fs::relative(leaf, path)`）一致 | — |
| O-建议 | CheckStat 构造合一、删未用的 `moveNode`、`isEnabled`、批量常量统一、估算只用成熟批、反序列化不按声明个数预留 | 都改了 | — |
| O-建议 | `StorageSystemReplicas.cpp` 里 `config.h` 前移 | 没改：这个文件现在归第 2 步（表层）改，避免两边同时动 | — |

第五节推断的更新（按 O 的逐条意见）：
- 第 1 条：空前缀现在拒绝建盘（见 O-3c）。
- 第 2 条：`setLastModified` 只能把 mtime 设成提交时刻，不能恢复成指定的旧时间；硬链接的各别名共用链接记录，但 mtime 取各自路径节点。
- 第 3 条：撤回。`moveFile` 照 `IDisk` 契约不覆盖；`replaceFile` 覆盖并释放旧对象。
- 第 7 条：不承诺“间隔内一定可见”；缓存现在有代次和上限，默认关仍是推断。
- 第 9 条：保留“不自动拆分原子发布”；超过 Keeper 请求上限时整笔失败、不会部分发布（没测）。
- 第 10 条：撤回。现在删全部配置位置。
- 第 12 条：现在由“发送边界”保证，见 O-1。

重跑结果（改后，构建机，北京时间 2026-12-16 晚）：
- `disk_test.sh` 31/31、`sessmoved_test.sh` 6/6、`review1_test.sh` 21/21。三项都在新测试配置下：打开 `enforce_keeper_component_tracking`、缓存和完整目录列表、加了包住本盘的 cache 盘。
- `stateless2.sh`：158 个 MergeTree 用例，Keeper 盘和对照组都过 155 个，只在 Keeper 盘失败的 0 个。
- 盘层三组文件改后共 2293 行。只改了 `src/Disks/.../Keeper/` 下的文件和 `test/step1-disk/` 下的测试；没碰表层文件。
- 构建用的是构建机上当时的源码树，里面含第 2 步正在写的表层文件。

## 七、第 2 轮外审处理（2026-12-16）

来源：`review-openai-step1-code-2.md`（O2-1…O2-6）、`review-agy-step1-code-2.md`（A2-M1、A2-M2 和两处小注）。两家都认为“`wait_for_blob_removal` 空转”不可接受；A2-M1 和 O2-3 指向同一个缺口，按两家合起来改。

| 来源 | 问题 | 处理 | 测试 |
|---|---|---|---|
| O2-1 | 发包后的 catch 里先打日志：日志参数和调用本身也可能因内存失败再抛，被当成“没发”或在 `noexcept` 里终止进程 | 结果码先落定，再写日志；所有提交路径上的日志（发送异常、`tryCommit` 准备失败、证明清理、结果判定、等待中的读失败）都放进一个真正不外抛的辅助函数，日志失败就丢掉这一行 | 没单测（构建机注入不了“响应复制和日志同时内存失败”） |
| O2-2 | 未决键含连接名；两个连接名指向同一 Keeper 时仍能互清证明 | 进程级未决集合只按事务 UUID 登记，清理按子节点名查 | 没单测（要让一笔结果未知跨过清理年龄） |
| A2-M1、O2-3 | 父节点只核 czxid；同一事务里“删空目录再在同名处写文件”被折成 Set，czxid 不变，并发在它下面建子节点仍能过；反向也不保证目录仍空 | 目录和文件互换不再折成 Set，改成 Remove + Create（Remove 挡住仍有孩子的目录，新 czxid 挡住核对旧实例的事务）；新建子节点时父节点同时核 version 和 czxid（目录的 version 只在被改写时变，加兄弟只变 cversion，不会和并发写同目录冲突） | 没单测（磁盘工具没有在一个事务里同时删目录、写同名文件的命令） |
| O2-3 后半 | 同一个硬链接的两个名字互相 `replaceFile` 会减计数、删掉一个名字 | 两个名字指向同一个链接 ID 时直接返回（同 `rename` 同一 inode）；内容相同但独立的文件不算 | 没单测（磁盘工具没有 replace 命令） |
| O2-4 | 建锁成功到登记租约之间、读锁之前出异常会留下没人跟踪的锁；释放时把非硬件错误都当成已放；同会话里另一个盘对象的锁分不出来 | 先登记租约并生成随机 token，锁节点的值就是 token；读不到锁、值不是本次 token、owner 不是本会话，都按“不是我的锁”处理；释放时先按 token 回读，只有锁已不在、不是我的、或按实际 czxid + owner 删成功才丢跟踪；收尾时任何异常都保留租约、下一轮再收 | 全套：DROP 后死队列清空、没有残留锁 |
| O2-5 前半 | 本机慢钟会在拿锁前跳过已成熟的批 | 不再用本机时钟：一轮里第一次遇到无锁批时 `Set` 一次 `dead` 节点，拿它的 mtime 当 Keeper 当前时间预筛；锁下仍用锁的 ctime 复核。批按序号排列即进队顺序，遇到第一个不成熟的批就停 | 全套过 |
| O2-5 后半 | 先把整条队列全读进内存才看配额和命中 | 按 100 个一页读，页内处理完就释放；达到对象配额或命中就停 | 全套过 |
| A2-M2 | `hasPendingRemovalBlobs` 在默认延迟下每次释放对象都全量扫 200 次 | `deleted_objects_delay_sec > 0` 时直接返回 false：刚入队的对象在延迟内不会被任何一轮删掉，等也白等。延迟为 0 时按页查，命中即停 | 回归：默认 `wait_for_blob_removal` 打开、延迟 5 秒时，DROP 一张 5 个片的表在 3 秒内返回 |
| O2-6 | 强刷硬链接文件时，链接记录在被刷子树外，代次冲突会悄悄留下旧链接内容；提示能复活已删节点、推进不了代次 | 强刷遇到链接文件先作废链接记录再装，装不上就没有条目、读回 Keeper；元数据提示现在只作废对应缓存，不再写入（有顺序证据前不收提示内容，第 11 步再定） | 全套在打开缓存和完整目录列表下跑过 |
| A2 小注 | 父节点 czxid 未知（-1）时提交会跳过核对 | 发送前检查：未知就抛（这时还没发包） | — |
| A2 小注 | `putHint` 命中过期条目 | `putHint` 已删（见 O2-6） | — |

两项代价的结论：
- “手工重建证明父节点后普通提交失败到重启”：两家都接受。O2 补充：如果是正在等待中的未知提交遇到证明丢失，那一笔会一直等，不会立即失败。
- “`wait_for_blob_removal` 最多等 100 轮”：已按 A2-M2 改掉空转。延迟大于 0 时不再等；延迟为 0 时仍照官方最多 100 轮，但每轮按页读、命中即停。

第 2 轮改后重跑（构建机，用复制到 `/work/test-official/clickhouse` 的二进制，避免共用二进制在测试中途被第 2 步重新链接）：
- `disk_test.sh` 31/31、`sessmoved_test.sh` 6/6、`review1_test.sh` 22/22。新增的 DROP 计时：5 个片的表，默认 `wait_for_blob_removal` 打开，DROP 用 190 ms。
- `stateless2.sh`（本轮改后的构建）：158 个 MergeTree 用例，Keeper 盘和对照组都过 155 个，只在 Keeper 盘失败的 0 个。
- 中途有一次失败不是代码问题，按实情记下：(1) `review1_test.sh` 里“对象已删”一项原来比较 S3 对象总数相等，但后台 BlobKiller 同时在删前面测试的对象，总数会变少；已改成“不多于之前”。(2) 有一轮 s1 重启失败，原因是共用的二进制被第 2 步重新链接；之后改用私有副本。
- 盘层三组文件共 4920 行。只改了 `src/Disks/.../Keeper/` 和 `test/step1-disk/`。

## 八、第 3 轮外审处理（2026-12-16）

来源：`review-agy-step1-code-3.md`（无必须改，可放行）、`review-openai-step1-code-3.md`（O-5 两处必须改）。两家在 `hasPendingRemovalBlobs` 上有冲突，按协调者的裁定做：依据是官方 `DiskObjectStorageTransaction.cpp:57-65`，最多等 100 轮，超过 100 ms 就告警，说明本意只是等“马上能删完”的对象。

| 来源 | 问题 | 处理 | 测试 |
|---|---|---|---|
| O3-5（一） | `hasPendingRemovalBlobs` 在延迟大于 0 时一律答“不等”，延迟为 0 时全扫队列 | 只看传入的这些对象：提交成功时按 multi 的 Create 回包记下每个入队对象进了哪个批节点（进程内，最多记 10 万个，超出就忘最早的，忘了的不等）。判断时只读这些批节点：批已不在、或对象已不在批里，就不算并把记录删掉；批还在且按 Keeper 时间已到删除时间，算待删（下一轮就会删掉）；没到时间的不算（等也删不了）。Keeper 时间只在确实有批要判时取一次 | 回归 `delay0_test.sh`：延迟 0 时 `DROP ... SYNC` 返回时这张表的对象已从 S3 删光、死队列为空；`review1_test.sh`：延迟 5 秒时 DROP 很快返回，返回时批仍在队列里（没有等） |
| O3-5（二） | 扫死队列遇到第一个没到期的批就停；顺序号不保证 ctime 单调 | 没到期的批跳过，继续往后扫；对象配额照旧 | 全套过 |

第 3 轮改后重跑（构建机，私有二进制副本）：`delay0_test.sh` 2/2（延迟 0：DROP 用 358 ms，返回时 S3 对象 34 → 0、死队列为空）；`disk_test.sh` 31/31；`sessmoved_test.sh` 6/6；`review1_test.sh` 23/23（延迟 5 秒：DROP 用 245 ms，返回时批仍在队列）；`stateless2.sh` 158 个里两边都过 155 个，只在 Keeper 盘失败的 0 个。测试脚本在 stateless 跑完后的停服步骤里卡住，已按 PID 停掉自己的进程，结果不受影响。

第 4 轮（`review-openai-step1-code-4.md`，agy 第 4 轮已放行）：唯一必须改是“记下的批次索引在分配失败（如 bad_alloc）时，两个容器可能对不上，10 万的上限从此失效”。处理：`rememberEnqueued` 出异常时把两个容器都清空（`clear()` 不分配内存），只会丢掉对这些对象的等待，提交本身不受影响。编译通过；`delay0_test.sh` 重跑 2/2。
