# 官方 SMT 的盘、元数据、对象层还原（2026-12-16）

只读调研。没有改代码，没有动 git，没有编译。
源码：`/home/ham/work-clickhouse-smt/ClickHouse-cloud`，标签 `v26.8.65.19-lts`（下文简称“官方 26.8”）。所有行号都按 `git show v26.8.65.19-lts:<文件>`，不按我们的工作区。
资料：`docs/official-sources/`（下文简称 `os/`）。

证据等级：
- **直接看到**：官方代码、设置说明、官方文档原文写明了。
- **从符号推出**：只看到名字、签名、指标说明，行为是按名字推的。
- **推断**：没有直接证据，是按上面两类拼出来的。
- **不知道**：单独列在第 14 节。

---

## 一、结论

1. **官方把“分片有哪些文件、每个文件对应哪些对象”放在盘这一层，不放在表这一层。** 盘是 `s3_with_keeper`：对象在 S3，文件元数据在 Keeper（元数据类型 `keeper`，类 `MetadataStorageFromKeeper`）。所有副本看到同一棵“文件树”。（直接看到）
2. **一次写入只有一个 Keeper multi 请求。** 盘把自己的元数据请求放在前面，表把自己的请求（分片记录、去重块号等）放进 `additional_requests` 接在后面，一起提交。结果里带“第一个表请求在第几位”，表据此判断是自己哪条请求失败。（直接看到）
3. **提交结果分三种。** 成功；明确失败（例如节点已存在）→ 删掉本次上传的对象；结果未知（断线、超时）→ 不删对象，留着重试。重试时用“插入记忆 ID”判断上次是否已经成功。（前两种直接看到；记忆 ID 的用法从符号推出）
4. **元数据有两种存法。** 默认每个文件一个 Keeper 节点。26.8 新增可选的 `blobs.list` 模式：一个分片一个节点，里面是“文件 → 对象”的表，小文件可以直接内联。被两个以上 `blobs.list` 分片共用的对象，在 `_blob_manager/refcount` 下有一个计数节点。（直接看到设置和指标；细节从符号推出）
5. **删除分三步，两层。** 表层：活跃 → outdated（过期，等其它副本确认没人在读）→ condemned（待删）。服务器级 `PartsKillerThread` 定期删 condemned 分片：通过分片存储删 Keeper 里的文件元数据。盘层：被删文件的对象进入“盘的死对象队列”，由盘的 `BlobKillerThread` 真正删 S3 对象。（表层直接看到名字；两层衔接是推断，但盘层队列是直接看到的公开代码）
6. **快照用 Keeper 锁挡删除。** 每个被快照引用的分片在 `/clickhouse/snapshot/<表 UUID>/<分片名>` 有锁；删分片前先查锁；`SnapshotCleanerThread` 每 120 秒清理快照释放后的分片。（直接看到官方文档）
7. **我们现在的 `/manifests`、`/pins`、`part_id`、`SharedObjectRemover`、本地盘 `keep_objects_on_remove`，在官方设计里都没有对应物。** 要按官方做，就要把这些全部换成：真 Keeper 元数据盘 + 盘的死对象队列 + 表的 outdated/condemned + 服务器级 PartsKiller。（第 15、16 节）

---

## 二、盘：`s3_with_keeper` 长什么样

### 2.1 设计

- 元数据类型 `keeper` 在 `MetadataStorageFactory` 注册，只在 Cloud 编译。构造参数：盘名、`zookeeper_name`（默认 `default`）、Keeper 前缀、对象键前缀、键生成器、配置、全局上下文。
- **Keeper 前缀就等于对象键前缀**（S3 端点里的路径部分，或配置 `key_compatibility_prefix`）。官方注释原话：“we place objects in metadata storage from keeper by prefix from s3 object keys. No reason, it just happened. Now it has to be preserved.”
- 盘类型叫 `s3_with_keeper`，有两种写法：
  1. `<type>s3_with_keeper</type>`，加 S3 的 `endpoint`、`access_key_id`、`secret_access_key`；
  2. `<type>object_storage</type>` + `<object_storage_type>s3_with_keeper</object_storage_type>` + `<metadata_type>keeper</metadata_type>`。
- 盘专有的配置项：`metadata_cache_enabled`、`metadata_cache_cleanup_interval`、`metadata_cache_full_directory_lists`；子节 `metadata_background_cleanup` 里有 `enabled`、`interval_sec`、`deleted_objects_delay_sec`、`old_transactions_delay_sec`。
- 公开的通用盘配置也适用：`data_background_cleanup`（盘的删除线程 `BlobKillerThread`）、`wait_for_blob_removal`、`remove_shared_recursive_file_limit`、`key_template`。
- Keeper 元数据盘**不支持零拷贝复制**（元数据本来就在 Keeper，各副本共享）。ReplicatedMergeTree 不能用这种盘。
- 测试里的盘名：`s3WithKeeperDisk`、`s3WithKeeperDiskWithCache`。

推断的配置样子（配置项名都有出处，组合方式是推断）：

```xml
<s3_with_keeper_disk>
    <type>s3_with_keeper</type>
    <endpoint>http://s3.example/bucket/data/</endpoint>
    <access_key_id>...</access_key_id>
    <secret_access_key>...</secret_access_key>
    <zookeeper_name>default</zookeeper_name>
    <metadata_cache_enabled>1</metadata_cache_enabled>
    <metadata_background_cleanup>
        <enabled>1</enabled>
        <interval_sec>30</interval_sec>
        <deleted_objects_delay_sec>60</deleted_objects_delay_sec>
        <old_transactions_delay_sec>60</old_transactions_delay_sec>
    </metadata_background_cleanup>
    <data_background_cleanup><enabled>1</enabled></data_background_cleanup>
</s3_with_keeper_disk>
```

### 2.2 证据

| 事实 | 出处 | 等级 |
|---|---|---|
| 注册 `keeper`、构造参数、前缀注释 | `src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp:151-177, 264-266` | 直接看到 |
| `key_compatibility_prefix` 可含 `{replica}` 宏 | 同文件 `:38-49` | 直接看到 |
| `MetadataStorageType::Keeper`，字符串 `keeper` | `src/Disks/DiskType.h:28-34`；`src/Disks/DiskType.cpp:29-30` | 直接看到 |
| 两种盘写法、盘专有配置项 | `tests/casa_del_dolor/properties.py:672-683, 954-1052` | 直接看到（配置名）；含义从符号推出 |
| Keeper 盘不做零拷贝 | `src/Disks/DiskObjectStorage/DiskObjectStorage.h:54-60`（“Keeper metadata replicates itself”） | 直接看到 |
| RMT 拒绝 `s3_with_keeper` | `src/Storages/StorageReplicatedMergeTree.cpp:470-475` | 直接看到 |
| `data_background_cleanup`、`wait_for_blob_removal`、`remove_shared_recursive_file_limit` | `src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:153-154, 261, 1042-1044` | 直接看到 |
| 测试盘名 | `tests/clickhouse-test:306-312` | 直接看到 |
| 盘类型 `s3_with_keeper` 在哪个文件注册 | 公开树里没有 | 不知道 |

---

## 三、文件元数据怎么存

### 3.1 默认模式：每个文件一个 Keeper 节点

**设计（推断为主）：**
- Keeper 里有一棵和本地路径一一对应的树：`<Keeper 前缀>/<盘内相对路径>`。例如 `data/store/3f2/3f2…/all_1_1_0/checksums.txt`。
- 文件节点的内容是官方标准的 `DiskObjectStorageMetadata` 记录：对象列表（键、大小）、内联数据、引用计数（硬链接数）、只读标志。版本号到 `VERSION_INLINE_DATA = 4`、`VERSION_FULL_OBJECT_KEY = 5`。
- 所有副本共用这棵树。所以表在 Keeper 里要记一个统一的数据目录：Alibaba 的 Keeper 日志里有 `/clickhouse/tables/<uuid>/default/path_on_disk`，副本启动时读它。
- 目录可能被几个副本同时建。公开代码专门为此写了重试：`isTransactional()` 为真时，`createDirectories` 循环到目录存在为止（注释“Super clumsy code which allows to avoid race condition in MetaInKeeper”）。
- 盘元数据在副本内存里有缓存（`metadata_cache_*` 配置）。接口有 `refresh`、`updateCache`、`updateCacheFromSerializedDescription`、`invalidateCache`、`dropCache`。SMT 在拿到新分片后调用“更新盘元数据缓存”（事件 `SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds`）。缓存更新可以序列化发给别的副本，这就是“元数据提示”（`shared_merge_tree_use_metadata_hints_cache`）。

**证据：**

| 事实 | 出处 | 等级 |
|---|---|---|
| 元数据记录的字段和版本 | `src/Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h:11-35` | 直接看到 |
| `path_on_disk` 节点 | `os/web/60-github-keeper-layout-and-metadata.md:199-200`（#64874 的 `system.zookeeper_log`） | 直接看到（第三方实例日志） |
| 建目录竞争重试 | `src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:453-472` | 直接看到 |
| 缓存接口 | `src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h:267-274, 345-354` | 直接看到 |
| 更新缓存事件、元数据提示 | `src/Common/ProfileEvents.cpp:1048, 1416`；`src/Storages/MergeTree/MergeTreeSettings.cpp:1651-1654` | 从符号推出 |
| Keeper 树和本地路径一一对应 | 由 `getZooKeeperPath()`（`IMetadataStorage.h:187`）和前缀注释推 | 推断 |
| 每个文件节点里放的就是标准记录 | 由 `getSerializedMetadata`、`readFileToString` 的接口推 | 推断 |

### 3.2 `blobs.list` 模式（26.8 新增，默认关）

**设计：**
- 设置 `shared_merge_tree_use_blobs_list_for_parts`：一个分片（Wide、Compact 都行）的“文件 → 对象”表合成一个 `blobs.list` 节点，Keeper 节点数从“和文件数成正比”降到“很小的常数”。每个文件仍然是一个独立对象。
- 设置 `shared_merge_tree_blobs_list_inline_file_max_bytes`：不超过这个字节数的小文件（`count.txt`、`metadata_version.txt`、minmax 索引）直接写进 `blobs.list`，不传对象。默认 0（不内联）。
- 写法（从公开代码推出）：盘有 `wrapWithMemoryMetadata()`，返回一个“对象照常写到 S3、元数据只放内存”的盘副本。写分片时用它：
  1. 文件内容上传成对象；小文件按 `inline_file_max_bytes` 内联；
  2. 写完后用 `getSerializedMetadata(全部文件)` 把每个文件的标准记录序列化，合成 `blobs.list`；
  3. 从别的分片借来的对象，用 `incrementBlobRefCount` 打一个“共享”标记（内存里 `ref_count > 0`）。持有者把这些标记变成 `_blob_manager/refcount/<对象>` 的加一请求，接进提交 multi；
  4. 本次事务里被覆盖、被删的“自己的”对象，用 `takePendingOwnRemovals()` 取走，由持有者处理（提交前必须取走，否则提交报逻辑错误）。
- 内存元数据不支持硬链接（`createHardLink` 报 `NOT_IMPLEMENTED`）。共享对象只能走引用计数。

**证据：**

| 事实 | 出处 | 等级 |
|---|---|---|
| 两个设置的说明 | `src/Storages/MergeTree/MergeTreeSettings.cpp:1655-1667`；`src/Core/SettingsChangesHistory.cpp:1471-1472`（列在 26.8） | 直接看到 |
| 三个写入指标 | `src/Common/ProfileEvents.cpp:1393-1395` | 直接看到 |
| `_blob_manager/refcount`，一对象一节点，只针对被 2 个以上 blob-list 分片共享的对象，按 Keeper 元数据盘求和 | `src/Common/CurrentMetrics.cpp:463` | 直接看到 |
| 引用计数加一“接在提交 multi 里” | `src/Common/ProfileEvents.cpp:1419`（`SharedMergeTreeBlobRefCounterSharedBlobs`） | 直接看到 |
| 内存元数据盘、共享标记、取走待删对象 | `src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:117-122`；`MetadataStorages/Memory/MetadataStorageFromMemory.h:16-19, 92-94, 143-152`；`.cpp:194-201, 222-238, 346-391` | 直接看到 |
| 它就是 `blobs.list` 的构造工具 | 公开树里没有调用者，只有单测 `src/Disks/tests/gtest_metadata_storage_from_memory.cpp` | 推断（很有把握） |
| `blobs.list` 的字节格式、节点放在哪 | 公开树里没有 | 不知道 |

---

## 四、提交怎么和表的协调做成一个原子操作

### 4.1 设计

1. 表开始写分片：分片存储 `beginTransaction()`，得到盘事务 `DiskObjectStorageTransaction`。
2. 写文件时对象**立刻上传**，记在 `written_blobs`；元数据操作先排队（Keeper 盘不是“立即生效”型）。
3. 表准备自己的 Keeper 请求：分片记录、去重块、块号检查等，放进 `MetaInKeeperCommitOptions{need_rollback_blobs, may_retry, zookeeper, additional_requests}`。
4. 调 `IDataPartStorage::tryCommitTransaction(options)` → 盘事务 `tryCommit` → 元数据事务 `tryCommit`。元数据事务把“盘自己的请求 + `additional_requests`”拼成一个 multi 发给 Keeper。
5. 返回 `MetaInKeeperCommitOutcome{code, responses, first_additional_request_idx}`。
   - 表用 `additionalOpIdx(i)` 找到自己第 i 条请求的响应。
   - 用 `getFirstFailedPath` 找失败的路径；失败的是盘请求时，返回 `"<in disk transaction>"`。
6. 分片存储在“不能再重试”时才清掉事务；能重试时保留事务和已上传的对象，表可以原样再提交一次。Packed 分片的代码写明了这一点。

例子：副本 A 在 10:00:07 写入 `all_5_5_0`。一个 multi 里有：建 `data/store/…/all_5_5_0/` 下 12 个文件节点（盘），加上建分片记录、建去重块节点（表）。如果去重块节点已存在，`code = ZNODEEXISTS`，表从 `responses` 里看到是自己的第 2 条失败，于是按“重复写入”处理，盘删掉刚上传的 12 个对象。

### 4.2 证据

| 事实 | 出处 | 等级 |
|---|---|---|
| 选项、结果、三个判断函数、`getFirstFailedPath` | `src/Disks/DiskCommitTransactionOptions.h:16-114` | 直接看到 |
| 盘事务的 `tryCommit`、`undo` | `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:688-781` | 直接看到 |
| 元数据事务接口 `commit/tryCommit(options)` | `IMetadataStorage.h:36-40` | 直接看到 |
| 分片存储的入口 | `src/Storages/MergeTree/DataPartStorageOnDiskFull.h:50-55`（只有声明）；`DataPartStorageOnDiskPacked.h:90-93`、`.cpp:569-613` | 直接看到 |
| `IDataPartStorage` 有这四个虚函数 | 公开 `IDataPartStorage.h` 里没有，但子类写了 `override` | 从符号推出 |
| `DataPartStorageOnDiskFull::tryCommitTransaction` 的实现 | 公开树里没有 | 不知道（应和 Packed 同样写法，推断） |
| 表放进 `additional_requests` 的具体请求 | 公开树里没有 | 不知道 |

---

## 五、失败和结果未知

### 5.1 设计

| 情况 | 盘做什么 | 表做什么 | 等级 |
|---|---|---|---|
| 准备元数据操作时抛错 | 换新元数据事务；`need_rollback_blobs` 为真时删已上传对象；再抛出 | 按异常处理 | 直接看到 |
| Keeper 明确拒绝（用户错误，如 `ZNODEEXISTS`、`ZBADVERSION`） | `need_rollback_blobs` 为真时删对象 | 看 `responses` 判断原因 | 直接看到 |
| Keeper 硬件错误（断线、超时，结果未知） | **不删对象**；日志“Commit failed, but rollback of blobs is not needed. Transaction will be retried without rolling back blobs.” | `may_retry` 为真时重试 | 直接看到 |
| 重试时怎么知道上次其实成功了 | — | 用“插入记忆 ID”（`shared_merge_tree_memo_ids_remove_timeout_seconds` = 1800 秒，“avoid wrong actions during insert retries”） | 从符号推出 |
| 进程在上传后、提交前被杀，对象没人记 | 推断：盘在 Keeper 里给每个进行中的事务留记录，`metadata_background_cleanup.old_transactions_delay_sec` 到期后清掉 | — | 推断 |

相关故障点（全部在 `src/Common/FailPoint.cpp`）：`smt_commit_write_zk_fail_before_op/after_op`（55-56）、`smt_commit_merge_mutate_zk_fail_*`（53-54）、`smt_insert_fake_hardware_error`（68）、`smt_sleep_after_hardware_in_insert`（69）、`smt_throw_keeper_exception_after_successful_insert`（70）、`smt_insert_retry_timeout`（67）、`smt_commit_exception_before_op`（244）、`disk_object_storage_fail_commit_metadata_transaction`、`disk_object_storage_fail_precommit_metadata_transaction`（245-246）。后两个在盘事务里的用法见 `DiskObjectStorageTransaction.cpp:697-734`。

---

## 六、对象键怎么排

- 对象键随机生成，和分片名、文件名无关。默认模板 `<前缀>/[a-z]{3}/[a-z]{29}`，可用 `key_template` 改。例如 `data/abc/qwertyuiopasdfghjklzxcvbnmqwe`。（直接看到：`src/Common/ObjectStorageKeyGenerator.cpp:12-43`）
- 键生成器从盘的对象存储拿，Keeper 元数据也用它（`MetadataStorageFactory.cpp:168`）。（直接看到）
- 因为键随机，“改名”“建硬链接”只改 Keeper 元数据，不动对象。（推断，和本地元数据盘一致）

---

## 七、小文件内联

- 元数据接口有 `supportsInlineData()`、`writeInlineDataToFile()`、`readInlineDataToString()`。写缓冲区等到 `finalize` 知道大小后再决定：不超过 `WriteSettings::inline_file_max_bytes` 就内联，否则走普通对象。只有覆盖写（`Rewrite`）才内联。
- 读：盘发现文件有内联数据，直接从内存返回，不碰 S3。
- 复制文件：源是内联的，目标支持就仍内联。内联和对象互斥。
- 在 SMT 里，内联只在 `blobs.list` 模式下由 `shared_merge_tree_blobs_list_inline_file_max_bytes` 打开。默认每文件节点模式是否也内联，不知道。

证据：`IMetadataStorage.h:50-54, 194-196, 255-259`；`DiskObjectStorageTransaction.cpp:368-421, 556-573`；`DiskObjectStorage.cpp:844-858`；`src/IO/WriteSettings.h:48`。（直接看到）

---

## 八、Packed 分片

- 小分片可以把除少数文件外的全部文件打成一个 `data.packed`（`DataPartStorageOnDiskPacked`）。由 `min_bytes_for_full_part_storage`、`min_rows_for_full_part_storage`、`min_level_for_full_part_storage` 决定用 Packed 还是普通存储。（直接看到：`MergeTreeSettings.cpp:229-237`）
- Packed 在 Cloud 里实现了 `tryCommitTransaction`、`undoTransaction`。（直接看到：`DataPartStorageOnDiskPacked.cpp:569-613`）
- Packed 能把“包内文件索引”序列化成 `part header`（`serializeAuxiliaryInfo`），别的副本用 `deserializeAuxiliaryInfo` 直接建读取器，不用先读 `data.packed` 的头。用途推断：放进 Keeper 分片记录或元数据提示，减少拉取时读 S3。（函数直接看到 `.cpp:1145-1167`；用途推断）
- Packed 不支持按文件建硬链接（`createHardLinkFrom` 报 `NOT_IMPLEMENTED`，`.cpp:509-511`）；克隆时整包硬链接或整包复制（`cloneCopiesWholeArchive`）。（直接看到）
- Cloud 的宽格式门槛是 1 GiB（公开版 10 MiB）。（直接看到：`MergeTreeSettings.cpp:36-40`）

---

## 九、硬链接和对象共享

- 本地元数据盘的硬链接，就是元数据记录里的 `ref_count`。Keeper 盘的默认模式怎么记硬链接，公开树里没有。（不知道）
- 盘事务有 `incrementBlobRefCount`、`decrementBlobRefCount`，排队后在提交时执行。（直接看到：`DiskObjectStorageTransaction.cpp:160-174`；`IMetadataStorage.h:144-154`）
- `blobs.list` 分片之间共享对象：`_blob_manager/refcount` 下一个对象一个计数节点，只为“被 2 个以上分片共享”的对象建；加一请求接在提交 multi 里。（直接看到：`CurrentMetrics.cpp:463`、`ProfileEvents.cpp:1419`）
- 推断的计数规则：只有一个分片用的对象不建节点；第二个分片借用时建节点；最后一个分片放手时删节点并把对象送进死对象队列。
- `_blob_manager` 放在“每个 Keeper 元数据盘”下，集群共享（指标说明“summed over the server's Keeper-metadata disks”）。推断路径 `<Keeper 前缀>/_blob_manager/refcount/<对象键>`。

---

## 十、删除：表层 outdated → condemned，服务器级 PartsKiller，盘层死对象队列

### 10.1 设计

**第 1 步 outdated（表层）**
- 合并、变更、删分区之后，旧分片从活跃集合移到 Keeper 的 outdated 目录（事件“moved to outdated directory”）。
- 记录格式有“紧凑格式”（`shared_merge_tree_use_outdated_parts_compact_format`，25.9 起默认开，叫 outdated parts v3），为了减轻 Keeper 负担。

**第 2 步确认（表层，`OutdatedPartsQuorumThread`）**
- 少数副本负责确认：每张表最多 `shared_merge_tree_max_replicas_for_parts_deletion` = 10 个副本参与；副本按 rendezvous 哈希分组，每组 `shared_merge_tree_outdated_parts_group_size` = 2 个。
- 负责的副本**用 HTTP 问其它副本**这些分片还有没有人在读，一次最多 `shared_merge_tree_max_outdated_parts_to_process_at_once` = 1000 个。
- 不活跃的副本在 `shared_merge_tree_inactive_replica_cutoff_seconds`（0 表示 2 个 Keeper 会话超时）内仍然挡住删除。
- 确认后移进 condemned 目录（事件“moved to condemned directory”）。
- 可以用 `shared_merge_tree_enable_outdated_parts_check` 关掉检查。

**第 3 步删分片（服务器级 `PartsKillerThread`）**
- 服务器一个线程池，`parts_killer_pool_size` = 128 个线程。
- 每张表每 `parts_kill_delay_period` = 30 秒，加 0～`parts_kill_delay_period_random_add` = 10 秒的随机值，跑一轮。**这是“多久跑一轮”，不是“分片要放多久才删”。** 随机值是为了表很多时不同时打 Keeper。
- 一轮最多取 `parts_killer_max_condemned_parts_per_batch` = 100000 个 condemned 记录。
- 删之前先抢锁（事件 `SharedMergeTreeCondemnedPartsLockConflict`），再查快照锁（第 11 节）。
- 删的方式：**不加载分片**，直接用分片存储删（26.11 的 PR #129752：`MergeTreeDataPartBuilder::getPartStorageForRemoval`，故障点 `smt_parts_killer_pause_before_staging_part_removal`，“staging” 说明删除分阶段）。
- 有“坏的 condemned 记录”计数（`SharedMergeTreeBrokenCondemnedPartsInKeeper`）。
- SMT 不实现 `ActionLocks::Cleanup`，`SYSTEM STOP/START CLEANUP` 对它无效。

**第 4 步删对象（盘层）**
- 分片存储删文件时，盘把对象送进**盘的死对象队列**（`unlinkFile(..., should_remove_objects)`、`submitBlobForRemoval`、`getSubmittedForRemovalBlobs`）。
- 盘的 `BlobKillerThread` 定期 `getBlobsToRemove` → 批量删 S3（一批最多 1000 个，S3 的上限）→ `recordAsRemoved`。队列长时自动加大批次和线程。
- 这个队列属于盘，所有表共用，包括已删的表。队列太长会让写入变慢或失败：`dead_blobs_to_delay_insert` = 10 万、`dead_blobs_to_throw_insert` = 100 万。
- Keeper 盘的 `metadata_background_cleanup.deleted_objects_delay_sec`：推断是“对象进队列后再等多少秒才删”，给还在读的查询留时间。

例子：`all_1_5_1` 在 10:00:00 合并完成，`all_1_1_0`～`all_5_5_0` 进 outdated。10:00:20 负责的副本用 HTTP 问过其它副本，没人在读，移进 condemned。10:00:35 PartsKiller 这一轮删掉 5 个分片的 Keeper 文件节点，60 个对象进死对象队列。BlobKiller 下一轮用一个 S3 批量删除请求删掉它们。

### 10.2 证据

| 事实 | 出处 | 等级 |
|---|---|---|
| 四个服务器设置及说明 | `src/Core/ServerSettings.cpp:1362-1373` | 直接看到 |
| “PartsKillerThread on the server-wide parts_kill_delay_period”，不实现 Cleanup 动作锁 | `tests/queries/0_stateless/02491_part_log_has_table_uuid.sh` 标签理由（`os/local/tests.md:1615`） | 直接看到 |
| outdated/condemned 相关事件、指标 | `src/Common/ProfileEvents.cpp:1380-1392`；`src/Common/CurrentMetrics.cpp:466-468` | 直接看到名字 |
| 确认相关表设置 | `src/Storages/MergeTree/MergeTreeSettings.cpp:1555-1557, 1600-1603, 1609-1612, 1621-1628, 1685-1691` | 直接看到 |
| 系统表 `shared_merge_tree_outdated_parts`、`shared_merge_tree_condemned_parts` | `os/local/git-history.md:1048` | 直接看到（发布说明） |
| 不加载分片、`getPartStorageForRemoval`、staging 故障点 | `os/web/62-github-parts-lifecycle-mutations.md:10-20`（PR #129752，26.11，26.8 里还没有） | 直接看到 |
| 确认失败故障点 `smt_outdated_parts_exception_response` | `src/Common/FailPoint.cpp:148` | 直接看到名字 |
| 盘的死对象队列和 BlobKillerThread | `IMetadataStorage.h:128, 156-160, 327-331`；`src/Disks/DiskObjectStorage/Replication/BlobKillerThread.{h,cpp}`（`.cpp:60, 98, 190, 283-305, 363-372`）；`ProfileEvents.cpp:1032-1039` | 直接看到 |
| 队列属于盘、所有表共用、写入阈值 | `MergeTreeSettings.cpp:990-1015`；`MergeTreeData.cpp:7762` | 直接看到 |
| PartsKiller 删分片时走盘事务、对象进盘队列 | 由上面两组拼起来 | 推断 |
| condemned 记录的删除和 Keeper 文件节点的删除在不在同一个 multi | 公开树里没有 | 不知道 |

---

## 十一、快照分片和 SnapshotCleaner

### 11.1 设计

- `BACKUP ... SETTINGS experimental_lightweight_snapshot = true, id = '<快照名>'`：不复制数据，只记对象键。
- 每个被引用的分片在 `/clickhouse/snapshot/<表 UUID>/<分片名>` 有节点，内容是压缩和未压缩大小；一个分片可以被几个快照同时锁住（`system.snapshot_parts.snapshots_size`）。
- 快照完成后建 `/clickhouse/snapshot/committed/<快照名>`（`system.snapshot_locks`）。
- **删分片前先查有没有快照锁，有就跳过。**
- `SYSTEM UNLOCK SNAPSHOT`、`ALTER TABLE … UNLOCK SNAPSHOT` 释放锁。
- `SnapshotCleanerThread`：每 `snapshot_cleaner_period` = 120 秒，线程池 `snapshot_cleaner_pool_size` = 128；删“快照已释放、表里已不活跃”的分片，并回收已经不存在的快照留下的锁节点（`SharedMergeTreeSnapshotDeadLocksReclaimed`）。

例子：快照 `events_snapshot_1` 锁住 `all_1_1_0`。之后 `all_1_1_0` 被合并、进 condemned。PartsKiller 看到 `/clickhouse/snapshot/<uuid>/all_1_1_0` 有锁，跳过。用户解锁后，SnapshotCleaner 下一轮删掉它。

### 11.2 证据

| 事实 | 出处 | 等级 |
|---|---|---|
| 节点路径、删前查锁、解锁命令、两张系统表 | `os/web/19-docs-snapshot-backup-smt.md:19-200` | 直接看到 |
| 提交节点 `LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH/<id>` | `src/Backups/BackupsWorker.cpp:724-731, 813-819`（常量在闭源 `Backups/BackupsHelper.h`） | 直接看到用法 |
| 清理线程的设置和事件 | `ServerSettings.cpp:1374-1379`；`ProfileEvents.cpp:1420-1426` | 直接看到名字 |
| 快照分片是“表里不活跃但被锁住”的分片，由 SnapshotCleaner 删，不由 PartsKiller 删 | 由设置说明“Period to completely remove snapshot parts”推 | 推断 |
| 锁节点下是不是每个快照一个子节点 | 公开树里没有 | 不知道 |

---

## 十二、升级、兼容开关

| 开关 | 默认 | 作用 | 出处 |
|---|---|---|---|
| `shared_merge_tree_use_blobs_list_for_parts` | false（26.8 新增） | 新分片用 `blobs.list`；老分片仍是每文件节点。推断：两种格式长期并存，读取按分片判断 | `SettingsChangesHistory.cpp:1471` |
| `shared_merge_tree_blobs_list_inline_file_max_bytes` | 0 | 内联门槛 | 同上 `:1472` |
| `shared_merge_tree_use_outdated_parts_compact_format` | true（25.9 起） | outdated 记录 v3 紧凑格式；推断要兼容读老格式 | `MergeTreeSettings.cpp:1609`；`os/local/settings-history.md` |
| `shared_merge_tree_enable_keeper_parts_extra_data` | true | 在 virtual parts 里写额外属性 | `MergeTreeSettings.cpp:2142` |
| `shared_merge_tree_create_per_replica_metadata_nodes` | false | 每副本 `/metadata`、`/columns` 节点，已关以减少 Keeper 数据 | `MergeTreeSettings.cpp:1647`；`os/web/60:237-259` |
| `DiskObjectStorageMetadata` 版本 1～5 | 写 5 | 读老版本 | `DiskObjectStorageMetadata.h:30-35` |
| Keeper 前缀 = 对象键前缀 | — | “Now it has to be preserved” | `MetadataStorageFactory.cpp:169-171` |

---

## 十三、和合并、拉取的接口点（只列和盘有关的）

- 副本“拉取”分片不下载数据，只把主键、校验和读进内存（`system.shared_merge_tree_fetches`），因为文件元数据在共享的 Keeper 盘上已经可见。（直接看到：`os/local/00-index.md` 第 18 条出处）
- 重启时不加载非活动分片。（直接看到：`02482_load_parts_refcounts.sh` 标签理由）
- 稳定性检查：CI 里查日志 “it is lost forever” 来自 `SharedMergeTreePartCheckThread`，有集成测试 `test_shared_merge_tree_lost_blobs_complex_columns`（“Clickhouse does not remove blobs”）。说明“对象丢失”是官方重点检查的错误。（直接看到：`tests/docker_scripts/stress_tests.lib:406-408`；`os/local/tests.md:2283, 2294`）

---

## 十四、不知道的事（必须自己定）

1. Keeper 盘默认模式下，目录、文件节点的确切路径和节点内容。
2. Keeper 盘默认模式下硬链接怎么记（同表变更会硬链接没改的文件）。
3. `blobs.list` 的字节格式、放在哪个节点下（表的分片记录里，还是盘的树里）。
4. `_blob_manager` 下除了 `refcount` 还有什么；死对象队列在 Keeper 里的路径和格式。
5. “进行中的盘事务”记录的样子（`old_transactions_delay_sec` 用到的）。
6. 表放进 `additional_requests` 的请求清单；outdated、condemned 记录的路径和 v3 格式。
7. condemned 记录的删除和盘文件节点的删除是否同一个 multi；PartsKiller 的“staging”具体做什么。
8. 临时目录（`tmp_insert_*`、`tmp_merge_*`）在共享树里怎么防止副本之间撞名。
9. `s3_with_keeper` 盘类型在哪个文件注册。
10. HTTP 确认 outdated 的接口路径和报文。

---

## 十五、我们要实现什么

### 15.1 盘层（官方路径）

| 文件 | 内容 | 依据 |
|---|---|---|
| `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.{h,cpp}` | 真 Keeper 元数据：每文件节点树；事务收集 Keeper 请求，`tryCommit` 拼 multi 并返回 `MetaInKeeperCommitOutcome`；`isTransactional() = true`；`supportsInlineData() = true`；`supportsEmptyFilesWithoutBlobs() = true`；硬链接、`increment/decrementBlobRefCount`、`submitBlobForRemoval`；死对象队列四个函数；`refresh`、缓存、`updateCache*`；后台清理 `metadata_background_cleanup` | 第 2～5、9、10 节 |
| 同目录下拆出的辅助文件（名字我们定） | Keeper 元数据缓存；`_blob_manager`（引用计数、死对象队列）；进行中事务记录和清理 | 官方文件名不知道 |
| 盘类型 `s3_with_keeper` 的注册 | 让两种配置写法都能用 | 第 2 节；注册文件不知道 |
| `DataPartStorageOnDiskFull::tryCommitTransaction/undoTransaction` 的实现 | 照 Packed 的写法 | `DataPartStorageOnDiskFull.h:50-55`、Packed `.cpp:569-613` |
| `IDataPartStorage.h` 四个虚函数 | 第 0 步已加 | 子类 `override` |

### 15.2 表层（闭源路径，我们写）

| 组件 | 做什么 |
|---|---|
| 写入提交 | 用分片存储 `tryCommitTransaction(MetaInKeeperCommitOptions{additional_requests = 表请求})`；按 `additionalOpIdx` 判结果；结果未知时重试，用记忆 ID 判上次是否成功 |
| `blobs.list` 写读（第二步） | `wrapWithMemoryMetadata` 写分片，序列化成 `blobs.list`；共享对象走 `_blob_manager/refcount`；三个 `SharedMergeTreeBlobsList*` 事件 |
| `OutdatedPartsQuorumThread` | outdated 记录、rendezvous 分组、HTTP 确认、不活跃宽限、移进 condemned |
| `PartsKillerThread`（服务器级） | 读四个服务器设置；按表调度、随机延后；抢锁、查快照锁、按分片存储删 |
| `SnapshotCleanerThread`（服务器级） | 读两个服务器设置；快照锁、回收死锁节点 |
| 系统表 | `shared_merge_tree_outdated_parts`、`shared_merge_tree_condemned_parts`、`snapshot_locks`、`snapshot_parts` |
| 指标、事件、故障点 | 用官方已有的名字（`CurrentMetrics.cpp:463-468`、`ProfileEvents.cpp:1380-1426`、`FailPoint.cpp`） |

### 15.3 Keeper 节点（推断的布局，官方名字有出处的标出）

| 节点 | 归谁 | 官方名字出处 |
|---|---|---|
| `<盘 Keeper 前缀>/<盘内路径>` 文件、目录节点 | 盘 | 推断 |
| `<盘 Keeper 前缀>/_blob_manager/refcount/<对象>` | 盘 | `CurrentMetrics.cpp:463` |
| 死对象队列、进行中事务记录 | 盘 | 名字不知道 |
| `<表>/path_on_disk` | 表 | `os/web/60:199` |
| `<表>/` 下 outdated、condemned 目录 | 表 | 事件名“outdated directory”“condemned directory”；具体路径不知道 |
| `/clickhouse/snapshot/<表 UUID>/<分片名>`、`/clickhouse/snapshot/committed/<快照名>` | 服务器 | 官方文档 |

---

## 十六、怎么替换我们现在的设计

| 我们现在 | 官方 | 怎么换 |
|---|---|---|
| 盘元数据在本地文件（`MetadataStorageFromKeeper` 包着 `MetadataStorageFromDisk`），每个副本各一份 | 盘元数据在 Keeper，全部副本一份 | 重写 `MetadataStorageFromKeeper` |
| 表层清单 `/manifests/<part_id>` | 盘的文件节点（默认）或 `blobs.list` | 删掉清单；加载分片改为直接读共享盘 |
| 不复用的 `part_id`、存储身份 `<zk>/storage` | 共享目录 `path_on_disk`，分片按名字放在共享树里；对象键随机 | 删掉 `part_id`；表记 `path_on_disk` |
| 占用 `/pins/<part_id>/<服务>-<会话>` | outdated 用 HTTP 问其它副本；快照用 `/clickhouse/snapshot` 锁 | 删掉 `/pins`；加 HTTP 确认 |
| 我们的 `/outdated`、`/condemned` 和单表清理负责人 | 官方也是 outdated → condemned，但确认靠 HTTP 分组，删除靠服务器级 PartsKiller | 保留两个阶段，换实现；去掉单表负责人 |
| `parts_kill_delay_period` 当“最少放多久” | 它是“多久跑一轮”，另有随机延后、线程池、批量上限 | 改成官方含义；删掉表设置 `shared_merge_tree_parts_kill_delay_seconds` |
| `SharedObjectRemover` 唯一物理删除入口 | 盘的死对象队列 + `BlobKillerThread` | 删掉；对象删除全部交给盘 |
| 盘 `keep_objects_on_remove`（改了 5 个官方文件） | 不存在 | 撤回这些官方文件改动 |
| 本机 `pending` 待定记录判定未提交 | 结果未知时不删对象、重试、记忆 ID；进行中事务记录过期清理 | 删掉本机待定记录 |
| 不内联小文件 | 支持内联 | 打开 `supportsInlineData` |

要注意的代价：默认每文件节点模式下，Keeper 节点数和“分片数 × 文件数”成正比。第一版规模测试在写入段约 9 万个节点；一个 Wide 分片常有 20～50 个文件，节点数可能涨 10 倍以上（推断，没测）。官方正是为此加了 `blobs.list` 模式。

---

## 十七、需要你定的一件事

**先做哪种元数据存法。**

- 推荐：先做**默认的每文件节点模式**。理由：它是官方默认，整个盘接口（目录、改名、硬链接、死对象队列）都建立在它上面；`blobs.list` 是 26.8 才加的可选层，要靠前者的盘才能工作。
- 备选：直接做 `blobs.list` 模式。好处是 Keeper 节点少，和我们现在的清单接近；代价是官方默认关、细节（格式、放哪）全靠猜，而且盘的目录树和死对象队列仍然要做。

先做每文件节点模式，可以吗？
