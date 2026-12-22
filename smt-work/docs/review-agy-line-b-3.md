# 乙线设计第三轮外审意见（复审第四稿 / 路线一挂接点方案）

审阅对象：
- [2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)（第四稿）
- [2026-12-16-no-official-changes-audit.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-no-official-changes-audit.md)（路线一审计）

对照源码：
- 当前自研引擎：[StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp)、[registerStorageMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/registerStorageMergeTree.cpp)、[SharedMergeTreeCommit.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeCommit.cpp)
- 官方 ClickHouse 26.8 LTS：[MergeTreeData.h](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeData.h)、[MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeData.cpp)、[DataPartStorageOnDiskFull.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp)、[DataPartStorageOnDiskPacked.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/DataPartStorageOnDiskPacked.cpp)、[Storages/MergeTree/Backup.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/Backup.cpp)、[DiskObjectStorage.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/DiskObjectStorage.cpp)、[DiskObjectStorageTransaction.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp)、[DatabasesCommon.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Databases/DatabasesCommon.cpp)、[DatabaseReplicated.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Databases/DatabaseReplicated.cpp)、[BackupEntriesCollector.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntriesCollector.cpp)、[RestorerFromBackup.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/RestorerFromBackup.cpp)

---

## 总体结论

1. **第 2 轮意见基本解决，挂接点替代方向总体可行**：
   - 经逐一对照源码核实：**所有跨表硬链接路径确实 100% 经过 `IMetadataTransaction::createHardLink`**，放到 `MetadataStorageFromKeeper` 拦截成立；
   - 自己写恢复任务（`restoreDataFromBackup` + protected `loadPartRestoredFromBackup`）与独立 `/replacements` 节点方案都很干净。
2. **改用挂接点与新方案后，仍有 4 个必须改的硬问题**：
   - **M3-1（最严重）**：`RESTORE` 建表防串表兜底（5.2 节）存在两个必踩 bug——`StorageSharedMergeTree` 构造函数拿到的是全局 `Context`，`isUnderRestore()` 恒为 `false`；且“`/metadata` 存在即拒绝”会把**所有多副本 `RESTORE ... ON CLUSTER`**（第二台副本建表）全部打死！
   - **M3-2**：`MetadataStorageFromKeeper` 拒绝未登记目录写（2.3 节）若按文档在“启动时（`startup()`）”登记，共享表自己在**构造函数**调 `initializeDirectoriesAndFormatVersion` 就会把自己拦死；还缺反登记时机与祖先目录放行规则。
   - **M3-3**：`RESTORE` 锁与自写恢复任务（2.2、5.2 节）有三处一致性缺口——`check_not_exists /restore_lock` 必须下沉到 `commitTransaction`（否则 `DROP`/`TRUNCATE`/`DETACH` 不受锁挡）、析构清理必须扫全部 `temp_part_dirs` 且先于 `TemporaryFileOnDisk` 析构执行、首批断连重连后需安全重取 `/restore_lock` `czxid`。
   - **M3-4**：REPLACE 切换计划第 4 步（3.6.2）按整分区 `cversion` 复核，在持续高频写入（块号 `> H`）的分区上会导致切换反复作废**活锁饿死**。

修完以上 4 条后，整份乙线设计即可定稿。

---

## 一、第 2 轮意见处理核对

| 编号 | 结论 | 核实说明 |
|---|---|---|
| M2-1（REPLACE 切换 3 漏洞） | **已修（但新引入 1 处活锁，见 M3-4）** | 3.6.1 改用独立节点 `/replacements/<p>/<标记>`（不动条目格式，旧版绝不卡死）；3.6.2 按分区 `[0, H]` 一次对齐解决连续 REPLACE 空分区；3.6.3 拦住 `addPartToWorkingSet`/`loadMissingParts`/合并/PULL；3.6.4 做成硬门槛 |
| M2-2（BACKUP 单采集者生命周期 + B5 读时校验） | **已修** | 5.1 B2 节点持有者放进 `addPostTask` 闭包至 post 阶段释放；B5 用自定义 `IBackupEntry` 包装类核对打开与读完时的会话（小建议见 S3-2） |
| M2-3（RESTORE 上下文传递与零块/失败清理） | **已修（需补清 3 处一致性细节，见 M3-3）** | 第四稿改用方案 A，覆写 `restoreDataFromBackup` 自写恢复任务（利用 protected `loadPartRestoredFromBackup`），不再依赖无上下文的 `attachRestoredParts` |
| M2-4（`DDLAdjustingForBackupVisitor` 范围与兜底） | **部分解决（新兜底有 2 个硬 bug，见 M3-1）** | 改用 `applyMetadataChangesToCreateQueryForBackup` 覆盖 + `isUnderRestore()` 建表兜底，但兜底实现细节会导致多副本 `RESTORE ON CLUSTER` 全挂且 `isUnderRestore()` 拿错 context |
| S2-1…S2-4 | **全部已采纳** | 2.4 退避、3.2 先删目录再删登记、3.6.2 临界区纯内存与复用占用、2.1 `/backups` 父节点均已补全 |

---

## 二、必须改（第四稿新增/改用挂接点后的新问题）

### M3-1. `RESTORE` 建表防串表兜底（第 5.2 节）有两个硬 bug：`isUnderRestore()` 恒为 `false`，且会直接打死所有多副本 `RESTORE ... ON CLUSTER`

- **证据**：
  1. [registerStorageMergeTree.cpp:544, 1194-1203](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/registerStorageMergeTree.cpp#L544)：`auto context = args.getContext()` 传给 `StorageSharedMergeTree` 构造函数的是**全局 Context**，而不是 `args.getLocalContext()`；
  2. [RestorerFromBackup.cpp:915, 924](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/RestorerFromBackup.cpp#L915-L924)：`setUnderRestore(true)` 设在查询副本 `create_query_context`（即 `args.getLocalContext()`）上；
  3. [RestorerFromBackup.cpp:875](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/RestorerFromBackup.cpp#L875)：`restore_coordination->generateUUIDForTable(*create_table_query)` 为多副本 `RESTORE ... ON CLUSTER`（如 Atomic 库 2 副本）生成**同一个新 UUID `U_new`**，然后各副本分别带 `isUnderRestore() == true` 执行 `CREATE TABLE`！
- **具体触发顺序**：
  1. **Bug A（检查完全失效）**：`StorageSharedMergeTree` 构造函数内若调 `getContext()->isUnderRestore()`，查的是全局 Context，**永远返回 `false`**，5.2 节 498 行的兜底根本不会触发！
  2. **Bug B（修好 Bug A 后，所有多副本 `RESTORE ... ON CLUSTER` 全挂！）**：
     - Atomic 库 2 个服务（R1、R2）执行 `RESTORE TABLE t1 FROM ... ON CLUSTER c`（即使原表用了默认路径 `/clickhouse/tables/{uuid}/{shard}`）。
     - 协调器给 R1、R2 分配了同一个新 UUID `U_new`，两台都展开成 `/clickhouse/tables/U_new/{shard}`，且都带着 `isUnderRestore() == true`。
     - R1 先建好 `/clickhouse/tables/U_new/{shard}/metadata`。
     - 50 ms 后 R2 建表，看到 `/metadata` 已存在且 `isUnderRestore() == true` → 按 5.2 节 498 行**直接报错拒绝建表**！
- **改法**：
  1. 注册工厂在创建 `StorageSharedMergeTree` 时，显式从 `args.getLocalContext()->isUnderRestore()` 读出标志并传入构造函数（不要查全局 `getContext()`）。
  2. 在 Keeper 建表多操作中增加一个持久节点 `/table_uuid`（值为建表时的 `toString(getStorageID().uuid)`）。
  3. 建表时若 `is_under_restore == true` 且目标 Keeper 路径已存在 `/metadata`：
     - 读取 `/table_uuid`；
     - 若 `/table_uuid` 存在且**等于**当前 `getStorageID().uuid` → 说明是**同一次 `RESTORE ... ON CLUSTER` 的另一个副本**（共享协调器生成的同一个 `U_new`），**正常放行加入该表**；
     - 若 `/table_uuid` 不存在（老表）或**不等于**当前 `getStorageID().uuid` → 说明路径撞上了**另一张已存在的表**（包括 `DatabaseReplicated` 未调 `applyMetadataChangesToCreateQueryForBackup` 残留原表 UUID 路径、或原表写死固定路径），**立即报错拒绝**！
  - 注：这样在 Atomic 库、Replicated 库（单副本及 `ON CLUSTER`）、默认路径、含 `{uuid}` 路径、写死固定路径下全部精准生效，零误杀、无需改官方文件。

---

### M3-2. `MetadataStorageFromKeeper` 拦截“未登记目录写”（第 2.3 节）的登记时机写错（会在自己建表/启动时自锁），且缺反登记与祖先目录规则

- **证据**：
  - 设计稿 2.3 节（135 行）：“共享表**启动时**把自己的数据目录登记到这个元数据存储……未登记目录下的建目录、写文件、建元数据文件一律报错”；
  - [StorageSharedMergeTree.cpp:174-177](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp#L174-L177) 与 [MergeTreeData.cpp:547-555](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeData.cpp#L547-L555)：`StorageSharedMergeTree` 在**构造函数**（远早于 `startup()`！）第 177 行就调用 `initializeDirectoriesAndFormatVersion`，立刻在盘上执行 `disk->createDirectories(relative_data_path)`、`disk->createDirectories(relative_data_path / "detached")` 与读写 `format_version.txt`。
- **问题**：
  1. 如果在 `startup()` 才登记，`StorageSharedMergeTree` 自己在 `CREATE TABLE` 和重启 `ATTACH` 的构造函数里就会被 `MetadataStorageFromKeeper` 拒掉。
  2. `createDirectories("store/abc/abc...")` 在递归建目录时会经过祖先目录 `store/`、`store/abc/`；若按前缀机械拒绝未登记目录，递归建表目录也会失败。
  3. 反登记如果早于 `dropAllData()` / `dropIfEmpty()`，删表时清理自身本地目录元数据也会报错。
- **改法**：
  1. **登记时机**：在 `StorageSharedMergeTree` **构造函数**中、`checkTableCanBeShared()` 之后、`initializeDirectoriesAndFormatVersion()` **之前**把规范化的 `relative_data_path` 登记进 `MetadataStorageFromKeeper`。
  2. **反登记时机**：构造失败分支在 `dropIfEmpty()` **之后**反登记；正常删表在 `drop()` 删完本地元数据**之后**（或析构时若已 `drop`）反登记。
  3. **路径白名单规则**：
     - 写文件、`createMetadataFile`、`createDirectory` 必须落在某个已登记表目录之内；
     - `createDirectories(path)` 放行“目标 `path` 等于或位于某已登记目录之内”的整个路径（允许为其创建祖先目录 `store/`、`store/xx/`）；
     - `createHardLink(src, dst)`：经核实（见下方第四节第 1 条），所有跨表硬链接 100% 经过 `IMetadataTransaction::createHardLink`，且我们的共享表本身不用硬链接（`FREEZE` 拒绝、复制按清单、原子库 `BACKUP` 不做硬链接），直接**无条件拒绝或仅限同一已登记表目录内**均可；更推荐在核实本引擎无任何表内硬链接路径后直接**一律拒绝 `createHardLink`**，语义最绝对。

---

### M3-3. `RESTORE` 恢复锁位置与自写恢复任务（2.2、5.2 节）有三处一致性缺口

- **证据**：
  - 设计稿 2.2 节（109 行，写在 `commitNewParts` 规则表中）：“自带前缀加一条 `check_not_exists /restore_lock`……恢复期间别的写入、分区命令都失败”；
  - [SharedMergeTreeCommit.cpp:348-435](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/SharedMergeTree/SharedMergeTreeCommit.cpp#L348-L435)：`DROP PARTITION` / `TRUNCATE` / `DETACH` / `DROP DETACHED` 直接调用 `commitTransaction(TransactionKind::Drop, ...)`，**并不经过 `commitNewParts`**！
  - 设计稿 5.2 节 T1、T2（485–486 行）与第 4–7 步（476–480 行）；[RestorerFromBackup.cpp:170-173, 1136-1155](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/RestorerFromBackup.cpp#L170-L173)（各块拷贝任务在线程池中并发执行）。
- **三处缺口**：
  1. **漏拦 `DROP`/`TRUNCATE`/`DETACH`**：如果 `check_not_exists /restore_lock` 只放在 `commitNewParts`，恢复第 1 批和第 2 批之间另一个服务执行 `TRUNCATE` / `DROP PARTITION` / `DETACH`（走 `commitTransaction(Drop, ...)`）仍能直接成功！
  2. **恢复任务析构清理遗漏半成品目录且有析构顺序陷阱**：多个 `data_restore_tasks` 并发执行 `backup->copyFileToDisk` 写 `tmp_restore_*`。某块拷贝中途抛异常或被取消时，这个块及同批正在拷的其他块都还没调 `addPart()`，但 S3 上已经上传了部分对象！若析构只扫已加载的 `parts` 列表就会漏删这些对象；若等 `TemporaryFileOnDisk` 成员先析构，本地元数据已被清掉、对象键就彻底读不出来了。
  3. **第 1 批断连（`committed_after_connection_loss`）后拿不到 `/restore_lock` 的 `czxid`，以及删锁归属校验**：
     - 第 1 批事务若在网络丢回复后经 `resolveCommit` 判为 `Committed`，`responses` 为空，拿不到刚建的 `/restore_lock` 的 `czxid`，后续第 2 批无法构造 `CHECK_STAT /restore_lock czxid`；
     - 若第 1 批返回 `UNKNOWN_STATUS_OF_INSERT` 且会话恰好没过期，恢复失败清理时绝不能无条件 `remove("/restore_lock", -1)`（防止误删别人新拿的锁），而若确实是本 `restore_uuid` 的锁又不删，则在该会话存活期间整张表会被永久锁死。
- **改法**：
  1. 把 `check_not_exists /restore_lock`（以及 RESTORE 后续批的 `CHECK_STAT /restore_lock czxid`）直接放进 **`commitTransaction`**（对 `kind != MergeAssignment && kind != MergePublication` 生效），覆盖所有写入与分区命令。
  2. 自写的恢复任务 holder 必须在析构函数体里（**早于 `temp_part_dirs` 的 `TemporaryFileOnDisk` 成员析构**），遍历全部已登记且未提交/未移交 `PendingCommit` 的 **`temp_part_dirs`**（包含尚未加载成 `DataPart` 的半成品目录），从磁盘本地元数据读出全部已写对象并调 `SharedObjectRemover::remove`，再让 `temp_part_dirs` 清本地目录。
  3. 单批即可完成的恢复（`<= 100` 块）无需建 `/restore_lock`（只需在唯一一批事务带 `check_not_exists /restore_lock` + `(V, v)` CAS）；多批恢复若第 1 批 `committed_after_connection_loss == true`，通过 `tryGet("/restore_lock", val, &stat)` 确认 `val == restore_uuid && stat.ephemeralOwner == current_session_id` 取回 `czxid`（否则中止）；恢复结束或异常退出时，同样先验 `val == restore_uuid && czxid`（或 `ephemeralOwner`）匹配后再按版本删除 `/restore_lock`。

---

### M3-4. REPLACE 切换计划（3.6.2 第 4 步）用整分区 `cversion` 复核会在持续高频写入下活锁饿死

- **证据**：
  - 设计稿 3.6.2 第 4 步（370 行）：“重新确认会话没变、占用都在、**这个分区的列表没变（记下准备时列分区的 `cversion`）**”；
  - 设计稿 3.6.3（385 行）：“新写入的块编号 `> H`，不受影响”。
- **具体触发顺序（活锁！）**：
  1. 分区 `p` 执行完一次 `REPLACE PARTITION`（`H = 100`），紧接着业务持续以每秒 20 次写入该分区（产生 `all_101_101_0`、`all_102_102_0`…）。
  2. 副本 B 准备 `[0, 100]` 的替换块需要 200 ms（从 S3 读清单/索引）。期间新写入把 `/parts/p` 的 `cversion` 递增了 4 次。
  3. 副本 B 进入 3.6.2 第 4 步，发现 `/parts/p` 的 `cversion` 变了，放弃切换、重新列分区、重新核对并重试。
  4. 只要 `> H` 的持续写入不停，`/parts/p` 的 `cversion` 在每次准备期间都会变，**副本 B 永远无法完成 REPLACE 切换（活锁饿死）**，查询永远停在旧版数据上！
- **改法**：
  - 第 4 步不要用整分区 `cversion` 粗粒度判失效；改为在锁外准备好目标块后，在 `state_mutex` 下直接比对内存里最新的 `common_parts[p]`（只看 `<= H` 的范围，以及是否新增了覆盖 `[0, H]` 的新删除/替换标记）：
    - 只要 `common_parts[p]` 中 `<= H` 的集合（和覆盖 `[0, H]` 的标记）与准备时一致（或者准备的块仍精确覆盖 `[0, H]` 的最新公共集合），即可直接原子切换！
    - 所有 `> H` 的并发写入完全不干扰 `[0, H]` 的切换，彻底消除活锁。

---

## 三、建议

### S3-1. 更新第 12 节 A2-M3 的处理记录以与第四稿一致
- 第 12 节 A2-M3（690 行）和 O2-6（706 行）仍保留了第三稿的表述（“改为给基类加恢复上下文参数和丢弃钩子，官方约 25 行”），与第四稿正文 5.2 T1/T2、8.1、第 14 节（不改官方、自写恢复任务）冲突。建议在表格后加注“第四稿改用自写恢复任务，见第 14 节”，避免实现时误读。

### S3-2. B5 的 `IBackupEntry` 包装类顺手显式处理原生复制路径
- 核查 [BackupEntryWrappedWith.h:32](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntryWrappedWith.h#L32)：ClickHouse 备份如果走 S3→S3 原生拷贝（`isNativeCopyAllowed() == true`），会调用 `getRemotePath()` / `getDisk()` 而可能不调用 `getReadBuffer()`。
- 建议 5.1 B5 的包装类在 `getRemotePath()` 也做一次会话检查，并且为了绝对保证“写完前会话没变”，直接覆盖 `isNativeCopyAllowed()` 返回 `false`（或在确认支持原生拷贝时，在备份写完钩子复检会话），以免原生拷贝路径绕过 B5 的读完会话校验。

### S3-3. `applyMetadataChangesToCreateQueryForBackup` 对齐官方细节
- 覆写 `applyMetadataChangesToCreateQueryForBackup` 时，参照 [DDLAdjustingForBackupVisitor.cpp:57-71](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/DDLAdjustingForBackupVisitor.cpp#L57-L71)：
  1. 去掉默认前两参时必须保留 `((engine_args.size() == 2) || !engine_args[2]->as<ASTLiteral>())` 判断，否则 `SharedGraphiteMergeTree('/default/path', '{replica}', 'graphite_rollup')` 去掉前两参后，若以后解析遇到多参数或其它带字面量第 3 参的语法可能错位（`DDLAdjustingForBackupVisitor.cpp:66` 特意避开了第 3 参是字面量的情况）；
  2. 先 `create_table_query = create_table_query->clone()` 再原地修改 AST，避免污染内存缓存的建表 AST。

---

## 四、无问题（重点核查通过项）

1. **跨表硬链接 100% 经过 `IMetadataTransaction::createHardLink`（核实成立）**：
   - 已逐一核查 [DataPartStorageOnDiskFull.cpp:200-214](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp#L200-L214)、[DataPartStorageOnDiskPacked.cpp:970-972](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/DataPartStorageOnDiskPacked.cpp#L970-L972)、[Storages/MergeTree/Backup.cpp:70-73](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/Backup.cpp#L70-L73)、[DiskObjectStorage.cpp:430-435](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/DiskObjectStorage.cpp#L430-L435) 和 [DiskObjectStorageTransaction.cpp:500-506](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp#L500-L506)：对象存储盘上所有硬链接（含普通 `MergeTree` / `ReplicatedMergeTree` 从共享表 `ATTACH FROM` / `REPLACE` / `MOVE` / `FREEZE`）全部经过 `IMetadataTransaction::createHardLink`。且普通表若在另一块本地盘上从共享表 `ATTACH FROM`，走的是 `freezeRemote` 字节复制，本身安全。
2. **按清单复制 + 先记新键后复制 + 对象守卫（2.3 节）**：完全摆脱 `cloneAndLoadDataPart` 内部提前提交导致的失败残留风险，思路极清晰。
3. **REPLACE 独立节点 `/replacements` + 硬协议门槛（3.6.1、3.6.4）**：彻底避免旧版本因 `SharedPartEntry::parse` 的 `assertEOF` 卡死同步，且门槛原子核对全部已登记副本。
4. **`BACKUP` 单采集者保持到 `post_collecting_task`（5.1 节 B2、B3）**：严格对齐 [BackupEntriesCollector.cpp:168-186](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntriesCollector.cpp#L168-L186) 的全主机采集屏障。
5. **`RESTORE` 判空顺序更正（5.2 节第 3–4 步）**：“屏障 → 读 `(V, v)` → 列分区判空 → 首批用 `(V, v)` CAS”无竞态窗口。
6. **`extractZooKeeperPathFromReplicatedTableDef` 影响面核实（第 13 节 P2）**：经 grep 全 `src/Backups/`，`table_info.replicated_table_zk_path` 仅在 [BackupEntriesCollector.cpp:887-888](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/BackupEntriesCollector.cpp#L887-L888) 的 `if (!storage)` 分支使用，影响面评估准确。

---

## 五、未决问题（Q13、Q14，附 Q12）倾向与理由

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| **Q13** | 变体注册怎么做（第 13 节 P1） | **同意“跟随引擎注册整体决定”；整体上强烈推荐方案乙（作为“补回私有内容”保留在 `registerStorageMergeTree.cpp`）** | ① 依据充分：官方文档/测试确认私有版注册了 8 个 `Shared*` 引擎，而开源 26.8 将解析函数全标 `static` 且删掉了注册分支，属典型“被删私有内容”；② 复制 ~900 行核心解析代码做静态自注册不仅维护漂移风险极高（后续合 26.8 补丁极易漏修），还会人为制造 P2 问题；③ 补回 `registerStorageMergeTree.cpp` 约 40 行极局部、零漂移，且一次性同时解决 P1 和 P2。 |
| **Q14** | `extractZooKeeperPathFromReplicatedTableDef` 不认 `Shared`（第 13 节 P2） | **若 Q13 选方案乙则自动免费解决；若 Q13 选方案甲，同意推荐“接受限制”** | 已核实全 `src/Backups/` 只有 `BackupEntriesCollector.cpp:887-888`（`!storage` 分支）用到它，仅在 `DatabaseReplicated` 下某台副本尚未建出该表时少登记一次 `data_path`，不影响正常采集和单机/常规集群备份。 |
| **Q12**（顺带复核） | `ATTACH FROM` / `REPLACE` / `MOVE` 来源能否是普通 `MergeTree` | **同意推荐：第一版两边都必须是 `Shared*MergeTree`** | 与官方 SMT 行为一致（`local/tests.md:1629, 1948`），且第四稿 2.3 已改为按清单复制（普通 `MergeTree` 没有清单、也没有 pin 保护），强行支持需要单独写一套按本地文件复制加锁的路径，不值得在第一版增加复杂度；从普通表迁移数据走 `BACKUP`/`RESTORE` 或 `INSERT SELECT` 即可。 |
