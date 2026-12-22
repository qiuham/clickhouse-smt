# B 线第四稿复审（第 3 轮，2026-12-16）

**结论：路线一可保留，六个变体可独立推进。硬链接有真实的盘层挂接点，恢复加载函数也确实可复用。但当前构造函数拿不到方案依赖的恢复标志；REPLACE 的回滚、BACKUP 的唯一采集者和 RESTORE 锁还没闭环。**

只读核对第四稿、`2026-12-16-no-official-changes-audit.md` 和 `ClickHouse-cloud` 当前工作树（HEAD `084a63828`，含未提交云分支改动），未编译、未跑测试、未连集群。下文“稿”指第四稿行号；路径相对 `ClickHouse-cloud/src/`。MT = `Storages/MergeTree/MergeTreeData.cpp`，Engine = `Storages/StorageSharedMergeTree.cpp`，Sync、Commit、Partitions 分别是 `Storages/SharedMergeTree/SharedMergeTree{Sync,Commit,Partitions}.cpp`；盘目录为 `Disks/DiskObjectStorage/`。云分支现有补回代码不等于官方原始开源树已经提供该实现。

## 必须改

### 1. 恢复新表不能靠构造函数的 `Context::isUnderRestore()`，也不能见到 `/metadata` 就拒绝

稿:497-499、579、591。`Backups/RestorerFromBackup.cpp:915-935` 确实在创建查询上下文上设了标志。但 `Storages/StorageFactory.cpp:241-256` 区分 `local_context` 与全局 `context`，且断言 `getContext()` 为全局；`Storages/MergeTree/registerStorageMergeTree.cpp:555、1205-1215` 把后者传给引擎。按现有构造路径读不到该次 RESTORE 标志。Replicated 库另有 DDL 回放：`Databases/DatabaseReplicated.cpp:1517、2958-2964`、`Interpreters/DDLWorker.cpp:591`、`Interpreters/executeQuery.cpp:3169` 传播的是 `is_backup_restore`，不是原会话对象。`DatabaseReplicated.cpp:2926-2936` 确实不调备份修改钩子。

另有两个相反的错误：固定路径先读不存在、创建时别人抢先建，普通 `ZNODEEXISTS` 分支可能把新表挂到旧根；反过来，同一次多服务恢复，第一个服务建完后，第二个服务必然看见 `/metadata`。当前 Engine:434-448 甚至在创建成功后主动 `continue`，下一轮由创建者自己走已有表登记分支。

**改法：**在获准补回的 Shared 工厂分支传入现成 `args.is_restore_from_backup`，不改通用解释器，不从全局 Context 推测。创建新逻辑表时，把本次目标表 UUID 与表根在同一 multi 持久绑定；已有根只允许同一恢复目标的后续副本登记，且检查表代和目标身份。不能可靠证明时拒绝固定路径的新建恢复，要求先建独立目标再恢复到已有表。普通 CREATE 加副本、重启 ATTACH、RESTORE 到已存在表分别处理。若连工厂参数也不允许补回，首版收窄为只接受能证明按目标 UUID 隔离的新建路径。验收包括 `structure_only`、Replicated DDL 回放、两服务同时恢复、建根竞争。`applyMetadataChangesToCreateQueryForBackup` 仅是导出便利，不能保护旧备份或 Replicated 库。

### 2. `/restore_lock` 必须由实际提交层检查，并处理首批未知、锁换代和释放

稿:109、332、473-481。先读 `(V,v)` 再判空、首批直接用该对值是正确的。但 `commitNewParts` 不是全部修改入口：`Partitions:366、459` 删除直接调用 `commitTransaction`；合并分配和发布也分别调用它（`SharedMergeTreeMerges.cpp:501`、`SharedMergeTreeMergeTask.cpp:385`）。若只在新块前缀检查，恢复第一批后 TRUNCATE 仍能清掉首批，后续批正常完成。若不分类型在通用前缀检查，则会误挡合并。`Commit:426-439、580-597` 还以固定下标判“副本被摘”，锁冲突不能走这条分支。

**改法：**以事务种类统一生成条件：普通写、DROP/DETACH、DROP DETACHED、REPLACE、MOVE 两端检查无锁；首批原子 create 锁；续批同时校验原锁身份与恢复所有者，按设计明确豁免两类合并。锁释放同样检查原 `czxid`，不能按路径删。首批成功丢回复后，不可在新会话上读取任意同路径锁并采用它；核对 `restore_uuid`、原会话及表代。若 UNKNOWN 后旧请求迟到建锁且会话还活着，pending 恢复必须能按身份收掉这把锁，否则整表可能长期拒写。为此 pending 要带首批恢复身份及释放责任。恢复失败只报已确认批次和未决批次，不自动重发。不要把临时锁当作幂等记录。

### 3. REPLACE 的一次切换仍可能漏块、空读或无法回滚

稿:364-385。按分区合并 O→X→Y 已解决上一轮的正常连续替换例子，但还有三处：

- **跨 H 和后续普通删除。** 例如替换块 11..15，15 与后来 INSERT 的 16 合并成 15..16。若按最大编号筛选，结果不在计划里，却可走普通加载；未发布合并若展开全部来源，16 又可能已在本地。凡 `min_block <= H` 且与计划相交的块都须纳入同一计划，处理覆盖、已加载来源及边界扩张。PULL 不能仅跳过带替换信息的标记：若后面还有普通 DROP、MOVE 或 DETACH 标记，同组标记须一起延后、一并完成，不能普通路径先清旧分区。待切换也须计入 `isWorkingSetComplete`、普通/轻量 SYNC 及 BACKUP 的等待条件，不能从 `missing_parts` 排除后报告完成。
- **只复查父 `cversion` 不够。** 未发布的合并通过 `set` 填 `part_id`，不改父节点子版本（`Coordination/KeeperStorage.cpp:151-162`）。准备阶段应先占用再读清单、物化；复查本次使用的条目版本和来源身份，失败释放本次新增占用、重列，不把读取错误当普通删除。`cversion` 检查应针对 Keeper 而不是只比同步线程自己持有的旧缓存。不要在持续写入时要求全表静止。
- **`MergeTreeData::Transaction` 不会撤销手工移除。** MT:7055-7079 立即改旧块状态及统计；MT:10638-10705 的 rollback 只处理预提交块，MT:10735-10755、10810-10832 仅自动替换被新块覆盖的旧块。新旧编号不重叠，先删旧再加新中途失败，旧块不会自动回来。`Engine:1650` 的 `totalRows` 直接读 MT:7468-7470 原子计数，不取 parts 锁，持两把锁也可能读到中间值。应在引擎内预先完成所有可失败准备，单锁发布并有明确撤销或失败封读重建方案；快速计数同样受切换锁保护或禁用快路径。不要复用会再次取锁的逐块入口。测试切换第 2 块抛错、并发 `count()`、跨 H 合并、PULL 遇后续 DROP。

### 4. BACKUP 的临时选主和 `IBackupEntry` 包装不能兑现 B5/B6

稿:460-465。正常持有到 post 屏障是有效的。但 A 已登记块集合后会话过期，临时选主节点消失；慢主机 B 尚在采集，能重新当选并交另一套集合。A 是空表、它的块被覆盖或协调未分配文件时，没有任何 A 的备份项可替它抛错。即使有文件，`Storages/MergeTree/DataPartStorageOnDiskBase.cpp:501-502` 生成不可变文件项，`Backups/BackupEntryWrappedWith.h:29、36-37` 转发真实磁盘和不可变标志，`Backups/BackupImpl.cpp:1565-1579、1602-1611` 可能直接 `copyFileFromDisk`，也可能因增量或去重根本不读。`Backups/BackupIO_Default.cpp:107-116` 按长度复制也未必触发 EOF。`BackupsWorker.cpp:781-802` 真正写文件在 post 之后。

**改法：**在本次备份协调范围内持久固定唯一采集身份到屏障结束，禁止会话失效后另选快照。post 必须验证本次唯一采集者、表代和原会话，空表也做；若无可靠的全局写完回调，不能承诺“直到 finalize 前任意掉线都失败”。路线一可选择强制走受控读取（不转发可直拷能力，按实际字节核对，不单靠 EOF）并收窄承诺为“采集会话丢失或读取失败不发布不完整备份”。若必须保留原承诺又无挂接点，首版限制并发集群备份，不修改官方写入器补功能。

### 5. 盘层拦截位置可行，但登记时序、同表硬链接和包装层要改

稿:132-138、577-578。已核实普通克隆 `Storages/MergeTree/Backup.cpp:61-73` 走盘或盘事务，Packed 的归档硬链接也走这两条（`DataPartStorageOnDiskPacked.cpp:962-972`）。`DiskObjectStorage.cpp:430-434` → `DiskObjectStorageTransaction.cpp:500-505` → `IMetadataTransaction::createHardLink`。缓存和路径包装也转发（`MetadataStorageFromCacheObjectStorage.cpp:368-370`、`Disks/MetadataStorageWithPathWrapper.h:125-127`）。**在核实的硬链接路径中未见绕过元数据事务。** 但当前云工作树 `MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:47` 直接返回 `local->createTransaction()`，仅靠 `getBlobsToRemove` 为空不会拦链接，须真写事务代理。

- `Engine:174-177` 构造期间已调 MT:521-550 建表目录和 `detached/`，等 `startup()` 才登记就会拒绝自己的建表。需在建目录前登记，构造失败撤销，覆盖 ATTACH、重启、删表及最后一次清理；目录准入按规范化路径组件及表身份，不按字符串前缀。缓存包装返回的是包装对象，直接 `dynamic_cast` 到 Keeper 类不可靠。显式解包支持的包装或拒绝该组合。
- 同一表不同 `part_id` 也不能共享对象。仅检查两端同表并不满足所有权不变式。首版无已证明必要的硬链接时全部拒绝，或只允许同一物理身份内的临时操作。覆盖 `moveFile/moveDirectory/replaceFile` 的源、目标，以及 `createMetadataFile` 接收既有键的路径。`DiskObjectStorageTransaction.cpp:300、448、584` 在生成键时就能触发上传，应在生成键前拒绝未登记目录，不要等提交本地元数据时才发现。若启用事务型 `createDirectories`，已有目录可能不触发写入（`DiskObjectStorage.cpp:453-470`），所以只能承诺拦写，不保证普通表在构造阶段一定报错。
- 跨盘深复制不走硬链接；只要目标生成独立新键就不破坏归属，但**不等于**强制 Q12 的“双向都拒绝”。须把“禁止共享对象”和“拒绝 SQL”分开写。

### 6. 按清单复制仍有被覆写的旧键；恢复任务析构不能凭目录判断私有

稿:124-128、485-491。先复制已有 `metadata_version.txt` 或失效列文件为新键 K1，再补写为 K2；最终清单只有 K2，守卫一旦按“提交成功全部交出”，K1 永久漏掉。补写成功到从目录登记新键之间出错也有空档。`MetadataStorageFromKeeper.cpp:84-92` 明确不会物理删除被替换文件。**改法：**跳过将重写的文件，相关新键在写入前登记；最终按真正发布清单分割所有权，只把清单内的键给 Keeper/pending，剩余私有键单独清理。按清单复制时还要对齐 MT:9187-9199、9231-9233 的事务版本和系统列处理，不能把不适用的源元数据照搬。

T1 说 `attachRestoredParts` 永不调用，T3 却依靠它建立守卫，二者冲突。将守卫放在自有恢复任务内：先登记本次临时目录和对象，持有所有异步任务及目录 guard，等复制全部完成、按原 `min_block` 排序再提交（MT:9050-9082）。每批 Keeper 成功或 pending 接管时，**先**从析构清理集合剔除其目录及对象，再做任何可能失败的本地发布。否则首批成功但目录仍是临时名，第二批失败，析构扫描会删除首批或未知批对象。只允许扫描本次仍独占且确定未提交的目录；零块、任务取消、普通异常、部分成功都要等任务退出再清理。`loadPartRestoredFromBackup` 是 protected（`MergeTreeData.h:1668、1981-1983`），方向可行；它不是恢复任务完成屏障。

## 建议

### 上轮 7 项逐条复核

| 上轮 | 结论 | 依据 |
|---|---|---|
| O2-1 | 部分 | 先读值和版本再判空、首批 CAS 正确；锁要覆盖直接事务及失败收尾，见 2。 |
| O2-2 | 部分 | 自有恢复任务能带上下文；构造上下文、固定路径和多服务建表仍有问题，见 1、6。 |
| O2-3 | 部分 | 连续替换按分区合并正确；基类回滚、快速计数、跨 H、普通标记仍未闭环，见 3。 |
| O2-4 | 部分 | 正常采集屏障正确；失去会话后的二次选举与直拷绕过仍在，见 4。 |
| O2-5 | 基本解决 | 稿:239-245、267-285、400-413 已补预检、未决禁入及改名恢复；下方再补边界。 |
| O2-6 | 部分 | 直接复制先记键正确；被改写的文件、恢复守卫、盘事务代理见 5、6。 |
| O2-7 | 已解决 | 稿:175-177、343-347 收窄到单事务与窗口内相同来源身份，未知不重跑。 |

- 分离对账：`shared_<part_id>` 和 `tmp-materialize_<part_id>` 自身也要先确认归属。MT:9974-9978、10162-10168 的分区枚举会跳过无法解析的别名，补按登记枚举或写明只可按名处理。旧登记的 `dir_name` 若已被外来目录占用，稿:407、412 不能仅凭登记删除；不可读 pending 无法列出“相关 id”时，保守暂停所有可能消费分离记录的操作。明确已有 `/detached` 记录才允许按原身份重建。
- 版本门槛：稿:76 说 `/protocol_version` 起初不存在，:392 直接 `set` 会失败，应首建用 create，之后检查具体节点代和版本。`/replicas` 的 `cversion` 不覆盖子节点内容修改，能力记录须只升不降、与副本代绑定并在门槛事务校验。旧二进制不认门槛，仍需部署层禁止回滚。单独替换节点只防解析错误，不能证明旧代码看见半分区后做的备份或跨表操作安全。`/replacements/<分区>` 也要明确建父节点。
- 固定快照不必等所有合并产出。来源和备份锁内确认身份、会话、待切换状态及完整来源后，可以使用未发布合并的来源。避免等待不存在的未发布结果或无限等新写入。`readPartitionEntries` 是多次读，非 MOVE 操作要在准备结束前验证这份集合至少对应一个真实时刻，不能仅因各块目前可读就认为版本一致。

### Q13、Q14 的倾向

**Q13：跟随整体注册，优先复用已获准的云注册分支，不复制 900 行解析器。** `ClickHouse-cloud` 工作树 `registerStorageMergeTree.cpp:218-247、1204-1216、4728-4739` 已有云条件下的 Shared 前缀、构造和两个名称；这是当前项目的补回，不是官方原始 26.8 已有的证据。`web/04-docs-sharedmergetree.md:22、97` 和 `local/tests.md:266-281` 支持公开名称，不能证明闭源逐行实现。六个变体只补名称并共用解析，记录依据；若构造入口传恢复标志不在获准范围，不夹带功能补丁，按第 1 条收窄范围。

**Q14：不接受“少登记一次无妨”，但当前云工作树无需再改提取函数。** `registerStorageMergeTree.cpp:226-233、371-395` 的 `extractZooKeeperPathFromReplicatedTableDef` 已复用 `isReplicated()`，开启云分支后识别 Shared。`Backups/BackupEntriesCollector.cpp:845-850、881-889` 在本地无 storage 时只登记数据路径；若提取失败，别的服务有块不等于这条恢复路径有数据。即使提取成功，参与备份的主机全都没有本地表对象时也没人调用 `backupData`，引擎钩子无法兜底。先要求 Replicated 数据库 DDL 已追齐、每张表至少一个实际采集者，做不到就拒绝这种备份范围。加三个验收：一个节点缺表、全部所选节点缺表、指定缺表节点对应的 `replica_num_in_backup` 恢复，均不允许静默空表。

## 无问题

- 同一来源快照的 MOVE：来源 `/block_number` CAS、来源登记代、逐条版本退役、目标判定、重试复用仅限确定未提交，原理成立（稿:318-348）。保持 MOVE 两端的恢复锁检查。
- 新键深复制、分离记录单向转过期、未决时不自动重发 SQL、默认空来源 REPLACE 拒绝、分区操作本地等待开关可以保留。
- 常规 UUID 表的备份持有指针、Atomic 库的备份 DDL 虚函数、自写恢复任务复用 protected 加载函数均有实际挂接点。按上面的边界收窄即可，不需要为了这些功能改官方 MT、备份 visitor 或通用备份写入器。
