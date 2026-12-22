# 乙线设计第四轮外审意见（复审第五稿）

审阅对象：[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)（第五稿，第 15 节及正文更新）
对照代码（云树 `smt-cloud`）：
- [StorageFactory.h](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageFactory.h)、[StorageFactory.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageFactory.cpp)
- [DatabaseReplicated.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Databases/DatabaseReplicated.cpp)、[DDLWorker.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Interpreters/DDLWorker.cpp)
- [MetadataStorageFromKeeper.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp)
- [ZooKeeper.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Common/ZooKeeper/ZooKeeper.cpp)

---

## 总体结论

**无必须改。**

第 3 轮的 4 条必须改（M3-1…M3-4）和 3 条建议（S3-1…S3-3）全部已正确解决；第 5 稿新增设计（`args.is_restore_from_backup` + `/table_uuid`、`MetadataStorageFromKeeper` 事务代理拦截、恢复锁下沉与自写恢复任务、REPLACE 切换闭包与预提交顺序、BACKUP 持久采集者节点与禁原生直拷）逻辑自洽、与云树实际代码一致，未发现新的正确性或协议漏洞。设计已可定稿进入分批实现。

下方仅附 **3 条实现细节建议**，以及对 **Q14 新推荐**的意见。

---

## 一、第 3 轮必须改核对

| 编号 | 结论 | 核实依据 |
|---|---|---|
| M3-1（`isUnderRestore()` 拿全局 Context + 误杀多副本 `RESTORE ON CLUSTER`） | **已修** | 5.2 节改用官方现成 [StorageFactory.h:65](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageFactory.h#L65) 的 `args.is_restore_from_backup`（已核实 [DatabaseReplicated.cpp:1517](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Databases/DatabaseReplicated.cpp#L1517) 和 [DDLWorker.cpp:591](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Interpreters/DDLWorker.cpp#L591) 的 DDL 回放同样透传 `is_backup_restore`），并新增 `/table_uuid`：相等放行同一次 `RESTORE ON CLUSTER` / Replicated 回放，不等或无节点拒绝串表 |
| M3-2（`MetadataStorageFromKeeper` 登记时机太晚、反登记与祖先目录） | **已修** | 2.3.1 K1–K6：构造内 `checkTableCanBeShared` 后、`initializeDirectoriesAndFormatVersion` 前登记，构造失败在 `dropIfEmpty` 后撤销，删表在本地元数据删完后撤销；`createDirectories` 按路径分量放行祖先目录；`createHardLink` 一律拒绝；已对照云树 [MetadataStorageFromKeeper.cpp:46-49](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp#L46-L49) 已有事务代理骨架 |
| M3-3（恢复锁下沉 `commitTransaction`、析构全目录先读对象、首批断线取锁） | **已修** | 2.2 节明确锁检查放进 `commitTransaction`（按事务种类生成、豁免合并、独立下标判定）；5.2 节 T1–T4 改为自写恢复任务独立管理全部 `temp_part_dirs` 并在 `TemporaryFileOnDisk` 成员析构前读对象交给 `SharedObjectRemover`；单批不建锁，多批首批 `committed_after_connection_loss` 按 `restore_uuid` + `ephemeralOwner` 重核取 `czxid`，`UNKNOWN` 时交待定记录按身份释锁 |
| M3-4（REPLACE 切换按整分区 `cversion` 复核导致持续写入活锁） | **已修** | 3.6.2 第 4 步改为重读计划条目版本 + 在 `state_mutex` 下只比 `[0, H]` 与覆盖标记，放行 `> H` 持续写入；同时补齐跨 `H` 合并闭包、组内后续普通标记延后、先预提交新块再移旧块（`LockMemoryExceptionInThread`）与快速计数 `switch_mutex` |

---

## 二、必须改

**无必须改。**

---

## 三、建议（3 条实现细节提醒）

### S4-1. `MetadataStorageFromKeeper` 两条收紧（2.3.1 节 K2、K3）
1. **同表约束**：K3 中 `moveFile` / `moveDirectory` / `replaceFile` 建议从“源和目标落在**某个**登记目录之内”收紧为“源和目标必须落在**同一个**登记表目录之内”，彻底堵住两张已登记共享表之间跨表移动元数据文件导致对象键串属的可能。
2. **实例句柄反登记**：登记接口返回一个 RAII 句柄（或按唯一 token / 引用计数撤销），避免同一张表在本机 `DETACH TABLE` → 立刻 `ATTACH TABLE`（相同 `relative_data_path`）时，旧实例析构误撤销新实例的目录登记。

### S4-2. `commitTransaction` 中恢复锁检查按请求下标区间判定（2.2 节）
- 核实 [ZooKeeper.cpp:2217](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Common/ZooKeeper/ZooKeeper.cpp#L2217)：`zkutil::addCheckNotExistsRequest` 在 ClickHouse Keeper 协议下发 1 条 `OpNum::CheckNotExists`，但在标准 ZooKeeper 兼容路径下可能展开为多条请求。实现 2.2 节恢复锁失败下标判定和 `num_own_requests` 时，记录区间 `[restore_lock_begin, restore_lock_end)`，不要硬编码 `+ 1`。

### S4-3. REPLACE 切换（3.6.2 节第 4–5 步）内存复核与切换合并在同一持锁区间
- 第 4 步的 Keeper 远端重读在锁外完成；紧接着的“在 `state_mutex` 下核对内存 `[0, H]` 公共集合、会话与占用”和第 5 步的预提交/移旧/提交，实现时务必在**同一次 `switch_mutex`（独占）→ `state_mutex` → `parts_lock` 持锁区间**内连续完成，中间不要释放 `state_mutex`，避免复核与切换之间插入状态变化。

---

## 四、无问题（第五稿新增机制核查通过项）

1. **`args.is_restore_from_backup` + `/table_uuid`（5.2 节）**：已核实云树 `StorageFactory`、`DatabaseReplicated` 与 `DDLWorker` 全链路透传；单机、多副本 `RESTORE ON CLUSTER`、Replicated 库回放、新老表与写死路径场景均覆盖无遗漏。
2. **BACKUP 持久采集者节点 `/backups/<backup_uuid>` + 禁原生直拷（5.1 节 B2、B5–B7）**：持久节点彻底杜绝采集者掉线后二次改选混合快照，清理负责人按 `ctime` 兜底删残留节点；自定义 `IBackupEntry` 屏蔽盘信息与原生拷贝、按字节数复核会话，堵住 `BackupEntryWrappedWith` 转发盘走直拷的绕过路径。
3. **按清单复制“跳过重写文件 + 按最终清单分所有权”（2.3 节第 2–5 步）**：消除了覆写 `metadata_version.txt` / 系统列文件时旧对象键漏删的边界。
4. **REPLACE 切换 `H` 闭包 + 切换组 + 先预提交再移旧 + `switch_mutex`（3.6.2–3.6.3 节）**：锁顺序统一（`switch_mutex` → `state_mutex` → `parts_lock`，快速计数取共享 `switch_mutex`），无死锁、无活锁、回滚安全。

---

## 五、Q14 新推荐意见

**同意第五稿 Q14 的新推荐**（第一版要求 Replicated 库在 `BACKUP` 前先用 `SYSTEM SYNC DATABASE REPLICA` 追齐 DDL，文档写明并补齐三个验收测试）。

理由：
1. 云树 `registerStorageMergeTree.cpp:226-233` 的 `isReplicated()` 已包含 `Shared`，因此第四稿担心的“单个节点缺表少登记 `data_path`”问题**已经自然解决**；
2. 仅剩的“所有参与备份的服务都没建出这张表导致静默空表”场景，开源 26.8 的官方 `ReplicatedMergeTree` 本身也是同样行为，且官方 `BackupCoordination` 没有供存储引擎介入的校验挂接点；在路线一“不在官方文件里打补丁做功能”的约束下，用操作规范（先 `SYSTEM SYNC DATABASE REPLICA`）+ 文档说明 + 三项验收测试兜底是最合理、务实的取舍。
