# B 线第九稿复核：BACKUP 改用 RMT 协调（2026-12-16）

**结论：可复用官方协调，不需要恢复单一采集者、脚本、令牌或自写读缓冲。正常持有块指针能挡住普通回收，但不能挡住表关闭时主动解除占用。另有两处本地快照边界要补，否则可能成功备出缺数据或混合状态。**

仅审第 19 节及其引用的 5.1、测试 12/13/20。只读核对 `ClickHouse-cloud/src/`，未编译、未跑测试。MT 指 `Storages/MergeTree/MergeTreeData.cpp`，Engine 指 `Storages/StorageSharedMergeTree.cpp`，Sync、Sink、Cleanup 指 `Storages/SharedMergeTree/SharedMergeTree对应名.cpp`。

## 必须改

### 1. B3 漏了会话仍有效，但 DETACH/DROP TABLE 主动释放 pin 的路径

稿:506-507、977、980。A 采集 P 并被分配写入；B 合并或删除 P，已解除自己的占用。A 尚在写长备份时执行 `DETACH TABLE` 或 `DROP TABLE`。`Interpreters/InterpreterDropQuery.cpp:301-305、362-366` 先 `flushAndShutdown`，UUID 库不走后面的独占锁；`Storages/IStorage.h:638-641` 调 `shutdown`，Engine:1036-1050 遍历全部 pin 主动解除，不检查备份项是否还持有 P。B 此时可以将 P 转待删，延迟到期后删除；A 仍连接 Keeper，却可能读失败。普通 RMT 各副本独立存储时，别的服务不会删除 A 的文件。这是共享版额外的可用性差异，不是校验和能解决的。

**改法：**沿用 RMT 的 post 闭包和原始备份项，只额外持有引擎内的备份读取引用，覆盖从取块到实际文件写完。关闭时延迟释放这些块的 pin，直到最后一份备份引用释放；可用官方现有 `wrapBackupEntriesWith` 挂生命周期对象，不改读取逻辑。若首版选择允许并发关表打断备份，必须把它列为共享版额外限制，不能再承诺“会话正常就一直有占用”。加测试：暂停实际文件读取、A 关表、B 回收、A 会话不失效。

### 2. B0/B1 不能只在入口检查一次，需与 REPLACE 共用本地快照门禁

RMT `Storages/StorageReplicatedMergeTree.cpp:11895-11901` 直接 `getVisibleDataPartsVector[InPartitions]`，不经过第五稿之后专门保护的 `getStorageSnapshot`。A 在入口通过 `assertCanRead` 后暂停；REPLACE 已提交新块，移旧中途失败并封表；A 恢复后直接取可见块，可能拿到新块和剩余旧块。编号不交叠，官方协调无法排除旧块。稿:395-404 的“锁内复查损坏标志”也应适用于备份。**改法：**按 `switch_mutex` 共享锁 → 检查损坏和可读状态 → 一次取得所选块的强引用，随后放锁再做 `backupParts` 和协调。不等其它服务、不强制 SYNC。测试在入口检查后暂停并注入移旧失败，预期拒绝或使用已经固定的旧快照。

### 3. 已返回成功的本地 INSERT 也可能没进入任何参与者的上报集合

稿:978-980、511-516 只写了缺表、旧分区和跨表限制。Sink:769-780 在断线后确认提交成功时只调度同步就返回；`:803-828` 本地加入失败也交给后台。若其它服务尚未加载，立即在写入服务或所有这些服务 BACKUP，则 **Keeper 已有 P、客户端已收到成功、所有表都存在，但无人报 P**，协调仍可成功。对照 `Storages/MergeTree/ReplicatedMergeTreeSink.cpp:1022-1026、1061`，RMT 在这些成功分支先提交本地事务。普通未入选写入副本造成的落后是 RMT 也有的限制；这里不同在于连确认成功的写入服务也可能漏报。

**改法：**不改变用户确定的 RMT 协调。至少在已知本地提交尚未应用时拒绝该表备份，提示先 SYNC；或在成功写入路径完成本地对齐再返回。若明确接受纯本地可见集合语义，应把此差异单列，不能把“备份成功”等同于“调用前成功提交的全部数据都已备份”。测试：提交后丢回复、暂停加载、立即备份并恢复核行数。

## 建议

- **同名校验和有条件成立。** 同一 Keeper 集群、路径、表代、正常发布且不可变的同名块应是同一 `part_id`。但协调按 `table_zk_path` 和块名归并，不比较表代或 `part_id`（`Backups/BackupCoordinationReplicatedTables.cpp:156-203`）。备份期间不应删除并同路径重建表。`MT:8981` 实际上报 `part->checksums.getTotalChecksumUInt128()`，其计算为文件名和文件哈希（`MergeTreeDataPartChecksum.cpp:348-360`）；不是 `/manifests` 文本的校验和。Sync:888-912 校验身份、重建元数据，再从块文件加载 `checksums.txt`（`IMergeTreeDataPart.cpp:2197-2224`）。不需要额外改清单格式。发现不同必须整次失败；只有一个服务上报时没有交叉验证，不能把同名检查当作对象全量校验。保留默认 `check_parts`，补同名不一致的失败测试。
- **B5 和测试 12 要写清新旧并集。** A 在 REPLACE 前报 O，B 在之后报 X，O、X 编号不交叠，都会写入备份；恢复可能是两版数据相加。不是只有“落后服务”才会发生，即使两台都及时同步、只因采集时刻跨过切换也会出现。这是与 RMT 一致的取舍。相交但互不包含时协调直接报错（`BackupCoordinationReplicatedTables.cpp:64-89`）。因此不能笼统要求测试 12 一定成功或恢复结果一定对应某个时刻。另一个同类边界是仅选中落后节点时，表已存在也可能缺新块。
- **测试 13 改成条件断言。** 掉会话超过等待时间不必然失败：仍活跃、其它服务仍占用、已重新占用或已读完的对象都可能不被删。应先确保 P 已过期、最后占用消失、实际远端对象已删，再恢复一次未缓存且未完成的读取，验证失败不发布残缺备份。再测另一服务仍占用时能成功。不要按断线时间单独断言成败。

## 无问题

- **正常 GC 路径成立。** `MT:8882-8888、8968-8976` 为 UUID 表把表和块指针绑到文件项，`:4266-4271` 跳过非唯一引用；Cleanup:217-253 仅在本地实际清理后解除对应占用，`:465-473` 删除空占用父节点与转待删同一事务。保持这一引用链时，落后副本上报的旧块与未发布合并的来源都受保护。会话过期后只剩回收策略保护，普通 RMT 独立副本没有这一共享 GC 依赖。
- **分配逻辑正确。** `StorageReplicatedMergeTree.cpp:11962-11984` 把本地 `parts_backup_entries` 移入 post 闭包；`BackupCoordinationReplicatedTables.cpp:282-308` 只从报过该块的服务里选一个。只要照此保留原始条目，不在 post 再按块名重找文件，选中者读的是自己持有的块。`BackupEntriesCollector.cpp:881-889` 的无本地表路径只登记数据路径，不会凭空产生数据。无需恢复前稿的额外选主协议。
