# SMT 全项目官方路径审查（第 1 轮，2026-12-20）

## 结论

**必须改：0 条。**

本轮没有发现新的、足以阻塞提交的逻辑漏洞或“明明有官方路径却自造替代机制”的问题。已有登记偏离（无状态 worker、轻量快照、Packed、普通未登记孤儿、后台 CHECK 线程等）本轮不重复列为阻塞；它们仍必须保留在最终报告和发布门禁中。

审查范围：基线 `6e37833a4` 到 `HEAD 66c851b3b` 的 32 个官方原有文件，以及 SMT Keeper 盘、SharedMergeTree、清理程序等新增组件的接口和主流程。没有修改代码、没有编译。

## 一、官方原有文件

### 1. `InterpreterCreateQuery.cpp`

**结论：合适。**

Cloud 块中的引擎转换、`cloud_mode_engine` 0–4、system/internal 排除、Alias 清理、Shared 引擎认领和显式远端盘判定都在既有 CLOUD 挂接范围内。具体转换函数是被剥内容的【推断】，但设置 0–4 有 `Settings.cpp` 直接依据；没有改普通 Replicated 路径。

内联 disk 的未知类型报错而不猜本地/远端，虽然是自定判据，但避免了错误剥掉显式远端盘，属于安全的最小选择。该点不是官方已公开函数，仍应保留【推断】标记。

### 2. `Context.cpp/.h`

**结论：合适。**

连接池、会话 generation、SharedMergeTree server-thread 以及 `shared_ptr` 所有权修复与官方设置/生命周期挂接一致。停机后的线程 getter 返回 `ABORTED` 而非 `LOGICAL_ERROR` 限定在已有 CLOUD 块，且 startup 先持有 shared pointer 再启动表内线程，解决了 shutdown 移除线程后的悬空引用竞态。

### 3. `DataPartStorageOnDiskFull.{h,cpp}`、`IDataPartStorage.h`

**结论：合适。**

`freeze` 是官方虚函数；Cloud override 通过现有 `ClonePartParams.external_transaction` 走 `Backup()` 事务分支，限定 Keeper metadata 盘，commit 后 callback，失败不递归删除共享 shadow。属于利用官方挂接点，不是修改公共 Backup 清理语义。

### 4. `DiskObjectStorageTransaction.cpp`、`IMetadataStorage.h`

**结论：合适。**

inline 阈值在调用方和表级 metadata 阈值中取最大值，Cloud-only 接口最小。M6 的 checksum fallback 已放到正确的 `BackupEntryWithChecksumCalculation` 层，而不是让 `StorageSharedMergeTree::backupData` 强行关闭所有 remote-path checksum 优化，层次正确。

### 5. `InterpreterSystemQuery.cpp`

**结论：合适。**

RESTART REPLICA、SYNC REPLICA、WAIT LOADING PARTS、VirtualParts/ReduceBlockingParts action lock 都通过 Cloud 分派挂接到 SMT 私有实现；没有把 SMT 强行塞入 RMT replication queue。

### 6. `registerStorageMergeTree.cpp`

**结论：合适。**

Shared 八个 MergeTree 变体注册、Replicated/Shared 参数解析和构造分派在 CLOUD 块内完成，官方文件改动是必要的族认领，未复制一套引擎解析器。

### 7. `ReadFromMergeTree.cpp` / `ReadFromMergeTreeAtWorker.*`

**结论：合适，偏离已登记。**

完整 SMT 副本缺 part 时接 `MergeTreeData` Cloud hook，在 FINAL/非 FINAL 官方副本路径按需加载；失败仍为 `NO_SUCH_DATA_PART`。无状态 worker 桩仍未实现，但这是已登记偏离，不应把副本路径按需加载误称为 worker 能力。

### 8. `ReadFromObjectStorageStep.cpp`

**结论：只登记。**

stateless object-storage worker 的序列化/分布式读取仍是 `NOT_IMPLEMENTED`，与已登记无状态 worker 偏离一致。本轮没有证据表明应在 SMT 共享副本路径里自造一套 object-storage worker 协议。

### 9. `Iceberg/Compaction.cpp`

**结论：只登记。**

Cloud compaction 桩明确报 `NOT_IMPLEMENTED`，没有把 Iceberg compaction 错接到 SharedMergeTree merge/intention 协议。是否实现属于单独 Cloud 功能，不是 SMT 核心提交阻塞。

### 10. `MergeTreeData.cpp`、TimeSeries、CollectSets、其他官方小挂接

**结论：合适。**

- `isSMTReadonlySetting` 直接接官方 SharedMergeTree 允许的 granularity 设置；
- `StorageTimeSeries::getInnerStorageIDs` 返回实际 inner tables，符合声明的 Cloud 接口；
- `CollectSets` 对空 storage 做保护，避免 Cloud cast 空指针；
- system tables、Shared Set Join、Object Storage helpers 等改动均为 Cloud 声明/挂接的补回或空指针边界修复。

未发现应改用一个既有官方挂接点、却另造公共行为的改动。

## 二、新增 SMT 组件

### 1. Keeper metadata storage / blob manager

**结论：无新增阻塞。**

核心流程保持了正确的结果未知合同：

- 事务证明、pending copy、dead queue 分层；
- `copyObjects` 先登记；
- commit/abort/reclaim 以记录实例 CAS 互斥；
- unknown 不 undo；
- garbage-cleaner 只入 dead，不直接删 S3；
- BlobKiller 负责真实对象删除。

记录解析有版本、类型、状态、ID、数量和 EOF 校验；服务端 cleanup 与独立程序不共用 `_transactions` 的反向语义。普通 INSERT/MERGE 等未登记孤儿缺口已诚实登记，不能在最终报告说“全部对象闭环”。

**建议（不阻塞）：** 独立 cleaner 的运维参数目前按 Keeper disk path 运行，生产接入时应把目标 Keeper、盘配置/身份和权限核对写进部署门禁，避免误扫同前缀的错误磁盘；这属于运维合同，不是当前代码必改项。

### 2. VirtualParts / PartsUpdater / leader / ReplicaSet

**结论：无新增阻塞。**

这些组件按 SMT 自身逻辑工作：Keeper 虚拟分片视图、leader snapshot、按需加载、分区 instance/czxid、peer metadata hint；没有引入 RMT 的复制日志或副本间对象搬运。版本/实例校验和旧 leader 过滤符合前序专项审查结论。

### 3. Merge intention / coordinator / merge worker

**结论：无新增阻塞。**

合并/变更通过 Keeper intention 认领，方式 A/B 分开，`triggerFast` 只唤醒本地 worker，不伪造跨副本 RPC。OPTIMIZE 的执行期确定未提交重选受 deadline/取消/停机约束，结果未知不重试；来源版本高于本副本时推迟，符合 RMT 规则本质但使用 SMT source records。

### 4. ALTER / mutation / structure version

**结论：无新增阻塞。**

结构版本异步由 PartsUpdater 应用；INSERT 等待使用条件变量和已有 timeout；ALTER barrier 等待释放 `lockForAlter` 后再重取；`wait_cutoff` 适配 SMT 分区独立完成；truncate 对 ZNONODE 保守延后清理。第 21 条使用普通 MergeTree barrier 等待作为官方依据，但没有修改 RMT 公共代码，也保留了 SMT 版本/意图/partition instance 边界。

### 5. partition commands / lightweight updates / CHECK

**结论：无新增阻塞。**

分区命令通过 Keeper records、instance、intention 和共享盘事务发布；Packed 拒绝、普通未实现项均已登记。CHECK 查询复用官方 `getCheckTaskList/checkDataNext` 合同；非只读表先追平共享 part，readonly 表保留本地检查语义。后台 `SharedMergeTreePartCheckThread` 未实现仍是后续线，不能宣称完整 CHECK 对齐。

### 6. backup/restore / FREEZE

**结论：无新增阻塞。**

Backup coordination、可见 part 强引用、mutation backup、restore lock、shared-view 非空检查和公共 ATTACH 发布器均沿 RMT/官方接口接续；FREEZE 走 external transaction 的官方 Backup 分支。inline checksum fallback 放在官方 checksum 选择层，未在 SMT 表层自造备份算法。

### 7. server threads / interserver endpoints / system tables

**结论：无新增阻塞。**

组件名追踪、server-thread shutdown、HTTP endpoint helper、system virtual/outdated/condemned/fetches tables 均已有对应设置、事件、故障点或 RMT 生命周期旁证。组件名审查通过 `enforce_keeper_component_tracking`，不是靠关闭官方检查规避。

## 三、照搬 RMT/MergeTree 的专项判断

### 已正确适配 SMT 的地方

- RMT pull log → SMT `pullVirtualParts`/`updateFromKeeper`；并在发现 SMT collector 必须有本机 part 后改为同步加载；
- RMT queue wait → SMT Keeper intention/virtual parts；
- RMT merge source-version guard → SMT intention source records + czxid/版本 CAS；
- MergeTree barrier ALTER → SMT 释放 ALTER 锁、异步结构应用、wait cutoff；
- RMT `parts_in_progress` → SMT 加 partition instance；跨副本显示暂登记不做；
- RMT CHECK → SMT 非只读先追平、readonly 保留本地检查；
- RMT FREEZE/Backup → SMT external disk transaction，避免共享 shadow 递归清理。

### 仍需在发布报告保留的已知偏离

- `ReadFromMergeTreeAtWorker`/object-storage stateless worker 桩；
- 轻量快照；
- Packed 分片；
- 普通未登记上传孤儿；
- 后台 SharedMergeTreePartCheckThread；
- `parts_in_progress_names` 跨副本为空；
- INSERT 仍等待本副本结构版本；
- 同步 catch-up 不受 STOP FETCHES 的既有偏离。

## 四、最终建议

**必须改：0 条。**

建议但不阻塞：

1. 最终发布报告继续区分“代码/测试通过”和“已登记偏离”；
2. 独立 garbage-cleaner 上线前补 Keeper/盘身份/权限的运维门禁；
3. stateless worker、轻量快照、Packed、后台 CHECK 线程不要因本次核心 SMT 全量通过而从偏离表删除。
