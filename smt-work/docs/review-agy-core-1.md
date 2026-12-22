# SharedMergeTree 核心设计稿审查报告（review-agy-core-1）

- **审查对象**：`docs/2026-12-16-smt-core-official-design.md`
- **核对依据**：
  - 盘层/表层重建报告：`2026-12-16-official-smt-reconstruction-disk.md`、`2026-12-16-official-smt-reconstruction-table.md`
  - 云组件清单：`2026-12-16-official-cloud-components-inventory.md`
  - 两份偏离审查：`review-openai-official-deviation-1.md`、`review-agy-official-deviation-1.md`
  - 官方源码基线：`/home/ham/work-clickhouse-smt/ClickHouse-official`（`v26.8.65.19-lts` 及 `smt-official` 第 0 步桩）与 `docs/official-sources/`
- **审查方式**：只读核查，逐条抽查官方 `file:line`、设置说明、测试标签与提交/并发状态机，未修改任何源码或原设计稿。

---

## 总结判断

整体架构方向完全贴合官方 SMT 痕迹：盘层 `MetadataStorageFromKeeper` + `BlobKillerThread`、表层“RMT 去日志”虚拟分片 + 每分区从 0 起的 `block_numbers` + `DistributedMergePredicate` + A/B 合并分配 + `OutdatedPartsQuorumThread` + 服务器级 `PartsKillerThread`/`SnapshotCleanerThread` 全部有据可查，且已彻底清掉 v1 与 SRMT 协议残留，两份偏离审查的 `(c)` 项也基本落位。

但经逐条核对官方源码与并发状态机，发现 **8 项必须改**（含 4 处会触发数据丢失或永久卡死的正确性漏洞、2 处官方设置误读、1 处与开源 `DiskObjectStorageTransaction` 接口不兼容、1 组规模瓶颈）和 **6 项建议**，须在进入编码前修完。

---

## 一、必须改

### M1. [正确性 / 开源接口冲突] 第 4.4 节“进行中事务 `_blob_manager/transactions` + 60s 清理”与 `DiskObjectStorageTransaction` 不兼容，且会误杀慢写入/大合并并丢活数据
- **位置**：核心设计 第 4.4 节（L251-263）、第 8 节（L720）、第 14 节 #7。
- **核查依据**：
  - `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:300-421, 688-781`
  - `tests/casa_del_dolor/properties.py:678-683`（`old_transactions_delay_sec` 合法取值为 `0..60`，可为 `0`！）
- **问题**：
  1. **与开源 `DiskObjectStorageTransaction` 接口脱节**：开源盘事务在 `writeFileImpl` 里上传前只调用 `metadata_transaction->generateObjectKeyForPath(path)`，元数据操作在 `finalize` 后排入 `operations_to_execute`（`appliesOperationsEagerly() == false`）；硬件错误重试时 `tryCommit`（L739）直接 `metadata_transaction = metadata_storage->createTransaction()` **丢弃旧的元数据事务对象**（顺带丢掉原 `<tx_id>`）；明确失败走 `undo()`（L765-781）直接删 S3 对象，**根本不通知 `metadata_transaction`** 删 `transactions/<tx_id>`。在不乱改官方 `DiskObjectStorageTransaction.cpp` 的规矩下，第 4.4 节方案落地不了。
  2. **合法慢合并/慢写入必然被误杀甚至丢数据**：大合并或慢写入轻松超过 60 秒（重连重试同理）。若 `transactions/<tx_id>` 从首次上传起满 `old_transactions_delay_sec=60s` 就被清理线程把对象送入死队列并删事务节点，正在上传的大合并会被中途杀掉；更致命的是，设计稿未要求“对象入死队列 + 删事务节点”在同一 Keeper multi 原子互斥——若清理与提交并发交错，**已提交活分片的对象会被 `BlobKillerThread` 删掉**。
  3. **误读 `old_transactions_delay_sec` 语义**：`casa_del_dolor` 可将其设为 `0`，证明官方清的不是“正在上传的在途事务”，而是**已结束/会话已死**的旧事务记录。
- **改法**：
  - 方案 1（若要在盘层自清崩溃孤儿）：事务记录须**绑定会话活跃性**（例如按发起副本会话的临时节点或会话 ID 关联，仅当会话已过期/消失且超过 `old_transactions_delay_sec` 才允许清理），且清理动作必须是单 multi 原子地“`Check` 会话已死 + 删除事务节点 + 对象入死队列”，与提交 multi 删除同一事务节点严格互斥；同时在 `MetadataStorageFromKeeper` 内以事务级共享状态（而非绑死单次 `metadata_transaction` 实例，或在 `generateObjectKeyForPath` / `commit` 侧跟踪）解决重试重建与 `undo()` 同步问题，或核实是否确需在 `DiskObjectStorageTransaction` 加极小官方兼容点。
  - 方案 2（更贴近开源接口）：不在上传前逐笔写 Keeper 事务记录（同时省去每次写入的额外 Keeper 写 RTT），把 `old_transactions_delay_sec` 用于清理已提交/已终止的元数据事务历史，将进程 `SIGKILL` 在上传与提交窗口间的少量孤儿对象明确交由 `shared-merge-tree-garbage-cleaner` 回收。

---

### M2. [正确性 / 永久丢数据] 第 4.5 节 `_blob_manager/refcount` 省略 refcount=1 节点存在“1→0 删除 vs 1→2 硬链接”致命竞态
- **位置**：核心设计 第 4.5 节（L268-272）、第 14 节 #6。
- **问题**：
  - 设计规定“只有一个文件引用时不建 `_blob_manager/refcount/<B>`，第二个文件链接时建节点值为 2，最后一个文件删时入死对象队列”。
  - 考虑文件 F1 独占对象 B（`refcount/<B>` 不存在），此时两个事务并发：
    - **T1（变更/REPLACE/FREEZE 硬链接 F1→F2）**读到 `refcount/<B>` 不存在 → 准备 `Create F2` + `Create refcount/<B> = 2`；
    - **T2（PartsKiller 删 F1）**读到 `refcount/<B>` 不存在 → 准备 `Remove F1` + `Submit B to dead`。
  - 若 T1 先提交（建出 F2 和 `refcount/<B>=2`），T2 再提交时没有校验 `refcount/<B>` 仍不存在，T2 的 `Remove F1` + `Submit B to dead` **仍然成功** → **B 在被活文件 F2 引用时被 `BlobKillerThread` 物理删除，永久丢数据**！
  - 反之若 T2 先提交，T1 若未在 multi 中 `Check(F1, version)`，就会为已入死队列的对象 B 建出硬链接 F2，同样丢数据。
- **改法**：
  1. 硬链接（1→2）multi 必须包含 `Check(src_file, read_version)` + `Create(_blob_manager/refcount/<B>, "2")`；
  2. 删除（1→0）multi 必须包含 **Keeper 不存在栅栏**：在同一个 multi 中对 `refcount/<B>` 执行 `Create(_blob_manager/refcount/<B>, "")` + `Remove(_blob_manager/refcount/<B>)`。若并发硬链接刚建出计数节点，则 `Create` 报 `ZNODEEXISTS` 整笔回滚并重试（重读到 2 后按 2→1 减计数，不再把 B 送进死队列）。

---

### M3. [正确性 / 删在用分片] 第 6.2 节 `OutdatedPartsQuorumThread` HTTP 确认存在三重安全缺口
- **位置**：核心设计 第 6.2 节（L570-580）、第 5.11 节（L513）、第 14 节 #10。
- **问题**：
  1. **被问副本漏判“仍在本地活跃工作集”**：L574 仅写“按本地引用计数回答：分片还被查询、备份、合并来源持有就是‘在用’”。若副本 C 的虚拟分片更新滞后 2 秒、尚未把 P 移出本地 `Active`/`PreActive` 集合，此时恰好没有查询正在读 P，C 误答“不用” → B 立刻把 P 移进 condemned 并由 PartsKiller 删除 → 100ms 后 C 上新 `SELECT` 命中仍在活跃集里的 P → **查询报 S3 404 / “it is lost forever”**！
  2. **1800 秒副本集缓存漏问新加入副本**：L513 副本集缓存刷新周期长达 `[0, 1800s]`。若新副本 C 刚激活并开始读分片，而负责确认的 B 用旧缓存，根本不会向 C 发 HTTP 确认就直接将分片移入 condemned。
  3. **失活时长没有 Keeper 起点**：`replicas/<r>/is_active` 是临时节点，会话过期删除后 Keeper 中不留“失活时刻”。若负责确认的副本刚启动或重连，设计未定义如何计算某不活跃副本是否已超过 `shared_merge_tree_inactive_replica_cutoff_seconds`；若误判为“已超时”，会立刻删掉失会话副本仍在读的分片。
- **改法**：
  1. 明确在用判定不变量：只要分片 P **仍在本地 `Active`/`PreActive` 集合**（或副本尚未完成启动首次同步），或者在 `Outdated` 集合中仍被查询/备份/合并/变更持有（或仍处本地 `old_parts_lifetime` 保护期内，见下 S2），都必须回答“在用”；
  2. `OutdatedPartsQuorumThread` 发 HTTP 确认前读取 `<表>/replicas` 的当前版本与活跃列表，并在 `outdated -> condemned` multi 中加 `Check(<表>/replicas, version)`（若期间有新副本激活触发 `Set replicas`，则 `ZBADVERSION` 重试）；
  3. 明确失活计时规则：内存记录首次观察到某副本 `is_active` 缺失的时间戳；副本刚启动/重连时，对当时已缺失 `is_active` 的副本一律以“本机启动/重连时刻”为起点，至少等满一个 `cutoff` 后才允许跳过。

---

### M4. [官方依据误读 + 正确性缺口] 第 5.6 节误判“阻塞分片”，导致 DROP/REPLACE 删除范围与迟到提交分片的回收逻辑悬空
- **位置**：核心设计 第 5.6 节（L433-438）、第 5.12 节（L524, L538）、第 14 节 #16/#18。
- **核查依据**：
  - `src/Storages/MergeTree/MergeTreeSettings.cpp:1226-1231`：`reduce_blocking_parts_sleep_ms` 原文为：
    > `Minimum time to wait before trying to reduce blocking parts again after no ranges were dropped/replaced.`
  - `src/Core/SettingsChangesHistory.cpp:1684`：`"Now SMT will remove stale blocking parts from ZooKeeper by default"`
  - `src/Common/ProfileEvents.cpp:1404`：`SharedMergeTreeHandleBlockingParts`（`"How many blocking parts to handle in scheduleDataProcessingJob"`）
- **问题**：
  1. **官方含义读反**：官方的 blocking parts 明确指 **`DROP`/`TRUNCATE`/`REPLACE` 产生的删除/替换覆盖范围**（用来挡住早先已拿号但尚未提交的并发插入，并让各副本在 `scheduleDataProcessingJob` 中剔除被覆盖分片），而不是设计稿猜的“领取副本已永久消失的意图”。
  2. **连带产生并发正确性缺口**：当插入 A 在 T0 拿到 `block-5`，`DROP PARTITION` 在 T1 拿到 `block-6` 并提交删除范围 `[0, 6]` 后，T2 插入 A 仍会成功创建 `parts/<p>/<p>_5_5_0`（因为插入 multi 不检查删除范围）。当前设计稿既没有规定谁把迟到提交的 `<p>_5_5_0` 移进 `outdated_parts`，也没有规定何时删除 `[0, 6]` 删除范围（删早了会复活 `<p>_5_5_0`，永不删则永久堵死 `FORGET PARTITION` 和空分区清理）。
- **改法**：
  1. 按官方设置说明重写第 5.6 节：`scheduleDataProcessingJob` 的 `HandleBlockingParts` 根据虚拟分片中的 blocking part（删除/替换范围）剔除被覆盖的本地分片；`ReduceBlockingPartsTask` 按 `reduce_blocking_parts_sleep_ms` 巡检 Keeper：把被范围覆盖的迟到活跃分片移入 `outdated_parts`，确认 `block_numbers/<p>` 中已无 `<= N` 的在途提交块且所有被覆盖分片已移出 `parts/<p>` 后，删掉过时的 blocking part。
  2. `FORGET PARTITION` 与自动空分区清理（第 5.12 节）须同步校验：`block_numbers/<p>` 下无在途锁、`parts/<p>` 下无活跃分片和未清理的 blocking part、且无 outdated/condemned 记录。

---

### M5. [正确性 / Keeper 语义错误] 第 3.4 节与第 5.4 节误认为子节点 `Set` 会更新父分区目录 `Stat`
- **位置**：核心设计 第 3.4 节（L209）、第 5.4 节（L354-357）、第 14 节 #1/#2。
- **核查依据**：`src/Coordination/KeeperStorageImpl.cpp:368-385, 629, 745, 929`。
- **问题**：
  - 在 ZooKeeper 与 ClickHouse Keeper 中，父节点的 `cversion` 与 `pzxid` **只在子节点 Create / Remove / 临时过期时变化**；对子节点执行 `Set`（如第 3.4/5.5 节对 `parts/<p>/<name>` 写 `locked_by`、接管改 `assigned_replica`、或原地改 `state`）**完全不会改变父目录 `parts/<p>` 的 `Stat`，也不会触发 `parts/<p>` 上的 `getChildren` watch**！
  - 因此 L209“每个分区目录的 stat（`cversion`、子节点 `mzxid` 变化）”是不成立的：按分区 `Stat` 缓存会漏掉所有纯 `Set` 变更（如意图接管、加解锁），L357“读前后分区 stat 一致即原子”也会被并发 `Set` 绕过。
- **改法**：
  - 凡是对 `parts/<p>/<child>` 做 `Set`（且不包含子节点 Create/Remove）的 multi，一律在同一 multi 中附带 `Set(parts/<p>, "")` 递增父目录 `version`/`mzxid`（同官方 `activateReplica` 做 `Set(replicas, "")` 的做法）；
  - 分区 stat 缓存键同时比对 `(cversion, pzxid, version, mzxid)`，并在 `parts/<p>` 上同时挂 `get/exists`（data watch）与 `getChildren`（child watch）。

---

### M6. [正确性 / 提交重试与合并边界] 第 5.3 节结果未知重试与第 5.5 节合并提交/接管有四处漏洞
- **位置**：核心设计 第 5.3 节（L314-340）、第 5.5 节（L393-401）、第 14 节 #4/#9/#14。
- **核查依据**：`DataPartStorageOnDiskPacked.cpp:570-613`、`DataPartStorageOnDiskBase.cpp:720-765`、`DiskObjectStorageTransaction.cpp:736-760`、`os/web/34:279-284`。
- **问题**：
  1. **查到 `memo_ids/M` 存在后直接“本地加入分片”不安全**：
     - 断线重连期间，其它副本可能已将本次实际提交成功的分片合并或删除。若本副本盲目将旧分片加入本地活跃工作集，会违反 `MergeTreeData` 无重叠分片不变量（触发 `LOGICAL_ERROR` 或重复读）；必须通过同步虚拟分片收敛（若仍活跃则加入，已被覆盖/删除则只确保可见该覆盖结果即可满足同机读己写）。
     - `DataPartStorageOnDiskPacked::tryCommitTransaction`（L586-593）在返回硬件错误后保留了未提交的 `transaction` 且 `reader == std::nullopt`。确认已提交后既**绝不能调用 `undoTransaction()`**（会删掉已提交的 S3 对象），也不能直接把带未提交事务且无 `reader` 的 `DataPart` 放进工作集，必须释放本地事务对象（不删 S3）并重新初始化 `reader` 或按共享路径重新加载。
  2. **重分新块号复用盘事务时的链式 `rename` 折叠与同会话超时**：
     - 硬件错误重试换新块号 `N'` 时，`DataPartStorageOnDiskBase::rename`（L762-765）会往原 `DiskObjectStorageTransaction::operations_to_execute` 追加第二次 `setLastModified` + `moveDirectory(all_0_0_0, all_1_1_0)`。`MetadataStorageFromKeeperTransaction` 必须用内存叠加态折叠**任意链式 `moveDirectory` + `setLastModified`**（最终只在 Keeper 创建 `all_1_1_0`，绝不触碰 `tmp_*` 或旧名 `all_0_0_0`）。
     - 须明确记忆 ID `M` 在单次 `commitPart` 的所有重试间固定不变；且遇 `ZOPERATIONTIMEOUT`（原会话尚未过期）时，“等新会话”不能干等旧会话自然超时，应强制重建会话或直接用新连接删除旧锁 `block-N` 以立即栅栏掉迟到请求。
  3. **第 5.5 节合并提交与 `ttl_only_drop_parts = 1` 方案自相矛盾**：
     - L395 写提交 multi 对意图节点做 `set parts/<p>/<结果名> = active`，但 L397 允许 `ttl_only_drop_parts = 1` 产出层级加 1 的不同分片名（甚至 0 行空分片）。名称不同时无法原地 `set`，必须改为 `remove <意图名> (带版本)` + `create <实际名>`（空分片则不创建活跃数据分片，视需要转删除记录或仅删来源+进 outdated）；相应地，L398 的“结果未知查结果记录”也须同时检查实际名/意图是否已消失或使用记忆 ID。
  4. **第 5.5 节接管条件在原副本快速重启时永久死锁**：
     - 若领取合并的副本被 `SIGKILL` 后很快用原副本名重启，`is_active` 立刻重建，按“领取副本不在线超过 cutoff”将**永不满足接管条件**，该意图会永久锁住来源分片！
     - 须在意图节点记录领取副本的**会话代次**（如 `is_active` 的 `czxid` / `ephemeralOwner`）；检测到该副本 `is_active` 已换代（重启过），即可立即接管（或由该副本启动时主动清理自己前世残留的意图）。

---

### M7. [官方依据误读] 第 6.2 节将 `shared_merge_tree_max_replicas_for_parts_deletion` 错挂到 `OutdatedPartsQuorumThread`
- **位置**：核心设计 第 6.2 节（L572）、第 7.4 节（L662）。
- **核查依据**：`src/Storages/MergeTree/MergeTreeSettings.cpp:1600-1603`：
  > `Max replicas which will participate in parts deletion (killer thread). Only available in ClickHouse Cloud`
- **问题**：该设置控制的是 **`PartsKillerThread`**（每张表最多 10 个副本参与 condemned 删除，降低 `SharedMergeTreeCondemnedPartsLockConflict`），而非 `OutdatedPartsQuorumThread`（后者由 `shared_merge_tree_outdated_parts_group_size = 2` 按 rendezvous 哈希分组）。
- **改法**：将该设置移回第 6.3 节 `PartsKillerThread` 调度逻辑（按 rendezvous 哈希或排序只让最多 10 个活跃副本参与该表的 condemned 清理）。

---

### M8. [规模与并发] 四处 Keeper 节点/请求量及并发删除瓶颈须在设计期封堵
- **位置**：核心设计 第 3.1 节（L167-168）、第 4.6 节（L278）、第 5.3 节（L344-346）、第 5.12 节（L524）、第 6.3-6.4 节（L586-599）。
- **问题与改法**：
  1. **平铺 `<表>/memo_ids/<ID>` 会在高写入下打爆 Keeper**：100 写/秒 × 1800s = 18 万扁平子节点，`OutdatedPartsQuorumThread` 一次 `getChildren` 即可能超 Keeper 包大小，逐个 `stat` 查过期更会产生数十万次读请求。**改法**：改为按时间分桶（如 5 分钟桶 `memo_ids/<bucket>/<ts>_<id>`），过期直接整桶批量删除且无需 `stat`。
  2. **`DROP PARTITION` / `TRUNCATE` 单 multi 塞入全部分片与去重块超包限，且漏设计 `blocks/` 清理**：大分区含数千分片与上万平铺去重块，全放一个 multi 必超 Keeper 请求上限，且平铺 `blocks/` 无法不扫描全表就筛选单分区去重块。**改法**：`DROP`/`TRUNCATE` 的核心 multi 只写 blocking part（删除范围）+ 删块号锁，其余被覆盖分片与去重块分批异步清理（由 `ReduceBlockingPartsTask` 配合）；同时补齐 `blocks/` 与 `async_blocks/` 按 `replicated_deduplication_window` / `_seconds` / `_for_async_inserts` 裁剪的负责线程（当前设计漏写）。
  3. **被快照锁住的分片滞留 `condemned_parts` 会饿死 `PartsKillerThread`**：若长期快照锁住 10 万个旧分片，每 30 秒 `PartsKillerThread` 拉满 `parts_killer_max_condemned_parts_per_batch=100000` 全跳过，新产生的 condemned 分片彻底饿死；且解锁后 `PartsKiller` 与 `SnapshotCleaner` 存在双删竞争。**改法**：`PartsKiller` 查到某分片存在有效快照锁后，将该分片从 `condemned_parts` 移出（所有权交由 `/clickhouse/snapshot/<uuid>/<part>`），解锁后统一由 `SnapshotCleanerThread` 负责删除，双方彻底解耦。
  4. **`BlobKillerThread` 多副本并发共享 `_blob_manager/dead` 缺锁与部分失败协议**：开源 `BlobKillerThread.cpp:98, 190, 227-233, 327` 在集群每台服务器上并发跑，`getBlobsToRemove` 需对死队列批次做分布式抢锁/租约（对应指标 `BlobKillerThreadLockedBlobs`），`recordAsRemoved` 须支持 S3 部分批次失败时的局部回写，且须妥善处理 `shutdown()` 传入 `max_count = 0`（避免关机时被全集群死队列阻塞数分钟）。

---

## 二、建议

1. **S1. 补齐 `condemned_parts/<名>` 抢锁的崩溃可接管设计（第 6.3 节 L588）**
   - `condemned_parts/<名>` 是持久节点，若仅 `set` 自己名字作为锁，抢锁副本在删除前崩溃会导致该记录永久无人接手。建议同时记录 `lock_holder` 与会话代次/租约时间戳，超时或持有者失活时允许其他副本带版本接管。

2. **S2. 明确 `DROP`/`TRUNCATE` 的 `alter_sync` 等待方式、本地 `old_parts_lifetime` 及 `select_sequential_consistency` 收敛目标**
   - 第 10.1 节 #6 推断 `DROP`/`TRUNCATE` 按 `alter_sync` 等其他副本，但第 3.1 节 Keeper 布局中并无每副本 `parts_pointer`，未说明 `alter_sync = 2/3` 如何判断其他副本已生效；建议明确实现机制（如仅本地同步或复用 HTTP 确认），避免落地时悬空。
   - 官方 `tests/queries/0_stateless/02995_forget_partition.sh:23` 注释明写 `-- Same with old_parts_lifetime for SMT`，建议在第 6.2 节说明本地非活跃分片从内存移除如何尊重 `old_parts_lifetime`。
   - 第 5.13 节 `select_sequential_consistency = 1` 建议明文规定：只等到 Keeper fence 时刻的 **active 分片、变更与补丁** 在本地可见，**不等**进行中的 `future` 合并/变更意图完成。

3. **S3. 保护 `KILL MUTATION` 的版本检查不被失败日志写坏（第 5.7 节 L461）**
   - 若通过提交 multi 里 `check` 变更条目节点版本来感知 `KILL`，则 `latest_fail_reason` 等运行期诊断字段绝不能写回同一节点（存内存或独立子节点），否则某分片一次偶发失败会令其他分片误以为被 `KILL`。

4. **S4. 四处官方细节对齐**
   - **`shared_merge_tree_use_metadata_hints_cache`**（第 5.4/5.10 节）：官方事件 `SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds` 位于 `scheduleDataProcessingJob` 中，说明元数据提示可在按分片拉取时按需向对端请求，不必强绑在 leader 虚拟分片响应里。
   - **`shared_merge_tree_max_suspicious_broken_parts(_bytes)`**（第 5.11 节 L515）：`MergeTreeSettings.cpp:1419-1424` 语义为“坏分片超阈值则拒绝自动 detach”（默认 0 即 1 个坏分片就拒绝并报错），建议按官方原义表述。
   - **`Packed` 分片的跨表操作**（第 5.12 节）：`DataPartStorageOnDiskPacked::createHardLinkFrom` 抛 `NOT_IMPLEMENTED`，跨表硬链接需走整包克隆/硬链接（`cloneCopiesWholeArchive`）。
   - **ALTER 投影与 `system.replicas` 云列**：第 5.7 节表格显式补入 `ADD/DROP/MODIFY/MATERIALIZE/CLEAR PROJECTION`（`04758`）；第 7.2 节提到的 `system.replicas.virtual_parts_last_update_delay_from_last_change` 在开源 `StorageSystemReplicas.cpp` 中不存在，需明确是否按 `#if CLICKHOUSE_CLOUD` 补回该列。

5. **S5. 规模控制与超宽表删除退路（第 1～11 步每文件模式）**
   - 官方在默认每文件模式下依赖 `min_bytes_for_wide_part = 1 GiB`（Cloud 默认）+ **Packed 分片**（小分片仅 ~5 个节点）把 Keeper 节点数压在可控范围；建议第 8/12.3 节明确保留 Packed 规则，并明确“非 leader 副本不挂每分区 Keeper watch（仅最多 6 个 leader 挂 watch）”，防止百副本×千分区 watch 爆炸。
   - 超宽表（如 500+ 列，单分片 1000+ 文件）在 `PartsKiller` 删分片时，单个 multi 塞入所有文件删除 + refcount 操作可能超 Keeper multi 上限；建议留出“文件数超阈值时先删文件树再删 condemned 记录”的分批退路（与官方 26.11 staging 思路一致）。

6. **S6. `FREEZE` 到 `shadow/` 在共享 Keeper 树中的多副本并发隔离（第 5.12 节）**
   - `s3_with_keeper` 盘的 `shadow/` 位于全集群共享树，多副本并发 `FREEZE WITH NAME` 或 `UNFREEZE` 时需确认与 `03612_freeze_partition_parallel_verbose_zookeeper.sh` 的目录命名/冲突语义。

---

## 三、无问题

1. **官方依据核查与文件行号抽查**：绝大部分引用经源码核实完全准确——包括 `RegisterDiskObjectStorage.cpp:73-74, 120`（`s3_with_keeper` 确已在开源注册，比盘层重建报告更准）、`MetadataStorageFactory.cpp:151-177`、`DiskCommitTransactionOptions.h`、`AsyncBlockIDsCache.cpp:63,86,160-163`、`PatchPartsLock.cpp:55,90`、`MergeFromLogEntryTask.cpp:411-413`、`MergeTreeSettings.cpp:3202-3211`、`InterpreterCreateQuery.cpp:904,1918,2737,3710`、`ServerAsynchronousMetrics.cpp:42`、`StorageSystemReplicas.h:23-27`、`ZooKeeperRetries.h:299-301`、`ServerSettings.cpp:1362-1380,2256`、`os/web/60:153-209`、`02438`/`02440`/`02491`/`02995`/`03100_lwu_13`/`03822`/`04150`/`04758` 等（除 M4、M7 两处误读与 S4 微调外均正确）。
2. **去 SRMT 与去 v1 彻底性**：第 9 节与第 13 节干净移除了 v1 的全表 `/block_number`、`/manifests`、`/pins`、`part_id`、`last_commit`、`cleanup_leader`、`SharedObjectRemover` 及 SRMT 协议，无残留影子。
3. **27 处推断的其余 19 处**（#3 去重平铺、#5 紧凑 outdated 方向、#8 暂不做 staging、#11 leader 选举方向、#12 三种拉取挑选、#13 协调者/worker 拉取式 RPC 与故障恢复、#15 `activate` 与 `enable` 关系、#17 SYNC 的 STRICT/PULL、#19 REPLACE 两事务分工、#20 共享 `detached/`、#21 `mutations_pointer`、#22 `flags`、#23 四张系统表列、#24 `blobs.list` 格式、#25 `deleted_objects_delay_sec`、#27 `alter_version` 排序等）：整体合理且贴近官方痕迹。
4. **偏离审查 `(c)` 项覆盖度**：`review-openai-official-deviation-1.md`（简1–简15、1–22）与 `review-agy-official-deviation-1.md`（C-S1–C-S10、C-1–C-11、B-1–B-10）的全部 `(c)` 项均已在第 10 节落到官方做法或合理移交后续线，无遗漏项（具体实现缺口见上述 M4/M6/M8/S2/S4）。
5. **实施路线（第 11 步第 0～13 步）**：以独立可测的 Keeper 盘（第 1 步）打底，A 先于 B（第 4→6 步），清理紧跟合并（第 5 步），测试计划（第 12 步）完整。

---

## 四、第 15 节四个待定问题的审查倾向

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| **1** | 盘元数据先做每文件节点还是直接 `blobs.list` | **赞成推荐：先做每文件节点模式，`blobs.list` 放第 12 步** | 官方 26.8 默认 `shared_merge_tree_use_blobs_list_for_parts = false`；目录树、改名、硬链接、死队列和普通 `MergeTree` 单测都建在每文件模式之上，直接做 `blobs.list` 省不掉盘层基础树。建议第 1 阶段同时配好 Packed 分片与 Cloud 1GiB 宽块阈值控节点数，且先按 M2 修好 `_blob_manager/refcount` 并发协议。 |
| **2** | `ALTER … MODIFY SETTING` 存在哪 | **赞成推荐：照 RMT 存本地建表语句，多副本靠 `DatabaseReplicated` DDL 复制（将来由 Shared Catalog 接管）** | 严格遵循不自造官方无据机制的规矩；`<表>/metadata` 写表设置没有官方痕迹，靠 `isSMTReadonlySetting` + 库级 DDL 复制已满足一致性和官方行为。 |
| **3** | v1 建的表要不要迁移 | **赞成推荐：不迁移，直接重建** | v1 仅用于测试，盘层和表层 Keeper 布局已完全不兼容；写一次性迁移工具无官方对应物且收益为零。只需启动时检测到旧布局（如无 `path_on_disk` 或存在 `/manifests`）明确报错拒绝加载。 |
| **4** | `SYSTEM DROP REPLICA … FROM ZKPATH` 遇到 SMT 路径怎么办 | **赞成推荐：在 SMT 私有代码实现按路径删副本，官方文件仅加 `#if CLICKHOUSE_CLOUD` 极简分派（检 `path_on_disk`）** | `path_on_disk` 是官方 SMT 实证节点（`os/web/60:199`）且 RMT 不存在，能干净去掉第 0 步在官方文件里查自创 `/manifests` 的偏离（审查 21），同时支持运维安全清理死副本（保留禁删本地/活跃副本 + 递增 `replicas` 版本）。 |
