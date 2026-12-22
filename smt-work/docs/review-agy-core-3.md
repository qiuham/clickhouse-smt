# SharedMergeTree 核心官方设计（第三稿）复审报告（agy）

审阅对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-smt-core-official-design.md`（第三稿，第 17 节为第 2 轮处理表）  
核对基线：`/home/ham/work-clickhouse-smt/ClickHouse-official`（`smt-official`，v26.8.65.19-lts）及 `/home/ham/work-clickhouse-smt/docs/official-sources/`  
说明：只读审查，未改动任何仓库或既有文档。

---

## 一、必须改

### M1. 第 5.1 节建表 multi 漏建第三稿新增的持久父节点（L348 vs L175、L179、L187–188）
- **问题**：第 3.1 节新增了表级持久节点 `virtual_parts`（L175，所有虚拟分片写入都要无版本 `Set` 它）、`mutation_ops`（L179，首次发起变更要在其下 `Create`），以及选举父目录 `parts_update_leaders`（L187）、`merge_coordinator`（L188）；但第 5.1 节第 1 条（L348）的建表 multi 列表漏掉了这 4 个节点。
- **后果**：建表后第一次写入/合并 `Set virtual_parts` 或第一次变更 `Create mutation_ops/<id>` 会直接 `ZNONODE` 失败。
- **改法**：在 5.1 节建表 multi 中补齐 `virtual_parts`、`mutation_ops`、`parts_update_leaders`、`merge_coordinator`（或注明后两项由选举首建）。

### M2. 第 4.3 节 `check_session_valid = true` 与连接池/超时行为不符官方 `ZooKeeper.cpp`（L282–286）
- **核实官方 26.8 源码**：
  1. `src/Common/ZooKeeper/ZooKeeper.cpp:1548-1564`：`initSession()` 写死路径为 `/clickhouse/sessions/<args.zookeeper_name>/<ServerUUID::get()>`，`addCheckSessionOp()` 校验该节点的 `session_node_version`。同一服务器、同一 `zookeeper_name` 下只能有一个活跃会话安全使用 `initSession()`。
  2. `src/Common/ZooKeeper/ZooKeeper.cpp:968-977`：真实 `ZOPERATIONTIMEOUT` 发生时，`multiImpl` 会立即调用 `impl->finalize(...)` 销毁该会话，后续无法继续在该会话上读。
- **问题**：
  1. 26.8 有表设置 `shared_merge_tree_use_zookeeper_connection_pool`（`MTS:1552`，BuzzHouse 随机开启 `src/Client/BuzzHouse/Generator/TableSettings.cpp:593`）。若连接池或盘元数据客户端用同一 `zookeeper_name` 调 `ZooKeeper::create`（执行 `initSession()`），每次新连/重连都会把 `/clickhouse/sessions/default/<ServerUUID>` 版本顶高，把同机其它会话在途的 `check_session_valid = true` 提交全部杀成 `ZSESSIONMOVED`；反之若改用 `createWithoutKillingPreviousSessions`，则断线重连不推进版本，`check_session_valid = true` 对该连接完全失去挡迟到包的作用。第三稿 L283 仅写“会话池里的连接……不一定换会话”掩盖了这个矛盾。
  2. L284 写“会话没换（同一会话，例如超时但会话仍有效）”与 `ZooKeeper.cpp:968-977` 不符：真实超时/断线一定会 `finalize` 换会话，同一会话仍存活只发生在故障注入（如 `smt_insert_fake_hardware_error`）。
- **改法**：
  1. 明确约定：所有带 `check_session_valid = true` 的提交 multi（含表层和盘层 `MetadataStorageFromKeeper`）统一走经过 `initSession()` 的服务器主会话 `Context::getZooKeeper()`；若连接池连接也要承担写入提交，每个池槽位必须使用独立的 `sessions_path` 或槽位后缀（否则连接池只承载读与 watch）。
  2. 修正 L284 表述：真实超时/断线一律 `finalize` 换新会话、由新会话 `initSession()` 完成栅栏；“会话未换且同会话 FIFO 读”仅适用于未触发 `finalize` 的故障注入场景。

### M3. 第 6.2 节 `shared_merge_tree_enable_outdated_parts_check = 0` 推进删除与新查到的官方痕迹冲突（L706）
- 详见下文**第四节（分歧结论）**：本轮新检索到 `os/web/30:108-112, 644-649`（上游 master 官方展开说明）与 26.8 `src/Client/BuzzHouse/Generator/TableSettings.cpp:581`（模糊测试随机设为 `false`）。
- **改法**：设为 `0` 时停止推进 `outdated → condemned`（关闭该后台检查/推进，代价仅是空间暂不回收，对多副本并发读安全），撤回 L706“不发 HTTP 确认直接推进”与“只用于排障”的说法。

---

## 二、建议

### S1. 第 5.6 节 `ReduceBlockingPartsTask` 第 3 步 `Check(parts/<p> cversion)` 会在热点分区饿死，且未区分 `Check`/`CheckStat`（L534）
- 核对源码：`KeeperStorageImpl.cpp:1222, 1278` 中 `cversion` 校验由 `CheckStat`（`makeCheckRequest(..., stat_to_check)`）完成，普通 `Check` 只校数据版本 `version`；且 `KeeperStorageImpl.cpp:374, 629, 745, 929` 对任意子节点的 `Create/Remove/Set` 都会递增父节点 `cversion`。
- 影响：热点分区 `DROP`/`TRUNCATE`/`REPLACE` 后只要还有 `> N` 的持续写入或合并，`parts/<p>.cversion` 就会不断变化，导致删范围 multi 反复 `ZBADVERSION` 饿死。
- 建议：第 1 步先直接从 Keeper 确认无 `<= N` 提交中锁、第 2 步再直接从 Keeper 确认无被覆盖记录/意图/补丁后，已不可能再出现新的 `<= N` 写入（除非 `FORGET` 重建分区）；第 3 步改用 `CheckStat(block_numbers/<p>, czxid)` + `Remove(范围, version)` + 无版本 `Set(parts/<p>)` & `Set(virtual_parts)`，既防 `FORGET` 跨代又不被 `> N` 写入打断。

### S2. 第 5.12 节 `DETACH`/`MOVE` 读来源分区应明写“直接从 Keeper 读”（L643、L648）
- 第 5.6 节（L534）和第 5.7 节（L562）都明确写了“直接从 Keeper 读”，但第 5.12 节 `DETACH`（L643）和 `MOVE`（L648）在取消 `< N` 锁后仅写“读来源分区（含补丁分区）的全部记录和版本”。
- 若实现误读本地或 leader 缓存，会漏掉在 `clearLockedBlockNumbersInPartition` 之前刚提交的 `< N` 分片，随后的 `[0, N]` 删除范围会悄悄吞掉它。建议明写“取消锁完成后**直接从 Keeper** 读来源分区，并在 multi 中一并 `CheckStat(block_numbers/<p>, czxid)`”。

### S3. 第 5.9 节补丁分区删除范围分批写入崩溃留孤儿，及 `FORGET` 顺带清理空补丁分区（L598、L652）
- L598 写多个 `patch-…` 分区放不下时“照 5.6 先取消锁、再分批写”。若先写了原分区 `p` 的范围并删掉 `block-N`、中途崩溃，未写上范围的补丁分区会在 `p` 的范围收尾结束后成为孤儿。建议优先放同一 multi；若必须分批，先写各 `patch-` 分区范围，**最后一批**才写原分区范围并删 `block-N`（或在 `ReduceBlockingPartsTask` 收尾 `p` 时同步清理 `data_version <= N` 的对应补丁分片）。
- 相应地，第 5.12 节 `FORGET PARTITION`（L652）应注明检查对应 `patch-` 分区也无活跃分片并顺带清理其空目录。

### S4. 第 4.6 节 `BlobKillerThread::shutdown` `max_count = 0` 的关机时长风险（L331）
- 接受第三稿按官方源码（`InMemoryRemovalQueue.h:17`、`src/Disks/DiskObjectStorage/Replication/BlobKillerThread.cpp:327`）将 `0` 实现为“不限”。但按第 12.3 节估算，共享盘死队列常态可达 ~9 万对象，单机优雅关机全量抢锁删除可能耗时数分钟，建议在实现说明中注明受分批预算或关机退出信号约束的权衡（未清批次可由集群其它副本接手）。

### S5. 文档校对小错 3 处
1. 第 3.1 节 L186 的加粗说明段插在 Markdown 表格中间，把最后两行（`parts_update_leaders`、`merge_coordinator`）与主表拆断，建议移到表格之后。
2. 第 6.3 节 L716 引用“第 3.2 节的‘删自己的 lock + 删父节点’”，实际位置在第 **3.1** 节（L186）。
3. 第 5.6 节 L536–538 列表编号重复（`5.` → `6.` → `5.`）。

---

## 三、无问题（含第 2 轮 N1–N4 与 BlobKiller 复核）

| 第 2 轮项 | 复核结果 | 说明 |
|---|---|---|
| A2-N1（合并提交改无版本 `Set parts/<p>`） | **已正确解决** | 第 3.4、5.5 节全部通知 `Set parts/<p>`、`Set virtual_parts` 已改为 `version = -1` |
| A2-N2（`DETACH`/`MOVE` 吞并发 `< N` 写入） | **核心已解决** | 已改为先 `clearLockedBlockNumbersInPartition` 再核对每条来源记录版本（仅留 S2 明确直读 Keeper） |
| A2-N3（删带临时 `lock` 父节点 `ZNOTEMPTY`） | **已正确解决** | 第 3.1、4.6、6.3、6.4 节统一为 `CheckStat(lock, ephemeralOwner, czxid)` + `Remove(lock)` + `Remove(parent, version)` |
| A2-N4（`commit()` 未知结果） | **方向成立，留 M2 及 15.3 #1** | 已采用官方 `check_session_valid = true`（需按 M2 修正与连接池/主会话关系）与 `_transactions/<tx_id>` 证明记录；清理竞争与关机处理转入 15.3 #1 |
| BlobKiller 关机返回空（未采纳） | **不采纳理由成立** | 已核对 `InMemoryRemovalQueue.h:17`（`0 means unlimited`）和 `BlobKillerThread.cpp:327`（`executeBlobsCleanup(0, ...)`），照官方源码无误（留 S4） |

其它第三稿新增内容复核均**无问题**：
- 第 15.2 节（Q1 失联超 cutoff 继续读且 `NO_SUCH_KEY` 不可重试、不触发 `lost forever`；Q2 超请求上限 `ZBADARGUMENTS` 不杀会话、指数退避上限 5 分钟、双提示 `max_request_size` 与 `blobs.list`）完全符合官方痕迹。
- 第 5.5 节合并记录 `Set` 后版本、`attempt = T`、0 行产出真实空分片（`MutateTask.cpp:3591-3593`）、`MergeMutateIntention` 析构重读；第 3.4 节 `virtual_parts` 表级通知；第 5.7 节 `mutation_ops` 去重、结构版本按分片元数据版本、KILL 后可截断；第 6.2 节按 `host.mzxid` 区分多次失活、批 zxid 取返回值；第 6.3 节分批删每批核对实例并幂等跳过 `ZNONODE`；第 3.2/4.5 节 `refcount` 2→0 净变化与 `getHardlinkCount`；第 12.3 节容量重算：均经核对成立。

---

## 四、分歧结论（`shared_merge_tree_enable_outdated_parts_check = 0`）

**结论：我撤回第 2 轮的赞同意见，支持“关闭时不推进删除（不移进 `condemned`）”，与 OpenAI 方向一致。**

### 新查到的官方痕迹
第 2 轮仅看到 26.8 树中 5 词简写（`src/Storages/MergeTree/MergeTreeSettings.cpp:1555-1557`：`"Enable outdated parts check. Only available in ClickHouse Cloud"`），按字面推断为“跳过 HTTP 确认直接推进”。本轮彻底检索全部 `ClickHouse-official` 与 `docs/official-sources/` 后，发现两条此前未引用的官方痕迹：

1. **【旁证 / 官方 master 设置说明与文档】`docs/official-sources/web/30-oss-mergetree-settings-shared-merge-tree.md:108-112, 644-649`（摘自上游 `src/Storages/MergeTree/MergeTreeSettings.cpp:2072`）**：
   > `Enables the SharedMergeTree background check that detects data parts which are no longer current and passes them to the parts-update process. Only available in ClickHouse Cloud.`
   - 官方原文说的是开关**后台检测不再当前分片并传递给更新流程的检查本身**，从未表示“跳过跨副本确认并直接删对象”。
   - 佐证：`src/Common/ProfileEvents.cpp:1380-1384` 中 `OutdatedPartsQuorumThread` 的跨副本确认统一叫 **Confirmation**（`SharedMergeTreeOutdatedPartsConfirmation{Request,Invocations,HTTPRequest,HTTPResponse}`），而 `ProfileEvents.cpp:1405-1406` 另有 `SharedMergeTreeHandleOutdatedParts`（`"How many outdated parts to handle in scheduleDataProcessingJob"`）。
2. **【官方 26.8 源码】`src/Client/BuzzHouse/Generator/TableSettings.cpp:581`**：
   ```cpp
   {"shared_merge_tree_enable_outdated_parts_check", trueOrFalseSetting},
   ```
   - 官方 SQL 模糊测试器 BuzzHouse 在建表/改表时会**随机把该项设为 `false`**（与 `shared_merge_tree_disable_merges_and_mutations_assignment`、`shared_merge_tree_enable_automatic_empty_partitions_cleanup` 等安全停后台项并列）。如果设为 `0` 会在多副本并发读时绕过确认直接把分片推进 `condemned` 删 S3 对象，多副本模糊测试会频繁触发 `S3_ERROR`/`NoSuchKey` 失败。

### 落地建议
- `shared_merge_tree_enable_outdated_parts_check = 0` 时，停止推进 `outdated → condemned`（不做该后台检查推进，分片留在 `outdated`，代价仅是暂不回收存储空间，对多副本慢查询 100% 安全）。

---

## 五、第 15.3 节三处“无痕迹”问题检索与结论

### 1. 普通 `commit()` 的 `_transactions/<事务 ID>` 清理竞争与 Keeper 不可用时关机（第 4.3 节）
- **彻底检索结果**：翻遍 26.8 `src/Disks/`、`src/Common/`、`tests/`、`tests/casa_del_dolor/` 及 `docs/official-sources/` 全部文件，**确认无官方痕迹**。仅有两处边界约束：`tests/casa_del_dolor/properties.py:682` 的配置键 `old_transactions_delay_sec`（0..60）和开源 `DiskObjectStorageTransaction.cpp:665-678`（`metadata_transaction->commit` 抛异常必然调用 `undo()` 删已写对象）。
- **推荐结论**：
  1. **清理竞争（最小安全下限 + 判定超窗保护）**：
     - 后台清理对 `_transactions/<tx_id>` 的实际生效延迟取 `effective_delay = max(old_transactions_delay_sec, 2 * keeper_session_timeout)`（与官方 `shared_merge_tree_inactive_replica_cutoff_seconds = 0` 取两个会话超时同源），且本机清理跳过本机仍在判定的活跃 `tx_id`。注意不能用临时节点保护（断线瞬间恰恰最需要证据，临时节点会先消失）。
     - **关键兜底不变式**：提交方记录发起单调时间 `t0`；栅栏后读不到 `_transactions/<tx_id>` **仅当** `now - t0 < effective_delay`（确信清理不可能已删它）才可断定“未提交”并抛异常触发 D 的 `undo()`；若重连耗时本身已超过 `effective_delay`，则不能断定未提交，宁可不 `undo()`（最多漏对象给 `shared-merge-tree-garbage-cleaner`）也绝不删可能已提交的活对象。
  2. **Keeper 不可用时关机**：
     - 不能无限卡死关机（参见 `04740_alter_sync_wait_shutdown_and_cancel.sh` 要求关机/删库不得被等待死锁）。
     - SMT 自身全部走 `tryCommit`，不受普通 `commit()` 影响；只有非 SMT 场景（普通 `MergeTree` 放 `s3_with_keeper` 或单步写盘）走 `commit()`。
     - **不改开源 `DiskObjectStorageTransaction.cpp` 时**：推荐关机收到信号后短等待（如 5–10 秒）即停止重试，采用第三稿方案（不抛出以避免误删活对象，打 `ERROR` 日志记下 `tx_id` 与对象键）——“关机瞬间且 Keeper 全挂时偶发丢一条非 SMT 写入”显著好于“误删活对象永久坏表”或“卡死关机只能 `SIGKILL`”。
     - **可选更优解（若三家同意极小 `#if CLICKHOUSE_CLOUD` 挂接点）**：在 `DiskObjectStorageTransaction.cpp:674` 的 `catch` 中增加 `if (metadata_transaction->canRollbackBlobs()) undo();`，即可同时满足**不卡关机 + 不删活对象 + 正确抛错不谎报成功**。

### 2. 等待语义里的“在副本上可见”判定（第 5.7 节）
- **彻底检索结果**：
  - **已有官方痕迹**：① 纯元数据 `ALTER` + `alter_sync = 2` 看各副本 `replicas/<r>/metadata_version`（`os/web/64:199`：`"blocks until every replica reports the new metadata version"`、`os/web/60:182`）；② `replicas/<r>/mutations_pointer` 只表示装载，不表示执行；③ `mutations_sync/alter_sync/lightweight_deletes_sync = 3` 为 SMT 专有“只等活跃副本”（`Settings.cpp:1002-1022, 5071-5115`）；④ 等待超时与取消参见 RMT `StorageReplicatedMergeTree.cpp:7772-7825`（`replication_wait_for_inactive_replica_timeout`）与 `04740_alter_sync_wait_shutdown_and_cancel.sh`。
  - **确认无官方痕迹**：SMT 中 `mutations_sync`/`alter_sync`（非纯元数据、OPTIMIZE、DROP）`= 2/3` 如何确认远端副本“本地可查询集合可见”，在 26.8 `ProfileEvents`、`InterserverIOEndpoint` 及全部资料中均无对应痕迹。
- **推荐结论**：
  1. **保留第三稿的节点间 HTTP 询问方案**（不往 Keeper 新增每副本分片水位节点，符合 PR #89036 压低 Keeper 节点/写放大的官方方向；纯元数据 `ALTER` 仍走官方 `replicas/<r>/metadata_version` watch，不走 HTTP）。
  2. **补齐不可达与超时规则（对齐 RMT 与 `04740`）**：
     - 活跃副本（`is_active` 存在）：HTTP 不可达/报错时指数退避重试，每次循环检查 `is_active`、查询取消（`checkTimeLimit()`）和表 `shutdown` 状态，超时报 `TIMEOUT_EXCEEDED`/`UNFINISHED`。
     - 失活副本（`is_active` 缺失）：`sync = 3` 直接跳过；`alter_sync = 2` 按 `replication_wait_for_inactive_replica_timeout`（默认 120s，0 不等，负数无限等，超时报 `UNFINISHED`）；`mutations_sync = 2` 照 RMT `StorageReplicatedMergeTree.cpp:820` 记 warning 后跳过（避免单台宕机永久卡死同步变更）。

### 3. 按 `block_numbers/<p>` `czxid` 标记分区实例（第 5.12 节）
- **彻底检索结果**：核查 `MergeTreeData.cpp:8423-8430`、`StorageReplicatedMergeTree.cpp:8458-8476`、`ReplicatedMergeTreeMergePredicate.cpp:285-296`、`02995_forget_partition.sh`、`01586_replicated_mutations_empty_partition.sql`、`MTS:2275-2280` 及全部 `docs/official-sources/`：
  - RMT `forgetPartition` 只检查本地空分片后删 `block_numbers/<p>`，`MergePredicate` 把缺失的 `block_numbers/<p>` 视为无提交中块号跳过；**无官方痕迹**表明 SMT 使用 `czxid` 标记分区实例。
  - 但 SMT 默认开启自动空分区清理（`shared_merge_tree_enable_automatic_empty_partitions_cleanup = true`、`shared_merge_tree_empty_partition_lifetime = 86400`，`MTS:2275-2280`），`block_numbers/<p>` 被删后重建是常规后台路径，比 RMT 更频繁。
- **推荐结论：保留“按 `block_numbers/<p>` `czxid` 标记分区实例”，不建议改为“FORGET 前禁止存在未结束变更”。**
  - **理由**：
    1. **极轻零开销**：`czxid` 是 Keeper 原生 `Stat` 字段，不增加任何 Keeper 节点、不增加任何 RTT，只在记录序列化中多一个 `Int64`，不属于“另搞复杂机制”。
    2. **避免阻塞空分区自动清理**：若改用“有未结束变更就拒绝 FORGET”，只要一条全表 `ALTER DELETE/UPDATE` 在**其它分区**卡住或耗时很长，整张表所有已空 86400 秒的分区都无法清理；而若放行 FORGET 又没有 `czxid`，新写入拿到 `block 0`（`< old_mutation.block_numbers[p]`）会被旧全表 `DELETE` 误杀，构成真实丢数 bug。
    3. **纵深一致**：即使 `FORGET` 已同步收尾删除范围、`DROP` 已同步清去重散列，三处统一带 `czxid` 可在异常重启/延迟重试场景下彻底杜绝跨代误伤。
