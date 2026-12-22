# 第 5 步（删除链）实施计划审查报告

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-step5-deletion-report.md` 第一节（计划 A–E 及第 36–44 行 8 个待对齐点）。  
依据：设计稿第八稿第 3.1、4.6、6、7.2–7.5、11 节，以及 `ClickHouse-official` 源码、测试与 `docs/official-sources/`。

---

## 一、第 36–44 行 8 个“官方没痕迹”点的逐条结论

### 1. 节点间确认的接口
- **结论**：**不同意（无端点名痕迹，端点键须改用 `<replica_path>`，不能用 `<表 UUID>`）**
- **再查官方痕迹**：
  - 确实无官方 SMT 端点名与报文格式痕迹。
  - 官方痕迹仅有：超时设置 `shared_merge_tree_interserver_http_connection_timeout_ms`（100）、`_timeout_ms`（10000）（`MergeTreeSettings.cpp:1590-1599`）；单次上限 `shared_merge_tree_max_outdated_parts_to_process_at_once`（1000，"Maximum amount of outdated parts leader will try to confirm for removal at one HTTP request"，`MergeTreeSettings.cpp:1621-1624`）；**2 个** HTTP 事件 `SharedMergeTreeOutdatedPartsHTTPRequest` / `SharedMergeTreeOutdatedPartsHTTPResponse`（`ProfileEvents.cpp:1384-1385`；注：计划第 37 行误称“三个 HTTP 事件名”，另两个是 `OutdatedPartsConfirmationRequest` / `ConfirmationInvocations`）。
  - 开源公开机制：`InterserverIOEndpoint` 与 `DataPartsExchange::Service`（`StorageReplicatedMergeTree.cpp:5955-5963`、`DataPartsExchange.cpp:85-88`）使用 **`replica_path`**（`<zookeeper_path>/replicas/<replica_name>`）作为端点标识，配合 `replicas/<r>/host`（`ReplicatedMergeTreeAddress`）。
- **推荐与理由**：
  - **不能用 `<表 UUID>`**：在无 Shared Catalog 场景（包括当前第 2–5 步全部多副本测试，以及两台机器各自 `CREATE TABLE ... ENGINE = SharedMergeTree('/zk/path', 'r1'/'r2')`），两台服务器的本地表 UUID 不同，按发起方本地 UUID 请求对端必然 404；单机挂多副本时按共享 UUID 也会互相覆盖。
  - **改为 `SharedMergeTreeOutdatedParts:<replica_path>`**（如 `SharedMergeTreeOutdatedParts:/zk/path/replicas/s2`），与 `DataPartsExchange` 完全一致，在单机多副本、无 Shared Catalog 多机、Shared Catalog 三种模式下都唯一无冲突。
  - 其余（走 `InterserverIOHandler` 注册、服务器间凭据、请求带 `(name, record_czxid, moved_zxid)`、返回“在用”子集、按 `shared_merge_tree_interserver_http_*` 设超时）**同意**。问自己时可直接调本地判定函数（或走同一路径，但需注意关机注销顺序）。

### 2. 服务器级线程挂在哪里（`PartsKillerThread`、`SnapshotCleanerThread`）
- **结论**：**同意（无启动挂接点痕迹；另找到 `snapshot_cleaner_period = 0` 禁用痕迹，须补清关停生命周期）**
- **再查官方痕迹**：
  - 开源 `programs/server/Server.cpp`、`src/Interpreters/Context.{h,cpp}` 确实无 `PartsKillerThread` / `SnapshotCleanerThread` 启动挂接点；仅在 `src/Core/ServerSettings.cpp:1362-1382` 声明了 7 个设置，在 `CurrentMetrics.cpp:511-513` 声明了 `SharedMergeTreeThreads*`，在 `ProfileEvents.cpp:1386-1392, 1420-1426` 声明了事件。
  - **补充痕迹**：上游 `ServerSettings.cpp:1656`（`docs/official-sources/web/32-oss-server-settings-parts-killer.md:77-79`）说明 `snapshot_cleaner_period = 0` 表示禁用 `SnapshotCleanerThread`（"Replicas whose cleaner is disabled (`snapshot_cleaner_period = 0`) never advertise and are never elected"）。
- **推荐与理由**：
  - 同意不改官方 `Server.cpp`/`Context.cpp`，在项目私有代码中用进程级单例，表启动登记、关停注销；并支持 `snapshot_cleaner_period == 0` 时不运行 SnapshotCleaner。
  - **必须保证关停安全**：不能等到 `atexit` 静态析构才停线程（彼时 `Context`、调度池、Keeper、磁盘已销毁会崩溃）。具体要求：(1) 单表注销（`partialShutdown` / `shutdown`）时先从表集合移除并**同步等待该表在线程池中的所有在途清理任务结束**，再允许表继续销毁，避免悬空指针；(2) 最后一张 SMT 表注销时停掉后台调度任务，后续若再新建表可重新启动。

### 3. `condemned_parts/<名>`、`snapshot_parts/<名>` 的记录内容
- **结论**：**同意（无格式痕迹；建议补一条防误删同名新目录的校验）**
- **再查官方痕迹**：无公开字节/文本格式痕迹。仅有 `CurrentMetrics.cpp:468`（`SharedMergeTreeBrokenCondemnedPartsInKeeper`）证实记录需要解析且损坏时计数跳过；PR #129752（`docs/official-sources/web/62-github-parts-lifecycle-mutations.md:18-20`）证实官方删 condemned 分片时不加载分片对象、直接走分片存储删。
- **推荐与理由**：
  - 同意用 `format version: 1` + `partition` + `source_czxid` + `moved_zxid`（简洁易读，直接满足 `system.shared_merge_tree_condemned_parts` 和坏记录检测）。
  - **强烈建议**：写入/合并时盘目录 `<path_on_disk>/<part_name>` 与虚拟分片记录 `parts/<p>/<part_name>` 是在**同一个 Keeper multi** 里创建的，两者 `czxid` 相同。PartsKiller/SnapshotCleaner 删盘目录前应核对盘目录的 `dir_stat.czxid <= source_czxid`（正常应相等）；若发现 `dir_stat.czxid > source_czxid`（说明 FORGET/空分区清理后同名新分片已重建目录），**绝不能删新目录**，只删掉陈旧的 `condemned_parts`/`snapshot_parts` 记录。

### 4. “不认识的名字”的判断
- **结论**：**不同意（无痕迹；现写法漏掉拉取中分片及已消失/不完整分区，需补齐）**
- **再查官方痕迹**：无公开实现痕迹；设计 6.2 第 3 条要求“被拉取持有”及“虚拟分片未更新到移入点”均须答“在用”。
- **问题与推荐**：
  1. **Stage 1/Stage 2 并发窗口漏保护拉取中分片**：`SharedMergeTreePartsUpdater.h:85` 与 `.cpp:410-439` 允许第一段（更新 `VirtualParts`）在第二段（`loadSharedPartObject`）执行期间并发推进。若仅看 `VirtualParts` 里 `parts/<分区>` 的 `mzxid >= moved_zxid`，当某分片正处于 `loadSharedPartObject`（不在 Active/PreActive/Outdated，只在 `fetches` 中）时，Stage 1 已把 `mzxid` 推过 `moved_zxid`，被问方会误答“不用”，导致正在读 S3/Keeper 元数据的分片被删。
  2. **分区已消失或处于 `incomplete` 未覆盖**：若分区在 `snapshot.incomplete` 中，必须答“在用”；若分区已被 `FORGET`/空分区清理删除而不在 `VirtualParts` 中，直接按“找不到就答在用”会让该分区的 outdated 记录永久滞留。
  - **推荐做法**：
    - 在 `PartsUpdater` 里检查 `fetches`：正在拉取该分片 → 必答“在用”。
    - 为每个分区记录**第二段已本地应用（切换完成）**后的 `(applied_czxid, applied_mzxid)`，并记录最近一次完成完整 listing+catchUp 时覆盖到的 `virtual_parts` 节点 `mzxid`：
      - 分区在 `incomplete` 中 → 答“在用”；
      - 分区存在 → `applied_mzxid >= moved_zxid || applied_czxid > source_czxid` 才答“不用”，否则答“在用”；
      - 分区已不存在 → 本机已完成一轮覆盖 `moved_zxid` 的完整 listing+catchUp 才答“不用”，否则答“在用”。

### 5. 两个 rendezvous 的键
- **结论**：**找到痕迹（PartsKiller 侧）；outdated 组同意，PartsKiller 不同意用本地表 UUID，须改用 `zookeeper_path`**
- **再查官方痕迹**：
  - **找到痕迹**：`docs/official-sources/web/32-oss-server-settings-parts-killer.md:77-78`（上游 `ServerSettings.cpp:1656` `snapshot_cleaner_max_replicas` 说明）原文写明：
    > *"the replicas rank the advertising replicas by a **rendezvous hash of the table and the replica name**, and a replica processes a table only when it is among the top entries"*
  - `MergeTreeSettings.cpp:1625-1628`（`shared_merge_tree_outdated_parts_group_size`）仅说明按 rendezvous 分组，未写键字段。
- **推荐与理由**：
  - **outdated 确认组**：同意用“批节点名 + 副本名”（可将同表的不同批分散到不同副本组）。
  - **PartsKiller 参与者**：与官方“table + replica name”方向一致，但**不能用本地表 UUID**——无 Shared Catalog 时各副本的本地表 UUID 不同，会导致各副本算出不同的哈希排序（可能 0 台参与或多台重复删）。必须改用所有副本完全一致的 **`zookeeper_path` + `replica_name`**（在 Shared Catalog 下 `zookeeper_path` 本身也含共享表 UUID）。

### 6. 分批删除的触发与批大小
- **结论**：**触发条件同意；不同意用 `keeper_multiread_batch_size` 作为删文件批大小（找到官方痕迹：`keeper_multiread_batch_size` 专用于 MultiRead 且默认 10000、可为 0）**
- **再查官方痕迹**：
  - `ZooKeeperImpl.cpp:876-882, 980-998, 1730-1735` 证实超单次请求上限返回 `ZBADARGUMENTS`、会话不断。
  - `src/Core/ServerSettings.cpp:1380-1382` 原文：`keeper_multiread_batch_size`（默认 `10'000`，`0` 禁用分批）说明为 *"Maximum size of batch for MultiRead request to [Zoo]Keeper that support batching. If set to 0, batching is disabled."*——它是 **MultiRead** 批大小，不是删文件 MultiWrite 批大小。
- **推荐与理由**：
  - 若一个宽表分片有 2000 个文件触发了 `ZBADARGUMENTS`，用 10000 当批大小仍然是一整批（2000 个），会继续报 `ZBADARGUMENTS` 失败/死循环；若配置设为 0 还会除零或退化。
  - **推荐**：`keeper_multiread_batch_size` 只用于 B1 的 `MultiRead` 读 `condemned_parts` 节点（为 0 时不分批）。删文件首次仍尝试整分片一个 multi；遇到 `ZBADARGUMENTS` 时，改走分批删除并**动态对半缩减批大小**（例如初始 `min(remaining / 2, 100)`，如单批仍遇 `ZBADARGUMENTS` 则继续减半直到 1）。

### 7. 快照锁
- **结论**：**找到补充痕迹，同意计划写法**
- **再查官方痕迹**：
  - `docs/official-sources/web/19-docs-snapshot-backup-smt.md:157, 183, 198-200` 证实：锁节点路径 `/clickhouse/snapshot/{table_uuid}/{part_name}`（存压缩/未压缩大小）、提交路径 `/clickhouse/snapshot/committed/{snapshot_id}`，且多快照共用锁时直到全部解锁该锁节点才消失（节点存在 ⇔ 至少有一个快照锁定）。
  - 26.8 本地 `ServerSettings.cpp:1374-1379` 仅有 `snapshot_cleaner_period`（默认 120）和 `snapshot_cleaner_pool_size`（默认 128）；上游 master 新增的 `snapshot_cleaner_max_replicas`（`os/web/32:77-79`）在 26.8 中不存在，但 `snapshot_cleaner_period = 0` 表示关闭 cleaner 的语义可一并支持。
- **推荐与理由**：
  - 同意第 5 步只检查 `/clickhouse/snapshot/<uuid>/<名>` 存在与否，不解析内容，死锁回收留给快照线。
  - 测试提醒：在无 Shared Catalog 的双机测试中，回归 3 建表必须显式指定相同的 `UUID '...'`，否则两台副本会检查不同的 `/clickhouse/snapshot/<uuid>/` 路径。

### 8. 本地 outdated 分片从内存里去掉的时机
- **结论**：**同意（有 `02995` 与 `grabOldParts` 痕迹；建议在答“不用”前同锁移出）**
- **再查官方痕迹**：
  - `tests/queries/0_stateless/02995_forget_partition.sh:23-24` 直接注明 `-- Same with old_parts_lifetime for SMT`。
  - `MergeTreeData.cpp:4266-4285`（`grabOldParts`）通过 `isSharedPtrUnique(part)` 和 `time_now - part_remove_time >= old_parts_lifetime` 判定可清理。
- **推荐与理由**：
  - 计划做法与现有 `StorageSharedMergeTree::forgetOldOutdatedParts()` 一致。
  - **细节要求**：既然答“不用”的前提已包含“不在 Active/PreActive + `isSharedPtrUnique(part)` + 已过 `old_parts_lifetime`”，被问方应在**持有 `parts_lock` 确认满足条件后、返回“不用”之前**，直接把该分片从 `Outdated` 集合移出（仅释内存不删共享盘文件），避免返回“不用”后分片仍留在 `Outdated` 中被 `system.parts` 或内部遍历短暂取走指针。

---

## 二、计划 A–E 对照设计稿第 6 节与官方痕迹的核查

1. **B3 与 C 漏写“核对自己的临时锁 `czxid`”**（**违背设计 3.1 与 6.3 第 4 条**）：
   - 计划 B3 写 `additional_requests` = “快照锁不存在 + 核对记录 czxid + 删锁 + 删记录”，C 写“锁不存在 + 删自己的锁 + 删记录”，均漏了 **`CheckStat(lock, -1, lock_czxid)`**（B4 分批里写了“自己的锁”，单批漏了）。若本机丢会话重连、别的副本已建同名新 `lock`，不核 `lock_czxid` 会删掉别人的锁。必须在 B3（有锁转 `snapshot_parts`、无锁删目录）和 C 的每个 multi 中都带上 `CheckStat(lock_path, -1, lock_czxid)`。
   - 另：快照锁不存在校验可直接复用 26.8 公开的 `zkutil::addCheckNotExistsRequest(ops, *zookeeper, lock_path)`（`src/Common/ZooKeeper/ZooKeeper.cpp:2217`）。
2. **B 漏列 `CurrentMetrics::SharedMergeTreeCondemnedPartsInKeeper` 及多表 Gauge 维护**：
   - `src/Common/CurrentMetrics.cpp:466-468` 有三项指标：`SharedMergeTreeOutdatedPartsInKeeper`、`SharedMergeTreeCondemnedPartsInKeeper`、`SharedMergeTreeBrokenCondemnedPartsInKeeper`。计划 B5 漏了 `SharedMergeTreeCondemnedPartsInKeeper`。
   - 这三项都是全服共享的 `CurrentMetric`（gauge），多张表并存时每张表需记录自己上次上报的值并按**差值**更新，且在表 `shutdown()` 时减去自己的计数。
3. **A4/A5 端点注册时序与 HTTP 故障处理**：
   - 副本激活时须在 `activateReplica()` 建 `is_active` **之前**注册 HTTP 端点，避免刚上线瞬间对端查 404；同时发起方遇到**任何** HTTP 失败（超时、连接拒绝、404、非 200、`smt_outdated_parts_exception_response`）都必须保守按“无法确认/不推进”处理，不能跳过该副本。
4. **A6 移进 `condemned_parts/<名>` 撞名 `ZNODEEXISTS`**：
   - 若因重跑或旧分区残留导致某个 `condemned_parts/<名>` 已存在，不应让整个 multi 死循环卡死同批其他已确认分片：可跳过已存在项（待 PartsKiller 清完旧记录再推进）或将同批其余项先推进。
5. **C 的故障点 `after_snapshot_clean_pause` 类型**：
   - `src/Common/FailPoint.cpp:307` 声明为 `PAUSEABLE(after_snapshot_clean_pause)`，须用 `FailPointInjection::pauseFailPoint(FailPoints::after_snapshot_clean_pause)`（而非 `fiu_do_on`）。
6. **D 的官方文件挂接**：
   - 新增 `system.shared_merge_tree_outdated_parts`、`system.shared_merge_tree_condemned_parts` 需在官方文件 `src/Storages/System/attachSystemTables.cpp` 的 `#if CLICKHOUSE_CLOUD` 块中注册（与第 3 步注册 `StorageSystemVirtualParts` 相同，有云版 25.12 changelog `os/web/36:40` 依据）。
7. **E 回归 1 混写了两个场景**：
   - 计划 E 第 30 行写“回归 1：远端长读时关闭确认。s2 长查询持有来源，s1 负责的确认得到‘在用’，不移；查询结束后再移”——前半句说的是关确认（`enable_outdated_parts_check = 0`，对应设计 11 第 2 轮回归“关闭确认时远端长读”），后半句描述的是开确认（`= 1`）的正常长读保护。建议拆成两组明确断言：既测 `= 1` 时长读挡住删除、读完后删，也测 `= 0` 时不推进且远端长读安全。
