# 第 11 步（第 2 轮）代码复审意见

- **审查对象**：`ClickHouse-official`（分支 `smt-official`，基于 `cc66fff73` 的未提交改动；21 个修改文件 + 2 个新增文件 `SharedMergeTreePartsUpdateLeader.{h,cpp}`，共 +2198/-260 行）
- **对照文档**：`docs/2026-12-18-step11-leader-report.md`（第五、六节）、`docs/review-agy-step11-code-1.md`、`docs/review-openai-step11-code-1.md`
- **结论**：**不放行**

第 1 轮两家的核心问题大部分已修正到位（leader active generation 核对与双字段 `(czxid, version)`、异常不留僵尸槽位、generation 变更重置 `serving`、`applyLeaderSnapshot` 五元组与 `alter_partition_version` 单调性及缺席证明、回退直读 Keeper、对端拉取改线程局部临时覆盖不污染盘缓存、端点纯内存化、`getFetches` 实际来源、`ReplicaMetricsRegistry` 关停竞态、以及 step3 `STOP` 期间 `scheduleCatchUp` 竞态修复）。但本次复审在**新改动的两处核心路径中各发现 1 处必须改的实质性逻辑/并发缺陷**（改动量都很小，修完即可放行）。

---

## 一、代码逻辑漏洞、边界、并发与异常

### 第 1 轮问题核销情况
- **已修且通过**：
  - agy M1（对端拉取污染盘缓存）：已改 `ScopedFileContentOverrides`（线程局部、仅 `loadSharedPartObject` 装载期生效，盘缓存只存 `updateCache` 的真实 Keeper 记录），发端先 `getCachedFileSize` 再读并设 16MiB/64MiB/10000 上限。
  - agy M3 + openai M1（leader 选举/active generation/僵尸槽位）：已改为 `Generation{czxid, version}`，`findLeader` 与 `verifySelfActive` 双端核对 `is_active` generation，瞬时异常仅会话过期才 `resetState`，`replica_generation`/节点版本变化重置 `serving` 与 `snapshot`，初始直读仅跑 Stage 1（`pullVirtualPartsDirect`），`started` 改原子，`stop()` 先唤醒再 deactivate，复查名额重列 `root`。
  - agy M4 + openai M2（快照单调性、缺席证明、回退）：`VirtualParts::isNewer` 补齐 `mzxid`；`applyLeaderSnapshot` 拒绝旧 `alter_partition_version` 且取 `max`，锁内校验全部缺席分区均在 `confirmed_absent`；follower 全部失败分支计 `PeerNotFound` 并落入 Keeper 直读。
  - agy M6（纯内存端点与 fetch 来源）：hint/fetch 端点只读 `replica_set.getCached()` 与本机 `virtual_parts`；`Fetch.source` 按实际配置记录。
  - agy M7（ReplicaSet 指标关停竞态）：`unregisterMetrics()` 移至 `partialShutdown()` 之后，锁内 `unregistered` 阻断在途 `read()` 回写。
  - 额外修复：step3 `scheduleCatchUp` 在 `update_blocker.isCancelled()` 时直接返回（阻止 `STOP` 期间 `PULL` 被后台第二阶段自动加载为 Active，`force` 同步与 `START` 恢复路径均正常）；step8 第 14 节并发写入量从 60 提至 200 消除测试时序抖动，合理。
- **第 1 轮已修但引入新漏洞（见下方 M1、M2）**：agy M2 + openai M3（会话池）、agy M5（`invalidated_paths` 前缀检查）。

---

### 必须改

#### M1. `StorageSharedMergeTree::getZooKeeperAfterFence()` 提前覆写 `current_zookeeper`，在重新激活前放行无 `is_active`/无 watch/旧缓存的并发写入
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:308-337`（具体 `:319-331`）
- **问题**：
  - 池会话过期后，某提交路径调用 `getZooKeeperAfterFence()`，`Context::getPooledZooKeeper()` 经 `startNewSession()` 建出新会话 `zk2` 并递增 `pooled.generation`。
  - 但 `:321-328` **立即覆写了 `pooled_zookeeper_generation = pooled.generation` 和 `current_zookeeper = pooled.zookeeper`**，随后才异步调用 `restarting_thread.noteSessionLost()`。
  - 在 `restarting_thread` 实际跑完 `partialShutdown()` -> `setReadonly()` -> `dropCache()` -> `activateReplica()` -> `updateFromKeeper(true)` 之前：
    1. 表仍是 `is_readonly == false`，但此时 `current_zookeeper` 已经变成可用的新会话 `zk2`，而 `is_active` 已随旧会话消失、所有 watch 均已丢失、`applied_alter_partition_version` 与盘元数据缓存均停留在旧会话状态；
    2. 任意并发 `INSERT`/`UPDATE`/`DROP`/`ALTER`/合并调用 `storage.getZooKeeper()` 都会直接拿到活的 `zk2` 并继续向 Keeper 写入/发布，完全绕过了只读保护与重连同步栅栏（对比 `:336` 非池路径：`getZooKeeperAfterFence()` 只返回 `getContext()->getZooKeeper()` 给调用方做结果判定，**绝不覆写 `current_zookeeper`**，直到 `RestartingThread::runImpl()` 走完 `partialShutdown()` 后再在 `setZooKeeper()` 切会话）。
- **改法**：
  - 删除 `getZooKeeperAfterFence()` 中 `:323`（写 `pooled_zookeeper_generation`）和 `:325-328`（写 `current_zookeeper`）：仅在锁下读取 `pooled_zookeeper_generation` 判断 `changed = (pooled.generation != pooled_zookeeper_generation)`，若变化则调 `restarting_thread.noteSessionLost()`，直接 `return pooled.zookeeper;` 给调用方做 fence 读。`current_zookeeper` 与 `pooled_zookeeper_generation` 统一只在 `RestartingThread::runImpl()` 的 `setZooKeeper()` 中更新（与非池路径和多表共享槽位恢复语义完全一致）。

#### M2. `MetadataStorageFromKeeperCache::isHintBlocked()` 单次 `upper_bound` 前缀算法错误，存在子/兄弟失效路径时会漏判已失效的祖先目录
- **位置**：`src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp:70-83`
- **问题**：
  - 当前实现假设 `invalidated_paths` 中最大的 `<= path` 元素（`--upper_bound(path)`）就是唯一可能的祖先前缀。该假设在**有序字符串集合中不成立**：
    - 典型真实场景：`ALTER TABLE` 触发 `invalidateMetadataCache(relative_data_path, /*recursive=*/ true)`，把表目录 `"/root/t"` 写入 `invalidated_paths`；随后 `switchSharedParts` 淘汰分片 `all_1_1_0`，把 `"/root/t/all_1_1_0"` 也写入 `invalidated_paths`。
    - 此时对同表另一个分片 `path = "/root/t/all_2_2_0/columns.txt"` 调用 `isHintBlocked(path)`：字典序为 `"/root/t" < "/root/t/all_1_1_0" < "/root/t/all_2_2_0/columns.txt"`，`--it` 指向 `"/root/t/all_1_1_0"`，前缀不匹配，`isHintBlocked` **错误返回 `false`**，迟到 hint 直接穿透整表级 `ALTER` 失效保护！
    - 同理，任何带 `'-'` 或 `'.'`（ASCII 45/46 均小于 `'/'` 47）的兄弟路径（如 `"/root/t/a"` 与 `"/root/t/a-1"`）也会屏蔽 `"/root/t/a/file"` 对祖先 `"/root/t/a"` 的匹配。
- **改法**：
  - 沿 `path` 的每个 `/` 分隔逐级检查祖先前缀是否在 `invalidated_paths` 中（先查 `invalidated_paths.contains(path)`，再循环截取父路径 `pos = path.rfind('/')` 查 `invalidated_paths.contains(prefix)` 直到根）。Keeper 路径深度通常仅 4–6 层，复杂度 `O(depth * log N)`，无任何字典序/子路径遮蔽漏洞。

---

### 建议

- **S1. `verifySelfActive` 合并 Keeper 读往返**：`SharedMergeTreePartsUpdateLeader.cpp:371-388` 当前每次 follower 请求串行发 3 次 Keeper 读（`exists(path)` + `tryGet(path)` + `exists(active_path)`），可合并为一次批量 `zookeeper->tryGet(Strings{path, active_path})`（1 次往返同时拿到 `value`、`node_stat` 和 `active_stat`）。
- **S2. `collectCandidates` 去重与 active 过滤顺序**：`SharedMergeTreePartsUpdateLeader.cpp:257, 308-318` 先按 `seen_replicas` 去重再在 `findLeader` 过滤 `active_generations`，若某副本重启瞬间新旧两个 leader 节点短暂并存且旧节点序号更小，新节点会被先跳过直到旧节点消失（短暂且安全，不影响正确性，但在 `findLeader` 中先过滤 active 再去重更精确）。
- **S3. `MetadataStorageFromKeeperCache::deserialize` 补 `names_count` 上限**：`MetadataStorageFromKeeperCache.cpp:348`（v2 跳过循环）对 `names_count` 未加 `> MAX_NODES` 检查（`deserializeDescription` `:425` 已加），补齐即可防畸形报文空转。
- **S4. 清理细碎残留**：`SharedMergeTreePartsUpdater.cpp:299, 368, 371` 无用局部 `bool fallback`、`SharedMergeTreePartsUpdater.cpp:386-387` 重复注释；`SharedMergeTreeInterserverEndpoints.h:690-694` 注释仍写旧版“as inline disk records / installs in metadata cache”，建议同步为线程局部覆盖的现行实现。

---

## 二、官方做法接续 vs 自造结构审查

1. **官方文件改动核查**：仍仅修改 2 个官方文件——`src/Interpreters/Context.h`（+9 行）与 `src/Interpreters/Context.cpp`（+72 行）。本轮已补齐首次创建槽位及 `Context::setServerCompletelyStarted()` 对池会话的标记，并用 `std::hash<String>{}(key) % max_connections` 消除了表映射内存泄漏，挂接面干净克制。
2. **第 1 轮两项结构偏离均已纠偏**：
   - **会话池**：撤销双会话拆分、收归为整表绑定单个池会话，与官方 `MergeTreeSettings.cpp:1552-1554`（`shared_merge_tree_use_zookeeper_connection_pool`）及 `ServerSettings.cpp:1553`（`max_zookeeper_pooled_connections`）语义一致；修掉上述 M1 后，单表与多表共享槽位的会话过期恢复将与非池表保持同一状态机。
   - **对端拉取**：不再伪造 `DiskObjectStorageMetadata` 写入 `MetadataStorageFromKeeperCache`，改为 `loadSharedPartObject` 装载期线程局部 `ScopedFileContentOverrides`，既保持了盘元数据缓存的纯粹性，也未改动任何官方 `IMergeTreeDataPart` / `DiskObjectStorage` 源码。
3. **报告第五/六节“未做”项判断**：
   - D3 暂不做弹性借用、维持固定保底配额：可接受（属优化项，不阻断正确性）。
   - 不自造官方不存在的故障点来测旧 generation / incomplete 原始报文、靠重启/暂停/churn 间接覆盖：符合“不自造官方故障点名”原则，可接受；同时第 11 节已补齐 leader `SYSTEM RESTART REPLICA`、`FREEZE/UNFREEZE`、5 池表共享 4 槽位、池会话 fence 过期恢复及 ReplicaSet 200ms 节流时间断言。
