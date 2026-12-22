# 第 11 步（分片更新 leader、元数据提示、对端拉取、会话池 + D1/D2/D3）实施计划审查

对照设计稿 [2026-12-16-smt-core-official-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-smt-core-official-design.md)（5.4、5.10、5.11、7.3–7.5、第 11 步表第 11 行）与官方源码/设置/事件/指标，审查 [2026-12-18-step11-leader-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-18-step11-leader-report.md) 第一节计划。发现 **5 处必须补清的设计缺陷**，并逐条核查了 5 个【推断】点（其中 2 处官方已有现成接口/设置，并非推断）。

---

## 一、逻辑漏洞、边界与并发

### 必须改

#### M1. 分片更新 Leader 的选举防膨胀、防惊群、`alter_partition_version` 透传与删除分区单调性有 5 处缺口
- **位置**：计划第 1 条；对照官方 `src/Storages/MergeTree/MergeTreeSettings.cpp:1568-1586`、`src/Common/ProfileEvents.cpp:1362-1375`、`src/Server/CloudPlacementInfo.h:26`、设计稿 5.4 / 5.10
- **问题**：
  1. **缺少 `alter_partition_version` 透传会直接卡死第 9 步轻量更新**：第 9 步 `updateLightweight`（`update_sequential_consistency = 0`）循环等待 `applied_alter_partition_version >= target_version`。若 leader 的 HTTP 回复只带分区五元组与 `leader_view_zxid`，**不带 leader 读分区前读到的 `alter_partition_version`**，非 leader 从 leader 同步后 `applied_alter_partition_version` 永远停留在 0，轻量更新会无限死等。
  2. **选举不能全员长持临时节点，且“超 6 轮流取”必须确定性排序**：若每台副本都在 `parts_update_leaders/<AZ>/` 下建临时顺序节点，100 台副本就会建 100 个临时节点，反而放大 Keeper 写/watch 压力。应改为：仅当本 AZ 现有 leader < 2 且全表 < 6 时才抢建节点；并发抢建超额时由序号靠后者**主动删掉自己的节点**并记 `SharedMergeTreeVirtualPartsUpdatesLeaderFailedElection`（成功记 `LeaderSuccessfulElection`）；全局选出最多 6 个 leader 必须使用**全副本一致的确定性轮询序**（如按 AZ 字典序先取各 AZ 第 1 名，再取各 AZ 第 2 名，凑满 6 个）。另：可用区直接取官方 `PlacementInfo::instance().getAvailabilityZone()`（`src/Server/CloudPlacementInfo.h:26`），为空时规范化为 `"default"`（避免拼出 `parts_update_leaders//` 触发 `ZBADARGUMENTS`），非 leader 优先选同 AZ leader。
  3. **新 leader 首次视图未就绪与惊群回退**：
     - 刚当选的 leader 必须先完成一轮完整的直读 Keeper 更新（挂齐各分区 watch、算出 `leader_view_zxid`）后才对外提供服务；`leader_view_zxid` 仅在整轮 `complete == true`（无 `incomplete` 分区）时推进。
     - 写入 `Set virtual_parts` 会同时唤醒所有非 leader 的 watch；若 leader 尚未跑完本轮（`leader_view_zxid < required_zxid`）就立刻让全部非 leader 退回直读 Keeper，会导致**每次写入都触发全集群惊群打穿 Keeper**（6 台以上 Keeper 读量根本降不下来）。应让 leader 收到 `required_zxid > leader_view_zxid` 请求时触发并在短有界窗口（如 200–500ms）内合并等待本轮刷新完成再统一回复；仅当超时仍未追上、leader 不可达或无 leader 时，非 leader 才记 `SharedMergeTreeVirtualPartsUpdatesPeerNotFound` 并回退直读 Keeper。
  4. **分区删除与旧 leader 迟到回复的单调性**：若 leader 回复的完整列表里不含非 leader 内存中已有的分区 `P`，不能直接因“缺席”删掉 `P`（可能是旧 leader 还没看到刚新建的 `P`）；必须满足 `leader_view_zxid` 覆盖 `P` 且非 leader 对缺席分区做轻量 `exists(parts/P)` 确认（或 `leader_view_zxid >= current_view_zxid` 且不早于 `P.czxid`），同时当整份回复的 `leader_view_zxid < local_complete_view_zxid` 时直接丢弃，绝不回退 `complete_view_zxid` 与 `alter_partition_version`。
  5. **必须直读 Keeper 的路径清单**：除 `select_sequential_consistency = 1` 外，计划应明文列明：`SYSTEM SYNC REPLICA`（`force = true`）、副本激活首次全量加载、以及 `SharedMergeTreeMergePredicate` 第 3 步直读候选分区均**绕过 leader 缓存直读 Keeper**。

#### M2. 对端拉取分片内存数据（`try_fetch_part_in_memory_data_from_replicas`）缺少具体载荷、版本核对与安全灌入设计
- **位置**：计划第 3 条；对照官方 `src/Storages/MergeTree/MergeTreeSettings.cpp:1669-1676`、`src/Common/ProfileEvents.cpp:1409-1415, 1428-1431`、`src/Common/CurrentMetrics.cpp:464`
- **问题**：计划只写了“从对端拿分片内存数据”和三种挑选策略名称，未交代**到底传什么、怎么安全加载且不破坏官方 `IMergeTreeDataPart` 契约**。
- **改法**：计划需补齐：
  1. **传输载荷与实例校验**：请求带上 `(part_name, record_czxid, metadata_version)`；对端核对本地存在该活跃分片且 `record_czxid` / `metadata_version` 完全一致，然后传输该分片的只读元数据/索引小文件集合（如 `columns.txt`、`checksums.txt`、`primary.cidx`/`primary.idx`、`minmax_*.idx`、`partition.dat`、`count.txt`、`serialization.json`、`default_compression_codec.txt` 等，避免绕过官方 `IMergeTreeDataPart` 内部结构造成格式/投影/跳数索引错乱），请求方校验后再装载（或预热本地缓存），真正免去 S3 小文件读并计 `SharedMergeTreeDataPartsFetch{Attempt,FromPeer,FromPeerMicroseconds,FromS3}` 与 `CurrentMetrics::SharedMergeTreeFetch`。
  2. **挑选与回退闭环**：明确 `Full`（启动且 `_on_startup = 1`，向活跃对端尝试）、`Coordinated`（方式 B 合并/变更产出分片，优先向意图执行者/已知持有副本拉取）、`Rendezvous`（其余场景按 `(part_name, active_replicas)` rendezvous 哈希选前 k 个、同 AZ 优先）；任何对端未命中/版本不符/HTTP 失败一律无缝回退 S3 加载；保留 `SharedMergeTreeFetchDeduplicated` 去重并正确填报 `system.shared_merge_tree_fetches` 的 `source`。

#### M3. 元数据提示缓存未接续官方现成 `IMetadataStorage` 接口，且漏掉了防陈旧（复活已删文件）校验
- **位置**：计划第 2 条；对照官方 `src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h:347-350`、现有 `MetadataStorageFromKeeper.cpp:608-701`
- **问题**：
  1. 官方 `IMetadataStorage` 已有现成的 `updateCache(..., std::string * serialized_cache_update_description)` 和 `updateCacheFromSerializedDescription(const std::string &)`（并非【推断】），且 `MetadataStorageFromKeeper` 已实现了 `serialize/deserialize`，但当前 `updateCacheFromSerializedDescription()`（`:695-701`）仅做 `cache.invalidate()`（第 1 步留下的占位），并未真正写入缓存。
  2. 直接 `putNode` 存在致命一致性风险：旧提示若包含已被删除或在 `FORGET` 后重建的同名旧目录/旧硬链接记录，盲目灌入会把已删文件复活进缓存！
- **改法**：
  1. 复用官方 `IMetadataStorage::updateCache(..., &serialized)` 与 `updateCacheFromSerializedDescription()`，不另造新缓存结构；
  2. 提示按 `(part_name, record_czxid)` 向对端请求（优先分片提交者或同 AZ 活跃副本），对端只从本地盘缓存导出该分片子树（不触发 Keeper 读）；
  3. `updateCacheFromSerializedDescription()` 入缓存必须带单调防陈旧保护（仅填充缓存未命中或 `czxid`/`mzxid` 更新的节点，绝不覆写更新实例，绝不覆盖刚失效且 `generation` 更新的条目）；命中后不查 Keeper 并计 `SharedMergeTreeMetadataCacheHintLoadedFromCache`，未命中/残缺时回退 `updateCache({part_path}, true, false, nullptr)` 并计 `SharedMergeTreeTryUpdateDiskMetadataCacheForPartMicroseconds`。

#### M4. 计划遗漏了前轮偏离的 HTTP 端点收口（D1），且 ReplicaSet 跨表聚合指标与方式 B 配额缺少具体设计
- **位置**：计划第 5、6 条；对照 `docs/review-agy-deviation-steps8-10.md` D1/D2/D3、`docs/review-agy-deviation-steps8-10-fix-1.md`、官方 `src/Common/CurrentMetrics.cpp:469-474`、`src/Storages/MergeTree/MergeTreeSettings.cpp:1680-1684`
- **问题**：
  1. **遗漏了原偏离审查的 D1（HTTP 端点基础设施收口）**：本步又要新增 2–3 个 HTTP 端点（leader virtual parts、元数据提示、对端分片拉取），计划第 5、6 条只写了原第 8 步的 D1（ReplicaSet）和 D2（方式 B 配额），**漏写了公共 `postInterserverRequest()` helper、统一 `interserver_endpoints` 容器与 `interserver_endpoints_mutex`**，以及上一轮复审记下的 3 个顺手修项（`readResponse` `assignments` 上限、删 `MergeCoordinator::filter` 无用 `drop_ranges`、`shutdown()` 把 `restart_mutex` 锁提到 `setReadonly` 前）。必须作为第 11 步动工第 0 小步先落，避免复制出第 4–6 份样板。
  2. **`SharedMergeTree{Min,Max}{Active,Inactive,}Replicas` 是跨全表指标**：官方 `CurrentMetrics.cpp:469-474` 明确标注 “across all tables”，单表直接 `CurrentMetrics::set()` 会互相覆盖！必须在表层或 `Context` 维护每张活跃 SMT 表的 `(active, inactive, total)` 计数映射，更新或停表/析构摘除时重算全表 min/max 写入这 6 个指标；同时按官方 `MergeTreeSettings.cpp:1680-1684` 补后台定时任务（间隔均匀随机 `[0, max_lifetime_seconds]`，`= 0` 时 `[0, 200ms]`，watch 触发同样受 200ms 最小节流）并记 `SharedMergeTreeReplicaSetUpdateTaskRuns`。
  3. **方式 B 变更与合并配额拆分需定出公式**：明确常规合并与变更各自的准备上限（例如变更预留保底槽位或按独立上限分别计数，防止高频写饿死变更或大变更占满 `prepared` 饿死常规合并触发 `TOO_MANY_PARTS`）。

#### M5. 会话池设计过于笼统：未接官方 `max_zookeeper_pooled_connections`，且未定死“表会话与盘事务会话/栅栏一致性”
- **位置**：计划第 4 条；对照官方 `src/Core/ServerSettings.cpp:1553-1557`、`src/Storages/MergeTree/MergeTreeSettings.cpp:1552-1554`、设计稿第 3 轮回归项
- **问题**：计划第 4 条仅一句带过，存在两处核心空白：
  1. 官方已有服务器设置 `max_zookeeper_pooled_connections`（`ServerSettings.cpp:1553`，默认 0 = 禁用池、保持单会话）和表设置 `shared_merge_tree_use_zookeeper_connection_pool`（`MergeTreeSettings.cpp:1552`，“uses one of server-level pooled ZooKeeper sessions”）。开源 `Context.cpp` 尚未实现该池，需在 `Context` 的 `#if CLICKHOUSE_CLOUD` 挂接按 `max_zookeeper_pooled_connections` 懒初始化服务器级会话池（并支持过期重建和关机释放）。
  2. **会话检查与盘表绑定不变量（极高风险）**：第 1–7 步的写入/合并/分区命令把盘层 `MetadataStorageFromKeeperTransaction` 与表层 `additional_requests` 合成**同一个带 `check_session_valid = true` 的 multi**，且结果未知时通过 `getZooKeeperAfterFence()` 栅栏**该笔提交所用的会话**；同时表上的临时锁（`is_active`、`block-N`、`parts_update_leaders`）属于表会话。计划必须明确二选一并写死约束：
     - **方案 A（推荐，贴合官方设置字面 “uses one of server-level pooled ZooKeeper sessions”）**：每张开启该设置的表在激活/重连时从服务器级会话池绑定**一条固定池会话**作为 `current_zookeeper`（池会话过期触发该表 `RestartingThread` 走正常丢会话重连）；所有带盘事务提交通过 `MetaInKeeperCommitOptions.zookeeper` 显式传入这张表的池会话（已经支持！），结果未知栅栏也针对该池会话的同槽位新会话（`startNewSession` + 回调注册）；
     - **方案 B（仅用于无锁只读）**：池会话只用于纯读请求（如 `PartsUpdater` / `ReplicaSet` / `Mutations` 读）并遵守 `leader_view_zxid` / `virtual_parts` 下界，所有带临时锁或盘事务提交仍走 `current_zookeeper`（需注意池会话与表会话的线性一致：只读前需 `sync` 或单调水位校验，不能用旧读覆盖新写）。
     无论选哪一种，都必须在计划中定死“连接池开着时的会话检查与丢会话恢复”边界并配专项回归测试。

---

### 建议

1. **S1（26.8 基线边界）**：`docs/official-sources/web/30-oss-mergetree-settings-shared-merge-tree.md:140` 提到的 26.12 设置 `shared_merge_tree_parts_update_leader_tables_budget_factor` 与 `SharedMergeTreePartsUpdateLeaderLocksHeld` 在当前 26.8 树不存在，按既定原则不硬造，只接 26.8 已有设置与事件。
2. **S2（测试清单补强）**：
   - 补 **连接池开着时的会话检查 + 丢会话恢复**（对应设计稿第 3 轮回归项）；
   - 补 **非 leader 通过 leader 同步后执行 `UPDATE`（`update_sequential_consistency = 0`）**，核对 `alter_partition_version` 随 leader 回复推进不卡死；
   - 补 **6 台（或 4 台配 `max_leaders_in_total=2, per_az=1`）下多非 leader 同时写入，验证不发生惊群打穿 Keeper、Keeper 读量显著低于直读**；
   - 补 **陈旧元数据提示不复活已删分片**；
   - 补 **多表场景下 `SharedMergeTree{Min,Max}*Replicas` 指标准确性及 DROP TABLE 后更新**。
3. **S3（明确官方文件改动面）**：若在 `Context.{h,cpp}` 接入服务器级 ZooKeeper 会话池与全表副本数指标聚合，计划应事先明文列出官方文件改动仅限 `Context.{h,cpp}` 的极简 `#if CLICKHOUSE_CLOUD` 挂接。

---

## 二、官方做法接续 vs 自造（逐条核查末尾 5 个【推断】点）

1. **【推断 1】leader 选举机制与节点布局**：节点名 `parts_update_leaders` 与设置/事件名有官方实证，AZ 来源有官方 `PlacementInfo::instance().getAvailabilityZone()`（`src/Server/CloudPlacementInfo.h:26`），选举子路径与抢位协议属合理【推断】；需按 M1 修正为有上限抢建（不全员建节点）、确定性轮询选 6 名、空 AZ 规范化、带 `alter_partition_version` 与短等待防惊群。
2. **【推断 2】对端 HTTP 接口名与报文**：属合理【推断】（官方无公开协议）；但必须先完成原 D1 的统一 HTTP helper + 统一端点容器 + `MAX_ENDPOINT_ITEMS` 上限再新增端点。
3. **【推断 3】三种对端拉取挑选条件**：三种策略存在是官方实证（`ProfileEvents.cpp:1409-1414`），触发条件属合理【推断】；需按 M2 补清实际载荷、实例/版本校验与 S3 回退闭环。
4. **【推断 4】元数据提示缓存文件名**：**纠偏——不是【推断】！** 官方 `IMetadataStorage.h:347-350` 已有现成 `updateCache(..., std::string * serialized_cache_update_description)` 与 `updateCacheFromSerializedDescription()`，且第 1 步已在 `MetadataStorageFromKeeper` 接好序列化框架，直接接续并补齐单调防陈旧入缓存即可，不要自造新缓存或文件名。
5. **【推断 5】会话池具体用法**：**纠偏——官方已有设置契约！** 应接续 `ServerSettings::max_zookeeper_pooled_connections`（`ServerSettings.cpp:1553`）与 `MergeTreeSettings::shared_merge_tree_use_zookeeper_connection_pool`（`MergeTreeSettings.cpp:1552`），按 M5 定死池会话归属与盘表提交/栅栏的会话一致性。
