# 第 5 步删除链计划审查（2026-12-16）

范围：只读计划 `docs/2026-12-16-step5-deletion-report.md` 第一节，未改代码。结论先说：计划的大方向符合设计稿第 6 节，A–E 不需推翻；但 A 的“失活重新计时”与“分区视图到移入点”的证据不足，需保留推断并收紧判定边界；B/C 的分批必须按实际 Keeper multi 请求大小，不应只按文件数或 `keeper_multiread_batch_size` 估算。

## 8 个无痕迹点

### 1. 节点间确认接口

**找到痕迹（但没有私有端点名）：按官方做 HTTP 确认。**

证据：
- `src/Storages/MergeTree/MergeTreeSettings.cpp:1621–1628`：`shared_merge_tree_max_outdated_parts_to_process_at_once` 明确写“leader will try to confirm ... at one HTTP request”；`shared_merge_tree_outdated_parts_group_size` 明确写 rendezvous hash group。
- `src/Common/ProfileEvents.cpp:1382–1385` 直接给出 outdated confirmation 的 Keeper 请求、调用、HTTP request/response 四类事件。
- `docs/reference/settings/merge-tree-settings/shared-merge.mdx:90–100,118–123,243–248` 给出 HTTP 超时、每次最多 1000 和 rendezvous group 语义。
- `docs/2026-12-16-smt-core-official-design.md` 第 6.2、7.2 及 `docs/official-sources/web/` 的重建资料明确写 leader 经 HTTP 问活跃副本、回答分片是否仍在用。

未找到 `SharedMergeTreeOutdatedParts:<UUID>` 的正式端点字符串、请求体和响应体痕迹。因此计划中的端点名、字段 `name/czxid/moved_zxid`、`DataPartsExchange` 风格都是实现推断，**同意方向，不同意把这些写成官方事实**。建议复用现有 interserver 地址/认证和独立端点，回答必须是“在用/不在用/无法判断”；超时、异常、版本不匹配一律挡住删除，不能当“不在用”。`smt_outdated_parts_exception_response` 已有官方 FailPoint（`src/Common/FailPoint.cpp:148`），应按“不移”测试。

### 2. 服务器级线程挂接

**无直接私有挂接痕迹；同意计划的进程级单例方向，但实现边界要改成进程生命周期管理。**

官方只暴露了服务器级设置：`src/Core/ServerSettings.cpp:1362–1380` 的 `parts_kill_delay_period`、随机抖动、`parts_killer_pool_size`、`parts_killer_max_condemned_parts_per_batch`、`snapshot_cleaner_period/pool_size`；没有开源启动入口或线程类实现。设计稿 6.3、6.4 和 ProfileEvents 证明这是服务器级 PartsKiller/SnapshotCleaner，而不是每表一个独立线程。

计划“第一张 SMT 表启动时建单例，表登记/注销”可接受，前提是：服务器级单例持有表弱引用/注册表，停止时先停止调度再清空注册；不能让最后一个表析构掉仍被调度的回调，也不能多表重复创建。线程首次启动、动态注册、关停这三种竞态需单测。标【推断】。

### 3. `condemned_parts/<name>`、`snapshot_parts/<name>` 内容

**无字节格式痕迹；同意版本化文本占位，但必须保留实例和来源信息。**

痕迹只有节点类型和生命周期：`StorageSharedMergeTree.cpp` 建表时已有 `outdated_parts`、`condemned_parts`、`snapshot_parts` 父节点（当前代码约 `:289`）；`src/Common/ProfileEvents.cpp:1386–1392,1420–1426` 证明 condemned 和 snapshot cleaner 存在；25.12 changelog（`docs/zh/resources/changelogs/cloud/release-notes/25_12.mdx:92`）证明 `shared_merge_tree_condemned_parts` 系统表及 PartsKillerThread。没有记录格式。

计划的“format version + partition + source record czxid + moved zxid”可接受，且记录至少应含：分片完整路径/分区、原记录实例 czxid、移入批实例或移入点、必要的 metadata 版本；解析失败必须跳过并计 Broken，不能猜测删除。格式属于推断，待第 5 步代码和后续系统表统一。

### 4. “不认识的名字”判断

**没有足够的官方直接痕迹；不同意当前二选一写法，推荐保守三态。**

官方痕迹：
- `shared_merge_tree_inactive_replica_cutoff_seconds` 的文档明确说明 inactive replica 在 cutoff 内仍阻挡 outdated 删除：`docs/reference/settings/merge-tree-settings/shared-merge.mdx:74–82`。
- 第 3 步虚拟分片已经采用分区节点 stat 和完整四元组，并要求不一致/未完成时不作删除决定。
- `StorageReplicatedMergeTree` 的 outdated 加载代码（`src/Storages/StorageReplicatedMergeTree.cpp:2011–2040,2129`）说明本地仍可能处于未完成加载状态。

没有痕迹证明“本地分区 mzxid >= 移入 zxid”就是官方跨副本 HTTP 的确认规则；`mzxid` 也不能单独表达本副本已完成分片视图切换。推荐回答三态：在用；明确已应用到移入记录之后且当前本地/分区实例一致；未知。未知包括不认识名字、分区状态不完整、实例重建、HTTP 超时，全部挡住。计划的“否则按 mzxid 放行”需改为仅在完整 stat/实例证据成立时放行。

### 5. 两个 rendezvous 键

**官方只找到 rendezvous 语义，没有键的精确形式；同意计划作为推断。**

`MergeTreeSettings.cpp:1625–1628` 和文档 `shared_merge_tree_outdated_parts_group_size` 只说明分组；`shared_merge_tree_max_replicas_for_parts_deletion` 的设置/事件说明支持 PartsKiller 参与者上限，`ServerSettings.cpp:1368–1372` 支持服务器级删除参与者。没有批节点名/表 UUID 与副本名的正式拼接规则。

推荐确认组用稳定的 outdated 批实例 ID + replica name，删除组用稳定 table UUID + replica name；不要用可变 host、当前时间或 part 名单独作键。计划写法可保留并标【推断】。参与者集合必须基于同一轮读取的活跃副本快照，哈希变化只影响下一轮。

### 6. 分批删除触发

**找到官方行为：`ZBADARGUMENTS`/请求超限应失败而非部分发布；分批是推荐实现，但计划的批大小依据不够。**

`src/Common/ZooKeeper/ZooKeeper.cpp:876–880,994–995,1733–1734` 明确客户端在请求超 `max_request_size` 时返回 `ZBADARGUMENTS`；`src/Core/ServerSettings.cpp:1371–1372` 明确 condemned 拉取按上限批量，且解释批量是为避免 Keeper timeout。设计稿第 6.3、15.2 也要求单批核实例、锁和快照锁，不能部分删除后失去安全边界。

**同意**“遇到明确超限转分批”，但**不同意**“每批文件数取 `keeper_multiread_batch_size`”作为删除批的唯一边界：该设置是 MultiRead 的读请求上限（`ServerSettings.cpp:1380–1381`），不是删除 multi 的字节/请求数上限。应预估并限制请求条数、路径长度、序列化数据和实际 request bytes；单个目录删除也可能超限。若超限不能安全拆成同一删除意图的连续批，必须按设计报错保留 condemned，而不是先删部分元数据后继续。

### 7. 快照锁和计数

**找到痕迹：快照锁存在性是核心安全条件；同一快照计数不在本步实现可接受。**

设计稿第 3.3、6.3–6.4、7.4–7.5 已明确：PartsKiller 和 SnapshotCleaner 都要在同一 multi 中 Check 快照锁、核自身临时锁/父记录实例、删除或转移记录；`src/Common/ProfileEvents.cpp:1420–1426` 说明 SnapshotCleaner 与 dead-lock reclaim 是独立机制；`src/Common/FailPoint.cpp:307` 有 `after_snapshot_clean_pause`，证明快照清理阶段存在官方故障点。没有找到要求解析快照锁内容或在 `snapshot_parts` 中维护 `snapshots_size` 的痕迹。

计划“只看 `/clickhouse/snapshot/<uuid>/<name>` 是否存在，不解析内容”同意；快照数量/引用计数交由快照线（第 7 步或后续）同意。必须保留锁的完整路径和自己的临时锁实例核对，不能把锁存在但内容异常当作可删除。计划中“死锁回收本步不做”同意，但不能把 `SharedMergeTreeSnapshotDeadLocksReclaimed` 事件误报为已实现。

### 8. 本地 outdated 从内存移除时机

**找到官方语义：按 `old_parts_lifetime` 保留，之后只从本机内存释放；同意计划。**

`StorageReplicatedMergeTree`/MergeTree 公开逻辑和设计稿第 5.4、6.1 说明 outdated 在本地仍可能被查询/回滚引用；`src/Storages/MergeTree/IMergeTreeDataPart.cpp:528–556` 有本地 outdated 计数；`docs/reference/settings/merge-tree-settings/other.mdx:643–648` 给出 outdated 清理上限语义。第 3 步当前 `forgetOldOutdatedParts()` 已按 `old_parts_lifetime` 从内存忘掉而不删除共享盘文件。

同意“不再交给新查询，等生命周期后只忘内存，不碰文件”；但必须继续保留对象引用/快照读的安全边界，不能在“答不用”后立刻从本地 working set 物理删除。共享对象实际删除只能走 condemned→PartsKiller→盘事务→BlobKiller 链。

## A–E 计划核对

### A. outdated 确认：基本符合，但有三处必须按上面收紧

- `enable_outdated_parts_check=0` 不推进：**找到痕迹并同意**。设置文档只说 enable check（`shared-merge.mdx:61–65`），设计稿已定关闭时不进入 condemned。
- cutoff 的默认语义：**找到痕迹并同意**“0 = 两个 Keeper session timeout”，出处 `shared-merge.mdx:74–82`。但“首次看到 is_active 缺失 + host mzxid 变化即重计时”没有直接痕迹，标推断；至少不能因单次读失败、连接故障或缓存缺失重置计时。
- 确认“自己 + 活跃副本 + 失活 cutoff”与 HTTP 证据：**找到痕迹并同意方向**。计划第 4 步的本地 `old_parts_lifetime`、首次完整更新和未知分区均应保留为挡删除条件，不能只问 HTTP 后覆盖本地正在使用状态。
- `outdated_parts` 批按 rendezvous group、一次最多 1000、Vr Check 与 condemned Create/批改同 multi：有设置和设计痕迹，**同意**。注意同一批多个分片/跨分区要保持实例核对，空批删除与 condemned 记录必须是同一可重试状态转换。

### B. PartsKiller：主链符合官方设置，但 B3/B4 需收紧

`parts_kill_delay_period`/随机抖动/池大小/批上限都有直接官方设置：`ServerSettings.cpp:1362–1378`；ProfileEvents `1386–1392` 直接对应 condemned lock、删除、PartsKiller。**同意**服务器级调度和 rendezvous 参与者方向。

但：
1. 临时 `condemned_parts/<name>/lock` 必须是按实例的 token/owner/czxid，和父记录 CheckStat 在同一 multi；锁冲突只能跳过。
2. `snapshot lock` 必须在每一批/最后一批同时核“仍存在则不删”；不能先把快照保护转成一个缓存布尔值。
3. `removeRecursiveWithLimit` 的批大小必须按实际 Keeper multi 限制，不能只用 multiread batch；每批都要绑定同一 condemned 记录、目录实例、自己的临时锁。
4. 读坏记录只跳过并计数；不能把坏记录移出 condemned 或清对象。
5. `ActionLocks::Cleanup` 不实现有官方测试旁证（计划引用 `02491`），**同意**。

### C. SnapshotCleaner：方向有痕迹，具体节点格式仍推断

`src/Core/ServerSettings.cpp:1374–1378`、`ProfileEvents.cpp:1420–1426`、`FailPoint.cpp:307` 直接支持服务器级周期/池/清理事件/故障点。**同意**先核 snapshot lock 不存在，再用临时锁和同一盘事务删除；不做快照计数和 dead-lock 回收。

“清理一轮之后触发 `after_snapshot_clean_pause`”是 FailPoint 名字的直接痕迹；具体插入位置需照官方阶段语义，不要把它放在每个 part 删除之后。B/C 的快照清理必须防止和新快照锁交错，临时锁不能替代真正快照锁的同一 multi 核查。

### D. 系统表：一张有直接 changelog，另一张只有计划/指标旁证

`shared_merge_tree_condemned_parts` 有 25.12 changelog 直接痕迹（`docs/zh/resources/changelogs/cloud/release-notes/25_12.mdx:92`）。`shared_merge_tree_outdated_parts` 在该 changelog中作为已有表被引用，说明名称存在；但当前开源树未提供其完整私有实现/列定义。**同意**按设计 7.2 先建两张表，但列、状态和记录格式继续标推断，不能声称已恢复官方完整列。

### E. 测试：方向正确，但覆盖还需增加一个安全竞态

**同意**把第 2、3、4 步一起重跑，时间设置调小，测正常 outdated→condemned→目录→BlobKiller、长读、失活 cutoff、快照锁、关闭检查、远端异常、坏记录和锁冲突。

必须再加：在 PartsKiller 已取得临时锁、删除 multi 尚未完成时重建同名 `path/record`；以及 `path_on_disk`/记录父节点被重建的 ABA。断言新实例和快照锁不被删、旧对象不被 BlobKiller 误回收。还应测单个 multi 超限后的分批边界（按字节而非只按文件数）。

## 总结

- A：找到大部分语义痕迹；HTTP 端点字段、host mzxid 重计时和“不认识名字”的具体比较仍是推断，按三态未知挡删除。
- B/C：找到服务器设置、ProfileEvents、FailPoint 直接痕迹；按设计的实例锁、快照锁和实际请求大小实现。
- D：condemned 系统表有 changelog 直接痕迹，outdated 名称有旁证；列定义仍待定。
- E：基本同意，补 ABA、删除中断和字节超限测试。
