# 重议第 5.7 节“副本可见”判定（agy）

审阅问题：用节点间 HTTP 逐副本问“看到了没”是否多余？`mutations_sync = 2/3`、`OPTIMIZE alter_sync = 2/3`、`DROP/TRUNCATE PARTITION alter_sync = 2/3`、`ALTER alter_sync = 2/3` 在 SharedMergeTree（SMT）上究竟应等什么？  
检索范围：`/home/ham/work-clickhouse-smt/ClickHouse-official`（`src/` 与 `tests/queries/0_stateless/` 全部注释/标签）及 `/home/ham/work-clickhouse-smt/docs/official-sources/`。  
说明：只读调研，未改动任何仓库或既有文档。

---

## 一、核心结论

**用自定义节点间 HTTP 逐副本询问“本地可查询集合看到了没”是多余的、无官方痕迹，建议彻底撤掉。**

关键原因：
1. **官方痕迹直接反证了“分区命令和 OPTIMIZE 等其它副本视图”**：官方测试 `00623` 和 `00502` 的 `no-shared-merge-tree` 注释直接证明，在官方 SMT 上，`TRUNCATE`、`DETACH PARTITION`、`OPTIMIZE FINAL` 即使设了 `alter_sync = 2` 也**不等其它副本刷新视图**。
2. **官方 SMT 在 Keeper 里已有且仅有两把每副本进度节点**：真实 Cloud Keeper 日志（`os/web/60:167-196`）显示 `replicas/<r>/` 下有 `metadata_version` 和 `mutations_pointer`，**没有** `parts`、`log_pointer` 或 `queue`。同时 `ProfileEvents.cpp:1360-1435` 中 SMT 的节点间 HTTP 事件只有 outdated 确认、向 leader 拉虚拟分片、从对端拉分片/缓存提示，**没有任何**“同步等待 HTTP 询问”事件。
3. **去掉自定义 HTTP 后，所有等待全部落回纯 Keeper**（`metadata_version`、`mutations_pointer` 与全局完成条件），更简单且高度贴合官方痕迹。

---

## 二、新挖到的关键官方痕迹汇总

| 痕迹出处 | 原文 / 事实 | 直接推论 |
|---|---|---|
| `os/web/60:167, 175, 186, 196`【旁证】 | 真实 Cloud SMT 副本目录下建有 `replicas/<r>/metadata_version` 和 `replicas/<r>/mutations_pointer`，无 `parts`/`log_pointer`/`queue` | Keeper 原生提供元数据版本和变更指针两处每副本位点 |
| `os/web/64:195-201`（PR #117365）、`04758_alter_modify_projection_settings_replicated.sql:22-25`、`00988_constraints_replication_zookeeper_long.sql:29-39`【官方】 | `"Waiting with alter_sync = 2 blocks until every replica reports the new metadata version"`；`00988` 无 `no-shared-merge-tree`，`ALTER ... alter_sync=2` 后直接操作 `r2` | 纯元数据 `ALTER` + `alter_sync = 2/3` 看 Keeper `replicas/<r>/metadata_version` |
| `tests/queries/0_stateless/00623_replicated_truncate_table_zookeeper_long.sql:1-25`【官方】 | `TRUNCATE TABLE r1 SETTINGS replication_alter_partitions_sync=2;` 后直接 `SELECT * FROM r2`（无 `SYNC REPLICA`），注释：`-- no-shared-merge-tree: require sync replica, added new test` | 官方 SMT 上 `TRUNCATE ... alter_sync = 2` **不等其它副本视图**，读 `r2` 需 `SYSTEM SYNC REPLICA` |
| `tests/queries/0_stateless/00502_custom_partitioning_replicated_zookeeper_long.sql:1-50`【官方】 | `SET replication_alter_partitions_sync = 2` 下跑 `OPTIMIZE TABLE r1 FINAL` 后查 `r2` 的 `system.parts`（注释 `replicas must be in sync`），跑 `DETACH PARTITION` 后查 `r2`，注释：`-- no-shared-merge-tree: different synchronization` | 官方 SMT 上 `OPTIMIZE` 和 `DETACH PARTITION` 即使 `alter_sync = 2` 也**不等其它副本视图** |
| `00721_force_by_identical_result_after_merge_zookeeper_long.sql:19-21`、`01532_execute_merges_on_single_replica_long.sql:23-35`【官方】 | 均无 `no-shared-merge-tree`（跑在 SMT 上），在 `OPTIMIZE TABLE r1 FINAL` 后都**显式写了 `SYSTEM SYNC REPLICA r2`** | 反向印证 SMT 的 `OPTIMIZE` 同步只保全局合并完成与发起副本，不保 `r2` 视图 |
| `ProfileEvents.cpp:1399-1400`【官方】 | `SharedMergeTreeOptimizeAsync` / `SharedMergeTreeOptimizeSync`（仅两态） | `OPTIMIZE` 只分异步（`alter_sync = 0`）和同步（`alter_sync >= 1`） |
| `os/web/04:146-148`【官方】、`04658_replicated_mutations_finish_time_zookeeper.sh:4`【官方】 | 变更在共享存储生成新分片，“not a per-replica rewrite”；`04658` 跳过 SMT 理由为 `checks per-replica mutation finalization of ReplicatedMergeTree` | 变更执行在共享存储全局只做一次，不做每副本重写 |
| `src/Core/Settings.cpp:5080-5081, 5103-5104`、`os/web/64:24-26, 138-140`【官方】 | `mutations_sync = 3` 与 `lightweight_deletes_sync = 3` 文档明文：“The query waits only for active replicas. **Supported only for SharedMergeTree.**” | **极关键推论**：若 SMT 的 `mutations_sync = 2` 只等全局完成、完全不等副本，则专属于 SMT 的 `= 3`（“只等活跃副本”）毫无意义；说明变更 `= 2/3` 确实按副本集合等待 |
| `02352_lightweight_delete_on_replicated_merge_tree.sql:1-45`【官方】 | **未标 `no-shared-merge-tree`**；两副本下 `DELETE FROM r1`（默认 `lightweight_deletes_sync = 2`）后不经 `SYNC REPLICA` 直接 `SELECT COUNT() FROM r2` | 佐证 `lightweight_deletes_sync = 2` 会等其它副本见到结果 |
| `00446_clear_column_in_partition_zookeeper_long.sql:1-52`【官方】 | 标了 `-- no-shared-merge-tree: different sychronization, replaced with another test`（内含 `MergeTree` 字节数检查及 `CLEAR COLUMN` 后无 `SYNC REPLICA` 读 `r2`） | 提醒：`CLEAR COLUMN` 等变更跨副本精确同步细节官方未公开源码，需标明无直接源码痕迹 |
| `os/web/04:150`、`os/web/31:61, 567`（`Settings.cpp:11080`）【官方】 | `REPLACE PARTITION`、`ATTACH PARTITION ... FROM`、`MOVE PARTITION ... TO TABLE` 不看 `alter_sync`，提交 Keeper 即返回；`shared_merge_tree_sync_parts_on_partition_operations = 1` 让发起副本立即刷新，其它副本异步取 | 跨表分区命令已完全明文确定 |

---

## 三、各类命令的结论、依据与最简方案

### 1. 纯元数据 `ALTER`（`ADD COLUMN`、`MODIFY COMMENT`、`ADD/DROP CONSTRAINT`、`MODIFY PROJECTION SETTINGS` 等，看 `alter_sync`）
- **依据**：【官方】PR #117365（`os/web/64:199`）、`04758`、`00988`、`os/web/31:56-61`；【旁证】`replicas/<r>/metadata_version`（`os/web/60:182`）。
- **最简方案**：纯 Keeper watch `replicas/<r>/metadata_version`，无 HTTP。
  - `0`：写 Keeper 即返回；
  - `1`：等本副本装好新结构（推进本副本 `metadata_version`）；
  - `2`：等所有副本的 `replicas/<r>/metadata_version >= 新版本`（失活副本按 `replication_wait_for_inactive_replica_timeout` 超时报 `UNFINISHED`，响应查询取消与关机）；
  - `3`：只等活跃副本（`is_active` 存在）的 `metadata_version >= 新版本`。

### 2. 变更类（`ALTER UPDATE/DELETE`、`MATERIALIZE ...`、`CLEAR ... IN PARTITION`、轻量删除、及带重写的 `ALTER MODIFY/DROP COLUMN`；看 `mutations_sync` / `lightweight_deletes_sync` / `alter_sync`）
- **依据与无痕迹边界**：
  - 【有官方痕迹】：变更只在共享存储做一次（`os/web/04:146`、`04658`）；`mutations_sync = 3` / `lightweight_deletes_sync = 3` 专为 SMT 区分“等所有副本”与“只等活跃副本”（`Settings.cpp:5081, 5104`）；官方 SMT 副本目录下已有 `replicas/<r>/mutations_pointer`（`os/web/60:183`）；`02352` 未跳过 SMT。
  - 【无官方源码痕迹】：官方未公开 `replicas/<r>/mutations_pointer` 的精确推进时机，以及 `mutations_sync = 2/3` 是否正是通过 watch `mutations_pointer` 等待各副本。
- **最简方案（复用官方已有节点 `replicas/<r>/mutations_pointer`，彻底去掉 HTTP）**：
  - **推进规则【推断】**：当某变更在 Keeper 满足**全局完成条件**（`is_done`）**且**本副本本地可查询集合已刷新越过该变更（不再持有版本低于它的活跃分片）时，本副本推进自己的 `replicas/<r>/mutations_pointer`（平时插入/合并零写入，仅在变更完成时写一次 Keeper，无写放大；对齐 RMT `mutation_pointer` 语义，`StorageReplicatedMergeTree.cpp:835-845`）。
  - **等待规则**：
    - `0`：写条目即返回；
    - `1`：等全局完成条件成立 + 本副本刷新完本地视图（本副本 `mutations_pointer >= mutation_id`）；
    - `2`：等全局完成条件成立 + 所有副本 `replicas/<r>/mutations_pointer >= mutation_id`（失活副本按 RMT `StorageReplicatedMergeTree.cpp:820` 记 warning 跳过，或对 `alter_sync = 2` 按 `replication_wait_for_inactive_replica_timeout`）；
    - `3`：等全局完成条件成立 + 所有活跃副本 `replicas/<r>/mutations_pointer >= mutation_id`。
  - **带重写的 `ALTER`**：先按 `alter_sync` 等 `metadata_version`，再按 `alter_sync` 等该变更（与 RMT `StorageReplicatedMergeTree.cpp:7213-7219` 一致）。
  - *(备选更简方案说明：如果用户觉得连 `mutations_pointer` 都不想用来等远端视图、宁可让 `mutations_sync = 2/3` 等价于“只等全局完成 + 本副本刷新”，代价是 `mutations_sync = 3` 失去与 `= 2` 的语义区分，且 `02352` 两副本测试可能偶发读到旧视图。相比之下，复用官方已有节点 `replicas/<r>/mutations_pointer` 零新增节点、零 HTTP、同时满足 `= 2`/`= 3` 和 `02352`，是最简且最贴合痕迹的选择。)*

### 3. `DROP PARTITION` / `TRUNCATE TABLE` / `DETACH PARTITION` / `DROP PART` / `DETACH PART`（看 `alter_sync`）
- **依据与无痕迹边界**：
  - 【有官方痕迹】：`00623`（`TRUNCATE ... alter_sync=2` 跳过 SMT，理由 `require sync replica`）、`00502`（`DETACH PARTITION ... alter_sync=2` 跳过 SMT，理由 `different synchronization`）直接证明官方 SMT 的这类命令在 `alter_sync = 2` 下**不等其它副本视图**；且 Keeper 无每副本分片/日志指针。
  - 【无官方源码痕迹】：`alter_sync = 0` 与 `>= 1` 是否区分本副本同步刷新，无源码直证。
- **最简方案**：
  - 提交 Keeper（删除范围 / 删目标记录）本身同步完成；
  - `alter_sync = 0`：提交 Keeper 即返回，本副本后台异步刷；
  - `alter_sync >= 1`（含 1、2、3）：提交 Keeper 后，**同步刷新本副本本地视图**使删除立即在本副本生效即返回，**不等其它副本**（其它副本异步拉取，跨副本强一致读走 `SYSTEM SYNC REPLICA LIGHTWEIGHT` 或 `select_sequential_consistency = 1`）。

### 4. `OPTIMIZE [PARTITION] [FINAL]`（看 `alter_sync`）
- **依据与无痕迹边界**：
  - 【有官方痕迹】：`00502`（`OPTIMIZE FINAL ... alter_sync=2` 后查 `r2` 跳过 SMT，理由 `different synchronization`）；`00721`/`01532`（跑在 SMT 上，在 `OPTIMIZE` 后显式 `SYSTEM SYNC REPLICA r2`）；`ProfileEvents.cpp:1399-1400` 仅有 `SharedMergeTreeOptimizeAsync` / `SharedMergeTreeOptimizeSync` 两态。
  - 【无官方源码痕迹】：`alter_sync = 1` 与 `2/3` 在源码里是否完全合流，无直证。
- **最简方案**：
  - `alter_sync = 0`：异步分配合并意图即返回（`SharedMergeTreeOptimizeAsync`）；
  - `alter_sync >= 1`（含 1、2、3）：等本次合并在 Keeper **提交完成** + **同步刷新本副本本地视图**即返回（`SharedMergeTreeOptimizeSync`），**不等其它副本**。

### 5. `REPLACE PARTITION` / `ATTACH PARTITION ... FROM` / `MOVE PARTITION ... TO TABLE`
- **依据**：【官方明文】`os/web/04:150`、`os/web/31:61, 567`。
- **最简方案（不变）**：完全不看 `alter_sync`；提交 Keeper 即返回；`shared_merge_tree_sync_parts_on_partition_operations = 1` 时发起副本立即刷新本地视图，其它副本异步取。

---

## 四、对设计稿第 5.7 节的精简修改建议

1. **撤掉自定义“副本可见”节点间 HTTP 接口**：第 5.7 节不再通过 HTTP 逐副本询问本地可查询集合（第 14 节 #21、第 15.3 节第 2 条同步更新）。
2. **激活官方已有节点 `replicas/<r>/mutations_pointer`**：从“只表示装载”改为“全局完成且本副本本地视图已越过该变更时推进”，直接承载 `mutations_sync` / `lightweight_deletes_sync` / 变更型 `alter_sync` 的 `= 1/2/3` 等待。
3. **更新第 5.7 节等待语义表**：`OPTIMIZE` 与 `DROP/TRUNCATE/DETACH` 的 `= 2/3` 改为与 `= 1` 相同（等全局提交 + 本副本刷新，不等其它副本），并注明依据 `00623`、`00502`、`00721`、`01532` 与 `ProfileEvents.cpp:1399-1400`。
