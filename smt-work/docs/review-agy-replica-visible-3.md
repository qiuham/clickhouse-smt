# 与 OpenAI 对齐：第 5.7 节“副本可见”两处分歧最终立场（agy）

对照文档：`/home/ham/work-clickhouse-smt/docs/review-openai-replica-visible-2.md` 与 `/home/ham/work-clickhouse-smt/docs/review-agy-replica-visible-2.md`  
说明：只读核查，未改动任何仓库或既有文档。

---

## 总结立场：**两处分歧均同意 OpenAI，收敛为统一方案**

---

## 一、分歧 (1)：`OPTIMIZE` / `DROP PARTITION` / `TRUNCATE` 的 `alter_sync = 2/3`

**最终立场：同意 OpenAI（保留等目标副本本地可查询集合的语义，同时如实标注反向线索与未证实边界）。**

### 核查结果
1. **`01581_deduplicate_by_columns_replicated_long.sql` 是否在 SMT 上跑**：
   - 标签为 `-- Tags: long, replica`（**无 `no-shared-merge-tree`**）。
   - 核对 `tests/clickhouse-test:2871-2885, 2996-3001`：`--cloud` 模式会因 `replica` 标签跳过，但 **`--replace-replicated-with-shared` 模式只看 `no-shared-merge-tree` 标签（及公开树不可见的私有跳过表），不会跳过 `01581`**。
   - 用例设置 `replication_alter_partitions_sync = 2`，在 `r1` 执行 `OPTIMIZE TABLE r1 FINAL DEDUPLICATE` 后不经 `SYSTEM SYNC REPLICA` 直接查 `r2`（L11, L39–51），确实构成 `OPTIMIZE ... alter_sync = 2` 等副本视图的正向旁证（同类的还有 `01090`、`00975`、`02352` 对变更/轻量删除的旁证）。
2. **`00502` 与 `00623` 的证据边界**：
   - `00502_custom_partitioning_replicated_zookeeper_long.sql` 同文件混有 `OPTIMIZE`、`DETACH PARTITION`、`DROP PARTITION`（`different synchronization`），OpenAI 指出无法单独归因给 `OPTIMIZE`，成立。
   - `00623_replicated_truncate_table_zookeeper_long.sql` 仅测 `TRUNCATE ... replication_alter_partitions_sync = 2` 后直接查 `r2`（`no-shared-merge-tree: require sync replica`），是 `TRUNCATE` 的强反向线索，但无法证实是历史实现还是现行 26.8 契约。
   - `Settings.cpp:1002-1017` 与 `os/web/31:48-63` 明确仅把跨表三命令（`REPLACE`/`ATTACH FROM`/`MOVE TO TABLE`）列为 SMT 不等远端的例外，未豁免 `OPTIMIZE`/`DROP`/`TRUNCATE`。
3. **结论**：我撤回上一轮将 `OPTIMIZE`/`DROP`/`TRUNCATE` 的 `alter_sync = 2/3` 一律缩为“只刷本副本、不等远端”的过强推论；同意按 `2 = 全部副本、3 = 活跃副本` 等目标副本本地可查询集合已应用结果/边界（或后继），并在设计稿中明列 `00623`/`00502` 反向线索及“官方私有实现未证实”。

---

## 二、分歧 (2)：`mutations_pointer` vs 统一远端等待 HTTP

**最终立场：同意 OpenAI（放弃上一轮自定义 `mutations_pointer` 完成凭证的方案，改用“元数据 watch + 单一统一远端等待 HTTP”两套机制）。**

### 核查与权衡
1. **诚实确认**：`os/web/60:167-196` 仅证实 `replicas/<r>/mutations_pointer` 节点存在，无其内容格式和更新时点证据；我上一轮定义“全局完成且本地视图越过该变更后推进”**确属自定义语义**。
2. **正确性与复杂度对比**：
   - **架构一致性**：一旦分歧 (1) 保留了 `OPTIMIZE`/`DROP`/`TRUNCATE` 的远端视图等待，`mutations_pointer` 无法覆盖非变更类命令；若仍把变更塞进 `mutations_pointer`，系统会膨胀成 **3 套等待机制**（`metadata_version` watch + 自定义 `mutations_pointer` watch + HTTP 等待）。
   - **队头阻塞与写放大**：单调标量 `mutations_pointer` 会造成跨分区队头阻塞（分区 A 的变更失败或慢执行会阻塞指针前进，连带卡住分区 B 新变更的 `mutations_sync = 2/3`），且每次变更完成都要求所有副本各写一次 Keeper。
   - **失败 / KILL / 失活**：在统一等待流程中，发起方先在 Keeper 确认全局逻辑完成（同时 watch `mutations/<id>`，被 KILL 立即报 `UNFINISHED`；执行失败按本次任务有效错误返回），再对目标副本并发发一次等待请求（`3` 跳过无 `is_active` 的副本，`2` 对失活副本按 `replication_wait_for_inactive_replica_timeout` 控制超时报 `UNFINISHED`，全程响应查询取消和关机）；目标副本只需在本地虚拟分片更新完成通知上等到受影响分区切换到目标或后继后一次答复，**不逐片问、不高频轮询**。
3. **最终最简设计（两套机制，清晰标注证据等级）**：
   - **纯元数据 `ALTER`（`alter_sync = 2/3`）**：纯 Keeper watch `replicas/<r>/metadata_version`（【官方强证】`os/web/64:199`），不走 HTTP。
   - **需要远端视图确认的 `= 2/3`**（变更类 `mutations_sync`/`lightweight_deletes_sync`/带重写 `alter_sync`、`OPTIMIZE`、`DROP`/`TRUNCATE`）：先确认 Keeper 全局逻辑完成，再并发调**单一远端等待 HTTP 接口**（【实现推断】，如实注明非官方实证；若后续发现官方 Keeper 进度节点再替换）。`replicas/<r>/mutations_pointer` 仅按已知树结构保留，不强加未证实的完成凭证语义。
   - **`= 0` 与跨表三命令**（`REPLACE`/`ATTACH FROM`/`MOVE TO TABLE`）：不联系远端。
