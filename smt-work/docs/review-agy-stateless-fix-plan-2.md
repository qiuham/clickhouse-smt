# SMT Stateless 失败修复计划审查（第 2 轮）

- 审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-19-stateless-fix-plan.md`（修订版，含 20:10 根因核实与第十节“第 1 轮计划审查处理”）
- 对照代码：`/home/ham/work-clickhouse-smt/ClickHouse-official`（分支 `smt-official`，HEAD `ddbaab538` + 第 13 步未提交改动，只读未改代码）
- **总体结论：必须改**（第 1 轮大部分问题已妥善收口，第 8 条 20:10 的活锁根因定位非常扎实；但本轮新增/修订的 **第 8、14、15、19 条** 有 4 处具体逻辑漏洞或与官方 RMT 合同不符处，修订计划后即可放行进入分批编码）

---

## 一、逐条结论总览

| 条目 | 结论 | 简要说明 |
|---|---|---|
| 第 1 条（组件名） | **放行** | 已补齐 4 处后台异步任务审计，验收标准改为 `system.aggregated_zookeeper_log` 空组件 0 行 |
| 第 2 条（非 FINAL OPTIMIZE） | **放行** | 先刷视图 + 最多 10 次只重试“视图未见”类错误 + 超时/取消 + 04413 比行顺序，照 RMT |
| 第 3 条（CHECK TABLE） | **放行** | 单分片合同、`pauseFailPoint`、`check_table_inject_retryable_zk_error`、强引用、关停与后台线程登记均齐备 |
| 第 4 条（system 日志转换 + 停机 ABORTED） | **放行**（含 1 条实现建议） | 已用 `resolveDatabase` + `!internal`；`startup` 先取线程再启重启线程，避免半启动泄漏 |
| 第 5 条（ALTER 混合注释/设置） | **放行** | 已实测复现并核对 `applyStructureVersion` 不覆写本地注释/设置，补了两副本与重启测试 |
| 第 6 条（index_granularity） | **放行** | 事实更正准确（`MergeTreeData.cpp:6256, 6303` 为第 8 步自加，基线依据为 `MergeTreeSettings.cpp:3202-3212` 与 `:13471`） |
| 第 7 条（RESTART 等首次尝试） | **放行** | 区分“尝试完成”与“已激活”，停机及时唤醒 |
| 第 8 条（合并活锁 + INSERT 等结构） | **必须改（M2）** | 去掉合并 `Check(metadata)` 方向正确，但 **O4-4 截断安全有 1 处新竞态洞**（`truncate` 忽略 `ZNONODE`）且 **INSERT 等待 `mutations.changed` 存在丢唤醒/停机不唤醒** |
| 第 9 条（RESTART 降日志级别） | **放行** | 仅对主动重启降为 Debug，失败与只读状态不静默 |
| 第 10 条（clickhouse-local） | **放行** | `PlacementInfo` 延后读取、不改官方 `CloudPlacementInfo.cpp` |
| 第 11 条（ADD STATISTICS） | **放行** | 照官方 `MergeTreeData.cpp:5494` 先 `removeImplicitStatistics` |
| 第 12 条（STOP MERGES 变更视图同步） | **放行** | 同步调 `mutations.update`，且已与“停后台分配”解绑并登记偏离 |
| 第 13a–13d（缺 RMT 检查） | **放行** | 13a 删掉表级弱退路，刷新一次再取不到报 `ABORTED`；13b/13c 位置与 IGNORE 语义照 RMT；13d 随第 12 条 |
| 第 14 条（OPTIMIZE 并发中止） | **必须改（M4）** | 漏掉接管先提交在 `renameTo`/`addPartUnderFinalName` 报 `ABORTED` 的两处确定未提交出口，且重试需覆盖非 FINAL 无 PARTITION 分支 |
| 第 15 条（DETACH/ATTACH 保留结构版本） | **必须改（M1）** | **新增的“缺 ALTER 记录就报 `BAD_DATA_PART`”规则有致命误杀**：纯结构 ALTER（如 `ADD COLUMN`）从不写 `mutations/` 节点，会导致合法 `DETACH -> ADD COLUMN -> ATTACH` 必败 |
| 第 16 条（part_log 缺数据） | **放行** | `ProfileEventsScope` + 投影耗时 + 失败记录每任务只写一次 |
| 第 17 条（系统表） | **放行** | `resetSerializationHints` 空表也初始化；`startStatisticsCache` 生命周期照 RMT `:6127-6131` 停 `refresh_stats_task`；03526 移第 15 条 |
| 第 18 条（ATTACH TABLE 只读日志） | **放行** | `loadReplicaFromKeeper` 改 `std::optional<String>`，两调用点显式处理，仅明确只读情形降 Warning，连接错仍 Error |
| 第 19 条（`parts_in_progress_names`） | **必须改（M3）** | 不变式 1、2 与官方 RMT/MergeTree 两处不符：应登记**源分片名**而非结果分片名，且匹配区间必须带下界 `source_data_version < mutation_version <= target_mutation_version` |
| 第 20 条（04102 / 04413） | **放行** | 04102 记改写局限，04413 随第 2 条并核行顺序 |
| 事务、第七/八节登记与官方改动 | **放行** | 事务不支持证据确凿；官方文件仅动第 4 条两处我们既有的 CLOUD 块（约 5 行） |

---

## 二、逻辑漏洞与边界（必须改）

### M1（第 15 条，必须改）：新增推断规则“缺 ALTER 记录就 `BAD_DATA_PART`”会误杀所有纯结构 ALTER

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:368-369`
- **代码依据**：`SharedMergeTreeAlterMutations.cpp:458-488`、`AlterCommands.cpp:2559-2592`
- **漏洞分析**：
  1. 在 `StorageSharedMergeTree::alter()`（`SharedMergeTreeAlterMutations.cpp:458-461`）中，调 `commands.getMutationCommands(..., /*with_alters=*/ false, ...)` 只有涉及数据改写/改名/删列等命令时 `have_mutation` 才为 `true` 并写 `mutations/` 节点。
  2. **所有纯结构 ALTER**（`ADD COLUMN`、`MODIFY COLUMN DEFAULT`、`ADD INDEX`、`ADD PROJECTION`、`ADD CONSTRAINT`、`MODIFY ORDER BY`、`MODIFY TTL` 且 `materialize_ttl_after_modify=0`）都会递增 `metadata` 版本号（`v0 -> v1`），但**从不在 `mutations/` 下创建任何节点**。
  3. 因此，计划新增的规则“如果 `v_attach < 表版本`，`(v_attach, 表版本]` 之间每个 ALTER 条目都必须还在 Keeper 里。缺了任何一个（已被截断），就拒绝 ATTACH，报 `BAD_DATA_PART`”**不成立**：
     - 只要用户执行最常见的 `INSERT (v0)` → `DETACH PARTITION` → `ALTER TABLE t ADD COLUMN b UInt64 (v1)` → `ATTACH PARTITION`，`(0, 1]` 在 `mutations/` 里根本没有版本 1 的条目，新规则会**必报 `BAD_DATA_PART` 误杀合法操作**。
     - 并且仅看 `mutations/` 节点集合，无法区分“版本 `k` 是纯结构 ALTER（从未建过节点）”还是“版本 `k` 是 `RENAME`/`MODIFY` 条目且已被截断”。
- **必须改法**：
  1. **撤销**“`(v_attach, 表版本]` 每个版本号都必须在 `mutations/` 有条目”的检查。
  2. **保留并修正**并发互斥保护：只对当前 `mutations/` 中**实际存在**的、满足 `alter_version ∈ (v_attach, 表版本]` 的 ALTER 条目，在 ATTACH 发布 multi 中加 `Check(条目路径, 版本)`。这样既能与并发 `truncate()` 互斥（防止刚挂回旧版本分片时被截断端顺手删掉还在的 `RENAME` 记录），又不会对纯结构 ALTER 产生任何误杀。
  3. 对“ATTACH 开始前该 `RENAME` 记录就早已被截断（超过 `finished_mutations_to_keep=100`）”这一历史边界，二选一写定：
     - **推荐（照官方 RMT）**：不额外加自造拒绝规则，和 RMT 一样依赖 `finished_mutations_to_keep` 并在风险节写明“分片 detach 期间超过 100 次完成后被截断的已知边界”（这与官方 `MergeTreeData.cpp:8144` 及 RMT 行为完全一致）。
     - **备选（若坚持 fail-closed 拦截已截断）**：只在确实发生过截断时（如 `mutations/` 最小序号 `> 0`，或目录空但 `mutations` 节点 `cversion > 0`），才通过读取 detached 分片的 `columns.txt`、在内存模拟套用现存 `(v_attach, 表版本]` 的 DROP/RENAME 命令后校验列兼容，**绝不能以“某版本号在 `mutations/` 里缺失”作为判据**。

---

### M2（第 8 条，必须改）：O4-4 截断安全补 1 处竞态洞 + INSERT 条件变量等待的丢唤醒/停机唤醒

#### M2.1：去掉合并/普通变更提交的 `Check(metadata)` 后，`SharedMergeTreeMutations::truncate()` 存在 1 处新竞态洞

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:164-182`
- **代码依据**：`SharedMergeTreeMergeMutateTask.cpp:295, 301-326`、`SharedMergeTreeMutations.cpp:745-865`
- **漏洞推演（验证结果：在现有 `truncate()` 下 O4-4 不完全成立！）**：
  - 以前带 `Check(metadata, local_version)` 时，只要 `truncate()` 在第 745 行 `update()` 读到已完成的 `v3` ALTER 条目，此后任何停在 `v2` 的副本都**不可能**再提交 `R(v2)`（`Check(metadata, 2)` 必败）。
  - 去掉 `Check(metadata)` 后，考虑以下交错时序（两副本 `r1`、`r2`，`v3` 是已完成的 `RENAME COLUMN`，`r1` 暂在 `v2`，`r2` 已在 `v3`）：
    1. `r2` 的 `truncate()` 在 `:745` 看到 `v3` 已完成；在 `:770-786` 调 `getChildren(parts/p)` 得到 `[P1(v2), P2(v2), P3(v3)]`（不含 `R`）。
    2. `r1`（本地版本 `v2`）提交合并 `P1+P2 -> R(v2)`，同时写 `outdated_parts/batch (min=v2)`——**现在会成功**。
    3. `r1` 推进到 `v3` 并写 `replicas/r1/metadata_version = 3`；若 `old_parts_lifetime` 很小（或 `r2` 在 `:792` 前短暂停顿），`OutdatedPartsQuorumThread` 清掉了 `outdated_parts/batch`。
    4. `r2` 的 `truncate()` 执行 `:792-796` `tryGet([P1, P2, P3])`：**`P1`、`P2` 返回 `ZNONODE`，`:796` 直接 `continue;` 跳过**，只读到 `P3(v3)`！
    5. `r2` 再扫 `outdated_parts/`（`batch` 已删）和 `replicas/*/metadata_version`（全为 `v3`），算出 `min_part_metadata_version = v3`，**把 `v3` 的 ALTER 条目截断删除，而 `R(v2)` 仍活跃在 `parts/p` 中**！
- **证明闭合与必须改法**（约 3 行，`SharedMergeTreeMutations.cpp:774, 795-796`）：
  - 在 `truncate()` 扫描 `parts/` 时，如果遇到**任何分片 `tryGet` 返回 `ZNONODE`**（`:795-796`），记 `bool parts_changed = true;`；到截断循环（`:847-855`）遇到 `entry.isAlterMutation()` 且 `parts_changed == true` 时直接 `break;`（本轮不截断 ALTER 条目，留下一轮重扫）。
  - **为什么这样就完全闭合 O4-4**：对任意与 `truncate()` 并发提交的 `P1+P2 -> R(v2)`（已知来源版本均 `≤ v2`、结果版本为 `v2`）：
    - 在 `getChildren` 之前提交 → `R(v2)` 在列表中（读到 `v2` 或被再删返回 `ZNONODE`）；
    - 在 `getChildren` 与 `tryGet` 之间提交 → `P1/P2` 返回 `ZNONODE` → `parts_changed = true` 推迟截断；
    - 在 `tryGet` 之后提交 → `tryGet` 已读到 `P1/P2 (≤ v2)` → `min_part_metadata_version ≤ v2` 挡住 `v3` 截断。
  - 另确认：`MergeTask.cpp:973` 与 `MutateTask.cpp:4400` 均无条件把新分片结构版本设为 `metadata_snapshot->getMetadataVersion()`（即本副本版本），补丁互并 `:295` 同理；配合上述 3 行补洞，O4-4 截断安全严格成立。

#### M2.2：INSERT 在 `mutations.changed` 上等待的丢唤醒与停机唤醒

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:184-191`
- **代码依据**：`SharedMergeTreeMutations.h:175-176`、`SharedMergeTreeMutations.cpp:979`、`StorageSharedMergeTree.cpp:935-1015`、`SharedMergeTreePartsUpdater.cpp:172-196`
- **核查结果**：
  - 好消息：`SharedMergeTreePartsUpdater::run()`（`:172-189`）在 `if (!update_blocker.isCancelled())` **之前**执行 `mutations.update` 和 `applyStructure`，所以即便开启 `SYSTEM STOP VIRTUAL PARTS UPDATE`，`parts_updater.trigger()` 依然会推进结构，不会被误卡死。
  - **但存在两处并发漏洞**：
    1. **丢唤醒**：`SharedMergeTreeMutations::changed` 目前是 `private`，且 `applyStructureVersion()`（`:979`）在**不持 `mutations.mutex`** 的情况下调 `changed.notify_all()`。若 INSERT 检查本地版本仍为 `old_version`，正准备进 `changed.wait_for(lock, 120s)` 之前后台完成了 `setTableStructure` + `notify_all()`，INSERT 会白等满 120 秒。
    2. **停机不唤醒（直接影响计划里的 repro C）**：`StorageSharedMergeTree::flushAndPrepareForShutdown()`（`:935-958`）和 `partialShutdown()`（`:960-996`）目前都**不唤醒 `mutations.changed`**。如果 INSERT 一次 `wait_for(lock, remaining)` 睡 120 秒，并发 `DETACH TABLE` 设 `shutdown_called = true` 后，INSERT 不会立刻醒来，repro C 仍会卡到超时。
- **必须改法**：
  1. 在 `SharedMergeTreeMutations` 封装等待函数（如 `waitForMetadataChange(Int32 old_version, std::chrono::milliseconds timeout, const ContextPtr & query_context)`）：
     - 按短切片（例如 200ms，复用 `WAIT_POLL_MS`）在 `lock_acquire_timeout` 总截止时间循环等待，每次醒来检查 `storage.getInMemoryMetadataPtr(query_context, false)->getMetadataVersion() != old_version`、`checkTimeLimit()`、`storage.shutdown_called` 及 `partial_shutdown_event`；
     - `applyStructureVersion()`（`:979`）在 `changed.notify_all()` 前加 `{ std::lock_guard lock(mutex); }`（保证与等待端谓词检查形成 happens-before，消除丢唤醒）；
     - `flushAndPrepareForShutdown()` 与 `partialShutdown()` 调用 `mutations.notifyShutdown()`（锁 `mutex` 后 `changed.notify_all()`），确保 `DETACH TABLE` 时 INSERT 毫秒级退出释放读锁。

---

### M3（第 19 条，必须改）：`parts_in_progress_names` 不变式 1、2 与官方 RMT/MergeTree 两处不符

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:441-447`
- **官方依据**：
  - RMT：`ReplicatedMergeTreeQueue.cpp:438-441, 593-596, 681-696`
  - 普通 MergeTree：`StorageMergeTree.cpp:1442-1447`
- **两处偏差**：
  1. **登记的是源分片名，不是结果分片名**：
     - 官方 RMT（`ReplicatedMergeTreeQueue.cpp:438-441`）传的是 `source_part_name = entry->source_parts.at(0)`；普通 MergeTree（`StorageMergeTree.cpp:1446`）填的是 `part->name`（源分片名）。
     - `parts_in_progress_names` 是 `parts_to_do_names`（待变更的源分片名）中正在执行的那部分子集。计划不变式 1 写成“结果分片名”，与官方及 `parts_to_do_names` 语义不一致。
  2. **缺少下界 `source_data_version < mutation_version`**：
     - 官方 RMT（`ReplicatedMergeTreeQueue.cpp:689-690`）是 `from_it = upper_bound(part_info.getDataVersion())` 到 `to_it = upper_bound(new_part_info.getMutationVersion())`；普通 MergeTree（`StorageMergeTree.cpp:1445`）是 `part->info.getDataVersion() < mutation_version && future_version >= mutation_version`。
     - 计划不变式 2 只写了“变更块号 ≤ 结果数据版本”，漏了下界 `源分片数据版本 < 变更块号`。若分区里存在更早的未完成变更 `m1 (block=5)`（卡在更老的分片上），而当前任务正把较新分片 `all_10_10_0` 变更到 `15`，没有下界就会把 `all_10_10_0` 错算进 `m1` 的 `parts_in_progress_names`。
- **必须改法**：
  - 不变式 1 改为登记 `(本副本任务编号, 分区, 源分片名, 源分片数据版本, 目标变更版本)`；
  - 不变式 2 改为匹配“同一分区、未完成、且 **`源分片数据版本 < 变更块号 ≤ 目标变更版本`**”的变更，输出**源分片名**。不变式 3–5（作用域守卫、先入本地视图再注销、与 `getStatus` 共锁）保持不变，均合理。

---

### M4（第 14 条，必须改）：漏掉“接管先提交”的两处确定未提交 `ABORTED` 出口，且需覆盖非 FINAL 分支

- **计划位置**：`docs/2026-12-19-stateless-fix-plan.md:335-346`
- **代码依据**：`SharedMergeTreeMergeMutateTask.cpp:240-273, 440-455`、`StorageSharedMergeTree.cpp:2294-2328`
- **漏洞分析**：
  1. 计划把可重试枚举 `IntentionLost` 仅限定在提交 multi 的 `intention_check_idx` 失败（`:448-449`）。但当另一副本接管意图并**抢先发布**时，本任务往往在进入提交 multi 之前就会在 `part->renameTo(part->name, false)` 遇 `DIRECTORY_ALREADY_EXISTS`（`:244-249`）或在 `addPartUnderFinalName` 返 `false`（`:269-273`，*“another executor committed it after a takeover”*）直接抛 `ABORTED`。这两处同样是**确定未发送、未提交**（`fail_before_send` 已 `undoTransaction`），按当前枚举会归入“其它”而继续把内部 `ABORTED` 抛给用户——恰恰违背计划自己写的“或者别的副本已经接管并合完...照样抛给用户”。
  2. `StorageSharedMergeTree::optimize()` 有两条执行路径：`:2294-2303`（无 PARTITION 且非 FINAL）与 `:2305-2328`（有 PARTITION 或 FINAL）。计划只写了“复用 `:2305` 已有的循环”，漏了 `:2294` 那条路径（第 2 条正准备给 `:2294` 加重试循环，两条路径应对 `IntentionLost` 统一刷新视图重选）。
- **必须改法**：
  1. 将 `:244-249`（结果目录已存在）和 `:269-273`（结果已被活跃分片覆盖）一并标为可重试的确定未提交原因（归入 `IntentionLost` 或新增 `AlreadyCovered` 枚举值）。
  2. 明确 `optimize()` 的**两条分支**（无 PARTITION/FINAL 与有 PARTITION/FINAL）共享这套“仅对确定未提交的接管/结构变化刷新视图并重选，结果未知绝不重试”的逻辑。

---

## 三、官方依据与自造评估（专项复核）

1. **第 8 条**：20:10 核实准确识别出 `:326` 的 `Check(metadata)` 源自我们自定的 O4-4 而非官方（官方故障点 `smt_commit_merge_change_version_before_op` 对应意图而非 `metadata`），撤掉合并/普通变更的 `Check(metadata)` 并引入官方 RMT `MergeFromLogEntryTask.cpp:186-190` 的“源分片版本 > 本副本版本时推迟”规则，**明显更贴近官方**；同时保留了 INSERT 侧 O4-4 并在第七节诚实登记为我们的协议偏离，没有强行把自造规则包装成官方。
2. **第 15 条**：使用官方 `METADATA_VERSION_FILE_NAME` + `IMergeTreeDataPart.cpp:2066-2070` 先删后写、只在 `detached/` 作为搬运单且在 ATTACH 同事务删除，均紧贴官方。**唯一过度自造且出错的地方正是 M1 那条【推断】的“缺 ALTER 记录就报 `BAD_DATA_PART`”**，删掉该自造检查、只保留对实际存在条目的 `Check` 后即完全符合官方。
3. **第 19 条**：已有官方 RMT（`ReplicatedMergeTreeQueue.cpp:438-441, 681-696`）和 MergeTree（`StorageMergeTree.cpp:1442-1447`）的现成语义，修正 M3 两处偏差即可完全对齐。
4. **第 4、6、10、12、13、17、18 条及事务节**：官方依据与自写代码区分清晰（第 6 条已如实更正第 8 步自改的 `MergeTreeData.cpp` 两处），不修/登记偏离的判断全部站得住；官方文件改动严格收敛在第 4 条的 2 处既有 CLOUD 块（约 5 行）。

---

## 四、建议（不阻塞放行，实现时一并落实）

1. **S1（第 8 条 `prepare` 范围与第 14 条衔接）**：`SharedMergeTreeMergeMutateTask::prepare()` 新增的“任一来源分片 `metadata_version > local_version` 则放回意图”应覆盖**普通合并和普通数据变更（`alter_version == -1`）**两条路径（照 RMT `MergeFromLogEntryTask` / `MutateFromLogEntryTask`）。若同步 `OPTIMIZE` 恰好撞到该 `ABORTED`，可记入第 14 条的 `StructureChanged` 原因以便刷新/重试或有界报错。
2. **S2（第 4 条 `startup` 极小关停窗口）**：`StorageSharedMergeTree::startup()` 先取服务器线程引用再 `restarting_thread.start()` 已消除主要半启动泄漏；若在 `startup_event.tryWait` 期间触发了停机，`registerTable(self)` 前可顺手检查一次 `shutdown_called`（若已停机则直接返回不再注册），更干净。
3. **S3（第 15 条 `detached/` 写 `metadata_version.txt` 细节）**：已核 `MetadataStorageFromKeeperTransaction::rewriteRecord`（`MetadataStorageFromKeeper.cpp:1816-1823`）在节点不存在时会自动创建记录，因此 DETACH 事务里“跳过该文件 + 直接 `writeInlineDataToFile`”无需额外 `createEmptyMetadataFile`；ATTACH 同事务删文件建议用 `unlinkFile(..., /*if_exists=*/ true, /*should_remove_objects=*/ false)` 以兼容不含该文件的老分片与 RESTORE 分片。
