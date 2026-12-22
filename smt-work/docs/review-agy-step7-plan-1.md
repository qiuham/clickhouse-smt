# 第 7 步实施计划审查（`review-agy-step7-plan-1.md`）

审查对象：[2026-12-17-step7-partition-report.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-17-step7-partition-report.md) 第一节（基于 `1cbd60abc`，未写代码）。  
对照依据：[2026-12-16-smt-core-official-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-smt-core-official-design.md)（第 5.4、5.6、5.12、7.1、11 节）及官方开源代码与资料（自写文件不作官方依据）。

---

## 一、设计逻辑漏洞与边界问题（实施前必须补清）

### 1. 本地生效 `makePlan` 漏掉两项硬约束，会导致已删分片复活或滞留
计划只写了“`makePlan` 把被删除范围覆盖的本地活跃分片算进 `to_remove`；范围记录本身不当作要装载的分片”。对应到现有 `SharedMergeTreePartsUpdater.cpp:415-441` 的实现，必须同时补清两条：
1. **`wanted` 必须过滤掉被删除范围覆盖的记录**：在 `ReduceBlockingPartsTask` 收尾完之前，`parts/<p>` 里同时存在删除范围 `{p}_0_{N-1}_MAX_LEVEL_MAX_BLOCK_NUMBER` 和被它覆盖的旧活跃记录 `{p}_a_b_l`。如果 `makePlan` 只跳过了范围记录本身而仍把 `{p}_a_b_l` 放进 `wanted`，尚未拉取过该分片的副本会继续把它算进 `to_load`，把已删除数据重新装进 `Active`。
2. **`to_remove` 对被范围覆盖的本地活跃分片必须绕过 `local_commits` 保护**：`SharedMergeTreePartsUpdater.cpp:436-438` 对新近本地提交有 `isLocalCommitProtected` 跳过移出；一旦分区快照里已经出现覆盖该分片 `[min_block, max_block]` 的删除范围，无论它是否在 `local_commits` 里，都必须直接进 `to_remove`（而块号 `>= N` 的本地新提交不被范围覆盖，仍受保护）。

### 2. 分区命令的结果未知重发判定与设计 5.6 第 5 条冲突，且漏写 TRUNCATE / 空分区 / 跨表边界
计划第 17 行把所有命令合并写为：“结果未知按 `alter_partition_version` 版本判定（同实例同版本 = 没提交，可重做；版本变了 = 结果未知，保留对象）”。这有四处硬缺口：
1. **缺少原分界锁实例存活校验（设计 5.6 第 5 条已定）**：会话栅栏后看到 `alter_partition_version` 仍是同实例同版本 Va 且同 `block_numbers/<p>` czxid 下无该范围记录时，**只有在原分界块号锁实例（`czxid`、`ephemeralOwner`）仍活着时**，才允许用原 `N` 重发。如果原会话已断、分界锁已消失，期间可能有新写入或合并越过 `N`，绝不能用旧 `N` 重发，也不能静默另拿更大的 `N'`（对 DROP/TRUNCATE/MOVE/DETACH 会吞掉命令之后才写入的新数据）——必须按失败报错结束。
2. **分界锁必须在写入删除范围的同一笔 multi 里原子释放**：`DistributedMergePredicate` 靠“提交前 `block_numbers/<p>/block-N` 存在、提交后 `parts/<p>` 出现范围记录”无缝阻止跨 `N` 合并；绝不能先解锁再写范围，否则中间有窗口产生跨 `N` 合并。
3. **`N == 0`（空分区）与 `TRUNCATE` 整笔限制**：
   - `N == 0` 时不得创建 `{p}_0_-1_...`，直接释放分界锁即可（`REPLACE` 目标分区为空时只发布新分片、不写范围；源分区为空且 `allow_replace_partition_from_empty_source=1` 时只写范围、不发布新分片）。
   - `TRUNCATE` 所有非空分区的删除范围和释放分界锁必须在**同一笔 multi** 完成，超 Keeper 单请求上限（`ZBADARGUMENTS`）直接报错，不得拆批部分截断（设计 5.6 第 4 条）。
   - `MOVE PARTITION TO TABLE` 跨两张表，涉及**两张表各自的 `alter_partition_version`**（源表和目标表都要核版本并递增）。
4. **`DROP PART` / `DETACH PART`（单分片命令）规则漏写**：设计 5.6 明确单分片命令**不写假分片删除范围**，而是单笔 multi 核 `parts/<p>/<part>` 的 `locked_by` 为空（被合并意图锁住则报错或重试）、核 `alter_partition_version`、把该分片记录删掉（`DROP PART` 进 `outdated_parts`，`DETACH PART` 先硬链接到 `detached/`），并同步清理该分片对应的 `deduplication_hashes`。计划把 10 个命令合写在一起，未单列单分片路径。

### 3. `DETACH` / `MOVE` / `REPLACE` / `ATTACH` 硬链接与来源挑选边界未写清
1. **同盘前置校验与 Packed 分片**：跨表 `MOVE` / `REPLACE` / `ATTACH ... FROM` 必须校验源表与目标表都是 `SharedMergeTree` 且共用同一个 Keeper 元数据盘（同 Keeper 前缀，磁盘名可不同；不同则拒绝）。若源分片为 Packed 格式，无法按单文件硬链接，须照设计 5.12 整档复制/克隆。同时校验表结构兼容性（注意官方测试 `04150` 明确不照 `MergeTreeData::canReplacePartition` 卡粒度一致，按实际列/分区键兼容检查），且拒绝 `REPLACE PARTITION ALL`（照 RMT `00753`）。
2. **来源记录过滤与锁检查**：`DETACH` / `MOVE` / `REPLACE` 在拿源分界锁并等完 `< N` 在途锁后，直接从 Keeper 读 `parts/<p>`，只挑 `max_block <= N-1` 且**未被已有未收尾删除范围覆盖**的活跃分片记录，逐条检查 `locked_by` 为空（被合并意图占住时不得硬链接后丢失锁协调，须拒绝或等意图释放）并把每个源记录的版本检查放进最终 multi。
3. **目标分片目录碰撞与 `detached/` 消费原子性**：
   - `MOVE` / `REPLACE` / `ATTACH` 分配目标表新块号后，如果目标分区曾被 `FORGET` 或空分区清理重建，磁盘上可能还残留旧分片目录（尚未被 `PartsKiller` 删完），须先检查目标目录是否存在并处理（跳过块号或等/报错，防止 `DIRECTORY_ALREADY_EXISTS` 覆写）。
   - `ATTACH PARTITION` / `ATTACH PART` 消费 `<path_on_disk>/detached/<part>` 时，建议把 `detached/<old>` 到 `<new>` 的 `moveDirectory` 放进与发布 `parts/<p>/<new>` + `Set alter_partition_version` + 删块号锁同一笔 `MetadataStorageFromKeeper` 盘事务 multi；如果改用硬链接再删 `detached/`，结果未知时不能删 `detached/`。同时须说明 `DETACH` 目标 `detached/<part>` 已存在时的处理（照基类加后缀或报错）。
4. **单笔 multi 超上限**：`DETACH`/`MOVE`/`REPLACE` 含大量 Wide 分片硬链接超出 Keeper `max_request_size`（`ZBADARGUMENTS`）时必须整体失败并撤回盘事务，不留部分发布。

### 4. `clearBlocksInPartition` 时机、范围与批量 `ZNONODE` 坑
- **时机**：必须在拿分界锁 `N`、等完 `< N` 在途锁**之后**，写入删除范围 multi **之前**同步执行（这样即使 `SYSTEM STOP REDUCE BLOCKING PARTS`，用同一去重令牌重新写入也能立刻成功，吻合测试计划第 25 行）。
- **范围与防误删**：只删 `deduplication_hashes/<partition_id>_*` 里节点值解析出的分片满足 `0 <= min_block && max_block <= N-1`（或 `stat.czxid < block_numbers/<p>.czxid` 的旧实例残留）的节点，**绝不能删块号 `>= N` 的并发新写入散列**；删除时应带节点 `stat.version`（或 `CheckStat`）以防并发重建同名散列被误删。
- **不要照抄 RMT 的 `clearBlocksInPartition` 批量忽略**：官方 RMT（`StorageReplicatedMergeTree.cpp:9188-9190`）在批删遇到单个 `ZNONODE` 时整批 100 条回滚且直接跳过不重试。SMT 这里必须照 `ReduceBlockingPartsTask` 一样在 `ZNONODE` 时重读去掉已删项再发，否则会漏删散列导致误去重。

### 5. `ReduceBlockingPartsTask` 收尾与合并/删除链的衔接细节
1. **被删活跃记录必须按第 5 步 `OutdatedPartsBatch` 格式写入 `outdated_parts`**：包含记录 `czxid`，才能被 `OutdatedPartsQuorumThread` → `PartsKillerThread` 安全回收对象；被覆盖的 `intention-*` 节点一并删除（不进 `outdated_parts`），且须同步清理范围内可能残留的 `deduplication_hashes`。
2. **收尾删除范围必须循环重读防漏网合并结果**：在删范围记录前，可能有一个早先已启动的合并（源分片全在 `[0, N-1]`）刚好在 `ReduceBlockingPartsTask` 删源分片之前提交了合并结果 `R`（`R` 仍在 `[0, N-1]` 内）。因此收尾必须是循环：分批删当前看到的被覆盖活跃记录/意图 → 直接重读 `block_numbers/<p>`（确认无 `<= N-1` 锁）和 `parts/<p>`（确认无任何被覆盖记录/意图）→ 若仍有则继续批删，直到为空才发 `CheckStat(block_numbers/<p>, czxid)` + `Remove(范围, version)` + 通知。
3. **合并协调器（方式 B）与接管清理**：`SharedMergeTreeMergePredicate` 把范围记录放进 `ActiveDataPartSet` 后自然会阻止新选 `[0, N-1]` 内的合并；但 `SharedMergeTreeMergeSelectingTask::claim` / 接管和 `MergeCoordinator` 的 `prepared` 缓存若看到覆盖它们的删除范围，也应直接跳过/清理，避免做无用合并并与 `ReduceBlockingPartsTask` 竞争。

### 6. `FORGET`、空分区清理的计时基准、通知与旧变更隔离测试边界
1. **空分区计时基准不能用本机内存时钟**：计划没写怎么判断“分区空超过 `shared_merge_tree_empty_partition_lifetime`（86400s）”。若只记在单副本内存里，重启就重置、副本间不一致；应以 Keeper `parts/<p>` 节点的 `stat.mtime`（或 `pzxid` 对应最后修改时间）与 Keeper 当前时间对比（同时核 `parts/<p>` 无子节点且 `block_numbers/<p>` 无锁）。
2. **`FORGET` / 空分区清理的 multi 通知项补全**：删 `parts/<p>` 和 `block_numbers/<p>` 的同一笔 multi 里，必须附带：
   - `Set(block_numbers, "", -1)`（保证 `EphemeralLocksInAllPartitions` 依赖的 `block_numbers` 版本变化生效，设计 5.2 第 2 条）；
   - `Set(parts, "", -1)` 和 `Set(virtual_parts, "", -1)`（保证其他副本的 `PartsUpdater` 及时感知分区消失，不必等周期全量扫描）；
   - 照基类/RMT，先检查本地及 Keeper 确实无活跃/在途分片（Keeper 层若并发出现新锁或新分片，`Remove(parts/<p>)` / `Remove(block_numbers/<p>)` 会自然报 `ZNOTEMPTY` 失败）。
3. **测试项“空分区自动清理重建后旧 ALTER DELETE 不再作用”跨步边界**：`ALTER DELETE`（mutations）属于第 8 步，第 7 步尚未实现。计划必须写明第 7 步如何测试“旧变更隔离”（例如在 Keeper `mutations/` 构造变更条目并核实：读不到变更目录/状态时拒绝清理；分区重建后新 `block_numbers/<p>.czxid` 大于旧变更 `czxid` 从而标记边界），避免在第 7 步提前塞入半套第 8 步代码。

### 7. `FREEZE` 无 `WITH NAME` 在共享盘上的多副本碰撞隐患
查基类 `MergeTreeData::freezePartitionsByMatcher()`（`MergeTreeData.cpp:11669-11695`）与 `Backup.cpp:133-210`：
- `Backup()` 使用 `disk->createHardLink` / `createDirectories` / `existsFileOrDirectory`，与 `MetadataStorageFromKeeper` 兼容。
- **但隐藏坑在于无 `WITH NAME` 的自增号**：`MergeTreeData.cpp:11669-11672` 从**本机盘** `<data>/shadow/increment.txt` 读自增号 `1, 2, ...`，再在共享盘创建 `shadow/<backup_name>/<relative_data_path>/<part>`。因为 `relative_data_path`（即 `path_on_disk`）和 `shadow/` 在所有副本共享，副本 A 和副本 B 各自执行不带 `WITH NAME` 的 `FREEZE` 时都会算出 `backup_name = "1"`，第二个副本会在 `Backup.cpp:146-149` 撞 `DIRECTORY_ALREADY_EXISTS`（带 `WITH NAME '...'` 或同副本递增则正常）。实施时须核实该边界（若不改基类，至少在文档与测试中明确并验证 `WITH NAME` 与 `UNFREEZE` 回收硬链接引用计数）。

---

## 二、官方 Cloud 做法核查与挂接点核对

以下均只依据官方开源代码与官方资料，不引自写文件：

1. **`ReduceBlockingPartsTask` 命名与设置/锁/指标** — **找到痕迹 / 同意**：
   - 设置：`MergeTreeSettings.cpp:1692-1695` `allow_reduce_blocking_parts_task`（说明：`"Background task which reduces blocking parts for shared merge tree tables"`，默认 `true`）；`MergeTreeSettings.cpp:1226-1231` `reduce_blocking_parts_sleep_ms`（说明：`"Sleep time for reduce blocking parts task after no ranges were dropped/replaced"`，默认 `5000`）。
   - 动作锁与 SYSTEM 命令：`ActionLocksManager.cpp:24` `ActionLocks::ReduceBlockingParts = 12`；`InterpreterSystemQuery.cpp:3054-3062` 已有 `STOP_REDUCE_BLOCKING_PARTS` / `START_REDUCE_BLOCKING_PARTS`。
   - 指标与结构字段：`ProfileEvents.cpp:1404-1405` `SharedMergeTreeHandleBlockingParts` / `SharedMergeTreeHandleBlockingPartsMicroseconds`；`FutureMergedMutatedPart.h:27` `blocking_parts_to_remove`。
   - **结论**：类/文件名 `ReduceBlockingPartsTask` 直接对应官方设置名，贴合官方思路，**同意**。

2. **`InterpreterSystemQuery.cpp` 挂接点勘误（小修正）** — **找到痕迹 / 计划描述有偏差**：
   - 计划第 15 行说“在 `InterpreterSystemQuery` 的执行 switch 和 `getRequiredAccessType` 里接线（两处）”。
   - 查源码：`InterpreterSystemQuery.cpp:3054-3062` 的查询级 `getRequiredAccessType()` **官方已经写好了** `STOP_REDUCE_BLOCKING_PARTS` / `START_REDUCE_BLOCKING_PARTS`，不需要重复加；实际缺失需要补在 `#if CLICKHOUSE_CLOUD` 块的是**三处**（均紧邻已有的 `VirtualPartsUpdate`）：
     1. `L220` 附近补 `extern const StorageActionBlockType ReduceBlockingParts;`；
     2. `L284-288` 辅助函数 `getRequiredAccessType(StorageActionBlockType)` 补 `ReduceBlockingParts` 分支；
     3. `L917-924` 执行 `switch` 补 `STOP_REDUCE_BLOCKING_PARTS` / `START_REDUCE_BLOCKING_PARTS`。

3. **`getTableSharedID()` 返回 `<表>/path_on_disk`** — **找到官方同类写法 / 同意（带 1 处细节建议）**：
   - 官方虚函数：`MergeTreeData.h:1501` `virtual String getTableSharedID() const { return ""; }`；RMT 实现在 `StorageReplicatedMergeTree.cpp:10553-10571`（从 Keeper 读建表时写入的固定 UUID 串）；调用方在 `Freeze.cpp:34`（写 `FreezeMetaData` 单行元数据）、`MergeTreeData.cpp:11492`、`MutateTask.cpp:2941, 3270`。
   - 官方 SMT 无公开 `getTableSharedID()` 实现痕迹，但 `docs/official-sources/web/60-github-keeper-layout-and-metadata.md:199-200` 证实 `<表>/path_on_disk` 节点存在且全副本共享稳定。
   - **建议**：`path_on_disk` 含路径斜杠（如 `shared_merge_tree/<uuid>/`），虽 `Freeze.cpp` 仅按单行文本读写，但若去掉末尾 `/` 或只取其中的 `<uuid>`，更贴近 RMT 返回纯 UUID 的形态，也避免将来被拼入文件名或 Keeper 节点名时斜杠出问题；未读到前返回空串符合基类语义。**同意方向**。

4. **`FORGET` 照 `forgetPartition`** — **找到官方接口与 RMT 同类写法 / 同意**：
   - 官方基类虚函数：`MergeTreeData.h:1946` `virtual void forgetPartition(const ASTPtr & partition, ContextPtr query_context)`；RMT 实现在 `StorageReplicatedMergeTree.cpp:8458-8476`（删 `block_numbers/<p>`，`ZNONODE` 抛 `CANNOT_FORGET_PARTITION`），基类 `MergeTreeData.cpp:8423-8429` 先检查本地分片。
   - 官方测试 `02995_forget_partition.sh` 与设计 5.12 吻合：SMT 先同步收尾删除范围、核 `parts/<p>` 空，再原子删 `parts/<p>` 和 `block_numbers/<p>`（加上述父节点通知），有活跃分片报 `CANNOT_FORGET_PARTITION`。**同意**。

5. **漏提的官方 Cloud 相关设置** — **找到痕迹 / 须确认接不接**：
   - `Settings.cpp:8550` 存在官方会话设置 `shared_merge_tree_sync_parts_on_partition_operations`（默认 `true`，说明：分区操作后同步更新本副本虚拟分片视图，保证操作后立刻可见）。计划只提了 `allow_replace_partition_from_empty_source`（`Settings.cpp:4717`），漏提了这个 SMT 专属设置。建议在第 7 步直接接上：为 `true` 时在分区命令提交成功后主动触发一次本副本 `parts_updater` 追平，既符合官方设置语义，也能消除测试里的等待竞态。

---

## 三、计划末尾 5 个“无痕迹点”逐条结论

1. **删除范围五种命令共用一套假分片布局** — **找到部分线索 / 同意（保留【推断】标注）**  
   - 线索：`MergeTreeSettings.cpp:1226-1231`（`reduce_blocking_parts_sleep_ms` 说明明确写 `"after no ranges were dropped/replaced"`）、`MergeTreePartInfo.h:125-129`（`isFakeDropRangePart()` 注释提到了 `REPLACE/MOVE PARTITION`）、`FutureMergedMutatedPart.h:27`（`blocking_parts_to_remove`）、RMT `StorageReplicatedMergeTree.cpp:10261-10323`（DROP/DETACH/TRUNCATE/REPLACE/MOVE 均走假分片 `DROP_RANGE`）。
   - 注意须严格遵守设计 5.6：**仅限 5 个分区级命令**（DROP PARTITION / TRUNCATE / DETACH PARTITION / REPLACE / MOVE），单分片 `DROP PART` / `DETACH PART` 不写假分片范围。

2. **范围记录的字段（只确定名字 `{p}_0_{N-1}_MAX_LEVEL_MAX_BLOCK_NUMBER` 和 `mutation = MAX_BLOCK_NUMBER`，其余照 RMT 假分片）** — **找到部分痕迹（名称规则）/ 同意（节点值字段保留【推断】）**  
   - 名称规则有官方依据：`StorageReplicatedMergeTree.cpp:7226-7290`（`getPartNamePossiblyFake`、`getFakePartCoveringAllPartsInPartition`）、`MergeTreePartInfo.h:84-90, 125-129`（`MAX_LEVEL` + `MAX_BLOCK_NUMBER` 保证覆盖范围内任意 level/mutation 的分片且可被 `ActiveDataPartSet` 识别）。
   - Keeper 节点值里存的额外元数据无官方痕迹，保持精简（如类型/来源或与普通记录兼容的最小结构）即可，同意。

3. **`ReduceBlockingPartsTask` 收尾的批大小和“大范围连小范围一起删”的做法** — **未找到痕迹 / 同意（须补两项细节）**  
   - 官方仅暴露了任务开关和休眠时间，未公开批大小与重叠范围归并策略。
   - **同意**“大范围连同被其覆盖的小范围一起删”（`MergeTreePartInfo::contains` 对同为 `MAX_LEVEL` 的大范围天然返回 `true`，且小范围覆盖的记录必然全在大范围内，顺手清理可避免多余轮次）。
   - 批大小须照第 5 步受 `keeper_multiread_batch_size` 限制并在超 `max_request_size` 时折半重发；且删范围前必须按第一节第 5 条循环重读直到无残留。

4. **FORGET、空分区清理的 multi 细节（节点顺序）** — **未找到 SMT 私有痕迹 / 同意方向（须按第一节第 6 条补全通知与计时）**  
   - RMT 只删 `block_numbers/<p>`（`StorageReplicatedMergeTree.cpp:8458-8476`），SMT 额外要删 `parts/<p>`，两者放同一笔 multi 原子删除很合理。
   - 必须补上 `Set(block_numbers, "", -1)`、`Set(parts, "", -1)`、`Set(virtual_parts, "", -1)` 通知，并用 Keeper `parts/<p>` 的 `stat.mtime` 判定 `shared_merge_tree_empty_partition_lifetime`。

5. **FREEZE 在共享盘上的影子目录布局（照基类，不另定）** — **找到基类官方实现 / 同意（须注意无 `WITH NAME` 多副本冲突边界）**  
   - `MergeTreeData.cpp:11645-11807`、`Freeze.cpp`、`Backup.cpp:133-210` 全部走 `IDisk` 硬链接接口，可复用基类，不另造布局。
   - 但须记录并验证第一节第 7 条指出的 `shadow/increment.txt` 留在本地盘导致“多副本无 `WITH NAME` 撞 `shadow/1/`”的边界。
