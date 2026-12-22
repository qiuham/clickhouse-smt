# 第 4 步（合并方式 A）代码审查报告（第 1 轮）

审查对象：`ClickHouse-official` 分支 `smt-official` 相对 `ccb3156f1` 的未提交改动（0 个官方文件改动；新增 `MergeMutateIntention.cpp`、`SharedMergeTreeMergeSelectingTask.{h,cpp}`、`SharedMergeTreeMergeMutateTask.{h,cpp}`，修改 `MergeMutateIntention.h`、`StorageSharedMergeTree.{h,cpp}`、`SharedMergeTreePartsUpdater.cpp`、`SharedMergeTreeRestartingThread.cpp`、`SharedMergeTreeSink.cpp`、`StorageSystemVirtualParts.cpp`）。  
依据：设计稿第八稿（3、4.2–4.3、5.5、11 步 4、12.3 节）、实现报告 `docs/2026-12-16-step4-merge-a-report.md` 及官方源码/资料痕迹。

结论：**暂不放行**，存在 6 项必须改（含计数器泄漏导致后台合并永久停摆、结果未知路径可能删已提交分片或永久锁死意图、接管未核 `czxid` 可覆写活副本新意图、`OPTIMIZE TABLE` 无参分支失效）。

---

## 一、必须改

### M1：`running_merges` 计数器在失败/取消/调度满时永久泄漏，导致后台合并卡死
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1150-1169`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:70-82`；对比 `src/Storages/MergeTree/MergeTreeBackgroundExecutor.cpp:245-256, 391-414`、`src/Storages/MergeTree/BackgroundJobsAssignee.cpp:71-76`。
- **问题**：`scheduleDataProcessingJob()` 先 `++running_merges`，但 `--running_merges` 仅在 `onCompleted()` 回调里执行。以下三种情况 `onCompleted()` **永远不会调用**：
  1. 任意后台合并在 `executeStep()` 抛异常（被接管、`DIRECTORY_ALREADY_EXISTS`、`SYSTEM STOP MERGES`、结构变更、Keeper 瞬断）：`MergeTreeBackgroundExecutor::routine()` 进 `catch (...)` 只调 `item->cancel()` 和 `release_task()`，不调 `onCompleted()`。
  2. `partialShutdown()` 调 `background_operations_assignee.finish()` 取消排队中/执行中任务：同样只调 `cancel()`，不调 `onCompleted()`。
  3. `assignee.scheduleMergeMutateTask(task)` 返回 `false`（全服合并池满）：未检查返回值，不仅漏减 `running_merges`，还把已出队的 `claimed` 丢弃并错返回 `true`。
- **后果**：每失败或取消一次合并 `running_merges` 永久 +1，累计达到合并池上限（默认 16）后 `canClaimMoreMerges()` 恒为 `false`，整表后台合并彻底停摆。
- **改法**：
  1. 检查 `assignee.scheduleMergeMutateTask(task)` 返回值；返回 `false` 时不递增（将 `claimed` 放回 `claimed_merges` 队头）并返回 `false`。
  2. 在 `SharedMergeTreeMergeMutateTask` 析构或由一次性的 `finish_once` 守卫（覆盖 `onCompleted()`、`cancel()` 和析构）保证无论成功、异常还是取消都恰好执行一次 `--running_merges` 与触发调度。

### M2：`SharedMergeTreeMergeMutateTask::commit()` 结果未知路径会误删已提交分片或永久锁死意图
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp:165-175, 262-292`；对比 `src/Storages/MergeTree/IMergeTreeDataPart.cpp:1120-1147`。
- **问题**：
  1. **重读遇 Keeper 异常未清 `part->is_temp`（可能误删已提交对象）**：`L267` `getZooKeeper()` 或 `L268` `tryGet` 抛异常、以及 `L271` 抛 `KeeperException` 时，未执行 `unregister(); part->is_temp = false;`。此时 `part` 目录名已被改为最终名而 `is_temp == true`。析构进入 `IMergeTreeDataPart::removeIfNeeded()`：
     - 对普通分区名必打 `LOG_ERROR("~DataPart() should remove part ... Too suspicious")`；
     - **若分区 ID 以 `"tmp"` 开头（如 `tmp_0_2_1`），`IMergeTreeDataPart.cpp:1131` 的 `startsWith(file_name, "tmp")` 为真，会直接执行 `remove()` 删掉刚提交成功的共享分片目录和 S3 对象！**
     - 同时该分支未记 `part_log`，且对短暂 Keeper 断连直接放弃而非在重试上限内退避重试。
  2. **达 `MAX_COMMIT_ATTEMPTS` 且意图未变时永久锁死意图**：`L278-286` 把 `attempt_number + 1 < MAX_COMMIT_ATTEMPTS` 写在 `if` 条件里。当第 20 次重读证实**意图仍是本副本原 `czxid` 与原 `version`**（即 100% 证明本次未提交）时，代码落入 `L281-286` 设为 `claimed->finished = true` 且不 `undoTransaction()`、报 `UNKNOWN_STATUS_OF_INSERT`。由于本副本仍在线、其他副本无法接管，且 `finished = true` 跳过了 `~ClaimedIntention()` 释放，导致**该意图和全部来源分片被永久锁死直到本副本重启**，同时泄漏上传对象。
  3. **`renameTo` 非 `DIRECTORY_ALREADY_EXISTS` 异常漏撤对象**：`L171` 仅在 `DIRECTORY_ALREADY_EXISTS` 时调 `undoTransaction()`；提交前任何异常均从未发过 multi，应统一 `undoTransaction()` 避免泄漏对象。另 `L289` 应仅在确定未提交的返回码（`Coordination::isUserError(outcome.code) || outcome.code == ZBADARGUMENTS`）时才 `undoTransaction()`，非硬件且非用户错误按未知处理、不删对象。
- **改法**：
  - 硬件错误分支的重读也放在重试循环内（遇短暂 Keeper 错继续退避重试）；若仍无法判定而退出，务必在抛错前执行 `unregister(); part->is_temp = false; write_part_log(...);`，且只在“已读到意图消失或已易主”时才置 `claimed->finished = true`（若根本没读到，留给 `~ClaimedIntention()` 按原 `czxid+version` 安全尝试释放：若已提交则意图已不在，释放自然返回）。
  - 若重读确认意图仍是原 `czxid + version` 但重试次数用尽，此时已确定未提交：执行 `unregister(); part->getDataPartStorage().undoTransaction();`，保持 `claimed->finished = false` 让析构释放意图并报 `ABORTED`。

### M3：`takeOverIntentions()` 未核对意图 `czxid`（可覆写活副本新意图）、缺少父节点通知且无上限约束
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:472-529`。
- **问题**：
  1. **`L494` 未核 `czxid`**：`zookeeper->trySet(path, taken.toString(), record.stat.version)` 的 `record` 来自可能滞后的 `parts_updater.getVirtualParts()`。若旧意图（version 0）已完成或释放，另一活副本刚以相同 `result_name` 建了新意图（同样 version 0），`trySet(..., 0)` 会**直接覆写活副本的新意图**，把它改成旧意图的 `id` 和 `sources`。违反设计 5.5“核对意图时核同一个创建实例（czxid）、领取者和锁后版本，不只看同名同版本”。
  2. **缺少通知与会话检查**：单纯 `trySet` 子节点不改变 `parts/<p>` 的 `(czxid, version, cversion, pzxid)`，其他副本的 `VirtualParts` 按分区 stat 缓存不会感知接管，`system.virtual_parts.assigned_replica` 滞后；且 `trySet` 未带 `check_session_valid = true`。
  3. **重读未核实例和版本、且未受 `canClaimMoreMerges()` 限制**：`L499-502` 未校验 `read->intention_czxid == record.stat.czxid && read->intention_version == record.stat.version + 1`；合并池满时仍无上限接管并堆进 `claimed_merges`。
- **改法**：
  - 改用 `tryMulti`（`check_session_valid = true`）：`CheckStat(path, record.stat.version, record.stat.czxid)` + `Set(path, taken.toString(), record.stat.version)` + `Set(partition_path, "", -1)` + `Set(virtual_parts, "", -1)`。
  - 重读时校验 `intention_czxid == record.stat.czxid && intention_version == record.stat.version + 1`。
  - 接管执行新任务前检查 `storage.canClaimMoreMerges()`（已满时暂不接管，留给空闲副本或下一轮）。

### M4：`OPTIMIZE TABLE t`（无 `PARTITION` 且无 `FINAL`）传入空串导致必然失败，且漏传 `optimize_skip_merged_partitions`
- **位置**：`src/Storages/StorageSharedMergeTree.cpp:1363-1370`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:263-285, 355-370`。
- **问题**：
  1. `optimize()` 在 `partition_ids.empty() && !final` 分支调用 `merge_selecting_task.selectAndClaimInPartition({}, false, ...)`。但该函数形参是 `const String & partition_id`（构造空串 `""`），再传给 `select(const std::optional<String> & partition_id, ...)` 时变成**有值的 `std::optional<String>("")`**，而非 `std::nullopt`。导致 `select()` 里的 `if (partition_id)` 恒为真，永远按分区名 `""` 调 `selectAllPartsToMergeWithinPartition`，普通表（分区名如 `all`、`202401`）必定失败。
  2. 修完上述传参后，`select(std::nullopt, false)` 会走 `selectPartsToMerge()`，可能返回多个 choice，此时 `L362` 的 `chassert(choices->size() == 1)` 会在 debug/sanitizer 下触发断言崩溃。
  3. `SharedMergeTreeMergeSelectingTask.cpp:284` 硬编码 `/*optimize_skip_merged_partitions=*/ false`，未按设计 5.5 共通规则传入会话设置 `optimize_skip_merged_partitions`（对照 `StorageReplicatedMergeTree.cpp:6607`）。
- **改法**：`selectAndClaimInPartition`（或统一入口）第一个参数改为 `const std::optional<String> & partition_id` 并增加 `bool optimize_skip_merged_partitions`；`optimize()` 在无分区无 `FINAL` 时传 `std::nullopt` 并透传 `settings[Setting::optimize_skip_merged_partitions]`；`L362` 改为 `chassert(!choices->empty())`（无指定分区时取首个可构造/可领取的 choice）。

### M5：`claim()` 创建后未核 `version == 0` 且未核分区实例；`releaseIntention()` 存在越权释放与异常丢任务
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:402-448`、`src/Storages/StorageSharedMergeTree.cpp:1286-1308`。
- **问题**：
  1. **`claim()` (`L443-448`)**：`tryMulti` 返回 `ZOK` 后再 `exists(intention_path, &intention_stat)`：
     - 若期间已被接管（如 `smt_force_takeover_predicate_true`），`intention_stat.version` 已是 1，`L447` 会把接管者的 version 1 记成自己的版本，后续就能越权提交；
     - 若期间已被接管并完成删除，`L445` 抛 `LOGICAL_ERROR` 而非返回 `nullptr`；
     - `L402-420` 未带 `CheckStat(partition_path, -1, state.partition_czxid)`，读完来源后若分区删掉重建出同名 version 0 记录，会锁到新分区实例的来源。
  2. **`releaseIntention()` (`L1286-1308`)**：
     - `L1287` `readIntentionState(...)` 不在 `try` 块中，Keeper 瞬断抛异常会直接逃出：`~ClaimedIntention()` 在 `MergeMutateIntention.cpp:73` 吞掉异常且**未入 `pending_intention_releases`**（意图泄漏）；`retryPendingIntentionReleases()` (`L1307`) 则会中断整个循环、**丢弃剩余全部待释放意图**。
     - `L1288-1290` 冲突重读未核 `read->intention_version == state.intention_version`。若意图被别副本接管（v0→v1）后对方宕机、又被本副本同代接回（v1→v2），旧句柄（v0）的 `releaseIntention()` 会把本副本正在执行的 v2 意图删掉（违背设计 5.5“接管后不凭同一副本名接回”）。
- **改法**：
  - `claim()` 的 multi 加入 `CheckStat(partition_path, -1, state.partition_czxid)`；`ZOK` 后用 `tryGet` 确认节点存在、`id == intention.id` 且 `stat.version == 0`，否则视为已被接管/消失返回 `nullptr`。
  - `releaseIntention()` 将 `readIntentionState` 包在 `try/catch` 中（出错则 `break` 进入 `pending_intention_releases`）；且要求 `read->intention_version == state.intention_version`（仅在意图实例与版本未变、来源版本变动时才重试）。

### M6：`pickWeightedRandomPartitions()` 过滤掉单分片分区，导致后台单分片 TTL 合并永远无法运行
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:133-141`。
- **问题**：`if (number > 1)` 无条件跳过只有 1 个活跃分片的分区。表配置了 TTL（如 `TTL ... DELETE` / `RECOMPRESS` / `ttl_only_drop_parts`）时，仅剩 1 个分片的分区再也不会进入 `partitions_hint`，后台 TTL 合并永远不被选中（第 4 步测试第 9 节靠手动 `OPTIMIZE FINAL` 绕过了该函数）。
- **改法**：表存在 TTL（`metadata_snapshot->hasAnyTTL()`）时允许 `number >= 1` 的分区参与抽样（或在无 TTL 时才按 `number > 1` 过滤）。

---

## 二、建议

1. **接管保留 `final` 与 `merge_type`，`renameTo` 前清目标缓存**：
   - `MergeMutateIntention.h:35-45` 与 `SharedMergeTreeMergeSelectingTask.cpp:517-518` 未记录 `final` 和 `merge_type`。`MergeTask.cpp:3422` 检查 `cleanup && future_part->final`、`MergeTask.cpp:781` 检查 `merge_type == MergeType::TTLDrop`，接管 `OPTIMIZE FINAL CLEANUP` 或 TTL 合并会丢失语义。建议一并序列化并在接管构造 `future_part` 时恢复。
   - `SharedMergeTreeMergeMutateTask.cpp:167`：`part->renameTo(part->name, false)` 前参照 `SharedMergeTreeSink.cpp:635` 先 `invalidateCache(fs::path(storage.getRelativeDataPath()) / part->name)`，防止旧分区同名目录的残留缓存误报 `DIRECTORY_ALREADY_EXISTS`。
2. **重启后主动清理本副本前世遗留意图**：设计 5.5 要求副本重启后先清自己前世（`replica == 自己 && replica_generation != 当前`）的意图。目前只靠 `takeOverIntentions()`，若开了 `shared_merge_tree_disable_merges_and_mutations_assignment = 1` 或 `SYSTEM STOP MERGES` 则本副本不会释放自己前世意图。建议激活后（或在 `run()` 不受分配开关拦截处）主动释放一次前世意图。
3. **补齐 `OPTIMIZE CLEANUP` 校验与 `ProfileEvents`**：参照 `StorageReplicatedMergeTree.cpp:6692-6697` 拒绝非 `ReplacingMergeTree` 的 `CLEANUP`；`SharedMergeTreeMergeMutateTask.cpp:226` 写 `outdated_parts` 批时递增 `ProfileEvents::SharedMergeTreeMergePartsMovedToOudated`（按来源数）。
4. **减少热路径 Keeper 读与防御性解析**：`SharedMergeTreeMergeSelectingTask.cpp:296` 每次 `select()` 都读 `replicas` 全部 `is_active`（建议后续复用副本集缓存，或 `replicas_per_range == 0` 时跳过）；`MergeMutateIntention.cpp:54,59` 用 `push_back` 替代直接 `resize(count)` 防异常节点触发大内存分配。
5. **补齐测试覆盖**：补充无 `PARTITION` 无 `FINAL` 的 `OPTIMIZE TABLE`、`optimize_skip_merged_partitions = 1`、后台单分片 TTL 合并、连续合并失败超过合并池上限次（回归 M1）、以及两副本真撞同一范围领取冲突（报告第六节第 10 项冲突次数为 0）的测试。

---

## 三、第四节 7 条待定点意见

1. **待定 1（提交子请求数：`g + k + 8` vs `g + 2k + 9`）**：
   - **痕迹**：无公开痕迹；Keeper 的 `RemoveRequest` 确实只支持 `version`、不支持 `czxid`。
   - **建议**：在同一个分区实例（`CheckStat(parts/<p>, -1, partition_czxid)` 未变）内，来源分片记录（块号单调、层级递增）被删后**不可能**在同分区实例内以同名重建；唯一可能同名以 `version=0` 重建的是意图节点 `intention-<name>`。因此只需 `CheckStat(parts/<p>, -1, partition_czxid)`（1 条）+ `CheckStat(intention, v, czxid) + Remove(intention, v)`（2 条）+ `k` 条 `Remove(source_i, locked_v)`，总计 **`g + k + 10`**——既严格满足“核对同一实例（czxid）”，又避免子请求数随 `k` 翻倍（大合并如 `k=100` 省 100 条子请求），同时补齐了对分区实例的核验。**建议改为 `g + k + 10` 并同步更新设计 12.3**。
2. **待定 2（意图与 `outdated_parts/batch-` 文本格式）**：
   - **痕迹**：无公开格式痕迹（仅有 `shared_merge_tree_use_outdated_parts_compact_format` 设置名）。
   - **建议**：`format version: 1` 逐行文本清晰简洁，**同意保留**；建议顺手在意图格式补上 `merge_type` 与 `final` 字段（见建议 1）。
3. **待定 3（`smt_merge_mutate_intention_freeze_in_destructor` 含义）**：
   - **痕迹**：`src/Common/FailPoint.cpp:62` 定义为 `ONCE(smt_merge_mutate_intention_freeze_in_destructor)`，**不是 `PAUSEABLE` / `PAUSEABLE_ONCE`**（对照同文件 `:58-60`）。
   - **建议**：官方为单次触发（`ONCE`），不会是无限暂停门，而是单次跳过/延迟释放以制造意图残留窗口。当前“入队 `pending_intention_releases` 由后台下轮重试释放”不阻塞析构线程、契合 `ONCE` 语义，**同意保留**。
4. **待定 4（领取上限）**：
   - **痕迹**：方式 A 无单独设置；但方式 B 的 `shared_merge_tree_merge_coordinator_merges_prepare_count` 说明（`SettingsChangesHistory.cpp:1525`、`MergeTreeSettings.cpp:2153`）明确以 `max merge tasks per replica`（单副本最大合并任务数）为基准。
   - **建议**：按 `getMergeMutateExecutor()->getMaxTasksCount()` 约束单副本 `claimed_merges.size() + running_merges` 与官方口径一致，**同意**（需先修 M1 与 M3）。
5. **待定 5（接管后本地缺来源）**：
   - **痕迹**：无官方痕迹。
   - **建议**：直接放弃意图让其他副本重选（并可顺手 `parts_updater.trigger()` 让本副本补齐）最简单且无阻塞/死锁风险，**同意**。
6. **待定 6（`pickWeightedRandomPartitions` 权重）**：
   - **痕迹**：`docs/official-sources/web/62-github-parts-lifecycle-mutations.md:150` 仅证实函数名与 `PartitionIdsHint` 类型，无权重公式痕迹。
   - **建议**：按本地活跃分片数加权无放回抽样合理，**同意**，但必须修 **M6**（有 TTL 时不跳过单分片分区）。
7. **待定 7（被接管旧 worker 报错：`DIRECTORY_ALREADY_EXISTS` vs `ABORTED`）**：
   - **痕迹**：全仓测试与官方文档无此场景错误码断言；但 `MergeTreeBackgroundExecutor.cpp:198-201` 仅对 `ErrorCodes::ABORTED` 打 `LOG_DEBUG`，其余错误码（含 `DIRECTORY_ALREADY_EXISTS`）都会打 `LOG_ERROR`（报告第六节末尾日志已印证）。
   - **建议**：**建议统一转为 `ErrorCodes::ABORTED`**。理由：旧 worker 在 `renameTo` 撞目录与在 `tryCommitTransaction` 撞意图版本本质上是同一事件（被接管/结果已提交），仅差几毫秒竞态；统一报 `ABORTED`（并在 `renameTo` 撞目录后保持 `undoTransaction()`）既消除后台无害 `LOG_ERROR` 污染测试日志，又使旧 worker 的报错契约一致。
