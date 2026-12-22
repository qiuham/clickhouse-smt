# 第 4 步（合并方式 A）代码复审报告（第 2 轮）

审查对象：`ClickHouse-official` 分支 `smt-official` 相对 `ccb3156f1` 的未提交改动（0 个官方文件改动；7 个修改文件 + 5 个新文件），对照报告 `docs/2026-12-16-step4-merge-a-report.md` 第八节、第 1 轮审查 `docs/review-agy-step4-code-1.md` 与 `docs/review-openai-step4-code-1.md`。

结论：**不放行**。上一轮两家全部必须改（agy M1–M6、openai 1–3）和 5 项建议均已正确落实；但本轮新增改动引入了 **2 项必须改**（`optimize_skip_merged_partitions` 丢失 `NOTHING_TO_MERGE` 导致每个已合并分区空等 120 秒且阻断后续分区；新引入的 `live_intentions` 未做引用计数，同意图被接走再接回时会误删正在执行的意图）。两项均为小改，修完即可放行。

---

## 一、第 1 轮必须改核查结果

| 项目 | 核查结论 | 代码位置 |
|---|---|---|
| agy M1：`running_merges` 泄漏 | **已改对**。`SharedMergeTreeMergeMutateTask` 构造 `++running_merges`、析构 `--running_merges`，且构造时预计算 `query_id`（避免 `cancel()` 后空指针崩溃）；`scheduleMergeMutateTask` 返回 `false` 时 `takeClaimed()` 放回队头并返回 `false` | `SharedMergeTreeMergeMutateTask.cpp:57-78`、`StorageSharedMergeTree.cpp:1160-1184` |
| agy M2 / openai 2：`commit()` 结果未知与重读退出 | **已改对**。拆分 4 种结局；重读纳入重试循环；`renameTo` 任意失败一律 `undoTransaction()`；仅用户错误与 `ZBADARGUMENTS` 判 `NotCommitted`；达重试上限且意图原实例未变时判 `NotCommitted` 撤对象并释放意图；真正 `Unknown` 时清 `is_temp`、保留对象、由持有者按原实例版本安全尝试释放 | `SharedMergeTreeMergeMutateTask.cpp:192-213, 279-411` |
| agy M3 / openai 1：`takeOverIntentions()` | **已改对**。改用带 `check_session_valid = true` 的 `tryMulti`（`CheckStat(czxid, version)` + `Set` + 两个通知 `Set`）；重读核 `czxid` 与 `version + 1`；受 `canClaimMoreMerges()` 约束；确认接管后置 `claimed->finished = false`，缺来源或未全锁时由析构释放意图并解锁来源 | `SharedMergeTreeMergeSelectingTask.cpp:501-561` |
| agy M4：无参 `OPTIMIZE` 与 `optimize_skip_merged_partitions` | **主体已改对，但引入新问题 N1**。无分区无 `FINAL` 正确传 `std::nullopt` 走 `selectPartsToMerge(aggressive=true)` 并支持多 choice 遍历；`CLEANUP` 校验已加；但透传 `optimize_skip_merged_partitions` 时丢弃了 `NOTHING_TO_MERGE` 原因（见下方 N1） | `StorageSharedMergeTree.cpp:1368-1427`、`SharedMergeTreeMergeSelectingTask.cpp:266-288, 362-381` |
| agy M5：`claim()` 与 `releaseIntention()` | **主体已改对，但配套机制引入新问题 N2**。`claim()` 加了 `CheckStat(parts/<p>, czxid)` 且 `ZOK`/硬件错后统一重读核 `id/replica/generation/version==0/partition_czxid/全部来源已锁`；`releaseIntention()` 改为 `noexcept` 且冲突重读核 `intention_version` 不变。但为配合“只认同一版本”新增的 `live_intentions` 未做引用计数（见下方 N2） | `SharedMergeTreeMergeSelectingTask.cpp:417-465, 565-592`、`StorageSharedMergeTree.cpp:1240-1340` |
| agy M6：单分片 TTL | **已改对**。有 TTL 时保留单分片分区，并按 `MergeFromLogEntryTask` 在入 `MergeList` 前补了 `bookMergeWithTTL()` | `SharedMergeTreeMergeSelectingTask.cpp:134-142`、`SharedMergeTreeMergeMutateTask.cpp:153-155` |
| openai 3：发布后本地提交失败 | **已改对**。发布后路径一律不 `undoTransaction()`；`CommittedByRead` 与 `transaction.commit()` 抛错统一走 `use_shared_part()`，先清 `is_temp`、再撤工作集、从共享树装载 | `SharedMergeTreeMergeMutateTask.cpp:414-453` |

---

## 二、关于子请求数（`g + 2k + 9` vs `g + k + 10`）的裁定

**子代理的理由成立，同意保留提交 `g + 2k + 9`（及意图 `k + 5`）。**
- 核实 `StorageSharedMergeTree.cpp:911-949`：`block_numbers/<p>` 与 `parts/<p>` 是两个独立的 Keeper 节点，生命周期与 `czxid` 彼此独立；当前设计稿与第 7 步尚未约束二者必须原子同步重建。若 `block_numbers/<p>` 被删后重建归零而 `parts/<p>` 保持原实例，同名分片节点可在同一 `parts/<p>` `czxid` 下被重新创建并被新意图锁到相同的锁后版本，此时仅核 `parts/<p>` 的 `czxid` 加上带版本的 `Remove` 确实挡不住。
- 每个来源保留 `CheckStat(version, czxid)` + `Remove(version)` 自包含、直接满足设计 5.5“核同一个创建实例（czxid）”，不依赖第 7 步假设。后续需把设计稿 12.3 节的估算数字同步改为意图 `k + 5`、提交 `g + 2k + 9`。

---

## 三、本轮新增必须改

### N1：`optimize_skip_merged_partitions = 1` 丢失 `NOTHING_TO_MERGE`，导致已合并分区空等 `lock_acquire_timeout`（默认 120s）并中断后续分区
- **位置**：`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:362-369`、`src/Storages/StorageSharedMergeTree.cpp:1406-1427`；对照 `src/Storages/MergeTree/MergeTreeDataMergerMutator.cpp:376-387`、`src/Storages/StorageMergeTree.cpp:1865-1868`、`src/Storages/StorageReplicatedMergeTree.cpp:6635-6638`。
- **问题**：
  1. 当分区已合为单个 `level > 0` 分片且 `optimize_skip_merged_partitions = 1` 时，`selectAllPartsToMergeWithinPartition` 返回 `SelectMergeFailure{.reason = SelectMergeFailure::Reason::NOTHING_TO_MERGE, ...}`。
  2. `selectAndClaimForOptimize()` (`L368-369`) 只保留了 `explanation`，丢掉了 `reason`。
  3. `StorageSharedMergeTree::optimize()` (`L1410-1426`) 在 `final == true` 时每 200ms 重试直到超过 `lock_acquire_timeout`（默认 **120 秒**！）：
     - 每个已合并分区都会白等整整 120 秒；
     - 等完超时后，默认 `optimize_throw_if_noop = 0` 下 `handle_failure` 返回 `false`，`L1422` 直接 `return false` **中止整个多分区 `OPTIMIZE FINAL`**，后面的未合并分区根本不会合并；
     - `optimize_throw_if_noop = 1` 下还会对已合并分区误抛 `CANNOT_ASSIGN_OPTIMIZE`（违背官方 MT/RMT 中 `NOTHING_TO_MERGE` 立即跳过、不报错的语义）。
- **改法**：
  - 让 `selectAndClaimForOptimize()` 返回 `std::expected<ClaimedIntentionPtr, SelectMergeFailure>`（保留 `reason`）。
  - 在 `optimize()` 的循环中：若 `claimed.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE`，**立即 `break` 继续下一分区**（不等待、不调 `handle_failure`）；无分区无 `FINAL` 分支遇 `NOTHING_TO_MERGE` 同样直接返回 `true`。
  - 在 `step4_test.sh` 第 14 节补测多分区（一分区已合并 + 一分区未合并）下 `OPTIMIZE TABLE ... FINAL SETTINGS optimize_skip_merged_partitions = 1, optimize_throw_if_noop = 1` 能快速完成并合并未合并分区。

### N2：`live_intentions` 使用 `unordered_set` 未计数，意图被接走再接回本副本时会误删正在执行的意图
- **位置**：`src/Storages/StorageSharedMergeTree.h:228`、`src/Storages/StorageSharedMergeTree.cpp:1324-1340`、`src/Storages/SharedMergeTree/MergeMutateIntention.cpp:78-84`、`src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.cpp:439, 517-520, 565-592`。
- **问题**：
  1. 本轮为配合 M5 新增了 `live_intentions`（`std::unordered_set<String>`）与 `releaseOwnLeftIntentions()`。
  2. 设 R1 领取意图 `U`（`live_intentions.insert(U)`）；随后 R2 接管 `U`（如 `smt_force_takeover_predicate_true`）。若在 R1 旧任务析构前 R2 失活、R1 又通过 `takeOverIntentions()` 接回 `U`（此时 `intention.replica == R2 != R1`，`L520` 再次 `insert(U)` 对 `unordered_set` 无效果），当 R1 旧的 `ClaimedIntention` 析构调 `unregisterLiveIntention(U)` 时，会把 `U` **直接从集合中删掉**。下一轮 `releaseOwnLeftIntentions()` 看到 `U` 归属本副本当前代且 `!isLiveIntention(U)`，会**把本副本正在执行的 `U` 强行释放并解锁来源**。
  3. 另：`claim()` 在 `L396` 就填了 `intention.id`，若在 `L439` 注册前提前返回 `nullptr`，析构仍会调用 `unregisterLiveIntention(id)`；改为引用计数后必须避免对未注册对象误减。
- **改法**：
  - 将 `live_intentions` 改为 `std::unordered_map<String, size_t>` 引用计数（`register` 时 `++live_intentions[id]`，`unregister` 时递减并在归 0 时 `erase`）。
  - 在 `ClaimedIntention` 中增加 `bool registered_live = false;`（由 `registerLiveIntention` 处设为 `true`），析构仅在 `registered_live` 为真时调用 `unregisterLiveIntention`。

---

## 四、建议（不阻塞放行）

1. **`partialShutdown()` 解锁后再析构 `claimed_merges`**（`StorageSharedMergeTree.cpp:725-728`）：先将 `claimed_merges` `swap` 到局部 `std::deque`、释放 `claimed_merges_mutex` 后再销毁，避免持锁期间执行 `releaseIntention()` 的 Keeper I/O 阻塞 `system.replicas`（`getStatus()`）。
2. **`commit()` 两处小清理**（`SharedMergeTreeMergeMutateTask.cpp:346-352, 405-406`）：
   - `Outcome::Unknown` 处与 `use_shared_part()` (`L422-423`) 保持一致，先 `part->is_temp = false;` 再 `unregister();`。
   - 若循环耗尽时 `may_be_sent == false`（从未走到 `tryCommitTransaction`），可直接按 `Outcome::NotCommitted` 撤销未发送对象，减少不必要孤儿对象。
