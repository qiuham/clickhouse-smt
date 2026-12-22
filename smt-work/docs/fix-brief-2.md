# 第二轮代码审查后的修改交办（2026-12-16）

审查意见：`code-review-openai-2.md`（O2-n）、`code-review-agy-2.md`（A2-n，“必须改”第 n 条；A2-建-n 为建议改）。
规则同前：只改自己的文件和头文件里自己的段；不编译；不连集群；不动 git。改完回报。

## 协调者已改（照用）

- `PendingCommit` **删掉了 `local_paths` 字段**（O2-3）：待定记录不再管本地目录，本地临时目录交给官方 `clearOldTemporaryDirectories`。调用方**不要再填它**（C 的 MergeTask:363、D 的 Sink:645 要删那一行）。
- `NotCommittedOrCollected`：`commitTransaction` 不再自己删对象；记录保留，`owns_objects` 仍为 true，后台统一删（O2-7、A2-3）。调用方看到 `owns_objects == true` 就不动对象（现有规则不变）。
- 待定记录存储身份不符时保留记录；单条坏记录不挡其它记录；删除记录后同步目录（O2-10、O2-11）。
- 副本被移除时 `commitTransaction` 会清 `pinned_session_id`、释放清理负责人、调度重启任务（A2-4）。
- 两个重复的辅助函数已合并到 `SharedMergeTree/SharedMergeTreeHelpers.{h,cpp}`：`SharedMergeTreeHelpers::makeCheckGenerationRequest`、`syncDirectory`。

## A（引擎主文件）

1. O2-5、A2-5.2：`removeOwnReplica` 不单独 `tryRemove(is_active)`。读 `is_active` 的 `Stat`；读不到就不删它（等旧会话自己消失）；属于本实例就把 `remove(is_active, version)` 放进同一个带表代、副本代 `CHECK_STAT` 的多操作。和 `SYSTEM DROP REPLICA` 共用登记删除逻辑。
2. A2-5.1、O2-9：已有表登记副本的多操作，用 `makeCheckGenerationRequest(metadata, 刚校验时读到的 czxid)` 代替只检查版本；激活（建 `is_active`、写 `host`）的多操作也检查表代、副本代。
3. O2-8：重启任务取得新会话失败时，直接保持只读并安排下次重试，不要接着 `partialShutdown()` 去等可能在等新会话的清理任务。`is_replica_removed` 时调一次 `partialShutdown()`（A2-4 的另一半）。
4. A2-建-3：`OPTIMIZE FINAL` 不带分区时 `syncWithKeeper(true, false)`。

## B（同步）

1. O2-6、A2-1：`releaseTransactionPins`：持 `state_mutex` 时，传入会话不等于 `pinned_session_id` 就只尝试用当前客户端删除那个旧路径（若它属于当前会话则不会存在），**绝不覆盖已有记录**；已有记录的会话和传入不同 → 保留已有记录，直接返回。
2. O2-4（与 D 配合）：提供一个“按块独占领取”的接口给清理用，例如 `bool tryClaimForLocalCleanup(name)` / `releaseLocalCleanupClaim(name)`：领取成功时同步不会加载、加入这个名字；同步已在处理（在 `to_load`、`parts_being_added`、`merges_in_progress`）时领取失败。加载侧在批次开始前检查领取。

## C（合并）

1. 删掉 `pending.local_paths.push_back(...)`（MergeTask:363）。
2. A2-建-1：`onMergeTaskFinished` 释放后，若该块在 `missing_parts`，锁外调度 `sync_task`。
3. A2-建-3：`OPTIMIZE FINAL` 等待循环检查 `CurrentThread::get().isQueryCanceled()`。

## D（写入、分区、清理）

1. 删掉 `pending.local_paths.push_back(...)`（Sink:645）。
2. O2-1（最严重）：替换已删块的去重编号时，保存旧节点的 `czxid`；同一个多操作里 `SharedMergeTreeHelpers::makeCheckGenerationRequest(block_path, czxid)` + `remove` + `create`；失败回到外层重新判定重复。不要只靠缓存的 `version`。
3. O2-2：删掉“没有可删条目就直接返回”的预检查；空 DROP 也走正式提交事务。
4. O2-4：`clearLeftoverPartDirectories` 改用 B 的独占领取接口，领取成功后再查 `data_parts`，再删元数据；领取失败跳过。
5. A2-2：`committed_after_connection_loss` 分支调 `releaseTransactionPins(part_ids, result.session_id)`，先放掉 `names_holder` 再 `requestSync`。
6. A2-建-4：Sink 删私有对象改用 `storage.removePrivateObjects`。
