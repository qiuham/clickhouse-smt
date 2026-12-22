# 第一轮代码审查后的修改交办（2026-12-16）

审查意见：`code-review-openai-1.md`（O-n）、`code-review-agy-1.md`（A-n，“必须改”第 n 条；A-二-n 为建议改）。
规则同 `impl-brief.md`：只改自己的文件和头文件里自己的段；不编译；不连集群；不动 git。改完回报改了什么、没改什么（为什么）。

## 已由协调者改好（照用，不要再改）

`SharedMergeTreeCommit.cpp` 和头文件 `---- Commits` 段已换成新接口：

```cpp
struct CommitAttempt { const zkutil::ZooKeeperPtr & zookeeper; Int64 session_id; Int64 first_block_number; };
using MakeCommitRequests = std::function<bool(const CommitAttempt & attempt, Coordination::Requests & requests)>;
struct CommitResult { Coordination::Error code; size_t failed_request_index; Int64 first_block_number; Int64 session_id; bool committed_after_connection_loss; };
CommitResult commitTransaction(TransactionKind kind, const String & op_id, size_t count, const MakeCommitRequests & make_requests, PendingCommit * pending);
```

- `make_requests` 必须**只用** `attempt.zookeeper` 读 Keeper、用 `attempt.session_id` 建占用（O-8、A-4、A-9）。不要在外面先取 `getZooKeeper()` 再捕获进去。
- **对象归属**只看 `pending.owns_objects`（O-1、A-5）：
  - 函数正常返回：记录已删，对象归调用者（`code == ZOK` 已发布；否则私有，可以删）。
  - 函数抛异常：`owns_objects == true` → 结果不明，记录留给后台判定，**调用者绝不删对象**；`false` → 对象归调用者（私有，可以删）。
  - 不要再看 pending 文件在不在，也不要看 `last_commit_version`。
- `committed_after_connection_loss == true`：不要自己把块加入本地，删临时目录元数据，`requestSync(分区)`。
- `PendingCommit` 新增 `storage`（由 `commitTransaction` 填）；`getLocalObjects`、`owned_pending_commits` 已删除。
- `resolvePendingCommits()` 现在**不等锁**（`try_lock`，拿不到返回 false），对象在锁外删。
- 副本代检查失败时，`commitTransaction` 自己置 `is_replica_removed`、`is_readonly`。

## A（引擎主文件 `StorageSharedMergeTree.cpp`、`InterpreterSystemQuery.cpp`）

1. O-7、A-1：`restartingTask`、`tryInitializeReplica` **删掉** `resolvePendingCommits()` 调用（只由清理任务调）。
2. O-2、A-2：首次初始化（和会话恢复）在 `syncWithKeeper(true)` 成功**且** B 新增的 `isWorkingSetComplete()` 为真之前，保持只读、不开放读；不满足就返回 false 让 `restartingTask` 重试。
3. O-3、A-6：删表的副本代：把 `table_generation`、`replica_generation` 持久化到本地（表的 pending 目录旁一个小文件，激活时写），`drop()` 读不到或为 0 时**不删远端**登记，报错/警告保留；删除登记用一个多操作：`CHECK_STAT` 副本 `czxid` + 删已知子节点 + 删登记，不用“先 exists 再 tryRemoveRecursive”。
4. O-4：`SYSTEM DROP REPLICA`：校验副本名是单一节点名（同建表的校验）；读目标登记 `Stat`；一个多操作检查目标 `czxid`、`is_active` 不存在，再删子节点和登记。
5. O-5：表级存储身份：建表时在 Keeper 写 `<zk>/storage`（`SharedPartManifest::storageIdentity`），建表多操作里原子创建；登记、ATTACH、重连时比对，不同就拒绝（只读 + 报错）。
6. O-6、A-3：`removeObjectsOfAllParts` 返回“全部完成 / 需要重试 / 失去删除权”；有跳过的清单或失去锁（用 `ephemeralOwner == getClientID()` 判断锁归属）时**不删**任何表节点，保留 `/dropped` 和清单，下次接着删。
7. O-15（与 C 配合）：`OPTIMIZE FINAL` 不带分区时，分区列表取自公共集合（B 的 `common_parts`），不是本地可见块。
8. O-18（建议）：`getMaxPartsCountAndSizeForPartition` 数量和字节数来自同一个统计；全表数量也考虑公共集合。

## B（同步 `SharedMergeTreeSync.cpp`）

1. 新增 `bool isWorkingSetComplete() const`（加 `state_mutex`）：所有已发布块都在本地，未发布合并的来源都在本地，没有读失败的分区/条目，没有加载失败待重试的块。给 A 的初始化用。
2. 新增 `void releaseTransactionPins(const Strings & part_ids, Int64 session_id)`：提交建了占用、但块没能加入本地（被删除范围挡住、加入抛异常）时，把这些占用登记进 `pins` 并走 `unpinParts` 的释放与重试机制（含 `RemovalUnknown`）。给 C、D 用（O-14、A-4）。
3. A-7：`assertCanRead()` 也拒绝 `shutdown_called`、`is_replica_removed`、`is_readonly`（未初始化已拒绝）。
4. A-8：`removed_ranges` 按标记名保存（`partition -> marker_name -> [min,max]`），删某个标记只删它自己的范围；`isInRemovedRange` 遍历全部。
5. O-10、A-二-4：`waitForSync` 先在同一个客户端上 `sync(<zk>/parts)` 再取目标集合；中途换会话重来。
6. O-16：区分“未完成条目重查（30 秒）”和“分区列表兜底”：30 秒时对分区目录做轻量核对（`exists` 看 `cversion`/`pzxid`），变了的分区才重列。
7. A-12、A-二-5：`PartsBeingAddedHolder` 析构、`onMergeTaskFinished` 时，若相关块还在 `missing_parts` 就立即调度 `sync_task`；`listPartitions` 里把分区塞回待列时用 `requestSync`。
8. A-二-2：`loadPartFromManifest` 的 `modification_time` 用条目的 `create_time`（非零时）。
9. A-二-6：`loadMissingParts` 异常分支和正常分支一样清理本地目录、过滤 `part_ids`；`repinAfterNewSession` 先更新 `pinned_session_id` 再写 `pins`（或在同一锁内）。

## C（合并 `SharedMergeTreeMerges.cpp`、`SharedMergeTreeMergeTask.{h,cpp}`）

1. 改用新 `commitTransaction` 接口（分配和发布）。
2. O-1、A-5：对象归属只看 `pending.owns_objects`（见上），删掉按文件存在判断的代码。
3. O-8、A-4：占用的会话号用 `attempt.session_id`；本地加入用 `CommitResult::session_id`；加入前（`addPartToWorkingSet` 内或之前）若该会话已不是 `pinned_session_id`，不加入，只 `requestSync`。加入失败/返回 false/抛异常：调 B 的 `releaseTransactionPins`，不要自己 `tryRemove`。
4. A-10：`assignMerge` 提交成功后，加锁核对 `common_parts` 仍完整包含全部来源、且不是 `committed_after_connection_loss`，才更新内存；否则只 `requestSync`。
5. O-15（与 A 配合）：`OPTIMIZE FINAL` 指定分区时，分区里有别人的未完成合并：等它（有超时）、同步、再选，不直接报无法分配。
6. A-12：先释放 `being_added`、`merges_in_progress`，再 `requestSync`。

## D（写入 `SharedMergeTreeSink.{h,cpp}`、`SharedMergeTreePartitions.cpp`、`SharedMergeTreeCleanup.cpp`）

1. 改用新 `commitTransaction` 接口（写入、删分区、删单块）；`make_requests` 只用 `attempt.zookeeper`（A-9）。
2. 写入的对象归属只看 `pending.owns_objects`（替换 `last_commit_version >= 0` 判断）。
3. O-8：占用会话号用 `attempt.session_id`；加入失败走 B 的 `releaseTransactionPins`。
4. O-13：每个已完成存储事务的块有明确的私有对象所有者（例如写入类成员里登记），异常析构时删“确认未发布”的对象；交给 pending 后放弃所有权。
5. O-9：`condemnOutdatedParts` 只接受正常响应：有占用跳过；没占用**始终**把“删占用父节点”放进多操作；其它错误保留原状态重试；父节点缺失单独报警（不进待删）。`removeBlocksOfRemovedRange` 读失败（除 `ZNONODE`）不能当不存在。
6. O-12：`/outdated`、`/condemned` 扫描用轮转游标，不要总从列表前缀开始；先按条件筛选再限量。
7. O-17：去重冲突确认按分区分组，每个分区读一次列表。
8. A-二-3：`dropPartitionsByIds` 没有可删条目时不发事务；去重编号版本预读移出 `make_requests`（靠 `remove(path, version)` 的 CAS）。
9. 清理任务每轮调一次 `resolvePendingCommits()`（现在不等锁）。
10. `releaseCleanupLeadership` 已在 `partialShutdown` 调用（协调者已改）。
