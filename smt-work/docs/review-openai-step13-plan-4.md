# 第 13 步计划审查（四，2026-12-19）

## 结论

**放行。**

第 3 轮唯一阻塞项已经按要求修正：`dropCopiedObjects()` 不再先删 S3，也不先删 pending 记录，而是先对同一记录实例执行 `CheckStat(version, czxid) + Set(aborted)`，CAS 成功后才删除对象；提交、回收和 abort 三者以同一记录实例互斥；年龄和进程内集合只作调度；恢复发布改为复用 ATTACH 公共发布函数。

## A. 竞态复核

### 1. abort 与 commit 互斥已闭合

当前计划的状态转移是安全的：

- `prepared → committed`：提交 multi 对记录实例做 `CheckStat + Remove`，并与分片发布处于同一 Keeper multi；
- `prepared → aborted`：abort 先做 `CheckStat + Set(aborted)`，之后才允许删除复制对象；
- `prepared → dead`：回收 multi 对同一实例做 `CheckStat + Remove(record) + Create(dead)`；
- commit、abort、回收只有一个能先改变该记录实例；
- abort 先赢时，后续提交的旧 `CheckStat` 失败，不能发布分片，必须放弃本次提交并重放/新事务重算；
- 回收先赢时，提交的旧 `CheckStat` 失败，不能发布分片；
- 提交结果未知不能解释为未提交，也不能绕过记录状态直接删除对象。

这解决了第 3 轮指出的确定性数据损坏路径：不会再出现先删对象、随后提交成功发布仍引用该对象的情况。

### 2. 实现时必须保持的细节

计划已经足够放行，但实现不能弱化以下合同：

1. 提交方读取记录后必须确认记录值仍为 `prepared`，并保存对应的 version/czxid；不能只写“带 `CheckStat`”而忽略状态值。`CheckStat` 核实例和版本，记录状态由读取/版本转换保证。
2. abort 的 `Set(aborted)` 必须带旧 version/czxid；不能按路径无条件 `Set`。
3. 回收只能消费 `prepared` 的记录，或对 `aborted` 记录走单独的安全收尾；不能把一个新实例的记录按旧路径删除。
4. abort 后删除 S3 成功时，记录可以安全清理；若在“对象已删、记录未删”之间崩溃，回收器应把该 aborted 记录幂等收尾，不能因为记录仍在而重复影响已发布对象。
5. abort CAS 成功后，任何已经发出的 commit/tryCommit 都必须按旧实例失败处理；不能继续使用旧盘事务或仅重试表层 multi。
6. 删除 S3 失败时保留 aborted 记录，后续必须仍走 `_blob_manager/dead`/BlobKiller 路径；不能让 `dropCopiedObjects()` 直接把记录丢掉。

这些是实现验收点，不构成当前计划的新增阻塞项。

### 3. 年龄和进程内集合边界正确

当前已明确：`in_flight_copy_records`、`old_transactions_delay_sec`、会话超时倍数和 `--min-age-sec` 只决定何时尝试处理记录，不决定对象是否可删。最终判定仍由 pending 记录实例的 CAS 状态转移保证，符合结果未知不得误删的合同。

## B. F.2 ATTACH 公共发布函数

把 `SharedMergeTreePartitionCommands` 的 ATTACH 发布逻辑抽成公共函数，由普通 ATTACH 和 `attachRestoredParts` 共用，解决了第 3 轮的第二个条件：恢复不再复制一套专用 multi。

该公共函数必须保持两类调用的差异只在输入准备阶段：

- 普通 ATTACH：输入是 detached 目录及其受管登记；
- RESTORE：输入是 `tmp_restore_*` 已提交目录。

发布阶段必须共用新块号、目录碰撞、盘事务、记忆 ID、Keeper multi、通知、结果未知判定、blobs.list/逐文件两种格式和本地可见性收尾。RESTORE 的 `TemporaryFileOnDisk` 在提交结果未知时不能删除最终目录。计划已明确这些边界，方向正确。

## 最终裁定

- 第 3 轮唯一必须改：**已解决**；
- A：pending 记录的 abort/commit/reclaim 三方实例互斥已闭合；
- F.2：ATTACH 与恢复共用统一发布器，已解决恢复专用协议问题；
- 第 13 步计划：**放行进入实现**。

本轮只审计划，未修改代码、未编译、未运行测试。
