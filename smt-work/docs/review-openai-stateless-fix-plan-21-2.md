# 第 21 条计划审查（二，2026-12-19）

## 结论

**放行。**

第 1 轮提出的核心边界已经按 agy M1–M3 补齐，且没有引入新的自造层次：

- 等待前释放 `lockForAlter`，等待后重新取锁并核本机结构版本；
- 等待从 `if (have_mutation)` 分支移到本地设置/注释落盘之前，覆盖无数据 ALTER；
- `!have_mutation` 补 `Check(mutations, mutations_version)`；
- `waitForMutation` 在 `wait_for_another_mutation=true` 时跳过仅属于 `mutate()` 的暂停故障点，按 `is_done → is_killed → latest_fail_reason` 判断；
- 等待中补 `shutdown_prepared_called`。

本轮没有新的必须改项。

## 一、M1：释放 ALTER 锁、等待后重取锁

**放行。**

SMT 的异步结构应用确实形成了 agy 指出的等待环：

- ALTER 解释器进入 `StorageSharedMergeTree::alter` 时持有 `lockForAlter`；
- 后台 `applyStructure` 需要同一把 `lockForAlter`；
- 前置数据变更又要等本副本结构版本推进后才能执行；
- 如果当前 ALTER 持锁等待前置变更完成，结构推进无法开始。

修订后等待前释放 `table_lock_holder`，等待完成后重新获取，并调用 `assertWritableForAlter()`，解除了这个环。等待后不能复用进入循环前的锁对象或 `future_metadata`，当前计划已要求重新取锁并在版本变化时 `CANNOT_ASSIGN_ALTER`，然后由调用方按新结构重试。这是必要的，而不是额外复杂化。

需要实现时保持：

1. 释放锁后，当前 ALTER 的 cancellation/shutdown 仍然有效；
2. 重取锁失败或表变只读时，不能继续使用旧 `future_metadata` 发 Keeper multi；
3. 本机版本未变才允许 `continue` 重新构造本轮 metadata/commands；
4. `assertWritableForAlter()` 失败不能被等待逻辑吞掉。

这些已经写入计划，当前不构成新阻塞。

## 二、M2：等待位置和无数据 ALTER

**放行。**

把等待从 `if (have_mutation)` 内移到 `:466` 本地设置/注释落盘之前，解决了两个问题：

- 含数据的 ALTER 仍会等前置 barrier mutation；
- 不含数据但会改变结构的 ALTER 也会按普通 MergeTree 的 else 分支等待前置 rename；
- 等待失败时不会先把 comment/settings 写入本地再返回错误；
- 03541 的 `checkDropOrRenameCommandDoesntAffectInProgressMutations` 仍在等待前，继续立即报 `BAD_ARGUMENTS`。

把 `readMutationsVersion` 移到循环开头，并在 `!have_mutation` 时把 `Check(mutations, mutations_version)` 加入 multi，能防止等待/读列表后另一个副本新建 mutation 而当前 ALTER 仍按旧列表发布。这个版本检查是官方 Keeper CAS 风格的必要补强，不是另造锁。

需要保持 `barrier_only` 调用方向：

- 当前 ALTER 自己含 rename/barrier：`getLastUnfinished(false)`，等待所有前置未完成变更；
- 当前 ALTER 不含 rename：`getLastUnfinished(true)`，只等待前置 rename/barrier，不被普通 UPDATE 无谓挡住。

当前计划已明确，方向正确。

## 三、M3：`waitForMutation` 状态顺序和中断

**放行。**

按 `is_done → is_killed → latest_fail_reason` 判断是必要修复：SMT 的 `latest_fail_reason` 只写入、不随后续成功清空，若先看失败原因，会把已经完成的前置变更错误地报成 `UNFINISHED`。`wait_for_another_mutation=true` 时 KILL 视为前置变更结束，也符合普通 MergeTree 的 barrier 等待语义。

跳过属于 `mutate()` 自身的暂停故障点，只在 ALTER 等待前置变更时生效，避免把 `storage_shared_merge_tree_mutate_pause_before_wait` 错当作 ALTER 等待故障点；这是照官方故障点作用域收窄，不是漏测。

`checkWaitInterrupted` 增加 `shutdown_prepared_called` 也正确：DETACH/停机可能已经进入 prepare 阶段而 `shutdown_called` 尚未置位，等待必须及时退出。

失败原因仍须向调用方传播，不能把非 KILL 的失败 mutation 当成完成；计划已明确这一点。

## 四、边界复核

### 等待中的 KILL

**放行。**

KILL 前置 mutation 后从未完成集合消失，barrier 等待继续；同时不应误把其它 Keeper/KILL 操作失败当作 mutation 已 KILL。现有 `waitForMutation` 的失败路径仍保留。

### 前置变更失败

**放行。**

`latest_fail_reason` 在 `is_done` 和 `is_killed` 之后检查，未完成且失败的 mutation 仍抛 `UNFINISHED`，ALTER 不写新结构。这个顺序同时修正 `mutations_sync` 等待的旧失败残留问题。

### 停合并时等待

**放行。**

停合并时，带 barrier 的 ALTER 等前置任意变更，不带 barrier 的结构 ALTER 等前置 rename；这是普通 MergeTree 的已知行为。修订后释放 ALTER 锁，后台可以应用结构，避免“ALTER 持锁等变更、变更等结构应用”的死锁。KILL QUERY、执行超时、DETACH/shutdown 均有中断路径。

### 多副本并发 ALTER

**放行。**

等待后重新读结构并重建 multi；`!have_mutation` 额外 Check mutations 版本；其它已有 metadata/alter 版本检查仍在。另一个副本新增 mutation 时，当前请求会在 Keeper multi 失败并重走循环，不能按旧列表发布。

### 03541

**放行。**

`checkDropOrRenameCommandDoesntAffectInProgressMutations` 保持在等待前，停合并 + UPDATE b + RENAME b 仍立即报 `BAD_ARGUMENTS`，不会被新等待变成无界等待。

## 五、官方接续与自造判断

- 释放 `lockForAlter` 后等待、等待后重取锁和重新检查结构，是直接照普通 MergeTree `StorageMergeTree::alter` 的锁/等待顺序；属于必要适配 SMT 异步结构应用，不是自造锁协议。
- `wait_for_another_mutation`、KILL 视为完成、失败状态传播和故障点只在 mutate 路径生效，都接续官方同名语义。
- `Check(mutations, mutations_version)` 是 SMT 由于等待期间可能有新 mutation 而需要的 Keeper CAS；放在无 mutation 结构 ALTER 的提交路径，属于现有版本协议的补齐，不是另造全局锁。
- `getLastUnfinished` 是把官方等待语义接到现有 SMT mutation 表的私有适配；没有公开 SMT 实现可直接复制，但计划没有引入新的 mutation 状态或第二套调度协议。
- 仍不改 `MutateTask`、`getMutationsSnapshot` 和官方公共文件，符合最小改动原则。

## 最终裁定

**第 21 条计划第 2 轮放行。**

没有新的必须改项。修订后的 60 行、3 个 SMT 文件方案已经处理锁等待环、无数据 ALTER、mutation 版本竞态、KILL/失败状态和停机中断边界，可以进入实现；实现后再按计划验证 M1、KILL、失败、DETACH、多副本和 03541 场景。
