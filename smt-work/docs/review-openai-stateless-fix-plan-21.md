# 第 21 条计划审查：普通变更后 RENAME COLUMN（03526）

## 结论

**放行。**

根因定位成立，推荐方案是当前能找到的最贴近官方做法，且没有把修复扩散到 `MutateTask`/RMT 公共代码。计划已经覆盖等待中的 KILL、变更失败、停合并、多副本并发 ALTER 和 03541 的拒绝边界。本轮没有新的必须改项。

## 一、根因判断

**根因成立，不是 Nested 独有问题。**

计划用 SMT 和 RMT 的强制时序复现证明了：异步普通 UPDATE 仍未完成时，RENAME 已经把新结构写入 Keeper；随后 UPDATE 在新结构下执行，但其 mutation snapshot 按块号排除了更晚的 RENAME 变更，旧列被当作已删除列丢掉，最终再执行 RENAME 时已经没有旧列可转换，读出默认值。

普通列 `c -> cc` 也能复现，说明不能把问题归因于 `Nested` 子流或 `size0`。`MODIFY COLUMN` 不复现也符合其转换路径不同，不能反证根因。

RMT 在这次测试里碰巧正确，且强制 `STOP MERGES` 后也复现同样错误。因此 RMT 结果不能当作“RMT 已经实现了正确 barrier”的证据；它只能说明 RMT 正常调度下竞态窗口较小。普通 MergeTree 的显式等待实现才是本计划的主要官方依据。

## 二、推荐方案逐项判断

### 1. 照 `StorageMergeTree::alter` 等待前置变更

**放行。**

普通 MergeTree 的 `StorageMergeTree.cpp:550-588` 明确为 barrier ALTER 等待未完成变更，且：

- 当前 ALTER 含 barrier 命令时，等待前置未完成 mutation；
- 非 barrier ALTER 也会等待已有未完成 rename 类变更；
- 被 KILL 的前置变更按 `wait_for_another_mutation` 语义视为结束；
- 变更失败不伪装成功，继续抛 unfinished/error；
- 等待受查询取消和超时合同约束。

SMT 的 `MutationCommand::isBarrierCommand` 已经照公共官方定义认 `RENAME_COLUMN`，当前缺的是 ALTER 写入 Keeper 前的 barrier 等待，不是另造一个“改名专用块号协议”。在 `StorageSharedMergeTree::alter` 复用 `SharedMergeTreeMutations` 的现有状态和 `waitForMutation`，比改 `MutateTask` 或公共 `getMutationsSnapshot` 更小、更靠近官方层次。

### 2. `getLastUnfinished(barrier_only)`

**放行，代码实现时核过滤方向。**

计划的两种选择应与普通 MergeTree 的两分支保持一致：

- 当前 ALTER 本身含 barrier：等待最后一个未完成变更；
- 当前 ALTER 不含 barrier：只需等待仍未完成的 rename/barrier 变更。

这里的 `barrier_only` 命名容易读反，代码审查时应确认调用语义确实是：当前有 barrier 时不漏掉普通前置变更；当前无 barrier 时不因一个无关的普通 UPDATE 把所有 ALTER 都挡住。计划已明确这一意图，未构成计划漏洞。

过滤条件必须与 `getUnfinishedCommands` 一致：排除 done、排除 killed，并按 Keeper mutation 顺序取最后一个；不能只按本地插入顺序或只看当前副本已经加载的分片。

### 3. 等待后重新读结构并重试 Keeper 循环

**放行。**

在 `readMutationsVersion` 后等待，然后 `continue` 重新读取 metadata/columns、mutation version 并重建提交 multi，顺序正确：

- 等待期间另一个副本可以建立新 mutation；
- 重新读取能看到新的 mutation 节点和结构版本；
- 最终 multi 仍用版本检查，不能把等待期间的变化当作已经确认；
- 结构发布失败时不会写半套 metadata。

把 `checkDropOrRenameCommandDoesntAffectInProgressMutations` 放在等待之前尤其重要，避免把本来应该立即拒绝的 03541 变成“等 UPDATE 完成”。这一点处理正确。

## 三、边界复核

### 等待中 KILL 前置 mutation

**放行。**

计划给 `waitForMutation` 增加 `wait_for_another_mutation=true`，使前置 mutation 被 KILL、从未完成集合消失时，后续 RENAME 可以继续；这正是普通 MergeTree 同名参数的语义。需要保持：KILL 自己的 Keeper 操作失败或连接错误不能被当成“已完成”。

### 前置变更失败

**放行。**

计划规定失败的前置 UPDATE 让 RENAME 报 `UNFINISHED`，不写新结构。不能把失败 mutation 仅因为不在“未完成”列表里就当成成功；实现应确认 `waitForMutation`/`checkMutationStatus` 会传播 failed 状态，而不是只看节点是否存在。

### 停止合并时一直等

**放行。**

这是预期的 barrier 语义：UPDATE 的数据阶段不完成，RENAME 不应把新结构写入 Keeper。等待由 `checkWaitInterrupted`、`lock_acquire_timeout`/查询 timeout、`KILL QUERY` 和 shutdown 打断；计划已要求测试 `STOP MERGES → UPDATE → RENAME → START MERGES`。

实现时不能使用无界 `while` 或绕过 `checkWaitInterrupted`。日志应能说明是在等哪条前置 mutation，避免看起来像死锁。

### 多副本并发 ALTER

**放行，需依赖 Keeper multi 作为最终栅栏。**

本地等待只能减少错误窗口，不能作为全局锁。两个副本同时建立 ALTER 时：

- `mutations` 版本/节点读取后，任一变化都应让后续发布 multi 失败并重新读取；
- 只有当前副本能确认前置 mutation 已完成，才继续写本地要发布的 metadata/columns；
- 不能以“另一个副本已经开始等待”代替 Keeper 版本检查。

计划的“先读变更版本、等待、然后重新循环”和原有 multi 版本检查满足这个边界。建议测试中加入两个副本同时 `MODIFY/RENAME`，但不构成计划阻塞。

### 与 03541 的关系

**放行。**

03541 的语义是：`STOP MERGES` 下已有 UPDATE，再对同列做 RENAME，应立即因影响在途 mutation 而报 `BAD_ARGUMENTS`，而不是等到 UPDATE 完成。计划明确把 `checkDropOrRenameCommandDoesntAffectInProgressMutations` 放在新等待之前，保留该拒绝路径，位置正确。

## 四、推荐方案与备选方案

### 推荐：只改 3 个 SMT 文件

**推荐且放行。**

只在 SMT 的 mutation 状态、等待函数和 `StorageSharedMergeTree::alter` 接入官方等待语义，约 40 行，优点是：

- 不改官方公共 `MutateTask`，不改变 RMT 已有行为；
- 不让读时转换、块号规则或 mutation snapshot 额外承担 barrier；
- 复用公共 `MutationCommand::isBarrierCommand` 和 `waitForMutation` 的语义；
- 解决的是“结构发布太早”，位于正确的 ALTER 层。

这是最小改法，不是自造第二套变更执行协议。

### 备选：改 `MutateTask` / `getMutationsSnapshot`

**不推荐，当前不采用是正确的。**

它会把一个应由 ALTER 发布顺序解决的问题，扩散到普通变更执行和所有引擎的 mutation snapshot；还需要定义 RMT/SMT 共用代码的块号与结构版本新旧关系。当前没有官方痕迹支持这条路径，反而容易把 RMT 已有的竞态扩大成公共行为变化。

## 五、官方痕迹与自造判断

- `StorageMergeTree::alter` 的 barrier 等待是直接官方源码依据；照它把等待放在 SMT `alter` 写 Keeper 结构之前，属于最贴近官方的接续。
- `MutationCommand::isBarrierCommand(RENAME_COLUMN)`、`waitForMutation(..., wait_for_another_mutation)` 是官方已有抽象，复用它们不自造协议。
- SMT 自己的 `getLastUnfinished` 只是把现有本地 mutation 状态接到同一官方等待语义上，属于必要的私有适配；不能称为官方 SMT 已公开实现，但也不是无依据的新机制。
- RMT 本身在该强制时序下也会丢数据，说明不能把 RMT 的偶然通过当作实现依据；这不削弱普通 MergeTree barrier 等待作为官方最接近路径的依据。
- 不改 `MutateTask`、不改 `getMutationsSnapshot`、不改官方公共文件，符合项目“优先挂接已有官方层次、做减法”的原则。

## 六、计划验收建议

计划已有的 6 组验证足够覆盖主路径。实现后还应确保：

1. 等待中的前置 mutation 被 KILL 后 RENAME 继续；
2. 前置 mutation 失败后 RENAME 报错且结构版本不变；
3. `STOP MERGES` 时 RENAME 可被 KILL QUERY/timeout 打断；
4. 03541 立即拒绝，不进入等待；
5. 两副本同时 ALTER 时，Keeper 版本冲突会重新读取而非发布旧结构；
6. `mutations_sync=2` 的原复现仍保持正确结果。

这些是实现验收项，不构成当前计划的新阻塞。

## 最终裁定

**第 21 条计划放行。**

推荐照 `StorageMergeTree::alter` 在 SMT ALTER 写 Keeper 前等待前置 mutation；等待中 KILL、失败、停合并、多副本并发和 03541 的边界均已写入计划。没有新的必须改项。
