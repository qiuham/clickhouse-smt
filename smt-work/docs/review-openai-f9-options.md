# F9（M12）两种改法审查

审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-f9-options.md`

核对代码：

- `SharedMergeTreeSink.cpp:186-252, 788-812`
- `SharedMergeTreeMutations.cpp:985-1058, 1061-1124`
- `SharedMergeTreeMutations.cpp:845-983`
- `SharedMergeTreeAlterMutations.cpp:430-513`
- `SharedMergeTreeSinkPatch.cpp:175-232`
- `SharedMergeTreePartitionCommands.cpp:1280-1371, 1402-1469`
- `SharedMergeTreeLightweightUpdate.cpp:159-180`

只读审查，未修改代码、未编译、未跑测试。

## 先回答稿末两个问题

### 1. 选哪个方案？截断窗口用哪个护栏？还有哪些写入路径？

**不选原方案 1。推荐以方案 2 为方向，但不能直接做成“删掉 table metadata Check”这一刀；应改成“提交时证明本副本仍处于该 part 的 metadata version”，并把这个护栏统一覆盖所有会向 Keeper 发布新 part/patch 的路径。**

具体建议：

1. INSERT part 在提交 multi 前读取本副本 `replicas/<replica>/metadata_version` 的**值和 Stat version**。
2. 要求读到的值等于 `part->getMetadataVersion()`；若本副本已经应用到更高结构，不能提交旧结构 part，应走现有结构转换/重写或重新取当前结构。
3. 在同一个提交 multi 中加入对该 `metadata_version` 节点的 `CheckStat`，检查读取时的 Keeper Stat version 没有变化。这样：
   - 本副本仍停在 v1、Keeper 公共 metadata 已到 v2 时，v1 part 可以提交，不会因为公共 metadata v2 让所有 INSERT 停摆；
   - 本副本在读值后应用到 v2，检查会失败，不能把 v1 part 发布到已经升级的本副本；
   - 本副本已经是 v2 而待提交 part 是 v1，值比较直接拒绝，不能只靠 Stat version 检查。

只做候选方案 2a 中“`Check(replicas/<本副本>/metadata_version 节点的 version)` 不变”还不够。Keeper `CheckRequest` 检查的是节点的 Stat version，不是节点 data 中的 metadata version 值；如果节点已经写成 v1，旧 v0 part 仍可能通过一个仅按当前 Stat version 读取的 check。必须同时做“data value == part metadata version”的判断，再用 Stat check 把读值到提交之间的结构应用挡住。

截断安全的关键护栏应是：

- `SharedMergeTreeMutations::truncate()` 已经同时检查 active/outdated parts 的 `PartRecord.metadata_version`、outdated batch 的 `min_metadata_version`，以及 active replica 的 `replicas/<r>/metadata_version` 值（`:868-969`）；
- 发布旧 part 的 multi 再检查**发布副本自身 metadata_version 值等于 part version，并检查该节点 Stat version 未变化**；
- 这样，ALTER 记录只有在旧 part 不再被现有 Keeper 记录引用且所有活跃副本都已应用后才会截断；一个已经应用到 v1 的副本不能随后发布 v0 part。

还需要覆盖的写入路径，不只是 `SharedMergeTreeSink.cpp`：

- `SharedMergeTreeSinkPatch.cpp:175-232`：当前检查 table `metadata` 和 holder metadata version；patch 也有自己的 metadata version，必须证明发布副本的结构版本与 patch record/index 所用版本相容，不能留下旧 patch 绕过新护栏。
- `SharedMergeTreePartitionCommands.cpp:1280-1371` 的 ATTACH/REPLACE，以及 `:1402-1469` 的 MOVE：克隆出来的 `PartRecord.metadata_version` 写目标表当前 snapshot（`:1333,1442`），而源 part 可能更旧；这些路径已有目标 table metadata check，但若总体改为不核公共 metadata，必须保留/增加目标副本 metadata version 的证明。
- `SharedMergeTreePartitionCommands.cpp` 的 DETACH/ATTACH 相关发布路径也要核对，不得让 detached part 以已截断的旧结构版本重新进入 Keeper。
- `SharedMergeTreeMergeMutateTask.cpp` 不应机械套用同一规则：merge/mutation commit 的 result 是按 task prepare 的 source/metadata 生成，且 commit 已有 source records、mutation entries、partition instance 和 outdated batch 证明；需要单独确认其 result version 与本副本结构版本关系，不能把 INSERT 的护栏直接复制过去。
- lightweight update 的 patch part 还受 `Op::Update` block-number instance、alter version 和 patch metadata 约束，必须有专门测试证明它不会在 ALTER 记录被截断后留下无法解释的 patch。

### 2. 方案 2 有没有 SMT 官方痕迹支持或反对？

**有支持其目标的痕迹，但没有支持“无条件删除 table metadata Check”的完整官方协议。**

支持方案 2 目标的证据：

- RMT 的 INSERT 不用 SMT 这条 `Check({table}/metadata, part_version)`，其写入不会因为公共 metadata 已推进、而本地结构仍按顺序应用，就让所有 INSERT 等待前序数据 ALTER；这支持保留 `alter_sync=0` 异步语义，反对方案 1 把所有 ALTER 写 Keeper 前同步等待。
- SMT 已经把 part 的 `metadata_version` 写入 Keeper `PartRecord`（`SharedMergeTreeSink.cpp:795`），读取/变更快照按 part metadata version 选择需要的 ALTER（`SharedMergeTreeMutations.cpp:84-104, 500-548`）。这说明 SMT 的设计确实允许不同结构版本的 part 在 shared set 中共存，并在读/合并时按版本处理。
- `truncate()` 已经用 part/outdated batch 的 metadata version 和 active replica metadata version 作为 ALTER 记录保留证明（`SharedMergeTreeMutations.cpp:868-969`）。这是方案 2 所需要的截断基础，不是从零开始造机制。
- `SharedMergeTreePartitionCommands.cpp` 的 DETACH 会把 source record 的 metadata version 写入 detached part metadata file（`:574-605`），ATTACH 再读取并按已有 ALTER 记录转换（`:748-811`）；这也是“part 自带结构版本”的官方路径痕迹。

反对直接删除公共 metadata Check 的证据/边界：

- 当前 SMT INSERT 明确在同一个 publish multi 中 `Check({table}/metadata, part->getMetadataVersion())`（`SharedMergeTreeSink.cpp:800-801`），设计注释写明 part 是用该结构制作的。这是当前 SMT 自己的发布证明，不是 RMT 可直接移除的冗余代码。
- `SharedMergeTreeSinkPatch.cpp:182-185` 仍检查 table `alter_partition_version` 和 `metadata`；patch 发布不能只用普通 INSERT 的结论替代，说明 SMT 当前把公共结构版本作为 patch/partition publish 的边界条件。
- `SharedMergeTreeMutations::applyStructureVersion()` 同时持 `lockForShare` 和 `lockForAlter`（`:1075-1076`），再替换本地 metadata 并写 `replicas/<r>/metadata_version`。这提供了结构应用的锁边界，但不能单独证明 INSERT 的 Keeper publish 与 apply 之间没有竞态；最终仍需 Keeper value+Stat check。
- `SharedMergeTreePartitionCommands` 的 ATTACH/REPLACE/MOVE 也有目标 table metadata check（`:1307`、`:1425`），说明这些路径不能随着 INSERT 改动被顺手放开。

因此，官方痕迹支持“part 带 metadata version、读时做 AlterConversions、截断按 parts+replicas 保留证明、INSERT 不应因公共 metadata 超前而全表停摆”的目标；没有支持“只删除 `Check(table/metadata)`，不增加本副本 metadata version/value 护栏”的改法。

## 方案 1 评估

方案 1 的安全目标能成立，但产品语义不接受：`SharedMergeTreeAlterMutations.cpp:483-505` 的等待路径会把前序未完成 ALTER 纳入 ALTER 提交前等待。如果把所有 ALTER 都纳入，`alter_sync=0` 的后续纯结构 ALTER 也会阻塞在前序数据 mutation 上，和 RMT 的异步 metadata stage 语义不同；在 `SYSTEM STOP MERGES` 下，step8 连发的异步 ALTER 会一直等，不应作为最终修复。

它还把“结构应用按序等待”错误地上移成“ALTER 写 Keeper 前等待”，改变了 Keeper metadata stage 的时序，而不是修复 INSERT 发布边界。故不推荐。

## 方案 2 的关键失败序列与护栏

### 仅删除 table Check 的失败序列

1. 本副本 R 仍是 v0，写入准备出 v0 part P。
2. R 应用 v1，把 `replicas/R/metadata_version` 写为 v1。
3. `truncate()` 观察所有 active parts/outdated parts 和 replicas 都不低于 v1，删除 v1 mutation entry。
4. P 之后发布；如果只删 `Check(table/metadata)`，multi 不再证明 R 仍能解释 v0。
5. P 的 record 仍是 v0，但 v1 ALTER entry 已不存在，后续读/合并无法补做 v1 转换。

这正是 options 文档提出的窗口。表级 metadata check 不能简单删除而不补新证据。

### 推荐护栏如何关闭窗口

在第 2 步应用 v1后，`replicas/R/metadata_version` 的 data 已是 v1。第 5 步提交 v0 part 时，先读到 v1 与 part v0 不相等，直接拒绝；如果应用 v1 恰好发生在读 metadata_version 之后，multi 的 `CheckStat` 失败。若 R 仍是 v0，part v0 的发布检查通过，而 truncate 的 active replica 检查也仍把 v1 entry 保留下来，因此 v1 ALTER 记录不会在该 part 发布前被删。

## 对测试的要求

在选择方案 2 后，必须重跑并新增：

1. step8 三段 `alter_sync=0` 测试：后续 ALTER 应继续异步返回，不能等待前序 M1；
2. v1 大数据 mutation 未完成时，v2 纯结构 ALTER 已写 Keeper，R 仍 v1 时 INSERT 成功，part record 为 v1；
3. R 应用 v2 的瞬间与 v1 INSERT publish 并发：必须是 Keeper check 失败后重写/重试，不能发布无法解释的 v1 part；
4. 截断与旧 part publish 并发：ALTER entry 不能被删到旧 part 无法转换；
5. patch/lightweight update、ATTACH、REPLACE、MOVE 与结构应用并发；
6. `SYSTEM STOP MERGES`、KILL mutation、session loss、结果未知。

## 最终结论

- **方案 1：不采用。** 会破坏 `alter_sync=0` 异步语义，并使 step8 测试在 STOP MERGES 场景下挂住。
- **方案 2：采用其目标和总体方向，但不能只删除 table metadata Check。** 推荐使用“本副本 `replicas/<r>/metadata_version` 的 data 等于 part metadata version + 同一节点 Stat version Check”的发布护栏。
- 方案 2 需要把 INSERT、patch、ATTACH/REPLACE/MOVE 等所有发布新 part 的路径分开核对；不能只改 `SharedMergeTreeSink.cpp`。
- 截断安全不能仅依赖 `CheckStat` 的 node version；必须同时验证 node data value 与 part metadata version 相等。

**回答稿末问题的结论：**

1. 选方案 2 的改良版；护栏用“本副本 metadata_version 值匹配 + Keeper Stat version Check”，并覆盖 patch、ATTACH/REPLACE/MOVE 等发布路径。不能选方案 1。
2. SMT 有 part metadata version、按 part version 应用 ALTER、按 parts/outdated/replica version 截断的官方痕迹，支持方案 2 的目标；但没有支持无条件删除 table metadata Check 的证据，最终必须补本副本版本护栏。
