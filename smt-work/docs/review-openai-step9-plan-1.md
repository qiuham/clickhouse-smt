# 第 9 步计划审查（一，2026-12-18）

审查范围：`docs/2026-12-18-step9-lwu-report.md` 第一节；依据设计稿 5.9、RMT `StorageReplicatedMergeTree.cpp:8764–8800`、`PatchPartsLock`、`PatchPartsUtils`、`MergeTreeData::updateLightweightImpl`、官方 03100_lwu 测试和公开设置/事件/故障点。只读审查，未改代码。

## 结论

方向基本正确，但计划还不能直接编码。有 5 项必须补清，另有 7 项建议。最大风险是：补丁分区不是普通活跃分区，不能只把它塞进现有 `parts`/`VirtualParts` 路径；首次建补丁目录的通知、原分区边界、补丁版本、结果未知和分区命令必须形成一个可证明的状态机。

## 一、必须改

### M1. 三种锁模式必须明确锁的生命周期、列冲突和丢会话行为

- **官方做法**：`PatchPartsLock` 的 sync 模式独占 `/lightweight_updates/lock`；auto 模式把受影响列的 `used/updated` 写进 `in_progress/update-*`，与已有节点比较冲突后用父节点版本 CAS；async 不建锁。锁受 `lock_acquire_timeout`、会话和析构影响。
- **计划做法**：只写“sync/auto/async”，没有明确 UPDATE 取得锁后到补丁发布完成之间的持有者、锁失败和会话丢失处理，也没有写 `UpdateAffectedColumns` 的 used/updated 集合如何由表达式精确计算。
- **必须补**：锁必须覆盖拿号、等待更早操作、计算快照和最终发布；锁建立失败不拿号。auto 的冲突判断和父节点版本必须在同一 CAS；丢会话后不能把旧锁当仍有效，必须放弃本次补丁并按新会话重算。async 仍必须依靠 `alter_partition_version`、原分区 records/instances 和补丁记录 Check 保证正确性，不能把“无锁”当无并发。
- **严重度：必须改**。

### M2. `update_sequential_consistency` 的等待范围和快照重置必须照 RMT 完整落地

- **官方做法**：RMT 以 `CommittingBlock::Op::NewPart` 和 `Mutation` 等待更早操作，使用超时；随后设置 `PartitionIdToMaxBlock`、丢弃共享存储旧快照，再执行 `updateLightweightImpl`。这保证等待期间新写入也进入更新快照。
- **计划做法**：写了等待 NewPart/Mutation 和丢旧快照，但没有定义每个受影响原分区的最大块号、超时来源、取消/关停、以及等待后分区被 DROP/FORGET/重建时如何处理。
- **必须补**：保存每个原分区的本次分界 N；等待只等 `< N` 的锁，受 `receive_timeout`/查询取消/关停控制。等待后重读 `block_numbers/<p>` 实例和 `alter_partition_version`；实例变化就丢弃计算，不能用旧快照更新新分区。共享存储快照必须在等待后重新取得。
- **严重度：必须改**。

### M3. 补丁首次建目录的 multi 缺少完整 CAS、通知和结果未知证明

- **官方语义**：补丁分区以列集/类型/排序键散列区分，原分区仍是可见边界；补丁目录第一次出现时必须和 `Set parts/<原分区>`、`Set parts` 同一发布，查询前后版本可发现集合变化。
- **计划做法**：同一 multi 建补丁目录、Set 两个通知节点并写补丁记录，但没有列出目录实例、原分区实例、`alter_partition_version` 和每个块号锁的检查顺序，也没有说明该 multi 丢回包如何区分零行/多补丁/目录已存在。
- **必须补**：发布前保存并在同一 multi Check：`block_numbers/<原分区>` czxid、`parts/<原分区>` 实例、`alter_partition_version` 版本、每个补丁分区目录实例/版本和所有原分区来源记录；新目录创建、补丁 records、两个通知 Set、删全部 Update 锁必须一笔完成。结果未知只能通过原锁、实例、补丁记录和通知版本整体判定；不能看到一个补丁记录就判整笔成功，也不能重发新块号造成重复补丁。
- **严重度：必须改**。

### M4. 补丁分片的版本、来源边界和合并视图必须与原分区绑定

- **官方做法**：`PatchPartsUtils` 用 `_part`、列集/类型/排序键散列和 patch v1/v2 格式；`DistributedMergePredicate` 同时维护 `patches_by_partition` 与 `data_versions_by_partition`，按原分片数据版本决定可应用补丁；补丁和原分片不能跨版本合并。
- **计划做法**：写了 `patches_by_partition`/`data_versions_by_partition`，但没有定义 SMT 虚拟分片中补丁记录如何关联原分区、如何保存 patch format/version、如何排除被删除范围覆盖的原分片和补丁，以及多个补丁互相合并的顺序。
- **必须补**：每个补丁记录保存原分片范围/数据版本和 patch v1/v2 元数据；更新快照同时读取原分区和补丁分区，按同一 `block_numbers/<p>` 实例过滤。合并 predicate 必须在 committing blocks 后取得补丁视图；补丁只能应用到数据版本覆盖的原分片，补丁间按官方 `apply_patches_on_merge` 规则合并。DROP/TRUNCATE 的原分区范围覆盖补丁，不能让补丁分区绕过删除边界。
- **严重度：必须改**。

### M5. DETACH/MOVE/REPLACE 与 UPDATE 的反向竞态必须统一采用 RMT 的 `assertNoPatchesForParts` 语义

- **官方做法**：RMT 的 DETACH、MOVE、REPLACE 在选定来源分片上调用 `assertNoPatchesForParts`；只拒绝影响来源分片的未应用补丁，不因表上其它分区有补丁而拒绝。
- **计划做法**：写了拒绝未应用补丁，但没有定义检查切点、补丁与来源记录是否同一快照，也没有把 `alter_partition_version`、原分区实例和 UPDATE 的发布 CAS 合在一起。
- **必须补**：命令读取来源分片、补丁集合、`alter_partition_version` 和分区实例后，发布 multi 必须核这些版本；UPDATE 已取快照但 DETACH/MOVE/REPLACE 先成功时，UPDATE 必须判来源已退出并丢弃，不能只靠补丁目录存在性。反向时序要覆盖 async 模式。
- **严重度：必须改**。

## 二、建议

1. **S1 多补丁一笔发布的大小和结果未知**：按 Keeper request bytes、`keeper_multiread_batch_size` 和对象盘事务请求上限限制补丁数量；超限报错并释放全部锁，不拆成多个可见发布。
2. **S2 零行更新**：零行仍需释放所有原分区锁；不要创建空补丁目录或通知，结果未知时按“只有锁释放”判定。
3. **S3 首次补丁目录通知**：确认 `Set parts/<原分区>` 和 `Set parts` 的版本检查不会被普通分区命令无条件覆盖；PartsUpdater 必须先挂 watch 再读，版本变动重读。
4. **S4 `PatchPartsLock` auto 模式**：列集合序列化应复用官方 `UpdateAffectedColumns` 格式、版本号和未知格式错误；不能自造字符串协议。
5. **S5 补丁与 mutation/merge/write 的交互**：变更完成条件应把未应用补丁算入；普通 mutation 产出或合并产出必须带原分片的结构/数据版本，不可把 patch 分区当普通 mutation 来源。
6. **S6 `APPLY PATCHES`**：复用官方 `MutateTask`/`applyPatches` 和 `assertNoPatchesForParts`；明确 APPLY 后补丁记录进入 outdated，发布仍核原分区和 metadata 版本。
7. **S7 一致读和快照**：`select_sequential_consistency` 需要同时追原分区目标 stat 和相关补丁视图；补丁通知到达但补丁目录未完整读出时不能提前返回。

## 三、计划末尾 3 个【推断】逐条核查

1. **`alter_partition_version` 的本地已应用边界记录：方向合理，但只能作为补充证明。** 版本记录可防 UPDATE 用旧本地视图撞 DETACH；最终仍必须在发布 multi Check 原节点版本、原分区实例和来源记录，不能只信本地记账。丢会话后本地边界全部作废，重读 Keeper。
2. **PartsUpdater 对补丁分区的加载/切换：可以推断，但不能沿用普通分区的“补丁=活跃数据”。** 需要单独保存 patch metadata、原分区关联、data version 和通知版本；本地切换必须先有完整补丁目录和对应原分区实例，失败时保守不切换。
3. **合并谓词的 `patches_by_partition` 来源：推荐 fresh Keeper 读，与第 8 步 mutation view 同阶段。** 不能只取旧 VirtualParts；正确顺序是旧视图、committing blocks、fresh parts/patch records、再刷新 mutation 与 patch 视图。若复用缓存，必须证明 watch 和版本下界不会漏掉新补丁。

## 四、官方接续结论

入口、拿号、锁、等待和补丁计算应直接复用 RMT `updateLightweight`、`PatchPartsLock`、`PatchPartsUtils`、`MergeTreeData::updateLightweightImpl`、`ReplicatedMergeTreeSinkPatch` 的语义。SMT 只补共享 Keeper 发布、虚拟分片和结果未知证明，不另造锁协议、补丁格式或更新作用域。结论：**补完 M1–M5 后再进入代码实现**。
