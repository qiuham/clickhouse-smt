# 全项目逐行审查第 3 块（2026-12-20）

## 已通读范围

**已通读：**

- `src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp:1-1483`；
- `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp:1-1169`；
- `src/Storages/SharedMergeTree/SharedMergeTreeMutations.h:1-221`；
- `src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp:1-715`；
- `src/Storages/SharedMergeTree/SharedMergeTreeLightweightUpdate.cpp:1-303`。

本块全部 5 个文件、共 3,891 行逐行通读，没有按关键词挑读。未修改代码、未编译。

## 结论

**必须改：0 条。**

未发现新的分区操作/drop range 与 intention 交互漏洞、ALTER barrier/wait_cutoff 错误、结构异步应用回退、truncate/KILL/mutations_sync 语义阻塞，或把 RMT/MergeTree 机制照搬到不符合 SMT 的地方。

## 一、SharedMergeTreeMutations.h / .cpp

### 1. Snapshot、mutation 索引和分区实例：`.h:29-221`、`.cpp:67-203`

**方面 1：放行。**

- `Snapshot::getOnFlyMutationCommandsForPart` 按 part data version、metadata version、patch part 和 mutation snapshot 边界选择转换；只应用 part 旧于 table 的 ALTER，不让 part 高于 table 时伪造转换。
- `rebuildLocked` 同时维护 execution view/read view，并用 `partition_instances` 排除旧分区实例。
- `getPartitionInstance`、`hasUnfinishedEntriesForPartition`、counters 均持 mutex；没有把跨分区状态混进同一实例。

**方面 2/3：放行。**

这里参考 RMT mutation snapshot 的“按版本选择”，但实际输入是 Keeper mutation entry/partition instance，不是复制队列；符合 SMT。

### 2. `update/updateImpl/checkDone`：`.cpp:204-339`

**方面 1：放行。**

- 先 watch mutations/metadata，再列节点、批量 stat/data 读取；KILL 保留本地完成/失败状态，并取消本地 MergeList 任务。
- partition instance 从 `block_numbers/<p>` czxid 重新读取；done 判定直接读 Keeper block locks/parts/intention/drop range，避免只信本机 cache。
- `by_znode` 替换和 `rebuildLocked` 在 mutex 下完成；structure change 只 trigger updater，未在 update 内拿 alter lock，避免自死锁。

异常路径中 Keeper 非 ZNONODE 错误抛出；被截断节点跳过并在下一轮重新同步。没有把未知读错误当 mutation 完成。

**官方依据：**设计/事件/故障点支持 mutation watch、KILL 和 completion；RMT queue 只是对照，不是 SMT 的日志队列实现。

### 3. mutation snapshot / command selection：`.cpp:390-549`

**方面 1：放行。**

- `getExpectedMutationVersion` 按分区、data version、patch version、barrier command 和 mutation limit 选择目标版本；ALTER 逐个执行。
- `getCommandsForPart` 对目标 entry 不存在/被 kill/truncated 返回空，让 merge selector 重新选；返回 entry node version 和 partition instance 给发布 multi 核对。
- `getSnapshot` 对 data/ALTER mutation、patch parts、metadata version 做边界过滤，Killed data mutations 不进入 data mutation snapshot，ALTER 仍保留读结构语义。

**方面 3：放行。**

没有把 RMT queue 的本地状态当共享真值，所有提交所需版本/entry 仍由 Keeper CAS 保护。

### 4. status、parts in progress、wait：`.cpp:551-814`

**方面 1：放行。**

- `getLastUnfinished` 在 mutex 下按 znode 顺序反向取目标，支持 barrier_only 和 wait_cutoff；与 SMT 按分区独立完成的 wait_cutoff 修订一致。
- `getStatus` 对 `parts_to_do`/`parts_in_progress_names` 都核 mutation block range 和 partition instance；不会把旧分区实例任务显示到新实例。
- `waitForMutation` 的顺序是 done → killed（barrier 等待时视完成）→ failure；mutate 专属 pause failpoint 不污染 ALTER 等待；每轮 update，sync_level >= 2 再等 shared virtual parts/远端可见。
- `waitForStructureChange` 先 trigger updater，持 mutex 检查后等待，成功/停机通知在 mutex 下，失败/KILL 以 200ms poll 兜底；timeout 记录 Keeper/local version 和未完成 ALTER。
- `kill` 使用 entry version CAS + mutations parent Set，冲突重读，随后取消本地 mutation；不会按路径无条件改 KILL。

**方面 2/3：放行。**

普通 MergeTree 的 wait_for_another_mutation 语义被复用，但锁释放、异步 applyStructure、partition instance 和 Keeper mutation tree 都是 SMT 适配；没有复制日志。

### 5. truncate、applyStructure、publish：`.cpp:845-1123`

**方面 1：放行。**

- truncate 只删连续完成前缀，保留 finished_mutations_to_keep；直接从 Keeper parts/outdated/intention/replica metadata 读保护证据。
- 任意关键 record/partition children 读到 ZNONODE 会设置 `parts_changing`，本轮不推进 ALTER 截断，避免合并提交和 outdated batch 交错造成提前截断。
- mutation intention 在途时推迟；active replica metadata version、outdated batch min version 都参与保护；最终删除 multi 带 entry version Check 和 mutations Set。
- applyStructure 一次只推进一个 ALTER version：metadata/columns 成对读取并复核 metadata stat；先完成 data stage，再应用 next structure；应用时持 table locks，重新读本地 metadata 防止回退；本地替换后才写 replica metadata version。
- `applyStructureVersion` 的 cache reset、Keeper publish 和 condition notify 顺序正确，notify 在 mutex 下。

**方面 2/3：放行。**

`AltersSequence`/RMT 依据用于结构顺序，但 SMT 保留异步 updater 和 Keeper metadata pair；没有把同步 MergeTree 结构生效强行塞回 update()。

## 二、SharedMergeTreeAlterMutations.cpp

### 1. metadata/ALTER 预检查与本地设置：`.cpp:63-151, 375-426`

**方面 1：放行。**

- partition scope 固化为 ID，避免不同副本 session/timezone 计算不同；
- `checkAlterIsPossible` 调公共检查、去 implicit statistics、拒绝 table_readonly 和移动 TTL；
- 纯 settings/comment/non-replicated commands 在本地处理，混合结构 ALTER 则保留本地 settings/comment 并写 shared metadata；
- 设置/comment 在等待 barrier 前不落盘，失败不会留下半个本地 ALTER。

**方面 2：放行。**

comment/settings 的 RMT 对照有明确代码依据；SMT metadata watch 仍保留本地属性，不是机械覆盖。

### 2. barrier ALTER、wait_cutoff、Keeper multi：`.cpp:427-642`

**方面 1：放行。**

- 每轮先读 mutations version，再 update local mutation view；03541 drop/rename in-progress 检查在等待前；
- 首轮确定 wait_cutoff，之后只等待不晚于 cutoff 的 mutation，适应 SMT 分区独立完成；
- 等待前释放 ALTER lock，防止 applyStructure 互锁；等待后重取锁、assertWritable、核本机结构版本，版本变化报 CANNOT_ASSIGN_ALTER；
- 纯结构 ALTER 加 mutations parent Check，带 mutation 则 Set+Create，防止等待期间其他副本加 mutation 后提交旧 multi；
- multi 结果未知使用 operation_id/metadata version 决定，不确定不重复发；
- `alter_sync` 1/2/3 的本地结构/远端 replica metadata wait 保持原合同。

**方面 2/3：放行。**

普通 MergeTree barrier 等待是官方依据；释放锁、cutoff、partition instance、Keeper CAS 是 SMT 必要适配，未引入 RMT log。

## 三、SharedMergeTreeLightweightUpdate.cpp

### 1. block numbers、PatchPartsLock、顺序一致性：`.cpp:41-187`

**方面 1：放行。**

- holder reset/assumeUnlocked 不按路径删 block lock；
- 受影响 partition 分配 Op::Update block numbers，并保存 partition czxid；
- `update_sequential_consistency` 只等待更早的非-Update committing ops，避免两个 Update 互等；
- timeout、query cancel、shutdown 都会退出。

### 2. local view/snapshot/publish retry：`.cpp:189-303`

**方面 1：放行。**

- 在计算前同步到 `alter_partition_version` 目标，并记录实际 applied version；
- `PartitionIdToMaxBlock` 限制读到 update block，避免未来写入进入本次 update；
- 重试重新分配 block numbers/instances、重新同步视图、重新核 source parts；source 全 gone 返回 false；
- sink retry 使用新 holder，不复用已经冲突的旧发布状态。

**方面 2/3：放行。**

RMT lightweight update 的 block/wait 边界有直接依据；patch parts 和 shared virtual parts 的发布仍通过 SMT Sink/Updater，不是副本间 fetch。

## 四、SharedMergeTreePartitionCommands.cpp

### 1. 公共 helpers / commit outcome：`:30-434`

**方面 1：放行。**

- LockRef 核 czxid/owner；alter_partition_version 带 version；instance Check 核 block_numbers czxid；
- `decideOutcome` 在 session fence 后区分 NotCommitted/Committed/Unknown；Unknown 不 undo/不重做；
- `commitCommand` 事务 external options 不 rollback blobs，hardware error 先决定 outcome，NotCommitted 复用同 locks resend，Unknown 抛 UNKNOWN_STATUS_OF_TRANSACTION；
- wait in-range locks 有 timeout/cancel，锁号范围只等 `< N`，不形成自等待。

**方面 2：** RMT commit outcome/partition command 结构为依据；SMT 使用 shared disk transaction + Keeper instance proof，适配正确。

### 2. source/patch/detached helpers：`:436-719`

**方面 1：放行。**

- readSourceParts 直接读 Keeper records，不依赖本机 part；排除 intention、fake drop range、已覆盖 parts；
- assertNoPatchesForSources 读所有 patch partition，并把 parts root/original partition versions带入后续 multi，防并发 patch 发布；
- hardlinkPart 使用 shared metadata transaction；Packed 明确 NOT_IMPLEMENTED；
- DETACH 跳过源 metadata_version.txt，在同 transaction 写 detached 版本；ATTACH 严格解析 CORRUPTED_DATA；
- NewPart block directory collision 检查和实例 czxid 保护正确。

### 3. attach/replace/move：`:721-1483`

**方面 1：放行。**

- attachSharedPart 将普通 ATTACH/RESTORE 共用一个 publish multi；只读、source missing、alter/structure/instance/lock 检查明确；
- ATTACH 对现有 ALTER entries 做 CheckStat instance/version，截断/变化让命令重试；
- DROP/DETACH、TRUNCATE、DROP PART 的 drop range 与 intention/patch/hash/block lock 交互均在同一 multi 中核对；
- `FORGET` 先同步 reduce、要求 parts/block locks 全空，再以 parent czxid/lock/Set notifications 原子删除；
- REPLACE/ATTACH FROM/MOVE 读共享 Keeper source records、same disk/structure/writable、source instance/patch protections、target backpressure 和两个表 version CAS；
- lost outcome 通过 OutcomeCheck 不确定时保留对象/抛 Unknown，不生成第二个新快照。

**方面 2/3：放行。**

RMT partition command checks 被复用；粒度检查已按 04150 撤掉，不比官方 SMT 保守。共享文件不副本间复制，跨表操作仍是同 Keeper/shared disk 事务。

## 读过且没问题的函数清单

### `SharedMergeTreeMutations.h`

`Status`、snapshot/expected/commands structs、wait/truncate/applyStructure API、part-in-progress、MergeState、所有 mutex/state 字段：`1-221`。

### `SharedMergeTreeMutations.cpp`

`Snapshot`、index/rebuild、update/checkDone、mutation snapshot/command selection、status/wait/KILL/truncate、applyStructure/publish/session、MergeState：`1-1169`。

### `SharedMergeTreeAlterMutations.cpp`

partition rewrite、structure set/check、block allocation/outcome、mutate/kill/alter、barrier wait_cutoff、remote sync wait：`1-715`。

### `SharedMergeTreeLightweightUpdate.cpp`

holder/block allocation、sequential wait、update/retry/update snapshot：`1-303`。

### `SharedMergeTreePartitionCommands.cpp`

commit outcome、range/lock/source/patch/detached helpers、attach/drop/detach/truncate/forget/replace/move：`1-1483`。

## 最终回报

必须改：**0 条**。

一句话清单：第 3 块五个文件共 3,891 行已逐行通读；分区/drop range、mutation/结构异步、wait_cutoff、KILL/mutations_sync、轻量更新、partition command multi 和 RMT 适配均未发现新的阻塞问题。