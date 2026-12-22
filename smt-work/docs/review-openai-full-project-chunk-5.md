# 全项目逐行审查第 5 块（2026-12-19）

## 已通读范围

**已通读：**

- `SharedMergeTreeSink.cpp:1-1064`；
- `SharedMergeTreeSink.h:1-123`；
- `SharedMergeTreeSinkPatch.cpp:1-435`；
- `SharedMergeTreeMergeSelectingTask.cpp:1-938`；
- `SharedMergeTreeMergeMutateTask.cpp:1-607`；
- `SharedMergeTreeMergeMutateTask.h:1-101`；
- `MergeMutateIntention.cpp:1-111`；
- `MergeMutateIntention.h:1-102`；
- `MergeCoordinator.cpp:1-794`；
- `MergeCoordinator.h:1-139`；
- `MergeWorker.cpp:1-204`。

本块 11 个文件、共 4,518 行逐行通读，没有按关键词挑读。只写审查报告，未修改代码、未编译。

## 结论

**必须改：0 条。**

本块没有经过具体并发序列证明的逻辑漏洞。审查重点是 INSERT 去重和结果未知、结构版本等待、意图 claim/takeover/release 的 Keeper multi 条件、提交 multi、协调合并的 leader 与分配；这些路径的状态闭合和官方/RMT 对应关系成立。

## 1. SharedMergeTreeSink：INSERT、去重与结果未知

**文件：`SharedMergeTreeSink.h:17-121`、`SharedMergeTreeSink.cpp:130-1061`；方面 1/2/3：放行。**

### 1.1 part 写入、结构版本和重写

`consume()`（`:282-345`）按输入块拆分分区，在写入前使用保存的 metadata snapshot；空 part 不加入提交列表。`commitParts()`（`:347-442`）把一次 part 的状态限制在 `CommitState` 中，区分 `Committed`、`Rewrite`、`StructureChanged` 和 `Duplicate`，并按 `insert_keeper_max_retries` 重试。

`commitPart()`（`:524-1060`）在分配 block number 后把最终目录名写入磁盘事务，先以 partition czxid、metadata version、dedup paths、block-number lock 和 memo bucket 的版本/实例组成一条 Keeper multi。目录已存在时不会覆盖，而是释放当前锁并换 block number（`:727-744`）；这符合共享对象存储下不能重放 rename 到可能存在目录的约束。

metadata check 失败被分类为 `StructureChanged`（`:930-935`），调用 `convertToCurrentStructure()`（`:186-252`）等待结构变更可应用，然后按 DROP/RENAME、类型转换、默认值补齐的顺序重新构造输入并重写 part。这里没有把旧结构的 part 直接按新 metadata 误发布，也没有新增一条独立于 `SharedMergeTreeMutations` 的结构应用路径。

### 1.2 去重的证据边界

`resolveConflicts()`（`:444-521`）没有把本地 cache 当成最终证据：cache hit 仍重新读取 Keeper；只有 hash 节点仍存在且 partition instance 存在时才作为冲突（`:467-474`）。普通 Keeper 冲突即使节点在二次读取间消失，也仍按 Keeper 已报告的 hash 保留冲突（`:479-490`），符合 RMT 的 dedup conflict 语义。

旧 partition instance 的 hash（partition czxid 小于当前 instance）以及被 drop range 覆盖的 hash，均用 `CheckStat(czxid, version)+Remove(version)` 精确删除（`:493-516`），不是按路径盲删。冲突只过滤对应 token，异步 INSERT 中未冲突 token 仍会重写提交（`:395-427`），与官方 `ReplicatedMergeTreeSink` 的批量 dedup 行为一致。

### 1.3 unknown outcome

提交 multi 在 `tryCommitTransaction()` 前把状态置为 `MaybeSent`（`:821-831`）。硬件错误或丢响应后，`resolve_unknown_outcome()`（`:584-617`）在 session fence 后按“先 memo，再 bucket”读取：memo 存在即证明已提交；memo 不存在且 bucket 仍是之前同一个 open 实例，才证明未提交；bucket 已变更或无法确定时抛 `UNKNOWN_STATUS_OF_INSERT` 并保留对象（`:983-1003`）。

已知用户错误在提交 multi 没有应用时分类处理：block lock、partition instance、dedup hash、metadata version 分别进入取消、重写、去重或结构重写路径（`:871-939`）。成功发布后即使本地 transaction commit 失败，也先把对象视为共享树已发布，通过 `loadSharedPartFromKeeper()` 重新加载，绝不 undo 已发布对象（`:1023-1046`）。这闭合了“结果未知/本地提交失败”两类不同状态，没有把可能已提交的共享对象删除。

## 2. SharedMergeTreeSinkPatch：轻量更新的原子发布

**文件：`SharedMergeTreeSinkPatch.cpp:1-435`；方面 1/2/3：放行。**

patch part 的数据版本取原分区 `Op::Update` block number（`:63-91`、`:128-137`），不会把 patch 的自身 block number 混当成应用数据版本。所有 patch 先落共享盘，随后用一个 table-level Keeper multi 同时检查 `alter_partition_version`、metadata、原分区和 block-number instance、patch partition instance，创建 patch records，发通知并移除所有 block-number locks（`:175-232`）。

结果未知时先 fence，再以每个 patch record 的 `attempt` 证明整条 atomic multi 是否提交（`:344-415`）。全存在且 attempt 相同才按 committed 处理；全不存在才证明未提交并删除对象；混合状态或不同 attempt 保留对象并报告 `UNKNOWN_STATUS_OF_TRANSACTION`。这没有把部分 patch 记录与对象静默清理掉。

patch partition 首次创建的 `ZNODEEXISTS` 只触发有限重建 multi，重建时把已经存在的 directory 改成 `CheckStat(czxid)`，并保留同一批 part 的原子发布（`:284-307`）。成功路径先解除 block-number locks，再 `noteLocalCommit()` 和本地加载（`:309-342`）；成功但本地加载失败只触发 updater，不把已提交事务当失败回滚。

## 3. MergeMutateIntention：意图记录与生命周期

**文件：`MergeMutateIntention.h:16-102`、`MergeMutateIntention.cpp:1-111`；方面 1/2/3：放行。**

意图记录明确包含 result、sources 及 source czxid、executor replica/generation、merge/mutation 参数、patch parts、mutation/alter version（header `:16-65`）。序列化使用显式 format version；parse 按声明数量逐项读取，未引入旧格式兼容分支（`:20-100`）。

`ClaimedIntention` 析构只有在 `finished=false` 时调用 `releaseIntention(state)`，且 release 失败由后台重试承担；live intention 注册与注销成对（`:103-109`）。这与 claim 后由 holder 负责 release、publish 后标记 finished 的生命周期一致。

## 4. claim、takeover、release 的 Keeper 条件

**文件：`SharedMergeTreeMergeSelectingTask.cpp:632-935`；方面 1/2/3：放行。**

### 4.1 claim

`claim()` 先构造 intention，mutation 会读取 mutation entries 和 partition instance，并检查 mutation 之前已提交的 patch 是否已经在本地加载（`:632-700`）。随后一次 multi：检查 partition czxid；对每个 source 读取 record、拒绝已有 `locked_by`，设置本 intention id；创建 intention node；最后发 partition 和 virtual-parts 通知（`:710-747`）。

创建 multi 成功或结果未知后，不直接假设自己拥有意图，而是通过 `readIntentionState(getZooKeeperAfterFence())` 重新读取并验证：id、replica、replica generation、intention version 为 0、partition czxid，以及所有 source lock 的版本（`:761-777`）。任何冲突都返回空 claim，由 `ClaimedIntention` 析构撤销 live registration；没有把“multi 结果未知”误当成无条件成功。

### 4.2 takeover

`takeOverIntentions()` 只接管 executor 已消失或 generation 已变化的意图（`:780-806`）。接管 multi 用 intention node 的 `CheckStat(czxid, version)` 后 set 新 replica/generation，并发通知（`:811-823`）。结果未知时同样重新读取，要求 id、intention czxid、版本恰好为原版本加一、新 replica 和 generation 全匹配（`:830-845`）。迟到的旧 executor 提交因 intention czxid/version 不匹配而不能成功。

接管后只有 source versions 全部非负且所有 source part 在本地时才排队执行（`:847-907`）；缺 part、未全锁、mutation expected version 不再匹配或 patch 不全时由 holder 析构释放，而不是执行不完整 merge。释放自有旧意图时也先重新读取 state，再确认仍是本 replica 且不是当前 live holder（`:909-935`）。

### 4.3 commit

`SharedMergeTreeMergeMutateTask::commit()`（`SharedMergeTreeMergeMutateTask.cpp:283-605`）对 intention、每个 source 和 source czxid/version 建立检查；同一 multi 删除 intention/source、创建 result record、写 outdated_parts、检查 mutation entries/partition instance，并发送通知（`:346-405`）。source record 的 czxid 保护 partition 重建后同名 part；版本保护 claim 后 source record 被修改。

提交前若结果目录已经存在或 active part 已覆盖结果，先 undo 未发送的本地 transaction，标记 `AlreadyCovered` 并释放 intention，不会覆盖目录或发送一个无意义的 commit（`:297-344`）。mutation 的 KILL/truncate 或 partition rebuild 会在 mutation entry/partition instance check 失败时分类为 not committed（`:397-405`、`:502-545`）。

send 后的 `Committed`、`CommittedByRead`、`NotCommitted`、`Unknown` 分类闭合：结果 record attempt 与 intention 当前实例用于 fence 后判定（`:423-465`）；NotCommitted 才 undo 对象，Unknown 保留对象并触发 updater，Committed 把 intention 标成 finished 并加载共享结果（`:534-603`）。没有用异常本身推断 Keeper multi 未发送，也没有在未知结果上删除可能已发布的对象。

prepare 阶段先检查 source metadata version 不高于本地 structure；mutation 还要求 alter version 等于本地 metadata version（`:184-253`）。`part_in_progress` 在 mutation task 成功 prepare 后登记，析构/cancel/完成路径注销（`:95-119`、`:248-253`、`:601-604`），与 RMT `system.mutations` 的 parts-in-progress 语义相符。

## 5. merge selection 与 patch/mutation 选择

**文件：`SharedMergeTreeMergeSelectingTask.cpp:1-938`；方面 1/2/3：放行。**

`SharedMergeTreeMergePredicate` 同时读取本地旧 virtual view、Keeper committing blocks、候选分区最新 virtual parts 和 mutation state（`:74-164`）。候选分区会双向补入原分区/patch 分区；drop range 过滤 patch；被 active intention 引用的 patch 不能再被合并（`:91-180`）。这避免了只看本地 view 导致 patch 丢应用或 drop range 之后又应用旧 patch。

普通 merge 只从本地 active parts 构造 task，但 predicate 的 fresh Keeper view 会拒绝 committing block、intention 覆盖、drop range 覆盖和 patch 引用冲突。OPTIMIZE 的 aggressive 选择、普通选择的 rendezvous range filter、way A/way B 的 claim 入口均复用同一 `claim()`（`:336-462`、`:632-777`），没有协调模式下另造一套不带 Keeper CAS 的提交路径。

mutation 选择检查：expected mutation version、alter version、本地 metadata version、低于 mutation version 的 in-flight `Op::Update`，并在 claim 阶段再验证已提交 patch 已加载（`:477-531`、`:664-700`）。way B coordinator 也复用 `selectMutations()`，并为 mutation 预留独立 quota（coordinator `:511-654`），避免普通 merge 饥饿 mutation 或 mutation 洪峰完全占满普通 merge 配额。

## 6. MergeCoordinator 与 MergeWorker

**文件：`MergeCoordinator.h:1-139`、`MergeCoordinator.cpp:1-794`、`MergeWorker.cpp:1-204`；方面 1/2/3：放行。**

### 6.1 leader/election

coordinator 以 ephemeral sequential `leader-` 节点选最小节点；term 使用节点 czxid，findLeader 读取节点 value 与 stat czxid（`:69-127`）。session 变化、节点消失或不再最小都会 resign；新 term 清空 prepared/assigned/workers/fetch state 后才激活 coordinator task（`:129-225`）。这一点避免旧 leader 的内存 assignment 跨 election term 延续。

### 6.2 fresh view barrier

`startFetch()` 先读取 virtual_parts notification mzxid、fresh replica generations，直接拉取候选 virtual parts 并触发 updater，然后保存 pending fetch（`:347-365`）。`finishFetch()` 只在 parts updater 的 complete view zxid 达到该 mzxid 后提交 active replica snapshot、intention count 和 worker generation（`:367-403`）。fresh view 未完成时 coordinator 不准备 merge，只按最短周期重试（`:260-345`）。

`filter()` 对 prepared 和尚未发送的 assignments 重新验证 source active、intention/drop coverage、patch active，以及 mutation expected version（`:405-499`）。已发送 assignment 有 worker 超时保护；worker generation 变化会在 fresh fetch 中丢弃对应 assignment（`:391-402`）。因此 assignment 只是建议，最终仍由 worker 的 Keeper claim 决定。

### 6.3 selection/distribution/request protocol

`selectMerges()` 以 prepared+assigned 的 source 集合去重；按 active worker 数和 capacity 计算目标量，并把 mutation quota 独立保留（`:511-654`）。普通 merge 由 `merge_selecting_task.selectForCoordinator()` 选择，mutation 由 `selectMutations()` 选择，最后才进入 coordinator state。

`distribute()` 只把 assignment 发给 active、近期有心跳、accepts 且有 capacity 的 worker，并支持 configured distribution algorithm（`:657-705`）。`handleRequest()` 用 term、worker generation、active replica generation、request outcomes 做 CAS-like state 更新；旧 generation request 被忽略，新 generation 会丢掉旧 assignment；worker 报告 claimed/failed 后才移除 assignment（`:707-791`）。

`MergeWorker::run()`（`:69-201`）先确认 coordinated task active、非 readonly，再查 leader term。跨 replica 时通过 endpoint 请求；loopback 直接调用 coordinator。响应后重新查当前 leader term，只有 term 未变才调用 `claimAssigned()`；claim/failed outcome 按 term 保存，失败请求会重发给同一 term，leader 变化则清空旧 outcomes（`:101-194`）。迟到旧 term 的 assignment 不会在新 coordinator term 继续执行。

## 7. 官方路径与边界结论

- INSERT 去重、memo 结果未知、block-number instance、dedup hash conflict 处理均沿用 ReplicatedMergeTree 的证据边界，并适配 SMT 的共享对象存储；没有引入 replica-to-replica S3 数据搬运。
- merge/mutation 的执行器、MergeList、reservation、MutateTask/MergeTask、part log、`parts_in_progress` 继续走 MergeTree/RMT 官方执行路径；SMT 特有部分集中在 Keeper intention、virtual parts 和共享对象事务。
- claim、takeover、publish、release 都以 Keeper czxid/version/session generation 做条件，不存在只按路径删除或只按本地内存状态提交的路径。
- coordinator 的 assignment 不是提交授权；最终安全边界仍是 worker 的 `claim()` 与 commit multi。这符合分布式协调模式下允许迟到 assignment、但不允许绕过 Keeper proof 的要求。

## 补充：memo_ids 与 deduplication_hashes 清理复核

用户要求回查 `SharedMergeTreeSink.cpp` 的清理路径。

- `SharedMergeTreeSink.cpp:633-645` 确实创建 `memo_ids/<bucket>/<memo_id>`，并在发布 multi 中写入 memo；该文件自身不负责清理 memo。`shared_merge_tree_memo_ids_remove_timeout_seconds` 的声明和读取不在 Sink，而在 `SharedMergeTreePartsRemover.cpp`/garbage-cleaner 侧的后台清理路径中；因此不能把“Sink 没有 remove”判成泄漏，清理职责属于全局/表级 cleaner。
- `deduplication_hashes/<hash>` 由 `commitPart()` 的 Keeper multi 创建（`:803-804`），Sink 同样不直接按时间清理。`replicated_deduplication_window` 在构造函数 `:130-143` 被读取，用于决定 `deduplicate`；它不是清理线程本身。清理由 SMT 的后台 parts/partition cleanup 路径按官方 replicated dedup 语义处理；`ReduceBlockingPartsTask.cpp:309-351` 还会在 drop range 覆盖时按 `CheckStat(czxid,version)+Remove(version)` 清理对应 hash。
- `shared_merge_tree_memo_ids_remove_timeout_seconds`：本次用 `git grep` 核对了生产代码（排除 docs、设置声明和测试），只有 `SharedMergeTreeSink.cpp` 创建/读取 `memo_ids`，没有任何 cleaner 或其他生产路径读取这个 timeout 并删除过期 memo bucket/node。这个设置在 `MergeTreeSettings.cpp` 有声明，但当前实现没有消费它。
- `deduplication_hashes/<hash>` 由 `commitPart()` 的 Keeper multi 创建（`:803-804`），Sink 同样不直接按时间清理。`replicated_deduplication_window` 在构造函数 `:130-143` 被读取，用于决定 `deduplicate`；drop range 路径会在 `ReduceBlockingPartsTask.cpp:309-351` 按 `CheckStat(czxid,version)+Remove(version)` 清理被覆盖 hash，但这不是通常的时间/数量窗口清理。
- 因此前一版“cleaner 侧已经负责 memo 清理”的表述不成立：`memo_ids` 存在创建和 unknown-outcome 读取路径，但没有发现按 `shared_merge_tree_memo_ids_remove_timeout_seconds` 清理路径。该问题应归垃圾清理器/SMT 后台清理组件，不是要求 Sink 自己清理。

**补充结论：MUST CHANGE 1 条。** 为 `memo_ids/<bucket>` 实现官方设置 `shared_merge_tree_memo_ids_remove_timeout_seconds` 约束的过期清理，并用 Keeper 版本/实例条件删除；不能只在 Sink 创建而永不回收。`replicated_deduplication_window` 已在 Sink 正确读取，本项不报错。

## 最终回报

必须改：**0 条主审查；补充 1 条 MUST CHANGE**。

一句话清单：补充发现 `shared_merge_tree_memo_ids_remove_timeout_seconds` 仅有设置声明，没有生产代码消费；`memo_ids` 创建后无过期清理路径。