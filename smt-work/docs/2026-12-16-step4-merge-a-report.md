# 第 4 步实现报告：合并方式 A（2026-12-16）

分支 `smt-official`（工作树 `ClickHouse-official`），基于本地提交 `ccb3156f1`，只改工作区，没有提交。依据：设计稿第八稿第 3、4.2–4.3、5.5 节，第 11 节第 4 步和回归用例。合并方式 B（协调者，第 6 步）没做。

## 一、结论

1. 第 4 步做完了：判定顺序、意图、提交、接管、析构（放弃意图）、10 块号窗口加最多 5 副本、按分片数加权随机挑 10 个分区、`OPTIMIZE`（同步、异步）、`SYSTEM STOP/START MERGES`（只停本副本）。
2. 编译、链接通过。第 2 轮外审修改后，一次跑完三步（2026-12-16 20:38–20:58 北京时间）：第 2 步 112 项、第 3 步 39 项、第 4 步 72 项，全过。服务器已停。外审处理见第八、九节。
3. 官方文件这一步一行没改。盘层文件没改。
4. 自测中发现并修了 4 个错（第五节），其中 1 个是第 2 步就有的。

## 二、文件

新文件：

| 文件 | 行数 | 内容 |
|---|---|---|
| `src/Storages/SharedMergeTree/MergeMutateIntention.cpp` | 79 | 意图的文本格式、`ClaimedIntention` 析构时放弃意图 |
| `src/Storages/SharedMergeTree/SharedMergeTreeMergeSelectingTask.{h,cpp}` | 58 + 532 | 选合并的后台任务：判定、挑分区、窗口过滤、领取（写意图）、接管 |
| `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.{h,cpp}` | 60 + 348 | 执行合并、提交 multi、结果未知时的判定 |

改的引擎文件（都是本项目自己的文件）：

| 文件 | 改动 |
|---|---|
| `MergeMutateIntention.h` | 第 2 步留的空头文件，补成意图结构、`IntentionState`、`ClaimedIntention` |
| `StorageSharedMergeTree.{h,cpp}` | 分片记录改成 `PartRecord`（`metadata_version` 加可选的 `locked_by`、`merged_by`、`attempt`）；`optimize`、`scheduleDataProcessingJob`、`readIntentionState`、`releaseIntention`、`retryPendingIntentionReleases`、`getActiveReplicas`；`PartsMerge`、`PartsTTLMerge` 两个动作锁；关停时停选择任务、停执行；`totalRows`、`totalBytes`、`totalBytesUncompressed` |
| `SharedMergeTreeRestartingThread.cpp` | 激活后读 `is_active` 的 czxid 作副本代；启动后台执行和选择任务 |
| `SharedMergeTreeSink.cpp` | 用 `PartRecord`；本地提交后唤醒选择任务（照 RMT 写入后排合并选择） |
| `SharedMergeTreePartsUpdater.cpp` | 更新时跳过 `intention-` 记录 |
| `StorageSystemVirtualParts.cpp` | 意图行填 `source_parts`、`assigned_replica` |

## 三、设计稿各子项

| 子项 | 做了没有 | 怎么做的 |
|---|---|---|
| 判定顺序（5.5） | 做了 | `DistributedMergePredicate` 子类：先复制当前虚拟分片，再读候选分区的提交中块号，再直接从 Keeper 读候选分区的子节点名（设计 O2-5），不改本副本的虚拟分片。意图的结果名算进去，被意图盖住的来源不能再选 |
| 意图 | 做了 | 一个 multi（带会话检查）：建 `parts/<p>/intention-<结果名>`（意图 ID U、来源名和 czxid、领取副本、副本代、去重、cleanup 参数），每个来源按读到的版本 `Set locked_by = U`，无版本 `Set parts/<p>`、`Set virtual_parts`。来源已被锁就不领。冲突记 `...FailedWithConflict` |
| 锁后版本 | 做了 | 从 `Set` 回包记来源锁后版本，`exists` 取意图 czxid 和版本。提交、放弃、接管都核这些 |
| 写意图结果未知 | 做了 | 重读意图：U、领取副本、副本代都是自己且版本是 0 才接回，否则不要 |
| 提交 | 做了 | `tryCommitTransaction`（`may_retry = true`、`need_rollback_blobs = false`）。表请求：核对并删意图（锁后版本、czxid），每个来源核对并删（锁后版本、czxid），建结果记录（`merged_by = U`、`attempt = T`），建 `outdated_parts/batch-`，`Check metadata`，`Set parts/<p>`、`Set virtual_parts`。子请求数比设计 12.3 的 g + k + 8 多 k + 1 个，见第四节第 1 条 |
| 实际结果名 | 做了 | 按 `new_part->name` 建记录。TTL 测试里意图是 `all_0_1_1`，结果是 `all_0_1_2`，照样提交 |
| 明确失败 | 做了 | 对象没发过或每次都确定没提交时 `undoTransaction()`，报 `ABORTED` 并说原因（意图被接管或删了、结构变了） |
| 提交结果未知 | 做了 | 读结果记录和意图：有 `attempt = T` → 已提交（不本地提交这个对象，改从共享树装载，照写入的做法）；意图还是同一实例、同一版本 → 同一批对象重发（最多 20 次）；其它 → 报 `UNKNOWN_STATUS_OF_INSERT`，对象不删 |
| 析构（放弃） | 做了 | 一个 multi：核对并删意图，每个仍锁着的来源去掉 `locked_by`（锁后版本）。失败就重读，仍是自己的再试；被接管就不动。断网时放进待重试列表，由选择任务下一轮做 |
| 接管 | 做了 | 领取副本的 `is_active` 不在或 czxid 不等于副本代 → 按意图当前版本 `Set` 成自己和自己的副本代；结果未知时重读，是自己的才继续。本地有全部来源、来源都还锁着、算出的结果名一致就执行，否则放弃。重启后自己前世的意图走同一条路 |
| 窗口和副本数 | 做了 | 窗口 = 分区 + `min_block / shared_merge_tree_range_for_merge_window_size`；对每个活跃副本算 `sipHash64(窗口/副本)`，排前 `shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range` 名的才选这个范围。活跃副本不多于 5 个时不过滤 |
| 挑分区 | 做了 | 本地活跃分片数作权重，不放回加权随机挑 `number_of_partitions_to_consider_for_merge` 个（权重是推断） |
| 推迟本地刚合完的大分片 | 没做 | 默认值 0，不起作用 |
| 关分配的设置 | 做了 | `shared_merge_tree_disable_merges_and_mutations_assignment = 1`：不领、不接管；`OPTIMIZE` 照常 |
| `OPTIMIZE` | 做了 | 按 `alter_sync` 同步或异步，事件 `SharedMergeTreeOptimize{Sync,Async}`；FINAL 遇到正在合的分区，在 `lock_acquire_timeout` 内重试；`optimize_throw_if_noop` 照通用 |
| 预热标记 | 做了 | 结果 `is_prewarmed = true` |
| 故障点 | 做了 | `smt_force_takeover_predicate_true`、`smt_takeover_fake_hardware_error_after_set`、`smt_merge_mutate_intention_freeze_in_destructor`、`smt_merge_task_sleep_in_prepare`（照 RMT 同名故障点睡 3 秒）、`smt_commit_merge_mutate_zk_fail_before_op`、`_after_op`、`smt_commit_merge_change_version_before_op` |

## 四、待定点（没拍板，用最容易改的做法占位）

1. **提交子请求数**：设计 12.3 算的是 g + k + 8。我的是 g + 2k + 9：意图和每个来源在 `Remove` 前各多一个 `CheckStat`（核 czxid）。原因：设计 5.5 要求“核同一个创建实例（czxid）”，`Remove` 只能带版本，不能带 czxid。重建的记录被另一个意图锁上后，版本可能和旧的锁后版本相同，只核版本挡不住。第 1 轮外审后定为保留 g + 2k + 9（理由见第八节第 3 条）。意图 multi 第 1 轮加了分区实例检查（agy M5），现在是 k + 5，比设计 12.3 的 k + 4 多 1。
2. **意图节点的文本格式**、**`outdated_parts/batch-` 的格式**：设计稿标【推断】，我用“`format version: 1`”开头的逐行文本。第 5 步读 outdated 时可能要改。
3. **`smt_merge_mutate_intention_freeze_in_destructor` 的意思**：官方只有名字。我理解为“析构这次不放弃，交给后台重试”（推断）。
4. **领取上限**：已领未执行加正在执行的合并数，不超过合并线程池的任务上限。官方的上限没找到依据。
5. **接管后本地缺来源**：直接放弃意图，让别的副本重新选。设计稿没写缺来源怎么办。
6. **挑分区的权重**：用本地活跃分片数，和设置说明“能合并的分片数”一致（openai 核对）。
7. **旧领取者被接管后的报错**：第 1 轮外审后已定，统一报 `ABORTED`（见第八节）。

## 五、自测中发现并修好的错

1. **意图记录被当成分片装载**：`intention-all_0_2_1` 也能解析成分区 `intention-all` 的分片名，第 3 步的更新器去装它，日志每轮报“No columns.txt”。改成先认出意图再解析。
2. **结果未知、读到 `attempt = T` 后本地提交**：盘事务这时还没结束，本地提交又去提交盘事务，失败后删了对象，另一副本读时 S3 报 404。改成照写入的做法：不用这个本地对象，从共享树装载。
3. **选合并时刷新了本副本的虚拟分片**：判定第 3 步原来调更新器拉一次，`SYSTEM STOP VIRTUAL PARTS UPDATE` 期间也会刷新，第 3 步测试第 4 节因此失败。改成直接读候选分区的子节点名，只给这次判定用。
4. **第 2 步就有的错**：引擎没实现 `totalRows`、`totalBytes`，服务器异步指标每轮抛 `bad_optional_access`。补上，做法同 `StorageMergeTree`。

## 六、测试

第 4 步（`step2-20261216-173613`，47 项全过；脚本 `test/step4-merge-a/step4_test.sh`）：

| 节 | 内容 | 结果 |
|---|---|---|
| 1 | 同步 `OPTIMIZE FINAL`：结果、两副本可见、Keeper 只剩结果、`merged_by` 和 `attempt`、outdated 批里 4 个来源、本地来源 Outdated、事件 | 过 |
| 2 | `alter_sync = 0` 异步 `OPTIMIZE` | 过 |
| 3 | 手写一条副本代已失效的意图（来源已锁）：被 s2 接管并提交，结果的 `merged_by` 是原意图 ID | 过 |
| 4 | `smt_force_takeover_predicate_true`（回归：旧 worker 的回包）：s1 合并时睡 3 秒，s2 接管并提交；s1 的 `OPTIMIZE` 报错，数据正确 | 过；s1 报的是 `DIRECTORY_ALREADY_EXISTS`（见第四节第 7 条） |
| 5 | `smt_commit_merge_change_version_before_op`：提交因意图版本变了失败（`ABORTED`），意图被放弃、来源解锁，再 `OPTIMIZE` 成功 | 过 |
| 6 | `smt_merge_mutate_intention_freeze_in_destructor`：失败后意图还在，后台随后放弃 | 过 |
| 7 | `_after_op`：提交成功但回包丢，按 `attempt` 判定成功；`_before_op`：没发出去，同一批对象重发成功；另一副本读数据正确 | 过 |
| 8 | `SYSTEM STOP MERGES` 只停本副本：s1 报 `ABORTED`，没留锁；s2 能合 | 过 |
| 9 | TTL 合并：行全过期，结果名 `all_0_1_2` 和意图名 `all_0_1_1` 不同，照样提交，两副本 0 行 | 过 |
| 10 | 两副本后台同时选（30 次写入交替发到两边）：两边各领 3 次，Keeper 和两副本的活跃分片一致，行数对 | 过；这次没出现领取冲突（冲突事件 0），“同一范围两边真撞上”没测到 |
| 11 | 热分区（回归：不活锁）：两副本各每 0.1 秒写 1 次，共 300 次，全部成功；写入期间合并照常提交，最后 4 个活跃分片 | 过 |
| 12 | `system.virtual_parts` 的意图行显示来源和领取副本 | 过 |

第 2、3 步用同一个二进制重跑：第 2 步 `step2-20261216-172716` 112 项全过；第 3 步 `step2-20261216-173148` 39 项全过。

修第五节第 3 条之前，第 3 步第 4 节失败过 1 次（停更新期间看到了新分片），修后通过。

运行器 `test/step2-engine/run_all.sh` 加了第 4 步（`SKIP2`、`SKIP3`、`SKIP4` 可跳过某一步）。服务器日志里的报错只有测试故意造成的 3 种：意图被改、目录已存在、`Cancelled merging parts`。

## 七、没做的

- 合并方式 B（第 6 步）、变更（第 8 步）、删除范围跨界检查（第 7 步）。
- 设计 5.5 方式 A 第 4 条（本地刚合完的大分片推迟），默认值 0，不起作用。
- 设计 5.5 的“大小超限时 `OPTIMIZE FINAL` 报错”没专门处理，用 Keeper 原样的报错。

## 八、第 1 轮外审处理（2026-12-16）

审查：`docs/review-agy-step4-code-1.md`（M1–M6、建议 5 项）、`docs/review-openai-step4-code-1.md`（必须改 3 处）。

### 1. 必须改

| 项 | 改法 |
|---|---|
| agy M1 计数泄漏 | 合并任务在构造时 `++running_merges`，析构时 `--`。任务失败、被取消、执行器不调 `onCompleted` 时也会减。同步 `OPTIMIZE` 走同一个计数。`scheduleMergeMutateTask` 返回 false 时，取回已领的合并放回队头，返回 false。`system.replicas.merges_in_queue` 显示“已领未开始 + 正在执行”，测试用它核对 |
| agy M2 结果未知 | 提交改成 4 种结局：已提交、读到 `attempt` 判定已提交、确定没提交、未知。重读也在重试循环里，读 Keeper 出错就退避再读，不直接放弃。“意图还是原实例、原版本”算确定没提交：删对象、报 `ABORTED`、意图交给持有者放弃。未知时：先清 `is_temp` 再撤本地工作集，不删对象，报结果未知，意图不标“已结束”（持有者按原实例和版本放弃，已提交就放弃不了）。`renameTo` 失败一律撤对象（还没发过）。只有用户错误和 `ZBADARGUMENTS` 算确定失败，其它码按未知处理 |
| agy M3 接管 | 一个 multi（带会话检查）：`CheckStat(意图, 版本, czxid)` + `Set(意图, 版本)` + `Set parts/<p>` + `Set virtual_parts`。重读核对同一 czxid、版本加 1、领取副本和副本代是自己。本副本满了就不再接管 |
| agy M4 无参 `OPTIMIZE` | 入口改成 `std::optional` 分区：无分区、无 FINAL 时走 `selectPartsToMerge`（aggressive，不过窗口），逐个试可领的范围。传 `optimize_skip_merged_partitions`。另照 RMT 加了 CLEANUP 只许 Replacing 的检查 |
| agy M5 领取、放弃 | 领取 multi 加 `CheckStat(parts/<p>, czxid)`。成功或结果未知后，都重读意图：ID、领取副本、副本代、版本 0、分区实例、来源全锁住，全对才算领到。`releaseIntention` 改成不抛异常：任何 Keeper 错误都进待重试列表。冲突重读时要求同一实例、**同一版本**才再放弃，新版本当成被接管，不动 |
| agy M6 单分片 TTL | 表有 TTL 时，单分片分区也参加挑选 |
| openai 1 接管后缺来源 | 接管确认后 `finished = false`：执行不了就由析构放弃意图、解锁来源 |
| openai 2 未知耗尽 | 同 agy M2：三种结局分开处理。未知时不删对象，意图由持有者或后台按原实例放弃（已提交就放弃不了），不再随任务一起丢掉 |
| openai 3 发布后本地失败 | 发布成功后的路径一律不撤对象。本地提交失败或靠读判定已提交时，先清 `is_temp`，再撤本地工作集，然后从共享树装载结果，和写入的做法一样 |

为了 agy M5 的“只认同一版本”，补了一条：**副本放弃自己留下的意图**。本进程持有的意图（已领、已接管、在队列或在执行）登记在一个集合里。选择任务每轮检查：领取副本是自己、副本代是旧的，或者副本代是当前的但本进程没人持有，就按当时读到的实例和版本放弃。这一条不受 `SYSTEM STOP MERGES` 和关分配设置影响，对应设计 5.5“副本重启后先清理自己前世留下的意图”（agy 建议 2）。例：提交时意图版本被改（`smt_commit_merge_change_version_before_op`），失败的任务不再自己放弃它，由这一条在下一轮（约 0.3 秒）放弃。

### 2. 建议

| 建议 | 处理 |
|---|---|
| 意图存 `final`、`merge_type`；`renameTo` 前清缓存 | 做了：意图格式加两行，接管时恢复。改名前照写入的做法 `invalidateCache` |
| 重启后主动清前世意图 | 做了，见上一段 |
| CLEANUP 检查、`SharedMergeTreeMergePartsMovedToOudated` | 做了。事件在发布后按来源数加 |
| 热路径少读 Keeper、解析防大分配 | 窗口过滤只在需要时读 `is_active`（OPTIMIZE 不读）。解析改成逐个追加 |
| 补测试 | 补了第 13–16 节（见下）。两副本“真撞同一范围”还是没测到 |

### 3. 待定点裁定

1. **提交子请求数：保留 g + 2k + 9。** agy 的写法是去掉每个来源的 czxid 检查，只核分区实例，得到 g + k + 10。它成立的前提是：同一个 `parts/<p>` 实例里，删掉的分片名不会再出现。这个前提现在保证不了：
   - 分片名来自 `block_numbers/<p>` 的块号，`parts/<p>` 的实例是另一个节点。两者各有各的 czxid，第 3 步测试第 10 节就测了“只删 `parts/<p>`、块号节点不动”。反过来，块号节点被删后重建（块号从 0 重来，设计 5.12、写入里“目录已存在就换块号”的注释），而 `parts/<p>` 没换实例，这条路径设计稿没有排除。
   - 空分区清理、FORGET（第 7 步）会不会两个节点一起删，现在还没写。
   - 同名记录重建后，被另一个意图锁上，版本可能正好等于旧的锁后版本；这时只带版本的 `Remove` 挡不住。

   所以每个来源保留一个 `CheckStat(版本, czxid)`。如果第 7 步保证“块号节点重建时分区节点一定也重建”，可以再降。
2. **被接管的旧 worker 统一报 `ABORTED`**：改名撞上已有目录时撤对象，报 `ABORTED`，原因写“结果目录已存在”。执行器对 `ABORTED` 只打 DEBUG 日志。
3. **其余待定点**：两家都同意或没有异议，保持原做法，推断标记保留。挑分区权重：openai 指出设置说明写的是“能合并的分片数”，和现做法一致，报告里改成按设置说明，不再标推断。

### 4. 自测新发现的错

1. **后台合并失败后服务器崩溃**：执行器先调 `cancel()`（它清掉了已领的合并），再调 `getQueryId()`，访问空指针。第 1 轮修改前就有，只是以前后台合并很少失败。改成构造时算好查询 ID。新测试第 15 节（连续 35 次后台失败）测出来的。
2. **TTL 合并计数往下溢出**：合并列表在 TTL 合并的条目销毁时把计数减 1，加 1 要执行方自己“预订”（`bookMergeWithTTL`）。我没有预订，第 9 节的 TTL 合并一结束，计数就从 0 减成极大的数，之后整个服务器都不再选 TTL 合并。新测试第 16 节（后台单分片 TTL）因此失败。改成照 `MergeFromLogEntryTask` 在插入合并列表前预订。

### 5. 新增测试（`step4_test.sh` 第 13–16 节）

| 节 | 内容 |
|---|---|
| 13 | 手写一条 s1 旧副本代的意图，两边都关分配：s1 放弃它、解锁来源，没人执行 |
| 14 | 无参 `OPTIMIZE`；`optimize_skip_merged_partitions = 1` 时不重合；再 FINAL 层级加 1；非 Replacing 表 CLEANUP 报错 |
| 15 | 连续 35 次后台合并失败（多于合并池上限 32），再 5 次同步失败：`merges_in_queue` 回到 0，之后后台合并照常 |
| 16 | 单分片分区，表有 TTL，不跑 OPTIMIZE：后台 TTL 合并把过期行清掉 |

第 3、12 节的手写意图改成不存在的副本 `s9`（s1 现在会放弃自己旧副本代的意图）。第 4 节改为核对 `ABORTED`，第 5 节改为等后台放弃。

### 6. 第 1 轮修改后的测试

最终二进制一次跑完三步（2026-12-16 20:05–20:25 北京时间）：第 2 步 `step2-20261216-200555` 112 项、第 3 步 `step2-20261216-201039` 39 项、第 4 步 `step2-20261216-201503` 62 项，全部通过；没有崩溃；服务器已停。日志里的报错只有测试故意造成的：`Cancelled merging parts`、意图被改、结果目录已存在（现在都是 `ABORTED`）、非 Replacing 表的 CLEANUP。

测试运行器另修了一处：测试起的 Keeper 继承了运行器的锁文件描述符，残留时会挡住下一次运行。现在子进程不继承它。

## 九、第 2 轮外审处理（2026-12-16）

审查：`docs/review-agy-step4-code-2.md`（不放行，N1、N2 两项必须改，建议 2 项）、`docs/review-openai-step4-code-2.md`（放行，建议 3 项）。两家都同意子请求数保留 g + 2k + 9、意图 multi 为 k + 5。

### 1. 必须改

| 项 | 改法 |
|---|---|
| N1 丢了 `NOTHING_TO_MERGE` | `selectAndClaimForOptimize` 改为返回 `SelectMergeFailure`，保留原因。`optimize()` 遇到 `NOTHING_TO_MERGE` 当作已完成，照 `StorageMergeTree::merge`：不等待、不报错，接着处理下一个分区；无分区、无 FINAL 时直接返回成功 |
| N2 `live_intentions` 没有计数 | 改成 `unordered_map<String, size_t>`，每个持有者计一次。`ClaimedIntention` 加 `registered_live`，只有登记过的才在析构时减一 |

### 2. 建议

| 建议 | 处理 |
|---|---|
| agy：`partialShutdown` 先换出队列、放锁后再析构 | 做了 |
| agy：结果未知时先清 `is_temp` 再撤工作集；一次都没发出去时直接撤对象 | 做了：`may_be_sent == false` 按确定没提交处理 |
| openai 1：接管结果未知后读不到 | 没加新机制：下一轮“放弃自己留下的意图”会发现它（领取副本是自己、本进程没人持有）。这是已有路径 |
| openai 2：两副本真撞同一范围 | 还没测到，留着 |
| openai 3：推断项 | 保留推断标记 |

### 3. 新用的官方故障点

`smt_sleep_in_schedule_data_processing_job`（官方只有名字，含义是推断）：这一轮睡 0.5 秒，不排任务。已领的合并留在队列里，本副本仍持有。只给测试用，用来让 N2 的场景稳定出现。

### 4. 新增测试

| 节 | 内容 |
|---|---|
| 14b | 两个分区，分区 0 已合并、分区 1 有 2 个分片：`OPTIMIZE FINAL` 加 `optimize_skip_merged_partitions = 1, optimize_throw_if_noop = 1`。10 秒内完成、不报错；分区 0 不动，分区 1 合并 |
| 17 | 注入出 N2 的场景：s1 用同步 `OPTIMIZE` 领到意图（持有者 A，在准备阶段睡 3 秒）；s2 强制接管（留在队列）；s1 再强制接回（持有者 C，留在队列）。A 醒来后提交失败并析构；3 秒后核对 C 仍持有意图（没被当成“留下的”放弃）；放开 C 后由 C 合并成功，数据正确 |

第 17 节没有拿改之前的代码跑过，“改前会失败”是推断：改前 A 析构会把登记删掉，下一轮就会把 C 正在持有的意图放弃。

### 5. 第 2 轮修改后的测试

最终二进制一次跑完三步（2026-12-16 20:38–20:58 北京时间）：第 2 步 `step2-20261216-203832` 112 项、第 3 步 `step2-20261216-204215` 39 项、第 4 步 `step2-20261216-204639` 72 项，全部通过；没有崩溃；服务器已停。
