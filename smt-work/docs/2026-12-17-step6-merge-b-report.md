# 第 6 步：合并方式 B（协调合并）报告

基于本地提交 `acdfc48af`。依据：设计稿第 11 节第 6 行、第 5.5 节“方式 B”、第 2.2 节、第 3.1 节、第 15 节第 17、18 行；计划审查 `review-agy-step6-plan-1.md`、`review-openai-step6-plan-1.md`（第 2 稿按两家意见改）。

## 一、实施计划（第 2 稿）

**官方痕迹**（只用这些名字）：13 项表设置（`MergeTreeSettings.cpp:2145-2188`）；`MergeCoordinatorDistributionAlgorithm`（`SettingsEnums.h:571-577`）；15 个事件 `CoordinatedMerges*`（`ProfileEvents.cpp:1558-1572`）；3 个指标（`CurrentMetrics.cpp:547-549`）；符号 `isCoordinatedMergesTasksActivated`（`dolor.py:425`）；协调者把一批请求经 `MergeSelectorApplier` 交给选择器（PR #141195，`official-sources/web/61:24`），`selectPartsToMerge` 返回多个结果。没有协调者专用的故障点。CoordinatedFetch 两家同意留到第 11 步。

**结构**（类名、文件名是项目命名【推断】，官方只有事件前缀）：
1. `SharedMergeTree/MergeCoordinator.{h,cpp}`：选举任务和协调者任务，两个都是表级 `BackgroundSchedulePool` 任务。`MergeWorker.{h,cpp}`：worker 任务。端点加在 `SharedMergeTreeInterserverEndpoints`。不改官方文件。
2. 选举（【推断】，照 RMT 旧选举 `LeaderElection.h:21-34`）：在 `merge_coordinator/` 下建临时顺序节点 `leader-`，节点值是副本名；序号最小的当协调者；watch 子节点列表。**任期 = 协调者选举节点的 czxid**，不另造编号。选举任务常驻：每 `election_check_period_ms` 按当前设置检查一次，开关关了就删节点、清状态。ALTER MODIFY SETTING 不用重启（本引擎还不支持 ALTER，要到第 8 步才能测）。
3. 数据来源：协调者用本机 Active 分片，和第 4 步同一个判定（`DistributedMergePredicate` 的顺序：复制虚拟分片 → 读提交中块号 → 直接读 Keeper 的候选分区），同一个收集器。分片大小、行数取本机对象（记录里没有）。
4. 开关（`activated` = enable 或 activate）：
   - enable = 1：方式 A 只停“自己挑合并”。`releaseOwnLeftIntentions`、`takeOverIntentions`、OPTIMIZE 照跑。
   - enable = 0、activate = 1：选举和协调者照跑，挑合并、攒统计，但不分配；worker 不要分配；方式 A 照常。
   - 都是 0：不选举、不协调，方式 A。
   - `disable_merges_and_mutations_assignment = 1`：协调者不挑也不分；worker 不认领；接管照第 4 步，也不做。
   - `SYSTEM STOP MERGES`：本副本 worker 报“不接收”，收到的分配一律报失败；不影响别的副本接管。

**协调者一轮**（`CoordinatorUpdate*`；状态用读写锁，`LockState*` 计次数和时间）：
1. 不是协调者（任期 0）：不跑。失去任期时清空全部状态，指标归零。
2. 每 `fetch_fresh_metadata_period_ms` 读一次 Keeper（`FetchMetadataMicroseconds`）：强制刷新一次虚拟分片，读活跃副本及其副本代，数意图。
3. 过滤（`FilterMicroseconds`）：已准备的合并，来源不再是本机 Active、或已被意图锁住的，丢掉。已分配的合并，下面四种情况回收：worker 报了结果；worker 不再活跃；送出后超过 2 × `regular_timeout_ms` 没有结果；还没送出、但 worker 超过 2 × `regular_timeout_ms` 没来要【推断】。
4. 挑合并（`SelectMergesMicroseconds`）：目标数 `merges_prepare_count`，`auto` = 单副本上限 × 活跃副本数。单副本上限取合并执行器任务上限和 `max_replicated_merges_in_queue` 的较小值【推断】，`canClaimMoreMerges()` 改用同一个值。每次调用最多带 `max_merge_request_size` 个约束；选择器是 Trivial 时只带 1 个（26.8 的 `TrivialMergeSelector.cpp:15`）。范围过滤排除“已准备 + 已分配”的来源，意图锁住的来源由判定排除。某次一个都没挑出就停。
5. 分配（只在 enable = 1 时）：候选 worker 要同时满足四条：活跃；最近 2 × `regular_timeout_ms` 内报过；报了“接收”；负载 < 容量。负载 = 报的在做数 + 已分配数。按 `distribution_algorithm` 选人（具体公式是【推断】）：
   - `sainte_lague`：取 容量 / (2 × 负载 + 1) 最大的；
   - `water_filling`：取负载最低的。
   - 并列时按副本名。没报过的新副本不分。
6. 周期：这一轮挑出或分出了合并，就回到 `min_period_ms`；否则乘以 `factor`，不超过 `max_period_ms`。min 至少按 1 算，factor 至少按 1 算【推断】。worker 来请求且有空槽时，立刻唤醒协调者。
7. 指标：`CoordinatorRunningMerges` = 意图数，`CoordinatorAssignedMerges` = 已分配数。

**worker 一轮**（`WorkerUpdate*`；HTTP 格式是【推断】）：
1. 从 Keeper 找协调者：`merge_coordinator/` 下序号最小的节点，读它的值（副本名）和 czxid（任期）。
2. 请求内容：协议版本、任期、本副本名和副本代、容量、在做数、是否接收、上一轮各分配的结果（已认领 / 失败）。协调者是自己时直接调用，不走 HTTP；不管走不走 HTTP，`AssignmentRequest*` 和 `AssignmentResponse*` 都计数。
3. 协调者先核任期：不是协调者，或任期不同，就回“非协调者”，worker 下一轮马上重查。回复里也带任期，worker 再核一次。
4. 对每个分配，先检查：本副本还接收；`canClaimMoreMerges()`；不禁止分配；来源都是本机 Active（缺了就报失败，并触发分片更新）；结果名对得上。检查过了，就在 `select_mutex` 下调用第 4 步的 `claim()`（先 `registerLiveIntention`，再写 Keeper）。冲突报失败，最终以 Keeper 的意图为准：旧任期的迟到分配在认领时自然冲突。
5. 周期：拿到了分配、刚做完一个合并、协调者换了，下一轮用 `fast_timeout_ms`；否则用 `regular_timeout_ms`。指标 `WorkerAssignedMerges` = 上一次回复带来的分配数【推断】。

**状态机**（一个合并在协调者里）：已准备 →（分给 W）已分配·没送出 →（W 来要）已分配·已送出 →（W 报已认领）删掉，此后它是 Keeper 意图，算 RunningMerges。四种情况直接删掉：W 报失败；超时；W 不再活跃；任期没了。OPTIMIZE 和接管不经协调者，直接认领；撞上协调者的分配时，后写意图的一方冲突退出。下一轮过滤时，判定会排除被意图锁住的来源。

**测试**：3 台（第 3 台端口 9603 / 9613）。合并分布到 3 台；杀协调者后选出新协调者，任期变化，已写的意图照常做完；worker 拿旧任期请求被拒；enable、activate 三种组合；禁分配；STOP MERGES；同一分区 OPTIMIZE 和协调者分配并存；Trivial 选择器；各事件、指标。第 4 步测试显式设 enable = 0。重跑第 2–5 步和 fix1。

**仍找不到痕迹的点**（都按上面写的推断做）：
1. 选举节点的路径和值。
2. HTTP 报文。
3. 两种分配算法的公式。
4. 单副本上限取多少。
5. 回收超时为 2 × regular。
6. 周期怎么变。
7. worker 指标的含义。
两家没有互相冲突的意见：openai 原提“把任期写进意图、在 multi 里核”，协调方已裁定用选举节点的 czxid 当任期、以 Keeper 认领为准。

## 二、实现（按第 2 稿计划，没有提交）

| 文件 | 内容 |
|---|---|
| `SharedMergeTree/MergeCoordinator.{h,cpp}`（新） | 选举任务（常驻，按当前设置进出选举）；协调者任务（读 Keeper、过滤、挑合并、分配、周期）；`handleRequest()` 回答 worker；读写锁和三类锁事件；两个协调者指标 |
| `SharedMergeTree/MergeWorker.{h,cpp}`（新） | worker 任务：从 Keeper 找协调者、带任期要分配、逐条认领、下一轮报结果；协调者是自己时直接调用；worker 指标 |
| `SharedMergeTreeInterserverEndpoints.{h,cpp}` | 报文结构 `MergeAssignment*`、端点 `SharedMergeTreeMergeCoordinator:<副本路径>`（照 outdated 端点的写法） |
| `SharedMergeTreeMergeSelectingTask.{h,cpp}` | enable = 1 时只停方式 A 的自主挑选；`select()` 可带协调者的范围过滤和多个约束；新 `selectForCoordinator()`、`claimAssigned()`（在 `select_mutex` 下调第 4 步的 `claim()`） |
| `StorageSharedMergeTree.{h,cpp}`、`SharedMergeTreeRestartingThread.cpp` | 成员、端点注册注销、启停顺序；`getMaxMergeTasks()`（`canClaimMoreMerges()` 共用）、`isCoordinatedMergesTasksActivated()`；合并结束和 `START MERGES` 时让 worker 尽快再要 |

没有改官方文件。测试改动：第 4 步所有表显式 `shared_merge_tree_enable_coordinated_merges = 0`；`common.sh` 的 `stop_all` 加第 3 台，`start_keeper` 等到 Keeper 能回答再返回（一次 Keeper 启动慢导致服务器起不来）；新 `test/step6-merge-b/step6_test.sh`，接在 `run_all.sh` 第 5 步之后。

自测中改正的地方：测试原先要求每个分区都合到 1 个分片。但官方简单选择器不会一次合并少数几个小分片（它的基数），方式 A 也一样，所以改成“比写入时的分片少”。这不是代码问题。

没做、没测的：
- ALTER MODIFY SETTING 动态切换：代码每轮读当前设置，但本引擎到第 8 步才支持 ALTER，现在测不了。
- 26.8 的 Trivial 选择器断言（`chassert`）只在调试构建里生效。我们的构建没有开它，所以“只带 1 个约束”只核了代码；测试只验证了 Trivial 表能合并。

## 三、测试结果（北京时间 2026-12-17）

`step6_test.sh` 共 36 项，3 台服务器，端口 9601/9602/9603，节点间 9611/9612/9613，Keeper 9681。覆盖：
- 默认值；三个选举节点，序号最小的当协调者。
- 合并分到 3 台：认领数 4/4/4。方式 A 的挑选次数为 0，每台都向协调者要过分配，协调者一侧各事件都有计数。
- 用 curl 发旧任期的请求，被拒；正确任期得到应答；未知协议版本被拒。
- 杀掉协调者：另一台当选，任期由 44 变为 48；其余两台继续合并；重启后它作为 worker 回来，没有残留意图，数据一致。
- enable = 0、activate = 1：协调者照跑，不分配，合并走方式 A。
- enable 和 activate 都是 0：没有选举节点，合并走方式 A。
- 禁止分配：后台不合并，OPTIMIZE 照样合并。
- s2 停合并：s2 认领 0 个，其余两台照常合并。
- 同一分区在协调者分配期间做 OPTIMIZE FINAL：最后只剩 1 个分片，没有残留意图。
- Trivial 选择器、`water_filling` 都能合并。
- 表停掉后，三个指标归零，选举节点被删掉。

全量重跑在约 13:52–14:06（构建机时钟 CET 06:52–07:06），同一个二进制：

| 测试 | 结果 |
|---|---|
| 第 2 步 `…-065206` | 112 项全过 |
| 第 3 步 `…-065447` | 39 项全过 |
| 第 4 步 `…-065539`（显式方式 A） | 72 项全过 |
| 第 5 步 `…-065752` | 58 项全过 |
| 第 6 步 `…-070142` | 36 项全过 |
| fix1 `…-070322` | 33 项全过 |

第 2、3、5、6 步的日志里 LOGICAL_ERROR 0 次；第 4 步和 fix1 的测试不查这一项。没有崩溃，服务器已停。第 1 步没跑：本步没碰盘层。

## 四、自查（两方面）

**正确性**：
- 分配只是建议：认领照第 4 步，在 `select_mutex` 下先登记活意图，再写 Keeper。旧任期的分配在认领时由 Keeper 冲突挡住。
- 协调者失去任期时清空全部状态，指标归零。
- 已分配的合并有四条回收路径：worker 报了结果；worker 不再活跃或副本代变了；送出后超时；一直没来要。
- 协调者在内存里挑合并时，排除已准备和已分配的来源；意图锁住的来源由判定排除。
- 失去会话、停表时，选举节点和协调者、worker 任务都停下。

**官方对齐**：
- 只用了官方已声明的设置、事件、指标名，没有改官方文件。
- 结构照官方同类：选举照 RMT 旧选举；端点照 `InterserverIOEndpoint`；批量请求照 `MergeSelectorApplier` 多约束；后台任务照 `BackgroundSchedulePool`。
- 推断点见第一节末尾。

## 五、第 1 轮外审处理（北京时间 2026-12-17）

依据 `docs/review-agy-step6-code-1.md`、`docs/review-openai-step6-code-1.md`。

| 条 | 改法 |
|---|---|
| agy M1 选举节点没有 czxid | 先建到局部变量，读到 czxid 大于 0 才记为自己的节点；读不到就抛错，局部持有者删掉这个节点，下一轮重建。节点被外部删掉时，本副本发现自己不在列表里，就退位并重建（原来就有）。 |
| agy M2 换代、迟到请求、不接收 | 副本代比已知的小（迟到的旧代请求），或比 Keeper 里活跃的代小：不改状态，回空。副本代变大（重启过）：先删掉旧代的全部分配。`accepts = 0` 或不在分配：没送出的分配退回待分配，不下发。 |
| agy M3 回报丢失、单条异常 | 回报改为复制发送，收到协调者回复后才删已发的那些；请求失败下一轮重发。每条认领单独 try/catch，异常算失败，已认领的照样触发执行并记入回报。 |
| agy S1 字节上限 | 协调者用官方 3 参 `CompactionStatistics::getMaxSourcePartsBytesForMerge(data, max_count, scheduled_tasks_count)`（`CompactionStatistics.h:28`），参数取全部 worker 的槽位总数和负载总数；还没有 worker 报过时，用单副本上限 × 活跃副本数。 |
| agy S2 写锁里读分片 | 待分配和没送出分配的可用性检查移到锁外。 |
| agy S3 唤醒条件 | 只在“在分配、接收、是活跃副本、有空槽”时唤醒。 |
| agy S4 final | 分配报文带 `final`，worker 认领时设上。 |
| openai M2 新鲜元数据 | 照第 3 步：分片更新器第一段每完成一轮“全部分区读一致”的更新，就记下那一轮开头读到的 `virtual_parts` mzxid（`getCompleteViewZxid()`，即完成信号）。协调者取元数据时先读 `virtual_parts` 的 mzxid 和活跃副本，再触发更新器。等完成信号不小于那个 mzxid，才把这次取数记为新鲜。没等到时，这一轮不过滤、不挑合并，过 10 毫秒再看；已挑好的合并照常分配。本副本停了虚拟分片更新时，协调者就不再挑合并。 |
| openai M1 迟到分配 | 分析见下。按第二种处理：worker 收到回复后再读一次协调者，任期变了就丢掉这批分配，不认领。认领的 multi 不加任期检查，设计稿 12.3 不改。 |

**openai M1 分析：迟到认领只影响协调者的账，不影响正确性。**
1. 认领的 multi 和方式 A 完全一样（第 4 步）：核分区实例 czxid；核每个来源记录的版本，且来源不能已被锁；建意图节点（同名已在就失败）。方式 A 里任何副本本来就可以不经协调者认领任何合法范围。所以“谁分配的”不是正确性条件。
2. 来源已被别人（新协调者的分配、方式 A、OPTIMIZE、接管）认领：来源记录的 `locked_by` 不空或版本变了，multi 失败，worker 报失败。
3. 没冲突时结果仍然正确。范围合法性由挑选时的判定保证：没有提交中的块号，来源都在虚拟分片里。之后不会有新分片落进这个范围：插入拿的块号只会更大；能产出范围内分片的合并必须锁住这些来源。认领时又核了来源仍在、版本没变。这和方式 A 从挑选到认领之间的窗口一样。分区操作（第 7 步）要在那一步另外核。
4. 账能收敛：新协调者不知道这个分配，但它每次取元数据都从虚拟分片数意图（RunningMerges），过滤时会排除被意图锁住的来源，所以不会再分配同样的来源。worker 的在做数里包含这个合并，新协调者按 worker 报的在做数算负载。
5. 依据：第 4 步 `claim()` 的 multi（`SharedMergeTreeMergeSelectingTask.cpp` 的 `claim`）、设计 5.5“协调者的分配不是写权限，worker 写意图时以 Keeper 为准”。
