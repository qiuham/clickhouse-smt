# F9 方案 2 代码审查，第 1 轮

**结论：暂不放行。必须改 4 项：恢复无匹配时错标旧版；恢复补写未绑定副本实例；恢复锁外读共享 `is_done`；两种发布的重试边界不一致。** 另有两个新增故障点的授权问题，见第七节。方案 2 本身可保留，不建议恢复写入登记、块转换或让异步 ALTER 等数据阶段。

范围：`smt-official` HEAD `2221a3d9a`，逐行读 `2026-12-20-f9-impl.diff:1-1392`（1–470、471–935、936–1392），12 个文件 +445/-366，`git diff | cmp - ../docs/2026-12-20-f9-impl.diff` 一致，`git diff --check` 通过。对照计划第八、十一、十三、十七节、两家清单、工作树调用方和仓库外两个脚本。`bash -n` 两脚本通过。只读审查，未编译、未跑服务器或 TSan；测试数字来自第十七节，以下反例均为源码推演。缩写 S=`src/Storages/StorageSharedMergeTree.cpp`，M=`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp`，其余 SMT 文件同目录。①逻辑边界，②官方路径，③RMT 与 SMT 适配。

## 一、必须改

### M1 · 无匹配时仍直接把不确定的本地布局标为 L（①③，清单二:86）

`S:626-654`、`M:1053-1097`。最低匹配、L 及以下阻塞、比较 v_stop 后截停这三处实现正确；问题在 `matched=false` 时仍无条件 `withMetadataVersion(replica_version)` 并把该值记作已发布。纯结构 ADD 不生成记录（`SharedMergeTreeAlterMutations.cpp:538-567`），只能比较最新版本并不能恢复纯结构中间版本。

具体序列：

1. R 的节点 L=0，原有 `id,a`。别的副本在空表上完成 v1 DROP a，再 v2 ADD a DEFAULT 0；v1 有 DROP 历史，v2 无数据变更条目。R 追赶时 v1 已完成，按 `M:1163-1172` 可直接应用 v2，`SharedMergeTreeAlterMutations.cpp:120-126` 已落本地 `.sql`，在 `M:1211` 补写节点前崩溃。
2. 另一个副本再做纯结构 v3 ADD z。R 重启，本地是 v2。v1 没有 a，不匹配；v2 无候选；最新 v3 多 z，也不匹配。`M:1093` 将含**新 a** 的布局标成 0。离线保护反而保证 v1 DROP 记录仍在。
3. 首次启动 `M:1106-1107` 跳过 apply，`SharedMergeTreeRestartingThread.cpp:197-201,244-250` 在下一轮追赶前可放写。此时写 `a=77`，节点值 0、分片版本 0，护栏允许。之后读 v3 时 `M:120-125` 再给这个分片套 v1 DROP；`AlterConversions.cpp:214-217`、`IMergeTreeReader.cpp:109` 会将新 a 当旧列丢弃，读出默认值。即使 v0 与 v2 的列定义完全相同，也不代表列的历史身份相同。

建议：不能靠增加一个“和 L 的列比较”解决同形版本。对无法确认的恢复布局，先按已有次序追到可证明版本再让新写取得快照；可在数据库启动完成后的 updater 处理，不要在首次激活线程同步等 `alterTable`。若节点 L 本身有未完成数据阶段、不能越过，按该阶段的历史结构核实，不要无条件等到 H。补测试模拟上述 L=0、本地 v2、H=3，压住首次后台追赶，检查新 a 的非默认值；现有 pc9 只测本地恰好等于 H。

### M2 · 恢复在激活前无条件 Set，旧恢复者可覆盖替代副本（①③）

`S:259-269,601-625,641-656`、`M:1093-1097,1215-1226`。本次新增恢复函数不仅在 restarting thread 里调用，ATTACH 构造函数中也会调用。读 `creator_info` 和 replica czxid 后，补写 multi 却只对路径做 `Set(...,-1)`；`check_session_valid` 核的是发请求的会话，不是此 replica 的所有权。激活 multi 在 `SharedMergeTreeRestartingThread.cpp:310-314` 做的实例核对发生得太晚。

序列：旧 R 未激活，读到节点 0，匹配出本地 v1，暂停。另一副本可以在 `is_active` 不存在时 DROP REPLICA，随后同名新 R 在 H=2 注册，节点为 2。旧 R 恢复执行 `publishReplicaMetadataVersion(1,...)`，无版本 Set 可以把新 R 的节点改回 1，开启镜像时还会覆盖新 metadata/columns。之后旧 R 激活失败并不能撤销这次写。即使不重建，激活前也不能覆盖并发推进的版本。

建议：把 `S:603` 本次读取的 replica 实例和 `:643` 同一次 get 的 metadata_version stat 带入恢复补写，同一 multi 核 replica czxid、版本节点 czxid/version，冲突重走验证，不要用初次 ATTACH 时尚未赋值的成员 `replica_czxid`。能延到取得激活所有权后、放写前补写更好。普通 INSERT `SharedMergeTreeSink.cpp:736-737` 与补丁 `SharedMergeTreeSinkPatch.cpp:223-224` 也明明已有 stat 却传 `czxid=-1`，仅比 version；请改为核同一节点实例，重读若换实例应退出旧任务而不是接受新身份。对两种写入，块号锁和会话检查已有额外保护，未把它们单独报为已证明误提交。

### M3 · 恢复快照把可变 Status 带到锁外（①）

`M:1031-1047,1074` 在 mutex 内只复制 `StatusPtr`，之后无锁读普通 bool `status->is_done`。`M:255-256,366-396` 的另一轮 update 可复用相同 Status 并在 mutex 下写 true。首次构造没有并发用户，但此函数也在运行中 `SYSTEM RESTART REPLICA`/会话恢复调用；`partialShutdown` 停后台不等于排空所有已进入的查询。比如此前已通过中断检查的 `waitForMetadataVersion`（`:827-831`）暂停在 `update` 前，恢复线程收集到未完成条目后，另一副本完成数据阶段，原等待线程恢复刷新同一条目，读写无 happens-before。且恢复没有与 `:1108` 的 apply_structure_mutex 共享串行区。

建议：在 `:1036` 锁内用已有 `alter_mutations_by_version` 顺序取 `shared_ptr<const Entry>` 和完成状态的值副本，或直接裁到 v_stop；不要复制可变 Status 后再读 bool。恢复确定本地版本与正常 apply 需串行，防止旧快照回写；不要持 mutation 状态锁做 Keeper I/O。与上一批修好的 truncate 浅拷贝问题同类。

### M4 · INSERT 重试耗尽仍可能发下一笔；补丁最后一次冲突不复核（①②）

- `SharedMergeTreeSink.cpp:866-881,890-918`：超过 `insert_keeper_max_retries` 后 `setUserError` + return 并不终止外层。官方 `src/Common/ZooKeeper/ZooKeeperRetries.h:119-136,191-226` 只是累计一次失败，预算未耗完仍进下一次 attempt。例：上限 1，第一次冲突内层重发，第二次冲突时外层才累计第 1 次失败，仍可发第 3 次。不是无限循环，但超出承诺的结构冲突重试数。明确耗尽时直接抛出（或 stopRetries 后交控制器），让已拒绝路径清理。
- `SharedMergeTreeSinkPatch.cpp:358-370,482-487`：重读本身被预算条件挡住。上限 0 时，初读 v0 后恰好节点升 v1，multi 的 metadata CheckStat 被拒，代码不再读取新值，直接删目录并抛 Keeper ZBADVERSION，而不是指定结构 ABORTED。最后一次重发撞升版也一样。先确认失败下标并重读分类，值越界直接 ABORTED，预算只限制再次发送。另 `:222-224` 分区 Check 在前，若分区与结构同时变化，`:483-491` 会先走分区重算；建议重算前复核是否已经越过旧结构，避免把旧 UPDATE 按已变的列语义重跑。

## 二、逐项清单复核

1. **普通 INSERT：除 M2/M4 外放行。** `SharedMergeTreeSink.cpp:301-312,681-746,766-808,866-918,930-967`。已删除公共 Check、块转换、专用结构重写及等待；未引入登记、延迟发布或新节点。一次 get 取值/stat，`<=` 允许提交；首次及明确拒绝后 `>` 调 `S:501-505` 精确文案，非 Keeper 异常穿过外层，明确未提交才放锁、退出 PreActive、undo。MaybeSent 先 fence+memo，不能按结构变化撤可能已发布的对象。去重、块号锁、分区和磁盘请求按独立下标处理；ATTACH/REPLACE/MOVE 未放开。旧符号检索无残留。
2. **补丁：基表版本来源放行，重试见 M4。** `MergeTreeData.h:2142-2150`、`.cpp:12537-12550,12600-12603,12622-12634`、`SharedMergeTreeLightweightUpdate.cpp:219-224,267-290`。首次及分区重算均传出 interpreter 实际所用同一快照版本；`PatchPartInfo.h:115-119` 的 version 是 patch 格式、metadata 是合成结构，不是替代来源。现有 `LightweightUpdateResult` 只有两个成员，普通 MT `StorageMergeTree.cpp:1257` 和 RMT `StorageReplicatedMergeTree.cpp:8797` 都双元素解构；另取一次表快照不能保证一致。**同意此 protected 可选输出参数**，没有发现等价已有接口；属最小推断挂点，不是已证实官方签名。`SinkPatch.cpp:187-225,259,324-370,406-491` 保留整批、原锁和 attempt；明确越界不重算。建议将 `:341` 首建冲突后 exists 抛出时的已知未发布目录也统一清理；该异常缺口原本就有，勿把硬件结果未知混入清理。
3. **truncate：放行当前改动，依赖 M2 的节点单调性。** `M:875-928,935-1023` 锁内完成前缀、0 不截断，先读 fresh 全副本含离线，缺节点压到 -1，再查 active、意图、过期批次；保留 parts_changing 及记录版本 CAS，最后同一 multi 检查 replicas_version。`ReplicatedMergeTreeCleanupThread.cpp:565-566,601` 有相同集合保护。长期离线保留 ALTER 是 SMT 特定取舍，不把 RMT 复制日志当作共享盘事实。旧 detached ATTACH 缺历史仍是既有登记边界。
4. **读索引、命令顺序及 F19：主体放行，建议补 patch 专测。** `M:79-153,207-249,568-615` 无分区早退已删；全表 ALTER 独立、普通 mutation 保留实例/块号过滤；znode 倒序、`MergeTreeData.cpp:724-738` 每项反向追加、最终 reverse，恢复整体顺序。`getColumnsChangedOnFly` 遍历两类，沿用官方支持类型过滤，不等于返回所有 DDL 列名。完成未杀 ALTER 不再受 counted 限制，killed 的结构转换仍保留，统计和执行分开，**同意**。建议验证两处：一是新实例与旧实例同名时 `M:99-101` 仍可能带旧实例块号给 READ_COLUMN，`AlterConversions.cpp:221,420` 会比较这个号与后续数据变更；二是 `M:575-586` 的 min_part_metadata_version 来自普通分片（`MergeTreeData.cpp:9631,9771,13091-13099`），而 patch 单独取，`MergeTask.cpp:662-676,869` 甚至稍后才追加。若参与读取的 patch 比所有普通分片更旧，筛选会漏掉它需要的转换（`MergeTreeData.cpp:12360-12364`）。建议用实际参与的旧 patch 验证，未证明所有这种布局都可由正常 SQL 达到，不另列阻塞。
5. **createReplica：放行。** `S:586-589,731-811` 10 次总尝试、表根实例、严格校验所得版本、具名下标、仅 metadata ZBADVERSION 重读重验，保留条件性复用空 host 且 creator 匹配、无 active 的旧注册。与 RMT 相同的是 CAS/重试方法，RMT `:1397-1409` 核的是 replicas，不能引用成官方已实现相同 metadata Check。
6. **恢复：前进上限及读取顺序放行，整体见 M1–M3。** `S:632-640` 对公共 metadata/columns 做前后实例与版本检查，但 `while(true)` 无上限；建议像正常 `M:1110` 限轮，持续变动时让重启线程退避，防止长期持 restart_mutex 卡停机。`S:712-727` 使用官方解析、列相等及 checkEquals 返回值，不拿非严格 `checkTableStructure` 的返回数字当相等。`M:1094-1097` 已匹配时补写镜像；另 `S:651-655` 的 L==H 分支没有同步 published，`invalidateSession` 后 `M:1118-1122` 仍可能多一次同值 Set，属建议，非每轮无限 Set。

## 三、测试、偏离与验收

7. **step8 第 14/20/25 节同意统一语义。** `test/step8-alter/step8_test.sh:146-177,229-243,270-285` 仅非零退出且含 ABORTED 和完整指定文案才重试，固定 token 每键最多 4 次重试，耗尽写入 other_errors；第 20 节也会连续切换，不能沿用旧的零冲突假设。4 次是脚本上限，不是放宽服务端预算。两端核 count，但 sum/uniq 主要只查 s1，建议在 s2 也核唯一键及值；不能把 count 等同于两边均已验唯一性。

**新增 failpoint：技术位置合理，未确认授权前不同意当作官方补回直接合入。** `src/Common/FailPoint.cpp:75-76` 新增 ONCE，`SinkPatch.cpp:213` 在落盘后、首次读保护值前，`S:771` 在严格校验后、注册 multi 前。已有 `smt_lightweight_update_sleep_after_block_allocation` 在 `LightweightUpdate.cpp:184`，早于取快照，不能替代；`smt_sleep_in_constructor` 只有注册，未找到本版本实际调用及等价时序。两个新名字没有官方原文依据，属于本项目测试扩展，沿用官方 FIU 机制、默认无业务分支效果；按 detail:483 和计划:183 的约定，新自定义点需单独确认。若已有明确批准可保留，否则先请批或移出交付 diff，不要借用语义不相符的已有点。固定 sleep 也不证明命中，建议断言进入目标阶段。

8. **当前证据不足以放行。** `test/fix-full/fixfull_test.sh:254-266` M12 有公共 v2/本地 v1 与新分区记录验证；`:268-284` 真正验证旧 ATTACH 转换，但 `v` 恰好等于原默认值，改非默认哨兵更强。`:286-316` 两处 sleep 均在首次 guard get 前，能验初读越界和未发布，不能验 ZBADVERSION 重读。`:318-329` 验离线保留，应再验上线并清理后确实能降至窗口，排除“永不截断”假阳性。

- **重读仍 ≤ 重发**：这次有 M4，须补针对性验证。建议用受控 Keeper 应答或测试替身验证同值 stat 前推、上限 0/1、最后一次越界，普通及补丁均检查发送数、对象与锁。无需再新增生产 failpoint。
- **多分区** `:358-373`：允许首轮全部成功，未核重试前部分已提交。建议增加一个可控交错，先确认至少一个且少于全部分片已发布，再触发结构变化并重试，核两端逐键恰一次；这是验收缺口，不是已证实的实现错误。
- **兼容变化注册重试** `:375-388`：不兼容案例有价值，但若 ALTER 先于首次校验也会通过。建议追加暂停期间结构变更后恢复同形，验证新副本节点为最新值，记录确实命中重试；代码可静态放行。
- **恢复** `:331-356`：停机回写节点可模拟持久状态，不强求真实 kill；但 kc set 退出码及重启前实际值必须核，`:339` 日志没限定表和本次启动，`:353` 只测磁盘 v1 匹配 v_stop，不是 R2 磁盘 v0 不匹配 v_stop、却匹配 v2 的原反例。增加 v0 唯一在线、M1 卡住时不得报 v2，另补 M1 中纯结构中间版、真实 RENAME 非默认值、M2 新旧实例并发覆盖。现有测试不证明激活前已正确，最终追上也可能通过。

第十七节记录的专项结果是实现方报告，未由本轮重跑；明确 04652 等三个按标签跳过，不算已通过。全量按安排在修复与复审后执行。未发现需要引入新线程、复制队列或新 Keeper 节点的理由。
