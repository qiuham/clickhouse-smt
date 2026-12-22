# F9 第 1 轮代码审查对齐回复

**结论：故障点改用已有注册名即可，不必为覆盖这两个时机新增注册。M1 是计划漏洞，不是实现偏离；M2 必须改的是激活前无条件补写，普通 INSERT / patch 的 czxid 属建议。M3、M4 维持。** 已读 `review-agy-f9-code-1.md`，`2221a3d9a` 工作树与 `2026-12-20-f9-impl.diff` 仍一致。只读核对，未改代码、未执行测试。下文 S=`src/Storages/StorageSharedMergeTree.cpp`，M=`src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp`，其它 SMT 文件在同目录。

## 1. 故障点：接受两个已有点，SQL 可以替代行为测试，但不是同一暂停位置

- **注册：接受并推荐 `smt_sleep_in_constructor`。** 官方基线 `6e37833a4:src/Common/FailPoint.cpp:65` 已有 ONCE；`S:257 → 586-589 → 730-771` 在构造路径完成严格校验后、注册 multi 之前，正是要卡的窗口。保留调用位置，只换 SMT 源码声明、触发名和脚本启停名。不要移到校验之前。该具体位置属推断，不宣称找回官方闭源调用位置。
- **补丁：若要保留原测试强度，推荐在 `SharedMergeTreeSinkPatch.cpp:213` 复用 `smt_add_part_sleep_after_add_before_commit`。** 基线 `FailPoint.cpp:64` 已注册，`SharedMergeTreeSink.cpp:672` 普通写也在临时结果已准备、最终发布前触发。补丁没有相同的 PreActive add，盘目录已经提交而表记录尚未发布；语义不是逐字相同，但要控制的恰是该发布边界。保留现位置能覆盖“目录已存在，升版后必须清理”。ONCE 按进程共享，同实例不要同时跑其它 INSERT；先写好基表再启用，断言等待期间磁盘已有 patch 目录、表中尚无 patch，随后升版，核指定 ABORTED、原值不变和目录消失。原脚本位置为 `test/fix-full/fixfull_test.sh:303-316,379-386`，不是 agy 所写的 :332。
- **`sleepEachRow(2)`：可接受为更轻的 SQL 行为测试，未实跑，不能称确定性等价。** `src/Functions/sleep.cpp:80,140-165,255` 不在分析期常量折叠、按块限制、返回 0；`MergeTreeData.cpp:12548-12550,12600-12604` 先固定基表版本，执行 SET 表达式时尚未进入 SinkPatch 的最终发布。单行、确认 sleep 上限允许、另一副本并发 ALTER，可以触发首次 get 时版本已大于 patch 版本。它不能证明 ALTER 发生在补丁目录落盘后，固定 sleep 也不能证明已经取得旧快照。若实际跑不稳定，优先用上一条已有点，不应放宽断言。不要挪用 `smt_lightweight_update_sleep_after_block_allocation`，`:184` 早于 `:221` 取基表快照，且官方 03100 系列依赖原时机。
- 因此同意 agy 撤销 `FailPoint.cpp:75-76` 两个新名字。**复用已有注册不需为新名字请批；只有坚持新增才需另批。** 上述两个位置都不能测“读完 stat 到 multi 之间”的冲突，不能把它们记为 M4 的覆盖。

## 2. M1：实现与正文一致，我撤回对该兜底规则的计划放行，不撤回代码问题

主稿:137、150 确实要求“都不一致才标节点值”，:154 的 v_stop 只限制上界。实现 `M:1053-1097` 照做了。清单二:86 反而明确警告此条件不能证明布局归属。上一轮我认可了截停，但没有把兜底风险落实成计划硬约束，这是审查疏漏。agy 报告:92-102 证明查找顺序符合正文，未证明所有可达的 `.sql` 都必有候选。

**反例仍成立**：节点 L=0；别的副本已完成 v1 DROP a、v2 ADD 同名 a，R 一步应用 v2，`.sql` 已落盘节点未更新即退出。R 离线时再 ADD z 到 H=3。v2 是纯结构，`SharedMergeTreeAlterMutations.cpp:548-567` 只在有数据变更时保存完整历史，纯结构没有候选。v1 没有 a、v3 多 z，均不匹配。按正文标回 0。`SharedMergeTreeRestartingThread.cpp:197-201,222-250` 首次 apply 因 `M:1106-1107` 跳过，放写后再追赶。新 a 写入 77 的 P 标 0，节点也是 0，护栏通过；后来 `M:120-125` 又将 v1 DROP 套到新 a。保留全部离线历史也补不出没有创建过的 v2 条目。仅把 v0 和 v2 的列定义比一遍也不能证明同名列身份相同。

### 建议直接替换计划中“仍不一致标节点值”的措辞

> L 是已确认的下界，不是未匹配布局的真实版本。恢复时一致读取 H 的 metadata/columns，刷新变更并按原有 L 以下阻塞及 v_stop 规则求本轮可达目标 T。匹配到可证明版本则按原计划恢复；若找不到匹配，不得以 L 给未知布局贴标签后开放读写。若 L 自身仍有数据阶段未完，T=L，核对该阶段保存的结构；否则 T 为首个未完成、未 KILL 的 ALTER 版本，无此条目则 T=H。只追到本轮可达目标，不等待其数据阶段完成，不要求所有副本同步到 H。缺少必要历史、版本不稳定或应用失败时维持未就绪并退避重试，不能跳过未完成的 ALTER。
>
> 首次构造/首次激活仅判定是否需要延后恢复，不在数据库启动调用栈执行或等待 `DatabaseOrdinary::alterTable`。若需要延后，第一次激活尝试保持 readonly、`parts_loaded_once=false`、不发布 is_active；走现有首次尝试结束信号返回 startup，随后由已有 restarting task 的后续调度重新读取并验证同一副本实例和目标，在数据库启动可以继续之后，走正常的结构应用及条件补写，再继续激活、完整加载和开放写入。禁止为绕过 applyStructure 的首次保护提前把 `parts_loaded_once` 设为 true。不要创建新线程、Keeper 节点或写入登记。

**落地边界**：`S:259-269` 构造时也会调用 load，不应在这里等待或永久缓存首次判定。`S:1025` 只等第一次尝试信号，`RestartingThread.cpp:96-135` 初次失败也会发 startup_event 并调度重试。用“首轮已返回启动方”和“已加载过分片”两个不同事实，给后续恢复一个明确入口，不直接照调仍会早退的 `M:1106`；可以提取已有 `applyStructureVersion` 的应用部分，使用 T 的真实 metadata/columns，不把猜测的 L 当已核版本。`DatabaseOrdinary.cpp:789,883` 有 waitDatabaseStarted，尤其不可在首次启动持有的锁下反向等它。后续轮次不得在初次 startup 尚未释放所需锁时持锁等待启动方，优先检查启动完成条件，未就绪就重新调度。恢复成功前不要启动依赖正确结构的后台写者。已加载过的会话重启沿原有同步恢复路径，失败不把内存中原有可读快照改成猜测版本。若已有 L 的可靠镜像且能确定它就是本地版本，可直接按 L 恢复，不强制所有落后副本都等待最新 H。

验收：在无 v2 历史的上述例子中，启动后第一次允许写入的非默认新 a 经追赶、合并后仍是 77；另一组 R 为唯一在线、v1 的数据阶段尚未完成，必须能先应用到 v1、激活并执行 M1，既不跳 v2 也不等 M1 完成才开放执行器。`fixfull_test.sh:331-356` 现测的是本地正好匹配 H 或 v_stop，未覆盖无匹配。模拟改节点可用，但要断言改值成功及重启前确为 L。

## 3. M2 拆级及最小改法

**必须改：恢复补写本身。** `S:603-625` 的 replica 实例检查发生在读时，`:643` 读 L 没取 stat；`M:1095,1219-1225` 是按路径无条件 Set，发生在 `RestartingThread.cpp:310-314` 激活实例检查之前。旧 R 尚未激活，别人可 DROP 并重建同名 R。旧 R 随后将 1 写到已经是 2 的新节点，激活失败也不会撤回。它不需要任何在途 INSERT、块号锁或会话过期，故不能用写入端的保护反驳。

最小改法：

1. `S:643` 的 `tryGet` 同时取 `Coordination::Stat version_stat`，连同本轮 `replica_stat.czxid` 传给恢复补写；不要用首次加载尚未在 `S:656` 赋值的成员。
2. 仅在恢复补写的同一 multi 前置 `makeCheckStatRequest(replica_path, -1, replica_stat.czxid)` 和 `makeCheckStatRequest(replica_path/"metadata_version", version_stat.version, version_stat.czxid)`，随后用读到的 version 做 Set，已有 metadata/columns 镜像同批。可给现有 publish helper 一个可选的恢复条件，避免重复一整套写节点代码。仍用 `check_session_valid=true`，成功后才记 published。若补写仍在取得激活所有权前，另核 `is_active` 不存在，避免对活跃同名实例抢写。
3. ZBADVERSION/ZNONODE 或结果未知时不无条件覆盖、不开放写，重新取同一实例及新值，交已有重启流程有界退避。若改为先取得激活所有权再补写，仍要核本轮代次和版本，失败撤本次激活。不要在构造中对替代实例写入。

**建议级：两条发布路径的 `czxid=-1`，与 agy S4 一致。** `SharedMergeTreeSink.cpp:737` 的第三参改为 `replica_metadata->second.czxid`；`SharedMergeTreeSinkPatch.cpp:224` 改为 `replica_metadata_stat.czxid`。若要真正防跨实例续发，初读保存该 czxid，`:871-874` 及 patch `:200-204,364` 重读用临时 stat 比较，变化时按已拒绝退出，不把新节点当同一节点刷新。仅替换两处 -1 能识别一次 ABA，不能禁止下一轮重新接受新实例。现有写入还受块号锁、会话检查保护，我没有证明仅凭这两处 -1 就会误提交，故不单列阻塞。

## 4. 其余分歧

- **M3 维持。** `M:1033-1047` 在 mutex 下复制 StatusPtr，`:1074` 锁外读可变 bool；`:381,396` 在另一轮 update 内写它。正常首次构造无并发不等于运行中重启也无并发，已进入 `:827-831` 的等待线程不由后台任务 deactivate 排空。最小改法是在同一状态锁内按 `alter_mutations_by_version` 复制 const entry 指针和是否截停的值，或只拷贝到 v_stop，不把可变状态带出。Keeper I/O 放锁外。
- **M4 维持，非数据丢失。** agy:63 也确认 patch 预算为 0 时直接返回 ZBADVERSION；问题是“是否发送下一次”和“是否重读分类”相混，违反主稿:112 的越界 ABORTED 约定。`SinkPatch.cpp:359-369` 应先重读、越界直接 ABORTED，再以预算决定是否重发。普通 `Sink.cpp:875-880` 的 `setUserError` 不是终止，`ZooKeeperRetries.h:119-136,191-226` 外层还有预算；明确耗尽直接抛出或设 stopRetries，避免上限 1 仍发第三次。两处都保持硬件结果未知先消歧的现有逻辑。

**最终建议：接受 agy 的两个旧注册名替代；M1 修正文稿与实现，M2 只把恢复补写作为阻塞，M3/M4 不撤回。**
