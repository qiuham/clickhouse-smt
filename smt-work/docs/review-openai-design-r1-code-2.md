# design-r1 第 2 轮代码独立审查

范围仅 `fe9a0455c..b1bbaa5d7 -- src`，16 个文件，+222/-113。以下 S = src/Storages/StorageSharedMergeTree.cpp；P、L、M、R、U、W、RS = src/Storages/SharedMergeTree/SharedMergeTree{SinkPatch,LightweightUpdate,Mutations,RestartingThread,PartsUpdater,Sink,ReplicaSet}.cpp；MT = src/Storages/MergeTree/。按交办三方面静态核查，不编译、不连 pod，未改代码或 Git 状态。

## 必须改

### M1 结构重算扩大原 UPDATE 的作用范围，还可能改到另一个同名列

P:213–235,445–452,485–489；L:164–175,189–196,229–245,256–293；MT/MergeTreeData.cpp:12551–12553。不是“没发过 multi”就等价于用户主动重试。

1. 仿官方 `tests/queries/0_stateless/03100_lwu_13_block_number.sh:17–21,39–61`，初始 id 0..999，`UPDATE SET s='foo' WHERE id>=500`。第一次已分号 u 并算出 500 行，停在 P:213。开默认 `update_sequential_consistency=1`。
2. 同分区插入 id 1000..1999（号 >u），随后 `ALTER ADD COLUMN unrelated UInt8 DEFAULT 0` 并等本副本结构版上升。普通 ADD 不需等待低号 UPDATE 的数据改写，见 `~AlterMutations.cpp:477–488,550–554,653–663`，`src/Storages/AlterCommands.cpp:1558–1593`。本例不需要 DROP、改名或非确定表达式。
3. P:220–225 放掉原锁，L:235,258,284–289 取更大号并刷新，按新的上界读。新 1000 行也变 foo，即 1500 行而不是 500。可关闭 `enable_shared_storage_snapshot_in_query` 排除缓存干扰。`03100` 的 reference 明确是 500、500，且有 SMT 专用分支；此处是在它上面增加一次不相关 DDL 的推演，不是说跑过原测试。RMT 的 `StorageReplicatedMergeTree.cpp:8765–8799`、`MT/ReplicatedMergeTreeSinkPatch.cpp:91–101` 使用首次分号，没看到因 ALTER 换号扩大范围的依据。
4. 更严重的变体：把 ADD 换成 `RENAME a TO b`，旧 UPDATE 原本写 a；P:220–225 刚放完锁、重分号前停住。让 RENAME 数据阶段完成，再 ADD 同类型 a DEFAULT 0，待本地已用新结构后重算。原命令字符串仍写 a，更新落在**新列**，原列 b 没变。第一次根本没有旧补丁发布，这与“已登记旧分片读转换”不同，是本轮新生成了一份写错列的补丁。`update_parallel_mode` 的锁只处理并发 UPDATE，不能阻止这个 ALTER。

改法：不要把结构冲突当任意分区命令冲突。对 04538 的排序键 LowCardinality 包装转换，能证明兼容时在原数据边界、原 UPDATE 锁下重新生成；也可先在第一次分号前追赶已提交表结构。不可证明列身份或必须跨越原边界的，明确 ABORTED 交给调用者决定。`04538_lwu_alter_sorting_key_column_type.sql:23–37,60–70` 的 ALTER 在第二条 UPDATE **之前**，没有要求把正在执行的 UPDATE 自动重绑到新列。

### M2 `was_away` 第一次刷新就消耗，没见过的 ALTER 仍可在激活前被截掉

M:315–337,422–453,1203,1391–1406,1528–1533；R:186–199,250–285；S:1379–1387,1494–1500,2112–2132。

1. B 内存仍有 v0 件 X(a)，B 失联超 cutoff。A 已把 X 从共享集移走并转 condemned，暂缓物理删除。此时尚没有 E1；可用 DROP PART，保留空分区。
2. B 重连，`invalidateSession` 设置 was_away。R:250→S:646→M:1203 第一次 update 看见空历史且 removed=0，无需打标，:439 清掉 was_away。暂停在第一次结构校验成功之后、R:267 之前，B 仍未激活。
3. A 在空表完成 `RENAME a TO b` 和第二个带命令的 ALTER，keep=1，截掉 E1。B 未见过 E1，既不是 old 中消失的条目，也没有 was_away。R:267 以及 M:1406 的后续刷新均跳过 :431；应用新结构后，停在 R:285 前。
4. **此时才新建**普通 SELECT。本机仍有 X，但缺 a→b 转换，前后两个恢复检查均放行。不是已登记的跨整个离线期拼快照。另有同类竞态：旧 update 在 :429 读到 false，激活线程置 true，旧 update 在 :439 又把它清掉，atomic 不能保证事件不被覆盖。

改法：`was_away` 应覆盖整个恢复代直至已激活且完整追上，不是只覆盖一次 update。最简单是重激活开始、任何历史替换之前设门，恢复所有者完整装好后再开。若保留按需门禁，恢复期间每次换历史前都核 removed，按代清状态，旧调用不能消费新代标记。另将 S:2114–2116 的“计数自增、再设门”改成一个有一致快照的状态或先关门再发布代号；否则查询可以读到新计数和仍开着的门。

### M3 同名 Outdated 不一定是旧分区实例；迟到的加载能复活已经 DROP 的件

S:2028–2034,2062–2073,2144–2171,2193–2204；U:819–847,938–958,1004–1038；`src/Processors/QueryPlan/ReadFromMergeTree.cpp:2428,5019`。不需要 FORGET，也不需要重建分区。

1. 协调者选中 X，B 尚缺 X。B 的分布式读按需加载，U:1029 已把加载结果交给 fetches，停在 :1032 前。
2. B 的同步追赶复用同一记录的 Loaded 结果（U:1183–1185,1231–1232），装成 Active。A 执行 DROP PART X（`SharedMergeTreePartitionCommands.cpp:1111–1128`），B 再追一轮把 X 转为 Outdated。保留足够长的 old_parts_lifetime，原读也仍持引用。没有合并件覆盖 X。
3. 原读恢复。U:1009 不经过 :832 的实例核对。S:2064–2073 因查不到覆盖件就摘掉 Outdated，重新把刚才的 X 加为 Active。旧代码遇 Outdated 跳过，本轮改成主动腾位置。问题不是老查询保留旧快照，而是 **DROP 已应用后新开的查询也能读回 X**。
4. 新的跨激活 INSERT 降级路径也没有封死这个窗口。W:984–989 先解锁，W:524–542 转入 S:2162 读记录；S:2148 加载完、:2149 安装前同样可以被另一路先装、再 DROP。此时甚至是两个不同的对象。

改法：只在持有更新器切换保护、核过目标记录实例且能确认需要换代的计划里摘掉同名旧件。按需读和跨代 INSERT 不能凭一次过去的 Keeper get 直接改当前工作集；走受校验的追赶路径，记录已消失或换代则让读重试。单纯在安装前多读一次仍留有窗口。

### M4 重激活追赶把旧 INSERT 的 PreActive 当成已应用，能提前开门、推进读水位

W:599,984–998；R:186–199,228,281–287；U:802–812,825–828,859–872,1231–1239；`SharedMergeTreeConsistency.cpp:65–83`。

1. 本机 INSERT 已挂 PreActive，Keeper multi 成功，在 W:984 取共享锁前暂停。另一副本已能读到 X。让本机会话失效并重激活，新代能先拿到独占锁。
2. R:285 强制追赶看见 Keeper 要 X，但 U:806 看到同名 PreActive 就跳过，没把计划标成未完成。无其它差异时 :827 记已应用，:1233 也不置失败，:864–866 清满足轮号的恢复门禁并推进 applied_view_zxid。R:228 解除只读。此时 X 还不是 Active。
3. 保持旧 INSERT 暂停。此时新发 `select_sequential_consistency=1`，Keeper 栅栏包含 X，再追一次仍沿同一路成功，却少 X。直到 W:988–989 才会撤销旧预提交并走降级加载。激活锁阻止了旧事务直接提交，却没让恢复等到实际装件。这一点不依赖 M2 的漏打标。

改法：区分“已有加载者”和“已经可读”。遇到 wanted 只有 PreActive 时可去重，但不能记分区/整轮已应用；等待持有人完成或撤销后重新核对实例。等待时不要持有持有人需要的激活锁。

### M5 新轮号在读分区前就可见，旧同步能拿新轮号和旧记录开门

U:277–285,313–317,473–477,678–706,825–828,859–866,1148,1231–1236；`SharedMergeTree/VirtualParts.cpp:55–75,162–165`；S:2112–2123。

1. B 的前台同步完成第一阶段，刚释放 U:281 的 update_mutex，但还没在 :285 进入 makePlan。已知分区 p 有 X，incomplete 为空。暂停该线程，不是暂停后台任务。
2. B 断线，A 删除 X 但保留 p，完成 ALTER 并清走旧历史。B 重连，这次让 removed 检查**正确触发**，要求至少第 n 轮才能开门。R:285 新一轮直接读 Keeper，在 U:475 列出 p 后暂停。因为 p 一直存在，applyListing 没把 p 标为 incomplete，却已经发布 n 和新 zxid。p 内的记录还没重读，仍为 X。
3. 旧同步现在才做 makePlan。它只拿 plan_mutex，看到 n、空 incomplete 和旧 X；本地也有 X，没有待加载件，不经过等待分支。:827 记已应用，:864 用 n 清门。此时新 SELECT 能用新结构读旧 X。即使旧调用者最终拿到异常，也撤不回已打开的读门。

改法：只有第一阶段成功读完整个目标视图后才能发布可用于开门的轮号。可以在同一把 update_mutex 内取得完成快照，后续只允许该快照整轮安装成功后开门；不能拿 listing_round 当完成证明。单改门禁计数的写入顺序解决不了这条。

## 建议

### S1 重算没有真正隔离查询缓存，也没有重走只读入口

L:164,229–295；`src/Interpreters/Context.cpp:1563–1581,9360–9369`；`MT/Streaming/MergeTreeCommitOrderSource.cpp:53–58`。① 原查询上下文仍有活的缓存持有者；② createCopy 保留原 query_context，setter 只清副本成员，getter 仍向原 query_context 取；③ 重算可能沿用旧快照。不主张普通客户端执行到 onFinish 时弱引用必然还活着。照现有代码先 makeQueryContext 再清，或在重算副本明确禁用共享快照。另，若在结构前进后、重新分号前切 table_readonly=1，首次入口的检查不会再执行。若保留换号重试，应重新检查写许可；若视为同一条在途语句，则应保持 M1 的原边界。

## 其余增量复核

- 本轮 16 个文件的差异均已看过。未发现新的独立问题：只读 worker 接单过滤、已有表 RESTORE 只读检查、停止后清指标、批量上限及最长路径估算、硬链接擦缓存不吸收外部失效代数、RS:247–271 跨会话缓存和指标回写保护、快照低水位计入活跃补丁。没有理由另造 RMT 复制队列或新的 Keeper 协议。
- P:76–95,387–452 的撤销和未知结果分支已分开；未见把提交结果未知直接当未提交重算。三次上限限制了次数，不能保证重算对象不变。以上均为静态时序推演，未运行用例。收尾时工作区已有并行修改，结论仅针对 b1bbaa5d7，不评价未提交修改。

不放行