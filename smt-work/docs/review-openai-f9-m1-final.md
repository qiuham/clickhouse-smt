# F9 M1 最终选择：A，延后激活

**最终只选 A，不做 B。** 采纳 agy 的关键修正：在允许恢复的后续轮次直接应用完整目标 T，不依赖 `parts_loaded_once` 才能进入的 `applyStructure()`。但 `!first_time && isServerCompletelyStarted()` 不是数据库启动已完成的证明；要补**当前数据库启动依赖已经结束的非阻塞判断**。这是 A 的实施条件，不是再加一套 B。以下基于 `2221a3d9a` 工作树、`review-agy-f9-m1-converge.md:12-53` 与双方前稿；只读推演，未跑故障测试。未把我的附加条件说成 agy 已复核。

## ① `allow_structure_replace` 解决了什么，还剩什么

**首轮保护死循环：已解决。** `SharedMergeTreeMutations.cpp:1106-1107` 在尚未加载时直接返回，`SharedMergeTreeRestartingThread.cpp:197-202` 又要先成功才能启动 updater。原先若只重调普通 apply，确实无法推进。agy:51 改为恢复专用分支直接调用 `applyStructureVersion(T)`，不经过上述早退，首轮仍按 `RestartingThread.cpp:129-135` 发 startup_event、退出，下一轮由 restarting task 自己推进，不等 updater。`T=L` 的已证实需要修复情形还须处理 `:1195` 的相等早退；不要让 force 无条件绕过“当前版本大于目标”的保护。

**数据库锁序和线程池：首轮自等消失，但只看 server 标志仍不充分。**

- `src/Core/ServerSettings.cpp:1067-1070` 默认 `async_load_databases=true`。`src/Interpreters/loadMetadata.cpp:317-331` 明写 schedule 后不等直接返回；`programs/server/Server.cpp:3730,3864-3871,4040` 把任务交给依赖方后清掉本地引用，随后设置 server started，并未在这里等全库启动完成。`Context.cpp:8677-8682` 只读一个 server 布尔值，且有 SERVER 类型断言。
- `src/Databases/TablesLoader.cpp:143-160` 的每库启动任务依赖本库所有表 startup。`DatabaseOrdinary.cpp:879-883` 的 alterTable 调虚函数 waitDatabaseStarted，Atomic 实际走 `DatabaseAtomic.cpp:607-615`，Replicated 也有自己的 `DatabaseReplicated.cpp:1046-1055`。恢复落盘 `SharedMergeTreeMutations.cpp:1190-1204 → SharedMergeTreeAlterMutations.cpp:124` 在持表共享锁、ALTER 锁时进入这个等待，后台重启还占着 restart_mutex 和调度槽。
- 【推演】server 已 started，库 D 的表 X 已经首轮延后，表 Y 的 startup 尚未完成。X 的第二轮通过两个布尔条件，进入 alterTable 等 D。Y 的 `StorageSharedMergeTree.cpp:1025` 在等自己的 restarting task 发 startup_event。若 X 类任务占满可执行的同类槽位，Y 的重启任务就不能运行，形成 X 等 D → D 等 Y → Y 等重启任务 → 重启任务等槽位。`BackgroundSchedulePool.cpp:52-55,379-381` 有每类型并发上限，不能仅按全池尚有空线程认定无风险。最简验证可用单槽调度池并延后 Y 的 startup；这不是声称默认配置必现。同步加载时同库启动已完成则无该窗口。运行中 ATTACH DATABASE 也不能用全局 server 位证明新库完成。

**落地建议**：对确需替换 `.sql` 的路径，先判断构造/首轮已退出，再在取得恢复相关长锁之前非阻塞核对当前库的最终 startup task。已有 `IDatabase.h:273-277` 提供的是阻塞 wait，不是 ready；未找到现成通用 `isDatabaseStarted()`，不要编造 API。优先从实际数据库的启动任务/依赖拿到完成信号；若需极小只读挂点，按 `DatabaseAtomic.cpp:607-615`、`DatabaseReplicated.cpp:1046-1055` 同一把库锁拷贝相应最终任务指针，放锁后用现有 `LoadTask::goals()`、`LoadJob::status()`（`src/Common/AsyncLoader.h:49-55,89,268`）识别 PENDING、成功和失败。PENDING 只重调，不同步 wait；失败/取消/停机不得当作成功；没有异步任务的正常同步库按既有生命周期处理，不能把尚未建任务和已 stopLoading 混同。若需要改官方数据库接口，先按项目规则确认范围。**不要以固定 100ms、全局 scheduled job 数为 0 或在同一 pool 里裸调 waitDatabaseStarted 代替库级证明。** 100ms 只可作重新调度间隔，不要每次空等都重连、重扫 Keeper。还须避免让启动脚本中等待此表就绪的操作反过来卡住 server started（`Server.cpp:3873-3874` 在 `:4040` 前）；真正依赖是该库启动，不是服务监听状态。

## ② B 增补入口后是否封闭

**没有足够依据认定完全封闭。** 上一稿补了 SELECT 快照、普通写、补丁、DDL、备份、跨表源和后台 prepare，能挡住多数显式入口，但仍有两个结构问题：

1. 标志在检查时已清，不代表传进来的 metadata 是清标志后取得。`StorageSharedMergeTree.cpp:1375-1382` 接受调用方快照；`MergeTreeData.cpp:13088-13104` 用该版本裁剪转换。一条查询若先得到错误 L 的列布局，之后才建快照，单次布尔检查不能识别。`SharedMergeTreeConsistency.cpp:118-169` 的总行数等又有直接枚举本地 Active 的旁路。后台只挡 prepare 还需要核对在途任务及切代。若继续补快照代次、所有调用点和补写清标志出口，就超出了一个简单布尔量。
2. B 已发布 is_active，其他副本可将它纳入分配、同步和确认。仅拦写不能阻止使用未确认结构读旧值或生成合并结果。并且 `SharedMergeTreePartsUpdater.cpp:125,184` 与重启任务使用同一 schedule pool，B 的 updater 一样可能进数据库启动等待，并没有天然解决异步库依赖问题。

A 更合适，因为未确认时不激活、不加载、不起后台写者，已有状态已覆盖主路径。**A 也不能把 readonly 当成拒绝全部读取**：已有 `read()` 明确允许只读副本读。首次须保持 `parts_loaded_once=false`；已加载的部分重启不能把猜测的 L 写回旧可读快照。`SharedMergeTreePartitionCommands.cpp:1314-1322` 的跨表来源目前只看路径非空，首次延后若 `setSharedPathOnDisk` 已执行也要核首次加载就绪；已有 `arePartsLoadedOnce()` 可用，不需要新增 uncertain。对启动前已取、恢复后才使用的外部快照也要避免按猜测版构造，不能仅凭当前布尔位证明历史快照可信。

## ③ 唯一交办步骤（A）

1. 构造和首次启动只证实版本；真实匹配可照常继续。无法证实时不改内存版本、不写低版本节点、不发布 is_active、不标记已加载、不启动合并/更新。首次尝试照常发 startup_event；明确区分“等待启动就绪”和永久错误，前者异步重调，后者走现有异常退避。不要把 `nullopt` 全部解释为 100ms 重试。
2. 后续重启轮次在**当前库可以非阻塞落盘**后重读表及副本实例、版本和一致结构。按 M3 串行恢复与正常 apply，锁内复制不可变 entry 和 done 值；不持 mutation 状态锁做 Keeper I/O。不要跨重调沿用旧 T。
3. 既有 L 阶段仍未完成则不越 L，能核实 L 就立即继续；否则在 `(L,H]` 取最早未完成且未杀的 v_stop 为上限，无则为 H。找不到匹配才按目标完整 metadata/columns **直接**调用受限恢复版 `applyStructureVersion`；缺必要历史不越级、不盲贴 L。不得递归获取 apply_structure_mutex。写盘成功、Keeper CAS 失败的下一轮，允许“本地已是 T、只补写节点”。按 M2 在同一 multi 保护 replica 实例、版本节点实例及版本、激活所有权；冲突重新验证。
4. 证明并发布 T 后，走原有激活、首次完整加载、开放写入、启动后台任务。**不等 T 的数据阶段完成**，唯一在线副本也能运行 M1。已加载过的重启沿用已有可读快照，不人为重置 `parts_loaded_once`。不新增线程、Keeper 节点、写入登记或 B 的全局入口标志。
5. 验收加入 `async_load_databases=1`、同库多表、受限调度槽、运行中 ATTACH DATABASE 与停机；验证最后一张表能发 startup_event，恢复线程不在库启动前阻塞。保留 L=0/本地 v2/H=3 的非默认列值、唯一在线 v_stop、CAS 补写失败再恢复。若仅有 `!first_time && isServerCompletelyStarted()` 而没解决异步库依赖，不应宣称已证明无死锁。

**最终不再交叉：选 A。新增的库级非阻塞条件是为消除实际调度依赖，不是要求再设计第三套恢复状态机。**
