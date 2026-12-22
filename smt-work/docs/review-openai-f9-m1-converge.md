# F9 M1 收敛：采用 agy 的恢复标志，沿用现有 updater

**唯一建议：选 agy 的 `structure_version_uncertain`，保留原激活及首次加载顺序；撤回我上一轮“首次不激活、留给 restarting task 下一轮”的实现建议。** 但标志表示“当前布局版本未经确认”，不只是普通 INSERT 和 UPDATE 的开关。必须保护错误布局可能流入的读、后台产物和跨表源；正常发布与失败后的补写都要能解除保护。以下是给实现者的最终步骤。基于 `2221a3d9a` + `2026-12-20-f9-impl.diff`，已读 `review-agy-f9-code-1-reply.md:10-25`。只读推演，未运行测试；这是我接受的收敛稿，未声称另一家已复审新增边界。

## 1. 为什么不采用原先延后激活

`SharedMergeTreeMutations.cpp:1106-1107` 在 `!parts_loaded_once` 时直接返回；`SharedMergeTreeRestartingThread.cpp:197-202` 只有 `tryStartup()` 成功才启动 updater，`:244-250` 又是在激活、第一次完整加载后才置 `parts_loaded_once=true`。**只让首轮退出、下一轮原样调用 applyStructure 确实无法推进**：若以确认版本为成功条件就会不断重试，若不查成功条件又会照旧放写。要救这条路径必须另开首次保护的例外，并重新处理 `DatabaseOrdinary.cpp:789-799,883` 等待数据库启动的锁序。没有必要。

## 2. 唯一落地步骤

1. **在恢复决策时标明不确定。** `StorageSharedMergeTree.cpp:594-656` 在构造及激活都会调用，不能只改构造。用 `apply_structure_mutex` 串行恢复与正常应用，锁内重取当前元数据而非沿用抢锁前可能过期的快照。按 M3 用不可变 entry + 完成状态值副本。L 是本副本节点值，H 为本轮一致读取的公共版本。L==H 且严格比对成功，或在允许区间匹配到可信版本并完成 M2 条件补写，可确认为已知。L<H、没有匹配且无 `earlier_unfinished` 时，**先置 uncertain，再在内部用 L 作推进起点**，不把 L 当作已证明的布局版本，不据此提前向外开放。旧一轮失败留下的标志必须在本轮成功验证后重新结算；会话更换、读失败、无条件复位都不能当成已确认。
2. **保留首次启动现有顺序。** 首次 `tryStartup` 在 `:234-235` 的 apply 被跳过是预期；照旧注册 endpoint、激活、`updateFromKeeper(true)`、设 `parts_loaded_once=true`，然后启动 updater、发 startup_event。不在这里等 `alterTable`，不提前伪造 `parts_loaded_once`。不要把 uncertain 直接写入物理 `is_readonly`：`runImpl():144` 会把只读当成重激活条件。`SharedMergeTreePartsUpdater.cpp:170-195` 先刷新 mutation 并调用 apply，再判 STOP VIRTUAL PARTS UPDATE，所以已有周期可以推进。非首次重启沿用 `parts_loaded_once=true` 的同步 apply，失败保持保护，复用已有重试。
3. **目标是本轮可达结构，不是逐条重放纯 DDL。** `Mutations.cpp:1125-1172` 先读完整 metadata/columns、更新 entries。若区间 `(L,H]` 有未完成且未 KILL 的 ALTER，取最早的 `v_stop`，用该条的完整 metadata_str/columns_str；否则取最新完整 H。无条目的纯 ADD 不需要、也无法按版本逐条重放。`applyStructureVersion():1181-1204` 从实际本地布局算到目标的 diff；`ReplicatedMergeTreeTableMetadata.cpp:513-516` 直接以目标完整列描述替换 columns，`SharedMergeTreeAlterMutations.cpp:112-126` 设置目标版本并持久化。仅改数字或仅验证列名不够。若 `v_stop` 必需的结构缺失或无法解析，不能退到更高 H，保持保护并明确报错/重试。
4. **解保护条件只有一个：同一副本实例的真实本地布局已确认，且该版本已成功发布。** 在 `apply_structure_mutex` 下统一处理正常 `:1211` 和上轮落盘成功、本轮补写 `:1118-1122`，以及恢复匹配成功的路径。`publishReplicaMetadataVersion():1215-1226` 的实例、版本核对按 M2 执行；先确认 Keeper 成功并更新 published，再清标志。允许把清标志集中到“已证实目标提交成功”的公共收尾，不能对任意 Set 都清。**特别是补写失败后，本地已经是 T；下一轮补写成功后可能在 `:1135` 或 `:1157` 直接返回，永远不再进 `applyStructureVersion`。若只在后者尾部清，会永久拒写。** 未知结果先核实实例和值；低版本 L 的原始读数、`published==L`、函数正常返回都不是确认依据。旧会话晚到的成功不得解除新一轮保护。
5. **截停不等于等数据阶段结束。** `v_stop>L` 时本地应用并发布 `v_stop` 就解保护，此后可读、写、执行 M1，即使 H 更高；不要等 M1 done 才启动执行器。`earlier_unfinished`（存在未完成且未 KILL 的 ALTER ≤L）按现有顺序不前推。正常从 L 尚未做完的数据阶段重启，持久化先于节点，后继阶段不能越过它，**允许按已确认的 L 立即工作**，不要因 `matched=false` 无条件设标志。若存在 L 对应的完整记录可核实，明确矛盾时不得冒称 L 可信；发现早于 L 的未完成历史等异常状态也不要等待一个永远到不了的 H，需明确诊断。KILL 只取消数据阶段，仍保留读转换。

## 3. 列身份与入口边界

**M1 原例**：L=0，本地 `.sql` 为 v2（v1 DROP a，v2 纯 ADD 同名 a），H=3 又 ADD z。v1 已完成，本轮没有其它未完成 ALTER，直接安装 v3 的完整结构；此时落新值 77 的 part 标 v3，不会再套 v1 DROP，旧 part 仍凭自己较低的版本套 DROP。列身份由**可信的写入版本 + 历史转换**决定，不靠猜 v2 的列与 v0 是否同名。若期间只标 L 放读，`StorageSharedMergeTree.cpp:1375-1382` 只核 parts_loaded_once，`Mutations.cpp:578-590` 会按错误的查询版本裁掉 v1 DROP，可能把旧 a 当新 a 读出。故只挡 `write()`、`updateLightweight()` 能覆盖原例的两种直接写入，**不足以保证整个不确定阶段的正确性**。

建议复用一个就绪判据，入口分组如下，不增加 Keeper 节点、线程或登记表：

- `StorageSharedMergeTree.cpp:1496` 的普通写（含 MV、异步目标）、`SharedMergeTreeAlterMutations.cpp:99-103` 的 `assertWritableForAlter`（已覆盖 `LightweightUpdate.cpp:164`、普通 mutate、ALTER），拒绝并触发 updater，沿用暂不可写/可重试错误。不要通过“解保护后放行旧快照”绕过：写入和补丁最终仍用现有 `val <= part_v` + 实例 CheckStat，旧 L 快照在节点推进后会被拒。纯 KILL 不生成分片，如需保留运维取消能力可单独豁免。
- `StorageSharedMergeTree.cpp:1375-1382` 的取读快照应拒绝不确定布局；对调用方预取元数据、解除保护后才来建快照的跨界情况，核对其版本不低于本次恢复确认下界，或重新规划。不要长期禁止已合法建立的旧 SELECT 快照。`backupData:2890` 和跨表 `SharedMergeTreePartitionCommands.cpp:1314-1322` 的源表也不能从未确认布局推断结构；后者只检查目标可写和源路径非空。目标分区命令已有 `assertWritable:108-110` 可复用就绪判据。
- **尤其不能让后台产出未证明版本的分片。** 普通写入口不覆盖 `SharedMergeTreeMergeMutateTask.cpp:201-230,379`：若错误本地标为 L、来源也是旧版本，源版本上界检查可通过，结果却会按新列布局生成并标旧版。优先在统一任务准备处读取快照前拒绝，覆盖普通、协调、接管、OPTIMIZE；可在分配处再轻量跳过，避免反复认领释放。不要停 `parts_updater`、恢复用的 `applyStructure`、内部加载和版本补写，也不要把 uncertain 当作 Keeper 会话失效。

## 4. 验收条件

1. 构造 L=0、本地 v2、H=3、v2 无历史，控制首轮追赶前的窗口：普通 INSERT、补丁、旧列读取和后台合并不能使用猜测版；追上后新 a=77，旧 a 不复活，合并后再查。
2. 在 `setTableStructure` 成功后使首次 publish 失败，再仅通过补写恢复；验证标志能解除，节点不倒退、不重复 Set。
3. 唯一在线副本分别覆盖 `L<v_stop<H`、`L=v_stop<H`，STOP MERGES 时确认停在 v_stop 已可读写，恢复合并后才到 H。测试会话重启、KILL 和关机，不依赖固定 sleep 判断命中。

**结论：采纳 agy 的标志方案，不再保留第二条激活流程；补写出口和不确定布局的使用边界必须一起处理。**
