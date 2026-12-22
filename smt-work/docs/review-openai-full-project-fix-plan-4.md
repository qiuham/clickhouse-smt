# 全项目修复计划第 4 版复审：第七节 F9

**结论：暂不放行。** 第 1 点新副本注册的竞态已覆盖；删除写入端块转换也消除了上轮“缺历史时按同名错列重写”的错误。但新方案有两个未闭合点：**旧快照可以晚于版本前推才登记；推迟的节点被恢复流程当成真实结构版本使用。** `alter_sync=2/3` 的超时说明也需更正。基于 `66c851b3b` 只读核对，以下为源码推演，未编译、未跑测试。

## 1. 已成立部分：注册、离线、截断顺序（方面 1/2/3）

- 主稿:96 可实施。`StorageSharedMergeTree.cpp:576-579,701-720` 同一个注册 multi 加公共 metadata 的版本检查，必须是**校验结构时读到的版本**。冲突重新读并严格核对列和结构，不得只刷新数字再提交旧快照。保留表根实例检查、`:731-744` 既有空 host 重试的索引判断。注册先于 ALTER，则它属于之后的副本集合；注册晚于 ALTER，旧 Check 失败。上轮“先删历史、再注册旧版本”撤销。
- 依据更正：基线 `StorageReplicatedMergeTree.cpp:1364-1415` 的 createReplica 是带版本 Set `/replicas`，不是 Check 公共 `/metadata`；`:4012` 是另一处 source metadata 检查。这里沿用官方版本冲突重试方式，公共结构 Check 是 SMT 共享截断所需的【推断】，不是逐字照搬。
- 已登记离线副本也计入最小值、先扫 replicas 再 parts 再 outdated，保留 `parts_changing` 和缺节点保守处理（`SharedMergeTreeMutations.cpp:868-978`），对节点单调、发布证明正确的写入成立。首次激活时**真实结构和节点均为旧版**，允许后台追上以前按旧版写，不会被截断穿透。离线持有 ALTER 超过 cutoff 的代价沿用上轮登记。

## 2. 阻塞一：登记必须覆盖第一次取得写快照到最后一次可能发布，且与前推串行（方面 1）

主稿:99-102 的“写入开始时”不能简单落实为 Sink 构造。`InterpreterInsertQuery.cpp:1269-1273` 已取快照；`InsertDependenciesBuilder.cpp:1520,1909` 先保存 metadata，随后才把已保存快照传给 `write`；`StorageSharedMergeTree.cpp:1400-1411` 的参数已经是外部快照。`lockForShare` 与 `Mutations.cpp:1075-1076` 的 share + alter 不互斥。

反例 A：查询保存 v0，尚未构造 Sink；更新线程应用并发布 v1；旧查询才登记 v0。此时节点值 1 > 0 是合法并发，不是“不可能发生”的 LOGICAL_ERROR。若下一轮直接 `Set(min(1,0))`，还会**倒退**到 0；期间 v1 历史可能已经被截断，旧 P 又能过 Check。反例 B：发布者锁内算出目标 v1 后放锁，旧写登记 v0，再发原来算好的 Set(v1)，同样绕过登记。单独给 multiset 上锁不够。

最低要求：取写快照与登记有同一线性化点，或登记时在同一临界区核对已经发布/正在推进的下界，过旧的输入不得登记、不得回退节点，必须在无副作用时重新规划或返回可重试冲突，不能 LOGICAL_ERROR。完整保留并发 INSERT 成功语义则需把令牌前移到实际快照取得处，覆盖 MV、异步及并行多个 Sink，不能在 Sink 内把旧 block 直接换成新快照。发布者要把选定下界与登记串行到结果确定；结果未知不得假定没推进。避免持登记锁再取表锁造成锁序环。注销按一份令牌删一个迭代器，不能 `erase(version)` 删除全部同版本写者。

**补丁也有这段空档。** `MergeTreeData.cpp:12547,12597-12600` 取实际基表快照并交给 interpreter，`:12619-12633` 才造合成 patch metadata。`SharedMergeTreeLightweightUpdate.cpp:226-228,294-296` 的初次和重算都是先建 pipeline 后建 SinkPatch；必须携带该次基表版本和它的登记令牌，不能等到 SinkPatch 构造才登记，不能拿合成 metadata 或另读一次当前结构。令牌覆盖整批磁盘落地、表 multi 和结果核对，重试换快照时重新登记。保留 `SinkPatch.cpp:183-231` 的分区命令版本、实例、锁；只替换公共 metadata 护栏。stat 冲突且值仍 ≤ 时重发原批，不得先走 `:420-432` 删目录；硬件错误先按 attempt 消歧。

## 3. 阻塞二：`metadata_version` 同时表示实际结构和截断下界，重启时会给新结构贴旧标签（方面 1/3）

主稿:99 允许本地结构和本地 `.sql` 前进而 Keeper 节点落后。`SharedMergeTreeAlterMutations.cpp:112-126` 已把新结构交给数据库持久化；`StorageSharedMergeTree.cpp:616-630` 启动却明确假定节点就是本地结构版本，直接 `withMetadataVersion(replica_version)`。`SharedMergeTreeRestartingThread.cpp:222-245` 首次启动时 `applyStructure` 因 `Mutations.cpp:991-992` 跳过，之后 `:196-199` 先开放写再后台补结构。

具体序列：旧 v0 长写登记未结束；本地依次应用 `RENAME a TO b` 和 `ADD a DEFAULT 0` 到 v2，磁盘结构已有新 a 和 b，节点仍是 0。进程在注销补写前退出，内存登记丢失。重启时读取 v2 的列却贴 v0 标签。首次放写后、追上前按新列写 P，`MergeTreeDataWriter.cpp:961,1154` 取快照版本，因此 P 也标 0；节点 0，发布检查完全通过。随后 v2 读 P 时会对已经是新布局的 P 再套旧 RENAME。即使不假定具体列转换结果，**发布记录的版本已确定错误**。同进程部分重启也会经过 loadReplicaFromKeeper，不能把安全下界直接当结构版本。启用 per-replica metadata/columns 时，`Mutations.cpp:1109-1115` 还可能把低版本与高版本的镜像配成一对。

建议优先分开“已实际应用版本”与“在途写保护下界”的语义。若坚持不增 Keeper 节点，必须给出可恢复的真实本地版本依据，或在恢复阶段先核实/追平结构，证明前不开放这种混合快照的读写；首次激活不能简单在数据库启动线程同步调用 alterTable（`:985-991` 已注明会互等）。只比较列名不能还原 DROP+同名 ADD 的历史。若要复用同一节点，明确所有读它的调用方和镜像一致性，不能仅改发布方。

## 4. 补写、CheckStat、等待的实施条件

- `Mutations.cpp:1003-1008` 是已有补写路径，`:1096` 是应用后立即写，两处必须统一受下界约束，`published_replica_metadata_version` 只记**确认实际写入**的值。不要对相同目标循环无条件 Set（`:1109` 当前 version=-1），否则 stat.version 持续增长，INSERT/patch 可反复 ZBADVERSION。会话失效 `:1122` 置 -1 时先核对当前节点实例和值，不得把 -1 解读成允许回退。
- 不能只在 multiset 清空时补写。v0、v1 两个写者，本地 v2，v0 结束就应推进到 1，即使一直有 v1/v2 新写入。最小值提高时锁外 trigger updater；析构不做 Keeper I/O。`PartsUpdater.cpp:169-205` 即使 STOP VIRTUAL PARTS UPDATE 也先运行 apply；失败保留待补写状态，下轮重试。取消、异常、零行、并行同版本以及结果未知都要有对应退出路径。已成功提交的 P 先于解除保护；未消歧的迟到 multi 必须受同一节点 version+czxid 约束，前推先赢则旧 multi 失败，旧 multi 先赢则后续扫描见 P。只在确定护栏请求失败时重读重发，不能把硬件错误或其它条件失败当护栏冲突。
- **主稿:103 的超时说法错误。** `SharedMergeTreeAlterMutations.cpp:627-634,662-681,682-712` 中 2 等所有副本，3 跳过离线副本，两者都包含活跃的本副本。`replication_wait_for_inactive_replica_timeout` 只处理离线者，不能限制活跃长写；若节点被压住，会等到前推、查询取消/执行时限、停机等，可能无限期。1 调 `Mutations.cpp:736-752` 等本地真实结构，不等该节点，0 不加等待。若接受这一偏离，应如实登记，不要另造超时参数。

## 5. 最小验收

1. CREATE 校验与注册之间并发 ALTER；旧 registration 必须被拒，已有离线旧副本重新上线也测。
2. 普通和 MV 写入在取快照后、Sink 前暂停；补丁在取基表快照后、构造 Sink 前暂停，期间升版；断言不发生 LOGICAL_ERROR、无节点回退、无错列。
3. 旧写压住节点、本地已 v2 时分别做会话重启和进程重启；在首次开放读写的瞬间验证真实结构、PartRecord 和 `a,b` 值，覆盖 per-replica 镜像开关。
4. 同版本双写及 v0/v1/v2 交错，持续有新写时观察 0→1→2，注入前推丢响应和发布 CheckStat 冲突；`alter_sync=2/3` 活跃长写、离线 2 超时及 3 跳过分别测。另以 `finished_mutations_to_keep=1` 加足够后继完成项验证旧 P 的转换记录。

**范围说明：** 本轮只判第七节。旧 detached ATTACH 不归普通 INSERT 登记，仍是上轮已标出的边界。另第六节:89 的 F1 锁顺序文字仍与 detail:73-82 相反，按 detail 取到池锁再放主锁，避免旧配置回填。
