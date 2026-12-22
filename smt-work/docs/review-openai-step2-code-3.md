# 第 2 步引擎骨架复审（三，2026-12-16）

**暂不能验收。** 对照实现报告第十节复核上轮 7 组，以下仅列新增或剩余必须改。上轮第 6、7 组未发现剩余必改。静态审查，未重跑所述 102 项；不审第 3 步的更新算法。S=`src/Storages/StorageSharedMergeTree.cpp`，W/R/U 分别为 `src/Storages/SharedMergeTree/SharedMergeTree{Sink,RestartingThread,PartsUpdater}.cpp`，MT=`src/Storages/MergeTree/`。

## 1. 上轮第 1 组：新增 Rewrite 复用了已经被 writer 消耗的输入

W:238–246、291–300 先调用 `writeTempPart(current_block,...)`，再把这个 `current_block` 存为重写输入。`MT/MergeTreeDataWriter.cpp:724–725,968` 按引用取 partition，**把它 move 给第一次的分片**。下一次 :699 再从已移走的分区值计算 ID；非空 `PARTITION BY` 时通常直接命中 `MT/MergeTreePartition.cpp:250–253` 的 `LOGICAL_ERROR: Invalid partition key size: 0`。现有 `test/step2-engine/step2_test.sh:73` 的无分区故障点用例看不出来。同一文件 W:331 的部分去重路径反而记得恢复 partition。

不要只补一行复制分区值：writer :827–831 还会原地 `mergeBlock(std::move(block),...)`，制片输入并非只读。应在第一次制片前保留该次过滤后的原始块和分区值，每次用独立的可修改 Block 制片；部分去重后更新这份输入。至少测 `PARTITION BY k` 加 `smt_commit_write_zk_fail_before_op`，再测开 `optimize_on_insert` 的非普通变体，核重试前后分区、行和散列相同。

## 2. 上轮第 2 组：已交后本地异常仍可落到普通回滚，失败重载没唤醒更新

- W:883–892 本地 commit 失败时，撤预登记前先做 `fmt::format` 和日志；W:440–452 的 `rollbackPartsToTemporaryState()` 本身也会分配（`MT/MergeTreeData.cpp:10594–10609`）。例如 :10753 reserve 内存失败，catch 的格式化再次失败，非空事务析构仍走 :10626–10644、10701–10704，写 `RolledBackCSN`、撤工作集。另一个入口 S:908–920 批量装载时先 `addTempPart` 了 A，后续 B 加入或最终 commit 抛错时，同样没有专门撤预登记；下一轮 :915 还直接跳过 Outdated，可能永久漏 A 并把首次加载标成完成。已发布片的本地预登记必须保证失败时只撤本地状态，不得触发普通事务回滚；诊断不能先于安全收尾。覆盖直接 ZOK 和共享树重新装载两条路径。
- W:448–462 装载失败只给异常加消息，**没有** `parts_updater.trigger()`；:852 只覆盖查不清 M。若 watch 已被后台消耗且那一轮 S:915 因 PreActive 跳过，随后 M 命中、撤预登记、重载失败，本机可等到默认 3600 秒才重试（U:53–56，`MT/MergeTreeSettings.cpp:1617`）。已交后所有本地装载失败都应唤醒更新，不能重发或 undo。S:937–944 查不到原片仍只记日志就让 W:462 返回成功；合并或删除接入前需按设计:447 做当前视图刷新，不能把日志当作读己写证明。

## 3. 上轮第 3 组：DROP 令牌仍可能丢失，续清没绑定原共享盘

- S:525–564 的 token 只存在本次栈帧，捕获范围仅 `Coordination::Exception`，且仅尝试回读一次。`Common/ZooKeeper/ZooKeeper.cpp:982–984` 收到成功回包后复制 responses 抛分配异常、S:550 回读再异常、:564 创建 holder 失败，均可能留下活会话锁而丢掉唯一 token。下次 :529 又生成新值，DROP :514–517 误当他人清理，CREATE :246–254 反复撞锁。要让本次尝试的认领/清理责任跨异常保留到确认失锁或释放，不能只处理一次硬件码。第十节所谓“1000 次仍冲突就报错”也未覆盖此分支：:254 直接 continue，:285 只在建根冲突分支生效，循环耗尽会落到 :292。超限检查移到统一出口。
- S:246–251、567–590 的接管者使用**新 CREATE** 的 `getSharedDisk()`。同一 Keeper 上两块盘不同前缀：旧表在 A，持锁后中断，重建指定 B；B 查询同一相对目录不存在，即继续删 `path_on_disk` 和表根，A 的目录和对象永久失去清理依据。单盘限制只约束一次建表，不保证跨重建同一命名空间。必须确认续清针对旧共享盘，信息不足不能把新盘查无目录当旧盘已清。保留旧路径依据直至核实。

## 4. 上轮第 4 组：首次就绪检查晚于数据快照

S:711–713 只在 `read()` 查当前 `parts_loaded_once`，而 `MT/MergeTreeData.cpp:13065–13076,13097–13133` 在此前已经捕获并可能缓存可见分片集合。恢复期间目录初始化的表排他锁在 S:213 已释放，R:147–154 加载期间查询可以取得空快照；待后台加载完、置 true 后才进 S:711，就放行旧空快照。S:748–751 和 `MT/MergeTreeDataSelectExecutor.cpp:241–245` 使用传入的 `snapshot_data.parts`，不会重新取。应在取得含数据快照之前检查首次就绪，避免未就绪快照进入查询缓存；不影响无数据元信息调用和曾完整加载后失联的普通读。测试需把取快照和实际 read 分隔在首次加载两侧。

## 5. 上轮第 5 组：待释放锁没有可靠的重试时机和生命周期

S:604–651 只入表内 vector，不唤醒；U:53–56 仅在正常更新轮次处理。失败的写入没发布 `virtual_parts`，空闲表可等 3600 秒，失败一次还会按正常空闲间隔再等。若这时 DETACH，S:680–695 停更新、表对象销毁，待释放列表随之丢失，但服务器共用 Keeper 会话仍活着，重挂后旧锁仍挡住分区操作。且 S:631 日志格式化或 :648 再入队分配失败会让 :641 已换出的剩余项一并丢失。应入队即唤醒、有未决时按失败退避，并保证停表或异常时释放责任不随表消失。

另 W:578–585 仍在 `state.lock.emplace` 前执行可抛的 `lock.getPath()` 字符串复制，异常时局部锁析构仍按路径无条件 Remove（`MT/EphemeralLockInZooKeeper.h:57–61`、`.cpp:126–139`）。从拿锁开始即保护异常出口，不能等路径复制成功才接管。
