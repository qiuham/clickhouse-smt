# 第 3 步实现报告：虚拟分片两段更新（2026-12-16）

分支 `smt-official`（工作树 `ClickHouse-official`），只改工作区，没有提交。依据：设计稿第 3.1、3.4、5.4、5.10（不做 leader）、5.13、7.1、7.2、11 节第 3 步、22 节。

## 一、结论

1. 第 3 步做完了：两段更新（watch、按分区 stat 缓存、读前读后 stat 一致、单调规则、整分区原子切换、旧状态不复活）、两张系统表、`SYSTEM STOP/START VIRTUAL PARTS UPDATE`、`SYSTEM SYNC REPLICA`（默认、LIGHTWEIGHT、STRICT、PULL）。第 2 步的最简加载已被替换。
2. 编译通过；第 3 步自测 30 项全过（`step2-20261216-151420`，脚本 `test/step3-virtual-parts/step3_test.sh`）；同一个二进制跑第 2 步测试 112 项全过（`step2-20261216-142343`）。
3. leader、向 leader 拿、元数据提示（设计 5.10、第 11 步）没做：每个副本都自己读 Keeper。
4. 盘层文件没改。

## 二、文件

新文件：

| 文件 | 行数 | 内容 |
|---|---|---|
| `src/Storages/SharedMergeTree/VirtualParts.{h,cpp}` | 60 + 72 | 本副本所知的虚拟分片：每分区一项（分区节点 stat + 全部记录）；缓存键 `(czxid, version, cversion, pzxid)`；单调规则；按 `parts` 列表的 pzxid 删除消失的分区 |
| `src/Storages/SharedMergeTree/SharedMergeTreePartsUpdater.{h,cpp}` | 87 + 365 | 两段更新（替换第 2 步的同名类）、`ActionBlocker`、在途加载列表 |
| `src/Storages/System/StorageSystemVirtualParts.{h,cpp}` | 38 + 138 | `system.virtual_parts`、`system.shared_merge_tree_fetches` |

改的引擎文件：`StorageSharedMergeTree.{h,cpp}`（`switchSharedParts`、`forgetOldOutdatedParts`、`getActionLock`、`onActionLockRemove`、`syncReplica`）、`SharedMergeTreeSink.cpp`（本地提交后 `noteLocalCommit`）、`SharedMergeTreeRestartingThread.cpp`（激活时强制完整更新一次）。

官方文件改动（都在 `#if CLICKHOUSE_CLOUD` 里）：

| 文件 | 改动 | 依据 |
|---|---|---|
| `src/Interpreters/InterpreterSystemQuery.cpp` | +22 行：`STOP/START VIRTUAL PARTS UPDATE` 两个 case 调 `startStopAction(ActionLocks::VirtualPartsUpdate, …)`；`getRequiredAccessType` 映射到 `SYSTEM_VIRTUAL_PARTS_UPDATE`；`trySyncReplica` 加 SMT 分支；包含引擎头文件 | 设计 2.4 “只放分派”；`ASTSystemQuery.h:148-149` 有这两种命令、`ActionLocksManager.cpp:23` 有 `VirtualPartsUpdate = 11`、`AccessType.h:380` 有权限、同文件 `:3023-3029` 已有它们的权限检查，只缺执行分派（重建报告第五节第 7 条：“执行代码被剥离了”）；`02438` 证明 SMT 上 SYNC REPLICA 存在 |
| `src/Storages/System/attachSystemTables.cpp` | +7 行：注册两张系统表 | 官方文档 web/04:58-68 列出 `system.virtual_parts`、web/36:40 列出 `system.shared_merge_tree_fetches` |

## 三、设计稿各子项

| 子项 | 做了没有 | 怎么做的 |
|---|---|---|
| 触发（5.4 一段 1） | 做了 | `virtual_parts` 的数据 watch、`parts` 的子节点 watch，都在读之前挂（先挂再读）；空闲 `shared_merge_tree_idle_parts_update_seconds`（3600）兜底；本副本本地提交、已交后装载失败、释放锁失败也唤醒 |
| 退避（一段 2） | 做了 | `shared_merge_tree_initial_parts_update_backoff_ms` 起翻倍到 `max_`（50～5000 毫秒） |
| 按分区缓存（一段 3） | 做了 | 分区 stat 四元组不变就用缓存；变了就读这个分区全部记录（`keeper_multiread_batch_size` 一批），读前读后 stat 一致才采用，不一致下一轮立即重读；`shared_merge_tree_virtual_parts_discovery_batch` 个分区一组 |
| 单调（一段 4） | 做了 | 同一 czxid 只接受各版本都不小的状态；不同 czxid 只接受更大的；`parts` 列表里没有的分区，先核实节点此刻确实不在才删（旧列表不删新实例，见第七节） |
| leader（一段 5） | 没做 | 第 11 步；现在每副本都挂 `virtual_parts` 和 `parts` 的 watch，自己读 |
| 停更新（一段 6） | 做了 | `ActionLocks::VirtualPartsUpdate`；停着时第一段不跑，第二段照常（已知的状态继续本地跟上） |
| 拉取新分片（二段 1） | 做了 | 读校验和、索引、列，不读数据；`shared_merge_tree_parts_load_batch_size` 一批；在途记在 `system.shared_merge_tree_fetches`；本机正在提交的（PreActive）跳过，计 `SharedMergeTreeFetchDeduplicated` |
| 阻塞分片（二段 2） | 没做 | 删除范围是第 7 步 |
| outdated（二段 3） | 做了 | 不在虚拟分片里的本地活跃分片变 Outdated，按 `old_parts_lifetime` 在内存保留后只从本机内存删，不碰共享盘 |
| 拉取挑选三种 | 只有 Full | 只计 `SharedMergeTreeSelectPartsForFullFetchParts`；Rendezvous、Coordinated 归第 6、11 步 |
| 原子切换（二段 5） | 做了（无补丁分区） | 一个原分区要加的、要撤的在一把分片锁里一次生效（`switchSharedParts`）；补丁分区是第 9 步 |
| 旧拉取不复活（二段 7） | 做了 | 切换前核对分区实例仍是拉取时那个（czxid），换了就放弃这次切换、下一轮重算；本机刚提交的分片，只有在它提交之后读到的分区状态里没有，才会被撤（防止更新任务拿着提交前读到的旧状态把它撤掉） |
| `updateCache`（二段 6） | 做了 | 装载前对分片目录 `updateCache`（第 2 步已有） |
| 两张系统表（7.2） | 做了 | 列照设计 7.2 起点，另加 `partition_version`；意图、删除范围的列（`source_parts`、`assigned_replica`、`mutation_version`）现在为空 |
| `SYNC REPLICA`（5.13） | 做了 | 默认和 LIGHTWEIGHT：强制跑完两段；STRICT：同 LIGHTWEIGHT（还没有意图）；PULL：只跑第一段；`FROM`：报 `NOT_IMPLEMENTED`；只读时报 `TABLE_IS_READ_ONLY` |
| 事件 | 接了 15 个官方已声明的 | `SharedMergeTreeVirtualPartsUpdates*`（含 FromCache、Partitions、FullyCached）、`ScheduleDataProcessingJob*`、`HandleFetchPartsMicroseconds`、`HandleOutdatedParts*`、`SelectPartsForFullFetchParts`、`FetchDeduplicated`；指标 `SharedMergeTreeFetch` |

## 四、测试

环境同第 2 步（构建机，端口 9601/9602/9681，私有二进制 `/work/test-official-step2/clickhouse`，带文件锁的单一运行脚本 `cfg/run_all.sh`）。测试服务器配置加了 `allow_zookeeper_write`（测试用 `INSERT INTO system.zookeeper` 直接改记录）。

| 段 | 内容 | 结果 |
|---|---|---|
| 1 | 只往已有分区写（第 2 轮回归用例）：对端 214 毫秒内看到 | 4 过 |
| 2 | `system.virtual_parts` 两条记录的名、类型、状态、元数据版本；`system.shared_merge_tree_fetches` 可查 | 2 过 |
| 3 | 纯 `Set` 一条记录（接管、KILL 的改法）：对端看到新值、该分区被重读；只碰通知节点不改分区：走缓存 | 3 过 |
| 4 | `STOP VIRTUAL PARTS UPDATE` 后新写入不可见、不进虚拟分片；`START` 后可见 | 6 过 |
| 5 | 停更新时 `SYNC REPLICA PULL`：进虚拟分片、状态 Loading、查不到；默认 `SYNC REPLICA`：查得到；`LIGHTWEIGHT` 同 | 7 过 |
| 6 | 从 Keeper 删一条记录：两台都把分片撤成 Outdated，共享盘文件还在 | 5 过 |
| 7 | 删整个分区（`parts/1`、`block_numbers/1`，模拟 FORGET/空分区清理）：分片撤掉、虚拟分片里没有了；再写入该分区：块号从 0 重来、撞到旧目录换号，对端可见 | 3 过 |
| 8 | 重启一台：立即装载当前集合 | 2 过 |

第一次跑有 4 项失败，都是测试脚本的问题（列名写错、事件计数读空、模拟删分区漏删 `block_numbers/1`），改脚本后全过。

设计稿第 11 节第 3 步和回归用例里没测的：
- “停更新后看不到新写入”只在本机停；leader 下的非 leader 及时可见（第 11 步）。
- 拉取进行中分区被删再建的竞态（要精确卡点）；`select_sequential_consistency`（第 10 步）。

## 五、待定点

1. **系统表的列**：设计 7.2 说列只是起点；我加了 `partition_version`，`state` 用 Active/Loading 表示本机有没有。官方列不知道。
2. **停更新时第二段照常跑**：设计只说停“这一段”（第一段）。我让本地跟上继续用已知状态（不会读到新东西）。
3. **outdated 的本地保留**：按 `old_parts_lifetime` 后只从本机内存删；HTTP 确认、condemned 是第 5 步。
4. **本机提交保护**：本副本刚提交的分片，按“提交前已开始的更新轮次”判断是否可撤（避免旧状态撤掉新分片）。设计没写这个细节，是【推断】的最简做法。
5. **事件计数口径**：`SharedMergeTreeVirtualPartsUpdatesFromZooKeeper` 每轮计 1；`FromCache`/`Partitions` 按分区数计。官方口径只有名字和说明。

## 六、第 1 轮外审处理（agy、openai，2026-12-16）

两家重叠处合并处理，没有冲突。

| 编号 | 问题 | 处理 |
|---|---|---|
| agy M1 | 分区 stat 的 `exists` 不分批；非 `ZNONODE` 错误被吞并计成缓存命中 | 按 `keeper_multiread_batch_size` 分批；`ZNONODE`（列出后被删）标为“未完成”，其它错误抛出；缓存命中显式计数 |
| agy M2 | 读不一致的分区被跳过，`SYNC REPLICA`、激活仍报成功；停更新时 PULL 的补读永远不跑 | 每个分区记“未完成”标志，第二段不对未完成分区做任何决定；两段都返回“是否完整”。强制模式（`SYNC REPLICA`、PULL、激活）循环到完整为止，最多 10 轮，仍不完整报 `UNFINISHED`；后台模式不完整时按初始退避尽快重跑 |
| agy M3、openai 2 | 本机提交保护：先提交后登记的竞态；新分区未读到时用当前轮次误撤；条目泄漏；只按分片名、不绑分区实例 | 保护记录改为 `(分片名, 分区 ID, 分区 czxid, 提交前轮次)`，并在 `transaction.commit()` **之前**登记（已交后从共享树装载时也登记）。发布 multi 加 `CheckStat(parts/<p>, czxid)`，分区被删再建则换号重写，所以记录的 czxid 就是提交所在的实例。判断：已知状态是更新的实例 → 不保护；是更旧的实例 → 保护；同一实例 → 读取轮次不晚于提交才保护；分区未知 → 直到提交后有一次完整列出表明它不在才不保护。每轮按同一规则清理条目（分区消失的也清） |
| agy M4、openai 1 | 一把锁锁住两段，防复活检查成了死代码、阻塞 PULL；切换前只核 czxid；单个分片加载失败拖垮全表 | 拆成第一段锁、第二段锁，第二段加载时第一段可推进；切换前核对已知状态与本次计算所用的状态**完全相同**（czxid、version、cversion、pzxid，且不是未完成；原来没有的分区要求仍然没有），否则推迟；加载失败只影响该分区，其它分区照常切换，强制模式下最后抛出第一个错误 |
| agy 第 2 步建议 | 从未连上 Keeper 的只读表 DROP 时会建目录、严格比结构 | `drop()` 只核 `creator_info` 属本表、读 `path_on_disk` 作为删除时的核对值；不建目录、不比结构 |
| agy S2、openai 建议 | `removeAbsent` 线性查找 | 改用 `unordered_set` |
| agy S1 | 同名 Outdated 分片挡住重建分区的新分片 | 未改：第 3 步不删共享目录，重建时撞旧目录会换号，不会同名；第 5/7 步接 PartsKiller 时一起处理（记为待定） |
| openai 建议 | 系统表空列的含义 | 报告第三节已写明“当前未实现，为空”，不表示没有意图 |

待定点意见：两家都同意第 1、2、3 条；第 4 条按上面改；第 5 条（事件计数口径）agy 查到官方说明与现做法吻合，openai 认为口径仍是推断——保留【推断】标记。

新加回归（第 3 步脚本第 9 段）：两台各写 30 次（7 个分区，含新分区），每次写完立刻在本机查这一行必须可见；之后 `SYNC REPLICA` 两台都是 60 行。

## 七、第 2 轮外审处理（agy；openai 已放行，2026-12-16）

| 编号 | 处理 |
|---|---|
| N1 新分区在读完前已计入列出轮次 | `removeAbsent` + 把列出但尚未知的分区标为“未完成” + 记录列出轮次，合并为 `VirtualParts::applyListing`，在同一把锁里做；`markVerified`、`apply` 在各自的锁里同时清掉“未完成”。新分区读完前始终是未完成，第二段不会据此撤掉刚提交的分片 |
| N2 分区实例检查排在建记录、改名之后 | 发布 multi 里 `CheckStat(parts/<p>, czxid)` 放到建分片记录之前，分区被删（`ZNONODE`）或重建都落到这一条，走换号重写；读分区 stat 移到改名之前，分区不在就释放锁重取块号。`allocateBlockNumber` 发现 `block_numbers/<p>` 在而 `parts/<p>` 不在时，建出 `parts/<p>` 的新实例（否则重取块号会一直找不到分区） |
| 小注 | `FullyCached` 只在本轮完整时计 |
| 测试中发现（自查） | 新回归第 10 段暴露：Keeper 删除子节点**不改**父节点 `parts` 的 pzxid（实测删 `parts/1` 后 pZxid 不变），原来“列出的 pzxid 大于分区 czxid 才删”的规则在分区重建过之后永远不删。改为：列出里没有的已知分区先标“未完成”，再逐个 `exists` 核实（分批）；确认不在才从虚拟分片删掉，若已重建则留给下一轮读。这同样满足“旧列出不删新实例”，因为删前核的是 Keeper 当前状态 |

新加回归（第 3 步脚本第 10 段）：只删共享分区节点 `parts/1`（`block_numbers/1` 保留），两台撤掉该分区的分片；再写入该分区成功，两台都可见。
