# 交办：审分支 design-r1 的代码（2026-12-23）

只读，不改代码、不编译、不动 git、不连 pod。范围：`git diff 5b642f227 design-r1 -- src`（也存成 `docs/2026-12-23-design-r1.diff`）。

依据：
- `docs/2026-12-23-design-principle-review-result.md`：6 条已批准的改动。
- `docs/review-{openai,agy}-traces-1.md`：你们查出的痕迹偏离。
- `docs/2026-12-23-f9-v4-design.md`，以第 11、12 节的取舍为准。

每轮审三方面：① 逻辑漏洞和边界；② 能照官方的地方有没有自造；③ 照搬 RMT 是否不合 SMT。

请重点看：
1. 轻量更新的共享盘事务：`joinTransaction`、`SharedMergeTreeSinkPatch` 的撤销、重发、结果未知三条路径有没有误删已发布对象或漏删。
2. `SharedMergeTreeReplicaSet` 的回调和计数器：并发读、换会话、漏改动。
3. `OutdatedPartsQuorumThread`：用缓存分工、只有 leader 截断，会不会没人做。
4. `MetadataStorageFromKeeper::updateCache` 按层批量读和缓存代数。
5. 截断的两次扫描、`alter_history`、普通写入的重发。
6. `restoring_after_absence` 何时设、何时清，会不会清早了或永远不清；分区重建后换分片 `forgetPartsOfRemovedPartition`。
7. 补丁合并的结构版本和合并判定。
8. 分区批量读 `readPartitions`、一致读的重试、`table_readonly`、并发等待副本。

没采纳的条目不用重复提，除非你能给出新的反例。每条写：文件:行、逐步时序、后果、改法、严重度（必须改 / 建议）。最后一句：放行 / 不放行。

# 第 2 轮（只审第 1 轮之后的改动：`git diff fe9a0455c design-r1 -- src`）

第 1 轮处理：
| 条 | 处理 |
|---|---|
| openai M1、M2，agy R4 | 判断移进 `updateImpl`：先列条目，再读 `alter_history.removed`，在换掉内存条目之前打标志。标志记“从哪一轮起算”，只有之后开始的完整一轮才能清；`getStorageSnapshot` 前后各核一次 |
| openai M3，agy R4 ③ | 按分区实例 czxid 判断（本地提交记录优先，其次已应用记录，都没有就当不同实例重新加载）；同一把锁内换掉旧分片；同名 Outdated 也处理 |
| openai M4 | 激活代数加共享锁：跨过重新激活的 INSERT 不再从内存直接转 Active，改按 Keeper 当前记录加载 |
| openai M5、M6 | 照改 |
| agy R1 | `is_temp` 照改；块号锁按路径释放和 RMT 相同，没改 |
| agy R2、R3 | 照改；链接节点用不涨代数的 `eraseNodes` |
| agy R5 | 不成立：`SharedMergeTreeLightweightUpdate.cpp:164` 已是 `assertNotReadonly()` |
| agy S1–S4 | 照改；S5 只补了恢复入口 |

新增改动：轻量更新发现本副本结构已前进时，不再报错，而是丢掉本次补丁、换新块号、用新结构整条重算（最多 3 次，`recompute`）。理由：此时没有发布任何东西，等同客户端重试；官方用例 `04538_lwu_alter_sorting_key_column_type` 要求成功，RMT 能过。请重点构造反例。

报告写 `docs/review-<你的号>-design-r1-code-2.md`，最后一句：放行 / 不放行。

# 第 3 轮（只审第 2 轮之后的改动：`git diff b1bbaa5d7 design-r1 -- src`）

第 2 轮处理：
| 条 | 处理 |
|---|---|
| agy M1（openai S1 同） | 照改：重算先 `makeQueryContext` 再清缓存 |
| agy M2 | 照改：先设轮号（取最大），再加计数 |
| agy M3 | 照改：重算前重查只读；副本重建单独报错 |
| agy S1 | 照改 |
| openai M1 | 不采纳：语句没返回，和并发 INSERT、ALTER 之间任何先后都合法；`alter_partition_version` 冲突的重算本来就换号 |
| openai M2 | 照改：`was_away` 只由重新激活成功后的 `noteRestored` 清 |
| openai M3 | 摘掉同名 Outdated 只限分片更新器核对过状态的切换；按需读和 INSERT 路径保持遇到就跳过 |
| openai M4 | 照改：Keeper 要而本机是 PreActive 时，这个分区不算已应用 |
| openai M5 | 所有分区的 `verified_round` 都不小于 `listing_round` 才推进已应用水位和解除恢复 |

另外：同伴接口去掉“请求方在线”检查（副本集改用缓存后，刚启动的副本会被拒；请求已核对记录实例和应答方代号）。

报告写 `docs/review-<你的号>-design-r1-code-3.md`，最后一句：放行 / 不放行。只有能给出逐步反例的才列“必须改”。

# 第 4 轮（只审第 3 轮之后的改动：`git diff 04624bf12 f9e797c70 -- src`）

| 条 | 处理 |
|---|---|
| openai M1 | 按需读、INSERT、补丁、合并的“从 Keeper 加载后安装”统一走 `installPart`：持 `switch_mutex`，已知分区状态的 `mzxid` ≥ 记录 `czxid` 却没有同一条记录，就拒绝 |
| openai M2 | 计划保存原分区的 id 和状态，切换补丁分区时两个分区都要没变 |
| openai S1、agy M1 | 强制同步在 `update_mutex` 内生成计划；`apply()` 遇到更旧状态时本轮不算完整；强制同步以“整轮已应用”为返回值 |

只有能给出逐步反例、并且是这批改动引入或没修好的，才列“必须改”。原来就有、和这批改动无关的，另列“既有问题”。报告写 `docs/review-<你的号>-design-r1-code-4.md`，最后一句：放行 / 不放行。

# 第 5 轮（只审第 4 轮之后的改动：`git diff f9e797c70 design-r1 -- src`）

| 条 | 处理 |
|---|---|
| openai M1 | `makePlan` 全程持 `switch_mutex`，和 `installPart`、`switchPartition` 互斥 |
| openai M2 | 原分区变了，它的补丁分区在同一轮里排到后面重读，重读前标 incomplete。依据：`ReduceBlockingPartsTask` 总是先清补丁、后清范围 |
| openai M3 | 本机视图没有这个分区时，持锁再读一次 Keeper 记录 |
| 性能建议 | 加 `VirtualParts::findRecord`；`boundary_state` 只留 stat |

标准同第 4 轮：只有这批改动引入或没修好、且能给出逐步反例的，才列“必须改”；原有且无关的列“既有问题”。报告写 `docs/review-<你的号>-design-r1-code-5.md`，最后一句：放行 / 不放行。

# 第 6 轮（只审第 5 轮之后的改动：`git diff 58cb593dd design-r1 -- src`）

| 条 | 处理 |
|---|---|
| openai M1 | `findRecord` 在一把锁内同时给出记录、原分区删除范围、两个分区的 incomplete；补丁遇到任一 incomplete 就不装 |
| openai M2、agy M1 | `removeConfirmedAbsent(p)` 之前先把 p 的补丁分区标 incomplete；之后本轮对它们的 stat 检查或重读才清 |

标准同前。报告写 `docs/review-<你的号>-design-r1-code-6.md`，最后一句：放行 / 不放行。
