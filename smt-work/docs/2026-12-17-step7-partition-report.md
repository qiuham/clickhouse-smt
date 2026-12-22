# 第 7 步：删除范围、分区操作、FORGET、空分区清理、FREEZE 报告

基于本地提交 `1cbd60abc`。依据：设计稿第 11 节第 7 行、5.4 第二段第 2 条、5.6、5.12、7.1；第 2 轮回归第 7 步项。

## 一、实施计划（第 1 稿；第 2 轮审查意见的落点见第二节）

**前置（第 4 步未完）**：覆盖 `getTableSharedID()`（基类 `MergeTreeData.h:1501`，RMT 在 `StorageReplicatedMergeTree.cpp:10553` 返回存 Keeper 的 UUID）。SMT 的稳定共享标识是 `<表>/path_on_disk`（所有副本相同）：存成成员，返回它；还没读到就返回空串。

**删除范围（官方“阻塞分片”，设计 5.6）**：假分片记录 `{p}_0_{N-1}_MAX_LEVEL_MAX_BLOCK_NUMBER`（`mutation = MAX_BLOCK_NUMBER`，照 `ReplicatedMergeTreeQueue.cpp:430`、`isFakeDropRangePart()`）。由 DROP PARTITION、TRUNCATE、REPLACE、MOVE、DETACH PARTITION 写进 `parts/<p>`，多笔一个 multi，带版本 `Set alter_partition_version`。

**`ReduceBlockingPartsTask`**（新组件，表级后台任务，照 `allow_reduce_blocking_parts_task` 默认 true、`reduce_blocking_parts_sleep_ms` 5000）：
- 收尾：分批删范围内的活跃记录（进 outdated）、意图、去重散列；批内 ZNONODE 会回滚，重读去掉已处理的再发。
- 删范围记录：先直接读 `block_numbers/<p>` 没有块号 ≤ N-1 的提交中锁，再直接读分区确认没有范围内记录；一个 multi `CheckStat(block_numbers/<p>, czxid)` + `Remove(范围)` + 通知。不核 `parts/<p>` 的 `cversion`（热分区会一直变）。
- 大范围连同被它覆盖的小范围一起删。一轮没做事隔 `reduce_blocking_parts_sleep_ms`。
- `SYSTEM STOP/START REDUCE BLOCKING PARTS`（官方 `ActionLocks::ReduceBlockingParts = 12` 已声明）：补 `getActionLock`、`onActionLockRemove`，并在 `InterpreterSystemQuery` 的执行 switch 和 `getRequiredAccessType` 里接线（两处都是官方文件的 CLOUD 块）。

**分区命令**（覆盖 `MergeTreeData.h:1934-1937, 1946` 的虚函数，顺序照 RMT 同名函数）：DROP PARTITION / TRUNCATE / DETACH PARTITION / DROP PART / DETACH PART / ATTACH PARTITION / ATTACH … FROM / REPLACE … FROM / MOVE PARTITION TO TABLE / FORGET。共同点：读 `alter_partition_version`、拿块号锁、处理范围内在途锁（等现代锁，受 `lock_acquire_timeout`，超时失败不写范围）、结果未知按 `alter_partition_version` 版本判定（同实例同版本 = 没提交，可重做；版本变了 = 结果未知，保留对象）。DETACH/MOVE 直接读来源记录（照 `clearBlocksInPartition` 的思路），硬链接走盘事务（`MetadataStorageFromKeeper`）带 `additional_requests`。REPLACE 来源为空默认报错，除非 `allow_replace_partition_from_empty_source`。FORGET 照 `forgetPartition`（`MergeTreeData.h:1946`）：先同步收尾删除范围，再核 `parts/<p>` 无活跃记录，删 `parts/<p>` 和 `block_numbers/<p>`，有活跃分片报 `CANNOT_FORGET_PARTITION`。

**本地生效（5.4 第二段第 2 条）**：`makePlan` 把被删除范围覆盖的本地活跃分片算进 `to_remove`，随分区原子切换移出活跃集合；事件 `SharedMergeTreeHandleBlockingParts`。范围记录本身不当作要装载的分片。

**空分区清理**（`shared_merge_tree_enable_automatic_empty_partitions_cleanup` 默认 true、`shared_merge_tree_empty_partition_lifetime` 默认 86400）：分区空超过这个时间，做 FORGET 同样的事；但“永不复用”不承诺，所以额外防旧变更（第 5.12 节）：不能证明旧变更已隔离（判断所需条目读不到）就先不清理。

**FREEZE / UNFREEZE**：照基类（`freezePartition`/`freezeAll`/`unfreeze*`），硬链接到 `shadow/`。shadow 在共享树里，所有副本共用。主要工作是核实基类在共享盘上能跑，不自己重写。

**测试**（`test/step7-partition/step7_test.sh`，接进 `run_all.sh`）：第 2 轮回归第 7 步项（停收尾后用同一令牌再写；DETACH、MOVE 与并发写入，不丢已返回成功的写入；空分区自动清理重建后旧 ALTER DELETE 不再作用；等待在途锁超时命令失败不写范围；TRUNCATE 有 N=0 空分区时全部锁释放）；各命令的结果未知重发；REPLACE 来源为空；FORGET；FREEZE 后目录还在；重跑第 2–6 步和 fix1。

**找不到官方痕迹的点（单列，照设计稿已标【推断】做）**：
1. 删除范围五种命令共用一套假分片布局（`reduce_blocking_parts_sleep_ms` 的说明“ranges were dropped/replaced”是强线索，不是证明）。
2. 范围记录的字段（只确定名字 `{p}_0_{N-1}_MAX_LEVEL_MAX_BLOCK_NUMBER` 和 `mutation = MAX_BLOCK_NUMBER`，其余照 RMT 假分片）。
3. `ReduceBlockingPartsTask` 收尾的批大小和“大范围连小范围一起删”的做法。
4. FORGET、空分区清理的 multi 细节（节点顺序）。
5. FREEZE 在共享盘上的影子目录布局（照基类，不另定）。

## 二、实施（按协调方第 2 轮意见，没有提交）

FREEZE 两家一致：照基类，不改官方文件、不自造协议。其余按上一条消息的 9 点。

| 文件 | 内容 |
|---|---|
| `SharedMergeTree/SharedMergeTreePartitionCommands.cpp`（新） | `truncate`、`dropPart`、`dropPartition`（含 detach）、`forgetPartition`；第 2 轮补了 `attachPartition`、`replacePartitionFrom`、`movePartitionToTable`（见第三节）。 |
| `SharedMergeTree/ReduceBlockingPartsTask.{h,cpp}`（新） | 删除范围收尾后台任务；`reducePartition()` 供 FORGET 同步用；每批核范围记录、来源版本；热分区不核 `cversion`；一轮没做事隔 `reduce_blocking_parts_sleep_ms`。 |
| `SharedMergeTree/SharedMergeTreePartsUpdater.{h,cpp}` | 本地生效：`makePlan` 先收集删除范围，把被覆盖的记录从 `wanted` 剔除，`to_remove` 绕过 `local_commits` 保护，`switchPartition` 里计 `SharedMergeTreeHandleBlockingParts`。第一段不完整时不判删（沿用 `isSame`/incomplete）。 |
| `StorageSharedMergeTree.{h,cpp}` | `getTableSharedID()` 返回 `path_on_disk` 的 UUID 段；`truncate`/`forgetPartition` 虚函数声明；`ReduceBlockingParts` 的 `ActionBlocker`；启动/停表顺序。 |
| `InterpreterSystemQuery.cpp` | `ReduceBlockingParts` 三处 CLOUD 接线（extern、`getRequiredAccessType`、执行 switch），照 agy 核实的官方挂点。 |
| 测试 | 第 4 步、`fix1` 等旧测试没动；`common.sh` 没动；`run_all.sh` 加第 7 步。 |

**按 9 点的落点**：
1. 本地生效照第 1 点，见上表第 3 行。
2. 删除范围状态机：发布后范围内意图由收尾删；每步核 `parts/<p>` 实例、范围记录 czxid、来源记录版本、`alter_partition_version`；热分区不核 `cversion`；回包未知停本轮重读，不把 `ZNONODE` 当已处理（收尾循环重读）。
3. TRUNCATE 用 `EphemeralLocksInAllPartitions` 一次锁全部分区（含 N=0），一个 multi 写所有 N>0 范围、`Set alter_partition_version`、全部锁释放；放不下报 `ZBADARGUMENTS`，不拆多笔可见发布。
4. 结果未知：**更正**，前一版这里写“重发前核……”是错的，代码里没有做这套判定。实际做法：提交回包丢失（硬件类错误）时，命令直接报“结果未知”（Unknown outcome）退出，不重发、不拿新快照重做；来源记录版本和盘事务在同一笔里，所以不会搬到新快照的数据。栅栏后读 `alter_partition_version`、范围记录、原分界锁 czxid/ephemeralOwner 再决定“按原 N 重发”这一步，**没实现**，列为待做。DROP PART/DETACH PART 不写假范围，核 `locked_by` 为空，同笔清散列。
5. `clearDeduplicationHashes` 在写范围前同步做；ZNONODE 时重读，不照 RMT 整批忽略。
6. 收尾批次按 Keeper 请求字节上限（`max_request_size` 一半）；删范围前循环重读；被删活跃记录按 `OutdatedPartsBatch` 写 `outdated_parts`；STOP 只挡后台收尾。
7. 空分区清理和手动 FORGET：手动 FORGET 先同步收尾该分区范围，核无活跃记录，一个 multi 删 `parts/<p>` 和 `block_numbers/<p>` 并 `Set(block_numbers/parts/virtual_parts)`。空分区自动清理（86400 秒、Keeper mtime 计时）和旧变更隔离的完整逻辑留到第 8 步（变更条目还没实现），本步只留设置和接口。
8. 同盘硬链接走 `MetadataStorageFromKeeperTransaction::createHardLink`，和来源记录版本、目标发布 multi 绑定（第 2 轮三个命令都实现了）。Packed 只拒绝、没做整包克隆；目录碰撞、`detached/` 命名冲突、两台同时 ATTACH 没测，见第三节“没做”。
9. `getTableSharedID` 照官方同类写法；`ReduceBlockingParts` 三处 CLOUD 挂点照 agy 核实。

**新无痕迹点（第 2 轮新增）**：范围记录节点值用最小 `PartRecord`（只有 `metadata_version`）；收尾批次字节上限取客户端 `max_request_size` 的一半；`ReduceBlockingPartsTask` 类名和批算法；空分区清理用 `parts/<p>` 的 `stat.mtime` 计时。这些都照设计稿已有推断。

## 三、测试和结果（北京时间 2026-12-17）

新 `test/step7-partition/step7_test.sh`（2 台，端口 9601/9602），接进 `run_all.sh` 第 6 步之后。29 项：
- DROP PARTITION：写了删除范围，两台都看不到这个分区，范围被后台收尾删掉，`SharedMergeTreeHandleBlockingParts` 有计数。
- TRUNCATE：有 N=0 空分区，一次 multi，之后没有块号锁残留。
- DROP PART：单分片不写假范围，记录和散列一起删。
- DETACH PARTITION：分片硬链接到 `detached/`，数据不丢。
- FORGET PARTITION：等本地分片清空后删 `parts/<p>`、`block_numbers/<p>`；有分片时报 `CANNOT_FORGET_PARTITION`。
- 停收尾后用同一去重令牌能再写（写范围前同步清散列）。
- 范围里有不放的锁：`lock_acquire_timeout` 超时报 `TIMEOUT_EXCEEDED`，不写范围；锁没了就成功。
- FREEZE：照基类。s1 无 WITH NAME 建 `shadow/1`；s2 无 WITH NAME 撞共享的 `shadow/1` 报 EXISTS 且不覆写；UNFREEZE 后表仍能读（工作集不受影响）。

自测中改过的代码错误：
- 分区实例的 czxid 一开始取 `parts/<p>`，改成 `block_numbers/<p>`（设计 5.6）。首次建分区时两个节点同一笔建、czxid 相同，测试没暴露，但语义错了。
- 等在途锁的超时一开始从表上下文读（默认 120 秒），改成从查询上下文读，`ALTER ... SETTINGS lock_acquire_timeout = 1` 才生效。
- MOVE 第 1 版从来源表拿新块号，应从目标表拿；测试报 `alter_partition_version` 不存在时抓出。
- ATTACH 第 1 版没先建目标目录，报“父目录不存在”；已补。

**第 2 轮补齐**（协调方要求）：
- `attachPartition`（ATTACH PARTITION / ATTACH PART）：从 `detached/` 取目录，一个盘事务里硬链接到新名、删掉 `detached/` 入口、发布记录、删锁、`Set alter_partition_version`。
- `replacePartitionFrom`（REPLACE … FROM 和 ATTACH … FROM 两个入口）：同盘检查；来源为空默认报 `BAD_ARGUMENTS`，`allow_replace_partition_from_empty_source = 1` 才放行；目标分区为空（N = 0）时不写范围，只加新分片；来源记录 czxid、版本随盘事务核对。
- `movePartitionToTable`：拿来源分界号 N，只搬块号 ≤ N-1 的分片；一个盘事务里两张表的记录、来源范围、两边 `alter_partition_version`、锁一起提交。
- Packed 分片三个命令都拒绝（`storage_type == Packed`），没做整包克隆。

**新增测试**（`step7_test.sh` 从 29 项到 51 项）：
- 第 9 节 ATTACH PARTITION：DETACH 后再 ATTACH，两台行数回来，`detached/` 里不留目录。
- 第 10 节 MOVE PARTITION TO TABLE：来源分区清空，目标表两台都拿到行。
- 第 11 节 REPLACE PARTITION FROM：目标被替换、来源不变；来源为空报错；加设置后放行。
- 第 12 节 ATTACH PARTITION FROM：目标拿到行，来源不变。
- 第 13 节断线：范围里放一把不放的锁，DROP PARTITION 在等锁时冻结并杀掉 Keeper。命令报错退出，没写半个范围；Keeper 重启后两台恢复、行数不变；删锁后 DROP 成功。
  - **注意**：这是“提交前断线”，不是“提交回包丢失”。结果未知的重发判定没实现（见第二节第 4 点），也就没有对应测试。

**没做、如实写**：
- 结果未知重发判定（栅栏后读、按原 N 重发）没实现，也没测。
- 两台同时 ATTACH 同一 `detached/` 目录（02443 场景）没测。按设计应由同一盘事务里删 `detached/` 入口挡住第二个，代码是这样写的，但没验证。
- `detached/` 命名冲突（DETACH 时目标名已存在）没有专门处理，照盘层“目标已存在报错”走，没测。
- MOVE、REPLACE 与并发写入“不丢已返回成功的写入”没加专门测试；代码只搬 ≤ N-1，N 之后的新写入留在来源表。
- 目录碰撞（目标块号对应的旧目录还在）没专门处理。
- Packed 分片只是拒绝，没做整包克隆。
- 空分区自动清理（86400 秒）和旧变更隔离依赖第 8 步的变更条目，留到第 8 步。

**时间更正**：前一版第三节写的“约 18:03–18:32 北京”是换算错了（多加了 1 小时）。构建机是 CET，北京 = CET + 7 小时；本机 WSL 是 UTC-8，北京 = 本机 + 16 小时。下面一律用北京时间。

测试结果（北京时间 2026-12-17）：
- 第一版（29 项）：`step7_test.sh` 约 17:03–17:05 全过；全量约 17:06–17:26，第 3–7 步和 fix1 全过；第 2 步那轮因我留下的孤儿脚本污染失败 31 项，约 17:29–17:32 单独重跑 112 项全过。
- 补齐后（51 项）：`step7_test.sh` 约 17:49–17:50 全过。
- 补齐后全量重跑（约 17:50–18:07，同一个二进制，源码 md5 和构建机一致，二进制 10:47 CET 编译、晚于 10:46 CET 的同步）：第 2–6 步 112、39、72、58、48 全过；第 7 步 51 全过；fix1 32/33，失败 1 项“s2 advances while writing”（写入期间 s2 行数 44、54、54，没有一直涨）。

**fix1 那 1 项失败的原因：S3 读超时，不是第 7 步代码。**
- 单独重跑 fix1 三次（北京时间约 18:26–18:29、18:31–18:35、18:37–18:40）。第 1 次重现了（s2 行数 12、12、12），第 2、3 次全过（46、79、114 和 47、83、118）。
- 第 1 次的 s2 日志：s2 的拉取线程池只有 1 个线程（这个测试有意设的）。线程在读 S3 对象时报 `SSL_read timed out`，卡住约 19 秒后重试，期间所有新分片都装不上。这一次 s2 共 11 次这样的超时；第 2、3 次都是 0 次。
- 例子：18:27:30 拉取线程读 `lsu/nlpv…` 超时，到 18:27:49 才装下一个分片；行数正好卡在这段时间里。
- 这一项检查的是“写入期间 s2 行数一直在涨”，S3 卡 19 秒就会失败，属于环境抖动。18:07 那轮失败时的日志已被后面的重跑覆盖，它也是 S3 超时属于【推断】。
- 代码没改。

## 四、第 1 轮代码外审处理（北京时间 2026-12-17）

依据 `docs/review-openai-step7-code-1.md`、`docs/review-agy-step7-code-1.md`（都不放行）。agy 审的是 18:58 的半成品；下面每条按 19:22 的代码写。

### openai

| 条 | 处理 |
|---|---|
| M1 结果未知 | 已改。7 个命令共用 `commitCommand`。回包丢失后用栅栏后的主会话判定：任一原锁仍是原实例（czxid、owner），或任一带版本设置的节点（`alter_partition_version`，MOVE 两张表）没变 → 没提交；没提交且锁全在 → 用原块号、当前会话同一请求重发；锁没了 → `ABORTED`。否则，同一 `block_numbers/<p>` 实例里本命令建的记录（范围、新分片）都在 → 已提交。其余 → `UNKNOWN_STATUS_OF_TRANSACTION`，不撤、不拿新快照重做。TRUNCATE 对全部原锁整体判断。 |
| M2 源不在本机 | 已改。REPLACE、ATTACH FROM、MOVE、DETACH PARTITION、DETACH PART 都从共享树元数据读源目录（先刷新本机该子树的缓存），同一盘事务里硬链接。理由：共享存储的数据本来就在共享树，任何副本执行结果一样，不必先装载。 |
| M3 收尾删意图 | 已改（按 agy L4 再改了一次）：收尾删意图走单独的路径，一个 multi 核范围记录实例 + 意图实例（czxid、版本）后删意图；冲突就重读，不提前退出；不进本副本的重试队列，不触发合并选择。来源记录被范围覆盖，下一批连锁一起删。迟到的 worker 提交时意图版本对不上只会失败；它的释放核实例，不会解锁或删新实例。 |

### agy

| 条 | 处理 |
|---|---|
| L1 会话检查、重发会话 | 已改。无盘事务的 multi 传 `check_session_valid = true`；重发每次取表的当前会话。 |
| L2 锁泄漏、多节点判定、核锁 | 已改。不再有 `keep_locks`：判成 UNKNOWN 时本命令的锁一定都已不在（否则会判成没提交），持有者析构删锁对已提交、没提交都安全。重发到上限按“没提交”报 `ABORTED`，锁正常释放。多个带版本节点“任一未变”即没提交。每个删锁前同笔 `CheckStat(锁, czxid, owner)`；目标表 `block_numbers/<p>` 实例同笔核对（ATTACH、ATTACH FROM、REPLACE、MOVE 目标）。TRUNCATE 全是 N = 0 时直接释放锁返回。 |
| L3 收尾死循环、小范围进 outdated、无退出 | 已改。重写 `reduceRange`：先删意图、再分批删分片记录（只有分片写 `outdated_parts`）、最后删范围并连带删被它覆盖的小范围；没东西可删但还有块号 ≤ N-1 的提交中锁时直接返回等下一轮（不空发 Set）；`block_numbers/<p>` 不在就返回；每轮查关停，后台在范围之间查 STOP；最多 10000 轮。收尾删范围前补清去重散列（共用分批的 `clearDeduplicationHashes`）。 |
| L4 releaseIntention 错配 | 已改，见 openai M3。 |
| L5 删除范围复活 | 已改。`readSourceParts` 先收集分区内未收尾的删除范围，剔除被覆盖的记录；DROP/DETACH PART 目标被范围覆盖时报“不存在”。 |
| L6 缓存 | 已改。硬链接前对源目录 `updateCache(recursive)`（照 `loadSharedPartObject`），并确认目录存在且非空。 |
| L7 共享 ID | 已改。`path_on_disk` 存的时候去掉末尾斜杠，`getTableSharedID()` 取 UUID 段；读写都在单独的互斥锁下（`getSharedPathOnDisk()`）。 |
| L8 只读、结构、表锁、metadata_version | 已改。7 个命令入口查只读（跨表命令两张表都查）；REPLACE/MOVE 两张表 `lockForShare` 并调官方 `checkStructureAndGetMergeTreeData()`；新分片记录写目标表当前的 metadata_version（RMT 克隆时写目标表的）。 |
| L9 散列 | 已改。MOVE 清来源范围散列；`clearDeduplicationHashes` 按 100 个一批读、一批删；DROP PART 的散列删除和记录删除同一 multi；记录一次 `tryGet` 读值和 stat。 |
| L10 边界 | 已改。ATTACH FROM 空源什么都不做（只有 REPLACE 受设置限制）；ATTACH PART 目录不存在报 `NO_SUCH_DATA_PART`；ATTACH 只对冲突类错误重试，其它错误和重试耗尽都抛出；DETACH PARTITION 遇 `ZNONODE` 重读；FORGET 在 `block_numbers/<p>` 不在时报 `CANNOT_FORGET_PARTITION`。 |
| L11 旧快照驱逐新实例本地提交 | 已改。删除范围只在“本地提交的分区实例 czxid ≤ 这个状态的分区 czxid”时才压过本地提交保护。 |
| L12 提交后同步 | 已改。提交后调两段同步 `updateFromKeeper(force)` 并触发后台；同步失败只记日志，不把已提交报成失败。跨表三个命令按官方设置 `shared_merge_tree_sync_parts_on_partition_operations` 决定是否同步（O1）。 |
| S1 计时 | 已改，计时包住 `switchSharedParts`。 |
| S2 TOO_MANY_PARTS 计数 | 已改，剔除被未收尾范围覆盖的记录。 |
| S3 写入冲突散列 | 没改：写入路径的改动放第 8 步一起审。 |
| S4 接管、协调者跳过范围内意图 | 没改：只是少做无用功，正确性靠收尾删意图保证。 |
| S5 等锁时分区消失 | 已改，报 `ABORTED`。 |
| S6 TRUNCATE 表锁 | 已改，入口释放（照 RMT）。 |
| S7 `dropPartNoWaitNoThrow` | 已改，调 `dropPart`、异常记日志（照 RMT）。 |
| S8 detached 覆盖去重与校验 | 没改：照 RMT 要先装载 detached 分片校验，改动较大，列为待做。 |
| O1 官方同步设置 | 已改，见 L12。 |
| O2 结构校验、同盘 | 已改：`checkStructureAndGetMergeTreeData()`；同盘按元数据盘的 Keeper 名和路径判断，不按盘名。 |
| O3 空源设置只管 REPLACE | 已改。 |
| O4 PARTITION ALL | 已改：DROP/DETACH/ATTACH PARTITION ALL 和 ATTACH PARTITION ALL FROM 按分区逐个做；REPLACE/MOVE ALL 由基类拒绝。 |
| O5 错误码 | 已改，被意图锁住报 `PART_IS_TEMPORARILY_LOCKED`。 |
| OS1 重试事件 | 已改，冲突重试计 `SharedMergeTreePartitionOperationRetries`。 |
| OS2 故障点 | `smt_clone_partition_pause_before_commit` 已接在 REPLACE/ATTACH FROM/MOVE 提交前；`smt_detach_part_replica_set_change_before_commit` 没接（含义没有痕迹）。 |
| OS3 ATTACH 用 moveDirectory | 已改。ATTACH 在一个盘事务里 `moveDirectory`，Packed 分片也能 ATTACH。 |
| OS4 旧版锁 | 没改：26.8 只有现代锁。 |

故障注入用官方故障点 `smt_commit_write_zk_fail_before_op` / `_after_op`（写入提交在用，这里同样套在分区命令提交上）【推断】；返回码 `UNKNOWN_STATUS_OF_TRANSACTION` 是选的已有错误码【推断】。

### 新测试（`step7_test.sh` 第 14–28 节，现在共 102 项）

- 14 结果未知三条路径：提交前丢回包 → 判没提交、重发成功；提交后丢回包（停收尾让范围留着）→ 判已提交、只生效一次；DROP PART 提交后丢回包 → UNKNOWN，分片确实已删、没撤。
- 15 s2 没装载来源分片时在 s2 上执行 REPLACE 和 MOVE：两台都读到目标行。
- 16 两台同时 ATTACH 同一 `detached/`（02443）：行数只算一次、3 个分片、`detached/` 被消费，输家不报错。
- 17 DETACH 到同名：第二个是 `all_0_0_0_try1`。
- 18 MOVE 时另一台连续写 60 次：全部返回成功，来源加目标 80 行、合计和正确。
- 19 目标块号的旧目录还在：MOVE 换了块号（这次旧目录确实还在）。
- 20 两台同时 FREEZE WITH NAME：见下面的缺陷。
- 21 未收尾的删除范围下 MOVE 只搬新分片，旧分片不复活。
- 22 范围里有不放的锁时 FORGET 在 30 秒内报 `CANNOT_FORGET_PARTITION`，不卡死。
- 23 DETACH/ATTACH/ATTACH FROM/DROP PARTITION ALL；REPLACE PARTITION ALL 被拒。
- 24 ATTACH FROM 空源无操作；ATTACH PART 缺目录报错；空表 TRUNCATE。
- 25 结构不同的 MOVE/REPLACE 被拒。
- 26 MOVE 后同一令牌在来源表能再写。
- 27 被合并锁住的分片 DROP PART 报 `PART_IS_TEMPORARILY_LOCKED`。
- 28 只读副本拒绝 DROP PARTITION（`TABLE_IS_READ_ONLY`）。

单独跑 `step7_test.sh`（北京约 19:23–19:26）：102 项过 100 项，失败 2 项都是下面这个缺陷（第 20 节两台同时 FREEZE 一项，和依赖它的一项）。

**缺陷（没修，等你定）**：两台同时对同一张表 `FREEZE WITH NAME`，后提交的一台报 `Bad version`。原因在盘层：一个文件第一次被硬链接时，`createHardLink` 用带版本的 Set 把它的记录改成链接记录；两台同时第一次链接同一个文件，后提交的版本冲突。普通盘操作的 `commit()` 不重试，直接失败。本地盘上两个硬链接互不影响，所以基类 FREEZE 没有重试。建议：在盘层 `MetadataStorageFromKeeperTransaction` 记下操作，普通提交（不带附加请求）遇到版本冲突时重新读、重放、再提交，最多几次。这是盘层改动，改完要重跑第 1 步。可以吗？

**没做的**：S3、S4、S8、OS2 的 `smt_detach_part_replica_set_change_before_commit`、OS4（理由见表）；空分区自动清理留第 8 步。

全量重跑（同一个最终二进制，北京时间约 19:26–19:43）：第 2–6 步 112、39、72、58、48 全过；第 7 步 102 项过 100 项，失败的 2 项就是上面的并发 FREEZE 缺陷；fix1 33 全过。各步日志 LOGICAL_ERROR 0 次，没有崩溃，服务器已停。第 1 步没跑：这一轮没碰盘层。

（改 agy 意见之前，同一组测试在 19:03–19:20 也跑过一遍：第 2–6 步和 fix1 全过，第 7 步 83 项过 82 项，失败的也是这个 FREEZE。）

## 五、第 2 轮代码外审处理（北京时间 2026-12-17，openai 与 agy 各 5 条一致）

依据 `docs/review-agy-step7-code-2.md`、`docs/review-openai-step7-code-2.md`。M1–M5 已全部改掉；openai 的 S1–S4 建议照“合理就做”处理，见末表。

### M1 盘层提交遇 ZBADVERSION 重试（并发 FREEZE WITH NAME 缺陷）

在私有盘层 `MetadataStorageFromKeeperTransaction` 里做，没改官方 `DiskObjectStorageTransaction.cpp`。

- **操作日志**：每个改状态的方法开头记一条 lambda（参数按值），`replaying` 标志位抑制重放时重复记录。覆盖的方法：`createMetadataFile`（`objects` 按值，是已上传的 blob，对象键不回生成）、`writeInlineDataToFile`、`setReadOnly`、`setLastModified`、`unlinkFile`、`createDirectory`、`createDirectoryRecursive`、`removeDirectory`、`removeRecursive`（谓词按值拷贝）、`createHardLink`、`moveFile`、`moveDirectory`、`replaceFile`、`incrementBlobRefCount`、`decrementBlobRefCount`、`submitBlobForRemoval`。
- **重放**：清空 `nodes`、`objects_to_remove`、`refcount_changes`、`has_new_objects`、缓存的 `zookeeper`，再按原顺序重跑日志，对当前 Keeper 状态重建全部 staged 状态（链接 id 在本次重放内重新生成、自洽）。
- **边界**：只对 `NoCommitOptions`（不带 `additional_requests`）且 multi 明确返回 `ZBADVERSION` 才重试；`ZNODEEXISTS`、`ZNONODE`、硬件错误都照原路径。带 `additional_requests` 的 `commit` 和 `tryCommit` 完全不进重试。
- **事务证明**：每轮 `has_new_objects` 时生成新 `transaction_id`；`ZBADVERSION` 那轮 multi 没执行、没建证明，立即 `finishTransaction(false)`；重放后用新 id 重发。某轮先 `ZBADVERSION` 再遇硬件错误，只等新事务的证明节点，旧 id 不带未决标记。
- **有界**：最多 10 次，`sleepForMilliseconds(5 + thread_local_rng() % 46)`；耗尽照普通错误抛 `ZBADVERSION`。

### M2 ATTACH PARTITION ALL 过滤

`detached/` 目录改用官方 `DetachedPartInfo::parseDetachedPartName(getSharedDisk(), name, format_version)`，只挂 `valid_name && prefix.empty() && !has_try_suffix` 的；`broken_*`/`ignored_*`/`deleting_*`/`attaching_*` 前缀和 `_tryN` 残留不再当成分区挂进表。

### M3 commitCommand 会话与锁释放

- 重发（attempt > 0）改用 `storage.getZooKeeperAfterFence()`（主会话），不再复用可能已被 finalize 的 `current_zookeeper`；盘事务的 staged 状态在栅栏前已读完、由 multi 自己核，重发仍有效。
- 判 UNKNOWN 或 ABORTED 前，先对锁持有者 `assumeUnlocked()`（析构不再按路径盲删），再逐个 `releaseBlockNumberLock(path, czxid, owner)`（按实例条件删，后台兜底，不误删 FORGET 重建后的新 block-0）。

### M4 reduceRange 删范围读序

按设计 5.6 第 3 条：先读 `block_numbers/<p>` 确认无 ≤ max_block 的锁，**再**读一次 `parts/<p>` 确认没有仍被范围覆盖的记录或意图（出现就返回等下一轮）；小范围仍随本范围一起删。提交是原子的（记录出现和锁删除同一个 multi），先锁后分的顺序堵住迟到写入复活。

### M5 只读与源表守卫

- `dropPartition()` 入口先 `assertWritable(*this)`，再 `allPartitions()`（只读时不再 `NO_ZOOKEEPER`、0 分区表也报只读）。
- `replacePartitionFrom()` 校验 `source->getSharedPathOnDisk()` 非空（未初始化报 `TABLE_IS_READ_ONLY`）。

### openai S1–S4 建议

| 条 | 处理 |
|---|---|
| S1 reduceRange exists/stat 分批 | 没改：只影响超大分区收尾性能，正确性不受影响；`exists(all_paths)` 一批发可能超 `max_request_size`，列待做，配合大规模分区测试一起做。 |
| S2 DETACH 并发撞 `detached/` 名重试 `ZNODEEXISTS` | 已改：DROP/DETACH PARTITION 和 DROP/DETACH PART 在 `detach` 时把 `ZNODEEXISTS` 也当冲突重读重选名字。 |
| S3 先核 hardlink 再清散列 | 已改：REPLACE/MOVE 的 `clearDeduplicationHashes` 移到 `hardlinkPart` 建盘事务之后（被拒的命令不再先清散列）。 |
| S4 FORGET 并发 `ZNONODE` 报 `CANNOT_FORGET_PARTITION` | 已改（本就如此）：`tryGetChildren(parts/<p>)` 非 `ZOK` 已抛 `CANNOT_FORGET_PARTITION`。 |

### 新测试

- `step1-disk/disk_test.sh`：两台并发 `FREEZE WITH NAME`（单机两个后台命令，同一个 wide 表）两个快照都在、命令不报错——直接命中 M1 的 `setReadOnly`/`createHardLink` CAS 冲突。
- `step7_test.sh` 第 28 节加 DROP PARTITION ALL 只读拒绝；新增第 29 节：`detached/` 里手工造 `broken_*`/`ignored_*`/`deleting_*`/`_try1` 目录，`ATTACH PARTITION ALL` 只挂回普通分片、前缀目录不消费、不造脏分区。

### 全量重跑结果（builder，北京约 20:47–21:04）

第 1 步全套（delay0、disk、sessmoved、review1、stateless 158）：

- `delay0_test.sh` 2/2；`disk_test.sh` 33/33（含新增的并发 FREEZE 竞争 2 项）；`sessmoved_test.sh` 6/6；`review1_test.sh` 23/23；`stateless2.sh` 158 个里两边都过 155 个、只在 Keeper 盘失败的 0 个。
- 中间发现：第 1 步测试脚本在 builder 上是旧版（`_transactions/<ServerUUID>` 没带 `/smt_disk`，是 `acdfc48af` 加了盘名分量后没同步脚本），导致 sessmoved 和 review1 出现假失败。同步本地脚本后 sessmoved 6/6、review1 单独重跑 23/23。review1 在“sessmoved 之后接着跑”的组合里有一项“nothing enqueued”偶发（后台死对象队列在两次取值之间被 BlobKiller 清掉一个批，预期 5 实际 4），单独重跑 23/23，属既有时序波动，非本次改动。

第 2–7 步 + fix1（同一最终二进制）：

- 第 2 步 112/112，第 3 步 39/39（全量跑里“after PULL: not read yet”一项偶发 3→4，是 PULL 与并发分片抓取的时序竞态，单独重跑 39/39），第 4 步 72/72，第 5 步 58/58，第 6 步 48/48，第 7 步 **105/105**（旧 102 项全过，含两台并发 FREEZE WITH NAME，另加 3 项新回归），fix1 33/33。
- 各步日志 LOGICAL_ERROR 0 次，没有崩溃，服务器已停。

### 没做完 / 待定

- **M1 的“先 ZBADVERSION 再硬件错误”证明与对象保留测试没加**：要确定性触发“盘提交先遇 ZBADVERSION、再遇硬件错误”的序列，需要一个新故障点强制 Keeper 盘提交第一次返回 ZBADVERSION；开源的 `FailPoint.cpp` 里没有这个语义（只有 `smt_insert_fake_hardware_error`、`disk_object_storage_fail_commit_metadata_transaction` 等，没有强制版本冲突的），官方没痕迹，自造语义违反“只用官方声明的名字”的规矩，所以先没加。该路径（每轮新 `transaction_id`、旧轮不建证明、硬件错误只等新事务证明）已由代码保证，并由 `freeze_test.sh`（SIGSTOP 会话中断 + 证明判定）和 `sessmoved_test.sh`（会话搬走 + 证明判定）间接覆盖。
- S1（reduceRange exists/stat 按 `keeper_multiread_batch_size` 和请求字节分批）没做：只影响超大分区收尾性能，列待做，配合大规模分区测试一起做。

### 第 3 轮（openai 1 处必须改 + agy 4 条小建议）

- **openai 必须改：`createDirectoryRecursive()` 日志去重**。原来自己记一次、内部又调会记日志的 `createDirectory()`（`createDirectoryRecursive("a/b")` + `createDirectory("a")` + `createDirectory("a/b")` 三条），重放不是原始操作序列。已改：只记递归操作本身，内部循环临时置 `replaying=true` 抑制 `recordOperation()`（异常和正常退出都恢复），重放时重跑这个循环。
- **agy 小建议**：① M1 退避 `sleepForMilliseconds(5 + rng % 46)` 挪到 `replayOperations()` 之前（先退避再重读，避免刚读到的版本变旧）；② 即上面的 `createDirectoryRecursive`；③ `ReduceBlockingPartsTask::reduceRange` 重读发现迟到记录/意图时当轮 `continue`（本调用内重读重删），不再 `return` 提前退出；④ `forgetPartition` 的 `tryMulti` 并发 `ZNONODE`（分区被另一副本先 FORGET）映射为 `CANNOT_FORGET_PARTITION`——第 2 轮报告里 S4“本就如此”的说法只覆盖了 `tryGetChildren` 的 `ZNONODE`，`tryMulti` 这条漏了，这里补上（第 2 轮 S4 表也应改成“部分，第 3 轮补 tryMulti 路径”）。
- 关于“首次提交 ZBADVERSION 后重放递归创建”的测试：造不出确定 ZBADVERSION。原因：FREEZE/插入建目录走 `disk->createDirectories`（`tryCommit` 循环，不进 `commit()` 重试），普通 `commit()` 里的 `createDirectoryRecursive` 只在带 external transaction 的路径出现，没有 SQL/disks-CLI 的确定性触发点；用两个 disks CLI 进程并发 `mkdir` 会撞同一个 Nil ServerUUID 的会话节点（`check_session_valid` 把会话检查失败当成 ZSESSIONMOVED），不是 CAS 冲突，试过、已撤掉。改用现有的并发竞争覆盖：`disk_test.sh` 的并发 FREEZE 直接命中 `setReadOnly`/`createHardLink` 的 CAS 冲突并走同一套 `replayOperations()`；`createDirectoryRecursive` 去重本身是结构性的（记一次、内部抑制），按 openai“造不出就用现有办法、写明”处理。

### 第 3 轮重跑结果（builder，北京约 21:35–22:48）

- 第 1 步：`delay0` 2/2，`disk` 33/33（并发 FREEZE 竞争在内），`freeze` 4/4，`sessmoved` 6/6，`review1` 23/23，`stateless` 158 个两边各过 155、只在 Keeper 盘失败的 0。
- 第 2–7 步 + fix1：112、39、72、58、48、**105**、33 全过；各步 LOGICAL_ERROR 0 次，没有崩溃，服务器已停。
- 中间一次 `delay0` 的 s1 启动失败是瞬时（重跑 2/2），一次并发 mkdir 试验失败是上面说的会话节点问题、已按 openai 指引改用现有并发竞争覆盖。

### 第 4 轮（agy 增量复审，1 处严重回归）

- `ReduceBlockingPartsTask.cpp` 第 3 轮的 `continue` 写在了内层 `for (child : children_after)` 循环里，命中迟到记录/意图后只跳过当前元素，落穿到删范围的多请求，破坏 M4 保护。已改：内层设 `has_covered` 标志并 `break`，出内层循环后 `if (has_covered) continue;`（继续外层当轮重读重删，不提前返回整轮）。
- 回归 `step7_test.sh` 第 30 节：范围内注入被覆盖的 `intention-0_0_1_1`，验证意图和分片先被收尾、范围最后才删、分区清空。第 7 步单独重跑 **108/108** 全过，LOGICAL_ERROR 0。
