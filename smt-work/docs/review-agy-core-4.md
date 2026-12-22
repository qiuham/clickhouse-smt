# SharedMergeTree 核心官方设计（第四稿）复审报告（agy）

审阅对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-smt-core-official-design.md`（第四稿，第 18 节为第 3 轮处理表）  
核对基线：`/home/ham/work-clickhouse-smt/ClickHouse-official`（`smt-official`，v26.8.65.19-lts）  
说明：只读审查，未改动任何仓库或既有文档。

---

## 一、必须改

### M1. 第 5.12 节 `DROP PART` 行遗留旧方案，与第 5.6 节及同表 `DETACH PART` 直接矛盾（L687 vs L561、L689）
- **问题**：第 5.6 节（L561）与第 5.12 节 `DETACH PART`（L689）均已按 O3-4 改为“**DROP PART、DETACH PART 不写假范围**；核对目标活跃、未被锁后直接删目标记录（进 outdated）并 `Set alter_partition_version`”。但第 5.12 节表格中的 `DROP PART` 一行（L687）漏改，仍写着“`拿该分区一个块号；删除范围正好覆盖这个分片`”。
- **改法**：将 L687 同步改为照第 5.6 节“DROP PART、DETACH PART 不写假范围”执行。

### M2. 第 4.5 节硬链接表 `n = 2` “把记录挪回剩下的路径 G”在现有结构下不可实现，且末行缺实例核对（L342–343）
- **问题**：
  1. 第 3.2 节（L204）定义的 `_blob_manager/links/<链接 ID>` 只存“记录 + 引用数 n”，**不存反向路径表**。删除路径 `F` 时只知道 `F` 和链接 ID `L`，无法获知另一条路径 `G` 在哪里（可能在 `detached/`、`shadow/` 或另一张表下），因此 L342 主方案“`Set(G, 记录)`、`Remove(links/L)`”无法实现。
  2. L343（删除最后一个指向 `L` 的路径，`n = 1 → 0`）只写了 `Remove(F)`、`Remove(links/L, 版本)`，漏了 `CheckStat(F, version, czxid)`、`CheckStat(links/L, version, czxid)` 及对象 `refcount` 检查（同表第 4 行普通文件删除有此检查）。
- **改法**：L342 直接定为括号中的方案——`n = 2` 删 `F` 时仅 `Set(links/L, n = 1)`（此时 `getHardlinkCount(G) = 1 - 1 = 0`，完全满足 `gtest_metadata_local_disk.cpp:92-132`），删除不可实现的“挪回 G”选项；L343 补齐 `CheckStat(F)`、`CheckStat(links/L)` 与 `refcount` 核对。

### M3. 第 5.7 节残留“变更条目存分区实例 czxid”旧写法，与第 5.12 节及第 14 节 #31 矛盾（L576、L600 vs L706）
- **问题**：第 5.12 节（L706）、第 14 节 #31 与第 15.3 节第 3 条已定案“**分区实例从现有 stat 推导，不另存实例号**：变更条目节点的 `czxid` 早于当前 `block_numbers/<p>` 的 `czxid` 就不作用于该分区”（数学上严格成立，因建变更时必已锁住当时的 `block_numbers/<p>`，故建条目时必有 `M.czxid > old_p.czxid`，而重建后必有 `new_p.czxid > M.czxid`）。但第 5.7 节 L576 仍写“`每分区块号（带分区实例：block_numbers/<p> 的 czxid）`”、L600 仍写“`只用于条目要作用的那个分区实例（czxid 相同）`”。
- **改法**：将 L576 删去括号内旧写法，L600 改为按第 5.12 节“变更条目 `czxid` 不早于当前 `block_numbers/<p>` 的 `czxid`”表述。

---

## 二、建议

### S1. 第 4.3 节第 3、4 条 `_transactions` 的两处内部衔接微调（L307、L310）
（不影响三家确认的核心方向，见第四节详细说明）：
1. **避免长断网恢复后无谓挂死（L307）**：第 4 条已保证其它服务器绝不清本机记录、本机绝不清当前进程仍在判定的记录；因此本机在途 `commit()` 即使因 Keeper 抖动超过 `2 × 会话超时`（如 70 秒）后才重连成功，只要 `initSession()` 栅栏完成且读到记录不存在，该记录也不可能已被清理，仍可安全断定未提交并抛出让 D `undo()`——不应走 L307 跳入第 5 条无限挂起到关机。仅在无法读到确定结果（Keeper 不可用/读错）时才进入第 5 条等待。
2. **避免启动被年龄下限阻塞（L310）**：第 4 条同时要求“年龄超过 `max(old_transactions_delay_sec, 2 × 会话超时)`”与“启动完成 `initSession` 后、放行新提交前清掉前一进程记录”。建议明写：启动时仅记录/区分前一进程留下的旧记录（或 `sv < startup_sv`），不阻塞放行新提交，由后台清理在满足年龄下限后异步删除（或因前一进程已死、`sv` 已过期，启动清理前一进程记录可不受年龄下限约束，二选一写明即可）。

### S2. 第 5.12 节表格 3 处新旧写法对齐（L686、L690、L691）
1. `TRUNCATE`（L686）补上 `Check/Set alter_partition_version`，与第 5.6 节分区命令互斥规则一致。
2. `DROP DETACHED`（L691）仍写“对象按引用计数处理”，建议改为“按第 4.5 节链接记录 / `refcount` 处理”。
3. `ATTACH PARTITION/PART`（L690）写“把目录改名进表目录”，与前两行 L688“Keeper 不能原子改名整棵有子节点的目录”字面相冲，建议括号注明为“在同一盘事务 multi 内重建目标目录及子文件节点并删 `detached/` 原节点，受单次 multi 上限约束”。

### S3. 1 处跨节引用小错（L357）
- 第 4.6 节 L357 仍写“`按 3.2 的锁规则同一 multi 删锁和批节点`”，实际规则在第 **3.1** 节（L189）。

---

## 三、无问题（含第 3 轮 M1–M3 及未采纳项复核）

| 第 3 轮项 | 复核结果 | 说明 |
|---|---|---|
| A3-M1（5.1 建表 multi 漏节点） | **已正确解决** | L367 已补齐 `virtual_parts`、`alter_partition_version`、`parts_update_leaders`、`merge_coordinator`；`mutation_ops` 改由条目自带操作 ID（避免同 multi 拿不到顺序节点名，`KeeperStorageImpl.cpp:318-331`），更合理 |
| A3-M2（`check_session_valid` 验证域与连接池） | **已正确解决** | L292–297 已明确带会话检查的提交统一用主会话 `Context::getZooKeeper()`，池化连接只读；真实超时/断线 `finalize` 换会话，故障注入走同会话顺序读 |
| A3-M3（`enable_outdated_parts_check = 0` 分歧） | **已正确解决** | L746 已按官方痕迹定为“未确认的不推进，已确认的照常删”，三家一致 |
| A3-S1–S5 | **已解决** | S1（改核 `block_numbers/<p>` czxid）、S2（明写直读 Keeper）、S3（原分区范围为唯一可见边界 + FORGET 清空补丁目录）、S4（BlobKiller 按批查关机信号）、S5（表格/编号/6.3 引用）均已落实（仅 4.6 留一处 S3 小引用错） |
| 未采纳：在开源 `DiskObjectStorageTransaction::commit` 的 `catch` 加 `canRollbackBlobs()` 挂钩 | **理由成立** | 需给公共接口 `IMetadataTransaction` 增方法、改公共提交逻辑，无官方痕迹依据，按规则不改开源公共行为，单列未做合理 |

其它第四稿新增内容（现代在途锁改等待 + `QUERY_WAS_CANCELLED`、`alter_partition_version` 分区命令互斥、假范围带 `mutation = MAX_BLOCK_NUMBER`、有未应用补丁拒绝 `DETACH/MOVE/REPLACE`、`metadata_version` 必写分片记录、发布旧结构分片核对 ALTER 条目、`outdated` 批用 `czxid`、容量表拆 `T_out`/`T_cond` 等）核对源码及测试均成立，无新问题。

---

## 四、三家确认：`_transactions` 证明记录与关机策略（第 4.3、15.3 节）

**结论：同意（附两处实现衔接微调，见 S1）。**

**理由**：
1. **归属与清理安全性成立**：`<盘>/_transactions/<ServerUUID>/<事务 ID>` 只由所属服务器清理，其它服务器绝不凭年龄误删本机在途证据；退役服务器留下的极少量节点代价可接受，且 `ServerUUID` 持久化身份已有 `ServerUUID.cpp:31-45` 支撑。
2. **关机策略更合理**：撤回我第 3 轮提的“短等后静默退出”是正确的——在不改 `DiskObjectStorageTransaction::commit()` 的前提下，静默返回对调用方等价于报成功，可能造成写入谎报成功；改为“既不报成功也不抛错，由服务器已有的 `shutdown_wait_unfinished`（默认 120 秒）到期后 `safeExit` 强退”（已核对 `programs/server/Server.cpp:3960-3997`），既不触发 `undo()` 删活对象、也不谎报成功，且 SMT 自身全部走 `tryCommit` 不受影响。
3. **两处小衔接建议一并顺手修掉（S1）**：① 既然第 4 条已保证本机在途记录不会被任何清理器删除，则 Keeper 长断网（> 2×会话超时）恢复并完成 `initSession()` 后，读不到记录仍可确定未提交，无需走 L307 跳入第 5 条挂死到关机；② 第 4 条启动清理前一进程记录时应避免阻塞新提交等待 `2×会话超时`（按 `sv < startup_sv` 交后台到龄删，或因旧进程已死启动即删）。
