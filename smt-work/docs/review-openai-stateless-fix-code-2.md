# stateless 修复第 2、3 批及第 1 批复核（第一轮，2026-12-19）

## 总体结论

**必须改。**

第 2、3 批主体代码和 7 处偏离处理总体合理，计划中大多数问题都有官方 RMT/公共 MergeTree 对照，测试也覆盖了大部分目标用例。第 1 批第二轮把 server-wide thread getter 改成 `shared_ptr`，解决了 agy 指出的引用悬空竞态，方向正确。

但当前发现一个明确的第 2 条逻辑漏洞：**带 `FINAL` 的同步 OPTIMIZE 仍然可能在 `alter_sync = 0` 时跳过 `parts_updater.updateFromKeeper(true)`，与计划声称的“OPTIMIZE 刷新视图”不一致；而且实现把非 FINAL 限定 10 次重试、FINAL 保留原有按 timeout 循环的行为，需明确这是有意的官方语义差异并补测试。** 此外，第 19 条“结果未知”并发场景未测、第 3 条把参考结果失败改登记为块号改写局限的判断需要在最终报告中保持边界，不是本轮代码阻塞。

## 一、第 1 批第二轮

### 1. `applyStructureVersion` 持锁通知

**放行。**

当前已把 `changed.notify_all()` 放入真正持有 `mutex` 的作用域，和 `waitForStructureChange` 的“持锁检查后等待”合同一致。第 1 轮指出的实现/注释不一致已解决。

### 2. server-wide thread 返回 `shared_ptr`

**放行。**

把 `Context::getPartsKillerThread()` 和 `getSnapshotCleanerThread()` 从返回引用改成 `std::shared_ptr`，并由 `StorageSharedMergeTree::startup()` 持有到首次激活和登记完成，解决了服务器 shutdown 期间移出并销毁线程后旧引用悬空的问题。

startup 当前顺序也合理：

- 最开始取并持有两个线程，停机后直接 `ABORTED`，没有启动表内线程；
- 首次激活等待期间服务器可停机，之后检查 `shutdown_called || shutdown_prepared_called`；
- 登记使用持有的 shared pointer；
- 登记后用 `registered_in_server_threads.exchange(false)` 处理与 shutdown 的交错注销。

实现阶段要继续核对 `registerTable` 在线程已停止时确实是安全空操作，以及 `unregisterSharedMergeTreeTable` 与 `registered_in_server_threads` 的并发只会发生一次。当前未发现新的确定性漏洞，不要求再造其它线程所有权协议。

### 3. agy 附带的四条建议

- **补丁分片版本检查**：**建议**。本轮目标不是补丁路径；若当前 `SharedMergeTreeSinkPatch`/补丁发布也会打 Keeper，组件名和版本检查应纳入后续补丁专项复核，不能因本批宽测过就视为无问题。
- **`tryGetChildren` 的 ZNONODE**：**建议**。对已被 DROP/清理的路径，应区分空集合和 Keeper 错误；具体调用点代码复核后补 ZNONODE 语义，避免后台线程把正常消失误报错误或把连接错误吞掉。
- **`~SharedMergeTreeSink` 组件名**：**放行/已处理**。第 1 批已经补了析构、cancel、意图释放等线程内组件名，宽测空组件为 0；后续全量仍需复核。
- **`restartReplica` 检查 `shutdown_prepared_called`**：**建议，应补。** 当前第 1 批的 `restartReplica` 只说明查询取消和 shutdown 退出；既然 `flushAndPrepareForShutdown` 早于 `shutdown_called` 并会停止重启线程，主动 RESTART 等待/重启路径应在进入或返回前同时检查 `shutdown_prepared_called`，否则停机窗口可能仍发起一次无意义的 restart。这个建议不改变本轮总体阻塞项，但应随第 7/9 条修正。

## 二、第 2 条：OPTIMIZE 刷新与重试

### 1. 非 FINAL 分支

**放行。**

非 FINAL 在同步 OPTIMIZE 路径先刷新视图，选不到合并时按原因重试；只对本次任务枚举的 `NotCommittedReason` 重选，不按错误码/字符串猜；两轮之间等待正在运行的本副本合并，检查 shutdown 和 query deadline。该方向接续 RMT 的拉取/重试思路。

### 2. 必须改：FINAL 与 `alter_sync = 0` 的刷新合同不清

计划要求“OPTIMIZE 刷新本副本视图”，但实现说明写明：刷新只在同步 OPTIMIZE（`alter_sync != 0`）时做，和原 FINAL 分支保持同一条件；`alter_sync = 0` 则仍可能刚写入后直接用旧视图选择。

这至少有两种可能：

- 如果官方语义确实规定异步 OPTIMIZE 不等待本地应用，则必须在计划/测试中明确这是照官方的返回合同，不能再把它描述成所有 OPTIMIZE 都先刷新；
- 如果本批目标是修复“刚写入后 OPTIMIZE 看不到本副本分片”，则 `alter_sync=0` 仍是同一漏洞，必须补刷新或明确异步路径不承诺该行为。

当前报告没有给出官方 RMT 对 `alter_sync=0` 下这条刷新条件的直接核对，也没有列该设置的测试。**因此该点是本轮必须改：补官方依据和 `alter_sync=0` 验证，决定是改代码还是登记明确语义差异。**

### 3. FINAL 重试次数

**建议。**

非 FINAL 最多 10 次、FINAL 保留原来按 `lock_acquire_timeout` 的等待循环，可能是有意保留 FINAL 的强语义，也避免把 FINAL 的等待从分钟级缩成 2 秒。但计划第 2 轮曾写“照 RMT 最多重试 10 次”，当前实现说明与计划文字存在差异。

应在报告中写清：FINAL 使用时间上限循环而非固定 10 次是有意的，且每轮都使用新选择/新意图并检查取消；否则按计划应统一改为 10 次。它目前更像计划/验收合同问题，不如 `alter_sync=0` 那样确定阻塞。

## 三、第 3 条 CHECK TABLE

**放行，附范围建议。**

实现照 RMT 接入 `getCheckTaskList`/`checkDataNext`，强引用分片、逐片检查、可重试错误透传、普通错误聚合、组件名、暂停故障点和停机检查，且明确不自造后台检查线程。这些都能接官方公共接口和已有 SMT 故障点。

测试中 `CHECK` 返回 1，但若部分参考失败来自普通 MergeTree 的块名（`all_1_1_0` vs SMT `all_0_0_0`），不能把这些测试简单称为 CHECK 逻辑已失败；应登记为 SharedEngineReplacer 参考输出/块号偏离。`04506` 被跳过也不能声称 retryable Keeper error 已实测，保留后续门禁即可。

后台 `SharedMergeTreePartCheckThread`、自动修复和 lost-forever 保护仍是后续线，当前没有自造替代实现。

## 四、第 5、11、12 条

### 第 5 条混合 ALTER 注释/设置

**放行。**

照 RMT 在 Keeper 写入前用 `metadata_copy` 保留本地 comment/settings，且补了两副本和重启验证。没有复制 `ScopedJemallocThreadArena` 属可接受的本地一致性选择：SMT 其它 metadata 更新路径也不使用它，当前没有证据表明必须引入该 arena。

### 第 11 条自动统计信息

**放行。**

在 `commands.apply` 前调用 `removeImplicitStatistics` 是官方 `MergeTreeData::checkAlterIsPossible` 的直接接续，改动最小。

### 第 12 条 mutation 视图同步

**放行，保持范围说明。**

建/杀 mutation 和 `SYSTEM SYNC REPLICA` 三种模式先刷新 mutations，接续 RMT 的 `updateMutations`。计划正确地没有把它扩大为 STOP MERGES 后台分配已完全对齐；两者必须在最终报告中分开。

## 五、第 9、18 条

**放行。**

主动 SYSTEM RESTART REPLICA 降为 Debug，后台会话丢失仍 Warning，符合两种路径的差异；副本不存在/UUID 不符时保持只读并 Warning，Keeper 连接错误仍抛 Error。没有发现把只读错误静默吞掉的问题。

补上 agy 建议的 `shutdown_prepared_called` 检查即可。

## 六、第 13a/b/c

### 13a

**放行。**

逐来源记录取本地分片，缺失强制刷新一次，仍缺失就 `ABORTED`，不再退回弱表级判据；有分片才调 `canReplacePartition`，接续 RMT 的粒度检查。调用在盘事务/发布前，失败不留半发布状态。

### 13b

**放行。**

目标表 `delayInsertOrThrowIfNeeded(..., true)` 有 RMT/MergeTree 直接依据，位置在发布前正确。

### 13c

**放行。**

照 RMT 的投影 + DEDUPLICATE 检查，THROW/IGNORE 分支保持官方行为。若当前实际代码把 IGNORE 一律拒绝，应在代码阶段修回；实现说明声称已照搬，需以 diff 核对。

## 七、第 14 条：同步 OPTIMIZE 中止重选

**建议，主体放行。**

`NotCommittedReason`、`AlreadyCovered`、NotCommitted 先判、刷新后重选、对象/意图每轮出作用域、Unknown 不重试、不把 `NOTHING_TO_MERGE` 当成“做过合并”，这些都满足上一轮要求，且测试 300 次 OPTIMIZE + INSERT/TRUNCATE 没有 ABORTED。

仍有两项实现边界建议在代码阶段核：

- `StructureChanged` 枚举只能来自本任务的明确出口，不能把其它结构异常泛化为可重试；
- FINAL 和非 FINAL 的选择/重试辅助函数应保持相同的 outcome 处理，但 FINAL 的时间上限要与第 2 条合同一致。

## 八、第 15 条 detached 版本

**放行，偏离计划可接受。**

- `CORRUPTED_DATA` 代替计划中的 `BAD_DATA_PART` 是合理的：官方没有 `BAD_DATA_PART`，而官方读取坏 `metadata_version.txt` 本来就是解析错误；不自造新错误码。
- DETACH 跳过源中的 `metadata_version.txt` 后再写 detached 版本，已经保证不改源分片的共享链接；目标不存在时再次 unlink 是空操作，不构成逻辑问题。
- ATTACH 只核现存 ALTER 条目的版本/czxid，撤回缺条目强制拒绝，符合第 3 轮定论；RESTORE 无该文件时回退表版本。
- `commitCommand` 增加失败下标输出参数是为区分 ALTER Check 失败和普通冲突，属于必要的公共私有 helper 扩展，不是自造第二套发布协议。

需要保留：非法版本内容报错后 detached 保留，DROP DETACHED 不被影响；旧 ALTER 记录已被清理是和 RMT 一样的已知边界。

## 九、第 16、17 条

### 第 16 条 part_log

**放行。**

`ProfileEventsScope`、计数快照、projection duration、失败记录先于 `noteFailure`，并用 `part_log_written` 避免重复写，直接接续 RMT/MergeTree。结果未知场景仍要确保只记录一次，不影响提交 outcome。

### 第 17 条系统表

**放行。**

空表也初始化 serialization hints；statistics cache 启动和 shutdown 生命周期照 RMT。没有发现将系统表字段逻辑移到私有替代实现的问题。

## 十、第 19 条 `parts_in_progress_names`

**放行，附测试建议。**

登记表按任务、源分片、源数据版本、目标变更版本维护，并按 `源版本 < 变更块号 ≤ 目标版本` 填充，接续 RMT。登记/注销使用 mutex，任务结束、cancel、析构路径只注销一次，基本满足计划不变式。

结果未知故障点未触发，双副本接管也未测；这不构成当前静态逻辑阻塞，但最终代码验收必须补：结果未知、接管、KILL 三条路径都不能残留登记。

## 十一、7 处偏离计划判断

1. **第 15 条 `CORRUPTED_DATA`**：可接受，优于自造不存在的 `BAD_DATA_PART`。
2. **DETACH 不先 unlink 目标文件**：可接受，因 hardlink 已跳过该文件，目标不存在；实现后核逐文件/blobs.list 两种格式。
3. **FINAL 重试保留时间上限而非 10 次**：建议明确合同并补测试；当前不直接判错误。
4. **刷新只在同步 OPTIMIZE**：**必须改计划/代码或登记明确官方语义**，因为它可能保留第 2 条刚写后不合并的原漏洞，尤其是 `alter_sync=0`。
5. **不复制 `ScopedJemallocThreadArena`**：可接受，属于与现有 SMT metadata 路径一致的最小实现。
6. **共用函数 `readSourceParts`/`commitCommand` 修改**：可接受，确有第 15 条需要；没有扩大官方文件改动。
7. **第 19 条在 prepare 最后一步登记**：可接受，只要 `mutatePartToTemporaryPart` 正是“真正开始执行”的边界，失败/取消之前没有对外报告 in-progress；代码阶段核异常路径。

## 十二、官方接续与自造判断

- OPTIMIZE 刷新/重试、RMT 来源版本推迟、`canReplacePartition`、目标反压、投影拒绝、metadata 注释/设置、part_log 计数、statistics cache、in-progress mutation，均有官方公共或 RMT 代码可照；当前没有发现另造同层机制。
- CHECK 查询接官方接口；后台检查线程明确登记后续，不以自造线程替代官方。
- detached 版本使用官方文件名/写法；`CORRUPTED_DATA` 采用现有错误码，不自造错误码。
- `parts_changing`、OPTIMIZE 同步任务重选和 SMT mutation in-progress 表仍是私有实现，但都已在计划中按推断/实现范围处理，未冒充官方私有代码。

## 最终裁定

- 第 1 批第二轮：`notify_all` 持锁修复放行；getter 改 `shared_ptr` 和 startup 复核放行；agy 的 shutdown 检查建议补。
- 第 2 条：**必须改**刷新合同，补 `alter_sync=0` 的官方语义核对和测试；FINAL 重试次数偏离需写清。
- 第 3、5、9、11、12、13a/b/c、15、16、17、18、19：放行（第 19 需补结果未知/接管测试作为验收项）。
- 第 14 条：建议，主体放行，代码阶段继续核 outcome/重试边界。
- 总体：**必须改**，唯一确定阻塞是第 2 条 `alter_sync=0` 仍可能跳过刷新、保留原漏洞。
