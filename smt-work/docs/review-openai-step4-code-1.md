# 第 4 步合并方式 A 审查（2026-12-16）

## 必须改

### 1. 意图接管后缺来源会“放弃”但没有真正释放意图

`SharedMergeTreeMergeSelectingTask.cpp:504–529` 接管成功后，如果本机缺来源或来源未全部仍锁在该意图上，只写日志就离开；`ClaimedIntention` 的 `finished` 仍是默认 true（接管对象没有在 :505 后置为 false），析构不会调用 `releaseIntention`。这会留下意图和来源的 `locked_by`，且旧领取者已失活，后续选择把这些来源视为锁住，形成永久卡死。接管后无来源时必须显式放弃并释放仍属该意图的锁，或把 `finished=false` 后交给析构/待重试列表；不能只让下轮“重新选择”。

### 2. 结果未知时重试次数耗尽，仍可能把本地对象留在 PreActive/事务中

`SharedMergeTreeMergeMutateTask.cpp:262–287`：结果记录没有、意图仍原实例但 `attempt_number + 1 == MAX_COMMIT_ATTEMPTS` 时直接 `unregister()`、`part->is_temp=false` 并抛 `UNKNOWN_STATUS_OF_INSERT`。此时 `unregister()` 只撤本地工作集，盘事务对象仍需保留以防 multi 已发布；但 Task 对象随后析构、`ClaimedIntention` 被置 `finished=true`（:283），不会继续释放意图。若结果实际已发布但结果记录读取暂时失败，可能留下共享结果和本地临时对象的生命周期不一致；若未发布，旧意图/锁仍在。设计 4.2 要求判不出时保留对象并由后台继续判定或明确可恢复的待定状态，不能用固定 20 次后让执行任务和意图一起结束。超限应把 intention state 放入持久/后台待判集合，或保持 Claim 未完成并由选择任务重试；成功、未交、未知三种状态不能共用该退出。

### 3. 提交 multi 的 `outdated_parts` 记录与结果发布不是同一层的可回收安全边界

`SharedMergeTreeMergeMutateTask.cpp:205–231` 在同一 multi 中先删意图/源、Create 结果、Create `outdated_parts`，再 Check metadata、Set partition/virtual_parts。若 Keeper 事务成功但本地结果目录的 S3 事务在 `transaction.commit()` 之后失败，结果记录已经可见且源已删；代码 :337–343 仅撤本地工作集并触发 updater，没有把结果对象的归属交给后续 PartsKiller/BlobKiller 的安全链条。`PartRecord` 的 `merged_by` 只写意图 ID，不是可供第 5 步确认的提交尝试/结果未知证明；而设计 5.5/12.3 要求新结果、旧源回收和提交尝试保持可判定关系。至少应在本地盘事务已成功后才将 `merged_by/attempt` 的结果视为可见，或在已发布后本地失败路径明确留下可恢复的本地记录并禁止任何 undo；当前 catch 没有保护盘对象的提交生命周期。

## 建议

- 提交子请求数 `g + 2k + 9` 是正确的保守写法：Keeper `Remove` 只带 version，`czxid` 必须单独 `CheckStat`；不能用更少的单个 Remove 同时核两个字段。容量估算应改用该实际数量，避免仍按 `g+k+8` 低估。
- 旧 worker 被接管后报 `DIRECTORY_ALREADY_EXISTS` 是可接受的公开路径结果：本地改名先看到接管者已建的目录，数据未被覆盖；如果要统一成 `ABORTED`，应在执行任务边界转换，不在盘层伪造错误。
- 意图文本、outdated 批格式、析构故障点语义、领取上限、缺来源策略、加权挑分区都无明确官方私有实现痕迹；保留推断标记。副本代用 `is_active` czxid、5 块副本窗口和设置值有官方设置/接口旁证。

## 待定点意见

1. **g+k+8 vs g+2k+9**：选 `g+2k+9`，这是 `CheckStat(version, czxid)` 加带 version 的 Remove 的最小正确写法；不应为省请求删掉 czxid 安全校验。
2. **意图/过期批格式**：无官方字节格式痕迹，当前版本化逐行格式可接受，但第 5 步必须兼容或显式拒绝未知版本。
3. **析构故障点**：名字支持“故意不立即释放、交后台”，但不证明具体语义；当前必须保证析构放弃失败进入待重试而不丢状态。
4. **领取上限**：设置/线程池有旁证，按已领取加运行任务不超过执行池上限是合理的最简限制。
5. **接管后缺来源**：无官方明确处理痕迹；推荐释放仍属于该意图的锁，不能静默留下锁，见必须改 1。
6. **分区权重**：设置说明明确“weight is amount of data parts which can be merged”，本地可合并活跃分片数符合官方痕迹。
7. **旧领取者错误码**：无证据要求 `ABORTED`；`DIRECTORY_ALREADY_EXISTS` 是接管后不可覆盖目录的自然错误，可保留并在上层日志说明接管。

官方文件本步未改，新增文件和引擎改动均属于项目自有 Cloud 实现；选择顺序与 RMT `DistributedMergePredicate`、意图/锁版本核对及 `check_session_valid` 方向一致，但上述三项安全边界修复前不能放行。