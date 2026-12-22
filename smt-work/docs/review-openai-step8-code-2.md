# 第 8 步代码审查（二，2026-12-18）

审查范围：仅核对第 1 轮外审后的增量；对照第七节、openai 第 1 轮报告和 agy 第 1 轮报告。

## 结论：不放行

第 1 轮提出的 M1–M3 已基本修复，ReplicaSet、结果未知、连续 ALTER、写入转换和方式 B 的核心 CAS 也已补齐。当前仍有 1 项必须改：重启首次激活在结构追赶失败时仍继续装载分片，可能用旧结构读取新结构分片。

### 必须改

#### M1. 首次激活的结构追赶失败后仍继续加载分片

**位置**：`SharedMergeTreeRestartingThread.cpp:157–180`。

agy S4 指出的死锁理由成立：首次激活时 `DatabaseOrdinary::alterTable()` 会等待数据库启动，而数据库启动又等待激活线程，不能在首次激活路径直接同步调用结构替换。当前代码也确实在 `parts_loaded_once == false` 时由 PartsUpdater 后续追结构。

但当前实现的边界不安全：`tryStartup()` 捕获 `applyStructure()` 的**所有异常**后只记日志，继续 `register endpoint`、`activateReplica()`、`updateFromKeeper(true)` 并加载分片。若异常不是可预期的首次数据库启动等待，而是 Keeper 断线、结构解析失败、版本缺失或结构不兼容，副本就可能用旧 `InMemoryMetadata` 装载新 `metadata_version` 的分片，并在 `parts_loaded_once` 后对外可读。PartsUpdater 后续再修结构已经太晚，期间可能查询错误或执行错误转换。

建议只对已确认的首次启动等待路径延后；其它异常必须保持只读并让重启任务重试。更稳妥的结构是：首次激活先完成数据库启动所需的最小激活步骤，再由启动后的 PartsUpdater 追结构；在结构版本未追平前不要把副本标为可读、不要加载新分片。结构追赶失败时不能继续加载并吞异常。

## 已修复项核验

1. **metadata watch：通过。** `SharedMergeTreeMutations::updateImpl()` 现在先挂 `mutations` 和表 `metadata` watch，再读取条目；纯结构 ALTER 能唤醒副本。结构读取后复核 metadata stat，变化就重读。
2. **AltersSequence：通过。** `applyStructure()` 不再由 `update()` 隐式调用；按本地版本、未完成 ALTER 条目和条目内保存的 metadata/columns 逐版推进。完成状态与条目读取在同一状态锁内判断。
3. **带数据 ALTER 的发布：通过。** ALTER mutation 不再用当前表 metadata Check 卡死旧版本数据阶段，改用 mutation 条目版本和分区实例核对；普通合并仍保留结构版本 Check。
4. **变更谓词：通过。** `SharedMergeTreeMergePredicate` 已使用真实 mutation state；读取顺序为旧虚拟分片、committing blocks、最新 parts、再取 mutation view，符合官方 `DistributedMergePredicate` 的顺序要求。
5. **方式 B claim：通过。** coordinator filter 和 worker claim 都复核 mutation version、alter version、分区实例；claim multi 带条目、分区和来源记录的实例检查。未补的 KILL/旧 mutation 严格时序测试属于测试缺口，但现有逻辑边界已补。
6. **结果未知：通过。** `decideEntryCreated()` 不再使用本地 `finished_mutations_to_keep` 推断；扫描不确定、截断后最小序号无法证明未截断时返回 UNKNOWN，并保留不重发。操作 ID和会话栅栏仍在。
7. **写入转换：通过。** 按 ALTER 顺序执行 DROP/RENAME、保留列类型转换、最后补默认列；发现中间条目已截断且无法转换时显式报错，不静默写错数据。
8. **ReplicaSet：通过。** generation 防失效旧快照回写，`cached/changed` 同锁替换，`is_active` 改为并发异步 exists。强一致路径仍 fresh 读。

## 官方 Cloud/RMT 对齐

metadata watch、`ReplicatedMergeTreeAltersSequence`、真实 mutation predicate、RMT 的 KILL CAS、`metadata_version` 发布和 `isSMTReadonlySetting` 均已接续官方形态。唯一阻塞项是重启结构追赶失败后的错误降级：不能以“首次启动死锁”作为吞掉所有结构异常并继续加载的理由。

测试 `112/39/72/57/48/111/74/33` 全过，`LOGICAL_ERROR=0`，但没有覆盖结构追赶失败后继续加载的异常路径。因此不能放行。