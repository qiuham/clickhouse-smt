# 第 8 步计划审查（一，2026-12-18）

范围：`docs/2026-12-18-step8-alter-mutation-report.md` 第一节；依据 `docs/2026-12-16-smt-core-official-design.md` 第 5.7 节及官方 RMT、MergeTree、DatabaseReplicated 源码。只读审查，未改代码。

## 结论

计划方向基本正确：变更状态单独成表级对象；顺序号、分区块号、KILL、旧 `metadata_version` 转换、发布时核对 `<table>/metadata`，都接上了 RMT 公开做法。协调方关于其它副本通过 `<table>/metadata` watch 应用 ALTER 的裁定可以采用，但必须把它写成“先挂 watch、再读完整 metadata/columns、按版本幂等应用、最后推进 replica metadata_version”的状态机。

当前有 4 项必须补清，另有 6 项建议。计划还不能直接进入代码。

## 一、必须改

### M1. ALTER 发布必须有明确的版本 CAS、统一 multi 和结果未知协议

- **位置**：计划第 3 节第 1 项、第 2 节第 2–3 项。
- **官方做法**：RMT 修改表元数据时以 Keeper `metadata` 版本作为 CAS，并把 `metadata`、`columns` 以及需要创建的 mutation 条目放在同一发布事务；RMT 的变更顺序由 `mutations` 版本 `Set` 加顺序节点保证（`StorageReplicatedMergeTree.cpp:7129、8558–8583`）。
- **计划做法**：写“带版本 Set metadata + Set columns”，但没有明确先读并保存两个节点的 `version/czxid`，也没有写清 ALTER 与只改元数据的结果未知凭证。
- **必须补**：每个发布 multi 明确 `Check(metadata, version+czxid)`、`Check(columns, version+czxid)`，再按旧版本 Set；元数据+变更必须同一 multi。结果未知要按本次 ALTER 的唯一操作 ID或 metadata 版本栅栏判定，不能只看版本已变化就认为是自己提交。若已提交，不能重发第二个结构版本或第二条 mutation。
- **严重度：必须改**。

### M2. metadata watch 应用必须防漏 watch、半套结构和回退版本

- **位置**：计划第 3 节第 2 项。
- **官方做法**：RMT 的元数据同步读取 `metadata`、`columns` 和副本 `metadata_version`，结构应用必须使用同一版本；`StorageReplicatedMergeTree.cpp:3963–4036、1238–1336` 显示版本比较、结构重建和本地版本推进不是只读一个节点。
- **计划做法**：其它副本 watch `<table>/metadata`，装好后写 `replicas/<r>/metadata_version`，但没有明确 watch 触发后的读序和失败恢复。
- **必须补**：始终先重新注册 watch，再读取 metadata/columns 及版本；若版本在读取中继续变化，丢弃本次快照重读；先在内存完成 `checkAlterIsPossible`/结构构造，再一次性替换本地 metadata，最后才 Set 本副本 `metadata_version`。版本小于当前本地版本必须忽略，不能回退；应用失败不能推进 `metadata_version`，要保留重试状态。否则会出现 metadata 与 columns 不配套，或 watch 只触发一次后永久漏 ALTER。
- **严重度：必须改**。

### M3. 变更完成、KILL、截断必须共用同一切点，不能只靠“读到当前记录”

- **位置**：计划第 5 节。
- **官方做法**：RMT 变更完成要同时检查提交中的块号锁、分区记录和未完成意图；KILL 会修改 mutation 条目版本，在途任务提交时 CAS 失败（`StorageReplicatedMergeTree.cpp:2322–2323、4657–4693`）。变更截断还受活跃副本 cutoff 和旧分片仍需转换约束（`MergeTreeSettings.cpp:1685–1691`）。
- **计划做法**：已写三类完成检查、KILL 带版本 Set、截断看 inactive/cutoff 和旧 metadata_version，但没有写清完成快照与截断 multi 的实例核对，也没有写 KILL 结果未知。
- **必须补**：完成判定必须保存并核对 `mutations` 条目 stat/version、分区 `block_numbers` 实例、相关意图及本次 mutation 版本；KILL 丢回包后按操作 ID和条目 `(czxid,version)` 判定，不能重发新 KILL。截断必须在同一轮重新读取完成状态，并对每个待删条目做版本 Check；任何冲突整轮重读。KILL 与完成/截断并发时，后者只能按最新 `is_killed` 和条目版本推进。
- **严重度：必须改**。

### M4. 旧分区实例和旧 metadata_version 的作用域要落到每个 mutation/part 判断

- **位置**：计划第 5 节第 2 项和第 5 节“截断”。
- **官方做法**：RMT 将数据版本、结构版本和 mutation 版本分开处理；分片自身 `metadata_version` 决定读时转换，不能用当前表版本替代（`ReplicatedMergeTreeQueue.cpp:2338–2366`）。SMT 设计第 5.7 节要求旧变更不作用于 DROP/FORGET 后的新 `block_numbers/<p>` 实例。
- **计划做法**：提出“条目 czxid 不晚于 block_numbers czxid 才作用”，方向对，但没有规定 mutation 条目创建时保存的每分区原实例、空分区/多分区条目的判断，以及 worker 选择和提交时的双重检查。
- **必须补**：每个受影响分区保存创建时的 `block_numbers/<p>` czxid；选择、执行、发布分别核当前实例仍是该实例或明确允许的更新实例。DROP/空分区重建后，旧 mutation 不得选择新块号；同一 mutation 跨多个分区必须逐分区判断，不能用表级一个 czxid。
- **严重度：必须改**。

## 二、建议

### S1. ReplicaSet 先定义“活跃、失联、已删除、副本 cutoff”语义

官方设置 `shared_merge_tree_replica_set_max_lifetime_seconds` 和 ReplicaSet 事件支持本步抽对象；但缓存只能用于候选集合，完成/KILL/截断的最终判断仍须带版本直读 Keeper。计划应写清缓存失效、表重启和 inactive cutoff，避免把缓存当完成凭证。

### S2. 变更执行应明确复用两种分配器的共同 predicate

RMT 选择 mutation 会检查 `mutation_version`、旧结构转换、覆盖范围和当前 part；方式 A、B 必须使用同一份 `SharedMergeTreeMergePredicate` 语义。不能让协调 worker 只检查本地 Active 就 claim mutation，也要拒绝被 drop range 覆盖或实例不匹配的来源。

### S3. ALTER 与写入/合并的冲突重做边界应写成状态机

发布时 `Check(metadata)` 是必要条件，但计划还要说明失败后的动作：写入按新 metadata 重做、合并/变更放弃旧意图并重新选择，已提交对象和块号锁如何释放。不能把 `ZBADVERSION` 统一当普通重试，否则会重复 mutation 或泄漏锁。

### S4. `IN PARTITION`、TTL 和轻量删除应分别走官方校验入口

`IN PARTITION` 先转换为分区 ID再写条目是合理推断；但必须在拿块号前完成，和 RMT 的命令解析保持一致。轻量删除应先检查 `supportsLightweightDelete()`、patch 版本和 `update_sequential_consistency`；TTL 修改应复用 `AlterCommands`/`MutationsInterpreter` 的 TTL 依赖分析，不能只按 `ttl` 意图名分流。单共享盘拒绝 `TO DISK/VOLUME` 前还要保留官方语义和明确错误码。

### S5. 本步暂按 1 处理 `=2/3` 必须显式告警且不伪装成已等待

协调方裁定可接受，但 `alter_sync/mutations_sync/lightweight_deletes_sync = 2/3` 不能返回“已等待全部副本”。日志和系统状态应明确“本步降级为本副本等待”；远端等待接口留第 10 步，不能让调用者误以为达到官方同步语义。

### S6. 测试应增加结果未知和顺序交叉

现有计划覆盖并发变更和 KILL，但还应明确：ALTER/建 mutation 丢回包后只出现一个操作 ID；KILL 与 worker 提交同时发生；mutation 条目已截断时丢回包必须保持未知不重发；DROP/FORGET 后旧 mutation 不作用新分区实例；watch 触发期间 metadata 与 columns 分两次变化时副本最终只应用成对版本。

## 三、计划末尾 7 个【推断】逐条判断

1. **条目文本格式和字段：接受推断。** `ReplicatedMergeTreeMutationEntry` 是直接官方依据；必须保持可向后兼容、字段版本化，不能把失败信息写入共享条目。
2. **按操作 ID判定结果未知：接受，但需 M1/M3 的栅栏。** 操作 ID能防重复创建；不能只 `list mutations`，必须先做会话栅栏并核条目实例/版本。条目已截断时只能报未知。
3. **其它副本通过 metadata watch 应用 ALTER：方向接受，具体流程不是已证实的官方 26.8 协议。** 设计和用户裁定允许采用，但必须按 M2 的 watch/read/apply/version 顺序实现；不要把 watch 当已应用凭证。
4. **条目与分区实例按 czxid 比较：接受为设计推断。** 但只能按每个分区的 `block_numbers/<p>` czxid，并在选择、执行、发布三处核对，见 M4。
5. **ALTER 条目截断看旧 metadata_version 分片：接受。** RMT 的分片结构版本转换证明必须保留；还要把 outdated/snapshot/备份仍可读的分片纳入保护，不能只看 Active。
6. **空分区清理挂在 ReduceBlockingPartsTask：暂接受方向。** 该任务掌握 drop range 收尾，但自动 FORGET 还要复用独立的空分区寿命、旧变更隔离和双节点实例 CAS；不能把它直接塞进范围收尾 multi。
7. **变更 2/3 远端等待放第 10 步：接受项目裁定，不是官方 26.8 直接证据。** 本步必须降级告警并测试；第 10 步要复用同一个远端等待接口，不再做第二套 mutation 等待协议。

## 四、官方对齐结论

推荐继续沿 RMT 的 `allocateBlockNumbersInAffectedPartitions`、`mutations` 顺序节点、`ReplicatedMergeTreeAltersSequence`、`executeMetadataAlter`、`MutationsInterpreter`、分片 `metadata_version` 和 KILL CAS 实现。SMT 私有对象只承载去掉复制日志后的共享状态，不要再造第二套 ALTER 语义。结论：**补完 M1–M4 后再进入代码实现**。
