# SMT Stateless 失败修复计划审查（第 3 轮）

- 审查对象：`/home/ham/work-clickhouse-smt/docs/2026-12-19-stateless-fix-plan.md`（第十一节“第 2 轮计划审查处理”及对应修改的第 4、8、14、15、19 条和第七节登记表）
- 审查范围：增量核查第 2 轮 M1–M4 收口情况与两家冲突处的定论（只读，未改代码）
- **总体结论：放行**（无新的必须改项，可按第九节分批进入实现与分批代码审查）

---

## 一、逻辑漏洞与边界复核（M1–M4 及第 4 条）

| 条目 | 第 2 轮问题 | 本轮修订核查 | 结论 |
|---|---|---|---|
| **第 4 条** | S2：登记服务器线程前再查 `shutdown_called` | 正文 `:99` 已补：在 `startup_event.tryWait` 返回后、`registerTable` 前再查一次 `shutdown_called`，已停机直接返回不登记 | **放行** |
| **第 8 条** | M2.1：`truncate` 扫 `parts/` 遇 `ZNONODE` 直接跳过导致去掉合并 `Check(metadata)` 后 O4-4 有竞态洞；M2.2：`mutations.changed` 丢唤醒与停机不唤醒；S1：`prepare` 规则覆盖普通变更 | 1. **O4-4 闭环成立（`:173-189, 201`）**：`truncate` 扫 `parts/` 见任一记录或意图 `ZNONODE` 即本轮推迟截断所有 ALTER 条目，且与去掉 `Check(metadata)` 原子合入；普通变更已按 openai 要求单列证明（同提交函数 + 变更意图挡截断 + 来源版本检查 + 条目版本核对）。<br>2. **CV 等待闭环成立（`:208-212`）**：`waitForStructureChange` 持 `mutations.mutex` 先查后等，`applyStructureVersion` 改持锁后 `notify_all()`，`flushAndPrepareForShutdown` / `partialShutdown` 调 `notifyShutdown()`；`getInMemoryMetadataPtr(..., false)` 无锁无锁序风险；200ms 短切片兜底失败/KILL/重连；超时消息改为“本次写入的这个分片没有提交”并核实 `SharedMergeTreeSink.cpp:938-942, 1057-1062`。<br>3. **S1 已采纳（`:200`）**：`prepare` 来源版本检查同时覆盖合并与普通变更，同步 `OPTIMIZE` 撞上归入第 14 条 `StructureChanged` | **放行** |
| **第 14 条** | M4.1：漏掉接管先提交在 `renameTo`（`DIRECTORY_ALREADY_EXISTS`）和 `addPartUnderFinalName`（`!added`）的两处确定未提交出口；M4.2：漏覆盖无 PARTITION 非 FINAL 分支（`:2294`） | 正文 `:377-389` 已完整补齐：四处确定未提交出口（`IntentionLost`、两处 `AlreadyCovered`、`StructureChanged`）均在发送前或整笔拒绝后且已撤对象；先定 `Outcome` 再看原因，`Unknown` 绝不重试；枚举仅挂在任务异常上；每轮结束释放旧 `ClaimedIntention`；`optimize()` 两条分支共用一个执行/重试辅助函数（含 10 轮上限、超时与关停） | **放行** |
| **第 15 条** | M1：新增“缺 ALTER 记录就 `BAD_DATA_PART`”误杀所有纯结构 ALTER（`ADD COLUMN` 等）；S3：ATTACH 用 `unlinkFile(if_exists=true, should_remove_objects=false)` | 正文 `:408-418` 已重写：撤销误杀规则；`metadata_version.txt` 存在时严格解析，非法或 `> 表版本` 报 `BAD_DATA_PART`（不静默回退），仅文件不存在时走官方回退；ATTACH multi 只对**现存**且 `alter_version ∈ (v_attach, 表版本]` 的 ALTER 条目加 `CheckStat(路径, 版本, czxid)`，失败报 `ABORTED`；ATTACH 同事务删文件与 `DROP DETACHED`/RESTORE 边界均明确，并补了 `DETACH → ADD COLUMN → ATTACH` 等 3 组验证 | **放行** |
| **第 19 条** | M3：不变式 1 误登记结果分片名，不变式 2 缺下界 `源数据版本 < 变更块号` | 正文 `:488-489` 已修正：登记 `(任务编号, 分区, 源分片名, 源分片数据版本, 目标变更版本)`，输出**源分片名**，按 `源分片数据版本 < 变更块号 ≤ 目标变更版本` 归属未完成变更，与 RMT（`ReplicatedMergeTreeQueue.cpp:438-441, 689-690`）和 MergeTree（`StorageMergeTree.cpp:1445-1446`）完全一致 | **放行** |

---

## 二、两家冲突处定论与官方依据复核

1. **第 8 条（普通变更去 `Check(metadata)`）**：两家无实质冲突。在 `truncate()` 补上 `ZNONODE` 推迟洞后，普通变更与合并的 O4-4 截断安全证明同样闭合，且第七节（`:527`）已如实登记为“照 RMT 推断、无 SMT 官方痕迹”。定论合理。
2. **第 15 条（`openai 三.1` 保留 `BAD_DATA_PART` vs `agy M1` 撤销）**：**完全同意协调方“撤销并照 RMT 登记已知边界”的定论**（`:622, 526`）。根本原因是纯结构 ALTER 不建 `mutations/` 节点（`SharedMergeTreeAlterMutations.cpp:458-488`），用 `mutations/` 存在性作为判据必然误杀合法的 `DETACH → ADD COLUMN → ATTACH`；同时采纳了 openai 关于“版本文件存在但内容非法/`> 表版本` 必报 `BAD_DATA_PART`”和“对现存条目加 `CheckStat(版本, czxid)`”两项安全收口，既不自造误杀规则，又堵住了坏文件和并发截断窗口。
3. **官方改动范围**：仍只限第 4 条两处既有 CLOUD 块（约 5 行），未扩大，无新增自造机制。

---

## 三、实现阶段小提醒（不阻塞放行）

- **第 15 条实现细节**：`SharedMergeTreePartitionCommands.cpp:731-735` 的现有重试循环对 `ZBADVERSION` / `ZNONODE` 会 `continue` 重试；实现 `:414` 时需把新增的 ALTER 条目 `CheckStat` 失败区分出来按计划直接报 `ABORTED`（避免条目被并发截断返回 `ZNONODE` 时被外层循环静默吞掉重试后按“条目已不在”继续挂回）。
