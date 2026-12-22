# 全项目审查修复计划评审（第 5 轮）

- 评审对象：`/home/ham/work-clickhouse-smt/docs/2026-12-20-full-project-fix-plan.md` 第八节（F9 第 5 版简化方案）。
- 核实方式：只读对照 `ClickHouse-official`（`smt-official` 分支 `HEAD 66c851b3b`）源码与 `/home/ham/work-clickhouse-smt/test/step8-alter/step8_test.sh`。
- **总体结论：放行（无阻塞项，设计最简且完全闭环；附 2 条实现/测试小建议）。**

---

## 一、第八节闭环与漏洞核查

1. **安全闭环成立，无新漏洞**：
   - 任意新分片（普通 INSERT 或补丁）`P(part_v)` 提交成功的唯一路径，是在原子 multi 中通过 `CheckStat(replicas/<本副本>/metadata_version, stat.version)` 且该版本对应节点值 `<= part_v`（若提交前或失败重读见值 `> part_v`，则撤掉分片对象并抛可重试 `ABORTED`）。由此保证 `T_P < T_adv`（本副本节点首次超过 `part_v` 的时刻）。
   - 配合：
     - `truncate()` 读序 `replicas/*/metadata_version`（含离线副本，删去 `if (replica.active)`） → `parts/` → `outdated_parts/`；
     - `createReplica` 带 `Check({table}/metadata, version)`（堵住新副本落后注册）；
     - 窗口 1（`Snapshot` 将 `alter_version != -1` 拆为表级 `alter_mutations_by_version`，含 `getColumnsChangedOnFly()` 与排除 `is_killed`）；
     - 窗口 2（补丁 `PartRecord.metadata_version` 填生成补丁时的本地结构版本）。
   - 结果：任何已提交分片都不可能晚于其所需 ALTER 记录的截断；不推迟节点前推，第 4 轮的 B1（登记窗口触发 `LOGICAL_ERROR`）和 B2（崩溃重启后 `.sql` 与 `metadata_version` 错标）**彻底不存在**；M12（长 ALTER 数据阶段期间副本停在 `v1`，`{table}/metadata = v2`）照常写入成功；零新增 Keeper 节点，整段删掉自造的 `convertToCurrentStructure` / `waitForStructureChange` / `getAlterCommands`。
2. **第 4 轮 B3 与文案更正（第八节第 7、8 点）**：`createReplica` 用具名索引、重读重调 `checkTableStructure(..., true)` 加次数上限，以及 `alter_sync = 2/3` 超时说明更正，均已收口。

---

## 二、关于 `step8_test.sh` 第 14、25 节改断言的判断

**判断：合理，且不会削弱安全验证，但断言必须写严，不能简单放宽为“允许任意错误”。**

对照 `test/step8-alter/step8_test.sh:146-166`（第 14 节）与 `:259-275`（第 25 节）：
1. 第 14 节 `:165` 原来 `grep 'is written again'` 测的是被删掉的 `convertToCurrentStructure` 日志，随功能删除改为断言新行为（例如出现可重试 `ABORTED` 或全部成功、无异常）是合理的。
2. 两个测试的断言建议按以下口径收严：
   - **只允许精确的 `ABORTED` 错误**（匹配 `"The structure of the table changed during the insert"`），任何其它错误（`LOGICAL_ERROR`、`INCOMPATIBLE_COLUMNS`、`TIMEOUT` 等）必须判失败（`other_errors == 0`）；
   - **严格核对提交行数精确等于成功次数**（`count()` on `s1` 和 `s2` 均严格等于返回 0 的写入次数 `ok`，且 `ok > 0`；或者在 `writer` 里遇到该 `ABORTED` 时对同一 `$i` 重试一次，最终仍严格断言 `400|400` / `120|120` 且无重复行），由此直接证明 **无部分提交、无静默丢行、重试安全**；
   - 继续断言 `sum(w)`、`countIf(v2 = 'c')`、列类型 `UInt64`、两副本 `metadata_version` 与 `LOGICAL_ERROR = 0`。

---

## 三、2 条实现期小建议（非阻塞）

1. **`SharedMergeTreeSink` 与 `SharedMergeTreeSinkPatch` 回滚细节**：
   - 普通 INSERT 见 `val > part_v` 抛 `ABORTED` 前，确保走完与现有 `StructureChanged` 相同的清理（撤销未提交盘事务、移出 `PreActive` 工作集、释放块号锁），且不要被 `ZooKeeperRetriesControl` 误当 Keeper 临时错误在循环内重试同一个旧分片。
   - `SinkPatch` 若走 `retryLightweightUpdateOnce` 重算，确保重算时绕过查询级元数据缓存（`bypass_metadata_cache = true`），防止再拿到旧缓存结构重复失败；或者直接撤对象报 `ABORTED` 由客户端重试。
2. **偏离登记与官方 stateless 复验**：
   - 第八节第 6 点将“写入恰跨本副本结构切换时报可重试 `ABORTED`（RMT 写入成功）”登记进偏离总账很坦诚；实现完成后跑官方 stateless 并发 `ALTER + INSERT` 相关用例（如 `01593` 等）确认是否受影响并如实记录。
