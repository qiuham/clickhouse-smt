# 第 13 步实施计划审查 — 第 4 轮小范围确认

- **审查对象**：`/home/ham/work-clickhouse-smt/docs/2026-12-19-step13-final-report.md` 第一节 A.3–A.5、F.2、第三节 9–12 条及第五节
- **结论**：**放行**

---

## 核查结果

1. **A.3–A.5 三方 CAS 互斥状态机成立，未引入新漏洞**：
   - `prepared (v, czxid)` 的三个出口——提交 multi（`CheckStat(v, czxid) + Remove`）、取消 `abort`（`CheckStat(v, czxid) + Set(aborted)`，版本升至 `v + 1`）、回收 multi（`CheckStat(v, czxid) + Remove + Create(dead)`）——在 Keeper 单实例版本上严格互斥：
     - `abort` 先赢后版本升至 `v + 1`，迟到的提交 multi 必在 `CheckStat(v, czxid)` 失败（`ZBADVERSION`），绝不会在删 S3 后复活活对象；
     - 提交先赢后记录已删，`abort` 与回收均 `ZNONODE`，绝不误删/误入队活对象；
     - `abort` 后若 `removeObjectsIfExist` 失败或进程崩溃，`aborted (v + 1, czxid)` 保留在 Keeper，由回收器原子消费入 `dead`，不丢追踪。
2. **F.2 抽公共函数**：将 `SharedMergeTreePartitionCommands` 中 `ATTACH` 的 `moveDirectory` + 发布 multi + 记忆 ID 核实逻辑抽成公共函数供 `ATTACH` 与 `attachRestoredParts` 共用，消除了两套发布协议分叉，方向合理。
3. **第三节 9–12 条偏离措辞**：已明确标注偏离边界与 `stateless` 全量四类产出，无遗漏。

## 实现阶段两条非阻断提醒

1. `dropCopiedObjects()` 的 `CheckStat + Set(aborted)` 若返回失败（`ZNONODE`/`ZBADVERSION`/Keeper 不可达），**不得**继续调用 `removeObjectsIfExist()`；仅在该 CAS 明确返回 `ZOK` 后再删 S3，删成功后尽力 `tryRemove(record, v + 1)`。
2. 回收器同时处理 `aborted` 记录与满足调度年龄下限的 `prepared` 记录，两者统一走原子 multi `CheckStat(v, czxid) + Remove(record) + Create(dead/<n>)`；同进程内保持记录在 `in_flight_copy_records` 直到 `dropCopiedObjects()` 结束，避免本地后台与 `removeObjectsIfExist` 重复操作同一批键。

确认无新增问题，继续**放行**进入代码实现。
