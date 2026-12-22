# 乙线设计第八轮外审意见（核对第十稿第 20 节）

审阅对象：[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)（第十稿第 20 节及 5.1 节更新）
对照代码（云树 `smt-cloud`）：
- [StorageSharedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/StorageSharedMergeTree.cpp)（`shutdown` 第 1005–1055 行）
- [SharedMergeTreeSync.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-cloud/src/Storages/SharedMergeTree/SharedMergeTreeSync.cpp)（`unpinParts` 第 1381–1430 行）

---

## 总体结论

第 20 节对 A7-M1、A7-S1/S2 和 O9-1/2/3 的处理整体严密，`shutdown` 延迟解占用经核实与 `unpinParts` 兼容。仅在 **B7（“已提交未加入”名单移除条件）** 发现 **1 处很小的必改缺口**（被合并结果覆盖时会永久残留导致后续 `BACKUP` 一直超时），另附 **1 条实现建议**。补上这 1 句话即可收口。

---

## 一、必须改

### M8-1. B7“已提交未加入”名单移除条件漏了“被合并结果覆盖”，会导致后续 `BACKUP` 永久超时报错

- **证据**：5.1 节 B7（510 行）：“记一份‘已提交未加入’的块名（这两条路径登记，**加入工作集或被删除标记处理后移除**）”。
- **具体触发顺序**：
  1. 副本 A 写入 `all_1_1_0` 断线后确认成功，登记进“已提交未加入”名单。
  2. 在副本 A 同步加载 `all_1_1_0` 之前，副本 B 把 `all_1_1_0` 和 `all_2_2_0` 合并成 `all_1_2_1` 并发布。
  3. 副本 A 同步时直接加载了覆盖块 `all_1_2_1`（`all_1_1_0` 本身既不会被直接加入工作集，也没有删除标记）。
  4. 若只按精确块名移除，`all_1_1_0` 永远留在名单里，此后副本 A 上每次 `BACKUP` 都会白等 `receive_timeout` 并失败！
- **改法**：
  - B7 明确移除条件：本地工作集里出现**该块本身或覆盖它的任意活跃块**（`containsPart(active_info, info)`），或该块落入已处理的删除标记范围时，从名单移除。

---

## 二、建议

### S8-1. B3“备份读取引用”的增减锁序与析构安全
- 核实 `SharedMergeTreeSync.cpp:1381-1425`：`unpinParts` 直接用 `current_zookeeper`，在 `DETACH TABLE` 触发 `shutdown(false)` 后依然能正常删占用。
- 建议实现时：① 在 B0 持 `switch_mutex`（共享）内、同时在 `state_mutex` 下登记 `backup_pin_refs`（与 `shutdown` 检查同锁），防止 `DETACH TABLE` 在取块与登记引用之间插队解占用；② 生命周期对象析构中调 `unpinParts` 用 `try/catch` 兜底，不从析构抛异常。

---

## 三、无问题

1. **B0 门禁（A7-M1、O9-2）**：`backupData` 单独取 `switch_mutex`（共享）→ 查损坏和可读 → 一次取强引用 → 放锁，完全堵住绕过 `getStorageSnapshot` 的洞。
2. **B3 关表保占用（O9-1）**：`shutdown` 跳过仍有备份引用的块、最后一份引用释放后再解占用，与现有 `unpinParts` 完全兼容；最后一个服务显式删表照旧删对象。
3. **B5、B8 与“相对官方 RMT 的差异”（A7-S1/S2、O9 建议）**：多副本并发 `REPLACE` 新旧同现、断会话超 `parts_kill_delay_period` 失败不写坏数据、校验和规则均表述准确。
