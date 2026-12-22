# SharedMergeTree 核心官方设计（第六稿）复审报告（agy）

审阅对象：`/home/ham/work-clickhouse-smt/docs/2026-12-16-smt-core-official-design.md`（第六稿，第 20 节为第 5 轮处理表）  
说明：只读审查，未改动任何仓库或既有文档。

---

## 一、第 5 轮改动逐项核查

| 项目 | 位置 | 核查结果 | 说明 |
|---|---|---|---|
| O5-M1（开放桶校验） | 5.3（L410–416、L456–460） | **无问题** | `createIfNotExists` 后以同一次 `get` 同时核内容 `"open"` 与 `(czxid, version)`；遇 `"closed"` 换新桶；清理方先带版本 `Set "closed"`，删子节点和删桶均核同一关闭实例，闭环严密 |
| O5-M2（DROP/TRUNCATE 未知按原分界锁实例重发） | 5.6（L572） | **无问题** | 成功判定核同一 `block_numbers/<p>` `czxid`；确认未提交后仅在原分界锁实例（`czxid`、`ephemeralOwner`）仍在时按原 `N` 重发，锁已随旧会话消失则明确失败，不冒跨边界合并风险 |
| O5-M3（TRUNCATE 整笔 multi，放不下即失败） | 5.12（L706） | **无问题** | 撤回分批特例，全分区范围 + 一次带版本 `Set alter_partition_version` 同笔发布，成功后才 `assumeUnlocked()`，放不下即明确失败释放锁，与整笔判定一致 |
| O5-M4（UPDATE 同笔核 `alter_partition_version`） | 5.9（L674）、5.12（L709） | **无问题** | 取计算快照前读 `alter_partition_version`，发布 multi 只 `Check` 不 `Set`（并发 UPDATE 不互撞），与 `DETACH PART` 反向时序完全闭合 |
| A5 润色 1（`metadata` 冲突释放锁） | 5.3（L431） | **已改对** | 已明写先释放锁、`undoTransaction()`，重做时重新拿号 |
| A5 润色 2（`DETACH PART` 齐平与 5.11 编号） | 5.12（L709）、5.11（L699–700） | **已改对** | `DETACH PART` 字面与 5.6 节齐平并衔接 5.9 第 5 条；5.11 节编号已改为 `7. → 8. → 9.` |

---

## 二、新的必须改

**无。**（全部核查项均无官方痕迹冲突或内部矛盾，第六稿核心设计已收敛可定稿。）
