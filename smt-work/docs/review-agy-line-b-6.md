# 乙线设计第六轮外审意见（核对第七稿第 17 节改动）

审阅对象：[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)（第七稿第 17 节及对应正文 2.1、3.6.2、5.1、5.1.1、5.2）

---

## 总体结论

**无必须改。**

第 5 轮的 M5-1、S5-1、S5-2 与 openai 第 5 轮意见全部已完整收口，且“首版求简、能拒绝就拒绝”的改法把此前最复杂的边界（旧运行替换、进程内重建损坏工作集、复用 `backup_uuid`）彻底收敛干净，未引入新问题。乙线设计方案可以定稿，按第 8 节分三批进入实现（变体 → 分区命令 → 备份恢复）。

---

## 一、必须改

**无必须改。**

---

## 二、建议

**无新增建议。**

---

## 三、无问题（第 17 节新改动逐项核查通过）

1. **`BACKUP` 采集者节点与 `alive` 生命周期（A5-M1、O5-3；2.1、5.1 B2/B5）**：
   - 单机备份（`BackupCoordinationLocal`）直接采集、不建节点；集群备份要求与表共用同一 Keeper 且能验明运行身份，否则直接拒绝；
   - 首版禁止复用 `backup_uuid`（节点存在且运行身份不同即失败），彻底取消旧运行替换复杂度；
   - 采集者写 `collected` 时在同一多操作里核对创建身份并删除自己的 `alive`，采集失败也经 scope guard 按创建身份删 `alive`；清理只删无子节点且核对状态与创建身份的节点，彻底根除 `ZNOTEMPTY`；
   - 全部参与者的 `post` 任务核对前先对表的 Keeper 做 `sync`，消除 follower 读陈旧窗口。
2. **`REPLACE` 切换锁入口与出错封表（A5-S1、O5-2；3.6.2 第 5 步）**：
   - `switch_mutex`（共享）与“工作集损坏”检查准确落在 `getStorageSnapshot` 以及 `totalRows`、`totalBytes`、`totalRowsByPartitionPredicate`、`totalBytesUncompressed`、`getCheckTaskList`；
   - 改可见状态后抛错即在放锁前封表（拒绝读写、合并、分区命令与本地发布，不确认标记，已获快照的在途查询照常读完），不做风险高的进程内重建，要求 `DETACH/ATTACH TABLE` 或重启从空工作集按清单重建，简单且绝对可靠。
3. **`RESTORE` 恢复锁交接与后台五种情况（A5-S2、O5-1；5.2 第 4、6、8 步）**：
   - 恢复记录带 `{restore_uuid, 表代, 副本代, 首批 op_id, 实际发送的会话号}`，持久化并 sync 父目录后再发请求；
   - 责任交接严格在撤销首批待定记录之前完成；后台按 ①运行中跳过 → ②待定记录未决不删记录 → ③首批未提交删记录 → ④有 czxid 原子 `CHECK_STAT + remove` → ⑤缺 czxid 先 `sync` + `tryGet` 验身份补取再走 ④ 五种情况逐条闭环，无空档、无误删。
4. **Q14 受控备份脚本细化（O5 建议；5.1.1 节）**：
   - 预期表清单改从 Replicated 库在 Keeper 中的元数据获取（避免全缺表时本地并集漏项），暂停范围补全 `DETACH/ATTACH TABLE` 和 `EXCHANGE`，异步备份等 `system.backups` 状态终结，逐分片核对本地存在、身份匹配且非只读，逻辑严密。
