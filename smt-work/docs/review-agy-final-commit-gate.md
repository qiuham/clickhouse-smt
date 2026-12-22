# 提交前最终确认门禁审查

- 审查范围：
  1. `test/step4-merge-a/step4_test.sh` S1/S2 补检查（相对 `step4_test.sh.pre-s1s2` 的 diff）；
  2. `src/Backups/BackupEntryWithChecksumCalculation.cpp`（M6 最终改动）与 `src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp`（B 删冗余 `undo()`）；
  3. `docs/2026-12-19-stateless-fix-plan.md`“最终全量与 step4 补检查”一节与 `docs/2026-12-19-step13-final-report.md` 第十、十一节。
- **总体结论：放行**（无阻塞项，可提交）。

---

## 一、重点问题判断：`all_0_2_3` 多轮接管与级别放宽

### 1. `all_0_2_3` 是否符合 SMT 逻辑（不是做歪）
**完全符合 SMT 逻辑，不是做歪。**

- 触发链条清晰且可复现：第 4 段（`step4_test.sh:77-80`）在 `q1 "OPTIMIZE TABLE d.w FINAL"` 返回前，副本 `s2` 上的持续故障点 `smt_force_takeover_predicate_true` 一直处于开启状态（且 `merge_selecting_sleep_ms = 300`）。
  1. 第 1 轮：`s1` 认领 `all_0_2_1` 并在 `prepare` 睡 3s → `s2` 强制接管并提交 `all_0_2_1` → `s1` 提交被拒后按第 14/22 节合同重选。
  2. 第 2 轮：`s1` 带 `FINAL` 对仅剩的单分片 `all_0_2_1` 发起级别 +1 的合并 `all_0_2_2`（标准 MergeTree/RMT/SMT `OPTIMIZE FINAL` 语义）。
  3. 若在 `s1` 执行 `all_0_2_2` 的短暂窗口内恰逢 `s2` 的 300ms 选择周期触发，仍在开启中的 `smt_force_takeover_predicate_true` 会让 `s2` 再次接管并提交 `all_0_2_2`，`s1` 再次安全被拒并重选提交 `all_0_2_3`。
- 每一轮接管都严格遵守 SMT 意图版本 CAS、旧执行者被拒、每结果只提交一次、无双提交与数据一致性的安全合同；生产环境无强制接管故障点，健康副本的在途意图不会被无故接管。

### 2. Keeper 终态正则放宽为 `all_0_2_[0-9]+` 是否削弱安全检查
**没有削弱。**

- `step4_test.sh:88, 290` 的写法是 `records $ZW all | grep -cxE 'all_0_2_[0-9]+'` 并搭配 `countIf(value LIKE '%locked_by%') == 0`。
- 因为 `records` 用逗号把 `parts/all` 下全部子节点拼成**单行**，而 `grep -cxE` 要求**整行完全匹配**，所以返回 `1|0` 严格证明：
  1. `parts/all` 下**有且仅有 1 条记录**（任何残留 `intention-*`、源分片或重复分片都会带逗号导致匹配失败）；
  2. 该记录是覆盖 `0..2` 全部块的真实合并结果分片（非意图、非删除范围、非部分合并）；
  3. `parts/all` 下没有任何 `locked_by` 残留。
- 结合同段已有的 `refused 1 ... all_0_2_1 == 1`、`merged` 双副本唯一提交次数断言与两副本 `sum(k)/count()` 校验，原有全部安全性质完整保住，同时消除 `s2` 300ms 定时周期导致的偶发级别波动，并与同文件 `one_part` 的 `all_0_2_%` 口径一致。

---

## 二、其余收口项核验

1. **S1（`step4_test.sh:29, 95`）**：`refused` 增加可选第 4 参数 `${4:-.*}`，第 5 段显式匹配 `'the intention was taken over or removed'`，检查名与实际断言一致；复跑 `step4 81/0`、`step4-blobs 81/0`。
2. **M6（`src/Backups/BackupEntryWithChecksumCalculation.cpp:127-135`）**：仅增加 8 行 `#if CLICKHOUSE_CLOUD` 块并标注 `[推断]`，只在 `getDisk()->getStorageObjects(getFilePath()).empty()`（内联元数据文件）时退回按读取算校验和，不吞真实远端对象截断错误；`step13-backup-restore 51/0`。
3. **B 删冗余 `undo()`（`src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp:323-327`）**：直接走官方 `transaction->commit()` 路径并写明合同注释，无重复 `undo()`；`step13-backup-freeze 17/0`、`step12 70/0`。
4. **全量验收**：24 组 `run_all.sh`（sha256 `53dc0e3981dd65e8`）全部 `FAIL=0`，且 35 个改动文件与编译源码 md5 一致。

---

## 三、非阻塞小提醒

- `docs/2026-12-19-step13-final-report.md:966` 提到“见 `2026-12-19-stateless-official-report.md`‘最终二进制复跑’一节”，当前 `2026-12-19-stateless-official-report.md` 末尾尚无该节（截稿至第十一节），待最终 stateless 复跑完成后补齐即可，不阻塞本次代码提交。
