# 第 4 步（合并方式 A）代码复审报告（第 3 轮）

审查对象：`ClickHouse-official` 分支 `smt-official` 相对 `ccb3156f1` 的未提交改动（0 个官方文件改动；7 个项目自有修改文件 + 5 个新文件），对照报告 `docs/2026-12-16-step4-merge-a-report.md` 第九节与第 2 轮复审 `docs/review-agy-step4-code-2.md`。

结论：**放行**。第 2 轮提出的 N1、N2 与 2 条建议均已准确修复，未引入新问题，无新的必须改项。

---

## 一、第 2 轮必须改与建议核查

| 项 | 核查结果 | 代码位置 |
|---|---|---|
| N1：`optimize_skip_merged_partitions` 丢失 `NOTHING_TO_MERGE` | **已改对**。`selectAndClaimForOptimize` 改为返回 `std::expected<ClaimedIntentionPtr, SelectMergeFailure>` 保留 `reason`；`optimize()` 在 `handle_failure` 与分区等待条件（`L1433`）均将 `SelectMergeFailure::Reason::NOTHING_TO_MERGE` 立即判为完成、跳过等待、不触发 `optimize_throw_if_noop` 并继续下一分区；新增测试第 14b 节已覆盖多分区 + `optimize_throw_if_noop = 1` 场景 | `SharedMergeTreeMergeSelectingTask.cpp:362-382`、`StorageSharedMergeTree.cpp:1399-1443` |
| N2：`live_intentions` 未做引用计数 | **已改对**。`live_intentions` 改为 `std::unordered_map<String, size_t>`，按持有者增减、归零删除；`ClaimedIntention` 增加 `registered_live`，仅在 `claim()` / `takeOverIntentions()` 完成 `registerLiveIntention` 后置 `true`，析构仅在 `registered_live` 为真时反注册，且两处覆盖 `state = std::move(*read)` 前均已校验 `read->intention.id == intention.id`；新增测试第 17 节已覆盖接走再接回场景 | `StorageSharedMergeTree.h:228`、`StorageSharedMergeTree.cpp:1333-1351`、`MergeMutateIntention.h:83`、`MergeMutateIntention.cpp:78-84`、`SharedMergeTreeMergeSelectingTask.cpp:440-462, 522-539` |
| 建议 1：`partialShutdown` 放锁后再析构 `claimed_merges` | **已改对**。持锁 `swap` 到局部 `to_release`，释放 `claimed_merges_mutex` 后再 `clear()`，不再持锁做 Keeper 释放 I/O | `StorageSharedMergeTree.cpp:726-734` |
| 建议 2：`commit()` 的 `may_be_sent == false` 与 `is_temp` 顺序 | **已改对**。循环结束若 `!may_be_sent` 直接判 `Outcome::NotCommitted` 撤销未发送对象；`Outcome::Unknown` 处先 `part->is_temp = false` 再 `unregister()` | `SharedMergeTreeMergeMutateTask.cpp:389-415` |
| 新故障点 `smt_sleep_in_schedule_data_processing_job` | **合规**。核实官方 `src/Common/FailPoint.cpp:131` 定义为 `REGULAR(smt_sleep_in_schedule_data_processing_job)`，代码与报告均已标注含义为 `[推断]`，仅作测试窗口暂停且不丢已领队列 | `StorageSharedMergeTree.cpp:56, 1168-1170` |

---

## 二、必须改

无。

---

## 三、建议

无新的代码建议（进入下一步前可顺手将设计稿 12.3 节的子请求估算同步为意图 `k + 5`、提交 `g + 2k + 9`）。
