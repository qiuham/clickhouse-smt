# `design-r1` 第 6 轮代码审查报告（agy）

- 审查范围：`git diff 58cb593dd..149eb5afe -- src`（commit `149eb5afe`，共 5 个文件，+38 / -13 行）
- 审查方式：只读代码与 diff，不改代码、不编译、不动 git；仅对本轮改动引入或未修好、且能给出逐步反例的条目列“必须改”。

---

## 一、必须改的问题

无。对本轮两项改动逐一构造了并发交错与边界场景，均未能推翻。

---

## 二、既有问题

无新增需单列的既有问题。

---

## 三、建议项

无。

---

## 四、本轮改动核验

| 修改点 | 核验结论 |
|---|---|
| `SharedMergeTreePartsUpdater.cpp:491-498`（`removeConfirmedAbsent(p)` 之前先把 `partitions` 中原分区为 `p` 的补丁分区标 `incomplete`） | 通过：彻底封死第 5 轮 M1 的窗口——原分区 `p` 被擦除前其补丁分区已进入 `incomplete`，后续同会话的 `exists` 校验若见统计已变则进 `changed` 重读并清 `incomplete`，若见统计未变（本机已持有删后状态）则 `markVerified` 清 `incomplete`，若补丁分区本身亦被删（`ZNONODE`）则保持 `incomplete` 由下一轮 `removeConfirmedAbsent` 清理 |
| `VirtualParts::findRecord`（`VirtualParts.{h,cpp}`）+ `StorageSharedMergeTree::isDropRangeOver`（`StorageSharedMergeTree.{h,cpp}`）+ `SharedMergeTreePartsUpdater::installPart`（`SharedMergeTreePartsUpdater.cpp:1052-1085`） | 通过：在同一把 `virtual_parts.mutex` 下原子读取目标分区的记录信息、边界分区的删除范围覆盖判定及双分区的 `incomplete` 标志；`isDropRangeOver` 仅做无锁纯计算，不引入新锁边；对补丁 part 在“更新前（`known.covered`）/ 更新中（`is_patch && known.incomplete`）/ 更新后（`partition_mzxid >= record_czxid && record_czxid != czxid`）”三个阶段均严密拦截；返回 `false` 时 `SharedMergeTreeSinkPatch` 与 `loadPartForDistributedRead` 均能正常回退到 `updateFromKeeper(true)` 或重试，新补丁分区的读己所写路径亦保持畅通 |

---

放行
