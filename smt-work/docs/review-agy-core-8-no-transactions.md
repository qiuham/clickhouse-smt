# 评审：取消 `_transactions` 证明记录，普通 `commit()` 结果未知一律不 `undo()`（agy）

审阅对象：用户做减法提议 vs `/home/ham/work-clickhouse-smt/docs/2026-12-16-smt-core-official-design.md`（第七稿）与 `ClickHouse-official` 源码  
说明：只读审查，未改动任何仓库或既有文档。

---

## 结论：**同意**（附 1 项必需的 C++ 实现前提）

**前提**：必须在开源 `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:673-677` 的 `commit()` 里加一段 7 行 `#if CLICKHOUSE_CLOUD` 改动（**不给 `IMetadataTransaction` 增任何新接口**）：

```cpp
    catch (const Coordination::Exception & e)
    {
        if (!Coordination::isHardwareError(e.code))
            undo();
        else
        {
            operations_to_execute.clear();
            written_blobs.clear();
        }
        throw;
    }
    catch (...)
    {
        undo();
        throw;
    }
```

**为什么这是必需前提**：
- 开源 `DiskObjectStorageTransaction.cpp:673-677` 原样是无条件 `catch (...) { undo(); throw; }`；且外层如 `DiskObjectStorage::copyFile`（`DiskObjectStorage.cpp:345-350`）在 `catch (...)` 里还会再调 `transaction->undo()`。
- 如果**不改**这 7 行，去掉 `_transactions` 后在硬件错误（结果未知）时无解：抛错就会触发 `undo()` 删掉可能已提交的活对象（数据损坏）；不抛错正常返回就会对调用方谎报成功（静默丢数）。
- 加上这 7 行并清空 `written_blobs` 后，既跳过本次 `undo()`、又阻止 `copyFile` 等外层 `catch` 二次 `undo()`，同时保持 `disk_object_storage_fail_commit_metadata_transaction`（抛 `FAULT_INJECTED`）和 Keeper 用户错误仍正常 `undo()`。已核实 `src/Common/ZooKeeper/IKeeper.cpp:117-125`：`Coordination::isHardwareError` 已涵盖全部结果未知错误码（`ZOPERATIONTIMEOUT`、`ZCONNECTIONLOSS`、`ZSESSIONEXPIRED`、`ZSESSIONMOVED`、`ZINVALIDSTATE` 等）。

---

## 一、正确性判断（加上述 7 行前提后）

1. **不会删到已提交对象**：Keeper 硬件错误（结果未知）一律不 `undo()`、清空 `written_blobs` 后重抛，未提交孤儿统一交 `shared-merge-tree-garbage-cleaner`（与 4.4 节崩溃孤儿口径完全一致）；Keeper 用户错误（如 `ZNODEEXISTS`、`ZBADVERSION`）属于明确失败，仍正常 `undo()`。
2. **不会挂死、不会谎报成功**：遇 Keeper 故障或超时立即向上抛 `Coordination::Exception`，调用方准确获知异常，彻底消除 `commit()` 内部判定重试与无限等待。
3. **关机行为更干净**：普通查询、备份、后台任务在 Keeper 不可用时不再卡在 `commit()` 判定循环里，不再依赖 `shutdown_wait_unfinished` 强退，也不会出现未覆盖后台路径挂死。
4. **会话栅栏仍保留**：`commit()` 的 Keeper multi 继续走主会话 `check_session_valid = true`，防止旧会话迟到包与后续重试竞争。

---

## 二、有没有官方痕迹反对？

**没有反对，反而更贴近官方设计与“不自造机制”原则：**
1. `_transactions`、本地未决集合、按 `ServerUUID` 归属清理本就**零官方痕迹**，完全是为了绕开 `D:673-677` 无条件 `undo()` 才堆出来的复杂机制，且只服务非 SMT 的普通 `commit()` 路径（SMT 自身全走 `tryCommit`）。
2. 官方 `DiskCommitTransactionOptions.h:78-89`（`canRollbackBlobs`）与 `DiskObjectStorageTransaction.cpp:741` 在 `tryCommit` 上本就采用完全相同的 `!Coordination::isHardwareError` 规则——结果未知时不删对象。把同一规则补到 `commit()` 逻辑高度自洽，且不新增任何虚函数或公共接口。
3. `old_transactions_delay_sec`（`tests/casa_del_dolor/properties.py:682`，取值 0～60）官方无任何节点格式与代码痕迹，本就不能推出 `_transactions`；诚实标为“保留配置解析，官方用途未知，当前不用”更准确。
4. 唯一需要明确记录的是对官方文件 `DiskObjectStorageTransaction.cpp:673-677` 的 7 行 `#if CLICKHOUSE_CLOUD` 修改（按规则单列说明依据与范围）。

---

## 三、设计稿需修改处（按第七稿行号）

1. **第 0 节概述（L3、L41）**：撤回 `_transactions` 方案表述，改为普通 `commit()` 结果未知不 `undo()`、孤儿统一交 `shared-merge-tree-garbage-cleaner`。
2. **第 3.2 节盘节点表（L204、L210）**：删除 `<盘>/_transactions/<ServerUUID>/<事务 ID>` 一行及紧邻说明段。
3. **第 4.3 节（L284–318）**：
   - 结果表中 `commit` 路径“结果未知”改为：`DiskObjectStorageTransaction.cpp:673-677` 捕获 `Coordination::Exception`，`isHardwareError` 时跳过 `undo()`、清空 `written_blobs` 后重抛，孤儿交垃圾清理程序；保留 `check_session_valid = true` 验证域。
   - 删除 L298 的“`_transactions` 记录”及 L300–316 整段 1–7 条（未决集合、归属清理、关机等待、未做挂钩等）；重写普通 `commit()` 单测验收点（提交后断线不 `undo()` 且抛硬件错误、`copyFile` 外层 `catch` 不二次 `undo()`、用户错误仍 `undo()`）。
4. **第 4.4 节崩溃孤儿（L320–330）**：将“普通 `commit()` 硬件错误未提交留下的对象”一并纳入 `shared-merge-tree-garbage-cleaner` 覆盖范围。
5. **第 9.2 节配置（L932）**：`<old_transactions_delay_sec>` 标注“保留配置解析，官方用途未知，当前不用”。
6. **第 12.3 节容量表（L1131）**：删除 `_transactions` 一行。
7. **第 14 节推断表（L1181 #5、L1184 #8）**：#5 改为“普通 `commit()` 硬件错误不 `undo()`（`D:673-677` `#if CLICKHOUSE_CLOUD`），交垃圾清理程序”；#8 `old_transactions_delay_sec` 改为“保留解析，用途未知”。
8. **第 15.3 节（L1244 第 1 条）与新处理表**：记录用户拍板做减法，单列 `DiskObjectStorageTransaction.cpp:673-677` 7 行改动及理由。
