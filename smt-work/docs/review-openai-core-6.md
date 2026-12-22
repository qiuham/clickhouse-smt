# SharedMergeTree 核心设计第六稿复审（2026-12-16）

仅核第五轮指定的七处。两处旧表述、M1、M2 和算式已改对；M3 的单笔发布、M4 的反向版本检查已补，但各有一个边界没闭合。L 指第六稿；R 指 `src/Storages/StorageReplicatedMergeTree.cpp`。只读静态核对，未改代码、未运行测试。

## 七处核对

| 项 | 结论与依据 |
|---|---|
| 旧表述 1 | **已改对**。L280、440 统一返回现有 outcome，不抛私有异常绕过 `DiskObjectStorageTransaction.cpp:726–754` 的事务重置；表层另核目标目录。 |
| 旧表述 2 | **已改对**。L607–609 区分 ALTER 前已发布旧片和在途旧片；L420、508 在发布时 Check 制片版本。与 `ReplicatedMergeTreeQueue.cpp:2338–2366` 的读时转换、`KeeperStorageImpl.cpp:1271–1279` 的版本检查相符。 |
| M1 开放桶 | **已改对**。L412–416、423、446–456 同一次 get 取内容及 stat，只有 open 可用；提交核实例，关闭后分批清，缺证据且桶已变不推断失败。`ZooKeeper.cpp:559–568`、`KeeperStorageImpl.cpp:1210–1235`。 |
| M2 原 N 重发 | **已改对**。L410–411、574 要求同一分区实例、证实未交、原锁实例仍在，重发同笔核锁并释放；失锁不扩大边界。TRUNCATE 按 L707 整笔判定。R:7249–7268、10315–10320，`DistributedMergePredicate.h:92–103`。 |
| M3 TRUNCATE | **单笔发布已改对**。L707 撤回可见分批，拿锁和发布分别核大小，去重清理可分批。R:7496–7525、10330–10372、9154–9164。全分区锁的释放见下。 |
| M4 DETACH 与 UPDATE | **原先两种提交顺序已覆盖**。L580、675、710：UPDATE 先发则 DETACH 核通知版本；DETACH 在 UPDATE 取版本后先发则 UPDATE 的 Check 失败。另有取版本之前已发生 DETACH 的情况，见下。 |
| `g+k+8` | **已改对**。L502–509、1141：结果目录和文件 `g+1`，删来源 k，建结果、写旧片批、删意图各 1，通知 2，结构检查和会话检查各 1，合计 `g+k+8`。会话附加请求见 `ZooKeeper.cpp:957–961`。 |

## 新的必须改

### 1. TRUNCATE 一次拿全部锁，空分区也必须释放（L571、574、707）

L571 对 N=0 直接结束，不写范围。L707 改用 `EphemeralLocksInAllPartitions`，却写成成功后“逐个 `assumeUnlocked()`”。该类会给 `block_numbers` 下每个分区建锁（`EphemeralLockInZooKeeper.cpp:182–204`），`getUnlockOps()` 一次生成全部 Remove，`assumeUnlocked()` 一次关闭整个持有者的析构解锁（`:239–252`）。R:10339–10366 使用的是多个独立锁，不能照搬“逐个”。

例：p 有数据，q 有块号目录但首次分配得 0。只按已生成的范围删 p 的锁，再整体 `assumeUnlocked()`，q 的锁会一直留到会话失效。**最终 multi 对非空范围建记录，但必须对全部已取得的锁执行一次 `getUnlockOps()`，包括 N=0 的分区；成功后对整个 holder 调一次 `assumeUnlocked()`。** 全部 N=0 时若直接返回，正常释放全部锁。重发条件也须覆盖全部原锁，不能只核有范围的那些。

### 2. UPDATE 不能拿新版本给旧本地快照作证（L467–473、675、710）

A 已提交 DETACH X，分区命令版本变为 V+1。B 的本地集合仍有 X。B 先从 Keeper 读到 V+1，再取尚未更新的本地快照，对 X 计算补丁；若期间没有别的分区命令，提交 Check(V+1) 成功。L675 只处理“取版本之后又变化”，没有把计算视图与当时版本绑定。L673 的等待只涉及较早的写入、变更，且 `update_sequential_consistency` 可关；R:8780–8797 也区分等待和丢弃旧快照。`03100_lwu_51_replace_partition_pending_patch.sql:4–8` 说明孤立补丁会导致更新丢失。

**让 UPDATE 使用的来源视图与所校验的分区命令版本对应。** 可在取版本后先核实受影响原分区已经应用对应的分离/替换边界，再取计算快照；或从本地已应用视图取得与它对应的旧版本，提交时由 Check 发现落后。不能把刚从 Keeper 读到的最新版本直接配给旧视图。补一条两副本用例：B 暂停虚拟分片更新，A 完成 DETACH，B 再开始 UPDATE，不能成功发布针对已分离 X 的补丁。
