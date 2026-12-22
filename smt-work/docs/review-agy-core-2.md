# SharedMergeTree 核心设计第二稿复审报告（review-agy-core-2）

- **审查对象**：`docs/2026-12-16-smt-core-official-design.md`（第二稿，含第 16 节处理表）
- **核对依据**：官方基线 `/home/ham/work-clickhouse-smt/ClickHouse-official`（`v26.8.65.19-lts`）源码、`review-agy-core-1.md`
- **审查方式**：只读复核，未修改任何源码或设计文档。

---

## 一、第 1 轮 M1–M8 整改核查与不采纳项评估

### 1. M1–M8 核查结果

| 编号 | 第 2 稿处理 | 结论 |
|---|---|---|
| **M1** | 撤回 `_blob_manager/transactions`，改采方案 2（崩溃孤儿交程序线 `shared-merge-tree-garbage-cleaner`） | **已解决**。不采纳方案 1（会话绑定事务记录）的理由成立：方案 1 仍与开源 `DiskObjectStorageTransaction` 重试重建/`undo` 机制冲突且增加每写 RTT，而 `programs/main.cpp:105, 189` 与 `casa_del_dolor`（`old_transactions_delay_sec` 可为 `0`）均支持方案 2。 |
| **M2** | 第 4.5 节补齐硬链接 `Check(F, version)`（含 `czxid` 防重建复用）与 1→0 删除 `addCheckNotExistsRequest(refcount/x)`（已核实 `ZooKeeper.cpp:2216-2233` 存在） | **已解决**。 |
| **M3** | 第 6.2 节补齐 4 条在用判定（含活跃集与 `old_parts_lifetime`）、自问、直读 `replicas` 并 `Check(replicas, Vr)`、失活起点规则 | **已解决**。 |
| **M4** | 第 3.4/5.6 节已按 `MTS:1226-1231` 将阻塞分片改为删除/替换范围并补齐 `ReduceBlockingPartsTask` | **方向已改对，但新引入两处必须改漏洞**（见下文 **N1、N2**）。 |
| **M5** | 第 3.4/5.4 节改为所有改 `parts/<p>/*` 的 multi 同时 `Set parts/<p>`，挂数据 watch，缓存键 `(czxid, version, cversion, pzxid)` | **已解决**。源码复核确认（见下）：第 2 稿对 ClickHouse Keeper `cversion` 的核实正确，纠正了我第 1 轮的偏差。 |
| **M6** | 第 4.1 节补链式改名折叠，第 5.3 节补 `memo_ids` 固定 + `CheckStat(czxid)` + `Packed` 不 `undo` 重载，第 5.5 节补意图 ID `U`、`ttl_only_drop_parts` 改名/空分片、按 `is_active` `czxid` 接管 | **已解决**。 |
| **M7** | 第 6.3/7.4 节将 `shared_merge_tree_max_replicas_for_parts_deletion` 归位至 `PartsKillerThread` | **已解决**。 |
| **M8** | 第 3.1/5.3 节 `memo_ids` 60 秒分桶；第 5.6 节 DROP 分批 + 去重清理；第 6.3-6.4 节 `snapshot_parts` 移交；第 4.6 节 BlobKiller 临时锁与部分回写 | **主体已解决，但临时 `lock` 子节点删除漏删子节点**（见下文 **N3**）。 |

### 2. 两处专门核对点

1. **子节点 `Set` 与父节点 `cversion` / watch（源码实测）**：
   - 核对 `v26.8.65.19-lts` 的 `src/Coordination/KeeperStorageImpl.cpp:880-886, 923-931` 与 `src/Coordination/KeeperStorage.cpp:151-163`：
     - **第 2 稿核实结论完全正确**：ClickHouse Keeper 26.8 在 `ZooKeeperSetRequest::preprocess`（L923-931）中确实会 `++new_parent_stats.cversion`（我第 1 轮误按 Apache ZooKeeper 行为判断，此处以第 2 稿为准）；
     - 同时 `KeeperStorage.cpp:162` 明写 `/// CHANGED event never trigger list watches`，子节点 `Set` 确实**不触发**父目录子节点列表 watch，父 `Stat` 也不含子 `mzxid`。
   - 因此第 2 稿“同 multi `Set parts/<p>` + 分区数据 watch + `(czxid, version, cversion, pzxid)` 缓存键”的设计完全正确（且同时兼容 Apache ZooKeeper）。
2. **不采纳 `enable_outdated_parts_check = 0` 停推进（O1-8）**：
   - **理由成立**。`MergeTreeSettings.cpp:1555-1557` 仅写 `"Enable outdated parts check"`，字面含义即开关 HTTP 确认检查而非停用清理；关掉后跳过 HTTP 仍按副本状态推进符合设置原义（见下 S5 补一句生产提示即可）。

---

## 二、必须改（第 2 稿新引入的问题）

### N1. [正确性 / 热分区合并活锁并误删 S3 对象] 第 5.6 节要求合并提交对 `parts/<p>` 做带版本 `Set`
- **位置**：第 5.6 节（L491）。
- **问题**：
  - L491 写“（范围内意图）它们的提交 multi 要核对‘分区里没有覆盖自己的删除范围’——**提交时 `set parts/<p>` 带版本**，读到范围后就放弃”。
  - 然而同一分区内任何并发写入（第 5.3 节 L362）、任何其他合并意图分配或提交（第 5.5 节 L426、L437）都会 `Set parts/<p>` 递增其版本号。
  - 在持续写入的热分区（例如 100 写/秒，每 10ms 变一次版本）里，合并提交只要带 `parts/<p>` 版本校验就会**几乎必报 `ZBADVERSION`**；更严重的是，开源 `DiskObjectStorageTransaction::tryCommit`（D:741）见到 Keeper 用户错误 `ZBADVERSION` 会直接调用 `undo()` **删掉刚合并上传的全部 S3 对象**，导致热分区合并严重活锁与带宽浪费！
- **改法**：
  - 合并/变更提交 multi 中对 `parts/<p>` **必须做无版本 `Set(parts/<p>, "", -1)`**（仅作 watch 通知，不做 CAS）。
  - 正确性已天然完备，无需靠 `parts/<p>` 版本挡删除范围：
    - 第 5.6 节 L498 规定删除范围只有在“分区里无被其覆盖的记录（含意图）”时才能被移除；
    - 若 `ReduceBlockingPartsTask` 已删掉该意图 → 合并提交的 `remove parts/<p>/intention-<名> (带版本)` 必然报 `ZNONODE` 自动放弃；
    - 若合并在意图被删前先提交 → 其来源块号均 `<= N`，产出分片也必然被 `[0, N]` 删除范围覆盖，对各副本查询立即可见屏蔽（`HandleBlockingParts`）并由 `ReduceBlockingPartsTask` 移进 `outdated_parts`。

### N2. [正确性 / 静默丢数据] 第 5.12 节 `MOVE PARTITION TO TABLE` 与 `DETACH PARTITION` 盲写 `[0, N]` 删除范围会吞掉并发写入
- **位置**：第 5.12 节（L598、L603）。
- **核查依据**：`src/Storages/StorageReplicatedMergeTree.cpp:9761, 10282`（RMT 在 `MOVE`/`DETACH` 前调用 `clearLockedBlockNumbersInPartition` 取消范围内在途插入锁）。
- **问题**：
  - `DROP`/`REPLACE` 语义本就要丢弃范围内全部数据，但 `DETACH` 和 `MOVE` 绝不能丢失未搬走/未分离的数据。
  - 若并发写入在 `MOVE`/`DETACH` 拿号 `N` 之前已拿到块号 `k < N`（例如 `block-5`）：
    1. 即使 `p_5_5_0` 在 `MOVE`/`DETACH` 快照之后、提交之前抢先提交，L603 仅“核对来源快照时读到的记录版本”，不含 `p_5_5_0` → `MOVE`/`DETACH` 仍成功写下 `[0, 6]` 删除范围，**把已返回成功的 `p_5_5_0` 静默删除**（既没进目标表/也没进 `detached/`）！
    2. 若 `p_5_5_0` 在 `MOVE`/`DETACH` 写下 `[0, 6]` 之后迟到提交，同样被 `[0, 6]` 静默吞掉！
- **改法**：
  - `MOVE PARTITION` 与 `DETACH PARTITION` 在写删除范围前，照官方 RMT（R:9761, 10282）先删掉 `block_numbers/<p>` 中 `< N` 的在途写入锁（迫使并发写入提交失败后换新号 `> N` 重试），**并且**在 `MOVE`/`DETACH` 的提交 multi 中带版本核对来源分区的 `parts/<p>`（低频 DDL 遇并发写入重试一次即可），确保 `[0, N]` 范围内绝无漏搬/漏分离的分片（或改为仅删除本次确切搬走/分离的来源分片记录而不写吞掉未知块号的 `[0, N]` 范围）。

### N3. [Keeper `ZNOTEMPTY` 必败] 第 6.3 节与第 4.6 节删除带临时 `lock` 子节点的父节点时未先删 `lock`
- **位置**：第 6.3 节（L669-672）、第 4.6 节（L310-313）。
- **问题**：
  - 第 6.3 节 L669 在 `condemned_parts/<名>` 下创建临时子节点 `lock`，但 L670-671 在 multi 里直接“删 condemned 记录”；第 4.6 节 L310 在 `_blob_manager/dead/<n>` 下创建临时子节点 `lock`，但 L313 直接“全成功删节点”。
  - 在 ZooKeeper / ClickHouse Keeper 中，对仍有子节点的路径执行 `Remove` **必定失败返回 `ZNOTEMPTY`**！
- **改法**：
  - 所有删除 `condemned_parts/<名>` 或 `_blob_manager/dead/<n>` 的 multi，必须先放 `CheckStat(<父>/lock, czxid = 自己的锁)` + `Remove(<父>/lock)`，再放 `Remove(<父>)`（既避免 `ZNOTEMPTY`，又防止本机会话抖动锁被别人抢走后误删）。

### N4. [不可实现 / 边界漏洞] 第 4.3 节普通 `commit()` 结果未知判定存在三处缺口
- **位置**：第 4.3 节（L268-276）。
- **核查依据**：`src/Common/ZooKeeper/ZooKeeper.h:437-444, 622-634`；`src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp:665-678`。
- **问题**：
  1. **Keeper 客户端无“查询某旧会话 ID 是否还存在”的接口**：L270 写“用新会话 `sync` 之后，确认旧会话 ID 已不存在”，但 `zkutil::ZooKeeper` 并不提供该 RPC。官方 `ZooKeeper.h:437-444, 622-634` 已有现成的 `multi(ops, /*check_session_valid=*/true)`（新会话启动时递增 `/clickhouse/sessions/server_uuid` 版本，立即令旧会话迟到请求报 `ZBADVERSION`），无需等满 30 秒会话超时；若未配置 session 节点，则须在盘下维护每会话临时节点 `<盘>/_sessions/<sid>` 才能探测消失。
  2. **“读回本事务要建的第一个文件节点核对对象键”覆盖不全**：若第一个文件是内联文件或空文件（无对象键），或事务只做了覆盖/追加已有文件、硬链接、目录移动，读第一个文件可能没有对象键或误判。应改为挑选**带本次新生成随机对象键**的任意文件节点核对（若本次事务未上传任何新对象，则 `D::undo()` 无对象可删，直接按路径状态判即可）。
  3. **Keeper 持续故障时无限重试会卡死服务关机**：L275 写一直重试直到 Keeper 恢复；若服务收到 `SIGTERM` 关机而 Keeper 已宕机，需明确退出策略（且退出时不可抛进 `D::commit()` 的 `catch { undo(); throw; }` 删掉可能已提交的对象）。

---

## 三、建议

1. **S1. 第 6.4 节 `SnapshotCleanerThread` 补多副本互斥**：每台服务器 128 线程同时扫 `snapshot_parts`，建议同样用 `snapshot_parts/<名>/lock` 临时锁（删父前先删 `lock`）或按 rendezvous 哈希分组，避免多机并发删同一分片互相 `ZNONODE`/`ZBADVERSION` 冲突。
2. **S2. 第 6.3 节 L672 宽表分批删文件节点明文要求幂等**：分批删到一半崩溃由新 `PartsKiller` 接手时，`removeRecursive` 须跳过已不存在的文件节点，不因 `ZNONODE` 中断清理。
3. **S3. 第 5.3 节 L384 读记忆 ID 直接带分桶名**：`commitPart` 自己记下 `M` 写入的 60 秒分桶名，结果未知时直接查 `memo_ids/<bucket>/M`，避免通配扫 `memo_ids/*`。
4. **S4. 第 5.12 节 `DETACH PARTITION` 硬链接与写删除范围的崩溃清理**：小批次合并在同一 multi 提交；超上限分步执行时，若写删除范围前失败需清理已建的 `detached/` 目录或重试幂等复用，避免泄漏 `refcount`。
5. **S5. 第 6.2 节 #6 补运维提示**：`shared_merge_tree_enable_outdated_parts_check = 0` 跳过 HTTP 确认在多副本生产环境会失去慢查询保护，建议文档注明仅限排障/测试。
6. **S6. 第 12.3 节 L996 估算笔误修正**：合并提交不删来源文件、只建 1 个新分片的文件树，子请求数应为约 `f + k + 5`（而非 `k × (f + 1) + 4`），实际压力比估算值更低。

---

## 四、无问题

1. **官方源码对齐度极高**：第 2 稿补齐了 RMT 26.8 统一去重 `deduplication_hashes`、`Set block_numbers` 建分区、`mutations` 版本定序、轻量更新 v2 补丁与 `PatchPartsLock` 三模式、`DistributedMergePredicate` 精确读取顺序、`old_parts_lifetime`、云默认与 `s3_with_keeper` 策略名对齐，全部经源码核实准确；旁证与官方证据分级清晰。
2. **第 1 轮审查吸收完整**：除两处合理不采纳项外，O1 与 A1 的全部核心问题均已落实并给出清晰的压测容量估算（第 12.3 节）。

---

## 五、第 15.2 节两个待定问题的倾向

1. **第 1 问：副本丢会话超过 cutoff 以后，本机查询怎么办？**
   - **赞成推荐：继续读本地分片，碰到已删对象报可重试错误。**
   - 理由：符合“不比官方更保守、不自造限制”原则；对象键随机永不复用，绝不会读到错数据；另有 `deleted_objects_delay_sec` 缓冲；若自造“超 cutoff 拒新查询”，Keeper 抖动会被放大成全集群查询不可用。
2. **第 2 问：单个变更结果的元数据超过 Keeper 单次请求上限怎么办？**
   - **赞成推荐：本次变更失败并写入 `system.mutations.latest_fail_reason`，来源不动可读，退避重试并提示启用 `blobs.list` 模式。**
   - 理由：拆多个 multi 会破坏发布原子性、逼出官方没有的“半发布恢复状态机”；开启官方 `shared_merge_tree_use_blobs_list_for_parts = 1` 即可将单分片元数据压回常数个节点根治问题（注意给失败重试加合理退避，避免空转打爆 Keeper/S3）。
