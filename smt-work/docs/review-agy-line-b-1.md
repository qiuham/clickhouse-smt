# 乙线设计外审意见（变体、分区命令、备份恢复）

审阅对象：[2026-12-16-line-b-variants-partitions-backup-design.md](file:///home/ham/work-clickhouse-smt/docs/2026-12-16-line-b-variants-partitions-backup-design.md)
对照源码：
- 当前自研引擎：[StorageSharedMergeTree.{h,cpp}](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.cpp) 及 `src/Storages/SharedMergeTree/*`
- 官方 ClickHouse 26.8 LTS：[MergeTreeData.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/MergeTreeData.cpp)、[StorageReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageReplicatedMergeTree.cpp)、[registerStorageMergeTree.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Storages/MergeTree/registerStorageMergeTree.cpp)、[InterpreterCreateQuery.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Interpreters/InterpreterCreateQuery.cpp)、[RestorerFromBackup.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Backups/RestorerFromBackup.cpp)、[S3ObjectStorage.cpp](file:///home/ham/work-clickhouse-smt/ClickHouse-v1/src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp)
- SRMT `c88c9d9`：[StorageSimpleReplicatedMergeTree.cpp](file:///home/ham/work-clickhouse-smt/docs/official-sources/srmt-pr136245-c88c9d9/src/Storages/StorageSimpleReplicatedMergeTree.cpp)、[SimpleReplicatedMergeTreePartitions.cpp](file:///home/ham/work-clickhouse-smt/docs/official-sources/srmt-pr136245-c88c9d9/src/Storages/SimpleReplicatedMergeTree/SimpleReplicatedMergeTreePartitions.cpp)
- 官方 SMT 资料：[04-docs-sharedmergetree.md](file:///home/ham/work-clickhouse-smt/docs/official-sources/web/04-docs-sharedmergetree.md)、[00-index.md](file:///home/ham/work-clickhouse-smt/docs/official-sources/web/00-index.md)、[61-github-merges-coordination.md](file:///home/ham/work-clickhouse-smt/docs/official-sources/web/61-github-merges-coordination.md)、[62-github-parts-lifecycle-mutations.md](file:///home/ham/work-clickhouse-smt/docs/official-sources/web/62-github-parts-lifecycle-mutations.md)、[local/tests.md](file:///home/ham/work-clickhouse-smt/docs/official-sources/local/tests.md)

---

## 总体结论

核心架构决策非常干净：**坚持“复制对象、不共享对象归属”（一组对象永远只属于一个 `part_id`，一个 `part_id` 只属于一张表）**，6 个变体复用 `StorageSharedMergeTree` 主链路，`/detached/<part_id>` 用副本代 + 孤儿清理回收，整体方向正确且对官方文件改动极小。

但在写代码前有 **7 个必须改的设计/协议缺口**，主要集中在：
1. `MOVE PARTITION TO TABLE` 缺少来源表同步、来源 `/block_number` CAS 及同 Keeper 集群校验，会在跨副本落后时静默漏搬或破坏空分区/只读边界；
2. `/detached` 后台对账（3.7）与前台 `DETACH`/`ATTACH`/`DROP DETACHED` 并发竞态，且未兼容 `MergeTreeData::tryLoadPartsToAttach` 的 `attaching_`/`ignored_`/`inactive_` 重命名；
3. 已有表升级缺少 Keeper `/detached` 父节点；
4. `ATTACH` 批内去重跳过部分块时与 `make_extra_requests` 退役 `/detached` 强耦合（可导致留在 `detached/` 的块对象被误删），且批内同校验和块会触发 `Sink` 既有 `LOGICAL_ERROR`；
5. `ATTACH FROM` 漏掉 `PARTITION ALL`（导致规划测试里的 `CREATE TABLE ... CLONE AS` 全挂），`REPLACE` 漏掉 26.8 的 `allow_replace_partition_from_empty_source` 保护和来源表同步；
6. `RESTORE` 判空缺 `zookeeper->sync()`，且 `restorePartFromBackup` 已写进 S3 的对象在异常或 `restore_broken_parts_as_detached=1` 时会永久泄漏；`BACKUP` 在非原子库下退化为硬链接会失去 pin 保护；
7. `cloneAndLoadDataPart` 事务已提交导致中途异常时复制出的 S3 对象泄漏，且固定临时目录名在并发复制同一源块时会撞车。

建议继续按方案第 8 节分三批落地：**变体 → 分区命令 → 备份恢复**，第一批（变体）已基本可直接写代码，第二、三批先把下方“必须改”补进设计再动工。

---

## 一、必须改

### M-1. `MOVE PARTITION TO TABLE`（第 3.5 节）：缺少来源表同步、来源 `/block_number` CAS 与同 Keeper 校验，存在静默漏搬、空分区未定义和绕过源表只读态问题

- **证据**：
  - 设计稿第 3.5 节 M2–M5（249–275 行）；
  - 对照 `SharedMergeTreePartitions.cpp:319-364`（`dropPartitionsByIds` 依赖 `block_number` CAS 形成线性化屏障，且分配新块号生成 `[0, block_number]` 标记）。
- **具体问题与触发顺序**：
  1. **跨副本落后导致静默漏搬、数据分裂**：
     - 副本 B 向 `src` 分区 `p` 写入 `all_1_1_0`（块号 1）和 `all_5_5_0`（块号 5）；副本 A 只同步到了 `all_1_1_0`。
     - 在副本 A 上执行 `ALTER TABLE src MOVE PARTITION p TO TABLE dst`。
     - M2 取本地可见块 `S = {all_1_1_0}`，`maxS = 1`。
     - M5 列出 `<src>/parts/p`：`all_1_1_0` 在 `S` 内；`all_5_5_0` 区间 `[5, 5]` **不与 `[0, 1]` 相交**，通过 M5 检查！
     - 事务提交：`all_1_1_0` 搬到 `dst`，`src` 留下 `[0, 1]`，而早已提交的 `all_5_5_0` 被静默留在 `src`！
  2. **空分区 `S` 为空（`k = 0`）未处理**：
     - 若 `S` 为空，`maxS` 无定义；若仍走 `commitNewParts`，目标表新块为空、`PendingCommit.parts` 为空，断连后 `resolveCommit` 第 3 步（`SharedMergeTreeCommit.cpp:260-264`）无法凭 `/manifests/<part_id>` 判定提交结果。
  3. **缺少同 Keeper 实例校验与来源表可写态检查**：
     - 两张表若配置了不同的 `zookeeper_name`（不同 Keeper 集群），单事务 `multi` 根本无法跨连接执行。
     - M5 只检 `CHECK_STAT <src>/replicas/<r> czxid`（持久节点，在 `src` 处于 `is_readonly` / 会话失效 / `shutdown_called` 时仍然存在），可能绕过 `src.assertCanWrite()`。
  4. **用旧块号 `maxS` 建删除标记 `[0, maxS]` 语义不如新分配块号严密**：
     - 虽因“退役全部活跃块”减少了冲突面，但仍不如和 `DROP PARTITION` 一样在源表分配新块号 `src_next = src_block_number + 1`，用 `[0, src_next]` 覆盖当前已分配全部块号，彻底杜绝边界重名与并发插入漏网。
- **改法**：
  1. 前置校验：`src` 与 `dst` 均为 `StorageSharedMergeTree`、同一 `zookeeper_name`；两表均 `assertCanWrite()` 且未 `shutdown_called`（按两表 `zookeeper_path` 字典序获取 `lockForShare` 防止双向并发 `MOVE` 死锁）。
  2. 同步来源表：取 `S` 前先对 `src` 调 `src.waitForSync(p)`（含 `zookeeper->sync`）。若同步后 `S` 为空，在 Keeper 中 `sync` + 确认 `<src>/parts/p` 无活块后直接返回，不发空事务。
  3. 在 `dst.commitNewParts` 的 `make_extra_requests` 中，同时对 `src` 做：
     - 读 `<src>/block_number`（得到 `src_val, src_ver`），`src_next = src_val + 1`；
     - 列出 `<src>/parts/p` 全部条目，校验**所有非 Drop 条目的活块集合必须恰好等于 `S`**（未发布 Merge 全部来源在 `S` 时按 R5 退役；否则抛 `StaleSnapshot` 重试）；
     - 在同一个 `multi` 中加入：`set(<src>/block_number, src_next, src_ver)`、`CHECK_STAT <src>/replicas/<r> czxid`、退役全部来源条目、建删除标记 `[0, src_next]`。
     - **注意不要锁 `src.commit_mutex`**（避免 `A->B` 与 `B->A` 双向 `MOVE` 死锁）：`src` 自身后续写事务遇到 `block_number` 的 `ZBADVERSION` 会自动 `cached_block_number.reset()` 并重试（`SharedMergeTreeCommit.cpp:565-571` 已原生支持）。
  4. `MOVE` 复制对象前同样校验总请求字节数（参考 `MAX_DROP_REQUEST_BYTES = 32 MiB`）和条目数上限，超限直接拒绝。

---

### M-2. `/detached` 本地对账（第 3.7 节）与 `DETACH` / `ATTACH` / `DROP DETACHED` 并发竞态，且不兼容 `MergeTreeData::tryLoadPartsToAttach` 的前缀重命名

- **证据**：
  - 设计稿第 3.1 节（167–169 行）、3.2 节（182–184 行）、3.3 节（192–207 行）、3.7 节（288–291 行）；
  - 官方 26.8 `MergeTreeData.cpp:9957-9991`（`dropDetached` 将目录临时改名为 `deleting_<dir>`）、`MergeTreeData.cpp:10124-10250`（`tryLoadPartsToAttach` 将目录改名为 `attaching_<dir>`，还会把相交/被覆盖块直接改名为 `ignored_<dir>` / `inactive_<dir>`，且第 10167 行明确**跳过带 `_tryN` 后缀和带前缀的目录**）。
- **具体触发顺序**：
  1. **对账复活正在 `ATTACH` 或 `DROP DETACHED` 的块**：
     - 前台 `ATTACH PART all_1_1_0` 调用 `tryLoadPartsToAttach`，先把 `detached/all_1_1_0` 改名为 `detached/attaching_all_1_1_0`（`MergeTreeData.cpp:10144, 10224`），此时 Keeper 中 `/detached/<old_id>` 尚未删除。
     - 后台 `cleanupTask` 并发执行 3.7 对账：发现 `/detached/<old_id>` 属于本副本，但本地不见 `detached/all_1_1_0` -> **从清单重新物化 `detached/all_1_1_0`**！
     - 若 `ATTACH` 随后失败（去重重复或校验失败），`PartsTemporaryRename` 析构试图将 `attaching_all_1_1_0` 改回 `all_1_1_0` -> **`DIRECTORY_ALREADY_EXISTS`**；若 `ATTACH` 成功，Keeper 已删 `/detached/<old_id>`，而刚被复活的 `detached/all_1_1_0` 留下幽灵目录。
     - `DROP DETACHED` 同理：先改名为 `deleting_<dir>` 后、调 `removeDetachedPart` 改 Keeper 前，对账会立刻复活 `<dir>`。
  2. **`DETACH` 步 1 与步 2 之间并发对账或进程被杀**：
     - `DETACH` 提交 Keeper 后先物化 `detached/all_1_1_0`（步 1），尚未写对照文件 `<local>/detached/all_1_1_0`（步 2）。
     - 若此时对账介入或进程崩溃重启：对账没看到对照文件，见 `detached/all_1_1_0` 已存在，按 3.1 步 1 建出 `detached/all_1_1_0_try1` 并为 `_try1` 写对照文件。原 `detached/all_1_1_0` 永久失去对照文件，且 `_try1` 按 `MergeTreeData.cpp:10167` 根本不能被 `ATTACH PARTITION` 挂回！
  3. **`tryLoadPartsToAttach` 重命名 `ignored_` / `inactive_` 导致无限循环复活**：
     - `MergeTreeData.cpp:10185-10186, 10216-10217` 把相交或被覆盖目录直接改为 `ignored_<dir>` / `inactive_<dir>`，不更新对照文件；下次对账不见 `<dir>` 又重新物化 `<dir>`。
- **改法**：
  1. 表内新增一把 `detached_mutex`：前台 `DETACH` 本地物化、`ATTACH`、`DROP DETACHED` 持锁；后台 3.7 对账用 `try_lock`（拿不到锁直接跳过本轮，绝不阻塞前台命令）。
  2. 本地对照目录改按 **`part_id` 作为文件名**（内容存当前 `dir_name`，原子写 `.tmp` + rename + `syncDirectory`），并在 `DETACH` 物化目录**之前**先写对照记录，同时把目标 `detached/<dir_name>` 注册进 `temporary_parts`（`MergeTreeData.cpp:10136, 10173` 原生跳过 `temporary_parts` 中的目录）。
  3. 3.7 对账时，若某 `part_id` 对应的 `dir_name` 不存在，但 `ignored_<dir_name>` 或 `inactive_<dir_name>` 存在，更新对照记录中的 `dir_name` 而不是重新物化；对进程异常崩溃残留的 `attaching_*` / `deleting_*`（在 `detached_mutex` 保护下确认无前台操作时）归位或配合 Keeper 状态清理。

---

### M-3. 已有表升级兼容缺失：Keeper 缺少 `/detached` 父节点

- **证据**：
  - `StorageSharedMergeTree.cpp:415-429`：`createTableOrReplicaIfNeeded` 建表时创建的节点为 `metadata/columns/storage/block_number/parts/blocks/manifests/pins/outdated/condemned/replicas`，**没有 `detached`**。
- **问题**：
  - 乙线上线前已经建好的表，Keeper 中不存在 `<zk>/detached` 父节点。
  - 执行 `DETACH` 时 `create <zk>/detached/<part_id>` 会直接失败 `ZNONODE`；3.7 对账与孤儿清理列 `/detached` 也会持续收到 `ZNONODE`（若未特判，会打错误日志甚至中断清理）。
- **改法**：
  1. `createTableOrReplicaIfNeeded` 为新表一并创建 `<zk>/detached` 持久节点。
  2. `DETACH` 提交事务前先 `zookeeper->createIfNotExists(fs::path(zookeeper_path) / "detached", "")`（与 `Sink` 创建 `parts/<p>` 的模式一致）。
  3. 3.7 对账与孤儿清理调用 `tryGetChildren("<zk>/detached")` 遇到 `ZNONODE` 时按空集正常返回。
  - 注：经核查 `StorageSharedMergeTree.cpp:760-797`，最后一副本删表会先按 `/manifests` 删完所有对象（包含 `/detached` 引用的块），再递归删除所有非 `dropped` 子节点，因此删表已天然覆盖 `/detached`。

---

### M-4. `ATTACH`（第 3.3 节）存在三处严重缺陷：批内部分块去重跳过时误退役 `/detached`、批内同校验和块触发 `LOGICAL_ERROR`、全分区单事务无大小限制

- **证据**：
  - 设计稿第 1 节 `commitNewParts`（86–91 行）、第 3.3 节 A1–A6（191–207 行）；
  - `SharedMergeTreeSink.cpp:532-538`（同一批内存在重复 `block_id` 时直接抛 `ErrorCodes::LOGICAL_ERROR`）；
  - `StorageReplicatedMergeTree.cpp:9388-9397`（官方 RMT 专门用 `replaced_parts` 集合避免同一命令内两个校验和相同的块互相碰撞）。
- **具体触发顺序**：
  1. **误退役留在 `detached/` 的块（直接丢数据！）**：
     - `ATTACH PARTITION p` 同时挂 `P1`（`/detached/<old_id1>`）和 `P2`（`/detached/<old_id2>`）。
     - 提交时 `P1` 命中去重重复，按设计稿 206 行：`P1` 不附加、删复制对象、**来源目录改回 `detached/`**；剩余 `[P2]` 重试提交。
     - 设计稿 87–90 行的 `make_extra_requests` 签名没有感知“哪些块在去重后被剔除”。如果重试时仍退役 `/detached/<old_id1>` 和 `/detached/<old_id2>`，就会把仍留在 `detached/` 的 `P1` 移入 `/outdated` 并被 S3 删除，后续读取/再次 `ATTACH` 报 `NoSuchKey`！
     - 另外，若 `P1`、`P2` **全部**去重重复导致剩余块数为 0，绝不能再发 `count = 0` 的事务去执行 `make_extra_requests`。
  2. **同一批内两个内容完全相同的块直接 `LOGICAL_ERROR`**：
     - 若 `detached/`（或 `ATTACH PARTITION FROM` 的源表分区）里有两份非去重写入的相同数据块，它们的 `checksums.getTotalChecksumHex()` 完全一致，生成的 `block_id` 相同；直接送入从 `SharedMergeTreeSink::commitParts` 抽出的 `commitNewParts` 会在 `SharedMergeTreeSink.cpp:537` 直接抛 `LOGICAL_ERROR`！
  3. **单事务无大小上限**：
     - 3.3 A3 把 `ATTACH PARTITION`（甚至 `ATTACH PARTITION ALL`）的全部 `k` 个块塞进**一个事务**。几百个块（每块带清单 + 6 条操作）极易突破 Keeper 事务字节上限。`ATTACH PARTITION` 本身不要求跨块原子性（SRMT `SimpleReplicatedMergeTreePartitions.cpp:1060-1088` 与官方 RMT 均非整分区单事务）。
- **改法**：
  1. `commitNewParts` 区分**逐块附加请求**（`per_part_extra_requests(attempt, part_idx, ops)`，仅对去重后仍参与提交的块调用）和**整事务附加请求**（`tx_extra_requests(attempt, ops)`，用于 `REPLACE`/`MOVE`）；若去重后剩余块数为 0，直接返回不发事务。
  2. 参考 `StorageReplicatedMergeTree.cpp:9388-9397`，在 `ATTACH` / `ATTACH FROM` 构造 `block_id` 时维护 `seen_checksums` 集合，同一批内第二个相同校验和的块不填 `block_id`（避免自碰撞）。
  3. `ATTACH PARTITION`（含 `ATTACH PARTITION ALL`）与 `ATTACH PARTITION FROM` 均按批提交（如每批上限 100 块且受请求字节数限制，与 RESTORE T5 一致）：每批独立执行“复制 → 提交 → 清理本批 `detached/`”。
  4. 明确 `UNKNOWN_STATUS_OF_INSERT` 时对 `detached/` 目录的处理：不要直接删掉本地 `detached/`，而是把 `attaching_*` 归位并交给 3.7 对账（若事务最终提交成功，`/detached/<old_id>` 已删，对账自动清理本地目录和对照文件；若未提交，保留供用户重试）。

---

### M-5. `ATTACH PARTITION FROM` 漏掉 `PARTITION ALL`（导致 `CLONE AS` 不可用），`REPLACE PARTITION FROM` 漏掉 26.8 空源表保护与来源表同步

- **证据**：
  - `InterpreterCreateQuery.cpp:3303-3337`：`CREATE TABLE dst CLONE AS src` 内部生成的正是 `ASTAlterCommand::REPLACE_PARTITION`、`replace = false`、**`partition->all = true`**；
  - `StorageReplicatedMergeTree.cpp:9226-9240`：`replacePartitionFrom` 显式处理 `partition->as<ASTPartition>()->all`（`replace=true` 抛 `SUPPORT_IS_DISABLED`，`replace=false` 遍历 `src_data.getAllPartitionIds()` 逐分区附加）；
  - `StorageReplicatedMergeTree.cpp:9303-9316`：26.8 新增 `allow_replace_partition_from_empty_source`（默认 `false`），默认拒绝用空源分区执行 `REPLACE PARTITION` 以免静默清空目标表；
  - 设计稿第 7 节（376 行）把 `CLONE AS`（5 个测试）纳入乙线回归，但第 3.4 节完全未处理 `partition->all`，且 220 行（R2）不同步来源表、239 行直接把空源等价于 `DROP PARTITION`。
- **具体触发顺序（静默清空目标分区！）**：
  1. 副本 A 向 `src` 分区 `p` 刚写入一批数据并提交成功；
  2. 副本 B 尚未同步到 `src` 的新块，客户端在副本 B 上执行 `ALTER TABLE dst REPLACE PARTITION p FROM src`；
  3. 按 R2 副本 B 看到 `src` 本地可见块 `S = ∅`；按 239 行直接等价为 `DROP PARTITION p`，**把 `dst` 分区 `p` 清空了！**
- **改法**：
  1. `replacePartitionFrom` 支持 `partition->as<ASTPartition>()->all`（`replace == true` 抛 `SUPPORT_IS_DISABLED`；`replace == false` 先同步来源表再枚举所有分区逐个/分批附加），打通 `CREATE TABLE ... CLONE AS`。
  2. 当来源表也是 `StorageSharedMergeTree` 时，取 `S` 前先调用 `src->waitForSync(partition_id)`（`all` 时 `src->waitForSync()`），消除跨副本陈旧快照风险。
  3. `replace && S.empty()` 时检查 `query_context->getSettingsRef()[Setting::allow_replace_partition_from_empty_source]`：为 `false` 直接报错（与 RMT 9307–9316 对齐）；为 `true` 时直接委托 `dropPartitionsByIds({p}, false)`，不走空 `new_parts` 的 `commitNewParts`。
  4. `REPLACE PARTITION` 在复制对象前校验“旧块退役 + 新块清单”总条目数与字节数上限（对齐 `MAX_DROP_REQUEST_BYTES`），避免复制完几百个块后在 Keeper 阶段才超限失败。

---

### M-6. `RESTORE` 判空缺少 `zookeeper->sync()` 且异常/损坏块会泄漏 S3 对象；`BACKUP` 在非原子库下有失 pin 风险

- **证据**：
  - `MergeTreeData.cpp:8878-8896`（`backupParts` 仅在 `hasUUID()` 或零拷贝启用时设 `hold_storage_and_part_ptrs = true`，否则走硬链接模式，不持有 `DataPartPtr`）；
  - `MergeTreeData.cpp:9199-9206, 9242-9256`（`restorePartFromBackup` 直接向共享盘 `tmp_restore_*` 写对象；`restore_broken_parts_as_detached=true` 时直接调 `part->renameToDetached("broken-from-backup")`，绕过 Keeper）；
  - `SharedMergeTreeCleanup.cpp:214-255`（`clearOldLocalParts` 依靠 `grabOldParts` 的 `part.unique()` 保持 pin）；
  - `official-sources/web/62-github-parts-lifecycle-mutations.md:441-466`（RMT 判空不查最新 Keeper 状态导致向非空表恢复数据重复）。
- **具体问题与触发顺序**：
  1. **`RESTORE` T2 判空缺 `zookeeper->sync()`**：
     - 副本 A 刚往新表写了数据；副本 B 连在滞后的 Keeper follower 上执行 `RESTORE`（`allow_non_empty_table = false`）。T2 只调 `syncWithKeeper(everything)` 而不先 `zookeeper->sync(parts_path)`，可能读到陈旧空列表，误判表空并把备份数据叠加进非空表。
  2. **`RESTORE` 中途失败或启用 `restore_broken_parts_as_detached = true` 导致 S3 对象永久泄漏**：
     - `MergeTreeData::restorePartFromBackup`（`MergeTreeData.cpp:9199`）把备份文件直接上传到共享 S3 桶并落盘元数据在 `tmp_restore_*`。
     - 若后续某块损坏且 `restore_broken_parts_as_detached = true`，`MergeTreeData.cpp:9255` 直接移到 `detached/broken-from-backup_*`，**既没建 `/detached/<part_id>` 也没建 `/manifests/<part_id>`**，后续删表、`DROP DETACHED` 都不会删这些 S3 对象，永久成孤儿。
     - 若 `attachRestoredParts` 第 2 批复制/提交失败抛异常，或者前面某个块拷贝中途失败触发 `RestoredPartsHolder` 析构，`TemporaryFileOnDisk` 只删本地元数据（因 `keep_objects_on_remove = true`），所有已上传但未入 `PendingCommit` 的 S3 对象全部泄漏！
  3. **`BACKUP` 在非原子库（`!hasUUID()`）下不持有 `DataPartPtr`，备份期间合并/删分区会直接删掉正在备份的 S3 对象**：
     - 在原子库（有 UUID）下，`MergeTreeData::backupParts` 会把 `DataPartPtr` 包装进 `BackupEntries`（`MergeTreeData.cpp:8882-8889, 8968-8977`），这恰好能让我们的 `clearOldLocalParts` 因 `!part.unique()` 而延迟 unpin，保住 S3 对象（前提是 Keeper 会话不过期）。
     - 但在 Ordinary 库（无 UUID）下，`MergeTreeData::backupParts` 退化为 `make_temporary_hard_links = true, hold_storage_and_part_ptrs = false`，不持有 `DataPartPtr`！备份期间发生合并或删分区，本地旧块会立刻被 `clearOldLocalParts` 摘除并 unpin，清理者随后删除 S3 对象，备份直接 `NoSuchKey`。
- **改法**：
  1. `RESTORE` T2 判空前先调 `zookeeper->sync(fs::path(zookeeper_path) / "parts")`，再 `syncWithKeeper(/*everything=*/ true)`（或直接封装复用 `waitForSync()` 的 sync 屏障）。
  2. `attachRestoredParts` 入口立刻为全部传入的 `parts` 构建清单并收集各自 `allObjects()`，用 `scope_guard` 兜底：凡未进入 `PendingCommit` 的块在异常退出时一律显式调 `removePrivateObjects` 清理 S3 对象。
  3. `restoreDataFromBackup` 对 `restore_broken_parts_as_detached = true` 显式拒绝（或覆写逻辑把损坏块同时登记 `/detached/<part_id>` + `/manifests/<part_id>`），并在文档中说明“下载阶段（进入 `attachRestoredParts` 前）进程被杀/中止会产生未登记 S3 孤儿，归后续按桶扫描回收”（或自定义 `RestoredPartsHolder` 在析构时对未移交的 `tmp_restore_*` 显式调 `SharedObjectRemover`）。
  4. `backupData` 入口显式调用 `assertCanRead()`；若 `!getStorageID().hasUUID()`，对 `backupParts` 返回的 `BackupEntries` 显式追加 `wrapBackupEntriesWith(..., std::make_pair(shared_from_this(), parts))`（或在 `backupData` 统一强制持有 `parts` 引用），确保无论数据库引擎是否为 Atomic，备份期间 `DataPartPtr` 引用计数均 `> 1`、pin 不会提前释放。

---

### M-7. `cloneAndLoadDataPart`（用于 `ATTACH` / `REPLACE` / `MOVE`）存在事务已提交导致异常漏删 S3 对象、以及并发临时目录名撞车两个陷阱

- **证据**：
  - `MergeTreeData.cpp:11408-11426`：`tmp_dst_part_name = tmp_part_prefix + dst_part_name`，并调用 `reclaimStaleTemporaryPartDirectory(same_disk, tmp_dst_part_name)`；
  - `MergeTreeData.cpp:11521-11529`：`cloneAndLoadDataPart` 内部调用 `destination_storage.commitTransaction()` 提交磁盘事务，并返回 `is_temp = true` 的临时块。
- **具体问题与触发顺序**：
  1. **中途失败泄漏新复制的 S3 对象**：
     - `ATTACH FROM` / `REPLACE` / `MOVE` 依次复制 10 个源块，前 5 个已通过 `cloneAndLoadDataPart` 复制完毕（新 S3 对象已落地），第 6 个块复制失败抛异常（例如源表含投影导致 `SharedPartManifest::build` 在 `SharedPartManifest.cpp:175` 抛 `NOT_IMPLEMENTED`，或磁盘/网络错误）。
     - 前 5 个 `dst_part` 析构时仅删本地临时目录（因 `keep_objects_on_remove = true`），刚复制出的 5 份新 S3 对象**无人清理、永久泄漏**！
  2. **并发复制同一源块临时目录撞车**：
     - 两个并发命令（例如两个 `ATTACH PARTITION FROM` 向同一目标表或同一分区复制源块 `all_1_1_0`）在尚未分配目标块号前，如果都传入相同的 `tmp_part_prefix + src_part_name`，第二个请求会命中同一个临时目录名，触发冲突或 `freeze` 报目录非空。
- **改法**：
  1. 封装 `copyPartForCommit` 返回带清理守卫的结构（类似 `Sink` 里的 `PreparedPart`）：每复制成功一个块立刻 `buildManifest` 并把 `manifest.allObjects()` 纳入 `scope_guard`；只有当该块进入 `PendingCommit`（或成功提交）后才 `release()`，任何异常路径都显式调用 `removePrivateObjects` 删除尚未移交的新 S3 对象。
  2. 给 `cloneAndLoadDataPart` 的 `tmp_part_prefix` 加上每次操作唯一的随机前缀（如 `"tmp_clone_" + op_uuid + "_"`），彻底避免并发临时目录撞车。
  3. 明确校验源块不含投影子目录（或先于复制检查 `src_part->getProjectionParts().empty()` 与无未加载 `.proj`，避免白复制完 S3 对象才在 `SharedPartManifest::build` 报错）。

---

## 二、建议

### S-1. 明确 `commitNewParts` 接口边界与持 `commit_mutex` 期间的 Keeper 读开销
- 现状：`SharedMergeTreeSink::tryCommitParts`（`SharedMergeTreeSink.cpp:656`）刻意做到“持 `commit_mutex` 期间不发起任何 Keeper 读”，保证高并发写入延迟极低。
- 乙线的 `REPLACE` 和 `MOVE` 需要在 `make_extra_requests`（持 `dst.commit_mutex`）中读取 Keeper 的 `<dst>/parts/p` 或 `<src>/parts/p` 全部条目，期间会短暂阻塞本副本对 `dst` 的其他写入。这对低频分区操作可接受，但建议：
  1. 文档里明写该取舍，且读取分区条目统一复用 `readPartitionEntries`（每批 100 并发 `tryGet` + `MAX_DROP_ATTEMPTS` 上限）；
  2. 区分 `per_part_extra_requests`（给 `ATTACH` 用，天然跟随去重过滤）和 `tx_extra_requests`（给 `REPLACE`/`MOVE` 用），以及各自的重试错误码归类（避免把外部 `ZNONODE`/`ZBADVERSION` 误当成 `BlockCreation` 或致命错误）。

### S-2. `MOVE` 发生 `StaleSnapshot` 重试时复用已复制的 S3 对象，避免整分区重复拷贝
- 当 `src` 分区有并发写入/合并导致 `MOVE` 触发 `StaleSnapshot` 重试时，如果无脑删掉全部已复制对象再整分区重新复制，在大分区上会造成严重 S3 写放大。
- 建议：外层重试保留一个 `map<src_part_name, CopiedPart>` 缓存，重新同步拿到新的 `S` 后，仅删除已不在新 `S` 中的旧复制对象、仅补复制新出现的块，并给外层 `StaleSnapshot` 重试设置合理上限（如 10–20 次）。

### S-3. `REPLACE PARTITION FROM` 跨盘复制同样设 `must_on_same_disk = false`
- 官方 `StorageReplicatedMergeTree.cpp:9430` 对 `replace = true` 传 `must_on_same_disk = true` 是因为 RMT 早期依赖同盘硬链接。
- 我们的 SMT 始终用 `copy_instead_of_hardlink = true`，经核查 `S3ObjectStorage.cpp:592-654` 和 `MergeTreeData.cpp:11435-11453`，`must_on_same_disk = false` 对同 S3 盘走服务端 `CopyObject`、对异盘/本地盘走 `freezeRemote` 自动上传，没有理由给 `REPLACE` 强加同盘限制。

### S-4. 补全 `DETACH PARTITION ALL` 与 `DETACH PART` 崩溃后 `/blocks` 清理兜底说明
- 3.1 节 D4 写到 `DETACH` 提交后删 `/blocks`。建议补充两点：
  1. 确认 `DETACH PARTITION ALL` 走 `all_partitions = true`（不要只支持单分区）；
  2. 显式说明：若 `DETACH PARTITION` / `DETACH PART` 提交后、删 `/blocks` 前进程被杀，由于事务内已写入删除标记，后台 `removeProcessedDropMarkers` 会在删标记前自动调用 `removeBlocksOfRemovedRange`（`SharedMergeTreePartitions.cpp:288`）兜底删完 `/blocks`，不会留下永久假去重记录。

### S-5. 6 个新引擎变体的回归测试补充点
- 经核查 `registerStorageMergeTree.cpp:216-240, 332, 452-468, 613-668, 1178-1204` 和 `StorageSharedMergeTree.h:61`，6 个变体在注册参数解析、`MergingParams` 构造、`getName()` 和合并执行上均已通用就绪。
- 建议在集成测试中专门补测：
  1. 多副本建表时 `ReplicatedMergeTreeTableMetadata::checkEquals`（`StorageSharedMergeTree.cpp:481-493`）对 `SharedGraphiteMergeTree`（`config_element`）、`SharedCoalescingMergeTree`（列列表及省略参数）、`SharedVersionedCollapsingMergeTree`（`sign, version`）的一致性与不匹配拒绝；
  2. `SharedGraphiteMergeTree('graphite_rollup')` 单参数省略 Keeper 路径语法（`registerStorageMergeTree.cpp:332` 已支持）；
  3. `SharedCoalescingMergeTree` 配合 `allow_tuple_element_aggregation` 设置。

### S-6. `BACKUP ... ON CLUSTER` 多副本协同测试
- 经核查，官方 26.8 `MergeTreeData.h` 不存在 SRMT master 上的 `applyMetadataChangesToCreateQueryForBackup`，无需额外覆写。
- `RESTORE ... ON CLUSTER` 通过 `acquireInsertingDataIntoReplicatedTable`（`StorageReplicatedMergeTree.cpp:12003`）自动选出一个副本恢复数据，其他副本通过 Keeper 同步，非常干净。
- `BACKUP ... ON CLUSTER` 时多个副本会并发各自调用 `backupData` → `waitForSync()` → `addReplicatedPartNames`。若备份期间伴随写入或合并，不同副本可能看到略微不同的块集合，建议在测试清单中明确加入“双副本 `BACKUP ON CLUSTER`（含并发写入/合并）”用例验证协调行为。

---

## 三、无问题（重点核查通过项）

1. **对象归属唯一性原则（第 1 节）**：采用“复制对象、不共享”后，S3 上一组对象永远只隶属于单个 `part_id` 和单张表；同 S3 盘走 `S3ObjectStorage::copyObjectToAnotherObjectStorage` → `copyS3File`（`S3ObjectStorage.cpp:592-625`，服务端 `CopyObject` / `UploadPartCopy`），数据不经 ClickHouse 节点中转。
2. **6 个新引擎变体设计（第 2 节）**：`isShared()`、`getNamePart()`、`StorageSharedMergeTree::getName()` 及 `SharedMergeTreeMergeTask.cpp:279` 均已按 `merging_params` 通用实现，只改 `registerStorageMergeTree.cpp` 注册表项即可。
3. **`DETACH` 退役未发布 Merge（第 3.1 节 155–156 行）**：复用 R5 退役机制，把未发布 Merge 的来源块送入 `/detached/<source_part_id>`，正在执行的 `MergeTask` 发布时因 `ZNONODE` 自动失败并清理其私有对象，无双删或孤儿。
4. **`/detached` 副本代与孤儿清理（第 3.7 节 291 行）**：`/detached/<part_id>` 记录 `replica + replica_generation`，清理者通过 `CHECK_STAT /replicas/<r>` 确认副本已删除或已重建（换代）后才移入 `/outdated/<part_id>`，防止旧副本删表或重建同名副本时发生误删或对象泄漏。
5. **最后一副本删表清扫 `/detached` 对象（第 3.6 节）**：对照 `StorageSharedMergeTree.cpp:760-797`，删表先扫 `/manifests` 删完所有对象（涵盖 `/detached`），再递归删表路径下所有子节点，天然覆盖。
6. **拒绝 `FREEZE` / `UNFREEZE` / `FETCH` / `FORGET` / `MOVE TO DISK|VOLUME|SHARD`（第 4 节）**：符合共享存储语义与官方 SMT 边界。
7. **`restore_replicated_merge_tree_to_shared_merge_tree`（第 5.3 节 V6）**：对照 `RestorerFromBackup.cpp:881-893`，官方 26.8 已直接做 `boost::replace_first(..., "Replicated", "Shared")`（含 MV 内部表），8 个变体注册齐全后开箱即用。

---

## 四、官方 SMT 对标核查

对照官方 SMT 文档（`web/04-docs-sharedmergetree.md`、`web/00-index.md`、`web/15-docs-other-mentions.md`、`local/tests.md`）与 26.8 源码：

| 维度 | 官方 SMT | 乙线覆盖情况 | 备注 |
|---|---|---|---|
| 引擎变体 | 8 个（Ordinary / Replacing / Summing / Aggregating / Collapsing / VersionedCollapsing / Coalescing / Graphite） | **全齐**（已有 2 + 新增 6） | `local/tests.md:64` 已确认官方含 `SharedCoalescingMergeTree` |
| 分区删除/卸载/挂载 | `DROP` / `TRUNCATE` / `DETACH` / `DROP DETACHED` / `ATTACH`（含 `PARTITION ALL`） | 已覆盖 | 注意补齐 `DETACH PARTITION ALL` 和 `ATTACH PARTITION ALL` |
| 跨表分区操作 | `ATTACH PARTITION FROM`、`REPLACE PARTITION FROM`、`MOVE PARTITION TO TABLE`、`CREATE TABLE ... CLONE AS` | **漏了 `PARTITION ALL`（`CLONE AS`）** | 见 M-5，补齐后完整对标 |
| 备份恢复 | `BACKUP` / `RESTORE`（含 `ON CLUSTER`、增量、`restore_replicated_merge_tree_to_shared_merge_tree`） | 已覆盖（轻量快照除外） | 轻量快照留待单独线合理 |
| 官方拒绝/受限命令 | `FREEZE` / `UNFREEZE` / `FETCH` / `FORGET` / `MOVE TO DISK\|VOLUME\|SHARD` | 一致拒绝 | — |
| 属于 Mutation 线的分区命令 | `CLEAR COLUMN/INDEX/PROJECTION IN PARTITION`、`MATERIALIZE ... IN PARTITION`、`APPLY DELETED MASK` | 不在乙线范围 | 留给后续 Mutation 线合理，非遗漏 |
| 相关会话设置项 | `shared_merge_tree_sync_parts_on_partition_operations`（默认 `1`，`04-docs-sharedmergetree.md:150`） | 行为等价于默认 `1` | 乙线默认在发起副本立即把新块加入工作集，与官方默认一致 |

---

## 五、第 9 节 9 个未决问题（Q1–Q9）倾向与理由

| # | 问题 | 倾向 | 理由 |
|---|---|---|---|
| **Q1** | ATTACH 自己 DETACH 出来的块：复制对象 vs 复用对象 | **同意推荐：复制对象** | 守住“一组对象只属一个 `part_id`、生命周期严格单向”的最核心不变量。复用要么等全集群 `/pins` 释放（阻塞数分钟），要么引入对象级引用计数，会在 `PendingCommit`/断连判定/删表里引入巨大复杂度；同 S3 走服务端 `CopyObject` 代价很低。 |
| **Q2** | MOVE：一个跨表事务 vs 照 RMT 两个事务 | **同意推荐：一个跨表事务（前提：先修 M-1）** | 单事务根除“两边都有”或“两边都没有”的崩溃中间态，是 SMT 相对 RMT 的核心优势。但必须补齐 M-1（同 Keeper 校验、`src` 先同步 + `src/block_number` CAS + 校验全量活块）并接受单事务大小上限（超限提示改用 `ATTACH FROM` + `DROP`）。 |
| **Q3** | FREEZE | **同意推荐：拒绝** | `FREEZE` 基于本地 `shadow/` 硬链接，与共享 S3 统一回收模型冲突（删表仍会删对象、下线副本的持久 pin 难清理）；现代 ClickHouse 及官方 SMT 均已用 `BACKUP`/`RESTORE` 替代。 |
| **Q4** | FORGET PARTITION | **同意推荐：拒绝** | 这是 RMT 清理逐分区 `block_numbers/<p>` 膨胀的历史运维命令；本引擎采用单表 `/block_number`，没有该负担，做成无副作用空操作反而会误导用户。 |
| **Q5** | BACKUP 前同步并等齐（B2） | **同意推荐：等齐，超时报错（并加 `zookeeper->sync`）** | 异步同步模型下，落后副本直接备份极易静默丢刚写入的数据。建议小优化：若语句指定了 `PARTITION ...`，只需同步并等齐目标分区而非整表。 |
| **Q6** | 轻量快照备份（`experimental_lightweight_snapshot`） | **同意推荐：乙线不做** | 需要全新的 Keeper 快照元数据、防回收屏障和快照 GC，复杂度相当于独立一条设计线，不应与乙线耦合。 |
| **Q7** | ATTACH FROM / REPLACE 来源表在另一对象存储 / 普通 MergeTree | **同意推荐：允许** | `cloneAndLoadDataPart(..., copy_instead_of_hardlink=true, must_on_same_disk=false)` 原生支持跨盘 `freezeRemote`，几乎零额外代码，同时打通了普通 `MergeTree` / 跨桶迁移路径，也能直接复用大量官方测试（注意 `REPLACE` 同样传 `must_on_same_disk=false`）。 |
| **Q8** | 分离目录只在发起的服务上 vs 全表可见 | **同意推荐：只在发起的服务上** | 符合 ClickHouse `DETACH` 的本地运维心智与官方 SMT 测试假设，避免全集群同步和争抢 `detached/`；副本下线后有 3.7 孤儿清理兜底回收对象，无泄漏风险。 |
| **Q9** | WEKA S3 的服务端复制速度 | **同意推荐：尽早实测（先于分区命令收尾）** | `S3ObjectStorage.cpp:592-625` 走服务端 `CopyObject` / `UploadPartCopy`；若 WEKA 底层是元数据级 CoW，复制 10 GiB 只需秒级，乙线方案无性能短板；若 WEKA 实际物理拷贝，需尽早评估大分区 `REPLACE`/`MOVE` 的耗时、并发线程池及 S-2 的重试复用。 |
