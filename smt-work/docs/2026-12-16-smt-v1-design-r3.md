# SharedMergeTree 第一版方案 第三稿（2026-12-16）

状态：第三稿，交第三轮外审。第一、二稿作废（留作记录）。分支 `smt-v1`（官方 `v26.8.65.19-lts`）。

**本稿最大的变化：协调协议改用官方作者的 `SimpleReplicatedMergeTree`（PR #136245，Alexey Milovidov，2026-12-01 起，未合并）。**
它和官方 SMT 一样是“全表一份公共数据块集合、没有复制日志”，但它是按“每个副本有自己一份数据”写的。
我们取它的协调协议，共享存储这一层（清单、占用、过期、待删、删除线程、`keep_objects_on_remove`）沿用第二稿。

依据（`~/work-clickhouse-smt/docs/`）：
- `notes-srmt-protocol.md`：PR #136245 的协议精读（行号指向 `official-sources/srmt-pr136245/`，下文记作 SRMT C:/P:/M:/H:）；
- `official-sources/{web,local}/00-index.md`：官方 SMT 的公开事实（114 条，下文记作 F-web-n、F-local-n）；
- 对标表 `2026-12-15-smt-official-parity.md`（M1–M21）；
- 外审：`review-openai-v1.md`（O1-n）、`review-agy-v1.md`（A1-n）、`review-openai-v2.md`（O2-n）、`review-agy-v2.md`（A2-n）。

---

## 1. 范围

**做**：建删表、写入（同步、异步、去重）、查询、后台合并、`OPTIMIZE [FINAL]`、TTL 删除（行级、整块）、
`DROP PARTITION`、`DROP PART`、`TRUNCATE`、`SYSTEM STOP/START MERGES`、`SYSTEM SYNC REPLICA [LIGHTWEIGHT|PULL]`、
`SYSTEM DROP REPLICA`、旧数据块回收、提交到一半出故障不丢不重。

**明确拒绝**（引擎入口抛 `NOT_IMPLEMENTED`；O1-17、A1-9、O2-17）：
- ALTER（改结构、改设置）、数据变更、轻量删除和更新（`supportsLightweightDelete/Update` 返回 false）；
- 分区命令只接受 `DROP PARTITION/PART`（`detach=false`），其余全部拒绝（DETACH、ATTACH、REPLACE、MOVE、FREEZE、FETCH、FORGET、DROP DETACHED）；
- BACKUP/RESTORE、事务、投影；
- `select_sequential_consistency`（照 SRMT：`read`、`totalRows`、`totalRowsByPartitionPredicate` 抛错，SRMT C:4343-4401；O2-16）；
- 并行副本、分布式计划（`enable_parallel_replicas`、`enable_distributed_plan` 打开时读共享表抛错；O2-17）。分布式索引分析有缺块回退（`distributedIndexAnalysis.cpp:805-824`），不拦。
- 建表检查：存储策略正好一个盘，对象存储盘，盘开了 `keep_objects_on_remove`；没有 TTL MOVE；`allow_remote_fs_zero_copy_replication = 0`；数据库有 UUID（F-local-6）。
- 变体：只注册 `SharedMergeTree`、`SharedReplacingMergeTree`（O1-33）。

## 2. 继承

`StorageSharedMergeTree final : public MergeTreeData`；`isSharedStorage()=true`、`supportsReplication()=true`、
`supportsParallelInsert()=true`、`supportsDeduplication()=true`；首次同步完成后置 `data_parts_loading_finished`（A1-9）。
动作锁：`PartsMerge`、`PartsTTLMerge`；不实现 `Cleanup`（官方 SMT 也不实现，F-local-31）。

## 3. Keeper 布局（表根 `<zk_path>`，默认 `/clickhouse/tables/{uuid}/{shard}`，照 Cloud）

| 节点 | 类型 | 值 | 说明 | 来源 |
|---|---|---|---|---|
| `/metadata`、`/columns` | 持久 | `ReplicatedMergeTreeTableMetadata` | 比对表结构 | SRMT、A1-二-6 |
| `/block_number` | 持久 | 最后分配的块编号，初值 `-1` | **全表一个**；提交事务里 CAS 分配 | SRMT C:2563-2790 |
| `/parts/<分区>` | 持久 | 空 | 建后永不删 | SRMT |
| `/parts/<分区>/<块名>` | 持久 | 条目（第 4 节） | 公共数据块集合，含进行中的合并、删除标记 | SRMT；官方“虚拟数据块”F-local-18 |
| `/blocks/<去重编号>` | 持久 | 块名 | 写入去重 | SRMT |
| `/manifests/<part_id>` | 持久 | 清单（第 5 节） | 只写一次；回收完才删 | 第二稿 |
| `/pins/<part_id>` | 持久 | 空 | 提交时建；进待删时删 | 第二稿 |
| `/pins/<part_id>/<服务>-<会话号>` | 临时 | 空 | 占用；路径带会话号，旧会话的重试删不到新会话的占用 | O2-12 |
| `/outdated/<part_id>` | 持久 | 块名 | 过期（被合并替换、被删） | 第二稿、M11 |
| `/condemned/<part_id>` | 持久 | 空 | 待删 | 第二稿、M11 |
| `/replicas/<服务>` | 持久 | 空 | 登记：建表建，DROP、`SYSTEM DROP REPLICA` 删 | SRMT、F-local-17 |
| `…/<服务>/host` | 持久 | 地址 | | SRMT |
| `…/<服务>/is_active` | 临时 | 本实例身份串 | 已存在且不是本实例 → `REPLICA_IS_ALREADY_ACTIVE` | SRMT C:1427-1449 |
| `…/<服务>/last_commit` | 持久 | 上次分配块编号的事务的首个编号，或 `abandoned N` | 只有本服务写；判断不确定的提交 | SRMT C:2661-2749 |
| `/dropped`、`/dropped/lock` | 持久、临时 | 空 | 最后一个服务删表 | SRMT C:758-861 |
| `/cleanup_leader` | 临时 | 服务名 | 回收负责人（只为少做重复工作，正确性不依赖它） | |

和第二稿相比删掉了：`/block_numbers/<分区>/block-*`、`/claims`、`/state`、`/table_id`、`/deduplication_hashes`（改用 SRMT 的 `/blocks`）。

## 4. 条目（`SharedPartEntry`，照 SRMT `SimpleReplicatedPartEntry` 做减法）

文本，第一行版本号。类型三种：
- `Insert`：`part_id`（新写的块立即有身份和清单）、`creator`、`block_ids`。
- `Merge`：`source_parts`、合并参数（类型、`deduplicate`、`cleanup`、`part_type`）、`creator`、`assigned_at`；
  **`part_id` 为空 = 还没做出来**；做出来的服务用 CAS 写入 `part_id`。
- `Drop`：删除标记（块名是覆盖范围的假块名，SRMT `isFakeDropRangePart`）；`replicas` = 已处理的服务。

不要的（SRMT 有）：`replicas`（谁有这个块——共享存储上所有服务都有）、`part_header`（用清单代替）、quorum 相关、`mutations_version`、`detach`。

## 5. 清单（不变，第二稿第 5 节）

转义文本 + 版本 + 校验和；字段：表路径、`part_id`、`op_id`、块名、写入服务、对象存储身份、文件（名、大小、对象）。
加载时校验身份和大小。代码已写：`src/Storages/SharedMergeTree/SharedPartManifest.{h,cpp}`。

## 6. 共享对象的删除权（第二稿第 6 节 + O2-15、A2-2 的补丁）

- 盘设置 `keep_objects_on_remove`：本地元数据事务提交时不把对象交给删除队列（已实现）。补：
  - `MetadataStorageFromCacheObjectStorage`、`MetadataStorageWithPathWrapper` 转发 `keepsObjectsOnRemove()`（A2-2.1）；
  - 开关打开时，启动不加载旧的删除日志，`getBlobsToRemove` 返回空；建表拒绝开了 `persistent_removal_log` 的盘（A2-2.2、O2-15.1）；
  - 存储事务 `undo()` 删本事务新写的对象，保留（O2-15.2：只删从未发布的私有对象）。
- **物理删除只有一个函数**（O2-28）：`SharedObjectRemover::remove(objects)`，调**底层真实的对象存储**（跳过缓存包装：`CachedObjectStorage::removeObjectsIfExist` 只清缓存，O2-15.3），并清本地缓存。
  调用者只有三个：删除线程（待删数据块）、提交确认失败（私有对象）、启动时清理无记录的临时目录（私有对象）。
- 共享盘只给共享表用，部署文档写明（A2-2.3）。

## 7. 写入（`SharedMergeTreeSink` + `SharedMergeTreeCommitter`）

照 SRMT `commitNewParts`（P:82-553），加共享存储的两步。每个写入（可以有多个分区的多个块，一个事务原子提交）：

1. 写临时数据块到 S3，`finalize`，**提交存储事务**（O1-20）。生成 `part_id`、清单（对象此时都可读）。
2. 写**待定记录** `<服务本地路径>/shared_merge_tree/<表 uuid>/pending/<op_id>`：块名、`part_id`、完整对象列表、`last_commit` 版本、首个块编号。
   临时文件 + fsync + rename（O2-4、A2-1.1）。**之后才**把目录改成正式名字。
3. 提交（SRMT `commitWithBlockNumbers`）：一个多操作 =
   - `set /block_number = 旧值 + 块数`（带版本，CAS）；`set …/<服务>/last_commit = 首个编号`（带版本）；
   - 每个块：建 `/parts/<分区>/<名>`（`Insert` 条目）、建 `/manifests/<part_id>`、建 `/pins/<part_id>` 和自己的占用；
   - 每个去重编号：建 `/blocks/<id>`（值=块名）。
   块编号的当前值来自缓存，通常一次往返（SRMT C:2602-2606）；CAS 冲突就重读重来；本服务内提交串行（`commit_mutex`）。
4. 结果：
   - 成功：本地事务提交，可见；删待定记录。
   - CAS 冲突（`/block_number` 版本变）：重读，换编号，**同一批对象**重新提交（块名变，对象不变）。
   - 去重冲突：照 SRMT `ensureDuplicatesAreNotLost`（P:555-822，第 8 节）。
   - 连接类错误（结果不确定）：照 SRMT C:2661-2749：新会话写 `last_commit = "abandoned N"`，检查**同一个版本**。
     写成功 → 原事务没提交、也不会再提交 → 回到第 3 步重做；`ZBADVERSION` 且值等于 `N` → 已提交 → 成功；
     值是 `abandoned N` → 自己上次的放弃写成功了 → 没提交。10 次判不出 → `UNKNOWN_STATUS_OF_INSERT`，**保留待定记录和对象**。
   - 本地只撤销到临时状态（`rollbackPartsToTemporaryState`），不让 `Transaction` 析构去删（O2-5）。
5. 确认没提交且不再重试（查询取消）：按待定记录里的对象列表删除私有对象，删待定记录。**不从本地目录反读对象**（O2-4、A2-1.1）。

自己写的块：本地立即可见；进“公共集合”（合并选择用的内存集合）要等下一次列分区（SRMT P:517、H:104-119 第一条）。

## 8. 去重（照 SRMT 第 2.5 节）

- 冲突时：去重编号指向的块的数据还在（块在公共集合，或被合并结果覆盖）→ 重复，写入成功返回（INSERT_WAS_DEDUPLICATED）。
  正常合并**不**让它变成“不重复”（O2-7）。
- 块已被删除（只剩删除标记，或什么都没有）→ 不重复：同一事务里删旧编号、建新编号，重新写入。
- 异步写入：`AsyncBlockIDsCache<StorageSharedMergeTree>` 预过滤；命中只当提示，最终以 Keeper 为准（A2-4.1）。
- 窗口清理（SRMT `clearOldBlocksInKeeper`）：按 `replicated_deduplication_window`（条数）和 `replicated_deduplication_window_seconds`；
  删前重读 `ctime`，多操作带 `check /block_number 版本`，防止删掉“删后重建”的新编号。
  保证写明为“最多保留窗口内”，不承诺最少时间（O2-22）。部署时按写入速率调大条数。

## 9. 合并（照 SRMT 第 3 节；分配者执行，可接管）

**选择**：在本地内存的公共集合上选（官方 `selectPartsToMerge` + 合并判定），**不读 Keeper**（SRMT M:223-397）。判定：
同分区；在公共集合里相邻（中间没有别的块、没有删除标记）；空隙里没有更高层级的旧块（O1-9）。
安全论证照 SRMT H:104-119：公共集合只来自分区的一致快照；新块编号总比已有的大、没有已分配未提交的编号，
所以本服务不知道的块不可能夹在两个相邻块中间；分配事务按版本删来源节点，来源变了就失败。

**分配**：一个多操作（SRMT M:331-357 + 共享存储）=
- 每个来源：按读到的版本删 `/parts/<分区>/<来源>`、建 `/outdated/<来源 part_id>`；
- 建结果 `/parts/<分区>/<结果名>`：`Merge` 条目，`part_id` 空，`creator=本服务`。
失败（来源被替换、删除）→ 标记该分区要重列，本轮放弃。连接断开 → 不判断，下一次列分区自然知道（SRMT 第 3.3 节）。

**执行**：分配成功后本服务执行 `MergeTask`，结果写 S3、提交存储事务、写待定记录。期间各服务继续用来源（来源已过期但还在内存、还被占用）。

**发布**：一个多操作 =
`set` 结果条目（带分配时读到的版本，写入 `part_id`）+ 建 `/manifests/<part_id>` + 建 `/pins/<part_id>` 和自己的占用。
- 成功：本地加入结果，替换来源。
- `ZBADVERSION`：别人已经做出来了（接管）或条目被改 → 本次是私有对象，删掉。`ZNONODE`：结果已被删除（DROP）→ 删私有对象。
- 结果不确定：新会话对结果条目做一次“同版本的空写”（`set` 原值、带同一版本）：成功 → 原发布没生效、也不会再生效 → 删私有对象；
  `ZBADVERSION` → 读条目，`part_id` 是自己的 → 已发布；不是 → 没发布 → 删私有对象。（和 `last_commit` 同一个思路：同一版本上的两次写只能成功一次。）

**接管**（对应官方故障点 `smt_force_takeover_predicate_true`）：条目 `part_id` 为空，且分配者 `is_active` 不在、或分配已超过 `shared_merge_tree_merge_takeover_seconds`（新设置，默认 1800 秒），
任何有全部来源的服务可以做同一个合并，发布时 CAS 决定谁的结果留下。

**限流**：只有本服务没有待加载的数据块时才分配新合并（SRMT C:2845-2850）；同一张表同一时间只跑一次选择；没有可做的就退避（O2-24）。
`OPTIMIZE FINAL` 要求本服务有该分区全部块（SRMT M:91-104）。`SYSTEM STOP MERGES` 只管本服务。TTL 合并照官方选择逻辑。

## 10. 删分区（照 SRMT 第 4 节）

- `DROP PARTITION p` / `TRUNCATE`：在 `commitWithBlockNumbers(1, …)` 里：列分区（TRUNCATE 是全部分区）→ 读各块条目（拿 `part_id`）→ 一个多操作：
  删各块节点、建各块的 `/outdated/<part_id>`、建删除标记（范围 `[0, N]`，N 是这次分到的编号）。
  列表完整性：CAS 成功说明从读块编号起没有任何新分配（SRMT P:1220-1222）。块被合并替换 → 重来（最多 100 次）。
  **一个事务**，受 Keeper 请求大小限制（SRMT 同样）；26.8 Keeper `max_request_size` 默认不限。超过我们的上限（设置 `shared_merge_tree_max_parts_in_drop`，默认 10000）就报错，提示先 `OPTIMIZE`（O2-9：不分批，就不需要分批的恢复协议）。
- 没有在途写入要取消：块编号在提交时才分配，DROP 之后的写入编号一定 > N（O1-5、A2-4.2 自然消失）。
- `DROP PART`：删块节点 + 建块的 `/outdated` + 建范围 `[min,max]` 的标记，不分配编号。
- 各服务处理标记（SRMT P:1440-1528）：按创建顺序；之后落在范围里的块不能加进本地；从本地移除范围内的块；在标记里登记自己。
- 删去重编号：只删值（块名）落在范围里的（SRMT `removeBlocksOfRemovedParts`，O2-8、A2-4.1）。
- 删标记：所有**登记**的服务都处理了，且范围内的去重编号删完（SRMT C:4582-4649）。

## 11. 跟上 Keeper（`SharedMergeTreePartsSync`，照 SRMT 第 5 节）

- 监听：`/parts` 子节点一个、每个分区一个；回调只标记“哪个分区变了”并唤醒；兜底每 30 秒；空闲全量 3600 秒（官方 `idle_parts_update_seconds`）。
- 列分区：一次 `getChildren` 得到分区的一致快照，整体替换内存公共集合；**只对新名字批量读条目**（O2-20）。
- 对齐：公共集合里已做出来（有 `part_id`）、本地没有、本地也没有覆盖它的块 → 加载：批量占用 → 批量读清单 → 并行加载（每批 32 个）。
- **本地块只因两件事移除**：删除标记、新加入的覆盖块（SRMT C:2411-2413 原话“nothing but a marker makes a replica remove a part”）。
  “Keeper 列表里没有”不会让本地块消失（解决 O2-10、O1-10/11 的快照顺序问题）。
- 加载失败：每块独立退避重试（SRMT 100 毫秒到 60 秒），不影响其它块；`SYSTEM SYNC REPLICA` 等“调用时缺的块”都到位（SRMT C:3879-4024），持续写入下也能结束（O2-25）。
- 本地状态管理：`part_name → part_id` 表、本地占用表（一个块一个占用对象，引用计数），加载、提交、清理共用（O2-12、A2-二-3）。

## 12. 旧数据块回收（第二稿第 10 节 + 改进）

```
活跃 /parts ──合并分配或删除──▶ 过期 /outdated ──占用清空──▶ 待删 /condemned ──删除线程──▶ 删完
```

1. 各服务：本地过期块（`grabOldParts` 之后、本地引用为 0）删本地元数据 → 解除自己的占用（按带会话号的路径，用当前会话）。
   只对真正删掉的块解除（`clearPartsFromFilesystemImpl` 的失败集合保留占用，A2-二-3）。
2. 确认（任何服务都可做，负责人优先）：`/outdated/<id>` 的 `ctime` 早于 `old_parts_lifetime`、`/pins/<id>` 没有子节点 →
   一个多操作：删 `/pins/<id>`（有子节点则整体失败）+ 删 `/outdated/<id>`（带版本）+ 建 `/condemned/<id>`。时间一律用 Keeper `ctime`（A2-3.2、O2-13）。
3. 删除线程：`/condemned/<id>` 的 `ctime` 早于 `parts_kill_delay_period`（新表设置，默认 300 秒；官方是服务器设置，F-local-30）→
   读清单 → `SharedObjectRemover` → 一个多操作删 `/condemned/<id>`、`/manifests/<id>`。清单坏了：记 `SharedMergeTreeBrokenCondemnedPartsInKeeper`，跳过（A2-二-4）。
   每轮最多 `parts_killer_max_condemned_parts_per_batch` 个。

**会话丢失**：
- 服务发现会话失效（`EventNotifier` 订阅 `ZSESSIONEXPIRED` + 核对本表的会话，A2-3.2）：停止写入、合并、清理；后台任务带会话号，会话变了就退出（O2-13）。
- 读查询：会话失效后 `parts_kill_delay_period − 60 秒`（默认 240 秒）内照常；之后拒绝，直到重连、重新占用、同步完成。
  理由：占用随会话消失后，对象最早要再过 `parts_kill_delay_period` 才会被删。
- 重连：建 `is_active`，批量重新占用内存里的全部数据块（新会话号的路径）；父节点不在（已进待删）的块立即从本地移除。

## 13. 表的生命周期（照 SRMT 第 6 节）

- 建表：一个多操作建全部表节点（已存在则比对结构）；建登记的多操作带 `check metadata 版本`；同名旧登记的残留照 SRMT 清除。
  遇到 `/dropped` → 抢 `/dropped/lock` 接着删完再建（SRMT C:519-532）。
- 启动：`is_active`；先处理待定记录（第 14 节），再首次同步；同步完成才接受查询。
- 每次写入、发布都写本服务的 `last_commit` 或按版本改条目，登记被删、表被删时这些写一定失败（O2-14）。
- 删表：
  - 不是最后一个：停后台，删自己的登记（递归），删本地元数据（对象不会被删，第 6 节）。
  - 最后一个（照 SRMT C:758-761）：一个多操作 `remove /replicas`（还有登记就 `ZNOTEMPTY`）+ 建 `/dropped` + 建 `/dropped/lock`。
    成功者：删全部清单的对象（`SharedObjectRemover`，`/manifests` 下全部）→ 删全部 Keeper 节点 → 最后删 `/dropped/lock`、`/dropped`、表根。
    中途中断：下一个在该路径建表或删表的查询抢锁接着删（A2-5、O2-14）。
- `SYSTEM DROP REPLICA '<r>'`：对方 `is_active` 存在就拒绝（SRMT C:861-876）。

## 14. 待定记录和临时目录（启动、重连时先处理）

- 每条待定记录按类型判断：写入用 `last_commit` 方法；合并发布用“同版本空写”方法（第 7、9 节）。判定后：已提交 → 删记录；没提交 → 删记录里的对象 → 删记录。
- 本地临时目录（`tmp_insert_*`、`tmp_merge_*`）没有待定记录、超过 `temporary_directories_lifetime` → 从本地元数据读出对象删掉（这些对象从未进入任何提交）→ 删目录。
  `delete_tmp_*` 只删元数据（A2-2.3）。
- 正式名字的本地目录、没有待定记录、不在内存：只是缓存，只删元数据。
- 写入去重冲突、查询取消、合并失败时：丢弃的临时块按其本地元数据删对象（A2-2.3）。
- 已知遗漏：本地盘整个丢失时，未提交的对象成为孤儿；写入第 1 步和第 2 步之间进程被杀，对象成为孤儿（O2-21）。统计“写入未发布的对象字节数”指标，以后做按桶扫描。

## 15. 代码结构（`src/Storages/`）

| 文件 | 职责 |
|---|---|
| `StorageSharedMergeTree.{h,cpp}` | 官方接口、生命周期、拒绝清单 |
| `SharedMergeTree/SharedMergeTreeKeeper.{h,cpp}` | 路径、条目读写、所有多操作的组装；`commitWithBlockNumbers`、同版本判定 |
| `SharedMergeTree/SharedPartEntry.{h,cpp}` | 条目格式 |
| `SharedMergeTree/SharedPartManifest.{h,cpp}` | 清单（已写） |
| `SharedMergeTree/SharedMergeTreeCommitter.{h,cpp}` | 待定记录、提交结果判定、私有对象删除（写入和合并共用） |
| `SharedMergeTree/SharedObjectRemover.{h,cpp}` | 唯一的物理删除入口 |
| `SharedMergeTree/SharedMergeTreeSink.{h,cpp}` | 写入流水线、去重 |
| `SharedMergeTree/SharedMergeTreeMerges.{h,cpp}` | 合并判定、选择、分配、接管 |
| `SharedMergeTree/SharedMergeTreeMergeTask.{h,cpp}` | 执行和发布 |
| `SharedMergeTree/SharedMergeTreePartsSync.{h,cpp}` | 第 11 节 |
| `SharedMergeTree/SharedMergeTreePartitions.{h,cpp}` | 第 10 节 |
| `SharedMergeTree/SharedMergeTreeCleanup.{h,cpp}` | 第 12、14 节、去重窗口、删除标记的删除 |

官方文件改动：注册（已改）、CMake、`AsyncBlockIDsCache` 实例化、`InterpreterSystemQuery`（SYNC/DROP REPLICA）、
`InterpreterCreateQuery`（已改两处）、本地元数据存储（`keep_objects_on_remove`，已改；加两个包装类转发和启动跳过）。
故障点：用官方 `smt_*` 已有的名字；不够的照 SRMT 命名加 `shared_merge_tree_*`。

## 16. 测试

- 原型 38 项；SRMT 的故障测试中适用于共享存储的（写入断线丢请求/丢回复、提交后块被别人删、DROP 与 INSERT 交错、删表与建表并发等）；
  O2 第五节 17 个场景中仍适用的；规模对比（原型、ReplicatedMergeTree、MergeTree、第一版），加多服务高频写入下 `/block_number` 的冲突率。
- 官方 stateless 测试：把 `MergeTree` 换成 `SharedMergeTree` 跑，排除带 `no-shared-merge-tree` 标签的 243 个（F-local 测试清单）。

## 17. 第二轮意见的处理

| 意见 | 处理 |
|---|---|
| O2-1、A2-1.3 会话检查 | 写入改用 `last_commit`；合并发布用同版本判定；不再需要隔离旧会话、也不再删别人的临时节点 |
| O2-2 节点身份 | 领取节点取消；占用路径带会话号；需要按版本删的只剩条目、`/outdated`，它们不会被删后同名重建为同一身份（`part_id` 不复用） |
| O2-3 认领协议 | 第 7、9 节的判定表 |
| O2-4、A2-1.1 待定记录存对象列表 | 第 7 节第 2 步 |
| O2-5 `transaction.clear` | 改 `rollbackPartsToTemporaryState`；可见性由同步负责 |
| O2-6、A2-1.2 认领后复活 | 认领只决定对象归属；可见性只由同步和删除标记决定 |
| O2-7 合并后的去重 | 第 8 节 |
| O2-8、A2-4.1 去重编号范围 | 第 10 节 |
| O2-9、A2-4.2 分批 DROP、互删锁 | 单事务 + 上限；没有在途锁 |
| O2-10、O2-11 同步顺序、版本 | 第 11 节：本地块只因标记和覆盖移除；每块独立重试 |
| O2-12、A2-3.1 占用重试误删 | 占用路径带会话号 + 本地占用表 |
| O2-13、A2-3.2 会话保证 | 第 12 节 |
| O2-14、A2-5 表身份、删表 | 第 13 节 |
| O2-15、A2-2 删除出口 | 第 6 节 |
| O2-16 一致读 | 拒绝（照 SRMT） |
| O2-17、A2-6 并行副本 | 拒绝 |
| O2-18 身份生成时机 | `op_id` 在任务创建时生成；`part_id` 在写清单前生成 |
| O2-19、A2-二 合并判定 | 改 SRMT 方式，不读 Keeper |
| O2-20 监听只给名字 | 第 11 节 |
| O2-21 孤儿对象 | 第 14 节 |
| O2-22 去重窗口 | 第 8 节 |
| O2-23 限流 | 全表和分区都取“本地已加载数”和“公共集合数”中较大的 |
| O2-24、A2-二-1/2 Keeper 开销 | 合并不读 Keeper；同步只对变化的分区列表 |
| O2-25 SYNC 进展 | 第 11 节 |
| O2-26 | 已按建议只加共享表类型 |
| O2-27 负责人 | 正确性不依赖负责人（所有修改带版本） |
| O2-28 删除出口统一 | `SharedObjectRemover` |
