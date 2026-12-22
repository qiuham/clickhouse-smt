# SharedMergeTree 第一版方案 第四稿（第三稿 + 修订）（2026-12-16）

第四稿 = 第三稿 `2026-12-16-smt-v1-design-r3.md` + 本文的修订。本文只写改动；没提到的照第三稿。
依据：第三轮外审 `review-agy-v3.md`（A3-n，按“必须改”第 n 条；A3-二-n 为建议改）、`review-openai-v3.md`（O3-n）。
两家都认为协调协议（SRMT）保留，不再更换。

## R1. 合并来源到“发布”时才过期；未完成的合并能从零恢复（A3-1、O3-1、O3-2，最严重）

- `Merge` 条目保存来源的块名和 `part_id`（`source_parts`、`source_part_ids`，代码已加）。
- **分配事务只改公共集合**：按版本删来源节点、建结果条目（`part_id` 空）。**不建 `/outdated`**。
  来源被未完成的合并条目持久引用，回收流程不会碰它们（来源不在 `/outdated` 就不会进待删）。
- 来源进 `/outdated` 只有两条路：
  1. 发布结果的事务（同一个多操作里建来源的 `/outdated`）；
  2. 删除未完成合并条目的事务（DROP，见 R5）。
- 未完成合并的恢复：任何服务发现未完成的 `Merge` 条目，缺来源就按 `/manifests/<来源 part_id>` 加载并占用（正常加载流程）。
  在结果发布前，来源照常对查询可见（它们的数据就是结果的数据）。接管者不要求事先有来源。
- **未完成的合并不能做下一个合并的来源**：候选必须是已发布（有 `part_id`）的块。
- 验收：A 分配后被杀、其它服务没加载过来源；所有服务停机超过全部超时、清空本地缓存后启动，数据完整（O3 第五节前两条）。

## R2. 未完成合并的条目要单独监听（A3-2、O3-6）

- Keeper 的 `set` 不触发父节点的子节点监听（`KeeperStorage.cpp:162`）。
- 同步读到 `part_id` 为空的 `Merge` 条目时，对该条目做“带数据监听的读”（`getWatch`）；值变 → 重读；删除 → 重列分区。
- 兜底定时也重读全部未完成条目。删除标记的 `replicas` 变化同理（清理时读最新值）。

## R3. 合并发布也走 `last_commit`；判定统一（A3-3 方案 B、O3-3、O3-17、O3-25）

- 写入、合并发布、删分区三种事务都在 `commit_mutex` 下写 `replicas/<r>/last_commit = op_id`（带版本）。合并发布不分配块编号。代码：`commitTransaction(kind, op_id, count, …)`。
- 发布事务：`set` 结果条目（带分配或接管时读到的版本，写入 `part_id`）+ 建清单 + 建占用 + 来源的 `/outdated`。
- 结果不确定的判定（一个函数 `resolveCommit`，写入和发布共用）：
  1. `sync`；`last_commit` 版本还是事务检查的那个 → 用同一版本写 `abandoned {op_id}`：成功 → 没提交、以后也不会提交。
  2. 版本已变（或节点不在）→ 原事务再也不能成功 → 看第一个新块的 `/manifests/<part_id>`：在 → 提交过；不在 → 没提交（或已被完整回收，再删一次无害）。
  不再对共享的结果条目做“同版本空写”，所以不会打扰并发的接管者，也不会因为条目已被替换（`ZNONODE`）而误删对象（A3-3、O3-3）。
- `last_commit` 的值改成 `op_id`（A3-4.2、O3-5）。
- 发布遇 `ZBADVERSION`：重读条目；`part_id` 仍空 → 用新版本重试发布；`part_id` 是别人的 → 本次对象是私有的，删；条目不在 → 合并已被删 → 删私有对象（O3-17）。
- 判定只在提交函数一处做；Keeper 组装请求，不解释错误码（O3-25）。

## R4. 写入：提交成功后才改本地目录名；每次尝试重建清单（A3-4、O3-4、O3-5）

- 本地临时目录保持 `tmp_insert_*`，**Keeper 提交成功后**才改正式名字、加入本地（共享存储上别的服务从 S3 读，不读本地目录）。
  CAS 冲突时不用来回改目录名。
- 清单里的块名随块编号变：每次尝试在 `commit_mutex` 内用新块名重新生成清单文本（对象、`part_id` 不变）。待定记录只在 `last_commit` 版本变时重写（块编号冲突不改它的版本）。
- 提交中的块名登记在“本服务提交中”集合，同步不处理这些块，避免和同步同时把它加载进本地（O3-8 的一部分）。
- 未决记录：`last_commit` 版本被后续事务改过以后，判定照 R3 第 2 步（看清单），所以**不需要**阻塞后续写入（O3-5 的担心由清单判定覆盖）。
- 提交成功后本地加入失败（如名字冲突）：不回滚 Keeper，块交给同步按清单加载；临时目录只删元数据。

## R5. 删除事务按条目类型处理，带版本（A3-5、O3-7、O3-9）

一个统一的“条目退役”函数，DROP PARTITION、DROP PART、TRUNCATE、空块删除共用：

| 条目 | 操作 |
|---|---|
| `Insert` 或已发布的 `Merge` | 按读到的版本删条目；建 `/outdated/<part_id>` |
| 未发布的 `Merge` | 按版本删条目；建全部来源的 `/outdated`（取消合并，来源进回收） |
| `Drop` 标记 | 保留，不动 |

- 版本冲突（期间发布了）→ 重读，按新类型处理。
- TRUNCATE、DROP PARTITION：每次 CAS 尝试都在 `make_requests` 里重新列分区（TRUNCATE 列全部分区）和条目（O3-9）。
- 请求大小：按条目数和序列化字节数一起限制（`shared_merge_tree_max_parts_in_drop` 10000 条、请求 32 MB），超了在发出前报错（O3-24）。

## R6. 删除范围在本地保留到相关任务都结束（O3-8）

照 SRMT P:487-519、P:1477-1485、C:1764-1802、C:3856-3875：
- 处理标记时先在 `state_mutex` 下登记删除范围，再移除本地块。
- 所有“加入本地”的操作（写入提交后、加载清单后、发布合并后、恢复待定提交后）都在 `state_mutex` 下检查删除范围，在同一临界区里加入。
- Keeper 里的标记删除后，本地范围保留到：没有正在写入、加载、发布、恢复的块落在范围里。

## R7. 会话丢失：立即停止新查询（O3-10、A3-6）

- 回到第二稿的保守做法：发现会话失效，立即拒绝新的读查询（含 `count()` 等不读 S3 的快速路径）；写入、合并、清理也停。
- `parts_kill_delay_period`（默认 300 秒）只保护已经开始的查询；读了更久的查询可能失败，文档写明。
- 删掉第三稿“240 秒内允许读”。

## R8. 表和副本的“代”（O3-12、O3-11）

- 表代 = `/metadata` 的创建事务号（`czxid`）；副本代 = `/replicas/<r>` 的 `czxid`。启动时读出。
- 所有修改公共集合的事务（写入、合并分配、发布、删除）加一个 `CHECK_STAT` 检查：`/replicas/<r>` 的 `czxid` 等于本服务记下的副本代。
  登记被删、表被删后重建，这个检查都会失败。Keeper 不支持 `CHECK_STAT` 就拒绝建表（`KeeperFeatureFlag::CHECK_STAT`）。
- `SYSTEM DROP REPLICA`：一个多操作检查对方 `is_active` 不存在 + 删登记子节点和登记（O3-12 场景三）。
- 最后一个服务删表时立即删全部对象：这是显式删表，**不提供** `parts_kill_delay_period` 保护；若别的服务是被 `SYSTEM DROP REPLICA` 强制移除的，它上面的查询会失败。文档写明（O3-11）。

## R9. 临时目录只删元数据，除非有记录证明对象私有（O3-13）

- 启动清理时，没有待定记录的临时目录：**只删元数据，不删对象**（可能成为孤儿，记指标）。
- 对象只在两种情况下按“私有”删除：待定记录判定为没提交；本进程内确定失败的写入或合并（对象列表在内存里，来自本次写入）。
- 已判定提交的待定记录：先删它的临时目录元数据，再删记录。

## R10. 存储身份包含端点（O3-14）

`storageIdentity` = 最底层对象存储（剥掉缓存包装）的 `getName()` + `getDescription()`（端点）+ 桶 + 前缀。
同一个 S3 用不同主机名访问，会被当成不同存储而拒绝：部署时所有服务配置同一个端点。加载清单、`materialize` 前都要校验。

## R11. 合并参数固定（O3-15）、自己的合并自己重试（A3-二-1、O3-16）

- `Merge` 条目加 `merge_time`（分配时刻，TTL 计算用它，接管者也用它）、`storage_type`；`deduplicate_by_columns` 已有。
- 分配者发现自己创建的未完成合并、本地没有任务 → 立即重新调度（退避 1 秒到 60 秒）。
- 别的服务接管：分配者 `is_active` 不在，或分配超过 `shared_merge_tree_merge_takeover_seconds`（默认 1800）。
- 已有未完成合并优先于新分配。

## R12. 其它

- 同一会话里占用的重复释放：本地占用表一块一个对象，释放结果确定之前不重建同路径占用（O3-18）。
- 合并候选：公共集合里的块必须都已读到条目；有读失败的分区，本轮不在该分区选合并（O3-19）。
- 不搬 SRMT 的“丢失块”逻辑；清单在、对象读不到是存储故障，报错（O3-20）。
- `SYSTEM SYNC REPLICA`：`PULL` 拉一次；默认等调用时缺的块；`LIGHTWEIGHT` 在来源都已加载时不等合并结果（O3-21）。
- `SharedObjectRemover`：S3 批量删除部分失败时抛错，调用者不删清单；不存在的对象算成功（O3-22）。
- `/block_number` 冲突加 1 到 5 毫秒随机退避（A3-二-4）；规模测试记 CAS 尝试次数、`commit_mutex` 等待、待定记录写入耗时（O3-23）。
- `SYSTEM DROP REPLICA` 只支持 `FROM TABLE`（A3-二-3）。

## 代码组织（相对第三稿第 15 节）

照 SRMT：一个引擎类，按主题拆文件；独立的小类型单独成文件。职责划分不变。
- `StorageSharedMergeTree.{h,cpp}`：接口、生命周期、拒绝清单。
- `SharedMergeTree/SharedMergeTreeCommit.cpp`：`commitTransaction`、待定记录、`resolveCommit`（唯一的判定）。
- `SharedMergeTree/SharedMergeTreeSync.cpp`：公共集合、监听、加载、删除范围、占用。
- `SharedMergeTree/SharedMergeTreeMerges.cpp`：选择、分配、接管。
- `SharedMergeTree/SharedMergeTreePartitions.cpp`：删除事务（统一的条目退役）、去重编号范围清理。
- `SharedMergeTree/SharedMergeTreeCleanup.cpp`：本地清理、过期 → 待删 → 删除、去重窗口、删除标记回收。
- 独立类型：`SharedPartEntry`、`SharedPartManifest`、`SharedObjectRemover`、`SharedMergeTreeSink`、`SharedMergeTreeMergeTask`。
