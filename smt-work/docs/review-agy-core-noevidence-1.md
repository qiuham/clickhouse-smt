# 核心设计第二稿两处“无痕迹”问题（Q1 / Q2）深度检索与结论

- **审查范围（只读）**：`/home/ham/work-clickhouse-smt/ClickHouse-official`（`v26.8.65.19-lts` 全源码、`tests/queries/0_stateless`、`tests/casa_del_dolor`、`tests/clickhouse-test`、`tests/docker_scripts`）及 `docs/official-sources/` 全部 `web/` 与 `local/` 文档。
- **未修改任何已有文件。**

---

## Q1：副本丢 Keeper 会话超过 cutoff 后，还能不能继续接受查询（读）？

### 1. 官方痕迹全量检索结果

**未找到**“超 cutoff 拒绝 `SELECT`”的任何直接或间接痕迹（全源码无对应设置、错误码、指标、故障点或测试）；但找到多条强相关周边痕迹，方向全部一致：

1. **SMT 丢会话进入的是 `readonly`（只读），不是停读**：
   - `docs/official-sources/web/60-github-keeper-layout-and-metadata.md:416-418, 459, 505-514`：26.4.1 真实线上事故分析明确记载，Keeper 满内存导致 SMT 节点通过 `SharedMergeTreeRestartingThread::runImpl` 持续处于 **readonly 约 2 小时**（直到 `setNotReadonly()`）；全文将故障影响定性为 `refuses writes / readonly outage`，未出现“超 cutoff（约 60 秒）后 2 小时内全部读被拒”。
   - `docs/official-sources/web/26-blog-13-mistakes-mutations-in-cloud-excerpt.md:67`：官方文档对 readonly 模式的定义明确为“can no longer participate in replication and **will reject writes** until the connection is restored”。
2. **RMT 同类实现对普通 `SELECT` 绝不检查 `is_readonly`**：
   - `src/Storages/StorageReplicatedMergeTree.cpp:6252-6375, 6451-6486`：`is_readonly` / `assertNotReadonly()` 只拦截写、ALTER、OPTIMIZE、队列/合并/变更等后台写操作；`read()`（普通读路径 `readLocalImpl`）完全不查 `is_readonly`，仅 `select_sequential_consistency = 1` 因需要同步访问 Keeper 才会失败。
3. **官方 `cutoff` 设置只约束后台清理，不约束读路径**：
   - `src/Storages/MergeTree/MergeTreeSettings.cpp:1685-1691`（`shared_merge_tree_inactive_replica_cutoff_seconds`，26.6 新增）：说明全文仅针对后台清理（`OutdatedPartsQuorumThread` 保留 outdated 分片与已完成变更截断），无任何读端停读语义。
   - `docs/official-sources/web/04-docs-sharedmergetree.md:134` 与 `web/44-hn-comments-smt.md:165`（Alexey 评论）：明确允许非顺序一致读看到旧数据。
4. **读到被删 S3 对象时的源码与测试线索**：
   - `src/IO/ReadBufferFromS3.cpp:61, 146`：对象在 S3 已被删除（`NoSuchKey` / HTTP 404）时直接抛出 `ErrorCodes::S3_ERROR`（无 SMT 专用读错误码）。
   - `tests/docker_scripts/stress_tests.lib:401-408`：CI 监控 `SharedMergeTreePartCheckThread` 打印 `"it is lost forever"` 及非 prefetch 路径的 `NoSuchKey`。这说明正常抖动靠 `cutoff + deleted_objects_delay_sec` 护航，但超 cutoff 后若只读副本读到已删对象，**不能因此误触发 `PartCheckThread` 将共享分片判成“永久丢失”**。

### 2. 结论与建议（Q1）

- **结论：赞成第二稿推荐——丢会话超过 cutoff 后继续接受普通 `SELECT`（不自造停读闸门），`select_sequential_consistency = 1` 照常因无 Keeper 会话报错。**
- **两条落地修正（贴近官方源码）**：
  1. 读到已被清理的 S3 对象时，**直接透传开源盘/S3 报错**（`S3_ERROR` / `FILE_DOESNT_EXIST`），不要另造新的 SMT 专属错误码（也不必强行伪装成内部可重试错误码；客户端/重试层按常规异常处理）；
  2. 当副本处于 `is_readonly`（或刚重连尚未完成全量虚拟分片同步）时，读取遇到 `NoSuchKey` / `FILE_DOESNT_EXIST` **不得触发 `SharedMergeTreePartCheckThread` 报警“it is lost forever”或自动 detach**，将其视作本地视图陈旧，重连同步虚拟分片后自然消除。

---

## Q2：单块变更的元数据超过 Keeper 单次请求上限时怎么办？

### 1. 官方痕迹全量检索结果

**未找到**“把单块提交拆成多个非原子 Keeper multi”或“持久化 `too_large` 永久卡死状态”的任何痕迹；但 26.8 开源源码里存在完整的上下游机制闭环：

1. **Keeper 请求上限的默认值与越限行为**：
   - `src/Coordination/CoordinationSettings.cpp:57`：ClickHouse Keeper 服务端 `max_request_size` **默认 `0`（不限）**，且带 `HOT_RELOAD` 标签（支持不重启热更新）；客户端 `src/Common/ZooKeeper/ZooKeeperArgs.h:52` 默认亦为 `0`。
   - `src/Common/ZooKeeper/ZooKeeperImpl.cpp:876-882, 980-998, 1730-1735`：当实际配置了有限 `max_request_size` 且 `Multi` 超限时，客户端本地拒绝该单条请求（`reject only this request, session intact`，**不会断 Keeper 会话**），返回 **`Coordination::Error::ZBADARGUMENTS`**。
   - `src/Common/ZooKeeper/IKeeper.cpp:115-135` + `src/Disks/DiskCommitTransactionOptions.h:78-89`：`isHardwareError(ZBADARGUMENTS) == false`，故 `canRollbackBlobs == true` → `DiskObjectStorageTransaction::tryCommit` **自动干净删掉本次上传的 S3 对象**，不留孤儿。
2. **官方对“单块元数据过大”的正面解法就是 `blobs.list`**：
   - `src/Storages/MergeTree/MergeTreeSettings.cpp:1655-1660`（26.8 新增 `shared_merge_tree_use_blobs_list_for_parts`）：直接写明将单分片 Keeper 元数据从 `O(files)` 压为小常数。
3. **官方 RMT 对变更执行失败的标准处理**：
   - `src/Storages/MergeTree/ReplicatedMergeMutateTaskBase.cpp:130-145` + `MergeTreeSettings.cpp:1754-1756`（`max_postpone_time_for_failed_mutations_ms = 5 min`）：任何提交失败（含 Keeper 报错）均写入 `system.mutations.latest_fail_reason` / `latest_fail_error_code_name` / `latest_fail_time`，保持来源分片可读不动，按指数退避（上限 5 分钟）稍后重试，不引入不可自动恢复的永久死态，且允许随时 `KILL MUTATION`。

### 2. 结论与建议（Q2）

- **结论：赞成第二稿推荐——不拆 multi（守住原子性）、不写永久失败态；变更按失败记录原因并退避重试，来源分片不动可读。**
- **三条落地细节（直接复用官方机制）**：
  1. 提交前/提交时越限统一走 `ZBADARGUMENTS`，确保 `DiskObjectStorageTransaction` 自动回滚本次上传对象且不断 Keeper 会话；
  2. 失败重试退避直接复用官方 `max_postpone_time_for_failed_mutations_ms`（默认 5 分钟），避免高频重复执行变更浪费 CPU/S3；
  3. 报错信息与文档同时指明两条官方热恢复路径：调大/放开 Keeper `max_request_size`（支持 `HOT_RELOAD`），或启用 `shared_merge_tree_use_blobs_list_for_parts = 1`（第 12 步落地后），亦可由用户 `KILL MUTATION`。

---

## 总结

两题虽无闭源源码逐行原文，但结合官方 26.8 源码与线上事故分析，周边机制均已形成闭环，**两题均强烈倾向采纳第二稿推荐方案**（并补齐上述读端防误报 `lost forever` 与变更按 `max_postpone_time_for_failed_mutations_ms` 退避两个细节）。
