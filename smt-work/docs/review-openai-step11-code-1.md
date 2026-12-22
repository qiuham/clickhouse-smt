# 第 11 步代码审查（一，2026-12-18）

审查范围：`cc66fff73` 后未提交改动。官方文件改动已核对：`Context.{h,cpp}`、`MetadataStorageFromKeeper.{h,cpp}`、`MergeTreeData.cpp` 等挂接及缓存盘层改动；其余为 SharedMergeTree 自有文件。测试报告为 643 PASS/0 FAIL，step11 42/42，`LOGICAL_ERROR=0`。

## 结论：不放行

主干已落实计划中的大部分协议：选举上限/generation、五元组与下界、端点容器/count 上限、metadata hint 版本保护、三种拉取共同校验、ReplicaSet 节流/指标、方式 B 配额和池会话。但发现 3 项必须改，集中在 leader 选出的副本是否仍 active、leader 快照删除/版本单调性、以及 pooled session 与写入提交会话的安全边界。

## 必须改

### M1. `findLeader()` 不核 leader 节点值中的 replica generation 是否仍是当前 active generation

**位置**：`SharedMergeTreePartsUpdateLeader.cpp:233–323`。

选 leader 时只解析临时节点值中的 `replica_generation`，按节点排序选出候选；没有用 `ReplicaSet` fresh 核 `replicas/<r>/is_active` 的 czxid，也没有比较候选值里的 generation。一个副本 session 已过期、`is_active` 已被删除或同名副本已重连时，旧 ephemeral 节点可能仍在读到的候选快照中，非 leader 仍会向它发请求。`verifyGeneration()` 只核选举节点自己的 czxid/version，不证明节点值里的表副本 generation 仍 active。

应在选出候选、返回 `LeaderInfo` 前核当前 active generation；generation 不符的节点不得作为 leader。回复端也要同时核 leader election node 和 `replicas/<r>/is_active` generation。否则旧会话的迟到视图仍可能被当作当前 leader 快照。

### M2. `VirtualParts::applyLeaderSnapshot()` 会无条件推进全局 `alter_partition_version`，并且缺席分区删除证明不在同一快照中

**位置**：`VirtualParts.cpp:77–134`、leader snapshot 应用路径。

当前函数只用 `view_zxid/listing_round` 和分区五元组判断新旧，最后直接 `alter_partition_version = alter_version`。如果旧 leader/旧读轮携带较小的 alter 版本但 view zxid 不小于当前，或不同分区回复来自不一致的轮次，就可能把已应用的分区命令版本倒退，进而让第 9 步轻量更新误把旧视图当已追平。

另外，`confirmed_absent` 在进入新分区记录应用前直接删除本地分区。调用方虽做了轻量 exists，但没有把 `parts/<p>` 的实例/版本和 leader 的读轮作为一个原子证明保存；旧 leader 缺席一个刚创建分区时，可能先删本地分区，随后才发现快照不完整。

应保证 `alter_partition_version` 单调 `max(old, incoming)`，且 only complete snapshot 才能推进全局版本；缺席删除必须附带 leader view 下界和本地/当前 Keeper `exists(parts/<p>)` 证明，不满足就标 incomplete，不删除。

### M3. 会话池的“绑定一条池会话用于盘事务和表提交”跨越了既有 `_transactions`/临时锁会话边界

**位置**：`StorageSharedMergeTree` pooled ZooKeeper 入口、盘事务提交接线、Context pooled session 生命周期。

本步设计让启用池的表把固定池会话同时用于表层临时锁、`MetadataStorageFromKeeper` 盘 multi、additional requests 和结果未知 fence。现有盘层 `_transactions` 证明、`pending_transactions` owner、普通 commit 结果未知等待都是按 MetadataStorage/ServerUUID/盘 namespace 管理的；多个表或多个 metadata 实例共享池槽位时，池会话重建会同时使多个表的临时锁、watch、盘证明和结果未知状态变化。若池连接过期而表层仍持有旧 lock holder，不能只靠 pooled generation 清缓存后继续发布。

必须明确池会话只做普通读，或实现每表/每盘固定 owner 的会话生命周期：池 session expired 时先让所有绑定表进入只读/partialShutdown，完成证明和临时锁清理，再重建 session；写入、结果未知和盘表合并 multi 必须使用同一仍有效 session，并核 session generation。不能把池槽位轮转共享当成普通 HTTP 连接池。

## 建议

1. Leader 节点值和 `is_active` 的代应使用独立字段比较，不把 `czxid*1000000+version` 拼成可能溢出的单一整数；按 `(czxid, version)` 字典序比较。
2. leader/metadata hint/fetch 三个报文已有 protocol version 和 count 上限；建议统一复用端点 helper 的错误分类，并给 part fetch 的文件数量、单响应总字节加上限，而不只限制单文件 64 MiB。
3. `SharedMergeTreeReplicaSet` 后台刷新和聚合指标已接入，但应测试多表注册/注销后 min/max 不被单表覆盖；`max_lifetime=0` 的 200 毫秒节流也应有明确时间断言。
4. 对端拉取共同校验方向正确，但源端 `exportCacheSubtree` 未命中后会回退 S3；应记录 peer miss 与 S3 fallback 事件，并覆盖源分片被 DROP/MOVE、目标目录已存在和结果未知。
5. 本轮未做旧 generation/incomplete 原始报文注入、池会话单独过期和超过池上限共享槽位测试；间接测试不能替代这些协议边界。`MAX_ENDPOINT_ITEMS` 已补，D1 公共 endpoint 容器也已收口。

## 官方对齐结论

官方 RMT 的 LeaderElection、DataPartsExchange、MetadataStorage cache、BackgroundJobsAssignee/fetch executor 和 `max_zookeeper_pooled_connections` 均被正确用作挂接方向；自造的节点名和三类 HTTP 报文在已写的协议约束内可接受。当前阻塞项是 active generation、快照删除/版本单调和池会话写入边界。结论：**不放行**。