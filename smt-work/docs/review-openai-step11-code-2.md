# 第 11 步代码审查（二，2026-12-18）

审查范围：仅核对第 1 轮外审后的增量；对照第六节、openai 第 1 轮报告和 agy 第 1 轮报告。测试 651 PASS/0 FAIL，step11 50/50，`LOGICAL_ERROR=0`。

## 结论：不放行

M1–M3 的主要问题已修复，端点收口、提示缓存、拉取来源、ReplicaSet 指标和 D3 固定保底配额也已落地。但仍有 2 项必须改：leader 选举结果虽然已 fresh 核 active generation，follower 接收回复却没有同等核对 leader 对应副本的 active generation；池会话绑定仍可能绕过表的统一会话恢复路径。

### M1. Follower 只核选举节点 generation，不核 leader 副本当前 active generation

**位置**：`SharedMergeTreePartsUpdater.cpp:285–315`、`SharedMergeTreePartsUpdateLeader.cpp:286–355`。

`findLeader()` 已通过 ReplicaSet fresh 快照过滤候选的 `replica_generation`，leader 端也有 `verifySelfActive()`。但 follower 的 `current_generation` 只比较响应的 election-node generation、`verifyGeneration()` 的选举节点 stat，以及请求时选出的 `LeaderInfo`；它没有再次核 `replicas/<leader>/is_active` 的 czxid 是否等于 `LeaderInfo.replica_generation`。在 leader 选举读取和 HTTP 回复之间发生 session 重连时，旧 leader 可能仍有 election 节点或回复已在途，follower 会接受不属于当前 active generation 的快照。

必须把 active-generation 核对封装成同一验证函数，在接收回复前后都核 `is_active` 实例；不一致则丢弃并回退 Keeper。仅核 election node generation 不足以证明 leader 副本仍活跃。

### M2. 池会话过期后的绑定恢复仍是表内懒检测，不能保证临时锁/盘 multi 的统一 fence

**位置**：`StorageSharedMergeTree.cpp:271–336`、Context pooled session 和提交入口。

整表绑定单个池会话的方向比第 1 轮“双会话拆分”更贴官方，`shared_merge_tree_use_zookeeper_connection_pool` 也确实有官方设置依据。`getZooKeeperAfterFence()` 发现池 generation 变化后调用 `restarting_thread.noteSessionLost()`，这是正确方向。

但当前 `getZooKeeper()` 仍可在 session 过期后返回旧的 `current_zookeeper`；只有调用 `getZooKeeperAfterFence()` 的路径才检测并切换。表层临时锁/意图/盘事务若在检测前继续使用旧对象，或者某个提交入口没有先经过统一 pooled fence，仍可能出现锁已失效而表 multi 继续发出的窗口。需要确认所有临时锁和 commit 入口都通过同一个“检查 generation + 必要时进入只读重连”的入口，不能只靠结果未知路径偶然触发。

建议把池 generation 检查放到表会话入口或明确规定：池会话只在激活后保持有效；generation 变化立即让表只读，禁止继续拿号/提交，等待 RestartingThread 完整恢复。5 个池表共享槽位和 fence 恢复测试通过是好证据，但不能替代入口不变量。

## 已通过项

- `VirtualParts` 采用双字段 generation、active 校验、`alter_partition_version` 单调推进、完整快照和缺席分区 exists 证明；leader 节点异常/换代会重置 serving。
- 元数据提示拒绝负缓存、限制节点/目录数量、目录列表单调、失效集合可防迟到 hint 复活；丢会话后提示缓存封锁。
- 对端拉取改为纯内存临时内容覆盖，不污染 Keeper metadata cache；文件数/单文件/总字节限制和 peer/disk 来源已补。
- ReplicaSet 后台刷新、200 毫秒节流、全表聚合指标和注销竞态已补；D3 固定保底配额已明确，不做弹性借用属于已知设计取舍。
- 第 3 步 STOP VIRTUAL PARTS UPDATE 与第 8 步并发 ALTER 测试修正未发现跨步回归。

## 建议与边界

1. 旧 generation/incomplete 原始报文、池会话单独过期和池上限共享槽位未做直接故障注入；已有间接测试足够说明主路径，但第 11 步后续应补协议级测试。
2. 对端拉取源被 DROP/MOVE、目录存在/结果未知和二次 FREEZE 已有部分覆盖，建议继续保留。
3. 第 11 步 D1 公共端点 helper/容器已收口；前轮 `_transactions`、每表 selector、fresh 候选读取继续不改。

结论：官方接续方向正确，但 M1 active generation 接收端核验和 M2 池会话入口不变量修完前，**不放行**。