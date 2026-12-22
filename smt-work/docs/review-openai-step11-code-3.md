# 第 11 步代码审查（三，2026-12-18）

审查范围：仅核对第 2 轮增量；对照第六节、openai 第 2 轮报告和 agy 第 2 轮报告。测试第 2–11 步及 fix1 全过，step11 50/50，`LOGICAL_ERROR=0`。

## 结论：放行

1. **Leader active generation：通过。** follower 请求前和收到回复后都核 `replicas/<leader>/is_active` czxid、回复 replica generation、选举节点 Generation；不一致即丢弃并回退 Keeper。`findLeader` 也先 fresh 过滤 active generation 再去重，旧节点不会遮蔽重连后的新节点。
2. **Leader/快照单调性：通过。** `VirtualParts` 现在用双字段 generation、完整五元组、单调 `alter_partition_version` 和缺席分区证明；完整快照才推进，旧/不完整回复不会切换。上一轮指出的旧 leader 和重建分区风险已闭合。
3. **池会话边界：通过。** 整表绑定一个池会话比上一轮双会话拆分更贴官方设置语义。`getZooKeeperAfterFence()` 不再提前替换当前会话；generation 变化只触发只读恢复并返回新池会话做 fence 读，真正切换统一由 RestartingThread 的 `setZooKeeper()` 完成。`getZooKeeper()` 也检查 generation，不把未恢复的新会话交给写路径。Context 槽位、server-start 标记、共享槽位和 fence 恢复已补。
4. **提示缓存和对端拉取：通过。** 负缓存、目录数量、失效前缀、session generation 和单调目录列表已保护；拉取改为装载期线程局部内容覆盖，不污染盘元数据缓存，并限制文件数/单文件/总字节，来源和 S3 fallback 可观测。
5. **D1/D2/D3：通过当前裁定。** 端点容器、公共 HTTP helper 和 count 上限已接入；ReplicaSet 200 毫秒节流、后台刷新和全局聚合指标已接入；D3 固定保底配额已实现，弹性借用未做属于优化取舍，不阻挡本步。
6. **跨步修复：通过。** STOP VIRTUAL PARTS UPDATE 不再触发后台第二阶段自动切换；第 8 步并发 ALTER 测试时序已加固，未发现第 11 步回归。
7. **测试与边界：** 第 2–11 步及 fix1 全过，无崩溃；旧 generation/incomplete 报文级故障、池会话独立过期和超池上限仍无专门故障注入，但已有 generation/churn、共享槽位和 fence 恢复间接覆盖，且本项目不自造官方没有的故障点。

两方面复核无新增必须改：leader 节点/HTTP/提示/拉取协议虽属私有推断，但已带版本、generation、实例、下界和回退边界；官方 RMT、MetadataStorage cache、BackgroundJobsAssignee、ReplicaSet 设置/事件/指标和会话池设置均已接续。第 11 步第 3 轮**放行**。