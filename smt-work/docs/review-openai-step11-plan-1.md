# 第 11 步计划审查（一，2026-12-18）

范围：`docs/2026-12-18-step11-leader-report.md` 第一节，基于 `cc66fff73`。只读审查，未改代码。

## 结论

计划方向有官方设置、事件和指标依据，但当前有 5 项必须补清，另有 7 项建议。最大问题不是“是否要做 leader”，而是选举结果、分区快照水位、旧 leader 回复和对端拉取之间还没有一套可证明的因果协议。

## 一、必须改

### M1. Leader 选举节点和换人协议不能只写“临时顺序节点轮流取”

- **官方怎么做**：RMT 的 `LeaderElection.h` 使用 Keeper 临时顺序节点、检查旧 leader/generation，并在会话变化时重新选举；parts 更新还必须受 `is_active` 和表会话控制。官方设置明确给出每可用区和全表上限，但没有公开 SMT 的具体节点格式。
- **我们怎么做**：计划推断 `parts_update_leaders/<az>/`、每区前 2、总数 6、轮流取，但没有定义 leader 节点值、replica generation、AZ 变化、会话失效、同一副本重复注册和超限后的公平性。
- **建议改法**：节点必须带 replica 名、会话/`is_active` czxid 和协议版本；leader 每次读/回包带自己的 generation，接收者只接受当前 active generation。选举、降级、换人和父节点删除都用 watch+重新列举，不能把顺序号当永久身份；达到上限时规定确定的 rendezvous/轮转规则，避免 leader 饥饿。
- **严重度：必须改**。

### M2. 分区五元组和表级下界必须形成同一快照，旧 leader 回复要可证明丢弃

- **官方怎么做**：设计 5.10 要求分区 `(czxid, version, cversion, mzxid, pzxid)` 与表级 `virtual_parts.mzxid` 下界；官方 Keeper/parts 更新先挂 watch 再读，版本变化重读；不能事后拿最新 mzxid 给旧集合盖章。
- **我们怎么做**：计划说明 leader 读分区前读表级下界，接收方按分区实例和单调性接收，但没有规定回复带的 leader generation、视图轮次、每分区实例比较规则，以及分区已删除/重建时如何拒绝旧回复。
- **建议改法**：请求带表级目标下界和每分区已知 `(czxid, applied_mzxid)`；回复带 leader generation、同一读轮 ID、完整五元组和实际覆盖下界。接收方先核 leader 仍是当前 generation，再按同一分区 czxid 比较；czxid 变化只能接受新实例的完整快照，旧实例一律丢弃。回复部分分区或读中发生 watch 变化时标记 incomplete，不得切换。
- **严重度：必须改**。

### M3. 元数据提示缓存必须证明版本、失效和负缓存一致性

- **官方怎么做**：官方 metadata cache 通过 cache wrapper/metadata storage 管理失效；Cloud 事件 `SharedMergeTreeMetadataCacheHintLoadedFromCache` 只说明提示加载命中，不是结构版本凭证。共享盘 metadata 仍由 Keeper 节点版本和对象记录决定。
- **我们怎么做**：计划给每副本缓存序列化提示，新分片可见后调用 `updateCache`，命中提示就不查 Keeper；没有规定提示对应文件树的 `czxid/version`、分片记录版本、删除/替换后的失效、负缓存和跨副本提示来源认证。
- **建议改法**：提示必须带路径节点实例、记录版本/对象链接版本和生成下界；接收端只有在本地 Keeper/cache 仍是同一实例时采用。删除、替换、session fence、记录版本变化都要递归失效；提示加载失败或版本不符只能回 Keeper，不能把负缓存当“不存在”。提示永远不能绕过 PartRecord 的 metadata_version/结构检查。
- **严重度：必须改**。

### M4. 对端拉取的三种挑选条件和幂等状态没有定义

- **官方怎么做**：RMT `DataPartsExchange`/fetch 选择从 active replicas 取源，检查 part 版本、replica generation、目标本地状态和 fetch pool；任务进入官方 fetch executor，取消、重试和错误都有状态。
- **我们怎么做**：计划只写 Full/Coordinated/Rendezvous 三种模式和 `system.shared_merge_tree_fetches`，没有定义候选过滤、source generation、请求下界、失败重试、取消、同名 part 目录碰撞和对端缓存提示失效。
- **建议改法**：三种模式只改变候选排序，不改变共同安全检查：源必须 active 且 generation 匹配，目标 PartRecord/实例仍期待同一 part，盘事务必须幂等，结果未知不得重复创建目录；任务统一进入 `BackgroundJobsAssignee`/fetch executor，复用 session check、超时和取消。
- **严重度：必须改**。

### M5. 会话池不能只做普通读替换，必须绑定下界和 session fence

- **官方怎么做**：Keeper 普通读使用当前有效会话；结果未知/一致读依靠 `sync`、`check_session_valid` 和水位，不会把连接池中的旧会话当主会话。
- **我们怎么做**：计划开启 `use_zookeeper_connection_pool` 后普通读走池，并要求会话检查，但没有定义池连接的 session generation、leader 下界如何传播、断线重连时 watch/cache 如何作废。
- **建议改法**：每个池连接返回 session generation；leader 回复、metadata hint、分区更新和一致读请求都带 generation/下界。连接过期后清理该连接上的 watch 和缓存提示，重新 fence；涉及表写入、结果未知和一致读的路径继续使用表主会话，不从池连接发布。
- **严重度：必须改**。

## 二、建议

1. **S1 ReplicaSet D2**：`shared_merge_tree_replica_set_max_lifetime_seconds=0` 的官方特殊语义是 0–200 毫秒随机刷新；计划还应接 `SharedMergeTreeReplicaSetUpdateTaskRuns` 与六个副本数 CurrentMetrics。缓存只给候选，强一致路径 fresh 读。
2. **S2 方式 B 配额 D3**：拆分合并/变更准备配额，分别受 mutation 队列和 executor 空间约束，避免持续普通合并饿死变更。
3. **S3 HTTP 端点统一**：D1 应先抽公共客户端、认证、超时和端点容器，再添加 leader/提示端点；所有 count 设上限。不能继续复制三份 endpoint mutex 和报文解析。
4. **S4 leader watch**：leader 负责分区 watch 时必须先挂 watch 再列举，parts 根和各分区 read 期间有变化就返回 incomplete；非 leader 的 `virtual_parts` watch 触发后要带下界请求 leader。
5. **S5 找不到 leader**：直读 Keeper 必须使用同一 session fence/下界，并在本地缓存中标记该轮来源，不能把一次 Keeper 直读结果长期当 leader 快照。
6. **S6 元数据提示加载**：提示命中应计官方事件，但仍需对象/metadata cache 版本校验；对端提示来源要限于同表 active replica，不能接受任意 interserver 请求。
7. **S7 对端拉取测试**：补会话过期、旧 generation、源分片被 DROP/MOVE、目录已存在、结果未知和取消；6 台只看读量下降不证明旧回复不会污染新实例。

## 三、计划末尾 5 个【推断】逐条核查

1. **leader 选举机制与节点布局：可作为闭源推断，但必须采用临时顺序节点+generation+watch。** 节点名字可以自定，语义不能超出官方 LeaderElection 的安全边界；每区/总数上限来自官方设置，公平轮转是实现细节，需写清。
2. **HTTP 接口名/报文：接受自建，但必须先收口公共端点生命周期。** 官方没有 SMT leader/pull 协议；应带 protocol version、leader/session generation、视图轮次、五元组和下界，不能只传分区名。
3. **Full/Coordinated/Rendezvous 挑选条件：只接受为候选排序分类。** 官方 RMT 证明的是 active source、版本、fetch executor 和取消语义，不能仅凭设置名推导三套不同安全协议。
4. **元数据提示缓存文件名：接受作为私有实现细节，不接受其绕过版本校验。** 文件名应由 `MetadataStorage`/cache wrapper 管理，实际一致性由 Keeper stat/record version 证明。
5. **连接池具体用法：接受“普通读可池化”的方向，但写入、结果未知、session fence、leader 下界不能任意复用池连接。** 必须按连接 session generation 失效 watch/cache。

## 四、前轮“不改”和当前待办

- `_transactions`、普通盘无限等待和私有重放：继续不改；第 8–10 步未改盘层。
- 每表一个 selector、候选 Keeper fresh 读取：继续合理。
- 第 8–10 步 L1–L4 已在 `cc66fff73` 后修正；第 8–10 步 D1 公共 HTTP helper/统一端点容器仍待本步收口。
- 第 8 步 D2 ReplicaSet 200 毫秒后台刷新/指标仍待本步；第 8 步 D3 方式 B 合并/变更配额仍待本步。
- 第 9 步方式 B 普通基片应用补丁、在途补丁互并压力回归和第 10 步失活/只读/故障点边界测试仍是测试债。

当前进入第 11 步前必须补：M1–M5。建议同步做 S1–S3，避免新增端点继续扩大结构债。结论：**补完必须改后再进入代码实现**。